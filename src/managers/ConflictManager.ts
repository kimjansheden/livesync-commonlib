import { type Diff, diff_match_patch, DIFF_DELETE, DIFF_INSERT, DIFF_EQUAL } from "diff-match-patch";
import { readString, decodeBinary } from "octagonal-wheels/binary";
import { Logger, LOG_LEVEL_VERBOSE, LOG_LEVEL_INFO } from "octagonal-wheels/common/logger";
import {
    type EntryDoc,
    type FilePathWithPrefix,
    type diff_result_leaf,
    type LoadedEntry,
    MISSING_OR_ERROR,
    NOT_CONFLICTED,
    type DIFF_CHECK_RESULT_AUTO,
} from "@lib/common/types.ts";
import {
    getDocData,
    tryParseJSON,
    generatePatchObj,
    flattenObject,
    applyPatch,
    isSensibleMargeApplicable,
    isObjectMargeApplicable,
} from "@lib/common/utils.ts";
import type { EntryManager } from "@lib/managers/EntryManager/EntryManager.ts";
import { isErrorOfMissingDoc } from "@lib/pouchdb/utils_couchdb.ts";
import type { IPathService } from "@lib/services/base/IService.ts";
import type { ContentRevisionTarget } from "@lib/interfaces/DatabaseFileAccess.ts";

type AutoMergeOutcomeOK = {
    ok: DIFF_CHECK_RESULT_AUTO;
};

type AutoMergeCanBeDoneByDeletingRev = {
    result: string;
    conflictedRev: string;
    /**
     * How the merged content is stored: as a child of the revision it was merged on, with the latest times of the two
     * leaves. Every device which merges the same leaves then stores the same revision, instead of two merges which
     * conflict with each other.
     */
    mergedOn: ContentRevisionTarget;
};

type UserActionRequired = {
    leftRev: string;
    rightRev: string;
    leftLeaf: diff_result_leaf | false;
    rightLeaf: diff_result_leaf | false;
};

type ConflictCandidate = {
    revision: string;
    leaf: diff_result_leaf | false;
};

/** The creation and modification times of a stored entry; zero for a document which has none. */
function entryTimes(doc: EntryDoc): { ctime: number; mtime: number } {
    return {
        ctime: "ctime" in doc && typeof doc.ctime === "number" ? doc.ctime : 0,
        mtime: "mtime" in doc && typeof doc.mtime === "number" ? doc.mtime : 0,
    };
}

function revisionGeneration(revision: string): number {
    const generation = Number(revision.split("-", 1)[0]);
    return Number.isFinite(generation) ? generation : Number.MAX_SAFE_INTEGER;
}

function compareConflictCandidates(left: ConflictCandidate, right: ConflictCandidate): number {
    const generationDifference = revisionGeneration(left.revision) - revisionGeneration(right.revision);
    if (generationDifference !== 0) return generationDifference;

    // A missing modification time is reviewed first. It must not acquire
    // accidental priority from PouchDB's internal leaf enumeration order.
    const leftMtime =
        left.leaf === false || !Number.isFinite(left.leaf.mtime) ? Number.NEGATIVE_INFINITY : left.leaf.mtime;
    const rightMtime =
        right.leaf === false || !Number.isFinite(right.leaf.mtime) ? Number.NEGATIVE_INFINITY : right.leaf.mtime;
    const mtimeDifference = leftMtime - rightMtime;
    if (mtimeDifference !== 0) return mtimeDifference;

    // Compare the complete revision IDs by code unit so the final tie-breaker
    // is independent of the host locale.
    if (left.revision < right.revision) return -1;
    if (left.revision > right.revision) return 1;
    return 0;
}

type MergeSide = "left" | "right";

/**
 * Drops a run of lines which only one side inserted when the merged text already holds the same lines right next to
 * it, and the other side inserted at least one of those neighbouring lines. Both sides then added the same block,
 * but the line diffs aligned it differently, for example when one side matched the block's blank lines to existing
 * blank lines. Lines which both sides left unchanged never count as the other side's copy, so a block repeated on
 * purpose next to an existing copy is kept. The other side's insertion must also end within the neighbouring lines,
 * so a run which only matches the start or the end of a longer, different addition is kept.
 */
function withoutRepeatedAdditions(merged: Diff[], insertedBy: Map<Diff, MergeSide>): Diff[] {
    const lines = merged.filter(([operation]) => operation != DIFF_DELETE);
    const dropped = new Set<Diff>();
    const isInsertedByOtherSide = (index: number, side: MergeSide): boolean => {
        const lineInsertedBy = index >= 0 && index < lines.length ? insertedBy.get(lines[index]) : undefined;
        return lineInsertedBy !== undefined && lineInsertedBy != side;
    };
    const isOtherSideCopy = (start: number, run: Diff[], side: MergeSide, beyond: number): boolean => {
        if (start < 0 || start + run.length > lines.length) return false;
        if (isInsertedByOtherSide(beyond, side)) return false;
        let insertedByOtherSide = false;
        for (const [offset, runLine] of run.entries()) {
            const line = lines[start + offset];
            const lineInsertedBy = insertedBy.get(line);
            if (dropped.has(line) || line[1] != runLine[1] || lineInsertedBy == side) return false;
            if (lineInsertedBy !== undefined) insertedByOtherSide = true;
        }
        return insertedByOtherSide;
    };
    let start = 0;
    while (start < lines.length) {
        const side = insertedBy.get(lines[start]);
        let end = start + 1;
        if (side !== undefined) {
            while (end < lines.length && insertedBy.get(lines[end]) == side) end++;
            const run = lines.slice(start, end);
            if (
                isOtherSideCopy(start - run.length, run, side, start - run.length - 1) ||
                isOtherSideCopy(end, run, side, end + run.length)
            ) {
                run.forEach((line) => dropped.add(line));
            }
        }
        start = end;
    }
    return dropped.size == 0 ? merged : merged.filter((entry) => !dropped.has(entry));
}

export type AutoMergeResult = Promise<AutoMergeOutcomeOK | AutoMergeCanBeDoneByDeletingRev | UserActionRequired>;

export interface ConflictManagerOptions {
    entryManager: EntryManager;
    pathService: IPathService;
    database: PouchDB.Database<EntryDoc>;
}
export class ConflictManager {
    options: ConflictManagerOptions;
    constructor(options: ConflictManagerOptions) {
        this.options = options;
    }
    get database(): PouchDB.Database<EntryDoc> {
        return this.options.database;
    }

    async getConflictedDoc(path: FilePathWithPrefix, rev: string): Promise<false | diff_result_leaf> {
        try {
            const doc = await this.options.entryManager.getDBEntry(path, { rev: rev }, false, true, true);
            if (doc === false) return false;
            let data = getDocData(doc.data);
            if (doc.datatype == "newnote") {
                data = readString(new Uint8Array(decodeBinary(doc.data)));
            } else if (doc.datatype == "plain") {
                // NO OP.
            }
            return {
                deleted: doc.deleted || doc._deleted,
                ctime: doc.ctime,
                mtime: doc.mtime,
                rev: rev,
                data: data,
            };
        } catch (ex) {
            if (isErrorOfMissingDoc(ex)) {
                return false;
            }
        }
        return false;
    }
    async mergeSensibly(
        path: FilePathWithPrefix,
        baseRev: string,
        currentRev: string,
        conflictedRev: string,
        preserveConcurrentInserts = false
    ): Promise<Diff[] | false> {
        const baseLeaf = await this.getConflictedDoc(path, baseRev);
        const leftLeaf = await this.getConflictedDoc(path, currentRev);
        const rightLeaf = await this.getConflictedDoc(path, conflictedRev);
        let autoMerge = false;
        if (baseLeaf == false || leftLeaf == false || rightLeaf == false) {
            return false;
        }
        if (leftLeaf.deleted || rightLeaf.deleted) {
            // Either one is deleted
            return false;
        }
        // diff between base and each revision
        const dmp = new diff_match_patch();
        const mapLeft = dmp.diff_linesToChars_(baseLeaf.data, leftLeaf.data);
        const diffLeftSrc = dmp.diff_main(mapLeft.chars1, mapLeft.chars2, false);
        dmp.diff_charsToLines_(diffLeftSrc, mapLeft.lineArray);
        const mapRight = dmp.diff_linesToChars_(baseLeaf.data, rightLeaf.data);
        const diffRightSrc = dmp.diff_main(mapRight.chars1, mapRight.chars2, false);
        dmp.diff_charsToLines_(diffRightSrc, mapRight.lineArray);
        function splitDiffPiece(src: Diff[]): Diff[] {
            const ret = [] as Diff[];
            do {
                const d = src.shift();
                if (d === undefined) {
                    return ret;
                }
                const pieces = d[1].split(/([^\n]*\n)/).filter((f) => f != "");
                if (typeof d == "undefined") {
                    break;
                }
                if (d[0] != DIFF_DELETE) {
                    ret.push(...pieces.map((e) => [d[0], e] as Diff));
                }
                if (d[0] == DIFF_DELETE) {
                    const nd = src.shift();

                    if (typeof nd != "undefined") {
                        const piecesPair = nd[1].split(/([^\n]*\n)/).filter((f) => f != "");
                        if (nd[0] == DIFF_INSERT) {
                            // it might be pair
                            for (const pt of pieces) {
                                ret.push([d[0], pt]);
                                const pairP = piecesPair.shift();
                                if (typeof pairP != "undefined") ret.push([DIFF_INSERT, pairP]);
                            }
                            ret.push(...piecesPair.map((e) => [nd[0], e] as Diff));
                        } else {
                            ret.push(...pieces.map((e) => [d[0], e] as Diff));
                            ret.push(...piecesPair.map((e) => [nd[0], e] as Diff));
                        }
                    } else {
                        ret.push(...pieces.map((e) => [0, e] as Diff));
                    }
                }
            } while (src.length > 0);
            return ret;
        }

        const diffLeft = splitDiffPiece(diffLeftSrc);
        const diffRight = splitDiffPiece(diffRightSrc);

        let rightIdx = 0;
        let leftIdx = 0;
        const merged = [] as Diff[];
        const insertedBy = new Map<Diff, MergeSide>();
        autoMerge = true;
        LOOP_MERGE: do {
            if (leftIdx >= diffLeft.length && rightIdx >= diffRight.length) {
                break LOOP_MERGE;
            }
            const leftItem = diffLeft[leftIdx] ?? [0, ""];
            const rightItem = diffRight[rightIdx] ?? [0, ""];
            leftIdx++;
            rightIdx++;
            // Same unchanged line on both sides: keep it once.
            if (leftItem[0] == DIFF_EQUAL && rightItem[0] == DIFF_EQUAL && leftItem[1] == rightItem[1]) {
                merged.push(leftItem);
                continue;
            }
            if (leftItem[0] == DIFF_DELETE && rightItem[0] == DIFF_DELETE && leftItem[1] == rightItem[1]) {
                // Same deletion on both sides is safe. If only one side immediately inserts a replacement,
                // this is a delete-vs-edit overlap and must remain a manual conflict.
                const nextLeftIdx = leftIdx;
                const nextRightIdx = rightIdx;
                const [nextLeftItem, nextRightItem] = [
                    diffLeft[nextLeftIdx] ?? [0, ""],
                    diffRight[nextRightIdx] ?? [0, ""],
                ];
                const nextLeftIsInsert = nextLeftItem[0] == DIFF_INSERT;
                const nextRightIsInsert = nextRightItem[0] == DIFF_INSERT;
                if (nextLeftIsInsert != nextRightIsInsert) {
                    autoMerge = false;
                    break;
                }
                if (nextLeftIsInsert && nextRightIsInsert && nextLeftItem[1] != nextRightItem[1]) {
                    // Both sides replaced the same deleted line differently.
                    autoMerge = false;
                    break;
                }
                merged.push(leftItem);
                continue;
            }
            // The same insertion on both sides is kept once. Different insertions at the same position are
            // concurrent edits of one place, often successive states of the same typing, such as "I" and
            // "I morning". Keeping both would stack them as extra lines, so the user chooses instead.
            if (leftItem[0] == DIFF_INSERT && rightItem[0] == DIFF_INSERT) {
                if (leftItem[1] == rightItem[1]) {
                    merged.push(leftItem);
                    continue;
                }
                if (preserveConcurrentInserts) {
                    autoMerge = false;
                    break LOOP_MERGE;
                }
                insertedBy.set(leftItem, "left").set(rightItem, "right");
                if (leftLeaf.mtime <= rightLeaf.mtime) {
                    merged.push(leftItem, rightItem);
                } else {
                    merged.push(rightItem, leftItem);
                }
                continue;
            }
            // A one-sided insertion does not consume the other side's current line.
            if (leftItem[0] == DIFF_INSERT) {
                rightIdx--;
                insertedBy.set(leftItem, "left");
                merged.push(leftItem);
                continue;
            }
            if (rightItem[0] == DIFF_INSERT) {
                leftIdx--;
                insertedBy.set(rightItem, "right");
                merged.push(rightItem);
                continue;
            }
            // Apart from insertions, mismatched line contents mean the regions are no
            // longer aligned enough for a safe automatic merge.
            if (rightItem[1] != leftItem[1]) {
                //TODO: SHOULD BE PANIC.
                Logger(
                    `MERGING PANIC:${leftItem[0]},${leftItem[1]} == ${rightItem[0]},${rightItem[1]}`,
                    LOG_LEVEL_VERBOSE
                );
                autoMerge = false;
                break LOOP_MERGE;
            }
            if (leftItem[0] == DIFF_DELETE) {
                if (rightItem[0] == DIFF_EQUAL) {
                    // One side deleted a line the other side left unchanged. Prefer the
                    // deletion; final content generation drops DIFF_DELETE entries.
                    merged.push(leftItem);
                    continue;
                } else {
                    //we cannot perform auto merge.
                    autoMerge = false;
                    break LOOP_MERGE;
                }
            }
            if (rightItem[0] == DIFF_DELETE) {
                if (leftItem[0] == DIFF_EQUAL) {
                    // Symmetric safe deletion.
                    merged.push(rightItem);
                    continue;
                } else {
                    //we cannot perform auto merge.
                    autoMerge = false;
                    break LOOP_MERGE;
                }
            }
            Logger(
                `Weird condition:${leftItem[0]},${leftItem[1]} == ${rightItem[0]},${rightItem[1]}`,
                LOG_LEVEL_VERBOSE
            );
            // here is the exception
            break LOOP_MERGE;
        } while (leftIdx < diffLeft.length || rightIdx < diffRight.length);
        if (autoMerge) {
            Logger(`Sensibly merge available`, LOG_LEVEL_VERBOSE);
            return withoutRepeatedAdditions(merged, insertedBy);
        } else {
            return false;
        }
    }

    async mergeObject(
        path: FilePathWithPrefix,
        baseRev: string,
        currentRev: string,
        conflictedRev: string
    ): Promise<string | false> {
        try {
            const baseLeaf = await this.getConflictedDoc(path, baseRev);
            const leftLeaf = await this.getConflictedDoc(path, currentRev);
            const rightLeaf = await this.getConflictedDoc(path, conflictedRev);
            if (baseLeaf == false || leftLeaf == false || rightLeaf == false) {
                Logger(`Could not load leafs for merge`, LOG_LEVEL_VERBOSE);
                Logger(
                    `${baseLeaf ? "base" : "missing base"}, ${leftLeaf ? "left" : "missing left"}, ${rightLeaf ? "right" : "missing right"} }`,
                    LOG_LEVEL_VERBOSE
                );
                return false;
            }
            if (leftLeaf.deleted || rightLeaf.deleted) {
                Logger(`Either is deleted`, LOG_LEVEL_VERBOSE);
                return false;
            }
            const baseObj = { data: tryParseJSON(baseLeaf.data, {}) } as Record<string | number | symbol, unknown>;
            const leftObj = { data: tryParseJSON(leftLeaf.data, {}) } as Record<string | number | symbol, unknown>;
            const rightObj = { data: tryParseJSON(rightLeaf.data, {}) } as Record<string | number | symbol, unknown>;

            const diffLeft = generatePatchObj(baseObj, leftObj);
            const diffRight = generatePatchObj(baseObj, rightObj);

            // If each value of the same key has been modified, the automatic merge should be prevented.
            //TODO Does it have to be a configurable item?
            const diffSetLeft = new Map(flattenObject(diffLeft));
            const diffSetRight = new Map(flattenObject(diffRight));
            for (const [key, value] of diffSetLeft) {
                if (diffSetRight.has(key)) {
                    if (diffSetRight.get(key) == value) {
                        // No matter, if changed to the same value.
                        diffSetRight.delete(key);
                    }
                }
            }
            for (const [key, value] of diffSetRight) {
                if (diffSetLeft.has(key) && diffSetLeft.get(key) != value) {
                    // Some changes are conflicted
                    Logger(`Conflicted key:${key}`, LOG_LEVEL_VERBOSE);
                    return false;
                }
            }

            const patches = [
                { mtime: leftLeaf.mtime, patch: diffLeft },
                { mtime: rightLeaf.mtime, patch: diffRight },
            ].sort((a, b) => a.mtime - b.mtime);
            let newObj = { ...baseObj };
            for (const patch of patches) {
                newObj = applyPatch(newObj, patch.patch);
            }
            Logger(`Object merge is applicable!`, LOG_LEVEL_VERBOSE);
            return JSON.stringify(newObj.data);
        } catch (ex) {
            Logger("Could not merge object");
            Logger(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }
    async tryAutoMergeSensibly(
        path: FilePathWithPrefix,
        test: LoadedEntry,
        conflicts: string[],
        preserveConcurrentInserts = false
    ): Promise<AutoMergeCanBeDoneByDeletingRev | false> {
        const conflictedRev = conflicts[0];
        let commonBase = "";
        let mergedOn: ContentRevisionTarget;
        try {
            const documentId = await this.options.pathService.path2id(path);
            const [currentBranch, conflictedBranch] = await Promise.all([
                this.database.get<EntryDoc>(documentId, { rev: test._rev, revs_info: true }),
                this.database.get<EntryDoc>(documentId, { rev: conflictedRev, revs_info: true }),
            ]);
            const current = entryTimes(currentBranch);
            const conflicted = entryTimes(conflictedBranch);
            mergedOn = {
                revision: test._rev!,
                ctime: Math.max(current.ctime, conflicted.ctime),
                mtime: Math.max(current.mtime, conflicted.mtime),
            };
            const currentAvailable = new Set(
                (currentBranch._revs_info || [])
                    .filter((revision) => revision.status === "available")
                    .map((revision) => revision.rev)
            );
            commonBase =
                (conflictedBranch._revs_info || [])
                    .filter((revision) => revision.status === "available" && currentAvailable.has(revision.rev))
                    .sort((left, right) => Number(right.rev.split("-")[0]) - Number(left.rev.split("-")[0]))[0]?.rev ??
                "";
        } catch (ex) {
            Logger(`Could not determine the common revision for ${path}`, LOG_LEVEL_VERBOSE);
            Logger(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
        let p = undefined;
        if (commonBase) {
            if (isSensibleMargeApplicable(path)) {
                const result = await this.mergeSensibly(
                    path,
                    commonBase,
                    test._rev!,
                    conflictedRev,
                    preserveConcurrentInserts
                );
                if (result) {
                    p = result
                        .filter((e) => e[0] != DIFF_DELETE)
                        .map((e) => e[1])
                        .join("");
                    // can be merged.
                    Logger(`Sensible merge:${path}`, LOG_LEVEL_INFO);
                } else {
                    Logger(`Sensible merge is not applicable.`, LOG_LEVEL_VERBOSE);
                }
            } else if (isObjectMargeApplicable(path)) {
                // can be merged.
                const result = await this.mergeObject(path, commonBase, test._rev!, conflictedRev);
                if (result) {
                    Logger(`Object merge:${path}`, LOG_LEVEL_INFO);
                    p = result;
                } else {
                    Logger(`Object merge is not applicable..`, LOG_LEVEL_VERBOSE);
                }
            }
            if (p !== undefined) {
                return { result: p, conflictedRev, mergedOn };
            }
        }
        return false;
    }
    async tryAutoMerge(
        path: FilePathWithPrefix,
        enableMarkdownAutoMerge: boolean,
        preserveConcurrentInserts = false
    ): AutoMergeResult {
        const test = await this.options.entryManager.getDBEntry(
            path,
            { conflicts: true, revs_info: true },
            false,
            false,
            true
        );
        if (test === false) return { ok: MISSING_OR_ERROR };
        if (test == null) return { ok: MISSING_OR_ERROR };
        if (!test._conflicts) return { ok: NOT_CONFLICTED };
        if (test._conflicts.length == 0) return { ok: NOT_CONFLICTED };
        const conflictCandidates = await Promise.all(
            test._conflicts.map(
                async (revision): Promise<ConflictCandidate> => ({
                    revision,
                    leaf: await this.getConflictedDoc(path, revision),
                })
            )
        );
        conflictCandidates.sort(compareConflictCandidates);
        const conflicts = conflictCandidates.map(({ revision }) => revision);
        // Resolve identical conflict leaves without creating a new revision.
        const leftLeaf = await this.getConflictedDoc(path, test._rev!);
        const rightLeaf = conflictCandidates[0].leaf;
        if (
            leftLeaf !== false &&
            rightLeaf !== false &&
            leftLeaf.data == rightLeaf.data &&
            leftLeaf.deleted == rightLeaf.deleted
        ) {
            return { leftRev: test._rev!, rightRev: conflicts[0], leftLeaf, rightLeaf };
        }
        if ((isSensibleMargeApplicable(path) || isObjectMargeApplicable(path)) && enableMarkdownAutoMerge) {
            const autoMergeResult = await this.tryAutoMergeSensibly(path, test, conflicts, preserveConcurrentInserts);
            if (autoMergeResult !== false) {
                return autoMergeResult;
            }
        }
        // should be one or more conflicts;
        return { leftRev: test._rev!, rightRev: conflicts[0], leftLeaf, rightLeaf };
    }
}
