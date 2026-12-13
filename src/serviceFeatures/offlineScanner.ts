import type PouchDB from "pouchdb-core";
import { unique } from "octagonal-wheels/collection";
import { withConcurrency } from "octagonal-wheels/iterable/map";
import {
    LOG_LEVEL_DEBUG,
    LOG_LEVEL_INFO,
    LOG_LEVEL_NOTICE,
    LOG_LEVEL_VERBOSE,
    type EntryDoc,
    type DocumentID,
    type FilePathWithPrefix,
    type FilePathWithPrefixLC,
    type MetaEntry,
    isMetaEntry,
    type UXFileInfoStub,
    type ObsidianLiveSyncSettings,
    type LOG_LEVEL,
    type AnyEntry,
    LARGE_FILE_BYTES,
} from "@lib/common/types";

import { compareMTime, isAnyNote, isRemediationModeActive } from "@lib/common/utils";
import { shouldBeIgnored, stripAllPrefixes } from "@lib/string_and_binary/path";
import { createInstanceLogFunction, type LogFunction } from "@lib/services/lib/logUtils";
import type { NecessaryServices } from "@lib/interfaces/ServiceModule";
import type { ServiceHub } from "@lib/services/ServiceHub";
import type { VaultScanOutcome } from "@lib/services/base/IService";
import type { FileEvent } from "@lib/interfaces/StorageEventManager";
import { BASE_IS_NEW, EVEN, TARGET_IS_NEW } from "@lib/common/models/shared.const.symbols";
import { UnresolvedErrorManager } from "@lib/services/base/UnresolvedErrorManager";
import { compatGlobal } from "@lib/common/coreEnvFunctions";
import { ICHeader, ICXHeader, PSCHeader } from "@lib/common/models/fileaccess.const";
import { serialized } from "octagonal-wheels/concurrency/lock";
import {
    EarlyScanInterruptedError,
    getEarlyReplication,
    isFatalEarlyDatabaseError,
    useEarlyReplication,
} from "./earlyReplication";

/**
 * Outcome of processing one storage/database pair during an offline scan.
 *
 * A skipped pair is intentionally left unchanged by scanner policy. It is not
 * a scan failure, but it must not receive success side effects which would
 * claim that database content was reflected to storage.
 */
export const FilePairProcessResults = {
    COMPLETED: "completed",
    SKIPPED: "skipped",
    FAILED: "failed",
} as const;

export type FilePairProcessResult = (typeof FilePairProcessResults)[keyof typeof FilePairProcessResults];

export const MetadataDocumentNamespaces = {
    NORMAL: "normal",
    INTERNAL: "internal",
    CUSTOMISATION: "customisation",
    PLUGIN_STORAGE: "plugin-storage",
} as const;

export type MetadataDocumentNamespace = (typeof MetadataDocumentNamespaces)[keyof typeof MetadataDocumentNamespaces];

export const MetadataDocumentIdentityStatuses = {
    CONSISTENT: "consistent",
    EXCLUDED: "excluded",
    UNRESOLVED: "unresolved",
} as const;

export const OfflineScanUnresolvedReasons = {
    DOCUMENT_ID_MISMATCH: "document-id-mismatch",
    NAMESPACE_MISMATCH: "namespace-mismatch",
} as const;

export interface OfflineScanUnresolvedDiagnostic {
    reason: (typeof OfflineScanUnresolvedReasons)[keyof typeof OfflineScanUnresolvedReasons];
    actualDocumentId: DocumentID;
    declaredPath: FilePathWithPrefix;
    expectedDocumentId?: DocumentID;
    actualNamespace: MetadataDocumentNamespace;
    declaredPathNamespace: MetadataDocumentNamespace;
}

export type MetadataDocumentIdentityInspection =
    | {
          status: typeof MetadataDocumentIdentityStatuses.CONSISTENT;
          actualDocumentId: DocumentID;
          declaredPath: FilePathWithPrefix;
          expectedDocumentId: DocumentID;
      }
    | {
          status: typeof MetadataDocumentIdentityStatuses.EXCLUDED;
          actualDocumentId: DocumentID;
          declaredPath: FilePathWithPrefix;
          namespace: Exclude<MetadataDocumentNamespace, "normal">;
      }
    | {
          status: typeof MetadataDocumentIdentityStatuses.UNRESOLVED;
          diagnostic: OfflineScanUnresolvedDiagnostic;
      };

export interface MetadataDocumentIdentityIssue {
    inspection: Extract<
        MetadataDocumentIdentityInspection,
        { status: typeof MetadataDocumentIdentityStatuses.UNRESOLVED }
    >;
    sourceRevision: string | null;
    logicallyDeleted: boolean;
    conflictRevisions: string[];
    repairAvailable: boolean;
    targetAlreadyPresent: boolean;
    ordinaryPathAvailable: boolean;
}

export const MetadataDocumentRepairResults = {
    COMPLETED: "completed",
    STALE: "stale",
    BLOCKED: "blocked",
    FAILED: "failed",
} as const;

export interface MetadataDocumentRepairRequest {
    actualDocumentId: DocumentID;
    expectedDocumentId: DocumentID;
    sourceRevision: string;
}

export type MetadataDocumentRepairResult = {
    status: (typeof MetadataDocumentRepairResults)[keyof typeof MetadataDocumentRepairResults];
    actualDocumentId: DocumentID;
    expectedDocumentId: DocumentID;
    sourceRevision: string;
    targetCreated: boolean;
    message?: string;
};

/**
 * Classify the logical Metadata namespace before platform path filtering.
 *
 * Internal, customisation, and plug-in storage entries are owned by their
 * dedicated synchronisation paths. The ordinary file scanner handles only the
 * normal namespace.
 */
export function getMetadataDocumentNamespace(value: string): MetadataDocumentNamespace {
    if (value.startsWith(ICXHeader)) return MetadataDocumentNamespaces.CUSTOMISATION;
    if (value.startsWith(ICHeader)) return MetadataDocumentNamespaces.INTERNAL;
    if (value.startsWith(PSCHeader)) return MetadataDocumentNamespaces.PLUGIN_STORAGE;
    return MetadataDocumentNamespaces.NORMAL;
}

/**
 * Inspect whether a Metadata document identifier still represents its
 * declared path under the active path settings.
 *
 * This check deliberately runs before any scanner action. A mismatch can be
 * caused by an old path-obfuscation key, a case-sensitivity change, or a
 * historical rename. Selecting a repair without additional evidence would be
 * destructive, so callers must leave an unresolved document unchanged. A
 * separate consistent document for the same logical path may still proceed
 * through ordinary path-based handling.
 */
export async function inspectMetadataDocumentIdentity(
    host: NecessaryServices<"path", never>,
    doc: MetaEntry
): Promise<MetadataDocumentIdentityInspection> {
    const actualDocumentId = doc._id;
    const declaredPath = getPathFromEntry(host, doc);
    const actualNamespace = getMetadataDocumentNamespace(actualDocumentId);
    const declaredPathNamespace = getMetadataDocumentNamespace(declaredPath);

    if (
        actualNamespace !== MetadataDocumentNamespaces.NORMAL ||
        declaredPathNamespace !== MetadataDocumentNamespaces.NORMAL
    ) {
        if (actualNamespace === declaredPathNamespace) {
            return {
                status: MetadataDocumentIdentityStatuses.EXCLUDED,
                actualDocumentId,
                declaredPath,
                namespace: actualNamespace as Exclude<MetadataDocumentNamespace, "normal">,
            };
        }
        return {
            status: MetadataDocumentIdentityStatuses.UNRESOLVED,
            diagnostic: {
                reason: OfflineScanUnresolvedReasons.NAMESPACE_MISMATCH,
                actualDocumentId,
                declaredPath,
                actualNamespace,
                declaredPathNamespace,
            },
        };
    }

    const expectedDocumentId = await host.services.path.path2id(declaredPath);
    if (actualDocumentId !== expectedDocumentId) {
        return {
            status: MetadataDocumentIdentityStatuses.UNRESOLVED,
            diagnostic: {
                reason: OfflineScanUnresolvedReasons.DOCUMENT_ID_MISMATCH,
                actualDocumentId,
                declaredPath,
                expectedDocumentId,
                actualNamespace,
                declaredPathNamespace,
            },
        };
    }
    return {
        status: MetadataDocumentIdentityStatuses.CONSISTENT,
        actualDocumentId,
        declaredPath,
        expectedDocumentId,
    };
}

type MetadataIdentityObservation = {
    doc: MetaEntry;
    inspection: MetadataDocumentIdentityInspection;
};

type MetadataTargetRow = {
    key: string;
    error?: string;
    value?: { rev?: string; deleted?: boolean };
    doc?: AnyEntry | null;
};

function stableValue(value: unknown): unknown {
    if (Array.isArray(value)) return value.map(stableValue);
    if (value === null || typeof value !== "object") return value;
    return Object.fromEntries(
        Object.entries(value as Record<string, unknown>)
            .filter(([, item]) => item !== undefined)
            .sort(([left], [right]) => left.localeCompare(right))
            .map(([key, item]) => [key, stableValue(item)])
    );
}

function logicalMetadataPayload(doc: MetaEntry): unknown {
    return stableValue({
        path: doc.path,
        ctime: doc.ctime,
        mtime: doc.mtime,
        size: doc.size,
        type: doc.type,
        children: [...doc.children],
        eden: doc.eden ?? {},
        deleted: Boolean(doc.deleted || doc._deleted),
    });
}

function isExactMetadataCopy(source: MetaEntry, target: MetaEntry): boolean {
    return JSON.stringify(logicalMetadataPayload(source)) === JSON.stringify(logicalMetadataPayload(target));
}

/**
 * Enumerate Metadata from its actual local document IDs and report only the
 * entries which ordinary path-based inspection cannot address.
 *
 * Path-addressed file inspection cannot discover a document whose stored path
 * derives a different ID. The report therefore provides the evidence needed
 * by an existing host-owned repair inspector without adding a batch-repair
 * policy to the scanner.
 */
export async function inspectMetadataDocumentIdentities(
    host: NecessaryServices<"path" | "database" | "setting" | "vault", never>
): Promise<MetadataDocumentIdentityIssue[]> {
    const observations: MetadataIdentityObservation[] = [];
    for await (const doc of host.services.database.localDatabase.findAllNormalDocs({ conflicts: true }) || []) {
        if (!isMetaEntry(doc)) continue;
        const inspection = await inspectMetadataDocumentIdentity(host, doc);
        observations.push({ doc, inspection });
    }

    const expectedTargetIds = unique(
        observations.flatMap(({ inspection }) => {
            if (inspection.status !== MetadataDocumentIdentityStatuses.UNRESOLVED) return [];
            const { diagnostic } = inspection;
            if (
                diagnostic.reason !== OfflineScanUnresolvedReasons.DOCUMENT_ID_MISMATCH ||
                diagnostic.expectedDocumentId === undefined
            ) {
                return [];
            }
            return [diagnostic.expectedDocumentId];
        })
    );
    const targetRows = new Map<string, MetadataTargetRow>();
    if (expectedTargetIds.length > 0) {
        const result = await host.services.database.localDatabase.allDocsRaw({
            keys: expectedTargetIds,
            include_docs: true,
            conflicts: true,
        });
        for (const row of result.rows as MetadataTargetRow[]) targetRows.set(row.key, row);
    }

    const settings = host.services.setting.currentSettings();
    const observationsByDocumentId = new Map(observations.map((observation) => [observation.doc._id, observation]));
    const pathClaims = new Map<string, Set<DocumentID>>();
    const targetClaims = new Map<DocumentID, Set<DocumentID>>();
    for (const { doc, inspection } of observations) {
        const declaredPath =
            inspection.status === MetadataDocumentIdentityStatuses.UNRESOLVED
                ? inspection.diagnostic.declaredPath
                : inspection.declaredPath;
        const declaredNamespace = getMetadataDocumentNamespace(declaredPath);
        if (declaredNamespace === MetadataDocumentNamespaces.NORMAL) {
            const key = convertCase(settings, declaredPath);
            const claims = pathClaims.get(key) ?? new Set<DocumentID>();
            claims.add(doc._id);
            pathClaims.set(key, claims);
        }
        if (
            inspection.status === MetadataDocumentIdentityStatuses.UNRESOLVED &&
            inspection.diagnostic.reason === OfflineScanUnresolvedReasons.DOCUMENT_ID_MISMATCH &&
            inspection.diagnostic.expectedDocumentId !== undefined
        ) {
            const claims = targetClaims.get(inspection.diagnostic.expectedDocumentId) ?? new Set<DocumentID>();
            claims.add(doc._id);
            targetClaims.set(inspection.diagnostic.expectedDocumentId, claims);
        }
    }

    const entries: MetadataDocumentIdentityIssue[] = [];
    for (const { doc, inspection } of observations) {
        if (inspection.status !== MetadataDocumentIdentityStatuses.UNRESOLVED) continue;
        const { diagnostic } = inspection;
        let repairAvailable = false;
        let targetAlreadyPresent = false;
        let ordinaryPathAvailable = false;
        if (
            diagnostic.reason === OfflineScanUnresolvedReasons.DOCUMENT_ID_MISMATCH &&
            diagnostic.expectedDocumentId !== undefined
        ) {
            const expectedDocumentId = diagnostic.expectedDocumentId;
            const normalisedPath = convertCase(settings, diagnostic.declaredPath);
            const targetObservation = observationsByDocumentId.get(expectedDocumentId);
            const targetPath =
                targetObservation?.inspection.status === MetadataDocumentIdentityStatuses.CONSISTENT
                    ? targetObservation.inspection.declaredPath
                    : undefined;
            ordinaryPathAvailable =
                targetPath !== undefined &&
                convertCase(settings, targetPath) === normalisedPath &&
                host.services.vault.isValidPath(targetPath) &&
                !shouldBeIgnored(targetPath) &&
                (await host.services.vault.isTargetFile(targetPath));
            const row = targetRows.get(expectedDocumentId);
            const target = row?.doc;
            const targetMetadata = target && isMetaEntry(target) ? target : undefined;
            targetAlreadyPresent = Boolean(targetMetadata && isExactMetadataCopy(doc, targetMetadata));
            const targetIsAvailable =
                !row ||
                row.error === "not_found" ||
                (targetAlreadyPresent &&
                    !row?.value?.deleted &&
                    !targetMetadata?._deleted &&
                    !targetMetadata?.deleted &&
                    (targetMetadata?._conflicts?.length ?? 0) === 0);
            const samePathClaims = pathClaims.get(normalisedPath) ?? new Set<DocumentID>();
            const permittedExactPair =
                targetAlreadyPresent &&
                samePathClaims.size === 2 &&
                samePathClaims.has(doc._id) &&
                samePathClaims.has(expectedDocumentId);
            const pathIsUnambiguous = samePathClaims.size === 1 || permittedExactPair;
            const targetIsUnambiguous = (targetClaims.get(expectedDocumentId)?.size ?? 0) === 1;
            repairAvailable =
                Boolean(doc._rev) &&
                !doc.deleted &&
                !doc._deleted &&
                (doc._conflicts?.length ?? 0) === 0 &&
                host.services.vault.isValidPath(diagnostic.declaredPath) &&
                (await host.services.vault.isTargetFile(diagnostic.declaredPath)) &&
                pathIsUnambiguous &&
                targetIsUnambiguous &&
                targetIsAvailable;
        }
        entries.push({
            inspection,
            sourceRevision: doc._rev ?? null,
            logicallyDeleted: Boolean(doc.deleted || doc._deleted),
            conflictRevisions: [...(doc._conflicts ?? [])],
            repairAvailable,
            targetAlreadyPresent,
            ordinaryPathAvailable,
        });
    }
    return entries;
}

function cloneEden(eden: MetaEntry["eden"]): MetaEntry["eden"] {
    return Object.fromEntries(
        Object.entries(eden ?? {}).map(([id, chunk]) => [id, { data: chunk.data, epoch: chunk.epoch }])
    ) as MetaEntry["eden"];
}

function createReaddressedMetadata(source: MetaEntry, expectedDocumentId: DocumentID): MetaEntry {
    return {
        _id: expectedDocumentId,
        path: source.path,
        ctime: source.ctime,
        mtime: source.mtime,
        size: source.size,
        type: source.type,
        children: [...source.children],
        eden: cloneEden(source.eden),
        ...(source.deleted === undefined ? {} : { deleted: source.deleted }),
    } as MetaEntry;
}

async function serializedByMetadataDocumentIds<T>(
    documentIds: readonly DocumentID[],
    callback: () => Promise<T>
): Promise<T> {
    const lockKeys = [...new Set(documentIds)].sort().map((documentId) => `processFileEvent-${documentId}`);
    const acquire = async (index: number): Promise<T> => {
        const key = lockKeys[index];
        if (key === undefined) return await callback();
        return await serialized(key, () => acquire(index + 1));
    };
    return await acquire(0);
}

function findRepairEntry(
    entries: readonly MetadataDocumentIdentityIssue[],
    actualDocumentId: DocumentID
): MetadataDocumentIdentityIssue | undefined {
    return entries.find(({ inspection }) => inspection.diagnostic.actualDocumentId === actualDocumentId);
}

/**
 * Repair one previously inspected normal-file Metadata identity.
 *
 * The request identifies the exact source revision which the operator
 * approved. Every precondition is inspected again under the same ordered
 * document locks as file-event handling. The target is created and verified
 * before the source receives a hard tombstone. If interruption leaves that
 * exact target in place, the same single-entry action can safely be repeated.
 */
export async function repairMetadataDocumentIdentity(
    host: NecessaryServices<"path" | "database" | "setting" | "vault" | "keyValueDB", never>,
    request: MetadataDocumentRepairRequest
): Promise<MetadataDocumentRepairResult> {
    const baseResult = {
        actualDocumentId: request.actualDocumentId,
        expectedDocumentId: request.expectedDocumentId,
        sourceRevision: request.sourceRevision,
        targetCreated: false,
    };

    return await serializedByMetadataDocumentIds(
        [request.actualDocumentId, request.expectedDocumentId],
        async (): Promise<MetadataDocumentRepairResult> => {
            let targetCreated = false;
            try {
                const entries = await inspectMetadataDocumentIdentities(host);
                const entry = findRepairEntry(entries, request.actualDocumentId);
                if (
                    !entry ||
                    entry.sourceRevision !== request.sourceRevision ||
                    entry.inspection.diagnostic.reason !== OfflineScanUnresolvedReasons.DOCUMENT_ID_MISMATCH ||
                    entry.inspection.diagnostic.expectedDocumentId !== request.expectedDocumentId
                ) {
                    return {
                        ...baseResult,
                        status: MetadataDocumentRepairResults.STALE,
                        message: "The inspected source revision or expected document ID has changed.",
                    };
                }

                if (!entry.repairAvailable) {
                    return {
                        ...baseResult,
                        status: MetadataDocumentRepairResults.BLOCKED,
                        message: "The source no longer satisfies the repair preconditions.",
                    };
                }

                const source = await host.services.database.localDatabase.getRaw<MetaEntry>(request.actualDocumentId, {
                    rev: request.sourceRevision,
                    conflicts: true,
                });
                if (!isMetaEntry(source) || source._rev !== request.sourceRevision) {
                    return {
                        ...baseResult,
                        status: MetadataDocumentRepairResults.STALE,
                        message: "The source revision changed during repair validation.",
                    };
                }

                await clearOfflineScannerLastSeen(host, entry.inspection.diagnostic.declaredPath);

                if (!entry.targetAlreadyPresent) {
                    await host.services.database.localDatabase.putRaw(
                        createReaddressedMetadata(source, request.expectedDocumentId)
                    );
                    targetCreated = true;
                }

                const target = await host.services.database.localDatabase.getRaw<MetaEntry>(
                    request.expectedDocumentId,
                    { conflicts: true }
                );
                if (
                    !isMetaEntry(target) ||
                    target.deleted ||
                    target._deleted ||
                    (target._conflicts?.length ?? 0) > 0 ||
                    !isExactMetadataCopy(source, target)
                ) {
                    return {
                        ...baseResult,
                        targetCreated,
                        status: MetadataDocumentRepairResults.FAILED,
                        message: "The repair target could not be verified as an exact local copy.",
                    };
                }

                await host.services.database.localDatabase.removeRaw(request.actualDocumentId, request.sourceRevision);
                return {
                    ...baseResult,
                    targetCreated,
                    status: MetadataDocumentRepairResults.COMPLETED,
                };
            } catch (error) {
                return {
                    ...baseResult,
                    targetCreated,
                    status: MetadataDocumentRepairResults.FAILED,
                    message: error instanceof Error ? error.message : `${error}`,
                };
            }
        }
    );
}

/**
 * Collect deleted files that have expired according to retention policy.
 * @param host Services container
 * @param log Logging function
 * @returns Array of expired deletion history
 */
export async function collectDeletedFiles(
    host: NecessaryServices<"setting" | "database" | "path", never>,
    log: LogFunction
): Promise<void> {
    const limitDays = host.services.setting.currentSettings().automaticallyDeleteMetadataOfDeletedFiles;
    if (limitDays <= 0) return;
    log(`Checking expired file history`);
    const limit = Date.now() - 86400 * 1000 * limitDays;
    const notes: {
        path: FilePathWithPrefix;
        mtime: number;
        ttl: number;
        doc: PouchDB.Core.ExistingDocument<EntryDoc & PouchDB.Core.AllDocsMeta>;
    }[] = [];
    for await (const doc of host.services.database.localDatabase.findAllDocs({ conflicts: true })) {
        if (isAnyNote(doc)) {
            if (doc.deleted && doc.mtime - limit < 0) {
                if (isMetaEntry(doc)) {
                    const identity = await inspectMetadataDocumentIdentity(host, doc);
                    if (identity.status === MetadataDocumentIdentityStatuses.UNRESOLVED) {
                        log(
                            `Expired deletion history has an unresolved Metadata identity and will be left unchanged: ${identity.diagnostic.declaredPath} (${identity.diagnostic.reason})`,
                            LOG_LEVEL_INFO
                        );
                        continue;
                    }
                }
                notes.push({
                    path: doc.path,
                    mtime: doc.mtime,
                    ttl: (doc.mtime - limit) / 1000 / 86400,
                    doc: doc,
                });
            }
        }
    }
    if (notes.length === 0) {
        log("There are no old documents");
        log(`Checking expired file history done`);
        return;
    }
    for (const v of notes) {
        log(`Deletion history expired: ${v.path}`);
        const delDoc = v.doc;
        delDoc._deleted = true;
        await host.services.database.localDatabase.putRaw(delDoc);
    }
    log(`Checking expired file history done`);
}

/**
 * Get the file path from a meta entry.
 * This is a helper function to extract path from various document types.
 * @param doc Meta entry document
 * @returns Path string
 */
export function getPathFromEntry(host: NecessaryServices<"path", never>, doc: MetaEntry): FilePathWithPrefix {
    const path = host.services.path.getPath(doc);
    return path;
}

/**
 * What one scan invocation hands over for another attempt at the pairs which failed.
 *
 * `reflections` go to the host's replication result queue, `storageEvents` to its storage event queue.
 */
export interface ScanRetries {
    /** Database entries which could not be written to storage. */
    reflections: MetaEntry[];
    /** Storage files and deletions which could not be stored into the database, as storage events to revalidate. */
    storageEvents: FileEvent[];
}

/**
 * Reflect a database entry to storage, and keep the entry in `retries` when that fails.
 *
 * A failure is kept whether the reflection returns false or throws; an error still reaches the caller, which records
 * the pair as failed.
 */
async function reflectEntryToStorage(
    reflect: () => Promise<boolean>,
    doc: MetaEntry,
    retries?: ScanRetries
): Promise<boolean> {
    let reflected = false;
    try {
        reflected = await reflect();
        return reflected;
    } finally {
        if (!reflected) retries?.reflections.push(doc);
    }
}

/**
 * Store a storage file into the database, and keep it in `retries` as a storage change when that throws.
 *
 * The store takes the lock of the storage events of the file, so it never branches beside a storage event which
 * stores the same file meanwhile. The error still reaches the caller, which records the pair as failed.
 */
async function storeStorageFile(
    host: NecessaryServices<never, "fileHandler">,
    file: UXFileInfoStub,
    retries?: ScanRetries
): Promise<void> {
    try {
        if (!(await host.serviceModules.fileHandler.storeFileToDBUnderFileEventLock(file))) {
            throw new Error(`Could not store ${file.path} during the offline scan`);
        }
    } catch (ex) {
        retries?.storageEvents.push({ type: "CHANGED", file, revalidate: true });
        throw ex;
    }
}

/**
 * Synchronise a single file between database and storage based on freshness comparison.
 * @param host Services container
 * @param log Logging function
 * @param file Storage file information
 * @param doc Database entry
 * @param retries Receives what failed, for another attempt
 */
export async function syncFileBetweenDBandStorage(
    host: NecessaryServices<"setting" | "vault" | "path", "storageAccess" | "fileHandler">,
    log: LogFunction,
    file: UXFileInfoStub,
    doc: MetaEntry,
    retries?: ScanRetries
): Promise<FilePairProcessResult> {
    const docPath = getPathFromEntry(host, doc);
    if (!doc) {
        throw new Error(`Missing doc:${docPath}`);
    }

    let compareResult = host.services.path.compareFileFreshness(file, doc);
    if (compareResult === EVEN && typeof doc.size === "number" && file.stat.size !== doc.size) {
        // Modification times are compared at a 2-second resolution. A write which reaches storage
        // shortly after the file was read leaves different content under an equal mtime, so the
        // sizes decide. Equal times tell nothing about which side is newer, so storage is stored
        // only where that cannot lose anything: content in storage while the entry records none.
        // Every other mismatch takes the database path without force, which preserves local content
        // as a conflicted revision instead of replacing a complete entry with a shorter local file.
        log(`STORAGE <> DB : ${file.path} differs in size under the same modification time`);
        // An entry of size zero is also what another device records when the user deliberately empties a file.
        // Storing local content over it would undo that emptying without raising a conflict. Content which
        // reached storage after the file was stored while empty is the newer side; content the entry was
        // emptied after is not. The raw times decide that, even though they compare as equal at two seconds.
        if (file.stat.size > 0 && doc.size === 0 && file.stat.mtime > doc.mtime) {
            compareResult = BASE_IS_NEW;
        } else if (!host.services.setting.currentSettings().writeDocumentsIfConflicted) {
            compareResult = TARGET_IS_NEW;
        }
        // Otherwise the pair is left as it is. Configured to write regardless of conflicts, the database path
        // would replace the local file without preserving it, which is worse than leaving the mismatch to the
        // next real change.
    }
    switch (compareResult) {
        case BASE_IS_NEW:
            if (!host.services.vault.isFileSizeTooLarge(file.stat.size)) {
                log("STORAGE -> DB :" + file.path);
                await storeStorageFile(host, file, retries);
                return FilePairProcessResults.COMPLETED;
            } else {
                log(
                    `STORAGE -> DB : ${file.path} has been skipped due to file size exceeding the limit`,
                    LOG_LEVEL_NOTICE
                );
                return FilePairProcessResults.SKIPPED;
            }
        case TARGET_IS_NEW:
            if (!host.services.vault.isFileSizeTooLarge(doc.size)) {
                log("STORAGE <- DB :" + docPath);
                if (
                    await reflectEntryToStorage(
                        () => host.serviceModules.fileHandler.dbToStorage(doc, stripAllPrefixes(docPath), false),
                        doc,
                        retries
                    )
                ) {
                    host.services.context.events.emitEvent("event-file-changed", {
                        file: file.path,
                        automated: true,
                    });
                    return FilePairProcessResults.COMPLETED;
                } else {
                    log(`STORAGE <- DB : Cloud not read ${file.path}, possibly deleted`, LOG_LEVEL_NOTICE);
                    return FilePairProcessResults.FAILED;
                }
            } else {
                log(
                    `STORAGE <- DB : ${file.path} has been skipped due to file size exceeding the limit`,
                    LOG_LEVEL_NOTICE
                );
                return FilePairProcessResults.SKIPPED;
            }
        case EVEN:
            log("STORAGE == DB :" + file.path + "", LOG_LEVEL_DEBUG);
            return FilePairProcessResults.COMPLETED;
        default:
            log("STORAGE ?? DB :" + file.path + " Something got weird");
            return FilePairProcessResults.FAILED;
    }
}

export function canProceedScan(
    host: NecessaryServices<"keyValueDB" | "setting", never>,
    errorManager: UnresolvedErrorManager,
    log: LogFunction,
    showingNotice: boolean = false,
    ignoreSuspending: boolean = false
): boolean {
    // const isInitialized = (await host.services.keyValueDB.kvDB.get("initialized")) || false;

    const settings = host.services.setting.currentSettings();

    // Check if LiveSync is configured
    const ERR_NOT_CONFIGURED =
        "LiveSync is not configured yet. Synchronising between the storage and the local database is now prevented.";
    if (!settings.isConfigured) {
        errorManager.showError(ERR_NOT_CONFIGURED, showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO);
        return false;
    }
    errorManager.clearError(ERR_NOT_CONFIGURED);

    // Check if file watching is suspended
    const ERR_SUSPENDING =
        "Now suspending file watching. Synchronising between the storage and the local database is now prevented.";
    if (!ignoreSuspending && settings.suspendFileWatching) {
        errorManager.showError(ERR_SUSPENDING, showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO);
        return false;
    }
    errorManager.clearError(ERR_SUSPENDING);

    // Check if in remediation mode
    const MSG_IN_REMEDIATION = `Started in remediation Mode! (Max mtime for reflect events is set). Synchronising between the storage and the local database is now prevented.`;
    if (isRemediationModeActive(settings)) {
        errorManager.showError(MSG_IN_REMEDIATION, LOG_LEVEL_NOTICE);
        return false;
    }
    errorManager.clearError(MSG_IN_REMEDIATION);
    return true;
}

/**
 * Convert file path to lower case if the settings indicate that filename case should be handled insensitively.
 * @param settings
 * @param path
 * @returns
 */
export function convertCase<T extends FilePathWithPrefix>(
    settings: ObsidianLiveSyncSettings,
    path: T
): FilePathWithPrefixLC {
    if (settings.handleFilenameCaseSensitive) {
        return path as FilePathWithPrefixLC;
    }
    return (path as string).toLowerCase() as FilePathWithPrefixLC;
}

export async function collectFilesOnStorage(
    host: NecessaryServices<"vault", "storageAccess">,
    settings: ObsidianLiveSyncSettings,
    log: LogFunction
) {
    log("Collecting local files on the storage", LOG_LEVEL_VERBOSE);
    const filesStorageSrc = await host.serviceModules.storageAccess.getFiles();

    const _filesStorage: UXFileInfoStub[] = [];

    for (const f of filesStorageSrc) {
        if (getEarlyReplication(host)?.mayContinue === false) throw new EarlyScanInterruptedError();
        if (shouldBeIgnored(f.path)) continue;
        if (await host.services.vault.isTargetFile(f.path)) {
            _filesStorage.push(f);
        }
    }

    const storageFileNameMap = Object.fromEntries(_filesStorage.map((e) => [e.path, e]));

    const storageFileNames = Object.keys(storageFileNameMap) as FilePathWithPrefix[];

    const storageFileNameCapsPair = storageFileNames.map((e) => [e, convertCase(settings, e)]);

    const storageFileNameCI2CS = Object.fromEntries(storageFileNameCapsPair.map((e) => [e[1], e[0]])) as Record<
        FilePathWithPrefixLC,
        FilePathWithPrefix
    >;
    return { storageFileNameMap, storageFileNames, storageFileNameCI2CS };
}

export async function collectDatabaseFiles(
    host: NecessaryServices<"database" | "vault" | "path", never>,
    settings: ObsidianLiveSyncSettings,
    log: LogFunction,
    showingNotice: boolean
) {
    log("Collecting local files on the DB", LOG_LEVEL_VERBOSE);
    const _DBEntries: MetaEntry[] = [];
    const unresolvedFileNamesLC = new Set<FilePathWithPrefixLC>();
    const resolvableFileNamesLC = new Set<FilePathWithPrefixLC>();
    let count = 0;
    let identityMs = 0;
    // Fetch all documents from the database (including conflicts to prevent overwriting).
    for await (const doc of host.services.database.localDatabase.findAllNormalDocs({ conflicts: true }) || []) {
        if (getEarlyReplication(host)?.mayContinue === false) throw new EarlyScanInterruptedError();
        count++;
        if (count % 1000 === 0)
            log(
                `Collecting local files on the DB: ${count}`,
                showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_VERBOSE,
                "syncAll"
            );
        if (!isMetaEntry(doc)) {
            const documentId = (doc as unknown as { _id?: string })._id ?? "unknown";
            log(`Invalid Metadata entry: ${documentId}`, LOG_LEVEL_INFO);
            continue;
        }
        const sampleIdentity = count % 128 === 1;
        const identityStarted = sampleIdentity ? Date.now() : 0;
        const identity = await inspectMetadataDocumentIdentity(host, doc);
        if (sampleIdentity) identityMs += Date.now() - identityStarted;
        if (identity.status === MetadataDocumentIdentityStatuses.EXCLUDED) {
            continue;
        }
        if (identity.status === MetadataDocumentIdentityStatuses.UNRESOLVED) {
            const { diagnostic } = identity;
            const unresolvedKey = convertCase(settings, stripAllPrefixes(diagnostic.declaredPath));
            unresolvedFileNamesLC.add(unresolvedKey);
            log(
                `Metadata identity is unresolved and will be left unchanged: ${diagnostic.declaredPath} (${diagnostic.reason})`,
                LOG_LEVEL_INFO
            );
            continue;
        }
        const path = identity.declaredPath;

        if (
            host.services.vault.isValidPath(path) &&
            !shouldBeIgnored(path) &&
            (await host.services.vault.isTargetFile(path))
        ) {
            _DBEntries.push(doc);
            resolvableFileNamesLC.add(convertCase(settings, stripAllPrefixes(path)));
        }
    }

    log(`Metadataidentiteter: ${count} poster, ${identityMs} ms i samplade kontroller`, LOG_LEVEL_VERBOSE);
    const databaseFileNameMap = Object.fromEntries(_DBEntries.map((e) => [getPathFromEntry(host, e), e])) as Record<
        FilePathWithPrefix,
        MetaEntry
    >;
    const databaseFileNames = Object.keys(databaseFileNameMap) as FilePathWithPrefix[];
    const databaseFileNameCapsPair = databaseFileNames.map((e) => [e, convertCase(settings, e)] as const);
    const databaseFileNameCI2CS = Object.fromEntries(databaseFileNameCapsPair.map((e) => [e[1], e[0]])) as Record<
        FilePathWithPrefixLC,
        FilePathWithPrefix
    >;

    // A stale enumerated document must not suppress the established path-based
    // resolution flow. Quarantine the storage path only when no consistent,
    // selected Metadata entry can represent that logical path.
    const quarantinedFileNamesLC = new Set(
        [...unresolvedFileNamesLC].filter((path) => !resolvableFileNamesLC.has(path))
    );
    return {
        databaseFileNameMap,
        databaseFileNames,
        databaseFileNameCI2CS,
        quarantinedFileNamesLC,
    };
}

export async function updateToDatabase(
    host: NecessaryServices<"vault", "fileHandler">,
    log: LogFunction,
    logLevel: LOG_LEVEL,
    file: UXFileInfoStub,
    retries?: ScanRetries
): Promise<FilePairProcessResult> {
    if (!host.services.vault.isFileSizeTooLarge(file.stat.size)) {
        const path = file.path;
        await storeStorageFile(host, file, retries);
        host.services.context.events.emitEvent("event-file-changed", { file: path, automated: true });
        return FilePairProcessResults.COMPLETED;
    } else {
        log(`UPDATE DATABASE: ${file.path} has been skipped due to file size exceeding the limit`, logLevel);
        return FilePairProcessResults.SKIPPED;
    }
}

export async function updateToStorage(
    host: NecessaryServices<"vault" | "path", "fileHandler">,
    log: LogFunction,
    logLevel: LOG_LEVEL,
    w: MetaEntry,
    retries?: ScanRetries
): Promise<FilePairProcessResult> {
    // Exists in database but not in storage.
    const path = getPathFromEntry(host, w);
    if (w && !(w.deleted || w._deleted)) {
        if (!host.services.vault.isFileSizeTooLarge(w.size)) {
            // Prevent applying the conflicted state to the storage.
            if ((w._conflicts?.length ?? 0) > 0) {
                log(`UPDATE STORAGE: ${path} has conflicts. skipped (x)`, LOG_LEVEL_INFO);
                return FilePairProcessResults.SKIPPED;
            }
            const reflected = await reflectEntryToStorage(
                () => host.serviceModules.fileHandler.dbToStorage(path, null, true),
                w,
                retries
            );
            // Keep a failed reflection retryable. Treating it as success would let
            // the caller persist the database mtime as a locally observed file and
            // a later newer-wins scan could misclassify the missing file as deleted.
            if (!reflected) return FilePairProcessResults.FAILED;
            host.services.context.events.emitEvent("event-file-changed", {
                file: path,
                automated: true,
            });
            log(`Check or pull from db:${path} OK`);
            return FilePairProcessResults.COMPLETED;
        } else {
            log(`UPDATE STORAGE: ${path} has been skipped due to file size exceeding the limit`, logLevel);
            return FilePairProcessResults.SKIPPED;
        }
    } else if (w) {
        log(`Deletion history skipped: ${path}`, LOG_LEVEL_VERBOSE);
        return FilePairProcessResults.SKIPPED;
    } else {
        log(`entry not found: ${path}`);
        return FilePairProcessResults.FAILED;
    }
}

export async function syncStorageAndDatabase(
    host: NecessaryServices<"setting" | "vault" | "path", "storageAccess" | "fileHandler">,
    log: LogFunction,
    file: UXFileInfoStub,
    logLevel: LOG_LEVEL,
    doc: MetaEntry,
    retries?: ScanRetries
): Promise<FilePairProcessResult> {
    // Prevent applying the conflicted state to the storage.
    if ((doc._conflicts?.length ?? 0) > 0) {
        log(`SYNC DATABASE AND STORAGE: ${file.path} has conflicts. skipped`, LOG_LEVEL_INFO);
        return FilePairProcessResults.SKIPPED;
    }
    if (!host.services.vault.isFileSizeTooLarge(file.stat.size) && !host.services.vault.isFileSizeTooLarge(doc.size)) {
        return await syncFileBetweenDBandStorage(host, log, file, doc, retries);
    } else {
        log(
            `SYNC DATABASE AND STORAGE: ${getPathFromEntry(host, doc)} has been skipped due to file size exceeding the limit`,
            logLevel
        );
        return FilePairProcessResults.SKIPPED;
    }
}

export const FullScanModes = {
    // SAFE: "safe",
    DB_APPLY: "db-apply",
    NEWER_WINS: "newer-wins",
    // STORAGE_ONLY: "local-only",
} as const;

export const ExtraOnRemote = {
    /**
     * Delete database entries if they are missing on storage.
     */
    DELETE_LOCAL_MISSING: "delete-local-missing",
    /**
     * Apply changes from database to storage.
     */
    // APPEND_DB_ONLY: "append-db-only",
} as const;
export const ExtraOnLocal = {
    /**
     * Delete local files if they were deleted on database.
     */
    DELETE_DB_DELETED: "delete-db-deleted",
    /**
     * Delete local files if they are missing on database or were deleted on database.
     */
    DELETE_DB_MISSING: "delete-db-missing",
    /**
     * Merge local files to database
     */
    APPEND_STORAGE_ONLY: "append-storage-only",
} as const;

export interface FullScanOptions {
    mode: FullScanMode;
    extraOnLocal?: (typeof ExtraOnLocal)[keyof typeof ExtraOnLocal];
    extraOnRemote?: (typeof ExtraOnRemote)[keyof typeof ExtraOnRemote];
    omitEvents?: boolean;
    showingNotice?: boolean;
    ignoreSuspending?: boolean;
    /**
     * Receives what this scan invocation found, once it has returned its aggregate result. The invocation clears it
     * first, so an object reused from an earlier scan never reports that scan.
     */
    outcome?: VaultScanOutcome;
}

/** Clear what an earlier scan reported in `outcome`, before another scan reports in it. */
export function clearVaultScanOutcome(outcome: VaultScanOutcome | undefined): void {
    if (!outcome) return;
    delete outcome.failedPairs;
    delete outcome.interrupted;
    delete outcome.queuedForReflection;
    delete outcome.queuedAsStorageEvents;
}

export type FullScanMode = (typeof FullScanModes)[keyof typeof FullScanModes];
type FilePair =
    | { file: UXFileInfoStub; doc: MetaEntry }
    | { file: undefined; doc: MetaEntry }
    | { file: UXFileInfoStub; doc: undefined };
type FilePairState = "storage-only" | "db-only" | "db-only-deleted" | "both" | "both-db-deleted";

type FilePairAction = "update-db" | "update-storage" | "sync-newer" | "delete-local" | "delete-db" | "skip";

function isDeletedEntry(entry: MetaEntry): boolean {
    return entry.deleted || entry._deleted || false;
}

export function getFilePairState(pair: FilePair): FilePairState {
    const { file, doc } = pair;
    if (file && doc) {
        return isDeletedEntry(doc) ? "both-db-deleted" : "both";
    }
    if (file) {
        return "storage-only";
    }
    if (doc) {
        return isDeletedEntry(doc) ? "db-only-deleted" : "db-only";
    }
    throw new Error("Corrupted file pair");
}

function shouldDeleteLocalWhenRemoteMissing(options: FullScanOptions): boolean {
    return (
        options.extraOnRemote === ExtraOnRemote.DELETE_LOCAL_MISSING ||
        options.extraOnLocal === ExtraOnLocal.DELETE_DB_MISSING
    );
}

function shouldDeleteLocalWhenRemoteDeleted(options: FullScanOptions): boolean {
    return (
        options.extraOnRemote === ExtraOnRemote.DELETE_LOCAL_MISSING ||
        options.extraOnLocal === ExtraOnLocal.DELETE_DB_DELETED ||
        options.extraOnLocal === ExtraOnLocal.DELETE_DB_MISSING
    );
}

/**
 * Determine the action to be taken for a file pair based on its state and the selected scan options.
 */
export function resolveFilePairAction(state: FilePairState, options: FullScanOptions): FilePairAction {
    switch (options.mode) {
        case FullScanModes.DB_APPLY:
            switch (state) {
                case "both":
                case "db-only":
                    return "update-storage";
                case "storage-only":
                    return shouldDeleteLocalWhenRemoteMissing(options) ? "delete-local" : "skip";
                case "both-db-deleted":
                    return shouldDeleteLocalWhenRemoteDeleted(options) ? "delete-local" : "skip";
                case "db-only-deleted":
                    return "skip";
            }
            break;
        case FullScanModes.NEWER_WINS:
            switch (state) {
                case "both":
                    return "sync-newer";
                case "storage-only":
                    return shouldDeleteLocalWhenRemoteMissing(options) ? "delete-local" : "update-db";
                case "db-only":
                    return "update-storage";
                case "both-db-deleted":
                    if (shouldDeleteLocalWhenRemoteDeleted(options)) {
                        return "delete-local";
                    }
                    return options.extraOnLocal === ExtraOnLocal.APPEND_STORAGE_ONLY ? "update-db" : "skip";
                case "db-only-deleted":
                    return "skip";
            }
            break;
    }
    return "skip";
}

/**
 * Process a single file pair based on the determined action from the file pair state and scan options.
 */
async function processFilePair(
    host: NecessaryServices<"setting" | "vault" | "path" | "keyValueDB", "storageAccess" | "fileHandler">,
    log: LogFunction,
    pair: FilePair,
    options: FullScanOptions,
    retries?: ScanRetries
): Promise<FilePairProcessResult> {
    const { file, doc } = pair;
    const canonicalPath = doc ? getPathFromEntry(host, doc) : file?.path;
    if (!canonicalPath) {
        throw new Error("Corrupted file pair");
    }
    const path = canonicalPath;
    const fileMapKey = convertCase(host.services.setting.currentSettings(), canonicalPath);

    if (file) {
        updateFileMTimeInMap(host, fileMapKey, file.stat.mtime);
    }

    if (doc && (doc._conflicts?.length ?? 0) > 0) {
        log(`SKIP ${options.mode}: ${path} has conflicts`, LOG_LEVEL_INFO);
        return FilePairProcessResults.SKIPPED;
    }
    const state = getFilePairState(pair);
    let action = resolveFilePairAction(state, options);

    // If the file existed locally on a previous run and is now missing while DB-only,
    // treat it as an offline local deletion when local mtime is not older than DB mtime.
    let lastSeenMTime: number | undefined;
    if (options.mode === FullScanModes.NEWER_WINS && state === "db-only" && doc) {
        lastSeenMTime = getFileMTimeFromMap(fileMapKey);
        if (lastSeenMTime !== undefined) {
            const recency = compareMTime(lastSeenMTime, doc.mtime);
            if (recency === BASE_IS_NEW || recency === EVEN) {
                action = "delete-db";
                log(`NEWER_WINS: Treating missing local file as deletion (${path})`, LOG_LEVEL_VERBOSE);
            }
        }
    }

    try {
        switch (action) {
            case "update-db":
                if (!file) {
                    throw new Error(`Missing storage file for ${path}`);
                }
                return await updateToDatabase(host, log, LOG_LEVEL_INFO, file, retries);
            case "update-storage":
                if (!doc) {
                    throw new Error(`Missing database entry for ${path}`);
                }
                const updateStorageResult = await updateToStorage(host, log, LOG_LEVEL_INFO, doc, retries);
                if (updateStorageResult === FilePairProcessResults.COMPLETED) {
                    updateFileMTimeInMap(host, fileMapKey, doc.mtime);
                }
                return updateStorageResult;
            case "sync-newer":
                if (!file || !doc) {
                    throw new Error(`Cannot compare freshness for ${path}`);
                }
                const syncResult = await syncStorageAndDatabase(host, log, file, LOG_LEVEL_INFO, doc, retries);
                if (syncResult === FilePairProcessResults.COMPLETED) {
                    updateFileMTimeInMap(host, fileMapKey, Math.max(file.stat.mtime, doc.mtime));
                }
                return syncResult;
            case "delete-local":
                if (!file) {
                    log(`DELETE LOCAL: ${path} is already absent from storage`, LOG_LEVEL_VERBOSE);
                    return FilePairProcessResults.COMPLETED;
                }
                log(`DELETE LOCAL: ${file.path}`, LOG_LEVEL_INFO);
                await host.serviceModules.storageAccess.delete(file.path, true);
                fileMaps.delete(fileMapKey);
                saveFileStatus(host);
                return FilePairProcessResults.COMPLETED;
            case "delete-db": {
                if (!doc) {
                    throw new Error(`Missing database entry for ${path}`);
                }
                log(`DELETE DATABASE: ${path}`, LOG_LEVEL_INFO);
                // deleteFileFromDB returns false when nothing was deleted, but the return
                // value was ignored and the fileStatusMap last-seen entry was wiped
                // regardless. The next scan then classified the doc as database-only with
                // no last-seen record -> update-storage -> the deleted file was resurrected
                // from the database. Only clear the last-seen record when the database
                // delete actually succeeded.
                let dbDeleted = false;
                try {
                    dbDeleted = await host.serviceModules.fileHandler.deleteFileFromDB(stripAllPrefixes(path));
                } finally {
                    // Queued again as the deletion it is, dated when the file was last seen. It is applied only while
                    // the path is still absent and the deletion is not older than the current revision.
                    if (!dbDeleted) {
                        const deletedPath = stripAllPrefixes(path);
                        const seen = lastSeenMTime ?? doc.mtime;
                        retries?.storageEvents.push({
                            type: "DELETE",
                            file: {
                                name: deletedPath.split("/").pop() ?? deletedPath,
                                path: deletedPath,
                                stat: { ctime: seen, mtime: seen, size: doc.size, type: "file" },
                                deleted: true,
                            },
                            revalidate: true,
                        });
                    }
                }
                if (dbDeleted) {
                    fileMaps.delete(fileMapKey);
                    saveFileStatus(host);
                    return FilePairProcessResults.COMPLETED;
                } else {
                    log(
                        `DELETE DATABASE did not delete ${path}; keeping last-seen record to avoid resurrecting the file`,
                        LOG_LEVEL_NOTICE
                    );
                    return FilePairProcessResults.FAILED;
                }
            }
            case "skip":
                log(`SKIP ${options.mode}: ${path} (${state})`, LOG_LEVEL_VERBOSE);
                return FilePairProcessResults.SKIPPED;
        }
    } catch (ex) {
        log(`Error processing ${path} with action ${action}`, LOG_LEVEL_NOTICE);
        log(ex, LOG_LEVEL_VERBOSE);
        return FilePairProcessResults.FAILED;
    }
}
/** Whether either side of a pair is large enough to be processed on its own. */
function isLargeFilePair(pair: FilePair): boolean {
    return (pair.file?.stat.size ?? 0) >= LARGE_FILE_BYTES || (pair.doc?.size ?? 0) >= LARGE_FILE_BYTES;
}

/** A host whose replication result queue, when it has one, takes the entries a scan could not reflect. */
type OptionalReplicationHost = { services: Partial<Pick<ServiceHub, "replication">> };

/**
 * Hand the failed pairs of one scan over for another attempt, and count what each queue took.
 *
 * Database entries which could not be written to storage go to the host's replication result queue, which writes
 * them once it runs; one whose chunks have not arrived waits there for its own later attempts. Storage files and
 * deletions which could not be stored into the database are queued again as storage events, revalidated against
 * current storage when they run. Whatever a host cannot take, or fails to take, waits for the next full scan. The
 * aggregate result of the scan is not changed by this.
 */
async function queueScanRetries(
    host: OptionalReplicationHost & NecessaryServices<never, "storageAccess">,
    log: LogFunction,
    retries: ScanRetries
): Promise<{ reflections: number; storageEvents: number }> {
    const queued = { reflections: 0, storageEvents: 0 };
    if (retries.reflections.length > 0) {
        let accepted = false;
        try {
            accepted =
                (await host.services.replication?.parseSynchroniseResult(
                    retries.reflections as PouchDB.Core.ExistingDocument<EntryDoc>[]
                )) ?? false;
        } catch (ex) {
            log(ex, LOG_LEVEL_VERBOSE);
        }
        if (accepted) {
            queued.reflections = retries.reflections.length;
            log(
                `${queued.reflections} file(s) which could not be written from the database are queued to be written again`,
                LOG_LEVEL_INFO
            );
        } else {
            log(
                `${retries.reflections.length} file(s) which could not be written from the database could not be queued again; the next full scan tries them`,
                LOG_LEVEL_NOTICE
            );
        }
    }
    if (retries.storageEvents.length > 0) {
        let accepted = false;
        const storageAccess = host.serviceModules.storageAccess;
        if (storageAccess.appendStorageEvents) {
            try {
                await storageAccess.appendStorageEvents(retries.storageEvents);
                accepted = true;
            } catch (ex) {
                log(ex, LOG_LEVEL_VERBOSE);
            }
        }
        if (accepted) {
            queued.storageEvents = retries.storageEvents.length;
            log(
                `${queued.storageEvents} storage change(s) which could not be stored are queued again as storage events`,
                LOG_LEVEL_INFO
            );
        } else {
            log(
                `${retries.storageEvents.length} storage change(s) which could not be stored could not be queued again; the next full scan tries them`,
                LOG_LEVEL_NOTICE
            );
        }
    }
    return queued;
}

/**
 * Synchronise all files between database and storage based on the selected mode and options.
 *
 * Pairs where either side is at least {@link LARGE_FILE_BYTES} run one at a time beside the others. The pairs which
 * fail are handed over for another attempt, as `queueScanRetries` describes.
 * @param host Core
 * @param log Logging function
 * @param errorManager Error manager
 * @param options Full scan options
 * @returns True when every pair completed or was deliberately skipped; false when any pair failed
 */
export async function synchroniseAllFilesBetweenDBandStorage(
    host: NecessaryServices<
        "setting" | "vault" | "path" | "fileProcessing" | "database" | "keyValueDB",
        "storageAccess" | "fileHandler"
    > &
        OptionalReplicationHost,
    log: LogFunction,
    errorManager: UnresolvedErrorManager,
    options: FullScanOptions
): Promise<boolean> {
    clearVaultScanOutcome(options.outcome);
    const settings = host.services.setting.currentSettings();
    const showingNotice = options.showingNotice ?? false;
    await loadFileStatus(host);
    const { storageFileNameMap, storageFileNameCI2CS } = await collectFilesOnStorage(host, settings, log);
    if (startupListings.has(host.services)) {
        startupListings.set(host.services, {
            caseSensitive: settings.handleFilenameCaseSensitive,
            files: new Map(
                Object.entries(storageFileNameCI2CS).map(([key, path]) => [
                    key,
                    { path, stat: { ...storageFileNameMap[path].stat } },
                ])
            ),
        });
    }
    const { databaseFileNameMap, databaseFileNameCI2CS, quarantinedFileNamesLC } = await collectDatabaseFiles(
        host,
        settings,
        log,
        showingNotice
    );

    const pairs: FilePair[] = [];
    for (const fileNameLC of unique([
        ...Object.keys(storageFileNameCI2CS),
        ...Object.keys(databaseFileNameCI2CS),
    ] as FilePathWithPrefixLC[])) {
        if (quarantinedFileNamesLC.has(fileNameLC)) {
            continue;
        }
        const fileName = fileNameLC in storageFileNameCI2CS ? storageFileNameCI2CS[fileNameLC] : undefined;
        const file = fileName ? storageFileNameMap[fileName] : undefined;
        const databaseName = fileNameLC in databaseFileNameCI2CS ? databaseFileNameCI2CS[fileNameLC] : undefined;
        const doc = databaseName ? databaseFileNameMap[databaseName] : undefined;
        const pair: FilePair = { file, doc } as FilePair;
        pairs.push(pair);
    }

    log(`Total files to synchronise: ${pairs.length}`, LOG_LEVEL_VERBOSE, "syncAll");
    let completedCount = 0;
    let skippedCount = 0;
    let failedCount = 0;
    let processedCount = 0;
    const retries: ScanRetries = { reflections: [], storageEvents: [] };
    const processPair = async (pair: FilePair): Promise<FilePairProcessResult> => {
        try {
            const early = getEarlyReplication(host);
            if (early) {
                const path = pair.doc ? getPathFromEntry(host, pair.doc) : pair.file?.path;
                if (!path) return FilePairProcessResults.FAILED;
                // A pair which provably agrees needs neither preparation nor reflection; its scan would only read
                // both sides to find them equal.
                if (pair.file && pair.doc && (await early.isSettled(pair.file, pair.doc))) {
                    updateFileMTimeInMap(host, convertCase(settings, path), pair.file.stat.mtime);
                    return FilePairProcessResults.COMPLETED;
                }
                const result = await early.scan(path);
                if (result === FilePairProcessResults.FAILED) {
                    if (pair.doc) retries.reflections.push(pair.doc);
                    else if (pair.file)
                        retries.storageEvents.push({ type: "CHANGED", file: pair.file, revalidate: true });
                }
                return result;
            }
            return await processFilePair(host, log, pair, options, retries);
        } catch (ex) {
            if (getEarlyReplication(host) && isFatalEarlyDatabaseError(ex)) throw ex;
            if (getEarlyReplication(host)) {
                if (pair.doc) retries.reflections.push(pair.doc);
                else if (pair.file) retries.storageEvents.push({ type: "CHANGED", file: pair.file, revalidate: true });
            }
            log(`Error while synchronising files`, LOG_LEVEL_NOTICE);
            log(ex, LOG_LEVEL_VERBOSE);
            return FilePairProcessResults.FAILED;
        }
    };
    const countResult = (result: FilePairProcessResult) => {
        processedCount++;
        switch (result) {
            case FilePairProcessResults.COMPLETED:
                completedCount++;
                break;
            case FilePairProcessResults.SKIPPED:
                skippedCount++;
                break;
            case FilePairProcessResults.FAILED:
                failedCount++;
                break;
        }
        if (processedCount % 1000 === 0) {
            log(
                `Processing: ${processedCount}/${pairs.length}`,
                showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_VERBOSE,
                "syncAll"
            );
        }
    };
    // A large pair can hold memory in proportion to its size, so large pairs take a lane of their own, one at a time,
    // while the other pairs keep their concurrency.
    await Promise.all([
        (async () => {
            const otherPairs = pairs.filter((pair) => !isLargeFilePair(pair));
            for await (const result of withConcurrency(otherPairs, processPair, 10)) countResult(result);
        })(),
        (async () => {
            for (const pair of pairs.filter(isLargeFilePair)) countResult(await processPair(pair));
        })(),
    ]);
    log(
        `Synchronisation completed: ${processedCount} files processed (${completedCount} completed, ${skippedCount} skipped, ${failedCount} failed)`,
        showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO,
        "syncAll"
    );
    const queued = await queueScanRetries(host, log, retries);
    if (getEarlyReplication(host)?.mayContinue === false) throw new EarlyScanInterruptedError();
    await _saveFileStatus(host);
    if (options.outcome) {
        options.outcome.failedPairs = failedCount;
        options.outcome.queuedForReflection = queued.reflections;
        options.outcome.queuedAsStorageEvents = queued.storageEvents;
    }
    return failedCount === 0;
}

export function normaliseFullScanOptions(
    showingNoticeOrOptions: Partial<FullScanOptions> | boolean | undefined,
    ignoreSuspending: boolean = false
): FullScanOptions {
    if (typeof showingNoticeOrOptions === "object") {
        return {
            mode: FullScanModes.NEWER_WINS,
            ...showingNoticeOrOptions,
        };
    }
    return {
        mode: FullScanModes.NEWER_WINS,
        showingNotice: showingNoticeOrOptions ?? false,
        ignoreSuspending,
    };
}
// In-memory map to track file modification times for offline scanning.
let fileMaps = new Map<string, number>();
const FILE_STATUS_MAP_KEY = "fileStatusMap";
const FILE_STATUS_MAP_LOCK = "offlineScanner-fileStatusMap";
// Load file modification times from the key-value database into the in-memory map.
async function loadFileStatus(host: NecessaryServices<"keyValueDB", never>) {
    await serialized(FILE_STATUS_MAP_LOCK, async () => {
        const kvDB = host.services.keyValueDB.kvDB as
            | { get?: <T = unknown>(key: string) => Promise<T | undefined> }
            | undefined;
        if (!kvDB?.get) {
            fileMaps = new Map();
            return;
        }
        const mapItems = (await kvDB.get<Record<string, number>>(FILE_STATUS_MAP_KEY)) || {};
        fileMaps = new Map(Object.entries(mapItems));
    });
}
// Save the current state of file modification times from the in-memory map to the key-value database.
async function _saveFileStatus(host: NecessaryServices<"keyValueDB", never>) {
    await serialized(FILE_STATUS_MAP_LOCK, async () => {
        const kvDB = host.services.keyValueDB.kvDB as
            | { set?: (key: string, value: unknown) => Promise<unknown> }
            | undefined;
        if (!kvDB?.set) {
            return;
        }
        await kvDB.set(FILE_STATUS_MAP_KEY, Object.fromEntries(fileMaps));
    });
}

/**
 * Remove one path from the Offline Scanner's durable last-seen state.
 *
 * Identity repair calls this before publishing a correctly addressed target.
 * Otherwise an old record of local presence could make the next NEWER_WINS
 * scan interpret that database-only target as a later local deletion.
 */
export async function clearOfflineScannerLastSeen(
    host: NecessaryServices<"setting" | "keyValueDB", never>,
    path: FilePathWithPrefix
): Promise<void> {
    const key = convertCase(host.services.setting.currentSettings(), path);
    if (saveFileStatusTimeout !== null) {
        compatGlobal.clearTimeout(saveFileStatusTimeout);
        saveFileStatusTimeout = null;
    }
    await serialized(FILE_STATUS_MAP_LOCK, async () => {
        fileMaps.delete(key);
        const kvDB = host.services.keyValueDB.kvDB as
            | {
                  get?: <T = unknown>(key: string) => Promise<T | undefined>;
                  set?: (key: string, value: unknown) => Promise<unknown>;
              }
            | undefined;
        if (!kvDB?.set) return;
        const persisted = kvDB.get
            ? (await kvDB.get<Record<string, number>>(FILE_STATUS_MAP_KEY)) || {}
            : Object.fromEntries(fileMaps);
        const next = { ...persisted, ...Object.fromEntries(fileMaps) };
        delete next[key];
        await kvDB.set(FILE_STATUS_MAP_KEY, next);
    });
}

let saveFileStatusTimeout: number | null = null;
// Schedule saving file status with throttling to prevent excessive writes and CPU usage.
function saveFileStatus(host: NecessaryServices<"keyValueDB", never>, immediate = false) {
    if (immediate) {
        if (saveFileStatusTimeout !== null) compatGlobal.clearTimeout(saveFileStatusTimeout);
        saveFileStatusTimeout = compatGlobal.setTimeout(() => {
            saveFileStatusTimeout = null;
            void _saveFileStatus(host);
        }, 0);
        return;
    }

    if (saveFileStatusTimeout === null) {
        saveFileStatusTimeout = compatGlobal.setTimeout(() => {
            saveFileStatusTimeout = null;
            void _saveFileStatus(host);
        }, 1000);
    }
}
function updateFileMTimeInMap(host: NecessaryServices<"keyValueDB", never>, key: string, mtime: number) {
    fileMaps.set(key, mtime);
    saveFileStatus(host);
}
function getFileMTimeFromMap(key: string): number | undefined {
    return fileMaps.get(key);
}

type StartupListing = { caseSensitive: boolean; files: Map<string, Pick<UXFileInfoStub, "path" | "stat">> };

// The hosts register the Vault watcher only after the start-up scan, so a change made after that scan listed
// storage is otherwise neither scanned nor watched. A host awaiting its start-up reconciliation has an entry,
// which holds the listing of its latest scan until the reconciliation takes it.
const startupListings = new WeakMap<object, StartupListing | undefined>();

/**
 * Queue storage changes made after the start-up scan listed storage, once the Vault watcher has begun.
 *
 * A file needs nothing when its size is as listed and its modification time is the one the scan recorded for
 * it, whether the scan only listed the file or wrote it. A path the scan removed no longer has a last-seen
 * record. A host which does not keep the modification time of a written file still reports the files the scan
 * wrote, so the events are only intent to revalidate: the file handler leaves a file which still holds the
 * revision this device last recorded for it, stores other files, and applies a deletion only while the path is
 * still absent. Only the path the scan chose for each case-insensitive key is compared. A rename appears as a
 * deletion and a creation. A change of the case-sensitivity setting after the listing makes the paths
 * incomparable, so nothing is queued then.
 * @returns Always true so that a reconciliation failure does not stop start-up.
 */
export async function queueStorageChangesSinceLastScan(
    host: NecessaryServices<"setting" | "vault", "storageAccess">,
    log: LogFunction
): Promise<boolean> {
    const listed = startupListings.get(host.services);
    startupListings.delete(host.services);
    const storageAccess = host.serviceModules.storageAccess;
    if (!listed || !storageAccess.appendStorageEvents) return true;
    try {
        const settings = host.services.setting.currentSettings();
        if (settings.handleFilenameCaseSensitive !== listed.caseSensitive) {
            log("Storage changes made before the Vault watcher began are left to the next scan", LOG_LEVEL_INFO);
            return true;
        }
        const { storageFileNameMap, storageFileNameCI2CS } = await collectFilesOnStorage(host, settings, log);
        const events: FileEvent[] = [];
        const present = new Set<string>();
        for (const [key, path] of Object.entries(storageFileNameCI2CS)) {
            const file = storageFileNameMap[path];
            present.add(key);
            const before = listed.files.get(key)?.stat;
            if (before && before.mtime === file.stat.mtime && before.size === file.stat.size) continue;
            if ((!before || before.size === file.stat.size) && getFileMTimeFromMap(key) === file.stat.mtime) continue;
            events.push({ type: before ? "CHANGED" : "CREATE", file, revalidate: true });
        }
        for (const [key, before] of listed.files) {
            if (present.has(key) || getFileMTimeFromMap(key) === undefined) continue;
            const name = before.path.split("/").pop() ?? before.path;
            events.push({
                type: "DELETE",
                file: { name, path: before.path, stat: before.stat, deleted: true },
                revalidate: true,
            });
        }
        if (events.length === 0) return true;
        log(`Queueing ${events.length} storage change(s) made before the Vault watcher began`, LOG_LEVEL_INFO);
        await storageAccess.appendStorageEvents(events);
    } catch (ex) {
        log("Could not reconcile storage changes made before the Vault watcher began", LOG_LEVEL_NOTICE);
        log(ex, LOG_LEVEL_VERBOSE);
    }
    return true;
}

/**
 * Perform a full scan and synchronisation between database and storage.
 * @param host Services container
 * @param log Logging function
 * @param errorManager Error manager
 * @param showingNotice Whether to show notices during scanning
 * @param ignoreSuspending Whether to ignore suspension settings
 * @returns True when the scan was permitted and no selected pair failed
 */
export async function performFullScan(
    host: NecessaryServices<
        "setting" | "vault" | "path" | "fileProcessing" | "database" | "keyValueDB",
        "storageAccess" | "fileHandler"
    >,
    log: LogFunction,
    errorManager: UnresolvedErrorManager,
    options?: Partial<FullScanOptions>
): Promise<boolean>;
export async function performFullScan(
    host: NecessaryServices<
        "setting" | "vault" | "path" | "fileProcessing" | "database" | "keyValueDB",
        "storageAccess" | "fileHandler"
    >,
    log: LogFunction,
    errorManager: UnresolvedErrorManager,
    showingNotice?: boolean,
    ignoreSuspending?: boolean
): Promise<boolean>;
export async function performFullScan(
    host: NecessaryServices<
        "setting" | "vault" | "path" | "fileProcessing" | "database" | "keyValueDB",
        "storageAccess" | "fileHandler"
    >,
    log: LogFunction,
    errorManager: UnresolvedErrorManager,
    showingNoticeOrOptions: Partial<FullScanOptions> | boolean = false,
    ignoreSuspending: boolean = false
): Promise<boolean> {
    const options = normaliseFullScanOptions(showingNoticeOrOptions, ignoreSuspending);
    const showingNotice = options.showingNotice ?? false;
    const shouldIgnoreSuspending = options.ignoreSuspending ?? false;
    // Cleared before the scan may be refused, so an outcome left from an earlier scan is never read as this one's.
    clearVaultScanOutcome(options.outcome);

    if (!canProceedScan(host, errorManager, log, showingNotice, shouldIgnoreSuspending)) {
        return false;
    }
    log("Opening the key-value database", LOG_LEVEL_VERBOSE);
    const isInitialized = (await host.services.keyValueDB.kvDB.get("initialized")) || false;
    if (getEarlyReplication(host)?.mayContinue === false) throw new EarlyScanInterruptedError();

    if (showingNotice) {
        log("Initializing", LOG_LEVEL_NOTICE, "syncAll");
    }
    if (isInitialized) {
        log("Restoring storage state", LOG_LEVEL_VERBOSE);
        await host.serviceModules.storageAccess.restoreState();
    }

    log("Initialize and checking database files");
    log("Checking deleted files");
    await collectDeletedFiles(host, log);
    const pairOutcome: VaultScanOutcome = {};
    const scanResult = await synchroniseAllFilesBetweenDBandStorage(host, log, errorManager, {
        ...options,
        outcome: pairOutcome,
    });
    if (getEarlyReplication(host)?.mayContinue === false) throw new EarlyScanInterruptedError();

    log("Initialized, NOW TRACKING!");
    if (!isInitialized) {
        await host.services.keyValueDB.kvDB.set("initialized", true);
    }
    if (showingNotice) {
        log("Initialize done!", LOG_LEVEL_NOTICE, "syncAll");
    }
    // Reported only once the whole scan has returned, so an error after its aggregate result still fails it as a whole.
    if (options.outcome) Object.assign(options.outcome, pairOutcome);
    const failedPairs = pairOutcome.failedPairs ?? 0;
    const queuedPairs = (pairOutcome.queuedForReflection ?? 0) + (pairOutcome.queuedAsStorageEvents ?? 0);
    const early = getEarlyReplication(host);
    if (early && (scanResult || (failedPairs > 0 && queuedPairs >= failedPairs)) && !(await early.completeScan(true))) {
        throw new EarlyScanInterruptedError();
    }
    return scanResult;
}

/**
 * Associate the initialiser file feature with the app lifecycle events.
 * This function binds initialization handlers to the appropriate lifecycle events.
 * @param host Services container with required dependencies
 */
export function useOfflineScanner(
    host: NecessaryServices<
        | "API"
        | "appLifecycle"
        | "setting"
        | "vault"
        | "path"
        | "database"
        | "databaseEvents"
        | "fileProcessing"
        | "keyValueDB"
        | "replicator",
        "storageAccess" | "fileHandler"
    >
) {
    const log = createInstanceLogFunction("SF:OfflineScanner", host.services.API);
    const errorManager = new UnresolvedErrorManager(host.services.appLifecycle, host.services.context.events);
    const earlyHost = host as typeof host & NecessaryServices<"replication", never>;
    // Older hosts retain their blocking startup; maintained hosts provide the receive service.
    if (earlyHost.services.replication) {
        const early = useEarlyReplication(
            earlyHost,
            log,
            (path) => getFileMTimeFromMap(convertCase(host.services.setting.currentSettings(), path)) !== undefined
        );
        host.services.vault.prepareForEarlyReplication = async () => {
            const started = Date.now();
            if (!canProceedScan(host, errorManager, log)) return false;
            await loadFileStatus(host);
            if (await host.services.keyValueDB.kvDB.get("initialized"))
                await host.serviceModules.storageAccess.restoreState();
            const prepared = await early.begin();
            log(`Säker lokal startfas: ${Date.now() - started} ms`, LOG_LEVEL_INFO);
            return prepared;
        };
    }

    // Handler for vault scanning
    const handleScanVault = async (
        showingNotice?: boolean,
        ignoreSuspending: boolean = false,
        outcome?: VaultScanOutcome
    ): Promise<boolean> => {
        try {
            return await performFullScan(host, log, errorManager, {
                showingNotice: showingNotice ?? false,
                ignoreSuspending,
                outcome,
            });
        } catch (error) {
            if (!(error instanceof EarlyScanInterruptedError)) throw error;
            if (outcome) {
                clearVaultScanOutcome(outcome);
                outcome.interrupted = true;
            }
            return false;
        }
    };
    // Bind handlers to lifecycle events
    host.services.vault.scanVault.addHandler(handleScanVault);
    startupListings.set(host.services, undefined);
    // Runs after the storage module has registered the Vault watcher in the same event.
    host.services.appLifecycle.onFirstInitialise.addHandler(() => queueStorageChangesSinceLastScan(host, log), 100);
}
