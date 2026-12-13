import { FilePublicationCoordinator, UnknownFileWriteStateError } from "./FilePublicationCoordinator";
import { ForcedSiblingWriteLog, type ForcedSiblingWrite, type ForcedSiblingWriteReason } from "./ForcedSiblingWriteLog";
import { LOG_LEVEL_INFO, LOG_LEVEL_NOTICE, LOG_LEVEL_VERBOSE } from "octagonal-wheels/common/logger";
import { serialized } from "octagonal-wheels/concurrency/lock";
import type {
    AnyEntry,
    FileEventItem,
    FilePath,
    FilePathWithPrefix,
    LoadedEntry,
    MetaEntry,
    UXFileInfo,
    UXFileInfoStub,
    UXFolderInfo,
    UXInternalFileInfoStub,
    UXStat,
} from "@lib/common/types";
import { REMOTE_MINIO } from "@lib/common/types";
import {
    compareMTime,
    createBlob,
    delay,
    fireAndForget,
    getDocDataAsArray,
    isDocContentSame,
    isTextBlob,
    isTextDocument,
    readAsBlob,
    readContent,
} from "@lib/common/utils";
import { EVENT_CONFLICT_CANCELLED, EVENT_PLUGIN_UNLOADED } from "@lib/events/coreEvents";
import { cancelableDelay } from "octagonal-wheels/promises";
import { shouldBeIgnored, stripAllPrefixes } from "@lib/string_and_binary/path";
import { Semaphore } from "octagonal-wheels/concurrency/semaphore";
import type { LiveSyncEventHub } from "@lib/hub/hub";
import type { IFileHandler } from "@lib/interfaces/FileHandler.ts";
import { ServiceModuleBase } from "@lib/serviceModules/ServiceModuleBase";
import type { APIService } from "@lib/services/base/APIService.ts";
import { type DatabaseFileAccess } from "@lib/interfaces/DatabaseFileAccess.ts";
import type { StorageAccess } from "@lib/interfaces/StorageAccess.ts";
import type { FileProcessingService } from "@lib/services/base/FileProcessingService.ts";
import type { ReplicationService } from "@lib/services/base/ReplicationService.ts";
import type { ConflictService } from "@lib/services/base/ConflictService.ts";
import type { PathService } from "@lib/services/base/PathService.ts";
import type { SettingService } from "@lib/services/base/SettingService.ts";
import type { VaultService } from "@lib/services/base/VaultService.ts";
import { getStoragePathFromUXFileInfo } from "@lib/common/typeUtils";
import { EVEN, TARGET_IS_NEW } from "@lib/common/models/shared.const.symbols";
import { LARGE_FILE_BYTES } from "@lib/common/models/shared.const.behabiour";
import { tryGetFilePath } from "@lib/common/utils.doc";
import type {
    FileReflectionProvenance,
    FileReflectionProvenanceRecord,
} from "@lib/interfaces/FileReflectionProvenance.ts";

export interface ServiceFileHandlerDependencies {
    events: LiveSyncEventHub;
    API: APIService;
    databaseFileAccess: DatabaseFileAccess;
    storageAccess: StorageAccess;
    fileProcessing: FileProcessingService;
    replication: ReplicationService;
    conflict: ConflictService;
    path: PathService;
    setting: SettingService;
    vault: VaultService;
    /**
     * Device-local record of the exact database revision reflected in storage.
     *
     * This is optional for compatibility hosts. Maintained hosts should provide
     * it so edits made while a document is conflicted extend the displayed
     * branch instead of whichever branch PouchDB currently selects as winner.
     * The host must finish opening its backing store before it dispatches file
     * or replication events; provenance does not hide lifecycle violations by
     * waiting for readiness.
     */
    fileReflectionProvenance?: FileReflectionProvenance;
}

async function isIncomingTextClearExtension(
    incomingContent: string | string[] | Blob | ArrayBuffer,
    localContent: string | string[] | Blob | ArrayBuffer
): Promise<boolean> {
    const incomingBlob = createBlob(incomingContent);
    const localBlob = createBlob(localContent);
    if (!isTextBlob(incomingBlob) || !isTextBlob(localBlob)) {
        return false;
    }
    const incomingText = await incomingBlob.text();
    const localText = await localBlob.text();
    // Every text extends empty text, so an emptied local file would always look like a clean extension and be
    // overwritten without preserving the emptying.
    if (localText.length === 0) {
        return false;
    }
    return incomingText.startsWith(localText) || incomingText.endsWith(localText);
}

/**
 * Delays before an empty stored file is checked again, for content which reaches storage shortly after the file
 * was stored. A stale empty size on Android can last much longer; empty reads there are confirmed over the longer
 * window below before anything is stored.
 */
const EMPTY_STORE_RECHECK_DELAYS_MS = [3_000, 15_000] as const;

/** Platform identifier reported by the Android app. */
const ANDROID_APP_PLATFORM = "android-app";

/**
 * Delays before a file which reads as empty on Android is checked again, before that emptiness may be published.
 *
 * Android's shared storage can report a freshly written file as empty for minutes, occasionally longer, while its
 * content is already on disk. The checks extend those of an empty stored file to cover the usual duration of that
 * stale size.
 */
const ANDROID_EMPTY_READ_CONFIRM_DELAYS_MS = [...EMPTY_STORE_RECHECK_DELAYS_MS, 60_000, 300_000, 900_000] as const;

/** Times a received file is written again on Android when it reads back as empty. */
const ANDROID_REWRITE_ATTEMPTS = 3;

/** Pause before each such rewrite. */
const ANDROID_REWRITE_PAUSE_MS = 200;

/** An incoming change which neither waits nor is applied, because storage reads as empty after unloading. */
const REFLECTION_NOT_APPLIED = "reflection-not-applied";

/** An operation on a path which waits until the empty read of that path is settled. */
interface WaitingOperation {
    /** Incoming revisions run before stores, so a store never replaces a revision it has not seen. */
    kind: "reflection" | "store";
    /** Runs the operation again with its original arguments. */
    run: () => Promise<unknown>;
}

/** The single confirmation of an empty read on one path, and the operations waiting for it. */
interface EmptyReadConfirmation {
    operations: WaitingOperation[];
    settled: boolean;
    cancelWait?: () => void;
}

/** Binary files of at least this size are written to storage in parts instead of as one buffer. */
const LARGE_BINARY_STREAM_BYTES = 16 * 1024 * 1024;

/** Files of at least this size may be recognised as unchanged from the recorded reflection instead of by content. */
const RECOGNISE_REFLECTED_STORAGE_BYTES = 1024 * 1024;

/**
 * Entries with at least this many chunks are written in parts whatever their recorded size says.
 * A recorded size which is wrong is exactly the case this must survive.
 */
const LARGE_BINARY_STREAM_CHUNKS = 128;

async function serializedByKeys<T>(keys: readonly string[], callback: () => Promise<T>): Promise<T> {
    const [key, ...remainingKeys] = keys;
    if (key === undefined) return await callback();
    return await serialized(key, () => serializedByKeys(remainingKeys, callback));
}

function getParentPath(path: string): string {
    const lastSeparator = path.lastIndexOf("/");
    return lastSeparator < 0 ? "" : path.slice(0, lastSeparator);
}

function isFolderInfo(info: UXFileInfoStub | UXFolderInfo | null): info is UXFolderInfo {
    return info?.isFolder === true;
}

/** A store attempted once more because another writer advanced the revision it was going to extend. */
type StoreRetry = {
    /** The revision the first attempt was going to extend; none when the file was going to be created. */
    supersededRevision: string | undefined;
};

type RestoredFileEventAction =
    | { kind: "none" }
    | { kind: "store"; file: UXFileInfoStub }
    | { kind: "delete"; path: FilePath; baseRevision?: string }
    | { kind: "rename"; file: UXFileInfoStub; oldPath: FilePathWithPrefix };

export abstract class ServiceFileHandlerBase
    extends ServiceModuleBase<ServiceFileHandlerDependencies>
    implements IFileHandler
{
    private events: LiveSyncEventHub;
    private databaseFileAccess: DatabaseFileAccess;
    private storageAccess: StorageAccess;
    private conflict: ConflictService;
    private path: PathService;
    private setting: SettingService;
    private vault: VaultService;
    private fileReflectionProvenance?: FileReflectionProvenance;
    private api: APIService;
    private replication: ReplicationService;
    constructor(services: ServiceFileHandlerDependencies) {
        super(services);
        this.api = services.API;
        this.replication = services.replication;
        this.events = services.events;
        this.databaseFileAccess = services.databaseFileAccess;
        this.storageAccess = services.storageAccess;
        this.conflict = services.conflict;
        this.path = services.path;
        this.setting = services.setting;
        this.vault = services.vault;
        this.fileReflectionProvenance = services.fileReflectionProvenance;
        this.forcedSiblingWrites = new ForcedSiblingWriteLog(services.fileReflectionProvenance);
        services.fileProcessing.processFileEvent.addHandler(this._anyHandlerProcessesFileEvent.bind(this), 100);
        services.replication.processSynchroniseResult.addHandler(this._anyProcessReplicatedDoc.bind(this), 100);
        // Registered before any confirmation of an empty read can start, so an early unload is not missed.
        this.events.onceEvent(EVENT_PLUGIN_UNLOADED, () => {
            this.hostUnloaded = true;
            this.closeEmptyReadConfirmations();
        });
    }

    /**
     * Set when the host begins to unload. From then on no storage event is stored into the database and no
     * database entry is applied to storage, whatever queue or timer still calls in; the scan of the next start
     * reconciles what was left.
     */
    private hostUnloaded = false;
    private readonly forcedSiblingWrites: ForcedSiblingWriteLog;

    /**
     * The latest forced writes of revisions onto an explicit base, oldest first.
     *
     * Each of them can have created a sibling of the winner. The record is kept in the device-local provenance
     * store, so a diagnostic script can read it after restarts and log rotation.
     */
    async getForcedSiblingWrites(): Promise<ForcedSiblingWrite[]> {
        return await this.forcedSiblingWrites.read();
    }

    /** Record one forced write, and log it once. A record which cannot be kept never fails the write. */
    private async recordForcedSiblingWrite(entry: ForcedSiblingWrite): Promise<void> {
        const base = entry.baseRevision ?? (entry.siblingOf ? `the parent of ${entry.siblingOf}` : "no revision");
        this._log(
            `Forced sibling write for ${entry.path} (${entry.reason}): ${entry.storedRevision} on ${base}, winner ${entry.winnerRevision ?? "unknown"}`,
            LOG_LEVEL_INFO
        );
        try {
            await this.forcedSiblingWrites.append(entry);
        } catch (ex) {
            this._log(`Could not keep the record of a forced write for ${entry.path}`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
        }
    }

    /**
     * Run a store or deletion forced onto an explicit base, and record it when it wrote a revision.
     *
     * `target.winnerRevision` is the winner the branch compared with; it is read here when the branch names none.
     */
    private async writeForced(
        path: FilePathWithPrefix,
        reason: ForcedSiblingWriteReason,
        target: { baseRevision?: string; siblingOf?: string; winnerRevision?: string },
        write: () => Promise<string | false>
    ): Promise<string | false> {
        const winnerRevision = "winnerRevision" in target ? target.winnerRevision : await this.readWinnerRevision(path);
        const storedRevision = await write();
        if (storedRevision === false) return false;
        await this.recordForcedSiblingWrite({
            path,
            reason,
            ...(target.baseRevision !== undefined ? { baseRevision: target.baseRevision } : {}),
            ...(target.siblingOf !== undefined ? { siblingOf: target.siblingOf } : {}),
            ...(winnerRevision !== undefined ? { winnerRevision } : {}),
            storedRevision,
            at: Date.now(),
        });
        return storedRevision;
    }

    private async readWinnerRevision(path: FilePathWithPrefix): Promise<string | undefined> {
        try {
            const winner = await this.db.fetchEntryMeta(path, undefined, true);
            return winner ? winner._rev : undefined;
        } catch {
            return undefined;
        }
    }
    private offlinePreparationRequired = false;
    private readonly offlinePreparationPaths = new Set<FilePathWithPrefix>();
    requireOfflinePreparation(required = true): void {
        this.offlinePreparationRequired = required;
    }
    requireOfflinePreparationForPath(path: FilePathWithPrefix, required: boolean): void {
        if (required) this.offlinePreparationPaths.add(path);
        else this.offlinePreparationPaths.delete(path);
    }
    private coordinator?: FilePublicationCoordinator;
    private get writeCoordinator(): FilePublicationCoordinator {
        return (this.coordinator ??= new FilePublicationCoordinator({
            store: this.fileReflectionProvenance!,
            normalise: (path) => this.storage.normalisePath(path),
            stat: (path) => this.storage.statHidden(path),
        }));
    }
    private guardedDb?: DatabaseFileAccess;
    /**
     * The database access through which this handler stores and deletes, with one guarantee added: once the host
     * has begun to unload, every method which writes or removes a revision is a no-op returning the same falsy
     * result it gives when it stores nothing (`false`). The store, delete and rename funnels read storage and the
     * database across many awaits before they mutate, and the host can unload during any of them; gating the
     * mutation itself, rather than only the funnel's entry, makes "nothing mutates after unload" hold whatever
     * await the unload interrupts. Reads are not gated, so a flow which only inspects the database still works.
     */
    get db(): DatabaseFileAccess {
        return (this.guardedDb ??= this.createUnloadGuardedDb());
    }
    private createUnloadGuardedDb(): DatabaseFileAccess {
        // Every method which creates or removes a revision. A new such method must be added here.
        const mutating = new Set([
            "delete",
            "store",
            "storeWithBaseRevision",
            "storeWithLiveBaseRevision",
            "storeAsConflictedRevision",
            "storeAsConflictedRevisionWithResult",
            "storeDeletionWithBaseRevision",
            "storeContent",
            "createChunks",
        ]);
        const target = this.databaseFileAccess;
        return new Proxy(target, {
            get: (db, property, receiver) => {
                const value = Reflect.get(db, property, receiver) as unknown;
                if (typeof value !== "function") return value;
                if (mutating.has(property as string)) {
                    // `false` is the "stored nothing" result every caller already handles by bailing. A store*
                    // method returns `string | false` and a delete/createChunks returns `boolean`; both treat
                    // `false` as no change.
                    return (...args: unknown[]) =>
                        this.hostUnloaded
                            ? Promise.resolve(false)
                            : (value as (...a: unknown[]) => unknown).apply(db, args);
                }
                return (value as (...a: unknown[]) => unknown).bind(db);
            },
        }) as DatabaseFileAccess;
    }
    /** Whether this host runs on Android, whose shared storage can report a freshly written file with a stale size. */
    private isAndroid(): boolean {
        return this.api.getPlatform?.() === ANDROID_APP_PLATFORM;
    }
    private usesObjectStorage(): boolean {
        return this.setting.currentSettings().remoteType === REMOTE_MINIO;
    }
    get storage() {
        return this.storageAccess;
    }
    private async getProvenance(path: FilePathWithPrefix): Promise<FileReflectionProvenanceRecord | undefined> {
        if (!this.fileReflectionProvenance) return undefined;
        const record = await this.writeCoordinator.get(path);
        if (!record || record.pendingPublication) return undefined;
        const entry = await this.db.fetchEntryMeta(path, record.revision, true);
        if (entry && !entry._deleted && !entry.deleted) return record;
        if (!record.pendingPublication) await this.writeCoordinator.delete(path);
        return undefined;
    }

    private async setProvenance(
        path: FilePathWithPrefix,
        revision: string | undefined,
        mtime?: number,
        reflected = false,
        token?: string
    ): Promise<void> {
        if (!this.fileReflectionProvenance || !revision) return;
        await this.writeCoordinator.reflect(path, revision, mtime, reflected, token);
    }

    private async deleteProvenance(path: FilePathWithPrefix): Promise<void> {
        if (this.fileReflectionProvenance) await this.writeCoordinator.delete(path);
    }

    /** The record a reflection reads before it reads storage; undefined when there is none to compare with. */
    private async readRecordBeforeReflecting(
        path: FilePathWithPrefix
    ): Promise<{ record: FileReflectionProvenanceRecord | undefined } | undefined> {
        if (!this.fileReflectionProvenance) return undefined;
        try {
            return { record: await this.writeCoordinator.get(path) };
        } catch {
            // The write below reports an unreadable record as before.
            return undefined;
        }
    }

    /** Whether the provenance record is still the one read before; an unreadable record counts as changed. */
    private async isRecordUnchanged(
        path: FilePathWithPrefix,
        expected: FileReflectionProvenanceRecord | undefined
    ): Promise<boolean> {
        try {
            const current = await this.writeCoordinator.get(path);
            return (
                current?.revision === expected?.revision &&
                current?.observedStorageMtime === expected?.observedStorageMtime &&
                current?.reflectedFromDatabase === expected?.reflectedFromDatabase &&
                current?.pendingPublication === undefined
            );
        } catch {
            return false;
        }
    }

    /**
     * Record that a reflection found storage already holding `revision`.
     *
     * A store of storage which finished after the reflection read the record recorded a newer revision of this
     * device; that record is kept. Recording the older revision over it would make the next store of this device
     * branch beside its own revision. Without a record read before storage, the revision is recorded as before.
     */
    private async recordUnchangedReflection(
        path: FilePathWithPrefix,
        before: { record: FileReflectionProvenanceRecord | undefined } | undefined,
        revision: string | undefined,
        mtime: number
    ): Promise<void> {
        if (!this.fileReflectionProvenance || !revision) return;
        if (!before) return await this.setProvenance(path, revision, mtime, true);
        if (await this.writeCoordinator.reflectIfUnchanged(path, before.record, revision, mtime)) return;
        this._log(
            `${path} was stored while it was compared with revision ${revision}; the newer record is kept`,
            LOG_LEVEL_VERBOSE
        );
    }

    /**
     * How the revision storage showed when it was read relates to `revision`, by the record read before storage.
     *
     * `same`: storage showed exactly that revision, because this device stored it from storage or reflected it.
     * `descendant`: storage showed a live revision made on it. Undefined when the record cannot tell.
     *
     * Only a record read before storage describes the bytes that were read. Another reflection can write storage and
     * record its revision after this one read storage, and that later record says nothing about the bytes read here.
     */
    private async storageRevisionRelativeTo(
        path: FilePathWithPrefix,
        before: { record: FileReflectionProvenanceRecord | undefined } | undefined,
        revision: string
    ): Promise<"same" | "descendant" | undefined> {
        if (!this.fileReflectionProvenance || !before) return undefined;
        try {
            const record = before.record;
            if (!record || record.pendingPublication) return undefined;
            if (record.revision === revision) return "same";
            if (!(await this.db.isRevisionInHistory?.(path, revision, record.revision))) return undefined;
            const shown = await this.db.fetchEntryMeta(path, record.revision, true);
            return shown && !shown._deleted && !shown.deleted ? "descendant" : undefined;
        } catch (ex) {
            this._log(`Could not check which revision ${path} shows in storage`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
            return undefined;
        }
    }

    /**
     * Store storage content, a later state of `revision` which this device made, as the next revision of it.
     *
     * Storage last showed `revision`, so its content was made on it and holds everything it holds. When another writer
     * extended `revision` meanwhile, the content is kept as a conflict on exactly that revision. Storage is never
     * replaced here, so the caller does not apply the incoming revision over it.
     */
    private async extendOwnRevisionFromStorage(
        path: FilePathWithPrefix,
        readFile: UXFileInfo,
        revision: string,
        before: { record: FileReflectionProvenanceRecord | undefined }
    ): Promise<true> {
        // A record which changed since it was read belongs to a write this reflection did not see. Storage is then
        // left as it is, and the storage event or reflection which changed the record decides about it.
        if (!(await this.isRecordUnchanged(path, before.record))) {
            this._log(
                `${path} was written while it was compared with revision ${revision}; it is left for that write`,
                LOG_LEVEL_VERBOSE
            );
            return true;
        }
        const extended = await this.db.storeWithLiveBaseRevision(readFile, revision, true);
        if (extended !== false) {
            await this.setProvenance(path, extended, readFile.stat.mtime);
            this._log(
                `${path} holds a later state of revision ${revision}, which this device stored; it is stored as the next revision`,
                LOG_LEVEL_INFO
            );
            return true;
        }
        const kept = await this.writeForced(path, "reflection-own-revision-advanced", { baseRevision: revision }, () =>
            this.db.storeWithBaseRevision(readFile, revision, true)
        );
        if (kept === false) {
            this._log(`Prevented overwriting unsynchronised local changes for ${path}`, LOG_LEVEL_NOTICE);
            return true;
        }
        await this.setProvenance(path, kept, readFile.stat.mtime);
        this._log(`Preserved unsynchronised local changes as a conflict for ${path}`, LOG_LEVEL_NOTICE);
        await this.conflict.queueCheckFor(path);
        return true;
    }

    /**
     * The provenance record of `file` and the current stat, when storage still matches that record without being read.
     *
     * Storage matches when it has the modification time observed when the record was made and the size of the
     * recorded revision, which is not a deletion. Only a file whose stub reports at least `minimumBytes` is looked at,
     * and only a record of `expectedRevision` when that is given. A record which cannot be read counts as none. The
     * current stat decides, because an event can carry the stat from when a long write began.
     *
     * `reflectedOnly` accepts only a record written by a reflection from the database, and `freshStat` takes the
     * current stat from the file system itself instead of the stat the host keeps for the file.
     */
    private async matchStorageToRecord(
        file: UXFileInfoStub | UXInternalFileInfoStub,
        minimumBytes: number,
        {
            expectedRevision,
            reflectedOnly = false,
            freshStat = false,
        }: { expectedRevision?: string; reflectedOnly?: boolean; freshStat?: boolean } = {}
    ): Promise<{ record: FileReflectionProvenanceRecord; stat: UXStat } | undefined> {
        if (!this.fileReflectionProvenance) return undefined;
        if (!file.stat || file.stat.size < minimumBytes) return undefined;
        let record: FileReflectionProvenanceRecord | undefined;
        try {
            record = await this.writeCoordinator.get(file.path as FilePathWithPrefix);
        } catch {
            return undefined;
        }
        if (!record || record.pendingPublication || record.observedStorageMtime === undefined) return undefined;
        if (reflectedOnly && !record.reflectedFromDatabase) return undefined;
        if (expectedRevision !== undefined && record.revision !== expectedRevision) return undefined;
        const stat = freshStat ? await this.storage.statHidden(file.path) : await this.storage.stat(file.path);
        if (!stat || stat.mtime !== record.observedStorageMtime) return undefined;
        const recorded = await this.db.fetchEntryMeta(file as UXFileInfoStub, record.revision, true);
        if (!recorded || recorded._deleted || recorded.deleted || recorded.size !== stat.size) return undefined;
        return { record, stat };
    }

    /**
     * Whether storage still holds exactly the revision this device last reflected between storage and the database.
     *
     * The storage event caused by our own write can arrive after the touch barrier. Recognising it from the recorded
     * revision, modification time and size avoids reading the whole file again, which for a large attachment on a
     * mobile device costs as much memory as the transfer itself. `freshStat` takes the current stat from the file
     * system itself instead of the stat the host keeps for the file.
     */
    private async isStorageUnchangedSinceReflected(
        file: UXFileInfoStub | UXInternalFileInfoStub,
        expectedRevision?: string,
        freshStat = false
    ): Promise<boolean> {
        // Recognising our own write by revision, size and modification time saves reading a large file twice.
        // Smaller files keep the ordinary content comparison, which also survives a coarse filesystem clock.
        const match = await this.matchStorageToRecord(file, RECOGNISE_REFLECTED_STORAGE_BYTES, {
            expectedRevision,
            freshStat,
        });
        if (!match) return false;
        const current = await this.db.fetchEntryMeta(file as UXFileInfoStub, undefined, true);
        if (!current || current._deleted || current.deleted || current._rev !== match.record.revision) return false;
        return (await this.db.getConflictedRevs(file as UXFileInfoStub)).length === 0;
    }

    /**
     * Whether a file of at least `LARGE_FILE_BYTES` still holds a revision this device recorded, which the incoming
     * revision descends from.
     *
     * An incoming deletion or revision made on that revision has seen everything storage holds, so storage has no
     * local work to preserve. For a file this large, the recorded revision with the observed modification time and
     * size is accepted as proof, so the file is not read; reading it whole costs a mobile device as much memory as the
     * file. The record must come from a reflection of that revision from the database, as for a reflected emptiness,
     * and the file system itself, not the stat the host keeps, must still show that time and size. A smaller file, or
     * one without such a record or changed since, is compared by content as before. A check which fails never decides
     * for skipping.
     */
    private async isStorageUnchangedSinceRevisionInHistory(
        path: FilePathWithPrefix,
        file: UXFileInfoStub,
        incomingEntry: MetaEntry
    ): Promise<boolean> {
        if (!incomingEntry._rev) return false;
        try {
            const match = await this.matchStorageToRecord(file, LARGE_FILE_BYTES, {
                reflectedOnly: true,
                freshStat: true,
            });
            // The stub only rules out small files early; the current size decides.
            if (!match || match.stat.size < LARGE_FILE_BYTES) return false;
            return (await this.db.isRevisionInHistory?.(path, match.record.revision, incomingEntry._rev)) ?? false;
        } catch (ex) {
            this._log(`Could not check whether ${path} is unchanged since its recorded revision`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }

    /**
     * Load a database entry and its content for comparison with storage.
     *
     * Binary content is assembled in batches into one buffer and its chunk text is not kept, so an unchanged
     * large attachment is compared byte for byte instead of as base64 text against raw bytes, which never
     * matches. Like `fetchEntry`, this returns false when the content cannot be loaded.
     */
    private async fetchEntryForComparison(
        file: UXFileInfoStub | UXInternalFileInfoStub,
        revision?: string
    ): Promise<{ entry: MetaEntry | LoadedEntry; content: string | string[] | ArrayBuffer } | false> {
        if (this.db.fetchBinaryContentFromMeta) {
            const meta = await this.db.fetchEntryMeta(file as UXFileInfoStub, revision, true);
            if (meta && !meta.deleted && !meta._deleted && !isTextDocument(meta)) {
                const binary = await this.db.fetchBinaryContentFromMeta(meta);
                if (binary === false) return false;
                if (binary.status === "ok") return { entry: meta, content: binary.data };
            }
        }
        const loaded = await this.db.fetchEntry(file as UXFileInfoStub, revision, true, true);
        return loaded === false ? false : { entry: loaded, content: getDocDataAsArray(loaded.data) };
    }

    private async findUniqueContentRevision(file: UXFileInfo): Promise<string | undefined> {
        try {
            const revisions = await this.db.findContentRevisions(file, file.body);
            return revisions.length === 1 ? revisions[0] : undefined;
        } catch (ex) {
            this._log(`Could not reconstruct file reflection provenance for ${file.path}`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
            return undefined;
        }
    }

    private async getProvenBaseRevision(
        file: UXFileInfo,
        preferredPath?: FilePathWithPrefix
    ): Promise<string | undefined> {
        const path = (preferredPath ?? file.path) as FilePathWithPrefix;
        const recorded =
            (await this.getProvenance(path)) ??
            (preferredPath && preferredPath !== file.path ? await this.getProvenance(file.path) : undefined);
        // A stored record identifies the branch which produced the displayed
        // file. Its current content may legitimately have been edited to equal
        // another branch, so content matching must never override that identity.
        if (recorded) {
            return recorded.revision;
        }
        const matched = await this.findUniqueContentRevision(file);
        if (matched) {
            await this.setProvenance(path, matched, file.stat.mtime);
            return matched;
        }
        return undefined;
    }

    getPath(entry: AnyEntry): FilePathWithPrefix {
        return this.path.getPath(entry);
    }
    getPathWithoutPrefix(entry: AnyEntry): FilePathWithPrefix {
        return stripAllPrefixes(this.path.getPath(entry));
    }

    async readFileFromStub(file: UXFileInfoStub | UXFileInfo) {
        if ("body" in file && file.body) {
            return file;
        }
        const readFile = await this.storage.readStubContent(file);
        if (!readFile) {
            throw new Error(`File ${file.path} is not exist on the storage`);
        }
        return readFile;
    }
    private async infoToStub<T extends UXFileInfoStub | UXFileInfo | UXInternalFileInfoStub>(
        info: null | T | FilePathWithPrefix | FilePath
    ): Promise<T | UXFileInfoStub | null> {
        if (info == null) return null;
        const file = typeof info === "string" ? await this.storage.getFileStub(info) : info;
        return file;
    }

    async storeFileToDB(
        info: UXFileInfoStub | UXFileInfo | UXInternalFileInfoStub | FilePathWithPrefix,
        force: boolean = false,
        onlyChunks: boolean = false,
        /** Path this file was renamed from, so an unfinished copy written under it is still recognised. */
        preferredBasePath?: FilePathWithPrefix
    ): Promise<boolean> {
        return await this.storeFileToDBFromRevision(info, force, onlyChunks, preferredBasePath);
    }

    /**
     * Store a storage file into the database under the lock of the storage events of that file.
     *
     * For callers which do not handle a storage event themselves, such as the Offline Scanner. A store beside a
     * storage event of the same file would compare with the same revision, and both would branch from it. The lock
     * is not re-entrant, so a caller which already holds it, as a storage event handler does, uses `storeFileToDB`.
     */
    async storeFileToDBUnderFileEventLock(info: UXFileInfoStub | FilePathWithPrefix): Promise<boolean> {
        if (this.hostUnloaded) return false;
        if (!this.usesObjectStorage()) return await this.storeFileToDB(info);
        const path = (typeof info === "string" ? info : info.path) as FilePathWithPrefix;
        return await this.serializedByFileEventPaths([path], () => this.storeFileToDB(info));
    }

    /** Inspect the durable baseline, or confirm that a database deletion already agrees with absent storage. */
    async canPrepareOfflinePath(path: FilePathWithPrefix, previouslyAbsent: boolean): Promise<boolean> {
        if (this.hostUnloaded || !this.fileReflectionProvenance) return false;
        const record = await this.writeCoordinator.get(path);
        if (record?.pendingPublication || record?.incompleteWriteRevision) return false;
        if (record || previouslyAbsent) return true;
        if ((await this.storage.getStub(path)) !== null || (await this.storage.statHidden(path)) !== null) return false;
        const entry = await this.db.fetchEntryMeta(path, undefined, true);
        return !this.hostUnloaded && Boolean(entry && (entry.deleted || entry._deleted));
    }

    /**
     * Preserve offline work before an incoming revision can replace storage.
     * The caller owns processFileEvent-<id>, including the subsequent reflection.
     * Absence is safe only when it was inspected before remote insertion, or a
     * recorded revision lets us preserve the deletion on its exact branch.
     */
    async prepareOfflinePath(
        path: FilePathWithPrefix,
        allowAbsent: boolean,
        allowUnrecordedContent = false,
        mayContinue: () => boolean = () => true
    ): Promise<boolean> {
        if (this.hostUnloaded || !mayContinue() || !this.fileReflectionProvenance) return false;
        const record = await this.writeCoordinator.get(path);
        if (record?.pendingPublication || record?.incompleteWriteRevision) return false;
        const current = await this.storage.getStub(path);
        if (isFolderInfo(current)) return false;
        // Consult the filesystem, rather than interpreting a missing cached stub as a deletion.
        const actual = await this.storage.statHidden(path);
        if (this.hostUnloaded || !mayContinue()) return false;
        if (current === null) {
            if (actual !== null) return false;
            if (!record) {
                if (allowAbsent) return true;
                const entry = await this.db.fetchEntryMeta(path, undefined, true);
                return Boolean(entry && (entry.deleted || entry._deleted));
            }
            if (!mayContinue()) return false;
            return await this.deleteOnRevision(path, record.revision);
        }
        if (!actual || actual.type !== "file") return false;
        const file = { ...current, stat: actual };
        // An Android empty read is not a durable local delta.
        if (this.isAndroid() && actual.size === 0 && !(await this.isOwnEmptyReflection(path, actual))) return false;
        if (record) {
            const unchanged = await this.matchStorageToRecord(file, LARGE_FILE_BYTES, {
                expectedRevision: record.revision,
                freshStat: true,
                reflectedOnly: true,
            });
            if (unchanged) return true;
            // A background scan has the same memory bound as an early receive.
            // Leave an unverified large path pending rather than materialising both bodies. A large file recorded
            // as the only current revision is not pending: nothing received can replace it, and the reflection
            // which follows recognises it by the same record and writes nothing. Leaving it pending would retry
            // it before every synchronisation without end.
            if (actual.size >= LARGE_FILE_BYTES)
                return await this.isStorageUnchangedSinceReflected(file, record.revision, true);
            const baseMeta = await this.db.fetchEntryMeta(file, record.revision, true);
            if (!baseMeta || baseMeta.size >= LARGE_FILE_BYTES) return false;
            const base = await this.fetchEntryForComparison(file, record.revision);
            if (!base || base.entry.deleted || base.entry._deleted) return false;
            const read = await this.readFileFromStub(file);
            if (await isDocContentSame(base.content, read.body)) return true;
            if (!mayContinue()) return false;
            const revision = await this.writeForced(
                path,
                "offline-edit-on-recorded-revision",
                { baseRevision: record.revision },
                () => this.db.storeWithBaseRevision(read, record.revision, true)
            );
            if (!revision || this.hostUnloaded) return false;
            await this.setProvenance(path, revision, read.stat.mtime);
            await this.conflict.queueCheckFor(path);
            return true;
        }
        if (!allowAbsent && !allowUnrecordedContent) return false;
        if (actual.size >= LARGE_FILE_BYTES) return false;
        const entry = await this.db.fetchEntryMeta(path, undefined, true);
        if (!mayContinue()) return false;
        if (!entry) return await this.storeFileToDB(file);
        if (allowUnrecordedContent && entry.size >= LARGE_FILE_BYTES) return false;
        // An independent creation on a path previously absent is a sibling,
        // including when its incoming winner has already reached the database.
        const read = await this.readFileFromStub(file);
        if (allowUnrecordedContent) {
            const base = await this.fetchEntryForComparison(file, entry._rev);
            if (
                base &&
                !base.entry.deleted &&
                !base.entry._deleted &&
                (await isDocContentSame(base.content, read.body))
            ) {
                if (!mayContinue()) return false;
                await this.setProvenance(path, base.entry._rev, read.stat.mtime);
                return true;
            }
        }
        if (!mayContinue()) return false;
        const revision = await this.writeForced(
            path,
            "offline-unrecorded-beside-winner",
            { siblingOf: entry._rev, winnerRevision: entry._rev },
            () => this.db.storeAsConflictedRevisionWithResult(read, entry._rev!, true)
        );
        if (!revision || this.hostUnloaded) return false;
        await this.setProvenance(path, revision, read.stat.mtime);
        await this.conflict.queueCheckFor(path);
        return true;
    }

    /**
     * Whether storage provably still holds `entry`, as reflected from the database by this device, without reading
     * either side.
     *
     * `entry` must be the winner as listed with its conflicts. Storage must be a file at exactly the entry's path, with
     * the entry's non-zero size and an even freshness, and the file system itself must show the modification time
     * which this device observed when it reflected exactly that revision. A path marked for offline preparation, a
     * pending or incomplete publication, or a record which cannot be read never counts as unchanged.
     */
    async isReflectedWinnerUnchanged(file: UXFileInfoStub, entry: MetaEntry): Promise<boolean> {
        if (this.hostUnloaded || !this.fileReflectionProvenance || !entry._rev) return false;
        const path = this.getPath(entry);
        if (file.path !== path || this.offlinePreparationPaths.has(path)) return false;
        if (entry.deleted || entry._deleted || (entry._conflicts?.length ?? 0) > 0) return false;
        if (entry.size <= 0 || file.stat.size !== entry.size) return false;
        if (this.path.compareFileFreshness(file, entry) !== EVEN) return false;
        let record: FileReflectionProvenanceRecord | undefined;
        try {
            record = await this.writeCoordinator.get(path);
        } catch {
            return false;
        }
        if (!record || record.pendingPublication || !record.reflectedFromDatabase) return false;
        if (record.revision !== entry._rev || record.observedStorageMtime !== file.stat.mtime) return false;
        const actual = await this.storage.statHidden(path);
        return (
            !this.hostUnloaded &&
            actual?.type === "file" &&
            actual.size === entry.size &&
            actual.mtime === record.observedStorageMtime
        );
    }

    async storeFileToDBWithBaseRevision(
        info: UXFileInfoStub | UXFileInfo | FilePathWithPrefix,
        baseRevision: string,
        createIfDifferent: boolean = true
    ): Promise<boolean> {
        const file = await this.infoToStub(info);
        if (file == null) {
            this._log(`File ${tryGetFilePath(info)} is not exist on the storage`, LOG_LEVEL_VERBOSE);
            return false;
        }
        if (file.isInternal) {
            this._log(
                `Internal file ${file.path} is not allowed to be stored through the ordinary file handler`,
                LOG_LEVEL_VERBOSE
            );
            return false;
        }

        if (await this.getPendingPublicationRevision(file.path as FilePathWithPrefix)) {
            // Storage holds a partial copy this device is writing. Storing it on a base revision would publish
            // the partial content as the resolution of a conflict.
            this._log(
                `Storage holds an unfinished copy of ${file.path}; it is not stored on a base revision`,
                LOG_LEVEL_NOTICE
            );
            return false;
        }

        const [baseEntry, currentEntry, conflictedRevisions] = await Promise.all([
            this.db.fetchEntryMeta(file, baseRevision, true),
            this.db.fetchEntryMeta(file, undefined, true),
            this.db.getConflictedRevs(file),
        ]);
        const liveRevisions = new Set([
            ...(currentEntry && currentEntry._rev ? [currentEntry._rev] : []),
            ...conflictedRevisions,
        ]);
        if (!baseEntry || baseEntry._rev !== baseRevision || !liveRevisions.has(baseRevision)) {
            this._log(
                `Could not store ${file.path} on revision ${baseRevision}; the selected revision is no longer live`,
                LOG_LEVEL_NOTICE
            );
            return false;
        }

        const readFile = await this.readFileFromStub(file);
        if (
            this.isAndroid() &&
            readFile.body.size > 0 &&
            (await this.settleEmptyReadWithContent(file.path as FilePathWithPrefix))
        ) {
            // What waited for this file ran first and may have changed storage and the live revisions, so the
            // selection is checked and the file read again.
            return await this.storeFileToDBWithBaseRevision(file.path, baseRevision, createIfDifferent);
        }
        if (!baseEntry.deleted && !baseEntry._deleted) {
            const loadedBase = await this.fetchEntryForComparison(file, baseRevision);
            if (loadedBase && (await isDocContentSame(loadedBase.content, readFile.body))) {
                await this.setProvenance(file.path, baseRevision, readFile.stat.mtime);
                await this.conflict.queueCheckFor(file.path);
                return true;
            }
        }
        if (!createIfDifferent) {
            this._log(
                `Could not mark ${file.path} as revision ${baseRevision}; the storage content differs`,
                LOG_LEVEL_NOTICE
            );
            return false;
        }

        if (
            this.isAndroid() &&
            readFile.body.size === 0 &&
            !(await this.isOwnEmptyReflection(file.path, readFile.stat))
        ) {
            if (!this.isEmptyReadConfirmed(file.path)) {
                // The selected revision is extended once the read is settled; it is accepted now.
                const waiting = this.waitForEmptyReadToSettle(file.path, "store", () =>
                    this.storeFileToDBWithBaseRevision(file.path, baseRevision, createIfDifferent)
                );
                if (!waiting)
                    this._log(`${file.path} reads as empty after unloading; it is not stored`, LOG_LEVEL_VERBOSE);
                return waiting;
            }
            if (!baseEntry.deleted && !baseEntry._deleted && baseEntry.size > 0) {
                this._log(`${file.path} stayed empty; revision ${baseRevision} keeps its content`, LOG_LEVEL_NOTICE);
                return false;
            }
        }
        const storedRevision = await this.writeForced(
            file.path,
            "selected-base-revision",
            { baseRevision, winnerRevision: currentEntry ? currentEntry._rev : undefined },
            () => this.db.storeWithBaseRevision(readFile, baseRevision, true)
        );
        if (storedRevision === false) {
            return false;
        }
        await this.setProvenance(file.path, storedRevision, readFile.stat.mtime);
        await this.conflict.queueCheckFor(file.path);
        return true;
    }

    private async storeFileToDBFromRevision(
        info: UXFileInfoStub | UXFileInfo | UXInternalFileInfoStub | FilePathWithPrefix,
        force: boolean = false,
        onlyChunks: boolean = false,
        preferredBasePath?: FilePathWithPrefix,
        /** Set on the single retry after another writer advanced the revision the first attempt compared with. */
        retry?: StoreRetry
    ): Promise<boolean> {
        let file = await this.infoToStub(info);
        if (file == null) {
            this._log(`File ${tryGetFilePath(info)} is not exist on the storage`, LOG_LEVEL_VERBOSE);
            return false;
        }
        // const file = item.args.file;
        if (file.isInternal) {
            this._log(
                `Internal file ${file.path} is not allowed to be processed on processFileEvent`,
                LOG_LEVEL_VERBOSE
            );
            return false;
        }
        if (preferredBasePath && preferredBasePath !== file.path && this.fileReflectionProvenance) {
            await this.writeCoordinator.move(preferredBasePath, file.path as FilePathWithPrefix);
        }
        if (await this.getPendingPublicationRevision(file.path as FilePathWithPrefix)) {
            return this.recoverMissingPublication(file.path as FilePathWithPrefix);
        }
        // Chunk-only repair does not create a document revision and therefore
        // does not change which revision storage represents. It runs after the unfinished-copy check, so a
        // partial copy is not split into chunks.
        if (onlyChunks) {
            const readFile = await this.readFileFromStub(file);
            return await this.db.createChunks(readFile, force, true);
        }

        if (!force && (await this.isStorageUnchangedSinceReflected(file))) {
            this._log(`File ${file.path} is not changed since this device last reflected it`, LOG_LEVEL_VERBOSE);
            return true;
        }
        let readFile = await this.readFileFromStub(file);
        if (this.isAndroid()) {
            const path = file.path as FilePathWithPrefix;
            // Whatever waited for this file to show content runs first, so an incoming revision which arrived
            // while the file read as empty is reflected before this content is stored over it. That may have
            // written storage, so the file is read again.
            if (readFile.body.size > 0 && (await this.settleEmptyReadWithContent(path))) {
                const current = await this.storage.getFileStub(path);
                if (current == null) {
                    this._log(`File ${path} is not exist on the storage`, LOG_LEVEL_VERBOSE);
                    return false;
                }
                file = current;
                readFile = await this.readFileFromStub(current);
            }
            if (readFile.body.size === 0 && !(await this.isOwnEmptyReflection(path, readFile.stat))) {
                if (!this.isEmptyReadConfirmed(path)) {
                    // No revision and no conflicted revision is created from this read until it is settled. The
                    // store is accepted now and runs again then, with its original arguments.
                    const waiting = this.waitForEmptyReadToSettle(path, "store", () =>
                        this.storeFileToDBFromRevision(path, force, false, preferredBasePath)
                    );
                    if (!waiting)
                        this._log(`${path} reads as empty after unloading; it is not stored`, LOG_LEVEL_VERBOSE);
                    return waiting;
                }
                if (await this.databaseHoldsContent(path)) {
                    // An empty read never replaces content, however long it lasts. Deliberately emptying a file
                    // on Android therefore does not reach other devices; deleting it does.
                    this._log(`${path} stayed empty; the content in the database is kept`, LOG_LEVEL_VERBOSE);
                    return false;
                }
                if (
                    preferredBasePath &&
                    preferredBasePath !== path &&
                    (await this.databaseHoldsContent(preferredBasePath))
                ) {
                    // A renamed file which stays empty is not stored over the content it was renamed from. The
                    // source then stays in the database.
                    this._log(
                        `${path} stayed empty; it is not stored as the rename of ${preferredBasePath}, which has content`,
                        LOG_LEVEL_VERBOSE
                    );
                    return false;
                }
            }
        }
        // First, check the file on the database
        let loadedEntry = await this.fetchEntryForComparison(file);
        const entry = loadedEntry === false ? false : loadedEntry.entry;
        if (
            (this.offlinePreparationRequired || this.offlinePreparationPaths.has(file.path)) &&
            this.usesObjectStorage() &&
            !force
        ) {
            const record = await this.writeCoordinator.get(file.path as FilePathWithPrefix);
            if (!record) {
                const current = entry || (await this.db.fetchEntryMeta(file, undefined, true));
                if (current) {
                    if (
                        loadedEntry &&
                        !current.deleted &&
                        !current._deleted &&
                        (await isDocContentSame(loadedEntry.content, readFile.body))
                    ) {
                        await this.setProvenance(file.path, current._rev, readFile.stat.mtime);
                        return true;
                    }
                    const revision = await this.writeForced(
                        file.path,
                        "store-unrecorded-during-offline-preparation",
                        { siblingOf: current._rev, winnerRevision: current._rev },
                        () => this.db.storeAsConflictedRevisionWithResult(readFile, current._rev!, true)
                    );
                    if (!revision) return false;
                    await this.setProvenance(file.path, revision, readFile.stat.mtime);
                    await this.conflict.queueCheckFor(file.path);
                    return true;
                }
            }
        }
        const conflictedRevs = await this.db.getConflictedRevs(file);
        const isConflicted = conflictedRevs.length > 0;

        if (isConflicted) {
            const baseRevision = await this.getProvenBaseRevision(readFile, preferredBasePath);
            if (baseRevision) {
                const baseEntry = await this.fetchEntryForComparison(file, baseRevision);
                if (baseEntry && (await isDocContentSame(baseEntry.content, readFile.body)) && !force) {
                    await this.setProvenance(file.path, baseRevision, readFile.stat.mtime);
                    this._log(`File ${file.path} is not changed on its displayed conflict branch`, LOG_LEVEL_VERBOSE);
                    return true;
                }
                const storedRevision = await this.writeForced(
                    file.path,
                    "conflicted-displayed-branch",
                    { baseRevision, winnerRevision: entry ? entry._rev : undefined },
                    () => this.db.storeWithBaseRevision(readFile, baseRevision, true)
                );
                if (storedRevision === false) return false;
                if (preferredBasePath && preferredBasePath !== file.path) {
                    await this.deleteProvenance(preferredBasePath);
                }
                await this.setProvenance(file.path, storedRevision, readFile.stat.mtime);
                await this.conflict.queueCheckFor(file.path);
                return true;
            }
            // Missing chunks can make the winning entry body unavailable while its metadata
            // and revision tree remain readable. Preserving the local bytes as a sibling only
            // requires the exact winning revision; it does not require trusting its content.
            const currentEntry = entry || (await this.db.fetchEntryMeta(file, undefined, true));
            const currentRevision = currentEntry && currentEntry._rev;
            if (!currentRevision) {
                this._log(
                    `Could not preserve the unknown conflict branch for ${file.path}; no current revision is available`,
                    LOG_LEVEL_NOTICE
                );
                await this.conflict.queueCheckFor(file.path);
                return false;
            }
            const storedRevision = await this.writeForced(
                file.path,
                "conflicted-unknown-branch",
                { siblingOf: currentRevision, winnerRevision: currentRevision },
                () => this.db.storeAsConflictedRevisionWithResult(readFile, currentRevision, true)
            );
            if (storedRevision === false) {
                this._log(`Could not preserve the unknown conflict branch for ${file.path}`, LOG_LEVEL_NOTICE);
                await this.conflict.queueCheckFor(file.path);
                return false;
            }
            if (preferredBasePath && preferredBasePath !== file.path) {
                await this.deleteProvenance(preferredBasePath);
            }
            await this.setProvenance(file.path, storedRevision, readFile.stat.mtime);
            await this.conflict.queueCheckFor(file.path);
            return true;
        }

        if (!this.usesObjectStorage()) {
            // CouchDB retains its earlier storage and revision policy. The Object Storage path below uses content
            // identity and conditional writes to avoid creating siblings from successive local saves.
            if (!entry || entry.deleted || entry._deleted) {
                const storedRevision = await this.db.storeWithBaseRevision(readFile, entry && entry._rev, true);
                if (storedRevision === false) return false;
                if (preferredBasePath && preferredBasePath !== file.path)
                    await this.deleteProvenance(preferredBasePath);
                await this.setProvenance(file.path, storedRevision, readFile.stat.mtime);
                this.recheckIfStoredEmpty(readFile);
                return true;
            }
            if (!force) {
                let changed = this.path.compareFileFreshness(file, entry) !== EVEN;
                if (!changed) {
                    if (loadedEntry !== false && (await isDocContentSame(loadedEntry.content, readFile.body))) {
                        this.path.markChangesAreSame(readFile, readFile.stat.mtime, entry.mtime);
                    } else {
                        changed = true;
                    }
                }
                if (!changed) {
                    await this.setProvenance(file.path, entry._rev, readFile.stat.mtime);
                    this._log(`File ${file.path} is not changed`, LOG_LEVEL_VERBOSE);
                    return true;
                }
            }
            const storedRevision = await this.db.storeWithBaseRevision(readFile, entry._rev, true);
            if (storedRevision === false) return false;
            if (preferredBasePath && preferredBasePath !== file.path) await this.deleteProvenance(preferredBasePath);
            await this.setProvenance(file.path, storedRevision, readFile.stat.mtime);
            this.recheckIfStoredEmpty(readFile);
            return true;
        }

        if (!entry || entry.deleted || entry._deleted) {
            // If the file is not exist on the database, then it should be created.
            const baseRevision = entry ? entry._rev : undefined;
            const storedRevision = await this.db.storeWithLiveBaseRevision(readFile, baseRevision, true);
            if (storedRevision === false) {
                return await this.storeAgainFromCurrentState(file.path, force, preferredBasePath, baseRevision, retry);
            }
            return await this.recordStoredRevision(file.path, readFile, storedRevision, preferredBasePath);
        }

        // entry is exist on the database, check the difference between the file and the entry.
        if (!force) {
            // The content decides, not the modification time: storage which was only touched, or which this device
            // wrote itself under another time, is no new version. Contents of different sizes differ without being read.
            if (loadedEntry !== false && (await isDocContentSame(loadedEntry.content, readFile.body))) {
                // Both times belong to the same content, so they are not compared again.
                this.path.markChangesAreSame(readFile, readFile.stat.mtime, entry.mtime);
                await this.setProvenance(file.path, entry._rev, readFile.stat.mtime);
                this._log(`File ${file.path} is not changed`, LOG_LEVEL_VERBOSE);
                return true;
            }
        }
        // The compared content is not needed while the new revision is split and stored.
        loadedEntry = false;
        // Storage shows a revision on which the winner was made elsewhere, and the winner has not been reflected into
        // storage yet. Storing over the winner would drop its change, so the storage content is kept beside it.
        const shownRevision = force ? undefined : await this.revisionShownBeforeWinner(file, entry._rev);
        if (shownRevision === false) return false;
        if (shownRevision !== undefined) {
            return await this.keepBesideUnreflectedWinner(file, readFile, shownRevision, entry._rev, preferredBasePath);
        }
        // A retry after another writer replaced the revision this content was made on. Unless this device made the
        // replacing revision from storage, it lacks the storage content, which is then kept beside it.
        if (
            retry !== undefined &&
            retry.supersededRevision !== entry._rev &&
            !force &&
            !(await this.isStorageRecordedAsRevision(file.path, entry._rev))
        ) {
            return await this.preserveBesideConcurrentRevision(
                file.path,
                readFile,
                retry.supersededRevision,
                { reason: "retry-beside-concurrent-revision", winnerRevision: entry._rev },
                preferredBasePath
            );
        }
        const storedRevision = await this.db.storeWithLiveBaseRevision(readFile, entry._rev, true);
        if (storedRevision === false) {
            return await this.storeAgainFromCurrentState(file.path, force, preferredBasePath, entry._rev, retry);
        }
        return await this.recordStoredRevision(file.path, readFile, storedRevision, preferredBasePath);
    }

    /** Record the revision just stored from storage, and check the file again when it was stored while empty. */
    private async recordStoredRevision(
        path: FilePathWithPrefix,
        readFile: UXFileInfo,
        storedRevision: string,
        preferredBasePath: FilePathWithPrefix | undefined
    ): Promise<boolean> {
        if (preferredBasePath && preferredBasePath !== path) {
            await this.deleteProvenance(preferredBasePath);
        }
        await this.setProvenance(path, storedRevision, readFile.stat.mtime);
        this.recheckIfStoredEmpty(readFile);
        return true;
    }

    /**
     * Store the file once more from the current state, after another writer advanced the revision it was compared
     * with.
     *
     * The file and the database are read again, so successive stores of this device form one chain instead of
     * branching from the same revision. Another failure is left to the next storage event or scan of the file.
     */
    private async storeAgainFromCurrentState(
        path: FilePathWithPrefix,
        force: boolean,
        preferredBasePath: FilePathWithPrefix | undefined,
        supersededRevision: string | undefined,
        retry: StoreRetry | undefined
    ): Promise<boolean> {
        if (retry) {
            this._log(`${path} changed in the database again while it was stored; it is stored later`, LOG_LEVEL_INFO);
            return false;
        }
        this._log(
            `${path} changed in the database while it was stored; storing it from the current state`,
            LOG_LEVEL_VERBOSE
        );
        return await this.storeFileToDBFromRevision(path, force, false, preferredBasePath, { supersededRevision });
    }

    /**
     * Whether `revision` is the one this device last stored from storage or reflected into it.
     *
     * Only then does a store on it continue this device's chain. Missing or unreadable provenance cannot prove
     * that this device made the winner, so a retry preserves both versions.
     */
    private async isStorageRecordedAsRevision(
        path: FilePathWithPrefix,
        revision: string | undefined
    ): Promise<boolean> {
        if (!this.fileReflectionProvenance) return false;
        try {
            const record = await this.writeCoordinator.get(path);
            return record !== undefined && !record.pendingPublication && record.revision === revision;
        } catch {
            return false;
        }
    }

    /**
     * The revision storage shows by its provenance, when `winner` descends from it without being it.
     *
     * The winner was then made elsewhere on what storage shows, for example by another device, and has not been
     * reflected into storage yet. Without a record, or when the winner was not made on the recorded revision, this
     * cannot be told, and the file is stored on the winner as before.
     */
    private async revisionShownBeforeWinner(
        file: UXFileInfoStub | UXInternalFileInfoStub,
        winner: string | undefined
    ): Promise<string | false | undefined> {
        if (!this.fileReflectionProvenance || !winner) return undefined;
        const path = file.path as FilePathWithPrefix;
        try {
            const record = await this.writeCoordinator.get(path);
            if (!record || record.pendingPublication || record.revision === winner) return undefined;
            return (await this.db.isRevisionInHistory?.(path, record.revision, winner)) ? record.revision : undefined;
        } catch (ex) {
            this._log(`Could not check which revision ${path} shows in storage`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
            // An unreadable record cannot prove that storage includes the current winner.
            // Leave the local bytes in storage until provenance can be checked again.
            return false;
        }
    }

    /**
     * Keep storage content beside a winner which was made elsewhere on `shownRevision`, the revision storage shows.
     *
     * Storage which is unchanged since it showed that revision holds no local change: the reflection of the winner
     * replaces it, and nothing is stored. A local change was made without the change of the winner, and both are kept
     * as a conflict, as the reflection of the winner keeps them when it comes first.
     */
    private async keepBesideUnreflectedWinner(
        file: UXFileInfoStub | UXInternalFileInfoStub,
        readFile: UXFileInfo,
        shownRevision: string,
        winnerRevision: string | undefined,
        preferredBasePath: FilePathWithPrefix | undefined
    ): Promise<boolean> {
        const path = file.path as FilePathWithPrefix;
        const recorded = await this.matchStorageToRecord(file, 0, { expectedRevision: shownRevision });
        // A small file can change within a coarse filesystem clock tick without changing its size.
        // Retain the metadata shortcut only for large files, which must not be loaded into memory again.
        let unchanged = false;
        if (recorded) {
            if (recorded.stat.size >= RECOGNISE_REFLECTED_STORAGE_BYTES) {
                unchanged = true;
            } else {
                const shownEntry = await this.fetchEntryForComparison(file, shownRevision);
                unchanged = shownEntry !== false && (await isDocContentSame(shownEntry.content, readFile.body));
            }
        }
        if (unchanged) {
            this._log(`${path} still shows an earlier revision, which a newer one replaces`, LOG_LEVEL_VERBOSE);
            return true;
        }
        return await this.preserveBesideConcurrentRevision(
            path,
            readFile,
            shownRevision,
            { reason: "beside-unreflected-winner", winnerRevision },
            preferredBasePath
        );
    }

    /**
     * Keep storage content as a conflict on the revision it was made on, beside a newer revision another writer made.
     *
     * The newer revision was made without the storage content, for example by another device whose change has not
     * been reflected yet. Storing the content over it would drop that change without anyone seeing it.
     */
    private async preserveBesideConcurrentRevision(
        path: FilePathWithPrefix,
        readFile: UXFileInfo,
        supersededRevision: string | undefined,
        cause: { reason: ForcedSiblingWriteReason; winnerRevision: string | undefined },
        preferredBasePath: FilePathWithPrefix | undefined
    ): Promise<boolean> {
        const storedRevision = await this.writeForced(
            path,
            cause.reason,
            { baseRevision: supersededRevision, winnerRevision: cause.winnerRevision },
            () => this.db.storeWithBaseRevision(readFile, supersededRevision, true)
        );
        if (storedRevision === false) return false;
        if (preferredBasePath && preferredBasePath !== path) {
            await this.deleteProvenance(preferredBasePath);
        }
        await this.setProvenance(path, storedRevision, readFile.stat.mtime);
        this._log(`${path} changed while another revision of it arrived; both are kept as a conflict`, LOG_LEVEL_INFO);
        await this.conflict.queueCheckFor(path);
        return true;
    }

    private readonly emptyStoreRechecks = new Set<string>();

    /**
     * Check a file again shortly after it was stored while empty.
     *
     * Obsidian on Android can report a file as empty while concurrent writes are in progress, and its
     * content may reach storage moments later under nearly the same modification time. No further
     * storage event is raised for that, and the scan compares modification times at a 2-second
     * resolution, so the local change would otherwise stay unsynchronised until the file is edited
     * again. Storing again goes through the ordinary content comparison, under the lock of the storage
     * events of the file, so it does not branch beside one.
     */
    private recheckIfStoredEmpty(readFile: UXFileInfo) {
        if (createBlob(readFile.body).size !== 0) return;
        const path = readFile.path;
        if (this.emptyStoreRechecks.has(path)) return;
        this.emptyStoreRechecks.add(path);
        fireAndForget(async () => {
            try {
                for (const wait of EMPTY_STORE_RECHECK_DELAYS_MS) {
                    await delay(wait);
                    if (this.hostUnloaded) return;
                    const stat = await this.storage.stat(path);
                    if (!stat) return;
                    if (stat.size === 0) continue;
                    this._log(`${path} was stored while empty and has content now; storing it again`, LOG_LEVEL_INFO);
                    await this.storeFileToDBUnderFileEventLock(path as FilePathWithPrefix);
                    return;
                }
            } catch (ex) {
                this._log(`Could not check ${path} again after storing it while empty`, LOG_LEVEL_NOTICE);
                this._log(ex, LOG_LEVEL_VERBOSE);
            } finally {
                this.emptyStoreRechecks.delete(path);
            }
        });
    }

    /** Pending confirmations of empty reads on Android, one per path. */
    private readonly emptyReadConfirmations = new Map<string, EmptyReadConfirmation>();

    /** Paths whose emptiness held through every check, counted while their waiting operations run. */
    private readonly confirmedEmptyReads = new Map<string, number>();

    private emptyReadConfirmationsClosed = false;

    private isEmptyReadConfirmed(path: FilePathWithPrefix): boolean {
        return (this.confirmedEmptyReads.get(path) ?? 0) > 0;
    }

    /**
     * Whether storage still shows an empty revision this device itself wrote from the database.
     *
     * That emptiness is expected, so it is neither held back nor confirmed. A file this device wrote with content
     * and which reads as empty is not recognised here, because the revision it recorded is not empty.
     */
    private async isOwnEmptyReflection(path: FilePathWithPrefix, stat: { mtime: number }): Promise<boolean> {
        if (!(await this.isReflectedEmptiness(path, stat))) return false;
        try {
            const record = await this.writeCoordinator.get(path);
            if (!record) return false;
            const reflected = await this.db.fetchEntryMeta(path, record.revision, true);
            return Boolean(reflected) && reflected !== false && reflected.size === 0;
        } catch {
            return false;
        }
    }

    /** Whether the current database entry of `path` has content. */
    private async databaseHoldsContent(path: FilePathWithPrefix): Promise<boolean> {
        const current = await this.db.fetchEntryMeta(path, undefined, true);
        return Boolean(current) && current !== false && !current._deleted && !current.deleted && current.size > 0;
    }

    /**
     * Let an operation wait until the empty read of `path` on Android is settled.
     *
     * One confirmation runs per path, and every operation which arrives meanwhile waits in it with its original
     * arguments, so none is lost. The confirmation checks the file after 3 s, 15 s, 1 min, 5 min and 15 min. The
     * waiting operations run again as soon as the file has content, or, when it stayed empty through every check,
     * with the emptiness confirmed. After the host has unloaded, nothing waits any more and this returns false; the
     * scan of the next start reconciles the file.
     */
    private waitForEmptyReadToSettle(
        path: FilePathWithPrefix,
        kind: WaitingOperation["kind"],
        run: () => Promise<unknown>
    ): boolean {
        if (this.emptyReadConfirmationsClosed) return false;
        const operation: WaitingOperation = { kind, run };
        const pending = this.emptyReadConfirmations.get(path);
        if (pending) {
            pending.operations.push(operation);
            return true;
        }
        const confirmation: EmptyReadConfirmation = { operations: [operation], settled: false };
        this.emptyReadConfirmations.set(path, confirmation);
        this._log(
            `${path} reads as empty; it is published once content appears or the emptiness is confirmed`,
            LOG_LEVEL_INFO
        );
        fireAndForget(() => this.confirmEmptyRead(path, confirmation));
        return true;
    }

    private async confirmEmptyRead(path: FilePathWithPrefix, confirmation: EmptyReadConfirmation): Promise<void> {
        let confirmedEmpty = true;
        let lastCheckFailed = false;
        let failureLogged = false;
        for (const wait of ANDROID_EMPTY_READ_CONFIRM_DELAYS_MS) {
            const pause = cancelableDelay(wait);
            confirmation.cancelWait = () => pause.cancel();
            await pause.promise;
            if (confirmation.settled) return;
            let stat: UXStat | null;
            try {
                stat = await this.storage.stat(path);
                lastCheckFailed = false;
            } catch (ex) {
                // A failed check says nothing about the content, so the next check decides.
                lastCheckFailed = true;
                if (!failureLogged) {
                    failureLogged = true;
                    this._log(`Could not check ${path} again after it read as empty`, LOG_LEVEL_VERBOSE);
                    this._log(ex, LOG_LEVEL_VERBOSE);
                }
                continue;
            }
            if (confirmation.settled) return;
            // A removed file, like one with content, is settled; the waiting operations decide what follows.
            if (!stat || stat.size > 0) {
                confirmedEmpty = false;
                break;
            }
        }
        // Emptiness is confirmed only by a check which succeeded last.
        if (lastCheckFailed) confirmedEmpty = false;
        // The waiting operations run under the lock of storage events for this path, so they do not interleave
        // with an event which arrives meanwhile. Such an event may already have settled the confirmation.
        await this.serializedByFileEventPaths([path], async () => {
            if (confirmation.settled) return;
            await this.settleEmptyRead(path, confirmation, confirmedEmpty);
        });
    }

    /**
     * Run what waits for the empty read of `path` now, because the file reads with content.
     *
     * The caller already holds the lock of storage events for this path. Returns whether anything was waiting.
     */
    private async settleEmptyReadWithContent(path: FilePathWithPrefix): Promise<boolean> {
        const pending = this.emptyReadConfirmations.get(path);
        if (!pending || pending.settled) return false;
        await this.settleEmptyRead(path, pending, false);
        return true;
    }

    private async settleEmptyRead(
        path: FilePathWithPrefix,
        confirmation: EmptyReadConfirmation,
        confirmedEmpty: boolean
    ): Promise<void> {
        if (confirmation.settled) return;
        confirmation.settled = true;
        confirmation.cancelWait?.();
        if (this.emptyReadConfirmations.get(path) === confirmation) this.emptyReadConfirmations.delete(path);
        // An operation which reads the file as empty again from here starts a confirmation of its own.
        const operations = [
            ...confirmation.operations.filter((operation) => operation.kind === "reflection"),
            ...confirmation.operations.filter((operation) => operation.kind === "store"),
        ];
        this._log(
            `${path} ${confirmedEmpty ? "stayed empty" : "is settled"}; running ${operations.length} waiting operations`,
            LOG_LEVEL_VERBOSE
        );
        if (confirmedEmpty) this.confirmedEmptyReads.set(path, (this.confirmedEmptyReads.get(path) ?? 0) + 1);
        try {
            for (const operation of operations) {
                try {
                    await operation.run();
                } catch (ex) {
                    this._log(`Could not complete an operation which waited for ${path}`, LOG_LEVEL_NOTICE);
                    this._log(ex, LOG_LEVEL_VERBOSE);
                }
            }
        } finally {
            if (confirmedEmpty) {
                const remaining = (this.confirmedEmptyReads.get(path) ?? 1) - 1;
                if (remaining > 0) this.confirmedEmptyReads.set(path, remaining);
                else this.confirmedEmptyReads.delete(path);
            }
        }
    }

    /**
     * Stop every pending confirmation when the host unloads, so no timer calls into a closed handler.
     *
     * The waiting operations are not run; the scan of the next start reconciles those files again.
     */
    private closeEmptyReadConfirmations() {
        this.emptyReadConfirmationsClosed = true;
        for (const confirmation of this.emptyReadConfirmations.values()) {
            confirmation.settled = true;
            confirmation.cancelWait?.();
        }
        this.emptyReadConfirmations.clear();
    }

    /** Store a deletion on the revision storage displayed, so every other live branch is kept as a conflict. */
    private async deleteOnRevision(path: FilePathWithPrefix, revision: string): Promise<boolean> {
        const storedRevision = await this.writeForced(
            path,
            "deletion-on-recorded-revision",
            { baseRevision: revision },
            () => this.db.storeDeletionWithBaseRevision(path, revision)
        );
        if (storedRevision === false) return false;
        await this.deleteProvenance(path);
        await this.conflict.queueCheckFor(path);
        return true;
    }

    /**
     * The entry a deletion of `file` would be stored on, provided the content of its winning revision is here.
     *
     * The deletion is stored on the winning revision. While that revision's content has not arrived, this device has
     * never been able to show it, and deleting it would remove a newer version from another device unseen, so no
     * deletion is stored, as when the entry was loaded whole. The chunks of a binary entry are checked in small
     * batches without holding them, because loading a large file whole could exhaust the memory of a mobile device.
     * A text entry, and an entry the host cannot check that way, is loaded as before.
     */
    private async fetchEntryToDelete(
        file: UXFileInfoStub | FilePathWithPrefix
    ): Promise<MetaEntry | LoadedEntry | false> {
        const meta = await this.db.fetchEntryMeta(file, undefined, true);
        if (!meta || meta.deleted || meta._deleted) return meta;
        if (!isTextDocument(meta) && this.db.inspectBinaryContentFromMeta) {
            const availability = await this.db.inspectBinaryContentFromMeta(meta, true);
            if (availability === "streamable") return meta;
            if (availability === "missing") {
                this._log(
                    `The latest revision of ${meta.path} has not arrived completely, so its deletion is not stored`,
                    LOG_LEVEL_NOTICE
                );
                return false;
            }
        }
        return await this.db.fetchEntry(file, undefined, true, true);
    }

    async deleteFileFromDB(info: UXFileInfoStub | UXInternalFileInfoStub | FilePath): Promise<boolean> {
        const file = await this.infoToStub(info);
        const path = (typeof info === "string" ? info : tryGetFilePath(info)) as FilePathWithPrefix | undefined;
        if (
            (this.offlinePreparationRequired || (path && this.offlinePreparationPaths.has(path))) &&
            this.usesObjectStorage()
        ) {
            if (!path || (await this.storage.statHidden(path)) !== null) return false;
            let record: FileReflectionProvenanceRecord | undefined;
            try {
                record = await this.writeCoordinator.get(path);
            } catch (error) {
                if (error instanceof UnknownFileWriteStateError) return false;
                throw error;
            }
            if (!record || record.pendingPublication || record.incompleteWriteRevision) return false;
            return await this.deleteOnRevision(path, record.revision);
        }
        if (path !== undefined && (await this.getPendingPublicationRevision(path))) {
            return this.recoverMissingPublication(path);
        }
        if (file == null) {
            // infoToStub -> getFileStub stats the storage, but in the offline-scanner
            // `delete-db` path the file is by definition already gone from storage, so the
            // stub is always null and the delete silently no-ops (returns false). No
            // tombstone ever reaches the database and the next scan resurrects the file.
            // Fall back to a path-based database delete, the same approach the CLI `rm`
            // command uses (databaseFileAccess.delete accepts a bare path).
            if (path === undefined) {
                this._log(`File ${tryGetFilePath(info)} is not exist on the storage`, LOG_LEVEL_VERBOSE);
                return false;
            }
            const entryByPath = await this.fetchEntryToDelete(path as FilePathWithPrefix);
            if (!entryByPath || entryByPath.deleted || entryByPath._deleted) {
                this._log(
                    `File ${path} is not exist on the storage nor the database (or already deleted)`,
                    LOG_LEVEL_VERBOSE
                );
                return false;
            }
            const conflictedRevs = await this.db.getConflictedRevs(path);
            if (conflictedRevs.length > 0) {
                const provenance = await this.getProvenance(path);
                if (!provenance) {
                    this._log(
                        `The deleted storage file ${path} has conflicts, but its displayed revision is unknown; preserving every database branch`,
                        LOG_LEVEL_NOTICE
                    );
                    await this.conflict.queueCheckFor(path);
                    return true;
                }
                return await this.deleteOnRevision(path, provenance.revision);
            }
            this._log(`File ${path} is missing on storage; deleting from the database by path`, LOG_LEVEL_INFO);
            const deleted = await this.db.delete(path);
            if (deleted) await this.deleteProvenance(path);
            return deleted;
        }
        // const file = item.args.file;
        if (file.isInternal) {
            this._log(
                `Internal file ${file.path} is not allowed to be processed on processFileEvent`,
                LOG_LEVEL_VERBOSE
            );
            return false;
        }
        // First, check the file on the database
        const entry = await this.fetchEntryToDelete(file);
        if (!entry || entry.deleted || entry._deleted) {
            this._log(`File ${file.path} is not exist or already deleted on the database`, LOG_LEVEL_VERBOSE);
            return false;
        }
        // Check the file is already conflicted. if so, only the conflicted one should be deleted.
        const conflictedRevs = await this.db.getConflictedRevs(file);
        if (conflictedRevs.length > 0) {
            let baseRevision = (await this.getProvenance(file.path))?.revision;
            if (!baseRevision) {
                try {
                    const readFile = await this.readFileFromStub(file);
                    baseRevision = await this.findUniqueContentRevision(readFile);
                } catch {
                    // A deletion event can arrive after storage has removed the
                    // file, so content reconstruction is only opportunistic.
                }
            }
            if (!baseRevision) {
                this._log(
                    `The deleted storage file ${file.path} has conflicts, but its displayed revision is unknown; preserving every database branch`,
                    LOG_LEVEL_NOTICE
                );
                await this.conflict.queueCheckFor(file.path);
                return true;
            }
            const deletedBase = baseRevision;
            const storedRevision = await this.writeForced(
                file.path,
                "deletion-on-displayed-branch",
                { baseRevision: deletedBase, winnerRevision: entry._rev },
                () => this.db.storeDeletionWithBaseRevision(file.path, deletedBase)
            );
            if (storedRevision === false) return false;
            await this.deleteProvenance(file.path);
            await this.conflict.queueCheckFor(file.path);
            return true;
        }
        // Otherwise, the file should be deleted simply. This is the previous behaviour.
        const deleted = await this.db.delete(file);
        if (deleted) await this.deleteProvenance(file.path);
        return deleted;
    }

    async renameFileInDB(info: UXFileInfoStub | UXFileInfo, oldPath: FilePath | FilePathWithPrefix): Promise<boolean> {
        const newPath = getStoragePathFromUXFileInfo(info);
        const [oldDocumentId, newDocumentId] = await Promise.all([
            this.path.path2id(oldPath),
            this.path.path2id(newPath),
        ]);

        if (oldDocumentId === newDocumentId) {
            this._log(`Updating the stored path for case-only rename: ${oldPath} -> ${newPath}`, LOG_LEVEL_VERBOSE);
            return await this.storeFileToDBFromRevision(info, true, false, oldPath as FilePathWithPrefix);
        }

        const oldEntry = await this.db.fetchEntryMeta(oldPath, undefined, true);
        const newEntry = await this.db.fetchEntryMeta(newPath, undefined, true);
        if (newEntry && !newEntry.deleted && !newEntry._deleted) {
            this._log(
                `Refusing to overwrite the existing database entry while renaming ${oldPath} to ${newPath}`,
                LOG_LEVEL_NOTICE
            );
            return false;
        }
        // The source path is passed on, so an unfinished copy written under it is recognised and never
        // published under the new name.
        if (!(await this.storeFileToDB(info, true, false, oldPath as FilePathWithPrefix))) {
            this._log(`Failed to store rename target; preserving source in the database: ${oldPath}`, LOG_LEVEL_NOTICE);
            return false;
        }
        if (this.emptyReadConfirmations.has(newPath)) {
            // The target reads as empty on Android and waits to be stored. The source stays in the database until
            // then, so the file is never missing from it.
            return this.deleteRenameSourceOnceTargetIsStored(info, oldPath, newPath, oldEntry);
        }
        return await this.deleteRenameSource(info, oldPath, newPath, oldEntry);
    }

    /**
     * Delete the rename source after the waiting store of its target, in the same queue.
     *
     * Returns false when nothing can wait any more because the host has unloaded; the source is then kept.
     */
    private deleteRenameSourceOnceTargetIsStored(
        info: UXFileInfoStub | UXFileInfo,
        oldPath: FilePath | FilePathWithPrefix,
        newPath: FilePathWithPrefix,
        oldEntry: MetaEntry | false
    ): boolean {
        const waiting = this.waitForEmptyReadToSettle(newPath, "store", async () => {
            // The target read as empty again and waits once more; so does the source.
            if (this.emptyReadConfirmations.has(newPath)) {
                return this.deleteRenameSourceOnceTargetIsStored(info, oldPath, newPath, oldEntry);
            }
            const target = await this.db.fetchEntryMeta(newPath, undefined, true);
            if (!target || target.deleted || target._deleted) {
                this._log(`Rename target ${newPath} was not stored; preserving source ${oldPath}`, LOG_LEVEL_NOTICE);
                return false;
            }
            const current = (await this.storage.getFileStub(newPath)) ?? info;
            return await this.deleteRenameSource(current, oldPath, newPath, oldEntry);
        });
        if (!waiting) {
            this._log(
                `Rename target ${newPath} cannot wait after unloading; preserving source ${oldPath}`,
                LOG_LEVEL_VERBOSE
            );
        }
        return waiting;
    }

    private async deleteRenameSource(
        info: UXFileInfoStub | UXFileInfo,
        oldPath: FilePath | FilePathWithPrefix,
        newPath: FilePathWithPrefix,
        oldEntry: MetaEntry | false
    ): Promise<boolean> {
        if (!oldEntry || oldEntry.deleted || oldEntry._deleted) {
            this._log(`Rename source is not present in the database: ${oldPath}`, LOG_LEVEL_VERBOSE);
            return true;
        }

        const oldConflicts = await this.db.getConflictedRevs(oldPath);
        if (oldConflicts.length > 0) {
            let baseRevision = (await this.getProvenance(oldPath as FilePathWithPrefix))?.revision;
            if (!baseRevision) {
                const readFile = await this.readFileFromStub(info);
                const revisions = await this.db.findContentRevisions(oldPath as FilePathWithPrefix, readFile.body);
                baseRevision = revisions.length === 1 ? revisions[0] : undefined;
            }
            if (!baseRevision) {
                this._log(
                    `Renamed ${oldPath} to ${newPath}, but preserved every conflicted source branch because the displayed source revision is unknown`,
                    LOG_LEVEL_NOTICE
                );
                await this.conflict.queueCheckFor(oldPath as FilePathWithPrefix);
                return true;
            }
            const deletedBase = baseRevision;
            const storedRevision = await this.writeForced(
                oldPath as FilePathWithPrefix,
                "rename-source-deletion-on-displayed-branch",
                { baseRevision: deletedBase, winnerRevision: oldEntry._rev },
                () => this.db.storeDeletionWithBaseRevision(oldPath as FilePathWithPrefix, deletedBase)
            );
            if (storedRevision === false) return false;
            await this.deleteProvenance(oldPath as FilePathWithPrefix);
            await this.conflict.queueCheckFor(oldPath as FilePathWithPrefix);
            return true;
        }
        const deleted = await this.db.delete(oldPath as FilePathWithPrefix);
        if (deleted) await this.deleteProvenance(oldPath as FilePathWithPrefix);
        return deleted;
    }

    async deleteRevisionFromDB(
        info: UXFileInfoStub | FilePath | FilePathWithPrefix,
        rev: string
    ): Promise<boolean | undefined> {
        const path = getStoragePathFromUXFileInfo(info);
        const provenance = await this.getProvenance(path);
        const deleted = await this.db.delete(info, rev);
        if (deleted && provenance?.revision === rev) {
            await this.deleteProvenance(path);
        }
        return deleted;
    }

    async resolveConflictedByDeletingRevision(
        info: UXFileInfoStub | FilePath,
        rev: string
    ): Promise<boolean | undefined> {
        const path = getStoragePathFromUXFileInfo(info);
        const file = await this.infoToStub(info);
        const docEntry = await this.db.fetchEntryMeta(file ?? info, rev, true);
        if (!docEntry) {
            this._log(`Failed to read the conflicted revision ${rev} of ${path}`, LOG_LEVEL_VERBOSE);
            return false;
        }
        if (!(await this.deleteRevisionFromDB(info, rev))) {
            this._log(`Failed to delete the conflicted revision ${rev} of ${path}`, LOG_LEVEL_VERBOSE);
            return false;
        }
        // This legacy operation deliberately applies the branch which it has
        // just removed. The public exact-revision operation accepts only live
        // branches, so it cannot be used after the deletion. Preserve the old
        // ordering by applying the metadata captured before deletion, then
        // discard any provenance for the now non-live revision.
        if (!(await this.applyDatabaseEntryToStorage(docEntry, file, true))) {
            this._log(`Failed to apply the resolved revision ${rev} of ${path} to the storage`, LOG_LEVEL_VERBOSE);
            return false;
        }
        await this.deleteProvenance(path);
    }

    async dbToStorageWithSpecificRev(
        info: UXFileInfoStub | UXFileInfo | FilePath | FilePathWithPrefix | null,
        rev: string,
        force?: boolean
    ): Promise<boolean> {
        if (info == null) {
            this._log(`Cannot select database revision ${rev} without a file path`, LOG_LEVEL_VERBOSE);
            return false;
        }
        const file = await this.infoToStub(info);
        const databaseTarget = file ?? info;
        const [docEntry, currentEntry, conflictedRevisions] = await Promise.all([
            this.db.fetchEntryMeta(databaseTarget, rev, true),
            this.db.fetchEntryMeta(databaseTarget, undefined, true),
            this.db.getConflictedRevs(databaseTarget),
        ]);
        if (!docEntry) {
            this._log(`File ${tryGetFilePath(info)} is not exist on the database`, LOG_LEVEL_VERBOSE);
            return false;
        }
        const liveRevisions = new Set([
            ...(currentEntry && currentEntry._rev ? [currentEntry._rev] : []),
            ...conflictedRevisions,
        ]);
        if (!liveRevisions.has(rev)) {
            this._log(
                `Could not apply ${tryGetFilePath(info)} revision ${rev}; the selected revision is no longer live`,
                LOG_LEVEL_NOTICE
            );
            return false;
        }
        return await this.applyDatabaseEntryToStorage(docEntry, file, force, true);
    }

    async dbToStorage(
        entryInfo: MetaEntry | FilePathWithPrefix,
        info: UXFileInfoStub | UXFileInfo | FilePath | null,
        force?: boolean
    ): Promise<boolean> {
        const file = await this.infoToStub(info);
        const pathFromEntryInfo = typeof entryInfo === "string" ? entryInfo : this.getPath(entryInfo);
        const docEntry = await this.db.fetchEntryMeta(pathFromEntryInfo, undefined, true);
        if (!docEntry) {
            this._log(`File ${pathFromEntryInfo} is not exist on the database`, LOG_LEVEL_VERBOSE);
            return false;
        }
        return await this.applyDatabaseEntryToStorage(docEntry, file, force);
    }

    private async applyDatabaseEntryToStorage(
        docEntry: MetaEntry,
        file: UXFileInfoStub | UXFileInfo | null,
        force?: boolean,
        allowExistingConflicts: boolean = false
    ): Promise<boolean> {
        if (this.hostUnloaded) return false;
        const mode = file == null ? "create" : "modify";
        const path = this.getPath(docEntry);
        const settings = this.setting.currentSettings();
        // 1. Check if it already conflicted.
        const revs = await this.db.getConflictedRevs(path);
        if (revs.length > 0 && !allowExistingConflicts) {
            // Some conflicts are exist.
            if (settings.writeDocumentsIfConflicted) {
                // If configured to write the document even if conflicted, then it should be written.
                // NO OP
            } else {
                // If not, then it should be checked. and will be processed later (i.e., after the conflict is resolved).
                await this.conflict.queueCheckForIfOpen(path);
                return true;
            }
        }

        // The record is read before storage, so finding storage unchanged cannot record this revision over a store
        // of storage which finishes meanwhile; that store does not wait for this reflection.
        const recordBeforeReading = await this.readRecordBeforeReflecting(path);
        // 2. Check if the file is already exist on the storage.
        let existDoc = await this.storage.getStub(path);
        if (isFolderInfo(existDoc)) {
            this._log(`Folder ${path} is already exist on the storage as a folder`, LOG_LEVEL_VERBOSE);
            // We can do nothing, and other modules should also nothing to do.
            return true;
        }

        const stagesBinary =
            !isTextDocument(docEntry) &&
            (docEntry.size >= LARGE_BINARY_STREAM_BYTES ||
                (docEntry.children?.length ?? 0) >= LARGE_BINARY_STREAM_CHUNKS) &&
            Boolean(
                this.fileReflectionProvenance &&
                this.db.iterateBinaryContentFromMeta &&
                this.storage.writeBinaryFileInParts &&
                this.storage.supportsBinaryPartWrites?.()
            );
        const approvedTarget = stagesBinary ? await this.storage.statHidden(path) : (existDoc?.stat ?? null);
        if (stagesBinary && (approvedTarget?.type === "folder" || (approvedTarget && !existDoc))) return false;
        if (
            stagesBinary &&
            approvedTarget &&
            existDoc &&
            (approvedTarget.size !== existDoc.stat.size || approvedTarget.mtime !== existDoc.stat.mtime)
        )
            return false;

        // Check existence of both file and docEntry.
        const existOnDB = !(docEntry._deleted || docEntry.deleted || false);
        // Repeats this reflection with its original arguments when it has to wait for an empty read on Android.
        // Storage is resolved again, and an explicitly selected revision stays selected; any other reflection
        // applies the entry which is current by then. Waiting only happens without `force`.
        const selectedRevision = allowExistingConflicts ? docEntry._rev : undefined;
        const reflectAgain = () =>
            selectedRevision
                ? this.dbToStorageWithSpecificRev(stripAllPrefixes(path), selectedRevision)
                : this.dbToStorage(path, stripAllPrefixes(path));
        if (!existOnDB)
            return this.applyDatabaseDeletion(
                docEntry,
                Boolean(force),
                settings.writeDocumentsIfConflicted,
                reflectAgain
            );
        if (existDoc && existDoc.path !== path) {
            const [existingDocumentId, targetDocumentId] = await Promise.all([
                this.path.path2id(existDoc.path),
                this.path.path2id(path),
            ]);
            if (existingDocumentId !== targetDocumentId) {
                this._log(
                    `Refusing to overwrite ${existDoc.path} while applying the distinct path ${path}`,
                    LOG_LEVEL_NOTICE
                );
                return false;
            }
            if (getParentPath(existDoc.path) !== getParentPath(path)) {
                this._log(
                    `Refusing to apply a filename case change across differently cased parent directories: ${existDoc.path} -> ${path}`,
                    LOG_LEVEL_NOTICE
                );
                return false;
            }
            const renamedFile = await this.storage.renameFile(existDoc, path);
            if (!renamedFile) {
                this._log(`Could not apply the stored filename case: ${existDoc.path} -> ${path}`, LOG_LEVEL_NOTICE);
                return false;
            }
            // The file moved, so a mark describing it moves too. Dropping it would leave the partial content
            // at the new name unmarked, and the next event would preserve those bytes as a conflicted revision.
            if (this.fileReflectionProvenance)
                await this.writeCoordinator.move(existDoc.path as FilePathWithPrefix, path);
            existDoc = renamedFile;
        }
        // Okay, the file is exist on the database. Let's check the file is exist on the storage.
        if (existDoc && !force && (await this.isStorageUnchangedSinceReflected(existDoc, docEntry._rev))) {
            this._log(`File ${docEntry.path} is already reflected in storage`, LOG_LEVEL_VERBOSE);
            return true;
        }
        // The content is read only where it is needed. Sizes already decide whether content can be equal, and a
        // large attachment is written in parts, so it never has to exist as one buffer.
        let loadedContent: string | ArrayBuffer | undefined;
        const loadContent = async (): Promise<string | ArrayBuffer | false> => {
            if (loadedContent === undefined) {
                const read = await this.readEntryContentForStorage(docEntry, path, settings.processSizeMismatchedFiles);
                if (read === false) return false;
                loadedContent = read;
            }
            return loadedContent;
        };

        if (allowExistingConflicts && existDoc && !force && existDoc.stat.size === docEntry.size) {
            const docData = await loadContent();
            if (docData === false) return false;
            const readFile = await this.readFileFromStub(existDoc);
            if (await isDocContentSame(docData, readFile.body)) {
                await this.recordUnchangedReflection(path, recordBeforeReading, docEntry._rev, existDoc.stat.mtime);
                this.path.markChangesAreSame(docEntry, docEntry.mtime, existDoc.stat.mtime);
                return true;
            }
        }

        if (existDoc && !force) {
            // The file is exist on the storage. Let's check the difference between the file and the entry.
            // But, if force is true, then it should be updated.
            // Ok, we have to compare.
            let shouldApplied = false;
            // 1. if the time stamp is far different, then it should be updated.
            // Note: This checks only the mtime with the resolution reduced to 2 seconds.
            //       2 seconds it for the ZIP file's mtime. If not, we cannot backup the vault as the ZIP file.
            //       This is hardcoded on `compareMtime` of `src/common/utils.ts`.
            const freshness = this.path.compareFileFreshness(existDoc, docEntry);
            if (freshness !== EVEN) {
                shouldApplied = true;
            }
            // 2. if not, the content should be checked. Contents of different sizes cannot be equal, so that
            //    difference is decided without reading either side.
            if (!shouldApplied && existDoc.stat.size !== docEntry.size) {
                shouldApplied = true;
            }

            if (!shouldApplied) {
                const docData = await loadContent();
                if (docData === false) return false;
                const readFile = await this.readFileFromStub(existDoc);
                if (await isDocContentSame(docData, readFile.body)) {
                    // The content is same. So, we do not need to update the file.
                    shouldApplied = false;
                    // Timestamp is different but the content is same. therefore, two timestamps should be handled as same.
                    // So, mark the changes are same.
                    this.path.markChangesAreSame(docEntry, docEntry.mtime, existDoc.stat.mtime);
                } else {
                    shouldApplied = true;
                }
            }
            if (!shouldApplied) {
                await this.recordUnchangedReflection(path, recordBeforeReading, docEntry._rev, existDoc.stat.mtime);
                this._log(`File ${docEntry.path} is not changed`, LOG_LEVEL_VERBOSE);
                return true;
            }
            if (!force && !settings.writeDocumentsIfConflicted) {
                // Recognising an incoming version which merely extends the local text needs that text. Binary
                // content of a different size can never be such an extension, so it is not read for this.
                if (loadedContent === undefined && isTextDocument(docEntry)) {
                    const docData = await loadContent();
                    if (docData === false) return false;
                }
                const preserved = await this.preserveUnsyncedStorageAsConflict(
                    path,
                    existDoc,
                    docEntry,
                    reflectAgain,
                    loadedContent,
                    recordBeforeReading
                );
                if (preserved === REFLECTION_NOT_APPLIED) return false;
                if (preserved) {
                    return true;
                }
            }
            // Let's apply the changes.
        } else {
            this._log(
                `File ${docEntry.path} ${existDoc ? "(new) " : ""} ${force ? " (forced)" : ""}`,
                LOG_LEVEL_VERBOSE
            );
        }
        // Storage content which had to be preserved has been preserved by now, so a large attachment can be
        // written in parts. Holding the whole file as one buffer, as the general path does, exhausts memory on
        // a mobile device, and that also applies when an existing or partially written file is replaced.
        // The host may have unloaded during the preservation above; the parts branch publishes to storage, so it
        // is gated here as the general write below is.
        if (this.hostUnloaded) return false;
        if (stagesBinary) {
            const streamed = await this.writeEntryToStorageInParts(docEntry, path, mode, approvedTarget);
            if (streamed !== "unsupported") {
                return streamed;
            }
        }
        const docData = await loadContent();
        if (docData === false) {
            return false;
        }
        // The host may have unloaded while the content was gathered; nothing is written then.
        if (this.hostUnloaded) return false;
        await this.storage.ensureDir(path);
        const writeOptions = { ctime: docEntry.ctime, mtime: docEntry.mtime };
        const ret = await this.storage.writeFileAuto(path, docData, writeOptions);
        await this.storage.touched(path);
        if (ret && this.isAndroid()) {
            await this.rewriteUntilSizeIsReported(path, docData, writeOptions);
        }
        if (ret) {
            const storedStat = await this.storage.stat(path);
            this.markWrittenTimeAsSame(path, storedStat, docEntry);
            if (this.fileReflectionProvenance) {
                await this.setProvenance(path, docEntry._rev, storedStat?.mtime, true);
            }
        }
        this.storage.triggerFileEvent(mode, path);
        return ret;
    }
    /**
     * Remember that the modification time storage shows after writing an entry belongs to that entry.
     *
     * A file system may not keep the time the entry asked for, for example on Android. The scan and the storage
     * event of the written file then see an equal time instead of a newer file, so neither stores it as a new version.
     */
    private markWrittenTimeAsSame(path: FilePathWithPrefix, written: { mtime: number } | null, docEntry: MetaEntry) {
        if (this.usesObjectStorage() && written) this.path.markChangesAreSame(path, written.mtime, docEntry.mtime);
    }

    /**
     * Write a file with content again while it reads back as empty right after this device wrote it.
     *
     * Android's shared storage can keep a freshly written file at size zero for minutes while the content is
     * already on disk, and every reader then sees nothing. Writing the file again corrects it at once, where
     * renaming or touching it does not. Only a read of zero bytes counts: any other size may be someone else's
     * change, and an empty file this device wrote is expected to read as empty. When the file still reads as empty
     * after the last attempt, the empty read is held back by the confirmation of empty reads instead.
     */
    private async rewriteUntilSizeIsReported(
        path: FilePathWithPrefix,
        data: string | ArrayBuffer,
        options: { ctime: number; mtime: number }
    ): Promise<void> {
        const writtenSize = createBlob(data).size;
        if (writtenSize === 0) return;
        for (let attempt = 1; ; attempt++) {
            const stat = await this.storage.stat(path);
            if (!stat || stat.size !== 0) return;
            if (attempt > ANDROID_REWRITE_ATTEMPTS) {
                this._log(`${path} still reads as empty after writing it again`, LOG_LEVEL_NOTICE);
                return;
            }
            this._log(
                `${path} reads as empty instead of ${writtenSize} bytes after writing it; writing it again`,
                LOG_LEVEL_INFO
            );
            await delay(ANDROID_REWRITE_PAUSE_MS);
            if (!(await this.storage.writeFileAuto(path, data, options))) return;
            await this.storage.touched(path);
        }
    }

    private async applyDatabaseDeletion(
        docEntry: MetaEntry,
        force: boolean,
        writeIfConflicted: boolean,
        reflectAgain: () => Promise<boolean>
    ): Promise<boolean> {
        const path = this.getPath(docEntry);
        const operation = async () => {
            const latest = await this.db.fetchEntryMeta(path, undefined, true);
            if (!latest || latest._rev !== docEntry._rev || (!latest.deleted && !latest._deleted)) return false;
            const current = await this.storage.getStub(path);
            if (isFolderInfo(current)) return false;
            if (current) {
                if (!force && !writeIfConflicted) {
                    const preserved = await this.preserveUnsyncedStorageAsConflict(path, current, latest, reflectAgain);
                    if (preserved === REFLECTION_NOT_APPLIED) return false;
                    if (preserved) return true;
                }
                await this.storage.deleteVaultItem(path);
            }
            if (!(await this.confirmAbsent(path))) return false;
            if (this.fileReflectionProvenance) await this.writeCoordinator.discardForDatabaseDeletion(path);
            return true;
        };
        return this.fileReflectionProvenance ? this.writeCoordinator.run(path, operation) : operation();
    }

    private async writeEntryToStorageInParts(
        docEntry: MetaEntry,
        path: FilePathWithPrefix,
        mode: string,
        approvedTarget: UXStat | null
    ): Promise<boolean | "unsupported"> {
        const iterate = this.db.iterateBinaryContentFromMeta;
        const write = this.storage.writeBinaryFileInParts;
        if (!iterate || !write || !docEntry._rev) return "unsupported";
        return this.writeCoordinator.run(path, async () => {
            await this.writeCoordinator.get(path);
            await this.storage.ensureDir(path);
            // The staged publication below replaces the file; the host may have unloaded while the directory was
            // ensured, so this is the parts branch's own terminal check before it writes.
            if (this.hostUnloaded) return false;
            let token: string | undefined;
            try {
                const written = await write.call(
                    this.storage,
                    path,
                    iterate.call(this.db, docEntry),
                    {
                        expectedTarget: approvedTarget,
                        size: docEntry.size,
                        beforePublish: async () => {
                            token = await this.writeCoordinator.begin(path, docEntry._rev!);
                        },
                        afterPublish: async (stat) => {
                            if (!token || stat.type !== "file" || stat.size !== docEntry.size)
                                throw new Error("Publication was not confirmed");
                            this.markWrittenTimeAsSame(path, stat, docEntry);
                            await this.writeCoordinator.reflect(path, docEntry._rev!, stat.mtime, true, token);
                        },
                    },
                    { ctime: docEntry.ctime, mtime: docEntry.mtime }
                );
                if (!written) return false;
                await this.storage.touched(path);
                this.storage.triggerFileEvent(mode, path);
                return true;
            } catch (error) {
                // The target is complete or missing behind a durable mark. Never fall back to a whole buffer.
                this._log(
                    `Staged publication of ${path} did not finish; the existing queue may retry it`,
                    LOG_LEVEL_NOTICE
                );
                this._log(error, LOG_LEVEL_VERBOSE);
                return false;
            }
        });
    }

    private async confirmAbsent(path: FilePathWithPrefix): Promise<boolean> {
        return !(await this.storage.isExistsIncludeHidden(path).catch((): boolean => true));
    }

    private async getPendingPublicationRevision(path: FilePathWithPrefix): Promise<string | undefined> {
        if (!this.fileReflectionProvenance) return undefined;
        return this.writeCoordinator.missingPublication(path);
    }

    private async recoverMissingPublication(path: FilePathWithPrefix): Promise<boolean> {
        const entry = await this.db.fetchEntryMeta(path, undefined, true);
        if (!entry) return false;
        // Conflicts and an existing replacement still use the ordinary preservation flow; no forced overwrite.
        return this.applyDatabaseEntryToStorage(entry, null);
    }

    /**
     * Read the database content which is about to be reflected into storage.
     *
     * Binary entries are assembled batch by batch into a single buffer so that a large attachment is held
     * once instead of as chunk text plus several decoded copies. Text entries, legacy encodings, accepted
     * size mismatches and hosts without batched reading keep the general path.
     */
    private async readEntryContentForStorage(
        docEntry: MetaEntry,
        path: FilePathWithPrefix,
        processSizeMismatchedFiles: boolean
    ): Promise<string | ArrayBuffer | false> {
        // Content which a removal took from the remote cannot be read and is not missing by fault: a later revision
        // replaced this one in the remote and is to follow. Failing to read it is no notice. Other missing content is.
        const removed = this.isContentRemovedFromRemote(docEntry);
        const failureLogLevel = removed ? LOG_LEVEL_VERBOSE : LOG_LEVEL_NOTICE;
        const notRead = () => {
            this._log(
                removed
                    ? `File ${path} (${docEntry._rev}) is not reflected; the remote no longer holds its content`
                    : `File ${path} is not exist on the database`,
                LOG_LEVEL_VERBOSE
            );
            return false as const;
        };
        if (!isTextDocument(docEntry) && this.db.fetchBinaryContentFromMeta) {
            const binary = await this.db.fetchBinaryContentFromMeta(docEntry, true, failureLogLevel);
            if (binary === false) return notRead();
            if (binary.status === "ok") {
                return binary.data;
            }
            // (Zero is a special case, may be created by some APIs and it might be acceptable).
            if (binary.status === "size-mismatch" && !processSizeMismatchedFiles && docEntry.size != 0) {
                this._log(
                    `File ${path} seems to be corrupted! Writing prevented. (${docEntry.size} != ${binary.decodedSize})`,
                    LOG_LEVEL_NOTICE
                );
                return false;
            }
        }
        const docRead = await this.db.fetchEntryFromMeta(docEntry, true, false, failureLogLevel);
        if (!docRead) return notRead();
        // If we want to process size mismatched files -- in case of having files created by some integrations, enable the toggle.
        if (!processSizeMismatchedFiles) {
            // Check the file is not corrupted
            // (Zero is a special case, may be created by some APIs and it might be acceptable).
            if (docRead.size != 0 && docRead.size !== readAsBlob(docRead).size) {
                this._log(
                    `File ${path} seems to be corrupted! Writing prevented. (${docRead.size} != ${readAsBlob(docRead).size})`,
                    LOG_LEVEL_NOTICE
                );
                return false;
            }
        }
        return readContent(docRead);
    }

    /** Whether a removal which the active replicator learnt of took a chunk of this entry from the remote. */
    private isContentRemovedFromRemote(entry: MetaEntry): boolean {
        const replicator = this.replication.replicatorService?.peekActiveReplicator();
        return replicator?.isContentRemovedFromRemote(entry.children ?? []) ?? false;
    }

    /**
     * Whether an empty file in storage is the state this device itself wrote from the database.
     *
     * A file which was reflected empty is not local work, so newer content replaces it without a conflict.
     * A file the user emptied carries a modification time this device never recorded.
     */
    private async isReflectedEmptiness(
        path: FilePathWithPrefix,
        stat: { mtime: number } | null | undefined
    ): Promise<boolean> {
        if (!this.fileReflectionProvenance || !stat) return false;
        let record: FileReflectionProvenanceRecord | undefined;
        try {
            record = await this.writeCoordinator.get(path);
        } catch {
            return false;
        }
        if (!record || record.pendingPublication || record.observedStorageMtime === undefined) return false;
        // Only a record written by a reflection proves that the database produced what storage holds. A record
        // written while storing storage into the database describes a file the device merely read.
        if (record.pendingPublication || !record.reflectedFromDatabase) return false;
        return record.observedStorageMtime === stat.mtime;
    }

    /**
     * Whether the emptiness in storage is an empty revision this device recorded, which the incoming revision was
     * made on.
     *
     * The incoming revision has then seen that emptiness, so storage holds no local work, whether the record came
     * from a reflection or from storing the file. Storage must still show the recorded time, and a check which
     * fails never decides for replacing.
     */
    private async isRecordedEmptinessInHistory(
        path: FilePathWithPrefix,
        stat: { mtime: number } | null | undefined,
        incomingEntry: MetaEntry
    ): Promise<boolean> {
        if (!this.fileReflectionProvenance || !stat || !incomingEntry._rev) return false;
        try {
            const record = await this.writeCoordinator.get(path);
            if (!record || record.pendingPublication || record.observedStorageMtime !== stat.mtime) return false;
            const recorded = await this.db.fetchEntryMeta(path, record.revision, true);
            if (!recorded || recorded._deleted || recorded.deleted || recorded.size !== 0) return false;
            return (await this.db.isRevisionInHistory?.(path, record.revision, incomingEntry._rev)) ?? false;
        } catch (ex) {
            this._log(`Could not check whether ${path} is empty as a recorded revision`, LOG_LEVEL_VERBOSE);
            this._log(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }

    /**
     * Preserve storage content which the incoming entry would replace, unless it is already known.
     *
     * `reflectAgain` repeats the whole reflection with its original arguments. It runs when an empty read on
     * Android has to be settled first, so the file is then compared, preserved or replaced as its content requires.
     * `REFLECTION_NOT_APPLIED` means the reflection can neither wait nor proceed, and storage must stay unchanged.
     */
    private async preserveUnsyncedStorageAsConflict(
        path: FilePathWithPrefix,
        existDoc: UXFileInfoStub,
        incomingEntry: MetaEntry,
        reflectAgain: () => Promise<boolean>,
        incomingContent?: string | string[] | Blob | ArrayBuffer,
        /** The provenance record read before storage; without it the incoming revision is never treated as shown. */
        recordBefore?: { record: FileReflectionProvenanceRecord | undefined }
    ): Promise<boolean | typeof REFLECTION_NOT_APPLIED> {
        if (await this.isStorageUnchangedSinceRevisionInHistory(path, existDoc, incomingEntry)) {
            this._log(
                `${path} still holds a revision the incoming one was made on; it is not read for local changes`,
                LOG_LEVEL_VERBOSE
            );
            return false;
        }
        let readFile = await this.readFileFromStub(existDoc);
        if (this.isAndroid() && readFile.body.size === 0) {
            const stat = await this.storage.stat(path);
            if (stat?.size === 0) {
                // On Android the content may be on disk behind a stale empty size. Replacing the file would destroy
                // it, and preserving the read would publish an empty conflicted revision. The incoming revision or
                // deletion therefore waits until content appears or the emptiness is confirmed, and is then
                // applied without preserving the empty read. Emptiness this device reflected itself is not local
                // work and is replaced at once.
                if (this.isEmptyReadConfirmed(path) || (await this.isReflectedEmptiness(path, stat))) return false;
                if (this.waitForEmptyReadToSettle(path, "reflection", reflectAgain)) return true;
                this._log(
                    `${path} reads as empty after unloading; the incoming change is not applied`,
                    LOG_LEVEL_VERBOSE
                );
                return REFLECTION_NOT_APPLIED;
            }
        }
        if (incomingContent && (await isDocContentSame(incomingContent, readFile.body))) {
            return false;
        }
        if (!incomingEntry._rev) {
            return false;
        }
        // The incoming revision may be this device's own: a scan or a queued reflection reflects the winner while the
        // storage event of a later save still waits. Storage then holds a later state of that revision, which must
        // extend it; kept as a conflict on its parent it would branch beside this device's own revision.
        const shown = await this.storageRevisionRelativeTo(path, recordBefore, incomingEntry._rev);
        if (shown === "descendant") {
            this._log(
                `${path} shows a revision made on ${incomingEntry._rev}; that older revision is not reflected`,
                LOG_LEVEL_VERBOSE
            );
            return true;
        }
        // An emptied file keeps the existing preservation as a conflict below.
        if (shown === "same" && recordBefore && createBlob(readFile.body).size > 0) {
            if (incomingContent === undefined) {
                const incoming = await this.fetchEntryForComparison(existDoc, incomingEntry._rev);
                if (incoming !== false && (await isDocContentSame(incoming.content, readFile.body))) return false;
            }
            return await this.extendOwnRevisionFromStorage(path, readFile, incomingEntry._rev, recordBefore);
        }
        if (incomingContent && (await isIncomingTextClearExtension(incomingContent, readFile.body))) {
            return false;
        }
        // A file which is empty in storage while the incoming entry is not must be preserved, even though an
        // empty revision usually exists in the history of a file which was created empty. Sizes decide it, so
        // this also covers an attachment whose content was never loaded. A fresh stat confirms the emptiness,
        // because a file can be reported as empty for a moment while it is being written. Emptiness which this
        // device itself reflected is not local work and is replaced without a conflict.
        const localStat = createBlob(readFile.body).size === 0 ? await this.storage.stat(path) : undefined;
        if (localStat && localStat.size > 0) {
            // The body was read before the content landed. Preserving it would store a spurious empty
            // revision, so the file is read again.
            readFile = await this.readFileFromStub(existDoc);
        }
        const localIsEmpty = localStat?.size === 0;
        if (localIsEmpty && incomingEntry.size > 0 && !(await this.isReflectedEmptiness(path, localStat))) {
            if (await this.isRecordedEmptinessInHistory(path, localStat, incomingEntry)) {
                this._log(
                    `${path} is empty as a revision the incoming one was made on; it is replaced`,
                    LOG_LEVEL_VERBOSE
                );
                return false;
            }
            const incomingRevision = incomingEntry._rev;
            const storedRevision = await this.writeForced(
                path,
                "reflection-preserve-emptied",
                { siblingOf: incomingRevision, winnerRevision: incomingRevision },
                () => this.db.storeAsConflictedRevisionWithResult(readFile, incomingRevision, true)
            );
            if (storedRevision === false) {
                this._log(`Prevented overwriting the emptied local file ${path}`, LOG_LEVEL_NOTICE);
                return true;
            }
            await this.setProvenance(path, storedRevision, readFile.stat.mtime);
            this._log(`Preserved the emptied local file ${path} as a conflict`, LOG_LEVEL_NOTICE);
            await this.conflict.queueCheckFor(path);
            return true;
        }
        if (await this.db.hasContentInRevisionHistory(path, readFile.body, incomingEntry._rev)) {
            return false;
        }
        const incomingRevision = incomingEntry._rev;
        const storedRevision = await this.writeForced(
            path,
            "reflection-preserve-local-change",
            { siblingOf: incomingRevision, winnerRevision: incomingRevision },
            () => this.db.storeAsConflictedRevisionWithResult(readFile, incomingRevision, true)
        );
        if (storedRevision === false) {
            this._log(`Prevented overwriting unsynchronised local changes for ${path}`, LOG_LEVEL_NOTICE);
            return true;
        }
        await this.setProvenance(path, storedRevision, readFile.stat.mtime);
        this._log(`Preserved unsynchronised local changes as a conflict for ${path}`, LOG_LEVEL_NOTICE);
        await this.conflict.queueCheckFor(path);
        return true;
    }

    private async _anyHandlerProcessesFileEvent(item: FileEventItem): Promise<boolean> {
        if (this.hostUnloaded) return false;
        if (item.restoredFromPreviousRuntime) {
            return await this._processRestoredFileEvent(item);
        }
        const eventItem = item.args;
        const type = item.type;
        const path = eventItem.file.path;
        if (!(await this.isCurrentPathSelected(path))) {
            return false;
        }
        if (type === "RENAME" && !eventItem.oldPath) {
            this._log(`Rename event for ${path} has no source path`, LOG_LEVEL_VERBOSE);
            return false;
        }
        const eventPaths = type === "RENAME" ? [path, eventItem.oldPath as FilePathWithPrefix] : [path];
        return await this.serializedByFileEventPaths(eventPaths, async () => {
            // The host may have unloaded while this event waited for its turn.
            if (this.hostUnloaded) return false;
            switch (type) {
                case "CREATE":
                case "CHANGED":
                    return await this.storeFileToDB(item.args.file);
                case "DELETE":
                    return await this.deleteFileFromDB(item.args.file);
                case "RENAME":
                    return await this.renameFileInDB(
                        item.args.file as UXFileInfoStub,
                        item.args.oldPath as FilePathWithPrefix
                    );
                case "INTERNAL":
                    // this should be handled on the other module.
                    return false;
                default:
                    this._log(`Unsupported event type: ${type as string}`, LOG_LEVEL_VERBOSE);
                    return false;
            }
        });
    }

    private async serializedByFileEventPaths<T>(
        eventPaths: readonly FilePathWithPrefix[],
        callback: (isSameDocument: boolean) => Promise<T>
    ): Promise<T> {
        const documentIds = await Promise.all(eventPaths.map((eventPath) => this.path.path2id(eventPath)));
        const lockKeys = [...new Set(documentIds)].sort().map((documentId) => `processFileEvent-${documentId}`);
        return await serializedByKeys(lockKeys, () =>
            callback(documentIds.length === 2 && documentIds[0] === documentIds[1])
        );
    }

    /**
     * Revalidate a persisted storage operation against the current storage state.
     *
     * Snapshot entries preserve operation intent and ordering only. Their file
     * stub, timestamps, and existence assumptions can be stale after a restart.
     * Current inclusion is therefore read from storage, while destructive work
     * is allowed only after current absence has been observed.
     */
    private async _processRestoredFileEvent(item: FileEventItem): Promise<boolean> {
        const eventItem = item.args;
        const type = item.type;
        const path = eventItem.file.path;
        if (type === "RENAME" && !eventItem.oldPath) {
            this._log(`Rename event for ${path} has no source path`, LOG_LEVEL_VERBOSE);
            return true;
        }

        const eventPaths = type === "RENAME" ? [path, eventItem.oldPath as FilePathWithPrefix] : [path];
        return await this.serializedByFileEventPaths(eventPaths, async (isSameDocument) => {
            let action: RestoredFileEventAction;
            try {
                action = await this._planRestoredFileEvent(item, isSameDocument);
            } catch (ex) {
                this.logRestoredEventValidationFailure(path, ex);
                return true;
            }

            switch (action.kind) {
                case "none":
                    return true;
                case "store":
                    return await this.storeFileToDB(action.file);
                case "delete":
                    return action.baseRevision
                        ? await this.deleteOnRevision(action.path as FilePathWithPrefix, action.baseRevision)
                        : await this.deleteFileFromDB(action.path);
                case "rename":
                    return await this.renameFileInDB(action.file, action.oldPath);
            }
        });
    }

    private async _planRestoredFileEvent(
        item: FileEventItem,
        isSameDocument: boolean
    ): Promise<RestoredFileEventAction> {
        const path = item.args.file.path;
        switch (item.type) {
            case "CREATE":
            case "CHANGED": {
                const current = this.getExactCurrentFile(await this.storage.getStub(path), path);
                if (!current || !(await this.isCurrentFileSelected(current))) return { kind: "none" };
                return (await this.holdsRecordedRevision(current))
                    ? { kind: "none" }
                    : { kind: "store", file: current };
            }
            case "DELETE": {
                const current = await this.storage.getStub(path);
                if (current !== null || !(await this.canApplyRestoredDeletion(path))) return { kind: "none" };
                return await this._planRestoredDeletion(item.args.file);
            }
            case "RENAME":
                return await this._planRestoredRename(path, item.args.oldPath as FilePathWithPrefix, isSameDocument);
            case "INTERNAL":
                return { kind: "none" };
            default:
                this._log(`Unsupported event type: ${item.type as string}`, LOG_LEVEL_VERBOSE);
                return { kind: "none" };
        }
    }

    private async _planRestoredRename(
        newPath: FilePathWithPrefix,
        oldPath: FilePathWithPrefix,
        isSameDocument: boolean
    ): Promise<RestoredFileEventAction> {
        if (isSameDocument) {
            const currentTarget = this.getExactCurrentFile(await this.storage.getStub(newPath), newPath);
            if (!currentTarget || !(await this.isCurrentFileSelected(currentTarget))) {
                return { kind: "none" };
            }
            return { kind: "rename", file: currentTarget, oldPath };
        }

        const currentTargetItem = await this.storage.getStub(newPath);
        let currentSourceItem: UXFileInfoStub | UXFolderInfo | null = null;
        let sourceWasInspected = true;
        try {
            currentSourceItem = await this.storage.getStub(oldPath);
        } catch (ex) {
            sourceWasInspected = false;
            this.logRestoredEventValidationFailure(oldPath, ex);
        }
        const currentTarget = this.getExactCurrentFile(currentTargetItem, newPath);
        if (currentTargetItem !== null) {
            if (!currentTarget || !(await this.isCurrentFileSelected(currentTarget))) {
                return { kind: "none" };
            }
            if (!sourceWasInspected || currentSourceItem !== null || !(await this.canApplyRestoredDeletion(oldPath))) {
                return { kind: "store", file: currentTarget };
            }
            return { kind: "rename", file: currentTarget, oldPath };
        }

        if (!sourceWasInspected || currentSourceItem !== null || !(await this.canApplyRestoredDeletion(oldPath))) {
            return { kind: "none" };
        }
        return { kind: "delete", path: oldPath as FilePath };
    }

    /**
     * Whether storage holds the revision this device last recorded for the file.
     *
     * A revalidated event says only that storage may have changed while no watcher reported it. Storage which
     * still holds exactly what this device reflected or stored carries no local work. Storing it again would
     * publish unchanged content as a new revision, or replace a newer revision which has reached the database
     * but not yet storage. A file restored after its deletion is local work and is stored. A large file is
     * recognised, as for the storage event of our own write, by the recorded modification time and size only,
     * so its content is not read here. In every other case, including when the record cannot be checked, the
     * file is stored as before.
     */
    private async holdsRecordedRevision(file: UXFileInfoStub): Promise<boolean> {
        try {
            const record = await this.getProvenance(file.path as FilePathWithPrefix);
            if (!record) return false;
            const [stat, recordedMeta, winner] = await Promise.all([
                this.storage.stat(file.path),
                this.db.fetchEntryMeta(file, record.revision, true),
                this.db.fetchEntryMeta(file, undefined, true),
            ]);
            if (!stat || !recordedMeta || recordedMeta.size !== stat.size) return false;
            if (!winner || winner._deleted || winner.deleted) return false;
            if (stat.size >= RECOGNISE_REFLECTED_STORAGE_BYTES) return record.observedStorageMtime === stat.mtime;
            const recorded = await this.fetchEntryForComparison(file, record.revision);
            if (recorded === false) return false;
            const readFile = await this.readFileFromStub(file);
            return await isDocContentSame(recorded.content, readFile.body);
        } catch (ex) {
            this._log(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }

    /**
     * Plan a revalidated deletion, which may predate a newer revision reaching the database.
     *
     * When storage last displayed an older revision than the current one, the deletion is stored on that
     * revision, so the newer one becomes a conflict instead of being removed silently. Without a record, for
     * example after this device reflected a remote deletion, a rule like that of the Offline Scanner decides:
     * the deletion applies only when the event's time, the file as last seen or the moment of deletion, is not
     * older than the current revision. Otherwise the next scan, which follows a restored snapshot directly,
     * reconciles the path. When the database cannot be checked, the path is deleted as before.
     */
    private async _planRestoredDeletion(file: UXFileInfoStub): Promise<RestoredFileEventAction> {
        const path = file.path as FilePath;
        try {
            const winner = await this.db.fetchEntryMeta(file.path, undefined, true);
            if (!winner || winner._deleted || winner.deleted) return { kind: "delete", path };
            const record = await this.getProvenance(file.path);
            if (record) {
                return record.revision === winner._rev
                    ? { kind: "delete", path }
                    : { kind: "delete", path, baseRevision: record.revision };
            }
            if (file.stat?.mtime !== undefined && compareMTime(file.stat.mtime, winner.mtime) === TARGET_IS_NEW) {
                this._log(
                    `Deletion of ${path} predates its current revision; the next scan reconciles it`,
                    LOG_LEVEL_INFO
                );
                return { kind: "none" };
            }
            return { kind: "delete", path };
        } catch (ex) {
            this._log(ex, LOG_LEVEL_VERBOSE);
            return { kind: "delete", path };
        }
    }

    private getExactCurrentFile(
        current: UXFileInfoStub | UXFolderInfo | null,
        expectedPath: FilePathWithPrefix
    ): UXFileInfoStub | null {
        if (current === null || isFolderInfo(current)) {
            return null;
        }
        return this.storage.normalisePath(current.path) === this.storage.normalisePath(expectedPath) ? current : null;
    }

    private async isCurrentFileSelected(file: UXFileInfoStub): Promise<boolean> {
        if (!(await this.isCurrentPathSelected(file.path))) {
            return false;
        }
        if (this.vault.isFileSizeTooLarge(file.stat.size)) {
            this._log(`File ${file.path} exceeds the current maximum size`, LOG_LEVEL_VERBOSE);
            return false;
        }
        return true;
    }

    private async isCurrentPathSelected(path: FilePathWithPrefix): Promise<boolean> {
        if (!(await this.vault.isTargetFile(path))) {
            this._log(`File ${path} is not the target file`, LOG_LEVEL_VERBOSE);
            return false;
        }
        if (shouldBeIgnored(path)) {
            this._log(`File ${path} should be ignored`, LOG_LEVEL_VERBOSE);
            return false;
        }
        return true;
    }

    private async canApplyRestoredDeletion(path: FilePathWithPrefix): Promise<boolean> {
        try {
            return await this.isCurrentPathSelected(path);
        } catch (ex) {
            this.logRestoredEventValidationFailure(path, ex);
            return false;
        }
    }

    private logRestoredEventValidationFailure(path: FilePathWithPrefix, ex: unknown): void {
        this._log(
            `Could not validate the queued storage operation for ${path} against current storage; a later Offline Scanner run will reconcile the current state`,
            LOG_LEVEL_NOTICE
        );
        this._log(ex, LOG_LEVEL_VERBOSE);
    }

    async _anyProcessReplicatedDoc(entry: MetaEntry): Promise<boolean> {
        return await serialized(`processReplicatedDoc-${entry._id}`, async () => {
            if (this.hostUnloaded) return false;
            if (!(await this.vault.isTargetFile(entry.path))) {
                this._log(`File ${entry.path} is not the target file`, LOG_LEVEL_VERBOSE);
                return false;
            }
            if (this.vault.isFileSizeTooLarge(entry.size)) {
                this._log(`File ${entry.path} is too large (on database) to be processed`, LOG_LEVEL_VERBOSE);
                return false;
            }
            if (shouldBeIgnored(entry.path)) {
                this._log(`File ${entry.path} should be ignored`, LOG_LEVEL_VERBOSE);
                return false;
            }
            const path = this.getPath(entry);
            const apply = async () => {
                const targetFile = await this.storage.getStub(this.getPathWithoutPrefix(entry));
                if (isFolderInfo(targetFile)) {
                    this._log(`${path} is already exist as the folder`);
                    // Nothing to do and other modules should also nothing to do.
                    return true;
                } else {
                    if (targetFile && this.vault.isFileSizeTooLarge(targetFile.stat.size)) {
                        this._log(
                            `File ${targetFile.path} is too large (on storage) to be processed`,
                            LOG_LEVEL_VERBOSE
                        );
                        return false;
                    }
                    this._log(
                        `Processing ${path} (${entry._id.substring(0, 8)} :${entry._rev?.substring(0, 5)}) : Started...`,
                        LOG_LEVEL_VERBOSE
                    );
                    // Before writing (or skipped ), merging dialogue should be cancelled.
                    this.events.emitEvent(EVENT_CONFLICT_CANCELLED, path);
                    const ret = await this.dbToStorage(entry, targetFile);
                    this._log(
                        `Processing ${path} (${entry._id.substring(0, 8)} :${entry._rev?.substring(0, 5)}) : Done`
                    );
                    return ret;
                }
            };
            const prepare = this.vault.withPreparedIncomingPath;
            return prepare ? await prepare(entry, apply) : await apply();
        });
    }

    async createAllChunks(showingNotice?: boolean): Promise<void> {
        this._log("Collecting local files on the storage", LOG_LEVEL_VERBOSE);
        const semaphore = Semaphore(10);

        let processed = 0;
        const filesStorageSrc = await this.storage.getFiles();
        const incProcessed = () => {
            processed++;
            if (processed % 25 == 0)
                this._log(
                    `Creating missing chunks: ${processed} of ${total} files`,
                    showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO,
                    "chunkCreation"
                );
        };
        const total = filesStorageSrc.length;
        const procAllChunks = filesStorageSrc.map(async (file) => {
            if (!(await this.vault.isTargetFile(file))) {
                incProcessed();
                return true;
            }
            if (this.vault.isFileSizeTooLarge(file.stat.size)) {
                incProcessed();
                return true;
            }
            if (shouldBeIgnored(file.path)) {
                incProcessed();
                return true;
            }
            const release = await semaphore.acquire();
            incProcessed();
            try {
                await this.storeFileToDB(file, false, true);
            } catch (ex) {
                this._log(ex, LOG_LEVEL_VERBOSE);
            } finally {
                release();
            }
        });
        await Promise.all(procAllChunks);
        this._log(
            `Creating chunks Done: ${processed} of ${total} files`,
            showingNotice ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO,
            "chunkCreation"
        );
    }
}
