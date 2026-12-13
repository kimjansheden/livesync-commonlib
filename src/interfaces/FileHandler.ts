import type { FilePath, FilePathWithPrefix, MetaEntry } from "@lib/common/models/db.type";
import type { UXFileInfo, UXFileInfoStub, UXInternalFileInfoStub } from "@lib/common/models/fileaccess.type";
import type { ForcedSiblingWrite } from "@lib/serviceModules/ForcedSiblingWriteLog";

export interface IFileHandler {
    readFileFromStub(file: UXFileInfoStub | UXFileInfo): Promise<UXFileInfo>;

    storeFileToDB(
        info: UXFileInfoStub | UXFileInfo | UXInternalFileInfoStub | FilePathWithPrefix,
        force?: boolean,
        onlyChunks?: boolean
    ): Promise<boolean>;

    /**
     * Store a storage file under the lock of the storage events of that file.
     *
     * For callers outside storage event handling, such as the Offline Scanner, so their store never branches beside a
     * storage event of the same file. The lock is not re-entrant: a caller which already holds it uses `storeFileToDB`.
     */
    storeFileToDBUnderFileEventLock(info: UXFileInfoStub | FilePathWithPrefix): Promise<boolean>;

    /** Prepare one offline path while its caller owns the storage event lock. */
    canPrepareOfflinePath(path: FilePathWithPrefix, previouslyAbsent: boolean): Promise<boolean>;
    requireOfflinePreparation(required?: boolean): void;
    requireOfflinePreparationForPath(path: FilePathWithPrefix, required: boolean): void;
    prepareOfflinePath(
        path: FilePathWithPrefix,
        allowAbsent: boolean,
        allowUnrecordedContent?: boolean,
        mayContinue?: () => boolean
    ): Promise<boolean>;
    /**
     * Whether storage provably still holds the listed winner `entry` as this device reflected it, without reading
     * either side. Optional for compatibility hosts; a host without it has every path checked in full.
     */
    isReflectedWinnerUnchanged?(file: UXFileInfoStub, entry: MetaEntry): Promise<boolean>;

    /**
     * Store the current storage content as a child of an exact live database revision.
     *
     * This explicit branch-selection boundary is intended for user-directed
     * reconciliation. It rechecks that the selected revision is still live,
     * and records the resulting revision as the storage provenance. When
     * `createIfDifferent` is false, differing storage content is rejected
     * instead of creating a child revision.
     */
    storeFileToDBWithBaseRevision(
        info: UXFileInfoStub | UXFileInfo | FilePathWithPrefix,
        baseRevision: string,
        createIfDifferent?: boolean
    ): Promise<boolean>;

    deleteFileFromDB(info: UXFileInfoStub | UXInternalFileInfoStub | FilePath): Promise<boolean>;

    renameFileInDB(info: UXFileInfoStub | UXFileInfo, oldPath: FilePath | FilePathWithPrefix): Promise<boolean>;

    /**
     * Create a logical deletion on one exact database revision.
     *
     * When device-local storage provenance names the deleted revision, the
     * implementation clears that stale provenance without changing storage.
     */
    deleteRevisionFromDB(
        info: UXFileInfoStub | FilePath | FilePathWithPrefix,
        rev: string
    ): Promise<boolean | undefined>;

    resolveConflictedByDeletingRevision(info: UXFileInfoStub | FilePath, rev: string): Promise<boolean | undefined>;

    dbToStorageWithSpecificRev(
        info: UXFileInfoStub | UXFileInfo | FilePath | FilePathWithPrefix | null,
        rev: string,
        force?: boolean
    ): Promise<boolean>;

    dbToStorage(
        entryInfo: MetaEntry | FilePathWithPrefix,
        info: UXFileInfoStub | UXFileInfo | FilePath | null,
        force?: boolean
    ): Promise<boolean>;

    createAllChunks(showingNotice?: boolean): Promise<void>;

    /**
     * The latest forced writes of revisions onto an explicit base, each of which can have created a sibling of the
     * winner, oldest first. Kept device-locally across restarts for diagnostics. Optional for compatibility hosts.
     */
    getForcedSiblingWrites?(): Promise<ForcedSiblingWrite[]>;
}
