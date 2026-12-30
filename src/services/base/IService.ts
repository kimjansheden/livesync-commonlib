import type { FetchHttpHandler } from "@smithy/fetch-http-handler";
import { type LOG_LEVEL } from "octagonal-wheels/common/logger";
import type {
    AnyEntry,
    AUTO_MERGED,
    CouchDBCredentials,
    diff_result,
    DocumentID,
    EntryDoc,
    EntryHasPath,
    FileEventItem,
    FilePath,
    FilePathWithPrefix,
    LoadedEntry,
    MetaEntry,
    MISSING_OR_ERROR,
    ObsidianLiveSyncSettings,
    RemoteDBSettings,
    RemotePreferredTweakResult,
    SettingsMigrationState,
    TweakValues,
    UXFileInfo,
    UXFileInfoStub,
} from "@lib/common/types";

import type { LiveSyncLocalDB } from "@lib/pouchdb/LiveSyncLocalDB";
import type { LiveSyncAbstractReplicator } from "@lib/replication/LiveSyncAbstractReplicator";
import type { SimpleStore } from "octagonal-wheels/databases/SimpleStoreBase";
import type { AtomicSimpleStore } from "@lib/interfaces/KeyValueDatabase";
import type { Confirm } from "@lib/interfaces/Confirm";
import type { ReactiveSource } from "octagonal-wheels/dataobject/reactive";
import type { ReplicationStatics } from "@lib/common/models/shared.definition";
import type { ReplicatorService } from "./ReplicatorService";
import type { DatabaseEventService } from "./DatabaseEventService";
import type { BASE_IS_NEW, EVEN, TARGET_IS_NEW } from "@lib/common/models/shared.const.symbols";
import type { AsyncActivityOptions } from "@lib/interfaces/AsyncActivityRunner.ts";
import type { OwnedCouchDBConnection, RemoteConnectionOpenOptions } from "./RemoteConnection.ts";

declare global {
    interface OPTIONAL_SYNC_FEATURES {
        DISABLE: "DISABLE";
    }
}

export interface ICommandCompat {
    id: string;
    name: string;
    icon?: string;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- For interoperability with Obsidian's and cross-platform command system.
    callback?: () => any;
    checkCallback?: (checking: boolean) => boolean | void;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- For interoperability with Obsidian's and cross-platform command system.
    editorCallback?: (editor: any, ctx: any) => any;
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- For interoperability with Obsidian's and cross-platform command system.
    editorCheckCallback?: (checking: any, editor: any, ctx: any) => boolean | void;
}

/** The plug-in build which a host is running, as far as the host can tell. */
export interface RunningBuild {
    /** SHA-256 (lower-case hexadecimal) of the plug-in's `main.js` as the host loaded it. */
    mainJsSha256?: string;
    /** Release number which the running build carries. */
    releaseNumber?: number;
}

export interface IAPIService {
    getCustomFetchHandler(): FetchHttpHandler;
    addStatusBarItem(): HTMLElement | undefined;

    addLog(message: unknown, level: LOG_LEVEL, key?: string): void;

    isMobile(): boolean;

    showWindow(type: string): Promise<void>;
    showWindowOnRight?(type: string): Promise<void>;

    getAppID(): string;

    getSystemVaultName(): string;

    getPlatform(): string;

    getAppVersion(): string;

    getPluginVersion(): string;
    /**
     * Optional host capability: identifies the running plug-in build, so that the device reports it in the remote
     * milestone. A host without it reports nothing.
     */
    getRunningBuild?(): RunningBuild | undefined;
    addCommand<TCommand extends ICommandCompat>(command: TCommand): TCommand;
    registerWindow<T>(type: string, factory: (leaf: T) => unknown): void;
    addRibbonIcon(icon: string, title: string, callback: (evt: MouseEvent) => unknown): HTMLElement;
    registerProtocolHandler(action: string, handler: (params: Record<string, string>) => unknown): void;
    confirm: Confirm;
    responseCount: ReactiveSource<number>;
    requestCount: ReactiveSource<number>;
    isOnline: boolean;
    webCompatFetch(url: string | Request, opts?: RequestInit): Promise<Response>;
    nativeFetch(url: string | Request, opts?: RequestInit): Promise<Response>;
    setInterval(handler: () => void, timeout: number): number;
    clearInterval(timerId: number): void;
    getSystemConfigDir(): string;
}
export interface IPathService {
    id2path(id: DocumentID, entry?: EntryHasPath, stripPrefix?: boolean): FilePathWithPrefix;

    path2id(filename: FilePathWithPrefix | FilePath, prefix?: string): Promise<DocumentID>;
    getPath(entry: AnyEntry): FilePathWithPrefix;
    markChangesAreSame(
        old: UXFileInfo | AnyEntry | FilePathWithPrefix,
        newMtime: number,
        oldMtime: number
    ): boolean | undefined;
    unmarkChanges(file: AnyEntry | FilePathWithPrefix | UXFileInfoStub): void;
    compareFileFreshness(
        baseFile: UXFileInfoStub | AnyEntry | undefined,
        checkTarget: UXFileInfo | AnyEntry | undefined
    ): typeof BASE_IS_NEW | typeof TARGET_IS_NEW | typeof EVEN;
    isMarkedAsSameChanges(
        file: UXFileInfoStub | AnyEntry | FilePathWithPrefix,
        mtimes: number[]
    ): undefined | typeof EVEN;
}
export interface openDatabaseParameters {
    replicator: ReplicatorService;
    databaseEvents: DatabaseEventService;
}
export interface PreparedLocalConnection {
    take(vaultName: string, useIndexedDBAdapter: boolean): PouchDB.Database<EntryDoc> | undefined;
    dispose(): Promise<void>;
}
export interface IDatabaseService {
    localDatabase: LiveSyncLocalDB;
    createPouchDBInstance<T extends object>(
        name?: string,
        options?: PouchDB.Configuration.DatabaseConfiguration
    ): PouchDB.Database<T>;

    /** Starts only physical opening. The host must dispose of any unclaimed connection. */
    prepareLocalConnection?(): PreparedLocalConnection | undefined;
    openDatabase(params: openDatabaseParameters, prepared?: PreparedLocalConnection): Promise<boolean>;

    resetDatabase(): Promise<boolean>;

    resetDatabaseForCurrentSettings(params: openDatabaseParameters): Promise<boolean>;

    onDatabaseReset: () => Promise<boolean>;

    onOpenDatabase: (vaultName: string) => Promise<boolean>;

    isDatabaseReady(): boolean;
}
export interface IDatabaseEventService {
    onUnloadDatabase(db: LiveSyncLocalDB): Promise<boolean>;

    onCloseDatabase(db: LiveSyncLocalDB): Promise<boolean>;

    onDatabaseInitialisation(db: LiveSyncLocalDB): Promise<boolean>;

    onDatabaseInitialised(showNotice: boolean): Promise<boolean>;

    onDatabaseHasReady(): Promise<boolean>;

    onResetDatabase(db: LiveSyncLocalDB): Promise<boolean>;

    initialiseDatabase(
        showingNotice?: boolean,
        reopenDatabase?: boolean,
        ignoreSuspending?: boolean,
        options?: DatabasePreparationOptions
    ): Promise<boolean>;
}
/**
 * What one Vault scan reports to its caller.
 *
 * Each call passes its own object, which the scan clears when it starts and fills only once it has returned its
 * aggregate result. A scan which could not run, or an error at any point, leaves it empty, also when the object was
 * used for an earlier scan, and a concurrent scan cannot change it.
 */
export interface VaultScanOutcome {
    /** The lifecycle interrupted this scan; its aggregate and completion receipt are unavailable. */
    interrupted?: boolean;
    /** How many selected file pairs failed. */
    failedPairs?: number;
    /** Of those, the database entries handed to the replication result queue, which writes them again. */
    queuedForReflection?: number;
    /** Of those, the storage changes and deletions queued again as storage events. */
    queuedAsStorageEvents?: number;
}
/** How a host wants its database prepared. */
export interface DatabasePreparationOptions {
    /** Use the host's path-protected receive phase; the caller still owns the full scan. */
    deferFullScan?: boolean;
    /**
     * Complete the preparation when its scan returned its aggregate result and only individual pairs failed.
     *
     * The scan result itself stays a failure. The preparation then runs its remaining phases and reports whether they
     * succeeded, so the host continues as after a successful scan.
     */
    completeAfterFailedPairs?: boolean;
    /** Receives the outcome of the preparation's scan; the preparation clears it before the scan. */
    scanOutcome?: VaultScanOutcome;
}
export interface IKeyValueDBService {
    openSimpleStore<T>(kind: string): AtomicSimpleStore<T>;
    simpleStore: SimpleStore<unknown>;
}
export interface IFileProcessingService {
    processFileEvent(item: FileEventItem): Promise<boolean>;

    processOptionalFileEvent(path: FilePath): Promise<boolean>;

    commitPendingFileEvents(): Promise<boolean>;
    batched: ReactiveSource<number>;
    processing: ReactiveSource<number>;
    totalQueued: ReactiveSource<number>;
    totalStorageFileEventCount: number;
    onStorageFileEvent(): void;
}
export interface IReplicatorService {
    onCloseActiveReplication(): Promise<boolean>;

    onReplicatorInitialised(): Promise<boolean>;

    getNewReplicator(
        settingOverride?: Partial<ObsidianLiveSyncSettings>
    ): Promise<LiveSyncAbstractReplicator | undefined | false>;

    getActiveReplicator(): LiveSyncAbstractReplicator | undefined;
    /** The active replicator when there is one, without reporting its absence as an error. */
    peekActiveReplicator(): LiveSyncAbstractReplicator | undefined;
    replicationStatics: ReactiveSource<ReplicationStatics>;
    /** Number of finite remote operations currently in progress. */
    boundedRemoteActivityCount: ReactiveSource<number>;
    /** Number of finite replication operations which can still deliver database documents. */
    finiteReplicationActivityCount: ReactiveSource<number>;
    /** Runs a finite remote operation within the host activity policy. */
    runBoundedRemoteActivity<T>(task: () => T | PromiseLike<T>, options?: AsyncActivityOptions): Promise<T>;
    /** Runs finite replication which may place documents in the local database. */
    runFiniteReplicationActivity<T>(task: () => T | PromiseLike<T>, options?: AsyncActivityOptions): Promise<T>;
}
export interface IReplicationService {
    /** Capture device-local path state before Object Storage inserts incoming revisions. */
    prepareIncomingDocuments?(docs: MetaEntry[]): Promise<void>;
    processSynchroniseResult(doc: MetaEntry): Promise<boolean>;

    processOptionalSynchroniseResult(doc: LoadedEntry): Promise<boolean>;
    processVirtualDocument(docs: PouchDB.Core.ExistingDocument<EntryDoc>): Promise<boolean>;
    onBeforeReplicate(showMessage: boolean): Promise<boolean>;
    checkConnectionFailure(): Promise<boolean | "CHECKAGAIN" | undefined>;

    /** Lightweight, idempotent policy checks which every replication entry point may invoke. */
    onCheckReplicationReady(showMessage: boolean): Promise<boolean>;
    isReplicationReady(showMessage: boolean): Promise<boolean>;
    performReplication(showMessage?: boolean): Promise<boolean | void>;
    replicate(showMessage?: boolean): Promise<boolean | void>;
    replicateByEvent(showMessage?: boolean): Promise<boolean | void>;
    onReplicationFailed(showMessage?: boolean): Promise<boolean>;
    /** Close and reopen a local database whose connection was closed beneath a replication. */
    reopenClosedLocalDatabase(): Promise<boolean>;
    parseSynchroniseResult(docs: Array<PouchDB.Core.ExistingDocument<EntryDoc>>): Promise<boolean>;
    databaseQueueCount: ReactiveSource<number>;
    storageApplyingCount: ReactiveSource<number>;
    replicationResultCount: ReactiveSource<number>;
    /**
     * Number of replication cycles which are being prepared or performed: waiting out the minimum interval,
     * checking readiness, or replicating. A cycle counts here before it counts as finite replication activity.
     */
    replicationCycleCount: ReactiveSource<number>;

    replicateAllToRemote(showingNotice?: boolean): Promise<boolean>;

    replicateAllFromRemote(showingNotice?: boolean): Promise<boolean>;

    markLocked(lockByClean?: boolean): Promise<void>;

    markUnlocked(): Promise<void>;

    markResolved(): Promise<void>;
}
export interface IRemoteService {
    /**
     * Opens an owned remote CouchDB connection.
     *
     * @remarks
     * The caller must transfer ownership or call `close()` on the returned
     * connection. Closing it aborts outstanding abort-capable requests before
     * closing the PouchDB handle. Host-native request adapters may not honour
     * `AbortSignal`; callers must not report those requests as cancelled without
     * a host guarantee.
     *
     * @returns An error description, or an owned remote connection. When
     * `skipInfo` is true, the `info` field retains its compatibility placeholder.
     *
     * @throws When PouchDB construction or local connection configuration fails
     * before a connection result can be produced.
     */
    connect(
        uri: string,
        auth: CouchDBCredentials,
        disableRequestURI: boolean,
        passphrase: string | false,
        useDynamicIterationCount: boolean,
        performSetup: boolean,
        skipInfo: boolean,
        compression: boolean,
        customHeaders: Record<string, string>,
        useRequestAPI: boolean,
        getPBKDF2Salt: () => Promise<Uint8Array<ArrayBuffer>>,
        options?: RemoteConnectionOpenOptions
    ): Promise<string | OwnedCouchDBConnection<EntryDoc>>;

    /**
     * State if the last POST request failed due to payload size.
     */
    get hadLastPostFailedBySize(): boolean;
}
export interface IConflictService {
    getOptionalConflictCheckMethod(path: FilePathWithPrefix): Promise<boolean | undefined | "newer">;
    resolveByUserInteraction: (
        filename: FilePathWithPrefix,
        conflictCheckResult: diff_result
    ) => Promise<boolean | undefined>;

    queueCheckForIfOpen(path: FilePathWithPrefix): Promise<void>;

    queueCheckFor(path: FilePathWithPrefix): Promise<void>;

    ensureAllProcessed(): Promise<boolean>;

    resolveByDeletingRevision(
        path: FilePathWithPrefix,
        deleteRevision: string,
        title: string
    ): Promise<typeof MISSING_OR_ERROR | typeof AUTO_MERGED>;

    resolve(filename: FilePathWithPrefix): Promise<void>;

    resolveByNewest(filename: FilePathWithPrefix): Promise<boolean>;

    resolveAllConflictedFilesByNewerOnes(): Promise<void>;
    conflictProcessQueueCount: ReactiveSource<number>;
}
export interface IAppLifecycleService {
    onLayoutReady(): Promise<boolean>;
    onFirstInitialise(): Promise<boolean>;
    onReady(): Promise<boolean>;
    onWireUpEvents(): Promise<boolean>;
    onInitialise(): Promise<boolean>;
    onLoad(): Promise<boolean>;
    onSettingLoaded(): Promise<boolean>;
    onLoaded(): Promise<boolean>;
    onScanningStartupIssues(): Promise<boolean>;
    onAppUnload(): Promise<undefined[]>;
    onBeforeUnload(): Promise<boolean>;
    onUnload(): Promise<boolean>;
    onSuspending(): Promise<boolean>;
    onResuming(): Promise<boolean>;
    onResumed(): Promise<boolean>;
    getUnresolvedMessages: () => Promise<(string | Error)[][]>;

    performRestart(): void;

    askRestart(message?: string): void;

    scheduleRestart(): void;

    isSuspended(): boolean;

    setSuspended(suspend: boolean): void;

    isReady(): boolean;

    /** Whether the host has begun to unload the plug-in. An unloaded plug-in stays suspended and is never ready. */
    hasUnloaded(): boolean;

    markUnloaded(): void;

    markIsReady(): void;

    resetIsReady(): void;

    isReloadingScheduled(): boolean;
}
export interface ISettingService {
    onBeforeRealiseSetting(): Promise<boolean>;
    onSettingRealised(): Promise<boolean>;
    onRealiseSetting(): Promise<boolean>;
    suspendAllSync(): Promise<boolean>;
    suspendExtraSync(): Promise<boolean>;
    enableOptionalFeature(mode: keyof OPTIONAL_SYNC_FEATURES): Promise<boolean>;

    clearUsedPassphrase(): void;

    decryptSettings(settings: ObsidianLiveSyncSettings): Promise<ObsidianLiveSyncSettings>;

    adjustSettings(settings: ObsidianLiveSyncSettings): Promise<ObsidianLiveSyncSettings>;

    loadSettings(): Promise<void>;

    getSettingsMigrationState(): SettingsMigrationState | undefined;

    getDeviceAndVaultName(): string;

    setDeviceAndVaultName(name: string): void;

    saveDeviceAndVaultName(): void;

    /**
     * Read host-provided, device-local configuration by its exact key.
     * This storage is not part of the synchronised settings document.
     */
    getDeviceLocalConfig(key: string): string | null;

    /** Store host-provided, device-local configuration by its exact key. */
    setDeviceLocalConfig(key: string, value: string): void;

    /** Delete host-provided, device-local configuration by its exact key. */
    deleteDeviceLocalConfig(key: string): void;

    onBeforeSaveSettingData(
        nextSettings: ObsidianLiveSyncSettings,
        previousSettings: ObsidianLiveSyncSettings
    ): Promise<(Partial<ObsidianLiveSyncSettings> | void)[]>;

    saveSettingData(): Promise<void>;

    currentSettings(): ObsidianLiveSyncSettings;

    updateSettings(
        updateFn: (current: ObsidianLiveSyncSettings) => ObsidianLiveSyncSettings,
        saveImmediately?: boolean
    ): Promise<void>;
    applyExternalSettings(partial: Partial<ObsidianLiveSyncSettings>, saveImmediately?: boolean): Promise<void>;
    applyPartial(partial: Partial<ObsidianLiveSyncSettings>, saveImmediately?: boolean): Promise<void>;

    onSettingLoaded(settings: ObsidianLiveSyncSettings): Promise<boolean>;
    onSettingChanged(settings: ObsidianLiveSyncSettings): Promise<boolean>;
    onSettingSaved(settings: ObsidianLiveSyncSettings): Promise<boolean>;

    getSmallConfig(key: string): string | null;

    setSmallConfig(key: string, value: string): void;

    deleteSmallConfig(key: string): void;
}
export interface ITweakValueService {
    fetchRemotePreferred(trialSetting: RemoteDBSettings): Promise<RemotePreferredTweakResult>;

    checkAndAskResolvingMismatched(preferred: Partial<TweakValues>): Promise<[TweakValues | boolean, boolean]>;

    askResolvingMismatched(preferredSource: TweakValues): Promise<"OK" | "CHECKAGAIN" | "IGNORE">;

    checkAndAskUseRemoteConfiguration(
        settings: RemoteDBSettings
    ): Promise<{ result: false | TweakValues; requireFetch: boolean }>;

    askUseRemoteConfiguration(
        trialSetting: RemoteDBSettings,
        preferred: TweakValues
    ): Promise<{ result: false | TweakValues; requireFetch: boolean }>;
}
export interface IVaultService {
    /** Optional two-phase startup, installed by the Offline Scanner. */
    prepareForEarlyReplication?(): Promise<boolean>;
    withPreparedIncomingPath?(doc: MetaEntry, apply: () => Promise<boolean>): Promise<boolean>;
    vaultName(): string;

    getVaultName(): string;

    scanVault(showingNotice?: boolean, ignoreSuspending?: boolean, outcome?: VaultScanOutcome): Promise<boolean>;

    isIgnoredByIgnoreFile(file: string | UXFileInfoStub): Promise<boolean>;

    isTargetFile(file: string | UXFileInfoStub): Promise<boolean>;

    isTargetFileInExtra(file: string | UXFileInfoStub): Promise<boolean>;

    isFileSizeTooLarge(size: number): boolean;

    getActiveFilePath(): FilePath | undefined;

    isStorageInsensitive(): boolean;

    shouldCheckCaseInsensitively(): boolean;

    isValidPath(path: string): boolean;
}
export interface ITestService {
    test(): Promise<boolean>;
    testMultiDevice(): Promise<boolean>;

    addTestResult(name: string, key: string, result: boolean, summary?: string, message?: string): void;
}
export interface IUIService {
    promptCopyToClipboard(title: string, value: string): Promise<boolean>;

    showMarkdownDialog<T extends string[]>(
        title: string,
        contentMD: string,
        buttons: T
    ): Promise<(typeof buttons)[number] | false>;

    get confirm(): Confirm;
}
export interface IConfigService {
    getSmallConfig(key: string): string | null;

    setSmallConfig(key: string, value: string): void;

    deleteSmallConfig(key: string): void;
}

export interface IServiceHub {
    API: IAPIService;
    path: IPathService;
    database: IDatabaseService;
    databaseEvents: IDatabaseEventService;
    replicator: IReplicatorService;
    fileProcessing: IFileProcessingService;
    replication: IReplicationService;
    remote: IRemoteService;
    conflict: IConflictService;
    appLifecycle: IAppLifecycleService;
    setting: ISettingService;
    tweakValue: ITweakValueService;
    vault: IVaultService;
    test: ITestService;
    UI: IUIService;
    config: IConfigService;
    keyValueDB: IKeyValueDBService;
    control: IControlService;
}

export interface IControlService {
    applySettings(): Promise<void>;
    /** Whether settings are being applied now, which suspends and resumes the application too. */
    isApplyingSettings(): boolean;
    onLoad(): Promise<boolean>;
    onReady(): Promise<boolean>;
    onUnload(): Promise<void>;
    hasUnloaded(): boolean;
    activated: Promise<boolean>;
}
