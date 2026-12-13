import {
    type EntryMilestoneInfo,
    type RemoteDBSettings,
    type EntryLeaf,
    type MetaEntry,
    LOG_LEVEL_NOTICE,
    type ChunkVersionRange,
    type DocumentID,
    LOG_LEVEL_VERBOSE,
    DEVICE_ID_PREFERRED,
    TweakValuesTemplate,
    type TweakValues,
    type NodeData,
    type DeviceInfo,
    RemotePreferredTweakNotConfiguredReasons,
    type RemotePreferredTweakResult,
    RemotePreferredTweakStatuses,
} from "@lib/common/types.ts";
import { Logger } from "@lib/common/logger.ts";

import { JournalSyncCore } from "./JournalSyncCore.ts";
import { MinioStorageAdapter } from "./objectstore/MinioStorageAdapter.ts";

import {
    LiveSyncAbstractReplicator,
    type LocalChangeSendOutcome,
    type RemoteDBStatus,
} from "@lib/replication/LiveSyncAbstractReplicator.ts";
import {
    ensureRemoteIsCompatible,
    runningBuildDeviceInfo,
    type ENSURE_DB_RESULT,
} from "@lib/pouchdb/LiveSyncDBFunctions.ts";
import type { CheckPointInfo } from "./JournalSyncTypes.ts";
import type { SimpleStore } from "@lib/common/utils.ts";

import { extractObject } from "@lib/common/utils.ts";
import { clearHandlers } from "@lib/replication/SyncParamsHandler.ts";
import type { LiveSyncJournalReplicatorEnv } from "./LiveSyncJournalReplicatorEnv.ts";
import { JournalStorageReadStatuses, type JournalStorageReadResult } from "./objectstore/JournalStorageAdapter.ts";

const MILSTONE_DOCID = "_00000000-milestone.json";

/**
 * How long this device's entry in the milestone may age before it is written only to record the connection time.
 *
 * Every write of the milestone is a paid request to the object storage. Its other contents are written whenever they
 * change, so only the connection time waits this long.
 */
const MILESTONE_CONNECTION_REFRESH_MS = 10 * 60 * 1000;

const currentVersionRange: ChunkVersionRange = {
    min: 0,
    max: 2,
    current: 2,
};

export class LiveSyncJournalReplicator extends LiveSyncAbstractReplicator {
    declare env: LiveSyncJournalReplicatorEnv;
    private onDemandGeneration = 0;
    /** A host may retain its separately owned read through its initial foreground settings transition. */
    retainStartupPreparationOnClose?: () => boolean;

    get client() {
        return this.setupJournalSyncClient();
    }

    get simpleStore() {
        return this.env.services.keyValueDB.simpleStore as SimpleStore<CheckPointInfo>;
    }
    _client!: JournalSyncCore;

    override async getReplicationPBKDF2Salt(
        setting: RemoteDBSettings,
        refresh?: boolean
    ): Promise<Uint8Array<ArrayBuffer>> {
        return await this.client.getReplicationPBKDF2Salt(refresh);
    }

    setupJournalSyncClient() {
        const settings = this.currentSettings;
        if (this._client) {
            this._client.applyNewConfig(settings, this.simpleStore, this.env);
        } else {
            this._client = new JournalSyncCore(
                settings,
                this.simpleStore,
                this.env,
                new MinioStorageAdapter(settings, this.env)
            );
        }
        // The host may replace its answer at any time, so the client asks through this replicator each time.
        this._client.mayReceiveBulkJournals = () => this.mayReceiveDeferredContent();
        return this._client;
    }

    async ensureBucketIsCompatible(
        deviceNodeID: string,
        currentVersionRange: ChunkVersionRange
    ): Promise<ENSURE_DB_RESULT> {
        const milestone = await this.client.downloadJsonWithResult<EntryMilestoneInfo>(MILSTONE_DOCID);
        if (milestone.status === JournalStorageReadStatuses.UNAVAILABLE) {
            // Only a missing milestone may be replaced with a fresh one. Treating an unreadable milestone the same
            // way would overwrite the remote lock state and other devices' entries.
            throw new Error("The remote milestone could not be read", { cause: milestone.error });
        }
        const downloadedMilestone = milestone.status === JournalStorageReadStatuses.AVAILABLE ? milestone.value : false;
        const cPointInfo = await this.client.getCheckpointInfo();
        const progress = [...(cPointInfo?.receivedFiles || [])].sort().pop() || "";
        const deviceInfo: DeviceInfo = {
            app_version: this.env.services.API.getAppVersion(),
            plugin_version: this.env.services.API.getPluginVersion(),
            vault_name: this.env.services.vault.vaultName(),
            device_name: this.env.services.vault.getVaultName(),
            progress: progress,
            ...runningBuildDeviceInfo(this.env.services.API),
        };
        const result = await ensureRemoteIsCompatible(
            downloadedMilestone,
            this.currentSettings,
            deviceNodeID,
            currentVersionRange,
            deviceInfo,
            async (info) => {
                await this.client.uploadJson(MILSTONE_DOCID, info);
            },
            MILESTONE_CONNECTION_REFRESH_MS
        );
        if (result === "LOCKED") await this.reportBuildInLockedMilestone(deviceNodeID, deviceInfo, milestone);
        return result;
    }

    /** Report an accepted device's running build without changing a recovery lock or its compatibility fields. */
    private async reportBuildInLockedMilestone(
        deviceNodeID: string,
        deviceInfo: DeviceInfo,
        firstRead: JournalStorageReadResult<EntryMilestoneInfo>
    ): Promise<void> {
        const sha256 = deviceInfo.plugin_main_js_sha256;
        const releaseNumber = deviceInfo.plugin_release_number;
        if (sha256 === undefined && releaseNumber === undefined) return;

        let read = firstRead;
        for (let attempt = 0; attempt < 3; attempt++) {
            if (read.status !== JournalStorageReadStatuses.AVAILABLE || !read.etag) return;
            const milestone = read.value;
            if (!milestone.locked || milestone.cleaned || !milestone.accepted_nodes.includes(deviceNodeID)) return;

            const currentNode = milestone.node_info?.[deviceNodeID];
            if (currentNode?.plugin_main_js_sha256 === sha256 && currentNode?.plugin_release_number === releaseNumber)
                return;

            const node: NodeData = {
                ...(currentNode ?? { ...deviceInfo, last_connected: Date.now() }),
            };
            if (sha256 !== undefined) node.plugin_main_js_sha256 = sha256;
            else delete node.plugin_main_js_sha256;
            if (releaseNumber !== undefined) node.plugin_release_number = releaseNumber;
            else delete node.plugin_release_number;
            const updated: EntryMilestoneInfo = {
                ...milestone,
                node_info: { ...(milestone.node_info ?? {}), [deviceNodeID]: node },
            };
            if (await this.client.uploadJson(MILSTONE_DOCID, updated, { ifMatch: read.etag })) return;

            try {
                read = await this.client.downloadJsonWithResult<EntryMilestoneInfo>(MILSTONE_DOCID);
            } catch {
                return;
            }
        }
        Logger("Could not report the running build in the locked remote milestone.", LOG_LEVEL_NOTICE);
    }

    constructor(env: LiveSyncJournalReplicatorEnv) {
        super(env);
        this.env = env;
    }

    async migrate(from: number, to: number): Promise<boolean> {
        Logger(`Database updated from ${from} to ${to}`, LOG_LEVEL_NOTICE);
        // no op now,
        return Promise.resolve(true);
    }

    terminateSync() {
        this.client.requestStop();
    }

    async openReplication(setting: RemoteDBSettings, _: boolean, showResult: boolean, ignoreCleanLock = false) {
        if (!(await this.checkReplicationConnectivity(false, ignoreCleanLock, showResult))) return false;
        // Report an interrupted or failed cycle so its durable replication work stays pending.
        return await this.client.sync(showResult);
    }

    async replicateAllToServer(setting: RemoteDBSettings, showingNotice?: boolean) {
        if (!(await this.checkReplicationConnectivity(false, false, !!showingNotice))) return false;
        return await this.client.sendLocalJournal(showingNotice);
    }

    async replicateAllFromServer(setting: RemoteDBSettings, showingNotice?: boolean) {
        if (!(await this.checkReplicationConnectivity(false, false, !!showingNotice))) return false;
        return await this.client.receiveRemoteJournal(showingNotice);
    }

    async checkReplicationConnectivity(
        skipCheck: boolean,
        ignoreCleanLock = false,
        showMessage = false,
        options: { refreshCheckpointCaches?: boolean } = {}
    ) {
        if (!(await this.client.isAvailable())) {
            return false;
        }
        if (!skipCheck) {
            // Keep compatibility result semantics strict: epoch/cache policy is handled as a separate preflight.
            if (options.refreshCheckpointCaches !== false) await this.client.ensureCheckpointCachesAreFresh();
            this.remoteCleaned = false;
            this.remoteLocked = false;
            this.remoteLockedAndDeviceNotAccepted = false;
            this.tweakSettingsMismatched = false;
            let ensure: ENSURE_DB_RESULT;
            try {
                ensure = await this.ensureBucketIsCompatible(this.nodeid, currentVersionRange);
            } catch (ex) {
                Logger("Could not check the remote milestone. The remote was left unchanged.", LOG_LEVEL_NOTICE);
                Logger(ex, LOG_LEVEL_VERBOSE);
                return false;
            }
            if (ensure == "INCOMPATIBLE") {
                Logger(
                    "The remote database has no compatibility with the running version. Please upgrade the plugin.",
                    LOG_LEVEL_NOTICE
                );
                return false;
            } else if (ensure == "NODE_LOCKED") {
                Logger(
                    "The remote database has been rebuilt or corrupted since we have synchronized last time. Fetch rebuilt DB, explicit unlocking or chunk clean-up is required.",
                    LOG_LEVEL_NOTICE
                );
                this.remoteLockedAndDeviceNotAccepted = true;
                this.remoteLocked = true;
                return false;
            } else if (ensure == "LOCKED") {
                this.remoteLocked = true;
            } else if (ensure == "NODE_CLEANED") {
                if (ignoreCleanLock) {
                    this.remoteLocked = true;
                } else {
                    Logger(
                        "The remote database has been cleaned up. Fetch rebuilt DB, explicit unlocking or chunk clean-up is required.",
                        LOG_LEVEL_NOTICE
                    );
                    this.remoteLockedAndDeviceNotAccepted = true;
                    this.remoteLocked = true;
                    this.remoteCleaned = true;
                    return false;
                }
            } else if (ensure == "OK") {
                /* NO OP FOR NARROWING */
            } else if (ensure[0] == "MISMATCHED") {
                Logger(this.translate("liveSyncReplicator.mismatchedTweakDetected"), LOG_LEVEL_NOTICE);
                this.tweakSettingsMismatched = true;
                this.preferredTweakValue = ensure[1];
                return false;
            }
        }
        return true;
    }
    private async checkOnDemandConnectivity(showResult: boolean): Promise<boolean> {
        const generation = this.onDemandGeneration;
        const lifecycle = this.env.services.appLifecycle;
        if (lifecycle.hasUnloaded() || lifecycle.isSuspended() || this.currentSettings.versionUpFlash) return false;
        // Content reads enforce the normal milestone policy without resetting transfer checkpoints.
        if (!(await this.checkReplicationConnectivity(false, false, showResult, { refreshCheckpointCaches: false })))
            return false;
        return this.onDemandGeneration === generation && !lifecycle.hasUnloaded() && !lifecycle.isSuspended();
    }

    async fetchRemoteChunks(missingChunks: string[], showResult: boolean): Promise<false | EntryLeaf[]> {
        return await this.env.services.replicator.runBoundedRemoteActivity(
            async () => {
                if (this.env.services.appLifecycle.hasUnloaded() || this.env.services.appLifecycle.isSuspended())
                    return false;
                if (!(await this.checkOnDemandConnectivity(showResult))) return false;
                try {
                    return await this.client.fetchRemoteChunks(missingChunks);
                } catch (error) {
                    Logger(
                        "The requested R2 chunks could not be fetched",
                        showResult ? LOG_LEVEL_NOTICE : LOG_LEVEL_VERBOSE
                    );
                    Logger(error, LOG_LEVEL_VERBOSE);
                    return false;
                }
            },
            { label: "r2-on-demand-chunks" }
        );
    }

    async fetchRemoteFile(meta: MetaEntry, maxBytes: number): Promise<ArrayBuffer | false> {
        return await this.env.services.replicator.runBoundedRemoteActivity(
            async () => {
                if (this.env.services.appLifecycle.hasUnloaded() || this.env.services.appLifecycle.isSuspended())
                    return false;
                if (!(await this.checkOnDemandConnectivity(false))) return false;
                return await this.client.fetchRemoteFile(meta, maxBytes);
            },
            { label: "r2-on-demand-file" }
        );
    }

    async prepareOnDemandChunkIndex(): Promise<{ journals: number; indexed: number; chunks: number } | false> {
        return await this.env.services.replicator.runBoundedRemoteActivity(
            async () => {
                if (this.env.services.appLifecycle.hasUnloaded() || this.env.services.appLifecycle.isSuspended())
                    return false;
                if (!(await this.checkOnDemandConnectivity(false))) return false;
                return await this.client.prepareOnDemandChunkIndex();
            },
            { label: "r2-on-demand-index" }
        );
    }

    override abortStaleRemoteRequests(startedBefore: number): number {
        // Without a client nothing can be in flight, so do not create one here.
        return this._client?.abortStaleRemoteRequests(startedBefore) ?? 0;
    }

    override async hasUnsentLocalChanges(): Promise<boolean> {
        return await this.client.hasUnsentLocalChanges();
    }

    /**
     * Send the local changes now: during a synchronisation whose listing showed the remote of this device's
     * journal history, also while it receives. See {@link JournalSyncCore.sendLocalChangesNow}.
     */
    override async sendLocalChangesNow(showMessage = false): Promise<LocalChangeSendOutcome> {
        return await this.client.sendLocalChangesNow(showMessage);
    }

    override hasDeferredRemoteContent(): boolean {
        // Without a client the remote has not been listed, which a client answers in the same way. Do not create
        // one here.
        return this._client?.hasDeferredRemoteContent() ?? true;
    }

    override isContentRemovedFromRemote(chunkIDs: readonly string[]): boolean {
        // Without a client no removal record has been read. Do not create one here.
        return this._client?.isContentRemovedFromRemote(chunkIDs) ?? false;
    }

    override takeDeferredReceiveContinuation(): boolean {
        return this._client?.takeDeferredReceiveContinuation() ?? false;
    }

    closeReplication() {
        this.onDemandGeneration++;
        this.client.requestStop(this.retainStartupPreparationOnClose?.() === true);
        this.syncStatus = "CLOSED";
        Logger("Replication closed");
        this.updateInfo();
    }

    async tryResetRemoteDatabase(setting: RemoteDBSettings) {
        this.closeReplication();
        try {
            // A transfer which is still running could upload to the cleared bucket, or join the send which follows
            // the reset and report it finished. Abort its requests and let it settle before the bucket is cleared.
            this.client.abortStaleRemoteRequests(Number.POSITIVE_INFINITY);
            await this.client.waitForTransfersToSettle();
            await this.client.resetBucket();
            clearHandlers();
            Logger("Remote Bucket Cleared", LOG_LEVEL_NOTICE);
            await this.tryCreateRemoteDatabase(setting);
        } catch (ex) {
            Logger("Something happened on Remote Bucket Clear", LOG_LEVEL_NOTICE);
            Logger(ex, LOG_LEVEL_NOTICE);
        }
    }

    async tryCreateRemoteDatabase(setting: RemoteDBSettings) {
        this.closeReplication();
        Logger("Remote Database Created or Connected", LOG_LEVEL_NOTICE);
        clearHandlers();
        await this.ensurePBKDF2Salt(setting, true, false);
        return await Promise.resolve();
    }
    /**
     * Read the milestone before changing it. A missing milestone is replaced, but one which cannot be read stops
     * the change, so an interrupted read never overwrites the remote lock state and other devices' entries.
     */
    private async downloadMilestoneForUpdate(): Promise<Partial<EntryMilestoneInfo>> {
        const milestone = await this.client.downloadJsonWithResult<EntryMilestoneInfo>(MILSTONE_DOCID);
        if (milestone.status === JournalStorageReadStatuses.UNAVAILABLE) {
            Logger("Could not read the remote milestone, so it was left unchanged.", LOG_LEVEL_NOTICE);
            throw new Error("The remote milestone could not be read", { cause: milestone.error });
        }
        return milestone.status === JournalStorageReadStatuses.AVAILABLE ? milestone.value : {};
    }

    async markRemoteLocked(setting: RemoteDBSettings, locked: boolean, lockByClean: boolean) {
        const defInitPoint: EntryMilestoneInfo = {
            _id: MILSTONE_DOCID as DocumentID,
            type: "milestoneinfo",
            created: Date.now(),
            locked: locked,
            cleaned: lockByClean,
            accepted_nodes: [this.nodeid],
            node_chunk_info: { [this.nodeid]: currentVersionRange },
            node_info: {},
            tweak_values: {},
        };

        const remoteMilestone: EntryMilestoneInfo = {
            ...defInitPoint,
            ...(await this.downloadMilestoneForUpdate()),
        };
        remoteMilestone.node_chunk_info = { ...defInitPoint.node_chunk_info, ...remoteMilestone.node_chunk_info };
        remoteMilestone.accepted_nodes = [this.nodeid];
        remoteMilestone.locked = locked;
        remoteMilestone.cleaned = remoteMilestone.cleaned || lockByClean;
        if (locked) {
            Logger("Lock remote bucket to prevent data corruption", LOG_LEVEL_NOTICE);
        } else {
            Logger("Unlock remote bucket to prevent data corruption", LOG_LEVEL_NOTICE);
        }
        await this.client.uploadJson(MILSTONE_DOCID, remoteMilestone);
    }
    async markRemoteResolved(setting: RemoteDBSettings) {
        const defInitPoint: EntryMilestoneInfo = {
            _id: MILSTONE_DOCID as DocumentID,
            type: "milestoneinfo",
            created: Date.now(),
            locked: false,
            accepted_nodes: [this.nodeid],
            node_chunk_info: { [this.nodeid]: currentVersionRange },
            node_info: {},
            tweak_values: {},
        };

        const remoteMilestone: EntryMilestoneInfo = {
            ...defInitPoint,
            ...(await this.downloadMilestoneForUpdate()),
        };
        remoteMilestone.node_chunk_info = { ...defInitPoint.node_chunk_info, ...remoteMilestone.node_chunk_info };
        remoteMilestone.accepted_nodes = Array.from(new Set([...remoteMilestone.accepted_nodes, this.nodeid]));
        Logger("Mark this device as 'resolved'.", LOG_LEVEL_NOTICE);
        await this.client.uploadJson(MILSTONE_DOCID, remoteMilestone);
    }

    async tryConnectRemote(setting: RemoteDBSettings, showResult: boolean = true): Promise<boolean> {
        const endpoint = setting.endpoint;
        const testClient = new MinioStorageAdapter(setting, this.env);
        try {
            await testClient.listFiles("", 1);
            Logger(`Connected to ${endpoint} successfully!`, LOG_LEVEL_NOTICE);
            return true;
        } catch (ex) {
            Logger(`Error! Could not connected to ${endpoint}\n${(ex as Error).message}`, LOG_LEVEL_NOTICE);
            Logger(ex, LOG_LEVEL_NOTICE);
            return false;
        }
    }

    async resetRemoteTweakSettings(setting: RemoteDBSettings) {
        try {
            const remoteMilestone = await this.client.downloadJson<EntryMilestoneInfo>(MILSTONE_DOCID);
            if (!remoteMilestone) {
                throw new Error("Missing remote milestone");
            }
            remoteMilestone.tweak_values = {};
            Logger(`tweak values on the remote database have been cleared`, LOG_LEVEL_VERBOSE);
            await this.client.uploadJson(MILSTONE_DOCID, remoteMilestone);
        } catch (ex) {
            Logger(`Could not retrieve remote milestone`, LOG_LEVEL_NOTICE);
            throw ex;
        }
    }

    async setPreferredRemoteTweakSettings(setting: RemoteDBSettings): Promise<void> {
        try {
            const remoteMilestone = await this.client.downloadJson<EntryMilestoneInfo>(MILSTONE_DOCID);
            if (!remoteMilestone) {
                throw new Error("Missing remote milestone");
            }
            remoteMilestone.tweak_values[DEVICE_ID_PREFERRED] = extractObject(TweakValuesTemplate, {
                ...setting,
            }) satisfies TweakValues;
            Logger(`tweak values on the remote database have been cleared`, LOG_LEVEL_VERBOSE);
            await this.client.uploadJson(MILSTONE_DOCID, remoteMilestone);
        } catch (ex) {
            Logger(`Could not retrieve remote milestone`, LOG_LEVEL_NOTICE);
            throw ex;
        }
    }

    async getRemotePreferredTweakValues(_setting: RemoteDBSettings): Promise<RemotePreferredTweakResult> {
        const result = await this.client.downloadJsonWithResult<EntryMilestoneInfo>(MILSTONE_DOCID);
        if (result.status === JournalStorageReadStatuses.NOT_FOUND) {
            return {
                status: RemotePreferredTweakStatuses.NOT_CONFIGURED,
                reason: RemotePreferredTweakNotConfiguredReasons.MILESTONE_MISSING,
            };
        }
        if (result.status === JournalStorageReadStatuses.UNAVAILABLE) {
            return {
                status: RemotePreferredTweakStatuses.UNAVAILABLE,
                error: result.error,
            };
        }
        const preferred = result.value.tweak_values?.[DEVICE_ID_PREFERRED];
        if (!preferred) {
            return {
                status: RemotePreferredTweakStatuses.NOT_CONFIGURED,
                reason: RemotePreferredTweakNotConfiguredReasons.PREFERRED_VALUES_MISSING,
            };
        }
        return {
            status: RemotePreferredTweakStatuses.AVAILABLE,
            values: preferred,
        };
    }

    async getRemoteStatus(setting: RemoteDBSettings): Promise<false | RemoteDBStatus> {
        const testClient = new MinioStorageAdapter(setting, this.env);
        return await testClient.getUsage();
    }

    countCompromisedChunks(): Promise<number> {
        Logger(`Bucket Sync Replicator cannot count compromised chunks`, LOG_LEVEL_VERBOSE);
        return Promise.resolve(0);
    }
    getConnectedDeviceList(
        setting?: RemoteDBSettings
    ): Promise<false | { node_info: Record<string, NodeData>; accepted_nodes: string[] }> {
        return Promise.resolve(false);
    }
}
