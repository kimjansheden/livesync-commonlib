import {
    type EntryDoc,
    type DatabaseConnectingStatus,
    type RemoteDBSettings,
    type EntryLeaf,
    type EntryNodeInfo,
    NODEINFO_DOCID,
    type TweakValues,
    type RemotePreferredTweakResult,
    type NodeData,
} from "@lib/common/types.ts";

import { LOG_LEVEL_INFO, LOG_LEVEL_NOTICE, LOG_LEVEL_VERBOSE, Logger } from "@lib/common/logger.ts";
import { resolveWithIgnoreKnownError } from "@lib/common/utils.ts";
import { isClosedLocalDatabaseError } from "@lib/services/lib/ClosedLocalDatabaseRecovery.ts";
import { arrayBufferToBase64Single } from "@lib/string_and_binary/convert.ts";
import type { RequiredServices } from "@lib/interfaces/ServiceModule";
import type { TranslationParameters } from "@lib/services/base/MessageTranslator";
import type { CommonlibMessageKey } from "@lib/services/base/CommonlibMessages";
// import type { IServiceHub } from "@lib/services/base/IService.ts";

export type ReplicationCallback = (e: PouchDB.Core.ExistingDocument<EntryDoc>[]) => Promise<boolean> | boolean;
export type ReplicationStat = {
    sent: number;
    arrived: number;
    maxPullSeq: number;
    maxPushSeq: number;
    lastSyncPullSeq: number;
    lastSyncPushSeq: number;
    syncStatus: DatabaseConnectingStatus;
};
export interface LiveSyncReplicatorEnv {
    services: RequiredServices<
        | "API"
        | "appLifecycle"
        | "setting"
        | "vault"
        | "database"
        | "databaseEvents"
        | "keyValueDB"
        | "replication"
        | "config"
        | "UI"
        | "replicator"
        | "remote"
    >;
}

export type RemoteDBStatus = {
    [key: string]: unknown;
    estimatedSize?: number;
};

/** What {@link LiveSyncAbstractReplicator.sendLocalChangesNow} did. */
export const LocalChangeSendOutcomes = {
    /** The local database held nothing which was not sent. */
    NOTHING_TO_SEND: "nothing-to-send",
    /** Everything which was written before the call has been sent. */
    SENT: "sent",
    /** Nothing could be sent safely at this moment. A replication sends it, so the caller requests one. */
    NEEDS_REPLICATION: "needs-replication",
    /** A send ran and did not succeed. The changes stay pending for the next send. */
    FAILED: "failed",
} as const;
export type LocalChangeSendOutcome = (typeof LocalChangeSendOutcomes)[keyof typeof LocalChangeSendOutcomes];

export abstract class LiveSyncAbstractReplicator {
    syncStatus: DatabaseConnectingStatus = "NOT_CONNECTED";
    docArrived = 0;
    docSent = 0;

    lastSyncPullSeq = 0;
    maxPullSeq = 0;
    lastSyncPushSeq = 0;
    maxPushSeq = 0;
    controller?: AbortController;
    // localDatabase: PouchDB.Database<EntryDoc>;
    originalSetting!: RemoteDBSettings;
    nodeid = "";
    remoteLocked = false;
    remoteCleaned = false;
    remoteLockedAndDeviceNotAccepted = false;
    tweakSettingsMismatched = false;
    preferredTweakValue?: TweakValues;

    get database() {
        return this.env.services.database.localDatabase;
    }
    get rawDatabase() {
        return this.env.services.database.localDatabase.localDatabase;
    }
    get currentSettings() {
        return this.env.services.setting.currentSettings();
    }
    protected translate(key: CommonlibMessageKey, params?: TranslationParameters): string {
        return this.env.services.context.translate(key, params);
    }
    sendChunks(
        setting: RemoteDBSettings,
        remoteDB: PouchDB.Database<EntryDoc> | undefined,
        showResult: boolean,
        fromSeq?: number | string
    ) {
        // Default implementation does nothing. Only CouchDB replicator needs this.
        return Promise.resolve(true);
    }

    abstract getReplicationPBKDF2Salt(setting: RemoteDBSettings, refresh?: boolean): Promise<Uint8Array<ArrayBuffer>>;
    async ensurePBKDF2Salt(
        setting: RemoteDBSettings,
        showMessage: boolean = false,
        useCache: boolean = true
    ): Promise<boolean> {
        // Checking salt
        try {
            const hash = await this.getReplicationPBKDF2Salt(setting, !useCache);
            if (hash.length == 0) {
                throw new Error("PBKDF2 salt (Security Seed) is empty");
            }
            Logger(`PBKDF2 salt (Security Seed): ${await arrayBufferToBase64Single(hash)}`, LOG_LEVEL_VERBOSE);
            return true;
        } catch (ex) {
            const level = showMessage ? LOG_LEVEL_NOTICE : LOG_LEVEL_INFO;
            Logger(`Failed to obtain PBKDF2 salt (Security Seed) for replication`, level);
            Logger(ex, LOG_LEVEL_VERBOSE);
            return false;
        }
    }
    env: LiveSyncReplicatorEnv;
    async initializeDatabaseForReplication(): Promise<boolean> {
        const db = this.rawDatabase;
        try {
            const nodeinfo: EntryNodeInfo = await resolveWithIgnoreKnownError<EntryNodeInfo>(db.get(NODEINFO_DOCID), {
                _id: NODEINFO_DOCID,
                type: "nodeinfo",
                nodeid: "",
                v20220607: true,
            });
            if (nodeinfo.nodeid == "") {
                nodeinfo.nodeid = Math.random().toString(36).slice(-10);
                await db.put(nodeinfo);
            }

            this.nodeid = nodeinfo.nodeid;
            return true;
        } catch (ex) {
            // The replication service reopens a local database whose connection was closed, so that error goes on.
            if (isClosedLocalDatabaseError(ex)) throw ex;
            Logger(ex);
        }
        return false;
    }

    constructor(env: LiveSyncReplicatorEnv) {
        this.env = env;
        // initialize local node information.
    }

    abstract terminateSync(): void;

    /**
     * Abort remote requests which started before `startedBefore` and are still in flight.
     * Replicators without abortable remote requests report that nothing was aborted.
     * @returns the number of requests which were aborted.
     */
    abortStaleRemoteRequests(_startedBefore: number): number {
        return 0;
    }

    /**
     * Whether the local database holds changes which this replicator has not sent yet, decided without the remote.
     *
     * A replicator which cannot tell reports that it has, so a caller never skips sending on its account.
     */
    hasUnsentLocalChanges(): Promise<boolean> {
        return Promise.resolve(true);
    }

    /**
     * Send the local changes now, without waiting for a replication which is receiving, where that is safe.
     *
     * A replicator which cannot send by itself answers that a replication is needed, so a caller which gets
     * {@link LocalChangeSendOutcomes.NEEDS_REPLICATION} requests one as before.
     */
    sendLocalChangesNow(_showMessage = false): Promise<LocalChangeSendOutcome> {
        return Promise.resolve(LocalChangeSendOutcomes.NEEDS_REPLICATION);
    }

    /**
     * Whether content is still to come which this replicator puts off receiving, such as large chunks which it
     * fetches after everything else. A document which needs that content cannot be applied yet, which is then no
     * fault. A replicator which cannot tell yet, because it has not looked at its remote, answers that there may
     * be. Replicators which receive everything in one go have none.
     */
    hasDeferredRemoteContent(): boolean {
        return false;
    }

    /**
     * Whether the remote content which a removal took away, as this replicator learnt from the remote, includes
     * any of these chunks. No receive brings such a chunk again, and a revision which needs it was replaced by a
     * later one in the remote. Replicators which learn of no removals answer no.
     */
    isContentRemovedFromRemote(_chunkIDs: readonly string[]): boolean {
        return false;
    }

    /**
     * Whether a replication may go on to receive content which it puts off. The host replaces this to hold that
     * work back while it must not start any, for example while a mobile application is hidden and may be stopped
     * at any time. Everything else a replication does, and a receive of everything on request, is not held back.
     */
    mayReceiveDeferredContent: () => boolean = () => true;

    /**
     * Whether the last replication received content which had been put off. Asking clears the answer.
     *
     * A host which gets true starts the next replication at once: documents which waited for that content can be
     * applied now, and more of it may remain.
     */
    takeDeferredReceiveContinuation(): boolean {
        return false;
    }

    abstract openReplication(
        setting: RemoteDBSettings,
        keepAlive: boolean,
        showResult: boolean,
        ignoreCleanLock: boolean
    ): Promise<void | boolean>;

    updateInfo: () => void = () => {
        this.env.services.replicator.replicationStatics.value = {
            sent: this.docSent,
            arrived: this.docArrived,
            maxPullSeq: this.maxPullSeq,
            maxPushSeq: this.maxPushSeq,
            lastSyncPullSeq: this.lastSyncPullSeq,
            lastSyncPushSeq: this.lastSyncPushSeq,
            syncStatus: this.syncStatus,
        };
    };

    abstract tryConnectRemote(setting: RemoteDBSettings, showResult?: boolean): Promise<boolean>;
    abstract replicateAllToServer(setting: RemoteDBSettings, showingNotice?: boolean): Promise<boolean>;
    abstract replicateAllFromServer(setting: RemoteDBSettings, showingNotice?: boolean): Promise<boolean>;
    abstract closeReplication(): void;

    abstract tryResetRemoteDatabase(setting: RemoteDBSettings): Promise<void>;
    abstract tryCreateRemoteDatabase(setting: RemoteDBSettings): Promise<void>;

    abstract markRemoteLocked(setting: RemoteDBSettings, locked: boolean, lockByClean: boolean): Promise<void>;
    abstract markRemoteResolved(setting: RemoteDBSettings): Promise<void>;
    abstract resetRemoteTweakSettings(setting: RemoteDBSettings): Promise<void>;
    abstract setPreferredRemoteTweakSettings(setting: RemoteDBSettings): Promise<void>;

    abstract fetchRemoteChunks(missingChunks: string[], showResult: boolean): Promise<false | EntryLeaf[]>;

    abstract getRemoteStatus(setting: RemoteDBSettings): Promise<false | RemoteDBStatus>;
    abstract getRemotePreferredTweakValues(setting: RemoteDBSettings): Promise<RemotePreferredTweakResult>;

    abstract countCompromisedChunks(setting?: RemoteDBSettings): Promise<number | boolean>;

    abstract getConnectedDeviceList(
        setting?: RemoteDBSettings
    ): Promise<false | { node_info: Record<string, NodeData>; accepted_nodes: string[] }>;
}
