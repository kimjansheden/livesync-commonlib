import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { defaultLogger, setGlobalLogFunction } from "@lib/common/logger";
import { LOG_LEVEL_NOTICE } from "@lib/common/types";
import { ReplicationService, type ReplicationServiceDependencies } from "@lib/services/base/ReplicationService";
import { ServiceContext } from "@lib/services/base/ServiceBase";
import type { IDatabaseEventService } from "@lib/services/base/IService";
import { handlers } from "@lib/services/lib/HandlerUtils";
import { usePrepareDatabaseForUse } from "./prepareDatabaseForUse";

class TestReplicationService extends ReplicationService<ServiceContext> {}

/** The error Chromium raises for a transaction on an IndexedDB connection which was closed beneath its owner. */
function connectionClosingError() {
    return new DOMException(
        "Failed to execute 'transaction' on 'IDBDatabase': The database connection is closing.",
        "InvalidStateError"
    );
}

function createReplicationQueueStore() {
    let value: unknown;
    return {
        get: vi.fn(async () => structuredClone(value)),
        atomicUpdate: vi.fn(async (_key: string, change: (current: unknown) => { value: unknown; result: unknown }) => {
            const next = change(structuredClone(value));
            value = structuredClone(next.value);
            return next.result;
        }),
    };
}

/**
 * A host with the replication service and the database preparation feature of Commonlib. Its local database is a
 * stand-in whose connection can be closed, and a replication reads it before it sends, as a journal send does.
 */
function createHost() {
    const notices: string[] = [];
    const capture = (message: unknown, level?: number) => {
        if ((level ?? 0) >= LOG_LEVEL_NOTICE)
            notices.push(String(message instanceof Error ? message.message : message));
    };
    setGlobalLogFunction(capture);

    const lifecycle = { ready: true, unloaded: false };
    const appLifecycle = {
        isReady: () => lifecycle.ready && !lifecycle.unloaded,
        hasUnloaded: () => lifecycle.unloaded,
        resetIsReady: vi.fn(() => (lifecycle.ready = false)),
        markIsReady: vi.fn(() => (lifecycle.ready = true)),
        getUnresolvedMessages: Object.assign(vi.fn().mockResolvedValue([]), { addHandler: vi.fn() }),
        onLoaded: { addHandler: vi.fn() },
        onResumed: { addHandler: vi.fn() },
    };
    const connection = { closed: false };
    const localDatabase = {
        info: vi.fn(async () => {
            if (connection.closed) throw connectionClosingError();
            return { update_seq: 7 };
        }),
    };
    /** The local changes which were sent, each from the sequence the persisted checkpoint holds. */
    const sent: number[] = [];
    const checkpoint = { lastLocalSeq: 3 };
    const replicator = {
        openReplication: vi.fn(async () => {
            const { update_seq } = await localDatabase.info();
            sent.push(checkpoint.lastLocalSeq);
            checkpoint.lastLocalSeq = update_seq;
            return true;
        }),
        closeReplication: vi.fn(),
    };
    const reopen = { result: true as boolean | Promise<boolean>, restoresConnection: true };
    const database = {
        localDatabase: { localDatabase },
        isDatabaseReady: vi.fn(() => true),
        openDatabase: vi.fn(async () => {
            const result = await reopen.result;
            if (reopen.restoresConnection) connection.closed = false;
            return result;
        }),
        resetDatabase: vi.fn(async () => true),
    };
    const API = { isOnline: true, isMobile: () => false, addLog: vi.fn(capture) };
    const context = new ServiceContext();
    const setting = { currentSettings: () => ({ versionUpFlash: "", syncMinimumInterval: 0 }) };
    const fileProcessing = { commitPendingFileEvents: vi.fn(async () => true) };
    const replicatorService = {
        getActiveReplicator: () => replicator,
        runFiniteReplicationActivity: vi.fn(async (task: () => unknown) => await task()),
    };
    const replication = new TestReplicationService(context, {
        APIService: API,
        appLifecycleService: appLifecycle,
        settingService: setting,
        databaseService: database,
        replicatorService,
        fileProcessingService: fileProcessing,
        replicationQueueStore: createReplicationQueueStore(),
    } as unknown as ReplicationServiceDependencies);
    const databaseEvents = {
        initialiseDatabase: handlers<IDatabaseEventService>().bailFirstFailure("initialiseDatabase"),
        onDatabaseInitialised: vi.fn(async () => true),
    };
    const vault = { scanVault: vi.fn(async () => true) };
    usePrepareDatabaseForUse({
        services: {
            context,
            API,
            appLifecycle,
            setting,
            vault,
            path: {},
            database,
            databaseEvents,
            fileProcessing,
            replicator: replicatorService,
            replication,
        },
        serviceModules: {},
    } as never);

    /** One tick of the periodic synchronisation, which logs what a replication throws, as the plug-in does. */
    const thrown: unknown[] = [];
    const periodicTick = async () => {
        try {
            await replication.replicate();
        } catch (error) {
            thrown.push(error);
        }
    };
    return {
        connection,
        database,
        lifecycle,
        notices,
        periodicTick,
        reopen,
        replication,
        replicator,
        sent,
        thrown,
        vault,
    };
}

describe("a local database whose connection was closed beneath the periodic synchronisation", () => {
    beforeEach(() => {
        vi.useRealTimers();
    });
    afterEach(() => {
        setGlobalLogFunction(defaultLogger);
    });

    it("is reopened once through the database preparation, and the queued changes are sent from the checkpoint", async () => {
        const host = createHost();
        let finishReopen: (value: boolean) => void = () => {};
        host.reopen.result = new Promise<boolean>((resolve) => (finishReopen = resolve));
        host.connection.closed = true;

        // The cycle which meets the closed connection, and two more while the database is being reopened.
        await host.periodicTick();
        await host.periodicTick();
        await host.periodicTick();

        expect(host.thrown).toEqual([]);
        expect(host.notices).toEqual([]);
        expect(host.replicator.closeReplication).toHaveBeenCalled();
        expect(host.database.openDatabase).toHaveBeenCalledOnce();
        expect(host.replicator.openReplication).toHaveBeenCalledOnce();

        finishReopen(true);

        // The replication which was asked for resumes as soon as the database is open again.
        await vi.waitFor(() => expect(host.sent).toEqual([3]));
        expect(host.vault.scanVault).toHaveBeenCalledOnce();
        expect(host.database.resetDatabase).not.toHaveBeenCalled();
        expect(host.lifecycle.ready).toBe(true);

        await host.periodicTick();
        expect(host.sent).toEqual([3, 7]);
        expect(host.thrown).toEqual([]);
        expect(host.notices).toEqual([]);
    });

    it("raises one notice and suspends the synchronisation when the database cannot be reopened", async () => {
        const host = createHost();
        host.reopen.result = false;
        host.reopen.restoresConnection = false;
        host.connection.closed = true;

        for (let tick = 0; tick < 5; tick++) {
            await host.periodicTick();
            await vi.waitFor(() => expect(host.database.openDatabase).toHaveBeenCalled());
        }
        await vi.waitFor(() => expect(host.notices).toHaveLength(1));
        for (let tick = 0; tick < 5; tick++) await host.periodicTick();

        expect(host.thrown).toEqual([]);
        expect(host.notices).toHaveLength(1);
        expect(host.notices[0]).toMatch(/local database was closed and could not be reopened/i);
        expect(host.notices[0]).toMatch(/restart Obsidian/i);
        expect(host.notices[0]).toMatch(/free disk space/i);
        expect(host.database.openDatabase).toHaveBeenCalledOnce();
        expect(host.replicator.openReplication).toHaveBeenCalledOnce();
        expect(host.database.resetDatabase).not.toHaveBeenCalled();
    });

    it("raises one notice when reopening throws", async () => {
        const host = createHost();
        host.reopen.result = Promise.reject(new Error("synthetic open failure"));
        host.reopen.result.catch(() => {});
        host.connection.closed = true;

        await host.periodicTick();
        await vi.waitFor(() => expect(host.notices).toHaveLength(1));
        await host.periodicTick();

        expect(host.thrown).toEqual([]);
        expect(host.notices).toHaveLength(1);
        expect(host.replicator.openReplication).toHaveBeenCalledOnce();
    });

    it("suspends the synchronisation when the connection is closed again before a replication succeeded", async () => {
        const host = createHost();
        // The database reports that it opened, but its connection is closed again at once.
        host.reopen.restoresConnection = false;
        host.connection.closed = true;

        await host.periodicTick();
        await vi.waitFor(() => expect(host.notices).toHaveLength(1));
        for (let tick = 0; tick < 3; tick++) await host.periodicTick();

        expect(host.thrown).toEqual([]);
        expect(host.notices).toHaveLength(1);
        expect(host.database.openDatabase).toHaveBeenCalledOnce();
        expect(host.replicator.openReplication).toHaveBeenCalledTimes(2);
        expect(host.sent).toEqual([]);
    });

    it("is not reopened when the host unloads and closes it", async () => {
        const host = createHost();
        host.replicator.openReplication.mockImplementationOnce(async () => {
            host.lifecycle.unloaded = true;
            throw connectionClosingError();
        });

        await host.periodicTick();

        expect(host.database.openDatabase).not.toHaveBeenCalled();
        expect(host.notices).toEqual([]);
    });

    it("leaves other replication errors to the caller", async () => {
        const host = createHost();
        const error = new Error("synthetic remote failure");
        host.replicator.openReplication.mockRejectedValueOnce(error);

        await host.periodicTick();

        expect(host.thrown).toEqual([error]);
        expect(host.database.openDatabase).not.toHaveBeenCalled();
        await host.periodicTick();
        expect(host.sent).toEqual([3]);
    });
});
