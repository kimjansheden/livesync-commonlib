import { LOG_LEVEL_INFO, LOG_LEVEL_VERBOSE } from "@lib/common/types";
import type { LogFunction } from "./logUtils";

/** How many causes are followed when an error wraps the one which the browser raised. */
const MAX_CAUSE_DEPTH = 8;

/**
 * Whether an error says that the IndexedDB connection of a database was closed beneath its owner.
 *
 * A connection can be closed without its owner asking: the browser closes it after an I/O error of the backing store,
 * and the `idb` adapter of PouchDB closes it after an aborted transaction or when another connection asks for a
 * version change. Every later transaction on it then fails with an `InvalidStateError` whose message, in Chromium and
 * WebKit, says that the connection is closing, and the adapter does not open it again by itself. Errors which wrap
 * that one are recognised through their causes.
 */
export function isClosedLocalDatabaseError(error: unknown): boolean {
    let current = error;
    for (let depth = 0; depth < MAX_CAUSE_DEPTH && current && typeof current === "object"; depth++) {
        const { message, cause } = current as { message?: unknown; cause?: unknown };
        if (typeof message === "string" && /the database connection is closing/i.test(message)) return true;
        current = cause;
    }
    return false;
}

export const MSG_LOCAL_DATABASE_NOT_REOPENED =
    "The local database was closed and could not be reopened, so synchronisation is suspended. Please restart Obsidian, and check that the device has free disk space.";

export interface ClosedLocalDatabaseRecoveryActions {
    /** Whether the host has unloaded; an unloading host closes its database itself. */
    hasUnloaded(): boolean;
    /** Stop the replication which is running against the closed connection. */
    stopReplication(): void;
    /** Close and reopen the local database through the host's lifecycle. Resolves whether it is ready again. */
    reopen(): Promise<boolean>;
    /** Resume the replication which was asked for, from the persisted checkpoint. */
    resume(): Promise<unknown>;
    /** Tell the user once that the database stays closed. */
    notify(message: string): void;
    log: LogFunction;
}

type RecoveryState = "open" | "reopening" | "reopened" | "failed";

/**
 * Reopens a local database whose connection was closed beneath a replication, once, and holds replication back while
 * it does. Nothing is deleted or reset: the database is reopened with its contents, and the replication resumes from
 * its persisted checkpoint, so the local changes which wait to be sent are sent then.
 *
 * When the database cannot be reopened, or its connection is closed again before a replication has succeeded after
 * the reopen, replication stays suspended until the host restarts, and the user is told so once.
 */
export class ClosedLocalDatabaseRecovery {
    private state: RecoveryState = "open";

    constructor(private readonly actions: ClosedLocalDatabaseRecoveryActions) {}

    /** Whether replication is held back: the database is being reopened, or it could not be. */
    get holdsReplication(): boolean {
        return this.state === "reopening" || this.state === "failed";
    }

    /**
     * Run a replication request unless replication is held back. A request which fails because the connection of
     * the local database was closed begins the recovery and resolves `false`; other errors are thrown as before.
     */
    async guard<T>(request: () => Promise<T>): Promise<T | false> {
        if (this.holdsReplication) return false;
        try {
            const result = await request();
            if (result && this.state === "reopened") this.state = "open";
            return result;
        } catch (error) {
            if (!isClosedLocalDatabaseError(error)) throw error;
            this.begin(error);
            return false;
        }
    }

    private begin(error: unknown): void {
        if (this.holdsReplication || this.actions.hasUnloaded()) return;
        this.actions.log(error, LOG_LEVEL_VERBOSE);
        if (this.state === "reopened") {
            this.fail();
            return;
        }
        this.state = "reopening";
        this.actions.log(
            "The local database connection was closed. Replication stops while it is reopened.",
            LOG_LEVEL_INFO
        );
        try {
            this.actions.stopReplication();
        } catch (stopError) {
            this.actions.log(stopError, LOG_LEVEL_VERBOSE);
        }
        // Outside the request, which has already given up the replication lease that the resumed cycle takes.
        void this.reopen();
    }

    private async reopen(): Promise<void> {
        let reopened = false;
        try {
            reopened = await this.actions.reopen();
        } catch (error) {
            this.actions.log(error, LOG_LEVEL_VERBOSE);
        }
        if (this.actions.hasUnloaded()) return;
        if (!reopened) {
            this.fail();
            return;
        }
        this.state = "reopened";
        this.actions.log(
            "The local database has been reopened. Replication resumes from its checkpoint.",
            LOG_LEVEL_INFO
        );
        try {
            await this.actions.resume();
        } catch (error) {
            this.actions.log(error, LOG_LEVEL_VERBOSE);
        }
    }

    private fail(): void {
        this.state = "failed";
        this.actions.notify(MSG_LOCAL_DATABASE_NOT_REOPENED);
    }
}
