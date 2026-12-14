import { describe, expect, it } from "vitest";
import { isClosedLocalDatabaseError } from "./ClosedLocalDatabaseRecovery";

const CLOSING = "Failed to execute 'transaction' on 'IDBDatabase': The database connection is closing.";

describe("isClosedLocalDatabaseError", () => {
    it("recognises the error of a transaction on a closed IndexedDB connection", () => {
        expect(isClosedLocalDatabaseError(new DOMException(CLOSING, "InvalidStateError"))).toBe(true);
    });

    it("recognises that error as the cause of another", () => {
        const wrapped = new Error("[Error Logged]: synthetic wrapper", {
            cause: new Error("synthetic middle", { cause: new DOMException(CLOSING, "InvalidStateError") }),
        });
        expect(isClosedLocalDatabaseError(wrapped)).toBe(true);
    });

    it.each<[string, unknown]>([
        ["another InvalidStateError", new DOMException("The object is in an invalid state.", "InvalidStateError")],
        ["a remote failure", Object.assign(new Error("Internal Server Error"), { status: 500 })],
        ["a closed PouchDB instance", new Error("database is closed")],
        ["a string", CLOSING],
        ["nothing", undefined],
    ])("does not take %s for it", (_, error) => {
        expect(isClosedLocalDatabaseError(error)).toBe(false);
    });
});
