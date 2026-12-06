/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * persistence.integrity.test.ts: Tests for the file-store framework's integrity-and-recovery branches - the validator severity router, the post-write integrity
 * check that catches encoder bugs and partial writes, and the recovery branches inside restoreFromBackup, doMutate's backup step, and read()'s file-read
 * fallback. This file covers the restore-write-failure contract on the one path that performs a restore write - doMutate's integrity-failure branch, which
 * holds the queue - in both directions: the restore that succeeds and the restore whose rename fails. The write-ownership rules that span reads and mutates -
 * a read recovering in memory without writing, the corrupt-main rotation guard, the boot-step restore - are covered in persistence.test.ts. Each branch is a
 * safety net the framework relies on but the user-facing happy path never visits; the tests assert them so a refactor that breaks the sequence (e.g., dropping
 * the .bak restore on integrity failure, ENOENT-misclassifying a permission error) surfaces here rather than as user data loss.
 *
 * The tests use the in-memory storage backend with override hooks to drive failure modes deterministically. Real-fs reproduction of "writeFile lies about what
 * it wrote" or "readFile fails for a permission reason but not ENOENT" is fragile or impossible; the in-memory backend lets the test author specify the exact
 * failure sequence the branch was designed to handle.
 *
 * How the severity-routing and best-effort-warn assertions observe LOG output. The framework logs through the process-wide LOG, whose entries also flow to the
 * SSE emitter before the console/file branch. We subscribe to that emitter (subscribeToLogs) and assert against the captured level and formatted message - the
 * same observable an operator sees on the Logs tab - rather than swapping the logger. Console logging defaults off under test, so the subscription is silent.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { makeMemoryStorageBackend, makeMemoryStore } from "./persistence.helpers.ts";
import { FileStoreReadError } from "./persistence.ts";
import type { LogEntry } from "../utils/logging/logEmitter.shared.ts";
import type { ValidationIssue } from "./persistence.ts";
import assert from "node:assert/strict";
import { subscribeToLogs } from "../utils/logging/logEmitter.ts";

// Every emitted log entry for the duration of a test. Populated by the subscribeToLogs subscription installed in beforeEach and reset per test so one test's
// framework output cannot leak into another's assertions. Filtered by level and message substring the same way an operator would scan the Logs tab.
let captured: LogEntry[];

let unsubscribe: () => void;

beforeEach(() => {

  captured = [];
  unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });
});

afterEach(() => {

  unsubscribe();
});

describe("FileStore.mutate - validator severity routing", () => {

  test("warning-severity issues are emitted at warn level (not error)", async () => {

    /* The validator's contract: returned issues are routed by severity. A warning emits at LOG.warn; an error emits at LOG.error. This test asserts the warning route -
     * a warning-severity issue must surface through LOG.warn and never through LOG.error.
     */
    const backend = makeMemoryStorageBackend();
    const filePath = "/data/validator-warn.json";
    const issues: ValidationIssue[] = [
      { category: "test-warn", description: "synthetic warning condition", severity: "warning" }
    ];
    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 }),
      validate: () => issues
    });

    await store.mutate((data) => { data.value = 1; });

    const warnings = captured.filter((line) => (line.level === "warn"));
    const errors = captured.filter((line) => (line.level === "error"));
    const matching = warnings.filter((line) => line.message.includes("test-warn"));

    assert.equal(matching.length, 1, "exactly one warn-level line carries the issue category");
    assert.match(matching[0]?.message ?? "", /validator-warn/, "log message includes the store label");
    assert.match(matching[0]?.message ?? "", /synthetic warning condition/, "log message includes the issue description");
    assert.equal(errors.length, 0, "warning-severity issues must NOT route through LOG.error");
  });

  test("error-severity issues are emitted at error level (not warn)", async () => {

    const backend = makeMemoryStorageBackend();
    const filePath = "/data/validator-error.json";
    const issues: ValidationIssue[] = [
      { category: "test-error", description: "synthetic error condition", severity: "error" }
    ];
    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 }),
      validate: () => issues
    });

    await store.mutate((data) => { data.value = 1; });

    const warnings = captured.filter((line) => (line.level === "warn"));
    const errors = captured.filter((line) => (line.level === "error"));
    const matching = errors.filter((line) => line.message.includes("test-error"));

    assert.equal(matching.length, 1, "exactly one error-level line carries the issue category");
    assert.match(matching[0]?.message ?? "", /validator-error/, "log message includes the store label");
    assert.match(matching[0]?.message ?? "", /synthetic error condition/, "log message includes the issue description");
    assert.equal(warnings.filter((line) => line.message.includes("test-error")).length, 0,
      "error-severity issues must NOT route through LOG.warn");
  });
});

describe("FileStore.mutate - post-write integrity check", () => {

  test("readback content mismatch triggers .bak restoration and a thrown error", async () => {

    /* The framework writes content X, reads back what landed on disk, and compares byte-for-byte. On mismatch, the file is structurally suspect - the
     * framework restores the prior good state from .bak and throws so the caller knows the write failed.
     *
     * To drive this, we override writeFile so that the FIRST write to <filePath>.tmp stores tampered content rather than what the framework asked for. The
     * subsequent rename moves the tampered tmp to main, the readback returns tampered bytes, byte-comparison fails, .bak is restored, and the mutate rejects.
     * The one-shot guard is what keeps the restore uncorrupted: the restore writes through the same <filePath>.tmp path the mutate used, because both writes
     * hold the queue and run one after the other, so without the guard the tamper would corrupt the restore too and the row would prove nothing.
     */
    const backend = makeMemoryStorageBackend();
    const filePath = "/data/integrity-fail.json";

    // Seed: a valid existing main and .bak so the framework reads the pre-state cleanly and has a known good state to restore from after integrity fails.
    const priorGoodContent = "{\"value\":1}\n";

    backend.files.set(filePath, priorGoodContent);
    backend.mtimes.set(filePath, 1);
    backend.files.set(filePath + ".bak", priorGoodContent);
    backend.mtimes.set(filePath + ".bak", 1);

    let tamperedOnce = false;
    const realWriteFile = backend.writeFile;

    backend.writeFile = async (p: string, content: string): Promise<void> => {

      // First write to <filePath>.tmp: store tampered content. The integrity check on readback will see the tampered bytes and fail. Subsequent writes (the
      // recovery's own .tmp write while restoring from .bak) flow through the default unchanged so recovery actually completes.
      if(!tamperedOnce && (p === (filePath + ".tmp"))) {

        tamperedOnce = true;
        backend.files.set(p, "TAMPERED-PAYLOAD-NOT-VALID-JSON");
        backend.mtimes.set(p, (backend.mtimes.get(p) ?? 0) + 100);

        return;
      }

      return realWriteFile(p, content);
    };

    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 })
    });

    await assert.rejects(() => store.mutate((data) => { data.value = 2; }), /Post-write integrity check failed/,
      "the integrity check rejects with the documented error message");

    // The .bak restore landed: main now byte-matches the prior good state. Without the restore, main would still hold the tampered bytes (the rename had
    // already moved tampered tmp into place by the time the integrity check fired).
    assert.equal(backend.files.get(filePath), priorGoodContent, "main file was restored from .bak after the integrity-check failure");
  });

  test("post-write readback failure (readFile rejects after the write) propagates as the readback error", async () => {

    /* The framework's readback is wrapped in `try { backend.readFile } catch { LOG.error; throw }`. When the readback ITSELF fails (not a content mismatch but
     * an outright read failure), the framework logs and re-throws the original error.
     */
    const backend = makeMemoryStorageBackend();
    const filePath = "/data/readback-fail.json";

    // Seed initial content so the framework's pre-mutate read succeeds; only the post-write readback trips.
    backend.files.set(filePath, "{\"value\":1}\n");
    backend.mtimes.set(filePath, 1);

    let readFileCallCount = 0;
    const realReadFile = backend.readFile;

    backend.readFile = async (p: string): Promise<string> => {

      readFileCallCount += 1;

      // First call is the pre-mutate read; the second call is the post-write integrity readback. Trip on the second.
      if((readFileCallCount >= 2) && (p === filePath)) {

        throw new Error("synthetic-readback-failure");
      }

      return realReadFile(p);
    };

    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 })
    });

    await assert.rejects(() => store.mutate((data) => { data.value = 2; }), /synthetic-readback-failure/,
      "the readback's underlying error propagates verbatim - the framework wraps in a log line but rethrows the original");
  });
});

describe("FileStore.read - non-ENOENT file read error", () => {

  test("a permission/IO failure during read answers defaults marked readError, and a mutation over the unread file is refused with nothing written", async () => {

    /* read() distinguishes "file does not exist" (ENOENT, normal first-run path) from "any other read failure" (permission denied, I/O error). The non-ENOENT
     * branch logs a warn and returns defaults rather than throwing, and marks the result readError so a caller can tell the defaults from an empty file. A
     * mutation refuses the same outcome, because writing over a file the read could not open would replace its contents with those defaults, and its refusal
     * carries the read's own error as its cause and that error's reason in its message.
     */
    let renames = 0;
    let mutatorRan = false;
    const readError = Object.assign(new Error("EACCES: permission denied"), { code: "EACCES" });
    const backend = makeMemoryStorageBackend({

      readFile: async (): Promise<string> => {

        throw readError;
      },
      rename: async (): Promise<void> => {

        renames++;
      }
    });
    const filePath = "/data/permission-denied.json";
    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 42 })
    });

    const result = await store.read();

    assert.deepEqual(result.data, { value: 42 }, "read returns defaults on non-ENOENT failure - no throw");
    assert.equal(result.readError, true, "readError marks the defaults as standing in for a file the read could not open");
    assert.equal(result.parseError, false, "parseError stays false (the file was unreadable, not corrupt)");
    assert.equal(result.recoveredFromBackup, false, "no backup recovery attempted - the failure is at the file-read layer");

    await assert.rejects(store.mutate(() => { mutatorRan = true; }), (error: unknown) => {

      assert.ok(error instanceof FileStoreReadError, "the refusal is the read-failure guard's typed error");
      assert.equal(error.message, "The test-mem-permission-denied.json file " + filePath + " could not be read (EACCES: permission denied), so nothing was written.");
      assert.equal(error.cause, readError, "the refusal's cause is the error the read threw, the same object");

      return true;
    });

    assert.equal(mutatorRan, false, "the mutation never ran against the defaults");
    assert.equal(renames, 0, "nothing was written over the file");
  });
});

describe("FileStore.mutate - integrity-failure restore whose write fails", () => {

  test("when the integrity check's restore cannot write, the mutate still rejects and the recovered data was read all the same", async () => {

    /* The one restore write the framework performs lives on doMutate's integrity-failure branch, and it is best-effort: if the write step fails, the framework
     * still obtained the recovered data (the in-memory state is good even when the on-disk repair could not complete) and logs a warn. Reaching that branch
     * takes a compound injection, because the branch is two failures deep.
     *
     * The seed is a VALID main and a VALID .bak, so nothing is wrong until we make it wrong. First we tamper doMutate's own write so the post-write readback
     * cannot match what was intended; that failure is what calls the restore. Then we fail the restore's rename, which is the second failure. Both writes go
     * to the same <filePath>.tmp under the queue, one after the other, so the injections count occurrences rather than matching on the path.
     */
    const backend = makeMemoryStorageBackend();
    const filePath = "/data/restore-write-fail.json";
    const priorGoodContent = "{\"value\":99}\n";

    backend.files.set(filePath, priorGoodContent);
    backend.mtimes.set(filePath, 1);
    backend.files.set(filePath + ".bak", priorGoodContent);
    backend.mtimes.set(filePath + ".bak", 1);

    // Injection one: the mutate's own write lands bytes the readback will not match, which is what trips the integrity check.
    let tamperedOnce = false;
    const realWriteFile = backend.writeFile;

    backend.writeFile = async (p: string, content: string): Promise<void> => {

      if(!tamperedOnce && (p === (filePath + ".tmp"))) {

        tamperedOnce = true;
        backend.files.set(p, "TAMPERED-PAYLOAD-NOT-VALID-JSON");
        backend.mtimes.set(p, (backend.mtimes.get(p) ?? 0) + 100);

        return;
      }

      return realWriteFile(p, content);
    };

    /* Injection two: the restore's rename fails. The mutate's own rename must succeed first - that is what puts the tampered bytes on main and lets the
     * integrity check see them - so we fail the second rename of the temp over main rather than the first.
     */
    let renameCount = 0;
    const realRename = backend.rename;

    backend.rename = async (source: string, destination: string): Promise<void> => {

      if((source === (filePath + ".tmp")) && (destination === filePath)) {

        renameCount += 1;

        if(renameCount === 2) {

          throw new Error("synthetic-restore-rename-failure");
        }
      }

      return realRename(source, destination);
    };

    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 })
    });

    await assert.rejects(() => store.mutate((data) => { data.value = 2; }), /Post-write integrity check failed/,
      "the integrity check still rejects - a failed restore does not change what the caller is told about the write");

    assert.equal(renameCount, 2, "sanity: both renames were attempted, so the second injection actually fired");

    // The warn is the operator-visible half: the framework read the recovered data and could not put it back on disk.
    const warnings = captured.filter((line) => (line.level === "warn") && line.message.includes("failed to restore the main file"));

    assert.ok(warnings.length >= 1, "the restore-write failure is logged at warn level so operators see it");

    /* The recovered data was still obtained despite the failed write. The framework's own signal for the opposite case - no usable backup at all - is a
     * distinct error line, and its absence here is what says restoreFromBackup returned data rather than null.
     */
    const recoveryFailures = captured.filter((line) => (line.level === "error") && line.message.includes("Backup recovery also failed"));

    assert.equal(recoveryFailures.length, 0, "the backup was read successfully - only its write back to main failed");

    // The main file is left exactly as the failed restore left it: the tampered bytes, because the restore's rename never happened.
    assert.equal(backend.files.get(filePath), "TAMPERED-PAYLOAD-NOT-VALID-JSON", "main holds the tampered bytes - the restore could not replace them");
    assert.equal(backend.files.get(filePath + ".bak"), priorGoodContent, ".bak still holds the prior good state, which is the copy that matters");
    assert.equal(backend.files.has(filePath + ".tmp"), false, "the failed write cleaned up its temp file");
  });
});

describe("FileStore.mutate - backup copy non-ENOENT failure", () => {

  test("a non-ENOENT failure during the pre-write backup copy logs a warn and proceeds with the write", async () => {

    /* The pre-write backup copy is best-effort: ENOENT (no main file yet, first run) is silently swallowed; any OTHER error logs a warn and lets the write
     * proceed. We override copyFile to throw a non-ENOENT error and verify the mutate completes successfully and the new content lands on disk.
     */
    const backend = makeMemoryStorageBackend();
    const filePath = "/data/backup-eacces.json";

    backend.files.set(filePath, "{\"value\":1}\n");
    backend.mtimes.set(filePath, 1);

    const realCopyFile = backend.copyFile;

    backend.copyFile = async (source: string, destination: string): Promise<void> => {

      // The pre-write backup copies main to .bak. Detect by destination suffix. Snapshot copies (which use the snapshots/ subdir) are unaffected.
      if(destination === (filePath + ".bak")) {

        const err = new Error("EACCES: permission denied") as NodeJS.ErrnoException;

        err.code = "EACCES";

        throw err;
      }

      return realCopyFile(source, destination);
    };

    const store = makeMemoryStore<{ value: number }>(backend, filePath, {

      defaultValue: () => ({ value: 0 })
    });

    await assert.doesNotReject(() => store.mutate((data) => { data.value = 2; }), "mutate must complete when backup fails for a non-ENOENT reason");

    // The new content landed via the framework's stringifySorted-and-write pipeline. We assert that it is well-formed JSON whose value matches what we set,
    // rather than byte-comparing against an exact serialization shape (the framework's indent/spacing is not under test here).
    const written = backend.files.get(filePath);

    assert.ok(written, "main file has new content after the mutate");

    const parsed = JSON.parse(written) as { value: number };

    assert.equal(parsed.value, 2, "the new content reflects the user's mutation");

    // The warn line surfaces the underlying EACCES so operators see why the .bak rotation failed. ENOENT failures are silently swallowed; non-ENOENT must log.
    const warnings = captured.filter((line) => (line.level === "warn") && line.message.includes("Failed to back up"));

    assert.ok(warnings.length >= 1, "the non-ENOENT backup failure is logged at warn level");
  });
});
