/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * integration.helpers.test.ts: Tests for the integration test harness itself. Every integration suite depends on its disposal contract holding correctly,
 * so a regression here cascades into every dependent suite. The tests below assert the language-level guarantees we
 * rely on (Symbol.asyncDispose runs exactly once at scope exit, propagates body errors, surfaces cleanup errors) plus the harness-level guarantees we add on
 * top (LIFO cleanup ordering, AggregateError on multiple cleanup failures, temp dir removed at disposal, production resolvers point at the temp dir, the
 * HDHomeRun emulator bound on loopback and OS-assigned ports and stopped after every other cleanup).
 *
 * These tests live under test/ because they exercise the integration tier and need the same runtime as integration tests (the npm run test:integration
 * harness runs with a 120s timeout). They run in the same integration batch as the suites they support.
 */

import { access, readFile, writeFile } from "node:fs/promises";
import { bootStubServer, createIntegrationContext, patchJson, pathInDataDir, postJson, readPersistedJson, stubDvrHostFetch,
  writePersistedJson } from "./integration.helpers.ts";
import { describe, test } from "node:test";
import { getChannelLogo, getChannelStationId, setChannelLogo } from "../../src/config/channels/logos.ts";
import { CONFIG } from "../../src/config/settings/configuration.ts";
import { HDHR_DISCOVERY_PORT } from "../../src/hdhr/udp.ts";
import type { LogEntry } from "../../src/utils/logging/logEmitter.shared.ts";
import assert from "node:assert/strict";
import { getDataDir } from "../../src/config/paths.ts";
import { getDvrHost } from "../../src/streaming/dvr/showInfo.ts";
import { startHdhrServer } from "../../src/hdhr/emulation.ts";
import { subscribeToLogs } from "../../src/utils/logging/logEmitter.ts";

describe("createIntegrationContext - lifecycle", () => {

  test("provides a temp dataDir that exists during the binding scope", async () => {

    let captured = "";

    {

      await using ctx = await createIntegrationContext();

      captured = ctx.dataDir;
      await assert.doesNotReject(() => access(ctx.dataDir), "dataDir should exist during the binding scope");
    }

    // After scope exit, the temp dir must be gone. The disposer ran rm -rf as part of the scope-exit sequence.
    await assert.rejects(() => access(captured), /ENOENT/, "dataDir should be removed after the binding scope exits");
  });

  test("removes the temp dir even when the body throws (language-guaranteed disposer call)", async () => {

    let captured = "";

    /* The body throws after capturing the dataDir path. The language MUST still call [Symbol.asyncDispose] before the throw propagates - that is the entire
     * point of `await using`. After the catch, the temp dir must be removed.
     */
    await assert.rejects(async () => {

      await using ctx = await createIntegrationContext();

      captured = ctx.dataDir;
      throw new Error("body failed");
    }, /body failed/);

    assert.notEqual(captured, "", "the body should have captured a dataDir before throwing");
    await assert.rejects(() => access(captured), /ENOENT/, "dataDir should be removed even though the body threw");
  });

  test("points the production data-dir resolver at the temp dir", async () => {

    /* createIntegrationContext calls initializeDataDir with the temp path. Production code that resolves the data dir (every config module does, lazily, via
     * the path resolver) must see the temp path - otherwise mutateChannels and friends would write to the user's real ~/.prismcast.
     */
    await using ctx = await createIntegrationContext();

    assert.equal(getDataDir(), ctx.dataDir, "production resolver should return the temp dataDir");
  });

  test("points the process's HDHomeRun controller at loopback and OS-assigned ports, and stops it after every other cleanup", async () => {

    /* Under the defaults the emulation is enabled on the machine's own HDHomeRun ports, and a save under test reconciles the process's controller. The context
     * hands the controller a loopback surface on OS-assigned ports, so a reconcile inside the scope binds there, and stops it as its first-registered cleanup,
     * so the emulator still answers while a cleanup the test registers runs and answers nothing once the scope has exited.
     */
    const messages: string[] = [];
    let url = "";
    let statusDuringCleanup = 0;

    assert.equal(CONFIG.hdhr.enabled, true, "precondition: the emulation is enabled, as the defaults have it");

    {

      await using ctx = await createIntegrationContext();
      const unsubscribe = subscribeToLogs((entry: LogEntry) => { messages.push(entry.message); });

      try {

        await startHdhrServer();
      } finally {

        unsubscribe();
      }

      const httpLine = messages.find((message) => message.startsWith("HDHomeRun emulation is now listening on ")) ?? "";
      const udpLine = messages.find((message) => message.startsWith("HDHomeRun LAN discovery is now responding on UDP ")) ?? "";
      const httpPort = Number(/^HDHomeRun emulation is now listening on 127\.0\.0\.1:(\d+) /.exec(httpLine)?.[1]);
      const udpPort = Number(/^HDHomeRun LAN discovery is now responding on UDP 127\.0\.0\.1:(\d+)\.$/.exec(udpLine)?.[1]);

      assert.ok((httpPort > 0) && (httpPort !== CONFIG.hdhr.port), "the HTTP server binds the loopback address at a port the OS assigned: " + httpLine);
      assert.ok((udpPort > 0) && (udpPort !== HDHR_DISCOVERY_PORT), "the discovery responder binds the loopback address at a port the OS assigned: " + udpLine);

      url = "http://127.0.0.1:" + String(httpPort) + "/discover.json";
      ctx.registerCleanup(async () => { statusDuringCleanup = (await fetch(url)).status; });
    }

    assert.equal(statusDuringCleanup, 200, "the emulator answers while a cleanup the test registered runs");
    await assert.rejects(fetch(url), "the emulator answers nothing once the scope has exited");
  });
});

describe("createIntegrationContext - cleanup ordering", () => {

  test("registered cleanups run in LIFO order at disposal", async () => {

    /* LIFO is the contract: a cleanup registered later (e.g., a server built on top of a temp dir) tears down before its dependencies. We push values into an
     * order array from each cleanup; the resulting order must be the reverse of the registration order.
     */
    const order: number[] = [];

    {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => { order.push(1); });
      ctx.registerCleanup(() => { order.push(2); });
      ctx.registerCleanup(() => { order.push(3); });
    }

    assert.deepEqual(order, [ 3, 2, 1 ], "cleanups should drain in LIFO order");
  });

  test("registered cleanups run when the body throws (drain regardless of body outcome)", async () => {

    /* The disposer runs whether the body resolved or threw - that is the language guarantee. Cleanups inside the disposer run unconditionally; a body throw
     * does not skip them.
     */
    let cleanupRan = false;

    await assert.rejects(async () => {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => { cleanupRan = true; });
      throw new Error("body failed");
    }, /body failed/);

    assert.equal(cleanupRan, true, "cleanup should run even though body threw");
  });

  test("a cleanup that throws does not prevent subsequent cleanups from running", async () => {

    /* The disposer accumulates cleanup errors rather than aborting the drain on the first one. A bad cleanup must not strand the rest - resource leaks are
     * exactly what the harness exists to prevent.
     */
    const ran: string[] = [];

    /* The first cleanup throws; the next two should still run. The cleanup-failure surfaces from the disposer (we assert on it via the rejects below) but the
     * other two cleanups still produce their side effects.
     */
    await assert.rejects(async () => {

      await using ctx = await createIntegrationContext();

      // Registered first -> runs LAST during LIFO drain.
      ctx.registerCleanup(() => { ran.push("first-registered"); });
      ctx.registerCleanup(() => { ran.push("middle"); });
      // Registered last -> runs FIRST during LIFO drain. This one throws.
      ctx.registerCleanup(() => { ran.push("last-registered-throws"); throw new Error("boom"); });
    }, /boom/);

    assert.deepEqual(ran, [ "last-registered-throws", "middle", "first-registered" ], "all cleanups should have run despite the first throwing");
  });

  test("async cleanups are awaited (subsequent cleanups do not run until the prior one resolves)", async () => {

    /* The drain awaits each cleanup before moving on. A cleanup whose async work resolves out-of-order in real time would otherwise let later cleanups race
     * past it. We use a microtask delay to force each cleanup to be sequenced; the order array proves they ran in LIFO not in interleaved/parallel order.
     */
    const order: string[] = [];

    {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(async () => { await Promise.resolve(); order.push("a"); });
      ctx.registerCleanup(async () => { await Promise.resolve(); order.push("b"); });
      ctx.registerCleanup(async () => { await Promise.resolve(); order.push("c"); });
    }

    assert.deepEqual(order, [ "c", "b", "a" ], "async cleanups should drain in LIFO order with each awaited before the next");
  });
});

describe("createIntegrationContext - error surfacing", () => {

  test("a single cleanup failure surfaces directly (not wrapped in AggregateError)", async () => {

    /* A test-author looking at output should see the actual cause when only one thing failed. Wrapping a sole error in AggregateError would be noise. We
     * accumulate errors internally and unwrap when the count is exactly one.
     */
    await assert.rejects(async () => {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => { throw new Error("only one cleanup failed"); });
    }, /only one cleanup failed/);
  });

  test("multiple cleanup failures surface as AggregateError with every reason captured", async () => {

    /* When more than one cleanup fails, no failure should be silently dropped. AggregateError carries every reason in its .errors array.
     */
    let captured: unknown;

    try {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => { throw new Error("first"); });
      ctx.registerCleanup(() => { throw new Error("second"); });
      ctx.registerCleanup(() => { throw new Error("third"); });
    } catch(err) {

      captured = err;
    }

    assert.ok(captured instanceof AggregateError, "multiple cleanup failures should surface as AggregateError");
    assert.equal(captured.errors.length, 3, "every cleanup failure should be captured");

    // The reasons should be present in the .errors array. Order reflects the LIFO drain (third registered -> drained first -> captured first).
    const messages = (captured.errors as Error[]).map((e) => e.message);

    assert.deepEqual(messages, [ "third", "second", "first" ], "cleanup errors should appear in LIFO drain order");
  });

  test("body failure + cleanup failure both surface (language wraps in SuppressedError)", async () => {

    /* The language disposal protocol wraps body+disposer dual failures in SuppressedError. Per the ECMAScript spec, the disposer's error is the "new" error
     * that suppresses the body's "previously-pending" error - so .error holds the cleanup failure and .suppressed holds the body failure. The test asserts the
     * spec-correct mapping so a future refactor does not silently invert it.
     */
    let captured: unknown;

    try {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => { throw new Error("cleanup failed"); });
      throw new Error("body failed");
    } catch(err) {

      captured = err;
    }

    // SuppressedError is the ES2024-native wrapper.
    assert.ok(captured instanceof SuppressedError, "body+cleanup dual failure should produce SuppressedError");
    assert.match((captured.error as Error).message, /cleanup failed/, "the suppressing (cleanup) error should be on .error per the ES2024 spec");
    assert.match((captured.suppressed as Error).message, /body failed/, "the suppressed (body) error should be on .suppressed per the ES2024 spec");
  });

  test("a non-Error thrown from cleanup is wrapped in Error before propagation (only-throw-error contract)", async () => {

    /* A cleanup that throws a string (legal in JS but unusual) should not propagate as a raw string - the test runner expects Error instances and
     * only-throw-error enforces that contract. The disposer wraps non-Error values in Error preserving the stringified value as the message.
     */
    await assert.rejects(async () => {

      await using ctx = await createIntegrationContext();

      ctx.registerCleanup(() => {

        // eslint-disable-next-line @typescript-eslint/only-throw-error -- intentional: testing the harness's wrap behavior for non-Error throws.
        throw "raw string thrown from cleanup";
      });
    }, /raw string thrown from cleanup/, "non-Error throw should be wrapped while preserving the value");
  });
});

describe("readPersistedJson / writePersistedJson", () => {

  test("write then read round-trips the value", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "round-trip.json", { hello: "world", n: 42 });

    const data = await readPersistedJson(ctx, "round-trip.json");

    assert.deepEqual(data, { hello: "world", n: 42 });
  });

  test("read returns Promise<unknown> - caller must narrow at the assertion site", async () => {

    /* The signature returns unknown deliberately. Callers cannot pretend the on-disk shape matches a TypeScript type they declared at the call site - that
     * would be a lie because production code controls what gets written. This test verifies the contract by performing a runtime narrow rather than an unsafe
     * cast: assert object-ness, assert key presence via `in`, then assert the value's type. No `as { value: number }` cast - we narrow at runtime.
     */
    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "narrow-me.json", { value: 7 });

    const data = await readPersistedJson(ctx, "narrow-me.json");

    assert.ok((typeof data === "object") && (data !== null), "the helper returns whatever JSON.parse produced; we expect an object here");
    assert.ok("value" in data, "the persisted shape carried a 'value' key");

    // After the `in` narrow, TypeScript widens data["value"] to unknown (record-of-unknown semantics). Narrow again to number before equality compares.
    const value = (data as Record<string, unknown>)["value"];

    assert.equal(typeof value, "number", "value should be a number");
    assert.equal(value, 7);
  });

  test("write creates parent directories when the filename includes a subdirectory", async () => {

    await using ctx = await createIntegrationContext();

    await writePersistedJson(ctx, "nested/under/here.json", { ok: true });

    const data = await readPersistedJson(ctx, "nested/under/here.json");

    assert.deepEqual(data, { ok: true });
  });

  test("read of a missing file rejects with ENOENT", async () => {

    await using ctx = await createIntegrationContext();

    await assert.rejects(() => readPersistedJson(ctx, "definitely-not-here.json"), /ENOENT/);
  });

  test("read of a file with invalid JSON rejects with a parse error", async () => {

    await using ctx = await createIntegrationContext();

    await writeFile(pathInDataDir(ctx, "broken.json"), "{ this is not valid json", "utf8");

    await assert.rejects(() => readPersistedJson(ctx, "broken.json"), /JSON/i, "JSON.parse failure should propagate");
  });
});

describe("postJson", () => {

  test("answers the status beside the parsed body of a JSON response", async () => {

    await using ctx = await createIntegrationContext();
    const stub = await bootStubServer(ctx, (app) => {

      app.post("/json", (_req, res) => { res.status(201).json({ ok: true }); });
    });

    assert.deepEqual(await postJson(stub, "/json", { value: 1 }), { body: { ok: true }, status: 201 });
  });

  test("a response that is not JSON fails with a sentence naming the method, the route, the status and the opening of the body", async () => {

    await using ctx = await createIntegrationContext();
    const stub = await bootStubServer(ctx, (app) => {

      app.post("/html", (_req, res) => { res.status(500).type("html").send("<!DOCTYPE html><p>Internal failure</p>"); });
    });

    await assert.rejects(postJson(stub, "/html", {}),
      { message: "POST /html answered status 500 with a body that is not JSON, opening \"<!DOCTYPE html><p>Internal failure</p>\"." });
  });
});

describe("patchJson", () => {

  test("answers the status beside the parsed body of a JSON response", async () => {

    await using ctx = await createIntegrationContext();
    const stub = await bootStubServer(ctx, (app) => {

      app.patch("/json", (_req, res) => { res.status(202).json({ ok: true }); });
    });

    assert.deepEqual(await patchJson(stub, "/json", { value: 1 }), { body: { ok: true }, status: 202 });
  });

  test("a response that is not JSON fails with a sentence naming the method, the route, the status and the opening of the body", async () => {

    await using ctx = await createIntegrationContext();
    const stub = await bootStubServer(ctx, (app) => {

      app.patch("/html", (_req, res) => { res.status(500).type("html").send("<!DOCTYPE html><p>Internal failure</p>"); });
    });

    await assert.rejects(patchJson(stub, "/html", {}),
      { message: "PATCH /html answered status 500 with a body that is not JSON, opening \"<!DOCTYPE html><p>Internal failure</p>\"." });
  });
});

describe("stubDvrHostFetch", () => {

  /* A row holds the disposal's cache clear by a logo it seeds under the stub: the logo is filed under the station ID the catalog declares for a predefined
   * channel, and getChannelLogo, the public reader of the cache stopShowInfoPolling() clears, reads it back by the channel's key.
   */
  const logoChannel = "abcnews";
  const logoUrl = "https://example.test/abcnews-logo.png";

  // Seeds the logo and reads it back, so a reading after the disposal starts from a cache that held it.
  const seedLogo = (): void => {

    const stationId = getChannelStationId(logoChannel);

    assert.ok(stationId, "the catalog declares a station ID for " + logoChannel);
    setChannelLogo(stationId, logoUrl);
    assert.equal(getChannelLogo(logoChannel), logoUrl, "the seeded logo reads back while the stub is installed");
  };

  test("answers its host at once with an empty list, passes every other request through, and its disposal puts back the fetch it was installed over", async () => {

    await using ctx = await createIntegrationContext();
    const stub = await bootStubServer(ctx, (app) => {

      app.get("/devices", (_req, res) => { res.json([{ DeviceID: "passed-through" }]); });
    });
    const installedOver = globalThis.fetch;

    {

      await using dvrStub = stubDvrHostFetch("dvr.invalid");

      const answered = await fetch("http://dvr.invalid:8089/devices");

      assert.equal(answered.status, 200);
      assert.deepEqual(await answered.json(), [], "a request to the stubbed host is answered with an empty list");
      assert.deepEqual(await (await fetch(new Request("http://dvr.invalid:8089/tms/stations/AMC"))).json(), [], "a Request naming the host is answered the same way");
      assert.deepEqual(await (await fetch(stub.urlFor("/devices"))).json(), [{ DeviceID: "passed-through" }], "a request to any other host reaches its server");
    }

    assert.equal(globalThis.fetch, installedOver, "disposing the stub puts back the fetch it was installed over");
  });

  test("its disposal clears the DVR host a row set while it was installed", async () => {

    await using ctx = await createIntegrationContext();

    {

      await using dvrStub = stubDvrHostFetch("dvr.invalid");

      // The row hands the running configuration its host directly rather than through setDvrHost, so no logo population starts that would have to settle
      // before the stub goes. The disposal's clear then writes the empty host to the row's data directory and commits it.
      CONFIG.channelsDvr.host = "dvr.invalid";
      assert.equal(getDvrHost(), "dvr.invalid", "the row's host is the DVR host while the stub is installed");
    }

    assert.equal(getDvrHost(), null, "disposing the stub clears the DVR host");
  });

  test("its disposal clears a channel logo seeded while it was installed", async () => {

    await using ctx = await createIntegrationContext();

    {

      await using dvrStub = stubDvrHostFetch("dvr.invalid");

      seedLogo();
    }

    assert.equal(getChannelLogo(logoChannel), undefined, "disposing the stub clears the show-info caches, the channel logos among them");
  });

  test("its disposal clears the show-info caches and puts back the fetch it was installed over even when clearing the host rejects", async () => {

    /* Clearing the host is a process write, which rejects only when its commit throws: a write the store refuses still commits to the running configuration and
     * resolves, and a handler that throws is a refusal the commit logs. So the row hands the running configuration a frozen channelsDvr category holding a host.
     * The disposal's clear writes the empty host to the file and dispatches it, and its commit then throws assigning the host on the frozen category. Once the
     * disposal has run, the row puts back the running category, which holds no host.
     */
    await using ctx = await createIntegrationContext();
    const installedOver = globalThis.fetch;
    const running = CONFIG.channelsDvr;

    CONFIG.channelsDvr = Object.freeze({ ...running, host: "dvr.invalid" });

    try {

      await assert.rejects(async () => {

        await using dvrStub = stubDvrHostFetch("dvr.invalid");

        seedLogo();
      }, /Cannot assign to read only property 'host'/, "clearing the host rejects when its commit throws");
    } finally {

      CONFIG.channelsDvr = running;
    }

    assert.equal(getChannelLogo(logoChannel), undefined, "the disposal clears the show-info caches though clearing the host rejected");
    assert.equal(globalThis.fetch, installedOver, "the disposal puts back the fetch it was installed over though clearing the host rejected");
  });
});

describe("pathInDataDir", () => {

  test("composes path segments under the context's dataDir", async () => {

    await using ctx = await createIntegrationContext();

    const composed = pathInDataDir(ctx, "sub", "dir", "file.json");

    assert.ok(composed.startsWith(ctx.dataDir + "/"), "composed path should start with the dataDir");
    assert.ok(composed.endsWith("/sub/dir/file.json"), "composed path should preserve the supplied segments");
  });

  test("returns the dataDir itself when no segments are supplied", async () => {

    await using ctx = await createIntegrationContext();

    assert.equal(pathInDataDir(ctx), ctx.dataDir);
  });
});

describe("isolation across contexts", () => {

  test("two sequential contexts get distinct dataDirs", async () => {

    let firstDir = "";
    let secondDir = "";

    {

      await using a = await createIntegrationContext();

      firstDir = a.dataDir;
    }

    {

      await using b = await createIntegrationContext();

      secondDir = b.dataDir;
    }

    assert.notEqual(firstDir, secondDir, "consecutive contexts should not share a dataDir");

    // Both should have been removed at their respective scope exits.
    await assert.rejects(() => access(firstDir), /ENOENT/);
    await assert.rejects(() => access(secondDir), /ENOENT/);
  });

  test("file written in one context is not visible to a subsequent context", async () => {

    let firstDir = "";

    {

      await using a = await createIntegrationContext();

      firstDir = a.dataDir;
      await writePersistedJson(a, "leak-test.json", { fromFirst: true });
    }

    // After the first context is disposed, its dataDir is gone. A second context gets a fresh dataDir with no leftover files.
    await using b = await createIntegrationContext();

    assert.notEqual(b.dataDir, firstDir, "second context should not reuse the first's dataDir");
    await assert.rejects(() => readFile(pathInDataDir(b, "leak-test.json"), "utf8"), /ENOENT/, "no file leaked across contexts");
  });
});
