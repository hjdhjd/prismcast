/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * managedPages.test.ts: Unit tests for browser/window/managedPages.ts. The stale-page sweep, cleanupStalePages, runs here through the installed adapter's
 * published browser double, whose pages it reads and closes. The unit tests here cover:
 *
 *   - registerManagedPage / unregisterManagedPage (the WeakMap-backed page-registration tracker)
 *   - installStreamPageLogging (the listeners that log what a stream's page hits, driven by emitting on the page double from outside any stream's context)
 *   - startStalePageCleanup / stopStalePageCleanup (the sweep's one interval, armed on the injected clock and drained by its stop)
 *   - applyStalePageCleanupChanges (a saved cleanup interval re-arming the running sweep on the clock its start received, and arming nothing while it is stopped)
 *   - the stale-page sweep's grace across a step of the time of day, on an installed adapter
 */

import { HOUR_WALL_STEPS, fakePage, makeAdapterWorld } from "../chrome/browserAdapter.helpers.ts";
import { LOG, getStreamContext, runWithStreamContext } from "../../utils/index.ts";
import { after, afterEach, before, describe, test } from "node:test";
import { applyStalePageCleanupChanges, installStreamPageLogging, registerManagedPage, startStalePageCleanup, stopStalePageCleanup,
  unregisterManagedPage } from "./managedPages.ts";
import { firstOf, makeCaptureBrowserDouble, makeFakePage } from "../../testing.helpers.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Config } from "../../types/index.ts";
import type { ConfigChange } from "../../config/settings/reactivity.ts";
import type { FakePage } from "../../testing.helpers.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { applyConfigChanges } from "../../config/settings/reactivity.ts";
import assert from "node:assert/strict";
import { format } from "node:util";
import { getStreamCount } from "../../streaming/registry.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { initializeDataDir } from "../../config/paths.ts";
import { installBrowserAdapter } from "../chrome/browserAccess.ts";
import os from "node:os";
import path from "node:path";
import { systemClock } from "homebridge-plugin-utils";

/* The data directory must be initialized before buildLaunchOptions() can resolve the Chrome user-data-dir path (it derives from the data dir via getChromeDataDir).
 * We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique per test
 * file via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

describe("registerManagedPage / unregisterManagedPage", () => {

  test("registering a page does not throw and a repeat registration of the same page reference changes nothing", () => {

    // The registry uses a WeakMap with monotonically increasing IDs. Registering the same page twice produces two IDs, which is a quirk worth locking - the
    // newer ID wins and the older ID is orphaned in the managedPageIds set. Since unregisterManagedPage uses the WeakMap lookup to find the current ID, it
    // always cleans up the most recent registration. Mainly we lock that registration is non-throwing.
    const page = fakePage();

    assert.doesNotThrow(() => {

      registerManagedPage(page);
    });

    assert.doesNotThrow(() => {

      registerManagedPage(page);
    }, "second register on the same page is non-throwing");

    unregisterManagedPage(page);
  });

  test("unregistering a never-registered page is a clean no-op", () => {

    // Boundary: the unregister path does a WeakMap.get which returns undefined for unknown pages, then does nothing. Locks the contract that callers can blanket
    // unregister without precondition checks.
    assert.doesNotThrow(() => {

      unregisterManagedPage(fakePage());
    }, "unregister of unknown page must be a no-op");
  });

  test("unregistering after registering does not throw (the round-trip path)", () => {

    const page = fakePage();

    registerManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    });
  });

  test("a second unregister on the same page is a no-op (repeat-safe cleanup)", () => {

    // After the first unregister removes the entry, the second call's WeakMap.get returns undefined and the early-exit guard fires. Locks the contract.
    const page = fakePage();

    registerManagedPage(page);
    unregisterManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "second unregister on already-unregistered page is a no-op");
  });

  test("registering with the in-flight option round-trips through unregister", () => {

    // An operation that owns a page for its duration - a stream setup, a discovery walk - registers it with the in-flight option so stale page cleanup leaves it
    // alone for that window. The option adds membership in the in-flight collection; what we lock here is that the flagged registration and its unregister are
    // non-throwing, since the collections are private and the behavioral assertions for the exemption live in pageStaleness.test.ts.
    const page = fakePage();

    assert.doesNotThrow(() => {

      registerManagedPage(page, { inFlight: true });
    }, "flagged registration is non-throwing");

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "unregistering a flagged page is non-throwing");
  });

  test("a second unregister on an in-flight-registered page is a no-op", () => {

    // Boundary: the flagged path must clean up on the first unregister exactly like the unflagged one, so the second call finds nothing and exits early.
    const page = fakePage();

    registerManagedPage(page, { inFlight: true });
    unregisterManagedPage(page);

    assert.doesNotThrow(() => {

      unregisterManagedPage(page);
    }, "second unregister on an already-unregistered flagged page is a no-op");
  });
});

describe("installStreamPageLogging", () => {

  /* Each row emits on the page double from the test's own body, outside any stream's context, the way Puppeteer delivers a page's events from its session's
   * callbacks. The mocked logger reads the stream context at the moment a warning is written, so a handler not bound to the context of its install would log
   * under no stream at all and read as such here.
   */
  const install = async (streamId: string): Promise<FakePage> => {

    const fake = makeFakePage();

    registerManagedPage(fake.page);

    await runWithStreamContext({ streamId }, async (): Promise<void> => {

      installStreamPageLogging(fake.page);
    });

    return fake;
  };

  test("warns for a renderer crash on the stream's page, under that stream's context", async (t) => {

    const warnings: [ string, string | undefined ][] = [];

    t.mock.method(LOG, "warn", (message: string): void => { warnings.push([ message, getStreamContext()?.streamId ]); });

    const fake = await install("crash-current");

    fake.emit("error", new Error("Page crashed!"));

    assert.deepEqual(warnings, [[ "The stream's page crashed its renderer.", "crash-current" ]], "one warning, written under the stream the page belongs to");

    unregisterManagedPage(fake.page);
  });

  test("logs nothing for a crash on a page its stream retired", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("crash-retired");

    // Every retirement of a stream's page, a replacement's swap among them, releases the page from management before it closes it.
    unregisterManagedPage(fake.page);
    fake.emit("error", new Error("Page crashed!"));

    assert.equal(warn.mock.callCount(), 0, "a retired page says nothing");
  });

  /**
   * Builds a dialog double that answers the type and message given and counts every answer it is given, so a row reads that the listener answered nothing.
   * @param type - The dialog's type.
   * @param message - The site's message.
   * @returns The double, beside a count of the accept and dismiss calls it received.
   */
  const makeDialog = (type: string, message: string): { answers: () => number; dialog: unknown } => {

    let answers = 0;

    const answer = async (): Promise<void> => { answers++; };

    return { answers: (): number => answers, dialog: { accept: answer, dismiss: answer, message: (): string => message, type: (): string => type } };
  };

  test("warns for a dialog the stream's page opens, quoting its message without the trailing punctuation, and answers nothing", async (t) => {

    const warnings: [ string, string | undefined ][] = [];

    t.mock.method(LOG, "warn", (message: string, ...args: unknown[]): void => { warnings.push([ format(message, ...args), getStreamContext()?.streamId ]); });

    const fake = await install("dialog-current");
    const { answers, dialog } = makeDialog("alert", "Are you still watching?");

    fake.emit("dialog", dialog);

    assert.deepEqual(warnings, [[ "The stream's page opened an alert dialog, which is left unanswered. It says \"Are you still watching\".", "dialog-current" ]],
      "one warning, written under the stream the page belongs to");
    assert.equal(answers(), 0, "the dialog is neither accepted nor dismissed");

    unregisterManagedPage(fake.page);
  });

  test("gives each dialog type its article and leaves out a message that is empty", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-types");

    fake.emit("dialog", makeDialog("beforeunload", "").dialog);
    fake.emit("dialog", makeDialog("confirm", "Leave this page.").dialog);

    assert.deepEqual(warn.mock.calls.map((call) => format(...(call.arguments as [ string, ...unknown[] ]))), [
      "The stream's page opened a beforeunload dialog, which is left unanswered.",
      "The stream's page opened a confirm dialog, which is left unanswered. It says \"Leave this page\"."
    ]);

    unregisterManagedPage(fake.page);
  });

  test("quotes a message that spans lines on the warning's one line, its line breaks collapsed to single spaces", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-lines");

    // A blank line, a Windows line ending and the indent after a break each collapse into the one space between the message's lines.
    fake.emit("dialog", makeDialog("confirm", "Are you still watching?\n\nPress OK to keep playing.\r\n  The stream pauses otherwise!\n").dialog);

    assert.deepEqual(warn.mock.calls.map((call) => format(...(call.arguments as [ string, ...unknown[] ]))), [
      "The stream's page opened a confirm dialog, which is left unanswered. It says \"Are you still watching? Press OK to keep playing. The stream pauses " +
        "otherwise\"."
    ], "one warning on one line, the message's trailing punctuation stripped after its last line break");

    unregisterManagedPage(fake.page);
  });

  test("logs nothing for a dialog on a page its stream retired", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const fake = await install("dialog-retired");
    const { answers, dialog } = makeDialog("prompt", "Enter your zip code.");

    unregisterManagedPage(fake.page);
    fake.emit("dialog", dialog);

    assert.equal(warn.mock.callCount(), 0, "a retired page says nothing");
    assert.equal(answers(), 0, "and answers nothing");
  });
});

describe("the stale-page sweep arms on the injected clock", () => {

  /* The sweep's owner holds a module-level registry binding, so a row that ended without stopping it would leave the next start a no-op. Stopping it here is a
   * no-op when nothing is running and keeps each row independent of the one before it.
   */
  afterEach(() => {

    stopStalePageCleanup();
  });

  test("the stale-page sweep arms one interval, ignores a second start, and is drained by its stop", () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.equal(clock.pending, 1, "the sweep's interval is armed on the injected clock");
    assert.deepEqual(clock.requested, [CONFIG.recovery.stalePageCleanupInterval], "the interval is the configured sweep cadence");

    // A second start while one is running changes nothing: without the running guard it would arm a second interval and orphan the first registry.
    startStalePageCleanup(clock);

    assert.equal(clock.pending, 1, "a second start armed nothing further");
    assert.equal(clock.requested.length, 1, "and asked the clock for nothing further");

    stopStalePageCleanup();

    // The drain is the proof the registry was disposed rather than merely forgotten: a skipped disposal would leave the interval on the clock's pending set.
    assert.equal(clock.pending, 0, "the stop drained the interval off the clock");
  });
});

describe("applyStalePageCleanupChanges", () => {

  /* The handler re-arms the running sweep on the clock its start received, so a row starts the sweep on a test clock and reads what the handler asked of it.
   * CONFIG holds the running interval and the candidate the saved one, so a handler that read CONFIG would re-arm at the interval it replaces.
   */
  const RUNNING_INTERVAL = CONFIG.recovery.stalePageCleanupInterval;
  const SAVED_INTERVAL = RUNNING_INTERVAL * 2;
  const CHANGE: ConfigChange = { current: SAVED_INTERVAL, path: "recovery.stalePageCleanupInterval", previous: RUNNING_INTERVAL };

  // The candidate a save hands the handler: the running configuration with the saved interval applied, while CONFIG still holds the running one.
  const makeNext = (): Config => {

    const next = structuredClone(CONFIG);

    next.recovery.stalePageCleanupInterval = SAVED_INTERVAL;

    return next;
  };

  // The timers armed on the system clock, read from the process's active resources, so a sweep a handler armed outside the row's clock shows up here.
  const countSystemTimers = (): number => process.getActiveResourcesInfo().filter((resource) => resource === "Timeout").length;

  // The sweep's owner holds a module-level binding, so a row that ended with the sweep running would leave the next row's start a no-op.
  afterEach(() => {

    stopStalePageCleanup();
  });

  test("a saved interval re-arms the running sweep at the saved cadence on the clock its start received", async () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing");
    assert.deepEqual(clock.requested, [ RUNNING_INTERVAL, SAVED_INTERVAL ], "the start armed the running interval, and the save re-armed the saved one");
    assert.equal(clock.pending, 1, "the re-arm left one sweep interval pending rather than adding a second");
  });

  test("a saved interval arms nothing before the sweep starts or after it stops", async () => {

    const clock = new TestClock();
    const systemTimers = countSystemTimers();

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing before a start");
    assert.deepEqual(clock.requested, [], "a save before the start asked the row's clock for nothing");
    assert.equal(countSystemTimers(), systemTimers, "a save before the start armed no sweep on the system clock");

    startStalePageCleanup(clock);
    stopStalePageCleanup();

    assert.deepEqual(await applyStalePageCleanupChanges([CHANGE], makeNext()), [], "the handler refuses nothing after a stop");
    assert.deepEqual(clock.requested, [RUNNING_INTERVAL], "only the start asked the row's clock for an interval");
    assert.equal(clock.pending, 0, "the stopped sweep stays drained");
    assert.equal(countSystemTimers(), systemTimers, "a save after the stop armed no sweep on the system clock");

    // A stop returns the owner to its unstarted state, so a later start arms a fresh sweep rather than finding the stopped one still held.
    const restarted = new TestClock();

    startStalePageCleanup(restarted);

    assert.equal(restarted.pending, 1, "a start after the stop armed a fresh sweep");
  });

  test("a change dispatched through the reactivity registry reaches the handler registered for the interval's path", async () => {

    const clock = new TestClock();

    startStalePageCleanup(clock);

    assert.deepEqual(await applyConfigChanges({ held: [], live: [CHANGE], nextStream: [] }, makeNext()), { realized: [CHANGE], rejected: [] },
      "the dispatch realized the change");
    assert.deepEqual(clock.requested, [ RUNNING_INTERVAL, SAVED_INTERVAL ], "the handler registered for the path re-armed the sweep on the row's clock");
  });

  test("the re-armed sweep reads the clock its start received when it fires", async (t) => {

    const clock = new TestClock();

    startStalePageCleanup(clock);
    await applyStalePageCleanupChanges([CHANGE], makeNext());

    /* With no browser ready the sweep returns before it reads the instant it judges staleness against, and this row runs before the adapter is installed, so it
     * reads which clock the fired callback reads, that instant's one source, the clock's monotonic reading. The test clock runs a due callback synchronously
     * inside its advance and keeps its own time in a private field, so each spy counts the callback's reads alone.
     */
    const sweepReads = t.mock.method(clock, "monotonic");
    const systemReads = t.mock.method(systemClock, "monotonic");

    clock.advance(SAVED_INTERVAL - 1);

    assert.equal(sweepReads.mock.callCount(), 0, "nothing fired before the saved cadence elapsed");
    assert.equal(systemReads.mock.callCount(), 0, "and nothing read the system clock");

    clock.advance(1);

    assert.equal(sweepReads.mock.callCount(), 1, "the re-armed sweep read the clock its start received when it fired");
    assert.equal(systemReads.mock.callCount(), 0, "and never read the system clock");
  });
});

/* The slot has no uninstall, so this describe stays below every describe whose rows read the facades uninstalled: the adapter it installs before its rows stays
 * installed for the rest of the process. Each row here reads the facades through that one adapter.
 */
describe("the stale-page sweep over an installed adapter", () => {

  const installed = makeAdapterWorld([makeCaptureBrowserDouble()]);

  before(() => {

    installBrowserAdapter(installed.adapter);
  });

  /* The stale-page sweep reads the published browser's pages through the facades, so these rows publish the installed adapter's browser and open their pages through the
   * double's own page creation and page list, and the list the sweep reads is the double's own: its resting tab, which is unmanaged, and the pages these rows open. No
   * stream is registered while they run, and the managed page an earlier twin left in the list is closed on the same sweep as this row's own, inside the budget that
   * keeps a page open, so it moves nothing a row here reads. The grace is set to span several sweeps, since with the defaults, an interval longer than the grace, a page
   * closes on the sweep after the one that first sees it, and a forward step would move no close.
   */
  for(const step of HOUR_WALL_STEPS) {

    test("a stale page closes at its grace when the time of day steps " + step.direction + " an hour", async () => {

      const browser = await installed.adapter.acquire("page");
      const double = firstOf(installed.doubles);
      const clock = new TestClock();
      const interval = CONFIG.recovery.stalePageCleanupInterval;
      const originalGrace = CONFIG.recovery.stalePageGracePeriod;
      const managed = await browser.newPage();

      let closes = 0;

      // The managed page's close records its call; the unmanaged page beside it is never a candidate, so a page always survives.
      (managed as unknown as { close: () => Promise<void> }).close = async (): Promise<void> => { closes++; };
      await browser.newPage();
      registerManagedPage(managed);

      assert.equal(getStreamCount(), 0, "precondition: no stream owns a page the sweep reads");

      // Lets one sweep's interval pass on the row's clock, and settles the reads and the close the sweep starts.
      const sweep = async (): Promise<void> => {

        const reads = double.timeline.filter((entry) => entry === "browser.pages").length;

        clock.advance(interval);

        assert.equal(double.timeline.filter((entry) => entry === "browser.pages").length, reads + 1, "precondition: the sweep read the published browser's pages");

        await immediate();
      };

      CONFIG.recovery.stalePageGracePeriod = 3 * interval;

      try {

        startStalePageCleanup(clock);

        // The first sweep sees the page unowned and starts its staleness clock, and the time of day steps after it.
        await sweep();
        clock.stepWall(step.ms);

        await sweep();
        await sweep();

        assert.equal(closes, 0, "the last sweep short of the grace from the first sight leaves the page open");

        await sweep();

        assert.equal(closes, 1, "and the first sweep at the grace closes it");
      } finally {

        stopStalePageCleanup();
        CONFIG.recovery.stalePageGracePeriod = originalGrace;
        unregisterManagedPage(managed);
      }
    });
  }
});

/* Not exercised by any automated suite, because the path below requires Puppeteer/Chrome integration and the integration tier under test/ never launches Chrome:
 *
 * - cleanupStalePages against a real session (browser.pages() and page.close() on real pages). The sweep itself is exercised through the installed adapter's
 *   published browser double.
 */
