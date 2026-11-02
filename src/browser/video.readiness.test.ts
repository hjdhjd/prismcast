/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.readiness.test.ts: Unit tests for the video readiness wait's one deadline (waitForVideoReady in video.ts). The wait runs in phases, an element wait for
 * any video element and then a playable wait for one that reached readyState 3, and they share the one timeout the profile names: the playable wait takes what
 * the element wait left of it. Each phase holds what is left of the deadline as its window on the shared page wait, so a lapse is the page wait's give-up. The
 * rows assert the following. The playable wait's window is the remainder, read on the clock the wait is handed. A lapse in any phase warns once, naming the
 * phase and the whole timeout. A wait that fails for any reason but its give-up - a closed page, a destroyed context, an abort, the stream's end - rethrows with
 * no warning, because a tune whose page was closed under it is ending normally rather than failing to become ready. And a wait on a frame watches the frame's
 * own page.
 *
 * Every row runs on the general Page double, whose waits are answered as they are issued and which answers the page wait's read of the document's readiness
 * itself, over a TestClock the row advances inside a wait's answer, so the elapsed time each later wait reads is the row's own, and a wait the row leaves
 * unanswered gives up when the clock reaches its window.
 *
 * The video context's own waits ahead of it, findVideoContext's iframe wait and its search of the page's frames, hold their windows on the same shared wait: the
 * iframe wait the video timeout, whose give-up rejects the search, and the frame search the iframe delay, which the stream's end cuts short to the main-page
 * fallback.
 */
import { LOG, formatProseDuration, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import { PageWaitError, isPageWaitError } from "./pageWait.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { findVideoContext, injectVideoSelector, waitForVideoReady } from "./video.ts";
import { firstOf, makeFakePage, registeredScript, selectedVideoId, withDocument } from "../testing.helpers.ts";
import { CONFIG } from "../config/index.ts";
import type { Frame } from "puppeteer-core";
import type { PendingPageCall } from "../testing.helpers.ts";
import assert from "node:assert/strict";
import { makeProfile } from "../config/profiles.helpers.ts";

// The timeout every row's profile names, and the time a row spends in the element wait before it answers.
const VIDEO_TIMEOUT = 10000;
const ELEMENT_WAIT_MS = 3000;

// The warning's format string, the line every lapse writes.
const LAPSE_WARNING = "The video did not become playable within %s: %s.";

/**
 * Reads the options a wait was issued with, the second argument Puppeteer's waits take.
 * @param call - The pending wait.
 * @returns Its timeout and its signal.
 */
function issuedOptions(call: PendingPageCall<unknown> | undefined): { signal?: unknown; timeout?: unknown } | undefined {

  return call?.args[1] as { signal?: unknown; timeout?: unknown } | undefined;
}

describe("waitForVideoReady - one deadline across its waits", () => {

  test("holds the element wait for the whole timeout and the playable wait for what the element wait left of it", async (t) => {

    // The element wait answers ELEMENT_WAIT_MS in and the playable wait never does, so the playable wait gives up at what the element wait left of the deadline.
    t.mock.method(LOG, "warn", () => undefined);
    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve("readyState=1"); },
      onWaitForSelector: (call): void => {

        clock.advance(ELEMENT_WAIT_MS);
        call.resolve(null);
      }
    });
    let outcome: unknown = "pending";

    waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(VIDEO_TIMEOUT - ELEMENT_WAIT_MS - 1);
    await settle();

    assert.equal(outcome, "pending", "the playable wait holds for what the element wait left of the timeout");

    clock.advance(1);
    await settle();

    assert.ok(isPageWaitError(outcome), "and gives up there with the page wait's give-up");
    assert.equal(outcome.kind, "ceiling", "its ceiling's");
    assert.equal(outcome.elapsedMs, VIDEO_TIMEOUT - ELEMENT_WAIT_MS, "at the remainder of the one deadline");
    assert.deepEqual([ issuedOptions(fake.selectorWaits[0])?.timeout, issuedOptions(fake.functionWaits[0])?.timeout ], [ 0, 0 ],
      "each Puppeteer wait with its own timer off");
    assert.ok(issuedOptions(fake.functionWaits[0])?.signal instanceof AbortSignal, "the page wait ending it through its signal");
  });

  test("warns once that no video player appeared when the element wait lapses, naming the whole timeout", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (): void => { clock.advance(VIDEO_TIMEOUT); }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }),
      { constructor: PageWaitError, elapsedMs: VIDEO_TIMEOUT }, "the lapse rethrows the page wait's give-up at the whole timeout");

    assert.equal(fake.functionWaits.length, 0, "precondition: the playable wait was never issued");
    assert.equal(warn.mock.callCount(), 1, "the lapse warns once");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ LAPSE_WARNING, formatProseDuration(VIDEO_TIMEOUT), "no video player appeared on the page" ],
      "naming the element phase and the whole timeout");
  });

  test("warns once that the video player never buffered enough to play when the playable wait lapses, and writes the state line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call, index): void => { call.resolve((index === 0) ? "readyState=1" : "[0] readyState=1, paused=true"); },
      onWaitForFunction: (): void => { clock.advance(VIDEO_TIMEOUT); },
      onWaitForSelector: (call): void => { call.resolve(null); }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }), { constructor: PageWaitError },
      "the lapse rethrows the page wait's give-up");

    assert.equal(warn.mock.callCount(), 1, "the lapse warns once");
    assert.deepEqual(warn.mock.calls[0]?.arguments, [ LAPSE_WARNING, formatProseDuration(VIDEO_TIMEOUT), "the video player appeared but never buffered enough to play" ],
      "naming the playable phase and the whole timeout");

    const stateLines = debug.mock.calls.filter((call) => call.arguments[1] === "Video state at timeout: %s.");

    assert.equal(stateLines.length, 1, "the state at the lapse is written once");
    assert.equal(stateLines[0]?.arguments[2], "[0] readyState=1, paused=true", "carrying what the page reported");
  });

  test("hands its lapse to onLapse in place of the warning, with its error by reference, its timeout and its phrase, and writes the state line", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const lapses: unknown[] = [];
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (): void => { clock.advance(VIDEO_TIMEOUT); }
    });
    let thrown: unknown = null;

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock, onLapse: (handed): void => { lapses.push(handed); } }),
      (error: unknown) => {

        assert.ok(isPageWaitError(error), "the lapse rethrows the page wait's give-up");
        thrown = error;

        return true;
      });

    assert.equal(warn.mock.callCount(), 0, "no warning is written");
    assert.equal(lapses.length, 1, "the lapse is handed over once");
    assert.deepEqual(lapses[0], { error: thrown, phrase: "no video player appeared on the page", timeoutMs: VIDEO_TIMEOUT },
      "naming its timeout and the phase that lapsed");
    assert.equal((lapses[0] as { error: unknown }).error, thrown, "and carrying the rejection it throws by reference");
    assert.equal(debug.mock.calls.filter((call) => call.arguments[1] === "Video state at timeout: %s.").length, 1, "the state line stays in the wait");
  });
});

describe("waitForVideoReady - the state lines", () => {

  test("write each video's src attribute as written, whether a source child or a source object stands, and its currentSrc on its own", async (t) => {

    /* The wait's state reads run in the page, so the row takes the page functions the wait handed the page and runs them against a synthetic document: a
     * video playing from a source child with no src attribute, one whose src the page emptied, one sourced by its src, and one whose source children name no
     * address. A removed source keeps the address the video loaded as its currentSrc, so that address is written on its own rather than standing in for the src.
     */
    t.mock.method(LOG, "debug", () => undefined);
    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const reads: unknown[] = [];
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => { reads.push(call.args[0]); call.resolve(""); },
      onWaitForFunction: (): void => { clock.advance(VIDEO_TIMEOUT); },
      onWaitForSelector: (call): void => { call.resolve(null); }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }), { constructor: PageWaitError },
      "precondition: the playable wait lapses, so the state reads run");

    const [ afterScroll, atTimeout ] = reads as [ () => string, () => string ];
    const fixture = "<video id=\"a\"><source src=\"https://cdn.test/a.m3u8\"></video><video id=\"b\" src=\"\"></video>" +
      "<video id=\"c\" src=\"https://cdn.test/c.m3u8\"></video><video id=\"d\"><source><source src=\"\"></video>";

    withDocument(fixture, (window) => {

      Object.defineProperty(window.document.getElementById("a"), "currentSrc", { configurable: true, get: (): string => "https://cdn.test/a.m3u8" });

      // Each line's sources, from its src on, since the synthetic document lays nothing out and so has no video size to write.
      const sources = (line: string): string => line.slice(line.indexOf("src="));

      assert.equal(sources(afterScroll()), "src=absent, sourceChild=true, srcObject=false, currentSrc=\"https://cdn.test/a.m3u8\"",
        "the state after the scroll names the first video's sources apart");
      assert.deepEqual(atTimeout().split("; ").map(sources), [
        "src=absent, sourceChild=true, srcObject=false, currentSrc=\"https://cdn.test/a.m3u8\"",
        "src=\"\", sourceChild=false, srcObject=false, currentSrc=\"\"",
        "src=\"https://cdn.test/c.m3u8\", sourceChild=false, srcObject=false, currentSrc=\"https://cdn.test/c.m3u8\"",
        "src=absent, sourceChild=false, srcObject=false, currentSrc=\"\""
      ], "and the state at the timeout names every video's, a source child naming no address reading as none, as the selection reads it");
    });

    withDocument("<video id=\"d\"><source><source src=\"\"></video>", (window) => {

      assert.equal(window.document.querySelectorAll("video").length, 1, "precondition: the state after the scroll reads this video");
      assert.ok(afterScroll().endsWith("src=absent, sourceChild=false, srcObject=false, currentSrc=\"\""), "and reads its source children as the selection does");
    });
  });
});

describe("waitForVideoReady - a wait superseded while it reads the video's state", () => {

  test("rethrows with no warning", async (t) => {

    // The deadline lapses, and the caller's signal aborts while the wait reads the video's state for the warning's diagnosis, so the wait is abandoned as one
    // superseded before its state read is.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const controller = new AbortController();
    const clock = new TestClock();
    const fake = makeFakePage({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call): void => {

        controller.abort();
        call.resolve("no video elements in DOM");
      },
      onWaitForSelector: (): void => { clock.advance(VIDEO_TIMEOUT); }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock, signal: controller.signal }),
      { constructor: PageWaitError }, "the lapse rethrows the page wait's give-up");

    assert.equal(fake.evaluations.length, 1, "precondition: the wait read the video's state");
    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });
});

describe("waitForVideoReady - a wait that fails for any reason but its give-up", () => {

  test("rethrows a closed page's rejection in any phase with no warning", async (t) => {

    // A replacement's abandoned tune ends with its page closed under the wait, which rejects with the page's own error rather than the page wait's give-up, so the
    // wait is ending normally and says nothing about the video.
    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const closed = new Error("Protocol error (Runtime.callFunctionOn): Target closed.");
    const elementPhase = makeFakePage({

      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve("no video elements in DOM"); },
      onWaitForSelector: (call): void => { call.reject(closed); }
    });

    await assert.rejects(waitForVideoReady(elementPhase.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT })), (error: unknown) => error === closed,
      "a closed page in the element wait rethrows as it arrived");

    const destroyed = new Error("Execution context was destroyed, most likely because of a navigation.");
    const playablePhase = makeFakePage({

      documentReadyState: "complete",
      onEvaluate: (call): void => { call.resolve("readyState=1"); },
      onWaitForFunction: (call): void => { call.reject(destroyed); },
      onWaitForSelector: (call): void => { call.resolve(null); }
    });

    await assert.rejects(waitForVideoReady(playablePhase.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT })), (error: unknown) => error === destroyed,
      "a destroyed context in the playable wait rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 0, "and neither warns");
    assert.equal(elementPhase.evaluations.length, 0, "nor reads the state a lapse would report in the element wait");
    assert.equal(playablePhase.evaluations.length, 1, "or in the playable wait, past the scroll's own read");
  });

  test("rethrows an aborted wait with no warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const controller = new AbortController();
    const fake = makeFakePage({

      onWaitForSelector: (call): void => {

        controller.abort();
        call.reject(controller.signal.reason);
      }
    });

    await assert.rejects(waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { signal: controller.signal }),
      (error: unknown) => error === controller.signal.reason, "the abort rethrows as it arrived");

    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });

  test("ends at once when the caller's signal aborts while the wait holds, rethrowing its reason with no warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const controller = new AbortController();
    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let outcome: unknown = "pending";

    waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock, signal: controller.signal })
      .then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(1000);
    controller.abort(new Error("The caller superseded the wait."));
    await settle();

    assert.equal(outcome, controller.signal.reason, "the caller's abort ends the held wait at once, with its reason");
    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });

  test("ends at once when the tune's stream ends, rethrowing the stream's reason with no warning and no state read", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const stream = new AbortController();

    registerAbortController("video-readiness-stream", stream);
    t.after(() => { unregisterAbortController("video-readiness-stream"); });

    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let outcome: unknown = "pending";

    runWithStreamContext({ streamId: "video-readiness-stream" }, async () => waitForVideoReady(fake.page, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }))
      .then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(1000);
    stream.abort(new Error("The stream ended."));
    await settle();

    assert.equal((outcome as Error).message, "The stream ended.", "the stream's end ends the element wait at once, with the stream's reason");
    assert.equal(warn.mock.callCount(), 0, "with no warning");
    assert.equal(fake.evaluations.length, 0, "and no read of the video's state");
    assert.equal(fake.listeners.length, 0, "leaving nothing on the page");
  });

  test("watches a frame's own page, so the page's close ends a wait on the frame with no warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    const frameWaits: unknown[] = [];
    const frame = {

      page: (): unknown => fake.page,
      waitForSelector: async (...args: unknown[]): Promise<unknown> => {

        frameWaits.push(args[0]);

        return Promise.withResolvers<never>().promise;
      }
    } as unknown as Frame;
    let outcome: unknown = "pending";

    waitForVideoReady(frame, makeProfile({ videoTimeout: VIDEO_TIMEOUT }), { clock }).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();

    assert.deepEqual(frameWaits, ["video"], "precondition: the element wait runs on the frame");
    assert.ok(fake.listeners.length > 0, "while the page wait listens on the frame's page");

    fake.emit("close");
    await settle();

    assert.equal((outcome as Error).message, "Target closed while waiting for a video player on the page.", "the page's close ends the frame's wait at once");
    assert.equal(warn.mock.callCount(), 0, "with no warning");
  });
});

describe("waitForVideoReady - the playable wait on a profile that selects a ready video", () => {

  test("waits on the selection it hands its type: held without the selection or a ready video, ended by the video that readies, which stays chosen", async (t) => {

    /* The playable wait polls a predicate in the page, so the row takes the predicate and the type the wait handed the page and runs them against a synthetic
     * document: one the selection was never registered in, one whose videos none read ready, and one where a later video readies before an earlier one. Every
     * video carries a src, as a real player's does, and the row reads ids rather than elements, because an assertion that fails on a synthetic element never
     * settles its report.
     */
    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete", onEvaluate: (call): void => { call.resolve("readyState=1"); },
      onWaitForFunction: (call): void => { call.resolve(null); }, onWaitForSelector: (call): void => { call.resolve(null); } });

    await waitForVideoReady(fake.page, makeProfile({ selectReadyVideo: true, videoTimeout: VIDEO_TIMEOUT }), { clock });

    const [ predicate, , type ] = firstOf(fake.functionWaits, "playable wait").args as [ (type: unknown) => boolean, unknown, unknown ];
    const selection = await registeredScript(injectVideoSelector);

    assert.equal(type, "selectReadyVideo", "the wait hands the page its profile's selection type");

    withDocument("<video id=\"b\" src=\"https://cdn.test/b.m3u8\"></video><video id=\"a\" src=\"https://cdn.test/a.m3u8\"></video>", (window) => {

      const states = new Map<string, number>();

      for(const video of Array.from(window.document.querySelectorAll("video"))) {

        Object.defineProperty(video, "readyState", { configurable: true, get: (): number => states.get(video.id) ?? 0 });
      }

      states.set("a", 4);

      assert.equal(predicate(type), false, "a document without the selection holds the wait, a video reading ready beside it");

      selection();
      states.set("a", 0);

      assert.equal(predicate(type), false, "as does one whose videos none read ready");

      states.set("a", 3);

      assert.equal(predicate(type), true, "and the wait ends once a video reads ready");

      states.set("b", 4);

      assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "the video the wait ended on stays chosen once an earlier video readies");
    });
  });
});

describe("findVideoContext - the iframe wait and the frame search on the shared page wait", () => {

  test("holds the iframe wait for the video timeout on the clock it is handed, and its give-up rejects the search", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let outcome: unknown = "pending";

    findVideoContext(fake.page, makeProfile({ needsIframeHandling: true }), clock).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(CONFIG.streaming.videoTimeout - 1);
    await settle();

    assert.equal(outcome, "pending", "the iframe wait holds for the video timeout");
    assert.deepEqual(fake.selectorWaits.map((call) => [ call.args[0], (call.args[1] as { timeout?: number }).timeout ]), [[ "iframe", 0 ]],
      "an iframe wait with Puppeteer's own timer off");

    clock.advance(1);
    await settle();

    assert.ok(isPageWaitError(outcome), "and gives up there, rejecting the search with the page wait's give-up");
    assert.equal(outcome.elapsedMs, CONFIG.streaming.videoTimeout, "one video timeout in");
  });

  test("falls back to the main page at once when the stream ends during the frame search, ahead of the iframe delay", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const stream = new AbortController();

    registerAbortController("video-context-stream", stream);
    t.after(() => { unregisterAbortController("video-context-stream"); });

    // The page's only frame is its main frame, which the search skips, so every scan misses and only the iframe delay or the stream's end can end the search.
    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete", onWaitForSelector: (call): void => { call.resolve({}); } });

    Object.assign(fake.page, { frames: (): unknown[] => [fake.page.mainFrame()] });

    let outcome: unknown = "pending";

    runWithStreamContext({ streamId: "video-context-stream" }, async () => findVideoContext(fake.page, makeProfile({ needsIframeHandling: true }), clock))
      .then((context) => { outcome = context; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(400);
    await settle();

    assert.equal(outcome, "pending", "precondition: the search is still scanning");

    stream.abort(new Error("The stream ended."));
    await settle();

    assert.equal(outcome, fake.page, "the search falls back to the main page at once");
    assert.equal(clock.now(), 400, "well ahead of the iframe delay");
    assert.ok(debug.mock.calls.some((call) => String(call.arguments[1]).includes("falling back to the main page context")), "reporting its fallback");
  });
});
