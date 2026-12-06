/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * surfaceEmulation.test.ts: Unit tests for browser/window/surfaceEmulation.ts:
 *
 *   - emulateCaptureSurface (the per-capture-page surface declaration, driven through a recording page double)
 *   - the capture page's visible size (the visible size emulateCaptureSurface and reaffirmCaptureSurface declare after the override, driven through a capture page double
 *     that keeps the override as its standing record)
 *   - emulateLayoutSurface (the per-layout-page surface declaration, driven through the same double)
 *   - reaffirmCaptureSurface (the re-issue of a capture page's standing surface declaration, driven through a recording double that reports the standing record)
 *   - makeFocusReaffirmCallback (the pure factory behind the tab-activation heal, driven with an injected re-issue and an injected clock)
 *   - installActivationHeal (the heal's binding and listener installs on a capture page, driven through a page double that holds one install open)
 */

import { EvaluateAbortError, EvaluateTimeoutError, LOG, formatError } from "../../utils/index.ts";
import { FakeCdpSession, firstOf } from "../../testing.helpers.ts";
import { TestClock, drainClock } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { emulateCaptureSurface, emulateLayoutSurface, installActivationHeal, makeFocusReaffirmCallback, reaffirmCaptureSurface } from "./surfaceEmulation.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";
import { getPresetViewport } from "../../config/settings/presets.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { until } from "../chrome/browserAdapter.helpers.ts";

// Exactly the device-metrics fields emulateCaptureSurface declares, so a row can assert the whole override with one deepEqual rather than field by field.
interface DeclaredSurface {

  deviceScaleFactor: number;
  height: number;
  width: number;
}

/* The page double the capture-surface rows run against: evaluate answers with whatever the row's display reports (or rejects, or stays pending on a deferred),
 * and setViewport records what was declared, in call order, so a row can read both the count and the content, while the session the page creates for its
 * visible size answers every command. This file's literal-double convention covers it; a single consumer does not earn a shared helper.
 * @param evaluate - The reader standing in for the page's devicePixelRatio read.
 * @returns The recorded declarations and the page to hand to emulateCaptureSurface.
 */
function makeCapturePage(evaluate: () => Promise<number>): { declared: DeclaredSurface[]; page: Page } {

  const declared: DeclaredSurface[] = [];

  return {

    declared,
    page: { createCDPSession: async (): Promise<FakeCdpSession> => new FakeCdpSession(null), evaluate,
      setViewport: async (viewport: DeclaredSurface): Promise<void> => { declared.push(viewport); } } as unknown as Page
  };
}

/* The readings a page can hand back that are not usable scale factors, each with the check that identifies it inside the recorded warning: NaN and a missing
 * value need a predicate rather than an equality, while zero, a negative and an infinity are exact. The infinity is the reading only the finiteness test
 * rejects, because it passes the positivity test.
 */
const UNUSABLE_DENSITIES: readonly { assertReported: (reported: unknown) => void; label: string; reported: number }[] = [

  { assertReported: (reported): void => assert.ok(Number.isNaN(reported), "the warning names the NaN reading"), label: "NaN", reported: NaN },
  { assertReported: (reported): void => assert.equal(reported, 0, "the warning names the zero reading"), label: "a density of zero", reported: 0 },
  { assertReported: (reported): void => assert.equal(reported, -1, "the warning names the negative reading"), label: "a negative density", reported: -1 },
  { assertReported: (reported): void => assert.equal(reported, Infinity, "the warning names the infinite reading"), label: "an infinite density",
    reported: Infinity },
  { assertReported: (reported): void => assert.equal(reported, undefined, "the warning names the missing reading"), label: "no density at all",
    reported: undefined as unknown as number }
];

describe("emulateCaptureSurface", () => {

  // The surface the rows hand the declaration: a fitted size that is no preset's, so a declaration that read the preset instead of its parameter cannot match it.
  const FITTED_SURFACE = { height: 576, width: 1024 };

  test("declares the surface it is given at the pixel density the page reports", async () => {

    /* The row that tells a real read apart from a hardcoded declaration: the page reports a density of 2, so the override has to carry 2 - an implementation
     * declaring NATIVE_DENSITY, or any literal, fails here - at exactly the dimensions the caller passed, and the caller gets those same dimensions back.
     */
    const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

    const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.deepEqual(declared, [{ deviceScaleFactor: 2, ...FITTED_SURFACE }], "one override, at the surface passed and the reported density");
    assert.deepEqual(surface, FITTED_SURFACE, "the declared dimensions come back to the caller");
  });

  test("declares a fractional density exactly as the page reported it", async () => {

    // Fractional scale factors are ordinary on Windows and Linux desktops, where 150% display scaling reports 1.5. Rounding or truncating to an integer would
    // declare a density the display does not have, which is the disagreement the explicit declaration exists to prevent.
    const { declared, page } = makeCapturePage(async (): Promise<number> => 1.5);

    await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.equal(declared[0]?.deviceScaleFactor, 1.5, "1.5 is declared unchanged");
  });

  for(const unusable of UNUSABLE_DENSITIES) {

    test("declares a density of 1 and warns once when the page reports " + unusable.label, async (t) => {

      /* A page that cannot report a usable density leaves nothing to measure, and the compositor still needs an explicit value...so the declaration falls back to
       * 1 and says so. The warning has to carry the reading it rejected, not just fire: an operator reading the log needs to know what the page said.
       */
      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const { declared, page } = makeCapturePage(async (): Promise<number> => unusable.reported);

      const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

      assert.deepEqual(declared, [{ deviceScaleFactor: 1, ...FITTED_SURFACE }], "the fallback still declares an explicit density");
      assert.deepEqual(surface, FITTED_SURFACE, "the returned dimensions are the ones declared");
      assert.equal(warn.mock.callCount(), 1, "exactly one warning covers the fallback");

      const args = warn.mock.calls[0]?.arguments ?? [];

      unusable.assertReported(args[1]);
      assert.equal(args[2], 1, "the warning names the density that was declared instead");
    });
  }

  test("warns about nothing when the page reports a usable density", async (t) => {

    // The negative control for the fallback rows: a good reading is declared silently, so a warning on this path would mean the fallback branch is misfiring.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const { page } = makeCapturePage(async (): Promise<number> => 2);

    await emulateCaptureSurface(page, FITTED_SURFACE);

    assert.equal(warn.mock.callCount(), 0, "a usable reading needs no warning");
  });

  test("declares nothing when the density read fails", async () => {

    // The read runs through evaluateWithAbort, so a terminated stream or an unresponsive page rejects here. The establishment unwinds through its DisposableStack
    // on that path; declaring a guessed density on a page we could not measure would be the wrong answer to a failed measurement.
    const failure = new Error("The page went away mid-read.");
    const { declared, page } = makeCapturePage(async (): Promise<number> => { throw failure; });

    await assert.rejects(emulateCaptureSurface(page, FITTED_SURFACE), (error: Error): boolean => error === failure, "the read's failure reaches the caller");
    assert.equal(declared.length, 0, "no override is declared when the density is unknown");
  });

  test("reads the density before it declares the surface", async () => {

    /* Ordering is the whole mechanism: a declaration issued ahead of the read would re-declare the launch default, leaving the page reporting a density the
     * surface was never emulated at. Holding the read open on a deferred forces the question rather than leaving it to microtask coincidence.
     */
    const { promise, resolve } = Promise.withResolvers<number>();
    const { declared, page } = makeCapturePage(() => promise);
    const pending = emulateCaptureSurface(page, FITTED_SURFACE);

    await immediate();

    assert.equal(declared.length, 0, "nothing is declared while the read is still pending");

    resolve(2);

    await pending;

    assert.deepEqual(declared.map((viewport) => viewport.deviceScaleFactor), [2], "the declaration lands exactly once, after the read resolved, at the density read");
  });

  test("declares the surface it is given whatever preset the running configuration holds", async () => {

    /* A capture page declares the stream's own surface, which the stream decided when it registered, so a preset saved since then must not reach the page.
     * Configuring 4K puts a preset in the running configuration that differs from the surface passed, and the declaration still carries the surface passed.
     */
    const originalPreset = CONFIG.streaming.qualityPreset;

    CONFIG.streaming.qualityPreset = "4k";

    try {

      const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

      const surface = await emulateCaptureSurface(page, FITTED_SURFACE);

      assert.deepEqual(declared, [{ deviceScaleFactor: 2, ...FITTED_SURFACE }], "the surface passed is declared, not the running 4K preset");
      assert.deepEqual(surface, FITTED_SURFACE, "the returned dimensions are the surface passed");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
    }
  });
});

describe("the capture page's visible size", () => {

  // The surface the rows declare: a fitted size that is no preset's, at a density of 2.
  const SURFACE = { height: 576, width: 1024 };

  // The size the visible size is declared at, as Chrome's command takes it.
  const VISIBLE = { height: SURFACE.height, width: SURFACE.width };

  /**
   * Builds a capture page double that keeps the override it was handed as its standing record, as Puppeteer does, and answers each CDP session the row's
   * factory builds, every step a row reads filed on one timeline.
   * @param session - Builds the session the page's createCDPSession answers. Defaults to one that answers every command.
   * @returns The page, its timeline, the sessions it created, and the command the session answers.
   */
  const makeSizedPage = (session: (timeline: string[]) => Promise<FakeCdpSession> = async (timeline): Promise<FakeCdpSession> => new FakeCdpSession(null, {

    "Emulation.setVisibleSize": async (): Promise<void> => { timeline.push("visible"); }
  })): { created: FakeCdpSession[]; page: Page; timeline: string[] } => {

    const created: FakeCdpSession[] = [];
    const timeline: string[] = [];

    let standing: Nullable<DeclaredSurface> = null;

    const page = {

      createCDPSession: async (): Promise<FakeCdpSession> => {

        const answered = await session(timeline);

        created.push(answered);

        return answered;
      },
      evaluate: async (): Promise<number> => 2,
      setViewport: async (viewport: DeclaredSurface): Promise<void> => {

        timeline.push("viewport");
        standing = viewport;
      },
      viewport: (): Nullable<DeclaredSurface> => standing
    } as unknown as Page;

    return { created, page, timeline };
  };

  test("declares the visible size at the surface after the override, on one session the page keeps", async () => {

    const { created, page, timeline } = makeSizedPage();

    await emulateCaptureSurface(page, SURFACE);

    assert.deepEqual(timeline, [ "viewport", "visible" ], "the visible size goes out after the override that would otherwise reset it");
    assert.equal(created.length, 1, "on one session");
    assert.deepEqual(firstOf(created, "session").sent, [{ method: "Emulation.setVisibleSize", params: VISIBLE }], "at the surface's width and height");
    assert.equal(firstOf(created, "session").detachCalls, 0, "and the session stays attached, since Chrome restores the size when it detaches");
  });

  test("re-sends the visible size after each re-affirmed override, on the session the page already holds", async () => {

    const { created, page, timeline } = makeSizedPage();

    await emulateCaptureSurface(page, SURFACE);
    await reaffirmCaptureSurface(page);
    await reaffirmCaptureSurface(page);

    assert.deepEqual(timeline, [ "viewport", "visible", "viewport", "visible", "viewport", "visible" ], "each re-affirmation re-sends the size after its override");
    assert.equal(created.length, 1, "on the one session the emulation created");
    assert.ok(firstOf(created, "session").sent.every(({ params }) => (JSON.stringify(params) === JSON.stringify(VISIBLE))), "at the same size every time");
    assert.equal(firstOf(created, "session").detachCalls, 0, "and the session stays attached");
  });

  test("warns once and goes on when Chrome refuses the session, the re-affirmation then sending nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const refusal = new Error("Protocol error: Target closed.");
    const { created, page, timeline } = makeSizedPage(async (): Promise<FakeCdpSession> => { throw refusal; });

    await assert.doesNotReject(emulateCaptureSurface(page, SURFACE), "the emulation resolves with the override declared");
    await reaffirmCaptureSurface(page);

    assert.deepEqual(timeline, [ "viewport", "viewport" ], "the overrides went out, and no visible size beside them");
    assert.equal(created.length, 0, "with no session made");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The capture page's visible size could not be declared, so an embedded player may paint " +
      "only part of the capture: %s.", formatError(refusal) ]], "one warning, naming the refusal");
  });

  test("warns once per page when Chrome refuses the command, however many re-affirmations it refuses", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { created, page } = makeSizedPage(async (): Promise<FakeCdpSession> => new FakeCdpSession(null, {

      "Emulation.setVisibleSize": async (): Promise<void> => { throw new Error("'Emulation.setVisibleSize' wasn't found."); }
    }));

    await emulateCaptureSurface(page, SURFACE);
    await reaffirmCaptureSurface(page);
    await reaffirmCaptureSurface(page);

    assert.equal(firstOf(created, "session").sent.length, 3, "every re-affirmation still tried the command");
    assert.equal(warn.mock.calls.length, 1, "and the page warned once");
  });

  test("propagates the stream's end rather than warning", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const abort = new EvaluateAbortError();
    const { page } = makeSizedPage(async (): Promise<FakeCdpSession> => { throw abort; });

    await assert.rejects(emulateCaptureSurface(page, SURFACE), (error: unknown): boolean => (error === abort), "the emulation rejects with the stream's end");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });
});

describe("emulateLayoutSurface", () => {

  test("declares the preset's dimensions at the display's own density", async () => {

    /* The layout declaration is the whole surface a page that is laid out but never captured needs: the preset's dimensions, with the density left at Chrome's
     * disable value so the display's own is what the page renders at. The declaration is read back rather than assumed, because the returned dimensions are what
     * the capture probe holds its constraints to.
     */
    const { declared, page } = makeCapturePage(async (): Promise<number> => 2);
    const viewport = getPresetViewport(CONFIG);

    const surface = await emulateLayoutSurface(page);

    assert.deepEqual(declared, [{ deviceScaleFactor: 0, height: viewport.height, width: viewport.width }],
      "one override, at the preset size with the density override disabled");
    assert.deepEqual(surface, { height: viewport.height, width: viewport.width }, "the declared dimensions come back for the caller to hold its capture to");
  });

  test("derives the declared dimensions from a non-default preset rather than a fixed pair", async () => {

    /* The configured default preset and the getter's own fallback resolve to the same dimensions, so those numbers alone cannot tell a config-driven declaration
     * from a hardcoded one. Configuring 4K moves the expected dimensions away from both and makes the distinction observable.
     */
    const originalPreset = CONFIG.streaming.qualityPreset;

    CONFIG.streaming.qualityPreset = "4k";

    try {

      const { declared, page } = makeCapturePage(async (): Promise<number> => 2);

      const surface = await emulateLayoutSurface(page);

      assert.deepEqual(declared, [{ deviceScaleFactor: 0, height: 2160, width: 3840 }], "the 4K preset is declared, still at the display's own density");
      assert.deepEqual(surface, { height: 2160, width: 3840 }, "the returned dimensions follow the preset");
    } finally {

      CONFIG.streaming.qualityPreset = originalPreset;
    }
  });
});

/* The page double the re-affirmation rows run against, in makeCapturePage's shape with a viewport reader beside the recording setter: viewport answers with the
 * standing record a row hands it, and setViewport records each declaration in call order, or rejects with the failure a row hands it. The page answers nothing
 * else, because the re-issue reads the standing record and declares it back, and that is all it does.
 * @param options - The standing record the page reports and the setter failure to simulate.
 * @param options.setViewportError - The error setViewport rejects with, when the row wants a failing declaration.
 * @param options.viewport - The record page.viewport() answers with. Null models a page carrying no emulation at all.
 * @returns The recorded declarations and the page to hand to reaffirmCaptureSurface.
 */
function makeReaffirmPage(options: { setViewportError?: Error; viewport: Nullable<DeclaredSurface> }): { declared: DeclaredSurface[]; page: Page } {

  const declared: DeclaredSurface[] = [];

  return {

    declared,
    page: {

      setViewport: async (viewport: DeclaredSurface): Promise<void> => {

        if(options.setViewportError) {

          throw options.setViewportError;
        }

        declared.push(viewport);
      },
      viewport: (): Nullable<DeclaredSurface> => options.viewport
    } as unknown as Page
  };
}

describe("reaffirmCaptureSurface", () => {

  test("re-issues the page's standing viewport once through the viewport setter", async () => {

    /* Deliberately not a preset size. No quality preset is 1400x788, so this declaration can only come from an implementation that re-declares the page's own
     * standing record - one that reached for the configured preset would declare a preset's dimensions and fail here.
     */
    const { declared, page } = makeReaffirmPage({ viewport: { deviceScaleFactor: 2, height: 788, width: 1400 } });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [{ deviceScaleFactor: 2, height: 788, width: 1400 }], "one declaration, carrying exactly the standing record the page reports");
  });

  test("declares nothing for a page whose standing density is zero", async () => {

    // A layout page declares a density of 0, Chrome's disable value, which marks it as a page nobody captures, and the guard is what makes the re-issue safe to
    // fire at any page from any trigger.
    const { declared, page } = makeReaffirmPage({ viewport: { deviceScaleFactor: 0, height: 1080, width: 1920 } });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [], "nothing is declared on a page carrying no explicit density");
  });

  test("declares nothing for a page carrying no viewport at all", async () => {

    // The launch declares no default viewport, so a page PrismCast never declares a surface on reports a null record. The record itself has to be tested, not only
    // the density it would carry.
    const { declared, page } = makeReaffirmPage({ viewport: null });

    await reaffirmCaptureSurface(page);

    assert.deepEqual(declared, [], "nothing is declared on an un-emulated page");
  });

  test("rejects with the viewport setter's own rejection", async () => {

    // Establishment's own re-affirmation runs on a resource stack that unwinds on any throw, so the failure has to reach the caller unaltered rather than being
    // swallowed here.
    const failure = new Error("synthetic viewport rejection");
    const { page } = makeReaffirmPage({ setViewportError: failure, viewport: { deviceScaleFactor: 2, height: 788, width: 1400 } });

    await assert.rejects(reaffirmCaptureSurface(page), (error: Error): boolean => error === failure, "the setter's own rejection reaches the caller");
  });
});

describe("makeFocusReaffirmCallback", () => {

  /* Every row below drives the factory with an injected re-issue and an injected clock, and reads one shared timeline: the re-issue pushes "shot" as it is
   * called and the clock pushes "sleep:<ms>" as each wait is requested, so a row asserts the interleaving of shots and waits directly instead of inferring it
   * from two arrays that were filled independently. A second array records the page each re-issue was handed, which is what tells one page's shots from
   * another's - page doubles are bare objects, so identity is the only comparison that means anything about them.
   *
   * The durations and counts here are written as literals on purpose. Deriving them from the ladder constant the module holds would make every row follow any
   * edit to it, a wrong one included; literals make a deliberate change to the rungs a conscious update here.
   */
  const recordShot = (timeline: string[], targets: Page[]): ((target: Page) => Promise<void>) => async (target: Page): Promise<void> => {

    timeline.push("shot");
    targets.push(target);
  };

  /* A Clock that records each wait into a shared timeline as the ladder asks for it and forwards every call to a TestClock of its own. Recording at registration
   * is what keeps a row's literal timeline exact: the entry lands in the order the ladder requested the wait, not the order the drain later releases it. The
   * inner clock is handed back so a row drains exactly the schedule it recorded.
   */
  const recordWaits = (timeline: string[], prefix = "sleep:"): Clock & { inner: TestClock } => {

    const inner = new TestClock();

    return {

      delay: async (ms: number, init?: { signal?: AbortSignal }): Promise<void> => {

        timeline.push(prefix + String(ms));

        return inner.delay(ms, init);
      },
      inner,
      monotonic: (): number => inner.monotonic(),
      now: (): number => inner.now(),
      schedule: (callback: () => void, ms: number, init?: { repeat?: boolean }): Disposable => inner.schedule(callback, ms, init)
    };
  };

  test("runs the full interleaved ladder from one invocation, every shot against its own page", async () => {

    /* The ladder's whole purpose is that its shots straddle the compositor's switch, and only the interleaving of waits and re-issues shows that: an immediate
     * shot, then a wait for each rung's remaining distance from the activation with a shot behind it. The page identity is carried along because a callback that
     * ignored its page would re-issue against whatever page the caller happened to hold, which on a multi-stream browser is somebody else's capture.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];
    const clock = recordWaits(timeline);
    const running = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock)();

    await drainClock(clock.inner);
    await running;

    assert.deepEqual(timeline, [ "shot", "sleep:250", "shot", "sleep:500", "shot", "sleep:750", "shot", "sleep:1500", "shot" ],
      "an immediate shot and four rungs, each waiting only the distance left to its own offset from the activation");
    assert.equal(targets.length, 5, "five shots, one per rung plus the immediate one");
    assert.ok(targets.every((target) => target === page), "every shot re-issued against the callback's own page");
  });

  test("a later invocation supersedes an in-flight ladder and runs a full schedule of its own", async () => {

    /* A second activation landing inside an older ladder's window needs rungs timed from its own moment - the compositor switch it has to outlast is its own,
     * not the earlier one's. The generation counter is what hands it that: the older ladder returns at its next check and the newer one owns the schedule.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // The virtual clock parks the first ladder on its first rung, so the second activation lands squarely inside it - the case the generation counter exists for.
    const clock = recordWaits(timeline);
    const callback = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock);
    const superseded = callback();

    await immediate();

    assert.equal(targets.length, 1, "the first activation fired its immediate shot and parked on its first rung");
    assert.equal(clock.inner.pending, 1, "and that rung is the only wait registered");

    const newer = callback();

    await drainClock(clock.inner);
    await newer;
    await superseded;

    assert.equal(targets.length, 6, "the second activation fired its own immediate shot and its own four rungs, and the superseded ladder returned at its " +
      "generation check rather than firing again");
    assert.deepEqual(timeline, [ "shot", "sleep:250", "shot", "sleep:250", "shot", "sleep:500", "shot", "sleep:750", "shot", "sleep:1500", "shot" ],
      "the second activation's rungs are spaced from its own moment, not from what the first activation had left to run");
  });

  test("near-simultaneous invocations fire both immediate shots but only the newer one's rung schedule", async () => {

    /* One tab activation fires the window's focus event more than once. Both invocations take their immediate shot, which costs nothing and is the shot most
     * likely to matter, and then the older schedule collapses into the newer one a few milliseconds behind it rather than the two running side by side.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const clock = recordWaits(timeline);
    const callback = makeFocusReaffirmCallback(page, recordShot(timeline, targets), clock);
    const both = Promise.all([ callback(), callback() ]);

    await drainClock(clock.inner);
    await both;

    assert.equal(targets.length, 6, "two immediate shots and exactly one full rung schedule");

    // The two ladders interleave microtask by microtask, so the waits are compared as a set: four from the schedule that survived, one from the one that
    // returned at its first check.
    assert.deepEqual(timeline.filter((entry) => entry.startsWith("sleep:")).toSorted(), [ "sleep:1500", "sleep:250", "sleep:250", "sleep:500", "sleep:750" ],
      "the superseded ladder waited once before returning, and the surviving one waited its four rungs");
  });

  test("a rejecting shot is swallowed and the rest of the ladder still fires", async () => {

    // A focus event races page teardown by nature - the tab a user selects can be the one a terminating stream is closing - and the page-side caller has nowhere
    // to put a rejection. A rung that fails also says nothing about the next one, which fires a moment later against a page that may well have settled by then.
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      if(targets.length === 1) {

        throw new Error("synthetic re-issue rejection");
      }
    }, clock);

    const running = callback();

    // The expectation is attached before the clock is driven, so a rejection escaping mid-drive is observed rather than left unhandled.
    const settled = assert.doesNotReject(() => running, "the callback resolves rather than rejecting into the page's focus handler");

    await drainClock(clock.inner);
    await settled;

    assert.equal(targets.length, 5, "the immediate shot's rejection did not stop the four rungs behind it");
  });

  test("an all-rejecting ladder never rejects outward, and a fresh activation still gets a fresh ladder", async () => {

    /* Nothing here gives up early: a shot that fails is one the next rung retries a moment later, and the count below is exactly what a consecutive-failure
     * guard would fall short of. Recovery is structural rather than earned - the next activation runs a full ladder whether or not this one accomplished
     * anything - so a regression that tied a fresh schedule to a past success would surface here.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      throw new Error("synthetic re-issue rejection");
    }, clock);

    const first = callback();
    const firstSettled = assert.doesNotReject(() => first, "the first activation resolves even though every one of its shots failed");

    await drainClock(clock.inner);
    await firstSettled;

    assert.equal(targets.length, 5, "every rung fired, none of them skipped over the failures ahead of it");

    const second = callback();
    const secondSettled = assert.doesNotReject(() => second, "so does the activation after it");

    await drainClock(clock.inner);
    await secondSettled;

    assert.equal(targets.length, 10, "a fresh activation runs a fresh full ladder");
  });

  test("one page's activation leaves another page's in-flight ladder alone", async () => {

    /* The counter lives inside each callback's own closure, so two capture pages cannot reach each other's schedules. Were it shared, a click on a second stream's
     * tab would cut the first stream's heal short and leave that capture composing the window's view of the page.
     */
    const firstPage = {} as unknown as Page;
    const secondPage = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // Each page's ladder runs on a clock of its own, so the first page's stays parked on its first rung while the second page's activation runs to completion -
    // which is what makes the second landing genuinely mid-schedule rather than after the fact.
    const firstClock = recordWaits(timeline, "first:sleep:");
    const secondClock = recordWaits(timeline);
    const record = recordShot(timeline, targets);
    const firstRun = makeFocusReaffirmCallback(firstPage, record, firstClock)();

    await immediate();

    assert.equal(firstClock.inner.pending, 1, "the first page's ladder is parked on its first rung");

    const secondRun = makeFocusReaffirmCallback(secondPage, record, secondClock)();

    await drainClock(secondClock.inner);
    await secondRun;

    await drainClock(firstClock.inner);
    await firstRun;

    assert.equal(targets.filter((target) => target === firstPage).length, 5, "the first page's ladder ran its full schedule across the second page's activation");
    assert.equal(targets.filter((target) => target === secondPage).length, 5, "the second page's ladder ran a full schedule of its own");
    assert.equal(targets.length, 10, "neither page received a shot meant for the other");
  });

  test("a shot that never settles parks its own ladder without blocking the next activation", async () => {

    /* A CDP send against a page on its way out can hang rather than reject. The ladder holding it parks mid-schedule, which costs nothing: it holds no timer, it
     * blocks no later activation, and if its shot ever does settle, the generation check ahead of the next rung sends it home.
     */
    const page = {} as unknown as Page;
    const targets: Page[] = [];
    const timeline: string[] = [];

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const { promise: hung, resolve: settleHungShot } = Promise.withResolvers<void>();

    const record = recordShot(timeline, targets);
    const clock = recordWaits(timeline);

    const callback = makeFocusReaffirmCallback(page, async (target: Page): Promise<void> => {

      await record(target);

      // The very first shot never settles on its own; every shot after it behaves normally.
      if(targets.length === 1) {

        await hung;
      }
    }, clock);

    void callback();

    await immediate();

    assert.equal(targets.length, 1, "the first activation is parked inside its immediate shot");
    assert.equal(clock.inner.pending, 0, "a ladder parked inside a shot holds no wait at all");

    const second = callback();
    const secondSettled = assert.doesNotReject(() => second, "a second activation runs to completion regardless");

    await drainClock(clock.inner);
    await secondSettled;

    assert.equal(targets.length, 6, "the parked ladder cost the second activation nothing");

    settleHungShot();

    await immediate();

    assert.equal(targets.length, 6, "the parked ladder's late shot found a newer generation and stopped there");
  });
});

describe("installActivationHeal", () => {

  // A page's install waits under the evaluate wrapper's default bound, which arms on the system clock, so each row drives it through the timer mock.
  const BOUND_MS = 15000;

  /**
   * Builds a page double that records each install in its turn, holding open the install the row names and answering the other.
   * @param heldInstall - The install to hold open.
   * @returns The page double, and the installs in the order they began.
   */
  const makeInstallPage = (heldInstall: "binding" | "listener"): { events: string[]; page: Page } => {

    const events: string[] = [];
    const held = Promise.withResolvers<undefined>();
    const install = async (name: "binding" | "listener"): Promise<void> => {

      events.push(name);

      return (name === heldInstall) ? held.promise : undefined;
    };

    return { events, page: { evaluateOnNewDocument: async (): Promise<void> => install("listener"),
      exposeFunction: async (): Promise<void> => install("binding") } as unknown as Page };
  };

  /**
   * Reads whether an install has settled, so a row can read it still out short of its bound.
   * @param installing - The install.
   * @returns The reader.
   */
  const watchAnswer = (installing: Promise<void>): (() => boolean) => {

    let answered = false;
    const mark = (): void => { answered = true; };

    void installing.then(mark, mark);

    return (): boolean => answered;
  };

  test("rejects a binding held past its bound", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { events, page } = makeInstallPage("binding");
    const installing = installActivationHeal(page, { clock: new TestClock(), reaffirm: async (): Promise<void> => undefined });
    const answered = watchAnswer(installing);

    t.mock.timers.tick(BOUND_MS - 1);
    await immediate();

    assert.equal(answered(), false, "the install is still out a millisecond short of its bound");
    assert.deepEqual(events, ["binding"], "the binding goes first, and nothing follows it while it is out");

    t.mock.timers.tick(1);

    await assert.rejects(installing, EvaluateTimeoutError);
  });

  test("rejects a listener held past its bound", async (t) => {

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const { events, page } = makeInstallPage("listener");
    const installing = installActivationHeal(page, { clock: new TestClock(), reaffirm: async (): Promise<void> => undefined });
    const answered = watchAnswer(installing);

    await until(() => events.includes("listener"), "the listener's registration to stand open");

    assert.deepEqual(events, [ "binding", "listener" ], "the listener follows the binding");

    t.mock.timers.tick(BOUND_MS - 1);
    await immediate();

    assert.equal(answered(), false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(installing, EvaluateTimeoutError);
  });

  test("hands the page one binding, whose invocation runs the focus ladder against that page on the injected clock", async () => {

    // The binding is the heal's one trigger, so the row drives it as the page's focus listener does and reads the shots the injected re-issue records.
    const bindings: (() => Promise<void>)[] = [];
    const clock = new TestClock();
    const shots: Page[] = [];
    const page = {

      evaluateOnNewDocument: async (): Promise<void> => undefined,
      exposeFunction: async (_name: string, handler: () => Promise<void>): Promise<void> => { bindings.push(handler); }
    } as unknown as Page;

    await installActivationHeal(page, { clock, reaffirm: async (target: Page): Promise<void> => { shots.push(target); } });

    assert.equal(bindings.length, 1, "the install hands the page exactly one binding");

    const ladder = firstOf(bindings, "binding")();

    await drainClock(clock);
    await ladder;

    assert.equal(shots.length, 5, "the immediate shot and one per rung");
    assert.ok(shots.every((target) => target === page), "each against the page the heal was installed on");
  });
});
