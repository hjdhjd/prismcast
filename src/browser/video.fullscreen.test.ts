/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.fullscreen.test.ts: Unit tests for the fullscreen path in video.ts: the tab selection it takes, the order each attempt runs its steps in, and the
 * escalation, with the wait a level-2 recovery takes after its source reload beside them. Chrome grants the Fullscreen API to the tab its window has selected,
 * so a native sequence runs inside one hold of the selection primitive - taken once, given back once, whatever the sequence has to do in between. Within an
 * attempt, any native trigger runs before the styling, because the styling raises the video into the browser's top layer and native fullscreen places its own
 * element there.
 *
 * Everything is faked here rather than mocked at the loader, in the shape browser/tuning's page doubles use: a context whose evaluate files each callback it is
 * handed under a needle that callback alone carries in its source text, a page recording its clicks and keystrokes, and a selection primitive recording the
 * hold's two boundaries. What each row reads is the resulting timeline, because the question is where the selection and the triggers sit relative to the
 * sequence's own steps rather than what any one step returned. A row that needs a step's page-side effect replays the callbacks the double captured against a
 * synthetic document.
 *
 * Time is faked at the same boundary: the collaborator carries the clock the ladder's verify, retry, and activation pauses run on, and the native path's queue
 * bound arms on it too. Each row drives its sequence to completion by draining that clock, and reads the windows the ladder asked for off the clock's own ledger
 * - which is what tells a sleep that moved onto the port apart from one still waiting out real time. The wait after a fullscreen button or key runs in the page
 * on the page's own timer, so the double answers it as scripted, and the rows that replay it against a synthetic document hand it a bound short enough to read
 * in real time.
 */
import type { Element, Window } from "happy-dom";
import { EvaluateAbortError, LOG, formatError, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { FullscreenDeps, FullscreenWait } from "./video.ts";
import type { Nullable, ResolvedSiteProfile, VideoSelectorType } from "../types/index.ts";
import { TestClock, drainClock, settle, settleUntil } from "homebridge-plugin-utils/testing";
import { assertTopLayerShowing, capturingLog, firstOf, installTopLayerShim, registeredScript, seedVideoSelector, selectedVideoId,
  withDocument } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import { ensureFullscreen, ensurePlayback, injectVideoSelector } from "./video.ts";
import { CONFIG } from "../config/index.ts";
import { LoginOnScreenError } from "./tabSelection.ts";
import type { TopLayerShim } from "../testing.helpers.ts";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";

// The video selector type every row drives. Which strategy it names is immaterial here - it is carried through to the doubles unread.
const SELECTOR_TYPE: VideoSelectorType = "selectFirstVideo";

/* The needle each in-page callback alone carries in its source text, and the timeline entry the double files it under. A needle shared between callbacks would
 * file one under another's entry, so the double refuses a source that carries other than exactly one of them. The styling pass is recorded apart by its priority
 * argument rather than here, so the escalation's important pass reads apart from an attempt's basic one. The read before the triggers is filed under the
 * lowering whether or not it lowers, so a row reads whether it did by replaying it.
 */
const CALLBACK_NEEDLES: readonly (readonly [ needle: string, entry: string ])[] = [

  [ "showPopover", "styles" ],
  [ "document.fullscreenElement !== null", "native" ],
  [ "requestFullscreen", "trigger" ],
  [ "?.removeAttribute(\"popover\")", "lowering" ],
  [ "fullscreenchange", "wait" ],
  [ "innerWidth", "verify" ],
  [ "rect.width / 2", "coords" ],
  [ "video.load()", "reload" ],
  [ "?.readyState ?? -1", "ready" ],
  [ "video.play()", "play" ],
  [ "__volumeLocked", "lock" ]
];

// The bound video.ts hands each wait, its FULLSCREEN_LANDING_BOUND_MS, which the module keeps to itself, so a row reads the argument against this value.
const LANDING_BOUND_MS = 300;

// The cadence video.ts reads a reloaded video's ready state at, its SOURCE_RELOAD_CADENCE_MS, which the module keeps to itself, so a row reads the ledger
// against this value.
const RELOAD_CADENCE_MS = 100;

// What the double answers for a wait the row scripts no answer for: a trigger that started nothing, waited out to its bound.
const UNANSWERED_WAIT: FullscreenWait = { fullscreen: false, ms: LANDING_BOUND_MS, tag: "bound" };

// The bound the replay rows hand the captured wait in place of the module's own, short enough that a row reads a bound or a timer left armed in real time.
const REPLAY_BOUND_MS = 20;

// The fixture the replays run against: the video a raise or a lowering acts on, and the container that stands for a player's own fullscreen element.
const REPLAY_FIXTURE = "<div id=\"c\"><video id=\"v\"></video></div>";

// An in-page callback the sequence handed to evaluate, with the arguments it carried and the timeline entry the double filed it under.
interface CapturedCallback {

  readonly args: unknown[];
  readonly callback: (...args: unknown[]) => unknown;
  readonly entry: string;
}

// The captured wait, typed as the page runs it.
type CapturedWait = (before: boolean, boundMs: number) => Promise<FullscreenWait>;

// The handle the fullscreen button's lookup answers, counting its disposals, so a row can read that the presence test releases what it looked up.
interface ButtonHandle {

  disposals: number;
  readonly dispose: () => Promise<void>;
}

/**
 * Builds a button handle whose dispose counts itself.
 * @returns The handle.
 */
function makeButtonHandle(): ButtonHandle {

  const handle: ButtonHandle = { disposals: 0, dispose: async (): Promise<void> => { handle.disposals++; } };

  return handle;
}

/**
 * Builds the profile a row tunes with.
 * @param overrides - The profile fields the row cares about.
 * @returns The profile.
 */
function makeProfile(overrides: Partial<ResolvedSiteProfile> = {}): ResolvedSiteProfile {

  return { useRequestFullscreen: true, ...overrides } as unknown as ResolvedSiteProfile;
}

/**
 * Builds the context double. Its evaluate files each callback under the needle that callback alone carries, which is how one double serves the lowering, the
 * trigger, the wait, the styling, the verification reads, a level-2 recovery's reload and readiness reads, and the volume lock without the production code
 * needing a test-only branch.
 * @param timeline - The shared ordering record.
 * @param options - The scripted answers.
 * @param options.captured - Receives every callback with its arguments, so a row can replay the steps against a fixture instead of only recording that they ran.
 * @param options.fullscreen - What the read before the triggers answers, whether the video's document has a fullscreen element. Defaults to false.
 * @param options.held - A promise per timeline entry that the entry's answer waits on, so a row can keep one step of a sequence in flight past a bound. Defaults
 *   to none.
 * @param options.nativeActive - What the native-fullscreen read answers: one answer for every read, or one per read in order, a read past the list's end
 *   answering true. Defaults to true.
 * @param options.readyStates - What each read of the reloaded video's ready state answers, in order, each a state or a promise of one, so a row can leave a
 *   read unanswered. A read past the list's end answers 0, a video that never readies. Defaults to none.
 * @param options.rejects - An error per timeline entry that the entry's step rejects with in place of its answer, as a page refusing that step does. Defaults
 *   to none.
 * @param options.stamped - The clock read as each entry is filed and the list receiving the entry beside that reading, so a row reads when a step ran. Defaults
 *   to none.
 * @param options.verified - What the dimension check answers: one answer for every check, or one per check in order, a check past the list's end answering
 *   true. Defaults to true.
 * @param options.waits - What each wait answers, in order, or the error it throws in place of an answer. A wait past the list's end answers UNANSWERED_WAIT.
 * @returns The context double.
 */
function makeContext(
  timeline: string[],
  options: {
    captured?: CapturedCallback[];
    fullscreen?: boolean;
    held?: Partial<Record<string, Promise<unknown>>>;
    nativeActive?: boolean | boolean[];
    readyStates?: (number | Promise<number>)[];
    rejects?: Partial<Record<string, Error>>;
    stamped?: { clock: TestClock; entries: (readonly [ entry: string, at: number ])[] };
    verified?: boolean | boolean[];
    waits?: (Error | FullscreenWait)[];
  } = {}
): Frame | Page {

  return {

    evaluate: async (target: unknown, ...args: unknown[]): Promise<unknown> => {

      const source = String(target);
      const filed = CALLBACK_NEEDLES.filter(([needle]) => source.includes(needle));

      if(filed.length !== 1) {

        throw new Error("The context double cannot file a callback that carries " + String(filed.length) + " of its needles.");
      }

      const [ , filedEntry ] = firstOf(filed, "needle");
      const entry = ((filedEntry === "styles") && (args[1] === true)) ? "styles:important" : filedEntry;

      timeline.push(entry);
      options.stamped?.entries.push([ entry, options.stamped.clock.now() ]);
      options.captured?.push({ args, callback: target as CapturedCallback["callback"], entry });

      const held = options.held?.[entry];

      if(held) {

        await held;
      }

      const rejection = options.rejects?.[entry];

      if(rejection) {

        throw rejection;
      }

      switch(entry) {

        case "coords": {

          return { x: 10, y: 10 };
        }

        case "lowering": {

          return options.fullscreen ?? false;
        }

        case "native": {

          return Array.isArray(options.nativeActive) ? (options.nativeActive.shift() ?? true) : (options.nativeActive ?? true);
        }

        case "ready": {

          return options.readyStates?.shift() ?? 0;
        }

        case "verify": {

          return Array.isArray(options.verified) ? (options.verified.shift() ?? true) : (options.verified ?? true);
        }

        case "wait": {

          const wait = options.waits?.shift() ?? UNANSWERED_WAIT;

          if(wait instanceof Error) {

            throw wait;
          }

          return wait;
        }

        default: {

          return undefined;
        }
      }
    }
  } as unknown as Frame | Page;
}

/**
 * Builds the page double, recording the traffic the sequence's activation and trigger steps produce. Its evaluate is the main frame's, which only the key's
 * guard reads, and only when the video sits in a frame - which every row's context double stands for, being an object apart from the page.
 * @param timeline - The shared ordering record.
 * @param options - The scripted page.
 * @param options.button - Whether the page holds the profile's fullscreen button. Defaults to false.
 * @param options.buttonHandle - The handle the button's lookup answers, which counts its own disposals. Defaults to a fresh one.
 * @param options.topFullscreen - What the read of the main frame answers, whether the top document has a fullscreen element. Defaults to false.
 * @returns The page double.
 */
function makePage(timeline: string[], options: { button?: boolean; buttonHandle?: ButtonHandle; topFullscreen?: boolean } = {}): Page {

  const buttonHandle = options.buttonHandle ?? makeButtonHandle();

  return {

    $: async (): Promise<Nullable<ButtonHandle>> => (options.button ? buttonHandle : null),
    addStyleTag: async (): Promise<void> => { timeline.push("styleTag"); },
    click: async (selector: string): Promise<void> => { timeline.push("button:" + selector); },
    evaluate: async (): Promise<boolean> => {

      timeline.push("top");

      return options.topFullscreen ?? false;
    },
    keyboard: { type: async (key: string): Promise<void> => { timeline.push("type:" + key); } },
    mouse: { click: async (): Promise<void> => { timeline.push("click"); } }
  } as unknown as Page;
}

/**
 * Builds the page double for a video in the page itself whose stream ends as the read before the triggers answers. Its evaluate answers that read, finding
 * nothing fullscreen, and aborts the stream's controller in the same turn: the answer has settled before the read's bound waits on it, so the read returns it,
 * and the next bounded call is the first to meet the abort.
 * @param timeline - The shared ordering record.
 * @param controller - The controller registered for the stream the row runs in.
 * @returns The page double, which stands for the video's context as well.
 */
function makeStreamEndingPage(timeline: string[], controller: AbortController): Page {

  return {

    evaluate: async (): Promise<boolean> => {

      timeline.push("lowering");
      controller.abort();

      return false;
    },
    keyboard: { type: async (key: string): Promise<void> => { timeline.push("type:" + key); } }
  } as unknown as Page;
}

/**
 * Builds the injected selection primitive, recording the hold's two boundaries into the shared timeline.
 * @param timeline - The shared ordering record.
 * @param ceilings - The ceiling each hold was asked for, so a row can read that the fullscreen path passes its own.
 * @param clock - The clock the ladder's pauses and the native path's queue bound run on.
 * @returns The deps.
 */
function makeDeps(timeline: string[], ceilings: (number | undefined)[], clock: TestClock): FullscreenDeps {

  return {

    clock,
    withTabSelected: async <T>(_page: Page, body: () => Promise<T>, context?: { ceilingMs?: number }): Promise<T> => {

      ceilings.push(context?.ceilingMs);
      timeline.push("select");

      try {

        return await body();
      } finally {

        timeline.push("release");
      }
    }
  };
}

/**
 * Runs one keyed attempt and hands back the in-page wait it gave the context, so a row can replay that wait against a synthetic document with a bound of its own.
 * @returns The captured wait.
 */
async function captureWait(): Promise<CapturedWait> {

  const clock = new TestClock();
  const timeline: string[] = [];
  const captured: CapturedCallback[] = [];

  const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { captured }), makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }),
    SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

  await drainClock(clock);
  await run;

  return firstOf(captured.filter(({ entry }) => (entry === "wait")), "fullscreen wait").callback as CapturedWait;
}

// What one level-2 recovery leaves for a row to read.
interface SourceReloadRun {

  // The clock's reading once the drain has stepped every deadline, the last of them the latest anything the recovery armed came due. A bound left armed past its
  // wait comes due in the drain, so this reading shows it where a count of what is pending after the drain cannot.
  readonly endedAt: number;

  // The clock's reading at each play recovery, which is where playback restarts once the wait after the reload ends.
  readonly playedAt: number[];

  // Every wait the recovery asked the clock for, in order.
  readonly requested: readonly number[];

  // The recovery's ordering record.
  readonly timeline: readonly string[];
}

/**
 * Runs one level-2 recovery to its end on a fresh clock, the video styled on the styling-only path, and answers what the recovery leaves for a row to read.
 * @param options - The scripted recovery.
 * @param options.captured - Receives every callback the context was handed, so a row can replay the reload and its readiness read against a fixture.
 * @param options.held - A promise per timeline entry that the entry's answer waits on, so a row can leave a step unanswered. Defaults to none.
 * @param options.profile - The profile fields the row cares about. Defaults to none.
 * @param options.readyStates - What each read of the reloaded video's ready state answers, in order, each a state or a promise of one, a read past the list's
 *   end answering 0. Defaults to none.
 * @param options.rejects - An error per timeline entry that the entry's step rejects with in place of its answer. Defaults to none.
 * @returns The recovery's readings.
 */
async function runSourceReload(options: { captured?: CapturedCallback[]; held?: Partial<Record<string, Promise<unknown>>>; profile?: Partial<ResolvedSiteProfile>;
  readyStates?: (number | Promise<number>)[]; rejects?: Partial<Record<string, Error>>; } = {}): Promise<SourceReloadRun> {

  const { profile, ...scripted } = options;
  const clock = new TestClock();
  const entries: (readonly [ entry: string, at: number ])[] = [];
  const timeline: string[] = [];
  const run = ensurePlayback(makePage(timeline), makeContext(timeline, { ...scripted, stamped: { clock, entries } }),
    makeProfile({ ...profile, useRequestFullscreen: false }), { clock, recoveryLevel: 2 });

  await drainClock(clock);
  await run;

  return { endedAt: clock.now(), playedAt: entries.filter(([entry]) => (entry === "play")).map(([ , at ]) => at), requested: clock.requested, timeline };
}

/**
 * Runs one level-2 recovery, its reloaded video never reading ready, under a Source Reload Delay of the row's own, restoring the configured figure after.
 * @param waitMs - The Source Reload Delay the recovery runs under.
 * @returns The recovery's readings.
 */
async function runUnderReloadDelay(waitMs: number): Promise<SourceReloadRun> {

  const configured = CONFIG.playback.sourceReloadDelay;

  CONFIG.playback.sourceReloadDelay = waitMs;

  try {

    return await runSourceReload();
  } finally {

    CONFIG.playback.sourceReloadDelay = configured;
  }
}

/**
 * The ledger a level-2 recovery whose reloaded video never reads ready leaves: the bound, and then for each read the bound has not yet ended, that read's own
 * bound, the time the wait has left, and the cadence after it. The styling-only ladder after it adds nothing, because the double's fullscreen holds at the
 * ladder's first read, which pays no settle pause.
 * @param waitMs - The Source Reload Delay the recovery ran under.
 * @returns The ledger.
 */
function neverReadyLedger(waitMs: number): number[] {

  return [ waitMs, ...Array.from({ length: Math.ceil(waitMs / RELOAD_CADENCE_MS) }, (_, read): number[] => [ waitMs - (read * RELOAD_CADENCE_MS), RELOAD_CADENCE_MS ])
    .flat() ];
}

/**
 * Raises the replay fixture's video the way an earlier attempt's styling leaves it: the video the page-side selector answers, carrying the popover attribute and
 * showing in the top layer, with the top-layer shim installed on it.
 * @param window - The window backing the replay fixture.
 * @returns The shim's state and the raised video.
 */
function raiseReplayVideo(window: Window): { topLayer: TopLayerShim; video: Element } {

  const video = window.document.getElementById("v");

  assert.ok(video, "the fixture holds the video");

  seedVideoSelector(window, video);

  const topLayer = installTopLayerShim(window, [video]);

  video.setAttribute("popover", "manual");
  topLayer.showing.push(video);

  return { topLayer, video };
}

// The page the reload replays run against: the video the reload resets and another beside it, each carrying a src, as a real player's does, because the
// selection reads a video with no source as one its player emptied.
const RELOAD_FIXTURE = "<video id=\"a\" src=\"https://cdn.test/a.m3u8\"></video><video id=\"b\" src=\"https://cdn.test/b.m3u8\"></video>";

/**
 * Stands one fixture video's ready state in the row's map, which its load resets to 0 as the browser's media load algorithm does, since the synthetic document
 * runs no media pipeline.
 * @param window - The window backing the fixture.
 * @param states - The ready state of each video, by id.
 * @param id - The video's id.
 */
function standReloadFixtureVideo(window: Window, states: Map<string, number>, id: string): void {

  const video = window.document.getElementById(id);

  Object.defineProperty(video, "readyState", { configurable: true, get: (): number => states.get(id) ?? 0 });
  Object.defineProperty(video, "load", { configurable: true, value: (): void => { states.set(id, 0); } });
}

/**
 * Stands every video of the reload fixture, each ready to play until the row or a load changes it.
 * @param window - The window backing the fixture.
 * @returns The ready state of each video, by id, which the row sets.
 */
function standReloadFixture(window: Window): Map<string, number> {

  const states = new Map<string, number>([ [ "a", 4 ], [ "b", 4 ] ]);

  for(const id of states.keys()) {

    standReloadFixtureVideo(window, states, id);
  }

  return states;
}

/* The native triggers a profile can declare, each with a profile that declares it alone, the timeline entry it leaves, and the entries that follow it before the
 * styling. The button and the key run on the styling-only path, as their profiles carry no Fullscreen API, and each is followed by the page's wait for the
 * fullscreen it started; the API runs on the native one and awaits its own request.
 */
const NATIVE_TRIGGERS = [

  { entry: "button:.fs", followedBy: ["wait"], name: "the fullscreen button", profile: { fullscreenSelector: ".fs", useRequestFullscreen: false } },
  { entry: "type:f", followedBy: ["wait"], name: "the fullscreen key", profile: { fullscreenKey: "f", useRequestFullscreen: false } },
  { entry: "trigger", followedBy: [], name: "the Fullscreen API request", profile: { useRequestFullscreen: true } }
];

describe("ensureFullscreen", () => {

  test("runs the whole native sequence inside one selection when the first attempt verifies", async () => {

    /* The selection is what makes the Fullscreen API grantable, so it has to be taken before the trigger and given back only once the sequence has confirmed
     * native fullscreen. The recorded order is the assertion: a sequence that selected per attempt, released before its verification, or raised the video
     * before its request reorders this log.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, false, makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "select", "lowering", "trigger", "styles", "verify", "native", "release" ],
      "the selection brackets the lowering, the trigger, the styling that follows it, and the verifications");
    assert.deepEqual(ceilings, [6000], "the fullscreen path holds under its own ceiling rather than the hold's default");

    /* The windows the ladder asked for, in the order it asked: the queue bound arms before the queued sequence runs, and the verification read taken at once
     * found the fullscreen holding, so no settle pause follows it. A pause left on real time is simply absent from this ledger.
     */
    assert.deepEqual(clock.requested, [10000], "the queue bound alone, the fullscreen holding at its first read");
    assert.equal(clock.pending, 0, "and nothing is left armed for the rows that follow");
  });

  test("takes no selection at all on the recovery path", async () => {

    // Monitor recovery passes skipNativeFullscreen, which is the CSS-only path: no Fullscreen API call, so no reason to move the user's tab selection.
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, true, makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    assert.equal(timeline.includes("select"), false, "the recovery path never selects a tab");
    assert.ok(timeline.includes("styles"), "while the CSS styling it does own still ran");
    assert.deepEqual(clock.requested, [], "the CSS-only path arms no queue bound, and its fullscreen holding at its first read pays no settle pause");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("sends no Fullscreen API request and lowers nothing when the sequence is not native", async () => {

    /* Monitor recovery passes skipNativeFullscreen for a profile that uses the API. Every evaluate carries a user gesture, so what recovery lacks is the tab
     * selection a native sequence holds, and a request made without it cannot succeed. Sending one anyway would only lower the raised video out of the top
     * layer for the request's round trip, in the middle of the capture.
     */
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, true, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "styles", "verify" ], "the attempt is the styling and its verification alone, with no lowering and no request");
  });

  test("sends no Fullscreen API request on the recovery path for a profile that pairs a fullscreen button with the API", async () => {

    /* A profile whose only trigger is the API runs no trigger at all on the recovery path, so it never reaches the API branch. A profile that pairs a fullscreen
     * button with the API reaches it after the button and its wait, and the request, which cannot succeed without the tab selection only a native sequence
     * holds, stays unsent there too.
     */
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline), makeProfile({ fullscreenSelector: ".fs" }), SELECTOR_TYPE, true,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "lowering", "button:.fs", "wait", "styles", "verify" ], "the button and its wait run, and no request follows them");
  });

  test("takes no selection for a profile that does not use the Fullscreen API", async () => {

    // The complementary control: the profile field, not the recovery flag, is what decides here. A CSS-only profile has nothing to ask Chrome for.
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile({ useRequestFullscreen: false }), SELECTOR_TYPE, false,
      makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    assert.equal(timeline.includes("select"), false, "a CSS-only profile never selects a tab");
    assert.deepEqual(timeline, [ "styles", "verify" ], "and a profile with no native trigger pays no lowering round trip");
    assert.deepEqual(ceilings, [], "and never asks for a hold");
    assert.deepEqual(clock.requested, [], "its ledger is empty, the fullscreen holding at its first read");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("aborts the hold's signal at the entry's lapse, and styles the video through the styling-only sequence before the entry behind it begins", async (t) => {

    /* The hold stands for a selection executor busy past the entry's bound: it grants only when the row lets it, and at that turn it reads its signal as the
     * executor does. The lapse aborts that signal, so the late grant takes nothing, and the entry, its native sequence never started, styles its video itself
     * before the queue moves on to the entry behind it.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const timeline: string[] = [];
    const grant = Promise.withResolvers<undefined>();
    const signals: (AbortSignal | undefined)[] = [];

    let granted = 0;

    const lapsed = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(_page: Page, body: () => Promise<T>, context?: { signal?: AbortSignal }): Promise<T> => {

        signals.push(context?.signal);

        await grant.promise;

        context?.signal?.throwIfAborted();
        granted++;

        return body();
      }
    });

    const behind = ensureFullscreen(makePage([]), makeContext([]), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(_page: Page, body: () => Promise<T>): Promise<T> => {

        timeline.push("behind:select");

        return body();
      }
    });

    await settle();

    assert.equal(signals[0]?.aborted, false, "precondition: the hold carries the entry's signal, live while the bound runs");

    await drainClock(clock);
    await lapsed;
    await behind;

    assert.equal(signals[0].aborted, true, "the bound's lapse aborted the hold's signal");
    assert.deepEqual(timeline, [ "styles", "verify", "behind:select" ],
      "the lapsed entry styled its video with no native step, and the entry behind it took its hold only once that styling had ended");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["Fullscreen queue entry failed: %s."], "the lapse warns");

    grant.resolve(undefined);

    await settle();

    assert.equal(granted, 0, "and the late grant takes nothing");
  });

  test("styles the video through the styling-only sequence, with a debug line and no warning, when a login on screen refuses the native hold", async (t) => {

    // The refusal is the executor's answer while a login holds the shared window, so the tune keeps its styling, and the correction restores the native
    // fullscreen once the login ends.
    const debug = t.mock.method(LOG, "debug", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(): Promise<T> => {

        throw new LoginOnScreenError();
      }
    });

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "styles", "verify" ], "the video is styled with no native step");
    assert.deepEqual(debug.mock.calls.filter((call) => call.arguments[0] === "browser:video").map((call) => call.arguments[1]),
      ["A login is on screen, so the video is styled without its native fullscreen."], "the refusal logs its one debug line");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });

  test("runs no native sequence in a body that runs after the entry's lapse, the styling-only sequence having styled the video", async (t) => {

    // A hold whose select began just before the lapse runs its body all the same. The entry has already styled the video through the styling-only sequence, so
    // the body runs nothing, and the native and the styling-only sequences never run on one page at once.
    t.mock.method(LOG, "warn", () => undefined);

    const clock = new TestClock();
    const timeline: string[] = [];
    const grant = Promise.withResolvers<undefined>();

    const lapsed = ensureFullscreen(makePage(timeline), makeContext(timeline), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(_page: Page, body: () => Promise<T>): Promise<T> => {

        await grant.promise;

        return body();
      }
    });

    await drainClock(clock);
    await lapsed;

    assert.deepEqual(timeline, [ "styles", "verify" ], "precondition: the lapsed entry ran the styling-only sequence");

    grant.resolve(undefined);

    await drainClock(clock);

    assert.deepEqual(timeline, [ "styles", "verify" ], "and the late body ran no native step");
  });

  test("leaves a started native sequence to finish inside its hold when the entry's bound lapses mid-sequence, with no styling-only sequence beside it", async (t) => {

    /* The native read is held past the entry's bound, so the bound lapses with the sequence started and still in flight. The entry's caller hears the lapse and
     * the queue moves on, while the sequence finishes inside its own hold: only an entry whose sequence never started styles its video through the styling-only
     * sequence, so that sequence never runs on a page a native sequence is still working on. The timeline is read as the caller hears the lapse and again once
     * the held read is let go, so a styling-only sequence shows whether it ran beside the held read or after it.
     */
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const timeline: string[] = [];
    const native = Promise.withResolvers<undefined>();

    const lapsed = ensureFullscreen(makePage(timeline), makeContext(timeline, { held: { native: native.promise } }), makeProfile(), SELECTOR_TYPE, false,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await lapsed;

    const atLapse = [...timeline];

    native.resolve(undefined);

    await drainClock(clock);

    assert.deepEqual(atLapse, [ "select", "lowering", "trigger", "styles", "verify", "native" ],
      "the caller hears the lapse with the sequence held at its native read, and no styling-only step has run beside it");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["Fullscreen queue entry failed: %s."], "the lapse warns");
    assert.deepEqual(timeline, [ "select", "lowering", "trigger", "styles", "verify", "native", "release" ],
      "and the sequence ends inside its hold with no styling-only sequence after it on the page");
  });

  test("warns with the styling's own error when an entry that never started its sequence fails its styling, resolving its caller and running the next", async (t) => {

    /* A login refuses the hold, so the entry styles its video through the styling-only sequence, and the page refuses that styling. The entry warns with the
     * styling's own error and its caller goes on, so the tune keeps recording, and the queue chains on an entry that holds no failure for the entry behind it to
     * inherit. The caller's resolution reads the warning already given, so a caller that stops waiting on its own entry fails here.
     */
    t.mock.method(LOG, "debug", () => undefined);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const timeline: string[] = [];
    const behind: string[] = [];
    const failure = new Error("Execution context was destroyed.");

    const refused = ensureFullscreen(makePage(timeline), makeContext(timeline, { rejects: { styles: failure } }), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(): Promise<T> => {

        throw new LoginOnScreenError();
      }
    });
    const resolution = assert.doesNotReject(refused.then(() => assert.equal(warn.mock.calls.length, 1, "the caller resolves only once its entry has warned")),
      "the refused entry's caller resolves, so the tune keeps recording");
    const queued = ensureFullscreen(makePage(behind), makeContext(behind), makeProfile(), SELECTOR_TYPE, false, makeDeps(behind, [], clock));

    await drainClock(clock);
    await resolution;
    await assert.doesNotReject(queued, "the entry behind it is not handed that failure");

    assert.deepEqual(timeline, ["styles"], "precondition: the refused entry's styling-only sequence stopped at the styling the page refused");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Fullscreen queue entry failed: %s.", formatError(failure) ]],
      "the entry warns once, naming the styling's own error");
    assert.deepEqual(behind, [ "select", "lowering", "trigger", "styles", "verify", "native", "release" ], "and the entry behind it ran its hold and its sequence");
  });

  test("warns for the lapse and again for the styling when an entry lapsed before its turn fails its styling-only sequence, and resolves its caller", async (t) => {

    // The hold stands for a selection executor busy past the entry's bound, so the entry lapses with its sequence never started, and the page then refuses the
    // styling-only sequence the entry runs instead. Each failure warns with the entry's one line, and the caller goes on.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const clock = new TestClock();
    const timeline: string[] = [];
    const grant = Promise.withResolvers<undefined>();
    const failure = new Error("Execution context was destroyed.");

    const lapsed = ensureFullscreen(makePage(timeline), makeContext(timeline, { rejects: { styles: failure } }), makeProfile(), SELECTOR_TYPE, false, {

      clock,
      withTabSelected: async <T>(_page: Page, body: () => Promise<T>, context?: { signal?: AbortSignal }): Promise<T> => {

        await grant.promise;

        context?.signal?.throwIfAborted();

        return body();
      }
    });
    const resolution = assert.doesNotReject(lapsed, "the caller resolves, so the tune keeps recording");

    await drainClock(clock);
    await resolution;

    assert.deepEqual(timeline, ["styles"], "precondition: the lapsed entry's styling-only sequence stopped at the styling the page refused");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [

      [ "Fullscreen queue entry failed: %s.", formatError(new Error("Fullscreen queue entry timed out.")) ],
      [ "Fullscreen queue entry failed: %s.", formatError(failure) ]
    ], "the entry warns for the lapse, then for the styling's own error");

    grant.resolve(undefined);

    await settle();
  });

  for(const { entry, followedBy, name, profile } of NATIVE_TRIGGERS) {

    test("lowers the video directly before " + name + " and raises it as soon as that trigger has settled", async () => {

      /* Every native trigger meets the video outside the top layer: the browser refuses a fullscreen request on a showing popover, and a video raised over the
       * page would take a click meant for the site's own control. The styling that raises the video again follows the trigger, so the raise lands above any
       * element the trigger made fullscreen, and a button's click or a key's press, which return before that fullscreen lands, are followed by the page's
       * wait for it first.
       */
      const clock = new TestClock();
      const timeline: string[] = [];

      const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline), makeProfile(profile), SELECTOR_TYPE, false,
        makeDeps(timeline, [], clock));

      await drainClock(clock);
      await run;

      const trigger = timeline.indexOf(entry);

      assert.ok(trigger > 0, "the trigger ran");
      assert.equal(timeline[trigger - 1], "lowering", "directly after the lowering");
      assert.deepEqual(timeline.slice(trigger + 1, trigger + 2 + followedBy.length), [ ...followedBy, "styles" ],
        "and before the styling that raises the video again, with only the trigger's own wait between them");
      assert.equal(timeline.filter((step) => (step === "lowering")).length, 1, "one lowering for the one attempt");
    });
  }

  /* A timeline shows only that the read before the triggers ran, and that read lowers the video only for a trigger that will run, so each of these rows replays
   * it against a raised video with nothing in the tab fullscreen. The API's lowering is read by the replay of its request, which meets the video lowered.
   */
  for(const { name, profile } of NATIVE_TRIGGERS.filter(({ entry }) => (entry !== "trigger"))) {

    test("lowers a raised video out of the top layer before " + name + " when nothing in the tab is fullscreen", async () => {

      const clock = new TestClock();
      const timeline: string[] = [];
      const captured: CapturedCallback[] = [];

      const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { captured }), makeProfile(profile), SELECTOR_TYPE, false,
        makeDeps(timeline, [], clock));

      await drainClock(clock);
      await run;

      const read = firstOf(captured.filter(({ entry }) => (entry === "lowering")), "read before the triggers");

      withDocument(REPLAY_FIXTURE, (window) => {

        const { topLayer, video } = raiseReplayVideo(window);

        assert.equal(read.callback(...read.args), false, "the read finds no fullscreen element");
        assert.equal(video.hasAttribute("popover"), false, "and the video loses its popover attribute");
        assertTopLayerShowing(topLayer, [], "and its place in the top layer, so the trigger meets it lowered");
      });
    });
  }

  /* Every trigger but the key goes out whatever the tab shows, so the read lowers the video for it whatever fullscreen state it finds: a retry after an earlier
   * trigger's fullscreen meets the video raised above that fullscreen element. The button's click still has to reach the site's own control rather than the
   * video, and the API's request has to meet the video lowered for the browser's fullscreen element ready check to accept it. Replaying the captured read
   * against a fixture whose container is fullscreen is what tells this lowering apart from one that, like the key's, holds off while anything in the tab is
   * fullscreen.
   */
  for(const { name, profile } of NATIVE_TRIGGERS.filter(({ entry }) => (entry !== "type:f"))) {

    test("lowers a raised video out of the top layer before " + name + " while the video's document already shows a fullscreen element", async () => {

      const clock = new TestClock();
      const timeline: string[] = [];
      const captured: CapturedCallback[] = [];

      const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { captured, fullscreen: true }),
        makeProfile(profile), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

      await drainClock(clock);
      await run;

      const read = firstOf(captured.filter(({ entry }) => (entry === "lowering")), "read before the triggers");

      withDocument(REPLAY_FIXTURE, (window) => {

        const { topLayer, video } = raiseReplayVideo(window);
        const container = window.document.getElementById("c");

        assert.ok(container, "the fixture holds the container");

        topLayer.fullscreenElement = container;

        assert.equal(read.callback(...read.args), true, "the read finds the fullscreen element");
        assert.equal(video.hasAttribute("popover"), false, "and the video still loses its popover attribute");
        assertTopLayerShowing(topLayer, [], "and its place in the top layer, so the trigger meets it lowered");
      });
    });
  }

  test("escalates inside the SAME selection when the attempts never verify", async () => {

    /* The escalation is the longest a sequence can run - every simple attempt, the activation clicks, the final trigger, the styling at important priority, and
     * a final pair of reads. All of it is one hold: releasing between the attempts and the escalation would hand the user their tab back and take it again
     * mid-sequence, and would leave the escalation's own Fullscreen API call running against a tab Chrome does not treat as selected.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: false }), makeProfile(), SELECTOR_TYPE, false,
      makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    assert.equal(timeline.filter((entry) => entry === "select").length, 1, "exactly one selection covers the escalation");
    assert.equal(timeline[0], "select", "taken before the first attempt");
    assert.equal(timeline.at(-1), "release", "and given back only at the very end");

    const escalation = timeline.indexOf("styles:important");

    assert.ok(escalation > 0, "the escalation ran");
    assert.ok(timeline.lastIndexOf("click") < escalation, "the activation click precedes the important styling");
    assert.deepEqual(timeline.slice(escalation - 2, escalation), [ "lowering", "trigger" ], "and so does the final trigger, so the raise follows the request");
    assert.ok(timeline.lastIndexOf("verify") > escalation, "and the final verification follows it, still inside the hold");
    assert.deepEqual(timeline.filter((entry) => entry.startsWith("type:")), [], "and the escalation sends no keypress for a profile that carries no key");

    /* The whole ladder as a list of windows: the queue bound, then each attempt's settle pause, the retry pause between attempts, the activation pause every
     * retry and the escalation pay, and the escalation's own final settle. One pause left on real time drops its entry and this comparison fails.
     */
    assert.deepEqual(clock.requested, [ 10000, 200, 500, 100, 200, 500, 100, 200, 100, 200 ],
      "every pause the escalation walks through is registered on the injected clock, in order");
    assert.equal(clock.pending, 0, "and the escalation leaves nothing armed");
  });

  test("the escalation presses no key for a profile without one", async () => {

    /* A profile with no fullscreenKey has keyboard fullscreen turned off, and the escalation honors that rather than typing "f" on its own behalf. The row
     * above is the same reading on the native path; this one is the CSS-only path, where the escalation is all that could send a keystroke.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: false }), makeProfile({ useRequestFullscreen: false }), SELECTOR_TYPE, false,
      makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    assert.ok(timeline.includes("styles:important"), "the sequence escalated");
    assert.deepEqual(timeline.filter((entry) => entry.startsWith("type:")), [], "and no keypress reached the page");
    assert.deepEqual(clock.requested, [ 200, 500, 200, 500, 200, 200 ],
      "the CSS-only escalation pays the settle and retry pauses and none of the activation ones");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("a profile that carries a key types it on every attempt that finds nothing fullscreen, and never in the escalation", async () => {

    // The complement, so the row above reads as a policy the profile sets rather than a keypress the sequence lost: triggerFullscreen sends the key on each
    // simple retry whose guard finds nothing fullscreen, here all of them, and the escalation adds none.
    const clock = new TestClock();
    const timeline: string[] = [];
    const ceilings: (number | undefined)[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: false }), makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, ceilings, clock));

    await drainClock(clock);
    await run;

    const keypresses = timeline.flatMap((entry, index) => ((entry === "type:f") ? [index] : []));

    assert.equal(keypresses.length, 3, "one keypress per simple retry");
    assert.ok(keypresses.every((index) => (timeline[index + 1] === "wait")), "each followed by the page's wait for the fullscreen it starts");
    assert.ok(timeline.lastIndexOf("type:f") < timeline.indexOf("styles:important"), "every keypress precedes the escalation");
    assert.deepEqual(clock.requested, [ 200, 500, 200, 500, 200, 200 ], "the key's wait runs in the page, so it adds no window to the ladder's ledger");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("sends no key while the video's document already shows a fullscreen element", async () => {

    // Common players toggle fullscreen on their key, so a retry or a monitor recovery that sent it to a player already fullscreen would take that player out.
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { fullscreen: true }), makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "top", "lowering", "styles", "verify" ], "the attempt reads the tab and styles the video, and types no key and waits on nothing");
  });

  test("sends no key while the page's main frame shows a fullscreen element", async () => {

    /* Every fullscreen in the tab shows on the top document, while one made on the top page never reaches the frame the video sits in, so the frame's own read
     * finds nothing and the guard has the main frame's read to go on. A key held back is a trigger that will not run, so replaying the read before the triggers
     * against a raised video whose own document shows nothing fullscreen is what shows the video kept in the top layer rather than lowered for no trigger.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const captured: CapturedCallback[] = [];

    const run = ensureFullscreen(makePage(timeline, { topFullscreen: true }), makeContext(timeline, { captured }),
      makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "top", "lowering", "styles", "verify" ], "the main frame's fullscreen holds the key back");

    const read = firstOf(captured.filter(({ entry }) => (entry === "lowering")), "read before the triggers");

    withDocument(REPLAY_FIXTURE, (window) => {

      const { topLayer, video } = raiseReplayVideo(window);

      assert.equal(read.callback(...read.args), false, "the read finds no fullscreen element in the video's own document");
      assert.equal(video.hasAttribute("popover"), true, "and the video keeps its popover attribute");
      assertTopLayerShowing(topLayer, [video], "and its place in the top layer");
    });
  });

  test("reads no main frame when the video sits in the page itself", async () => {

    /* The page double here answers its evaluate through the context double's needle table, and a read of the main frame carries none of its needles, so a
     * sequence that read the main frame for a video already in it would throw rather than pass.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const page = Object.assign(makePage(timeline), makeContext(timeline));

    const run = ensureFullscreen(page, page, makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }), SELECTOR_TYPE, false,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "lowering", "type:f", "wait", "styles", "verify" ], "the guard reads the video's document alone, which is the top one");
  });

  test("sends the key after a fullscreen button whose wait finds no fullscreen element", async () => {

    /* The guard reads the last state the video's document showed. The read before the triggers found a fullscreen element here, and the button's wait found
     * none once the click had run, so the key goes out on the wait's reading.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const waits: FullscreenWait[] = [{ fullscreen: false, ms: 40, tag: "change" }];

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { fullscreen: true, waits }),
      makeProfile({ fullscreenKey: "f", fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "top", "lowering", "button:.fs", "wait", "type:f", "wait", "styles", "verify" ],
      "the button and its wait, then the key and its own, then the styling");
  });

  test("waits for the button's fullscreen in the page rather than pausing on the clock", async () => {

    // The wait answers as soon as the click's fullscreen lands, and the verification read taken at once finds it holding, so the ladder asks the clock for no
    // window at all.
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline), makeProfile({ fullscreenSelector: ".fs", useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "lowering", "button:.fs", "wait", "styles", "verify" ], "the click is followed by the page's wait");
    assert.deepEqual(clock.requested, [], "and the ledger is empty, with no pause after the click and none before a verification that held");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("releases the handle the fullscreen button's lookup answers, because the lookup only tests that the button is there", async () => {

    // The handle names an element of the page for as long as it is held, and the sequence reads no more from it than that the lookup found one.
    const clock = new TestClock();
    const timeline: string[] = [];
    const buttonHandle = makeButtonHandle();

    const run = ensureFullscreen(makePage(timeline, { button: true, buttonHandle }), makeContext(timeline),
      makeProfile({ fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.ok(timeline.includes("button:.fs"), "the lookup found the button, and the sequence clicked it");
    assert.equal(buttonHandle.disposals, 1, "and the handle the lookup answered was disposed once");
  });

  test("hands each wait the fullscreen state read before its trigger, and the landing bound", async () => {

    /* The wait answers at once when the state it finds differs from the read it is handed, so a wrong read there answers already after every trigger and the
     * raise goes ahead with no wait at all. The button's wait is handed the read before the triggers, here a fullscreen element, and the key's the state the
     * button's wait found, here none once the click had run.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const captured: CapturedCallback[] = [];

    const run = ensureFullscreen(makePage(timeline, { button: true }),
      makeContext(timeline, { captured, fullscreen: true, waits: [{ fullscreen: false, ms: 40, tag: "change" }] }),
      makeProfile({ fullscreenKey: "f", fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(captured.filter(({ entry }) => (entry === "wait")).map(({ args }) => args), [ [ true, LANDING_BOUND_MS ], [ false, LANDING_BOUND_MS ] ],
      "the button's wait is handed the read before the triggers and the key's the button wait's answer, each with the landing bound");
  });

  test("logs each wait's outcome at debug, naming the trigger it followed, how it answered, and how long it took", async (t) => {

    const clock = new TestClock();
    const timeline: string[] = [];
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "debug", logger.debug);

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { waits: [ UNANSWERED_WAIT, { fullscreen: true, ms: 40, tag: "change" } ] }),
      makeProfile({ fullscreenKey: "f", fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    const message = "The wait after the fullscreen %s answered %s in %sms.";

    assert.deepEqual(lines().filter((line) => (line.message === message)), [

      { args: [ "button", "bound", UNANSWERED_WAIT.ms ], category: "browser:video", level: "debug", message },
      { args: [ "key", "change", 40 ], category: "browser:video", level: "debug", message }
    ], "a line for the button's wait and one for the key's, under browser:video");
  });

  test("a stream that ends during the button's wait ends the sequence there, with no key typed", async () => {

    // The wait rethrows the abort rather than reading it as a wait that ran to its bound, because a key typed after it would reach a page whose stream has ended.
    const clock = new TestClock();
    const timeline: string[] = [];
    const abort = new EvaluateAbortError();

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { waits: [abort] }),
      makeProfile({ fullscreenKey: "f", fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));
    const rejection = assert.rejects(run, (error: unknown): boolean => (error === abort), "the sequence rejects with the abort itself");

    await drainClock(clock);
    await rejection;

    assert.deepEqual(timeline, [ "top", "lowering", "button:.fs", "wait" ], "and stops at the wait, with no key, no second wait, and no styling");
  });

  test("a stream that ends before the key press stops the press before it reaches the page", async () => {

    /* The key press waits under the stream's bound like every other call the sequence makes into the page, so a stream that has ended stops it at once rather
     * than handing a keystroke to a page that may have stopped answering. The read before the triggers answers before the stream ends, which leaves the press the
     * first bounded call to meet the abort, on the CSS-only path whose sequence has no catch of its own.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const controller = new AbortController();
    const streamId = "fullscreen-key-stream";

    registerAbortController(streamId, controller);

    try {

      const page = makeStreamEndingPage(timeline, controller);

      await runWithStreamContext({ streamId }, async () => {

        await assert.rejects(ensureFullscreen(page, page, makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }), SELECTOR_TYPE, false,
          makeDeps(timeline, [], clock)), EvaluateAbortError, "the sequence rejects with the stream's abort");
      });

      assert.deepEqual(timeline, ["lowering"], "the read before the triggers answered, and no key press followed it");
    } finally {

      unregisterAbortController(streamId);
    }
  });

  /* A wait that cannot run, its context destroyed by a navigation or its frame detached, is logged and read as one that reached its bound with nothing changed,
   * so the key's guard reads the state found before the button's click. A row for each state that read can find tells that fallback apart from a failed wait
   * read always as fullscreen, or always as not.
   */
  for(const { found, fullscreen, steps } of [

    { found: "nothing fullscreen", fullscreen: false, steps: [ "top", "lowering", "button:.fs", "wait", "type:f", "wait", "styles", "verify" ] },
    { found: "a fullscreen element", fullscreen: true, steps: [ "top", "lowering", "button:.fs", "wait", "styles", "verify" ] }
  ]) {

    test("a wait that cannot run is logged, and the key's guard reads the state found before the click, here " + found, async (t) => {

      const clock = new TestClock();
      const timeline: string[] = [];
      const failure = new Error("Execution context was destroyed.");
      const { lines, logger } = capturingLog();

      t.mock.method(LOG, "debug", logger.debug);

      const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline, { fullscreen, waits: [failure] }),
        makeProfile({ fullscreenKey: "f", fullscreenSelector: ".fs", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

      await drainClock(clock);
      await run;

      const message = "The wait after the fullscreen %s could not run, so it is read as reaching its bound: %s.";

      assert.deepEqual(lines().filter((line) => (line.message === message)), [{ args: [ "button", formatError(failure) ], category: "browser:video", level: "debug",
        message }], "the button's wait logs that it could not run");
      assert.deepEqual(timeline, steps, "and the key goes out only on a read before the click that found nothing fullscreen");
    });
  }

  test("keeps a raised video in the top layer when the key is the only trigger and the video's document is already fullscreen", async () => {

    /* The read before the triggers lowers the video only for a trigger that will run, so a video the guard spares the key keeps its place above the player's
     * fullscreen element rather than dropping out of the top layer for a round trip. Replaying the captured read against a fixture whose container is
     * fullscreen and whose video is raised is what shows the attribute kept.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const captured: CapturedCallback[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { captured, fullscreen: true }),
      makeProfile({ fullscreenKey: "f", useRequestFullscreen: false }), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    const read = firstOf(captured.filter(({ entry }) => (entry === "lowering")), "read before the triggers");

    withDocument(REPLAY_FIXTURE, (window) => {

      const { topLayer, video } = raiseReplayVideo(window);
      const container = window.document.getElementById("c");

      assert.ok(container, "the fixture holds the container");

      topLayer.fullscreenElement = container;

      assert.equal(read.callback(...read.args), true, "the read finds the fullscreen element");
      assert.equal(video.hasAttribute("popover"), true, "and the video keeps its popover attribute");
      assertTopLayerShowing(topLayer, [video], "and its place in the top layer");
    });
  });

  test("the Fullscreen API request meets a raised video lowered, and the raise that follows leaves the fullscreen video bare", async () => {

    /* The retry this exists for: an attempt whose request the browser refused still raised the video, so the next attempt's request meets a showing popover,
     * which the browser's fullscreen element ready check refuses whatever activation the request carries - the evaluate's own user gesture, and on a retry the
     * click's beside it. The lowering removes the attribute, which hides the popover and leaves no hidden one behind, since a hidden element that carries it
     * renders as display: none even once it is the fullscreen element. Replaying one attempt's captured steps against a fixture whose video an earlier attempt
     * raised is what shows the request meeting the video lowered.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const captured: CapturedCallback[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { captured }), makeProfile(), SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    const steps = captured.filter(({ entry }) => [ "lowering", "styles", "trigger" ].includes(entry));

    assert.deepEqual(steps.map(({ entry }) => entry), [ "lowering", "trigger", "styles" ], "the attempt lowers, requests, and raises, in that order");

    withDocument(REPLAY_FIXTURE, (window) => {

      const { topLayer, video } = raiseReplayVideo(window);

      for(const { args, callback } of steps) {

        void callback(...args);
      }

      const request = firstOf(topLayer.calls.filter(({ method }) => method === "requestFullscreen"), "fullscreen request");

      assert.equal(request.hadPopoverAttribute, false, "the request meets the video with no popover attribute");
      assert.equal(request.showing, false, "and outside the top layer, so the ready check passes");
      assert.ok(Object.is(topLayer.fullscreenElement, video), "the video becomes the fullscreen element");
      assert.equal(video.hasAttribute("popover"), false, "and the raise that follows leaves it without the attribute it would render as nothing with");
      assertTopLayerShowing(topLayer, [], "and shows no popover over its own fullscreen");
    });
  });

  test("the escalation re-applies the styling at important priority and writes nothing beside the video", async () => {

    /* The escalation answers a site whose own styling overrides the ordinary pass, which important priority outranks. The top layer has already freed the video
     * from every ancestor that could trap or cover it, so nothing beside the video is written. Replaying the escalation's captured pass against a fixture is
     * what shows the priority on the video beside the container and the sibling overlay left exactly as the site authored them.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const captured: CapturedCallback[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { captured, verified: false }), makeProfile({ useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.equal(captured.filter(({ entry }) => entry === "styles").length, 3, "each attempt ran the ordinary pass");

    const escalation = firstOf(captured.filter(({ entry }) => entry === "styles:important"), "important styling pass");

    const fixture = "<div id=\"c\" style=\"transform:scale(0.5)\"><video id=\"v\"></video><div id=\"s\" style=\"position:absolute\"></div></div>";

    withDocument(fixture, (window) => {

      const container = window.document.getElementById("c");
      const sibling = window.document.getElementById("s");
      const video = window.document.getElementById("v");

      assert.ok(container && sibling && video, "the fixture holds the container, the sibling overlay, and the video");

      seedVideoSelector(window, video);

      const topLayer = installTopLayerShim(window, [video]);

      escalation.callback(...escalation.args);

      assert.equal((video as unknown as HTMLElement).style.getPropertyPriority("transform"), "important", "the video's styling carries important priority");
      assertTopLayerShowing(topLayer, [video], "and the video is raised");
      assert.equal(container.getAttribute("style"), "transform:scale(0.5)", "while the container keeps the transform the site gave it");
      assert.equal(sibling.getAttribute("style"), "position:absolute", "and the sibling overlay stays shown, as authored");
    });
  });

  test("the escalation reads native fullscreen once its own check verifies, and logs its success", async (t) => {

    /* Each simple attempt fails its dimension check taken at once and the one after the pause, and the escalation's first check passes, so the sequence goes on
     * to read native fullscreen after the styling at important priority and, finding it active, logs the escalation's success. A sequence whose checks never
     * verify ends at the escalation's warning before that read, which is why the script answers the escalation's check apart from the attempts'.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "debug", logger.debug);

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: [ false, false, false, false, false, false, true ] }), makeProfile(),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    const message = "Fullscreen succeeded after the styling was re-applied at important priority.";

    assert.deepEqual(timeline.slice(timeline.indexOf("styles:important")), [ "styles:important", "verify", "native", "release" ],
      "the escalation's styling is followed by its check and its native read, inside the hold");
    assert.deepEqual(lines().filter((line) => (line.message === message)), [{ args: [], category: "browser:video", level: "debug", message }],
      "and the escalation logs its success under browser:video");
  });

  test("pays the settle pause and succeeds with no retry when the fullscreen holds only after it", async () => {

    // The check taken at once finds the video short of the viewport, so the attempt pauses and checks again as it always has, and that check passing is the
    // attempt's success.
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: [ false, true ] }), makeProfile({ useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "styles", "verify", "verify" ], "one attempt: the styling, the check at once and the check after the pause");
    assert.deepEqual(clock.requested, [200], "and the ledger holds the settle pause alone, with no retry pause");
  });

  test("pays the settle pause and succeeds with no retry when native fullscreen is active only after it", async () => {

    // On the native path the video can fill the viewport before the document's fullscreen is active, so the read taken at once finds the fullscreen not yet
    // holding, and the attempt pauses and reads the video's fill and the document's fullscreen again.
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { nativeActive: [ false, true ] }), makeProfile(), SELECTOR_TYPE, false,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "select", "lowering", "trigger", "styles", "verify", "native", "verify", "native", "release" ],
      "one attempt: the reads at once, then the reads after the pause");
    assert.deepEqual(clock.requested, [ 10000, 200 ], "and the ledger holds the queue bound and the settle pause, with no retry pause");
  });

  test("walks the whole ladder to its warning, paying every pause, when the fullscreen never holds", async (t) => {

    // A fullscreen that never holds reads twice at each verification, once at once and once after the pause, and every retry, the escalation and the warning
    // come from the reads after the pauses, which the ladder pays in full.
    const clock = new TestClock();
    const timeline: string[] = [];
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "warn", logger.warn);

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: false }), makeProfile({ useRequestFullscreen: false }), SELECTOR_TYPE, false,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.equal(timeline.filter((entry) => entry === "verify").length, 8, "a check at once and one after the pause, at each attempt and at the escalation");
    assert.deepEqual(clock.requested, [ 200, 500, 200, 500, 200, 200 ], "every settle and retry pause, in order");
    assert.deepEqual(lines().map((line) => line.message),
      ["Fullscreen could not be verified, even after forcing the fullscreen styling. The video may not fill the captured picture."], "and the ladder's warning");
  });
});

/* Level 2 is the one escalation that waits outside the fullscreen ladder: it reloads the video source and then waits for the video it reset to be ready to play,
 * for at most the Source Reload Delay, before the play recovery restarts it. The wait runs on the clock ensurePlayback is handed, so each row reads when
 * playback restarted from the reading the context double stamps on the play recovery, and the waits it asked for off the clock's ledger.
 */
describe("the wait after a level-2 source reload", () => {

  test("restarts playback at the first read that finds the reloaded video ready to play, and leaves nothing armed", async () => {

    const run = await runSourceReload({ readyStates: [ 0, 1, 2, 3 ] });

    assert.deepEqual(run.timeline.filter((entry) => [ "play", "ready", "reload" ].includes(entry)), [ "reload", "ready", "ready", "ready", "ready", "play" ],
      "the reload is followed by a read on each cadence until the video reads ready, and then by the play recovery");
    assert.deepEqual(run.playedAt, [300], "playback restarts at the read that finds the video ready, 300 ms after the reload");
    assert.deepEqual(run.requested, [ 2000, 2000, 100, 1900, 100, 1800, 100, 1700 ], "the ledger is the bound and then each read's own bound, the time the " +
      "wait has left, with the cadence between reads, the ladder's fullscreen holding at its first read and so paying no settle pause");
    assert.equal(run.endedAt, 300, "and the bound is cancelled once the wait ends, so nothing comes due past the play at 300");
  });

  test("restarts playback at the Source Reload Delay for a video that never reads ready", async () => {

    const run = await runSourceReload();

    assert.deepEqual(run.playedAt, [CONFIG.playback.sourceReloadDelay], "playback restarts once the setting's figure has passed");
    assert.deepEqual(run.requested, neverReadyLedger(CONFIG.playback.sourceReloadDelay), "after a read on each cadence the bound had not yet ended");
    assert.equal(run.endedAt, CONFIG.playback.sourceReloadDelay, "and nothing comes due past it, the ladder's fullscreen holding at its first read");
  });

  test("restarts playback at the Source Reload Delay when the page never answers a read of the reloaded video", async () => {

    // The first read's bound is the whole time the wait has left, on the wait's own clock, so a read a hung page never answers ends at the figure.
    const run = await runSourceReload({ held: { ready: new Promise<never>(() => undefined) } });

    assert.equal(run.timeline.filter((entry) => (entry === "ready")).length, 1, "precondition: the page never answered the first read");
    assert.deepEqual(run.playedAt, [CONFIG.playback.sourceReloadDelay], "playback restarts once the setting's figure has passed");
    assert.deepEqual(run.requested, [ CONFIG.playback.sourceReloadDelay, CONFIG.playback.sourceReloadDelay ], "the ledger is the wait's bound and the read's");
    assert.equal(run.endedAt, CONFIG.playback.sourceReloadDelay, "and nothing comes due past the figure");
  });

  test("restarts playback at the Source Reload Delay when the page answers a read and never answers the next", async () => {

    // A read after the first is bounded by the time the wait has left, the figure less the first read's cadence, so a read a hung page never answers late in the
    // wait still ends at the figure rather than a whole figure after it started.
    const run = await runSourceReload({ readyStates: [ 0, new Promise<never>(() => undefined) ] });

    assert.equal(run.timeline.filter((entry) => (entry === "ready")).length, 2, "precondition: the page answered the first read and never the second");
    assert.deepEqual(run.playedAt, [CONFIG.playback.sourceReloadDelay], "playback restarts once the setting's figure has passed");
    assert.deepEqual(run.requested, [ 2000, 2000, 100, 1900 ], "the ledger is the wait's bound, the first read's, the cadence, and the second read's, the time " +
      "the wait has left");
    assert.equal(run.endedAt, CONFIG.playback.sourceReloadDelay, "and nothing comes due past the figure");
  });

  /* A stream that stops while a level-2 recovery runs ends the recovery where the stop lands. Each row stops the stream inside one step, in the order termination
   * runs it, the controller aborted and then unregistered, so a step looking the signal up afresh would find none: the reload and the play recovery are left
   * unanswered so the stop lands inside their calls, and the wait's reloaded video never reads ready so the stop lands in the cadence sleep after its first read.
   */
  for(const { during, held, readyStates, stopsAt } of [

    { during: "the source reload", held: "reload", readyStates: [], stopsAt: "reload" },
    { during: "the wait after it", held: null, readyStates: [], stopsAt: "ready" },
    { during: "the play recovery", held: "play", readyStates: [3], stopsAt: "play" }
  ]) {

    test("sends nothing to the page once the stream stops during " + during, async () => {

      const clock = new TestClock();
      const controller = new AbortController();
      const streamId = "source-reload-stop";
      const timeline: string[] = [];

      registerAbortController(streamId, controller);

      try {

        const context = makeContext(timeline, { held: held ? { [held]: new Promise<never>(() => undefined) } : {}, readyStates: [...readyStates] });
        const run = runWithStreamContext({ streamId }, async () => ensurePlayback(makePage(timeline), context, makeProfile({ useRequestFullscreen: false }),
          { clock, recoveryLevel: 2 }));

        await settleUntil(() => timeline.includes(stopsAt), { description: "the recovery to reach " + during });

        controller.abort();
        unregisterAbortController(streamId);

        const atStop = [...timeline];

        await drainClock(clock);
        await run;

        assert.equal(atStop.at(-1), stopsAt, "precondition: the stream stopped during " + during);
        assert.deepEqual(timeline, atStop, "and nothing reached the page after the stop");
      } finally {

        unregisterAbortController(streamId);
      }
    });
  }

  test("counts a read that fails as not ready, restarting playback at the bound", async () => {

    const run = await runSourceReload({ rejects: { ready: new Error("Execution context was destroyed.") } });

    assert.ok(run.timeline.filter((entry) => (entry === "ready")).length > 1, "the wait reads again after a read that failed");
    assert.deepEqual(run.playedAt, [CONFIG.playback.sourceReloadDelay], "and playback restarts at the setting's figure");
  });

  test("bounds the wait at the setting's figure: a Source Reload Delay of 500 restarts playback at 500", async () => {

    const run = await runUnderReloadDelay(500);

    assert.deepEqual(run.playedAt, [500], "playback restarts at the configured figure");
    assert.deepEqual(run.requested, neverReadyLedger(500), "the ledger opens with that figure's bound and then the cadence");
  });

  test("ends a wait whose figure falls between reads on the bound itself, rather than at the read after it", async () => {

    // The poll checks its ceiling only after a read, so a figure off the cadence reads on to the next read unless the bound's signal ends the sleep before it.
    const run = await runUnderReloadDelay(550);

    assert.deepEqual(run.playedAt, [550], "playback restarts at the configured figure");
    assert.deepEqual(run.requested, neverReadyLedger(550), "with no read after the bound");
  });

  test("reads the video the reload reset through the selection, which keeps it while another video on the page stays ready", async () => {

    /* A profile that selects a ready video keeps the video it chose through the reset, answering none while that video reads below ready, so the read follows
     * the video the reload reset rather than the other video still ready. Replaying the recovery's captured reload and readiness read with production's own
     * selection against a page where another video stands beside the reset one, each ready before the reload, is what shows it. The reset restores the video's
     * source inside the reload, so the selection never reads the reset video as one its player emptied.
     */
    const captured: CapturedCallback[] = [];

    await runSourceReload({ captured, profile: { selectReadyVideo: true }, readyStates: [3] });

    const reload = firstOf(captured.filter(({ entry }) => (entry === "reload")), "source reload");
    const read = firstOf(captured.filter(({ entry }) => (entry === "ready")), "readiness read");
    const selection = await registeredScript(injectVideoSelector);

    assert.deepEqual([ reload.args, read.args ], [ ["selectReadyVideo"], ["selectReadyVideo"] ], "precondition: the reload and the read take the profile's selection");

    withDocument(RELOAD_FIXTURE, (window) => {

      const states = standReloadFixture(window);

      selection();

      assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "precondition: the selection chooses the first video reading ready");

      reload.callback(...reload.args);

      assert.equal(read.callback(...read.args), -1, "the read answers -1 while the reset video reads below ready");
      assert.equal(selectedVideoId(window, "selectReadyVideo"), null, "the selection answering none for its choice, the other video ready beside it");
      assert.equal(window.document.getElementById("a")?.getAttribute("src"), "https://cdn.test/a.m3u8", "the reset having restored the video's source");

      states.set("a", 3);

      assert.equal(read.callback(...read.args), 3, "and answers the reset video's state once it readies");
      assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "the same video the reload reset");
    });
  });

  test("writes no src attribute on a video that lacks one, so a video playing from a source child keeps its source through each reload", async () => {

    /* A player sourced by a source child carries no src attribute of its own. The reload writes none, because load() alone selects again from the child, so a page
     * observing its attributes sees nothing, and the selection keeps the video through the reset, answering none until it reads ready. Replaying the recovery's
     * captured reload twice with production's own selection holds a second reload of the same video as well.
     */
    const captured: CapturedCallback[] = [];

    await runSourceReload({ captured, profile: { selectReadyVideo: true }, readyStates: [3] });

    const reload = firstOf(captured.filter(({ entry }) => (entry === "reload")), "source reload");
    const selection = await registeredScript(injectVideoSelector);

    withDocument(RELOAD_FIXTURE, (window) => {

      const states = standReloadFixture(window);
      const video = window.document.getElementById("a");

      video?.removeAttribute("src");
      video?.insertAdjacentHTML("beforeend", "<source src=\"https://cdn.test/a.m3u8\">");
      selection();

      assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "precondition: the video playing from its source child is chosen");

      const observer = new window.MutationObserver(() => undefined);

      observer.observe(window.document.body, { attributeFilter: ["src"], attributes: true, subtree: true });

      for(const pass of [ "first", "second" ]) {

        reload.callback(...reload.args);

        assert.equal(observer.takeRecords().length, 0, "the " + pass + " reload writes no src attribute the page could observe");

        assert.equal(video?.getAttribute("src"), null, "the " + pass + " reload leaves the video with no src attribute");
        assert.equal(selectedVideoId(window, "selectReadyVideo"), null, "the selection keeping it below ready after the " + pass + " reload, the other video ready");

        states.set("a", 3);

        assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "and answering it once it reads ready after the " + pass + " reload");
      }
    });

    withDocument(RELOAD_FIXTURE, (window) => {

      standReloadFixture(window);
      window.document.getElementById("a")?.removeAttribute("src");
      selection();

      assert.equal(selectedVideoId(window, "selectReadyVideo"), "a", "precondition: the video whose page removed its src is chosen while it reads ready");

      reload.callback(...reload.args);

      assert.equal(window.document.getElementById("a")?.getAttribute("src"), null, "a video with no source left to restore stays without one");
      assert.equal(selectedVideoId(window, "selectReadyVideo"), "b", "so it reads below ready with no source, and gives way to the video reading ready");
    });
  });

  test("reads the current first video on a profile that selects the first video, the reset one and then its replacement", async () => {

    /* On a profile that selects the first video, the read takes that profile's own selection, so it answers the reset first video's state rather than another
     * video the page holds ready, and its replacement's once the page swaps the element.
     */
    const captured: CapturedCallback[] = [];

    await runSourceReload({ captured, readyStates: [3] });

    const reload = firstOf(captured.filter(({ entry }) => (entry === "reload")), "source reload");
    const read = firstOf(captured.filter(({ entry }) => (entry === "ready")), "readiness read");
    const selection = await registeredScript(injectVideoSelector);

    assert.deepEqual([ reload.args, read.args ], [ ["selectFirstVideo"], ["selectFirstVideo"] ], "precondition: the reload and the read take the profile's selection");

    withDocument(RELOAD_FIXTURE, (window) => {

      const states = standReloadFixture(window);

      selection();
      reload.callback(...reload.args);

      assert.equal(read.callback(...read.args), 0, "the read answers the reset first video's own state, the second video ready beside it");

      window.document.getElementById("a")?.remove();
      window.document.body.insertAdjacentHTML("afterbegin", "<video id=\"c\" src=\"https://cdn.test/c.m3u8\"></video>");
      standReloadFixtureVideo(window, states, "c");
      states.set("c", 3);

      assert.equal(read.callback(...read.args), 3, "and the replacement's state once the page swaps the element");
    });
  });
});

/* A recovery on a profile that locks the video's volume runs the lock after the fullscreen step, and a stream that stops during that step ends the recovery
 * before the lock reaches the page. The step's own pauses take no signal, so the stop is read after the step, by the recovery itself. Each row holds the
 * step's read at once, the verification taken before any pause, so a stop lands inside it, and then lets it answer.
 */
describe("a recovery whose stream stops during the fullscreen step", () => {

  // The profile the rows recover on: the styling-only path a recovery takes, and the volume lock after it.
  const LOCKING_PROFILE = { lockVolumeProperties: true, useRequestFullscreen: false };

  test("locks the volume once the fullscreen step ends, when the stream runs on", async () => {

    const clock = new TestClock();
    const read = Promise.withResolvers<undefined>();
    const timeline: string[] = [];
    const run = ensurePlayback(makePage(timeline), makeContext(timeline, { held: { verify: read.promise } }), makeProfile(LOCKING_PROFILE), { clock });

    await settleUntil(() => timeline.includes("verify"), { description: "the fullscreen step to take its read at once" });

    read.resolve(undefined);

    await drainClock(clock);
    await run;

    assert.equal(timeline.filter((entry) => (entry === "verify")).length, 1, "precondition: the read at once found the fullscreen holding");
    assert.equal(timeline.at(-1), "lock", "the recovery ends on the volume lock");
  });

  test("sends no volume lock once the stream stops during the fullscreen step, while the step's own second verify still reaches the page", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const read = Promise.withResolvers<undefined>();
    const streamId = "fullscreen-step-stop";
    const timeline: string[] = [];

    registerAbortController(streamId, controller);

    try {

      const context = makeContext(timeline, { held: { verify: read.promise } });
      const run = runWithStreamContext({ streamId }, async () => ensurePlayback(makePage(timeline), context, makeProfile(LOCKING_PROFILE), { clock }));

      await settleUntil(() => timeline.includes("verify"), { description: "the fullscreen step to take its read at once" });

      controller.abort();
      unregisterAbortController(streamId);

      const atStop = [...timeline];

      read.resolve(undefined);

      await drainClock(clock);
      await run;

      assert.equal(atStop.at(-1), "verify", "precondition: the stream stopped during the fullscreen step's read at once");
      assert.deepEqual(timeline.slice(atStop.length), ["verify"], "the step's pause takes no signal, so its second verify reaches the page, and the lock " +
        "after the step does not");
    } finally {

      unregisterAbortController(streamId);
    }
  });
});

/* The wait a keyed attempt hands the page, replayed against a synthetic document whose top-layer shim answers the document's fullscreen element and counts its
 * reads. happy-dom fires no fullscreen event of its own, so each row sets the state and dispatches the event a browser would. The wait reads the state as it
 * answers, so a read after the answer is a listener or a timer it left armed, which the answer itself cannot show, a promise settling only once.
 */
describe("the wait after a fullscreen button or key", () => {

  test("answers already, and arms nothing, when the fullscreen state changed before the wait began", async () => {

    // The browser sets the fullscreen element before it fires fullscreenchange, so a change that landed between the trigger and the wait shows on the first read.
    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      const topLayer = installTopLayerShim(window, []);

      topLayer.fullscreenElement = window.document.getElementById("c");

      const answer = await wait(false, REPLAY_BOUND_MS);
      const reads = topLayer.reads;

      window.document.dispatchEvent(new window.Event("fullscreenchange"));
      window.document.dispatchEvent(new window.Event("fullscreenerror"));
      await delay(REPLAY_BOUND_MS * 3);

      assert.equal(answer.tag, "already", "the wait answers at once");
      assert.equal(answer.fullscreen, true, "with the fullscreen element it found");
      assert.equal(topLayer.reads, reads, "and nothing reads the state once it has answered");
    });
  });

  test("answers change on the document's fullscreenchange, with the state that change left", async () => {

    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      const topLayer = installTopLayerShim(window, []);
      const answering = wait(false, REPLAY_BOUND_MS);

      topLayer.fullscreenElement = window.document.getElementById("c");
      window.document.dispatchEvent(new window.Event("fullscreenchange"));

      const answer = await answering;

      assert.equal(answer.tag, "change", "the wait answers on the event");
      assert.equal(answer.fullscreen, true, "with the fullscreen element the change left");
    });
  });

  test("answers error on the document's fullscreenerror, with the state unchanged", async () => {

    // A request the browser refuses adds no fullscreen element and fires fullscreenerror alone, which the wait tells apart from a trigger that started nothing.
    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      installTopLayerShim(window, []);

      const answering = wait(false, REPLAY_BOUND_MS);

      window.document.dispatchEvent(new window.Event("fullscreenerror"));

      const answer = await answering;

      assert.equal(answer.tag, "error", "the wait answers on the refusal");
      assert.equal(answer.fullscreen, false, "with no fullscreen element");
    });
  });

  test("answers bound when nothing fires before its bound", async () => {

    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      installTopLayerShim(window, []);

      const answer = await wait(false, REPLAY_BOUND_MS);

      assert.equal(answer.tag, "bound", "the wait answers at its bound");
      assert.equal(answer.fullscreen, false, "with no fullscreen element");
    });
  });

  test("removes its listeners before it answers", async () => {

    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      const topLayer = installTopLayerShim(window, []);
      const answering = wait(false, REPLAY_BOUND_MS);

      topLayer.fullscreenElement = window.document.getElementById("c");
      window.document.dispatchEvent(new window.Event("fullscreenchange"));

      assert.equal((await answering).tag, "change", "the wait answered on the first event");

      const reads = topLayer.reads;

      window.document.dispatchEvent(new window.Event("fullscreenchange"));
      window.document.dispatchEvent(new window.Event("fullscreenerror"));

      assert.equal(topLayer.reads, reads, "and a second event finds no listener to read the state");
    });
  });

  test("clears its timer before it answers", async () => {

    const wait = await captureWait();

    await withDocument(REPLAY_FIXTURE, async (window) => {

      const topLayer = installTopLayerShim(window, []);
      const answering = wait(false, REPLAY_BOUND_MS);

      topLayer.fullscreenElement = window.document.getElementById("c");
      window.document.dispatchEvent(new window.Event("fullscreenchange"));

      assert.equal((await answering).tag, "change", "the wait answered on the event");

      const reads = topLayer.reads;

      await delay(REPLAY_BOUND_MS * 3);

      assert.equal(topLayer.reads, reads, "and no timer reads the state once the bound has passed");
    });
  });
});
