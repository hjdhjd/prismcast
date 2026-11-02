/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.fullscreen.test.ts: Unit tests for the fullscreen path in video.ts: the tab selection it takes, the order each attempt runs its steps in, and the
 * escalation. Chrome grants the Fullscreen API to the tab its window has selected, so a native sequence runs inside one hold of the selection primitive - taken
 * once, given back once, whatever the sequence has to do in between. Within an attempt, any native trigger runs before the styling, because the styling raises
 * the video into the browser's top layer and native fullscreen places its own element there.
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
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { assertTopLayerShowing, capturingLog, firstOf, installTopLayerShim, seedVideoSelector, withDocument } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import { ensureFullscreen, ensurePlayback } from "./video.ts";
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
  [ "video.play()", "play" ]
];

// The bound video.ts hands each wait, its FULLSCREEN_LANDING_BOUND_MS, which the module keeps to itself, so a row reads the argument against this value.
const LANDING_BOUND_MS = 300;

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
 * trigger, the wait, the styling, and the verification reads without the production code needing a test-only branch.
 * @param timeline - The shared ordering record.
 * @param options - The scripted answers.
 * @param options.captured - Receives every callback with its arguments, so a row can replay the steps against a fixture instead of only recording that they ran.
 * @param options.fullscreen - What the read before the triggers answers, whether the video's document has a fullscreen element. Defaults to false.
 * @param options.held - A promise per timeline entry that the entry's answer waits on, so a row can keep one step of a sequence in flight past a bound. Defaults
 *   to none.
 * @param options.nativeActive - What the native-fullscreen read answers. Defaults to true.
 * @param options.rejects - An error per timeline entry that the entry's step rejects with in place of its answer, as a page refusing that step does. Defaults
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
    nativeActive?: boolean;
    rejects?: Partial<Record<string, Error>>;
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

          return options.nativeActive ?? true;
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

    /* The windows the ladder asked for, in the order it asked: the queue bound arms before the queued sequence runs, and the sequence's one settle pause
     * follows it. A pause left on real time is simply absent from this ledger.
     */
    assert.deepEqual(clock.requested, [ 10000, 200 ], "the queue bound is recorded first, then the sequence's settle pause");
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
    assert.deepEqual(clock.requested, [200], "the CSS-only path records its settle pause alone, with no queue bound before it");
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
    assert.deepEqual(clock.requested, [200], "its ledger is the settle pause alone");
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

    // The wait answers as soon as the click's fullscreen lands, so the only window the ladder asks the clock for is the verify pause.
    const clock = new TestClock();
    const timeline: string[] = [];

    const run = ensureFullscreen(makePage(timeline, { button: true }), makeContext(timeline), makeProfile({ fullscreenSelector: ".fs", useRequestFullscreen: false }),
      SELECTOR_TYPE, false, makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    assert.deepEqual(timeline, [ "lowering", "button:.fs", "wait", "styles", "verify" ], "the click is followed by the page's wait");
    assert.deepEqual(clock.requested, [200], "and the ledger holds the verify pause alone, with no pause after the click");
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

  test("runs the level-2 source-reload wait on the clock ensurePlayback was handed", async () => {

    /* Level 2 is the one escalation that waits outside the fullscreen ladder: it reloads the video source and then gives the player time to reinitialize. That
     * wait is what this row reads off the ledger, because a wait left on real time drops its entry while every other count in the row still passes.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const run = ensurePlayback(makePage(timeline), makeContext(timeline), makeProfile({ useRequestFullscreen: false }), { clock, recoveryLevel: 2 });

    await drainClock(clock);
    await run;

    assert.ok(timeline.includes("reload"), "the level-2 escalation reloaded the video source");
    assert.ok(timeline.includes("play"), "and went on to the basic play recovery below it");
    assert.deepEqual(clock.requested, [ CONFIG.playback.sourceReloadDelay, 200 ],
      "the source-reload wait leads the ledger, ahead of the ladder's own settle pause");
    assert.equal(clock.pending, 0, "and nothing is left armed");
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

    /* Each simple attempt fails its dimension check and the escalation's passes, so the sequence goes on to read native fullscreen after the styling at
     * important priority and, finding it active, logs the escalation's success. A sequence whose checks never verify ends at the escalation's warning before
     * that read, which is why the script answers the escalation's check apart from the attempts'.
     */
    const clock = new TestClock();
    const timeline: string[] = [];
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "debug", logger.debug);

    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { verified: [ false, false, false, true ] }), makeProfile(), SELECTOR_TYPE, false,
      makeDeps(timeline, [], clock));

    await drainClock(clock);
    await run;

    const message = "Fullscreen succeeded after the styling was re-applied at important priority.";

    assert.deepEqual(timeline.slice(timeline.indexOf("styles:important")), [ "styles:important", "verify", "native", "release" ],
      "the escalation's styling is followed by its check and its native read, inside the hold");
    assert.deepEqual(lines().filter((line) => (line.message === message)), [{ args: [], category: "browser:video", level: "debug", message }],
      "and the escalation logs its success under browser:video");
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
