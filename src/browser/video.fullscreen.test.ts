/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.fullscreen.test.ts: Unit tests for the fullscreen path in video.ts: the overlay stylesheet, the order each attempt runs its steps in, the fullscreen
 * button's click and its settle, the escalation, and the ladder's failure, with the wait a level-2 recovery takes after its source reload beside them. Within an
 * attempt, the button's click runs before the styling, because the click changes the player's layout and the styling raises the video into the browser's top
 * layer, where it would take a click meant for the site's control.
 *
 * Everything is faked here rather than mocked at the loader, in the shape browser/tuning's page doubles use: a context whose evaluate files each callback it is
 * handed under a needle that callback alone carries in its source text, and a page recording its clicks, keystrokes and stylesheets. What each row reads is the
 * resulting timeline, because the question is where the click and the styling sit relative to the ladder's own steps rather than what any one step returned. A
 * row that needs a step's page-side effect replays the callbacks the double captured against a synthetic document.
 *
 * Time is faked at the same boundary: the ladder's settle, verify and retry pauses run on the clock the row hands it. Each row drives its sequence to completion
 * by draining that clock, and reads the windows the ladder asked for off the clock's own ledger - which is what tells a sleep on the port apart from one still
 * waiting out real time.
 */
import type { Element, Window } from "happy-dom";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, formatError, registerAbortController, runWithStreamContext, unregisterAbortController } from "../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { Nullable, ResolvedSiteProfile, VideoSelectorType } from "../types/index.ts";
import { TestClock, drainClock, settleUntil } from "homebridge-plugin-utils/testing";
import { assertTopLayerShowing, capturingLog, firstOf, installTopLayerShim, registeredScript, seedVideoSelector, selectedVideoId,
  withDocument } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import { ensureFullscreen, ensurePlayback, injectVideoSelector } from "./video.ts";
import { CONFIG } from "../config/index.ts";
import type { TopLayerShim } from "../testing.helpers.ts";
import assert from "node:assert/strict";

// The video selector type every row drives. Which strategy it names is immaterial here - it is carried through to the doubles unread.
const SELECTOR_TYPE: VideoSelectorType = "selectFirstVideo";

/* The needle each in-page callback alone carries in its source text, and the timeline entry the double files it under. A needle shared between callbacks would
 * file one under another's entry, so the double refuses a source that carries other than exactly one of them. The styling pass is recorded apart by its priority
 * argument rather than here, so the escalation's important pass reads apart from an attempt's basic one. A callback carrying none of them, as a fullscreen
 * request's would, is refused too, so a row reading a whole timeline shows where the ladder stopped.
 */
const CALLBACK_NEEDLES: readonly (readonly [ needle: string, entry: string ])[] = [

  [ "showPopover", "styles" ],
  [ "?.removeAttribute(\"popover\")", "lowering" ],
  [ "innerWidth", "verify" ],
  [ "video.load()", "reload" ],
  [ "?.readyState ?? -1", "ready" ],
  [ "video.play()", "play" ],
  [ "__volumeLocked", "lock" ]
];

// The settle video.ts takes after a fullscreen button's click, its FULLSCREEN_BUTTON_SETTLE_MS, which the module keeps to itself, so a row reads the ledger
// against this value.
const BUTTON_SETTLE_MS = 300;

// The cadence video.ts reads a reloaded video's ready state at, its SOURCE_RELOAD_CADENCE_MS, which the module keeps to itself, so a row reads the ledger
// against this value.
const RELOAD_CADENCE_MS = 100;

// The fixture the replays run against: the video a raise or a lowering acts on, inside the container that stands for a player's own box.
const REPLAY_FIXTURE = "<div id=\"c\"><video id=\"v\"></video></div>";

// The profile of a site whose player carries a fullscreen button.
const BUTTON_PROFILE = { fullscreenSelector: ".fs" };

// An in-page callback the sequence handed to evaluate, with the arguments it carried and the timeline entry the double filed it under.
interface CapturedCallback {

  readonly args: unknown[];
  readonly callback: (...args: unknown[]) => unknown;
  readonly entry: string;
}

// A handle a page lookup answers, counting its disposals, so a row can read that the sequence releases what it looked up.
interface CountedHandle {

  disposals: number;
  readonly dispose: () => Promise<void>;
}

/**
 * Builds a handle whose dispose counts itself.
 * @returns The handle.
 */
function makeCountedHandle(): CountedHandle {

  const handle: CountedHandle = { disposals: 0, dispose: async (): Promise<void> => { handle.disposals++; } };

  return handle;
}

/**
 * Builds the profile a row tunes with.
 * @param overrides - The profile fields the row cares about.
 * @returns The profile.
 */
function makeProfile(overrides: Partial<ResolvedSiteProfile> = {}): ResolvedSiteProfile {

  return { ...overrides } as unknown as ResolvedSiteProfile;
}

/**
 * Builds the context double. Its evaluate files each callback under the needle that callback alone carries, which is how one double serves the lowering, the
 * styling, the verification reads, a level-2 recovery's reload and readiness reads, and the volume lock without the production code needing a test-only branch.
 * @param timeline - The shared ordering record.
 * @param options - The scripted answers.
 * @param options.captured - Receives every callback with its arguments, so a row can replay the steps against a fixture instead of only recording that they ran.
 * @param options.held - A promise per timeline entry that the entry's answer waits on, so a row can keep one step of a sequence in flight. Defaults to none.
 * @param options.readyStates - What each read of the reloaded video's ready state answers, in order, each a state or a promise of one, so a row can leave a
 *   read unanswered. A read past the list's end answers 0, a video that never readies. Defaults to none.
 * @param options.rejects - An error per timeline entry that the entry's step rejects with in place of its answer, as a page refusing that step does. Defaults
 *   to none.
 * @param options.stamped - The clock read as each entry is filed and the list receiving the entry beside that reading, so a row reads when a step ran. Defaults
 *   to none.
 * @param options.verified - What the dimension check answers: one answer for every check, or one per check in order, a check past the list's end answering
 *   true. Defaults to true.
 * @returns The context double.
 */
function makeContext(
  timeline: string[],
  options: {
    captured?: CapturedCallback[];
    held?: Partial<Record<string, Promise<unknown>>>;
    readyStates?: (number | Promise<number>)[];
    rejects?: Partial<Record<string, Error>>;
    stamped?: { clock: TestClock; entries: (readonly [ entry: string, at: number ])[] };
    verified?: boolean | boolean[];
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

        case "ready": {

          return options.readyStates?.shift() ?? 0;
        }

        case "verify": {

          return Array.isArray(options.verified) ? (options.verified.shift() ?? true) : (options.verified ?? true);
        }

        default: {

          return undefined;
        }
      }
    }
  } as unknown as Frame | Page;
}

/**
 * Builds the page double, recording the traffic the sequence's button and stylesheet steps produce, and any keystroke or mouse click, which no step makes.
 * @param timeline - The shared ordering record.
 * @param options - The scripted page.
 * @param options.button - Whether the page holds the profile's fullscreen button. Defaults to false.
 * @param options.buttonHandle - The handle the button's lookup answers, which counts its own disposals. Defaults to a fresh one.
 * @param options.clickError - The error the button's click rejects with, as a page that refuses the click does. Defaults to none.
 * @param options.styleTagError - The error the overlay stylesheet's injection rejects with, as a page that refuses it does. Defaults to none.
 * @param options.styleTags - Receives the content of every stylesheet the sequence injects. Defaults to none.
 * @param options.tagHandle - The handle the stylesheet's injection answers, which counts its own disposals. Defaults to a fresh one.
 * @returns The page double.
 */
function makePage(timeline: string[], options: { button?: boolean; buttonHandle?: CountedHandle; clickError?: Error; styleTagError?: Error; styleTags?: string[];
  tagHandle?: CountedHandle; } = {}): Page {

  const buttonHandle = options.buttonHandle ?? makeCountedHandle();
  const tagHandle = options.tagHandle ?? makeCountedHandle();

  return {

    $: async (): Promise<Nullable<CountedHandle>> => (options.button ? buttonHandle : null),
    addStyleTag: async ({ content }: { content: string }): Promise<CountedHandle> => {

      timeline.push("styleTag");
      options.styleTags?.push(content);

      if(options.styleTagError) {

        throw options.styleTagError;
      }

      return tagHandle;
    },
    click: async (selector: string): Promise<void> => {

      timeline.push("button:" + selector);

      if(options.clickError) {

        throw options.clickError;
      }
    },
    keyboard: { type: async (key: string): Promise<void> => { timeline.push("type:" + key); } },
    mouse: { click: async (): Promise<void> => { timeline.push("click"); } }
  } as unknown as Page;
}

/**
 * Runs the fullscreen step on a fresh clock to its end and answers what it leaves for a row to read.
 * @param options - The scripted step.
 * @param options.context - The context double's scripted answers. Defaults to none.
 * @param options.page - The page double's scripted answers. Defaults to none.
 * @param options.profile - The profile fields the row cares about. Defaults to none.
 * @returns The step's ordering record, the clock it ran on, and the context entries stamped with the clock's reading as each was filed.
 */
async function runFullscreen(options: { context?: Parameters<typeof makeContext>[1]; page?: Parameters<typeof makePage>[1];
  profile?: Partial<ResolvedSiteProfile>; } = {}): Promise<{ clock: TestClock; stamped: (readonly [ entry: string, at: number ])[]; timeline: string[] }> {

  const clock = new TestClock();
  const stamped: (readonly [ entry: string, at: number ])[] = [];
  const timeline: string[] = [];
  const run = ensureFullscreen(makePage(timeline, options.page), makeContext(timeline, { ...options.context, stamped: { clock, entries: stamped } }),
    makeProfile(options.profile), SELECTOR_TYPE, clock);

  await drainClock(clock);
  await run;

  return { clock, stamped, timeline };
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
 * Runs one level-2 recovery to its end on a fresh clock, the video styled by the ladder, and answers what the recovery leaves for a row to read.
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
    makeProfile(profile), { clock, recoveryLevel: 2 });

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
 * bound, the time the wait has left, and the cadence after it. The styling ladder after it adds nothing, because the double's fullscreen holds at the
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

  const topLayer = installTopLayerShim([video]);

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

describe("ensureFullscreen", () => {

  test("styles and verifies the video with no lowering and no pause for a profile with no fullscreen button", async () => {

    // A profile with no button has nothing to click, so the attempt is the styling and the read taken at once, which finds the video filling the viewport.
    const { clock, timeline } = await runFullscreen();

    assert.deepEqual(timeline, [ "styles", "verify" ], "the attempt is the styling and its verification alone");
    assert.deepEqual(clock.requested, [], "and the ledger is empty, the styling holding at its first read");
    assert.equal(clock.pending, 0, "and nothing is left armed");
  });

  test("asks for no fullscreen, types no key and clicks no point on a profile that carries a fullscreen key and the fullscreen request", async () => {

    // The capture never asks the browser for native fullscreen, so those profile fields reach no step: the styling alone fills the viewport.
    const { timeline } = await runFullscreen({ profile: { fullscreenKey: "f", useRequestFullscreen: true } });

    assert.deepEqual(timeline, [ "styles", "verify" ], "no request, keystroke or mouse click reaches the page");
  });

  test("lowers the video, clicks the button, and settles on the clock before the styling raises the video again", async () => {

    /* The click changes the player's layout after it returns, so the ladder settles on its own clock before it raises and measures the video, and the raise that
     * follows meets the settled layout. The stamps read where the settle sits: the lowering at the start and the styling once the settle has passed.
     */
    const { clock, stamped, timeline } = await runFullscreen({ page: { button: true }, profile: BUTTON_PROFILE });

    assert.deepEqual(timeline, [ "lowering", "button:.fs", "styles", "verify" ], "the lowering, the click, then the styling and its verification");
    assert.deepEqual(clock.requested, [BUTTON_SETTLE_MS], "the ledger holds the click's settle alone");
    assert.deepEqual(stamped, [ [ "lowering", 0 ], [ "styles", BUTTON_SETTLE_MS ], [ "verify", BUTTON_SETTLE_MS ] ], "and the styling waits out the settle");
    assert.equal(clock.pending, 0, "and nothing is left armed");
  });

  test("lowers the video and settles nothing when the page shows no button", async () => {

    // The settle answers a click's layout change, so a page whose button is gone, as a toggle that changed state leaves it, pays no settle.
    const { clock, timeline } = await runFullscreen({ profile: BUTTON_PROFILE });

    assert.deepEqual(timeline, [ "lowering", "styles", "verify" ], "the lowering runs, and no click follows it");
    assert.deepEqual(clock.requested, [], "and the ledger is empty");
  });

  test("warns with a sentence naming the button when the page refuses its click, and settles nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const failure = new Error("Node is detached from document.");
    const { clock, timeline } = await runFullscreen({ page: { button: true, clickError: failure }, profile: BUTTON_PROFILE });

    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The fullscreen button %s could not be clicked: %s.", ".fs", formatError(failure) ]],
      "the refused click warns once, naming the button and the error");
    assert.deepEqual(timeline, [ "lowering", "button:.fs", "styles", "verify" ], "and the styling still follows");
    assert.deepEqual(clock.requested, [], "with no settle for a click that never landed");
  });

  test("rejects with an evaluate's timeout or the stream's end at the button's click rather than warning, so no styling follows", async (t) => {

    // A click the bound gave up on is a hung page, and one the stream's end interrupted reaches a stream that has stopped, so each fails the step at the click
    // rather than warning and styling a page that will not answer.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const rejectsAtClick = async (failure: Error): Promise<void> => {

      const timeline: string[] = [];
      const run = ensureFullscreen(makePage(timeline, { button: true, clickError: failure }), makeContext(timeline), makeProfile(BUTTON_PROFILE), SELECTOR_TYPE,
        new TestClock());

      await assert.rejects(run, (error: unknown): boolean => (error === failure), "the step rejects with the click's own error, " + failure.name);
      assert.deepEqual(timeline, [ "lowering", "button:.fs" ], "at the click, with no styling after it, " + failure.name);
    };

    await rejectsAtClick(new EvaluateTimeoutError(15000));
    await rejectsAtClick(new EvaluateAbortError());

    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });

  test("lowers a raised video out of the top layer before the button's click", async () => {

    // A timeline shows only that the lowering ran, so its captured callback is replayed against a video an earlier attempt raised.
    const captured: CapturedCallback[] = [];

    await runFullscreen({ context: { captured }, page: { button: true }, profile: BUTTON_PROFILE });

    const lowering = firstOf(captured.filter(({ entry }) => (entry === "lowering")), "lowering");

    withDocument(REPLAY_FIXTURE, (window) => {

      const { topLayer, video } = raiseReplayVideo(window);

      lowering.callback(...lowering.args);

      assert.equal(video.hasAttribute("popover"), false, "the video loses its popover attribute");
      assertTopLayerShowing(topLayer, [], "and its place in the top layer, so the click meets the site's control");
    });
  });

  test("releases the handle the fullscreen button's lookup answers, because the lookup only tests that the button is there", async () => {

    // The handle names an element of the page for as long as it is held, and the sequence reads no more from it than that the lookup found one.
    const buttonHandle = makeCountedHandle();
    const { timeline } = await runFullscreen({ page: { button: true, buttonHandle }, profile: BUTTON_PROFILE });

    assert.ok(timeline.includes("button:.fs"), "the lookup found the button, and the sequence clicked it");
    assert.equal(buttonHandle.disposals, 1, "and the handle the lookup answered was disposed once");
  });

  test("clicks the button on every attempt, each click followed by its settle, and never in the escalation", async () => {

    const { clock, timeline } = await runFullscreen({ context: { verified: false }, page: { button: true }, profile: BUTTON_PROFILE });
    const clicks = timeline.flatMap((entry, index) => ((entry === "button:.fs") ? [index] : []));

    assert.equal(clicks.length, 3, "one click per simple attempt");
    assert.ok(clicks.every((index) => (timeline[index - 1] === "lowering") && (timeline[index + 1] === "styles")), "each lowered before and styled after");
    assert.ok(timeline.lastIndexOf("button:.fs") < timeline.indexOf("styles:important"), "every click precedes the escalation");
    assert.deepEqual(clock.requested, [ BUTTON_SETTLE_MS, 200, 500, BUTTON_SETTLE_MS, 200, 500, BUTTON_SETTLE_MS, 200, 200 ],
      "each attempt pays the click's settle, the verify pause and the retry pause, and the escalation its verify pause alone");
    assert.equal(clock.pending, 0, "and leaves nothing armed");
  });

  test("the escalation re-applies the styling at important priority and writes nothing beside the video", async () => {

    /* The escalation answers a site whose own styling overrides the ordinary pass, which important priority outranks. The top layer has already freed the video
     * from every ancestor that could trap or cover it, so nothing beside the video is written. Replaying the escalation's captured pass against a fixture is
     * what shows the priority on the video beside the container and the sibling overlay left exactly as the site authored them.
     */
    const captured: CapturedCallback[] = [];

    await runFullscreen({ context: { captured, verified: false } });

    assert.equal(captured.filter(({ entry }) => entry === "styles").length, 3, "each attempt ran the ordinary pass");

    const escalation = firstOf(captured.filter(({ entry }) => entry === "styles:important"), "important styling pass");

    const fixture = "<div id=\"c\" style=\"transform:scale(0.5)\"><video id=\"v\"></video><div id=\"s\" style=\"position:absolute\"></div></div>";

    withDocument(fixture, (window) => {

      const container = window.document.getElementById("c");
      const sibling = window.document.getElementById("s");
      const video = window.document.getElementById("v");

      assert.ok(container && sibling && video, "the fixture holds the container, the sibling overlay, and the video");

      seedVideoSelector(window, video);

      const topLayer = installTopLayerShim([video]);

      escalation.callback(...escalation.args);

      assert.equal((video as unknown as HTMLElement).style.getPropertyPriority("transform"), "important", "the video's styling carries important priority");
      assertTopLayerShowing(topLayer, [video], "and the video is raised");
      assert.equal(container.getAttribute("style"), "transform:scale(0.5)", "while the container keeps the transform the site gave it");
      assert.equal(sibling.getAttribute("style"), "position:absolute", "and the sibling overlay stays shown, as authored");
    });
  });

  test("the escalation logs its success once its own check verifies", async (t) => {

    // Each simple attempt fails its check taken at once and the one after the pause, and the escalation's first check passes.
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "debug", logger.debug);

    const { timeline } = await runFullscreen({ context: { verified: [ false, false, false, false, false, false, true ] } });
    const message = "Fullscreen succeeded after the styling was re-applied at important priority.";

    assert.deepEqual(timeline.slice(timeline.indexOf("styles:important")), [ "styles:important", "verify" ], "the escalation's styling is followed by its check");
    assert.deepEqual(lines().filter((line) => (line.message === message)), [{ args: [], category: "browser:video", level: "debug", message }],
      "and the escalation logs its success under browser:video");
  });

  test("pays the settle pause and succeeds with no retry when the styling holds only after it", async () => {

    // The check taken at once finds the video short of the viewport, so the attempt pauses and checks again, and that check passing is the attempt's success.
    const { clock, timeline } = await runFullscreen({ context: { verified: [ false, true ] } });

    assert.deepEqual(timeline, [ "styles", "verify", "verify" ], "one attempt: the styling, the check at once and the check after the pause");
    assert.deepEqual(clock.requested, [200], "and the ledger holds the settle pause alone, with no retry pause");
  });

  test("walks the whole ladder to its warning, paying every pause, when the styling never holds", async (t) => {

    // A styling that never holds reads twice at each verification, once at once and once after the pause, and every retry, the escalation and the warning come
    // from the reads after the pauses, which the ladder pays in full.
    const { lines, logger } = capturingLog();

    t.mock.method(LOG, "warn", logger.warn);

    const { clock, timeline } = await runFullscreen({ context: { verified: false } });

    assert.equal(timeline.filter((entry) => entry === "verify").length, 8, "a check at once and one after the pause, at each attempt and at the escalation");
    assert.deepEqual(clock.requested, [ 200, 500, 200, 500, 200, 200 ], "every settle and retry pause, in order");
    assert.deepEqual(lines().map((line) => line.message),
      ["Fullscreen could not be verified, even after forcing the fullscreen styling. The video may not fill the captured picture."], "and the ladder's warning");
  });

  test("injects the profile's overlay stylesheet ahead of the ladder and releases the handle that names it", async () => {

    /* The stylesheet hides the site's own overlays, a control bar or a toolbar, which would otherwise show in the capture over the styled video. It goes in once
     * per call, ahead of the first attempt, and the tag stays in the page, so the handle naming it is released at once.
     */
    const styleTags: string[] = [];
    const tagHandle = makeCountedHandle();
    const { timeline } = await runFullscreen({ page: { styleTags, tagHandle }, profile: { hideSelector: "#bar, .toolbar" } });

    assert.deepEqual(timeline, [ "styleTag", "styles", "verify" ], "the stylesheet goes in before the styling");
    assert.deepEqual(styleTags, ["#bar, .toolbar { display: none !important; }"], "hiding every element the profile names");
    assert.equal(tagHandle.disposals, 1, "and the handle naming the tag is released once");
  });

  test("runs the ladder with no stylesheet for a profile that hides nothing, and runs it still when the page refuses the stylesheet", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const { timeline: bare } = await runFullscreen();
    const { timeline: refused } = await runFullscreen({ page: { styleTagError: new Error("Refused.") }, profile: { hideSelector: "#bar" } });

    assert.deepEqual(bare, [ "styles", "verify" ], "a profile that hides nothing injects nothing");
    assert.deepEqual(refused, [ "styleTag", "styles", "verify" ], "and a refused stylesheet still leaves the ladder to run");
    assert.equal(warn.mock.calls.length, 0, "with no warning for the refusal");
  });

  test("rejects with an evaluate's timeout or the stream's end at the overlay stylesheet, so the ladder never runs", async (t) => {

    // A stylesheet the bound gave up on is a hung page, and one the stream's end interrupted reaches a stream that has stopped, so neither leaves the ladder to
    // run the way a page that refuses the stylesheet does.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const rejectsAtStylesheet = async (failure: Error): Promise<void> => {

      const timeline: string[] = [];
      const run = ensureFullscreen(makePage(timeline, { styleTagError: failure }), makeContext(timeline), makeProfile({ hideSelector: "#bar" }), SELECTOR_TYPE,
        new TestClock());

      await assert.rejects(run, (error: unknown): boolean => (error === failure), "the step rejects with the stylesheet's own error, " + failure.name);
      assert.deepEqual(timeline, ["styleTag"], "at the stylesheet, with no ladder after it, " + failure.name);
    };

    await rejectsAtStylesheet(new EvaluateTimeoutError(15000));
    await rejectsAtStylesheet(new EvaluateAbortError());

    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });

  test("warns once and resolves when the ladder rejects, so the tune goes on", async (t) => {

    // A page that refuses the styling is no failed tune: the video is left to the monitor's styling pass, and the caller resolves with the warning already given.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const failure = new Error("Execution context was destroyed.");
    const { timeline } = await runFullscreen({ context: { rejects: { styles: failure } } });

    assert.deepEqual(timeline, ["styles"], "precondition: the ladder stopped at the styling the page refused");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "The video could not be styled to fill the capture: %s.", formatError(failure) ]],
      "the step warns once, naming the ladder's own error");
  });

  test("rejects with the stream's end rather than warning, so no step after it reaches the page", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const abort = new EvaluateAbortError();
    const clock = new TestClock();
    const timeline: string[] = [];
    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { rejects: { styles: abort } }), makeProfile(), SELECTOR_TYPE, clock);

    await assert.rejects(run, (error: unknown): boolean => (error === abort), "the step rejects with the abort itself");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
  });

  test("rejects with an evaluate's timeout rather than warning, so a hung page fails the step fast", async (t) => {

    // A page that stops answering is no styling failure the monitor's pass could make good, so the timeout reaches the caller: the tune fails, and an in-page
    // recovery reads as failed rather than as done.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const timeout = new EvaluateTimeoutError(15000);
    const clock = new TestClock();
    const timeline: string[] = [];
    const run = ensureFullscreen(makePage(timeline), makeContext(timeline, { rejects: { styles: timeout } }), makeProfile(), SELECTOR_TYPE, clock);

    await assert.rejects(run, (error: unknown): boolean => (error === timeout), "the step rejects with the timeout itself");
    assert.deepEqual(timeline, ["styles"], "at the styling the page never answered");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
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
        const run = runWithStreamContext({ streamId }, async () => ensurePlayback(makePage(timeline), context, makeProfile(),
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

  // The profile the rows recover on, which locks the video's volume after the styling.
  const LOCKING_PROFILE = { lockVolumeProperties: true };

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
