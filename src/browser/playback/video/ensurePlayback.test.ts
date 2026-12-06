/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ensurePlayback.test.ts: Unit tests for ensurePlayback.ts: lockVolumeProperties, against a stub context whose evaluate() returns a configurable value or throws
 * and with its in-page callback run against a synthetic document, the wait a level-2 recovery takes after its source reload, and a recovery whose stream stops
 * during the fullscreen step. The recovery rows run on the doubles fullscreen.helpers.ts holds, which the fullscreen ladder's suite shares: a context whose
 * evaluate files each callback it is handed under a needle that callback alone carries in its source text, and a page recording its clicks, keystrokes and
 * stylesheets, with every pause of the recovery on the clock the row hands it.
 */

import { PLAYER_FIXTURE, captureCallback, elementOf, makeContextStub } from "./element.helpers.ts";
import { TestClock, drainClock, settleUntil } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import { ensurePlayback, lockVolumeProperties } from "./ensurePlayback.ts";
import { firstOf, registeredScript, seedVideoSelector, selectedVideoId, withDocument } from "../../../testing.helpers.ts";
import { makeContext, makePage, makeProfile } from "./fullscreen.helpers.ts";
import { registerAbortController, runWithStreamContext, unregisterAbortController } from "../../../utils/index.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { CapturedCallback } from "./fullscreen.helpers.ts";
import type { ResolvedSiteProfile } from "../../../types/index.ts";
import type { Window } from "happy-dom";
import assert from "node:assert/strict";
import { injectVideoSelector } from "./selection.ts";

describe("lockVolumeProperties", () => {

  test("invokes evaluate once with the selector type on the happy path", async () => {

    const { context, stub } = makeContextStub(() => undefined);

    await lockVolumeProperties(context, "selectFirstVideo");

    assert.equal(stub.calls.length, 1, "evaluate called once");
    assert.deepEqual(stub.calls[0]?.args, ["selectFirstVideo"], "selector type forwarded");
  });

  test("holds the video unmuted at full volume from its install on, whatever the page writes after", async () => {

    /* A player can mute the video between PrismCast's unmute and the lock, so the install writes the locked state onto the element itself, every later write
     * lands on that state, and a read answers the element's real state rather than a fixed one, which is what lets the playback monitor see a mute at all.
     */
    const callback = await captureCallback<(type: string) => void>((context) => lockVolumeProperties(context, "selectFirstVideo"));

    withDocument(PLAYER_FIXTURE, (window) => {

      const element = elementOf(window, "v");
      const video = element as unknown as HTMLVideoElement;
      const real = (name: "muted" | "volume"): unknown => Object.getOwnPropertyDescriptor(window.HTMLMediaElement.prototype, name)?.get?.call(video);

      seedVideoSelector(window, element);
      video.muted = true;
      video.volume = 0.5;

      callback("selectFirstVideo");

      assert.deepEqual([ real("muted"), real("volume") ], [ false, 1 ], "the install unmutes the element itself at full volume");

      video.muted = true;
      video.volume = 0.2;

      assert.deepEqual([ real("muted"), real("volume") ], [ false, 1 ], "a later mute or volume change lands on the locked state");
      assert.deepEqual([ video.muted, video.volume ], [ false, 1 ], "and a read answers the element's real state");
    });
  });

  test("absorbs evaluate errors silently (the warn-and-continue contract)", async () => {

    // Negative test: lockVolumeProperties is non-critical to stream function. Errors are logged at warn level but the helper resolves normally so the caller can
    // continue. We assert no rejection escapes.
    const { context } = makeContextStub(() => {

      throw new Error("synthetic lock failure");
    });

    await assert.doesNotReject(() => lockVolumeProperties(context, "selectFirstVideo"), "errors must not escape");
  });
});

// The cadence ensurePlayback.ts reads a reloaded video's ready state at, its SOURCE_RELOAD_CADENCE_MS, which the module keeps to itself, so a row reads the ledger
// against this value.
const RELOAD_CADENCE_MS = 100;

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
