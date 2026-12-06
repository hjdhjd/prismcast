/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * fullscreen.ladder.test.ts: Unit tests for the fullscreen path in fullscreen.ts, driven through ensureFullscreen: the overlay stylesheet, the order each attempt
 * runs its steps in, the fullscreen button's click and its settle, the escalation, and the ladder's failure. Within an attempt, the button's click runs before the
 * styling, because the click changes the player's layout and the styling raises the video into the browser's top layer, where it would take a click meant for
 * the site's control.
 *
 * Everything is faked here rather than mocked at the loader, in the shape browser/tuning's page doubles use, with the doubles in fullscreen.helpers.ts: a context
 * whose evaluate files each callback it is handed under a needle that callback alone carries in its source text, and a page recording its clicks, keystrokes
 * and stylesheets. What each row reads is the resulting timeline, because the question is where the click and the styling sit relative to the ladder's own
 * steps rather than what any one step returned. A row that needs a step's page-side effect replays the callbacks the double captured against a synthetic
 * document.
 *
 * Time is faked at the same boundary: the ladder's settle, verify and retry pauses run on the clock the row hands it. Each row drives its sequence to completion
 * by draining that clock, and reads the windows the ladder asked for off the clock's own ledger - which is what tells a sleep on the port apart from one still
 * waiting out real time.
 */

import type { Element, Window } from "happy-dom";
import { EvaluateAbortError, EvaluateTimeoutError, LOG, formatError } from "../../../utils/index.ts";
import type { ResolvedSiteProfile, VideoSelectorType } from "../../../types/index.ts";
import { TestClock, drainClock } from "homebridge-plugin-utils/testing";
import { assertTopLayerShowing, capturingLog, firstOf, installTopLayerShim, seedVideoSelector, withDocument } from "../../../testing.helpers.ts";
import { describe, test } from "node:test";
import { makeContext, makeCountedHandle, makePage, makeProfile } from "./fullscreen.helpers.ts";
import type { CapturedCallback } from "./fullscreen.helpers.ts";
import type { TopLayerShim } from "../../../testing.helpers.ts";
import assert from "node:assert/strict";
import { ensureFullscreen } from "./fullscreen.ts";

// The video selector type every row drives. Which strategy it names is immaterial here - it is carried through to the doubles unread.
const SELECTOR_TYPE: VideoSelectorType = "selectFirstVideo";

// The settle fullscreen.ts takes after a fullscreen button's click, its FULLSCREEN_BUTTON_SETTLE_MS, which the module keeps to itself, so a row reads the ledger
// against this value.
const BUTTON_SETTLE_MS = 300;

// The fixture the replays run against: the video a raise or a lowering acts on, inside the container that stands for a player's own box.
const REPLAY_FIXTURE = "<div id=\"c\"><video id=\"v\"></video></div>";

// The profile of a site whose player carries a fullscreen button.
const BUTTON_PROFILE = { fullscreenSelector: ".fs" };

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

describe("ensureFullscreen", () => {

  test("styles and verifies the video with no lowering and no pause for a profile with no fullscreen button", async () => {

    // A profile with no button has nothing to click, so the attempt is the styling and the read taken at once, which finds the video filling the viewport.
    const { clock, timeline } = await runFullscreen();

    assert.deepEqual(timeline, [ "styles", "verify" ], "the attempt is the styling and its verification alone");
    assert.deepEqual(clock.requested, [], "and the ledger is empty, the styling holding at its first read");
    assert.equal(clock.pending, 0, "and nothing is left armed");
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
