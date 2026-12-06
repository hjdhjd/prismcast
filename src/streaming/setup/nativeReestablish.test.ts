/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * nativeReestablish.test.ts: Setup-tier tests for the native refresh's load. The refresh navigates once, under a ceiling of the navigation timeout, the allowance its
 * observer window is sized from. Its load is handed no clock and runs on the system clock, so its rows put the timers on the runner's mock timers, whose timer ends that
 * load at its ceiling.
 *
 * The Chrome-entangled async exports (createPageWithCapture, reestablishChannelManifest, setupStream, verifyCaptureSystem) are driven at the setup tier over page and
 * capture doubles, and their run against a real Chrome and its capture extension is deferred to end-to-end testing - for the re-establishment that means its step bounds,
 * its conditional log-context wrap, and its settlement-attached re-mute are diff-read facts, with the consequences a caller can observe asserted in
 * native/coordinator.refresh.test.ts.
 */

import type { HlsPlaylistObserver, HlsPlaylistObserverOptions } from "../../browser/network/hlsPlaylistObserver.ts";
import { LOG, formatProseDuration } from "../../utils/index.ts";
import { TUNE_URL, emitNavigation, makeTuneDouble, track, tunePage, untilNavigations } from "./pageCapture.helpers.ts";
import { describe, test } from "node:test";
import { makeDocumentResponse, makeFakePage } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { FINALIZE_SETTLE_DELAY } from "../../browser/network/manifestInterceptor.ts";
import type { Page } from "puppeteer-core";
import type { TestContext } from "node:test";
import type { TuneResult } from "../../types/index.ts";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { reestablishChannelManifest } from "./nativeReestablish.ts";

/**
 * Moves the runner's mock timers, which the refresh's load runs on, and lets every continuation the move released run.
 * @param t - The row's test context.
 * @param ms - How far to move them.
 */
async function tickMocked(t: TestContext, ms: number): Promise<void> {

  t.mock.timers.tick(ms);

  await immediate();
  await immediate();
}

describe("reestablishChannelManifest - the refresh's load", () => {

  test("bounds the refresh's load at the navigation timeout, the allowance its observer window is sized from", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured through the mock. */ });
    const fake = makeTuneDouble();
    const outcome = track(reestablishChannelManifest({ channelName: "Refresh Test", page: tunePage(fake), profile: makeProfile(), streamIdStr: "refresh-test",
      url: TUNE_URL }));

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tickMocked(t, CONFIG.streaming.navigationTimeout - 1);

    assert.equal(outcome(), "pending", "the refresh's loading page is waited on up to the navigation timeout");

    await tickMocked(t, 1);

    assert.equal(outcome(), "resolved", "and the refresh answers once the load gives up there");
    const limit = "reached its " + formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit";

    assert.ok(warn.mock.calls.some((call) => String(call.arguments[2]).includes(limit)), "naming the ceiling it gave up at");
  });

  test("settles the window once, on the refresh's page, when the refresh answers", async (t) => {

    // The load gives up at the navigation timeout as above, which fails the refresh after its page has loaded part of the way, and every exit of the refresh
    // settles the window, a failed one among them.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });
    t.mock.method(LOG, "warn", () => { /* The refresh's failure line is not what this row measures. */ });

    let passes = 0;
    const fake = makeTuneDouble();
    const page = tunePage(fake);
    const outcome = track(reestablishChannelManifest({ channelName: "Refresh Test", page, profile: makeProfile(), streamIdStr: "refresh-window", url: TUNE_URL },
      { syncWindowVisibility: async (): Promise<void> => { passes++; } }));

    await untilNavigations(fake, 1);
    emitNavigation(fake);
    await tickMocked(t, CONFIG.streaming.navigationTimeout - 1);

    assert.equal(passes, 0, "no pass runs while the refresh is still loading");

    await tickMocked(t, 1);

    assert.equal(outcome(), "resolved", "precondition: the refresh answered once its load gave up");
    assert.equal(passes, 1, "and one pass ran once the refresh loaded");
  });

  test("settles the window once when the refresh returns at its interceptor's install", async (t) => {

    // A page that cannot open a CDP session installs no interceptor, the refresh's earliest exit, which returns its answer rather than throwing it, so the pass
    // this row reads runs on an exit the catch never sees.
    const warn = t.mock.method(LOG, "warn", () => { /* The refresh's warning is read below. */ });
    let passes = 0;
    const fake = makeFakePage();
    const outcome = await reestablishChannelManifest({ channelName: "Refresh Test", page: fake.page, profile: makeProfile(), streamIdStr: "refresh-uninstalled",
      url: TUNE_URL }, { syncWindowVisibility: async (): Promise<void> => { passes++; } });

    assert.equal(outcome, null, "precondition: the refresh answered that it could not re-establish the channel");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments[0]), ["The channel for %s could not be re-established: the manifest interceptor did not install."],
      "precondition: at its interceptor's install");
    assert.equal(passes, 1, "and one pass ran");
  });

  test("refuses a not-playable guide refresh whose playlist arrived before its selection began", async (t) => {

    /* The refresh's tune ends at its channel with no playable video, so nothing but the interception's timing says the click landed. The observer reports only
     * the page's own master, which arrived before the selection began, so the guide refresh answers nothing rather than the page's default channel.
     */
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const fenceLine = "The channel for %s could not be re-established: no playlist arrived after its selection began, and its video never became playable.";
    const warn = t.mock.method(LOG, "warn", () => { /* Read below. */ });
    const page = tunePage(makeTuneDouble({ documentReadyState: "complete", onGoto: (call) => { call.resolve(makeDocumentResponse(200)); } }));

    // An observer double that reports the page's own master as it installs, ahead of the navigation and the epoch the establishment stamps after it.
    const observeFactory = async (_page: Page, observerOptions: HlsPlaylistObserverOptions): Promise<HlsPlaylistObserver> => {

      observerOptions.onPlaylist({ childUrls: [], kind: "master", sequence: 1, url: "https://navigate.test/default/master.m3u8" });

      const dispose = (): void => { /* A double holds nothing to release. */ };

      return { currentSequence: (): number => 1, dispose, [Symbol.dispose]: dispose };
    };

    // A tune double that ends at its channel the way a lapse the refresh tolerates does: on the guide route, with no playable video.
    const tolerantTune = async (): Promise<TuneResult> => ({ context: page, directTune: false, playableLapsed: true });
    const pending = reestablishChannelManifest({ channelName: "Refresh Test", page, profile: makeProfile({ channelSelection: { strategy: "spectrumGrid" },
      channelSelector: "ESPN" }), streamIdStr: "refresh-fence", url: TUNE_URL }, { initializePlayback: tolerantTune, observeFactory,
      syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this row measures. */ } });
    const outcome = track(pending);

    // The interception settles its guide tune a settle delay after the establishment finalizes it, so the clock moves in those steps until the refresh answers.
    for(let step = 0; (step < 10) && (outcome() === "pending"); step++) {

      // eslint-disable-next-line no-await-in-loop -- Each step lets the refresh run up to its next timer before the clock moves again.
      await tickMocked(t, FINALIZE_SETTLE_DELAY);
    }

    assert.equal(await pending, null, "the refresh answers nothing");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === fenceLine).length, 1, "and says why once");
  });
});
