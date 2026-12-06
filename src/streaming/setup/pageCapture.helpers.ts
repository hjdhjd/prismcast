/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageCapture.helpers.ts: The page double, the tune doubles, the retry ladder and the clock steps the navigate step's rows, the failure line's rows and the
 * native refresh's rows share.
 */

import type { Browser, Page } from "puppeteer-core";
import { FakeCdpSession, FakeConnection, makeCaptureStreamDouble, makeDocumentResponse, makeFakePage, makePageRequest } from "../../testing.helpers.ts";
import type { FakePage, FakePageOptions } from "../../testing.helpers.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureStream } from "../../capture/index.ts";
import type { CreatePageWithCaptureDeps } from "./pageCapture.ts";
import type { PixelSize } from "../../types/index.ts";
import type { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { setImmediate as immediate } from "node:timers/promises";

// The URL every row's tune loads. Its profile is the row's own, so nothing about the domain decides the route.
export const TUNE_URL = "https://navigate.test/watch";

// The capture surface every establishment is handed and the surface stub answers with. No row reads it; the options require one.
export const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The Live link of the hub a Hulu tune enters through, declared here because the module keeps it private: the route rows observe which element was waited for rather than
// which constant produced it.
export const HULU_LIVE_LINK = "a[href=\"/live\"]";

/* What the page answers for a row driving Hulu's route: every load and its settle, the Live link's wait, the pointer chain's reads and click, and the profile
 * screen's read, which finds no screen. The frame wait the route arms before its click never lands, so the route's page wait gives up on it and the route
 * names its own give-up.
 */
export const ROUTED_PAGE: FakePageOptions = {

  onElementEvaluate: (call) => { call.resolve(undefined); },
  onEvaluate: (call) => {

    const answers: Record<string, unknown> = { isSelectorAtPoint: true, locateSelectorCoordinate: { x: 640, y: 40 }, readProfilePickerOverlay: { present: false } };
    const name = (call.args[0] as { name?: string }).name ?? "";

    if(name in answers) {

      call.resolve(answers[name]);

      return;
    }

    call.reject(new Error("The route evaluated a page function this double does not answer."));
  },
  onGoto: (call) => { call.resolve(makeDocumentResponse(200)); },
  onMouseClick: (call) => { call.resolve(undefined); },
  onWaitForFunction: (call) => { call.resolve(true); },
  onWaitForNetworkIdle: (call) => { call.resolve(undefined); },
  onWaitForSelector: (call) => { call.resolve({}); }
};

/**
 * Builds the page a row's tune runs on: the page double, with the members the establishment touches ahead of its navigation answered, and with its document
 * loads held open for the row to drive. Closing it raises the page's close event, as a closed page does, which ends every wait still running on it.
 * @param fake - The page double.
 * @returns The page.
 */
export function tunePage(fake: FakePage): Page {

  return Object.assign(Object.create(fake.page) as object, {

    close: async (): Promise<void> => {

      fake.setClosed(true);
      fake.emit("close");
    },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a double. */ }
  }) as unknown as Page;
}

/**
 * Builds the page double a row drives, its new-document scripts answered so the establishment's install reaches the navigation.
 * @param options - What else the row's page answers.
 * @returns The page double.
 */
export function makeTuneDouble(options: FakePageOptions = {}): FakePage {

  return makeFakePage({ cdpSession: new FakeCdpSession(new FakeConnection()), onEvaluateOnNewDocument: (call) => { call.resolve({ identifier: "script" }); },
    ...options });
}

/**
 * Builds the establishment's collaborators around the row's page and clock.
 * @param page - The page the tab open hands back.
 * @param clock - The row's clock, which the navigate step runs on.
 * @param verdicts - Where each failure handed to the capture verdict is recorded, for the rows that read which failures were handed on.
 * @returns The collaborators.
 */
export function makeDeps(page: Page, clock: TestClock, verdicts: unknown[] = []): CreatePageWithCaptureDeps {

  return {

    acquireCaptureStream: async (): Promise<CaptureStream> => makeCaptureStreamDouble(),
    awaitCaptureVerdict: async (error: unknown): Promise<null> => {

      verdicts.push(error);

      return null;
    },
    clock,
    emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
    getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => page } as unknown as Browser),
    installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
    installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
    openSharedWindowTab: async (): Promise<Page> => page,
    reaffirmCaptureSurface: async (): Promise<void> => { /* A failing establishment never reaches the re-affirmation. */ },
    startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a failing establishment. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
  };
}

/**
 * Sets the ladder's settings for a row and puts them back when it ends.
 * @param t - The row's test context.
 * @param settings - The attempts, the navigation timeout, the backoff ceiling and the jitter the row runs under.
 */
export function useLadder(t: TestContext, settings: { attempts: number; jitter: number; maxBackoff: number; navigationTimeout: number }): void {

  const saved = { attempts: CONFIG.streaming.maxNavigationRetries, jitter: CONFIG.recovery.backoffJitter, maxBackoff: CONFIG.recovery.maxBackoffDelay,
    navigationTimeout: CONFIG.streaming.navigationTimeout };
  const apply = (values: typeof settings): void => {

    CONFIG.recovery.backoffJitter = values.jitter;
    CONFIG.recovery.maxBackoffDelay = values.maxBackoff;
    CONFIG.streaming.maxNavigationRetries = values.attempts;
    CONFIG.streaming.navigationTimeout = values.navigationTimeout;
  };

  apply(settings);
  t.after(() => { apply(saved); });
}

/**
 * Tracks a promise's outcome, so a row can move the clock and read whether it has settled without awaiting it.
 * @param promise - The promise.
 * @returns A reader answering "pending" while it runs, "resolved" once it resolves, and its error once it rejects.
 */
export function track(promise: Promise<unknown>): () => unknown {

  let outcome: unknown = "pending";

  promise.then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });

  return (): unknown => outcome;
}

/**
 * Lets the establishment run on until the page double has received the given number of navigations, without moving the clock.
 * @param fake - The page double.
 * @param count - The navigations to wait for.
 */
export async function untilNavigations(fake: FakePage, count: number): Promise<void> {

  for(let turn = 0; (turn < 200) && (fake.navigations.length < count); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn lets the establishment run up to its next wait before the count is read again.
    await immediate();
  }

  assert.equal(fake.navigations.length, count, "precondition: the establishment reached its navigation");
}

/**
 * Lets the establishment run on until its outcome settles, without moving the clock.
 * @param outcome - The establishment's outcome reader.
 */
export async function untilSettled(outcome: () => unknown): Promise<void> {

  for(let turn = 0; (turn < 200) && (outcome() === "pending"); turn++) {

    // eslint-disable-next-line no-await-in-loop -- Each turn lets the establishment run up to its next wait before the outcome is read again.
    await immediate();
  }

  assert.notEqual(outcome(), "pending", "precondition: the establishment settled");
}

/**
 * Moves the row's test clock and lets every continuation the move released run.
 * @param clock - The row's clock.
 * @param ms - How far to move it.
 */
export async function tick(clock: TestClock, ms: number): Promise<void> {

  clock.advance(ms);

  await immediate();
  await immediate();
}

/**
 * Emits the main frame's navigation request on the page double, as the browser does once a goto is under way.
 * @param fake - The page double.
 * @returns The request, for a row that fails it later.
 */
export function emitNavigation(fake: FakePage): ReturnType<typeof makePageRequest> {

  const request = makePageRequest({ frame: fake.page.mainFrame(), navigation: true, url: TUNE_URL });

  fake.emit("request", request);

  return request;
}
