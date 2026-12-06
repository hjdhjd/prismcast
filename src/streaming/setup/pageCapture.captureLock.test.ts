/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageCapture.captureLock.test.ts: Setup-tier tests for createPageWithCapture's integration with the capture lock. They assert the closed-page recursion: when the page
 * is found already closed at the instant its capture turn is granted (a browser crash during the turn-wait), the lock task throws a typed PageClosedDuringTurnError, the
 * caller recurses on a fresh page outside the lock, and after MAX_PAGE_CLOSED_RETRIES it fails with the terminal message. The pages the attempts open are counted, so the
 * row reads that the recursion ran and stopped at the cap rather than only that the terminal message arrived. A stream terminated before the recursion stops there
 * instead, with one page opened.
 *
 * They also assert the signal the lock hands the capture start: the lock's own, which the caller's deadline aborts. The tests drive createPageWithCapture through its
 * CreatePageWithCaptureDeps collaborators with stub pages, so no real Chrome runs: a page that reports isClosed() true routes the task to the closed-page throw before
 * the acquisition is reached, and an open one reaches an acquisition double. The wedge and deadline mechanics are covered at the primitive tier in
 * captureLock.test.ts; these tests assert only the setup-side wiring.
 */

import type { AcquireCaptureStreamContext, CaptureStreamOptions } from "../../browser/window/tabCapture.ts";
import type { Browser, Page } from "puppeteer-core";
import { MAX_PAGE_CLOSED_RETRIES, createPageWithCapture } from "./pageCapture.ts";
import { beforeEach, describe, test } from "node:test";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureStream } from "../../capture/index.ts";
import type { CreatePageWithCaptureDeps } from "./pageCapture.ts";
import { PageClosedRetriesExhaustedError } from "./setupFailure.ts";
import type { PixelSize } from "../../types/index.ts";
import { STREAM_INIT_TIMEOUT_MESSAGE } from "./captureTurn.ts";
import assert from "node:assert/strict";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { makeStreamSettings } from "../../config/settings/streamSettings.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";

// A minimal page that reports itself already closed. setBypassCSP and evaluateOnNewDocument are the only calls createPageWithCapture makes before the lock task, and
// the task's first statement is the isClosed() check, so a true here routes straight to the typed closed-page throw without ever reaching the acquisition.
function makeClosedStubPage(): Page {

  return {

    close: async (): Promise<void> => { /* The disposer never calls close because isClosed() is true, but a no-op keeps the stub total. */ },
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    isClosed: (): boolean => true,
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ }
  } as unknown as Page;
}

// A minimal page that is still open, so its capture turn reaches the acquisition. The disposer closes it once the establishment fails.
function makeOpenStubPage(): Page {

  let closed = false;

  return {

    close: async (): Promise<void> => { closed = true; },
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    isClosed: (): boolean => closed,
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ }
  } as unknown as Page;
}

// How many pages the attempts opened, one per attempt the recursion made.
let opens = 0;

// The injected browser-boundary collaborators. Each open is counted and hands back a fresh closed stub page, so every recursion sees a dead page. The acquisition
// must never be reached; it throws to make a regression that skipped the isClosed() check surface loudly.
const deps: CreatePageWithCaptureDeps = {

  acquireCaptureStream: async (): Promise<CaptureStream> => {

    throw new Error("The capture acquisition must not run when the page is already closed at turn grant.");
  },

  // The closed-page path never reaches a classification, so the verdict is a stub that answers with no verdict at all.
  awaitCaptureVerdict: async (): Promise<null> => null,
  clock: systemClock,
  emulateCaptureSurface: async (): Promise<PixelSize> => ({ height: 1080, width: 1920 }),
  getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => makeClosedStubPage() } as unknown as Browser),
  installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
  installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
  openSharedWindowTab: async (): Promise<Page> => {

    opens++;

    return makeClosedStubPage();
  },
  reaffirmCaptureSurface: async (): Promise<void> => { /* The closed-page path never reaches the establishment's re-affirmation. */ },
  startOverlayHandling: async (): Promise<void> => { /* No overlay poll runs on the closed-page path. */ },
  syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
};

beforeEach(() => {

  opens = 0;
});

describe("createPageWithCapture - closed-page turn recursion", () => {

  test("recurses on a fresh page and fails with the terminal message after the retry cap", async () => {

    // The cap is read by reference, so the count below moves with it, and a cap that allowed no retry would leave the row no recursion to read.
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- A literal cap settles the type, and the precondition guards the edit that moves it.
    assert.ok(MAX_PAGE_CLOSED_RETRIES >= 1, "the cap allows a retry, so the closed page has a recursion to drive");

    const profile = makeProfile({ staticCapture: true });

    await assert.rejects(
      createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile, settings: makeStreamSettings(), signal: new AbortController().signal,
        skipManifestInterception: true, surface: { height: 1080, width: 1920 }, url: "https://closed.example/live" }, deps),
      { constructor: PageClosedRetriesExhaustedError, message: "Chrome crashed too many times during capture initialization." },
      "the closed-page recursion exhausts the retry cap and throws the terminal error, typed"
    );

    assert.ok(opens > 1, "the closed page was retried on a fresh one");
    assert.equal(opens, MAX_PAGE_CLOSED_RETRIES + 1, "one open for the first attempt and one for each retry the cap allows, and no more");
  });

  test("stops before the recursion when the stream was terminated during the turn wait, opening no second page", async () => {

    /* The turn wait the recursion follows is bounded by the lock rather than by the stream, so the stream's signal is read before a fresh page is opened. The
     * termination lands here while the first page is being opened, and the turn then finds that page closed, so the recursion is the next step a terminated
     * stream would take.
     */
    const termination = new AbortController();
    const rowDeps: CreatePageWithCaptureDeps = {

      ...deps,
      openSharedWindowTab: async (): Promise<Page> => {

        opens++;
        termination.abort();

        return makeClosedStubPage();
      }
    };

    await assert.rejects(
      createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }), settings: makeStreamSettings(),
        signal: termination.signal, skipManifestInterception: true, surface: { height: 1080, width: 1920 }, url: "https://closed.example/live" }, rowDeps),
      (error: unknown) => error === termination.signal.reason, "the stream's abort is the establishment's failure");

    assert.equal(opens, 1, "exactly one page was opened, the recursion never running");
  });
});

describe("createPageWithCapture - the capture start's signal", () => {

  test("hands the capture start the lock's signal, which the caller's deadline aborts", async (t) => {

    /* The start runs under the capture lock's signal, so a start the caller's deadline abandoned is ended inside the recording rather than left running on a page
     * the establishment has already given up on. The start here never answers. The module's lock runs on the system clock, so the deadline is spent on the
     * mocked platform timers, and the row reads the deadline's rejection as the tune's failure and the signal the start was handed as aborted by it. The start is
     * released once the row has read it, so the lock's turn is free again for any row after this one.
     */
    t.mock.timers.enable({ apis: ["setTimeout"] });

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const entered = Promise.withResolvers<void>();
    const held = Promise.withResolvers<CaptureStream>();
    const signals: AbortSignal[] = [];

    const rowDeps: CreatePageWithCaptureDeps = {

      ...deps,
      acquireCaptureStream: async (_page: Page, _options: CaptureStreamOptions, context: AcquireCaptureStreamContext): Promise<CaptureStream> => {

        signals.push(context.signal);
        entered.resolve();

        return held.promise;
      },
      openSharedWindowTab: async (): Promise<Page> => makeOpenStubPage()
    };

    const establishing = createPageWithCapture({ bitrateMode: "variable", codecString: "avc1.64002A", profile: makeProfile({ staticCapture: true }),
      settings: makeStreamSettings(), signal: new AbortController().signal, skipManifestInterception: true, surface: { height: 1080, width: 1920 },
      url: "https://open.example/live" }, rowDeps);

    // Observed at once, so the rejection the deadline produces is never an unhandled one; the assertion below reads the same promise.
    void establishing.catch(() => { /* Read by the assertion below. */ });

    try {

      await entered.promise;

      const [handed] = signals;

      assert.equal(handed?.aborted, false, "precondition: the start is running under a live signal");

      t.mock.timers.tick(CONFIG.streaming.navigationTimeout);

      await assert.rejects(establishing, (error: unknown) => {

        assert.ok(error instanceof Error);
        assert.equal(error.message, STREAM_INIT_TIMEOUT_MESSAGE);

        return true;
      }, "the caller's deadline is the tune's failure");

      assert.equal(signals.length, 1, "one start was made");
      assert.equal(handed.aborted, true, "and the signal it was handed is the lock's, which the deadline aborted");
    } finally {

      held.reject(new Error("The row released the start it held."));
    }
  });
});
