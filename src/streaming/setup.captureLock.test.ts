/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.captureLock.test.ts: Setup-tier test for createPageWithCapture's integration with the capture lock. It asserts the closed-page recursion: when the page is found
 * already closed at the instant its capture turn is granted (a browser crash during the turn-wait), the lock task throws a typed PageClosedDuringTurnError, the caller
 * recurses on a fresh page outside the lock, and after MAX_PAGE_CLOSED_RETRIES it fails with the terminal message. The pages the attempts open are counted, so the
 * row reads that the recursion ran and stopped at the cap rather than only that the terminal message arrived. The test drives createPageWithCapture through its
 * CreatePageWithCaptureDeps collaborators with a stub browser whose pages report isClosed() true, so the acquisition is never reached and no real Chrome runs. The
 * wedge and deadline mechanics are covered at the primitive tier in captureLock.test.ts; this test asserts only the setup-side wiring.
 */
import type { Browser, Page } from "puppeteer-core";
import { MAX_PAGE_CLOSED_RETRIES, createPageWithCapture } from "./setup.ts";
import { beforeEach, describe, test } from "node:test";
import type { CaptureStream } from "../browser/tabCapture.ts";
import type { CreatePageWithCaptureDeps } from "./setup.ts";
import type { PixelSize } from "../types/index.ts";
import assert from "node:assert/strict";
import { makeProfile } from "../config/profiles.helpers.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";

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
  emulateCaptureSurface: async (): Promise<PixelSize> => ({ height: 1080, width: 1920 }),
  getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => makeClosedStubPage() } as unknown as Browser),
  installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
  openSharedWindowTab: async (): Promise<Page> => {

    opens++;

    return makeClosedStubPage();
  },
  reaffirmCaptureSurface: async (): Promise<void> => { /* The closed-page path never reaches the establishment's re-affirmation. */ },
  resolveFFmpegPath: async (): Promise<string> => "ffmpeg",
  spawnFFmpeg: (): never => { throw new Error("The FFmpeg spawn must not run when the page is already closed at turn grant."); },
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
      createPageWithCapture({ codec: "h264", profile, settings: makeStreamSettings(), skipManifestInterception: true, streamId: "closed-test",
        surface: { height: 1080, width: 1920 }, url: "https://closed.example/live" }, deps),
      (error: unknown) => (error instanceof Error) && (error.message === "Browser crashed too many times during capture initialization."),
      "the closed-page recursion exhausts the retry cap and throws the terminal error"
    );

    assert.ok(opens > 1, "the closed page was retried on a fresh one");
    assert.equal(opens, MAX_PAGE_CLOSED_RETRIES + 1, "one open for the first attempt and one for each retry the cap allows, and no more");
  });
});
