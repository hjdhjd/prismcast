/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamLimit.test.ts: Unit tests for the stream limit screen watch. The in-page read runs against a synthetic happy-dom document, so the rows read that a
 * sentence counts only in the page's shown text. The one-read check and the watch run on a page double that answers the in-page read by name, and the watch runs
 * on a TestClock, so its cadence and its end under the signal are read on virtual time.
 */

import { StreamLimitError, readStreamLimitScreen, streamLimitShows, watchForStreamLimit } from "./streamLimit.ts";
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import type { Page } from "puppeteer-core";
import assert from "node:assert/strict";
import { withDocument } from "../../testing.helpers.ts";

// The sentence every row's screen renders.
const SCREEN_TEXT = "You can only stream video in one browser tab at a time";

/**
 * Builds a page double whose evaluate answers the in-page read by name with the row's answer, which may reject, and records the sentence each read was handed.
 * Any other evaluate answers a bare true, the shape a double answers a read it does not know with.
 * @param answer - The row's answer to the in-page read.
 * @returns The page and the sentence of every read, in order.
 */
function makeLimitPage(answer: () => Promise<unknown>): { page: Page; reads: string[] } {

  const reads: string[] = [];
  const page = {

    evaluate: async (fn: { name: string }, screenText?: string): Promise<unknown> => {

      if(fn.name !== "readStreamLimitScreen") {

        return true;
      }

      reads.push(screenText ?? "");

      return answer();
    },
    isClosed: (): boolean => false
  } as unknown as Page;

  return { page, reads };
}

describe("readStreamLimitScreen", () => {

  test("reads the sentence in the page's shown text", () => {

    const read = withDocument("<div class=\"modal\"><p>" + SCREEN_TEXT + ". Close the other tab to keep watching.</p></div>",
      () => readStreamLimitScreen(SCREEN_TEXT));

    assert.deepEqual(read, { present: true });
  });

  test("reads no screen on a page without the sentence", () => {

    assert.deepEqual(withDocument("<div class=\"player\"><video></video></div>", () => readStreamLimitScreen(SCREEN_TEXT)), { present: false });
  });

  test("reads no screen when the page carries the sentence hidden, as a screen it has not shown", () => {

    const read = withDocument("<div class=\"player\"><video></video></div><div style=\"display: none\"><p>" + SCREEN_TEXT + "</p></div>",
      () => readStreamLimitScreen(SCREEN_TEXT));

    assert.deepEqual(read, { present: false }, "hidden text never reads as the screen");
  });
});

describe("streamLimitShows", () => {

  test("counts a read whose present field is exactly true, handing the read the declared sentence", async () => {

    const { page, reads } = makeLimitPage(async () => ({ present: true }));

    assert.equal(await streamLimitShows(page, SCREEN_TEXT, new TestClock()), true);
    assert.deepEqual(reads, [SCREEN_TEXT], "one read, of the declared sentence");
  });

  test("counts no screen for an answer of another shape, or for a read that fails", async () => {

    for(const answer of [ async (): Promise<unknown> => ({ present: false }), async (): Promise<unknown> => ({}),
      async (): Promise<unknown> => ({ present: "true" }), async (): Promise<unknown> => true,
      async (): Promise<unknown> => Promise.reject(new Error("Execution context was destroyed, most likely because of a navigation.")) ]) {

      // eslint-disable-next-line no-await-in-loop -- Each answer reads in turn.
      assert.equal(await streamLimitShows(makeLimitPage(answer).page, SCREEN_TEXT, new TestClock()), false);
    }
  });
});

describe("watchForStreamLimit", () => {

  test("answers once the screen shows, at the first read after it, on the watch's cadence", async () => {

    const clock = new TestClock();
    let shown = false;
    const { page, reads } = makeLimitPage(async () => ({ present: shown }));
    const running = watchForStreamLimit(page, { clock, screenText: SCREEN_TEXT, signal: new AbortController().signal });

    clock.schedule(() => { shown = true; }, 600);
    await drainClock(clock);

    assert.equal(await running, true, "the screen answers the watch");
    assert.equal(clock.now(), 750, "found at the first read after it showed, one cadence apart");
    assert.equal(reads.length, 4, "a read at the start and one per cadence after it");
  });

  test("answers false when its signal ends it, leaving nothing on the clock", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const { page } = makeLimitPage(async () => ({ present: false }));
    const running = watchForStreamLimit(page, { clock, screenText: SCREEN_TEXT, signal: controller.signal });

    await settle();
    controller.abort();

    assert.equal(await running, false, "an ended watch answers false");
    assert.equal(clock.pending, 0, "and leaves nothing on the clock");
  });
});

describe("StreamLimitError", () => {

  test("names the service in the tune's failure", () => {

    const error = new StreamLimitError("DirecTV Stream");

    assert.equal(error.message, "Tune failed: DirecTV Stream is at its stream limit.");
    assert.equal(error.name, "StreamLimitError");
  });
});
