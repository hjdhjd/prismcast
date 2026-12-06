/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selection.test.ts: Unit tests for selection.ts: buildVideoSelectorType (a pure profile->string mapper), injectVideoSelector, which registers its in-page script
 * via page.evaluateOnNewDocument and whose registered selection the rows also run against a synthetic document, and findVideoContext.
 *
 * The video context's own waits, findVideoContext's iframe wait and its search of the page's frames, hold their windows on the shared page wait: the iframe
 * wait the video timeout, whose give-up rejects the search, and the frame search the iframe delay, which the stream's end cuts short to the main-page
 * fallback.
 */

import type { Element, Window } from "happy-dom";
import { LOG, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../../utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { buildVideoSelectorType, findVideoContext, injectVideoSelector } from "./selection.ts";
import { captureCallback, makePageStub } from "./element.helpers.ts";
import { describe, test } from "node:test";
import { makeFakePage, registeredScript, selectedVideoId, withDocument } from "../../../testing.helpers.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { Nullable } from "../../../types/index.ts";
import type { VideoPresenceResult } from "./element.ts";
import assert from "node:assert/strict";
import { checkVideoPresence } from "./element.ts";
import { isPageWaitError } from "../../page/pageWait.ts";
import { makeProfile } from "../../../config/profiles/profiles.helpers.ts";

/* makeProfile builds a ResolvedSiteProfile literal with all required fields populated to safe defaults. Tests override only the fields they care about - typically
 * selectReadyVideo to flip the selector type. The object is intentionally minimal because the modules under video/ only read selectReadyVideo and a few other flags from
 * ResolvedSiteProfile during the tested paths.
 */

describe("buildVideoSelectorType", () => {

  test("returns 'selectReadyVideo' when the profile has selectReadyVideo true", () => {

    assert.equal(buildVideoSelectorType(makeProfile({ selectReadyVideo: true })), "selectReadyVideo", "true flag -> selectReadyVideo");
  });

  test("returns 'selectFirstVideo' when the profile has selectReadyVideo false", () => {

    assert.equal(buildVideoSelectorType(makeProfile({ selectReadyVideo: false })), "selectFirstVideo", "false flag -> selectFirstVideo");
  });

  test("returns 'selectFirstVideo' on a default profile (the documented baseline)", () => {

    // Boundary: the default profile defaults selectReadyVideo to false, which corresponds to the standard single-video case.
    assert.equal(buildVideoSelectorType(makeProfile()), "selectFirstVideo", "default profile -> selectFirstVideo");
  });
});

describe("injectVideoSelector", () => {

  test("registers exactly one evaluateOnNewDocument call (the persistent injection)", async () => {

    const { page, stub } = makePageStub();

    await injectVideoSelector(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 1, "evaluateOnNewDocument called exactly once");
    assert.equal(stub.evaluateCalls, 0, "no immediate evaluate call - injection runs on the next navigation");
  });

  test("a second call results in a second registration (repeat calls are not collapsed at this layer)", async () => {

    // Boundary: the helper does not gate on a registered flag - duplicate calls register duplicate handlers, so the injected script runs twice on each new document.
    // Each run merely reassigns the same window.__prismcastSelectVideo global, which is safe to call more than once, so the net effect is a no-op; we lock the
    // surface contract here.
    const { page, stub } = makePageStub();

    await injectVideoSelector(page);
    await injectVideoSelector(page);

    assert.equal(stub.evaluateOnNewDocumentCalls, 2, "second call adds a second registration");
  });
});

// What a row reads and sets on its page of fixture videos.
interface FixtureVideos {

  // The presence check's own page function, run against the fixture with the type it is handed.
  readonly presence: (type: string) => VideoPresenceResult;

  // The id of the video the injected selection answers for the type, selectReadyVideo unless the row names another, or null when it answers none. Rows read ids
  // rather than elements, because an assertion that fails on a synthetic element never settles its report.
  readonly selected: (type?: string) => Nullable<string>;

  // Sets one video's readyState or whether it has ended, which the synthetic document leaves to the row because it runs no media pipeline.
  readonly set: (id: string, state: { ended?: boolean; readyState?: number }) => void;

  // The window backing the fixture.
  readonly window: Window;
}

/**
 * Runs a row against a page of fixture videos in the order the ids name them, with the registered selection installed as a new document's is. Every video
 * carries a src, as a real player's does, because the selection reads a video with no source as one its player emptied, and each starts at readyState 0, not
 * ended. Each keeps the address it loaded as its currentSrc whatever later becomes of its src attribute, as Chrome does (measured 2026-11-01), where the synthetic
 * document would derive it from the src.
 * @param scripts - The registered selection and the presence check's page function.
 * @param scripts.presence - The presence check's page function.
 * @param scripts.selection - The registered selection.
 * @param ids - The videos' ids, in document order.
 * @param run - The row's steps.
 */
function withVideos(scripts: { presence: (type: string) => VideoPresenceResult; selection: () => void }, ids: readonly string[],
  run: (videos: FixtureVideos) => void): void {

  withDocument(ids.map((id) => "<video id=\"" + id + "\" src=\"https://cdn.test/" + id + ".m3u8\"></video>").join(""), (window) => {

    const states = new Map<string, { ended: boolean; readyState: number }>(ids.map((id) => [ id, { ended: false, readyState: 0 } ]));

    for(const video of Array.from(window.document.querySelectorAll("video"))) {

      const loaded = video.getAttribute("src") ?? "";

      Object.defineProperty(video, "currentSrc", { configurable: true, get: (): string => loaded });
      Object.defineProperty(video, "ended", { configurable: true, get: (): boolean => states.get(video.id)?.ended ?? false });
      Object.defineProperty(video, "readyState", { configurable: true, get: (): number => states.get(video.id)?.readyState ?? 0 });
    }

    scripts.selection();

    run({

      presence: scripts.presence,
      selected: (type = "selectReadyVideo"): Nullable<string> => selectedVideoId(window, type),
      set: (id, state): void => { states.set(id, { ended: false, readyState: 0, ...states.get(id), ...state }); },
      window
    });
  });
}

/* The selection injectVideoSelector registers, run against a synthetic document. On a profile that selects a ready video it keeps the video it chose until that
 * video ends, leaves the page, or reads below ready with no source while another video reads ready, answering it while it reads ready and none while it reads below;
 * on any other profile it answers the first video and keeps nothing.
 */
describe("the injected video selection", () => {

  // The scripts every row runs, captured once: the registered selection and the presence check's page function.
  const scripts = async (): Promise<{ presence: (type: string) => VideoPresenceResult; selection: () => void }> => ({

    presence: await captureCallback<(type: string) => VideoPresenceResult>(async (context) => checkVideoPresence(context, "selectReadyVideo")),
    selection: await registeredScript(injectVideoSelector)
  });

  test("keeps its choice when an earlier video readies", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "an earlier video that readies after the choice does not take it");
    });
  });

  test("answers none while its choice reads below ready, even beside a ready video, and the same video once it readies again", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the video reading ready is chosen");

      set("a", { readyState: 2 });
      set("b", { readyState: 4 });

      assert.equal(selected(), null, "a choice below ready is answered as none, with another video ready beside it");

      set("a", { readyState: 3 });

      assert.equal(selected(), "a", "and the same video is answered once it reads ready again");
    });
  });

  test("gives way once its choice ends, to the next video reading ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      set("a", { ended: true });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "an ended choice gives way to the video that reads ready");
    });
  });

  test("gives way once its choice leaves the page", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set, window }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      window.document.getElementById("a")?.remove();
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "a removed choice gives way to a fresh pick");
    });
  });

  test("passes over an ended video when it makes a fresh pick", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      set("a", { ended: true, readyState: 4 });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "the first video reading ready that has not ended is chosen");
    });
  });

  test("answers none while no video reads ready, then the first to ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set }) => {

      assert.equal(selected(), null, "no video reading ready is no video selected");

      set("b", { readyState: 3 });

      assert.equal(selected(), "b", "the first video to read ready is chosen");
    });
  });

  test("keeps nothing on a profile that selects the first video", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, window }) => {

      assert.equal(selected("selectFirstVideo"), "a", "the first video in the document is answered, ready or not");

      window.document.getElementById("a")?.remove();

      assert.equal(selected("selectFirstVideo"), "b", "and the first that stands once it leaves, with nothing remembered");
    });
  });

  test("answers an ended choice that no other video can replace, without remembering it", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      set("a", { ended: true });

      assert.equal(selected(), "a", "an ended choice with no other video ready is still answered, so its end can be read");

      set("a", { ended: false });
      set("b", { readyState: 4 });

      assert.equal(selected(), "b", "and nothing was remembered, so the next pick is the first video reading ready");
    });
  });

  test("gives way when its choice loses its source to a video reading ready, remembering that one, and keeps a choice that still has a source", async () => {

    const captured = await scripts();

    // A page removes its player's src or empties it, and the video keeps the address it loaded as its currentSrc all the same.
    const empties = [ (video: Nullable<Element>): void => { video?.removeAttribute("src"); }, (video: Nullable<Element>): void => { video?.setAttribute("src", ""); } ];

    for(const empty of empties) {

      withVideos(captured, [ "a", "b" ], ({ selected, set, window }) => {

        set("a", { readyState: 4 });

        assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

        empty(window.document.getElementById("a"));
        set("a", { readyState: 0 });
        set("b", { readyState: 4 });

        assert.equal(selected(), "b", "a choice whose src was removed or emptied gives way to the video reading ready");

        window.document.getElementById("a")?.setAttribute("src", "https://cdn.test/a.m3u8");
        set("a", { readyState: 4 });

        assert.equal(selected(), "b", "which is remembered, so the earlier video readying again does not take it back");
      });
    }

    withVideos(captured, [ "e", "f" ], ({ selected, set, window }) => {

      const childSourced = window.document.getElementById("e");

      childSourced?.removeAttribute("src");
      childSourced?.insertAdjacentHTML("beforeend", "<source src=\"https://cdn.test/e.m3u8\">");
      set("e", { readyState: 4 });

      assert.equal(selected(), "e", "precondition: the video playing from a source child is chosen");

      set("e", { readyState: 2 });
      set("f", { readyState: 4 });

      assert.equal(selected(), null, "a choice with a source child and no src of its own is kept below ready, beside a ready video");
    });

    withVideos(captured, [ "i", "j" ], ({ selected, set, window }) => {

      const emptied = window.document.getElementById("i");

      emptied?.setAttribute("src", "");
      emptied?.insertAdjacentHTML("beforeend", "<source src=\"https://cdn.test/i.m3u8\">");
      set("i", { readyState: 4 });

      assert.equal(selected(), "i", "precondition: the video with an empty src beside a source child is chosen while it reads ready");

      set("i", { readyState: 2 });
      set("j", { readyState: 4 });

      assert.equal(selected(), "j", "an empty src is what the video plays from over its source child, so the choice below ready gives way to the video reading ready");
    });

    withVideos(captured, [ "g", "h" ], ({ selected, set, window }) => {

      const wrapped = window.document.getElementById("g");

      wrapped?.removeAttribute("src");
      wrapped?.insertAdjacentHTML("beforeend", "<div><source src=\"https://cdn.test/g.m3u8\"></div>");
      set("g", { readyState: 4 });

      assert.equal(selected(), "g", "precondition: the video with a source only inside a wrapper is chosen");

      set("g", { readyState: 2 });
      set("h", { readyState: 4 });

      assert.equal(selected(), "h", "a source inside a wrapper is no source child, so the choice below ready gives way to the video reading ready");
    });

    withVideos(captured, [ "c", "d" ], ({ selected, set, window }) => {

      const objectSourced = window.document.getElementById("c");

      objectSourced?.removeAttribute("src");
      Object.defineProperty(objectSourced, "srcObject", { configurable: true, get: (): object => ({}) });
      set("c", { readyState: 4 });

      assert.equal(selected(), "c", "precondition: the video playing from a source object is chosen");

      set("c", { readyState: 2 });
      set("d", { readyState: 4 });

      assert.equal(selected(), null, "a choice with a source object and no source URL is kept below ready, beside a ready video");
    });
  });

  test("keeps a choice whose src is removed while it still reads ready beside a ready video, and gives way once it reads below ready", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ selected, set, window }) => {

      set("a", { readyState: 3 });

      assert.equal(selected(), "a", "precondition: the first video reading ready is chosen");

      // A page removes its player's src with no load, so the video reads ready on.
      window.document.getElementById("a")?.removeAttribute("src");
      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "a choice still reading ready with no source is kept beside a video reading ready");

      set("a", { readyState: 2 });

      assert.equal(selected(), "b", "and gives way to the video reading ready once it reads below ready");
    });
  });

  test("keeps a choice that lost its source while nothing else reads ready, and answers it once it readies beside another ready video", async () => {

    withVideos(await scripts(), [ "b", "a" ], ({ selected, set, window }) => {

      set("a", { readyState: 4 });

      assert.equal(selected(), "a", "precondition: the one video reading ready is chosen");

      window.document.getElementById("a")?.removeAttribute("src");
      set("a", { readyState: 0 });

      assert.equal(selected(), null, "a choice with no source and nothing else ready is kept, and answers none");

      window.document.getElementById("a")?.setAttribute("src", "https://cdn.test/a.m3u8");
      set("a", { readyState: 3 });
      set("b", { readyState: 4 });

      assert.equal(selected(), "a", "and it is answered once its source returns and it reads ready, the earlier video ready beside it");
    });
  });

  test("reports presence through the selection, so a choice below ready is no video found beside another ready video", async () => {

    withVideos(await scripts(), [ "a", "b" ], ({ presence, selected, set, window }) => {

      const installed = (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo;

      delete (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo;
      set("a", { readyState: 4 });

      assert.equal(presence("selectReadyVideo").readyVideoFound, false, "a document without the selection reports no video found");

      (window as unknown as { __prismcastSelectVideo?: unknown }).__prismcastSelectVideo = installed;

      assert.equal(selected(), "a", "precondition: the video reading ready is chosen");

      set("a", { readyState: 2 });
      set("b", { readyState: 4 });

      assert.deepEqual(presence("selectReadyVideo"), { anyVideoExists: true, maxReadyState: 4, readyVideoFound: false, videoCount: 2 },
        "presence finds no video while the choice reads below ready, the other video ready beside it");

      set("a", { readyState: 3 });

      assert.equal(presence("selectReadyVideo").readyVideoFound, true, "and finds one once the choice reads ready again");
    });
  });
});

describe("findVideoContext - the iframe wait and the frame search on the shared page wait", () => {

  test("holds the iframe wait for the video timeout on the clock it is handed, and its give-up rejects the search", async (t) => {

    t.mock.method(LOG, "debug", () => undefined);

    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let outcome: unknown = "pending";

    findVideoContext(fake.page, makeProfile({ needsIframeHandling: true }), clock).then(() => { outcome = "resolved"; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(CONFIG.streaming.videoTimeout - 1);
    await settle();

    assert.equal(outcome, "pending", "the iframe wait holds for the video timeout");
    assert.deepEqual(fake.selectorWaits.map((call) => [ call.args[0], (call.args[1] as { timeout?: number }).timeout ]), [[ "iframe", 0 ]],
      "an iframe wait with Puppeteer's own timer off");

    clock.advance(1);
    await settle();

    assert.ok(isPageWaitError(outcome), "and gives up there, rejecting the search with the page wait's give-up");
    assert.equal(outcome.elapsedMs, CONFIG.streaming.videoTimeout, "one video timeout in");
  });

  test("falls back to the main page at once when the stream ends during the frame search, ahead of the iframe delay", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => undefined);
    const stream = new AbortController();

    registerAbortController("video-context-stream", stream);
    t.after(() => { unregisterAbortController("video-context-stream"); });

    // The page's only frame is its main frame, which the search skips, so every scan misses and only the iframe delay or the stream's end can end the search.
    const clock = new TestClock();
    const fake = makeFakePage({ clock, documentReadyState: "complete", onWaitForSelector: (call): void => { call.resolve({}); } });

    Object.assign(fake.page, { frames: (): unknown[] => [fake.page.mainFrame()] });

    let outcome: unknown = "pending";

    runWithStreamContext({ streamId: "video-context-stream" }, async () => findVideoContext(fake.page, makeProfile({ needsIframeHandling: true }), clock))
      .then((context) => { outcome = context; }, (error: unknown) => { outcome = error; });
    await settle();
    clock.advance(400);
    await settle();

    assert.equal(outcome, "pending", "precondition: the search is still scanning");

    stream.abort(new Error("The stream ended."));
    await settle();

    assert.equal(outcome, fake.page, "the search falls back to the main page at once");
    assert.equal(clock.now(), 400, "well ahead of the iframe delay");
    assert.ok(debug.mock.calls.some((call) => String(call.arguments[1]).includes("falling back to the main page context")), "reporting its fallback");
  });
});
