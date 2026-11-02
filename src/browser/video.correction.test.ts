/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * video.correction.test.ts: Unit tests for the fullscreen correction in video.ts: the read of the fullscreen chain a native sequence sets up, the correction
 * that restores that chain inside a tab hold on the fullscreen queue, and the watch a page reports each fullscreen change through.
 *
 * The page functions run for real. The video's document is a synthetic one with the top-layer shim installed on its video, so a lowering, a request and the
 * fullscreen element they leave behind are read off the document the way a page shows them, and the context double's evaluate runs each function it is handed
 * against that document. A frame on the way up is a double of its own: it carries parentFrame(), frameElement() and detached, and its evaluate runs the function
 * in a document of its own whose fullscreen element is the frame below it, another element, or none, as the row scripts it. An exit in that document changes
 * what it holds as the row scripts, and a request that meets a video not already its document's fullscreen element makes each ancestor the row links to the
 * video hold the frame below it, while a request on a video its document already holds changes nothing above it, as Chrome answers one. The tab-selection
 * primitive is a double recording each hold and its ceiling, and every bound - the queue entry's, each evaluate's, each lookup's and each settle's - runs on the
 * row's virtual clock, so a lapse is something a row advances to rather than waits out.
 *
 * The fullscreen queue is the module's own, shared by every row in this file, so each row lets its entries finish before it ends. A row whose correction can
 * settle in a frame drains the clock before it ends, reading its answer after the drain or off a flag with the drain in a finally, so a correction a
 * regression leaves reading ends inside its own row rather than holding the queue against every row after it.
 */
import type { CapturedLogLine, TopLayerShim } from "../testing.helpers.ts";
import type { Element, Window } from "happy-dom";
import { EvaluateAbortError, LOG, formatError, formatProseDuration } from "../utils/index.ts";
import type { Frame, Page } from "puppeteer-core";
import type { FullscreenDeps, FullscreenRestore } from "./video.ts";
import type { Nullable, ResolvedSiteProfile } from "../types/index.ts";
import { TestClock, advanceThroughSchedule, drainClock } from "homebridge-plugin-utils/testing";
import { assertTopLayerShowing, capturingLog, flushMicrotasks, installTopLayerShim, seedVideoSelector, withDocument } from "../testing.helpers.ts";
import { describe, test } from "node:test";
import { ensureFullscreen, installFullscreenWatch, readFullscreenOwner, restoreVideoFullscreen, watchFullscreenChanges } from "./video.ts";
import { LoginOnScreenError } from "./tabSelection.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { waitWithSignal } from "homebridge-plugin-utils";

// The video selector type every row drives. Which strategy it names is immaterial here - it is carried through to the page-side selector unread.
const SELECTOR_TYPE = "selectFirstVideo";

// The fixture the video's document holds: the video, and the container that stands for a player's own fullscreen element.
const FIXTURE = "<div id=\"c\"><video id=\"v\"></video></div>";

// The module's FULLSCREEN_QUEUE_TIMEOUT, FULLSCREEN_SELECTION_CEILING_MS, FULLSCREEN_CHAIN_POLL_MS and FULLSCREEN_CHAIN_SETTLE_MS, which it keeps to itself, so a
// row reads its lapses, its holds and its settles against these values.
const QUEUE_BOUND_MS = 10000;
const SELECTION_CEILING_MS = 6000;
const CHAIN_POLL_MS = 100;
const CHAIN_SETTLE_MS = 1000;

// The reads a frame's settle makes when nothing satisfies it: one at once, then one at each cadence up to and including its bound.
const SETTLE_READS = (CHAIN_SETTLE_MS / CHAIN_POLL_MS) + 1;

// The debug lines the correction writes under browser:video.
const LINE_L = "Restoring the fullscreen to the video failed: %s.";
const LINE_M = "The video's fullscreen request resolved, and the fullscreen chain still does not hold the video.";

// What an ancestor document holds as its fullscreen element: the frame below it on the way to the video, another element, none, or a read that fails.
type AncestorHold = Error | "frame" | "none" | "other";

// What an ancestor double's document answers from, which a row scripts before the correction and reads after it.
interface AncestorState {

  // What the document holds once an exit there runs.
  afterExit: Exclude<AncestorHold, Error>;

  // How many exits the document answered.
  exits: number;

  // What the document holds.
  hold: AncestorHold;
}

// An ancestor frame double: the frame, the handles its lookups handed out, and the state its document answers from.
interface AncestorDouble {

  readonly frame: Frame;
  readonly handles: HandleDouble[];
  readonly state: AncestorState;
}

// One evaluate a document double was handed, with the function and the arguments it carried.
interface EvaluateCall {

  readonly args: unknown[];
  readonly fn: (...args: unknown[]) => unknown;
}

// What a row's handler answers for an evaluate: a promise standing in for the evaluate's own answer, or undefined to run the function against the document.
type EvaluateHook = (call: EvaluateCall, index: number) => Promise<unknown> | undefined;

// A frame-element handle double, counting its releases.
interface HandleDouble {

  disposals: number;
  readonly dispose: () => Promise<void>;

  // The frame whose element the handle stands for, absent for a handle a row builds for itself.
  readonly frame?: Frame;
}

/**
 * The video's document a row runs in: the video and its container, with the top-layer shim installed on the video and the page-side selector answering it.
 * @param window - The window withDocument backs the fixture with.
 * @returns The fixture's elements and the shim's state.
 */
function openVideoDocument(window: Window): { container: Element; topLayer: TopLayerShim; video: Element } {

  const video = window.document.getElementById("v");
  const container = window.document.getElementById("c");

  assert.ok(video && container, "the fixture holds the video and its container");

  seedVideoSelector(window, video);

  return { container, topLayer: installTopLayerShim(window, [video]), video };
}

/**
 * Raises the video the way the monitor's styling leaves it: carrying the popover attribute and showing in the top layer.
 * @param topLayer - The shim's state.
 * @param video - The fixture's video.
 */
function raise(topLayer: TopLayerShim, video: Element): void {

  video.setAttribute("popover", "manual");
  topLayer.showing.push(video);
}

/**
 * Reads the inline style declaration the styling writes its properties, and their priority, into.
 * @param element - The fixture's video.
 * @returns The element's inline style declaration.
 */
function styleOf(element: Element): CSSStyleDeclaration {

  return (element as unknown as HTMLElement).style;
}

/**
 * Builds a handle double for a frame's element.
 * @param frame - The frame whose element the handle stands for. Defaults to none, a handle no ancestor holds.
 * @returns The handle double.
 */
function makeHandle(frame?: Frame): HandleDouble {

  const handle: HandleDouble = {

    disposals: 0,
    dispose: async (): Promise<void> => {

      handle.disposals++;
    },
    frame
  };

  return handle;
}

/**
 * Runs a page function in a document of its own whose fullscreen element is the one given, the way an ancestor frame's evaluate runs in that frame's document.
 * @param fullscreenElement - What the document's fullscreenElement answers.
 * @param fn - The page function's call.
 * @param exitFullscreen - What the document's exitFullscreen() does. Defaults to leaving the document without one.
 * @returns What the page function returned.
 */
function runInDocument<T>(fullscreenElement: unknown, fn: () => T, exitFullscreen?: () => Promise<void>): T {

  return withDocument("", (window: Window): T => {

    Object.defineProperty(window.document, "fullscreenElement", { configurable: true, get: (): unknown => fullscreenElement });

    if(exitFullscreen) {

      Object.defineProperty(window.document, "exitFullscreen", { configurable: true, value: exitFullscreen });
    }

    return fn();
  });
}

/**
 * Builds an ancestor frame double: the top document unless it is handed a parent of its own. Its evaluate runs the function in a document whose fullscreen
 * element is the element of the frame below it when it holds that frame, another element when it holds one, and none when it holds none, or rejects with the
 * scripted error. The frame below it is whichever frame names this double as its parent, so a handle standing for that frame is the fullscreen element and a
 * handle standing for any other frame is not. An exit in that document leaves it holding what the row scripts, a document holding nothing refuses one with a
 * TypeError as the browser does, and each exit it answers is counted.
 * @param hold - What the ancestor's document holds.
 * @param options - The ancestor's own place in the chain and its exit.
 * @param options.afterExit - What the document holds once an exit there runs. Defaults to the frame below it, the takeover popped.
 * @param options.element - What the ancestor's own frame-element lookup answers, when it has a parent. Defaults to a fresh handle.
 * @param options.exitError - What an exit in the document rejects with. Defaults to none.
 * @param options.parent - The ancestor's parent frame, or none for the top document.
 * @returns The double, beside the handles its lookups handed out and the state its document answers from.
 */
function makeAncestor(hold: AncestorHold, options: { afterExit?: Exclude<AncestorHold, Error>; element?: Promise<Nullable<HandleDouble>>; exitError?: Error;
  parent?: Frame; } = {}): AncestorDouble {

  const handles: HandleDouble[] = [];
  const other = { other: true };
  const unnamedChild = { unnamedChild: true };
  const state: AncestorState = { afterExit: options.afterExit ?? "frame", exits: 0, hold };

  // The element this document holds when it holds the frame below it: the handle the call was handed when that handle stands for this double's child, and
  // otherwise the child's own element, which the call did not name.
  const childElement = (handed: unknown): unknown => ((handed as Nullable<HandleDouble> | undefined)?.frame?.parentFrame() === frame) ? handed : unnamedChild;

  const exitFullscreen = async (): Promise<void> => {

    if(options.exitError) {

      throw options.exitError;
    }

    if(state.hold === "none") {

      throw new TypeError("The document has no fullscreen element.");
    }

    state.exits++;
    state.hold = state.afterExit;
  };

  const frame = {

    detached: false,
    evaluate: async (fn: (...args: unknown[]) => unknown, ...args: unknown[]): Promise<unknown> => {

      if(state.hold instanceof Error) {

        throw state.hold;
      }

      const holding = (state.hold === "frame") ? childElement(args[0]) : ((state.hold === "other") ? other : null);

      return runInDocument(holding, () => fn(...args), exitFullscreen);
    },
    frameElement: async (): Promise<Nullable<HandleDouble>> => {

      if(options.element) {

        return options.element;
      }

      const handle = makeHandle(frame);

      handles.push(handle);

      return handle;
    },
    parentFrame: (): Nullable<Frame> => options.parent ?? null
  } as unknown as Frame;

  return { frame, handles, state };
}

/**
 * Links ancestor doubles to the video's request the way the browser answers one: a request that meets a video not already its document's fullscreen element
 * fullscreens every frame up to the top, so each linked ancestor then holds the frame below it, while a request on a video its document already holds changes
 * nothing above it.
 * @param topLayer - The shim's state, read for the video's own fullscreen at the request.
 * @param video - The fixture's video, whose shimmed request this wraps.
 * @param ancestors - The ancestor doubles the request reaches.
 * @param reflect - When the ancestors show a request that re-enters the chain: at once by default, or once the clock given passes the delay given, as an
 *   out-of-process ancestor does.
 */
function reenterOnRequest(topLayer: TopLayerShim, video: Element, ancestors: readonly AncestorDouble[], reflect?: { afterMs: number; clock: TestClock }): void {

  const request = (video as unknown as { requestFullscreen: () => Promise<void> }).requestFullscreen;

  const holdFrames = (): void => {

    for(const { state } of ancestors) {

      state.hold = "frame";
    }
  };

  Object.defineProperty(video, "requestFullscreen", {

    configurable: true,
    value: async (): Promise<void> => {

      const reentry = !Object.is(topLayer.fullscreenElement, video);

      await request();

      if(!reentry) {

        return;
      }

      if(reflect) {

        reflect.clock.schedule(holdFrames, reflect.afterMs);

        return;
      }

      holdFrames();
    }
  });
}

/**
 * Builds the context double for the video's document. As a frame it carries parentFrame(), frameElement() and detached; as the page's main document it carries
 * none of them. Its evaluate runs each function against the row's document, unless the row's hook answers it.
 * @param options - The context's place in the chain and the row's hook.
 * @param options.detached - Whether the frame reads detached. Defaults to false.
 * @param options.element - What the frame's element lookup answers. Defaults to a fresh handle for each lookup.
 * @param options.hook - Answers an evaluate in place of the document. Defaults to none.
 * @param options.parent - The frame's parent frame. A context with no parent is the page's main document.
 * @returns The double, the evaluates it was handed, the handles its lookups handed out, and its lookup count.
 */
function makeVideoContext(options: { detached?: boolean; element?: () => Promise<Nullable<HandleDouble>>; hook?: EvaluateHook; parent?: Frame } = {}):
{ calls: EvaluateCall[]; context: Frame | Page; handles: HandleDouble[]; lookups: () => number } {

  const calls: EvaluateCall[] = [];
  const handles: HandleDouble[] = [];

  let lookups = 0;

  const evaluate = async (fn: (...args: unknown[]) => unknown, ...args: unknown[]): Promise<unknown> => {

    const call = { args, fn };

    calls.push(call);

    return options.hook?.(call, calls.length - 1) ?? fn(...args);
  };

  if(!options.parent) {

    return { calls, context: { evaluate } as unknown as Page, handles, lookups: (): number => lookups };
  }

  const parent = options.parent;
  const context = {

    detached: options.detached ?? false,
    evaluate,
    frameElement: async (): Promise<Nullable<HandleDouble>> => {

      lookups++;

      if(options.element) {

        return options.element();
      }

      const handle = makeHandle(context);

      handles.push(handle);

      return handle;
    },
    parentFrame: (): Frame => parent
  } as unknown as Frame;

  return { calls, context, handles, lookups: (): number => lookups };
}

/**
 * Builds the page double a correction's tab hold names. Its evaluate runs in a document whose fullscreen element is the video's frame and whose page-side selector
 * finds no video, the top page of an embedded player, so a read aimed at the page rather than at the video's own document answers differently.
 * @returns The page double.
 */
function makeTopPage(): Page {

  const frameElement = { frame: true };

  return {

    evaluate: async (fn: (...args: unknown[]) => unknown, ...args: unknown[]): Promise<unknown> => runInDocument(frameElement, () => fn(...args))
  } as unknown as Page;
}

/**
 * Builds the injected collaborators: the row's clock and a selection primitive recording each hold, its ceiling and its signal, and its selection and release.
 * Like the selection executor, the primitive settles its caller at the signal's abort while the hold itself runs on.
 * @param clock - The clock every bound of the correction runs on.
 * @param hold - Stands in for the hold itself, around the body, when a row needs to delay its grant or its give-back, handed the hold's signal so a row can grant
 *   as the executor does. Defaults to running the body at once.
 * @returns The deps, the ceiling and the signal each hold asked for, and the shared timeline.
 */
function makeDeps(clock: TestClock, hold?: <T>(body: () => Promise<T>, signal?: AbortSignal) => Promise<T>):
{ ceilings: (number | undefined)[]; deps: FullscreenDeps; signals: (AbortSignal | undefined)[]; timeline: string[] } {

  const ceilings: (number | undefined)[] = [];
  const signals: (AbortSignal | undefined)[] = [];
  const timeline: string[] = [];

  const deps: FullscreenDeps = {

    clock,
    withTabSelected: async <T>(_page: Page, body: () => Promise<T>, context?: { ceilingMs?: number; signal?: AbortSignal }): Promise<T> => {

      ceilings.push(context?.ceilingMs);
      signals.push(context?.signal);
      timeline.push("select");

      const held = (async (): Promise<T> => {

        try {

          return await (hold ? hold(body, context?.signal) : body());
        } finally {

          timeline.push("release");
        }
      })();

      return context?.signal ? waitWithSignal(held, context.signal) : held;
    }
  };

  return { ceilings, deps, signals, timeline };
}

/**
 * Captures the debug lines for the life of a row.
 * @param t - The test context whose mock registry restores LOG.debug at row end.
 * @returns The captured lines.
 */
function captureDebug(t: TestContext): () => CapturedLogLine[] {

  const { lines, logger } = capturingLog();

  t.mock.method(LOG, "debug", logger.debug);

  return lines;
}

/**
 * The messages of the captured lines the correction writes, in order.
 * @param lines - The captured debug lines.
 * @returns The correction's messages.
 */
function correctionLines(lines: CapturedLogLine[]): string[] {

  return lines.filter(({ message }) => [ LINE_L, LINE_M ].includes(message)).map(({ message }) => message);
}

/**
 * Lets a row's correction run to the end of its queue entry: its answer, its give-back, and the queue's own advance.
 */
async function settleQueue(): Promise<void> {

  await flushMicrotasks(60);
}

// The profile a native sequence runs under, one whose sequence requests the video's fullscreen.
const PROFILE = { useRequestFullscreen: true } as unknown as ResolvedSiteProfile;

// When a lapse row's tab hold grants: late enough that a settle the body starts is still reading when the entry's bound lapses, and off the cadence's marks, so
// the lapse lands inside one of the settle's sleeps rather than beside a read.
const LATE_GRANT_MS = QUEUE_BOUND_MS - 450;

// When an in-flight row's tab hold grants: one read of a slowed ancestor before the entry's bound, so that read is still in flight when the bound lapses.
const IN_FLIGHT_GRANT_MS = QUEUE_BOUND_MS - 100;

// How long a slowed ancestor's read takes on the row's clock: past the entry's bound when the read starts at IN_FLIGHT_GRANT_MS.
const SLOW_READ_MS = 150;

/**
 * Builds the injected collaborators for a lapse row: a tab hold the executor grants only once the row's clock reaches the time given.
 * @param clock - The clock every bound of the correction runs on.
 * @param grantMs - When the hold grants. Defaults to LATE_GRANT_MS.
 * @returns The deps.
 */
function makeLateDeps(clock: TestClock, grantMs = LATE_GRANT_MS): FullscreenDeps {

  return makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

    await clock.delay(grantMs);

    return body();
  }).deps;
}

/**
 * Slows an ancestor double's evaluates from the given one on, each taking SLOW_READ_MS on the row's clock before it runs.
 * @param ancestor - The ancestor double.
 * @param clock - The row's clock.
 * @param from - The index of the first evaluate slowed, counting from the ancestor's first.
 */
function slowEvaluates(ancestor: AncestorDouble, clock: TestClock, from: number): void {

  const frame = ancestor.frame as unknown as { evaluate: (...args: unknown[]) => Promise<unknown> };
  const evaluate = frame.evaluate;

  let calls = 0;

  frame.evaluate = async (...args: unknown[]): Promise<unknown> => {

    if(calls++ >= from) {

      await clock.delay(SLOW_READ_MS);
    }

    return evaluate(...args);
  };
}

describe("readFullscreenOwner", () => {

  for(const { expected, seed } of [

    { expected: "video", seed: "video" },
    { expected: "other", seed: "container" },
    { expected: "none", seed: "none" }
  ] as const) {

    test("reads the main document's own fullscreen element as " + expected, async () => {

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const { container, topLayer, video } = openVideoDocument(window);
        const { context } = makeVideoContext();

        topLayer.fullscreenElement = (seed === "video") ? video : ((seed === "container") ? container : null);

        assert.equal(await readFullscreenOwner(context, SELECTOR_TYPE, { clock: new TestClock() }), expected);
      });
    });
  }

  test("answers null when the selector finds no video", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      openVideoDocument(window);
      seedVideoSelector(window, null);

      const { context } = makeVideoContext();

      assert.equal(await readFullscreenOwner(context, SELECTOR_TYPE, { clock: new TestClock() }), null);
    });
  });

  test("answers other for a frame whose own document took the fullscreen, reading no ancestor", async () => {

    // The frame's own takeover shows only in the frame's document, since the document above it still holds the frame, so that read is the answer.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { container, topLayer } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const frame = makeVideoContext({ parent: top.frame });

      topLayer.fullscreenElement = container;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "other");
      assert.equal(frame.lookups(), 0, "and no frame element was looked up");
    });
  });

  test("answers other for a frame holding the video under a top document holding another element", async () => {

    // A takeover by the top page shows only in the top document: the frame's own document still holds the video.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other");
      const frame = makeVideoContext({ parent: top.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "other");
      assert.equal(frame.handles.length, 1, "the frame's element was looked up once");
      assert.equal(frame.handles[0]?.disposals, 1, "and its handle released once the top document was read");
    });
  });

  test("answers none for a chain the fullscreen dropped out of", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      openVideoDocument(window);

      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "none");
    });
  });

  test("answers none for a frame whose own document still holds the video under an ancestor holding nothing", async () => {

    // An out-of-process frame's document can still hold the video after the fullscreen dropped out above it, so the ancestor holding nothing is the answer.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "none");
    });
  });

  test("answers video for a whole chain, reading each frame on the way up against the frame below it", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const middle = makeAncestor("frame", { parent: top.frame });
      const frame = makeVideoContext({ parent: middle.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "video");
      assert.deepEqual([ frame.handles.length, middle.handles.length ], [ 1, 1 ], "each frame's element was looked up once");
      assert.deepEqual([ frame.handles[0]?.disposals, middle.handles[0]?.disposals ], [ 1, 1 ], "and each handle released");
    });
  });

  test("answers other when the top document holds another element above a middle frame that still holds the chain", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other");
      const middle = makeAncestor("frame", { parent: top.frame });
      const frame = makeVideoContext({ parent: middle.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), "other");
    });
  });

  test("answers null on a frame whose element cannot be found, rather than reading it as part of the chain", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const frame = makeVideoContext({ element: async (): Promise<null> => null, parent: top.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), null);
    });
  });

  test("answers null on a detached frame, whose parentFrame() would read as the top", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const frame = makeVideoContext({ detached: true, parent: top.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), null);
      assert.equal(frame.lookups(), 0, "and no frame element was looked up");
    });
  });

  test("answers null on a failed read of the video's document", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      openVideoDocument(window);

      const { context } = makeVideoContext({ hook: async (): Promise<never> => { throw new Error("Execution context was destroyed."); } });

      assert.equal(await readFullscreenOwner(context, SELECTOR_TYPE, { clock: new TestClock() }), null);
    });
  });

  test("answers null when an ancestor's evaluate rejects, and still releases the frame's handle", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor(new Error("Execution context was destroyed."));
      const frame = makeVideoContext({ parent: top.frame });

      topLayer.fullscreenElement = video;

      assert.equal(await readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock: new TestClock() }), null);
      assert.equal(frame.handles[0]?.disposals, 1, "the handle is released when the ancestor's read fails");
    });
  });

  test("answers null when the frame-element lookup never settles, at the read's bound, and disposes the handle that arrives later", async () => {

    // The lookup carries the read's own bound, so a hung ancestor holds the read no longer than any evaluate. The read's answer is read off a flag rather than
    // awaited, so a lookup left unbounded fails this row instead of hanging it.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const lookup = Promise.withResolvers<Nullable<HandleDouble>>();
      const top = makeAncestor("frame");
      const frame = makeVideoContext({ element: async (): Promise<Nullable<HandleDouble>> => lookup.promise, parent: top.frame });
      const late = makeHandle();

      let answer: Nullable<string> | undefined = undefined;

      topLayer.fullscreenElement = video;

      const reading = readFullscreenOwner(frame.context, SELECTOR_TYPE, { clock, timeoutMs: 2000 }).then((owner) => { answer = owner; });

      await flushMicrotasks();
      clock.advance(2000);
      await flushMicrotasks();

      assert.equal(answer, null, "the read answers null at its bound");

      lookup.resolve(late);

      await reading;
      await flushMicrotasks();

      assert.equal(late.disposals, 1, "and the handle the lookup hands back afterward is disposed");
    });
  });
});

describe("restoreVideoFullscreen", () => {

  for(const { name, seed } of [ { name: "the video holds the fullscreen", seed: "video" }, { name: "the selector finds no video", seed: "absent" } ] as const) {

    test("takes no tab hold and asks nothing when " + name, async () => {

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const { context } = makeVideoContext();
        const { ceilings, deps } = makeDeps(clock);

        let asked = 0;

        if(seed === "video") {

          topLayer.fullscreenElement = video;
        } else {

          seedVideoSelector(window, null);
        }

        const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => {

          asked++;

          return true;
        }, deps);

        await settleQueue();

        assert.deepEqual(restore, { result: "not-needed" });
        assert.deepEqual([ ceilings.length, asked ], [ 0, 0 ], "no tab hold, and the caller was not asked");
      });
    });
  }

  test("answers declined with no tab hold when the caller's check turns false between the read and the hold", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);

      let mayHold = true;

      const { context } = makeVideoContext({ hook: (): undefined => {

        // The read runs and the caller's state changes under it: a recovery began, a login session opened, or a replacement retired the page.
        mayHold = false;

        return undefined;
      } });
      const { ceilings, deps } = makeDeps(clock);

      topLayer.fullscreenElement = container;

      const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => mayHold, deps);

      await settleQueue();

      assert.deepEqual(restore, { result: "declined" });
      assert.equal(ceilings.length, 0, "and no tab hold was taken");
    });
  });

  for(const cause of [ "other", "none" ] as const) {

    test("takes the tab hold under its ceiling, lowers the raised video before its request, and answers restored with cause " + cause, async (t) => {

      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { container, topLayer, video } = openVideoDocument(window);
        const { calls, context } = makeVideoContext();
        const { ceilings, deps, timeline } = makeDeps(clock);

        raise(topLayer, video);
        topLayer.fullscreenElement = (cause === "other") ? container : null;

        const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

        await settleQueue();

        assert.deepEqual(restore, { cause, result: "restored" });
        assert.deepEqual(ceilings, [SELECTION_CEILING_MS], "one tab hold, under the fullscreen path's own ceiling");
        assert.deepEqual(timeline, [ "select", "release" ], "given back once the correction ran");
        assert.deepEqual(topLayer.calls.filter(({ method }) => method === "requestFullscreen").map(({ hadPopoverAttribute, showing }) => ({ hadPopoverAttribute,
          showing })), [{ hadPopoverAttribute: false, showing: false }], "the request met a video already lowered out of the top layer");
        assert.ok(Object.is(topLayer.fullscreenElement, video), "and the video is its document's fullscreen element");
        assert.equal(calls.length, 3, "the chain read, the request and the read after it, with no raise behind the fix");
        assert.equal(clock.pending, 0, "with nothing left armed");
      });

      assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
    });
  }

  for(const { after, name } of [ { after: "absent", name: "finds no video" }, { after: "container", name: "finds another element fullscreen" } ] as const) {

    test("answers failed with line M when the read after the request " + name, async (t) => {

      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { container, topLayer, video } = openVideoDocument(window);
        const { context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): Promise<unknown> | undefined => {

          // The third evaluate is the read after the request: the player swapped its video, or took the fullscreen back the moment the video had it.
          if(index !== 2) {

            return undefined;
          }

          if(after === "absent") {

            seedVideoSelector(window, null);
          } else {

            topLayer.fullscreenElement = container;
          }

          return undefined;
        } });
        const { deps } = makeDeps(clock);

        topLayer.fullscreenElement = container;

        const restoring = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

        // A page's settle reads once, so the drain steps nothing unless a regression leaves the settle reading, which then ends inside this row.
        await drainClock(clock);

        const restore = await restoring;

        await settleQueue();

        assert.deepEqual(restore, { cause: "other", result: "failed" });

        if(after === "absent") {

          assert.equal(topLayer.calls.some(({ method }) => method === "showPopover"), false, "the raise finds no video to raise");
          assert.equal(video.hasAttribute("popover"), false, "and leaves the swapped-out video as the request left it");
        } else {

          assert.deepEqual(topLayer.calls.map(({ method }) => method), [ "requestFullscreen", "showPopover" ],
            "the raise shows the video after the player took the fullscreen back");
          assertTopLayerShowing(topLayer, [video], "so the video shows above the element that holds it");
          assert.equal(styleOf(video).getPropertyPriority("position"), "important", "with its styles at important priority");
        }
      });

      assert.deepEqual(correctionLines(lines()), [LINE_M], "line M, once");
    });
  }

  for(const { error, name, refuse } of [

    { error: new Error("Execution context was destroyed."), name: "a page death during the request", refuse: false },
    { error: new TypeError("The element is a showing popover."), name: "the request's own rejection", refuse: false },
    { error: new Error("The capture extension could not find the tab."), name: "the tab hold's refusal", refuse: true }
  ]) {

    test("answers failed with line L on " + name + " once the tab hold is taken", async (t) => {

      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const { calls, context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): Promise<unknown> | undefined => (((index === 1) && !refuse) ?
          Promise.reject(error) : undefined) });
        const { deps } = makeDeps(clock, refuse ? async (): Promise<never> => { throw error; } : undefined);

        topLayer.fullscreenElement = null;

        const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

        await settleQueue();

        assert.deepEqual(restore, { cause: "none", result: "failed" });

        if(refuse) {

          assert.equal(calls.length, 1, "a refused tab hold raises nothing: the chain read is the only evaluate");
        } else {

          assert.equal(video.getAttribute("popover"), "manual", "the video carries the popover attribute once the hold ends");
          assertTopLayerShowing(topLayer, [video], "shows in the top layer");
          assert.equal(styleOf(video).getPropertyPriority("position"), "important", "and has its styles at important priority");
        }
      });

      assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args), [[formatError(error)]], "line L, naming the error, once");
      assert.deepEqual(correctionLines(lines()), [LINE_L], "and no other line");
    });
  }

  test("answers failed with line L naming the request's own error when the request and the raise after it each reject", async (t) => {

    // The rejection answers through the entry's failure path before the raise runs, so the raise's own rejection is dropped rather than reported in its place.
    const lines = captureDebug(t);
    const requestError = new TypeError("The element is a showing popover.");

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer } = openVideoDocument(window);
      const { calls, context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): Promise<unknown> | undefined => {

        // The second evaluate is the request and the third the raise, and the page refuses each.
        if(index === 1) {

          return Promise.reject(requestError);
        }

        if(index === 2) {

          return Promise.reject(new Error("Execution context was destroyed."));
        }

        return undefined;
      } });
      const { deps } = makeDeps(clock);

      topLayer.fullscreenElement = null;

      const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();

      assert.deepEqual(restore, { cause: "none", result: "failed" });
      assert.equal(calls.length, 3, "precondition: the raise was asked for after the request's rejection");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args), [[formatError(requestError)]], "line L names the request's error");
    assert.deepEqual(lines().map(({ message }) => message), [LINE_L], "and the raise's rejection adds no line of its own");
  });

  test("answers failed with line L naming the lapse when the bound passes inside the tab hold, and raises the video once the late read finds no fix", async (t) => {

    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer, video } = openVideoDocument(window);
      const read = Promise.withResolvers<undefined>();
      const { context } = makeVideoContext({ hook: (call: EvaluateCall, index: number): Promise<unknown> | undefined => {

        // The third evaluate is the read after the request, held until the row has spent the entry's bound, and the player takes the fullscreen back before it.
        if(index !== 2) {

          return undefined;
        }

        return read.promise.then(() => {

          topLayer.fullscreenElement = container;

          return call.fn(...call.args);
        });
      } });

      topLayer.fullscreenElement = null;

      // The hold grants at LATE_GRANT_MS, so the held read starts close enough to the entry's bound that the bound lapses while the read's own evaluate bound
      // still has most of its time to run.
      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, makeLateDeps(clock));

      await settleQueue();
      clock.advance(LATE_GRANT_MS);
      await settleQueue();
      clock.advance(QUEUE_BOUND_MS - LATE_GRANT_MS);

      assert.deepEqual(await restore, { cause: "none", result: "failed" }, "the lapse inside the tab hold answers failed");
      assert.equal(topLayer.calls.some(({ method }) => method === "showPopover"), false, "precondition: nothing is raised while the read is pending");

      read.resolve(undefined);

      await settleQueue();

      assertTopLayerShowing(topLayer, [video], "the video is raised once the read lands");
      assert.equal(styleOf(video).getPropertyPriority("position"), "important", "at important priority");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
      [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
    assert.deepEqual(correctionLines(lines()), [LINE_L], "and the late read logs no line M");
  });

  test("gives up a request that never answers at the correction's own evaluate bound, and bounds the raise after it on the same clock", async (t) => {

    // The correction's evaluates carry a bound well inside the tab hold's ceiling, so a request that hangs answers failed and the raise, which hangs as well,
    // still ends inside the hold, which then gives the selection back.
    const EVALUATE_BOUND_MS = 2000;
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const never = new Promise<undefined>(() => { /* Never answers. */ });
      const { context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): Promise<unknown> | undefined => ((index >= 1) ? never : undefined) });
      const { deps, timeline } = makeDeps(clock);

      let answer: FullscreenRestore | undefined = undefined;

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => { answer = restored; });

      await settleQueue();

      assert.deepEqual(timeline, ["select"], "precondition: the request is in flight inside the tab hold");

      clock.advance(EVALUATE_BOUND_MS);
      await settleQueue();

      assert.deepEqual(answer, { cause: "other", result: "failed" }, "the request gives up at the evaluate bound, and the correction answers failed");
      assert.deepEqual(timeline, ["select"], "precondition: the raise is in flight, the hold still held");

      clock.advance(EVALUATE_BOUND_MS);
      await settleQueue();

      assert.deepEqual(timeline, [ "select", "release" ], "and the raise gives up at the same bound on the same clock, so the hold gives the selection back");

      await restore;
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
      [["Evaluate timed out after " + formatProseDuration(EVALUATE_BOUND_MS)]],
      "line L names the request's lapse");
  });

  test("answers failed with line M when the player removes its video in answer to the request, leaving nothing fullscreen", async (t) => {

    // A read that took a missing video for the fullscreen element would match the null that nothing being fullscreen reads as, and answer restored.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer } = openVideoDocument(window);
      const { context } = makeVideoContext({ hook: (call: EvaluateCall, index: number): Promise<unknown> | undefined => {

        // The second evaluate is the request, which the player answers by removing its video, so nothing is fullscreen once it has.
        if(index !== 1) {

          return undefined;
        }

        return (async (): Promise<void> => {

          await call.fn(...call.args);

          seedVideoSelector(window, null);
          topLayer.fullscreenElement = null;
        })();
      } });
      const { deps } = makeDeps(clock);

      topLayer.fullscreenElement = null;

      const restoring = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      // A page's settle reads once, so the drain steps nothing unless a regression leaves the settle reading, which then ends inside this row.
      await drainClock(clock);

      const restore = await restoring;

      await settleQueue();

      assert.deepEqual(restore, { cause: "none", result: "failed" });
    });

    assert.deepEqual(correctionLines(lines()), [LINE_M], "line M, once");
  });

  test("answers a page's failed request on its one read, with no clock advance", async (t) => {

    // A page's one document is its whole chain, so its settle reads once and answers at once. The answer is read off a flag with no clock advance and the clock
    // is drained in a finally, so a page made to wait out a frame's bound fails this row by name rather than parking the queue.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): undefined => {

        // The third evaluate is the settle's one read, and the player takes the fullscreen back before it.
        if(index === 2) {

          topLayer.fullscreenElement = container;
        }

        return undefined;
      } });
      const { deps } = makeDeps(clock);

      let answer: FullscreenRestore | undefined = undefined;

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => {

        answer = restored;
      });

      try {

        await settleQueue();

        assert.deepEqual(answer, { cause: "other", result: "failed" }, "a page answers on its one read, with no clock advance");
      } finally {

        await drainClock(clock);
        await restore;
      }
    });

    assert.deepEqual(correctionLines(lines()), [LINE_M], "line M, once");
  });

  test("leaves a page whose video holds its document's fullscreen again by the tab hold as it stands, with no exit and no request, and answers restored",
    async (t) => {

      // The read before the hold found nothing fullscreen, and the video had its document's fullscreen back by the time the body ran. A page's one document is
      // its whole chain, so the request's evaluate does nothing and the settle's one read answers restored.
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const { calls, context } = makeVideoContext();
        const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

          topLayer.fullscreenElement = video;

          return body();
        });

        topLayer.fullscreenElement = null;

        const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

        await drainClock(clock);

        assert.deepEqual(await restore, { cause: "none", result: "restored" });
        assert.equal(topLayer.calls.length, 0, "the video's document saw no exit and no request");
        assert.equal(calls.length, 3, "the chain read, the request's evaluate and the settle's one read, with no raise behind the fix");
      });

      assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
    });

  test("declines with no line and no raise when a login on screen refuses the tab hold", async (t) => {

    // The refusal lands before the hold takes anything, so the correction has nothing to count: the monitor's next trigger after the login corrects instead.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { calls, context } = makeVideoContext();
      const { ceilings, deps } = makeDeps(clock, async (): Promise<never> => { throw new LoginOnScreenError(); });

      topLayer.fullscreenElement = container;

      const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();

      assert.deepEqual(restore, { result: "declined" }, "the refusal declines the correction");
      assert.equal(ceilings.length, 1, "precondition: the tab hold was asked for");
      assert.equal(calls.length, 1, "and nothing was requested or raised: the chain read is the only evaluate");
    });

    assert.deepEqual(lines(), [], "nothing is logged");
  });

  test("answers not-needed silently on a page death before the tab hold", async (t) => {

    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();

      openVideoDocument(window);

      const { context } = makeVideoContext({ hook: async (): Promise<never> => { throw new Error("Execution context was destroyed."); } });
      const { ceilings, deps } = makeDeps(clock);
      const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();

      assert.deepEqual(restore, { result: "not-needed" });
      assert.equal(ceilings.length, 0, "and no tab hold was taken");
    });

    assert.deepEqual(correctionLines(lines()), [], "nothing is logged");
  });

  for(const { index, name } of [ { index: 0, name: "during the chain read" }, { index: 1, name: "during the request, inside the tab hold" } ]) {

    test("answers not-needed silently when the stream ends " + name, async (t) => {

      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { container, topLayer } = openVideoDocument(window);
        const { context } = makeVideoContext({ hook: (_call: EvaluateCall, at: number): Promise<unknown> | undefined => ((at === index) ?
          Promise.reject(new EvaluateAbortError()) : undefined) });
        const { deps } = makeDeps(clock);

        topLayer.fullscreenElement = container;

        const restore = await restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

        await settleQueue();

        assert.deepEqual(restore, { result: "not-needed" });
      });

      assert.deepEqual(correctionLines(lines()), [], "nothing is logged");
    });
  }

  test("queues behind a native sequence in flight, reading nothing until that sequence's entry ends", async () => {

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { calls, context } = makeVideoContext();
      const { deps } = makeDeps(clock);
      const sequence = Promise.withResolvers<undefined>();

      // A context that always holds the whole chain stands in for the native sequence in flight that a correction queues behind. The native sequence's tab hold
      // is held open by the row, so its queue entry stays in flight until the row lets it end.
      const native = ensureFullscreen({} as Page, makeVideoContext().context, PROFILE, SELECTOR_TYPE, false,
        { clock, withTabSelected: async <T>(): Promise<T> => sequence.promise as Promise<T> });

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();

      assert.equal(calls.length, 0, "the correction reads nothing while the native sequence's entry is in flight");

      sequence.resolve(undefined);

      // The stand-in hold ends without running its body, which the native entry reads as a sequence that never started, so the entry styles the video through
      // the styling-only sequence, whose pauses run on the row's clock, before the queue moves on.
      await drainClock(clock);
      await native;

      assert.deepEqual(await restore, { cause: "other", result: "restored" }, "and runs once that entry ends");

      await settleQueue();

      assert.equal(calls.length, 3, "the chain read, the request and the read after it, with no raise behind the fix");
    });
  });

  test("reads the video's own frame rather than the page, for an embedded player whose top page holds the frame", async () => {

    // The page double answers every read with the frame as the top document's fullscreen element and no video, so a read aimed at the page rather than at the
    // video's own document would find nothing to correct, and a read after the request aimed there would find no video.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const frame = makeVideoContext({ parent: top.frame });
      const { ceilings, deps } = makeDeps(clock);

      topLayer.fullscreenElement = container;

      // The correction starts unawaited and the clock is drained before its answer is read, so a correction a regression leaves settling fails this row by name
      // rather than holding the shared fullscreen queue against every row after it.
      const restore = restoreVideoFullscreen(makeTopPage(), frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      const restored = await restore;

      await settleQueue();

      assert.deepEqual(restored, { cause: "other", result: "restored" });
      assert.equal(ceilings.length, 1, "the correction took its tab hold");
      assert.ok(Object.is(topLayer.fullscreenElement, video), "and the frame's video holds its document's fullscreen");
      assert.equal(frame.calls.length, 4, "the chain read, the walk before the request, the request and the read after it, with no raise behind the fix");
    });
  });

  test("judges a frame's request by the whole chain, answering failed with line M at the settle's bound while the top document still holds another element",
    async (t) => {

      /* The frame's own document holds the video once the request resolves, but the top document never gives the frame the fullscreen back, so the request's
       * settle reads the whole chain until its bound and the correction fails. The answer is read off a flag as the row's clock walks the bound, and the clock is
       * drained in a finally, so a settle whose bound moved fails this row by name and leaves nothing parked on the queue, and a settle that answered before
       * its bound shows here too.
       */
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const top = makeAncestor("other");
        const frame = makeVideoContext({ parent: top.frame });
        const { deps } = makeDeps(clock);

        let answer: FullscreenRestore | undefined = undefined;

        topLayer.fullscreenElement = null;

        const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => {

          answer = restored;
        });

        try {

          await advanceThroughSchedule(clock, Array.from({ length: SETTLE_READS - 2 }, () => CHAIN_POLL_MS));

          assert.equal(answer, undefined, "no answer before the settle's bound");

          await advanceThroughSchedule(clock, [CHAIN_POLL_MS]);

          assert.deepEqual(answer, { cause: "other", result: "failed" }, "the request's settle fails at its bound");
          assert.ok(Object.is(topLayer.fullscreenElement, video), "precondition: the frame's video holds its document's fullscreen");
          assert.equal(styleOf(video).getPropertyPriority("position"), "important", "and the video is raised at important priority");
          assert.equal(frame.lookups(), 2 + SETTLE_READS, "the chain read, the walk before the request and every read of the settle looked the frame's element up");
          assert.ok(frame.handles.every(({ disposals }) => disposals === 1), "and released each handle once");
          assert.equal(top.state.exits, 0, "with no ancestor exited, the chain read having named no takeover above a video its document held");
        } finally {

          await drainClock(clock);
          await restore;
        }

        assert.equal(clock.pending, 0, "with nothing left armed");
      });

      assert.deepEqual(correctionLines(lines()), [LINE_M], "line M, once");
    });

  test("exits a top page's takeover above a frame whose document still holds the video, restoring the chain with no request, no raise and no line", async (t) => {

    // The top's exit pops the element it took the fullscreen for, which leaves the frame in front, so the video never leaves its document's fullscreen.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock);

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.equal(top.state.exits, 1, "the top document exited its takeover once");
      assert.equal(topLayer.calls.length, 0, "the video's document saw no exit, no request and no raise");
      assert.ok(Object.is(topLayer.fullscreenElement, video), "so its video holds its document's fullscreen throughout");
      assert.equal(styleOf(video).getPropertyPriority("position"), "", "and nothing raised it behind the fix");
      assert.equal(frame.handles.length, 3, "the chain read, the exit and the settle's one read each looked the frame's element up");
      assert.ok(frame.handles.every(({ disposals }) => disposals === 1), "and released each handle once");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("goes on to the request when the top page's exit leaves nothing fullscreen above the frame, the frame's document exiting its own fullscreen first", async (t) => {

    // The exit leaves the chain broken at the top rather than whole, so its settle ends at the first reading that names no takeover. A request on a video already
    // its document's fullscreen element changes nothing, so the frame's document exits before the request, which then re-enters the whole chain.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other", { afterExit: "none" });
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock);

      reenterOnRequest(topLayer, video, [top]);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.equal(top.state.exits, 1, "the top document exited its takeover once");
      assert.deepEqual(topLayer.calls.map(({ method }) => method), [ "exitFullscreen", "requestFullscreen" ], "then the frame's document exited and requested");
      assert.ok(Object.is(topLayer.calls[0]?.target, video), "its exit taking the video out of its fullscreen");
      assert.equal(clock.now(), 0, "the exit's settle ending at its first reading rather than at its bound");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("exits the frame's own fullscreen before the request under an ancestor holding nothing, answering restored with cause none", async (t) => {

    // The fullscreen dropped out above a frame whose document still holds the video, where the frame's request alone would change nothing.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock);

      reenterOnRequest(topLayer, video, [top]);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "none", result: "restored" });
      assert.equal(top.state.exits, 0, "no ancestor was exited");
      assert.deepEqual(topLayer.calls.map(({ method }) => method), [ "exitFullscreen", "requestFullscreen" ], "the frame's document exited, then requested");
      assert.ok(Object.is(topLayer.calls[0]?.target, video), "its exit taking the video out of its fullscreen");
      assert.ok(Object.is(topLayer.fullscreenElement, video), "and the request handing it back");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("requests with no exit anywhere for a frame whose document holds nothing under a top holding another element, restored once the top holds the frame",
    async (t) => {

      // A takeover is named only above a video its own document still holds, so here no ancestor exits and the request alone restores the chain.
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const top = makeAncestor("other");
        const frame = makeVideoContext({ parent: top.frame });
        const { deps } = makeDeps(clock);

        reenterOnRequest(topLayer, video, [top]);
        topLayer.fullscreenElement = null;

        const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

        await drainClock(clock);

        assert.deepEqual(await restore, { cause: "other", result: "restored" });
        assert.equal(top.state.exits, 0, "the top document was not exited");
        assert.deepEqual(topLayer.calls.map(({ method }) => method), ["requestFullscreen"], "and the frame's document made the request with no exit");
      });

      assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
    });

  test("answers restored at the settle's first reading of the whole chain after the top reflects the request late, and not before", async (t) => {

    // An out-of-process top document can show a request after the frame's own call resolved, so a frame's fix is judged on the whole chain until its settle's
    // bound rather than on the frame's document.
    const lines = captureDebug(t);
    const reflectMs = 3 * CHAIN_POLL_MS;

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock);

      let answer: FullscreenRestore | undefined = undefined;

      reenterOnRequest(topLayer, video, [top], { afterMs: reflectMs, clock });
      topLayer.fullscreenElement = null;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => {

        answer = restored;
      });

      try {

        await advanceThroughSchedule(clock, [ CHAIN_POLL_MS, CHAIN_POLL_MS ]);

        assert.equal(answer, undefined, "no answer while the top document still holds nothing");

        await advanceThroughSchedule(clock, [CHAIN_POLL_MS]);

        assert.deepEqual(answer, { cause: "none", result: "restored" }, "restored at the first reading after the top reflects the request");
        assert.equal(frame.lookups(), 2 + (reflectMs / CHAIN_POLL_MS) + 1,
          "the chain read, the walk before the request, then a settle read at once and at each cadence up to that reading");
      } finally {

        await drainClock(clock);
        await restore;
      }
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("exits nothing for a takeover that ended before the tab hold, and answers restored on the chain the top page gave back itself", async (t) => {

    // The chain read named the takeover, and the top page gave the frame the fullscreen back while the correction waited for its hold. The exit reads the top
    // document at its call and leaves it, which a stale exit would have broken: an exit there takes the frame out and leaves nothing.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other", { afterExit: "none" });
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        top.state.hold = "frame";

        return body();
      });

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.equal(top.state.exits, 0, "the top document's exit found it holding the frame and left it");
      assert.equal(topLayer.calls.length, 0, "and the frame's document saw no exit and no request");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("requests with no exit when the video's document loses the video's fullscreen before the tab hold", async (t) => {

    // The chain read found the frame's document holding the video, and the player let it go while the correction waited for its hold. The exit before the
    // request reads that document at its call, so it exits nothing, which the browser would refuse on a document holding nothing.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        topLayer.fullscreenElement = null;

        return body();
      });

      reenterOnRequest(topLayer, video, [top]);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "none", result: "restored" });
      assert.deepEqual(topLayer.calls.map(({ method }) => method), ["requestFullscreen"], "the frame's document made the request with no exit");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("answers failed with line L when the bound lapses inside the exit's settle, with no exit in the video's document, no request, no line M and the video raised",
    async (t) => {

      // The top page takes the fullscreen back from each exit, so the exit's settle is still reading when the bound lapses, and once the lapse has answered
      // the entry the body goes straight to the raise.
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const top = makeAncestor("other", { afterExit: "other" });
        const readsAt: number[] = [];
        const frame = makeVideoContext({ hook: (call: EvaluateCall): undefined => {

          // The chain's reads carry the selector type alone, where the request and the raise each carry a second argument.
          if(call.args.length === 1) {

            readsAt.push(clock.now());
          }

          return undefined;
        }, parent: top.frame });

        topLayer.fullscreenElement = video;

        const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, makeLateDeps(clock));

        await drainClock(clock);

        assert.deepEqual(await restore, { cause: "other", result: "failed" }, "the lapse answers failed");
        assert.equal(top.state.exits, 1, "precondition: the top document's exit ran before the lapse");
        assert.ok(readsAt.some((at) => at >= LATE_GRANT_MS), "precondition: the exit's settle was reading before the lapse");
        assert.ok(readsAt.every((at) => at < QUEUE_BOUND_MS), "nothing was read in the video's document once the lapse had answered");
        assert.equal(topLayer.calls.length, 0, "and it saw no exit and no request");
        assert.equal(styleOf(video).getPropertyPriority("position"), "important", "the video raised at important priority");
      });

      assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
        [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
      assert.deepEqual(correctionLines(lines()), [LINE_L], "and no line M follows it");
    });

  test("answers failed with line L when the bound lapses inside the request's settle, with no line M, no read after the answer and the video raised", async (t) => {

    // The top document never shows the request, so the request's settle is still reading when the bound lapses.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const readsAt: number[] = [];
      const frame = makeVideoContext({ hook: (call: EvaluateCall): undefined => {

        // The chain's reads carry the selector type alone, where the request and the raise each carry a second argument.
        if(call.args.length === 1) {

          readsAt.push(clock.now());
        }

        return undefined;
      }, parent: top.frame });

      topLayer.fullscreenElement = null;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, makeLateDeps(clock));

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "none", result: "failed" }, "the lapse answers failed");
      assert.deepEqual(topLayer.calls.map(({ method }) => method), ["requestFullscreen"], "precondition: the request was made");
      assert.ok(readsAt.some((at) => at > LATE_GRANT_MS), "precondition: the request's settle was reading before the lapse");
      assert.ok(readsAt.every((at) => at < QUEUE_BOUND_MS), "nothing was read in the video's document once the lapse had answered");
      assert.equal(styleOf(video).getPropertyPriority("position"), "important", "the video raised at important priority");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
      [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
    assert.deepEqual(correctionLines(lines()), [LINE_L], "and no line M follows it");
  });

  test("answers failed with line L naming the error when the top page's exit rejects, and raises the video", async (t) => {

    const lines = captureDebug(t);
    const exitError = new Error("Execution context was destroyed.");

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other", { exitError });
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock);

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "failed" });
      assert.equal(topLayer.calls.length, 0, "the video's document saw no exit and no request after the refusal");
      assert.equal(styleOf(video).getPropertyPriority("position"), "important", "and the video was raised at important priority");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args), [[formatError(exitError)]], "line L, naming the error, once");
    assert.deepEqual(correctionLines(lines()), [LINE_L], "and no other line");
  });

  test("exits a middle frame's takeover rather than the top's, under a top holding the middle frame", async (t) => {

    // The first ancestor holding another element is the takeover, so the exit goes to the middle frame's document, the one between the video and the top.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("frame");
      const middle = makeAncestor("other", { parent: top.frame });
      const frame = makeVideoContext({ parent: middle.frame });
      const { deps } = makeDeps(clock);

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.deepEqual([ middle.state.exits, top.state.exits ], [ 1, 0 ], "the middle frame's document exited, and the top's did not");
      assert.equal(topLayer.calls.length, 0, "and the video's document saw no exit and no request");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("leaves a frame's chain that healed before the tab hold as it stands, with no exit and no request, and answers restored", async (t) => {

    // The read before the hold found the fullscreen gone above a frame still holding the video, and the top page gave the frame the fullscreen back while the
    // correction waited for its hold. The walk at the request step's start reads the whole chain holding the video, so nothing is exited or re-entered.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        top.state.hold = "frame";

        return body();
      });

      reenterOnRequest(topLayer, video, [top]);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "none", result: "restored" });
      assert.equal(topLayer.calls.length, 0, "the frame's document saw no exit and no request");
      assert.equal(top.state.exits, 0, "and no ancestor was exited");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("exits nothing when the top page lets the fullscreen go wholly before the tab hold, and restores the chain through the request", async (t) => {

    // The chain read named the top's takeover, and the top let its fullscreen go entirely while the correction waited for its hold. The exit reads the top
    // document at its call and leaves a document holding nothing alone, which the browser would refuse to exit, so the request is what restores the chain.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other");
      const frame = makeVideoContext({ parent: top.frame });
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        top.state.hold = "none";

        return body();
      });

      reenterOnRequest(topLayer, video, [top]);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.equal(top.state.exits, 0, "the top document's exit found it holding nothing and left it");
      assert.deepEqual(topLayer.calls.map(({ method }) => method), [ "exitFullscreen", "requestFullscreen" ], "and the frame's document exited and requested");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("exits nothing at the top of a three-document chain whose top page took the middle frame back before the tab hold", async (t) => {

    // The takeover is at the top, so the frame below it is the middle frame rather than the video's. The exit compares the top's fullscreen element with the
    // middle frame's element, which the top holds again by the body, so it leaves the top alone.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("other");
      const middle = makeAncestor("frame", { parent: top.frame });
      const frame = makeVideoContext({ parent: middle.frame });
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        top.state.hold = "frame";

        return body();
      });

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "other", result: "restored" });
      assert.deepEqual([ middle.state.exits, top.state.exits ], [ 0, 0 ], "no document on the chain was exited");
      assert.equal(topLayer.calls.length, 0, "and the video's document saw no exit and no request");
    });

    assert.deepEqual(correctionLines(lines()), [], "a fix logs nothing here");
  });

  test("makes no request when the bound lapses while a read of the exit's settle is in flight and lands naming no takeover, and raises the video",
    async (t) => {

      // The poll checks its predicate before its signal, so a read in flight at the lapse that lands naming no takeover ends the settle satisfied. The entry has
      // answered by then, so the body asks nothing more of the video's document and goes to the raise.
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { topLayer, video } = openVideoDocument(window);
        const top = makeAncestor("other", { afterExit: "none" });
        const frame = makeVideoContext({ parent: top.frame });

        // The top's first evaluate is the chain read before the hold and its second the exit, so each read of the exit's settle is slowed.
        slowEvaluates(top, clock, 2);
        topLayer.fullscreenElement = video;

        const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, makeLateDeps(clock, IN_FLIGHT_GRANT_MS));

        await drainClock(clock);

        assert.deepEqual(await restore, { cause: "other", result: "failed" }, "the lapse answers failed");
        assert.equal(top.state.exits, 1, "precondition: the top document's exit ran before the lapse");
        assert.equal(topLayer.calls.length, 0, "the video's document saw no exit and no request after the answer");
        assert.equal(styleOf(video).getPropertyPriority("position"), "important", "and the video was raised at important priority");
      });

      assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
        [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
      assert.deepEqual(correctionLines(lines()), [LINE_L], "and no line M follows it");
    });

  test("makes no request when the bound lapses while the frame's walk before the request is in flight, and raises the video", async (t) => {

    // The walk at the request step's start is one read like any other, so an entry that answered while it was in flight asks nothing more of the page.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const top = makeAncestor("none");
      const frame = makeVideoContext({ parent: top.frame });

      // The top's first evaluate is the chain read before the hold, so its read for the walk before the request is slowed.
      slowEvaluates(top, clock, 1);
      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, frame.context, SELECTOR_TYPE, (): boolean => true, makeLateDeps(clock, IN_FLIGHT_GRANT_MS));

      await drainClock(clock);

      assert.deepEqual(await restore, { cause: "none", result: "failed" }, "the lapse answers failed");
      assert.equal(topLayer.calls.length, 0, "the video's document saw no exit and no request after the answer");
      assert.equal(styleOf(video).getPropertyPriority("position"), "important", "and the video was raised at important priority");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
      [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
    assert.deepEqual(correctionLines(lines()), [LINE_L], "and no line M follows it");
  });

  test("takes no tab hold for a chain read that answers after the entry's bound has lapsed, the entry having answered not-needed", async (t) => {

    const lines = captureDebug(t);

    /* Every read the walk makes carries the correction's evaluate bound, so no one read outlives the entry's bound. A walk up a chain of ancestors does: each
     * ancestor's read here takes WALK_STEP_MS, inside the evaluate bound, and the walk answers a takeover at the top only after the entry's bound has lapsed.
     */
    const WALK_STEP_MS = 1900;
    const ANCESTOR_COUNT = Math.ceil(QUEUE_BOUND_MS / WALK_STEP_MS);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { topLayer, video } = openVideoDocument(window);
      const readsEndAt: number[] = [];

      let parent: Frame | undefined;

      for(let level = 0; level < ANCESTOR_COUNT; level++) {

        const ancestor = makeAncestor((level === 0) ? "other" : "frame", { parent });
        const frame = ancestor.frame as unknown as { evaluate: (...args: unknown[]) => Promise<unknown> };
        const evaluate = frame.evaluate;

        frame.evaluate = async (...args: unknown[]): Promise<unknown> => {

          await clock.delay(WALK_STEP_MS);

          const answered = await evaluate(...args);

          readsEndAt.push(clock.now());

          return answered;
        };

        parent = ancestor.frame;
      }

      const { context } = makeVideoContext({ parent });
      const { ceilings, deps } = makeDeps(clock);

      topLayer.fullscreenElement = video;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await drainClock(clock);

      assert.deepEqual(await restore, { result: "not-needed" }, "the lapse before the hold answers not-needed");
      assert.equal(readsEndAt.length, ANCESTOR_COUNT, "precondition: the walk read every ancestor up to the takeover at the top");
      assert.ok((readsEndAt.at(-1) ?? 0) > QUEUE_BOUND_MS, "precondition: the walk answered after the entry's bound had lapsed");

      await settleQueue();

      assert.equal(ceilings.length, 0, "and the walk that answers afterward takes no tab hold");
    });

    assert.deepEqual(correctionLines(lines()), [], "nothing is logged");
  });

  test("answers failed with line L on a lapse while the tab hold still waits on the selection executor, and the late grant requests nothing", async (t) => {

    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { calls, context } = makeVideoContext();
      const grant = Promise.withResolvers<undefined>();

      let bodies = 0;

      // The grant stands for the selection executor's turn, which reads the hold's signal before it takes anything.
      const { ceilings, deps, signals } = makeDeps(clock, async <T>(body: () => Promise<T>, signal?: AbortSignal): Promise<T> => {

        await grant.promise;

        signal?.throwIfAborted();
        bodies++;

        return body();
      });

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();

      assert.equal(signals[0]?.aborted, false, "precondition: the tab hold carries a signal, live while the entry waits");

      clock.advance(QUEUE_BOUND_MS);

      assert.deepEqual(await restore, { cause: "other", result: "failed" }, "the tab hold counts as taken once it is asked for");
      assert.equal(ceilings.length, 1, "precondition: the tab hold was asked for");
      assert.equal(signals[0].aborted, true, "and the lapse aborted its signal");

      // The executor grants the hold only now, after the queue moved on.
      grant.resolve(undefined);

      await settleQueue();

      assert.equal(bodies, 0, "the late grant honors the signal and takes nothing");
      assert.equal(calls.length, 1, "so nothing is requested or read: the chain read is the only evaluate");
      assert.equal(topLayer.calls.length, 0, "and the video saw no request");
    });

    assert.deepEqual(lines().filter(({ message }) => message === LINE_L).map(({ args }) => args),
      [["The fullscreen correction did not finish within " + formatProseDuration(QUEUE_BOUND_MS)]], "line L names the lapse, once");
    assert.deepEqual(correctionLines(lines()), [LINE_L], "and the late body logs nothing");
  });

  test("makes no request, no raise and no line in a body the executor runs after the lapse answered its entry", async (t) => {

    // A hold whose select began before the lapse runs its body all the same, which is the caller's work. That body finds its entry answered, so the hold only
    // takes the selection and gives it back.
    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { calls, context } = makeVideoContext();
      const grant = Promise.withResolvers<undefined>();
      const { deps, timeline } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        await grant.promise;

        return body();
      });

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();
      clock.advance(QUEUE_BOUND_MS);

      assert.deepEqual(await restore, { cause: "other", result: "failed" }, "the lapse answers the entry first");

      grant.resolve(undefined);

      await settleQueue();

      assert.deepEqual(timeline, [ "select", "release" ], "the late body ran inside its hold");
      assert.equal(calls.length, 1, "and made no request and no raise: the chain read is the only evaluate");
      assert.equal(topLayer.calls.length, 0, "so the video saw nothing");
    });

    assert.deepEqual(correctionLines(lines()), [LINE_L], "and the late body logs nothing");
  });

  test("leaves the queue entry waiting through the give-back when the fix is answered inside the tab hold", async () => {

    // An answer the body gives leaves the hold's signal alone, so the entry waits for the hold to end, its give-back included, and the entry queued behind it
    // reads nothing until then.
    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer } = openVideoDocument(window);
      const { context } = makeVideoContext();
      const behind = makeVideoContext();
      const giveBack = Promise.withResolvers<undefined>();
      const { deps, signals } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        const result = await body();

        await giveBack.promise;

        return result;
      });

      let answer: FullscreenRestore | undefined = undefined;
      let queuedAnswer: FullscreenRestore | undefined = undefined;

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => {

        answer = restored;
      });
      const queued = restoreVideoFullscreen({} as Page, behind.context, SELECTOR_TYPE, (): boolean => true, makeDeps(clock).deps);

      // The answer is read off a flag, and the give-back is released, the clock drained and each entry awaited in a finally, so a correction a regression
      // leaves reading fails this row by name rather than holding the give-back and the queue against every row after it.
      try {

        await settleQueue();

        assert.deepEqual(answer, { cause: "other", result: "restored" }, "the fix is answered from inside the tab hold");
        assert.equal(signals[0]?.aborted, false, "the answer left the hold's signal alone");
        assert.equal(behind.calls.length, 0, "and the entry behind it reads nothing while the give-back runs");
      } finally {

        giveBack.resolve(undefined);

        await drainClock(clock);
        await restore;

        queuedAnswer = await queued;
      }

      assert.deepEqual(queuedAnswer, { result: "not-needed" }, "the entry behind it runs once the give-back ends, and finds the fix in place");
    });
  });

  for(const { failure, line, name } of [

    { failure: "no-fix", line: LINE_M, name: "the read after the request finds no fix" },
    { failure: "rejection", line: LINE_L, name: "the request rejects" }
  ] as const) {

    test("leaves the queue entry waiting through the give-back when " + name + ", the failure answered inside the tab hold", async (t) => {

      // A failure the body answers leaves the hold's signal alone, as a fix does, so the entry waits for the hold to end, the raise and the give-back included,
      // and the entry queued behind it reads nothing until then.
      const lines = captureDebug(t);

      await withDocument(FIXTURE, async (window: Window): Promise<void> => {

        const clock = new TestClock();
        const { container, topLayer } = openVideoDocument(window);
        const { context } = makeVideoContext({ hook: (_call: EvaluateCall, index: number): Promise<unknown> | undefined => {

          // The second evaluate is the request and the third the read after it: the page refuses the request, or the player takes the fullscreen back before the read.
          if((failure === "rejection") && (index === 1)) {

            return Promise.reject(new TypeError("The element is a showing popover."));
          }

          if((failure === "no-fix") && (index === 2)) {

            topLayer.fullscreenElement = container;
          }

          return undefined;
        } });
        const behind = makeVideoContext();
        const giveBack = Promise.withResolvers<undefined>();
        const { deps, signals } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

          const result = await body();

          await giveBack.promise;

          return result;
        });

        let answer: FullscreenRestore | undefined = undefined;
        let queuedAnswer: FullscreenRestore | undefined = undefined;

        topLayer.fullscreenElement = container;

        const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps).then((restored) => {

          answer = restored;
        });
        const queued = restoreVideoFullscreen({} as Page, behind.context, SELECTOR_TYPE, (): boolean => true, makeDeps(clock).deps);

        // The answer is read off a flag, and the give-back is released, the clock drained and each entry awaited in a finally, so a correction a regression
        // leaves reading fails this row by name rather than holding the give-back and the queue against every row after it.
        try {

          await settleQueue();

          assert.deepEqual(answer, { cause: "other", result: "failed" }, "the failure is answered from inside the tab hold");
          assert.equal(signals[0]?.aborted, false, "the answer left the hold's signal alone");
          assert.equal(behind.calls.length, 0, "and the entry behind it reads nothing while the give-back runs");
        } finally {

          giveBack.resolve(undefined);

          await drainClock(clock);
          await restore;

          queuedAnswer = await queued;
        }

        assert.deepEqual(queuedAnswer, { cause: "other", result: "restored" }, "the entry behind it runs once the give-back ends");

        await settleQueue();
      });

      assert.deepEqual(correctionLines(lines()), [line], "the failure's own line, once");
    });
  }

  test("keeps a landed fix restored when the tab hold's give-back outlasts the entry's bound", async (t) => {

    const lines = captureDebug(t);

    await withDocument(FIXTURE, async (window: Window): Promise<void> => {

      const clock = new TestClock();
      const { container, topLayer, video } = openVideoDocument(window);
      const { calls, context } = makeVideoContext();
      const giveBack = Promise.withResolvers<undefined>();
      const { deps } = makeDeps(clock, async <T>(body: () => Promise<T>): Promise<T> => {

        const result = await body();

        await giveBack.promise;

        return result;
      });

      topLayer.fullscreenElement = container;

      const restore = restoreVideoFullscreen({} as Page, context, SELECTOR_TYPE, (): boolean => true, deps);

      await settleQueue();
      clock.advance(QUEUE_BOUND_MS);

      assert.deepEqual(await restore, { cause: "other", result: "restored" }, "the answer was given from inside the tab hold");
      assert.ok(Object.is(topLayer.fullscreenElement, video), "the fix landed");

      giveBack.resolve(undefined);

      await settleQueue();

      assert.equal(calls.length, 3, "the chain read, the request and the read after it, with no raise behind the fix");
    });

    assert.deepEqual(correctionLines(lines()), [], "and the lapse during the give-back logs nothing");
  });
});

describe("installFullscreenWatch and watchFullscreenChanges", () => {

  /**
   * Builds a page double recording the binding and the new-document script the watch installs.
   * @returns The page double, the binding it was handed, and the script it was handed.
   */
  function makeWatchedPage(): { binding: () => (() => void) | undefined; page: Page; script: () => (() => void) | undefined } {

    let binding: (() => void) | undefined;
    let script: (() => void) | undefined;

    const page = {

      evaluateOnNewDocument: async (fn: () => void): Promise<void> => {

        script = fn;
      },
      exposeFunction: async (name: string, fn: () => void): Promise<void> => {

        assert.equal(name, "__prismcastFullscreenChange", "the binding carries the name the listener calls");

        binding = fn;
      }
    } as unknown as Page;

    return { binding: (): (() => void) | undefined => binding, page, script: (): (() => void) | undefined => script };
  }

  test("dispatches each change the binding reports to the handler enrolled for the page, and to nothing for a page with none", async () => {

    const watched = makeWatchedPage();
    const bare = makeWatchedPage();

    await installFullscreenWatch(watched.page);
    await installFullscreenWatch(bare.page);

    let heard = 0;

    watchFullscreenChanges(watched.page, (): void => { heard++; });

    watched.binding()?.();

    assert.equal(heard, 1, "the enrolled handler runs once per reported change");
    assert.doesNotThrow(() => bare.binding()?.(), "a page with no enrollment reports into nothing");
    assert.equal(heard, 1, "and another page's change reaches no other page's handler");
  });

  test("registers its listener in a frame whose top is another window, in the capture phase", async () => {

    // A takeover inside an embedded player's frame is heard only in that frame, so the listener carries no top-document guard. It listens in the capture phase,
    // so a site's own listener that stops the event as it bubbles cannot keep it from the binding.
    const { page, script } = makeWatchedPage();

    await installFullscreenWatch(page);

    withDocument(FIXTURE, (window: Window): void => {

      let reported = 0;

      Object.defineProperty(window, "top", { configurable: true, value: { top: true } });
      (window as unknown as { __prismcastFullscreenChange: () => Promise<void> }).__prismcastFullscreenChange = async (): Promise<void> => { reported++; };

      script()?.();

      const video = window.document.getElementById("v");

      assert.ok(video, "the fixture holds the video");

      video.addEventListener("fullscreenchange", (event) => event.stopPropagation());
      video.dispatchEvent(new window.Event("fullscreenchange", { bubbles: true }));

      assert.equal(reported, 1, "the frame's listener reports the change its own site stops on the way up");
    });
  });

  test("removes only its own enrollment", async () => {

    const { binding, page } = makeWatchedPage();

    await installFullscreenWatch(page);

    const heard: string[] = [];
    const removeFirst = watchFullscreenChanges(page, (): void => { heard.push("first"); });
    const removeSecond = watchFullscreenChanges(page, (): void => { heard.push("second"); });

    removeFirst();
    binding()?.();

    assert.deepEqual(heard, ["second"], "a remover run after a later enrollment leaves that enrollment in place");

    removeSecond();
    binding()?.();

    assert.deepEqual(heard, ["second"], "and its own remover deletes it");
  });
});
