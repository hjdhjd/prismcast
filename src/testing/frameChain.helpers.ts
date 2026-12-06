/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * frameChain.helpers.ts: A double of a video in a frame in a frame in the page, for the rows that drive the styling, the lowering and the fill check up a frame
 * chain. Each level is a Frame double carrying parentFrame(), frameElement() and detached: the video's frame, the frame that holds it, and the page's main frame.
 *
 * The page functions run for real. The video and the iframe element holding each frame are elements of one synthetic document, with the top-layer shim installed
 * on all of them, so a raise and a lowering show on each the way a page shows them. A frame's evaluate runs the function it is handed with a document of its own
 * installed as the globals, whose window reports that frame's viewport and whose page-side selector answers the video in the video's frame and nothing in any
 * other, so a function reaches the element it is handed or the video exactly as it would in that frame's document. A frame's element lookup answers the iframe
 * element that holds it, carrying a dispose that counts its releases, and each element's box is stubbed so a row moves it to read the fill check at every level.
 */

import { installTopLayerShim, seedVideoSelector, stubRect, withDocument } from "./document.helpers.ts";
import type { Element as DomElement } from "happy-dom";
import type { Frame } from "puppeteer-core";
import type { Nullable } from "../types/index.ts";
import type { TopLayerShim } from "./document.helpers.ts";
import { Window } from "happy-dom";

// A box as the stubbed rectangle takes it: its origin and size within its own document's viewport.
interface Box {

  height: number;
  width: number;
  x: number;
  y: number;
}

/**
 * One evaluate a frame double was handed: the function and the arguments it carried.
 */
export interface FrameEvaluate {

  readonly args: unknown[];
  readonly fn: (...args: unknown[]) => unknown;
}

/**
 * One level of the chain, the frame and the iframe element that holds it in its parent's document, with the dials a row turns and the counts it reads.
 */
export interface FrameChainLevel {

  // Whether the frame reads detached.
  detached: boolean;

  // How many times the handle the frame's element lookup answered was released.
  disposals: number;

  // The iframe element that holds the frame in its parent's document, or null for the main frame, which no element holds.
  readonly element: Nullable<DomElement>;

  // Every evaluate the frame's document was handed, in order.
  readonly evaluates: FrameEvaluate[];

  readonly frame: Frame;

  // How many times the frame's element was looked up.
  lookups: number;

  // Whether the frame's element lookup answers null, as one does for a frame whose iframe element its parent has removed.
  missing: boolean;

  // Moves the iframe element's box within its parent's viewport, a no-op for the main frame.
  readonly moveElement: (box: Box) => void;

  // The viewport the frame's document reports.
  readonly viewport: { readonly height: number; readonly width: number };
}

/**
 * The chain a row drives: its levels from the video's frame up to the main frame, the top-layer shim on every element, and the video.
 */
export interface FrameChain {

  // The video's frame, the frame that holds it, and the main frame, in that order.
  readonly levels: readonly [ FrameChainLevel, FrameChainLevel, FrameChainLevel ];

  // Moves the video's box within its own frame's viewport.
  readonly moveVideo: (box: Box) => void;

  readonly topLayer: TopLayerShim;
  readonly video: DomElement;
}

// The viewport each level's document reports, from the video's frame up: an embedded player's frame, the page section that frames it, and the page itself.
const VIEWPORTS = [ { height: 360, width: 640 }, { height: 540, width: 960 }, { height: 720, width: 1280 } ] as const;

/**
 * Builds the chain, every box filling its own viewport and nothing raised.
 * @returns The chain.
 */
export function makeFrameChain(): FrameChain {

  const window = new Window();
  const document = window.document;
  const video = document.createElement("video");
  const inner = document.createElement("iframe");
  const outer = document.createElement("iframe");

  document.body.append(video, inner, outer);

  const fullBox = (index: number): Box => ({ height: VIEWPORTS[index]?.height ?? 0, width: VIEWPORTS[index]?.width ?? 0, x: 0, y: 0 });
  const moveVideo = stubRect(video as unknown as globalThis.Element, fullBox(0));
  const moveInner = stubRect(inner as unknown as globalThis.Element, fullBox(1));
  const moveOuter = stubRect(outer as unknown as globalThis.Element, fullBox(2));
  const levels: FrameChainLevel[] = [];

  /* Builds one level: its frame's evaluate runs the function in a document of its own whose window reports the level's viewport, the video's frame answering the
   * video through the page-side selector, and its element lookup answers the iframe element holding it, the release of each answer counted on the level.
   */
  const makeLevel = (index: number, element: Nullable<DomElement>, moveElement: (box: Box) => void): FrameChainLevel => {

    const viewport = VIEWPORTS[index] ?? { height: 0, width: 0 };

    const frame = {

      get detached(): boolean {

        return level.detached;
      },
      evaluate: async (fn: (...args: unknown[]) => unknown, ...args: unknown[]): Promise<unknown> => {

        level.evaluates.push({ args, fn });

        return withDocument("", (frameWindow: Window): unknown => {

          frameWindow.innerHeight = viewport.height;
          frameWindow.innerWidth = viewport.width;
          seedVideoSelector(frameWindow, (index === 0) ? video : null);

          return fn(...args);
        });
      },
      frameElement: async (): Promise<Nullable<DomElement>> => {

        level.lookups++;

        return level.missing ? null : element;
      },
      parentFrame: (): Nullable<Frame> => levels[index + 1]?.frame ?? null
    } as unknown as Frame;

    const level: FrameChainLevel = { detached: false, disposals: 0, element, evaluates: [], frame, lookups: 0, missing: false, moveElement, viewport };

    // The element stands in for the handle its lookup answers, so the release a walk makes on that handle is counted on the level it belongs to.
    if(element) {

      Object.defineProperty(element, "dispose", { configurable: true, value: async (): Promise<void> => { level.disposals++; } });
    }

    return level;
  };

  levels.push(makeLevel(0, inner, moveInner), makeLevel(1, outer, moveOuter), makeLevel(2, null, () => undefined));

  const [ videoLevel, holderLevel, mainLevel ] = levels;

  if(!videoLevel || !holderLevel || !mainLevel) {

    throw new Error("The frame chain double builds every one of its levels.");
  }

  return { levels: [ videoLevel, holderLevel, mainLevel ], moveVideo, topLayer: installTopLayerShim([ video, inner, outer ]), video };
}
