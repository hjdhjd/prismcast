/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * document.helpers.ts: A synthetic DOM installed as the process globals for the duration of a test body, the page-side bindings an in-page function reads off
 * it, an opt-in stand-in for the browser's top layer that the synthetic DOM does not render, with the assertion that reads what that top layer shows, and the
 * layout a fixture element reports, which it does not compute.
 *
 * Both the document and the window are seeded, because that is what the code under test expects to find. An in-page function crosses the page.evaluate boundary by
 * source serialization rather than by reference, so it closes over nothing and reaches its DOM through the bare `document` and `window` globals a real page supplies.
 * A test that runs such a function directly has to supply both the same way, or the half it did not seed reads as undefined.
 *
 * The element and layout helpers name the DOM's own Element, through globalThis, because a row hands their elements to the in-page function under test, which
 * reads the page's DOM types; the happy-dom Element imported here is the type the top-layer shim's state names.
 */
import type { Element } from "happy-dom";
import type { Nullable } from "../types/index.ts";
import { Window } from "happy-dom";
import assert from "node:assert/strict";

/**
 * Seeds the page-side video selector an in-page callback reads. happy-dom's Window carries no declaration for the binding production injects via
 * evaluateOnNewDocument, so the seeding goes through a narrow view of the window.
 * @param window - The window backing the fixture document.
 * @param video - What the selector returns: a fixture element, a stand-in scripted to answer one method, or null for the rows that exercise the no-video path.
 */
export function seedVideoSelector(window: Window, video: unknown): void {

  (window as unknown as { __prismcastSelectVideo?: (type: string) => unknown }).__prismcastSelectVideo = (): unknown => video;
}

/**
 * Answers the id of the video the page-side selection answers for a type, or null when it answers none or none is installed. A row reads ids rather than
 * elements, because an assertion that fails on a synthetic element never settles its report.
 * @param window - The window backing the fixture document.
 * @param type - The selector type.
 * @returns The selected video's id, or null.
 */
export function selectedVideoId(window: Window, type: string): Nullable<string> {

  return (window as unknown as { __prismcastSelectVideo?: (type: string) => Nullable<{ id: string }> }).__prismcastSelectVideo?.(type)?.id ?? null;
}

/**
 * One call the shim answered, on a shimmed element or, for an exit, on the document, with the popover state of the element the call names at the moment of the
 * call, before the call acted on it. Those readings are what the browser decides on: a show needs the popover attribute already set, and a fullscreen request is
 * refused on a showing popover.
 */
export interface TopLayerCall {

  // Whether the element carried the popover attribute.
  readonly hadPopoverAttribute: boolean;

  // The method called.
  readonly method: "exitFullscreen" | "hidePopover" | "requestFullscreen" | "showPopover";

  // Whether the element's popover showed.
  readonly showing: boolean;

  // The element the method was called on, or for an exit the element the document's fullscreen exited.
  readonly target: Element;
}

/**
 * The state a top-layer shim answers from, handed back so a row can seed it before running an in-page function and read it afterward.
 */
export interface TopLayerShim {

  // Every call the shim answered, in order.
  readonly calls: TopLayerCall[];

  // What document.fullscreenElement answers: null for a page that is not fullscreen, or the element a row seeds to stand for native fullscreen on it.
  fullscreenElement: Nullable<Element>;

  // How many times document.fullscreenElement has been read. An in-page wait reads it as it answers, so a count that grows after the answer shows a listener
  // or a timer the wait left armed, which the answer alone cannot show because a promise settles only once.
  reads: number;

  // The shimmed elements whose popovers show, in the order each was shown, so the last entry stands for the top of the top layer.
  readonly showing: Element[];

  // When true, showPopover throws as the browser does when it refuses a show, leaving the state as it was.
  throwOnShow: boolean;
}

/**
 * Installs a stand-in for the browser's top layer on the given elements and on the window's document. happy-dom renders no top layer: an element carries the
 * popover property but no showPopover or hidePopover, :popover-open never matches, and the document has no fullscreenElement, no requestFullscreen and no
 * exitFullscreen. A row that runs an in-page function raising or lowering a video would otherwise exercise only the throw an absent method raises. The
 * document's exitFullscreen() exits whatever element its fullscreenElement holds, a shimmed one or not, recording the call with that element as its target and
 * setting the fullscreen element to null; on a document holding nothing it rejects with a TypeError, as the browser does, and records nothing, since the call
 * names no element. The shim is opt-in and lives on the element instances and the document rather than on a prototype, because happy-dom shares its classes
 * across every window, so a prototype patch would outlive the row.
 * @param window - The window backing the fixture document.
 * @param elements - The elements whose popover and fullscreen methods the shim answers.
 * @returns The shim's state, which every answer reads and writes.
 */
export function installTopLayerShim(window: Window, elements: Element[]): TopLayerShim {

  const shim: TopLayerShim = { calls: [], fullscreenElement: null, reads: 0, showing: [], throwOnShow: false };
  const isShowing = (element: Element): boolean => shim.showing.includes(element);

  // Records a call with the popover state of the element it names before the call acts on it.
  const record = (method: TopLayerCall["method"], element: Element): void => {

    shim.calls.push({ hadPopoverAttribute: element.hasAttribute("popover"), method, showing: isShowing(element), target: element });
  };

  Object.defineProperties(window.document, {

    // The browser rejects an exit on a document holding no fullscreen element. Any other exit takes the document's fullscreen element out of the fullscreen.
    exitFullscreen: {

      configurable: true,
      value: async (): Promise<void> => {

        const exited = shim.fullscreenElement;

        if(!exited) {

          throw new TypeError("The document has no fullscreen element.");
        }

        record("exitFullscreen", exited);
        shim.fullscreenElement = null;
      }
    },

    // An unseeded read would answer undefined, which no real page does, so the document answers the shim's seed, null until a row sets one, and counts the read.
    fullscreenElement: {

      configurable: true,
      get: (): Nullable<Element> => {

        shim.reads++;

        return shim.fullscreenElement;
      }
    }
  });

  for(const element of elements) {

    const matches = element.matches.bind(element);
    const removeAttribute = element.removeAttribute.bind(element);

    // Takes the element out of the top layer, a no-op for one that does not show.
    const hide = (): void => {

      if(isShowing(element)) {

        shim.showing.splice(shim.showing.indexOf(element), 1);
      }
    };

    Object.defineProperties(element, {

      // The browser throws on an element with no popover attribute and does nothing for one already hidden.
      hidePopover: {

        configurable: true,
        value: (): void => {

          record("hidePopover", element);

          if(!element.hasAttribute("popover")) {

            throw new DOMException("The element is not a popover.", "NotSupportedError");
          }

          hide();
        }
      },

      // happy-dom's selector engine never matches :popover-open, so that one selector answers from the shim and every other goes to the real matcher.
      matches: {

        configurable: true,
        value: (selector: string): boolean => (selector === ":popover-open") ? isShowing(element) : matches(selector)
      },

      // Removing the popover attribute hides a showing popover in the browser, which is how a lowering takes the video out of the top layer.
      removeAttribute: {

        configurable: true,
        value: (name: string): void => {

          if(name === "popover") {

            hide();
          }

          removeAttribute(name);
        }
      },

      // The browser's fullscreen element ready check refuses a showing popover. Any other request succeeds, and the element becomes the fullscreen element.
      requestFullscreen: {

        configurable: true,
        value: async (): Promise<void> => {

          record("requestFullscreen", element);

          if(isShowing(element)) {

            throw new TypeError("The element is a showing popover.");
          }

          shim.fullscreenElement = element;
        }
      },

      // The browser throws on an element with no popover attribute, does nothing for one already showing, and otherwise adds it to the top of the top layer.
      showPopover: {

        configurable: true,
        value: (): void => {

          record("showPopover", element);

          if(!element.hasAttribute("popover")) {

            throw new DOMException("The element is not a popover.", "NotSupportedError");
          }

          if(shim.throwOnShow) {

            throw new DOMException("The popover cannot be shown.", "InvalidStateError");
          }

          if(!isShowing(element)) {

            shim.showing.push(element);
          }
        }
      }
    });
  }

  return shim;
}

/**
 * Asserts what a shim's top layer shows: exactly the given elements, in the given order, each compared by identity. The assertion reads one boolean, so a
 * failure reports the row's message and never formats an element. A failing comparison of elements, strict or deep, builds its diff by walking a happy-dom
 * element's whole object graph, synchronously, which blocks the event loop long enough that the test's own timeout cannot fire and the suite stalls rather than
 * naming the row.
 * @param topLayer - The shim's state.
 * @param expected - The elements the top layer should show, the last one on top.
 * @param message - The assertion's message.
 */
export function assertTopLayerShowing(topLayer: TopLayerShim, expected: readonly Element[], message: string): void {

  assert.ok((topLayer.showing.length === expected.length) && expected.every((element, index) => topLayer.showing[index] === element), message);
}

/**
 * A minimal viewport rectangle, expanded to a full DOMRect by toDomRect. Only x, y, width, and height are meaningful inputs; the derived edges follow from them.
 */
interface Rect {

  height: number;
  width: number;
  x: number;
  y: number;
}

/**
 * Expands a Rect into the full DOMRect shape getBoundingClientRect returns, deriving the four edges from the origin and size. The in-page functions read only x, y,
 * width, and height, but the stub returns a complete rect so it is a faithful stand-in for the real geometry the browser would supply.
 * @param r - The origin and size to expand.
 * @returns A DOMRect with derived edges.
 */
export function toDomRect(r: Rect): DOMRect {

  return {

    bottom: r.y + r.height,
    height: r.height,
    left: r.x,
    right: r.x + r.width,
    toJSON: (): object => ({}),
    top: r.y,
    width: r.width,
    x: r.x,
    y: r.y
  };
}

/**
 * Installs a stubbed getBoundingClientRect on an element. happy-dom implements no layout, so a live rect is always zero-size and a zero-size guard in the function
 * under test would skip the element; the stub supplies the geometry a laid-out element would have. Returns a setter so a test can reposition the element mid-run - a
 * scrollIntoView spy that moves the rect is how a row proves coordinates are read AFTER the scroll, not before.
 * @param el - The element whose rect to stub.
 * @param initial - The rect the element reports until the setter changes it.
 * @returns A setter that replaces the reported rect.
 */
export function stubRect(el: globalThis.Element, initial: Rect): (next: Rect) => void {

  let current = initial;

  Object.defineProperty(el, "getBoundingClientRect", { configurable: true, value: (): DOMRect => toDomRect(current) });

  return (next: Rect): void => {

    current = next;
  };
}

/**
 * Resolves a selector against the fixture document, asserting the element exists so the returned value is non-null for the function under test. The in-page
 * functions read the ambient document global, so this reads the same global the fixture installs.
 * @param selector - The CSS selector to resolve.
 * @returns The matched element.
 */
export function requireElement(selector: string): globalThis.Element {

  const el = document.querySelector(selector);

  assert.ok(el, "expected the fixture to contain " + selector);

  return el;
}

/**
 * Runs a body with the given fixture markup installed as the global document, backed by happy-dom. The window backing that document is installed alongside it and
 * handed to the body, so a test can seed the page-side bindings production installs on the window before invoking the function under test. Both global slots are
 * restored on the way out, whether the body returns or throws: a slot that held a value is reassigned, a slot that was absent is deleted so it stays absent. A
 * body that returns a promise holds the slots until that promise settles, so an in-page function it awaits, and the listeners and timers that function arms,
 * still read the fixture rather than an absent document; a synchronous body restores them as it returns. node:test runs each test file in its own process and
 * the tests within a file run sequentially, so the scoped global mutation cannot bleed across suites.
 * @param html - The fixture markup to install as the document body.
 * @param body - The body to run against the fixture, receiving the window that backs it.
 * @returns Whatever the body returns, a promise settling only once the slots are restored.
 */
export function withDocument<T>(html: string, body: (window: Window) => T): T {

  const window = new Window();

  window.document.body.innerHTML = html;

  const globalSlots = globalThis as { document?: unknown; window?: unknown };
  const hadDocument = "document" in globalSlots;
  const hadWindow = "window" in globalSlots;
  const priorDocument = globalSlots.document;
  const priorWindow = globalSlots.window;

  globalSlots.document = window.document;
  globalSlots.window = window;

  const restore = (): void => {

    if(hadDocument) {

      globalSlots.document = priorDocument;
    } else {

      delete globalSlots.document;
    }

    if(hadWindow) {

      globalSlots.window = priorWindow;
    } else {

      delete globalSlots.window;
    }
  };

  let result: T;

  try {

    result = body(window);
  } catch(error) {

    restore();

    throw error;
  }

  if(result instanceof Promise) {

    return result.finally(restore) as T;
  }

  restore();

  return result;
}
