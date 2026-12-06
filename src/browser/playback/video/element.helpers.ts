/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * element.helpers.ts: Test-only doubles the element, selection, fullscreen and ensurePlayback suites share: a stub context whose evaluate() records each call and
 * answers as the row scripts it, the capture of the in-page callback a helper hands to evaluate, a page stub counting its evaluate and evaluateOnNewDocument calls,
 * and the player fixture the DOM rows run against with the lookup of its elements. Excluded from the build emit by the *.helpers.ts pattern in
 * tsconfig.build.json.
 */

import type { Element, Window } from "happy-dom";
import type { Frame, Page } from "puppeteer-core";

/* ContextStub captures the evaluate calls a helper performs so tests can assert on the arguments. The evaluateImpl callback is the test-controlled response - it
 * either returns a value (resolved by Promise.resolve) or throws.
 */
interface ContextStub {

  calls: { args: unknown[]; fn: unknown }[];
  evaluate: (fn: unknown, ...args: unknown[]) => Promise<unknown>;
}

/* makeContextStub returns a Frame/Page-shaped stub where evaluate() proxies to the supplied factory. Tests pass a factory that returns the stubbed value or throws
 * to exercise specific helper branches. The cast through unknown bypasses the broad Frame|Page surface - the helpers only call .evaluate, so nothing else needs to
 * exist.
 */
export function makeContextStub(impl: (fn: unknown, ...args: unknown[]) => unknown): { context: Frame | Page; stub: ContextStub } {

  const calls: { args: unknown[]; fn: unknown }[] = [];

  const stub: ContextStub = {

    calls,
    evaluate: async (fn: unknown, ...args: unknown[]): Promise<unknown> => {

      calls.push({ args, fn });

      // The impl may throw synchronously or asynchronously - we await to surface either path as a rejection.
      return await impl(fn, ...args);
    }
  };

  return { context: stub as unknown as Frame | Page, stub };
}

/* The player fixture the DOM rows run against. The video sits under the ancestors that trap or cover a fixed video on real players - a transformed, positioned container
 * that becomes its containing block, and a plain parent - beside a sibling overlay, with a site header outside its chain. Every element but the video carries an authored
 * inline style, so a row can read that the styling wrote nothing on any of them.
 */
export const PLAYER_FIXTURE = "<header id=\"h\" style=\"position:relative;z-index:99998\"></header>" +
  "<main id=\"m\" style=\"position:static\"><div id=\"c\" style=\"position:relative;transform:translateX(10px);z-index:100\">" +
  "<div id=\"p\" style=\"position:static\"><video id=\"v\"></video><div id=\"s\" style=\"position:absolute;z-index:2\"></div></div></div></main>";

/* Reads a fixture element by id. A missing id is a broken fixture rather than a failed expectation, so it throws with the id named instead of surfacing further
 * down as a property read on null.
 * @param window - The window backing the fixture document.
 * @param id - The fixture element's id.
 * @returns The element.
 */
export function elementOf(window: Window, id: string): Element {

  const element = window.document.getElementById(id);

  if(!element) {

    throw new Error("The fixture has no element with id " + id + ".");
  }

  return element;
}

/* Runs an evaluate-backed helper against a stub context, then returns the in-page callback it handed to evaluate. The DOM rows invoke that callback directly
 * against a synthetic document, which is what lets them exercise page-side behavior without a browser. One extractor serves every such helper: the row makes the
 * call it wants and names the callback's signature as the type argument.
 * @param invoke - Calls the helper under test with the stub context, carrying whatever arguments the row cares about.
 * @returns The callback the helper handed to evaluate.
 */
export async function captureCallback<T>(invoke: (context: Frame | Page) => Promise<unknown>): Promise<T> {

  const { context, stub } = makeContextStub(() => undefined);

  await invoke(context);

  return stub.calls[0]?.fn as T;
}

/* makePageStub returns a Page-shaped stub whose evaluateOnNewDocument records its callback. Tests assert on the call count to lock the
 * injection contract without trying to execute the in-page function (which references browser-only globals).
 */
interface PageStub {

  evaluate: (fn: unknown, ...args: unknown[]) => Promise<unknown>;
  evaluateCalls: number;
  evaluateOnNewDocumentCalls: number;
}

export function makePageStub(options: { evaluateImpl?: (fn: unknown, ...args: unknown[]) => unknown } = {}): { page: Page; stub: PageStub } {

  const stub: PageStub = {

    evaluate: async (fn: unknown, ...args: unknown[]): Promise<unknown> => {

      stub.evaluateCalls++;

      if(options.evaluateImpl) {

        return await options.evaluateImpl(fn, ...args);
      }

      return undefined;
    },
    evaluateCalls: 0,
    evaluateOnNewDocumentCalls: 0
  };

  const page = {

    evaluate: stub.evaluate,
    evaluateOnNewDocument: async (): Promise<{ identifier: string; type: string }> => {

      stub.evaluateOnNewDocumentCalls++;

      // Puppeteer's evaluateOnNewDocument resolves to a NewDocumentScriptEvaluation object - we return a plausible-shaped object so callers that ignore the result
      // are unaffected.
      return { identifier: "stub", type: "stub" };
    }
  } as unknown as Page;

  return { page, stub };
}
