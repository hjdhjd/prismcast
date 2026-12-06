/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pointerClick.ts: Clicks on the pages PrismCast navigates: the pointer click by selector or at a viewport point with its settle, and the in-page synthetic click.
 */

import { evaluateWithAbort, withEvaluateBound } from "../../utils/index.ts";
import type { ClickTarget } from "../../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { systemClock } from "homebridge-plugin-utils";

/* A pointer click goes out the way a viewer's click does: the pointer-event chain (the move, the press, the release, the click) dispatched at viewport
 * coordinates, because React and SPA controls answer that chain and drop a synthetic DOM click. This module holds that click and the settle before it for
 * consent handling, the profile picker pass and the tuning strategies that click through it, so they click a page the same way and none of them imports
 * another's module to do it. It also holds the in-page synthetic click, for a control a synthetic click reliably reaches.
 *
 * A click by selector resolves its element's point in the page, scrolling the element into view, settles, and hit-tests the point before it dispatches, so the
 * pointer chain never lands on whatever covers the element. A piercing click resolves and hit-tests through every open shadow root as well, for a control a site
 * renders inside web components, and is otherwise the same click. A click at a point takes coordinates its caller already resolved and scrolled into view, and
 * settles before it dispatches. Every page call the module makes, each read and each dispatch, waits under the evaluate bound, so a click ends with its stream
 * and gives up on a page that stops answering. A caller can also hand a click a signal that ends it before its dispatch: a click whose signal ends during its
 * settle, or before any page call after it, sends nothing and rejects, so a click a wait made is never sent once that wait has answered. A click by selector
 * also takes a gate, read where the signal is read once the settle has passed: a gate that refuses sends nothing more and the click answers false, so a
 * caller's rule, giving way to a person's login among them, is read at the moment the click lands rather than before its settle. The suites' page doubles
 * recognize the in-page functions by their names and their source, so renaming one or rewording its body is a change to every double that answers it.
 */

// The settle between resolving a click's point and dispatching it, so content the scroll brought into view finishes rendering and its handlers bind first.
const CLICK_SETTLE_MS = 200;

/**
 * Options for a click.
 */
export interface ClickOptions {

  // The clock the settle before a dispatch sleeps on and each page call's bound arms on: a poll's clock, so one timeline drives the click, its reads and the
  // cadence around it. Defaults to the system clock.
  readonly clock?: Clock;

  // The signal that ends a click before its dispatch: the settle sleeps under it, and it is checked again before each page call after the settle, so a click
  // whose signal ends first sends nothing and rejects. A click already dispatched is not recalled. Defaults to none, a click that always runs.
  readonly signal?: AbortSignal;
}

/**
 * Options for a click by selector.
 */
export interface ClickSelectorOptions extends ClickOptions {

  // Whether a covered target is clicked in the page instead. False leaves a covered target unclicked, for a control that drops a synthetic click. Defaults to true.
  readonly inPageFallback?: boolean;

  // Whether the click may still go out, read after the settle and before each page call after it, where the signal is read, so a caller's rule, such as giving
  // way to a person's login, is read at the moment the click lands rather than before its settle. A false answer sends nothing more, and the click answers
  // false as a covered target does. Defaults to a click that always may.
  readonly mayClick?: () => boolean;

  // Whether the target is located and hit-tested through every open shadow root as well as the document, for a control a site renders inside web components.
  // The in-page fallback matches in the document alone. Defaults to false.
  readonly piercing?: boolean;
}

/**
 * Clicks a viewport point the caller resolved and scrolled into view, after the click settle. The pointer-event chain a coordinate click dispatches registers on
 * React and SPA sites that drop a synthetic DOM click.
 * @param page - The Puppeteer page object.
 * @param target - The viewport point to click.
 * @param options - The clock the settle and the dispatch's bound run on, and the signal that ends the click before its dispatch. See ClickOptions.
 */
export async function clickAtPoint(page: Page, target: ClickTarget, options: ClickOptions = {}): Promise<void> {

  const { clock = systemClock, signal } = options;

  await clock.delay(CLICK_SETTLE_MS, { signal });

  signal?.throwIfAborted();

  await dispatchPointerClick(page, target, clock);
}

/**
 * Dispatches the pointer-event chain at a viewport point under the bound every page call takes.
 * @param page - The Puppeteer page object.
 * @param target - The viewport point.
 * @param clock - The clock the bound arms on.
 */
async function dispatchPointerClick(page: Page, target: ClickTarget, clock: Clock): Promise<void> {

  await withEvaluateBound(() => page.mouse.click(target.x, target.y), { clock });
}

/**
 * The result of clickSelectorSynthetic's in-page click. Every result is a non-empty string, so the caller MUST branch with a switch, never on truthiness -
 * "invalid-selector" and "absent" are both "no click happened" yet demand opposite handling (disable versus keep trying).
 *
 * - "absent": the selector is valid but matched no element this time; the caller can try again later.
 * - "clicked": the element was found and clicked.
 * - "invalid-selector": querySelector rejected the selector as malformed; trying again cannot succeed.
 */
export type SyntheticClickResult = "absent" | "clicked" | "invalid-selector";

/**
 * In-page coordinate resolver for a selector-identified element. Returns the viewport-center coordinates of the element after scrolling it into view, or null when the
 * element is absent or has zero layout size (display:none, an unlaid-out node) and therefore cannot be coordinate-clicked. This is the read half of
 * clickSelectorByCoordinate: it resolves where to click, and the Node-side caller dispatches the real pointer-event chain at those coordinates.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document global,
 * with every input a parameter and zero outer-scope references - a captured variable would be undefined once the function is stringified into the page. Exported so
 * unit tests can run it against a synthetic DOM.
 * @param sel - The CSS selector for the element to locate.
 * @returns The element's post-scroll viewport-center coordinates, or null when it is absent or has zero layout size.
 */
export function locateSelectorCoordinate(sel: string): { x: number; y: number } | null {

  const el = document.querySelector(sel);

  if(!el) {

    return null;
  }

  const rect = el.getBoundingClientRect();

  // A present-but-unlaid-out element (display:none, zero size) cannot be coordinate-clicked; skip it and let the caller poll again.
  if((rect.width === 0) || (rect.height === 0)) {

    return null;
  }

  // The scroll is instant whatever the page's own CSS scroll-behavior says, because on a page that scrolls smoothly the element would still be moving after its
  // rectangle is read below, and the click would land where the element was rather than where it comes to rest.
  el.scrollIntoView({ behavior: "instant", block: "center" });

  const scrolled = el.getBoundingClientRect();

  return { x: scrolled.x + (scrolled.width / 2), y: scrolled.y + (scrolled.height / 2) };
}

/**
 * Clicks an element identified by a CSS selector using a real coordinate mouse click, if the element is present and laid out. Coordinate clicking generates the
 * full pointer event chain, which controls in SPA frameworks require to register (a synthetic element.click() is silently dropped by some, as observed on the
 * embed-gate accept button). A hit test after the settle decides which click dispatches: the pointer chain when the element is what paints at the resolved
 * coordinates, and the in-page synthetic click when another element covers it, so a control beneath a lifted page element is still reached. A caller whose control
 * drops a synthetic click turns that fallback off, and a covered target then answers false before any in-page click, left for a later attempt once nothing covers
 * it. Returns false when the element is absent, has zero layout size, is covered and not clicked in the page, or its gate refuses once the settle has passed,
 * so callers can keep polling. A piercing click resolves and hit-tests through the piercing twins, so a control inside open shadow roots takes the same
 * hit-tested pointer chain.
 * @param page - The Puppeteer page.
 * @param selector - The CSS selector for the element to click.
 * @param options - The clock the settle and each page call's bound run on, a poll's clock where a poll clicks and the system clock by default, so a caller
 *   outside a poll, such as a provider route clicking its own guide, passes nothing; whether a covered target is clicked in the page; whether the click may
 *   still go out once the settle has passed; whether the target is matched through open shadow roots; and the signal that ends the click before its dispatch.
 *   See ClickSelectorOptions.
 * @returns True if the element was found and clicked.
 */
export async function clickSelectorByCoordinate(page: Page, selector: string, options: ClickSelectorOptions = {}): Promise<boolean> {

  const { clock = systemClock, inPageFallback = true, mayClick, piercing = false, signal } = options;
  const target = await evaluateWithAbort(page, piercing ? locatePiercingSelectorCoordinate : locateSelectorCoordinate, [selector], { clock });

  if(!target) {

    return false;
  }

  // Whether the click may still go out, read after the settle and before each page call after it: a click whose signal has ended rejects, and one whose gate
  // refuses answers false with nothing more sent.
  const mayGoOut = (): boolean => {

    signal?.throwIfAborted();

    return mayClick?.() ?? true;
  };

  // The settle after the resolver's scroll, before the hit test and the dispatch. It paces real page physics and runs only once the element is located, on the
  // clock the options carry, so a poll's test drives it with the poll's cadence. It sleeps under the click's signal, which is checked again with the click's
  // gate before each page call below, so a click whose signal ends or whose gate refuses meanwhile sends nothing.
  await clock.delay(CLICK_SETTLE_MS, { signal });

  if(!mayGoOut()) {

    return false;
  }

  /* The hit test sits between the settle and the dispatch because it has to read the layout the click will land on: once capture is established the video and its
   * ancestors are lifted above the rest of the page, so a banner that appears afterwards sits beneath them at the resolved coordinates and the pointer click lands
   * on the video. When the target is covered, the in-page synthetic click, where the caller allows it, reaches the element whatever paints over it. That click is
   * the fallback and not the first choice because some SPA consent buttons drop a synthetic click - the reason this path dispatches a real pointer chain at all -
   * so the pointer chain stays first wherever it can land on the target.
   */
  const onTop = await evaluateWithAbort(page, piercing ? isPiercingSelectorAtPoint : isSelectorAtPoint, [{ selector, x: target.x, y: target.y }], { clock });

  if(!onTop) {

    if(!inPageFallback || !mayGoOut()) {

      return false;
    }

    const result = await evaluateWithAbort(page, clickSelectorInPage, [selector], { clock });

    return result === "clicked";
  }

  if(!mayGoOut()) {

    return false;
  }

  await dispatchPointerClick(page, target, clock);

  return true;
}

/**
 * In-page synthetic click for a selector-identified element. Guards its querySelector so a malformed selector is reported as "invalid-selector" rather than throwing
 * and killing the caller's poll tick. Reports "clicked" when the element is found and clicked, and "absent" when a valid selector matches nothing this tick.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document global,
 * with every input a parameter and zero outer-scope references - a captured variable would be undefined once the function is stringified into the page. Exported so
 * unit tests can run it against a synthetic DOM.
 * @param sel - The CSS selector for the element to click.
 * @returns "clicked" when the element was found and clicked, "absent" when the valid selector matched nothing, "invalid-selector" when the selector is malformed.
 */
export function clickSelectorInPage(sel: string): SyntheticClickResult {

  let el: Element | null;

  try {

    el = document.querySelector(sel);
  } catch {

    // querySelector throws a SyntaxError on a malformed selector. Report it so the caller disables just this action rather than stopping the whole poll.
    return "invalid-selector";
  }

  if(el) {

    (el as HTMLElement).click();

    return "clicked";
  }

  return "absent";
}

/**
 * In-page hit test for a selector-identified element at a viewport point: reports whether the element, or one of its own descendants, is what the document paints
 * there. It runs after the settle and immediately before the pointer chain is dispatched at that point, so a page element lifted above the target since the
 * coordinates were resolved - the capture's video after establishment - is seen. A null hit (a point outside the viewport) answers false, so the caller never
 * clicks blind.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document global,
 * with every input a parameter and zero outer-scope references. Exported so unit tests can run it against a synthetic DOM.
 * @param input - The selector and the viewport point to test.
 * @returns True when the element or one of its descendants paints at the point.
 */
export function isSelectorAtPoint(input: { selector: string; x: number; y: number }): boolean {

  const el = document.querySelector(input.selector);

  if(!el) {

    return false;
  }

  const top = document.elementFromPoint(input.x, input.y);

  return (top !== null) && ((top === el) || el.contains(top));
}

/**
 * In-page coordinate resolver for a selector-identified element that may sit inside an open shadow root: the piercing twin of locateSelectorCoordinate. It
 * matches the selector in the document first and then in each open shadow root in the order a walk from the document reaches them, so a control a site renders
 * inside web components is located as one in the light DOM is, and resolves the first match as locateSelectorCoordinate does. Each root is queried on its own,
 * so every element a selector names has to sit in the same root as its match.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global, with every input a parameter and zero outer-scope references, and it walks the roots itself rather than sharing a walk with its twin. Exported so unit
 * tests can run it against a synthetic DOM.
 * @param sel - The CSS selector for the element to locate.
 * @returns The element's post-scroll viewport-center coordinates, or null when no root holds it or it has zero layout size.
 */
export function locatePiercingSelectorCoordinate(sel: string): { x: number; y: number } | null {

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  const el = roots.map((root) => root.querySelector(sel)).find((match) => match !== null);

  if(!el) {

    return null;
  }

  const rect = el.getBoundingClientRect();

  // A present-but-unlaid-out element cannot be coordinate-clicked, as for locateSelectorCoordinate.
  if((rect.width === 0) || (rect.height === 0)) {

    return null;
  }

  // The scroll is instant for the reason locateSelectorCoordinate gives: the click lands where the element comes to rest.
  el.scrollIntoView({ behavior: "instant", block: "center" });

  const scrolled = el.getBoundingClientRect();

  return { x: scrolled.x + (scrolled.width / 2), y: scrolled.y + (scrolled.height / 2) };
}

/**
 * In-page hit test for a selector-identified element that may sit inside an open shadow root: the piercing twin of isSelectorAtPoint. It matches the selector as
 * locatePiercingSelectorCoordinate does, and reads what paints at the point by descending from the document's hit through each shadow root's own hit, because
 * the document answers only the outermost host over the point. The element passes when that innermost hit is the element or sits inside it, read across shadow
 * boundaries, so a control whose own shadow tree paints its face still counts. A null hit answers false, so the caller never clicks blind.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global, with every input a parameter and zero outer-scope references. Exported so unit tests can run it against a synthetic DOM.
 * @param input - The selector and the viewport point to test.
 * @returns True when the element or something inside it paints at the point.
 */
export function isPiercingSelectorAtPoint(input: { selector: string; x: number; y: number }): boolean {

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  const el = roots.map((root) => root.querySelector(input.selector)).find((match) => match !== null);

  if(!el) {

    return false;
  }

  let top = document.elementFromPoint(input.x, input.y);

  // A shadow root answers itself or nothing for a point its own tree does not paint over, which ends the descent at its host.
  while(top?.shadowRoot) {

    const inner = top.shadowRoot.elementFromPoint(input.x, input.y);

    if(!inner || (inner === top)) {

      break;
    }

    top = inner;
  }

  // The climb crosses each shadow root to its host, so a hit inside the element's own shadow tree, or inside a root the element hosts further down, reaches it.
  for(let node: Node | null = top; node; node = node.parentNode ?? (node as Partial<ShadowRoot>).host ?? null) {

    if(node === el) {

      return true;
    }
  }

  return false;
}

/**
 * Clicks a selector-identified element with the in-page synthetic click alone, for a control a synthetic click reliably reaches, such as a site's per-site
 * dismissSelector modal (Paramount+ "Watch Live", c-span, cbs), so the coordinate click is reserved for the controls that require it. The in-page function guards
 * its querySelector so a malformed selector is reported as "invalid-selector" rather than throwing and killing the caller's poll tick.
 * @param page - The Puppeteer page.
 * @param selector - The CSS selector for the element to click.
 * @param options - The clock the click's bound arms on, and the signal that ends the click before it is sent. See ClickOptions.
 * @returns "clicked" when the element was found and clicked, "absent" when the valid selector matched nothing, "invalid-selector" when the selector is malformed.
 */
export async function clickSelectorSynthetic(page: Page, selector: string, options: ClickOptions = {}): Promise<SyntheticClickResult> {

  const { clock = systemClock, signal } = options;

  signal?.throwIfAborted();

  return evaluateWithAbort(page, clickSelectorInPage, [selector], { clock });
}
