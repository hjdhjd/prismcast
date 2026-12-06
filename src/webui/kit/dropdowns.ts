/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dropdowns.ts: The page's menus, each an auto popover its button invokes: what each feature runs before its menu shows or hides, the button a row menu stands
 * beside, the first focus and the focus back, closing every menu, the close of a menu once a person moves the page or a scroller holding its button past a small
 * distance, and the keys the open menu reads.
 */

import { focusOnNothing, isShortcutKey, pressedByKey, tabStops } from "./focus.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "./dom.ts";
import { noteMenuOpened } from "./toast.ts";

/* Every menu is an auto popover with an id, which its button invokes through popovertarget, so the browser shows it, closes it on a press outside it and as
 * another opens, and the stylesheet places it beside its button through CSS anchor positioning. The kit holds what the browser leaves to the page.
 *
 * Each feature registers by its menu's id what runs before the menu shows and before it hides. One capture listener hears every menu's beforetoggle, which does
 * not bubble, so a hook runs before its menu hides on every close, the page's and the browser's alike, which the inline tag menu's save rests on. Escape is the
 * one close that cancels: the kit reads it itself and runs the feature's cancel ahead of the hide, so the inline tag menu drops its edit before its save reads it.
 *
 * A menu every row shares, the inline tag menu, the source panel and the More menu, names no button as served. A row's button names it from the press that opens
 * it: the button's own action draws the menu for its row and writes popovertarget with the show action and the anchor's name on that button alone, so the
 * browser's activation, which reads popovertarget after the press's handlers, shows the menu there and that button alone reads as expanded, every other one
 * stating collapsed through aria-expanded until the menu opens on it. The menu takes that button's label as its name, as a menu one button opens is named by
 * that button. The menu is placed against the named anchor rather than the implicit one, because a patch can rebuild the row under an open menu: the channel
 * table then has the menus move the name and the attributes to the row's control as the patch left it, and the menu follows it, its feature's follow hook drawing
 * from that control what the menu reads from its row, while a menu whose control is gone or hidden closes.
 *
 * A menu's opener is the control the focus goes back to as it closes: a row menu's is a function that finds the row's control anew, recorded at each open, and
 * any other menu's is the button that invokes it. A record stands until the menu's next open writes another, so a control in a menu that has closed still answers
 * its opener: a dialog a menu's item opens reads it through openerOf, so its close gives the focus to the menu's button rather than to an item the menu hid.
 *
 * The first focus is placed once a menu shows, at its toggle to open, because a focus placed in the press's handler or at beforetoggle lands nowhere while the
 * menu is not yet displayed: the menu's first control for an open a key made, or the focus the menu's feature places for itself on every open.
 *
 * A menu follows its button through a small scroll and closes once a person moves the page, or a scroller holding its button, more than
 * MENU_SCROLL_CLOSE_DISTANCE on either axis from where it stood as the menu opened. Each open records the menu and every element from its button's control up to
 * the root, which stands for the page, each with its offsets and its content's size, and reads no style, since an element that cannot scroll fires no scroll. A
 * scroll of anything the record does not hold is ignored, so a scroll inside the menu and the Logs viewer's own scrolling leave it open. A scroll the browser
 * makes as content changes size, the clamp at a shrunken page's end and scroll anchoring, is no person's: a scroller whose content's size differs from its record
 * is recorded anew where it stands and the menu stays, so a menu whose own controls hide rows keeps its place wherever the page is scrolled. A scroll the page
 * makes itself, the channel table's carry of a focus through a patch, is recorded anew through noteScroll. The close is a plain hide, so it runs the feature's
 * beforeHide and never its cancel, and the inline tag menu saves as it does on a press outside. The record is dropped at its own menu's close and at no other's,
 * because the browser fires an opening menu's beforetoggle before it hides the menu already open, and the scroll listener drops a record whose menu left the page
 * or never showed.
 *
 * The operations a feature calls are one object, dropdowns, because the status display takes them as one collaborator.
 */

/**
 * The pixels a scroller holding a menu's button may move on either axis before the menu closes.
 */
export const MENU_SCROLL_CLOSE_DISTANCE = 8;

/**
 * Answers the control the focus goes back to as a menu closes, or none.
 */
export type MenuOpener = () => Nullable<HTMLElement>;

/**
 * What a feature runs for its menu, each optional.
 */
export interface MenuHooks {

  // Runs before the menu hides, on every close.
  readonly beforeHide?: () => void;

  // Runs before the menu shows, so what it draws shows with the menu.
  readonly beforeShow?: (menu: HTMLElement) => void;

  // Runs as Escape closes the menu, ahead of beforeHide, so a menu whose close keeps what it holds drops it instead.
  readonly cancel?: () => void;

  // Places the focus once the menu shows, on every open, in place of the first control a key's open gives it.
  readonly focus?: (menu: HTMLElement) => void;

  // Runs each time an open row menu follows its row's control through a patch, with the control as the patch left it, so what the menu draws from its row's
  // control follows the rebuilt row.
  readonly follow?: (menu: HTMLElement, control: HTMLElement) => void;
}

/**
 * How a row's button opens the menu every row shares.
 */
export interface RowMenuPress {

  // Draws the menu for the button's row and records what it shows, once the menu has hidden from any other row.
  readonly draw: () => void;

  // Whether the menu is open for the button's row, as the feature's record of it tells.
  readonly here: boolean;

  // The menu.
  readonly menu: HTMLElement;

  // Finds the row's control anew, null while the row or its control is not rendered.
  readonly opener: MenuOpener;
}

// Where a scroller stands, in CSS pixels as the browser reads them.
interface ScrollerStand {

  // Its content's height.
  readonly height: number;

  // Its offset from its content's left edge.
  readonly left: number;

  // Its offset from its content's top edge.
  readonly top: number;

  // Its content's width.
  readonly width: number;
}

// An open menu and the scrollers that can move its button.
interface ScrollRecord {

  // The menu.
  readonly menu: HTMLElement;

  // Every element from the menu's button's control up to the root, which stands for the page, each by where it stands.
  readonly scrollers: Map<Element, ScrollerStand>;
}

// What each feature runs for its menu, by the menu's id.
const menuHooks = new Map<string, MenuHooks>();

// Each row menu's opener as its last open recorded it, by the menu's id.
const rowOpeners = new Map<string, MenuOpener>();

// The menus a key's press opened that have not yet shown, each taking its first control's focus once it does.
const keyOpens = new WeakSet<Element>();

// What the latest press landed on when a key made it, read as a menu opens, or null after a pointer's press.
let keyPress: Nullable<Element> = null;

// The record the latest open wrote, null once its menu has closed.
let scrollRecord: Nullable<ScrollRecord> = null;

// The input types that take no text, which leave a menu's keys to the menu.
const NON_TEXT_INPUTS = [ "button", "checkbox", "radio", "reset", "submit" ];

// The open menu, read from the page at each call, so a menu that left the page with no event holds nothing.
function openMenu(): Nullable<HTMLElement> {

  return document.querySelector<HTMLElement>(".dropdown-menu:popover-open");
}

// The button that invokes a menu, the menu's own closing items aside.
function invokerOf(menu: HTMLElement): Nullable<HTMLElement> {

  return Array.from(document.querySelectorAll<HTMLElement>("[popovertarget=\"" + menu.id + "\"]")).find((control) => !menu.contains(control)) ?? null;
}

// The control a menu's opener answers at the call: a row menu's recorded opener, or the button that invokes any other.
function openerControl(menu: HTMLElement): Nullable<HTMLElement> {

  const opener = rowOpeners.get(menu.id);

  return opener ? opener() : invokerOf(menu);
}

// Where a scroller stands at the call.
function standOf(scroller: Element): ScrollerStand {

  return { height: scroller.scrollHeight, left: scroller.scrollLeft, top: scroller.scrollTop, width: scroller.scrollWidth };
}

// Record an opening menu and every element from its button's control up to the root, each where it stands at the open, in place of any record that stands.
function recordScrollers(menu: HTMLElement): void {

  const scrollers = new Map<Element, ScrollerStand>();

  for(let element: Nullable<Element> = openerControl(menu); element; element = element.parentElement) {

    scrollers.set(element, standOf(element));
  }

  scrollRecord = { menu, scrollers };
}

/* Write popovertarget with the show action and the anchor's name on a row menu's control alone, taking each off the control that held them, place the menu
 * against that name, and name the menu by the control's label. A row's control renders collapsed through aria-expanded, which the control named here gives up,
 * because the browser reports an invoker's state from popovertarget, and which a control the menu leaves takes back, so no control carries aria-expanded beside
 * popovertarget and each reads collapsed or expanded as its menu stands.
 */
function nameOpener(menu: HTMLElement, control: HTMLElement): void {

  const anchor = "--" + menu.id;

  for(const holder of document.querySelectorAll<HTMLElement>("[popovertarget=\"" + menu.id + "\"][popovertargetaction=\"show\"]")) {

    if(holder !== control) {

      holder.removeAttribute("popovertarget");
      holder.removeAttribute("popovertargetaction");
      holder.setAttribute("aria-expanded", "false");
      holder.style.removeProperty("anchor-name");
    }
  }

  control.setAttribute("popovertarget", menu.id);
  control.setAttribute("popovertargetaction", "show");
  control.removeAttribute("aria-expanded");
  control.style.setProperty("anchor-name", anchor);
  menu.style.setProperty("position-anchor", anchor);
  menu.setAttribute("aria-label", attributeOf(control, "aria-label"));
}

/**
 * Registers what a feature runs for its menu, once for each menu.
 * @param id - The menu's id.
 * @param hooks - What runs.
 * @throws An Error naming the menu when it already has a registration.
 */
function registerMenu(id: string, hooks: MenuHooks): void {

  if(menuHooks.has(id)) {

    throw new Error("Menu \"" + id + "\" is already registered.");
  }

  menuHooks.set(id, hooks);
}

/**
 * Reads the control the opener of the menu holding a control answers, or the control itself when no menu holds it or its opener answers none. A value that is no
 * element passes as it is, because a dialog can open with no opener.
 * @param control - The control.
 * @returns The control the focus goes back to.
 */
function dropdownOpenerOf(control: Nullable<HTMLElement>): Nullable<HTMLElement> {

  if(!(control instanceof Element)) {

    return control;
  }

  const menu = control.closest(".dropdown-menu");

  return ((menu instanceof HTMLElement) ? openerControl(menu) : null) ?? control;
}

/**
 * Hides every open menu, each one's hook running before it hides, for a close the page makes itself.
 */
function closeAllDropdowns(): void {

  for(const menu of document.querySelectorAll<HTMLElement>(".dropdown-menu:popover-open")) {

    menu.hidePopover();
  }
}

/**
 * Moves each open row menu to its row's control as the control stands after a patch, its feature's follow hook running with that control, or closes the menu when
 * the patch left no rendered control. The channel table calls this at the end of each patch it applies, once its filter has run over the rows it placed.
 */
function followOpeners(): void {

  for(const [ id, opener ] of rowOpeners) {

    const menu = document.getElementById(id);

    if(!menu?.matches(":popover-open")) {

      continue;
    }

    const control = opener();

    if(control) {

      nameOpener(menu, control);
      menuHooks.get(id)?.follow?.(menu, control);

      continue;
    }

    menu.hidePopover();
  }
}

/**
 * Runs a press on a row's button for the menu every row shares. On the button the menu is open for, the press is canceled, so the browser's activation does
 * nothing, and the menu hides. On any other button, a menu open for another row hides first, so its hook runs, then the menu is drawn for this row, its opener
 * recorded, and this button named, so the browser's activation shows the menu beside it.
 * @param button - The row's button.
 * @param event - The press.
 * @param press - The menu, and how the row's feature draws it and finds its control.
 */
function pressRowMenu(button: HTMLElement, event: Event, { draw, here, menu, opener }: RowMenuPress): void {

  const open = menu.matches(":popover-open");

  if(open && here) {

    event.preventDefault();
    menu.hidePopover();

    return;
  }

  if(open) {

    menu.hidePopover();
  }

  draw();
  rowOpeners.set(menu.id, opener);
  nameOpener(menu, button);
}

/**
 * Records anew where each scroller holding the open menu's button stands, for a scroll the page makes itself while a menu is open, so the menu follows its button
 * through that scroll rather than closing as it does past a person's scroll of the distance. The page's scroll lands at once, since the stylesheet sets no smooth
 * scrolling, so a call right after it reads where it landed, ahead of the scroll event the browser fires at its next frame.
 */
function notePageScroll(): void {

  const scrollers = scrollRecord?.scrollers;

  if(!scrollers) {

    return;
  }

  for(const scroller of scrollers.keys()) {

    scrollers.set(scroller, standOf(scroller));
  }
}

/**
 * The page's menu operations as one object, which the status display takes as one collaborator.
 */
export const dropdowns = {

  close: closeAllDropdowns,
  follow: followOpeners,
  noteScroll: notePageScroll,
  openerOf: dropdownOpenerOf,
  press: pressRowMenu,
  register: registerMenu
};

/* Hear a menu's beforetoggle. Before it shows, its feature's drawing runs, an open a key made is noted for the first focus, the toasts note the open, since the
 * menu enters the top layer above their host, and the scrollers holding its button are recorded where they stand. Before it hides, its feature's hook runs, its
 * record goes when the record is its own, then a focus the menu holds goes to its opener's control while that control stands on the page, ahead of the hide, so the
 * browser's own return of the focus, which a rebuilt row leaves with nowhere to go, finds none to move.
 */
function onBeforeToggle(event: Event): void {

  const menu = event.target;

  if(!(event instanceof ToggleEvent) || !(menu instanceof HTMLElement) || !menu.classList.contains("dropdown-menu")) {

    return;
  }

  const hooks = menuHooks.get(menu.id);

  keyOpens.delete(menu);

  if(event.newState === "open") {

    if(keyPress?.closest("[popovertarget=\"" + menu.id + "\"]")) {

      keyOpens.add(menu);
    }

    keyPress = null;
    noteMenuOpened();
    hooks?.beforeShow?.(menu);
    recordScrollers(menu);

    return;
  }

  hooks?.beforeHide?.();

  // An open of one menu while another stands open, as a key's open is, writes its record before the browser hides the other, so the other's close leaves the
  // record it did not write.
  if(scrollRecord?.menu === menu) {

    scrollRecord = null;
  }

  if(menu.contains(document.activeElement)) {

    openerControl(menu)?.focus({ preventScroll: true });
  }
}

// Place a menu's first focus once it shows: its feature's own, or the first control for an open a key made, while a pointer's open moves none.
function onToggle(event: Event): void {

  const menu = event.target;

  if(!(event instanceof ToggleEvent) || (event.newState !== "open") || !(menu instanceof HTMLElement) || !menu.matches(".dropdown-menu:popover-open")) {

    return;
  }

  const byKey = keyOpens.has(menu);
  const focus = menuHooks.get(menu.id)?.focus;

  keyOpens.delete(menu);

  if(focus) {

    focus(menu);

    return;
  }

  if(byKey) {

    tabStops(menu)[0]?.focus({ preventScroll: true });
  }
}

/* Close the recorded menu once a scroller holding its button stands more than MENU_SCROLL_CLOSE_DISTANCE on either axis from where the record has it. The record's
 * own menu is read rather than the page queried, so a scroll costs a few reads while a menu is open, the Logs viewer's at each batch of lines among them, and a
 * record whose menu left the page with no event, or whose open another listener canceled, is dropped. A scroll of the document is its scrolling element's, and a
 * scroll of an element the record does not hold, the menu itself or the Logs viewer among them, is ignored. A scroller whose content's size differs from its record
 * moved because the browser moved it, by the clamp at a shrunken end or by scroll anchoring, so it is recorded anew where it stands and the menu stays open.
 */
function onScroll(event: Event): void {

  if(!scrollRecord) {

    return;
  }

  const { menu, scrollers } = scrollRecord;

  if(!menu.isConnected || !menu.matches(":popover-open")) {

    scrollRecord = null;

    return;
  }

  const scroller = (event.target === document) ? document.scrollingElement : event.target;

  if(!(scroller instanceof Element)) {

    return;
  }

  const stood = scrollers.get(scroller);

  if(!stood) {

    return;
  }

  const stands = standOf(scroller);

  if((stands.height !== stood.height) || (stands.width !== stood.width)) {

    scrollers.set(scroller, stands);

    return;
  }

  if((Math.abs(stands.left - stood.left) > MENU_SCROLL_CLOSE_DISTANCE) || (Math.abs(stands.top - stood.top) > MENU_SCROLL_CLOSE_DISTANCE)) {

    menu.hidePopover();
  }
}

/**
 * Reads the keys of the open menu, in the capture phase so they reach the menu before any control's own listener.
 *
 * Escape, unless an input method is composing or something already handled it, is marked handled, so a dialog's Escape and the browser's own close leave it alone,
 * runs the menu's cancel and hides the menu: the hide hands back a focus the menu held, and a focus on nothing, as focusOnNothing reads it, goes to the menu's
 * opener too. Tab on the menu's last stop or Shift+Tab on its first hides it the same way, its cancel aside, so the focus goes back to the opener rather
 * than on past a menu left open behind it.
 *
 * Down, Up, Home, End, Page Down, Page Up and Space are read while the focus is in the menu, on its opener's control or on the page's body, with no Alt, Control
 * or Meta held, unless an input method is composing or something already handled them, and each key it reads is marked handled, so the page never scrolls under an
 * open menu. Down and Up move to the next and the previous stop and stay at either end, Home and End move to the first and the last, and from the opener, the body
 * or a control that is no stop, Down and Home enter at the first and Up and End at the last. The step is a plain focus, as Tab's is, so a menu taller than its
 * room scrolls inside itself. Page Down and Page Up scroll the menu down and up by its own height and move no focus, so a menu taller than its room shows its next
 * or its previous part and one that fits stays still. Space is read on the page's body alone, where the browser would scroll the page by it, and does nothing
 * there.
 *
 * A focused control keeps the keys it uses as its own: a text-like input, textarea or select keeps Down, Up, Home and End, so a number input in a menu keeps its
 * arrows, and a textarea or select keeps Page Down and Page Up, which a single-line input makes no use of and leaves to the menu. Every control keeps Space, so a
 * button, a checkbox or the menu's toggle still presses with it and an input still types it. Every other key, a Tab between the stops among them, is the
 * browser's or the control's.
 * @param event - The key.
 */
function onMenuKeydown(event: KeyboardEvent): void {

  const menu = openMenu();

  if(!menu) {

    return;
  }

  if(event.key === "Escape") {

    if(event.isComposing || event.defaultPrevented) {

      return;
    }

    event.preventDefault();

    const onNothing = focusOnNothing();

    menuHooks.get(menu.id)?.cancel?.();
    menu.hidePopover();

    const opener = onNothing ? openerControl(menu) : null;

    if(opener?.isConnected) {

      opener.focus({ preventScroll: true });
    }

    return;
  }

  if([ " ", "ArrowDown", "ArrowUp", "End", "Home", "PageDown", "PageUp" ].includes(event.key)) {

    if(isShortcutKey(event) || event.isComposing || event.defaultPrevented) {

      return;
    }

    const focused = document.activeElement;

    if(!focused || (!menu.contains(focused) && (focused !== openerControl(menu)) && (focused !== document.body))) {

      return;
    }

    const page = (event.key === "PageDown") ? 1 : ((event.key === "PageUp") ? -1 : 0);
    const textLike = (focused instanceof HTMLInputElement) && !NON_TEXT_INPUTS.includes(focused.type);
    const ownKeys = (event.key === " ") ? (focused !== document.body) : ([ "SELECT", "TEXTAREA" ].includes(focused.tagName) || (textLike && (page === 0)));

    if(ownKeys) {

      return;
    }

    event.preventDefault();

    if(event.key === " ") {

      return;
    }

    if(page !== 0) {

      menu.scrollTop += page * menu.clientHeight;

      return;
    }

    const stops = tabStops(menu);
    const at = stops.findIndex((stop) => stop === focused);
    const last = stops.length - 1;

    switch(event.key) {

      case "ArrowDown": {

        stops[(at < 0) ? 0 : Math.min(at + 1, last)]?.focus();

        break;
      }

      case "ArrowUp": {

        stops[(at < 0) ? last : Math.max(at - 1, 0)]?.focus();

        break;
      }

      case "End": {

        stops.at(-1)?.focus();

        break;
      }

      default: {

        stops[0]?.focus();

        break;
      }
    }

    return;
  }

  if((event.key !== "Tab") || !menu.contains(document.activeElement)) {

    return;
  }

  const stops = tabStops(menu);

  if(document.activeElement !== (event.shiftKey ? stops[0] : stops.at(-1))) {

    return;
  }

  event.preventDefault();
  menu.hidePopover();
}

/**
 * Starts the menus for the page's life: each menu's beforetoggle and toggle, which do not bubble and so are heard in the capture phase, the press that tells a
 * key's open from a pointer's, the open menu's keys, and every scroll, which does not bubble from an element either, so the open menu closes once a person
 * moves the page or a scroller holding its button past MENU_SCROLL_CLOSE_DISTANCE, while a scroll inside the menu, of an unrelated scroller or of the browser's
 * own making leaves it open.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startDropdowns(signal: AbortSignal): void {

  document.addEventListener("beforetoggle", onBeforeToggle, { capture: true, signal });
  document.addEventListener("toggle", onToggle, { capture: true, signal });

  // A key's press on a button is the click the kit reads as a key's, which a pointer's never is.
  document.addEventListener("click", (event) => {

    keyPress = ((event.target instanceof Element) && pressedByKey(event)) ? event.target : null;
  }, { capture: true, signal });

  document.addEventListener("keydown", onMenuKeydown, { capture: true, signal });
  document.addEventListener("scroll", onScroll, { capture: true, passive: true, signal });
}
