/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dropdowns.ts: The page's menus: closing every menu, the hooks that run before a close, each menu's opener, the menu a button shows, and the keys the shown menu
 * reads.
 */
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { positionPortal } from "./portal.ts";
import { registerAction } from "./actionRegistry.ts";
import { tabStops } from "./focus.ts";

/* Every menu operation goes through here: closing every menu, registering a hook that runs before a close, and recording and reading each menu's opener. A hook
 * runs on every close before any menu hides, as the inline tag editor's batch save does, and a repeat registration is a no-op. Those operations are one object,
 * dropdowns, because the status display takes them as one collaborator. The scroll and resize listeners a shown menu adds end at its close, through the
 * controller the shown menu holds, joined to the page's signal.
 *
 * A menu's opener is a function answering the control the focus goes back to, read when it is needed because a rebuild can replace that control while the menu is
 * open. A record stands until the menu's next open writes another, so a control in a menu that has closed still answers its opener: a close that finds the focus in
 * a shown menu hands it to that menu's opener, and a dialog a menu's item opens reads the opener through openerOf, so its close gives the focus to the menu's button
 * rather than to an item the menu has hidden.
 */

/**
 * Answers the control the focus goes back to as a menu closes, or none.
 */
export type MenuOpener = () => Nullable<HTMLElement>;

/**
 * How toggleDropdown shows a menu.
 */
export interface DropdownOptions {

  // The click that opened the menu, whose detail reads 0 for a key's press, so the menu's first control takes the focus once the menu is placed, while a mouse's
  // open moves none.
  readonly event?: Event;

  // The menu, when it is not the button's next sibling.
  readonly menu?: HTMLElement;

  // Called once the menu shows and before it is placed, so content written here is measured where the menu is held inside the window.
  readonly onOpen?: (menu: HTMLElement) => void;

  // The control the focus goes back to as the menu closes, the button when absent.
  readonly opener?: MenuOpener;
}

// The hooks that run before every close, each once, in the order they were registered.
const hooks = new Set<() => void>();

// Each menu's opener, as its last open recorded it.
const openers = new WeakMap<Element, MenuOpener>();

// The menu each button shows, held from its first open, because the open moves the menu to the body, out of the place beside its button.
const portalMenus = new WeakMap<Element, HTMLElement>();

// The menus already moved to the body.
const portaled = new WeakSet<HTMLElement>();

// The page's signal as startDropdowns is handed it, which ends each shown menu's window listeners with the page as well as at the menu's close, or null until then.
let pageSignal: Nullable<AbortSignal> = null;

// The menu toggleDropdown shows, with the controller its close aborts to end the window listeners it added, or null while it shows none.
let shown: Nullable<{ readonly listening: AbortController; readonly menu: HTMLElement }> = null;

// The input types that take no text, which leave a menu's keys to the menu.
const NON_TEXT_INPUTS = [ "button", "checkbox", "radio", "reset", "submit" ];

/**
 * Registers a hook that runs before every close, once however often it is registered.
 * @param hook - The hook.
 */
function addDropdownHook(hook: () => void): void {

  hooks.add(hook);
}

/**
 * Records the control the focus goes back to as a menu closes.
 * @param menu - The menu.
 * @param opener - Its opener.
 */
function setDropdownOpener(menu: Element, opener: MenuOpener): void {

  openers.set(menu, opener);
}

/**
 * Reads the control a menu's recorded opener answers at the call.
 * @param menu - The menu.
 * @returns The control, or null with no record or no control.
 */
function openerControl(menu: Element): Nullable<HTMLElement> {

  return openers.get(menu)?.() ?? null;
}

/**
 * Reads the control the recorded opener of the menu holding a control answers, or the control itself when no menu holding it has a record or the opener answers
 * none. A value that is no element passes as it is, because a dialog can open with no opener.
 * @param control - The control.
 * @returns The control the focus goes back to.
 */
function dropdownOpenerOf(control: Nullable<HTMLElement>): Nullable<HTMLElement> {

  if(!(control instanceof Element)) {

    return control;
  }

  const menu = control.closest(".dropdown-menu");

  return (menu ? openerControl(menu) : null) ?? control;
}

/**
 * Closes every shown menu once the hooks have run. A menu holding the focus as it closes hands it to its opener's control while that control stands on the page,
 * because the menu hides the control that held it.
 */
function closeAllDropdowns(): void {

  for(const hook of hooks) {

    hook();
  }

  const listening = shown?.listening;

  shown = null;

  const menus = Array.from(document.querySelectorAll(".dropdown-menu.show"));
  const holder = menus.find((menu) => menu.contains(document.activeElement));

  for(const menu of menus) {

    menu.classList.remove("show");
  }

  listening?.abort();

  const opener = holder ? openerControl(holder) : null;

  if(opener?.isConnected) {

    opener.focus({ preventScroll: true });
  }
}

/**
 * Closes the menus on a scroll, because a menu moved to the body stays where it was placed while its button moves, unless the scroll is a shown menu's own, so a
 * menu taller than the window scrolls inside itself and stays open.
 * @param event - The scroll.
 */
function closeOnScroll(event: Event): void {

  if((event.target instanceof Element) && event.target.closest(".dropdown-menu.show")) {

    return;
  }

  closeAllDropdowns();
}

/**
 * The page's menu operations as one object, which the status display takes as one collaborator.
 */
export const dropdowns = {

  addHook: addDropdownHook,
  close: closeAllDropdowns,
  openerOf: dropdownOpenerOf,
  setOpener: setDropdownOpener
};

/**
 * Reads whether toggleDropdown shows a menu, for a focus that would scroll the page, which closes a shown menu.
 * @returns Whether a menu shows.
 */
export function menuShown(): boolean {

  return shown !== null;
}

/**
 * Shows the menu a button opens, or closes it when it shows. Every other menu closes first. The menu moves to the body at its first open and stays there, placed
 * beside its button each time it shows, and it closes on a scroll of the page or a resize of the window, through listeners its close ends.
 * @param button - The button.
 * @param options - How the menu shows.
 * @throws An Error when the menus have not started, whose start hands them the page's signal.
 */
export function toggleDropdown(button: HTMLElement, options: DropdownOptions): void {

  if(!pageSignal) {

    throw new Error("The page's menus have not started.");
  }

  const menu = portalMenus.get(button) ?? options.menu ?? button.nextElementSibling;

  if(!(menu instanceof HTMLElement)) {

    return;
  }

  const isOpen = menu.classList.contains("show");

  closeAllDropdowns();

  if(isOpen) {

    return;
  }

  portalMenus.set(button, menu);

  if(!portaled.has(menu)) {

    document.body.appendChild(menu);
    menu.style.position = "absolute";
    menu.style.marginTop = "0";
    portaled.add(menu);
  }

  setDropdownOpener(menu, options.opener ?? ((): HTMLElement => button));

  const listening = new AbortController();

  shown = { listening, menu };
  menu.classList.add("show");
  options.onOpen?.(menu);
  positionPortal(menu, button);

  if(options.event && ("detail" in options.event) && (options.event.detail === 0)) {

    tabStops(menu)[0]?.focus({ preventScroll: true });
  }

  const signal = AbortSignal.any([ listening.signal, pageSignal ]);

  window.addEventListener("scroll", closeOnScroll, { capture: true, signal });
  window.addEventListener("resize", closeAllDropdowns, { signal });
}

/**
 * Reads the keys of the menu toggleDropdown shows, in the capture phase so they reach the menu before any control's own listener.
 *
 * Escape, unless an input method is composing or something already handled it, is marked handled, so a dialog's Escape leaves it alone, and closes the menus: the
 * close hands back a focus the menu held, and a focus on the page's body, where a Safari click leaves it, goes to the menu's opener too. Tab on the menu's last stop
 * or Shift+Tab on its first closes them the same way, because the menu sits at the end of the page and the browser's next stop would leave it open behind the focus.
 *
 * Down, Up, Home, End, Page Down, Page Up and Space are read while the focus is in the menu, on its opener's control or on the page's body, with no Alt, Control
 * or Meta held, unless an input method is composing or something already handled them, and each key it reads is marked handled, so the page never scrolls under a
 * menu its scroll would close. Down and Up move to the next and the previous stop and stay at either end, Home and End move to the first and the last, and from the
 * opener, the body or a control that is no stop, Down and Home enter at the first and Up and End at the last. The step is a plain focus, as Tab's is, so a menu
 * taller than the window scrolls inside itself. Page Down and Page Up scroll the menu down and up by its own height and move no focus, so a menu taller than the
 * window shows its next or its previous part and one that fits stays still. Space is read on the page's body alone, where the browser would scroll the page by it,
 * and does nothing there.
 *
 * A focused control keeps the keys it uses as its own: a text-like input, textarea or select keeps Down, Up, Home and End, so a number input in a menu keeps its
 * arrows, and a textarea or select keeps Page Down and Page Up, which a single-line input makes no use of and leaves to the menu. Every control keeps Space, so a
 * button, a checkbox or the menu's toggle still presses with it and an input still types it. Every other key, a Tab between the stops among them, is the
 * browser's or the control's.
 * @param event - The key.
 */
function onMenuKeydown(event: KeyboardEvent): void {

  const menu = shown?.menu;

  if(!menu) {

    return;
  }

  if(event.key === "Escape") {

    if(event.isComposing || event.defaultPrevented) {

      return;
    }

    event.preventDefault();

    const onBody = document.activeElement === document.body;

    closeAllDropdowns();

    const opener = onBody ? openerControl(menu) : null;

    if(opener?.isConnected) {

      opener.focus({ preventScroll: true });
    }

    return;
  }

  if([ " ", "ArrowDown", "ArrowUp", "End", "Home", "PageDown", "PageUp" ].includes(event.key)) {

    if(event.altKey || event.ctrlKey || event.metaKey || event.isComposing || event.defaultPrevented) {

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

        stops[last]?.focus();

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
  closeAllDropdowns();
}

/**
 * Starts the menus: the action a menu's button runs, and the shown menu's keys, read for the page's life.
 * @param signal - The page's signal, which owns the listener and each shown menu's window listeners.
 */
export function startDropdowns(signal: AbortSignal): void {

  pageSignal = signal;

  registerAction(ACTIONS.toggleDropdown, (target, event) => {

    toggleDropdown(target, { event });
  });

  document.addEventListener("keydown", onMenuKeydown, { capture: true, signal });
}
