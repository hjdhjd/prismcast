/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * modal.ts: The page's modal dialogs, one stack of open modals, the served one holding the scroll lock, the first focus and the keys.
 */
import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { TAB_ACTIVATED } from "./tabActivated.ts";
import { dropdowns } from "./dropdowns.ts";
import { tabStops } from "./focus.ts";

/* The stack holds each open modal with the control its close gives the focus back to. The caller passes that control because the focused element cannot name it,
 * a Safari button click focusing nothing, and a control inside a menu is stored as its menu's opener, because the menu has hidden the control by the time the modal
 * closes. A modal is rendered when its display is not none and no inactive tab panel or channels subtab panel holds it, read from the structure because a fixed
 * element has no offsetParent. The top rendered modal is the served one, and it alone takes the scroll lock, the first focus and the keys, so a modal open in a
 * hidden tab, as a first visit's wizard on the Overview is, holds nothing until refresh finds it shown. A browser Back that hides a modal's tab lets go of it the
 * same way. The dialogs are one object, every method called as its method, as the channel table's are.
 */

/**
 * An open modal and the control its close gives the focus back to.
 */
interface OpenModal {

  readonly modal: HTMLElement;
  readonly opener: Nullable<HTMLElement>;
}

/**
 * The page's modal dialogs.
 */
export interface ModalDialog {

  // The control outside its content that the served modal's first focus went to, because the content held no control when the modal was served, and null
  // otherwise.
  _fallback: Nullable<HTMLElement>;

  // Each open modal, lowest first.
  readonly _open: OpenModal[];

  // The modal holding the scroll lock and the keys, and null with none.
  _served: Nullable<HTMLElement>;

  _focusFirst(modal: HTMLElement): void;
  _onKeydown(event: KeyboardEvent): void;
  _rendered(modal: HTMLElement): boolean;
  _tabStops(modal: HTMLElement): HTMLElement[];
  close(modal: HTMLElement): void;
  focusContent(modal: Nullable<HTMLElement>): void;
  isServing(): boolean;
  open(modal: HTMLElement, opener?: Nullable<HTMLElement>): void;
  refresh(): void;
}

/**
 * The page's modal dialogs.
 */
export const modalDialog: ModalDialog = {

  _fallback: null,

  // Give a newly served modal the focus, unless it already holds it: the first control in its content, or with none there its first control, which is kept as
  // the modal's fallback so that content drawing after the modal opened can take the focus from it.
  _focusFirst(modal: HTMLElement): void {

    if(modal.contains(document.activeElement)) {

      return;
    }

    const stops = this._tabStops(modal);
    const first = stops.find((stop) => stop.closest(".wizard-content"));

    if(first) {

      first.focus();

      return;
    }

    this._fallback = stops[0] ?? null;
    this._fallback?.focus();
  },

  // Tab and Shift+Tab wrap at the served modal's ends and bring back a focus that left it, leaving every step between the ends to the browser. Escape is the X: it
  // clicks the modal's close button unless an input method is composing or a control already handled the key, and a modal with no X keeps Escape to itself. A
  // Tab also forgets the modal's fallback, because a person steering the focus by key keeps it wherever they bring it, the fallback control included.
  _onKeydown(event: KeyboardEvent): void {

    const modal = this._served;

    if(!modal) {

      return;
    }

    if(event.key === "Tab") {

      this._fallback = null;

      const stops = this._tabStops(modal);
      const [ from, to ] = event.shiftKey ? [ stops[0], stops.at(-1) ] : [ stops.at(-1), stops[0] ];

      if(modal.contains(document.activeElement) && (document.activeElement !== from)) {

        return;
      }

      event.preventDefault();
      to?.focus();

      return;
    }

    if((event.key !== "Escape") || event.isComposing || event.defaultPrevented) {

      return;
    }

    const closeButton = modal.querySelector(".wizard-close");

    if(closeButton instanceof HTMLElement) {

      event.preventDefault();
      closeButton.click();
    }
  },

  _open: [],

  // A modal is rendered while it shows and no inactive tab panel or channels subtab panel holds it. A group the page has recorded no selection for, as after a
  // tab selection that threw, has every panel inactive.
  _rendered(modal: HTMLElement): boolean {

    const tab = document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute);
    const subtab = document.documentElement.getAttribute(CHANNELS_SUBTAB_GROUP.attribute);
    const inactive = [ ".tab-panel" + ((tab === null) ? "" : ":not(#panel-" + tab + ")"),
      ".channels-subtab-panel" + ((subtab === null) ? "" : ":not(#channels-subtab-" + subtab + ")") ];

    return (modal.style.display !== "none") && !modal.closest(inactive.join(", "));
  },

  _served: null,

  // The controls Tab reaches inside a modal, through the one reading the menus share.
  _tabStops(modal: HTMLElement): HTMLElement[] {

    return tabStops(modal);
  },

  // Hide a modal and take it off the stack. The focus goes back to its opener only when the modal was the served one, because a modal closing beneath or behind
  // the served one has no focus to give back. The opener takes it before refresh reads the next served modal, so a modal beneath holding the opener keeps its
  // scroll rather than first focusing its first control. An opener a rebuild took off the page gets no focus, and the next served modal takes the one refresh
  // gives it.
  close(modal: HTMLElement): void {

    const index = this._open.findIndex((entry) => entry.modal === modal);

    if(index === -1) {

      return;
    }

    const [entry] = this._open.splice(index, 1);
    const served = this._served === modal;

    modal.style.display = "none";

    if(served && entry?.opener?.isConnected) {

      entry.opener.focus();
    }

    this.refresh();
  },

  /* Place a focus the served modal lost as it drew new content: a pressed marker turned current and disabled, a picked card gone with its grid, a Back or Next
   * its step hides, or a Tag Manager control its change took away. A modal whose focus sits on none of its tab stops, a focus inside it on a control Tab cannot
   * reach counting as on none, gives it to its content's first tab stop, else to its first shown primary button, as a step with no control of its own offers,
   * else moves nothing. A focus still on the modal's fallback counts as lost too, so content that draws after the modal opened takes the focus from the control
   * the open gave it, while a focus a person moved to any other stop meanwhile stays. Only content takes a focus from the fallback, which stands ahead of a shown
   * primary button here as it does at the open. The fallback is forgotten once the focus is placed or found off it. A modal that is not served, as Browse beneath a
   * login box is, leaves the focus alone. The focus scrolls its control into view, because the scroll lock holds the page and the modal's content scrolls on its
   * own.
   */
  focusContent(modal: Nullable<HTMLElement>): void {

    if(!this._served || (modal !== this._served)) {

      return;
    }

    const stops = this._tabStops(modal);
    const onFallback = (this._fallback !== null) && (document.activeElement === this._fallback);

    if(!onFallback) {

      this._fallback = null;

      if(stops.some((stop) => stop === document.activeElement)) {

        return;
      }
    }

    const inContent = stops.find((stop) => stop.closest(".wizard-content"));
    const target = inContent ?? (onFallback ? null : stops.find((stop) => stop.classList.contains("btn-primary")));

    if(!target) {

      return;
    }

    this._fallback = null;
    target.focus();
  },

  // Whether a modal is served, for a feature outside the stack that leaves the focus to a served modal.
  isServing(): boolean {

    return this._served !== null;
  },

  // Show a modal and put it on the stack with the control its close gives the focus back to: the opener given, or for a control inside a menu, the control that
  // menu's opener answers. A repeat open keeps the opener it has.
  open(modal: HTMLElement, opener: Nullable<HTMLElement> = null): void {

    if(this._open.some((entry) => entry.modal === modal)) {

      return;
    }

    modal.style.display = "flex";
    this._open.push({ modal, opener: dropdowns.openerOf(opener) });
    this.refresh();
  },

  // Read which modal is served, on every change to the stack, on tabactivated and after a subtab switch, and move the scroll lock and the first focus with the
  // answer. The fallback belongs to the modal that was served, so a change of the served modal, its close among them, forgets it before the first focus moves.
  refresh(): void {

    const served = this._open.findLast((entry) => this._rendered(entry.modal))?.modal ?? null;

    if(served === this._served) {

      return;
    }

    this._served = served;
    this._fallback = null;
    document.body.style.overflow = served ? "hidden" : "";

    if(served) {

      this._focusFirst(served);
    }
  }
};

/**
 * Starts the modal dialogs: the served modal's keys, and a fresh reading of the served modal whenever a tab is activated.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startModalDialog(signal: AbortSignal): void {

  document.addEventListener("keydown", (event) => {

    modalDialog._onKeydown(event);
  }, { signal });

  document.addEventListener(TAB_ACTIVATED, () => {

    modalDialog.refresh();
  }, { signal });
}
