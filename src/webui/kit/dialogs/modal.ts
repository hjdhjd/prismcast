/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * modal.ts: The page's modal dialogs, one stack of the dialogs its callers opened, each shown modal while its panel shows, the served one holding the first focus,
 * the keys and the toast host.
 */

import { CHANNELS_SUBTAB_GROUP, MAIN_TAB_GROUP, panelIdOf } from "../../../routes/root/tabGroups.shared.ts";
import { DIALOG_CONTENT_CLASS, DIALOG_ENTRANCE_CLASS, DIALOG_ESCAPE_ATTRIBUTE } from "../../../routes/kit/components.shared.ts";
import { findCounterpart, tabStops } from "../focus.ts";
import { placeToastHost, releaseToastHost } from "../toast.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import { TAB_ACTIVATED } from "../tabs/tabActivated.ts";
import type { TabBarGroup } from "../../../routes/root/tabGroups.shared.ts";
import { dropdowns } from "../dropdowns.ts";
import { selectedTab } from "../tabs/selectedTab.ts";

/* The stack holds each dialog a caller opened with the control its close gives the focus back to and the place that control stood in, for a question a dialog
 * asks, that dialog, and what runs as the entry leaves the stack, by its close or with its section, so a question settles however it goes. The caller passes
 * the opener because the focused element cannot name it, a Safari button press focusing nothing, and a control inside a menu is stored as its menu's opener,
 * because the menu has hidden the control by the time the dialog closes. The place is the opener's nearest ancestor carrying an id, read as the dialog opens,
 * where the close looks first for the opener's counterpart once a rebuild has taken the opener off the page.
 *
 * A dialog is shown with showModal() only while it stands on the page and no inactive tab panel or channels subtab panel holds it, read from the structure, because
 * a modal dialog the page does not render leaves the whole page inert. A dialog whose panel hides is closed and keeps its entry, so it shows again as its panel
 * returns: a first visit's wizard opened on the Overview waits for the Channels tab, and a browser Back that hides a dialog's tab lets go of it the same way. The
 * browser's top layer keeps the stack's order, because a dialog shown again closes and shows again every shown dialog above it, and a question shows only while the
 * dialog that asked it does. The served dialog is the top one shown, and it alone takes the first focus, the keys and the toast host. Whether a dialog shows is its
 * own open state, which the stack reads and never keeps a copy of.
 *
 * No close request reaches a dialog the stack holds: each carries closedby="none", which Chrome honors, and the stack prevents its cancel, which Safari honors, so a
 * dialog closes only through its caller. The dialogs are one object, as the channel table is, whose state no caller reads but through its methods.
 */

/**
 * How a dialog opens.
 */
export interface DialogOpenOptions {

  // What runs as the dialog's entry leaves the stack, by a close or with its section, so a question it asks settles however it goes. None when absent.
  readonly onLeave?: () => void;

  // The control the dialog's close gives the focus back to, or for a control inside a menu, the control that menu's opener answers. None when absent.
  readonly opener?: Nullable<HTMLElement>;

  // The dialog that asks this one, which it shows only with and closes with. None for a dialog of the page's own.
  readonly owner?: HTMLDialogElement;
}

/**
 * A dialog a caller opened: the dialog, what runs as it leaves the stack, the control its close gives the focus back to, the dialog that asked it, and the place
 * the control stood in as the dialog opened.
 */
interface StackEntry {

  readonly dialog: HTMLDialogElement;
  readonly onLeave: Nullable<() => void>;
  readonly opener: Nullable<HTMLElement>;
  readonly owner: Nullable<HTMLDialogElement>;
  readonly place: Nullable<Element>;
}

// Each dialog a caller opened and has not closed, lowest first.
const stack: StackEntry[] = [];

// The control outside its content that the served dialog's first focus went to, because its content held no control at its show, and null otherwise.
let fallback: Nullable<HTMLElement> = null;

// The served dialog: the top dialog of the stack that shows, or null with none.
function servedDialog(): Nullable<HTMLDialogElement> {

  return stack.findLast((entry) => entry.dialog.open)?.dialog ?? null;
}

// The selector of a group's panels that do not show: every panel of the group but the selected tab's. A group the page has recorded no selection for, as after a tab
// selection that threw, has every panel inactive.
function inactivePanels(group: TabBarGroup): string {

  const tab = selectedTab(group);

  return "." + group.panelClass + ((tab === null) ? "" : ":not(#" + panelIdOf(group, tab) + ")");
}

// A dialog is rendered while it stands on the page and no inactive tab panel or channels subtab panel holds it.
function rendered(dialog: HTMLDialogElement): boolean {

  return dialog.isConnected && !dialog.closest([ MAIN_TAB_GROUP, CHANNELS_SUBTAB_GROUP ].map(inactivePanels).join(", "));
}

// An entry's dialog shows while it is rendered and, for a question, while the dialog that asked it shows as well.
function wanted(entry: StackEntry): boolean {

  if(!rendered(entry.dialog)) {

    return false;
  }

  if(entry.owner === null) {

    return true;
  }

  const owner = stack.find((each) => each.dialog === entry.owner);

  return (owner !== undefined) && wanted(owner);
}

// Close a dialog the stack showed. The toast host leaves it first, because a host the dialog holds would close with it.
function hide(dialog: HTMLDialogElement): void {

  releaseToastHost(dialog);

  if(dialog.open) {

    dialog.close();
  }
}

// Take a dialog's entry off the stack with every entry it owns, closing each dialog, and give no focus, for a dialog that left the page with its section.
function drop(dialog: HTMLDialogElement): void {

  for(const owned of stack.filter((entry) => entry.owner === dialog)) {

    drop(owned.dialog);
  }

  const entry = stack.find((each) => each.dialog === dialog);

  if(entry) {

    stack.splice(stack.indexOf(entry), 1);
  }

  hide(dialog);
  entry?.onLeave?.();
}

// Whether a control stands in a dialog's content, where the dialog's first focus goes before any control of its head or its foot.
function inContent(stop: Element): boolean {

  return stop.closest("." + DIALOG_CONTENT_CLASS) !== null;
}

// Give a shown dialog its first focus by the stack's choice, whatever the browser's show focused: the first control in its content, or with none there its first
// control, which is kept as the dialog's fallback so that content drawing after the show can take the focus from it.
function focusFirst(dialog: HTMLDialogElement): void {

  const stops = tabStops(dialog);
  const first = stops.find(inContent);

  if(first) {

    first.focus();

    return;
  }

  fallback = stops[0] ?? null;
  fallback?.focus();
}

/* Bring the dialogs that show up to the stack and the panels the page shows, then move the toast host and the focus with the served dialog. A dialog whose section
 * left the page goes with its entry. A dialog whose panel hid closes, and from the lowest dialog to show that does not, every shown dialog above it closes and every
 * dialog from it up shows again in the stack's order, so the served dialog stands on top of the layer, the menus closing first, since Safari closes them with no
 * event a menu's hook hears. The served dialog that was served before and showed again only to keep that order gets back the focus it held, read before its
 * close. Any other dialog shown here takes its first focus, and a dialog served again with no show of its own, as the one beneath a closed dialog is, keeps a
 * focus it holds. The fallback belongs to the dialog that was served, so a change of the served dialog forgets it before the first focus moves.
 *
 * Each show here is marked at the one showModal() call: a dialog that was not showing takes the entrance class, which the stylesheet fades in, and one that was
 * showing as the pass began, closed and shown again only to keep the order, loses it, since it never left the screen and a fade would flash it. Which dialogs
 * were showing is read before any of them closes.
 */
function reconcile(before: Nullable<HTMLDialogElement>): void {

  const held = before?.contains(document.activeElement) ? document.activeElement : null;

  for(const entry of stack.filter((each) => !each.dialog.isConnected)) {

    drop(entry.dialog);
  }

  const shown = stack.filter(wanted);

  for(const entry of stack.toReversed()) {

    if(!shown.includes(entry)) {

      hide(entry.dialog);
    }
  }

  const from = shown.findIndex((entry) => !entry.dialog.open);
  const reshown = (from === -1) ? [] : shown.slice(from);
  const showing = reshown.filter((entry) => entry.dialog.open);

  for(const entry of reshown.toReversed()) {

    hide(entry.dialog);
  }

  if(reshown.length > 0) {

    dropdowns.close();
  }

  for(const entry of reshown) {

    entry.dialog.classList.toggle(DIALOG_ENTRANCE_CLASS, !showing.includes(entry));
    entry.dialog.showModal();
  }

  const served = servedDialog();

  placeToastHost(served);

  if(served !== before) {

    fallback = null;
  }

  if(!served) {

    return;
  }

  if(reshown.some((entry) => entry.dialog === served)) {

    if(served !== before) {

      focusFirst(served);
    } else if(held instanceof HTMLElement) {

      held.focus();
    }

    return;
  }

  if((served !== before) && !served.contains(document.activeElement)) {

    focusFirst(served);
  }
}

/**
 * Closes a dialog and takes it off the stack, each question it asked closing first. The focus goes back to its opener only when the dialog was the served one,
 * because a dialog closing beneath the served one has no focus to give back. The opener takes it before the stack reads the next served dialog, so a dialog beneath
 * holding the opener keeps its scroll rather than first focusing its first control. An opener a rebuild took off the page hands the focus to its counterpart the
 * page shows, by the kit's rule with the action alone never counting, so the Cancel of a stream's Stop lands on that stream's new Stop and never on another's:
 * the close looks in the place the opener stood in first, since the bar stands before the panels and holds controls of the same action and address, and then in
 * the whole page. With no counterpart shown the next served dialog takes the focus the stack gives it.
 * @param dialog - The dialog.
 */
function closeDialog(dialog: HTMLDialogElement): void {

  const entry = stack.find((each) => each.dialog === dialog);

  if(!entry) {

    return;
  }

  for(const owned of stack.filter((each) => each.owner === dialog).toReversed()) {

    closeDialog(owned.dialog);
  }

  const before = servedDialog();

  stack.splice(stack.indexOf(entry), 1);
  hide(dialog);
  entry.onLeave?.();

  if((before === dialog) && entry.opener) {

    const { opener, place } = entry;

    (opener.isConnected ? opener : findCounterpart(opener, { within: place ? [ place, document ] : [document] }))?.focus();
  }

  reconcile(before);
}

/**
 * Places a focus the served dialog lost as it drew new content: a pressed marker turned current and disabled, a picked card gone with its grid, a Back or Next its
 * step hides, or a Tag Manager control its change took away. A dialog whose focus sits on none of its tab stops, a focus inside it on a control Tab cannot reach
 * counting as on none, gives it to its content's first tab stop, else to its first shown primary button, as a step with no control of its own offers, else moves
 * nothing. A focus still on the dialog's fallback counts as lost too, so content that draws after the show takes the focus from the control the show gave it, while
 * a focus a person moved to any other stop meanwhile stays. Only content takes a focus from the fallback, which stands ahead of a shown primary button here as it
 * does at the show. The fallback is forgotten once the focus is placed or found off it. A dialog that is not served, as Browse beneath a login box is, leaves the
 * focus alone. The focus scrolls its control into view, because the scroll lock holds the page and the dialog's content scrolls on its own.
 * @param dialog - The dialog that drew.
 */
function focusContent(dialog: Nullable<HTMLElement>): void {

  const served = servedDialog();

  if(!served || (dialog !== served)) {

    return;
  }

  const stops = tabStops(served);
  const onFallback = (fallback !== null) && (document.activeElement === fallback);

  if(!onFallback) {

    fallback = null;

    if(stops.some((stop) => stop === document.activeElement)) {

      return;
    }
  }

  const target = stops.find(inContent) ?? (onFallback ? null : stops.find((stop) => stop.classList.contains("btn-primary")));

  if(!target) {

    return;
  }

  fallback = null;
  target.focus();
}

/**
 * Reads whether a dialog is served, for a feature outside the stack that leaves the focus to a served dialog.
 * @returns Whether one is.
 */
function isServing(): boolean {

  return servedDialog() !== null;
}

/**
 * Opens a dialog and puts it on the stack with the control its close gives the focus back to, closing the menus, and shows it once its panel shows. A repeat open
 * changes nothing, the opener it has standing.
 * @param dialog - The dialog.
 * @param options - Its opener and the dialog that asks it, each none when absent.
 */
function openDialog(dialog: HTMLDialogElement, { onLeave, opener = null, owner }: DialogOpenOptions = {}): void {

  if(stack.some((entry) => entry.dialog === dialog)) {

    return;
  }

  const before = servedDialog();
  const held = dropdowns.openerOf(opener);

  stack.push({ dialog, onLeave: onLeave ?? null, opener: held, owner: owner ?? null, place: held?.parentElement?.closest("[id]") ?? null });
  dropdowns.close();
  reconcile(before);
}

/**
 * Reads the dialogs that show anew, on tabactivated, after a subtab switch and after a rewrite of a section that holds a dialog.
 */
function refresh(): void {

  reconcile(servedDialog());
}

/**
 * The page's modal dialogs.
 */
export const modalDialog = {

  close: closeDialog,
  focusContent,
  isServing,
  open: openDialog,
  refresh
};

/* Escape is the served dialog's while one is served. A dialog that names its Escape control by the marker attribute has the key marked handled, so no close request
 * follows it, and the control pressed, as the X, Restart Required's Cancel and What's new's Close are. A dialog naming none keeps Escape to itself, and its
 * closedby and its prevented cancel keep it open. An Escape a control already handled, or one an input method is composing, is left alone. A Tab forgets the served
 * dialog's fallback, because a person steering the focus by key keeps it wherever they bring it, the fallback control included.
 */
function onKeydown(event: KeyboardEvent): void {

  const served = servedDialog();

  if(!served) {

    return;
  }

  if(event.key === "Tab") {

    fallback = null;

    return;
  }

  if((event.key !== "Escape") || event.isComposing || event.defaultPrevented) {

    return;
  }

  const control = served.querySelector("[" + DIALOG_ESCAPE_ATTRIBUTE + "]");

  if(control instanceof HTMLElement) {

    event.preventDefault();
    control.click();
  }
}

/**
 * Starts the modal dialogs: the served dialog's keys, the prevented cancel of every dialog the stack holds, and a fresh reading of the dialogs that show whenever a
 * tab is activated.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startModalDialog(signal: AbortSignal): void {

  document.addEventListener("keydown", onKeydown, { signal });

  // A cancel does not bubble, so the document hears it in the capture phase.
  document.addEventListener("cancel", (event) => {

    if(stack.some((entry) => entry.dialog === event.target)) {

      event.preventDefault();
    }
  }, { capture: true, signal });

  document.addEventListener(TAB_ACTIVATED, refresh, { signal });
}
