/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * help.ts: Help on the page: the switch that shows the view of Help an address names, the search that narrows Help's list, and the home's way to every
 * troubleshooting piece.
 */
import { attributeOf, pageElement } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { HELP_HOME } from "../../routes/root/help/outline.shared.ts";
import { HELP_PIECE_GROUP } from "../../routes/root/tabGroups.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { registerSubtabSwitch } from "../tabs/tabs.ts";

/* The view Help shows is the root element's record, as each tab group's selection is: the load's selection records it before the first paint, an address naming
 * a view reaches the switch below through the tabs, and the stylesheet shows the view the record names. The switch marks the view's entry in Help's list and opens
 * the section holding it, the home opening the first section. Every entry is a link, which the page's link handler opens, so the switch is reached by an address
 * alone. A switch that hides the element holding the focus, a link of the piece it leaves or of the list a phone hides, hands the focus to the view it shows, a
 * piece's heading or the home's list, so the keyboard goes on inside the view it opened.
 *
 * Help keeps the view it shows while the page is open, as the root element's record stands until the page closes, and keeps no choice for the next visit. So a
 * press on its tab or an arrow key to it returns to the view Help last showed, a guide's place kept while its reader follows a step to another tab, and a load
 * at its tab alone opens the home.
 *
 * The search reads each piece's title and text once, as the page starts, since no piece changes while the page is open. It shows the entries whose piece holds
 * every word typed, compared without case and with a curly apostrophe read as a straight one, and the groups and sections holding one, opens each such section,
 * and says so when none does.
 */

// Each entry of Help's list with its piece's title and text, as the search compares them, which the search reads.
let searchable: readonly { readonly entry: HTMLElement; readonly text: string }[] = [];

/**
 * Reads text as the search compares it: lowercased, with a curly apostrophe read as a straight one, so a word finds a piece whichever apostrophe each was
 * written with.
 * @param text - The text.
 * @returns The text as the search compares it.
 */
function searchFormOf(text: string): string {

  return text.toLowerCase().replaceAll("\u2019", "'");
}

/**
 * Opens the section of Help's list holding a view's entry, the first section for the home, leaving every other section as it stands.
 * @param view - The view.
 */
function openSectionOf(view: string): void {

  const entry = document.querySelector(".help-topic[data-help-piece=\"" + view + "\"]");
  const section = entry?.closest("details") ?? document.querySelector("details.help-section");

  if(section instanceof HTMLDetailsElement) {

    section.open = true;
  }
}

/**
 * Marks a view's entry in Help's list as the one shown and opens the section holding it.
 * @param view - The view.
 */
function markView(view: string): void {

  for(const entry of document.querySelectorAll(".help-topic")) {

    if(attributeOf(entry, "data-help-piece") === view) {

      entry.setAttribute("aria-current", "page");
    } else {

      entry.removeAttribute("aria-current");
    }
  }

  openSectionOf(view);
}

/**
 * Shows a view of Help, writing no address, since an address showing the view is what reaches the switch: records it on the root element, marks its entry and
 * hands the focus to the view where the switch hid what held it.
 * @param view - The view.
 */
function switchHelpView(view: string): void {

  const focused = document.activeElement;

  document.documentElement.setAttribute(HELP_PIECE_GROUP.attribute, view);
  markView(view);

  // An element the switch hid draws no box. The view takes the focus without a scroll, since it opens from its top: a piece by its heading, and the home by
  // Help's list, which shows on the home at every width.
  if((focused instanceof HTMLElement) && focused.closest(".help") && (focused.getClientRects().length === 0)) {

    const target = (view === HELP_HOME) ? document.querySelector<HTMLElement>(".help-list") : document.getElementById(view);

    target?.focus({ preventScroll: true });
  }
}

/**
 * Narrows Help's list to the entries whose piece holds every word of the search, opening each section holding one, or shows the whole list for an empty search.
 */
function searchHelp(): void {

  const words = searchFormOf(pageElement("#help-search", HTMLInputElement).value).split(/\s+/).filter((word) => word !== "");
  let found = false;

  for(const { entry, text } of searchable) {

    entry.hidden = !words.every((word) => text.includes(word));
  }

  for(const group of document.querySelectorAll<HTMLElement>(".help-group")) {

    group.hidden = !group.querySelector(".help-topic:not([hidden])");
  }

  for(const section of document.querySelectorAll<HTMLDetailsElement>("details.help-section")) {

    const holds = section.querySelector(".help-topic:not([hidden])") !== null;

    section.hidden = !holds;
    found ||= holds;

    if(words.length > 0) {

      section.open = holds;
    }
  }

  pageElement(".help-no-match", HTMLElement).hidden = found;

  if(words.length === 0) {

    openSectionOf(attributeOf(document.documentElement, HELP_PIECE_GROUP.attribute));
  }
}

/**
 * Starts Help: reads each piece's title and text for the search, marks the view the load selected, registers the switch an address naming a view runs and the
 * home's way to a section, and listens for the search's input, which the dispatcher does not carry.
 * @param signal - The page's signal, which owns the search's listener.
 */
export function startHelp(signal: AbortSignal): void {

  searchable = Array.from(document.querySelectorAll<HTMLElement>(".help-topic"), (entry) => ({ entry, text: searchFormOf(Array.from(document.getElementById(
    HELP_PIECE_GROUP.panelPrefix + attributeOf(entry, "data-help-piece"))?.querySelectorAll(".help-title, .help-body, .help-note") ?? [],
  (part) => part.textContent).join(" ")) }));

  markView(attributeOf(document.documentElement, HELP_PIECE_GROUP.attribute));
  registerSubtabSwitch(HELP_PIECE_GROUP.parent, switchHelpView);

  // The home's way to every troubleshooting piece opens that section of the list and moves the keyboard to it.
  registerAction(ACTIONS.showHelpSection, (target) => {

    const section = document.querySelector("details.help-section[data-help-section=\"" + attributeOf(target, "data-help-section") + "\"]");

    if(section instanceof HTMLDetailsElement) {

      section.open = true;
      section.querySelector("summary")?.focus();
    }
  });

  pageElement("#help-search", HTMLInputElement).addEventListener("input", searchHelp, { signal });
}
