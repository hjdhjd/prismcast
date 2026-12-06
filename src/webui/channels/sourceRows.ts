/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourceRows.ts: The channel editor's Sources tab: its rows, their Settings, their order and switches, a custom source added or a row removed, and every word
 * the tab derives from them.
 */

import { ACTIONS, ACTION_ATTRIBUTES } from "../../routes/kit/clientActions.shared.ts";
import { EDITOR_TABS, SOURCES_VIEW_MARKS, generateSourceLines, rankingDetail, sourcesViewWords } from "../../routes/config/channels/editor.shared.ts";
import { ancestorOf, attributeOf, elementIn, pageElement, placeMarkup } from "../kit/dom.ts";
import { announceRowMove, createRowReorder, writeRowRanks } from "../kit/rankedRows/rowReorder.ts";
import { CHANNEL_EDITOR_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { EditorTab } from "../../routes/config/channels/editor.shared.ts";
import type { SourceBand } from "../../config/services/health/health.shared.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { orderWalk } from "../../config/services/services.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { setDisclosure } from "../kit/controls.ts";
import { sourceFieldName } from "../../routes/config/channels/endpoints/crud.shared.ts";
import { updateSelectorSuggestions } from "./suggestions.ts";
import { writeAnchorTooltip } from "../kit/rankedRows/serviceList.ts";

// The class a removed row takes until the save.
const REMOVED_CLASS = "source-row-removed";

// The class an open row's Settings take.
const EXPANDED_CLASS = "source-row-expanded";

// The Sources tab's button, whose words the rows rewrite as they change, by the id the editor's tab bar composes from the tab prefix and the tab's id.
const SOURCES_TAB = "#" + EDITOR_TABS.tabPrefix + ("sources" satisfies EditorTab);

/**
 * Reads the rows of an open form that a save would keep, in their order.
 * @param form - The form.
 * @returns The rows.
 */
export function sourceRowsOf(form: Element): HTMLElement[] {

  return Array.from(form.querySelectorAll<HTMLElement>(".source-row:not(." + REMOVED_CLASS + ")"));
}

/**
 * Reads the form a control of the editor stands in.
 * @param control - The control.
 * @returns The form.
 */
export function formOf(control: Element): HTMLFormElement {

  return ancestorOf(control, "form", HTMLFormElement);
}

// A row's switch, the box that keeps its source in the walk.
function switchOf(row: Element): HTMLInputElement {

  return elementIn(row, "[name=\"on\"]", HTMLInputElement);
}

// A row's anchor toggle, which a row whose source cannot be anchored holds none of.
function anchorOf(row: Element): HTMLInputElement | null {

  return row.querySelector<HTMLInputElement>("[name=\"anchor\"]");
}

/**
 * Reads whether an anchor toggle's service anchors its source on the Services tab, which the server writes on the toggle: the place the toggle reads as following
 * its service, the one the Sources tab's refresh, its Reset and the editor's save each compare the toggle against.
 * @param anchor - The row's anchor toggle.
 * @returns Whether the toggle's service anchors the source.
 */
export function serviceAnchored(anchor: HTMLInputElement): boolean {

  return anchor.getAttribute("data-service-anchored") === "true";
}

// The band the server read for a row, which its ranking words carry.
function bandOf(words: Element): SourceBand {

  // The server writes a row's band as one of the source bands, so the attribute is read as that band here alone.
  return attributeOf(words, "data-band") as SourceBand;
}

/**
 * Fills a row's selector suggestions from its address.
 * @param row - The row.
 */
export function suggestForSourceRow(row: Element): void {

  const sourceKey = attributeOf(row, "data-source-key");

  updateSelectorSuggestions("edit-url-" + sourceKey, "edit-" + sourceKey + "-selectorList");
}

/**
 * Opens or closes a row's Settings. Its suggestions run the first time it opens and then follow its address.
 * @param row - The row.
 * @param open - Whether the Settings open.
 */
export function setSourceSettings(row: Element, open: boolean): void {

  setDisclosure(row, { button: elementIn(row, ".source-settings-toggle", HTMLElement), open, openClass: EXPANDED_CLASS });

  if(open && !row.hasAttribute("data-suggested")) {

    row.setAttribute("data-suggested", "true");
    suggestForSourceRow(row);
  }
}

/**
 * Reads the keys of an open form's rows whose Settings are open.
 * @param form - The form.
 * @returns The rows' source keys.
 */
export function expandedSourceRows(form: Element): string[] {

  return sourceRowsOf(form).filter((row) => row.classList.contains(EXPANDED_CLASS)).map((row) => attributeOf(row, "data-source-key"));
}

/**
 * Places the row the server composed for a custom source at the top of the tab, its Settings open and its address focused, and takes Add Custom Source out of reach,
 * since a channel holds one.
 * @param button - Add Custom Source.
 */
function addCustomSource(button: HTMLElement): void {

  const form = formOf(button);
  const row = elementIn(form, ".source-custom-template", HTMLTemplateElement).content.firstElementChild?.cloneNode(true);

  if(!(row instanceof HTMLElement)) {

    throw new Error("The page holds no custom source row in its template.");
  }

  elementIn(form, ".source-rows", HTMLElement).prepend(row);
  setSourceSettings(row, true);
  button.hidden = true;
  refreshSourcesView(form);
  elementIn(row, "input[name=\"" + sourceFieldName({ field: "url", sourceKey: attributeOf(row, "data-source-key") }) + "\"]", HTMLInputElement).focus();
}

/**
 * Takes a row out of the save without removing its source yet: the row hides with its inputs disabled until Save, so what the form posts holds the removal and
 * nothing else of the row, and Cancel brings it all back. A custom source not yet saved has no removal to post, so its row goes and Add Custom Source comes back to
 * take the focus. The profile reference goes home first either way...a saved row's disabled buttons would take its close with them, and a row that goes would take
 * the panel.
 * @param button - The row's Remove Source.
 */
function removeSourceRow(button: HTMLElement): void {

  const row = ancestorOf(button, ".source-row", HTMLElement);
  const form = formOf(row);
  const removal = row.querySelector<HTMLInputElement>("[name=\"remove\"]");

  channelTable.releaseProfileReference(row);

  if(removal) {

    for(const control of row.querySelectorAll<HTMLButtonElement | HTMLInputElement | HTMLSelectElement>("input, select, button")) {

      control.disabled = control !== removal;
    }

    row.classList.add(REMOVED_CLASS);
    refreshSourcesView(form);
    (sourceRowsOf(form)[0]?.querySelector<HTMLElement>("[name=\"on\"]") ?? elementIn(form, SOURCES_TAB, HTMLElement)).focus();

    return;
  }

  // A row with nothing to remove is a custom source not yet saved, which only Add Custom Source places, so the button stands on its form. A form holding a saved
  // custom source renders none, since a channel holds one.
  const add = elementIn(form, ".source-add-custom", HTMLElement);

  row.remove();
  add.hidden = false;
  refreshSourcesView(form);
  add.focus();
}

/* Derive everything the Sources tab shows from its rows: each row's number, the words on the tab, the Details summary and Next Tune Tries, and whether the channel
 * still follows the list, which also decides Reset's state. A tune walks only its head with no list saved, because no list means no fallback. With a list saved, the
 * ranking orders the walk by the walk's own rule: more than one row on, the sources it has to order, and the Automatic Ranking select read against the form's copy
 * of the Services tab's switch reading on, and while it reads off the anchor toggles dim, since an anchor then moves nothing. The rows are ordered by the walk's
 * own orderWalk, as the walk orders its sources: when the ranking orders the walk, each row whose toggle is checked keeps its place, and the rest are ordered by
 * the tier the server stamped on each and then by their own order and placed around them, a custom source just added among them at the tier of a source that has
 * never established, and a row the server marked data-demoted, a source that probably cannot play, is then named after the rest, each part in that order, as the
 * walk tries them, so a move, a switch, a toggle or the select keeps the walk the server worded. Rows at the places they take by default, each toggle reading its
 * service's anchor, read as following unless the channel holds a choice they cannot show, which only Reset clears. Each row's lines of its band and its anchor
 * follow its toggle through the server's own rankingDetail, from the band the server read for the row, and are drawn by the server's own generateSourceLines, so
 * each line takes the mark of its meaning as the server's render does.
 */
export function refreshSourcesView(form: HTMLFormElement): void {

  const rows = sourceRowsOf(form);
  const hasList = form.getAttribute("data-has-list") === "true";

  writeRowRanks(rows);

  for(const row of rows) {

    row.classList.toggle(SOURCES_VIEW_MARKS.rowOff, !switchOf(row).checked);

    const words = row.querySelector(".source-row-ranking");

    if(words) {

      const anchor = elementIn(row, "[name=\"anchor\"]", HTMLInputElement);

      placeMarkup(words, generateSourceLines(rankingDetail({ anchored: anchor.checked, band: bandOf(words), failures: Number(words.getAttribute("data-failures")),
        hours: Number(words.getAttribute("data-hours")), service: serviceAnchored(anchor) })));
    }
  }

  const onRows = rows.filter((row) => switchOf(row).checked);
  const ranks = rows.map((row) => Number(row.getAttribute("data-default-rank")));
  const inDefaultPlace = (onRows.length === rows.length) && ranks.every((rank, index) => (index === 0) || ((ranks[index - 1] ?? rank) < rank));
  const anchorsFollow = rows.every((row) => {

    const anchor = anchorOf(row);

    return !anchor || (anchor.checked === serviceAnchored(anchor));
  });
  const resetAsked = elementIn(form, "[name=\"reset\"]", HTMLInputElement).value === "true";
  const following = inDefaultPlace && anchorsFollow && (resetAsked || (form.getAttribute("data-holds-hidden-choice") !== "true"));
  const choice = form.querySelector<HTMLSelectElement>("[name=\"automaticRanking\"]")?.value;
  const rankingOn = (choice !== undefined) && ((choice === "") ? (form.getAttribute("data-global-ranking") === "true") : (choice === "true"));
  const ranked = (onRows.length > 1) && rankingOn;
  const isAnchored = (row: HTMLElement): boolean => anchorOf(row)?.checked === true;
  const tierOf = (row: HTMLElement): number => Number(row.getAttribute("data-ranked-tier") ?? undefined);
  const walked = orderWalk(onRows, { isDemoted: (row) => row.hasAttribute("data-demoted"),
    ranking: ranked ? { isAnchored, rank: (free): HTMLElement[] => free.toSorted((a, b) => tierOf(a) - tierOf(b)) } : null });

  // The list dims its anchor toggles by the server's rule, ranking off with a list saved, since with no list saved no toggle renders to dim.
  elementIn(form, ".source-rows", HTMLElement).toggleAttribute(SOURCES_VIEW_MARKS.rankingOff, hasList && !rankingOn);

  const labels = walked.map((row) => attributeOf(row, "data-label"));
  const words = sourcesViewWords({ following, labels: hasList ? labels : labels.slice(0, 1), ranked, rowCount: rows.length });

  elementIn(form, SOURCES_TAB, HTMLElement).textContent = words.tab;
  elementIn(form, ".sources-summary-walk", HTMLElement).textContent = words.summary;
  elementIn(form, ".source-next-tune-walk", HTMLElement).textContent = words.nextTune;
  elementIn(form, ".source-mode", HTMLElement).textContent = words.mode;
  elementIn(form, "[" + ACTION_ATTRIBUTES.click + "=\"" + ACTIONS.resetSourceRows + "\"]", HTMLButtonElement).disabled = following;
}

/**
 * Puts every row back at the place it takes by default with its box on and its toggle at its service's anchor, its tooltip following, and asks the save to clear
 * what the channel holds, the names rows cannot show among it. The button goes disabled as it reads following, so the focus goes to the first row.
 * @param button - Reset.
 */
function resetSourceRows(button: HTMLElement): void {

  const form = formOf(button);
  const rows = sourceRowsOf(form).toSorted((a, b) => Number(a.getAttribute("data-default-rank")) - Number(b.getAttribute("data-default-rank")));

  for(const row of rows) {

    const anchor = anchorOf(row);

    switchOf(row).checked = true;

    if(anchor) {

      anchor.checked = serviceAnchored(anchor);
      writeAnchorTooltip(anchor);
    }

    row.parentElement?.append(row);
  }

  elementIn(form, "[name=\"reset\"]", HTMLInputElement).value = "true";
  refreshSourcesView(form);

  const first = rows[0];

  if(first) {

    switchOf(first).focus();
  }
}

/**
 * Starts the Sources tab: its rows' reorder control, on the shell that outlives each form placed in it, where a landed move holds the new order in the form and
 * refreshes what the tab derives from it, and the actions of its rows and buttons.
 * @param signal - The page's signal, which owns the reorder control's listeners on the shell.
 */
export function startSourceRows(signal: AbortSignal): void {

  createRowReorder(pageElement("#" + CHANNEL_EDITOR_IDS.content, HTMLElement), {

    onMove: (row) => {

      const form = formOf(row);

      refreshSourcesView(form);
      announceRowMove({ name: attributeOf(row, "data-label"), row, rows: sourceRowsOf(form) });
    },
    rowsOf: (row) => sourceRowsOf(formOf(row)),
    signal
  });

  registerAction(ACTIONS.addCustomSource, (target) => {

    addCustomSource(target);
  });

  registerAction(ACTIONS.removeSourceRow, (target) => {

    removeSourceRow(target);
  });

  registerAction(ACTIONS.resetSourceRows, (target) => {

    resetSourceRows(target);
  });

  registerAction(ACTIONS.toggleSource, (target) => {

    refreshSourcesView(formOf(target));
  });

  registerAction(ACTIONS.toggleSourceSettings, (target) => {

    const row = ancestorOf(target, ".source-row", HTMLElement);

    setSourceSettings(row, !row.classList.contains(EXPANDED_CLASS));
  });
}
