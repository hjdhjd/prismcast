/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelTable.ts: The channel table's one home on the page: every insert, removal, filter, sort and update of its rows, the order of the server's renders, and the
 * one editor shell its rows open in.
 */
import { ACTIONS, ACTION_ATTRIBUTES } from "../../routes/clientActions.shared.ts";
import type { BulkCount, ChannelTablePatch } from "../../routes/config/channels/table.shared.ts";
import { CHANNEL_EDITOR_IDS, TAG_FILTER_TOGGLE } from "../../routes/config/channels/menus.shared.ts";
import { CHANNEL_ROW_ID_PREFIX, SCOPE_COUNT_UNIT, bulkCountText, channelRowId, editFormId, userCountText } from "../../routes/config/channels/table.shared.ts";
import type { Nullable, SortDirection } from "../../types/common.shared.ts";
import { ancestorOf, attributeOf, elementById, elementIn, pageElement, placeMarkup } from "./dom.ts";
import { channelDisplayHtml, processServiceDisplays } from "./render.ts";
import { compareChannels, sortMarks } from "../../config/channelSort.shared.ts";
import { drawCheckboxState, setDisclosure } from "./controls.ts";
import { BAR_HEIGHT_PROPERTY } from "../../routes/config/vocabulary.shared.ts";
import type { ChannelSortEntry } from "../../config/channelSort.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import { dropdowns } from "./dropdowns.ts";
import { html } from "../../utils/markup.shared.ts";
import { keepHeightProperty } from "./heightProperty.ts";
import { modalDialog } from "./modal.ts";
import { ownOrderLabel } from "../../routes/config/channels/servicesPanel.shared.ts";
import { persistDisplayPrefs } from "./displayPrefs.ts";
import { registerAction } from "./actionRegistry.ts";
import { showToast } from "./toast.ts";
import { splitTagList } from "../../config/userChannels.shared.ts";
import { tabStops } from "./focus.ts";
import { triggerOf } from "./actions.ts";

/* Every function that changes the table's rows is a method of one object, the methods calling each other through this, and every feature calls channelTable's
 * methods, channelTable.applyPatch and channelTable.sort among them. The table's state and the helpers its methods share are this module's own, so nothing outside
 * the module reaches them and the call graph stays inside it.
 *
 * The page carries display rows only. A channel's edit form is the server's, fetched when the user opens Edit: placeEditForm puts it in the one editor shell
 * and opens that dialog, the shell's data-channel-key naming the channel it holds, and removeEditForm takes it away as the editor closes, so a shell holding a form
 * is always an open editor. The display row stays shown behind the dialog.
 *
 * A row whose editor holds the user's changes keeps its update until the editor closes. While the edit form differs from the values it opened with, or while the
 * channel number or station ID cell editor is open, applyPatch keeps the server's newest entry for the row whole, and releaseRow applies it when the editor closes. An
 * open edit form that matches the values it opened with takes its row's update at once, the new display row behind the dialog, and the channel editor loads the form
 * again on the new render, so a save from a form the user never edited sends the newest render's values rather than writing back one that changed elsewhere. A
 * remove, every other row and every count a patch carries apply as they arrive, unless the patch stands below the last render the page holds for them, which
 * applyPatch's order reads.
 */

/**
 * Where a patch stands among the server's renders: the run of the process that built it, and its order among that run's patches.
 */
type Render = ChannelTablePatch["render"];

/**
 * One row entry of a patch: an update carrying the channel's display row, or a removal carrying its key.
 */
type PatchRow = ChannelTablePatch["rows"][number];

/**
 * A channel table patch as the page applies it: whichever of a full patch's fields it carries.
 */
export type ChannelPatch = Partial<ChannelTablePatch>;

/**
 * The state of a row's editors: changed while the cell editor is open or the open edit form differs from the values it opened with, untouched while the open edit
 * form equals them, and none while no editor of the row is open.
 */
export type EditorState = "changed" | "none" | "untouched";

/**
 * The entry held for a row whose editor holds the user's changes: the server's newest entry for the row whole, the newest logo stamped while it waited, null when
 * none was, and the render of the patch it came in, undefined for a patch that carried none.
 */
interface HeldRow {

  logo: Nullable<string>;
  readonly render: Render | undefined;
  readonly row: PatchRow;
}

/**
 * The focus insertRow notes as it takes away the row holding it: the channel's key, the index of the cell holding the control, the control's action, and whether
 * the window showed the control.
 */
interface FocusCarry {

  readonly action: string;
  readonly cellAt: number;
  readonly follow: boolean;
  readonly key: string;
}

/**
 * The order the table's rows stand in: the field they sort by and the direction its values order in.
 */
export interface SortOrder {

  readonly direction: SortDirection;
  readonly field: string;
}

/**
 * The tag filter's state: its boxes, and the tags of the checked and the unchecked boxes, each in the order the menu holds them.
 */
export interface TagFilterState {

  readonly boxes: readonly HTMLInputElement[];
  readonly checked: readonly string[];
  readonly unchecked: readonly string[];
}

/**
 * The channel table.
 */
export interface ChannelTable {

  applyPatch(patch: ChannelPatch | undefined): void;
  applyTagColumnFilter(): void;
  displayRow(key: string): Nullable<HTMLElement>;
  drawBulkToggle(box: HTMLInputElement): void;
  drawOwnOrders(): void;
  editorForm(key: string): Nullable<HTMLFormElement>;
  editorKey(): Nullable<string>;
  editorState(key: string): EditorState;
  focusRowControl(key: string, selector: string): void;
  insertRow(displayRow: Markup, key: string): void;
  placeEditForm(key: string, markup: Markup): void;
  processLogos(): void;
  recordEditForm(key: string): void;
  refilter(): void;
  releaseProfileReference(node: Node): void;
  releaseRow(key: string): void;
  removeEditForm(key: string): void;
  removeRow(key: string): void;
  rowControl(key: string, selector: string): Nullable<HTMLElement>;
  setProfileReference(link: Nullable<Element>): void;
  showProfileReferenceAt(hint: Element): void;
  shownRowControl(key: string, selector: string): Nullable<HTMLElement>;
  sort(field: string): void;
  sortOrder(): SortOrder;
  tagFilterState(): TagFilterState;
}

/* Each open edit form's serialization as it opened, which editorState compares the form against and the channel editor reads to tell what a save changed. The
 * baseline is kept by the form node, as the editor's missed-update mark is, so a close or a reload takes each with the form and the next channel's form starts
 * with neither.
 */
const formBaselines = new WeakMap<HTMLFormElement, string>();

/**
 * Reads an edit form's serialization as it opened.
 * @param form - The form.
 * @returns The serialization, or null for a form whose opening recorded none.
 */
export function editFormBaseline(form: HTMLFormElement): Nullable<string> {

  return formBaselines.get(form) ?? null;
}

// What loads a channel's edit form again on a new render, which the channel editor hands in as it starts, because the editor stands above the kit.
let editFormLoader: Nullable<(key: string) => Promise<void>> = null;

/**
 * Registers what loads a channel's edit form again on a new render.
 * @param load - The loader, told the channel's key.
 * @throws An Error when a loader is already registered.
 */
export function registerEditFormLoader(load: (key: string) => Promise<void>): void {

  if(editFormLoader) {

    throw new Error("The channel editor's form loader is already registered.");
  }

  editFormLoader = load;
}

/**
 * Loads a channel's edit form again on a new render, through the loader the channel editor registered.
 * @param key - The channel's key.
 * @returns The load.
 * @throws An Error when no loader is registered.
 */
function reloadEditForm(key: string): Promise<void> {

  if(!editFormLoader) {

    throw new Error("The channel editor has registered no form loader.");
  }

  return editFormLoader(key);
}

/* The page's record of the server's renders, which applyPatch reads each patch's place against. The runs are the processes whose patches the page has seen, in the
 * order it first saw each, the last being the newest, so a run's place in the list is its age. The row renders hold, by channel key, the render of the last update
 * or remove applied for the key, and the counts render is that of the last patch whose counts applied, null until any has. The page keeps one record across runs,
 * so a run it has never seen joins the list as the newest and clears nothing: the comparison reads the run before the order, so that run's patches stand above
 * every render kept from a run the page has left, and a late patch of a left run meets, for a row the newest run has not written, the render its own run last
 * applied there, so it never draws a row older than the one the page shows.
 */
const runs: string[] = [];
const rowRenders = new Map<string, Render>();
let countsRender: Nullable<Render> = null;

/* The entries held for rows whose editor holds the user's changes, keyed by channel key. Each record carries the server's newest entry for the row whole, its
 * display row, because the page never composes row markup, beside the newest logo URL stamped while it waited and the render of the patch the entry came in, so the
 * entry stands in the order as an applied one does and only a newer render replaces it. releaseRow applies a record once the row's editors have closed, under the
 * same order, and any entry that applies for the key, a remove among them, drops it.
 */
const heldRows = new Map<string, HeldRow>();

// The focus insertRow noted as it took away the row holding it, which applyPatch lands and clears as it ends, null while none waits.
let carriedFocus: Nullable<FocusCarry> = null;

/* The column index map getSortValue reads, built on its first read from the header row's data-sort-field attributes and held for the page's life. The server renders
 * the header once and the page only toggles its columns' visibility classes, never its structure, so the map needs no invalidation. A rebuild of the header row
 * would need this set to null after it.
 */
let colIndexCache: Nullable<Map<string, number>> = null;

// The own-order count of the newest counts the page has applied, which drawOwnOrders writes, null until any apply, so the count the served HTML carries stands.
let ownOrders: Nullable<number> = null;

// Where the one profile reference panel goes back to, marked as a link in the editor moves it, and null while it stands at home.
let profileReferenceHome: Nullable<Comment> = null;

/**
 * The class that shows the profile reference panel.
 */
export const PROFILE_REFERENCE_EXPANDED = "profile-reference-expanded";

// A link that shows the profile reference panel, which names the panel.
const PROFILE_REFERENCE_LINK = "[aria-controls=\"" + CHANNEL_EDITOR_IDS.profileReference + "\"]";

// The table's channel rows, each a display row the server rendered.
const CHANNEL_ROWS = "tr[id^=\"" + CHANNEL_ROW_ID_PREFIX + "\"]";

// The classes processLogos draws a row's logo and name with.
const ROW_LOGO_CLASS = html("channel-table-logo");
const ROW_TEXT_CLASS = html("channel-table-text");

// The action a control inside a row's cell runs, read by the dispatcher's own trigger reading: its click's trigger inside the cell, else its change's, or null
// with neither there.
function actionOf(control: Element, cell: Element): Nullable<string> {

  for(const type of [ "click", "change" ] as const) {

    const trigger = triggerOf(control, type);

    if(trigger && cell.contains(trigger)) {

      return attributeOf(trigger, ACTION_ATTRIBUTES[type]);
    }
  }

  return null;
}

// Apply the entry held for a row, with the logo stamped while it waited, under the same order as an arrival, so the row's record moves to the entry's render. The
// logo applies as a logos patch does, whatever the row does. The release calls this once the row's editors have closed, and so does an older arrival while the
// row's editor reads untouched or closed.
function applyHeld(key: string): void {

  const held = heldRows.get(key);

  if(!held) {

    return;
  }

  heldRows.delete(key);
  channelTable.applyPatch({ ...((held.logo === null) ? {} : { logos: { [key]: held.logo } }), render: held.render, rows: [held.row] });
}

// Apply one row entry of a patch under the order applyPatch states, the render being its patch's, or undefined for a patch that carries none.
function applyRow(row: PatchRow, render: Render | undefined): void {

  const held = heldRows.get(row.key);

  if(render) {

    const belowHeld = Boolean(held) && !standsAbove(render, held?.render);

    if(belowHeld || !standsAbove(render, rowRenders.get(row.key))) {

      if(belowHeld && (channelTable.editorState(row.key) !== "changed")) {

        applyHeld(row.key);
      }

      return;
    }
  }

  if(row.action === "remove") {

    heldRows.delete(row.key);

    if(render) {

      rowRenders.set(row.key, render);
    }

    channelTable.removeRow(row.key);

    return;
  }

  if(!row.displayRow) {

    return;
  }

  const state = channelTable.editorState(row.key);

  if(state === "changed") {

    heldRows.set(row.key, { logo: null, render, row });

    return;
  }

  heldRows.delete(row.key);

  if(render) {

    rowRenders.set(row.key, render);
  }

  channelTable.insertRow(row.displayRow, row.key);

  if(state === "untouched") {

    void reloadEditForm(row.key);
  }
}

// A channel's display row, null while the table holds none for it.
function displayRowOf(key: string): Nullable<HTMLElement> {

  return document.getElementById(channelRowId(key));
}

// The form the shell holds for a channel, null when it holds another channel's or none.
function editorForm(key: string): Nullable<HTMLFormElement> {

  const form = (channelTable.editorKey() === key) ? document.getElementById(editFormId(key)) : null;

  return (form instanceof HTMLFormElement) ? form : null;
}

/* Give the control controlOf finds in a channel's display row the focus while the row shows, and have the page follow it unless follow is false: the focus asks for
 * no scroll of its own, so a browser that centers a focused control does not, and scrollIntoView at the nearest edge then moves the page only when the control is
 * out of view, as a row a change re-sorted can be. An open menu follows its button through the scroll. A row the stylesheet hides, as Show disabled and the tag
 * filter do, hands the focus to the control controlOf finds in the nearest shown row after it that holds one, else in the nearest shown row before it that holds
 * one, else nothing moves, and a row a patch removed has no place among the rows, so nothing moves.
 */
function focusInRows(key: string, controlOf: (row: Element) => Nullable<HTMLElement>, follow = true): void {

  const row = displayRowOf(key);

  if(!row?.parentElement) {

    return;
  }

  const rows = Array.from(row.parentElement.children);
  const at = rows.indexOf(row);
  const order = shows(row) ? [row] : [ ...rows.slice(at + 1), ...rows.slice(0, at).toReversed() ];

  for(const each of order) {

    const control = shows(each) ? controlOf(each) : null;

    if(control) {

      control.focus({ preventScroll: true });

      if(follow) {

        control.scrollIntoView({ block: "nearest" });
      }

      return;
    }
  }
}

// Serialize an edit form as its controls would submit it. A hidden input's default value follows its value, so the form's own defaults cannot tell a typed change
// from the render's values, and editorState compares this serialization against the one recorded when the form opened.
function formState(form: HTMLFormElement): string {

  return String(new URLSearchParams(Array.from(new FormData(form), ([ name, value ]) => [ name, (typeof value === "string") ? value : value.name ])));
}

// Read the server-stamped sort value from a row's cell for a field, for sort() and insertRow() to order rows by.
function getSortValue(row: Element, field: string): string {

  colIndexCache ??= new Map(Array.from(document.querySelectorAll(".channel-table th[data-sort-field]"),
    (header, index) => [ attributeOf(header, "data-sort-field"), index ]));

  const index = colIndexCache.get(field);

  if(index === undefined) {

    return "";
  }

  return row.children[index]?.getAttribute("data-sort-value") ?? "";
}

// Read a display row as the channel order compares it under a sort field, for sort() and insertRow(): its value the field's stamped sort value, its key from its
// id, and its name the name column's stamped sort value, which is the server's tiebreak name and, in a sort by name, the value itself.
function readSortEntry(row: Element, field: string): ChannelSortEntry {

  const value = getSortValue(row, field);

  return { key: row.id.slice(CHANNEL_ROW_ID_PREFIX.length), name: (field === "name") ? value : getSortValue(row, "name"), value };
}

/* Read the order the table's rows stand in from the field and direction the table carries, which the server renders on every channel table from the saved sort and
 * the page's sort writes, so neither is ever absent. The direction narrows as the order compares it, descending unless the table names ascending.
 */
function sortOrderOf(table: Element): SortOrder {

  return { direction: (attributeOf(table, "data-sort-dir") === "asc") ? "asc" : "desc", field: attributeOf(table, "data-sort-field") };
}

/* Show the profile reference beside a link, or close it where it stands with none, the one writer of its state. The link it stands open beside reads expanded and
 * every other link collapsed, so the link a close or a move leaves reads collapsed.
 */
function setProfileReference(link: Nullable<Element>): void {

  const reference = pageElement("#" + CHANNEL_EDITOR_IDS.profileReference, HTMLElement);

  for(const other of document.querySelectorAll(PROFILE_REFERENCE_LINK)) {

    if(other !== link) {

      setDisclosure(reference, { button: other, open: false, openClass: PROFILE_REFERENCE_EXPANDED });
    }
  }

  if(link) {

    setDisclosure(reference, { button: link, open: true, openClass: PROFILE_REFERENCE_EXPANDED });
  }
}

// Send the profile reference back to its place, closed, ahead of the form it sits in going away with it.
function sendProfileReferenceHome(): void {

  if(!profileReferenceHome) {

    return;
  }

  setProfileReference(null);
  profileReferenceHome.replaceWith(pageElement("#" + CHANNEL_EDITOR_IDS.profileReference, HTMLElement));
  profileReferenceHome = null;
}

// A row or a cell shows while its own computed display is not none, which is how the stylesheet hides one: Show disabled and the tag filter hide a row, and a
// hidden column hides its cells.
function shows(element: Element): boolean {

  return window.getComputedStyle(element).display !== "none";
}

// Whether a render stands above another, the one comparison the order makes: every render of a run the page saw later stands above every render of a run it saw
// earlier, and within one run the higher order stands above. Any render stands above none, an empty record or an entry held from a patch that carried none.
function standsAbove(render: Render, other: Nullable<Render> | undefined): boolean {

  if(!other) {

    return true;
  }

  const run = runs.indexOf(render.run);
  const otherRun = runs.indexOf(other.run);

  return (run > otherRun) || ((run === otherRun) && (render.order > other.order));
}

/**
 * The page's channel table.
 */
export const channelTable: ChannelTable = {

  /* Apply a channel table patch from a mutation's answer or a status event. Each field present applies: rows (insert or remove), counts (the summary header),
   * scope counts (the Quick Actions toggles), HDHR counts, tag counts and logos. This is the one entry point for every channel table update, so it is where the
   * order of the server's renders is kept and where an update for a row whose editor holds the user's changes waits.
   *
   * An answer and a status event travel separate connections, so a patch the server rendered earlier can arrive after one it rendered later, and each patch's
   * render names its place: a patch of the page's newest run stands at its order, a patch of a run the page has never seen makes that run the newest and clears
   * nothing, and a patch of a run the page has left stands below every patch of the newest, because a process that has ended renders nothing more, and at its order
   * against that run's own renders, so a late one never draws a row older than the one its run last wrote. An update or a remove for a row applies only when it
   * stands above the last update or remove applied for the row and above the entry held for it, and a remove is recorded as an update is, so an older update never
   * puts a removed row back while a newer one adds it. An arrival standing below the held entry is dropped, and where the row's editor reads untouched or closed
   * the held entry applies in its place. The counts, scope counts, HDHR counts and tag counts apply together, only from a patch standing above the last whose
   * counts applied, each a snapshot of the whole table rather than of one row. A patch with no render, the logos patch the server sends among them, applies as it
   * arrives and moves no record.
   *
   * An update for a row whose editor holds the user's changes is held, a newer render replacing an older one, until releaseRow applies it as the editor closes. An
   * update for a row whose edit form is open and untouched applies its display row behind the open form and has the channel editor load the form again on the new
   * render, the open form staying in place, its advanced section and its focus as the user leaves them, until the new one lands. A remove that applies takes any
   * open editor with the row and drops a held entry, because a save from an editor left open would write the removed channel back.
   *
   * A focus on a control of a row the patch rebuilds goes to the control of the same cell and action in the row that replaces it, which insertRow notes before it
   * removes the row the patch rebuilds. The note lands once the post-update has run, because the tag filter's class reaches a rebuilt row only at the refilter, and
   * a landing ahead of it would focus a row the filter then hides. An apply nested in another, the held entry an older arrival applies in its place, lands the
   * note at its own end, after its own refilter over every row, so the enclosing apply finds none. A row menu open over a rebuilt row moves to the row's control
   * at the same point and for the same reason: the menus read whether the control shows only once the filter has reached the rows the patch placed, so a menu
   * whose row the filter hides closes rather than standing beside a row no one sees.
   */
  applyPatch(patch: ChannelPatch | undefined): void {

    if(!patch) {

      return;
    }

    const render = patch.render;

    if(render && !runs.includes(render.run)) {

      runs.push(render.run);
    }

    // Apply row updates, each under the order and holding an update for a row whose editor holds the user's changes.
    for(const row of patch.rows ?? []) {

      applyRow(row, render);
    }

    // The counts apply together, only from a patch standing above the last whose counts applied, and a patch with no render applies whichever it carries.
    const countsApply = !render || (Boolean(patch.counts) && standsAbove(render, countsRender));

    if(countsApply && render) {

      countsRender = render;
    }

    // Apply the summary counts from the server's values, the Services tab's count card and the link's note following the same count, the newest the page has
    // applied.
    if(countsApply && patch.counts) {

      const counts = patch.counts;

      for(const [ id, value ] of [ [ "disabled-count", String(counts.disabled) ], [ "enabled-count", String(counts.enabled) ],
        [ "predefined-count", String(counts.predefined) ], [ "total-count", String(counts.total) ],
        [ "user-count", userCountText(counts.user) ] ] as const) {

        const element = document.getElementById(id);

        if(element) {

          element.textContent = value;
        }
      }

      ownOrders = counts.ownOrders;
      this.drawOwnOrders();
    }

    // Draws a bulk toggle's count from the server's numbers, its numbers and its text, then its box from the count, each where the page holds it.
    const drawCount = ({ box, count, enabled, total, unit }: BulkCount & { readonly box: Nullable<Element>; readonly count: Nullable<Element> }): void => {

      if(count) {

        count.setAttribute("data-enabled", String(enabled));
        count.setAttribute("data-total", String(total));
        count.textContent = bulkCountText({ enabled, total, unit });
      }

      if(box instanceof HTMLInputElement) {

        this.drawBulkToggle(box);
      }
    };

    // Apply the scope toggles' counts from the server's values. The payload's own scopes are walked, so the page names no scope of its own.
    if(countsApply && patch.scopeCounts) {

      for(const [ scope, scopeCounts ] of Object.entries(patch.scopeCounts)) {

        drawCount({ box: document.querySelector(".scope-toggle[data-scope=\"" + scope + "\"]"),
          count: document.querySelector(".quick-action-count[data-scope=\"" + scope + "\"]"), enabled: scopeCounts.enabled, total: scopeCounts.total,
          unit: SCOPE_COUNT_UNIT });
      }
    }

    // Apply the HDHR bulk toggle's count from the server's values.
    if(countsApply && patch.hdhrCounts) {

      drawCount({ box: document.getElementById("hdhr-bulk-toggle"), count: document.getElementById("hdhr-bulk-count"), enabled: patch.hdhrCounts.enabled,
        total: patch.hdhrCounts.total });
    }

    // Apply the tag bulk toggles' counts from the server's values. A tag's box and count are found by comparing their tag with it rather than by building a
    // selector from it, so a tag can match its own toggle or none.
    if(countsApply && patch.tagCounts) {

      const tagBoxes = Array.from(document.querySelectorAll(".tag-bulk-toggle"));
      const tagCountSpans = Array.from(document.querySelectorAll("[data-tag-count]"));

      for(const [ tagName, tagCounts ] of Object.entries(patch.tagCounts)) {

        drawCount({ box: tagBoxes.find((box) => box.getAttribute("data-tag") === tagName) ?? null,
          count: tagCountSpans.find((count) => count.getAttribute("data-tag-count") === tagName) ?? null, enabled: tagCounts.count, total: tagCounts.total });
      }
    }

    // Apply channel logos from a logo map, each stamped on its row for processLogos to render. A row whose entry is held keeps the URL on its record as well,
    // because the held render may predate the logo, and the release stamps it again.
    for(const [ key, logoUrl ] of Object.entries(patch.logos ?? {})) {

      const held = heldRows.get(key);

      if(held) {

        held.logo = logoUrl;
      }

      displayRowOf(key)?.querySelector(".channel-name-cell")?.parentElement?.setAttribute("data-logo", logoUrl);
    }

    // The post-update: the tag column filter applied again, the Sources cells' icons drawn and any new logos rendered. Inserted rows arrive without the filter's
    // class and with their service spans bare, the icon pass running once over whatever landed.
    const rowsLanded = (patch.rows?.length ?? 0) > 0;

    if(rowsLanded) {

      this.refilter();
      processServiceDisplays();
    }

    if(patch.logos || rowsLanded) {

      this.processLogos();
    }

    dropdowns.follow();

    // Land the focus insertRow noted on the control of the same cell and action, through the walk a hidden row hands the focus to its neighbor by, the page
    // following it only where the window showed the control as its row went.
    const carry = carriedFocus;

    carriedFocus = null;

    if(!carry) {

      return;
    }

    focusInRows(carry.key, (row) => {

      const cell = row.children[carry.cellAt];

      return cell ? (tabStops(cell).find((control) => actionOf(control, cell) === carry.action) ?? null) : null;
    }, carry.follow);
  },

  // The tag column filter, a view filter that shows or hides rows by their data-channel-tags attribute, kept for the page's life alone and reset at each load. Every
  // tag checkbox starts checked, showing every row, and unchecking a tag hides each row whose every tag has its box unchecked. A tag the page holds no box for,
  // which a patch from another page can carry, counts as checked, as every box starts, so a row holding it stays shown until a reload draws its box.
  applyTagColumnFilter(): void {

    const uncheckedTags = new Set(this.tagFilterState().unchecked);
    const allChecked = uncheckedTags.size === 0;

    for(const row of document.querySelectorAll(CHANNEL_ROWS)) {

      if(allChecked) {

        row.classList.remove("tag-filtered");

        continue;
      }

      row.classList.toggle("tag-filtered", splitTagList(row.getAttribute("data-channel-tags")).every((channelTag) => uncheckedTags.has(channelTag)));
    }

    // The playlist hint shows while the filter is on, so a user can press it to see the playlist address the filter names.
    const hintButton = document.getElementById("playlist-hint-btn");

    if(hintButton) {

      hintButton.hidden = allChecked;
    }

    // The toggle names what a press does: Show All while a tag is unchecked, Show None while every tag is checked.
    const toggle = document.getElementById(TAG_FILTER_TOGGLE.id);

    if(toggle) {

      toggle.textContent = allChecked ? TAG_FILTER_TOGGLE.showNone : TAG_FILTER_TOGGLE.showAll;
    }
  },

  // A channel's display row, null while the table holds none for it, which every feature reads a row through. An update rebuilds a row as a new element, so each
  // read finds the row anew.
  displayRow(key: string): Nullable<HTMLElement> {

    return displayRowOf(key);
  },

  /* Draw a Quick Actions toggle's box from the numbers its row's count carries: checked when every channel of a nonzero total counts, and partial when some do. The
   * apply calls this as its counts land, the bulk toggles as the page loads and as a toggle's request settles, because a press leaves the box on the direction it
   * asked for and a refused, failed or declined toggle leaves the count where it stood, so every writer draws a box by this one rule.
   */
  drawBulkToggle(box: HTMLInputElement): void {

    const count = elementIn(ancestorOf(box, "label", HTMLLabelElement), ".quick-action-count", HTMLElement);

    drawCheckboxState(box, { enabled: Number(attributeOf(count, "data-enabled")), total: Number(attributeOf(count, "data-total")) });
  },

  /* Write the Services tab's count card and the link's note from the newest counts the page has applied, each gone at zero, since any write can change how many
   * channels hold an order of their own. The apply calls this as its counts land, and the Services features call it after they place a panel or a link, because
   * that markup carries the count of its own render, which can be older than the counts the page has applied. With no counts applied yet the markup's own count
   * stands.
   */
  drawOwnOrders(): void {

    const count = ownOrders;

    if(count === null) {

      return;
    }

    const card = document.getElementById("own-order-card");

    if(card) {

      card.hidden = (count === 0);
      pageElement("#own-order-count", HTMLElement).textContent = ownOrderLabel(count).sentence;
    }

    const note = document.getElementById("own-order-note");

    if(note) {

      note.hidden = (count === 0);
      note.textContent = ownOrderLabel(count).note;
    }
  },

  // The form the editor shell holds for a channel, null when it holds another channel's or none, which every feature reads a channel's edit form through.
  editorForm(key: string): Nullable<HTMLFormElement> {

    return editorForm(key);
  },

  // The channel whose form the editor shell holds, null when it holds none. One shell serves every channel, so every read of an open editor compares this key.
  editorKey(): Nullable<string> {

    return document.getElementById(CHANNEL_EDITOR_IDS.shell)?.getAttribute("data-channel-key") ?? null;
  },

  // The state of a row's editors, which decides what an update for the row does and whether an edit form that lands for the row is placed. The cell editor counts
  // as changed whenever it is open, because its save sends only the field typed and only when it changed.
  editorState(key: string): EditorState {

    if(this.rowControl(key, "input.inline-edit")) {

      return "changed";
    }

    const form = editorForm(key);

    if(!form) {

      return "none";
    }

    return (formState(form) === formBaselines.get(form)) ? "untouched" : "changed";
  },

  // Give the control a selector names in a channel's display row the focus while the row shows, a row the stylesheet hides handing it to the same control of its
  // nearest shown neighbor. Every carry of a focus through a rebuild of a row goes through focusInRows, the walk this shares with applyPatch's landing.
  focusRowControl(key: string, selector: string): void {

    focusInRows(key, (row) => {

      const control = row.querySelector(selector);

      return (control instanceof HTMLElement) ? control : null;
    });
  },

  /* Insert or replace a channel's display row, removing the display row with the same key first, as an edit or an override of a builtin channel does, ahead of the
   * first row the channel order places after it under the table's sort field and direction. The order is the one comparison the server's render sorts by, its
   * values in the direction, then its names and its keys ascending, under one English collation, so the row lands where the next render puts it, and a row a patch
   * puts back among rows it ties with on value and name returns to its place by its key.
   *
   * A focus on a control of the row this removes is noted before it goes, for applyPatch to land on the new row's control of the same cell and action. The cell and
   * the action name the control rather than its place among the row's controls, because a row's controls change between renders, the actions cell holding
   * placeholders in place of Login and Last tune once the channel is disabled. The action is the one a press on the control dispatches, read the dispatcher's
   * way, because the number and station ID cells' buttons carry none of their own and a press on one reaches its cell's. The note keeps whether the window
   * showed the control, so the page follows a focus a person can see and never brings back one a person scrolled away from, as a background redraw of the row would.
   */
  insertRow(displayRow: Markup, key: string): void {

    const table = document.querySelector(".channel-table");
    const tbody = table?.querySelector("tbody");

    if(!table || !tbody || !displayRow) {

      return;
    }

    const old = displayRowOf(key);
    const cells = old ? Array.from(old.children) : [];
    const held = document.activeElement;
    const cell = cells.find((each) => each.contains(held));
    const action = (cell && held) ? actionOf(held, cell) : null;

    if(cell && held && action) {

      const box = held.getBoundingClientRect();

      carriedFocus = { action, cellAt: cells.indexOf(cell), follow: (box.bottom > 0) && (box.top < window.innerHeight), key };
    }

    old?.remove();

    const temp = document.createElement("tbody");

    placeMarkup(temp, displayRow);

    const newDisplayRow = temp.firstElementChild;

    if(!newDisplayRow) {

      throw new Error("The display row for " + key + " holds no row.");
    }

    const { direction, field } = sortOrderOf(table);
    const entry = readSortEntry(newDisplayRow, field);
    const rows = Array.from(tbody.querySelectorAll(CHANNEL_ROWS));
    const next = rows.find((row) => compareChannels(entry, readSortEntry(row, field), direction) < 0) ?? null;

    tbody.insertBefore(newDisplayRow, next);
    this.processLogos();
  },

  // Put the form the server built for a channel in the editor shell, in place of what it holds, take the title the form carries, and open the dialog. A reload's
  // open changes nothing, because the dialog is already open.
  placeEditForm(key: string, markup: Markup): void {

    const shell = document.getElementById(CHANNEL_EDITOR_IDS.shell);

    if(!(shell instanceof HTMLDialogElement) || !displayRowOf(key) || !markup) {

      return;
    }

    sendProfileReferenceHome();
    placeMarkup(pageElement("#" + CHANNEL_EDITOR_IDS.content, HTMLElement), markup);
    shell.setAttribute("data-channel-key", key);
    pageElement("#" + CHANNEL_EDITOR_IDS.title, HTMLElement).textContent = attributeOf(elementById(editFormId(key), HTMLElement), "data-editor-title");
    modalDialog.open(shell);
  },

  // Render each row's logo the page holds and has not rendered yet, from its data-logo attribute, through channelDisplayHtml side by side with the name. The page
  // calls this as it loads and after each change that inserts server-rendered rows.
  processLogos(): void {

    for(const cell of document.querySelectorAll("td[data-logo]:not([data-logo-processed])")) {

      const url = attributeOf(cell, "data-logo");
      const nameSpan = cell.querySelector(".channel-name-cell");

      if(url && nameSpan) {

        placeMarkup(nameSpan, channelDisplayHtml({ logoClass: ROW_LOGO_CLASS, logoUrl: url, mode: "both", name: nameSpan.textContent, textClass: ROW_TEXT_CLASS }));
        cell.setAttribute("data-logo-processed", "1");
      }
    }
  },

  // Record a channel's edit form serialization as the form opens, the baseline editorState compares the open form against. The channel editor calls this on every
  // form it places, so a form loaded again on a new render compares against that render.
  recordEditForm(key: string): void {

    const form = editorForm(key);

    if(form) {

      formBaselines.set(form, formState(form));
    }
  },

  // Re-apply the tag column filter, the one filter the page holds, after the server renders a row. The server never renders its class, so a rebuilt row it hides
  // would show, and while every tag checkbox is checked a rebuilt row is already right, so it does not run.
  refilter(): void {

    if(this.tagFilterState().unchecked.length > 0) {

      this.applyTagColumnFilter();
    }
  },

  // Send the reference home when a node about to leave the page holds it, so the page keeps its one panel.
  releaseProfileReference(node: Node): void {

    if(node.contains(document.getElementById(CHANNEL_EDITOR_IDS.profileReference))) {

      sendProfileReferenceHome();
    }
  },

  // Apply the entry held for a row once its editors have closed, with the logo stamped while it waited. Each editor's close calls this, and while any editor of
  // the row is still open it changes nothing, so the entry waits for the last of them to close.
  releaseRow(key: string): void {

    if(!heldRows.has(key) || (this.editorState(key) !== "none")) {

      return;
    }

    applyHeld(key);
  },

  // Empty the shell and close the dialog as a channel's editor closes, a question the editor asked closing with it as its own. A close for a channel the shell does
  // not hold leaves an open editor alone.
  removeEditForm(key: string): void {

    if(this.editorKey() !== key) {

      return;
    }

    const shell = pageElement("#" + CHANNEL_EDITOR_IDS.shell, HTMLDialogElement);

    sendProfileReferenceHome();
    pageElement("#" + CHANNEL_EDITOR_IDS.content, HTMLElement).replaceChildren();
    shell.removeAttribute("data-channel-key");
    modalDialog.close(shell);
  },

  // Remove a channel's display row from the table. An editor open on the channel closes with it and says why, because a save from it would write the removed
  // channel back.
  removeRow(key: string): void {

    displayRowOf(key)?.remove();

    if(this.editorKey() !== key) {

      return;
    }

    this.removeEditForm(key);
    showToast("This channel was removed, so its editor closed.", { type: "info" });
  },

  // The control a selector names in a channel's display row, found anew because an update can rebuild the row, or null with no such row or control. Every read of
  // a row's control that a rebuild can replace goes through here.
  rowControl(key: string, selector: string): Nullable<HTMLElement> {

    const control = displayRowOf(key)?.querySelector(selector);

    return (control instanceof HTMLElement) ? control : null;
  },

  // Show the profile reference beside a link where it stands, or close it there with none, the add form's link and the panel's own close button reaching it
  // through here.
  setProfileReference(link: Nullable<Element>): void {

    setProfileReference(link);
  },

  // Show the profile reference beside a link in the editor, because the page behind the dialog is out of reach, leaving a mark where it stands.
  showProfileReferenceAt(hint: Element): void {

    const reference = pageElement("#" + CHANNEL_EDITOR_IDS.profileReference, HTMLElement);

    if(!profileReferenceHome) {

      profileReferenceHome = document.createComment("profile reference");
      reference.before(profileReferenceHome);
    }

    hint.after(reference);
    setProfileReference(elementIn(hint, PROFILE_REFERENCE_LINK, HTMLElement));
  },

  // The control a selector names in a channel's display row while its row and its own cell show, read as focusInRows reads a row, or null otherwise. A row menu's
  // opener reads its control through here, so a menu whose row a filter hid or whose column was hidden closes rather than standing beside nothing.
  shownRowControl(key: string, selector: string): Nullable<HTMLElement> {

    const control = this.rowControl(key, selector);
    const row = control?.closest("tr");
    const cell = control?.closest("td");

    return (control && row && cell && shows(row) && shows(cell)) ? control : null;
  },

  // Sort the channel table by a field, a second press on the same field turning the direction, and save the sort as a display preference.
  sort(field: string): void {

    const table = document.querySelector(".channel-table");

    if(!table) {

      return;
    }

    const current = sortOrderOf(table);
    const dir = (field === current.field) ? ((current.direction === "asc") ? "desc" : "asc") : "asc";

    table.setAttribute("data-sort-field", field);
    table.setAttribute("data-sort-dir", dir);

    const tbody = elementIn(table, "tbody", HTMLElement);
    const entries = Array.from(tbody.querySelectorAll(CHANNEL_ROWS), (displayRow) => ({ displayRow, sortEntry: readSortEntry(displayRow, field) }));

    // Rows order as the server's render orders them, each read once, through the channel order's one comparison: the sort values in the direction, then the
    // names and the keys ascending whatever the direction, so each group reads alphabetically and rows that tie on value and name stand in key order, under one
    // English collation.
    entries.sort((a, b) => compareChannels(a.sortEntry, b.sortEntry, dir));
    tbody.append(...entries.map((entry) => entry.displayRow));

    // Each header's sort state: the sorted header's arrow and aria-sort, and neither on any other. The label and its button are never written, so a header's
    // focused button keeps its focus through the sort it pressed.
    for(const header of table.querySelectorAll("th.sortable")) {

      const marks = (attributeOf(header, "data-sort-field") === field) ? sortMarks(dir) : null;

      elementIn(header, ".sort-arrow", HTMLElement).textContent = marks ? " " + marks.arrow : "";

      if(marks) {

        header.setAttribute("aria-sort", marks.ariaSort);
      } else {

        header.removeAttribute("aria-sort");
      }
    }

    void persistDisplayPrefs({ sortDirection: dir, sortField: field });
  },

  // The order the table's rows stand in, which the Quick Actions auto-number sends so it numbers channels in the order the user sees them.
  sortOrder(): SortOrder {

    return sortOrderOf(pageElement(".channel-table", HTMLElement));
  },

  // The tag filter's state, read anew from its boxes, which the filter, its toggle and the playlist address it names each read it through.
  tagFilterState(): TagFilterState {

    const boxes = Array.from(document.querySelectorAll(".tag-filter-checkbox")).filter((box) => box instanceof HTMLInputElement);
    const checked: string[] = [];
    const unchecked: string[] = [];

    for(const box of boxes) {

      (box.checked ? checked : unchecked).push(attributeOf(box, "data-tag"));
    }

    return { boxes, checked, unchecked };
  }
};

/**
 * Starts the channel table: the measure of the bar's height, which the table's heading cells stick under as the page scrolls, written on the root, and the
 * actions its tag column filter and its sortable headers run.
 * @param signal - The page's signal, which owns the bar's measure.
 */
export function startChannelTable(signal: AbortSignal): void {

  keepHeightProperty(pageElement(".header", HTMLElement), { holder: document.documentElement, property: BAR_HEIGHT_PROPERTY, signal });

  registerAction(ACTIONS.applyTagColumnFilter, () => {

    channelTable.applyTagColumnFilter();
  });

  registerAction(ACTIONS.channelTableSort, (target) => {

    channelTable.sort(attributeOf(target, "data-field"));
  });
}
