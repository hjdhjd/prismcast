/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * columns.ts: What the channel table shows: its optional columns, which the column picker saves as a display preference, and its disabled channels, which Show
 * disabled keeps in the browser's storage.
 */
import { safeStorageGet, safeStorageRemove, safeStorageSet } from "../kit/storage.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { persistDisplayPrefs } from "../kit/displayPrefs.ts";
import { registerAction } from "../kit/actionRegistry.ts";

// The storage key Show disabled keeps its choice under, present only while it shows them.
const SHOW_DISABLED_KEY = "prismcast-show-disabled-channels";

// The Quick Actions section each optional column gates, by the column's field.
const QUICK_ACTIONS: Readonly<Record<string, string>> = { channelNumber: "quick-action-autonumber", hdhrEnabled: "quick-action-hdhr" };

// The optional columns the server last accepted: the ones the served picker checks as the page loads, and then the ones each save that lands sent.
let savedColumns: readonly string[] = [];

/**
 * Shows or hides the disabled predefined channels as Show disabled reads, and keeps the choice.
 */
export function toggleDisabledVisibility(): void {

  const table = document.querySelector(".channel-table");
  const checkbox = document.getElementById("show-disabled-toggle");

  if(!table || !(checkbox instanceof HTMLInputElement)) {

    return;
  }

  if(checkbox.checked) {

    table.classList.remove("hide-disabled");
    safeStorageSet(SHOW_DISABLED_KEY, "true");
  } else {

    table.classList.add("hide-disabled");
    safeStorageRemove(SHOW_DISABLED_KEY);
  }
}

// The column picker's boxes, none when the page has no picker.
function columnBoxes(): Iterable<HTMLInputElement> {

  return document.querySelector(".column-picker-menu")?.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"][data-col-field]") ?? [];
}

// The optional columns the picker checks.
function checkedColumns(): string[] {

  return Array.from(columnBoxes()).filter((box) => box.checked).map((box) => attributeOf(box, "data-col-field"));
}

/**
 * Shows or hides an optional column as its picker box reads, and saves the columns as a display preference. Each answer sets every picker box to the columns the
 * server last accepted, a save that lands recording the columns it sent, and every column and the Quick Action sections they gate follow their boxes, so overlapping
 * saves end on the columns of the answer that lands last rather than on a refused change. A save whose request fails keeps the change, unless an earlier save's
 * answer has already set its box back: a column pressed while another column's save is still out has its box reset by that save's answer, and its own failed
 * request then leaves it reset with no toast saying so.
 * @param checkbox - The column's picker box.
 */
export async function toggleColumn(checkbox: HTMLInputElement): Promise<void> {

  const table = document.querySelector(".channel-table");

  if(!table) {

    return;
  }

  showColumn(table, checkbox);

  const columns = checkedColumns();
  const outcome = await persistDisplayPrefs({ visibleColumns: columns });

  if(outcome === "failed") {

    return;
  }

  if(outcome === "saved") {

    savedColumns = columns;
  }

  for(const box of columnBoxes()) {

    box.checked = savedColumns.includes(attributeOf(box, "data-col-field"));
    showColumn(table, box);
  }
}

// Show or hide an optional column as its picker box reads, with the Quick Action sections gated on that column's visibility.
function showColumn(table: Element, checkbox: HTMLInputElement): void {

  table.classList.toggle("hide-" + attributeOf(checkbox, "data-col-class"), !checkbox.checked);

  const section = QUICK_ACTIONS[attributeOf(checkbox, "data-col-field")];

  if(!section) {

    return;
  }

  const element = document.getElementById(section);

  if(element) {

    element.style.display = checkbox.checked ? "" : "none";
  }

  const divider = document.getElementById("quick-action-divider");
  const anyVisible = (document.getElementById("quick-action-autonumber")?.style.display !== "none") ||
    (document.getElementById("quick-action-hdhr")?.style.display !== "none");

  if(divider) {

    divider.style.display = anyVisible ? "" : "none";
  }
}

/**
 * Starts what the channel table shows: the columns the served picker checks as the ones the server last accepted, Show disabled as the browser's storage keeps it,
 * and the actions of both.
 */
export function startColumns(): void {

  savedColumns = checkedColumns();

  if(safeStorageGet(SHOW_DISABLED_KEY) === "true") {

    const checkbox = document.getElementById("show-disabled-toggle");

    document.querySelector(".channel-table")?.classList.remove("hide-disabled");

    if(checkbox instanceof HTMLInputElement) {

      checkbox.checked = true;
    }
  }

  registerAction(ACTIONS.toggleColumn, (target) => {

    if(target instanceof HTMLInputElement) {

      void toggleColumn(target);
    }
  });

  registerAction(ACTIONS.toggleDisabledVisibility, () => {

    toggleDisabledVisibility();
  });
}
