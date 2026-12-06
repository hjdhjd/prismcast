/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * columns.ts: What the channel table shows: its optional columns, which the column picker saves as a display preference, and its disabled channels, which Show
 * disabled keeps in the browser's storage.
 */

import { QUICK_ACTION_IDS, SHOW_DISABLED } from "../../routes/config/channels/menus.shared.ts";
import { safeStorageGetFlag, safeStorageSetFlag } from "../kit/storage.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { persistDisplayPrefs } from "../kit/channelTable/displayPrefs.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";

// The storage key Show disabled keeps its choice under, present only while it shows them.
const SHOW_DISABLED_KEY = "prismcast-show-disabled-channels";

// The Quick Actions section each optional column gates, by the column's field, which a picker box of any column indexes and the shared divider counts.
const QUICK_ACTIONS: Readonly<Record<string, string>> = QUICK_ACTION_IDS.sections;

// The optional columns the server last accepted: the ones the served picker checks as the page loads, and then the ones each save that lands sent.
let savedColumns: readonly string[] = [];

// Show disabled's box and the channel table, each null on a page without it, which the toggle and the start-up each read once and hand the applier.
function showDisabledElements(): { readonly box: Nullable<HTMLInputElement>; readonly table: Nullable<Element> } {

  const box = document.getElementById(SHOW_DISABLED.box);

  return { box: (box instanceof HTMLInputElement) ? box : null, table: document.querySelector(".channel-table") };
}

// Show or hide the disabled predefined channels, writing the table's class and Show disabled's box each where it stands: the one applier the toggle and the
// start-up share, which leaves the stored choice to the toggle.
function applyShowDisabled({ box, show, table }: { readonly box: Nullable<HTMLInputElement>; readonly show: boolean; readonly table: Nullable<Element> }): void {

  table?.classList.toggle(SHOW_DISABLED.hidingClass, !show);

  if(box) {

    box.checked = show;
  }
}

/**
 * Shows or hides the disabled predefined channels as Show disabled reads, and keeps the choice.
 */
export function toggleDisabledVisibility(): void {

  const { box, table } = showDisabledElements();

  if(!table || !box) {

    return;
  }

  applyShowDisabled({ box, show: box.checked, table });
  safeStorageSetFlag(SHOW_DISABLED_KEY, box.checked);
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
 * saves end on the columns of the answer that lands last rather than on a refused change. A save whose request fails keeps the change and says why, unless an
 * earlier save's answer has already set its box back: a column pressed while another column's save is still out has its box reset by that save's answer, and its
 * own failed request then leaves it reset, the failure's toast naming no reset.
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

  const field = attributeOf(checkbox, "data-col-field");
  const section = QUICK_ACTIONS[field];

  // The Tags column's section and its own divider show and hide together, outside the shared divider's count, so only the boxes of the sections it counts move
  // it. A page served while the tag vocabulary holds no tag carries neither Tags element, and an element the page lacks is passed over.
  const gated = (field === "tags") ? Object.values(QUICK_ACTION_IDS.tags) : (section ? [section] : []);

  for(const id of gated) {

    const element = document.getElementById(id);

    if(element) {

      element.hidden = !checkbox.checked;
    }
  }

  if(!section) {

    return;
  }

  const divider = document.getElementById(QUICK_ACTION_IDS.divider);
  const anyVisible = Object.values(QUICK_ACTIONS).some((id) => document.getElementById(id)?.hidden !== true);

  if(divider) {

    divider.hidden = !anyVisible;
  }
}

/**
 * Starts what the channel table shows: the columns the served picker checks as the ones the server last accepted, Show disabled as the browser's storage keeps it,
 * and the actions of both.
 */
export function startColumns(): void {

  savedColumns = checkedColumns();

  if(safeStorageGetFlag(SHOW_DISABLED_KEY)) {

    applyShowDisabled({ ...showDisabledElements(), show: true });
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
