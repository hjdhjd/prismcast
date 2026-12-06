/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tagDropdown.ts: The channel table's inline tag menu, one menu every row shares, which a row's tags cell opens and which saves the tags it changed as it closes,
 * unless Escape closes it.
 */

import { ancestorOf, attributeOf } from "../kit/dom.ts";
import { joinTagList, splitTagList } from "../../config/channels/userChannels.shared.ts";
import { saveRowCells, trackRowSave } from "./inlineEdit.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { CHANNEL_MENU_IDS } from "../../routes/config/channels/menus.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";

/* One menu serves every row: a press on a row's tags cell, whose button fills the cell, draws the boxes from the cell's data-tags attribute and names that button
 * as the menu's, and the hook that runs before the menu hides, on every close, saves the change it holds. Escape cancels, as it does in a table cell and in a
 * tag's rename: the menu's cancel drops the open edit before that hook runs, so the row keeps the tags it had.
 */

/**
 * The menu's open state: the channel it edits and the tags it opened with, sorted and joined.
 */
interface OpenTagDropdown {

  readonly key: string;
  readonly original: string;
}

// The cell's button, which opens the menu and takes the focus back as it closes, and which a rebuild of the row can replace.
const TAGS_BUTTON = ".col-tags .editable-cell-button";

// The menu's open state, null while it is closed.
let activeTagDropdown: Nullable<OpenTagDropdown> = null;

// The key a tag list compares by, its tags sorted and joined, so lists holding the same tags in any order compare equal.
function tagKey(tags: readonly string[]): string {

  return joinTagList(tags.toSorted());
}

/**
 * Reads the channel the open menu edits.
 * @returns The channel's key, or null while the menu is closed.
 */
export function tagDropdownKey(): Nullable<string> {

  return activeTagDropdown?.key ?? null;
}

/* Save the inline tag menu's edits, from its before-close hook. Every box's change is batched into a single request when the menu closes, and comparing the sorted
 * tag list against the sorted list captured at open skips the request when the changes net out to no change. The request is tracked as its row's save in flight,
 * so an Edit on the row opens on the rows its patch renders. The patch rebuilds the row, so the focus the cell's button holds as the answer lands, where the close
 * hands back a focus the menu held, goes to the rebuilt row's button, or a neighbor row's when the tag filter hides the rebuilt row. It is read when the answer lands
 * rather than as the hook starts, because the close hands the focus back only after its hooks run.
 */
export async function saveTagDropdownIfChanged(): Promise<void> {

  const menu = document.getElementById(CHANNEL_MENU_IDS.rowTags);

  if(!activeTagDropdown || !menu) {

    return;
  }

  const { key, original } = activeTagDropdown;
  const tags = Array.from(menu.querySelectorAll<HTMLInputElement>(".inline-tag-checkbox"), (box) => box.checked ? attributeOf(box, "data-tag") : null)
    .filter((tag) => tag !== null);
  const newValue = tagKey(tags);

  // The open state goes before the request, so a second open of this or another cell's menu is not blocked by the save in flight.
  activeTagDropdown = null;

  if(newValue === original) {

    return;
  }

  await trackRowSave(key, async () => {

    await saveRowCells(key, { body: { tags }, failure: "Failed to update tags" });
  });
}

/**
 * Opens the inline tag menu beside a row's tags cell, its boxes drawn from the cell's data-tags attribute, or closes it when it is open for that row. The menu's
 * close hands the focus back to the cell's button the row holds as it closes.
 * @param button - The tags cell's button.
 * @param event - The press.
 */
export function toggleInlineTagDropdown(button: HTMLElement, event: Event): void {

  const menu = document.getElementById(CHANNEL_MENU_IDS.rowTags);

  if(!menu) {

    return;
  }

  const cell = ancestorOf(button, "td", HTMLTableCellElement);
  const key = attributeOf(cell, "data-key");

  dropdowns.press(button, event, {

    draw: () => {

      const currentTags = splitTagList(cell.getAttribute("data-tags"));
      const tagSet = new Set(currentTags);

      for(const box of menu.querySelectorAll<HTMLInputElement>(".inline-tag-checkbox")) {

        box.checked = tagSet.has(attributeOf(box, "data-tag"));
      }

      activeTagDropdown = { key, original: tagKey(currentTags) };
    },
    here: activeTagDropdown?.key === key,
    menu,
    opener: () => channelTable.shownRowControl(key, TAGS_BUTTON)
  });
}

/**
 * Starts the inline tag menu: the hook that saves its change before it hides, which saves it on every close but Escape's, the cancel that drops the change as
 * Escape closes the menu, ahead of the hook, and its action.
 */
export function startTagDropdown(): void {

  dropdowns.register(CHANNEL_MENU_IDS.rowTags, {

    beforeHide: () => {

      void saveTagDropdownIfChanged();
    },
    cancel: () => {

      activeTagDropdown = null;
    }
  });

  registerAction(ACTIONS.toggleInlineTagDropdown, (target, event) => {

    toggleInlineTagDropdown(target, event);
  });
}
