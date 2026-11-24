/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tagDropdown.ts: The channel table's inline tag menu, one shared menu a row's tags cell opens, which saves the tags it changed as it closes.
 */
import { dropdowns, toggleDropdown } from "../kit/dropdowns.ts";
import { extractErrorMessage, thrownMessage } from "../kit/answers.ts";
import { patchChannel, trackRowSave } from "./inlineEdit.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { attributeOf } from "../kit/dom.ts";
import { channelTable } from "../kit/channelTable.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/* One menu serves every row: its boxes are drawn from the cell's data-tags attribute before toggleDropdown shows it beside the cell, and the before-close hook, which
 * runs on every close, saves the change it holds.
 */

/**
 * The menu's open state: the channel it edits, the tags it opened with, sorted and joined, and the cell that opened it.
 */
interface OpenTagDropdown {

  readonly key: string;
  readonly original: string;
  readonly td: HTMLElement;
}

// The cell's button the menu's close hands the focus back to, which a rebuild of the row can replace.
const TAGS_BUTTON = ".col-tags .editable-cell-button";

// The menu's open state, null while it is closed.
let activeTagDropdown: Nullable<OpenTagDropdown> = null;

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

  const portal = document.getElementById("inline-tag-portal");

  if(!activeTagDropdown || !portal) {

    return;
  }

  const { key, original } = activeTagDropdown;
  const tags = Array.from(portal.querySelectorAll<HTMLInputElement>(".inline-tag-checkbox"), (box) => box.checked ? attributeOf(box, "data-tag") : null)
    .filter((tag) => tag !== null);
  const newValue = tags.toSorted().join(",");

  // The open state goes before the request, so a second open of this or another cell's menu is not blocked by the save in flight.
  activeTagDropdown = null;

  if(newValue === original) {

    return;
  }

  await trackRowSave(key, async () => {

    try {

      const { answer } = await patchChannel(key, { tags });

      if(answer.success) {

        channelTable.applyPatch(answer.patch);
      } else {

        showToast(extractErrorMessage(answer, "Failed to update tags."), { type: "error" });
      }
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says the tags did not save, so the console alone carries what failed.
      console.error("Tag edit failed to persist.", error);
      showToast("Failed to update tags: " + thrownMessage(error), { type: "error" });
    }
  });
}

/**
 * Opens the inline tag menu beside a row's tags cell, its boxes drawn from the cell's data-tags attribute, or closes it when that cell opened it. The press is
 * handed on, so a key's open gives the menu's first box the focus, and the menu's close hands the focus back to the cell's button the row holds as it closes.
 * @param td - The tags cell.
 * @param event - The press that opened it, none for an open no press made.
 */
export function toggleInlineTagDropdown(td: HTMLElement, event?: Event): void {

  const portal = document.getElementById("inline-tag-portal");

  if(!portal) {

    return;
  }

  const isOpen = activeTagDropdown?.td === td;

  dropdowns.close();

  if(isOpen) {

    return;
  }

  const key = attributeOf(td, "data-key");
  const currentTags = (td.getAttribute("data-tags") ?? "").split(",").filter((tag) => tag.length > 0);
  const tagSet = new Set(currentTags);

  for(const box of portal.querySelectorAll<HTMLInputElement>(".inline-tag-checkbox")) {

    box.checked = tagSet.has(attributeOf(box, "data-tag"));
  }

  toggleDropdown(td, { event, menu: portal, opener: () => channelTable.rowControl(key, TAGS_BUTTON) });
  activeTagDropdown = { key, original: currentTags.toSorted().join(","), td };
}

/**
 * Starts the inline tag menu: the before-close hook that saves its change, which runs on every close so whatever closes the menu saves it, and its action.
 */
export function startTagDropdown(): void {

  dropdowns.addHook(() => {

    void saveTagDropdownIfChanged();
  });

  registerAction(ACTIONS.toggleInlineTagDropdown, (target, event) => {

    toggleInlineTagDropdown(target, event);
  });
}
