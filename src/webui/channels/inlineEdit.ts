/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * inlineEdit.ts: The channel table's edits in a row's own cells: the channel number and station ID cell editor and the HDHomeRun box, with the one save of a row's
 * cells they and the inline tag menu make and the record of the saves each row has in flight.
 */

import type { ChannelSave, InlineEditBody } from "../../routes/config/channels/endpoints/crud.shared.ts";
import { attributeOf, placeMarkup } from "../kit/dom.ts";
import { requestAnswer, sendJson } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { Answer } from "../kit/answers.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { channelRoute } from "../../routes/config/channels/endpoints/crud.shared.ts";
import { channelTable } from "../kit/channelTable/channelTable.ts";
import { markupOf } from "../../utils/rules/markup.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { startEditInPlace } from "./editInPlace.ts";

/* The saves in flight per channel key, the cell editor's and the inline tag dropdown's. Each is tracked as the promise of its request together with what follows it,
 * the patch it applies and the cell editor's close. The channel editor awaits its row's saves before it opens, so the editor opens on the rows they render rather
 * than over their patch, which the open form would hold and a save from it would write back.
 */
const rowSaves = new Map<string, Set<Promise<void>>>();

/**
 * Runs a save of a row's own cells as one of the row's saves in flight, until it and what follows it have run.
 * @param key - The channel's key.
 * @param save - The save.
 */
export async function trackRowSave(key: string, save: () => Promise<void>): Promise<void> {

  const pending = save();
  const saves = rowSaves.get(key) ?? new Set();

  saves.add(pending);
  rowSaves.set(key, saves);

  try {

    await pending;
  } finally {

    saves.delete(pending);

    if(saves.size === 0) {

      rowSaves.delete(key);
    }
  }
}

/**
 * Reads the saves a row has in flight.
 * @param key - The channel's key.
 * @returns The saves, or null with none in flight.
 */
export function rowSavesOf(key: string): Nullable<ReadonlySet<Promise<void>>> {

  return rowSaves.get(key) ?? null;
}

// Send a partial update of a channel's record from its row, the request every save of a row's own cells makes through saveRowCells.
async function patchChannel(key: string, body: InlineEditBody): Promise<Answer<ChannelSave>> {

  return sendJson<ChannelSave>("PATCH", channelRoute(key), body);
}

/**
 * Saves a partial update of a channel's record from its row's own cells, the one save the cell editor, the inline tag menu and the HDHomeRun box each make: it
 * sends the update, a failure shown in the caller's words, and applies the answer's patch once the save lands. The cell editor and the tag menu run it as their
 * row's save in flight, through trackRowSave, and the HDHomeRun box outside it.
 * @param key - The channel's key.
 * @param options - The update and the words a failure opens with.
 * @param options.body - The fields the update changes.
 * @param options.failure - The words a failed save's toast opens with.
 * @returns Whether the save landed.
 */
export async function saveRowCells(key: string, { body, failure }: { readonly body: InlineEditBody; readonly failure: string }): Promise<boolean> {

  const answer = await requestAnswer(async () => patchChannel(key, body), { failure });

  if(!answer) {

    return false;
  }

  channelTable.applyPatch(answer.patch);

  return true;
}

/**
 * Edits a channel number or station ID cell in place through the edit-in-place controller. A press on the cell, or on its button, replaces its content with an
 * input of class inline-edit, by which the channel table holds the row's updates while the edit stands: a number input for the channel number and a text input
 * for the station ID. A press inside the open input reaches the cell's action again, because the cell carries it, so a cell already holding an editor keeps it
 * and its typed value. Enter or blur sends the channel's record a typed partial update, the channel number parsed as an integer and an empty station ID or
 * channel number sent as null to clear the field. Escape cancels and restores the original value. The cell's data attributes carry the field name, channel
 * key, and current value so one handler serves the channel number and station ID cells alike. Every way the input closes - Escape, an unchanged value, a failed
 * save and a saved one after its patch applies - goes through closeCell, which restores the cell and releases the update its row held while the input was open,
 * so a saved value lands in the release's one rebuild, and a save's own close runs inside its tracking. An input holding the focus as it closes, as Enter and
 * Escape leave it, hands the focus to the cell's button in the row the release leaves, and a blur, which moved the focus on purpose, leaves it where it went.
 * @param td - The cell.
 */
export function startInlineEdit(td: HTMLElement): void {

  if(td.querySelector("input.inline-edit")) {

    return;
  }

  const field = attributeOf(td, "data-field");
  const key = attributeOf(td, "data-key");
  const original = markupOf(td);
  const input = document.createElement("input");

  input.type = (field === "channelNumber") ? "number" : "text";
  input.className = "inline-edit";

  const closeCell = (focused: boolean): void => {

    placeMarkup(td, original);
    channelTable.releaseRow(key);

    if(focused) {

      channelTable.focusRowControl(key, "[data-field=\"" + field + "\"] .editable-cell-button");
    }
  };

  startEditInPlace(input, {

    close: closeCell,
    open: (opened) => {

      td.replaceChildren(opened);
    },
    preventEscape: false,
    send: async (typed, close) => {

      const body: Record<string, Nullable<number | string>> = {};

      if(field === "channelNumber") {

        body["channelNumber"] = typed ? Number.parseInt(typed, 10) : null;
      } else if(field === "stationId") {

        body["stationId"] = typed || null;
      } else {

        body[field] = typed;
      }

      await trackRowSave(key, async () => {

        await saveRowCells(key, { body, failure: "Failed to save" });
        close();
      });
    },
    value: td.getAttribute("data-value") ?? ""
  });
}

/**
 * Sets a channel's HDHomeRun lineup inclusion from its row's box. A save that lands renders the row again from the server's answer, a box holding the focus handing
 * it to the rebuilt row's box. A save the server refuses, or one whose request fails, shows why and sets the box, while it is still the row's, to the state the row
 * was last rendered with, the one the server last accepted, so overlapping saves end in step with the server. A box a newer render has taken out of the page is left
 * alone, because that render already shows the server's state.
 * @param checkbox - The row's box.
 */
export async function toggleHdhr(checkbox: HTMLInputElement): Promise<void> {

  if(await saveRowCells(attributeOf(checkbox, "data-key"), { body: { hdhrEnabled: checkbox.checked }, failure: "Failed to update HDHR setting" })) {

    return;
  }

  if(checkbox.isConnected) {

    checkbox.checked = checkbox.defaultChecked;
  }
}

/**
 * Starts the edits in a row's own cells: the cell editor's and the HDHomeRun box's actions.
 */
export function startCellEditing(): void {

  registerAction(ACTIONS.startInlineEdit, (target) => {

    startInlineEdit(target);
  });

  registerAction(ACTIONS.toggleHdhr, (target) => {

    if(target instanceof HTMLInputElement) {

      void toggleHdhr(target);
    }
  });
}
