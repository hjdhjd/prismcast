/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * inlineEdit.ts: The channel table's edits in a row's own cells: the channel number and station ID cell editor and the HDHomeRun box, with the record of the saves
 * each row has in flight.
 */
import { attributeOf, placeMarkup } from "../kit/dom.ts";
import { extractErrorMessage, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Answer } from "../kit/answers.ts";
import type { ChannelSave } from "../../routes/config/channels/endpoints/crud.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { channelTable } from "../kit/channelTable.ts";
import { markupOf } from "../../utils/markup.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * A channel edit's answer and whether its response's status was ok.
 */
interface ChannelEditAnswer {

  readonly answer: Answer<ChannelSave>;
  readonly ok: boolean;
}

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

/**
 * Sends a partial update of a channel's record from its row: its cell editor's, its HDHomeRun box's and the inline tag menu's.
 * @param key - The channel's key.
 * @param body - The fields the update changes.
 * @returns The answer and whether the response's status was ok.
 */
export async function patchChannel(key: string, body: Readonly<Record<string, unknown>>): Promise<ChannelEditAnswer> {

  const response = await fetch("/config/channels/" + encodeURIComponent(key), {

    body: JSON.stringify(body),
    headers: { "Accept": "application/json", "Content-Type": "application/json" },
    method: "PATCH"
  });

  return { answer: await readAnswer<ChannelSave>(response), ok: response.ok };
}

/**
 * Edits a channel number or station ID cell in place. A press on the cell, or on its button, replaces its content with an input, a number input for the channel
 * number and a text input for the station ID. Enter or blur sends the channel's record a typed partial update, the channel number parsed as an integer and an empty
 * station ID or channel number sent as null to clear the field. Escape cancels and restores the original value, and marks the editor saving first, so a blur the
 * input's removal fires saves nothing. The cell's data attributes carry the field name, channel key, and current value so one handler serves the channel number and
 * station ID cells alike. Every way the input closes - Escape, an unchanged value, a failed save and a saved one after its patch applies - goes through closeCell,
 * which restores the cell and releases the update its row held while the input was open, so a saved value lands in the release's one rebuild. An input holding the
 * focus as it closes, as Enter and Escape leave it, hands the focus to the cell's button in the row the release leaves, and a blur, which moved the focus on purpose,
 * leaves it where it went.
 *
 * The input's keydown and blur listeners live and end with the input, which the close takes away, and close over its saving mark.
 * @param td - The cell.
 */
export function startInlineEdit(td: HTMLElement): void {

  if(td.querySelector("input.inline-edit")) {

    return;
  }

  const field = attributeOf(td, "data-field");
  const key = attributeOf(td, "data-key");
  const value = td.getAttribute("data-value") ?? "";
  const original = markupOf(td);
  const input = document.createElement("input");

  input.type = (field === "channelNumber") ? "number" : "text";
  input.className = "inline-edit";
  input.value = value;
  td.replaceChildren();
  td.appendChild(input);
  input.focus();
  input.select();

  let saving = false;

  const closeCell = (): void => {

    const focused = td.contains(document.activeElement);

    placeMarkup(td, original);
    channelTable.releaseRow(key);

    if(focused) {

      channelTable.focusRowControl(key, "[data-field=\"" + field + "\"] .editable-cell-button");
    }
  };

  const save = async (): Promise<void> => {

    if(saving) {

      return;
    }

    saving = true;

    const newValue = input.value.trim();

    if(newValue === value) {

      closeCell();

      return;
    }

    const body: Record<string, Nullable<number | string>> = {};

    if(field === "channelNumber") {

      body["channelNumber"] = newValue ? Number.parseInt(newValue, 10) : null;
    } else if(field === "stationId") {

      body["stationId"] = newValue || null;
    } else {

      body[field] = newValue;
    }

    await trackRowSave(key, async () => {

      try {

        const { answer, ok } = await patchChannel(key, body);

        if(ok && answer.success) {

          channelTable.applyPatch(answer.patch);
        } else {

          showToast(extractErrorMessage(answer, "Failed to save."), { type: "error" });
        }
      } catch(error) {

        // eslint-disable-next-line no-console -- The toast says the value did not save, so the console alone carries what failed.
        console.error("Channel inline edit failed.", error);
        showToast("Failed to save: " + thrownMessage(error), { type: "error" });
      }

      closeCell();
    });
  };

  input.addEventListener("keydown", (event) => {

    if(event.key === "Enter") {

      event.preventDefault();
      void save();
    } else if(event.key === "Escape") {

      saving = true;
      closeCell();
    }
  });

  input.addEventListener("blur", () => {

    if(!saving) {

      void save();
    }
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

  const key = attributeOf(checkbox, "data-key");

  try {

    const { answer, ok } = await patchChannel(key, { hdhrEnabled: checkbox.checked });

    if(ok && answer.success) {

      channelTable.applyPatch(answer.patch);

      return;
    }

    showToast(extractErrorMessage(answer, "Failed to update HDHR setting."), { type: "error" });
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the setting did not save, so the console alone carries what failed.
    console.error("HDHR setting update failed.", error);
    showToast("Failed to update HDHR setting: " + thrownMessage(error), { type: "error" });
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
