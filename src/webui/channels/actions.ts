/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * actions.ts: The channel table's actions: a channel's delete, enable and disable, the copy menu every row shares, which copies a channel's stream address, and
 * the Quick Actions over every visible channel.
 */
import { extractErrorMessage, postJson, readAnswer, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { ChannelSave } from "../../routes/config/channels/endpoints/crud.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { PLAYLIST_HINT } from "../../routes/config/channels/http/playlistHint.shared.ts";
import { applyTagResponse } from "./tags.ts";
import { attributeOf } from "../kit/dom.ts";
import { channelTable } from "../kit/channelTable.ts";
import { copyToClipboard } from "../kit/clipboard.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

// The words a predefined channel scope's toggle names its channels by.
const SCOPE_LABELS: Readonly<Record<string, string>> = { all: "All predefined", east: "East predefined", pacific: "Pacific predefined" };

// The copy menu's id.
const COPY_MENU = "channel-copy-menu";

// The channel the copy menu is open for, which its items copy, null while it is closed.
let copyMenuKey: Nullable<string> = null;

/* Each Quick Actions toggle runs its action toward the direction its box shows, one request at a time. The direction a press asks for is recorded against its box
 * while the request runs, and a press on a box with a record sets the box back to that direction and sends nothing, so a second press during the wait never sends
 * the opposite. The record goes as the request settles, whatever the outcome, and the box is then drawn from its count. The box is never disabled for the wait,
 * because disabling a focused box can drop the keyboard's focus.
 */
const bulkToggleRequests = new Map<HTMLInputElement, boolean>();

/**
 * Deletes a channel once the user confirms.
 * @param key - The channel's key.
 */
export async function deleteChannel(key: string): Promise<void> {

  if(!confirm("Delete channel " + key + "?")) {

    return;
  }

  try {

    const response = await fetch("/config/channels/" + encodeURIComponent(key), { headers: { "Accept": "application/json" }, method: "DELETE" });
    const answer = await readAnswer<ChannelSave>(response);

    if(response.ok && answer.success) {

      showToast(answer.message ?? "", { type: "success" });
      channelTable.applyPatch(answer.patch);
    } else {

      showToast(extractErrorMessage(answer, "Failed to delete channel."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the channel was not deleted, so the console alone carries what failed.
    console.error("Channel delete request failed.", error);
    showToast("Failed to delete channel: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Enables or disables one predefined channel. The answer's patch rebuilds the row with the other button in the toggle's place, so a toggle holding the focus as a
 * success lands hands it to the rebuilt row's toggle, Enable for Disable or the reverse. A Disable whose row Show disabled then hides hands it to the toggle of the
 * nearest shown row after it that holds one, else of the nearest before it, passing over a user channel's row, which holds none, and with neither, nothing moves. A
 * refused or failed toggle moves no focus.
 * @param key - The channel's key.
 * @param enable - Whether the channel is enabled.
 */
export async function togglePredefinedChannel(key: string, enable: boolean): Promise<void> {

  try {

    const answer = await postJson("/config/channels/toggle-predefined", { enabled: enable, key });

    if(answer.success) {

      showToast("Channel " + key + " " + (enable ? "enabled" : "disabled") + "." + PLAYLIST_HINT, { type: "success" });
      channelTable.applyPatch(answer.patch);

      if(answer.persistenceWarning) {

        showToast(answer.persistenceWarning, { type: "warning" });
      }
    } else {

      showToast(extractErrorMessage(answer, "Failed to toggle channel."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the channel did not change, so the console alone carries what failed.
    console.error("Channel toggle request failed.", error);
    showToast("Failed to toggle channel: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Enables or disables every predefined channel of a scope.
 * @param enable - Whether the channels are enabled.
 * @param scope - The scope.
 */
export async function bulkTogglePredefined(enable: boolean, scope: string): Promise<void> {

  try {

    const answer = await postJson("/config/channels/bulk-toggle-predefined", { enabled: enable, scope });

    if(answer.success) {

      showToast((SCOPE_LABELS[scope] ?? "Predefined") + " channels " + (enable ? "enabled" : "disabled") + "." + PLAYLIST_HINT, { type: "success" });
      channelTable.applyPatch(answer.patch);

      if(answer.persistenceWarning) {

        showToast(answer.persistenceWarning, { type: "warning" });
      }
    } else {

      showToast(extractErrorMessage(answer, "Failed to toggle channels."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the channels did not change, so the console alone carries what failed.
    console.error("Bulk channel toggle failed.", error);
    showToast("Failed to toggle channels: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Numbers the visible channels in the table's sort order from the number Quick Actions holds once the user confirms, or clears their numbers when it holds none.
 * Visible here and in the HDHomeRun and tag Quick Actions means the server's set, the channels enabled and available under the service list, because these requests
 * send no row list, so the tag column filter does not narrow it and rows it hides are still numbered, toggled or tagged.
 */
export async function autoNumberChannels(): Promise<void> {

  const startInput = document.getElementById("auto-number-start");
  const raw = (startInput instanceof HTMLInputElement) ? startInput.value.trim() : "1";
  const clear = raw === "";
  const parsed = clear ? 0 : Number.parseInt(raw, 10);
  const start = (!clear && (Number.isNaN(parsed) || (parsed < 1))) ? 1 : parsed;
  const table = document.querySelector(".channel-table");

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty attribute names no field, so it falls back as an absent one does.
  const sortField = table ? (table.getAttribute("data-sort-field") || "name") : "name";

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty attribute names no direction, so it falls back as an absent one does.
  const sortDirection = table ? (table.getAttribute("data-sort-dir") || "asc") : "asc";
  const question = clear ? "Clear channel numbers from all visible channels?" : "Assign channel numbers starting from " + String(start) +
    " to all visible channels in the current sort order? This will overwrite existing numbers.";

  if(!confirm(question)) {

    return;
  }

  try {

    const answer = await postJson("/config/channels/auto-number", { sortDirection, sortField, start });

    if(answer.success) {

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the fallback stands in as for an absent one.
      showToast(answer.message || "Channels numbered.", { type: "success" });
      channelTable.applyPatch(answer.patch);
    } else {

      showToast(extractErrorMessage(answer, "Failed to auto-number channels."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the channels were not numbered, so the console alone carries what failed.
    console.error("Channel auto-numbering failed.", error);
    showToast("Failed to auto-number channels: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Includes every visible channel in the HDHomeRun lineup, or excludes them, once the user confirms. The tri-state box in Quick Actions passes the state it shows
 * after the press, so a press from checked excludes all and one from unchecked or partial includes all.
 * @param enable - Whether the channels are included.
 */
export async function bulkToggleHdhr(enable: boolean): Promise<void> {

  if(!confirm(enable ? "Include all visible channels in the HDHomeRun/Plex lineup?" : "Exclude all visible channels from the HDHomeRun/Plex lineup?")) {

    return;
  }

  try {

    const answer = await postJson("/config/channels/hdhr-bulk", { enable });

    if(answer.success) {

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the fallback stands in as for an absent one.
      showToast(answer.message || "HDHR settings updated.", { type: "success" });
      channelTable.applyPatch(answer.patch);
    } else {

      showToast(extractErrorMessage(answer, "Failed to update HDHR settings."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the lineup did not change, so the console alone carries what failed.
    console.error("HDHR bulk toggle failed.", error);
    showToast("Failed to update HDHR settings: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Adds a tag to every visible channel, or removes it. The tri-state box in Quick Actions passes the state it shows after the press: from checked, every channel
 * holding the tag, it removes, and from unchecked or partial it adds. The answer lands where every tag change lands, so the Tag Manager, the filter's menu and the
 * table follow it in one call.
 * @param tag - The tag.
 * @param add - Whether the tag is added.
 */
export async function bulkToggleTag(tag: string, add: boolean): Promise<void> {

  try {

    const answer = await postJson("/config/channels/bulk-tags", { action: add ? "add" : "remove", tag });

    if(answer.success) {

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message says nothing, so the fallback stands in as for an absent one.
      applyTagResponse(answer, answer.message || "Tags updated.");
    } else {

      showToast(extractErrorMessage(answer, "Failed to update tags."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the tags did not change, so the console alone carries what failed.
    console.error("Bulk tag update failed.", error);
    showToast("Failed to update tags: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Runs a Quick Actions toggle's action toward the direction its box shows, one request at a time, as the record of each box's request states.
 * @param box - The toggle's box.
 * @param action - The action, told the direction.
 */
async function runBulkToggle(box: HTMLInputElement, action: (on: boolean) => Promise<void>): Promise<void> {

  const asked = bulkToggleRequests.get(box);

  if(asked !== undefined) {

    box.checked = asked;
    box.indeterminate = false;

    return;
  }

  const on = box.checked;

  bulkToggleRequests.set(box, on);

  try {

    await action(on);
  } finally {

    bulkToggleRequests.delete(box);
    channelTable.drawBulkToggle(box);
  }
}

/**
 * Copies a channel's stream address, the HLS playlist or the MPEG-TS stream, as the copy menu's choice names it.
 * @param type - The protocol, hls for the playlist.
 * @param key - The channel's key.
 */
export function copyStreamUrl(type: string, key: string): void {

  void copyToClipboard((type === "hls") ? (location.origin + "/hls/" + key + "/stream.m3u8") : (location.origin + "/stream/" + key), "Stream URL copied to clipboard.");
}

/**
 * Opens the copy menu beside a row's copy button, or closes it when it is open for that row. Its items copy the channel the menu is open for, and its close hands
 * the focus back to the copy button the row holds as it closes.
 * @param button - The row's copy button.
 * @param event - The press.
 */
function toggleCopyMenu(button: HTMLElement, event: Event): void {

  const menu = document.getElementById(COPY_MENU);

  if(!menu) {

    return;
  }

  const key = attributeOf(button, "data-channel-key");

  dropdowns.press(button, event, {

    draw: () => {

      copyMenuKey = key;
    },
    here: copyMenuKey === key,
    menu,
    opener: () => channelTable.shownRowControl(key, ".btn-icon-copy")
  });
}

/**
 * Starts the channel table's actions: the Quick Actions boxes drawn from their counts, because HTML has no attribute for a partial box, so the page draws each box
 * once it loads, by the rule every other writer of a box draws by, from the numbers its count carries rather than its text; the copy menu's hook, which drops the
 * channel it is open for before it hides; and the actions of a row and of Quick Actions.
 *
 * A Quick Actions toggle answers its box's change, which a press on the box, on its row and Space each give with the box already flipped, so its action runs toward
 * the state the box shows, one request at a time. Once the request settles, whatever the outcome, the box is drawn from its count, which stands as the last applied
 * patch left it: a success that changed a channel carries a patch, and a success with nothing to change, a refusal, a failed request and a declined question carry
 * none.
 */
export function startChannelActions(): void {

  for(const box of document.querySelectorAll<HTMLInputElement>(".scope-toggle, #hdhr-bulk-toggle, .tag-bulk-toggle")) {

    channelTable.drawBulkToggle(box);
  }

  dropdowns.register(COPY_MENU, {

    beforeHide: () => {

      copyMenuKey = null;
    }
  });

  registerAction(ACTIONS.autoNumberChannels, () => {

    void autoNumberChannels();
  });

  registerAction(ACTIONS.bulkToggleHdhr, (target) => {

    if(target instanceof HTMLInputElement) {

      void runBulkToggle(target, async (on) => bulkToggleHdhr(on));
    }
  });

  registerAction(ACTIONS.bulkTogglePredefined, (target) => {

    if(target instanceof HTMLInputElement) {

      void runBulkToggle(target, async (on) => bulkTogglePredefined(on, attributeOf(target, "data-scope")));
    }
  });

  registerAction(ACTIONS.bulkToggleTag, (target) => {

    if(target instanceof HTMLInputElement) {

      void runBulkToggle(target, async (on) => bulkToggleTag(attributeOf(target, "data-tag"), on));
    }
  });

  // A copy item runs before the menu hides, so the channel the menu is open for still stands.
  registerAction(ACTIONS.copyStreamUrl, (target) => {

    if(copyMenuKey !== null) {

      copyStreamUrl(attributeOf(target, "data-protocol"), copyMenuKey);
    }
  });

  registerAction(ACTIONS.deleteChannel, (target) => {

    void deleteChannel(attributeOf(target, "data-channel-key"));
  });

  registerAction(ACTIONS.toggleCopyMenu, (target, event) => {

    toggleCopyMenu(target, event);
  });

  registerAction(ACTIONS.togglePredefinedChannel, (target) => {

    void togglePredefinedChannel(attributeOf(target, "data-channel-key"), target.getAttribute("data-enabled") === "true");
  });
}
