/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageState.ts: The channel page's state in the configuration file: the disabled predefined channels, the display preferences and the setup flags.
 */

import { CONFIG, writeProcessFields } from "../settings/configuration.ts";
import type { ChannelSortField, SortDirection } from "../../types/index.ts";
import type { ListChange } from "./store/writeRecords.ts";
import type { ProcessFieldPath } from "../settings/processFields.ts";
import type { ProcessWriteResult } from "../settings/configuration.ts";
import { defaultServiceOrder } from "../services/services.ts";
import { isPredefinedChannel } from "./predefinedChannels.ts";
import { listChange } from "./store/writeRecords.ts";

/* Users can disable predefined channels to exclude them from the playlist and block streaming. Disabled channels appear grayed out in the UI with an option to
 * re-enable. This is useful for users who don't want certain predefined channels cluttering their channel list.
 */

/**
 * Checks if a predefined channel is disabled. The disabled state is determined solely by the disabledPredefined list in config - the user's explicit visibility
 * intent. Property overrides (HDHR toggle, name change, tag edits) stored as deltas in channels.json are independent and do not affect the enabled/disabled
 * state.
 * @param key - The channel key to check.
 * @returns True if the channel is predefined and disabled.
 */
export function isPredefinedChannelDisabled(key: string): boolean {

  if(!isPredefinedChannel(key)) {

    return false;
  }

  return CONFIG.channels.disabledPredefined.includes(key);
}

/**
 * What a write of the disabledPredefined list answers: whether the file took it, and what it changed of the list, the keys it disabled as added and the keys it
 * enabled as removed, a key the list already held as the write asked being in neither.
 */
export interface DisabledListWrite extends ProcessWriteResult {

  readonly change: ListChange;
}

/**
 * Writes the disabledPredefined list through one process write: the stored list with the enabled keys removed and then the disabled keys added, sorted. The
 * list lands in CONFIG before this resolves, so a route's same-request patches read the new list, and in the file too unless the store refuses the write, which the
 * answer reports while the list stays in effect until the next restart. A call with no key to enable or disable writes nothing and dispatches nothing, because the
 * browse route calls this on every request and most have nothing to change; it answers persisted, because nothing was left unsaved. The stored list is read only when
 * it is an array, the shape rule mergeConfiguration keeps. disablePredefinedChannels, enablePredefinedChannels and restoreDisabledPredefined delegate here, so the
 * list's write lives in exactly one place.
 * @param keys - The predefined channel keys to change.
 * @param keys.disable - The keys to add to the disabled list.
 * @param keys.enable - The keys to remove from the disabled list.
 * @returns Whether the file took the write, and what it changed of the list.
 */
async function mutateDisabledPredefined(keys: { readonly disable: readonly string[]; readonly enable: readonly string[] }): Promise<DisabledListWrite> {

  const { disable, enable } = keys;
  let change: ListChange = { added: [], removed: [] };

  if((disable.length === 0) && (enable.length === 0)) {

    return { change, persisted: true };
  }

  const { persisted } = await writeProcessFields((stored) => {

    const list = stored.channels?.disabledPredefined;
    const held = [...new Set(Array.isArray(list) ? list : [])];
    const disabled = [...new Set(held).difference(new Set(enable)).union(new Set(disable))].toSorted();

    // The store runs this on the file it read, and again on the running list where it refuses the write, so the change kept is the last run's, the list committed.
    change = listChange(held, disabled);

    return { "channels.disabledPredefined": disabled };
  });

  return { change, persisted };
}

/**
 * Disables one or more predefined channels by adding their keys to the disabledPredefined list in user config. Safe to call again with the same keys.
 * @param keys - The predefined channel keys to disable. Duplicates within the input array and pre-existing disabled entries are handled without producing
 * duplicate list entries.
 * @returns Whether the file took the write, and the keys it added to the list; when the file did not take it, the channels are disabled until the next restart.
 */
export async function disablePredefinedChannels(keys: readonly string[]): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: keys, enable: [] });
}

/**
 * Enables one or more predefined channels by removing their keys from the disabledPredefined list in user config. Safe to call again with the same keys.
 * @param keys - The predefined channel keys to enable. Entries that aren't in the disabled list are ignored.
 * @returns Whether the file took the write, and the keys it removed from the list; when the file did not take it, the channels are enabled until the next restart.
 */
export async function enablePredefinedChannels(keys: readonly string[]): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: [], enable: keys });
}

/**
 * Takes back what one write of the disabledPredefined list changed, in one process write: each key it added leaves the list and each key it removed returns, over
 * whatever a later write left, so a channel disabled or enabled one by one before that write stays as it stood. A key already standing as it stood before that write
 * is left as it stands, and the answer's change names only the keys that moved.
 * @param change - What the write changed, as its record holds it.
 * @returns Whether the file took the write, and the keys it moved back.
 */
export async function restoreDisabledPredefined(change: ListChange): Promise<DisabledListWrite> {

  return mutateDisabledPredefined({ disable: change.removed, enable: change.added });
}

/**
 * Writes a partial update of the channel-table display preferences (sort field, sort direction, visible columns) through one process write. Only the fields
 * present in `prefs` are written, onto the file the store just read, so a field the request leaves out keeps the file's value; the supplied fields land in
 * CONFIG before this resolves, and in the file too unless the store refuses the write, which the answer reports while they stay in effect until the next
 * restart. A call that supplies no field writes nothing and dispatches nothing, as the predefined writer's call with no key does, and answers persisted.
 * @param prefs - Subset of display preferences to update.
 * @returns Whether the file took the write.
 */
export async function mutateChannelDisplayPrefs(prefs: {
  channelSortDirection?: SortDirection;
  channelSortField?: ChannelSortField;
  visibleColumns?: readonly string[];
}): Promise<ProcessWriteResult> {

  const supplied: Partial<Record<ProcessFieldPath, unknown>> = {};

  if(prefs.channelSortDirection !== undefined) {

    supplied["channels.channelSortDirection"] = prefs.channelSortDirection;
  }

  if(prefs.channelSortField !== undefined) {

    supplied["channels.channelSortField"] = prefs.channelSortField;
  }

  if(prefs.visibleColumns !== undefined) {

    supplied["channels.visibleColumns"] = [...prefs.visibleColumns];
  }

  if(Object.keys(supplied).length === 0) {

    return { persisted: true };
  }

  return writeProcessFields(() => supplied);
}

/**
 * Marks the first-run Service Setup wizard as completed through one process write of the flag, which lands in CONFIG before this resolves, and in the file too
 * unless the store refuses the write, which the answer reports while the flag holds until the next restart. The operation is a one-way transition: it moves
 * setupCompleted from false or absent to true, and no process writer moves it back.
 *
 * Persistence note: setupCompleted is a state field in PROCESS_FIELDS in processFields.ts, so the true value written here survives filterDefaults and comes back
 * into the running configuration at the next boot. No process writer clears the flag, because the wizard it records cannot be un-completed.
 * @returns Whether the file took the write.
 */
export async function markSetupCompleted(): Promise<ProcessWriteResult> {

  return writeProcessFields(() => ({ "channels.setupCompleted": true }));
}

/**
 * Marks the Overview's Get started done through one process write of the flag, on the terms markSetupCompleted writes its own: the flag lands in CONFIG before
 * this resolves, and in the file too unless the store refuses the write, which the answer reports while the flag holds until the next restart. The operation is
 * a one-way transition, from false or absent to true, because the steps it records have all held once, and no process writer moves it back. getStartedCompleted
 * is a state field in PROCESS_FIELDS beside setupCompleted, so the value survives filterDefaults, comes back at the next boot and travels with a settings backup.
 * @returns Whether the file took the write.
 */
export async function markGetStartedCompleted(): Promise<ProcessWriteResult> {

  return writeProcessFields(() => ({ "channels.getStartedCompleted": true }));
}

/**
 * Closes the upgrade's prompt through one process write, when the user keeps their setup: the state reads done and the list stands, in CONFIG before this resolves and in
 * the file too unless the store refuses the write, which the answer reports while the state holds until the next restart, so a prompt whose close was refused opens once
 * more. A boot whose write the store refused left the ordering owed on disk, and the state moving past it would leave that list unsorted for good, so this write orders
 * it. The running list took that order at that boot, so nothing the page shows moves.
 * @returns Whether the file took the write.
 */
export async function closeServicesPrompt(): Promise<ProcessWriteResult> {

  return writeProcessFields((stored) => ({

    ...((stored.channels?.servicesUpgrade === "order") ? { "channels.serviceOrder": defaultServiceOrder(stored.channels.serviceOrder ?? []) } : {}),
    "channels.servicesUpgrade": "done"
  }));
}
