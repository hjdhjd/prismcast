/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsData.shared.ts: The settings data block as it crosses the wire, which the landing route writes into the page and the page's settings features read.
 */

import type { DataBlock } from "../kit/dataBlock.shared.ts";

/**
 * What a quality preset fills in on the settings form: its frame rate and its video bitrate in the units the form shows. The preset's viewport is derived on the
 * server from the preset itself, so the form fills in nothing for it.
 */
export interface PresetFill {

  // The preset's frame rate.
  readonly frameRate: number;

  // The preset's video bitrate in megabits per second.
  readonly megabits: number;
}

/**
 * The settings data block: each quality preset's fill by its id, and the sentence that says the settings marked Restart wait for the next restart.
 */
export interface SettingsData {

  // Each quality preset's fill, by the preset's id.
  readonly presets: Readonly<Record<string, PresetFill>>;

  // The sentence that says the settings marked Restart take effect once PrismCast restarts.
  readonly restartSentence: string;
}

/**
 * The settings data block's name.
 */
export const SETTINGS_DATA: DataBlock<SettingsData> = { id: "settings-data" };
