/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * data.ts: The settings data block the server writes into the page, read once for every feature that reads it: the quality presets and the restart sentence.
 */

import type { Nullable } from "../../types/common.shared.ts";
import { SETTINGS_DATA } from "../../routes/root/settingsData.shared.ts";
import type { SettingsData } from "../../routes/root/settingsData.shared.ts";
import { readPageData } from "../kit/pageData.ts";

// The settings data block, once it has been read.
let data: Nullable<SettingsData> = null;

/**
 * Reads the settings data block: from the page the first time, and from what that read kept every time after, so the block is parsed once whichever feature
 * reads it first.
 * @returns The settings data.
 * @throws An Error naming the block when the page holds none.
 */
export function settingsData(): SettingsData {

  data ??= readPageData(SETTINGS_DATA);

  return data;
}
