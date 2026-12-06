/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * presets.ts: The quality preset select, whose change fills in the preset's bitrate and frame rate.
 */

import type { PresetFill } from "../../routes/root/settingsData.shared.ts";
import { settingFieldId } from "../../routes/config/settings/settings.shared.ts";
import { settingsData } from "./data.ts";

// Fills in a preset's bitrate and frame rate, each field found by its setting's path and hearing an input as a person's edit makes, so its check and its mark
// follow. A preset with no fill, an id the page does not know among them, fills in nothing. The preset's viewport is derived on the server from the preset
// itself, so no field takes it.
function onPresetChange(presets: Readonly<Record<string, PresetFill>>, presetId: string): void {

  const fill = presets[presetId];

  if(!fill) {

    return;
  }

  for(const [ path, value ] of [ [ "streaming.videoBitsPerSecond", fill.megabits ], [ "streaming.frameRate", fill.frameRate ] ] as const) {

    const field = document.getElementById(settingFieldId(path));

    if(field instanceof HTMLInputElement) {

      field.value = String(value);
      field.dispatchEvent(new Event("input", { bubbles: true }));
    }
  }
}

/**
 * Starts the quality presets: reads each preset's fill from the settings data, and fills them in at each change of the preset select. The select's listener stands
 * on the select, as every settings field's does, because the form keeps one wiring.
 * @param signal - The page's signal, which owns the select's listener.
 */
export function startQualityPresets(signal: AbortSignal): void {

  const { presets } = settingsData();
  const select = document.getElementById(settingFieldId("streaming.qualityPreset"));

  if(select instanceof HTMLSelectElement) {

    select.addEventListener("change", () => {

      onPresetChange(presets, select.value);
    }, { signal });
  }
}
