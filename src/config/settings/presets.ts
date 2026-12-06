/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * presets.ts: Quality presets for PrismCast configuration.
 */

import type { Config, PixelSize } from "../../types/index.ts";

/* Presets define video quality profiles: each carries the dimensions that are the ceiling of every capture surface and the size of every layout surface, and the
 * default bitrate and frame rate a stream starts from. The selected preset is stored in configuration by its id.
 *
 * The dimensions are derived from the preset via getPresetViewport() and are not stored in CONFIG. A stream's capture surface is decided once, when the stream
 * registers, by the capture-surface resolver in config/captureSurface.ts, which fits the size a channel delivers beneath the preset's dimensions. A page that is
 * laid out but never captured - a guide walk, the capture probe - is declared at the preset's dimensions themselves.
 */

/**
 * Setting paths that every quality preset populates. Declaring them as a tight object type (instead of a general Record<string, number>) keeps the lookups
 * in this module statically typed - TypeScript knows each key is present, so we never have to narrow the result of preset.values[...] at call sites.
 */
export interface PresetValues {

  "browser.viewport.height": number;
  "browser.viewport.width": number;
  "streaming.frameRate": number;
  "streaming.videoBitsPerSecond": number;
}

/**
 * A quality preset that sets multiple configuration values at once.
 */
export interface QualityPreset {

  // Brief description of the preset's use case.
  description: string;

  // Unique identifier for the preset.
  id: string;

  // Display name shown in the preset selector.
  name: string;

  // Setting values to apply when this preset is selected.
  values: PresetValues;
}

/* Each preset is declared as a standalone const so downstream code can reference a specific preset by name (PRESET_720P as the default) with fully-narrowed
 * types. Exporting the assembled array gives consumers the ordered list; the individual consts give us stable references we can use without re-indexing into
 * the array and fighting the type system.
 */

const PRESET_480P: QualityPreset = {

  description: "Low bandwidth, older devices, minimal resource usage.",
  id: "480p",
  name: "480p",
  values: {

    "browser.viewport.height": 480,
    "browser.viewport.width": 854,
    "streaming.frameRate": 30,
    "streaming.videoBitsPerSecond": 3000000
  }
};

const PRESET_720P: QualityPreset = {

  description: "Balanced quality and bandwidth. Good for most content.",
  id: "720p",
  name: "720p",
  values: {

    "browser.viewport.height": 720,
    "browser.viewport.width": 1280,
    "streaming.frameRate": 60,
    "streaming.videoBitsPerSecond": 8000000
  }
};

const PRESET_720P_HIGH: QualityPreset = {

  description: "HD with higher bitrate. Best for sports and fast motion at 720p.",
  id: "720p-high",
  name: "720p High",
  values: {

    "browser.viewport.height": 720,
    "browser.viewport.width": 1280,
    "streaming.frameRate": 60,
    "streaming.videoBitsPerSecond": 12000000
  }
};

const PRESET_1080P: QualityPreset = {

  description: "Full HD resolution. Requires good bandwidth.",
  id: "1080p",
  name: "1080p",
  values: {

    "browser.viewport.height": 1080,
    "browser.viewport.width": 1920,
    "streaming.frameRate": 60,
    "streaming.videoBitsPerSecond": 15000000
  }
};

const PRESET_1080P_HIGH: QualityPreset = {

  description: "Full HD with higher bitrate. Best for sports and fast motion.",
  id: "1080p-high",
  name: "1080p High",
  values: {

    "browser.viewport.height": 1080,
    "browser.viewport.width": 1920,
    "streaming.frameRate": 60,
    "streaming.videoBitsPerSecond": 20000000
  }
};

const PRESET_4K: QualityPreset = {

  description: "4K resolution. High resource and bandwidth usage.",
  id: "4k",
  name: "4K",
  values: {

    "browser.viewport.height": 2160,
    "browser.viewport.width": 3840,
    "streaming.frameRate": 60,
    "streaming.videoBitsPerSecond": 35000000
  }
};

/**
 * Available video quality presets. These presets configure viewport dimensions, video bitrate, and frame rate for common use cases. The presets are ordered
 * from lowest to highest quality.
 */
export const VIDEO_QUALITY_PRESETS: QualityPreset[] = [
  PRESET_480P, PRESET_720P, PRESET_720P_HIGH, PRESET_1080P, PRESET_1080P_HIGH, PRESET_4K
];

// The default preset: the one DEFAULTS names, and the one an unknown preset id falls back to, so the two can never disagree.
export const DEFAULT_PRESET = PRESET_720P_HIGH;

/**
 * Returns the list of valid preset IDs.
 * @returns Array of preset ID strings.
 */
export function getValidPresetIds(): string[] {

  return VIDEO_QUALITY_PRESETS.map((p) => p.id);
}

/**
 * Returns a preset's dimensions, the viewport values it carries.
 * @param preset - The preset.
 * @returns The preset's width and height.
 */
function viewportOf(preset: QualityPreset): PixelSize {

  return {

    height: preset.values["browser.viewport.height"],
    width: preset.values["browser.viewport.width"]
  };
}

/**
 * Returns the viewport dimensions of the configured quality preset: the ceiling every capture surface is fitted beneath and the size every layout surface is
 * declared at. The dimensions are derived on demand rather than stored in CONFIG. The CONFIG parameter is passed explicitly to avoid circular dependency issues
 * between presets.ts and config/settings/configuration.ts.
 * @param config - The configuration object containing the quality preset.
 * @returns The viewport dimensions for the configured preset, or the default preset's dimensions when the configured id matches no preset.
 */
export function getPresetViewport(config: Config): PixelSize {

  return getPresetViewportFor(config.streaming.qualityPreset);
}

/**
 * Returns the viewport dimensions of a quality preset named by its id. A stream reads its preset through this, from the id its settings carry, so the ceiling of
 * its capture surface is the preset it registered with rather than the running configuration's.
 * @param presetId - The quality preset's id.
 * @returns The preset's dimensions, or the default preset's dimensions when the id matches no preset.
 */
export function getPresetViewportFor(presetId: string): PixelSize {

  return viewportOf(VIDEO_QUALITY_PRESETS.find((p) => p.id === presetId) ?? DEFAULT_PRESET);
}

/**
 * Returns the dimensions of the smallest preset by pixel area, the floor a fitted capture surface never drops beneath.
 * @returns The smallest preset's dimensions.
 */
export function getSmallestPresetViewport(): PixelSize {

  const area = (preset: QualityPreset): number => preset.values["browser.viewport.width"] * preset.values["browser.viewport.height"];

  return viewportOf(VIDEO_QUALITY_PRESETS.reduce((smallest, preset) => (area(preset) < area(smallest)) ? preset : smallest));
}
