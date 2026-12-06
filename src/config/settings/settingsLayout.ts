/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsLayout.ts: The settings page's sections and tabs, and the display of a setting's value.
 */

import { ADVANCED_TAB, SETTINGS_TAB } from "./settingsTabs.shared.ts";
import type { SettingMetadata } from "./settingsCatalog.ts";
import type { SettingsTabId } from "./settingsTabs.shared.ts";
import { getSettingByPath } from "./settingsCatalog.ts";

/**
 * A settings tab as the Settings tab's subtab bar shows it: its id and name, and the description shown at its top.
 */
export interface UITab {

  // Brief description shown at the top of the tab.
  readonly description: string;

  // Human-readable tab name.
  readonly displayName: string;

  // Tab identifier used in URLs and DOM.
  readonly id: SettingsTabId;
}

/**
 * A section of a settings tab as the page renders it: on General under its header, on Advanced as a collapsible section.
 */
export interface SettingsSection {

  // Human-readable section name.
  readonly displayName: string;

  // Section identifier, which an Advanced section's open state is kept under.
  readonly id: string;

  // The section's settings, in the order it shows them.
  readonly settings: readonly SettingMetadata[];
}

/* The settings sections, one table in the order the page shows them: each section names the subtab it stands on, its id, its name and the paths of its
 * settings in the order it shows them. General holds the settings most people touch, those that need a restart last, and Advanced the tuning a person changes
 * only when something misbehaves, in the order a stream lives. Every setting of CONFIG_METADATA stands in exactly one section, so where a setting shows is read
 * here and nowhere else, whatever key it is stored under, and a setting the table leaves out shows nowhere. An Advanced section's kept open state is read by its
 * id, so a section given a new id opens as the server renders it.
 */
const SETTINGS_SECTIONS: readonly { readonly displayName: string; readonly id: string; readonly paths: readonly string[]; readonly subtab: SettingsTabId }[] = [

  {

    displayName: "Video quality",
    id: "video-quality",
    paths: [ "streaming.qualityPreset", "streaming.captureAtPreset", "streaming.captureCodecs", "streaming.videoBitsPerSecond", "streaming.videoBitrateMode",
      "streaming.audioBitsPerSecond", "streaming.frameRate" ],
    subtab: SETTINGS_TAB.id
  },
  {

    displayName: "Streams",
    id: "streams",
    paths: ["streaming.maxConcurrentStreams"],
    subtab: SETTINGS_TAB.id
  },
  {

    displayName: "Channels DVR and Plex",
    id: "dvr-and-plex",
    paths: [ "channelsDvr.port", "hdhr.enabled", "hdhr.discoveryEnabled", "hdhr.port", "hdhr.friendlyName" ],
    subtab: SETTINGS_TAB.id
  },
  {

    displayName: "Network",
    id: "network",
    paths: [ "server.port", "server.host" ],
    subtab: SETTINGS_TAB.id
  },
  {

    displayName: "Chrome",
    id: "chrome",
    paths: [ "browser.executablePath", "paths.chromeDataDir" ],
    subtab: SETTINGS_TAB.id
  },
  {

    displayName: "Tuning a channel",
    id: "tuning",
    paths: [ "streaming.navigationTimeout", "streaming.maxNavigationRetries", "streaming.videoTimeout", "playback.channelSelectorDelay", "playback.iframeInitDelay" ],
    subtab: ADVANCED_TAB.id
  },
  {

    displayName: "Watching for stalls",
    id: "stalls",
    paths: [ "playback.monitorInterval", "playback.channelSwitchDelay", "playback.stallThreshold", "playback.stallCountThreshold", "playback.bufferingGracePeriod" ],
    subtab: ADVANCED_TAB.id
  },
  {

    displayName: "Recovering a stream",
    id: "recovering",
    paths: [ "playback.sourceReloadDelay", "playback.sustainedPlaybackRequired", "playback.maxPageReloads", "playback.pageReloadWindow",
      "recovery.circuitBreakerThreshold", "recovery.circuitBreakerWindow", "recovery.maxBackoffDelay", "recovery.backoffJitter" ],
    subtab: ADVANCED_TAB.id
  },
  {

    displayName: "Chrome upkeep",
    id: "chrome-upkeep",
    paths: [ "browser.initTimeout", "recovery.relaunchFailureThreshold", "recovery.relaunchFailureWindow", "recovery.relaunchHealthHold",
      "recovery.stalePageCleanupInterval", "recovery.stalePageGracePeriod" ],
    subtab: ADVANCED_TAB.id
  },
  {

    displayName: "HLS output",
    id: "hls-output",
    paths: [ "hls.segmentDuration", "hls.maxSegments", "hls.idleTimeout" ],
    subtab: ADVANCED_TAB.id
  },
  {

    displayName: "Logging",
    id: "logging",
    paths: [ "logging.httpLogLevel", "logging.maxSize", "paths.logFile" ],
    subtab: ADVANCED_TAB.id
  }
];

// Display formatting.

/**
 * The fields of a setting's metadata that say how its value reads to an operator: the divisor from the stored value to the displayed one, and the unit each is
 * shown in. A SettingMetadata satisfies it, as does a description of any value that reads in a setting's units.
 */
export type SettingUnits = Pick<SettingMetadata, "displayDivisor" | "displayUnit" | "unit">;

// The units a sentence names in the singular, at a count of exactly one. Every other unit a sentence names is an abbreviation, such as kbps or MB, that reads
// the same at any count.
const SINGULAR_UNITS = new Map([ [ "bits per second", "bit per second" ], [ "bytes", "byte" ], [ "milliseconds", "millisecond" ], [ "minutes", "minute" ],
  [ "seconds", "second" ] ]);

// The words a sentence names a storage unit by, for each unit the metadata declares as an abbreviation an operator does not read as a word. Every other storage
// unit is named as declared.
const STORAGE_UNIT_NAMES = new Map([ [ "bps", "bits per second" ], [ "ms", "milliseconds" ] ]);

// The most decimals a value widens to while it still prints equal to its limit, so the widening always ends. A whole stored unit above or below a limit prints
// apart from it well inside this many decimals under every display divisor a setting declares.
const MAX_DISPLAY_DECIMALS = 10;

/**
 * Formats a stored value as the number an operator reads: the value over the setting's display divisor, with at most two decimals and no trailing zeros. A
 * value measured against a limit widens one decimal at a time past two while it would print equal to that limit, so a message never calls a value above or
 * below a limit it reads the same as.
 * @param value - The stored value.
 * @param units - How the setting's value reads.
 * @param limit - The limit the value is measured against, when there is one.
 * @returns The number as the operator reads it, without its unit.
 */
export function formatDisplayValue(value: number, units: SettingUnits, limit?: number): string {

  const display = value / (units.displayDivisor ?? 1);
  const limitText = ((limit === undefined) || (limit === value)) ? undefined : formatDisplayValue(limit, units);
  let decimals = 2;
  let text = String(Number(display.toFixed(decimals)));

  while((text === limitText) && (decimals < MAX_DISPLAY_DECIMALS)) {

    decimals++;
    text = String(Number(display.toFixed(decimals)));
  }

  return text;
}

/**
 * Formats a stored value with its unit, as a sentence names it. The unit is the setting's display unit, or its own unit where it has no display divisor. The
 * unit reads in the plural except at exactly one, and a setting with no unit reads as the bare number.
 * @param value - The stored value.
 * @param units - How the setting's value reads.
 * @returns The number and its unit as the sentence names them.
 */
export function formatDisplayQuantity(value: number, units: SettingUnits): string {

  return nameQuantity(formatDisplayValue(value, units), (units.displayDivisor === undefined) ? units.unit : units.displayUnit);
}

/**
 * Formats a stored value with its unit in the units it is stored in, as a sentence naming an environment variable states it, because the variable is set in
 * those units: the exact stored number, and the setting's unit named as a word. The unit reads in the plural except at exactly one, and a setting with no unit
 * reads as the bare number.
 * @param value - The stored value.
 * @param units - How the setting's value reads.
 * @returns The number and its unit as the sentence names them.
 */
export function formatStorageQuantity(value: number, units: SettingUnits): string {

  return nameQuantity(String(value), (units.unit === undefined) ? undefined : (STORAGE_UNIT_NAMES.get(units.unit) ?? units.unit));
}

/**
 * Names a number in a unit as a sentence does: the unit in the plural except at exactly one, and the bare number where there is no unit.
 * @param text - The number as the sentence prints it.
 * @param unit - The unit's name in the plural, or undefined for a setting with no unit.
 * @returns The number and its unit.
 */
function nameQuantity(text: string, unit: string | undefined): string {

  if(unit === undefined) {

    return text;
  }

  return text + " " + ((text === "1") ? (SINGULAR_UNITS.get(unit) ?? unit) : unit);
}

/**
 * Returns the sections of a settings tab, in the order it shows them, each with its settings' metadata.
 * @param subtab - The settings tab's id.
 * @returns The tab's sections.
 */
export function getSettingsSections(subtab: SettingsTabId): SettingsSection[] {

  return SETTINGS_SECTIONS.filter((section) => section.subtab === subtab).map(({ displayName, id, paths }) => ({

    displayName,
    id,
    settings: paths.map((path) => getSettingByPath(path)).filter((setting): setting is SettingMetadata => setting !== undefined)
  }));
}

/**
 * Returns the settings tabs, General for the options most users change and Advanced for the tuning, each with the description shown at its top.
 * @returns The settings tabs, in the order the subtab bar shows them.
 */
export function getUITabs(): UITab[] {

  return [
    { ...SETTINGS_TAB, description: "Configure common server and streaming options." },
    { ...ADVANCED_TAB, description: "Expert tuning options. The defaults work well for most setups." }
  ];
}
