/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userConfig.ts: The configuration's defaults, the rule for a value equal to its default, the environment layer and the layered merge.
 */

import { CONFIG_METADATA, FIVE_MINUTES_MS, getSettingByPath } from "./settingsCatalog.ts";
import type { Config, Nullable } from "../../types/index.ts";
import { LOG, assertNever, sanitizeString } from "../../utils/index.ts";
import { getNestedValue, sameSettingValue, setNestedValue } from "./userConfig.shared.ts";
import { CAPTURE_BASELINE_CODEC } from "../../types/index.ts";
import type { CliOverrides } from "./configuration.ts";
import { DEFAULT_PRESET } from "./presets.ts";
import { PROCESS_FIELDS } from "./processFields.ts";
import type { SettingMetadata } from "./settingsCatalog.ts";
import type { UserConfig } from "./store/configFile.ts";

/* PrismCast stores user configuration in config.json inside the data directory (default: ~/.prismcast). This file allows users to customize settings without using
 * environment variables or CLI flags. The configuration system uses a layered approach with the following priority (highest to lowest):
 *
 * 1. CLI flags (--port, --chrome-data-dir, --log-file)
 * 2. Environment variables (SCREAMING_SNAKE_CASE naming)
 * 3. User config file (config.json in data directory)
 * 4. Hard-coded defaults (defined in DEFAULTS)
 *
 * This design follows the standard convention where CLI flags override everything. Docker deployments can use environment variables, standalone installations can
 * use the config file via the web UI at /config, and the CLI flags override the settings they cover (port, Chrome data directory, log file) above every other
 * layer.
 */

/* These functions detect which settings are overridden by environment variables, so the UI can disable those fields and show appropriate warnings.
 */

/**
 * Returns a map of setting paths to the display form of the environment override the merge applied, for every setting the environment overrides. The value is
 * derived from the parsed override rather than the raw variable text, so the map describes what the configuration actually holds: a variable whose text does
 * not parse for its setting's type is absent, because the merge does not apply it either, and a host, path, or free-string value appears sanitized because
 * that is the text the merge stored. A boolean or a number renders through String(), a comma-separated list renders joined on commas, and the null that a
 * cleared path setting resolves to renders as the empty string. The UI relies on both halves: presence decides whether a field is disabled, and the value is
 * what the override badge shows beside it.
 * @returns Map of path -> the applied override's display form, for the settings the environment overrides.
 */
export function getEnvOverrides(): Map<string, string> {

  const overrides = new Map<string, string>();

  for(const settings of Object.values(CONFIG_METADATA)) {

    for(const setting of settings) {

      const override = resolveEnvOverride(setting);

      /* Every member of EnvOverride has an arm, and the default arm's assertNever is what keeps that true: a member added to the union without an arm here
       * reaches the default as something other than never, which the compiler refuses, so the omission is a build failure rather than a silent no-op.
       */
      switch(override.kind) {

        case "absent":
        case "unparseable": {

          // A variable nobody set and a value the merge refused to apply are both the same thing here: not an override. The field stays editable, and there is
          // no badge, because there is no applied value to describe.
          break;
        }

        case "value": {

          const { value } = override;

          // An array joins on the separator parseEnvValue split it with, so the badge shows the text an operator could paste back into the variable, and the
          // null a cleared path setting resolves to has no text to show at all.
          overrides.set(setting.path, Array.isArray(value) ? value.join(",") : ((value === null) ? "" : String(value)));

          break;
        }

        default: {

          assertNever(override);
        }
      }
    }
  }

  return overrides;
}

/* These functions merge defaults, user config, and environment overrides into the final CONFIG object.
 */

/**
 * Hard-coded default configuration values. These are the baseline values used when neither user config nor environment variables provide a value.
 */
export const DEFAULTS: Config = {

  browser: {

    executablePath: null,
    initTimeout: 15000
  },

  channels: {

    anchoredServices: [],
    automaticLoginServices: [],
    automaticRanking: false,
    channelSortDirection: "asc",
    channelSortField: "name",
    disabledPredefined: [],
    getStartedCompleted: false,
    serviceOrder: [],
    servicesUpgrade: "done",
    setupCompleted: false,
    visibleColumns: []
  },

  channelsDvr: {

    host: "",
    port: 8089
  },

  hdhr: {

    deviceId: "",
    discoveryEnabled: true,
    enabled: true,
    friendlyName: "PrismCast",
    port: 5004
  },

  hls: {

    idleTimeout: 30000,
    maxSegments: 10,
    segmentDuration: 2
  },

  logging: {

    debugFilter: "",
    httpLogLevel: "errors",
    maxSize: 1048576
  },

  paths: {

    chromeDataDir: null,
    logFile: null
  },

  playback: {

    bufferingGracePeriod: 10000,
    channelSelectorDelay: 5000,
    channelSwitchDelay: 4000,
    iframeInitDelay: 1500,
    maxPageReloads: 3,
    monitorInterval: 2000,
    pageReloadWindow: 900000,
    sourceReloadDelay: 2000,
    stallCountThreshold: 2,
    stallThreshold: 0.1,
    sustainedPlaybackRequired: 60000
  },

  recovery: {

    backoffJitter: 1000,
    circuitBreakerThreshold: 10,
    circuitBreakerWindow: FIVE_MINUTES_MS,
    maxBackoffDelay: 3000,
    relaunchFailureThreshold: 3,
    relaunchFailureWindow: FIVE_MINUTES_MS,
    relaunchHealthHold: 120000,
    stalePageCleanupInterval: 60000,
    stalePageGracePeriod: 30000
  },

  server: {

    host: "0.0.0.0",
    port: 5589
  },

  streaming: {

    audioBitsPerSecond: 256000,
    captureAtPreset: false,
    captureCodecs: [ CAPTURE_BASELINE_CODEC, "hevc" ],
    frameRate: 60,
    maxConcurrentStreams: 10,
    maxNavigationRetries: 4,
    navigationTimeout: 10000,
    qualityPreset: DEFAULT_PRESET.id,
    videoBitrateMode: "variable",
    videoBitsPerSecond: 12000000,
    videoTimeout: 11000
  }
};

/**
 * Parses an environment variable value according to the setting type.
 * @param value - The raw environment variable value.
 * @param type - The expected type of the setting.
 * @returns The parsed value, or undefined if parsing fails.
 */
function parseEnvValue(value: string, type: SettingMetadata["type"]): Nullable<boolean | number | string | string[]> | undefined {

  /* The host, path, and free-string arms below run their value through the shared data-collection sanitizer, which is the treatment the settings form and the
   * config import already give those same types. The environment deserves it for the same reason they do - a value carrying padding or a non-printable
   * character is almost never what the operator meant. For host and free-string values the sanitizer is the only cleaning they get, because no validator stands
   * behind them: such a value is written straight into the configuration, so anything unusual in it lands there silently. Bounded and path values are still
   * validated after the merge, and a bad one is refused with a message.
   */
  switch(type) {

    case "boolean": {

      // Accept common truthy values for environment variables.
      const lower = value.toLowerCase();

      return (lower === "true") || (lower === "1") || (lower === "yes");
    }

    case "float": {

      const num = parseFloat(value);

      return Number.isNaN(num) ? undefined : num;
    }

    case "integer":
    case "port": {

      const num = parseInt(value, 10);

      return Number.isNaN(num) ? undefined : num;
    }

    case "host": {

      return sanitizeString(value);
    }

    case "checkboxList": {

      // Accept comma-separated values (e.g., "h264,hevc").
      return value.split(",").map((v) => v.trim()).filter((v) => v.length > 0);
    }

    case "path": {

      /* An empty path env var means "use default" - return null so the downstream code sees the same sentinel as an unset config field. The sanitized value is
       * computed once and used for both the emptiness test and the return, so the sentinel decision and the stored value are made from the same text.
       */
      const sanitized = sanitizeString(value);

      return (sanitized === "") ? null : sanitized;
    }

    case "string": {

      // A free-form string setting takes the environment variable's value, cleaned of padding and non-printable characters.
      return sanitizeString(value);
    }

    default: {

      throw new Error("Unsupported setting type: " + String(type) + ".");
    }
  }
}

/* Every reader of the environment layer asks the same question - what does the environment contribute to this setting - and the answer is computed in exactly
 * one place. The resolver reports; the callers act. The configuration merge acts by storing the value and by reporting a variable it had to discard, because
 * the merge is where configuration is assembled and where discarding something is an event. The settings form acts by deciding which fields the operator may
 * not edit and what text their override badges carry, and it reports nothing, because reading the environment to render a page is not an event. Both receive
 * the same answer, which is what makes the badge describe the configuration it sits beside rather than the two of them agreeing to read process.env alike.
 */

/**
 * What the environment contributes to one setting, as a report each caller acts on for itself. `absent` means the variable is unset. `unparseable` means the
 * variable is set but its text is not a value of the setting's type, and carries that text along so a caller can name it. `value` carries what the text
 * parsed to.
 */
type EnvOverride = { kind: "absent" } | { kind: "unparseable"; text: string } | { kind: "value"; value: Nullable<boolean | number | string | string[]> };

/**
 * Resolves what a setting's environment variable contributes to the configuration, without acting on it - no logging and no state, so the same call answers
 * the merge and the settings form identically however many times either one asks.
 * @param setting - The setting whose environment variable is consulted.
 * @returns The resolution: absent, unparseable with the offending text, or the parsed value.
 */
function resolveEnvOverride(setting: SettingMetadata): EnvOverride {

  const envVar = setting.envVar;

  if(!envVar) {

    return { kind: "absent" };
  }

  const envValue = process.env[envVar];

  if(envValue === undefined) {

    return { kind: "absent" };
  }

  const parsed = parseEnvValue(envValue, setting.type);

  // The variable is set but its text is not a value of the setting's type, so it is not an override and the configuration layer below still owns the setting.
  if(parsed === undefined) {

    return { kind: "unparseable", text: envValue };
  }

  return { kind: "value", value: parsed };
}

/**
 * Returns what the environment contributes to one setting, for a caller that wants the value and nothing else. An unset variable, text that is not a value of
 * the setting's type, and a path that names no setting all yield undefined. Reading an unparseable value here is not an event to report: the configuration
 * merge has already named it.
 * @param settingPath - The dot-separated path of the setting whose environment variable is consulted.
 * @returns The parsed value the environment contributes, or undefined when it contributes none.
 */
export function getEnvOverrideValue(settingPath: string): Nullable<boolean | number | string | string[]> | undefined {

  const setting = getSettingByPath(settingPath);

  if(!setting) {

    return undefined;
  }

  const override = resolveEnvOverride(setting);

  return (override.kind === "value") ? override.value : undefined;
}

/* A setting path's nested read and write live in userConfig.shared.ts, so the settings form nests the settings it posts by the store's own rule. The server's
 * readers of the configuration take them from this module, beside the defaults and the merge.
 */
export { getNestedValue, setNestedValue };

/**
 * Merges user configuration with defaults, environment overrides, and CLI overrides to produce the final configuration.
 * Priority (highest to lowest): CLI overrides > env vars > user config > defaults.
 * @param userConfig - User configuration from the config file.
 * @param cliOverrides - Optional CLI flag overrides, applied at the highest priority level.
 * @returns The merged configuration.
 */
export function mergeConfiguration(userConfig: UserConfig, cliOverrides?: CliOverrides): Config {

  // Start with a deep copy of defaults.
  const config = structuredClone(DEFAULTS);

  // Apply user config values.
  for(const settings of Object.values(CONFIG_METADATA)) {

    for(const setting of settings) {

      const userValue = getNestedValue(userConfig, setting.path);

      if(userValue === undefined) {

        continue;
      }

      const defaultValue = getNestedValue(DEFAULTS, setting.path);

      if(!Array.isArray(defaultValue)) {

        setNestedValue(config as unknown as Record<string, unknown>, setting.path, userValue);

        continue;
      }

      /* A list setting takes the shape rule isEqualToDefault() applies. A stored value that is not an array counts as absent, so the default stays. An array
       * merges as a clone, and as the default's own clone when it holds the default's members in any order, so the running configuration never shares a
       * value with the parsed file, and it holds what the file round-trips to: a list equal to the default is dropped from the file and read back as the
       * default, in the default's order.
       */
      if(hasDefaultShape(userValue, defaultValue)) {

        setNestedValue(config as unknown as Record<string, unknown>, setting.path, structuredClone(isEqualToDefault(userValue, defaultValue) ? defaultValue : userValue));
      }
    }
  }

  /* Bring back the state fields the process writes (auto-discovery results like channelsDvr.host, separately-managed lists like channels.disabledPredefined,
   * the persisted debug filter pattern), each by the rule PROCESS_FIELDS states: a stored value with its default's shape that is not the empty string, written
   * as a clone so the running configuration never shares a value with the parsed file. A schema field exists only in the file and is never brought back. This
   * runs after the metadata loop and before the environment and CLI layers, which reach metadata paths only, so those layers still win wherever they apply.
   */
  for(const [ fieldPath, field ] of Object.entries(PROCESS_FIELDS)) {

    switch(field.kind) {

      case "schema": {

        break;
      }

      case "state": {

        const userValue = getNestedValue(userConfig, fieldPath);

        if(hasDefaultShape(userValue, getNestedValue(DEFAULTS, fieldPath)) && (userValue !== "")) {

          setNestedValue(config as unknown as Record<string, unknown>, fieldPath, structuredClone(userValue));
        }

        break;
      }

      default: {

        assertNever(field);
      }
    }
  }

  /* Apply environment variable overrides. This loop is the one place that acts on what the resolver reports, because this is where configuration is assembled -
   * which is also why the warning below belongs here and nowhere else. Every member of EnvOverride has an arm, and the default arm's assertNever is what keeps
   * that true: a member added to the union without an arm here reaches the default as something other than never, which the compiler refuses, so the omission
   * is a build failure rather than a silent no-op.
   */
  for(const settings of Object.values(CONFIG_METADATA)) {

    for(const setting of settings) {

      const override = resolveEnvOverride(setting);

      switch(override.kind) {

        case "absent": {

          // The environment says nothing about this setting, so whatever the user file or the defaults supplied stands.
          break;
        }

        case "unparseable": {

          /* An operator who took the trouble to set the variable deserves to hear that it was discarded. Once per merge is the right cardinality: a merge is a
           * boot or a save to the settings, each of them an operator's own action, so the line arrives when they would look for it and never on its own.
           */
          LOG.warn("Ignoring the %s environment variable: \"%s\" is not a valid %s value for %s.", setting.envVar, override.text, setting.type, setting.path);

          break;
        }

        case "value": {

          setNestedValue(config as unknown as Record<string, unknown>, setting.path, override.value);

          break;
        }

        default: {

          assertNever(override);
        }
      }
    }
  }

  // Apply CLI overrides (highest priority). These are already parsed values keyed by CONFIG_METADATA paths.
  if(cliOverrides) {

    for(const [ overridePath, value ] of Object.entries(cliOverrides)) {

      if(value !== undefined) {

        setNestedValue(config as unknown as Record<string, unknown>, overridePath, value);
      }
    }
  }

  return config;
}

/**
 * Answers whether a value has its default's shape: an array for an array default, and a value of the default's own type for any other. It is the one statement of the
 * shape rule, and a caller that applies it treats a value without its default's shape as absent.
 * @param value - The value to check.
 * @param defaultValue - The default the value stands in for.
 * @returns True when the value has the default's shape.
 */
export function hasDefaultShape(value: unknown, defaultValue: unknown): boolean {

  return Array.isArray(defaultValue) ? Array.isArray(value) : (typeof value === typeof defaultValue);
}

/**
 * Checks whether a value equals its default for the purpose of default comparison. An array default is decided first: a value without the default's shape,
 * null and undefined among them, counts as absent and so equals the default, and an array equals it when it holds the default's members in any order. Order
 * does not count because a list setting is a set of choices, and every array this rule reaches is read as a set. Any other value compares through String()
 * coercion, with null and undefined equal to each other and to nothing else.
 * @param value - The value to check.
 * @param defaultValue - The default value to compare against.
 * @returns True if the values are considered equal.
 */
export function isEqualToDefault(value: unknown, defaultValue: unknown): boolean {

  if(Array.isArray(defaultValue)) {

    return !hasDefaultShape(value, defaultValue) || sameSettingValue(value, defaultValue);
  }

  // Handle null/undefined cases.
  if((value === null) || (value === undefined)) {

    return (defaultValue === null) || (defaultValue === undefined);
  }

  if((defaultValue === null) || (defaultValue === undefined)) {

    return false;
  }

  return sameSettingValue(value, defaultValue);
}
