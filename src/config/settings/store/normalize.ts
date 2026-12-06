/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * normalize.ts: What a write of the configuration file stores: the corrections its values take and the values that differ from their defaults.
 */

import type { CaptureCorrection, CaptureValues, PageWaitCorrection } from "../corrections.ts";
import type { Config, Nullable } from "../../../types/index.ts";
import { DEFAULTS, hasDefaultShape, isEqualToDefault } from "../userConfig.ts";
import { LOG, assertNever, generateDeviceId, isPlainObject, validateDeviceId } from "../../../utils/index.ts";
import type { UserConfig, UserStreamingConfig } from "./configFile.ts";
import { correctCaptureValues, correctPageWaits } from "../corrections.ts";
import { getNestedValue, setNestedValue } from "../userConfig.shared.ts";
import { CONFIG_METADATA } from "../settingsCatalog.ts";
import { PROCESS_FIELDS } from "../processFields.ts";

// Stored corrections.

/**
 * Reads the capture values a configuration file defines itself: a stored codec list with an array's shape. A codec value of any other shape is left out, because
 * the merge counts it as absent and filterDefaults() drops it, so it never needs a correction of its own.
 * @param data - The configuration file.
 * @returns The capture values the file defines.
 */
function readStoredCaptureValues(data: UserConfig): CaptureValues {

  const stored = data.streaming;
  const values: { captureCodecs?: readonly string[] } = {};

  if(Array.isArray(stored?.captureCodecs)) {

    values.captureCodecs = stored.captureCodecs;
  }

  return values;
}

/**
 * One correction a configuration file's own values need before the store writes them: a capture correction or a page wait correction.
 */
export type StoredCorrection = CaptureCorrection | PageWaitCorrection;

/**
 * Corrects the values a configuration file defines itself, the stored capture values and the stored page waits, answering the corrections and the streaming
 * values that make them. The collector the boot asks and the store's write hook each read this one answer.
 * @param data - The configuration file.
 * @returns The corrections the stored values need, in a fixed order, the capture corrections before the page waits', and the streaming values they set.
 */
function correctStoredValues(data: UserConfig): { readonly corrections: StoredCorrection[]; readonly streaming: UserStreamingConfig } {

  const capture = correctCaptureValues(readStoredCaptureValues(data));
  const waits = correctPageWaits(data.streaming ?? {});

  return { corrections: [ ...capture.corrections, ...waits.corrections ], streaming: { ...capture.values, ...waits.values } };
}

/**
 * Collects the corrections a configuration file needs, from the values the file itself defines. It reads nothing but its argument, so a value the environment
 * supplies is never counted, and the boot asks it whether the file it read needs a correcting write.
 * @param data - The configuration file.
 * @returns The corrections the stored values need, empty when they need none.
 */
export function collectStoredCorrections(data: UserConfig): StoredCorrection[] {

  return correctStoredValues(data).corrections;
}

/**
 * Normalizes a configuration file into the shape every write stores: the stored capture values corrected to ones the running configuration can hold and the
 * stored page waits held to PAGE_WAIT_LIMIT_MS, with one debug line under persistence:write naming the corrections when there are any, and then only the values
 * that differ from their defaults. It reads nothing but its argument, so a value the environment supplies is never written, and it changes nothing in place.
 * @param data - The configuration file a write is about to store.
 * @returns The normalized file.
 */
export function normalizeStoredConfig(data: UserConfig): UserConfig {

  const { corrections, streaming } = correctStoredValues(data);

  if(corrections.length === 0) {

    return filterDefaults(data);
  }

  LOG.debug("persistence:write", "The configuration file is written with its stored values corrected (%s).",
    corrections.map((correction) => (correction.kind === "pageWait") ? correction.path : correction.kind).join(", "));

  return filterDefaults({ ...data, streaming: { ...data.streaming, ...streaming } });
}

// The DeviceID correction.

/**
 * The correction a stored HDHomeRun DeviceID needs while the emulation is enabled: the id the configuration held, which is empty when none was stored, and the
 * valid id that takes its place.
 */
export interface DeviceIdCorrection {

  // The DeviceID the configuration held before the correction, empty when the file stored none.
  readonly configured: string;

  // True when the id in use was generated, false when it is the running DeviceID.
  readonly generated: boolean;

  readonly kind: "deviceId";

  // The valid DeviceID the configuration and the file hold once the correction is made.
  readonly using: string;
}

/**
 * Corrects a configuration's HDHomeRun DeviceID while the emulation is enabled, writing one valid id onto the configuration built from a file and onto that file.
 *
 * It reads the enabled flag and the stored id from the candidate rather than the file, because the candidate holds the flag the running surface obeys, an
 * environment or command-line override included, and holds a stored id only when the merge restored it as a non-empty string. It prefers the running id when
 * that one passes its checksum, so the identity the surface advertises stays the same, and generates one otherwise. One id is written onto both objects,
 * because a generated id is random: choosing it once for the candidate and again for the file would write one id and run another.
 * @param options - The objects the correction reads and writes.
 * @param options.candidate - The configuration built from the file, whose flag and stored id the correction reads, and which takes the id in use.
 * @param options.file - The configuration file the candidate was built from, which takes the same id, its hdhr category replaced with an object first when it
 *   is not one.
 * @param options.running - The running DeviceID, kept when it passes its checksum, and empty where no configuration is running yet.
 * @returns The correction made, or null when the emulation is disabled or the stored id passes its checksum, in which case nothing changes.
 */
export function correctStoredDeviceId(options: { readonly candidate: Config; readonly file: UserConfig; readonly running: string }): Nullable<DeviceIdCorrection> {

  const { candidate, file, running } = options;

  if(!candidate.hdhr.enabled || validateDeviceId(candidate.hdhr.deviceId)) {

    return null;
  }

  const configured = candidate.hdhr.deviceId;
  const generated = !validateDeviceId(running);
  const using = generated ? generateDeviceId() : running;

  candidate.hdhr.deviceId = using;

  if(!isPlainObject(file.hdhr)) {

    file.hdhr = {};
  }

  file.hdhr.deviceId = using;

  return { configured, generated, kind: "deviceId", using };
}

/* When saving user configuration, we only want to persist values that differ from defaults. This keeps the config file clean and makes it easy to see what the user has
 * actually customized. It also ensures that when defaults change in a new version, users automatically get the new defaults for settings they haven't explicitly set.
 */

/**
 * Recursively removes empty objects from a nested object structure. An object is considered empty if it has no own enumerable properties, or if all its properties are
 * themselves empty objects.
 * @param obj - The object to clean.
 * @returns A new object with empty nested objects removed.
 */
function removeEmptyObjects(obj: Record<string, unknown>): Record<string, unknown> {

  const result: Record<string, unknown> = {};

  for(const key of Object.keys(obj)) {

    const value = obj[key];

    // Recursively clean nested objects.
    if(isPlainObject(value)) {

      const cleaned = removeEmptyObjects(value);

      // Only include if the cleaned object is not empty.
      if(Object.keys(cleaned).length > 0) {

        result[key] = cleaned;
      }
    } else {

      // Include non-object values as-is.
      result[key] = value;
    }
  }

  return result;
}

/**
 * Filters a user configuration object to remove values that match the defaults. This produces a minimal config file containing only the settings the user has actually
 * customized. Empty nested objects are also removed.
 * @param config - The user configuration to filter.
 * @returns A new configuration object containing only non-default values.
 */
export function filterDefaults(config: UserConfig): UserConfig {

  const filtered: Record<string, unknown> = {};

  // Iterate over all known settings and check if the value differs from the default. A list setting is decided here too, by its members in any order.
  for(const settings of Object.values(CONFIG_METADATA)) {

    for(const setting of settings) {

      const value = getNestedValue(config, setting.path);

      // Skip undefined values (setting not present in config).
      if(value === undefined) {

        continue;
      }

      const defaultValue = getNestedValue(DEFAULTS, setting.path);

      // Only include if the value differs from the default.
      if(!isEqualToDefault(value, defaultValue)) {

        setNestedValue(filtered, setting.path, value);
      }
    }
  }

  /* Keep the fields the process writes, whose paths lie outside the metadata, so the loop above never wrote them. Each is kept by the rule its PROCESS_FIELDS
   * kind states: a state field when its value has its default's shape and differs from the default, by the same comparison the loop above applies, and a
   * schema field when its predicate holds. The order of this loop and the metadata loop does not matter, because the table and the metadata never share a
   * path, which the drift tests hold.
   */
  for(const [ fieldPath, field ] of Object.entries(PROCESS_FIELDS)) {

    const value = getNestedValue(config, fieldPath);

    switch(field.kind) {

      case "schema": {

        if(field.preserve(value)) {

          setNestedValue(filtered, fieldPath, value);
        }

        break;
      }

      case "state": {

        const defaultValue = getNestedValue(DEFAULTS, fieldPath);

        if(hasDefaultShape(value, defaultValue) && !isEqualToDefault(value, defaultValue)) {

          setNestedValue(filtered, fieldPath, value);
        }

        break;
      }

      default: {

        assertNever(field);
      }
    }
  }

  // Remove any empty nested objects that resulted from filtering.
  return removeEmptyObjects(filtered);
}
