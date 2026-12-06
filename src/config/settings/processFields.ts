/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * processFields.ts: The configuration fields the process writes, and the reactivity class of every configuration leaf.
 */

import type { ProcessFieldReactivity, ReactivityClass } from "../../types/index.ts";
import { assertNever, ownEntry } from "../../utils/index.ts";
import { getSettingByPath } from "./settingsCatalog.ts";

// The fields the process writes.

/**
 * The declaration of one configuration field the process writes. The process writes every field in PROCESS_FIELDS, and the settings form writes none of them.
 * The kind tag is the field's whole declaration, and each kind carries one rule:
 *
 * - A state field is process-owned state the running configuration holds. It is kept on disk when its value has its default's shape and differs from the
 *   default, is brought back at boot when its value has its default's shape and is not the empty string, and is applied as its reactivity class says. Its
 *   default, which DEFAULTS already owns, decides its save rule and its restore rule, so the entry states nothing but its class. An empty string at a state
 *   field means no value, so the boot leaves the default standing.
 * - A schema field belongs to the file-store framework's migration runner. It exists only in the file, never in the running configuration, and it is kept
 *   when its predicate holds.
 *
 * One entry carries one kind, and the table refuses a second declaration of a field at compile time, because an object literal cannot repeat a key.
 */
export type ProcessField =
  { readonly kind: "schema"; readonly preserve: (value: unknown) => boolean } |
  { readonly kind: "state"; readonly reactivity: ProcessFieldReactivity };

/* The table's literal, declared once. It is checked against the entry type with satisfies rather than annotated with it, so its keys and kind tags stay literal
 * and ProcessFieldPath can derive the state paths from them; PROCESS_FIELDS exports it under the record type every consumer reads.
 */
const PROCESS_FIELD_TABLE = {

  "channels.anchoredServices": { kind: "state", reactivity: "live" },
  "channels.automaticLoginServices": { kind: "state", reactivity: "live" },
  "channels.automaticRanking": { kind: "state", reactivity: "live" },
  "channels.channelSortDirection": { kind: "state", reactivity: "live" },
  "channels.channelSortField": { kind: "state", reactivity: "live" },
  "channels.disabledPredefined": { kind: "state", reactivity: "live" },
  "channels.getStartedCompleted": { kind: "state", reactivity: "live" },
  "channels.serviceOrder": { kind: "state", reactivity: "live" },
  "channels.servicesUpgrade": { kind: "state", reactivity: "live" },
  "channels.setupCompleted": { kind: "state", reactivity: "live" },
  "channels.visibleColumns": { kind: "state", reactivity: "live" },
  "channelsDvr.host": { kind: "state", reactivity: "live" },
  "hdhr.deviceId": { kind: "state", reactivity: "live" },
  "logging.debugFilter": { kind: "state", reactivity: "live" },

  // The audit trail of the migrations that have run, kept once it names one.
  "migrationsApplied": { kind: "schema", preserve: (value: unknown): boolean => Array.isArray(value) && (value.length > 0) },

  // The version the migration runner reads to decide which migrations still run, kept whenever it is a number.
  "schemaVersion": { kind: "schema", preserve: (value: unknown): boolean => typeof value === "number" }
} satisfies Readonly<Record<string, ProcessField>>;

/**
 * Every configuration field the process writes, keyed by dot path in ASCII order. The drift tests in processFields.test.ts hold the state keys equal to exactly
 * the leaves DEFAULTS defines outside CONFIG_METADATA, so a leaf added to the configuration without an entry here, or an entry left behind for a leaf that
 * moved into the metadata, fails at test time rather than throwing inside a save. A state field's class follows the same rule a setting's declared class does,
 * read off the field's own readers. The parameterized preservation sweep in test/integration/routes/settings-preservation.test.ts iterates the table directly, so a new
 * entry is covered by that sweep once the entry's seed value joins that file's SEED_VALUES table.
 */
export const PROCESS_FIELDS: Readonly<Record<string, ProcessField>> = PROCESS_FIELD_TABLE;

/**
 * The dot path of a field the process owns: a state entry of PROCESS_FIELDS. A process write answers its leaves by these paths, so a path the table does not
 * declare as a state field is a compile error.
 */
export type ProcessFieldPath = {
  [Path in keyof typeof PROCESS_FIELD_TABLE]: (typeof PROCESS_FIELD_TABLE)[Path] extends { readonly kind: "state" } ? Path : never
}[keyof typeof PROCESS_FIELD_TABLE];

/**
 * Answers the table's entry for a path, through Object.hasOwn, so an inherited key such as toString is never read as a field.
 * @param fieldPath - The dot-separated configuration path.
 * @returns The entry, or undefined when the table declares no field at the path.
 */
function getProcessField(fieldPath: string): ProcessField | undefined {

  return ownEntry(PROCESS_FIELDS, fieldPath);
}

/**
 * Resolves the reactivity class of any configuration leaf: the class its settings metadata declares, or the class its PROCESS_FIELDS state entry states. A
 * schema field exists only in the file, never in the running configuration, so it carries no class, and an unclassified path is a coding error rather than an
 * operator's, so each throws rather than guessing a class.
 * @param settingPath - The dot-separated configuration path (e.g., "hdhr.port").
 * @returns The leaf's reactivity class.
 * @throws When the path is neither a setting nor a state field.
 */
export function getReactivityClass(settingPath: string): ReactivityClass {

  const setting = getSettingByPath(settingPath);

  if(setting) {

    return setting.reactivity;
  }

  const field = getProcessField(settingPath);

  if(field) {

    switch(field.kind) {

      case "schema": {

        // A schema field is no leaf of the running configuration, so it falls through to the refusal below.
        break;
      }

      case "state": {

        return field.reactivity;
      }

      default: {

        assertNever(field);
      }
    }
  }

  throw new Error("The configuration path " + settingPath + " carries no reactivity class.");
}
