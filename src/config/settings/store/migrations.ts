/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * migrations.ts: The configuration file's schema version and the migrations that bring a file up to it.
 */

import type { Migration, MigrationNote } from "../../persistence.ts";
import type { UserConfig } from "./configFile.ts";
import { isPlainObject } from "../../../utils/index.ts";

/**
 * Current schema version for config.json, the version every file this build writes carries. Migrations are declared in configMigrations below; the framework
 * runs them in order from the file's stored version up to this constant, stamps the new version after each, and records the audit trail in migrationsApplied.
 *
 * Version history:
 *   1 - Original. Provider-themed channel field names ("enabledProviders", "precacheProviders") and "foxcom" service tag still present.
 *   2 - Service-themed naming. Renames "enabledProviders" -> "enabledServices", "precacheProviders" -> "precacheServices", and "foxcom" -> "foxone" inside
 *       the channels.enabledServices array. Companion to channels.json v3 which renames foxcom in channel keys and selections.
 *   3 - DVR connection namespace. Moves the top-level `dvrHost` field into `channelsDvr.host`, splitting any legacy `host:port` value so the host portion
 *       lands at `channelsDvr.host` (host-only) and the port portion lands at `channelsDvr.port` only when the user has not already customized the port.
 *   4 - Capture mode retirement. Drops the retired capture mode setting from the streaming block.
 *   5 - Precaching list retirement. Drops the retired channel lineup precaching list from the channels block.
 *   6 - Your services. Renames "enabledServices" -> "serviceOrder" and marks the boot's one write of the list in the default order.
 */
export const CURRENT_CONFIG_SCHEMA_VERSION = 6;

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_CONFIG_SCHEMA_VERSION,
 * stamping the new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place.
 */
export const configMigrations: Record<number, Migration<UserConfig>> = {

  2: {

    apply: applyChannelsProviderRenameMigration,
    description: "Rename legacy provider-themed channel field names and foxcom service tag to foxone"
  },

  3: {

    apply: applyDvrHostNamespaceMigration,
    description: "Move dvrHost into channelsDvr.host (split legacy host:port format)"
  },

  4: {

    apply: applyCaptureModeRetirementMigration,
    description: "Drop the retired capture mode setting"
  },

  5: {

    apply: applyPrecacheListRetirementMigration,
    description: "Drop the retired channel lineup precaching list"
  },

  6: {

    apply: applyServiceOrderMigration,
    description: "Rename the service filter to the ordered service list and mark the upgrade to order it"
  }
};

/**
 * Reports whether a settings document's version reads as one: a whole number at or above zero, the only numbers the chain can walk from. A huge negative number would
 * spin the walk, whose increment cannot move it, and a fractional one would stamp a chain that ran nothing.
 * @param version - The document's schemaVersion member.
 * @returns True when the value reads as a schema version.
 */
export function isSchemaVersion(version: unknown): version is number {

  return (typeof version === "number") && Number.isInteger(version) && (version >= 0);
}

/**
 * Upgrades a settings document that never passed through the file store, an older export at the settings import, to the current schema: the same chain the store runs,
 * then the current version's stamp, and no audit list, because the file the document merges into keeps its own. A value that does not read as a version, or a current
 * one, stands as it arrived.
 * @param document - The settings document, mutated in place.
 */
export function migrateConfigDocument(document: UserConfig): void {

  const version = document.schemaVersion;

  if(!isSchemaVersion(version) || (version >= CURRENT_CONFIG_SCHEMA_VERSION)) {

    return;
  }

  for(let target = version + 1; target <= CURRENT_CONFIG_SCHEMA_VERSION; target++) {

    configMigrations[target]?.apply(document);
  }

  document.schemaVersion = CURRENT_CONFIG_SCHEMA_VERSION;
  Reflect.deleteProperty(document, "migrationsApplied");
}

/**
 * Moves the stored list to the ordered list's name and marks the boot's one write of it in the default order, which waits for the boot because it needs every
 * service's name. When both names coexist on disk the new name wins and the old one goes. A document with no channels block gains none, because that install has no
 * setup completed and the wizard covers it.
 *
 * Exported for unit-test coverage. Production callers reach this only through the schema migration runner and migrateConfigDocument, never directly.
 *
 * @param data - The pre-migration UserConfig data, mutated in place.
 */
export function applyServiceOrderMigration(data: UserConfig): void {

  if(!isPlainObject(data.channels)) {

    return;
  }

  // The predicate narrows to a permissive shape, which reads the old name, because it is not declared on UserChannelsConfig - it only exists on older on-disk files.
  const channels = data.channels;

  if(!Array.isArray(channels["serviceOrder"]) && Array.isArray(channels["enabledServices"])) {

    channels["serviceOrder"] = channels["enabledServices"];
  }

  delete channels["enabledServices"];
  channels["servicesUpgrade"] = "order";
}

/**
 * Drops a saved capture mode from the streaming block. No setting reads it, so a saved value names nothing and is removed silently.
 *
 * Exported for unit-test coverage of the removal. Production callers reach this only through the schema migration runner, never directly.
 *
 * @param data - The pre-migration UserConfig data, mutated in place.
 */
export function applyCaptureModeRetirementMigration(data: UserConfig): void {

  // Cast to a permissive shape because the retired key is not declared on UserStreamingConfig - it only exists on older on-disk files.
  const streaming = data.streaming as Record<string, unknown> | undefined;

  if(streaming) {

    delete streaming["captureMode"];
  }
}

/**
 * Drops a saved channel lineup precaching list from the channels block. No setting reads it, so a saved value names nothing and is removed silently.
 *
 * Exported for unit-test coverage of the removal. Production callers reach this only through the schema migration runner, never directly.
 *
 * @param data - The pre-migration UserConfig data, mutated in place.
 */
export function applyPrecacheListRetirementMigration(data: UserConfig): void {

  // Cast to a permissive shape because the retired key is not declared on UserChannelsConfig - it only exists on older on-disk files.
  const channels = data.channels as Record<string, unknown> | undefined;

  if(channels) {

    delete channels["precacheServices"];
  }
}

/**
 * Renames the legacy provider-themed channel fields to their current service-themed names: `enabledProviders` -> `enabledServices`,
 * `precacheProviders` -> `precacheServices`, and the `"foxcom"` tag -> `"foxone"` inside `enabledServices`. When both legacy and current names coexist on disk
 * (a rare hand-edited collision), the current name wins and the legacy key is deleted - operator intent on the new name takes precedence over the auto-rename.
 *
 * Behavioral contract: this is a pure transformation on the on-disk shape. Configs without a `channels` block are left untouched (early return); configs that
 * already have the v2 shape (no legacy keys present) are unchanged at the field level (repeat runs make no further change), though the foxcom-to-foxone map
 * runs unconditionally over the present `enabledServices` array because that operation is itself a no-op for already-migrated tags.
 *
 * Exported for unit-test coverage of the rename cases (each rename, collision wins, foxcom remap, no-channels early return). Production callers reach this
 * only through the schema migration runner, never directly.
 *
 * @param data - The pre-migration UserConfig data, mutated in place.
 */
export function applyChannelsProviderRenameMigration(data: UserConfig): void {

  // Cast to a permissive shape because the legacy provider-themed keys are not declared on UserChannelsConfig - they only exist on older on-disk files.
  const channels = data.channels as Record<string, unknown> | undefined;

  if(!channels) {

    return;
  }

  // Rename enabledProviders -> enabledServices. If both are present (rare hand-edited case) the current name wins.
  if(Array.isArray(channels["enabledProviders"])) {

    if(!Array.isArray(channels["enabledServices"])) {

      channels["enabledServices"] = channels["enabledProviders"];
    }

    delete channels["enabledProviders"];
  }

  // Rename precacheProviders -> precacheServices.
  if(Array.isArray(channels["precacheProviders"])) {

    if(!Array.isArray(channels["precacheServices"])) {

      channels["precacheServices"] = channels["precacheProviders"];
    }

    delete channels["precacheProviders"];
  }

  // Rename "foxcom" -> "foxone" inside the enabledServices service-tag filter.
  if(Array.isArray(channels["enabledServices"])) {

    channels["enabledServices"] = (channels["enabledServices"] as string[]).map((tag) => (tag === "foxcom") ? "foxone" : tag);
  }
}

/**
 * Splits a legacy `dvrHost` value into the new `channelsDvr.host` / `channelsDvr.port` namespace. The host portion is always host-only, never host:port;
 * legacy values carrying an embedded port (e.g., `192.168.1.5:8089`) are split so the host lands at `channelsDvr.host` and the port lands at
 * `channelsDvr.port` IFF the user has not already customized the port. When both an embedded port and an explicit user-set port exist, the explicit port
 * wins (with a warning on the notes list) and the embedded port is discarded - the user's deliberate choice takes precedence over implicit legacy data.
 *
 * Splits at the LAST colon so bracket-wrapped IPv6 forms like `[::1]:8089` survive (the production setDvrHost function always rejects bare-colon values,
 * but disk files may carry hand-edited content the framework cannot vet). When the trailing portion does not parse as a valid port number (1..65535), the
 * entire input is treated as a host-only value rather than fabricating a bogus port.
 *
 * Exported for unit-test coverage of the splitting cases (host-only, host+default-port, host+non-default-port collision). Production callers reach this only
 * through the schema migration runner, never directly.
 *
 * @param data - The pre-migration UserConfig data, mutated in place.
 * @param notes - The list a line about what the migration changed goes on, which the write that persists the change logs.
 */
export function applyDvrHostNamespaceMigration(data: UserConfig, notes: MigrationNote[] = []): void {

  // The legacy field is not declared on the current UserConfig; we read it through a permissive cast to access the on-disk pre-migration shape. After migration
  // the field is deleted so it cannot leak into the post-migration write path.
  const legacy = data as { dvrHost?: unknown };
  const dvrHost = legacy.dvrHost;

  if(typeof dvrHost !== "string") {

    return;
  }

  let host = dvrHost;
  let embeddedPort: number | undefined;

  // Split at the last colon so bracket-wrapped IPv6 (e.g., [::1]:8089) survives. If the trailing portion does not parse as a valid TCP port, treat the whole
  // input as host-only - avoid fabricating a port from a malformed string.
  const colonIdx = dvrHost.lastIndexOf(":");

  if(colonIdx >= 0) {

    const tail = dvrHost.slice(colonIdx + 1);
    const parsed = Number(tail);

    if(Number.isInteger(parsed) && (parsed >= 1) && (parsed <= 65535)) {

      host = dvrHost.slice(0, colonIdx);
      embeddedPort = parsed;
    }
  }

  data.channelsDvr ??= {};
  data.channelsDvr.host = host;

  // Migrate the embedded port only when the user has not customized the port already. A user-set port reflects an explicit choice that overrides whatever the
  // legacy host:port string encoded - prefer the explicit value and note the conflict so it is auditable.
  if(embeddedPort !== undefined) {

    const userPort = data.channelsDvr.port;

    if(userPort === undefined) {

      data.channelsDvr.port = embeddedPort;
    } else if(userPort !== embeddedPort) {

      notes.push({ level: "warn", message: "Schema migration v3: legacy dvrHost \"" + dvrHost + "\" carried embedded port " + String(embeddedPort) +
        " but channelsDvr.port is already set to " + String(userPort) + ". Keeping the explicit port; embedded port discarded." });
    }
  }

  delete legacy.dvrHost;
}
