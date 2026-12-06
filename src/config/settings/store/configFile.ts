/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * configFile.ts: The configuration file's shape and its one store, with the reads and writes that go through it.
 */

import { CURRENT_CONFIG_SCHEMA_VERSION, configMigrations } from "./migrations.ts";
import type { Nullable, ServicesUpgradeState } from "../../../types/index.ts";
import { createFileStore } from "../../persistence.ts";
import { getConfigFilePath } from "../../paths.ts";
import { normalizeStoredConfig } from "./normalize.ts";

/* The user config file stores partial configuration - only the settings that differ from defaults. All fields are optional because missing fields use defaults.
 */

/**
 * Partial browser configuration for user config file.
 */
export interface UserBrowserConfig {

  executablePath?: Nullable<string>;
  initTimeout?: number;
}

/**
 * Partial HLS configuration for user config file.
 */
export interface UserHLSConfig {

  idleTimeout?: number;
  maxSegments?: number;
  segmentDuration?: number;
}

/**
 * Partial logging configuration for user config file.
 */
export interface UserLoggingConfig {

  debugFilter?: string;
  maxSize?: number;
}

/**
 * Partial playback configuration for user config file.
 */
export interface UserPlaybackConfig {

  bufferingGracePeriod?: number;
  channelSelectorDelay?: number;
  channelSwitchDelay?: number;
  iframeInitDelay?: number;
  maxPageReloads?: number;
  monitorInterval?: number;
  pageReloadWindow?: number;
  sourceReloadDelay?: number;
  stallCountThreshold?: number;
  stallThreshold?: number;
  sustainedPlaybackRequired?: number;
}

/**
 * Partial recovery configuration for user config file.
 */
export interface UserRecoveryConfig {

  backoffJitter?: number;
  circuitBreakerThreshold?: number;
  circuitBreakerWindow?: number;
  maxBackoffDelay?: number;
  relaunchFailureThreshold?: number;
  relaunchFailureWindow?: number;
  relaunchHealthHold?: number;
  stalePageCleanupInterval?: number;
  stalePageGracePeriod?: number;
}

/**
 * Partial server configuration for user config file.
 */
export interface UserServerConfig {

  host?: string;
  port?: number;
}

/**
 * Partial streaming configuration for user config file.
 */
export interface UserStreamingConfig {

  audioBitsPerSecond?: number;
  captureAtPreset?: boolean;
  captureCodecs?: string[];
  frameRate?: number;
  maxConcurrentStreams?: number;
  maxNavigationRetries?: number;
  navigationTimeout?: number;
  qualityPreset?: string;
  videoBitrateMode?: string;
  videoBitsPerSecond?: number;
  videoTimeout?: number;
}

/**
 * Partial channels configuration for user config file.
 */
export interface UserChannelsConfig {

  // Service tags anchored on the Services tab, none by default.
  anchoredServices?: string[];

  // Service tags whose automatic login is on, off for every service by default.
  automaticLoginServices?: string[];

  // Whether automatic ranking orders each channel's sources, for every channel that follows the Services tab.
  automaticRanking?: boolean;

  // Sort direction for the channels table.
  channelSortDirection?: string;

  // Sort field for the channels table.
  channelSortField?: string;

  // List of predefined channel keys that are disabled.
  disabledPredefined?: string[];

  // Whether every step of the Overview's Get started has held once.
  getStartedCompleted?: boolean;

  // Your services, in rank order. Empty is a list the user has not chosen.
  serviceOrder?: string[];

  // Where the upgrade to Your services stands.
  servicesUpgrade?: ServicesUpgradeState;

  // Whether the Service Setup flow has been completed or skipped.
  setupCompleted?: boolean;

  // Optional column field names currently visible in the channels table.
  visibleColumns?: string[];
}

/**
 * Partial HDHomeRun configuration for user config file.
 */
export interface UserHdhrConfig {

  deviceId?: string;
  discoveryEnabled?: boolean;
  enabled?: boolean;
  friendlyName?: string;
  port?: number;
}

/**
 * Partial Channels DVR connection configuration for user config file.
 */
export interface UserChannelsDvrConfig {

  host?: string;
  port?: number;
}

/**
 * Partial paths configuration for user config file.
 */
export interface UserPathsConfig {

  chromeDataDir?: Nullable<string>;
  logFile?: Nullable<string>;
}

/**
 * User configuration with all fields optional. This is the structure of the config.json file. The schemaVersion and migrationsApplied fields are managed by
 * the file store framework's migration runner; consumers should treat them as opaque metadata.
 */
export interface UserConfig {

  browser?: UserBrowserConfig;
  channels?: UserChannelsConfig;
  channelsDvr?: UserChannelsDvrConfig;
  hdhr?: UserHdhrConfig;
  hls?: UserHLSConfig;
  logging?: UserLoggingConfig;

  // Audit trail of schema migrations applied to this file, in order. Managed by the file store framework's migration runner.
  migrationsApplied?: string[];

  paths?: UserPathsConfig;
  playback?: UserPlaybackConfig;
  recovery?: UserRecoveryConfig;

  // Schema version. Managed by the file store framework's migration runner. Files predating this field are treated as version 1.
  schemaVersion?: number;

  server?: UserServerConfig;
  streaming?: UserStreamingConfig;
}

/**
 * Result of loading user config, includes parse error flag for UI display.
 */
export interface UserConfigLoadResult {

  // The loaded configuration (empty object if file missing or parse error).
  config: UserConfig;

  // True if the config file exists but contains invalid JSON.
  parseError: boolean;

  // Error message if parseError is true.
  parseErrorMessage?: string;

  // True if the config file exists but could not be read for a reason other than its absence (a permission or I/O failure). The config is then the defaults,
  // which describe nothing about the file, so the store refuses to write over it.
  readError: boolean;
}

/* The config file path is resolved via the centralized paths module (config/paths.ts). The data directory is initialized at startup before config loading.
 * Configuration persistence uses a transactional file store that provides atomic writes, serialized mutations, corruption protection, and backup rotation.
 * Every settings and process-field write goes through config/settings/configuration.ts, by saveConfiguration() or writeProcessFields(); the boot's correcting write and
 * the release migrations write through the store directly. Each is a store mutation that refuses to write over a file it could not parse or read, which prevents
 * the class of bugs where a corrupt file gets silently overwritten with nearly-empty data.
 */

/* Transactional store instance for config.json. The beforeWrite hook corrects the stored codec list, holds the stored page waits to PAGE_WAIT_LIMIT_MS, and drops
 * every value equal to its default on every write - a save, the boot's correcting write, a startup migration's or a backup recovery's, and every other write the
 * process makes - and logs the corrections it makes, whichever call site started it. The correction belongs here rather than in any one caller because the
 * settings form cannot clear the H.264 box or show an identifier outside the recognized codecs, so a stored list the server cannot capture with would otherwise
 * outlive every save, and a hand-edited wait over the limit would outlive every save the same way. The DeviceID is
 * corrected by the configuration layer instead, where the boot loads the file and where a settings save writes it, and never by a process write, because a
 * generated id is random and cannot be corrected twice independently: a hook that generated its own would store one id while the process ran another. Schema
 * migrations run automatically via the file store framework's migration runner before the data reaches mergeConfiguration.
 */
const configStore = createFileStore<UserConfig>({

  beforeWrite: normalizeStoredConfig,
  currentSchemaVersion: CURRENT_CONFIG_SCHEMA_VERSION,
  defaultValue: (): UserConfig => ({ schemaVersion: CURRENT_CONFIG_SCHEMA_VERSION }),
  getSchemaVersion: (data: UserConfig): number => data.schemaVersion ?? 1,
  label: "settings",
  migrations: configMigrations,
  parse: (raw: string): UserConfig => JSON.parse(raw) as UserConfig,
  path: getConfigFilePath,
  recordMigration: (data: UserConfig, description: string): void => {

    data.migrationsApplied ??= [];
    data.migrationsApplied.push(description);
  },
  setSchemaVersion: (data: UserConfig, version: number): void => { data.schemaVersion = version; }
});

/**
 * Reads the current configuration from disk without acquiring the serialization lock. Returns the parsed (and migrated) config with parse status. Use this for
 * read-only access (export endpoints, startup initialization). Every write the running process makes goes through config/settings/configuration.ts instead.
 * @returns The loaded configuration with parse status.
 */
export async function readConfig(): Promise<UserConfigLoadResult> {

  const result = await configStore.read();

  return {

    config: result.data,
    parseError: result.parseError,
    parseErrorMessage: result.parseErrorMessage,
    readError: result.readError
  };
}

/**
 * Serialized read-modify-write operation on config.json. The mutation function receives the current config (already migrated to the latest schema version) and
 * modifies it in place. The store handles atomicity, serialization, corruption guard, backup, schema migration, and normalizeStoredConfig via the framework.
 *
 * This writes the file and nothing else. It is the store-level write a test calls to seed a file, to exercise the store's write hook, or to stand in for a
 * writer outside the configuration layer, as the ordering suite's concurrent write does. Every write the running process makes, the release migrations
 * aside, goes through config/settings/configuration.ts instead, by saveConfiguration() for the settings surface or writeProcessFields() for the fields the process owns,
 * and by the boot's correcting write, each through mutateConfigThen(), so the file and the running configuration move together.
 * @param fn - Mutation function. Receives current config. Modify in place; return value is ignored. A throw inside it writes nothing.
 * @throws FileStoreParseError if config.json contains invalid JSON and no usable backup exists, and FileStoreReadError if config.json could not be read.
 */
export async function mutateConfig(fn: (current: UserConfig) => void): Promise<void> {

  await configStore.mutate(fn);
}

/**
 * Serialized read-modify-write operation on config.json whose follow-up runs once the write has landed, while the store's queue is still held, so no other
 * write reads the file until the follow-up settles. Its callers are in the configuration layer in config/settings/configuration.ts: the save and the process write, which
 * each move the running configuration in the follow-up of their write (a save's reconcile and a process write's commit), and the boot's correcting write, whose
 * follow-up resolves at once. Nothing the follow-up awaits may write config.json, because that write would wait on the queue the follow-up holds and never
 * settle.
 * @param fn - Mutation function. Receives current config, modifies it in place, and returns the follow-up. A throw inside it writes nothing and runs no
 *   follow-up.
 * @returns The follow-up's result.
 * @throws FileStoreParseError if config.json contains invalid JSON and no usable backup exists, FileStoreReadError if config.json could not be read, and
 *   whatever the follow-up rejects with.
 */
export async function mutateConfigThen<R>(fn: (current: UserConfig) => () => Promise<R>): Promise<R> {

  return configStore.mutateThen(fn);
}
