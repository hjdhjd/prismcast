/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userConfig.ts: User configuration file management for PrismCast.
 */
import { ADVANCED_TAB, SETTINGS_TAB } from "./uiTabs.shared.ts";
import { CAPTURE_BASELINE_CODEC, HTTP_LOG_LEVELS, PAGE_WAIT_LIMIT_MS, RECOGNIZED_CODECS, VIDEO_BITRATE_MODES } from "../types/index.ts";
import type { Config, Nullable, ProcessFieldReactivity, ReactivityClass, ServicesUpgradeState } from "../types/index.ts";
import { DEFAULT_PRESET, getValidPresetIds } from "./presets.ts";
import { LOG, assertNever, generateDeviceId, isPlainObject, ownEntry, sanitizeString, validateDeviceId } from "../utils/index.ts";
import type { Migration, MigrationNote } from "./persistence.ts";
import type { CliOverrides } from "./index.ts";
import { createFileStore } from "./persistence.ts";
import { getConfigFilePath } from "./paths.ts";
import { isDeepStrictEqual } from "node:util";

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

/* The millisecond spans this file states more than once: the upper bounds several bounded settings share, and the rolling windows DEFAULTS opens. Each is named
 * for the duration it expresses, so a bound and a window that happen to agree on a number still read as the separate durations they are.
 */
const FIVE_MINUTES_MS = 300000;
const TEN_MINUTES_MS = 600000;
const ONE_HOUR_MS = 3600000;

/* Each configurable setting has metadata describing its type, valid range, environment variable name, and human-readable description. This metadata is used by the
 * /config web UI to render appropriate form fields and validation, and by the validation system to check values before saving.
 */

/**
 * Metadata describing a single configuration setting. Note: Default values are not stored here to avoid duplication. Use getNestedValue(DEFAULTS, setting.path) to get
 * the default value for a setting.
 */
export interface SettingMetadata {

  // Path to a boolean setting that must be enabled for this setting to be active. When the referenced setting is false, this field is visually greyed out in the
  // UI. The field values are still submitted during save to avoid losing custom values when the parent toggle is temporarily disabled.
  dependsOn?: string;

  // Human-readable description shown in the UI.
  description: string;

  // Divisor for converting stored value to display value (e.g., 1000 to convert ms to seconds). When set, the UI displays value/displayDivisor and stores
  // submittedValue*displayDivisor.
  displayDivisor?: number;

  // Number of decimal places for display when using displayDivisor. Defaults to 1 for integers and 2 for floats, so a value like 1500ms displays as 1.5s.
  displayPrecision?: number;

  // Human-friendly unit for display when displayDivisor is set (e.g., "seconds" instead of "ms"). Overrides unit for display purposes.
  displayUnit?: string;

  // Environment variable that can override this setting, or null if not overridable.
  envVar: Nullable<string>;

  // Human-readable label for form fields.
  label: string;

  // Key identifying which list item provider to use when rendering a checkboxList. The provider is looked up in the LIST_ITEM_PROVIDERS registry in the settings
  // renderer. This keeps the config layer free of browser/runtime dependencies - the routes layer owns the registry and can safely import browser capabilities.
  listItemsKey?: string;

  // Key identifying the lockout provider in the settings renderer's LOCKOUT_PROVIDERS registry, which decides at render whether this setting's control is
  // disabled and why: the provider answers the notice shown under the disabled control, or undefined when the control is live. The registry lives in the routes
  // layer for the reason the list item providers' does, and a provider disables only the form's control, the configuration's corrections being what hold a value.
  lockoutKey?: string;

  // Maximum allowed value for numeric settings.
  max?: number;

  // Minimum allowed value for numeric settings.
  min?: number;

  // Dot-separated path to the setting (e.g., "browser.initTimeout").
  path: string;

  /* How a saved value reaches the running process. A live setting is read at its point of use or refreshed by a config-change handler, so a save commits it to
   * the running configuration once its handler realizes it. A next-stream setting is read once when a stream starts, so a save commits it for the streams that
   * start afterward. A restart setting is read once at boot, or at a Chrome launch into the browser that launch keeps running, so a save writes it to the file
   * and holds it out of the running configuration until a restart reads it. The class describes the readers as they stand: a setting whose reader changes
   * declares the class that reader earns.
   */
  readonly reactivity: ReactivityClass;

  // Data type for validation and form field rendering.
  type: "boolean" | "checkboxList" | "float" | "host" | "integer" | "path" | "port" | "string";

  // Unit of measurement displayed in the UI (e.g., "ms", "bps").
  unit?: string;

  // Valid values for string type settings.
  validValues?: string[];
}

/**
 * Metadata for all configurable settings, organized by category.
 */
export const CONFIG_METADATA: Record<string, SettingMetadata[]> = {

  browser: [
    {

      description: "Path to Chrome executable. Leave empty to autodetect.",
      envVar: "CHROME_BIN",
      label: "Chrome Executable Path",
      path: "browser.executablePath",
      reactivity: "restart",
      type: "path"
    },
    {

      description: "Maximum wait after browser launch for PrismCast's capture extension to connect: its worker starting, its recording document opening, " +
        "and that document's hello reaching PrismCast. The launch proceeds as soon as the extension connects. Increase it if PrismCast cannot start " +
        "Chrome on a heavily loaded machine.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "BROWSER_INIT_TIMEOUT",
      label: "Browser Init Timeout",
      max: 30000,
      min: 100,
      path: "browser.initTimeout",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    }
  ],

  channelsDvr: [
    {

      description: "TCP port for the user's Channels DVR API. PrismCast polls Channels DVR over HTTP for show-info, device-mapping discovery, and pretune " +
        "scheduling. The default is the canonical Channels DVR port. Override only when the user has changed the DVR's listen port from its default.",
      envVar: "CHANNELS_DVR_PORT",
      label: "Channels DVR Port",
      max: 65535,
      min: 1,
      path: "channelsDvr.port",
      reactivity: "live",
      type: "port"
    }
  ],

  hdhr: [
    {

      description: "Enable HDHomeRun emulation. When enabled, PrismCast runs a second HTTP server that emulates an HDHomeRun tuner so Plex can use PrismCast " +
        "as a live TV source. With LAN discovery also enabled (below) Plex auto-detects PrismCast on the network; otherwise enter the address manually in " +
        "the form IP:port (e.g., 192.168.1.100:5004) via Plex's DVR setup screen.",
      envVar: "HDHR_ENABLED",
      label: "Enable HDHomeRun Emulation",
      path: "hdhr.enabled",
      reactivity: "live",
      type: "boolean"
    },
    {

      dependsOn: "hdhr.enabled",
      description: "Enable LAN discovery. When on, PrismCast responds to HDHomeRun discovery broadcasts on UDP port 65001 so Plex finds PrismCast on the " +
        "local network automatically. Channels DVR also auto-discovers but its discovery flow assumes the standard HDHomeRun port 80, which most " +
        "installations cannot bind - Channels DVR users should add PrismCast manually as a Custom Channels source instead of relying on auto-discovery. " +
        "Disable LAN discovery entirely in multi-tenant environments or when another real HDHomeRun device is present on the same network.",
      envVar: "HDHR_DISCOVERY_ENABLED",
      label: "Enable LAN Discovery",
      path: "hdhr.discoveryEnabled",
      reactivity: "live",
      type: "boolean"
    },
    {

      dependsOn: "hdhr.enabled",
      description: "TCP port for the HDHomeRun emulation server. This is the port you enter when manually adding the tuner in Plex (e.g., " +
        "192.168.1.100:5004). Setting this to 80 also enables Channels DVR's HDHomeRun auto-discovery, but ports below 1024 require elevated privileges to " +
        "bind on most platforms.",
      envVar: "HDHR_PORT",
      label: "HDHomeRun Port",
      max: 65535,
      min: 1,
      path: "hdhr.port",
      reactivity: "live",
      type: "port"
    },
    {

      dependsOn: "hdhr.enabled",
      description: "Display name shown in clients for this tuner. Helps identify PrismCast when you have multiple HDHomeRun devices.",
      envVar: "HDHR_FRIENDLY_NAME",
      label: "Friendly Name",
      path: "hdhr.friendlyName",
      reactivity: "live",
      type: "string"
    }
  ],

  hls: [
    {

      description: "Target duration for each HLS segment. Shorter segments reduce latency but increase overhead.",
      envVar: "HLS_SEGMENT_DURATION",
      label: "Segment Duration",
      max: 10,
      min: 1,
      path: "hls.segmentDuration",
      reactivity: "next-stream",
      type: "integer",
      unit: "seconds"
    },
    {

      description: "Maximum segments to keep in memory per stream. Controls buffer depth and memory usage.",
      envVar: "HLS_MAX_SEGMENTS",
      label: "Max Segments",
      max: 60,
      min: 3,
      path: "hls.maxSegments",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Time before an idle HLS stream is terminated. Applies when no segment requests are received.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "HLS_IDLE_TIMEOUT",
      label: "Idle Timeout",
      max: FIVE_MINUTES_MS,
      min: 10000,
      path: "hls.idleTimeout",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    }
  ],

  logging: [
    {

      description: "HTTP request logging level. \"none\" disables logging, \"errors\" logs only 4xx/5xx responses, \"filtered\" logs important requests while " +
        "skipping high-frequency endpoints, \"all\" logs everything.",
      envVar: "HTTP_LOG_LEVEL",
      label: "HTTP Log Level",
      path: "logging.httpLogLevel",
      reactivity: "live",
      type: "string",
      validValues: [...HTTP_LOG_LEVELS]
    },
    {

      description: "Maximum log file size in bytes. When exceeded, the file is trimmed to at most half this size, keeping the most recent complete lines.",
      displayDivisor: 1048576,
      displayPrecision: 1,
      displayUnit: "MB",
      envVar: "LOG_MAX_SIZE",
      label: "Max Log Size",
      max: 104857600,
      min: 524288,
      path: "logging.maxSize",
      reactivity: "live",
      type: "integer",
      unit: "bytes"
    }
  ],

  paths: [
    {

      description: "Absolute path override for Chrome's user data directory. When set, Chrome profile data is stored at this path instead of the default " +
        "location inside the data directory. Useful for placing Chrome data on a different volume.",
      envVar: "PRISMCAST_CHROME_DATA_DIR",
      label: "Chrome Data Directory",
      path: "paths.chromeDataDir",
      reactivity: "restart",
      type: "path"
    },
    {

      description: "Absolute path override for the log file. When set, logs are written to this path instead of the default location inside the data directory.",
      envVar: "PRISMCAST_LOG_FILE",
      label: "Log File Path",
      path: "paths.logFile",
      reactivity: "restart",
      type: "path"
    }
  ],

  playback: [
    {

      description: "Grace period for buffering before declaring a stall. Prevents false positives from brief network hiccups.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "BUFFERING_GRACE_PERIOD",
      label: "Buffering Grace Period",
      max: 60000,
      min: 1000,
      path: "playback.bufferingGracePeriod",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Delay after clicking a channel selector before checking for video.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "CHANNEL_SELECTOR_DELAY",
      label: "Channel Selector Delay",
      max: 30000,
      min: 500,
      path: "playback.channelSelectorDelay",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Delay after channel switch for stream to stabilize before health monitoring begins.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "CHANNEL_SWITCH_DELAY",
      label: "Channel Switch Delay",
      max: 30000,
      min: 500,
      path: "playback.channelSwitchDelay",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Delay for iframe content to initialize before searching for video elements.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "IFRAME_INIT_DELAY",
      label: "Iframe Init Delay",
      max: 30000,
      min: 500,
      path: "playback.iframeInitDelay",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Maximum full page navigations allowed within the reload window. Prevents reload loops on broken streams.",
      envVar: "MAX_PAGE_RELOADS",
      label: "Max Page Reloads",
      max: 20,
      min: 1,
      path: "playback.maxPageReloads",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Interval between playback health checks. Shorter intervals detect problems faster but use more CPU.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "MONITOR_INTERVAL",
      label: "Monitor Interval",
      max: 30000,
      min: 500,
      path: "playback.monitorInterval",
      reactivity: "next-stream",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Time window for tracking page reload frequency. After this period, the reload counter resets.",
      displayDivisor: 60000,
      displayUnit: "minutes",
      envVar: "PAGE_RELOAD_WINDOW",
      label: "Page Reload Window",
      max: ONE_HOUR_MS,
      min: 60000,
      path: "playback.pageReloadWindow",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Longest wait after reloading the video source for the video to become ready to play.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "SOURCE_RELOAD_DELAY",
      label: "Source Reload Delay",
      max: 30000,
      min: 500,
      path: "playback.sourceReloadDelay",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Consecutive stalled checks before triggering recovery.",
      envVar: "STALL_COUNT_THRESHOLD",
      label: "Stall Count Threshold",
      max: 10,
      min: 1,
      path: "playback.stallCountThreshold",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Minimum change in video.currentTime (seconds) to consider playback progressing.",
      envVar: "STALL_THRESHOLD",
      label: "Stall Threshold",
      max: 5,
      min: 0.01,
      path: "playback.stallThreshold",
      reactivity: "live",
      type: "float",
      unit: "seconds"
    },
    {

      description: "Duration of healthy playback required before resetting escalation level. Prevents stutter loops.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "SUSTAINED_PLAYBACK_REQUIRED",
      label: "Sustained Playback Required",
      max: FIVE_MINUTES_MS,
      min: 10000,
      path: "playback.sustainedPlaybackRequired",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    }
  ],

  recovery: [
    {

      description: "Random jitter added to retry delays. Prevents thundering herd on retries.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "BACKOFF_JITTER",
      label: "Backoff Jitter",
      max: 10000,
      min: 0,
      path: "recovery.backoffJitter",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Failures within circuit breaker window that trigger stream termination.",
      envVar: "CIRCUIT_BREAKER_THRESHOLD",
      label: "Circuit Breaker Threshold",
      max: 100,
      min: 1,
      path: "recovery.circuitBreakerThreshold",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Time window for counting failures toward the circuit breaker. A source still failing at the end of it is given up.",
      displayDivisor: 60000,
      displayUnit: "minutes",
      envVar: "CIRCUIT_BREAKER_WINDOW",
      label: "Circuit Breaker Window",
      max: ONE_HOUR_MS,
      min: 60000,
      path: "recovery.circuitBreakerWindow",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Maximum delay between retry attempts. Exponential backoff is capped at this value.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "MAX_BACKOFF_DELAY",
      label: "Max Backoff Delay",
      max: 60000,
      min: 1000,
      path: "recovery.maxBackoffDelay",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Failed browser relaunches within the window that trip the relaunch governor into a cooldown. The first failures relaunch immediately.",
      envVar: "RELAUNCH_FAILURE_THRESHOLD",
      label: "Relaunch Failure Threshold",
      max: 20,
      min: 1,
      path: "recovery.relaunchFailureThreshold",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Time window for counting failed browser relaunches toward the governor trip.",
      displayDivisor: 60000,
      displayUnit: "minutes",
      envVar: "RELAUNCH_FAILURE_WINDOW",
      label: "Relaunch Failure Window",
      max: ONE_HOUR_MS,
      min: 60000,
      path: "recovery.relaunchFailureWindow",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Continuous capture-readiness required before the relaunch governor resets to its normal state.",
      displayDivisor: 60000,
      displayUnit: "minutes",
      envVar: "RELAUNCH_HEALTH_HOLD",
      label: "Relaunch Health Hold",
      max: TEN_MINUTES_MS,
      min: 60000,
      path: "recovery.relaunchHealthHold",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Interval between stale page cleanup runs. Identifies and closes orphaned browser pages.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "STALE_PAGE_CLEANUP_INTERVAL",
      label: "Stale Page Cleanup Interval",
      max: TEN_MINUTES_MS,
      min: 10000,
      path: "recovery.stalePageCleanupInterval",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Grace period before closing a page that appears stale. Prevents race conditions during initialization.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "STALE_PAGE_GRACE_PERIOD",
      label: "Stale Page Grace Period",
      max: 120000,
      min: 5000,
      path: "recovery.stalePageGracePeriod",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    }
  ],

  server: [
    {

      description: "IP address to bind the HTTP server. Use 0.0.0.0 for all interfaces, 127.0.0.1 for local only.",
      envVar: "HOST",
      label: "Host",
      path: "server.host",
      reactivity: "restart",
      type: "host"
    },
    {

      description: "TCP port for the HTTP server. Channels DVR and other clients connect here.",
      envVar: "PORT",
      label: "Port",
      max: 65535,
      min: 1,
      path: "server.port",
      reactivity: "restart",
      type: "port"
    }
  ],

  streaming: [
    {

      description: "Video codecs allowed for browser capture. H.264 is always available as the universal baseline. Additional codecs require GPU hardware " +
        "encoding support - codecs without hardware support are shown as disabled.",
      envVar: "CAPTURE_CODECS",
      label: "Capture Codecs",
      listItemsKey: "captureCodecs",
      path: "streaming.captureCodecs",
      reactivity: "next-stream",
      type: "checkboxList"
    },
    {

      description: "The maximum resolution for captures. A capture matches what its channel delivers, up to this preset. A channel PrismCast hasn't seen yet " +
        "captures at the preset, as does every channel when Always Capture at Preset is on. Bitrate and frame rate can be customized separately.",
      envVar: "QUALITY_PRESET",
      label: "Quality Preset",
      path: "streaming.qualityPreset",
      reactivity: "next-stream",
      type: "string",
      validValues: getValidPresetIds()
    },
    {

      description: "Capture every channel at the quality preset's resolution. When this is off, PrismCast matches each capture to the resolution the channel " +
        "delivers, up to the preset, so a 720p channel is captured at 720p instead of being upscaled.",
      envVar: "CAPTURE_AT_PRESET",
      label: "Always Capture at Preset",
      path: "streaming.captureAtPreset",
      reactivity: "next-stream",
      type: "boolean"
    },
    {

      description: "Audio bitrate for browser capture. The capture encodes its audio as AAC at this rate. 256kbps provides high-quality stereo audio.",
      displayDivisor: 1000,
      displayUnit: "kbps",
      envVar: "AUDIO_BITRATE",
      label: "Audio Bitrate",
      max: 512000,
      min: 32000,
      path: "streaming.audioBitsPerSecond",
      reactivity: "next-stream",
      type: "integer",
      unit: "bps"
    },
    {

      description: "Target frame rate. 60fps is ideal for sports; 30fps works for most TV content. A capture follows the rate the page actually delivers, down to " +
        "half this value on macOS and Linux.",
      envVar: "FRAME_RATE",
      label: "Frame Rate",
      max: 60,
      min: 30,
      path: "streaming.frameRate",
      reactivity: "next-stream",
      type: "integer",
      unit: "fps"
    },
    {

      description: "Maximum simultaneous streams. Each stream uses a browser tab and resources.",
      envVar: "MAX_CONCURRENT_STREAMS",
      label: "Max Concurrent Streams",
      max: 100,
      min: 1,
      path: "streaming.maxConcurrentStreams",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Maximum navigation retry attempts before giving up.",
      envVar: "MAX_NAV_RETRIES",
      label: "Max Navigation Retries",
      max: 50,
      min: 1,
      path: "streaming.maxNavigationRetries",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Timeout for page navigation. Increase for slow networks or heavy pages.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "NAV_TIMEOUT",
      label: "Navigation Timeout",
      max: PAGE_WAIT_LIMIT_MS,
      min: 1000,
      path: "streaming.navigationTimeout",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    },
    {

      description: "Video bitrate for browser capture. HLS copies this stream directly (no re-encoding). 8Mbps suits 720p; 15-20Mbps for 1080p. " +
        "Under variable mode the rate is a ceiling: a calm picture uses far less, a busy one fills it.",
      displayDivisor: 1000000,
      displayUnit: "Mbps",
      envVar: "VIDEO_BITRATE",
      label: "Video Bitrate",
      max: 50000000,
      min: 100000,
      path: "streaming.videoBitsPerSecond",
      reactivity: "next-stream",
      type: "integer",
      unit: "bps"
    },
    {

      description: "Whether the capture's video encoder runs at a variable or a constant bitrate. Variable lets the rate follow the picture; constant holds the " +
        "configured rate. Chrome holds a constant rate only with a hardware encoder on Linux or Windows; everywhere else, captures run at a variable bitrate.",
      envVar: "VIDEO_BITRATE_MODE",
      label: "Video Bitrate Mode",
      lockoutKey: "videoBitrateMode",
      path: "streaming.videoBitrateMode",
      reactivity: "next-stream",
      type: "string",
      validValues: [...VIDEO_BITRATE_MODES]
    },
    {

      description: "Timeout for video element to become ready after navigation.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "VIDEO_TIMEOUT",
      label: "Video Timeout",
      max: PAGE_WAIT_LIMIT_MS,
      min: 1000,
      path: "streaming.videoTimeout",
      reactivity: "live",
      type: "integer",
      unit: "ms"
    }
  ]
};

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
 * Every settings and process-field write goes through config/index.ts, by saveConfiguration() or writeProcessFields(); the boot's correcting write and the
 * release migrations write through the store directly. Each is a store mutation that refuses to write over a file it could not parse or read, which prevents
 * the class of bugs where a corrupt file gets silently overwritten with nearly-empty data.
 */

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
const configMigrations: Record<number, Migration<UserConfig>> = {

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

// Capture corrections.

/**
 * The capture values one configuration layer holds, the running configuration's or the configuration file's own, each present only where that layer defines it.
 */
export interface CaptureValues {

  readonly captureCodecs?: readonly string[];
}

/**
 * One correction a capture value needs before the server can capture with it, tagged by the correction it makes. Each carries the value as configured and the
 * value in effect, and the codec list's correction for unrecognized identifiers also carries the identifiers it ignores.
 *
 * - baseline: a codec list without the H.264 baseline gains it first, because every capture can fall back to it without GPU encoding.
 * - unrecognizedCodecs: a codec list drops every identifier outside RECOGNIZED_CODECS, the one definition of the codecs the server can capture.
 */
export type CaptureCorrection =
  { readonly configured: readonly string[]; readonly kind: "baseline"; readonly using: readonly string[] } |
  { readonly configured: readonly string[]; readonly ignored: readonly string[]; readonly kind: "unrecognizedCodecs"; readonly using: readonly string[] };

/**
 * The answer correctCaptureValues() gives: the corrected values and the corrections made to reach them.
 */
export interface CorrectedCapture {

  // The corrections made, in a fixed order: the codec list's unrecognized identifiers, then its baseline. Empty when the values needed none.
  readonly corrections: CaptureCorrection[];

  // The corrected values, holding exactly the keys the input held, so a caller spreads them over the layer they came from.
  readonly values: { readonly captureCodecs?: string[] };
}

/**
 * Corrects capture values to ones the server can capture with. It reads nothing but its argument and changes nothing, so the candidate every boot and every
 * save builds and the configuration file the store writes ask it the same question and get the same answer. A codec list in effect is never empty, because the
 * baseline is restored to any list that lacks it.
 * @param values - The capture values a configuration layer holds. A codec list is passed only when it is an array.
 * @returns The corrected values and the corrections made.
 */
export function correctCaptureValues(values: CaptureValues): CorrectedCapture {

  const corrections: CaptureCorrection[] = [];
  const corrected: { captureCodecs?: string[] } = {};

  if(values.captureCodecs !== undefined) {

    // Each codec correction names the list in effect once every correction is made, so that list is computed before any codec correction is recorded.
    const configured = values.captureCodecs;
    const recognized = new Set<string>(RECOGNIZED_CODECS);
    const ignored = configured.filter((codec) => !recognized.has(codec));
    const using = configured.filter((codec) => recognized.has(codec));
    const restoresBaseline = !using.includes(CAPTURE_BASELINE_CODEC);

    if(restoresBaseline) {

      using.unshift(CAPTURE_BASELINE_CODEC);
    }

    if(ignored.length > 0) {

      corrections.push({ configured, ignored, kind: "unrecognizedCodecs", using });
    }

    if(restoresBaseline) {

      corrections.push({ configured, kind: "baseline", using });
    }

    corrected.captureCodecs = using;
  }

  return { corrections, values: corrected };
}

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

// Page wait corrections.

/**
 * The page waits one configuration layer holds, the running configuration's or the configuration file's own, each as that layer holds it, so a value of the
 * wrong type reaches the correction as it is and leaves it untouched.
 */
export interface PageWaitValues {

  readonly navigationTimeout?: unknown;
  readonly videoTimeout?: unknown;
}

/**
 * One page wait lowered to PAGE_WAIT_LIMIT_MS: the setting's path, the value as configured, and the value in effect.
 */
export interface PageWaitCorrection {

  readonly applied: number;
  readonly configured: number;
  readonly kind: "pageWait";
  readonly path: string;
}

/**
 * The answer correctPageWaits() gives: the lowered values and the corrections made to reach them.
 */
export interface CorrectedPageWaits {

  // The corrections made, the navigation wait's before the video wait's. Empty when no wait was over the limit.
  readonly corrections: PageWaitCorrection[];

  // The lowered values, holding only the waits a correction lowered, so a caller spreads them over the layer they came from and leaves every other value as it is.
  readonly values: { readonly navigationTimeout?: number; readonly videoTimeout?: number };
}

// The page waits a configuration holds, each the key of a streaming setting.
const PAGE_WAIT_KEYS = [ "navigationTimeout", "videoTimeout" ] as const;

/**
 * Answers whether a page wait is over PAGE_WAIT_LIMIT_MS, the one test every lowering of a wait applies. Only a whole number qualifies, so a quoted value or a
 * fraction is left as it is and the validation that refuses a wait of the wrong type still refuses it, where a numeric comparison would coerce it into a lowered
 * number the server then accepts.
 * @param value - The wait as its configuration layer holds it.
 * @returns True when the wait is a whole number above the limit.
 */
export function exceedsPageWaitLimit(value: unknown): value is number {

  return (typeof value === "number") && Number.isInteger(value) && (value > PAGE_WAIT_LIMIT_MS);
}

/**
 * Lowers each page wait over PAGE_WAIT_LIMIT_MS to that limit, the longest wait the protocol limit lets run its course. It reads nothing but its argument and
 * changes nothing, so the candidate every boot and every save builds and the configuration file the store writes ask it the same question and get the same
 * answer.
 * @param values - The page waits a configuration layer holds.
 * @returns The lowered values and the corrections made.
 */
export function correctPageWaits(values: PageWaitValues): CorrectedPageWaits {

  const corrections: PageWaitCorrection[] = [];
  const corrected: { navigationTimeout?: number; videoTimeout?: number } = {};

  for(const key of PAGE_WAIT_KEYS) {

    const configured = values[key];

    if(exceedsPageWaitLimit(configured)) {

      corrections.push({ applied: PAGE_WAIT_LIMIT_MS, configured, kind: "pageWait", path: "streaming." + key });
      corrected[key] = PAGE_WAIT_LIMIT_MS;
    }
  }

  return { corrections, values: corrected };
}

// Stored corrections.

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
  label: "configuration",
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
 * read-only access (export endpoints, startup initialization). Every write the running process makes goes through config/index.ts instead.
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
 * aside, goes through config/index.ts instead, by saveConfiguration() for the settings surface or writeProcessFields() for the fields the process owns, and by
 * the boot's correcting write, each through mutateConfigThen(), so the file and the running configuration move together.
 * @param fn - Mutation function. Receives current config. Modify in place; return value is ignored. A throw inside it writes nothing.
 * @throws FileStoreParseError if config.json contains invalid JSON and no usable backup exists, and FileStoreReadError if config.json could not be read.
 */
export async function mutateConfig(fn: (current: UserConfig) => void): Promise<void> {

  await configStore.mutate(fn);
}

/**
 * Serialized read-modify-write operation on config.json whose follow-up runs once the write has landed, while the store's queue is still held, so no other
 * write reads the file until the follow-up settles. Its callers are in the configuration layer in config/index.ts: the save and the process write, which each
 * move the running configuration in the follow-up of their write (a save's reconcile and a process write's commit), and the boot's correcting write, whose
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

/**
 * Gets a value from a nested object using a dot-separated path.
 * @param obj - The object to read from.
 * @param settingPath - Dot-separated path (e.g., "browser.viewport.width").
 * @returns The value at the path, or undefined if not found.
 */
export function getNestedValue(obj: unknown, settingPath: string): unknown {

  const parts = settingPath.split(".");
  let current: unknown = obj;

  for(const part of parts) {

    if((current === null) || (current === undefined) || (typeof current !== "object")) {

      return undefined;
    }

    current = (current as Record<string, unknown>)[part];
  }

  return current;
}

/**
 * Sets a value in a nested object using a dot-separated path, creating intermediate objects as needed.
 * @param obj - The object to modify.
 * @param settingPath - Dot-separated path (e.g., "browser.viewport.width").
 * @param value - The value to set.
 */
export function setNestedValue(obj: Record<string, unknown>, settingPath: string, value: unknown): void {

  const parts = settingPath.split(".");
  let current = obj;

  for(const part of parts.slice(0, -1)) {

    current[part] ??= {};

    current = current[part] as Record<string, unknown>;
  }

  current[parts.at(-1) ?? ""] = value;
}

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

/* The configuration UI uses a simplified two-tab structure: Settings (common options) and Advanced (expert tuning). Rather than annotating every setting with UI
 * placement, we explicitly list the Settings tab contents and derive everything else.
 *
 * Architecture:
 * - CONFIG_METADATA is the single source of truth for what settings exist
 * - SETTINGS_TAB_SECTIONS defines the Settings tab with explicit sections and paths (non-collapsible visual groupings)
 * - Advanced tab contains everything NOT in SETTINGS_TAB_SECTIONS, grouped by storage category (collapsible sections)
 * - ADVANCED_SECTION_META defines Advanced section display names and order
 *
 * Common tasks:
 * - Add a new setting: Add to CONFIG_METADATA under the appropriate category. It appears in the Advanced tab under its category's section when the category
 *   has an ADVANCED_SECTION_META entry; a setting in any other category renders only once it is promoted to SETTINGS_TAB_SECTIONS or its category is added to
 *   ADVANCED_SECTION_META.
 * - Promote a setting to Settings tab: Add its path to the appropriate section in SETTINGS_TAB_SECTIONS. It moves from Advanced to Settings.
 * - Reorder Settings sections: Reorder entries in SETTINGS_TAB_SECTIONS.
 * - Reorder Advanced sections: Reorder entries in ADVANCED_SECTION_META.
 * - Add a new Advanced section: Add a new category to CONFIG_METADATA and a corresponding entry to ADVANCED_SECTION_META.
 *
 * Edge cases:
 * - Orphaned path in SETTINGS_TAB_SECTIONS (setting removed from CONFIG_METADATA): Silently filtered out during derivation.
 * - Category not in ADVANCED_SECTION_META: Settings in that category are excluded from the Advanced tab.
 */

/**
 * Metadata for a UI tab in the configuration interface.
 */
export interface UITab {

  // Brief description shown at the top of the tab.
  description: string;

  // Human-readable tab name.
  displayName: string;

  // Tab identifier used in URLs and DOM.
  id: string;

  // Settings to display in this tab.
  settings: SettingMetadata[];
}

/**
 * Metadata for a collapsible section within the Advanced tab.
 */
export interface AdvancedSection {

  // Human-readable section name.
  displayName: string;

  // Section identifier.
  id: string;

  // Settings to display in this section.
  settings: SettingMetadata[];
}

/**
 * Metadata for a non-collapsible section within the Settings tab. Uses the same structure as AdvancedSection for consistency.
 */
export type SettingsSection = AdvancedSection;

/* The settings "promoted" to the main Settings tab, organized into visual sections. These are the options most users might actually change. Everything else goes to
 * the Advanced tab, grouped by storage category. Sections are displayed in array order.
 */
const SETTINGS_TAB_SECTIONS: { displayName: string; id: string; paths: string[] }[] = [

  {

    displayName: "Server",
    id: "server",
    paths: [ "server.port", "server.host" ]
  },
  {

    displayName: "Browser",
    id: "browser",
    paths: [ "browser.executablePath", "browser.initTimeout" ]
  },
  {

    displayName: "Capture",
    id: "capture",
    paths: [ "streaming.captureCodecs", "streaming.qualityPreset", "streaming.captureAtPreset", "streaming.videoBitsPerSecond", "streaming.videoBitrateMode",
      "streaming.audioBitsPerSecond", "streaming.frameRate" ]
  },
  {

    displayName: "HDHomeRun / Plex",
    id: "hdhr",
    paths: [ "hdhr.enabled", "hdhr.discoveryEnabled", "hdhr.port", "hdhr.friendlyName" ]
  }
];

/* Display metadata for Advanced tab sections. The category field must match a key in CONFIG_METADATA. Entries are sorted alphabetically by category.
 */
const ADVANCED_SECTION_META: { category: string; displayName: string }[] = [

  { category: "channelsDvr", displayName: "Channels DVR" },
  { category: "hls", displayName: "HLS" },
  { category: "logging", displayName: "Logging" },
  { category: "paths", displayName: "Paths" },
  { category: "playback", displayName: "Playback" },
  { category: "recovery", displayName: "Recovery" },
  { category: "streaming", displayName: "Streaming" }
];

/**
 * Returns all setting paths from CONFIG_METADATA.
 * @returns Array of all setting paths.
 */
function getAllSettingPaths(): string[] {

  return Object.values(CONFIG_METADATA).flat().map((s) => s.path);
}

/**
 * Looks up a setting by its path.
 * @param settingPath - The dot-separated path (e.g., "streaming.videoBitsPerSecond").
 * @returns The setting metadata, or undefined if not found.
 */
export function getSettingByPath(settingPath: string): SettingMetadata | undefined {

  for(const settings of Object.values(CONFIG_METADATA)) {

    const found = settings.find((s) => s.path === settingPath);

    if(found) {

      return found;
    }
  }

  return undefined;
}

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
 * Returns the sections for the Settings tab with resolved setting metadata.
 * @returns Array of section definitions.
 */
export function getSettingsTabSections(): SettingsSection[] {

  return SETTINGS_TAB_SECTIONS.map((section) => ({

    displayName: section.displayName,
    id: section.id,
    settings: section.paths.map((p) => getSettingByPath(p)).filter((s): s is SettingMetadata => s !== undefined)
  }));
}

/**
 * Returns the UI tabs for the configuration interface. The Settings tab contains commonly-used options; the Advanced tab contains everything else.
 * @returns Array of UI tab definitions.
 */
export function getUITabs(): UITab[] {

  // Derive settings tab paths from sections.
  const settingsTabPaths = SETTINGS_TAB_SECTIONS.flatMap((s) => s.paths);

  // Build Settings tab from sections.
  const settingsTabSettings = settingsTabPaths.map((p) => getSettingByPath(p)).filter((s): s is SettingMetadata => s !== undefined);

  // Build Advanced tab from everything not in Settings.
  const advancedPaths = getAllSettingPaths().filter((p) => !settingsTabPaths.includes(p));
  const advancedSettings = advancedPaths.map((p) => getSettingByPath(p)).filter((s): s is SettingMetadata => s !== undefined);

  return [
    {

      ...SETTINGS_TAB,
      description: "Configure common server and streaming options.",
      settings: settingsTabSettings
    },
    {

      ...ADVANCED_TAB,
      description: "Expert tuning options. The defaults work well for most setups.",
      settings: advancedSettings
    }
  ];
}

/**
 * Returns the collapsible sections for the Advanced tab. Each section groups settings by their storage category.
 * @returns Array of section definitions.
 */
export function getAdvancedSections(): AdvancedSection[] {

  // Derive settings tab paths from sections.
  const settingsTabPaths = SETTINGS_TAB_SECTIONS.flatMap((s) => s.paths);

  // Get all paths that belong in Advanced (not in Settings).
  const advancedPaths = getAllSettingPaths().filter((p) => !settingsTabPaths.includes(p));

  // Pair every advanced path with its resolved setting and category prefix, then drop entries whose category is empty or whose setting lookup failed. The
  // surviving pairs feed Map.groupBy below for the actual grouping.
  const settingsByPath = advancedPaths
    .map((path) => ({ category: path.split(".")[0] ?? "", setting: getSettingByPath(path) }))
    .filter((entry): entry is { category: string; setting: SettingMetadata } => Boolean(entry.category && entry.setting));

  // Group by category (first path segment) using the standard ESNext.Collection grouper.
  const byCategory = Map.groupBy(settingsByPath, (entry) => entry.category);

  // Return sections in the defined order with display names.
  return ADVANCED_SECTION_META
    .filter((meta) => byCategory.has(meta.category))
    .map((meta) => ({

      displayName: meta.displayName,
      id: meta.category,
      settings: byCategory.get(meta.category)?.map((entry) => entry.setting) ?? []
    }));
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
 * Answers whether a value has its default's shape: an array for an array default, and a value of the default's own type for any other. It is the one statement
 * of the shape rule in this module, and a caller that applies it treats a value without its default's shape as absent.
 * @param value - The value to check.
 * @param defaultValue - The default the value stands in for.
 * @returns True when the value has the default's shape.
 */
function hasDefaultShape(value: unknown, defaultValue: unknown): boolean {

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

    return !hasDefaultShape(value, defaultValue) || isDeepStrictEqual((value as unknown[]).toSorted(), defaultValue.toSorted());
  }

  // Handle null/undefined cases.
  if((value === null) || (value === undefined)) {

    return (defaultValue === null) || (defaultValue === undefined);
  }

  if((defaultValue === null) || (defaultValue === undefined)) {

    return false;
  }

  const primitive: string | number | boolean = value as string | number | boolean;
  const defaultPrimitive: string | number | boolean = defaultValue as string | number | boolean;

  return String(primitive) === String(defaultPrimitive);
}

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
 * Every configuration field the process writes, keyed by dot path in ASCII order. The drift tests in userConfig.test.ts hold the state keys equal to exactly
 * the leaves DEFAULTS defines outside CONFIG_METADATA, so a leaf added to the configuration without an entry here, or an entry left behind for a leaf that
 * moved into the metadata, fails at test time rather than throwing inside a save. A state field's class follows the same rule a setting's declared class does,
 * read off the field's own readers. The parameterized preservation sweep in test/e2e/routes/settings-preservation.test.ts iterates the table directly, so a new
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
