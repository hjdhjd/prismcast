/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settingsCatalog.ts: The settings catalog: each setting's metadata and its lookup by path.
 */

import { HTTP_LOG_LEVELS, PAGE_WAIT_LIMIT_MS, VIDEO_BITRATE_MODES } from "../../types/index.ts";
import type { Nullable, ReactivityClass } from "../../types/index.ts";
import { BYTES_PER_MEGABYTE } from "../../utils/index.ts";
import { getValidPresetIds } from "./presets.ts";

/* The millisecond spans the configuration states more than once: the upper bounds several bounded settings share, and the rolling windows DEFAULTS opens in
 * userConfig.ts. Each is named for the duration it expresses, so a bound and a window that happen to agree on a number still read as the separate durations
 * they are.
 */
export const FIVE_MINUTES_MS = 300000;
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

      description: "Maximum wait after Chrome launches for PrismCast's capture extension to connect: its worker starting, its recording document opening, " +
        "and that document's hello reaching PrismCast. The launch proceeds as soon as the extension connects. Increase it if PrismCast cannot start " +
        "Chrome on a heavily loaded machine.",
      displayDivisor: 1000,
      displayUnit: "seconds",
      envVar: "BROWSER_INIT_TIMEOUT",
      label: "Chrome Start Timeout",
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
      label: "Tuner Name",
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
      label: "Stop Idle Stream After",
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
      displayDivisor: BYTES_PER_MEGABYTE,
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
      label: "Stalled Checks Before Recovery",
      max: 10,
      min: 1,
      path: "playback.stallCountThreshold",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Minimum change in video.currentTime (seconds) to consider playback progressing.",
      envVar: "STALL_THRESHOLD",
      label: "Minimum Playback Progress",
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

      description: "Failed Chrome relaunches within the window that trip the relaunch governor into a cooldown. The first failures relaunch immediately.",
      envVar: "RELAUNCH_FAILURE_THRESHOLD",
      label: "Relaunch Failure Threshold",
      max: 20,
      min: 1,
      path: "recovery.relaunchFailureThreshold",
      reactivity: "live",
      type: "integer"
    },
    {

      description: "Time window for counting failed Chrome relaunches toward the governor trip.",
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

      description: "Interval between stale page cleanup runs. Identifies and closes orphaned Chrome pages.",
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
      label: "Listen Address",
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

      description: "Video codecs allowed for Chrome capture. H.264 is always available as the universal baseline. Additional codecs require GPU hardware " +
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

      description: "Audio bitrate for Chrome capture. The capture encodes its audio as AAC at this rate, and Chrome on Windows encodes at up to 192kbps. " +
        "256kbps provides high-quality stereo audio.",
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

      description: "Maximum simultaneous streams. Each stream uses a Chrome tab and resources.",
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

      description: "Video bitrate for Chrome capture. HLS copies this stream directly (no re-encoding). 8Mbps suits 720p; 15-20Mbps for 1080p. " +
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
