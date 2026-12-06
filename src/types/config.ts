/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config.ts: Application configuration type definitions for PrismCast.
 */

import type { ChannelSortField, Nullable, SortDirection } from "./common.shared.ts";
import type { VIDEO_BITRATE_MODES } from "./config.shared.ts";

/* These interfaces define the structure of the application configuration. The Config interface is the root configuration object, with nested interfaces for each
 * functional area. Most values can be supplied through a layered priority (CLI flags override environment variables, which override the config file, which overrides
 * builtin defaults), while a few are managed internally - the Channels DVR host is auto-discovered, the HDHomeRun device ID is auto-generated, and the debug filter
 * is owned by the /debug UI. The configuration is validated at startup to catch misconfigurations before the server begins accepting connections.
 *
 * The field comments below state what each field means and why it exists. A setting's default lives in DEFAULTS, and its environment variable, valid range and
 * description in CONFIG_METADATA, which config/settings/settingsCatalog.ts declares, so the comments restate none of them.
 */

/**
 * Browser-related configuration controlling Chrome launch behavior. Viewport dimensions are derived from the quality preset via getPresetViewport() and are not
 * stored in this configuration object.
 */
export interface BrowserConfig {

  // Path to the Chrome executable. When null, the application searches common installation paths across macOS, Linux, and Windows. Setting this explicitly is
  // useful in containerized environments or when multiple browser versions are installed.
  executablePath: Nullable<string>;

  // Maximum time in milliseconds to wait after browser launch for PrismCast's capture extension to connect: its worker found, its offscreen document created,
  // and that document's hello received on the launch's server. A capture attempted before the extension connects has nowhere to record to. The launch proceeds
  // as soon as the extension connects, so this is a ceiling rather than a fixed delay. Increase this value if PrismCast cannot start Chrome on a heavily loaded machine.
  initTimeout: number;
}

/**
 * Filesystem path overrides for Chrome profile data and the log file.
 */
export interface PathsConfig {

  // Absolute path override for Chrome's user data directory (profile, cookies, cache), or null to use the default location inside the data directory. When null,
  // the directory is <dataDir>/chromedata. Setting this allows storing Chrome data on a different volume, or reusing one profile across installs that never run
  // at the same time.
  chromeDataDir: Nullable<string>;

  // Absolute path override for the log file, or null to use the default location (<dataDir>/prismcast.log). Setting this allows writing logs to a different
  // volume or a centralized log directory.
  logFile: Nullable<string>;
}

/**
 * Playback monitoring and recovery timing configuration. These values control how quickly the system detects playback problems and how aggressively it attempts
 * recovery. The defaults balance responsiveness against false positives from temporary buffering.
 */
export interface PlaybackConfig {

  // Time in milliseconds to allow buffering before declaring a stall. Live streams occasionally buffer due to network conditions, and triggering recovery too
  // quickly causes unnecessary disruption. This grace period prevents false positives while still catching genuine stalls.
  bufferingGracePeriod: number;

  // Time in milliseconds to wait after clicking a channel selector before checking for video. Some multi-channel players have animated transitions or need time to
  // load the new channel's stream.
  channelSelectorDelay: number;

  // Time in milliseconds to wait after a channel switch completes for the stream to stabilize. This delay allows the player to finish any post-switch
  // initialization before we begin monitoring playback health.
  channelSwitchDelay: number;

  // Time in milliseconds to wait for iframe content to initialize before searching for video elements. When video is embedded in an iframe, the iframe document
  // loads asynchronously after the parent page. Searching too early returns no results.
  iframeInitDelay: number;

  // Maximum number of full page navigations allowed within the pageReloadWindow time period. Full page reloads are the most disruptive recovery action, so we limit
  // their frequency to prevent reload loops on fundamentally broken streams. When the limit is reached, recovery falls back to less disruptive source reloads.
  maxPageReloads: number;

  // Interval in milliseconds between playback health checks. Each check evaluates video state (currentTime, paused, ended, error, readyState) and triggers recovery
  // if problems are detected. Shorter intervals detect problems faster but increase CPU usage.
  monitorInterval: number;

  // Time window in milliseconds for tracking page reload frequency. Page reloads within this window count toward the maxPageReloads limit. After the window
  // expires, the reload counter resets.
  pageReloadWindow: number;

  // The longest time in milliseconds to wait after reloading the video source for the reloaded video to become ready to play (readyState 3) before playback
  // restarts and monitoring resumes. Source reloads (resetting video.src and calling load()) require time for the player to reinitialize its internal state and
  // buffer, and a video ready sooner resumes sooner.
  sourceReloadDelay: number;

  // Number of consecutive stalled checks before triggering recovery. A single stalled check might be a temporary glitch, so we require multiple consecutive
  // failures before acting. With a 2-second monitor interval and threshold of 2, recovery triggers after 4-6 seconds of no progress.
  stallCountThreshold: number;

  // Minimum change in video.currentTime (in seconds) between checks to consider playback progressing. Values below this threshold are considered stalled. This
  // accounts for timing precision issues and very slow playback rates.
  stallThreshold: number;

  // Time in milliseconds of continuous healthy playback required before resetting the escalation level. After recovery succeeds, we keep the escalation level
  // elevated briefly in case the fix was temporary. Only after sustained healthy playback do we reset to level 0. This prevents "stutter loops" where playback
  // works briefly then fails again.
  sustainedPlaybackRequired: number;
}

/**
 * Recovery behavior configuration controlling retry logic, backoff timing, and circuit breaker thresholds. These settings determine how the system handles
 * failures and prevents runaway resource consumption from broken streams.
 */
export interface RecoveryConfig {

  // Maximum random jitter in milliseconds added to retry backoff delays. Jitter prevents "thundering herd" problems where multiple failed operations retry at
  // exactly the same time, overwhelming the target service. The actual jitter for each retry is a random value between 0 and this maximum.
  backoffJitter: number;

  // Number of failures within the circuitBreakerWindow that triggers stream termination. The circuit breaker prevents endless recovery attempts on fundamentally
  // broken streams (wrong URL, geo-blocked content, expired authentication). When tripped, the stream is terminated and the client connection closed.
  circuitBreakerThreshold: number;

  // Time window in milliseconds for the circuit breaker, timed from the first failure counted since the last sustained-health reset. The breaker trips when the
  // threshold is reached within the window, or at the first failure at or past its end. Occasional failures a stream recovers from are cleared by the sustained
  // healthy playback that follows them, while a stream that keeps failing is given up on however slowly its failures recur.
  circuitBreakerWindow: number;

  // Maximum delay in milliseconds between retry attempts. Exponential backoff doubles the delay after each failure, but this cap prevents excessively long waits.
  // The actual delay is: min(1000 * 2^(attempt-1), maxBackoffDelay) + random(0, backoffJitter).
  maxBackoffDelay: number;

  // Number of failed browser relaunches within relaunchFailureWindow that trips the browser relaunch governor into a cooldown. Below this, the first relaunch
  // failures retry immediately (no penalty for the common transient); at it, the governor backs off along an escalating cooldown so a persistently-broken browser
  // stops thrashing Chrome. Biased eager-for-the-first-failure.
  relaunchFailureThreshold: number;

  // Time window in milliseconds for counting failed browser relaunches toward relaunchFailureThreshold. Failures outside this window do not count, so isolated
  // failures over a long period never trip the governor while a rapid burst does.
  relaunchFailureWindow: number;

  // Continuous capture-readiness in milliseconds required before the browser relaunch governor resets to its normal state. The reset is health-gated rather than
  // success-gated: only sustained readiness clears the accrued failures and the cooldown escalation, so a flapping browser (briefly ready, then dead) still accrues
  // toward a trip.
  relaunchHealthHold: number;

  // Interval in milliseconds between stale page cleanup runs. Browser pages can accumulate if cleanup fails during stream termination. This periodic cleanup
  // identifies and closes pages not associated with active streams, preventing memory exhaustion.
  stalePageCleanupInterval: number;

  // Grace period in milliseconds before a page is considered stale. When a page is not associated with any active stream, we wait this duration before closing it.
  // This prevents race conditions where a page is briefly untracked during stream initialization or cleanup.
  stalePageGracePeriod: number;
}

/**
 * HLS streaming configuration controlling segment generation and lifecycle.
 */
export interface HLSConfig {

  // Time in milliseconds before an HLS stream is terminated due to inactivity. If no segment or playlist requests are received within this window, the stream is
  // considered abandoned and resources are released.
  idleTimeout: number;

  // Maximum number of segments to keep in memory per stream. Older segments are discarded as new ones arrive. This controls memory usage and determines how far
  // back a client can seek. With 2-second segments, 10 segments = 20 seconds of buffer.
  maxSegments: number;

  // Target duration for each HLS segment in seconds. Shorter segments reduce latency but increase overhead. 2 seconds provides good latency for live TV. The
  // segmenter cuts a segment at the first fragment boundary once the segment's elapsed time comes within half a keyframe interval of this duration, and the
  // playlist advertises it as the target duration.
  segmentDuration: number;
}

/**
 * Channels configuration: channel table preferences, the service list, the services that log in automatically, the setup flow's completion, and which
 * predefined channels are disabled.
 */
export interface ChannelsConfig {

  // Service tags anchored on the Services tab. A channel's source on one of these services keeps the place the channel's order gives it while automatic ranking
  // orders the rest, unless the channel releases it. An empty array anchors no service.
  anchoredServices: string[];

  // Service tags whose automatic login is on. Automatic login is off for every service by default, so an empty array means no service logs in automatically.
  automaticLoginServices: string[];

  // Whether automatic ranking orders each channel's sources by how reliably they play and then by picture, the user's order breaking ties, for every channel
  // that follows the Services tab rather than choosing for itself.
  automaticRanking: boolean;

  // Sort direction for the channels table.
  channelSortDirection: SortDirection;

  // Sort field for the channels table.
  channelSortField: ChannelSortField;

  // List of predefined channel keys that are disabled. Disabled channels are excluded from the playlist and cannot be streamed.
  disabledPredefined: string[];

  // Whether every step of the Overview's Get started has held once. Set to true by the Overview's facts once they find every step holding, and never cleared,
  // so the card stays gone when the tune results its steps read age out.
  getStartedCompleted: boolean;

  // Your services: the service tags the user has, in rank order. An empty list is one the user has not chosen, which shows every service; a non-empty list includes
  // only the channels with a source on it in the playlist and guide.
  serviceOrder: string[];

  // Where the upgrade to Your services stands.
  servicesUpgrade: ServicesUpgradeState;

  // Whether the user has completed the initial Service Setup flow. When false, the setup wizard auto-presents on the first visit to the channels tab.
  // Set to true on completion or explicit skip - never on browser close or navigation away.
  setupCompleted: boolean;

  // Optional column field names that are currently visible in the channels table. Empty array means only required columns are shown.
  visibleColumns: string[];
}

/**
 * Where the upgrade to Your services stands: "order" until a boot writes the upgraded list in the default order, which only a boot can do with every service's name
 * known; "prompt" once it has, until the user answers the first-visit prompt; and "done" for an install with nothing owed.
 */
export type ServicesUpgradeState = "done" | "order" | "prompt";

/**
 * Connection settings for the user's external Channels DVR server. PrismCast talks to Channels DVR over HTTP for show-info polling, device-mapping discovery,
 * and pretune scheduling.
 *
 * Host is auto-discovered at runtime from client request IPs by `showInfo.ts`. It is intentionally NOT in `CONFIG_METADATA` and is not exposed as a settings
 * UI field - users do not configure it directly. The host rule: host-only, never `host:port`. Port lives at `channelsDvr.port` exclusively.
 *
 * Port is user-configurable via `CONFIG_METADATA` because Channels DVR's port is user-configurable per their docs and a non-default port would otherwise be
 * unreachable from PrismCast.
 *
 * All DVR-targeted code reads this one config location.
 */
export interface ChannelsDvrConfig {

  // Auto-discovered Channels DVR hostname or IP. Empty string means "not yet discovered." Populated by `showInfo.setDvrHost()` when a matching M3U device is
  // found on a candidate host. Host-only - never includes a port. The process owns this value through auto-discovery, so it stays out of `CONFIG_METADATA`.
  host: string;

  // TCP port for the user's Channels DVR API. Override when the user has changed the DVR's listen port from the canonical Channels DVR port.
  port: number;
}

/**
 * HDHomeRun emulation configuration. When enabled, PrismCast runs a separate HTTP server that emulates the HDHomeRun API and (when discoveryEnabled is also
 * true) a UDP discovery responder on port 65001 that lets Plex find PrismCast on the LAN automatically. The emulated device appears in Plex's tuner setup and
 * serves PrismCast's MPEG-TS streams directly. Channels DVR also auto-discovers but its discovery assumes the standard HDHomeRun port 80, which most
 * installations cannot bind; Channels DVR users typically add PrismCast manually as a Custom Channels source. Other HDHR-aware clients work to the extent that
 * they honor the BaseURL advertised in the protocol; their compatibility is incidental rather than supported.
 */
export interface HdhrConfig {

  // Device ID for HDHomeRun identification on the network, stored in the config file for persistence across restarts. While the emulation is enabled, a missing
  // id or one that fails its checksum takes the running id when that one passes and otherwise one generated with the HDHomeRun checksum algorithm, where the boot
  // loads the file or a settings save writes it, and a disabled instance's file is never written for it. Must be exactly 8 hex characters with a valid check digit.
  deviceId: string;

  // Whether LAN discovery is enabled. When true and HDHR emulation is enabled, PrismCast binds a UDP responder on the standard HDHomeRun discovery port (65001)
  // so Plex can auto-detect PrismCast on the local network without the operator entering an IP and port manually. Channels DVR will also discover PrismCast on
  // the LAN, but its auto-discovery assumes port 80 for the HTTP control plane and so cannot fetch the lineup unless hdhr.port is set to 80 (which requires
  // elevated privileges to bind). Independent of hdhr.enabled so an operator who wants HTTP HDHR but not LAN announcement (multi-tenant boxes, environments
  // with an existing real HDHR) can disable just the discovery surface.
  discoveryEnabled: boolean;

  // Whether HDHomeRun emulation is enabled. When enabled, a second HTTP server listens on the configured port and responds to HDHomeRun API requests from Plex.
  // When disabled, no additional server is started and no resources are consumed.
  enabled: boolean;

  // Friendly name displayed in HDHR-aware clients when they discover this tuner. This helps users identify PrismCast among multiple tuners in their setup.
  friendlyName: string;

  // TCP port for the HDHomeRun emulation server. HDHomeRun devices traditionally use port 5004; this is the port a manual setup paste in Plex or Channels DVR
  // expects. When the port is already in use, a boot logs a warning and runs without the emulation, and a save that moves the emulation onto it is refused
  // while the server keeps answering on the port it holds.
  port: number;
}

/**
 * The HTTP request log levels, in the order the settings form lists them. This array is the single definition from which the httpLogLevel type and the setting's
 * valid values derive.
 */
export const HTTP_LOG_LEVELS = [ "none", "errors", "filtered", "all" ] as const;

/**
 * The limit Chrome's launch sets on every DevTools Protocol command PrismCast sends, in milliseconds. Puppeteer arms it on each send of the browser connection
 * and of every page session, so a command Chrome never answers rejects at this limit rather than holding its caller indefinitely. It sits well above the
 * slowest single command a healthy browser answers, so it cuts only a call that has stalled.
 */
export const PROTOCOL_TIMEOUT_MS = 60000;

/**
 * The longest page wait a configuration may set, in milliseconds: the navigation and video waits, and a domain's own video wait. A Puppeteer wait is one
 * pending protocol command, so a wait longer than PROTOCOL_TIMEOUT_MS would be cut by that limit instead of running its course. The margin below the limit keeps
 * the limit from ever cutting a configured wait, and the settings' range, the load's lowering and a domain's wait all read this one value.
 */
export const PAGE_WAIT_LIMIT_MS = PROTOCOL_TIMEOUT_MS - 10000;

/**
 * Logging configuration controlling file-based logging behavior.
 */
export interface LoggingConfig {

  // Persisted debug filter pattern. The boot applies it via initDebugFilter(), and any save that changes it - from the /debug page or a config import -
  // applies it live, in both cases unless a higher-priority source (PRISMCAST_DEBUG env var or --debug CLI flag) owns the filter. An empty filter clears the
  // runtime filter. Not shown in the Settings/Advanced config UI.
  debugFilter: string;

  // Controls HTTP request logging level. "none" disables HTTP request logging, "errors" logs only 4xx and 5xx responses, "filtered" logs important requests
  // while skipping high-frequency endpoints like /logs and /health, "all" logs all requests.
  httpLogLevel: typeof HTTP_LOG_LEVELS[number];

  // Maximum size of the log file in bytes. When the file exceeds this size, it is trimmed to at most half the size, keeping the most recent complete lines.
  maxSize: number;
}

/**
 * HTTP server configuration controlling network binding.
 */
export interface ServerConfig {

  // IP address or hostname to bind the HTTP server. Use "0.0.0.0" to accept connections on all network interfaces, or "127.0.0.1" to accept only local
  // connections. In containerized deployments, "0.0.0.0" is typically required for the container's port mapping to work.
  host: string;

  // TCP port number for the HTTP server. Channels DVR and other clients connect to this port to request streams and playlists. Choose a port that doesn't conflict
  // with other services and is accessible through any firewalls.
  port: number;
}

/**
 * Media streaming configuration controlling video capture quality, timeouts, and concurrency limits.
 */
export interface StreamingConfig {

  // Audio bitrate in bits per second for the captured stream. Higher values improve audio quality but increase bandwidth requirements. 256kbps provides high-quality
  // stereo audio; lower values (128kbps) work for speech-heavy content.
  audioBitsPerSecond: number;

  // Whether every capture renders at the quality preset's resolution. Off by default: a capture matches the resolution its channel delivers, up to the preset, so
  // a channel whose source tops out below the preset is captured at the size it fills rather than upscaled. Copied into each stream's settings.
  captureAtPreset: boolean;

  // Codecs allowed for browser capture. H.264 is always available as the universal baseline. HEVC provides better compression at the same bitrate when GPU hardware
  // encoding is available. The system selects the highest-priority allowed codec that the GPU supports.
  captureCodecs: string[];

  // Target frame rate for video capture. Higher frame rates produce smoother video but require more CPU and bandwidth. 60fps is ideal for sports content; 30fps
  // is sufficient for most television content. The browser may deliver fewer frames if the source content has a lower frame rate, and a capture follows the rate
  // the page actually delivers, down to half this value on macOS and Linux.
  frameRate: number;

  // Maximum number of simultaneous streaming sessions. Each stream consumes a browser tab, memory, and CPU resources. Setting this too high can exhaust system
  // resources and degrade all streams. Setting too low prevents legitimate concurrent viewing.
  maxConcurrentStreams: number;

  // Maximum number of page navigation retry attempts before giving up. Navigation failures can occur due to network issues, slow page loads, or site problems.
  // Retries use exponential backoff to avoid overwhelming struggling sites.
  maxNavigationRetries: number;

  // Timeout in milliseconds for page navigation operations. This applies to page.goto() calls and determines how long to wait for the page to load before
  // declaring failure. Increase for slow networks or sites with heavy JavaScript initialization.
  navigationTimeout: number;

  // The maximum resolution for captures. A capture matches what its channel delivers, up to this preset; a channel with no recorded size yet captures at the
  // preset, as does every channel when captureAtPreset is on. Bitrate and frame rate can be customized separately.
  qualityPreset: string;

  // The rate control the capture's video encoder runs under. "variable" lets the encoder's rate follow the picture around the configured bitrate; "constant" asks
  // the encoder to hold the configured bitrate, and a capture whose encoder refuses that falls back to variable. Chrome holds a constant rate only with a hardware
  // encoder on Linux or Windows, so a stream registered anywhere else asks for variable. Copied into each stream's settings.
  videoBitrateMode: typeof VIDEO_BITRATE_MODES[number];

  // Video bitrate in bits per second for browser capture, the rate the capture extension's video encoder runs at. HLS output serves the encoded stream as it is,
  // without re-encoding, preserving this quality. 8Mbps is suitable for 720p content; 15-20Mbps is recommended for 1080p. The actual bitrate may vary based on
  // content complexity.
  videoBitsPerSecond: number;

  // Timeout in milliseconds for waiting for a video element to become ready. After navigating to a page, we wait for a video element with sufficient readyState.
  // Increase for sites with slow-loading video players or heavy preroll content.
  videoTimeout: number;
}

/**
 * Root configuration object containing all application settings organized by functional area.
 */
export interface Config {

  // Chrome executable and launch timing.
  browser: BrowserConfig;

  // Channel table preferences, the service list, setup completion, and which predefined channels are disabled.
  channels: ChannelsConfig;

  // Connection settings for the user's external Channels DVR server.
  channelsDvr: ChannelsDvrConfig;

  // HDHomeRun emulation configuration for Plex integration.
  hdhr: HdhrConfig;

  // HLS streaming configuration.
  hls: HLSConfig;

  // Logging configuration.
  logging: LoggingConfig;

  // Filesystem paths for persistent data.
  paths: PathsConfig;

  // Playback monitoring and recovery timing.
  playback: PlaybackConfig;

  // Retry logic and circuit breaker settings.
  recovery: RecoveryConfig;

  // HTTP server binding configuration.
  server: ServerConfig;

  // Media capture quality and timeout settings.
  streaming: StreamingConfig;
}

/**
 * How a saved configuration value reaches the running process. Every leaf of the configuration carries exactly one class: a setting declares its own through
 * SettingMetadata.reactivity, which states the rule each class carries, and a field the process writes declares its own in its PROCESS_FIELDS entry.
 */
export type ReactivityClass = "live" | "next-stream" | "restart";

/**
 * The classes a field the process writes can carry, the classes PROCESS_FIELDS states. Those fields are state a subsystem or a separate endpoint writes, and none
 * is a per-stream tunable, so next-stream is not among them.
 */
export type ProcessFieldReactivity = Exclude<ReactivityClass, "next-stream">;
