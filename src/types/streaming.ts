/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streaming.ts: Stream session and playback state type definitions for PrismCast.
 */
import type { Nullable } from "./shared.ts";

/**
 * All recognized capture codec identifiers. H.264 is the universal baseline; additional codecs require GPU hardware encoding. This array is the single definition
 * every codec-aware reader derives from: a reader that walks the recognized codecs reads the array itself, and every per-codec table is keyed by the CaptureCodec
 * type or a narrowing of it, so a codec added here fails the type check until each table gives it an entry.
 */
export const RECOGNIZED_CODECS = [ "h264", "hevc" ] as const;

/**
 * Video codec identifier for browser capture, derived from RECOGNIZED_CODECS.
 */
export type CaptureCodec = typeof RECOGNIZED_CODECS[number];

/**
 * The codec every capture can use without GPU encoding, the one the software encoder every Chrome carries encodes. Its literal type is kept and checked against
 * CaptureCodec, so a type can exclude it by name. It lives beside the recognized list so the configuration and streaming layers read it without an import cycle.
 */
export const CAPTURE_BASELINE_CODEC = "h264" satisfies CaptureCodec;

/**
 * Chrome's rejection text when it cannot open a capture source for the tab. Every layer that recognizes Chrome's refusal reads this one string, and none may spell
 * it independently: the capture module reads it to log Chrome's refusal with its diagnostics, the stream setup reads it to decide whether the establishment
 * re-enters itself once on the probe's verdict, and the recovery module carries it in the signature list that classifies a failure as capture infrastructure. It
 * lives here, in a module with no runtime dependencies at all, so the classifier can read the protocol's own wording without taking on the browser stack that
 * speaks the protocol.
 */
export const CAPTURE_SOURCE_UNAVAILABLE_MESSAGE = "Could not start video source";

/**
 * A width and height in pixels: the size a source delivers, a quality preset's dimensions, or the surface a capture renders at.
 */
export interface PixelSize {

  readonly height: number;
  readonly width: number;
}

/**
 * Answers whether one pixel size is the same as another, equal in its width and in its height.
 */
export function sameSize(a: PixelSize, b: PixelSize): boolean {

  return (a.width === b.width) && (a.height === b.height);
}

/**
 * Answers the number of pixels a size covers, the one measure every comparison of sizes by area reads, so a size larger by area in one judgment is larger in all.
 */
export function pixelArea(size: PixelSize): number {

  return size.width * size.height;
}

/**
 * Answers whether one pixel size is larger than another by pixel area. Every judgment that asks whether a picture grew asks it here, so they share one meaning
 * of larger: a size of equal area in another shape is not larger, and neither is a wider one of smaller area.
 */
export function largerSize(a: PixelSize, b: PixelSize): boolean {

  return pixelArea(a) > pixelArea(b);
}

/* These types represent the state of HTML5 video elements as reported by the browser. The playback health monitor periodically evaluates video state to detect
 * problems and trigger recovery. Understanding these values is essential for diagnosing playback issues.
 */

/**
 * Snapshot of a video element's playback state. Collected by the playback health monitor to detect stalls, errors, and other problems.
 */
export interface VideoState {

  // Current playback position in seconds. Compared between monitor checks to detect stalls. If this value doesn't change between checks (accounting for the
  // stallThreshold), the video is considered stalled.
  currentTime: number;

  // Whether the video has reached its end. For live streams, this typically indicates an error condition since live streams don't have a natural end.
  ended: boolean;

  // Whether the video element has an error (video.error !== null). This indicates a media error like a decode failure or network error that prevents playback.
  error: boolean;

  // Whether the video is muted. Some sites auto-mute videos; the health monitor enforces unmuted state on each check.
  muted: boolean;

  // The video's networkState property indicating network activity: 0 (EMPTY), 1 (IDLE), 2 (LOADING), 3 (NO_SOURCE). Value 2 (LOADING) combined with low
  // readyState indicates active buffering.
  networkState: number;

  // Whether the video is paused. Paused videos don't progress and may indicate that autoplay was blocked or the user paused playback.
  paused: boolean;

  // The video's readyState property indicating how much data is buffered: 0 (HAVE_NOTHING), 1 (HAVE_METADATA), 2 (HAVE_CURRENT_DATA), 3 (HAVE_FUTURE_DATA), 4
  // (HAVE_ENOUGH_DATA). We consider readyState >= 3 as "ready" because live streams may never reach 4 due to continuous data arrival.
  readyState: number;

  // Alias for currentTime. Some code uses "time" for brevity.
  time: number;

  // Intrinsic height of the video source in pixels. Zero when no video is loaded.
  videoHeight: number;

  // Intrinsic width of the video source in pixels. Zero when no video is loaded.
  videoWidth: number;

  // Current volume level from 0.0 (silent) to 1.0 (full volume). The health monitor enforces volume = 1.0 on each check to counter sites that lower volume.
  volume: number;
}

/**
 * Strategy for selecting a video element when multiple are present. "selectFirstVideo" takes the first video in DOM order; "selectReadyVideo" chooses a video
 * with readyState >= 3 that has not ended, which typically identifies the actively playing main content rather than preloaded ads, and keeps to it until it
 * ends, leaves the page, or reads below ready with no source while another video reads ready, answering none while it reads below ready.
 */
export type VideoSelectorType = "selectFirstVideo" | "selectReadyVideo";

/* Before navigating to user-provided URLs, we validate them to prevent security issues (like file:// access) and provide clear error messages for malformed URLs.
 * Validation runs before any browser interaction to fail fast with helpful feedback.
 */

/**
 * Result of URL validation indicating whether the URL is safe to navigate to.
 */
export interface UrlValidationResult {

  // Human-readable explanation of why validation failed, present only when valid is false.
  reason?: string;

  // Whether the URL passed validation and is safe to navigate to.
  valid: boolean;
}

/**
 * Streaming mode for an active stream. "capture" records the tab through PrismCast's capture extension. "native" intercepts the service's HLS stream and consumes it
 * directly in Node, bypassing screen capture entirely.
 */
export type StreamingMode = "capture" | "native";

/**
 * Media container format of an upstream HLS source. "fmp4" sources (CMAF) carry their codec configuration in a separate initialization segment referenced by
 * #EXT-X-MAP, so the relay must fetch, store, and re-reference that init for the fragments to be playable. "ts" sources are self-describing - every MPEG-TS
 * segment carries its own PAT/PMT - so they need no init at all. Consumers select the fMP4 behavior on an exact "fmp4" match; every other value takes the
 * self-describing path.
 */
export type MediaContainer = "fmp4" | "ts";

/* The /health endpoint returns detailed status information for monitoring and debugging. This includes browser connection state, memory usage, stream counts, and
 * configuration summary. External monitoring systems can poll this endpoint to detect problems.
 */

/**
 * Health check response structure returned by the /health endpoint.
 */
export interface HealthStatus {

  // Browser connection information.
  browser: {

    // Whether the browser is marked unable to start captures. Its running captures continue and new stream requests are refused with a 503 back-off until a
    // periodic re-check starts a capture again or, once nothing depends on it, the relaunch runs.
    captureImpaired: boolean;

    // Whether the Puppeteer browser instance is currently connected. False indicates the browser crashed or was closed.
    connected: boolean;

    // Number of open browser pages/tabs. Includes both stream pages and any stale pages pending cleanup.
    pageCount: number;
  };

  // Chrome browser version string (e.g., "Chrome/144.0.7559.110"), or null if the browser is not connected.
  chrome: Nullable<string>;

  // Aggregate client information across all active streams.
  clients: {

    // Per-type breakdown sorted alphabetically by type name.
    byType: { count: number; type: string }[];

    // Total number of clients across all streams.
    total: number;
  };

  // Whether FFmpeg is available on the system, which the startup picture and every MPEG-TS stream need.
  ffmpegAvailable: boolean;

  // Node.js memory usage statistics in bytes.
  memory: {

    // Total heap memory allocated by V8.
    heapTotal: number;

    // Heap memory currently in use by V8.
    heapUsed: number;

    // Resident set size - total memory allocated for the process.
    rss: number;

    // Total memory used by HLS segment buffers across all active streams.
    segmentBuffers: number;
  };

  // Human-readable status message, present when status is not "healthy".
  message?: string;

  // Overall health status: "healthy" when everything works, "degraded" when the browser is marked unable to start captures, re-checked periodically and waiting
  // to relaunch, or when streams approach capacity, "unhealthy" when the browser is disconnected.
  status: "degraded" | "healthy" | "unhealthy";

  // Active stream information.
  streams: {

    // Number of currently active streams.
    active: number;

    // Maximum concurrent streams allowed.
    limit: number;
  };

  // ISO 8601 timestamp when the health check was performed.
  timestamp: string;

  // Server uptime in seconds, counted on the monotonic clock from start-up (getProcessUptime in utils/timing.ts).
  uptime: number;

  // PrismCast server version from package.json.
  version: string;
}

/* The /streams endpoint returns information about all active streams, allowing operators to monitor what's currently streaming and terminate specific streams if
 * needed.
 */

/**
 * Information about a single active stream as returned by the /streams endpoint.
 */
export interface StreamListItem {

  // Channel name if streaming a named channel, or null for arbitrary URLs.
  channel: Nullable<string>;

  // Stream duration in seconds since it started.
  duration: number;

  // Unique numeric identifier for the stream, usable with DELETE /streams/:id.
  id: number;

  // ISO 8601 timestamp when the stream started.
  startTime: string;

  // URL being streamed.
  url: string;
}

/**
 * Response structure for the /streams endpoint.
 */
export interface StreamListResponse {

  // Number of currently active streams.
  count: number;

  // Maximum concurrent streams allowed.
  limit: number;

  // Array of active stream information.
  streams: StreamListItem[];
}
