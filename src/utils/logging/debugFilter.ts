/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debugFilter.ts: Category-based debug log filtering for PrismCast.
 */

import { parseDebugPattern, patternEnablesCategory } from "./debugFilter.shared.ts";
import type { ParsedDebugPattern } from "./debugFilter.shared.ts";

/* The debug filter provides category-based control over debug log output, inspired by the `debug` npm package. Categories use colon-separated namespaces
 * (e.g., "tuning:hulu", "recovery:tab") and the PRISMCAST_DEBUG environment variable accepts comma-separated patterns with wildcard and exclusion support.
 *
 * Pattern syntax:
 *   - "*" enables all categories.
 *   - "category" enables an exact category or any sub-category (prefix match).
 *   - "-category" excludes a category or its sub-categories, even when wildcard is active.
 *
 * Examples:
 *   PRISMCAST_DEBUG=tuning:hulu          Only Hulu tuning messages.
 *   PRISMCAST_DEBUG=recovery             All recovery sub-categories (recovery:tab, recovery:nav, etc.).
 *   PRISMCAST_DEBUG=*,-streaming:ffmpeg,-streaming:segmenter  Everything except FFmpeg and segmenter messages.
 *
 * The grammar and the match live in debugFilter.shared.ts, which the /debug page reads too, so the boxes a typed pattern checks there are the categories this
 * filter enables. This module holds the filter the process applies and the canonical form a pattern is stored in.
 */

// Whether any filter pattern is configured at all, an exclude-only pattern that enables no category included. Fast-path check avoids category string work when
// no pattern is configured.
let anyEnabled = false;

// The parsed pattern the filter applies. Replaced wholesale by initDebugFilter from a freshly parsed pattern, so it is a let rather than a const.
let activeFilter: ParsedDebugPattern = parseDebugPattern("");

/**
 * Re-emits a parsed pattern as its canonical string form: wildcard first, then excludes (prefixed with "-"), then includes, comma-joined. Pure inverse of
 * parseDebugPattern, shared by getCurrentPattern (formatting module state) and canonicalizeDebugPattern (formatting a freshly parsed pattern).
 * @param parsed - The parsed pattern to format.
 * @returns The canonical comma-separated pattern string ("" when nothing is configured).
 */
function formatPattern(parsed: ParsedDebugPattern): string {

  const parts: string[] = [];

  if(parsed.wildcard) {

    parts.push("*");
  }

  for(const entry of parsed.excludes) {

    parts.push("-" + entry);
  }

  for(const entry of parsed.includes) {

    parts.push(entry);
  }

  return parts.join(",");
}

/**
 * Parses a comma-separated pattern string and configures the runtime debug filter. Calling this function replaces any previous filter configuration.
 * @param pattern - Comma-separated list of category patterns (e.g., "tuning:hulu,recovery,-streaming:ffmpeg").
 */
export function initDebugFilter(pattern: string): void {

  activeFilter = parseDebugPattern(pattern);
  anyEnabled = activeFilter.wildcard || (activeFilter.includes.size > 0) || (activeFilter.excludes.size > 0);
}

/**
 * Re-emits a pattern string in the canonical form getCurrentPattern produces - whitespace trimmed, duplicates collapsed, wildcard then excludes then includes -
 * WITHOUT touching the active runtime filter. Used to normalize a persisted pattern for storage and diffing independently of applying it live.
 * @param pattern - The raw pattern string to canonicalize.
 * @returns The canonical pattern string.
 */
export function canonicalizeDebugPattern(pattern: string): string {

  return formatPattern(parseDebugPattern(pattern));
}

/**
 * Checks whether a specific debug category is enabled under the current filter configuration.
 * @param category - The category to check (e.g., "tuning:hulu", "recovery:tab").
 * @returns True if debug output should be produced for this category.
 */
export function isCategoryEnabled(category: string): boolean {

  if(!anyEnabled) {

    return false;
  }

  return patternEnablesCategory(activeFilter, category);
}

/**
 * Fast-path check for whether any filter pattern is configured. When this returns false, callers can skip category string construction entirely. An
 * exclude-only pattern counts as configured even though it enables no category, so a true answer does not mean any category passes isCategoryEnabled().
 * @returns True if any filter pattern is configured, including an exclude-only pattern.
 */
export function isAnyDebugEnabled(): boolean {

  return anyEnabled;
}

/**
 * Reconstructs the current filter pattern string from internal state. Returns an empty string when no debug output is configured.
 * @returns The current pattern string (e.g., "*,-streaming:ffmpeg" or "tuning:hulu,recovery").
 */
export function getCurrentPattern(): string {

  if(!anyEnabled) {

    return "";
  }

  return formatPattern(activeFilter);
}

// Debug Category Registry.

/**
 * Metadata for a known debug category. Used by the /debug UI to display available categories with descriptions.
 */
export interface DebugCategory {

  readonly category: string;
  readonly description: string;
}

/**
 * Static registry of all known debug categories with descriptions. Sorted alphabetically by category. The /debug endpoint uses this to render hierarchical checkboxes.
 * Parent groups (e.g., "streaming", "timing", "tuning") are derived by the UI from the colon-separated namespaces - only leaf categories are declared here.
 */
export const DEBUG_CATEGORIES: readonly DebugCategory[] = [

  { category: "browser:automaticLogin", description: "Automatic login: arms, skips, attempt pages, fills, submits, stops and the login check it asks for." },
  { category: "browser:consent", description: "Automatic consent/overlay handling: cookie-banner rejects, embed-gate accepts, site modal dismissals, profile pickers." },
  { category: "browser:lifecycle", description: "Browser lifecycle: launch, close, stale page cleanup, restart, per-capture-page surface emulation and re-affirmation." },
  { category: "browser:pageWait", description: "Page waits: a stall or a ceiling that ended a wait, with what was awaited and the page's last activity." },
  { category: "browser:session", description: "Provider session renewal schedule: arms, renewal page opens, renewals, skips, transient failures, re-arms." },
  { category: "browser:signInState", description: "Sign-in state readings of a site's page: each reading's answer, the address it read, its reads and its time." },
  { category: "browser:tabObserver", description: "Tab network observer: root CDP session creation, per-target attach and detach, disposal." },
  { category: "browser:tvEverywhereLogin", description: "Linking a channel website, or a service with an Automatic TV Everywhere login switch of its own, " +
    "through a TV provider: arms, skips, pages, clicks, the typed name, stops and the provider checks it asks for." },
  { category: "browser:video", description: "Video context, styling, volume locking, playback." },
  { category: "cdp", description: "Enables the Chrome DevTools Protocol proxy at /cdp. Feature gate, not a log filter - observable via its HTTP/WS surface." },
  { category: "config:general", description: "Service groups, version checking." },
  { category: "config:reactivity", description: "Config-change reactivity dispatch: a handler's rejection ignored for a path the handler was not given." },
  { category: "hdhr", description: "HDHomeRun UDP responder: per-packet dispatch traces (Discover, Get, Set, malformed drops), reply send failures." },
  { category: "native:codec", description: "Codec inference from the first MPEG-TS segment: the prefix fetch, the inferred codec, misses." },
  { category: "native:coordinator", description: "Native streaming decisions: interception result, probe result, capture teardown, proxy start." },
  { category: "native:decrypt", description: "AES-128 decryption: key fetch, IV source (explicit vs. sequence), segment sizes." },
  { category: "native:intercept", description: "CDP manifest interception: listener installed, .m3u8 URLs observed, master identified, timeout." },
  { category: "native:manifest", description: "Raw variant manifest body from service - verbose, use for diagnosing DAI/ad stitching issues." },
  { category: "native:monitor", description: "Native health: segment staleness, error counts, L2/L3 recovery actions, capture fallback." },
  { category: "native:probe", description: "DRM probe: variant count, bandwidths, encryption classification, key accessibility, cache hit/miss." },
  { category: "native:proxy", description: "Manifest polling, segment fetch/store, playlist generation, segment rotation, key rotation." },
  { category: "native:token", description: "Token refresh: expiry parsed, timer scheduled, refresh triggered, manifest acquired." },
  { category: "persistence:write", description: "File store writes: per-mutation save to disk after successful atomic temp+rename and integrity check, and the " +
    "capture values a configuration write corrects." },
  { category: "precache", description: "Channel lineup precaching: deferred runs, waits while streaming, stopped walks, skips of services not in use, background " +
    "guide page timeouts." },
  { category: "recovery:context", description: "Video context: frame detachment, re-search." },
  { category: "recovery:general", description: "General recovery: playback buffering, monitor abort." },
  { category: "recovery:nav", description: "Page navigation recovery: new tab detection, URL validation." },
  { category: "recovery:resolution", description: "Video resolution monitoring: ABR degradation detection, grace periods, recovery escalation." },
  { category: "recovery:tab", description: "Tab replacement: old tab cleanup, new tab creation, retries, and the stream page's memory, DOM node, listener " +
    "and task time readings every five minutes." },
  { category: "retry", description: "Retry attempts, page-closed aborts." },
  { category: "streaming:capture", description: "Capture pipeline: audio input gaps and the silence inserted for them, video input pauses, samples dropped " +
    "for a repeated timestamp, the capture audio FFmpeg encodes where Chrome has no AAC encoder, the rate Chrome encodes audio at where it differs from the " +
    "one asked, the frame rate the video encoder settles on, the machine's load beside an audio gap or audio-video drift warning, and how long " +
    "each track has gone without a frame at a segment stall." },
  { category: "streaming:ffmpeg", description: "FFmpeg stderr output, pipe errors." },
  { category: "streaming:hls", description: "HLS segment storage, page close errors." },
  { category: "streaming:logos", description: "Channel logo cache: DVR device extraction, TMS station lookups, cache population." },
  { category: "streaming:mpegts", description: "MPEG-TS client connections, FFmpeg remuxer spawn and errors." },
  { category: "streaming:preroll", description: "Preroll lifecycle: fMP4 generation, preroll playlist delivery, transition to live content." },
  { category: "streaming:pretune", description: "Predictive channel pretuning: DVR job polling, timer scheduling, tune triggers." },
  { category: "streaming:segmenter", description: "fMP4 segmenting: init segments, codec parameters, track offsets, keyframe detection and its statistics, " +
    "the session summary at a stream's end, the segmenter's stop." },
  { category: "streaming:setup", description: "Stream setup: redirect resolution, profile override, capture init." },
  { category: "streaming:showinfo", description: "Channels DVR show name lookups, device mapping." },
  { category: "timing:browser", description: "Browser launch: process spawn, extension init, capability detection." },
  { category: "timing:native", description: "Native streaming: interception latency, probe latency, first segment, refresh duration." },
  { category: "timing:recovery", description: "Recovery totals: navigation recovery, tab replacement." },
  { category: "timing:startup", description: "Stream startup: init segment, first playlist, capture ready." },
  { category: "timing:tab", description: "Tab replacement: old tab cleanup, new page creation." },
  { category: "timing:tune", description: "Tune waterfall: navigation, channel selection, video ready." },
  { category: "tuning:cache", description: "Cached direct watch URLs: retention decisions when a tune fails." },
  { category: "tuning:cox", description: "Cox Contour TV: channelmap API interception, SPA channel switching, Watch Now modal dismissal." },
  { category: "tuning:directv", description: "DirecTV Stream: interceptor tuning, cache, logo click fallback." },
  { category: "tuning:discovery", description: "Discovery Networks: hub entry, schedule rails, navigation." },
  { category: "tuning:fios", description: "Fios TV guide: lineup read, row scroll, program card, player mount." },
  { category: "tuning:fox", description: "Fox.com guide grid: console bridge, page errors, request failures, channel-switch diagnostics." },
  { category: "tuning:hbo", description: "HBO Max: hub entry, channel rail, navigation." },
  { category: "tuning:hulu", description: "Hulu Live guide grid: binary search, cache, click retries." },
  { category: "tuning:selector", description: "Channel selector resolution: a category resolved to an identifier, persisted to the channel store, unresolved reasons." },
  { category: "tuning:sling", description: "Sling TV guide grid: binary search, cache, click retries." },
  { category: "tuning:spectrum", description: "Spectrum TV guide grid: channel discovery, cache, direct URL navigation." },
  { category: "tuning:tileClick", description: "Tile click strategy: scroll phase, matchSelector poll, play button retries, modal dismiss." },
  { category: "tuning:xfinity", description: "Xfinity Stream: channelmap API interception, SPA channel switching, Watch Now modal dismissal." },
  { category: "tuning:yttv", description: "YouTube TV EPG grid navigation." }
];
