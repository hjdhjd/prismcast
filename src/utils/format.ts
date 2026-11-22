/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * format.ts: Formatting utilities for PrismCast.
 */
import type { Config, Nullable } from "../types/index.ts";
import { isIP } from "node:net";
import { systemClock } from "homebridge-plugin-utils";

/**
 * Formats the current date and time as a log timestamp string: `yyyy/mm/dd hh:mm:ss.mmm AM/PM`. Uses 12-hour time with decimalized seconds and AM/PM.
 * Single source of truth for all log timestamp formatting - used by the console wrapper in app.ts, the file logger, the Morgan HTTP request logger, and the SSE log
 * emitter.
 * @param now - The instant to format, as epoch milliseconds; defaults to the system clock's reading.
 * @returns Formatted timestamp string.
 */
export function formatTimestamp(now: number = systemClock.now()): string {

  const stamp = new Date(now);
  const yyyy = String(stamp.getFullYear());
  const mm = String(stamp.getMonth() + 1).padStart(2, "0");
  const dd = String(stamp.getDate()).padStart(2, "0");
  let hours = stamp.getHours();
  const ampm = (hours >= 12) ? "PM" : "AM";

  hours = hours % 12;
  hours ||= 12;

  const hh = String(hours).padStart(2, "0");
  const min = String(stamp.getMinutes()).padStart(2, "0");
  const ss = String(stamp.getSeconds()).padStart(2, "0");
  const ms = String(stamp.getMilliseconds()).padStart(3, "0");

  return yyyy + "/" + mm + "/" + dd + " " + hh + ":" + min + ":" + ss + "." + ms + " " + ampm;
}

/**
 * Formats a duration as a human-readable string. The format varies based on duration length:
 * - Less than 60 seconds: "17s"
 * - Less than 1 hour: "6m 39s"
 * - 1 hour or more: "1h 23m"
 *
 * Zero-value trailing components are omitted (e.g., exactly 2 minutes returns "2m", not "2m 0s").
 * @param value - Duration value.
 * @param unit - The unit of the value: "ms" (default) or "s".
 * @returns Formatted duration string.
 */
export function formatDuration(value: number, unit: "ms" | "s" = "ms"): string {

  const totalSeconds = unit === "ms" ? Math.round(value / 1000) : value;
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  if(hours > 0) {

    return minutes > 0 ? String(hours) + "h " + String(minutes) + "m" : String(hours) + "h";
  }

  if(minutes > 0) {

    return seconds > 0 ? String(minutes) + "m " + String(seconds) + "s" : String(minutes) + "m";
  }

  return String(seconds) + "s";
}

/**
 * Options for formatProseDuration.
 */
export interface ProseDurationOptions {

  // Whether the duration stands before the noun it measures, as in "a 10 second limit", where the unit reads singular whatever the value. Defaults to false,
  // the form a duration takes standing on its own, as in "within 10 seconds".
  readonly beforeNoun?: boolean;
}

/**
 * Formats a duration the way a sentence states it: the form a warning, info line or error message takes to state a limit or a wait in prose. A value whose
 * rounded milliseconds are under a second reads in milliseconds attached to the number, "450ms", in both forms. Any other reads in seconds to one decimal, the
 * decimal dropped on a whole number, so "10 seconds" and "1.5 seconds", with "1 second" singular. Before a noun the unit reads singular, "10 second limit" and
 * "1.5 second limit", as English writes a measure that modifies a noun. The branch reads the rounded value, so a value just short of a second that rounds to one
 * reads in seconds rather than as "1000ms".
 * @param ms - The duration in milliseconds.
 * @param options - Whether the duration stands before a noun. See ProseDurationOptions.
 * @returns The duration as prose.
 */
export function formatProseDuration(ms: number, options: ProseDurationOptions = {}): string {

  const { beforeNoun = false } = options;
  const rounded = Math.round(ms);

  if(rounded < 1000) {

    return String(rounded) + "ms";
  }

  // Seconds to one decimal: the rounded milliseconds are taken to tenths of a second, and a whole number prints with no decimal at all.
  const seconds = Math.round(rounded / 100) / 10;

  return String(seconds) + ((beforeNoun || (seconds === 1)) ? " second" : " seconds");
}

/**
 * Formats a Unix millisecond timestamp as a human-readable relative time string (e.g., "2 minutes ago", "3 hours ago", "5 days ago"). Used for health indicator
 * tooltips where absolute timestamps would be harder to interpret at a glance.
 * @param timestamp - Unix millisecond timestamp.
 * @param now - The instant the distance is measured from, as epoch milliseconds; defaults to the system clock's reading.
 * @returns Relative time string.
 */
export function formatTimeAgo(timestamp: number, now: number = systemClock.now()): string {

  const seconds = Math.floor((now - timestamp) / 1000);

  if(seconds < 60) {

    return "just now";
  }

  const minutes = Math.floor(seconds / 60);

  if(minutes < 60) {

    return String(minutes) + (minutes === 1 ? " minute ago" : " minutes ago");
  }

  const hours = Math.floor(minutes / 60);

  if(hours < 24) {

    return String(hours) + (hours === 1 ? " hour ago" : " hours ago");
  }

  const days = Math.floor(hours / 24);

  return String(days) + (days === 1 ? " day ago" : " days ago");
}

/**
 * Display labels for the standard resolutions, keyed by the exact "WIDTHxHEIGHT" size each names. This is the single source of truth for the label a resolution
 * is shown under: the native HLS quality suffix and the capture size in the log, the stream detail's codec line in the web UI, and anything else that renders a
 * resolution to a person all read it from here. A label names an exact width and height, so a size that deviates from a standard one in its width or its height
 * reads as its dimensions: a 1440x1080 capture is not a 1080p one. A size with no entry has no standard label, and its caller falls back to the raw resolution string.
 */
export const RESOLUTION_LABELS: Record<string, string> = { "1280x720": "720p", "1920x1080": "1080p", "3840x2160": "4K", "640x360": "360p", "854x480": "480p" };

/**
 * Formats a pixel size as the "WIDTHxHEIGHT" string the codebase carries resolutions in. This is the one producer of that form, and it matches the shape the
 * native probe reads verbatim out of a manifest's RESOLUTION attribute, so a resolution that came off the wire and one this function built are the same string
 * to every consumer downstream - the label lookup below included.
 * @param width - The width in pixels.
 * @param height - The height in pixels.
 * @returns The size as "WIDTHxHEIGHT".
 */
export function formatResolution(width: number, height: number): string {

  return String(width) + "x" + String(height);
}

/**
 * Formats a "WIDTHxHEIGHT" resolution string as its standard display label when it is exactly a standard size, falling back to the resolution string itself
 * otherwise. The fallback is what keeps a non-standard rendition visible rather than dropped: a 1234x999 variant renders as "1234x999" instead of disappearing,
 * and a 1440x1080 one renders as "1440x1080" rather than under the 1080p label it does not match.
 * @param resolution - The resolution as "WIDTHxHEIGHT".
 * @returns The display label, or the resolution string when it is no standard size.
 */
export function formatResolutionLabel(resolution: string): string {

  return RESOLUTION_LABELS[resolution] ?? resolution;
}

/**
 * Bits in a megabit, the unit formatMegabits gives a rate in. The status script declares it under this name ahead of the shipped copy of formatMegabits, whose
 * body reads it.
 */
export const BITS_PER_MEGABIT = 1000000;

/**
 * Formats a rate in megabits a second for the places that show a stream's rate as text: the "Streaming..." log line's native quality suffix and the native
 * quality suffix of the stream detail on the status page, and through formatCaptureRate a capture's rate in the log line's capture bracket and in the stream
 * detail's codec, so the log and the page read a rate alike. The rate is rounded to a tenth of a megabit, with the decimal only when the rounded rate is not whole
 * and a space before the unit, such as "12 Mbps" or "12.5 Mbps". The status script ships this function to the browser by its source and declares BITS_PER_MEGABIT
 * under that name, so its body references only its parameter and that constant, because any other binding does not exist where the shipped copy runs.
 * @param bitsPerSecond - The rate in bits a second.
 * @returns The rate and its unit.
 */
export function formatMegabits(bitsPerSecond: number): string {

  const megabits = Math.round((bitsPerSecond / BITS_PER_MEGABIT) * 10) / 10;

  return (Number.isInteger(megabits) ? String(megabits) : megabits.toFixed(1)) + " Mbps";
}

/**
 * The abbreviation a capture's rate names each video bitrate mode by, CBR for constant and VBR for variable, the type requiring one for every mode. The status
 * script declares it under this name ahead of the shipped copy of formatCaptureRate, whose body reads it.
 */
export const BITRATE_MODE_LABELS: Record<Config["streaming"]["videoBitrateMode"], string> = { constant: "CBR", variable: "VBR" };

/**
 * Formats a capture's video bitrate and the bitrate mode its encoder resolved for the places that show them as text: the "Streaming..." log line's capture
 * bracket and the capture codec of the stream detail on the status page, so the log and the page read a capture's rate alike. The rate reads as formatMegabits
 * gives it, followed by a space and the mode's abbreviation, such as "12 Mbps CBR" or "12.5 Mbps VBR". The status script ships this function to the browser by
 * its source beside the shipped formatMegabits and declares BITRATE_MODE_LABELS under that name, so its body references only its parameters, that function and
 * that constant, because any other binding does not exist where the shipped copy runs.
 * @param bitsPerSecond - The capture's video bitrate in bits a second.
 * @param bitrateMode - The bitrate mode the capture's encoder resolved.
 * @returns The rate, its unit and the mode's abbreviation.
 */
export function formatCaptureRate(bitsPerSecond: number, bitrateMode: Config["streaming"]["videoBitrateMode"]): string {

  return formatMegabits(bitsPerSecond) + " " + BITRATE_MODE_LABELS[bitrateMode];
}

/**
 * Extracts a concise domain from a URL by keeping only the last two portions of the hostname (e.g., "watch.foodnetwork.com" becomes "foodnetwork.com",
 * "www.hulu.com" becomes "hulu.com"). An IP-literal host is returned whole, because an address has no registrable domain to shorten. Used as a standard domain key
 * for DOMAIN_CONFIG lookups and as a display fallback when no service name is configured. The rule once the hostname is parsed is domainOfHostname's.
 * @param url - The URL to extract the domain from.
 * @returns The concise domain, or the original URL if parsing fails.
 */
export function extractDomain(url: string): string {

  try {

    return domainOfHostname(new URL(url).hostname);
  } catch {

    return url;
  }
}

/**
 * Reduces a parsed hostname to its concise domain, the rule extractDomain applies once it has parsed a URL: an IP-literal host whole, and any other host its last
 * two portions, a hostname of two portions or fewer as it stands. A caller that has already parsed an address for its hostname reads the domain here, so the
 * address is parsed once.
 * @param hostname - The hostname, as URL.hostname reads it (e.g., "watch.foodnetwork.com", "10.0.1.50", "[2001:db8::1]").
 * @returns The concise domain.
 */
export function domainOfHostname(hostname: string): string {

  /* An IP literal has no registrable domain to shorten, so it is returned whole: "10.0.1.50" names one host, and its last two parts ("1.50") name nothing. Only
   * the dotted-quad form needs the check - an IPv6 literal arrives from URL.hostname bracketed and with no dots at all, so the part count below already returns
   * it unchanged - but isIP covers both and states the rule the code is actually applying.
   */
  if(isIP(hostname) !== 0) {

    return hostname;
  }

  const parts = hostname.split(".");

  // Keep only the last two parts (e.g., "foodnetwork.com"). For single-part hostnames (e.g., "localhost"), return as-is.
  if(parts.length > 2) {

    return parts.slice(-2).join(".");
  }

  return hostname;
}

/**
 * Extracts the pathname portion of a URL - everything from the leading slash up to but excluding the query string and fragment - or null when the URL cannot be
 * parsed. Placed beside extractDomain as the shared home for URL-part extraction, but with the opposite parse-failure contract: extractDomain returns the original
 * string as a display fallback, while extractPathname returns null so a caller can tell could-not-parse apart from a genuinely parsed pathname. Membership
 * comparisons need that distinction - treating an unparseable URL as a non-matching pathname would be actively wrong, so null lets the caller stay
 * member-conservative instead.
 * @param url - The URL to extract the pathname from.
 * @returns The pathname, or null when parsing fails.
 */
export function extractPathname(url: string): Nullable<string> {

  try {

    return new URL(url).pathname;
  } catch {

    return null;
  }
}

/**
 * Reduces a URL to its host and path: the form a blocked-page classification's evidence names a page in, and the form a provider declares a page asking a person
 * for something besides a login in, so the evidence and the match of a landed URL against those pages read one reduction. Sign-in redirects carry per-session
 * tokens (login challenges, device identifiers, API keys) in the query string, noise with no diagnostic value that does not belong in a log users share when
 * asking for help. Falls back to the raw string when the URL does not parse, since evidence must always name where a read landed.
 * @param url - The URL to reduce.
 * @returns The URL's host and path, or the URL as given when it does not parse.
 */
export function displayUrlOf(url: string): string {

  const parsed = URL.parse(url);

  return (parsed === null) ? url : (parsed.host + parsed.pathname);
}

/**
 * Resolves a potentially relative URL against a base URL. Handles both absolute and relative URLs.
 *
 * @param url - The URL to resolve (may be relative or absolute).
 * @param baseUrl - The base URL for resolving relative references.
 * @returns The resolved absolute URL.
 */
export function resolveUrl(url: string, baseUrl: string): string {

  // If the URL is already absolute, return it directly.
  if(url.startsWith("http://") || url.startsWith("https://")) {

    return url;
  }

  // Use the URL constructor to resolve relative URLs against the base.
  return new URL(url, baseUrl).href;
}

/**
 * Capitalizes the first letter of a string.
 * @param str - The string to capitalize.
 * @returns The string with the first letter capitalized.
 */
export function capitalize(str: string): string {

  return str.charAt(0).toUpperCase() + str.slice(1);
}

/**
 * Serializes a value to JSON with all object keys sorted alphabetically at every depth. This ensures consistent, diff-friendly output for all persisted JSON
 * files and exported JSON responses. Array element order is preserved.
 * @param data - The value to serialize.
 * @param indent - Number of spaces for indentation (default: 2). Pass 0 for compact output.
 * @returns The JSON string.
 */
export function stringifySorted(data: unknown, indent = 2): string {

  return JSON.stringify(data, (_key: string, value: unknown) => {

    if(value && (typeof value === "object") && !Array.isArray(value)) {

      return Object.fromEntries(Object.entries(value as Record<string, unknown>).toSorted(([a], [b]) => a.localeCompare(b)));
    }

    return value;
  }, indent);
}
