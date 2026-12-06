/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rates.shared.ts: The words a stream's rate, its resolution, a native variant's quality and a memory figure read in, which the server's log and the page's
 * stream detail read.
 */

import type { Nullable } from "../../types/common.shared.ts";
import type { VIDEO_BITRATE_MODES } from "../../types/config.shared.ts";

/**
 * Display labels for the standard resolutions, keyed by the exact "WIDTHxHEIGHT" size each names. This is the single source of truth for the label a resolution
 * is shown under: the native HLS quality suffix and the capture size in the log, the stream detail's codec line in the web UI, and anything else that renders a
 * resolution to a person all read it from here. A label names an exact width and height, so a size that deviates from a standard one in its width or its height
 * reads as its dimensions: a 1440x1080 capture is not a 1080p one. A size with no entry has no standard label, and its caller falls back to the raw resolution string.
 */
export const RESOLUTION_LABELS: Record<string, string> = { "1280x720": "720p", "1920x1080": "1080p", "3840x2160": "4K", "640x360": "360p", "854x480": "480p" };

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
 * Bits in a megabit, the unit formatMegabits gives a rate in.
 */
export const BITS_PER_MEGABIT = 1000000;

/**
 * Formats a rate in megabits a second for the places that show a stream's rate as text: the "Streaming..." log line's native quality suffix and the native
 * quality suffix of the stream detail on the status page, and through formatCaptureRate a capture's rate in the log line's capture bracket and in the stream
 * detail's codec, so the log and the page read a rate alike. The rate is rounded to a tenth of a megabit, with the decimal only when the rounded rate is not whole
 * and a space before the unit, such as "12 Mbps" or "12.5 Mbps".
 * @param bitsPerSecond - The rate in bits a second.
 * @returns The rate and its unit.
 */
export function formatMegabits(bitsPerSecond: number): string {

  const megabits = Math.round((bitsPerSecond / BITS_PER_MEGABIT) * 10) / 10;

  return (Number.isInteger(megabits) ? String(megabits) : megabits.toFixed(1)) + " Mbps";
}

/**
 * Composes the words a native HLS variant's quality reads in for the places that show it: the "Streaming..." log line's native quality suffix, which
 * formatNativeQuality writes after the codec, and the native suffix of the stream detail's codec line on the status page, so the log and the page read a variant
 * alike. The words are the variant's rate as formatMegabits gives it, then its resolution's label as formatResolutionLabel gives it, a space between, each only
 * when the variant declares it, such as "12 Mbps 1080p".
 * @param options - The variant's declared bandwidth and resolution.
 * @param options.bandwidth - The bandwidth in bits a second, none when zero.
 * @param options.resolution - The resolution as "WIDTHxHEIGHT", null when the variant declares none.
 * @returns The words, empty when the variant declares neither.
 */
export function formatVariantQuality({ bandwidth, resolution }: { readonly bandwidth: number; readonly resolution: Nullable<string> }): string {

  const parts: string[] = [];

  if(bandwidth > 0) {

    parts.push(formatMegabits(bandwidth));
  }

  if(resolution) {

    parts.push(formatResolutionLabel(resolution));
  }

  return parts.join(" ");
}

/**
 * Bytes in a binary megabyte, the unit formatMegabytes gives a memory figure in and the server states its byte limits in.
 */
export const BYTES_PER_MEGABYTE = 1048576;

/**
 * Formats a byte count in megabytes for the places that show a memory figure as text: the page metrics line and the object heap warning in the log, and the
 * memory line of the stream detail on the status page. The figure is given to a tenth of a megabyte with a space before the unit, such as "12.0 MB" or "512.5 MB".
 * @param bytes - The byte count.
 * @returns The figure and its unit.
 */
export function formatMegabytes(bytes: number): string {

  return (bytes / BYTES_PER_MEGABYTE).toFixed(1) + " MB";
}

/**
 * The abbreviation a capture's rate names each video bitrate mode by, CBR for constant and VBR for variable, the type requiring one for every mode.
 */
export const BITRATE_MODE_LABELS: Record<typeof VIDEO_BITRATE_MODES[number], string> = { constant: "CBR", variable: "VBR" };

/**
 * Formats a capture's video bitrate and the bitrate mode its encoder resolved for the places that show them as text: the "Streaming..." log line's capture
 * bracket and the capture codec of the stream detail on the status page, so the log and the page read a capture's rate alike. The rate reads as formatMegabits
 * gives it, followed by a space and the mode's abbreviation, such as "12 Mbps CBR" or "12.5 Mbps VBR".
 * @param bitsPerSecond - The capture's video bitrate in bits a second.
 * @param bitrateMode - The bitrate mode the capture's encoder resolved.
 * @returns The rate, its unit and the mode's abbreviation.
 */
export function formatCaptureRate(bitsPerSecond: number, bitrateMode: typeof VIDEO_BITRATE_MODES[number]): string {

  return formatMegabits(bitsPerSecond) + " " + BITRATE_MODE_LABELS[bitrateMode];
}
