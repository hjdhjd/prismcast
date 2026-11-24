/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * rates.shared.ts: The words a stream's rate and resolution read in, which the server's log and the page's stream detail read.
 */
import type { VIDEO_BITRATE_MODES } from "../types/config.shared.ts";

/**
 * Display labels for the standard resolutions, keyed by the exact "WIDTHxHEIGHT" size each names. This is the single source of truth for the label a resolution
 * is shown under: the native HLS quality suffix and the capture size in the log, the stream detail's codec line in the web UI, and anything else that renders a
 * resolution to a person all read it from here. A label names an exact width and height, so a size that deviates from a standard one in its width or its height
 * reads as its dimensions: a 1440x1080 capture is not a 1080p one. A size with no entry has no standard label, and its caller falls back to the raw resolution string.
 */
export const RESOLUTION_LABELS: Record<string, string> = { "1280x720": "720p", "1920x1080": "1080p", "3840x2160": "4K", "640x360": "360p", "854x480": "480p" };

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
