/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * codec.shared.ts: The capture codec's label and its hardware-acceleration mark, which the server and the page read.
 */

/**
 * The mark beside a capture codec the GPU encodes in hardware: U+26A1, the high-voltage sign, written as an escape so the source stays ASCII.
 */
export const HARDWARE_ACCELERATION_GLYPH = "\u26A1";

/**
 * The hover title the stream list gives the hardware-acceleration mark.
 */
export const HARDWARE_ACCELERATION_TITLE = "Hardware accelerated";

/**
 * Composes a capture codec's label: its name, behind the hardware-acceleration glyph and a space when the GPU encodes it in hardware. The "Streaming..." log
 * line's capture label and the stream list's detail codec line and row badge compose through this function, and the stream popover's badge, which shows the
 * glyph alone, reads HARDWARE_ACCELERATION_GLYPH and HARDWARE_ACCELERATION_TITLE, so every place that marks a hardware-accelerated capture reads this module.
 * @param name - The codec's name, as captureCodecName answers it.
 * @param hardwareAccelerated - Whether the GPU encodes the codec in hardware.
 * @returns The label, the name alone or behind the glyph and a space.
 */
export function formatCaptureCodecLabel(name: string, hardwareAccelerated: boolean): string {

  return hardwareAccelerated ? (HARDWARE_ACCELERATION_GLYPH + " " + name) : name;
}
