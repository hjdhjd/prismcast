/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config.shared.ts: The configuration values the server and the page read. A shared file runs in Node and in the browser alike, so it imports nothing but other
 * shared files.
 */

/**
 * The video bitrate modes, in the order the settings form lists them. This array is the single definition from which the videoBitrateMode type and the setting's
 * valid values derive.
 */
export const VIDEO_BITRATE_MODES = [ "variable", "constant" ] as const;
