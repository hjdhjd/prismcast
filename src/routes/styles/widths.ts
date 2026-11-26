/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * widths.ts: The page's breakpoints, each width defined once for every style module that lays a rule out for it.
 */

// The widest window the page draws its phone layout in, the drawing's own break, whose other side every wider window takes.
const PHONE_WIDTH = 760;

// The widest window the page draws its narrow window layout in, where the bar and the side cards narrow, a phone's among them.
const NARROW_WINDOW_WIDTH = 1020;

/**
 * The media query that opens each breakpoint's rules: a phone's width and under, every width past a phone's, and a narrow window's width and under.
 */
export const MEDIA = {

  narrowWindow: "@media (max-width: " + String(NARROW_WINDOW_WIDTH) + "px)",
  pastPhone: "@media (min-width: " + String(PHONE_WIDTH + 1) + "px)",
  phone: "@media (max-width: " + String(PHONE_WIDTH) + "px)"
} as const;
