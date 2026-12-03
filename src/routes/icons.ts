/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * icons.ts: Shared SVG icon constants for the PrismCast web UI. All icons are 14x14 with stroke-based rendering using currentColor so they adapt to their
 * container's text color. Icons are organized into labeled sections (Action, Status, Tab) with entries listed alphabetically by name within each section.
 */
import { html } from "../utils/index.ts";

// Action Icons.

export const ICON_ADD = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 3v10M3 8h10\"/></svg>");

// A pushpin, its head and body one closed shape so the anchored state can fill it.
export const ICON_ANCHOR = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M5.5 1.5h5\"/><path d=\"M6.5 1.5v4L4 9h8L9.5 5.5v-4z\"/><path d=\"M8 9v5.5\"/></svg>");

export const ICON_BOLT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M9 1.5L4 9h4l-1 5.5L12 7H8l1-5.5z\"/></svg>");

export const ICON_BROWSE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"2\" y=\"2\" width=\"5\" height=\"5\" rx=\"1\"/><rect x=\"9\" y=\"2\" width=\"5\" ",
  "height=\"5\" rx=\"1\"/><rect x=\"2\" y=\"9\" width=\"5\" height=\"5\" rx=\"1\"/><rect x=\"9\" y=\"9\" width=\"5\" height=\"5\" rx=\"1\"/></svg>");

// A table divided into columns, the Table options button's glyph.
export const ICON_COLUMNS = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"2.5\" y=\"3.5\" width=\"11\" height=\"9\" rx=\"1.5\"/>",
  "<path d=\"M6.25 3.5v9M9.75 3.5v9\"/></svg>");

export const ICON_COPY = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"5\" y=\"5\" width=\"9\" height=\"9\" rx=\"1\"/>",
  "<path d=\"M5 11H3a1 1 0 01-1-1V3a1 1 0 011-1h7a1 1 0 011 1v2\"/></svg>");

export const ICON_DELETE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M2 4h12\"/><path d=\"M5 4V2.5a.5.5 0 01.5-.5h5a.5.5 0 01.5.5V4\"/>",
  "<path d=\"M12.5 4l-.5 9.5a1 1 0 01-1 .5H5a1 1 0 01-1-.5L3.5 4\"/></svg>");

export const ICON_DISABLE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"6\"/><path d=\"M5.5 5.5l5 5\"/></svg>");

export const ICON_EDIT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M11.5 1.5l3 3L5 14H2v-3L11.5 1.5z\"/></svg>");

export const ICON_ENABLE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"6\"/><path d=\"M5.5 8l2 2 3.5-4\"/></svg>");

export const ICON_EXPORT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 10V2M5 5l3-3 3 3\"/><path d=\"M2 11v2a1 1 0 001 1h10a1 1 0 001-1v-2\"/></svg>");

export const ICON_FILTER = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M1 2h14l-5 6v5l-4 2V8z\"/></svg>");

export const ICON_GRIP = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M5.5 3h.01M10.5 3h.01M5.5 8h.01M10.5 8h.01M5.5 13h.01M10.5 13h.01\"/></svg>");

export const ICON_IMPORT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 2v8M5 7l3 3 3-3\"/><path d=\"M2 11v2a1 1 0 001 1h10a1 1 0 001-1v-2\"/></svg>");

export const ICON_LINK = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\">",
  "<path d=\"M6 10a3.5 3.5 0 0 1 0-5l2-2a3.5 3.5 0 0 1 5 5l-1 1\"/>",
  "<path d=\"M10 6a3.5 3.5 0 0 1 0 5l-2 2a3.5 3.5 0 0 1-5-5l1-1\"/></svg>");

export const ICON_LOGIN = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M6.5 2H3.5a1 1 0 00-1 1v10a1 1 0 001 1h3\"/><path d=\"M10.5 11l3-3-3-3\"/>",
  "<path d=\"M13.5 8H6.5\"/></svg>");

export const ICON_MANAGE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"1.5\" y=\"5\" width=\"13\" height=\"9.5\" rx=\"1.5\"/>",
  "<path d=\"M7 4.5L3.5 1\"/><path d=\"M9 4.5L12.5 1\"/></svg>");

// A row of dots, the glyph of a channel row's More button.
export const ICON_MORE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"2\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M4 8h.01M8 8h.01M12 8h.01\"/></svg>");

export const ICON_REVERT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M3 8a5 5 0 1 1 1.5 3.5\"/><path d=\"M3 4v4h4\"/></svg>");

export const ICON_SETUP = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"2.5\"/><path d=\"M8 1.5v2M8 12.5v2M1.5 8h2M12.5 8h2M3.1 ",
  "3.1l1.4 1.4M11.5 11.5l1.4 1.4M3.1 12.9l1.4-1.4M11.5 4.5l1.4-1.4\"/></svg>");

export const ICON_TAG = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M1.5 8.7V2.5a1 1 0 011-1h6.2a1 1 0 01.7.3l5.1 5.1a1 1 0 010 1.4l-5.5 5.5a1 ",
  "1 0 01-1.4 0L1.8 9.4a1 1 0 01-.3-.7z\"/><circle cx=\"5\" cy=\"5\" r=\"1\"/></svg>");

export const ICON_TRANSFER = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M3 5h10M10 2l3 3-3 3\"/><path d=\"M13 11H3M6 8l-3 3 3 3\"/></svg>");

// Status Icons.

export const ICON_GLOBE = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"6.5\"/><path d=\"M1.5 8h13\"/>",
  "<path d=\"M8 1.5c1.800 1.800 2.800 4 2.800 6.500s-1 4.700-2.800 6.500c-1.800-1.800-2.800-4-2.800-6.500s1-4.700 2.800-6.500z\"/></svg>");

export const ICON_HEALTH = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><polyline points=\"1,9 4,9 6,4 8,12 10,7 12,9 15,9\"/></svg>");

// A circle half filled, the page following the operating system's light or dark mode.
export const ICON_THEME_AUTO = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"6\"/><path d=\"M8 2a6 6 0 0 1 0 12z\" fill=\"currentColor\"/></svg>");

// A crescent moon, for the forced dark mode.
export const ICON_THEME_DARK = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M13.5 9.5A5.5 5.5 0 1 1 6.5 2.5a4.5 4.5 0 0 0 7 7z\"/></svg>");

// A sun with its rays, for the forced light mode.
export const ICON_THEME_LIGHT = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"2.75\"/><path d=\"M8 1.5v1.5M8 13v1.5M1.5 8H3M13 8h1.5M3.4 3.4l1.06 1.06",
  "M11.54 11.54l1.06 1.06M3.4 12.6l1.06-1.06M11.54 4.46l1.06-1.06\"/></svg>");

// Tab Icons.

// Angle brackets around a slash, for the API Reference.
export const ICON_TAB_API = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M5 4.5L1.5 8 5 11.5M11 4.5l3.5 3.5-3.5 3.5M9.2 3l-2.4 10\"/></svg>");

// A screen on its stand, for the Channels tab.
export const ICON_TAB_CHANNELS = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"2\" y=\"3.3\" width=\"12\" height=\"8\" rx=\"1.7\"/><path d=\"M5.7 13.7h4.6\"/></svg>");

// Sliders, for the Configuration tab.
export const ICON_TAB_CONFIG = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M2.7 4.7h6M12.7 4.7h.6M2.7 11.3h.6M7.3 11.3h6\"/><circle cx=\"10.7\" cy=\"4.7\" r=\"1.7\"/>",
  "<circle cx=\"5.3\" cy=\"11.3\" r=\"1.7\"/></svg>");

// A question mark in a circle, for the Help tab.
export const ICON_TAB_HELP = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"6\"/><path d=\"M6.3 6.4a1.8 1.8 0 1 1 2.6 1.6c-.5.3-.9.7-.9 1.3\"/>",
  "<path d=\"M8 11.5v.1\"/></svg>");

// Lines of text, the last one short, for the Logs tab.
export const ICON_TAB_LOGS = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M3.3 4.7h9.4M3.3 8h9.4M3.3 11.3h6\"/></svg>");

// Rounded tiles in a grid, for the Overview tab.
export const ICON_TAB_OVERVIEW = html("<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"currentColor\" stroke-width=\"1.5\" ",
  "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"2.3\" y=\"2.3\" width=\"4.7\" height=\"4.7\" rx=\"1.3\"/><rect x=\"9\" y=\"2.3\" width=\"4.7\" ",
  "height=\"4.7\" rx=\"1.3\"/><rect x=\"2.3\" y=\"9\" width=\"4.7\" height=\"4.7\" rx=\"1.3\"/><rect x=\"9\" y=\"9\" width=\"4.7\" height=\"4.7\" rx=\"1.3\"/></svg>");
