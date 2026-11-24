/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.ts: Centralized theme system with CSS custom properties for PrismCast UI.
 */

/* This module provides a centralized color and styling system for all PrismCast web pages. It uses CSS custom properties (variables) to enable consistent theming
 * in a light and a dark mode. Every token that follows the mode is declared once under :root, as a light-dark() pair of its light and its dark value, a tint of
 * another token or an alias that reads another token, so the page's color-scheme alone picks the mode: "light dark" follows the operating system, and the root
 * element's theme attribute forces one mode through color-scheme, which is how the theme choice each browser keeps takes effect before the first paint. The log
 * viewer's tokens hold one value each, because its surface stays dark in every mode.
 *
 * The hues and chromas come in OKLCH from a small model of the brand: a neutral hue with its tint strength, an accent hue and chroma, and the status hues, while
 * each token keeps its own lightness steps. The palette's colors change by editing the model's numbers, and the unit suite computes each text pair's contrast from
 * the same numbers the stylesheet is emitted from. A translucent tint is a color-mix() of the token it shades, so it follows its base in each mode rather than
 * holding values of its own, and an alias names a token whose color is another's by design, so the two cannot drift apart.
 *
 * Color tokens are organized semantically, including but not limited to:
 * - Surface: Background colors for pages, cards, sections
 * - Text: Typography colors at various emphasis levels
 * - Border: Dividers and boundaries
 * - Interactive: Links, buttons, focus states
 * - Status: Success, warning, error, info feedback
 * - Stream: Health indicators for stream status
 */

/**
 * A color in OKLCH: its perceptual lightness from 0 to 1, its chroma, its hue in degrees and, for a translucent color, its alpha.
 */
export interface OklchColor {

  readonly alpha?: number;
  readonly chroma: number;
  readonly hue: number;
  readonly lightness: number;
}

/**
 * One color token's definition. A pair holds the token's light and dark colors, and a tint mixes the token it shades with transparency at a percentage for each
 * mode, each emitted as light-dark(). An alias reads another token, and a fixed color holds one value whatever the mode, which the log viewer's always-dark
 * surface reads.
 */
export type ThemeColor =
  { readonly kind: "alias"; readonly token: string } |
  { readonly color: OklchColor; readonly kind: "fixed" } |
  { readonly dark: OklchColor; readonly kind: "pair"; readonly light: OklchColor } |
  { readonly base: string; readonly dark: number; readonly kind: "tint"; readonly light: number };

/**
 * The theme choice each browser keeps. A forced mode is the value of the root element's attribute and of the stored choice, and Auto is the absence of each, so
 * the page follows the operating system. The head script applies the stored choice before the first paint, the stylesheet forces each mode through color-scheme,
 * and the header's theme control steps from Auto through the modes in the order listed here and back to Auto.
 */
export const THEME_CHOICE = {

  attribute: "data-theme",
  modes: [ "light", "dark" ],
  storageKey: "prismcast-theme"
} as const;

// The brand's hues in OKLCH degrees, taken from the logo's facets. The accent and the greys sit at Indigo, and the menu icons each take one hue.
const BRAND_HUES = { amber: 75, azure: 254, indigo: 285, jade: 165, violet: 302 };

// The status hues: success at Jade, warning at Amber and info at Azure, the restart orange between Amber and the brand's Rose, and danger at a classic red, because
// the brand's Rose reads pink beside the other status colors.
const STATUS_HUES = { danger: 25, info: BRAND_HUES.azure, orange: 50, success: BRAND_HUES.jade, warning: BRAND_HUES.amber };

// The accent's chroma, and the tint strength of the greys.
const ACCENT_CHROMA = 0.19;
const NEUTRAL_CHROMA = 0.016;

// White, the text on a solid fill in light mode and on the flag badge in every mode.
const WHITE: OklchColor = { chroma: 0, hue: 0, lightness: 1 };

/**
 * A grey at the brand's neutral hue.
 * @param lightness - The grey's lightness.
 * @param boost - How many times the neutral tint strength the grey carries, more for headings and the secondary buttons.
 * @returns The color.
 */
function neutral(lightness: number, boost = 1): OklchColor {

  return { chroma: NEUTRAL_CHROMA * boost, hue: BRAND_HUES.indigo, lightness };
}

/**
 * A color at the accent hue.
 * @param lightness - The color's lightness.
 * @param chroma - The color's chroma, the accent's own unless given.
 * @returns The color.
 */
function accent(lightness: number, chroma = ACCENT_CHROMA): OklchColor {

  return { chroma, hue: BRAND_HUES.indigo, lightness };
}

/**
 * A color at a given hue.
 * @param lightness - The color's lightness.
 * @param chroma - The color's chroma.
 * @param hue - The color's hue.
 * @returns The color.
 */
function color(lightness: number, chroma: number, hue: number): OklchColor {

  return { chroma, hue, lightness };
}

/**
 * Black or white at an alpha, for a shadow or an overlay that darkens or lightens whatever lies beneath it.
 * @param lightness - 0 for black, 1 for white.
 * @param alpha - The alpha.
 * @returns The color.
 */
function shade(lightness: number, alpha: number): OklchColor {

  return { alpha, chroma: 0, hue: 0, lightness };
}

/**
 * A token with a light and a dark color.
 * @param light - The light mode's color.
 * @param dark - The dark mode's color.
 * @returns The token.
 */
function pair(light: OklchColor, dark: OklchColor): ThemeColor {

  return { dark, kind: "pair", light };
}

/**
 * A token whose light and dark colors are greys.
 * @param light - The light mode's lightness.
 * @param dark - The dark mode's lightness.
 * @param boost - How many times the neutral tint strength the greys carry.
 * @returns The token.
 */
function neutralPair(light: number, dark: number, boost = 1): ThemeColor {

  return pair(neutral(light, boost), neutral(dark, boost));
}

/**
 * A translucent token that shades another, the base mixed with transparency in OKLCH so the tint keeps its base's color at the given strength in each mode.
 * @param base - The token the tint shades.
 * @param light - The light mode's strength, in percent.
 * @param dark - The dark mode's strength, in percent.
 * @returns The token.
 */
function tint(base: string, light: number, dark: number): ThemeColor {

  return { base, dark, kind: "tint", light };
}

/**
 * A status block's soft background, its border and its readable text, all in one hue.
 * @param hue - The block's hue.
 * @returns The block's tokens.
 */
function statusBlock(hue: number): { bg: ThemeColor; border: ThemeColor; text: ThemeColor } {

  return {

    bg: pair(color(0.955, 0.035, hue), color(0.27, 0.045, hue)),
    border: pair(color(0.87, 0.075, hue), color(0.4, 0.07, hue)),
    text: pair(color(0.4, 0.105, hue), color(0.86, 0.1, hue))
  };
}

/**
 * A menu icon's color in one of the brand's hues, mid-light on a light menu and lighter on a dark one.
 * @param hue - The icon's hue.
 * @returns The token.
 */
function menuIcon(hue: number): ThemeColor {

  return pair(color(0.6, 0.14, hue), color(0.75, 0.12, hue));
}

const SUCCESS = statusBlock(STATUS_HUES.success);
const WARNING = statusBlock(STATUS_HUES.warning);
const ERROR = statusBlock(STATUS_HUES.danger);
const INFO = statusBlock(STATUS_HUES.info);
const RESTART = statusBlock(STATUS_HUES.orange);

/* The solid fills every button family and the matching indicators share. Each light fill sits at the lightness where white text reads at 4.5:1 or more, and each
 * dark fill where the dark inverse text does, which the unit suite's contrast row holds.
 */
const SOLID = {

  accent: pair(accent(0.52), accent(0.72, ACCENT_CHROMA * 0.8)),
  accentHover: pair(accent(0.45), accent(0.79, ACCENT_CHROMA * 0.75)),
  danger: pair(color(0.58, 0.2, STATUS_HUES.danger), color(0.68, 0.18, STATUS_HUES.danger)),
  dangerHover: pair(color(0.51, 0.19, STATUS_HUES.danger), color(0.74, 0.16, STATUS_HUES.danger)),
  success: pair(color(0.54, 0.14, STATUS_HUES.success), color(0.76, 0.15, STATUS_HUES.success)),
  successHover: pair(color(0.51, 0.13, STATUS_HUES.success), color(0.82, 0.14, STATUS_HUES.success))
};

/**
 * Every color token the theme defines, in the order the stylesheet declares them.
 */
export const THEME_COLORS: ReadonlyMap<string, ThemeColor> = new Map<string, ThemeColor>([

  // Surface colors - backgrounds at different elevation levels, the backdrop behind a modal, and the faint wash a small control draws on hover.
  [ "--surface-page", neutralPair(1, 0.185) ],
  [ "--surface-elevated", neutralPair(0.978, 0.225) ],
  [ "--surface-sunken", neutralPair(0.958, 0.155) ],
  [ "--surface-overlay", neutralPair(1, 0.245) ],
  [ "--surface-hover", neutralPair(0.935, 0.285) ],
  [ "--surface-code", neutralPair(0.958, 0.245) ],
  [ "--surface-pre", neutralPair(0.972, 0.215) ],
  [ "--surface-backdrop", pair(shade(0, 0.5), shade(0, 0.5)) ],
  [ "--surface-tint", pair(shade(0, 0.1), shade(1, 0.1)) ],

  // Text colors - typography at different emphasis levels.
  [ "--text-primary", neutralPair(0.27, 0.9) ],
  [ "--text-secondary", neutralPair(0.46, 0.76) ],
  [ "--text-muted", neutralPair(0.56, 0.63) ],
  [ "--text-tertiary", neutralPair(0.63, 0.56) ],
  [ "--text-disabled", neutralPair(0.71, 0.48) ],
  [ "--text-heading", neutralPair(0.21, 0.97, 1.5) ],
  [ "--text-heading-secondary", neutralPair(0.3, 0.9, 1.5) ],
  [ "--text-inverse", pair(WHITE, neutral(0.185)) ],

  // Border colors - dividers and boundaries.
  [ "--border-default", neutralPair(0.885, 0.335) ],
  [ "--border-light", neutralPair(0.925, 0.275) ],
  [ "--border-strong", neutralPair(0.83, 0.41) ],
  [ "--border-focus", tint("--interactive-primary", 25, 45) ],

  // Interactive colors - links, buttons, focus states. The secondary fills are greys, lighter in dark mode so the dark inverse text reads on them, and the edit
  // and delete fills are the primary and danger fills.
  [ "--interactive-primary", SOLID.accent ],
  [ "--interactive-primary-hover", SOLID.accentHover ],
  [ "--interactive-secondary", neutralPair(0.565, 0.59, 1.5) ],
  [ "--interactive-secondary-hover", neutralPair(0.52, 0.67, 1.5) ],
  [ "--interactive-danger", SOLID.danger ],
  [ "--interactive-danger-hover", SOLID.dangerHover ],
  [ "--interactive-success", SOLID.success ],
  [ "--interactive-success-hover", SOLID.successHover ],
  [ "--interactive-edit", { kind: "alias", token: "--interactive-primary" } ],
  [ "--interactive-edit-hover", { kind: "alias", token: "--interactive-primary-hover" } ],
  [ "--interactive-delete", { kind: "alias", token: "--interactive-danger" } ],
  [ "--interactive-delete-hover", { kind: "alias", token: "--interactive-danger-hover" } ],

  // Status colors - feedback messages.
  [ "--status-success-bg", SUCCESS.bg ],
  [ "--status-success-border", SUCCESS.border ],
  [ "--status-success-text", SUCCESS.text ],
  [ "--status-warning-bg", WARNING.bg ],
  [ "--status-warning-border", WARNING.border ],
  [ "--status-warning-text", WARNING.text ],
  [ "--status-error-bg", ERROR.bg ],
  [ "--status-error-border", ERROR.border ],
  [ "--status-error-text", ERROR.text ],
  [ "--status-info-bg", INFO.bg ],
  [ "--status-info-border", INFO.border ],
  [ "--status-info-text", INFO.text ],

  // Stream health indicator colors. Healthy and stalled are the success and danger fills, so an indicator and its matching button never drift apart.
  [ "--stream-healthy", SOLID.success ],
  [ "--stream-buffering", pair(color(0.78, 0.15, STATUS_HUES.warning), color(0.84, 0.15, STATUS_HUES.warning)) ],
  [ "--stream-recovering", pair(color(0.7, 0.17, STATUS_HUES.orange), color(0.75, 0.17, STATUS_HUES.orange)) ],
  [ "--stream-stalled", SOLID.danger ],
  [ "--stream-error", pair(color(0.5, 0.19, STATUS_HUES.danger), color(0.6, 0.19, STATUS_HUES.danger)) ],

  // Stream row tint colors - subtle background tints of each health indicator, stronger on the dark surfaces.
  [ "--stream-tint-buffering", tint("--stream-buffering", 10, 16) ],
  [ "--stream-tint-recovering", tint("--stream-recovering", 10, 16) ],
  [ "--stream-tint-stalled", tint("--stream-stalled", 12, 20) ],
  [ "--stream-tint-error", tint("--stream-error", 10, 20) ],

  // Badge colors. The tag pair reads the surface and text colors the tag pills draw in, rather than a hue of its own.
  [ "--badge-env-bg", WARNING.bg ],
  [ "--badge-env-text", WARNING.text ],
  [ "--badge-flag-bg", pair(accent(0.52), accent(0.5)) ],
  [ "--badge-flag-text", pair(WHITE, WHITE) ],
  [ "--badge-next-stream-bg", pair(accent(0.945, 0.04), accent(0.3, 0.06)) ],
  [ "--badge-next-stream-text", pair(accent(0.4, 0.13), accent(0.84, 0.1)) ],
  [ "--badge-restart-bg", RESTART.bg ],
  [ "--badge-restart-text", RESTART.text ],
  [ "--badge-tag-bg", { kind: "alias", token: "--surface-elevated" } ],
  [ "--badge-tag-text", { kind: "alias", token: "--text-secondary" } ],

  // User channel row tint - subtle highlight for custom/override channels, a tint of the accent.
  [ "--user-channel-tint", tint("--interactive-primary", 6, 12) ],
  [ "--user-channel-tint-hover", tint("--interactive-primary", 12, 20) ],

  // Tab colors. The active tab draws on the page's surface, a tab's text reads the secondary text and the primary text on hover, and the tabs' border reads the
  // default border.
  [ "--tab-bg", neutralPair(0.958, 0.245) ],
  [ "--tab-bg-hover", neutralPair(0.925, 0.3) ],
  [ "--tab-bg-active", { kind: "alias", token: "--surface-page" } ],
  [ "--tab-text", { kind: "alias", token: "--text-secondary" } ],
  [ "--tab-text-hover", { kind: "alias", token: "--text-primary" } ],
  [ "--tab-text-active", pair(accent(0.48), accent(0.76, ACCENT_CHROMA * 0.8)) ],
  [ "--tab-border", { kind: "alias", token: "--border-default" } ],
  [ "--tab-error", SOLID.danger ],

  // Subtab colors.
  [ "--subtab-bg", neutralPair(0.972, 0.245) ],
  [ "--subtab-bg-hover", neutralPair(0.925, 0.3) ],
  [ "--subtab-bg-active", pair(accent(0.945, 0.04), accent(0.3, 0.07)) ],
  [ "--subtab-text-active", pair(accent(0.45), accent(0.8, ACCENT_CHROMA * 0.75)) ],
  [ "--subtab-border-active", pair(accent(0.48), accent(0.72, ACCENT_CHROMA * 0.8)) ],

  // Form colors. A form draws on the elevated surface.
  [ "--form-bg", { kind: "alias", token: "--surface-elevated" } ],
  [ "--form-bg-disabled", neutralPair(0.935, 0.165) ],
  [ "--form-input-bg", neutralPair(1, 0.265) ],
  [ "--form-input-border", neutralPair(0.885, 0.36) ],

  // Table colors.
  [ "--table-header-bg", neutralPair(0.958, 0.245) ],
  [ "--table-row-even", neutralPair(0.985, 0.205) ],
  [ "--table-row-hover", neutralPair(0.958, 0.265) ],

  // Menu icon colors - one brand hue for each kind of item in the channel toolbar's menus, so the items read apart at a glance.
  [ "--icon-jade", menuIcon(BRAND_HUES.jade) ],
  [ "--icon-azure", menuIcon(BRAND_HUES.azure) ],
  [ "--icon-indigo", menuIcon(BRAND_HUES.indigo) ],
  [ "--icon-violet", menuIcon(BRAND_HUES.violet) ],

  // Shadow colors - the shade a raised surface such as a menu or a toast casts, the deeper one a modal casts, and the lifted row's, which a dark surface needs
  // stronger to read. Each rule keeps its own geometry.
  [ "--shadow-raised", pair(shade(0, 0.15), shade(0, 0.15)) ],
  [ "--shadow-modal", pair(shade(0, 0.3), shade(0, 0.3)) ],
  [ "--shadow-lift", pair(shade(0, 0.22), shade(0, 0.6)) ],

  // Dark surface, text, and scrollbar colors that back the log viewer, which stays dark in every mode, so each holds one value.
  [ "--dark-surface-bg", { color: neutral(0.2), kind: "fixed" } ],
  [ "--dark-text-secondary", { color: neutral(0.86), kind: "fixed" } ],
  [ "--dark-text-muted", { color: neutral(0.66), kind: "fixed" } ],
  [ "--dark-text-error", { color: color(0.7, 0.18, STATUS_HUES.danger), kind: "fixed" } ],
  [ "--dark-text-warn", { color: color(0.88, 0.1, STATUS_HUES.warning), kind: "fixed" } ],
  [ "--dark-text-debug", { color: color(0.8, 0.1, STATUS_HUES.success), kind: "fixed" } ],
  [ "--dark-scrollbar-track", { color: neutral(0.26), kind: "fixed" } ],
  [ "--dark-scrollbar-thumb", { color: neutral(0.42), kind: "fixed" } ],
  [ "--dark-scrollbar-thumb-hover", { color: neutral(0.48), kind: "fixed" } ]
]);

/**
 * Formats a number for the stylesheet, rounded so a derived chroma reads as 0.152 rather than as its binary expansion.
 * @param value - The number.
 * @returns The number as CSS text.
 */
function formatNumber(value: number): string {

  return String(Math.round(value * 10000) / 10000);
}

/**
 * Formats a color as a CSS oklch() value.
 * @param value - The color.
 * @returns The CSS value.
 */
function formatColor(value: OklchColor): string {

  return "oklch(" + [ value.lightness, value.chroma, value.hue ].map(formatNumber).join(" ") +
    ((value.alpha === undefined) ? "" : " / " + formatNumber(value.alpha)) + ")";
}

/**
 * Formats a translucent mix of a token, for a tint.
 * @param base - The token the tint shades.
 * @param percent - The tint's strength, in percent.
 * @returns The CSS value.
 */
function formatMix(base: string, percent: number): string {

  return "color-mix(in oklch, var(" + base + ") " + String(percent) + "%, transparent)";
}

/**
 * Formats a token's definition as the value the stylesheet declares for it.
 * @param token - The token's definition.
 * @returns The CSS value.
 */
function formatToken(token: ThemeColor): string {

  switch(token.kind) {

    case "alias": {

      return "var(" + token.token + ")";
    }

    case "fixed": {

      return formatColor(token.color);
    }

    case "pair": {

      return "light-dark(" + formatColor(token.light) + ", " + formatColor(token.dark) + ")";
    }

    case "tint": {

      return "light-dark(" + formatMix(token.base, token.light) + ", " + formatMix(token.base, token.dark) + ")";
    }
  }
}

/**
 * Generates CSS custom property definitions for the theme system: one :root block declaring every token for light and dark mode, and one rule for each forced mode, which
 * sets the root's color-scheme alone.
 * @returns CSS string with the :root variables and the forced mode rules.
 */
export function generateThemeStyles(): string {

  return [

    ":root {",

    // The page draws in light and dark mode, following the operating system until a forced mode below sets one.
    "  color-scheme: light dark;",
    ...Array.from(THEME_COLORS.entries()).map(([ name, token ]) => "  " + name + ": " + formatToken(token) + ";"),

    // Font stacks.
    "  --font-mono: 'SF Mono', Monaco, monospace;",

    // Spacing and sizing tokens.
    "  --radius-sm: 3px;",
    "  --radius-md: 4px;",
    "  --radius-lg: 5px;",
    "  --radius-xl: 6px;",
    "}",

    // A forced mode sets the color-scheme every light-dark() token resolves against.
    ...THEME_CHOICE.modes.map((mode) => ":root[" + THEME_CHOICE.attribute + "=\"" + mode + "\"] { color-scheme: " + mode + "; }")
  ].join("\n");
}

/**
 * Returns CSS variable references for stream health colors, mapping each health state to its corresponding CSS variable name.
 * @returns Object mapping health states to CSS variable names.
 */
export function getStreamHealthColorVars(): Record<string, string> {

  return {

    buffering: "var(--stream-buffering)",
    error: "var(--stream-error)",
    healthy: "var(--stream-healthy)",
    recovering: "var(--stream-recovering)",
    stalled: "var(--stream-stalled)"
  };
}

/**
 * Returns CSS variable references for log level colors, mapping each log level to its corresponding CSS variable name.
 * @returns Object mapping log levels to CSS variable names.
 */
export function getLogLevelColorVars(): Record<string, string> {

  return {

    default: "var(--dark-text-secondary)",
    error: "var(--dark-text-error)",
    warn: "var(--dark-text-warn)"
  };
}
