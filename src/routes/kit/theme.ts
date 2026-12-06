/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.ts: Centralized theme system with CSS custom properties for PrismCast UI, and the palette's one conversion of a color token to sRGB.
 */

import { THEME_CHOICE } from "./theme.shared.ts";
import type { ThemeMode } from "./theme.shared.ts";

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
 * The palette's one conversion to sRGB lives here too: a token resolved for a mode, an alias through the token it reads and a tint as its base at the tint's
 * strength, then OKLCH to sRGB with each channel clipped to the gamut. The page head's theme colors and the web manifest read a token's hex from it, so an
 * installed app's window takes the page's own background, and the unit suite's contrast rows read the same channels.
 *
 * Beside the colors the root declares the one mono stack and the radius and type scales, each holding one value in every mode, so a rule names a corner, a size
 * or the code font by its token rather than by a number of its own.
 *
 * Color tokens are organized semantically, including but not limited to:
 * - Surface: Background colors for pages, cards, sections
 * - Text: Typography colors at various emphasis levels
 * - Border: Dividers and boundaries
 * - Interactive: The accent's and the danger's fills, which solid buttons, chosen controls and focus states draw, and their hover fills
 * - Status: Success, warning, attention, error, info feedback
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
 * mode, each emitted as light-dark(). An alias reads another token, or one token in light mode and another in dark, and a fixed color holds one value whatever
 * the mode, which the log viewer's always-dark surface reads.
 */
export type ThemeColor =
  { readonly dark: string; readonly kind: "alias"; readonly light: string } |
  { readonly color: OklchColor; readonly kind: "fixed" } |
  { readonly dark: OklchColor; readonly kind: "pair"; readonly light: OklchColor } |
  { readonly base: string; readonly dark: number; readonly kind: "tint"; readonly light: number };

// The brand's hues in OKLCH degrees, taken from the logo's facets. The accent and the greys sit at Indigo.
const BRAND_HUES = { amber: 75, azure: 254, indigo: 285, jade: 165 };

// The status hues: success at Jade, warning at Amber and info at Azure, the attention orange between Amber and the brand's Rose, and danger at a classic red, because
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
 * A translucent grey at the brand's neutral hue, a glass fill's in dark mode, carrying a little more of the neutral tint than the surfaces' own greys.
 * @param lightness - The grey's lightness.
 * @param alpha - The alpha.
 * @returns The color.
 */
function glassGrey(lightness: number, alpha: number): OklchColor {

  return { ...neutral(lightness, 1.25), alpha };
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
 * A token that reads another in each mode, whose color is that token's by design, so the two cannot drift apart.
 * @param light - The token read in light mode.
 * @param dark - The token read in dark mode, the light mode's own unless given.
 * @returns The token.
 */
function alias(light: string, dark = light): ThemeColor {

  return { dark, kind: "alias", light };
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

const SUCCESS = statusBlock(STATUS_HUES.success);
const WARNING = statusBlock(STATUS_HUES.warning);
const ERROR = statusBlock(STATUS_HUES.danger);
const INFO = statusBlock(STATUS_HUES.info);
const ATTENTION = statusBlock(STATUS_HUES.orange);

/* The solid fills: the accent's and the danger's, which the solid buttons draw, the danger's shared with the stalled stream indicator, their hover fills, and
 * the success fill the healthy indicator draws, which the inverse text reads on as a finished step's mark. Each light fill sits at the lightness where white
 * text reads at 4.5:1 or more, and each dark fill where the dark inverse text does, which the unit suite's contrast row holds. A text or an icon in these hues
 * reads a text or an icon color of its own.
 */
const SOLID = {

  accent: pair(accent(0.52), accent(0.72, ACCENT_CHROMA * 0.8)),
  accentHover: pair(accent(0.45), accent(0.79, ACCENT_CHROMA * 0.75)),
  danger: pair(color(0.58, 0.2, STATUS_HUES.danger), color(0.68, 0.18, STATUS_HUES.danger)),
  dangerHover: pair(color(0.51, 0.19, STATUS_HUES.danger), color(0.74, 0.16, STATUS_HUES.danger)),
  success: pair(color(0.54, 0.14, STATUS_HUES.success), color(0.76, 0.15, STATUS_HUES.success))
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
  [ "--surface-pre", neutralPair(0.972, 0.215) ],
  [ "--surface-backdrop", pair(shade(0, 0.5), shade(0, 0.5)) ],
  [ "--surface-tint", pair(shade(0, 0.1), shade(1, 0.1)) ],

  // A card draws on the page's surface in light mode and on the elevated one in dark, so it stands apart from the sunken page in each. The quiet fill behind a
  // chip, a plain button or a segmented control is the faint wash, and the accent's tint fills a tinted button, a chosen pill and the band at a tab's head.
  [ "--surface-card", alias("--surface-page", "--surface-elevated") ],
  [ "--surface-quiet", alias("--surface-tint") ],
  [ "--surface-accent", tint("--interactive-primary", 13, 13) ],

  /* The glass the bars, the menus and the toasts draw over the page as it scrolls beneath them. Its fills are white in light mode and a grey in dark: the fill
   * of the phone's tab bar and the save bar, the denser fill of a menu and a toast, whose text must read over a busy page, and the top bar's fill. The rim is the
   * bright line inside a glass surface's edge, the highlight the brighter line inside a floating surface's top edge, and the edge the thin dark line outside it.
   * The pill is the lozenge the phone's tab bar draws under its selected tab. The body of an open Advanced section is half the sunken surface.
   */
  [ "--glass-fill", pair(shade(1, 0.56), glassGrey(0.34, 0.5)) ],
  [ "--glass-fill-dense", pair(shade(1, 0.74), glassGrey(0.27, 0.72)) ],
  [ "--glass-fill-bar", pair(shade(1, 0.5), glassGrey(0.24, 0.5)) ],
  [ "--glass-rim", pair(shade(1, 0.55), shade(1, 0.1)) ],
  [ "--glass-highlight", pair(shade(1, 0.95), shade(1, 0.24)) ],
  [ "--glass-edge", pair(shade(0, 0.1), shade(0, 0.55)) ],
  [ "--glass-pill", pair(shade(0, 0.08), shade(0, 0.34)) ],
  [ "--surface-disclosure", tint("--surface-sunken", 50, 50) ],

  // Text colors - typography at different emphasis levels.
  [ "--text-primary", neutralPair(0.27, 0.9) ],
  [ "--text-secondary", neutralPair(0.46, 0.76) ],
  [ "--text-muted", neutralPair(0.56, 0.63) ],
  [ "--text-tertiary", neutralPair(0.63, 0.56) ],
  [ "--text-disabled", neutralPair(0.71, 0.48) ],
  [ "--text-heading", neutralPair(0.21, 0.97, 1.5) ],
  [ "--text-heading-secondary", neutralPair(0.3, 0.9, 1.5) ],
  [ "--text-inverse", pair(WHITE, neutral(0.185)) ],

  /* The accent's and the danger's text colors, which their text and icons read in, where each fill is the color a solid button draws. Each reads at 4.5:1 over
   * every surface such text stands on, at rest and under the hover wash, which the unit suite's contrast row holds.
   */
  [ "--text-accent", pair(accent(0.46), accent(0.82, ACCENT_CHROMA * 0.75)) ],
  [ "--text-danger", pair(color(0.51, 0.19, STATUS_HUES.danger), color(0.77, 0.16, STATUS_HUES.danger)) ],

  // Border colors - dividers and boundaries. The hairline that parts a card's rows and rings a card is the light border.
  [ "--border-default", neutralPair(0.885, 0.335) ],
  [ "--border-light", neutralPair(0.925, 0.275) ],
  [ "--border-strong", neutralPair(0.83, 0.41) ],
  [ "--border-hairline", alias("--border-light") ],

  // The one focus ring every control draws, in the accent, which reads against every surface a control stands on.
  [ "--focus-ring", alias("--interactive-primary") ],

  // Interactive colors - the accent's and the danger's fills, which a solid button, a chosen control and the focus ring draw, and a solid button's fill under
  // the pointer. A link, like every other text or icon in these hues, reads a text color.
  [ "--interactive-primary", SOLID.accent ],
  [ "--interactive-primary-hover", SOLID.accentHover ],
  [ "--interactive-danger", SOLID.danger ],
  [ "--interactive-danger-hover", SOLID.dangerHover ],

  // Control colors - a switch's knob, white on the track whatever the mode, and the chevron a select draws, in the tertiary text color.
  [ "--switch-knob", pair(WHITE, WHITE) ],
  [ "--select-chevron", alias("--text-tertiary") ],

  // Status colors - feedback messages. The attention block is the orange a notice that needs the person draws in, the top bar's login badge and restart chip
  // among them.
  [ "--status-success-bg", SUCCESS.bg ],
  [ "--status-success-text", SUCCESS.text ],
  [ "--status-warning-bg", WARNING.bg ],
  [ "--status-warning-text", WARNING.text ],
  [ "--status-attention-bg", ATTENTION.bg ],
  [ "--status-attention-text", ATTENTION.text ],
  [ "--status-error-bg", ERROR.bg ],
  [ "--status-error-border", ERROR.border ],
  [ "--status-error-text", ERROR.text ],
  [ "--status-info-bg", INFO.bg ],
  [ "--status-info-text", INFO.text ],

  // Stream health indicator colors. Stalled is the danger fill a danger button draws, so the indicator and the button never drift apart, and healthy is the
  // success fill, which the inverse text reads on.
  [ "--stream-healthy", SOLID.success ],
  [ "--stream-buffering", pair(color(0.78, 0.15, STATUS_HUES.warning), color(0.84, 0.15, STATUS_HUES.warning)) ],
  [ "--stream-recovering", pair(color(0.7, 0.17, STATUS_HUES.orange), color(0.75, 0.17, STATUS_HUES.orange)) ],
  [ "--stream-stalled", SOLID.danger ],
  [ "--stream-error", pair(color(0.5, 0.19, STATUS_HUES.danger), color(0.6, 0.19, STATUS_HUES.danger)) ],

  // The colors the healthy and the needs-attention icons read in, each deeper than its indicator's fill in light mode, so each reads at 3:1 over every surface
  // such an icon stands on, which the unit suite's contrast row holds.
  [ "--icon-healthy", pair(color(0.5, 0.14, STATUS_HUES.success), color(0.76, 0.15, STATUS_HUES.success)) ],
  [ "--icon-attention", pair(color(0.57, 0.17, STATUS_HUES.orange), color(0.75, 0.17, STATUS_HUES.orange)) ],

  // Stream row tint colors - subtle background tints of each health indicator, stronger on the dark surfaces.
  [ "--stream-tint-buffering", tint("--stream-buffering", 10, 16) ],
  [ "--stream-tint-recovering", tint("--stream-recovering", 10, 16) ],
  [ "--stream-tint-stalled", tint("--stream-stalled", 12, 20) ],
  [ "--stream-tint-error", tint("--stream-error", 10, 20) ],

  // Glyph colors - the soft disc behind a glyph that tells a kind, a tint of the kind's own fill.
  [ "--glyph-success", tint("--stream-healthy", 15, 15) ],
  [ "--glyph-danger", tint("--interactive-danger", 15, 15) ],

  // Badge colors. The tag pair reads the surface and text colors the tag pills draw in, rather than a hue of its own.
  [ "--badge-env-bg", WARNING.bg ],
  [ "--badge-env-text", WARNING.text ],
  [ "--badge-flag-bg", pair(accent(0.52), accent(0.5)) ],
  [ "--badge-flag-text", pair(WHITE, WHITE) ],
  [ "--badge-next-stream-bg", pair(accent(0.945, 0.04), accent(0.3, 0.06)) ],
  [ "--badge-next-stream-text", pair(accent(0.4, 0.13), accent(0.84, 0.1)) ],
  [ "--badge-restart-bg", ATTENTION.bg ],
  [ "--badge-restart-text", ATTENTION.text ],
  [ "--badge-tag-bg", alias("--surface-quiet") ],
  [ "--badge-tag-text", alias("--text-secondary") ],

  // User channel row tint - subtle highlight for custom/override channels, a tint of the accent.
  [ "--user-channel-tint", tint("--interactive-primary", 6, 12) ],
  [ "--user-channel-tint-hover", tint("--interactive-primary", 12, 20) ],

  // Table colors - the wash under the pointer on a table's row.
  [ "--table-row-hover", neutralPair(0.958, 0.265) ],

  // Shadow colors - the shade a raised surface casts and the lifted row's, which a dark surface needs stronger to read. Each rule keeps its own geometry.
  [ "--shadow-raised", pair(shade(0, 0.15), shade(0, 0.15)) ],
  [ "--shadow-lift", pair(shade(0, 0.22), shade(0, 0.6)) ],

  /* A card's ring draws a hairline under a near shade that grounds the box and a far shade that lifts it, each stronger on the dark surfaces. A floating surface
   * draws its hairline only where it draws opaque, over its own near and far shades, and its glass draws its rim and its edge line in the hairline's place. The
   * chosen segment of a segmented control and a switch's knob each cast a shade of their own.
   */
  [ "--shadow-card-near", pair(shade(0, 0.04), shade(0, 0.3)) ],
  [ "--shadow-card-far", pair(shade(0, 0.04), shade(0, 0.2)) ],
  [ "--shadow-float-near", pair(shade(0, 0.06), shade(0, 0.3)) ],
  [ "--shadow-float-far", pair(shade(0, 0.14), shade(0, 0.5)) ],
  [ "--shadow-segment", pair(shade(0, 0.14), shade(0, 0.5)) ],
  [ "--shadow-knob", pair(shade(0, 0.3), shade(0, 0.3)) ],

  // Dark surface, text, and scrollbar colors that back the log viewer, which stays dark in every mode, so each holds one value.
  [ "--dark-surface-bg", { color: neutral(0.2), kind: "fixed" } ],
  [ "--dark-text-primary", { color: WHITE, kind: "fixed" } ],
  [ "--dark-text-muted", { color: neutral(0.66), kind: "fixed" } ],
  [ "--dark-text-error", { color: color(0.7, 0.18, STATUS_HUES.danger), kind: "fixed" } ],
  [ "--dark-text-warn", { color: color(0.88, 0.1, STATUS_HUES.warning), kind: "fixed" } ],
  [ "--dark-text-debug", { color: color(0.8, 0.1, STATUS_HUES.success), kind: "fixed" } ],
  [ "--dark-scrollbar-thumb", { color: neutral(0.42), kind: "fixed" } ]
]);

/**
 * The token the page draws its background in, which the body's rule reads and whose color an installed app's window takes in each mode.
 */
export const PAGE_BACKGROUND_TOKEN = "--surface-sunken";

/**
 * Resolves a color token to its OKLCH color in a mode: an alias through the token it reads in that mode, and a tint as the color it shades at the tint's
 * strength.
 * @param name - The token's name.
 * @param mode - The mode.
 * @returns The color, with an alpha where it is translucent.
 * @throws An Error naming the token when the palette has no token of that name.
 */
export function resolveThemeColor(name: string, mode: ThemeMode): OklchColor {

  const token = THEME_COLORS.get(name);

  if(!token) {

    throw new Error("The theme has no color token named " + name + ".");
  }

  switch(token.kind) {

    case "alias": {

      return resolveThemeColor(token[mode], mode);
    }

    case "fixed": {

      return token.color;
    }

    case "pair": {

      return token[mode];
    }

    case "tint": {

      const base = resolveThemeColor(token.base, mode);

      return { ...base, alpha: ((base.alpha ?? 1) * token[mode]) / 100 };
    }
  }
}

/**
 * Converts a color to sRGB: OKLCH to OKLab, then to the linear channels, each clipped to the gamut, then each encoded with the sRGB transfer function. A color's
 * alpha plays no part.
 * @param color - The color.
 * @returns The red, green and blue channels, each from 0 to 1.
 */
export function oklchToSrgb({ chroma, hue, lightness }: OklchColor): [ number, number, number ] {

  const a = chroma * Math.cos((hue * Math.PI) / 180);
  const b = chroma * Math.sin((hue * Math.PI) / 180);
  const long = (lightness + (0.3963377774 * a) + (0.2158037573 * b)) ** 3;
  const medium = (lightness - (0.1055613458 * a) - (0.0638541728 * b)) ** 3;
  const short = (lightness - (0.0894841775 * a) - (1.291485548 * b)) ** 3;
  const encode = (linear: number): number => {

    const channel = Math.min(1, Math.max(0, linear));

    return (channel <= 0.0031308) ? (12.92 * channel) : ((1.055 * (channel ** (1 / 2.4))) - 0.055);
  };

  return [ encode((4.0767416621 * long) - (3.3077115913 * medium) + (0.2309699292 * short)),
    encode((-1.2684380046 * long) + (2.6097574011 * medium) - (0.3413193965 * short)), encode((-0.0041960863 * long) - (0.7034186147 * medium) + (1.707614701 * short)) ];
}

/**
 * Reads an opaque color token's sRGB color in a mode as a hex color, for the places that take a color as hex rather than as the stylesheet's token.
 * @param name - The token's name.
 * @param mode - The mode.
 * @returns The color, as #rrggbb.
 * @throws An Error naming the token when the palette has no token of that name or the token resolves translucent in the mode.
 */
export function themeColorHex(name: string, mode: ThemeMode): string {

  const color = resolveThemeColor(name, mode);

  if((color.alpha ?? 1) < 1) {

    throw new Error("The theme's color token " + name + " is translucent in " + mode + " mode, so it has no hex color of its own.");
  }

  return "#" + oklchToSrgb(color).map((channel) => Math.round(channel * 255).toString(16).padStart(2, "0")).join("");
}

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

      return (token.light === token.dark) ? "var(" + token.light + ")" : "light-dark(var(" + token.light + "), var(" + token.dark + "))";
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

/* The radius scale, smallest first: a mark, a button, a field or a segmented control, a group, a card, a dialog, a menu, a toast or the save bar, and a pill's
 * fully rounded ends. A rule that inherits its radius or draws a circle names none of these.
 */
const RADII: readonly (readonly [ string, string ])[] = [

  [ "--radius-sm", "6px" ],
  [ "--radius-md", "8px" ],
  [ "--radius-lg", "10px" ],
  [ "--radius-xl", "12px" ],
  [ "--radius-card", "14px" ],
  [ "--radius-dialog", "18px" ],
  [ "--radius-pill", "999px" ]
];

/* The type scale, smallest first, in rem, so each step follows the size a person sets for their browser, which the root keeps: marks and badges, hints and mono
 * text, controls, list rows, body text, section and dialog titles, and a tab's title.
 */
const TYPE_SCALE: readonly (readonly [ string, string ])[] = [

  [ "--type-mark", "0.6875rem" ],
  [ "--type-hint", "0.75rem" ],
  [ "--type-control", "0.8125rem" ],
  [ "--type-row", "0.875rem" ],
  [ "--type-body", "0.9375rem" ],
  [ "--type-title", "1.0625rem" ],
  [ "--type-page", "1.75rem" ]
];

/**
 * Generates CSS custom property definitions for the theme system: one :root block declaring every token for light and dark mode, the colors followed by the mono
 * stack and the radius and type scales, and one rule for each forced mode, which sets the root's color-scheme alone.
 * @returns CSS string with the :root variables and the forced mode rules.
 */
export function generateThemeStyles(): string {

  return [

    ":root {",

    // The page draws in light and dark mode, following the operating system until a forced mode below sets one.
    "  color-scheme: light dark;",
    ...Array.from(THEME_COLORS.entries()).map(([ name, token ]) => "  " + name + ": " + formatToken(token) + ";"),

    // The one mono stack, for code, keys and paths.
    "  --font-mono: ui-monospace, \"SF Mono\", Menlo, monospace;",
    ...[ ...RADII, ...TYPE_SCALE ].map(([ name, value ]) => "  " + name + ": " + value + ";"),
    "}",

    // A forced mode sets the color-scheme every light-dark() token resolves against.
    ...THEME_CHOICE.modes.map((mode) => ":root[" + THEME_CHOICE.attribute + "=\"" + mode + "\"] { color-scheme: " + mode + "; }")
  ].join("\n");
}
