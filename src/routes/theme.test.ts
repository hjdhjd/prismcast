/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.test.ts: Unit tests for the theme system in theme.ts and theme.shared.ts. The exports are generateThemeStyles (the CSS string declaring every token once
 * for light and dark mode), THEME_COLORS (the model each color token derives from) and THEME_CHOICE (the theme choice a browser keeps). The tests verify the
 * structural guarantees - that every documented token is present and declared once as a light-dark() pair, a tint or an alias, that a forced mode sets
 * color-scheme alone, that each stream row tint mixes its own health indicator, and that each text pair reads at its contrast floor in each mode.
 */
import { THEME_COLORS, generateThemeStyles } from "./theme.ts";
import { describe, test } from "node:test";
import { BADGE_VARIANTS } from "./components.shared.ts";
import type { OklchColor } from "./theme.ts";
import { THEME_CHOICE } from "./theme.shared.ts";
import assert from "node:assert/strict";

/**
 * Reads every custom property the :root block declares, in order, with its value.
 * @param css - The generated CSS.
 * @returns Each declaration as a name and its value, in the order the block declares them.
 */
function readRootDeclarations(css: string): { name: string; value: string }[] {

  const block = css.slice(css.indexOf(":root {"), css.indexOf("\n}"));

  return Array.from(block.matchAll(/^ {2}(--[a-z0-9-]+): (.+);$/gm), ([ , name = "", value = "" ]) => ({ name, value }));
}

/**
 * Resolves a color token to its OKLCH color in one mode, following an alias to the token it reads in that mode, and reading a tint as the color it shades at the
 * tint's strength.
 * @param name - The token's name.
 * @param mode - The mode.
 * @returns The color, with an alpha where it is translucent.
 */
function resolveColor(name: string, mode: "dark" | "light"): OklchColor {

  const token = THEME_COLORS.get(name);

  assert.ok(token, "the theme defines " + name);

  switch(token.kind) {

    case "alias": {

      return resolveColor(token[mode], mode);
    }

    case "fixed": {

      return token.color;
    }

    case "pair": {

      return token[mode];
    }

    case "tint": {

      const base = resolveColor(token.base, mode);

      return { ...base, alpha: ((base.alpha ?? 1) * token[mode]) / 100 };
    }
  }
}

/**
 * Converts a color to linear sRGB: OKLCH to OKLab, then to the three linear channels, each clipped to the gamut.
 * @param color - The color.
 * @returns The red, green and blue channels, from 0 to 1.
 */
function linearRgb({ chroma, hue, lightness }: OklchColor): number[] {

  const a = chroma * Math.cos((hue * Math.PI) / 180);
  const b = chroma * Math.sin((hue * Math.PI) / 180);
  const long = (lightness + (0.3963377774 * a) + (0.2158037573 * b)) ** 3;
  const medium = (lightness - (0.1055613458 * a) - (0.0638541728 * b)) ** 3;
  const short = (lightness - (0.0894841775 * a) - (1.291485548 * b)) ** 3;
  const clip = (channel: number): number => Math.min(1, Math.max(0, channel));

  return [ clip((4.0767416621 * long) - (3.3077115913 * medium) + (0.2309699292 * short)),
    clip((-1.2684380046 * long) + (2.6097574011 * medium) - (0.3413193965 * short)), clip((-0.0041960863 * long) - (0.7034186147 * medium) + (1.707614701 * short)) ];
}

/**
 * Paints colors from the bottom up as a browser composites them, each translucent color over what lies beneath it in encoded sRGB, and computes the WCAG 2
 * relative luminance of what shows: the channels' weighted sum, read linear.
 * @param layers - The colors, the bottom one opaque.
 * @returns The relative luminance, from 0 to 1.
 */
function paintedLuminance(layers: readonly OklchColor[]): number {

  const encode = (channel: number): number => (channel <= 0.0031308) ? (12.92 * channel) : ((1.055 * (channel ** (1 / 2.4))) - 0.055);
  const decode = (channel: number): number => (channel <= 0.04045) ? (channel / 12.92) : (((channel + 0.055) / 1.055) ** 2.4);
  const shown = layers.reduce<number[]>((below, color) => {

    const alpha = color.alpha ?? 1;

    return linearRgb(color).map(encode).map((channel, index) => (alpha * channel) + ((1 - alpha) * (below[index] ?? 0)));
  }, []);
  const [ red = 0, green = 0, blue = 0 ] = shown.map(decode);

  return (0.2126 * red) + (0.7152 * green) + (0.0722 * blue);
}

/**
 * Computes the WCAG 2 contrast ratio of a text token on a background token in one mode, a translucent background read over the surfaces it lies on.
 * @param foreground - The text token.
 * @param background - The background token.
 * @param mode - The mode.
 * @param under - The surfaces beneath a translucent background, the bottom one first.
 * @returns The contrast ratio, from 1 to 21.
 */
function contrastRatio(foreground: string, background: string, mode: "dark" | "light", under: readonly string[] = []): number {

  const backdrop = [ ...under, background ].map((name) => resolveColor(name, mode));
  const [ lighter = 0, darker = 0 ] = [ paintedLuminance([ ...backdrop, resolveColor(foreground, mode) ]), paintedLuminance(backdrop) ].toSorted((x, y) => y - x);

  return (lighter + 0.05) / (darker + 0.05);
}

describe("generateThemeStyles", () => {

  test("returns a non-empty CSS string", () => {

    const css = generateThemeStyles();

    assert.equal(typeof css, "string");
    assert.ok(css.length > 0, "generated CSS should be a non-empty string");
  });

  test("opens with the :root selector that declares every token", () => {

    // Every token is declared once under :root, for light and dark mode, so the page's color-scheme alone picks the mode each light-dark() pair resolves to.
    const css = generateThemeStyles();

    assert.match(css, /^:root \{/, "should open with the :root block");
  });

  test("follows the operating system's mode on :root, and each forced mode sets color-scheme alone", () => {

    /* The root declares light and dark mode, so the page follows the operating system until the theme choice forces one. A forced mode's rule sets color-scheme
     * and nothing else, because each token's light-dark() pair resolves against it, and the sheet holds no media query, whose mode no stored choice could
     * override.
     */
    const css = generateThemeStyles();
    const forced = THEME_CHOICE.modes.map((mode) => ":root[" + THEME_CHOICE.attribute + "=\"" + mode + "\"] { color-scheme: " + mode + "; }");

    assert.match(css, /^:root \{\n {2}color-scheme: light dark;$/m, "the root follows the operating system's mode");
    assert.deepEqual(css.split("\n").filter((line) => line.startsWith(":root[")), forced, "each forced mode sets color-scheme alone");
    assert.equal(css.includes("@media"), false, "no media query decides the mode");
  });

  test("declares every documented surface color token", () => {

    const css = generateThemeStyles();
    const surfaceTokens = [
      "--surface-page",
      "--surface-elevated",
      "--surface-sunken",
      "--surface-overlay",
      "--surface-hover",
      "--surface-pre"
    ];

    for(const token of surfaceTokens) {

      assert.match(css, new RegExp(token + ":"), "expected surface token " + token + " to be declared");
    }
  });

  test("declares every documented text color token", () => {

    const css = generateThemeStyles();
    const textTokens = [
      "--text-primary",
      "--text-secondary",
      "--text-muted",
      "--text-tertiary",
      "--text-disabled",
      "--text-heading",
      "--text-heading-secondary",
      "--text-inverse"
    ];

    for(const token of textTokens) {

      assert.match(css, new RegExp(token + ":"), "expected text token " + token + " to be declared");
    }
  });

  test("declares every stream health indicator color", () => {

    // The stream-* tokens color the status dots and tint the stream rows through the stylesheet's health rules, written from the theme's stream health map, so
    // the tokens and the map must agree on the set of states.
    const css = generateThemeStyles();
    const streamTokens = [
      "--stream-healthy",
      "--stream-buffering",
      "--stream-recovering",
      "--stream-stalled",
      "--stream-error"
    ];

    for(const token of streamTokens) {

      assert.match(css, new RegExp(token + ":"), "expected stream token " + token + " to be declared");
    }
  });

  test("declares every documented status feedback color group", () => {

    const css = generateThemeStyles();

    // Each status group has a background and a text color, and the error group a border, which a field marked invalid draws.
    const groups = [ "success", "warning", "error", "info" ];
    const tokens = [ ...groups.flatMap((group) => [ "bg", "text" ].map((variant) => "--status-" + group + "-" + variant)), "--status-error-border" ];

    for(const token of tokens) {

      assert.match(css, new RegExp(token + ":"), "expected status token " + token + " to be declared");
    }
  });

  test("declares each token once, its light and dark values together in one light-dark() pair", () => {

    // A token declared twice would let a later declaration silently replace its value, and a token outside the model would carry no contrast or mode guarantee, so
    // the block declares exactly the model's colors followed by the mono stack, the radius scale and the type scale, each once.
    const names = readRootDeclarations(generateThemeStyles()).map(({ name }) => name);

    assert.deepEqual(names, [ ...THEME_COLORS.keys(), "--font-mono", "--radius-sm", "--radius-md", "--radius-lg", "--radius-xl", "--radius-card", "--radius-dialog",
      "--radius-pill", "--type-mark", "--type-hint", "--type-control", "--type-row", "--type-body", "--type-title", "--type-page" ],
    "each token is declared once, in order");

    for(const token of [ "--surface-page", "--text-primary", "--stream-healthy" ]) {

      assert.match(generateThemeStyles(), new RegExp(token + ": light-dark\\(oklch\\([^)]+\\), oklch\\([^)]+\\)\\);"), token + " pairs its light and dark values");
    }
  });

  test("every color token is a light-dark() pair, a color-mix() tint or a var() alias, and the log viewer's tokens hold one color in every mode", () => {

    /* A color declared as a single value would hold whatever the mode, so it would read wrongly in one of them. The log viewer is the exception: its surface stays
     * dark whichever mode the page is in, so each of its --dark-* tokens holds one plain color. The color tokens are the model's own names, so a token of another
     * kind, a size or a font, falls outside the row.
     */
    const colors = new Set(THEME_COLORS.keys());
    const declarations = readRootDeclarations(generateThemeStyles()).filter(({ name }) => colors.has(name));
    const logViewer = declarations.filter(({ name }) => name.startsWith("--dark-"));

    assert.ok(logViewer.length > 0, "the log viewer's tokens are declared");
    assert.deepEqual(declarations.filter(({ name, value }) => !name.startsWith("--dark-") && !/^(?:light-dark|color-mix|var)\(/.test(value)), [],
      "every color token outside the log viewer's set follows the mode");
    assert.deepEqual(logViewer.filter(({ value }) => !/^oklch\([^()]+\)$/.test(value)), [], "each log viewer token holds one plain color");
  });

  test("declares font-mono for the monospace font stack", () => {

    const css = generateThemeStyles();

    assert.match(css, /--font-mono:/, "should declare --font-mono for code/log surfaces");
  });

  test("declares all radius tokens (sm, md, lg, xl)", () => {

    const css = generateThemeStyles();

    for(const size of [ "sm", "md", "lg", "xl" ]) {

      assert.match(css, new RegExp("--radius-" + size + ":"), "expected --radius-" + size + " to be declared");
    }
  });

  test("every translucent tint mixes its own base token with transparency in each mode", () => {

    /* A tint is a color-mix() of the token it shades rather than a color of its own, so it follows its base in each mode. Each stream row tint shades its own
     * health indicator, each glyph's disc its kind's own fill, and each floating bar and an open section's body the surface it sits on, while the user channel
     * tints and the accent's tint shade the accent. The tints are read from the model, so a tint added later is covered, and the bases are listed here, because
     * which token a tint shades is the guarantee.
     */
    const bases: Record<string, string> = {

      "--glyph-danger": "--interactive-danger",
      "--glyph-success": "--stream-healthy",
      "--stream-tint-buffering": "--stream-buffering",
      "--stream-tint-error": "--stream-error",
      "--stream-tint-recovering": "--stream-recovering",
      "--stream-tint-stalled": "--stream-stalled",
      "--surface-accent": "--interactive-primary",
      "--surface-bar": "--surface-sunken",
      "--surface-disclosure": "--surface-sunken",
      "--surface-save-bar": "--surface-card",
      "--surface-tab-bar": "--surface-sunken",
      "--user-channel-tint": "--interactive-primary",
      "--user-channel-tint-hover": "--interactive-primary"
    };
    const tints = Array.from(THEME_COLORS.entries()).filter(([ , token ]) => token.kind === "tint").map(([name]) => name);
    const declared = new Map(readRootDeclarations(generateThemeStyles()).map(({ name, value }) => [ name, value ]));

    assert.deepEqual(tints.toSorted(), Object.keys(bases).toSorted(), "the model's tints are the ones whose bases are listed");

    for(const tint of tints) {

      const mix = "color-mix\\(in oklch, var\\(" + (bases[tint] ?? "") + "\\) \\d+%, transparent\\)";

      assert.match(declared.get(tint) ?? "", new RegExp("^light-dark\\(" + mix + ", " + mix + "\\)$"), tint + " mixes " + String(bases[tint]) + " in each mode");
    }
  });

  test("declares each badge variant's background and text token, the tag pair reading the colors the tag pills use", () => {

    /* The stylesheet maps one rule over BADGE_VARIANTS that reads each variant's background and text tokens, so a variant missing a token would render with no
     * color. The tag pair is asserted verbatim because it carries the surface and text colors the tag pills read, rather than a hue of its own.
     */
    const css = generateThemeStyles();

    for(const variant of BADGE_VARIANTS) {

      assert.match(css, new RegExp("--badge-" + variant + "-bg:"), "the theme declares --badge-" + variant + "-bg");
      assert.match(css, new RegExp("--badge-" + variant + "-text:"), "the theme declares --badge-" + variant + "-text");
    }

    assert.match(css, /--badge-tag-bg: var\(--surface-quiet\);/, "the tag background is the quiet fill");
    assert.match(css, /--badge-tag-text: var\(--text-secondary\);/, "the tag text is the secondary text color");
  });

  test("each text pair reads at its contrast floor in each mode", () => {

    /* WCAG 2 contrast, computed from the model's own OKLCH numbers through linear sRGB with each channel clipped to the gamut, and a translucent fill composited
     * over the surface it lies on as the browser paints it, so the figures are the ones the emitted stylesheet draws. The inverse text sits on every interactive
     * fill and its hover; the body and heading text on the page, the elevated surface, a card, the floating surface of a menu, a toast or a dialog, the chosen
     * segment's text among them, and the sunken surface the frame draws the page on, and on the translucent bar and the phone's tab bar over the sunken page or a
     * card scrolling beneath them; the primary and secondary text on the quiet fill of a chip or a plain button, on a card, a floating surface or the sunken page;
     * the primary and the accent text on the accent's tint, a tinted band, button or pill on a card or a floating surface; and each status chip's text on its own
     * fill, each at 4.5:1. The muted text, which carries only hints and counts, sits on the page, a card, the sunken page and each bar at 3:1.
     */
    const fills = Array.from(THEME_COLORS.keys()).filter((name) => name.startsWith("--interactive-"));
    const texts = [ "--text-primary", "--text-secondary", "--text-heading", "--text-heading-secondary" ];
    const surfaces = [ "--surface-page", "--surface-elevated", "--surface-card", "--surface-overlay", "--surface-sunken" ];
    const bars = [ "--surface-bar", "--surface-tab-bar" ];
    const beneathBars = [ "--surface-sunken", "--surface-card" ];

    // A translucent fill is read over each surface it lies on.
    const translucent = (background: string, foregrounds: readonly string[], unders: readonly string[]): { background: string; floor: number; foreground: string;
      under: string[]; }[] => unders.flatMap((under) => foregrounds.map((foreground) => ({ background, floor: 4.5, foreground, under: [under] })));
    const pairs: { background: string; floor: number; foreground: string; under?: string[] }[] = [
      ...fills.map((fill) => ({ background: fill, floor: 4.5, foreground: "--text-inverse" })),
      ...texts.flatMap((foreground) => surfaces.map((background) => ({ background, floor: 4.5, foreground }))),
      ...translucent("--surface-quiet", [ "--text-primary", "--text-secondary" ], [ "--surface-card", "--surface-overlay", "--surface-sunken" ]),
      ...translucent("--surface-accent", [ "--text-primary", "--interactive-primary" ], [ "--surface-card", "--surface-overlay" ]),
      ...bars.flatMap((bar) => translucent(bar, texts, beneathBars)),
      ...[ "success", "warning", "error" ].map((kind) => ({ background: "--status-" + kind + "-bg", floor: 4.5, foreground: "--status-" + kind + "-text" })),
      ...[ "--surface-page", "--surface-card", "--surface-sunken" ].map((background) => ({ background, floor: 3, foreground: "--text-muted" })),
      ...bars.flatMap((background) => beneathBars.map((under) => ({ background, floor: 3, foreground: "--text-muted", under: [under] })))
    ];

    assert.ok(fills.length > 4, "the interactive fills and their hovers are read from the model");

    for(const mode of [ "light", "dark" ] as const) {

      for(const { background, floor, foreground, under = [] } of pairs) {

        const ratio = contrastRatio(foreground, background, mode, under);

        assert.ok(ratio >= floor, foreground + " on " + background + [ "", ...under ].join(" over ") + " in " + mode + " mode reads " + ratio.toFixed(2) + ":1, under " +
          String(floor) + ":1");
      }
    }
  });

  test("produces stable output across two calls", () => {

    // Boundary: the function is pure - two calls must produce byte-identical output. Locking this prevents a future change from accidentally including
    // non-deterministic content (e.g., timestamps, random IDs).
    assert.equal(generateThemeStyles(), generateThemeStyles(), "two calls should return identical CSS");
  });
});
