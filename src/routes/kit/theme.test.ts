/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.test.ts: Unit tests for the theme system in theme.ts and theme.shared.ts. The exports are generateThemeStyles (the CSS string declaring every token once
 * for light and dark mode), THEME_COLORS (the model each color token derives from) and THEME_CHOICE (the theme choice a browser keeps). The tests verify the
 * structural guarantees - that every documented token is present and declared once as a light-dark() pair, a tint or an alias, that a forced mode sets
 * color-scheme alone, that each stream row tint mixes its own health indicator, and that each text pair reads at its contrast floor in each mode, computed
 * through the palette's own conversion, resolveThemeColor and oklchToSrgb.
 */

import { THEME_COLORS, generateThemeStyles, oklchToSrgb, resolveThemeColor } from "./theme.ts";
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
 * Paints colors from the bottom up as a browser composites them, each translucent color over what lies beneath it in encoded sRGB, and computes the WCAG 2
 * relative luminance of what shows: the channels' weighted sum, read linear.
 * @param layers - The colors, the bottom one opaque.
 * @returns The relative luminance, from 0 to 1.
 */
function paintedLuminance(layers: readonly OklchColor[]): number {

  const decode = (channel: number): number => (channel <= 0.04045) ? (channel / 12.92) : (((channel + 0.055) / 1.055) ** 2.4);
  const shown = layers.reduce<number[]>((below, color) => {

    const alpha = color.alpha ?? 1;

    return oklchToSrgb(color).map((channel, index) => (alpha * channel) + ((1 - alpha) * (below[index] ?? 0)));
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

  const backdrop = [ ...under, background ].map((name) => resolveThemeColor(name, mode));
  const [ lighter = 0, darker = 0 ] = [ paintedLuminance([ ...backdrop, resolveThemeColor(foreground, mode) ]), paintedLuminance(backdrop) ]
    .toSorted((x, y) => y - x);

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
      "--text-inverse",
      "--text-accent",
      "--text-danger"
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
    const groups = [ "success", "warning", "attention", "error", "info" ];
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
     * health indicator, each glyph's disc its kind's own fill, and an open section's body the surface it sits on, while the user channel tints and the accent's
     * tint shade the accent. The tints are read from the model, so a tint added later is covered, and the bases are listed here, because which token a tint
     * shades is the guarantee.
     */
    const bases: Record<string, string> = {

      "--glyph-danger": "--interactive-danger",
      "--glyph-success": "--stream-healthy",
      "--stream-tint-buffering": "--stream-buffering",
      "--stream-tint-error": "--stream-error",
      "--stream-tint-recovering": "--stream-recovering",
      "--stream-tint-stalled": "--stream-stalled",
      "--surface-accent": "--interactive-primary",
      "--surface-disclosure": "--surface-sunken",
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
     * over the surfaces it lies on as the browser paints it, so the figures are the ones the emitted stylesheet draws. The inverse text sits on every interactive
     * fill and its hover and on the healthy indicator's fill, a finished step's mark; the body and heading text on the page, the elevated surface, a card, the
     * floating surface of a dialog, which a menu and a toast draw on under a preference for more contrast or less transparency and while Logs shows, the chosen
     * segment's text among them, and the sunken surface the frame draws the page on; the primary and secondary text on the quiet fill of a chip or a plain
     * button, on a card, a floating surface or the sunken page; the primary and the accent's text on the accent's tint, a tinted band, button or pill on a card
     * or a floating surface; and each status chip's text on its own fill and the attention block's, which the top bar's login badge and restart chip draw, each at 4.5:1.
     *
     * Each glass fill is read over the sunken page and a card scrolling beneath it, and the dense fill of a menu and a toast over a dialog too, since each can
     * stand above one: the body and heading text on each fill, the primary text on the quiet fill of a hovered item, a chip or a plain button over each fill, the
     * accent label on the selected tab's lozenge over the tab bar's fill and over the floating surface the capsule draws opaque, a toast's action, the accent on
     * the accent's tint, over the dense fill, a menu's danger item on the dense fill, Discard Changes in the accent on the save bar's fill, and the Update chip's
     * accent on the accent's tint over the top bar's fill, each at 4.5:1. The muted text, which carries only hints and counts, sits on the page, a card, the
     * floating surface a menu draws opaque, the sunken page and each glass fill at 3:1.
     *
     * Every text and icon read in a hue reads that hue's text or icon color, each over every stack it stands on, written out below: the accent's and the
     * danger's text colors over the stacks their text stands on at 4.5:1, at rest and under the hover wash, and over the stacks their icons stand on at 3:1; the
     * healthy and the needs-attention icon colors over their icons' stacks at 3:1; and the status text colors over the stacks a status word stands on, a menu
     * drawn opaque among them, at 4.5:1, and over the glyph discs a toast's mark and the Overview's healthy glyph stand on at 3:1.
     */
    interface ContrastPair {

      readonly background: string;
      readonly floor: number;
      readonly foreground: string;
      readonly under?: readonly string[];
    }

    const fills = Array.from(THEME_COLORS.keys()).filter((name) => name.startsWith("--interactive-"));
    const texts = [ "--text-primary", "--text-secondary", "--text-heading", "--text-heading-secondary" ];
    const surfaces = [ "--surface-page", "--surface-elevated", "--surface-card", "--surface-overlay", "--surface-sunken" ];
    const beneathGlass = [ "--surface-sunken", "--surface-card" ];
    const beneathDense = [ ...beneathGlass, "--surface-overlay" ];
    const glass = new Map([ [ "--glass-fill", beneathGlass ], [ "--glass-fill-bar", beneathGlass ], [ "--glass-fill-dense", beneathDense ] ]);

    // The stacks a translucent background lies on, each the bottom one first: each surface alone, or each surface a glass fill lies on under that fill.
    const each = (names: readonly string[]): string[][] => names.map((name) => [name]);
    const through = (fill: string): string[][] => (glass.get(fill) ?? []).map((surface) => [ surface, fill ]);

    // A translucent background is read over each stack it lies on.
    const translucent = (background: string, foregrounds: readonly string[], unders: readonly (readonly string[])[], floor = 4.5): ContrastPair[] => unders.flatMap(
      (under) => foregrounds.map((foreground) => ({ background, floor, foreground, under })));

    /* The surfaces and fills a colored text or icon stands on: the sunken page, a card, a dialog's floating surface, a held row's elevated surface, a hovered
     * table row, a customized row's tint and its hover, a ranked row's hover, an open section's body, the hover wash, the accent's tint, the glass fills and the
     * selected tab's lozenge.
     */
    const [ page, card, dialog, held ] = [ "--surface-sunken", "--surface-card", "--surface-overlay", "--surface-elevated" ];
    const [ tableHover, userTint, userTintHover, rankedHover, disclosure ] = [ "--table-row-hover", "--user-channel-tint", "--user-channel-tint-hover",
      "--surface-hover", "--surface-disclosure" ];
    const [ wash, accentTint ] = [ "--surface-quiet", "--surface-accent" ];
    const [ dense, glassFill, barFill, lozenge ] = [ "--glass-fill-dense", "--glass-fill", "--glass-fill-bar", "--glass-pill" ];

    // Each stack a colored text or icon stands on, bottom first, its top the background it is read on, by the kind of foreground that stands there.
    const stacks = {

      accentIcon: [ [ tableHover, wash ], [ card, userTintHover, wash ], [ rankedHover, wash ], [ dialog, wash ], [ held, wash ], [ card, wash ],
        [ rankedHover, accentTint, wash ], [ dialog, accentTint, wash ], [ held, accentTint, wash ], [ rankedHover, accentTint ], [ page, glassFill, lozenge ],
        [ card, glassFill, lozenge ], [ dialog, lozenge ] ],
      accentText: [ [page], [card], [dialog], [held], [rankedHover], [tableHover], [ card, userTint ], [ card, userTintHover ], [ page, accentTint ],
        [ card, accentTint ], [ dialog, accentTint ], [ page, accentTint, wash ], [ card, accentTint, wash ], [ dialog, accentTint, wash ],
        [ page, dense, accentTint, wash ], [ card, dense, accentTint, wash ], [ dialog, dense, accentTint, wash ], [ card, userTint, dense, accentTint, wash ],
        [ page, glassFill, wash ], [ card, glassFill, wash ], [ card, disclosure, glassFill, wash ], [ "--status-info-bg", glassFill, wash ],
        [ "--status-error-bg", glassFill, wash ], [ dialog, wash ], [ card, wash ], [ page, wash ], [ card, disclosure, wash ], [ page, barFill, accentTint, wash ],
        [ card, barFill, accentTint, wash ], [ page, glassFill, lozenge ], [ card, glassFill, lozenge ], [ dialog, lozenge ], [ page, dense ], [ card, dense ] ],
      attentionIcon: [ [card], [dialog], [held], [tableHover], [rankedHover], [ card, userTintHover ], [ tableHover, wash ], [ card, userTintHover, wash ],
        [ rankedHover, wash ], [ dialog, wash ] ],
      dangerIcon: [ [ tableHover, wash ], [ card, userTintHover, wash ], [ dialog, wash ] ],
      dangerText: [ [page], [card], [dialog], [held], [ dialog, wash ], [ held, wash ], [ page, dense ], [ card, dense ], [ card, userTint, dense ],
        [ page, dense, wash ], [ card, dense, wash ], [ card, userTint, dense, wash ], [ dialog, dense, wash ] ],
      errorDisc: [ [ dialog, "--glyph-danger" ], ...beneathDense.map((surface) => [ surface, dense, "--glyph-danger" ]) ],
      healthyIcon: [ [card], [tableHover], [ tableHover, wash ], [ card, userTintHover, wash ], [ rankedHover, wash ] ],
      statusWords: [ [dialog], [ card, wash ], [ card, wash, wash ], [ page, dense ], [ card, dense ], [ card, userTint, dense ], [ card, userTint, dense, wash ] ],
      successDisc: [ [ page, "--glyph-success" ], [ dialog, "--glyph-success" ], ...beneathDense.map((surface) => [ surface, dense, "--glyph-success" ]) ]
    };

    // A foreground is read over each stack of a list, the stack's top the background and the rest the surfaces beneath it.
    const over = (foreground: string, list: readonly (readonly string[])[], floor: number): ContrastPair[] => list.map((stack) => ({ background: stack.at(-1) ?? "",
      floor, foreground, under: stack.slice(0, -1) }));
    const pairs: ContrastPair[] = [
      ...fills.map((fill) => ({ background: fill, floor: 4.5, foreground: "--text-inverse" })),
      { background: "--stream-healthy", floor: 4.5, foreground: "--text-inverse" },
      ...texts.flatMap((foreground) => surfaces.map((background) => ({ background, floor: 4.5, foreground }))),
      ...translucent("--surface-quiet", [ "--text-primary", "--text-secondary" ], each([ "--surface-card", "--surface-overlay", "--surface-sunken" ])),
      ...translucent("--surface-accent", [ "--text-primary", "--text-accent" ], each([ "--surface-card", "--surface-overlay" ])),
      ...[ "success", "warning", "attention", "error", "info" ].map((kind) => ({ background: "--status-" + kind + "-bg", floor: 4.5, foreground: "--status-" + kind +
        "-text" })),
      ...[ "--surface-page", "--surface-card", "--surface-overlay", "--surface-sunken" ].map((background) => ({ background, floor: 3, foreground: "--text-muted" })),
      ...Array.from(glass.entries()).flatMap(([ fill, beneath ]) => [ ...translucent(fill, texts, each(beneath)),
        ...translucent(fill, ["--text-muted"], each(beneath), 3), ...translucent("--surface-quiet", ["--text-primary"], through(fill)) ]),
      ...translucent("--glass-pill", ["--text-accent"], through("--glass-fill")),
      ...translucent("--glass-pill", ["--text-accent"], each(["--surface-overlay"])),
      ...translucent("--surface-accent", ["--text-accent"], through("--glass-fill-dense")),
      ...translucent("--glass-fill-dense", ["--text-danger"], each(beneathDense)),
      ...translucent("--glass-fill", ["--text-accent"], each(beneathGlass)),
      ...translucent("--surface-accent", ["--text-accent"], through("--glass-fill-bar")),
      ...over("--text-accent", stacks.accentText, 4.5), ...over("--text-accent", stacks.accentIcon, 3),
      ...over("--text-danger", stacks.dangerText, 4.5), ...over("--text-danger", stacks.dangerIcon, 3),
      ...over("--icon-healthy", stacks.healthyIcon, 3), ...over("--icon-attention", stacks.attentionIcon, 3),
      ...[ "--status-success-text", "--status-error-text" ].flatMap((foreground) => over(foreground, stacks.statusWords, 4.5)),
      ...over("--status-success-text", stacks.successDisc, 3), ...over("--status-error-text", stacks.errorDisc, 3)
    ];

    assert.ok(fills.length > 3, "the interactive fills and their hovers are read from the model");

    for(const mode of [ "light", "dark" ] as const) {

      for(const { background, floor, foreground, under = [] } of pairs) {

        const ratio = contrastRatio(foreground, background, mode, under);

        assert.ok(ratio >= floor, foreground + " on " + background + [ "", ...under.toReversed() ].join(" over ") + " in " + mode + " mode reads " + ratio.toFixed(2) +
          ":1, under " + String(floor) + ":1");
      }
    }
  });

  test("produces stable output across two calls", () => {

    // Boundary: the function is pure - two calls must produce byte-identical output. Locking this prevents a future change from accidentally including
    // non-deterministic content (e.g., timestamps, random IDs).
    assert.equal(generateThemeStyles(), generateThemeStyles(), "two calls should return identical CSS");
  });
});
