/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * theme.test.ts: Unit tests for the theme system in theme.ts. The exports are generateThemeStyles (the CSS string declaring every token once for light and dark mode),
 * THEME_COLORS (the model each color token derives from), THEME_CHOICE (the theme choice a browser keeps), getStreamHealthColorVars (map of health states to CSS
 * variable references), and getLogLevelColorVars (map of log levels to CSS variable references). The tests verify the structural guarantees - that every
 * documented token is present and declared once as a light-dark() pair, a tint or an alias, that a forced mode sets color-scheme alone, that each stream row tint
 * mixes its own health indicator, that each text pair reads at its contrast floor in each mode, and that the helper maps return the documented set of keys
 * mapping to var(--*) references that resolve at render time.
 */
import { THEME_CHOICE, THEME_COLORS, generateThemeStyles, getLogLevelColorVars, getStreamHealthColorVars } from "./theme.ts";
import { describe, test } from "node:test";
import { BADGE_VARIANTS } from "./components.ts";
import type { OklchColor } from "./theme.ts";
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
 * Resolves a color token to its OKLCH color in one mode, following an alias to the token it reads.
 * @param name - The token's name.
 * @param mode - The mode.
 * @returns The color.
 */
function resolveColor(name: string, mode: "dark" | "light"): OklchColor {

  const token = THEME_COLORS.get(name);

  assert.ok(token, "the theme defines " + name);

  switch(token.kind) {

    case "alias": {

      return resolveColor(token.token, mode);
    }

    case "fixed": {

      return token.color;
    }

    case "pair": {

      return token[mode];
    }

    case "tint": {

      throw new Error(name + " is a translucent tint, which has no solid color to measure.");
    }
  }
}

/**
 * Computes a color's WCAG 2 relative luminance: OKLCH to OKLab, then to linear sRGB with each channel clipped to the gamut, then the channels' weighted sum.
 * @param color - The color.
 * @returns The relative luminance, from 0 to 1.
 */
function relativeLuminance({ chroma, hue, lightness }: OklchColor): number {

  const a = chroma * Math.cos((hue * Math.PI) / 180);
  const b = chroma * Math.sin((hue * Math.PI) / 180);
  const long = (lightness + (0.3963377774 * a) + (0.2158037573 * b)) ** 3;
  const medium = (lightness - (0.1055613458 * a) - (0.0638541728 * b)) ** 3;
  const short = (lightness - (0.0894841775 * a) - (1.291485548 * b)) ** 3;
  const clip = (channel: number): number => Math.min(1, Math.max(0, channel));
  const red = clip((4.0767416621 * long) - (3.3077115913 * medium) + (0.2309699292 * short));
  const green = clip((-1.2684380046 * long) + (2.6097574011 * medium) - (0.3413193965 * short));
  const blue = clip((-0.0041960863 * long) - (0.7034186147 * medium) + (1.707614701 * short));

  return (0.2126 * red) + (0.7152 * green) + (0.0722 * blue);
}

/**
 * Computes the WCAG 2 contrast ratio of a text token on a background token in one mode.
 * @param foreground - The text token.
 * @param background - The background token.
 * @param mode - The mode.
 * @returns The contrast ratio, from 1 to 21.
 */
function contrastRatio(foreground: string, background: string, mode: "dark" | "light"): number {

  const [ lighter = 0, darker = 0 ] = [ relativeLuminance(resolveColor(foreground, mode)), relativeLuminance(resolveColor(background, mode)) ].toSorted((x, y) => y - x);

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
      "--surface-code",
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

    // The stream-* tokens are consumed by getStreamHealthColorVars and rendered via the .status-* indicator classes. Both must agree on the set of states.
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

    // Each status group has bg, border, and text variants.
    const groups = [ "success", "warning", "error", "info" ];
    const variants = [ "bg", "border", "text" ];

    for(const group of groups) {

      for(const variant of variants) {

        const token = "--status-" + group + "-" + variant;

        assert.match(css, new RegExp(token + ":"), "expected status token " + token + " to be declared");
      }
    }
  });

  test("declares each token once, its light and dark values together in one light-dark() pair", () => {

    // A token declared twice would let a later declaration silently replace its value, and a token outside the model would carry no contrast or mode guarantee, so
    // the block declares exactly the model's colors followed by the font and radius tokens, each once.
    const names = readRootDeclarations(generateThemeStyles()).map(({ name }) => name);

    assert.deepEqual(names, [ ...THEME_COLORS.keys(), "--font-mono", "--radius-sm", "--radius-md", "--radius-lg", "--radius-xl" ],
      "each token is declared once, in order");

    for(const token of [ "--surface-page", "--text-primary", "--stream-healthy" ]) {

      assert.match(generateThemeStyles(), new RegExp(token + ": light-dark\\(oklch\\([^)]+\\), oklch\\([^)]+\\)\\);"), token + " pairs its light and dark values");
    }
  });

  test("every color token is a light-dark() pair, a color-mix() tint or a var() alias, and the log viewer's tokens hold one color in every mode", () => {

    /* A color declared as a single value would hold whatever the mode, so it would read wrongly in one of them. The log viewer is the exception: its surface stays
     * dark whichever mode the page is in, so each of its --dark-* tokens holds one plain color.
     */
    const declarations = readRootDeclarations(generateThemeStyles()).filter(({ name }) => (name !== "--font-mono") && !name.startsWith("--radius-"));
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
     * health indicator, and the user channel tints and the focus ring shade the accent. The tints are read from the model, so a tint added later is covered, and
     * the bases are listed here, because which token a tint shades is the guarantee.
     */
    const bases: Record<string, string> = {

      "--border-focus": "--interactive-primary",
      "--stream-tint-buffering": "--stream-buffering",
      "--stream-tint-error": "--stream-error",
      "--stream-tint-recovering": "--stream-recovering",
      "--stream-tint-stalled": "--stream-stalled",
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

    assert.match(css, /--badge-tag-bg: var\(--surface-elevated\);/, "the tag background is the elevated surface");
    assert.match(css, /--badge-tag-text: var\(--text-secondary\);/, "the tag text is the secondary text color");
  });

  test("each text pair reads at its contrast floor in each mode", () => {

    /* WCAG 2 contrast, computed from the model's own OKLCH numbers through linear sRGB with each channel clipped to the gamut, so the figures are the ones the
     * emitted stylesheet draws. The inverse text sits on every interactive fill and its hover, and the body and heading text on the page and the elevated
     * surface, each at 4.5:1; the muted text, which carries only hints and counts, on the page at 3:1.
     */
    const fills = Array.from(THEME_COLORS.keys()).filter((name) => name.startsWith("--interactive-"));
    const texts = [ "--text-primary", "--text-secondary", "--text-heading", "--text-heading-secondary" ];
    const surfaces = [ "--surface-page", "--surface-elevated" ];
    const pairs = [
      ...fills.map((fill) => ({ background: fill, floor: 4.5, foreground: "--text-inverse" })),
      ...texts.flatMap((foreground) => surfaces.map((background) => ({ background, floor: 4.5, foreground }))),
      { background: "--surface-page", floor: 3, foreground: "--text-muted" }
    ];

    assert.ok(fills.length > 10, "the interactive fills and their hovers are read from the model");

    for(const mode of [ "light", "dark" ] as const) {

      for(const { background, floor, foreground } of pairs) {

        const ratio = contrastRatio(foreground, background, mode);

        assert.ok(ratio >= floor, foreground + " on " + background + " in " + mode + " mode reads " + ratio.toFixed(2) + ":1, under " + String(floor) + ":1");
      }
    }
  });

  test("produces stable output across two calls", () => {

    // Boundary: the function is pure - two calls must produce byte-identical output. Locking this prevents a future change from accidentally including
    // non-deterministic content (e.g., timestamps, random IDs).
    assert.equal(generateThemeStyles(), generateThemeStyles(), "two calls should return identical CSS");
  });

  test("contains balanced braces (every { has a matching })", () => {

    // Negative test: a CSS string with unbalanced braces would break the page. We count open/close braces as a sanity check on string assembly.
    const css = generateThemeStyles();
    const opens = (css.match(/\{/g) ?? []).length;
    const closes = (css.match(/\}/g) ?? []).length;

    assert.equal(opens, closes, "open and close braces must balance");
  });
});

describe("getStreamHealthColorVars", () => {

  test("returns the documented set of health states as keys", () => {

    // The exact set of keys is asserted here as a documented API contract, so any addition or removal is a deliberate, visible change.
    const vars = getStreamHealthColorVars();
    const keys = Object.keys(vars).sort();

    assert.deepEqual(keys, [ "buffering", "error", "healthy", "recovering", "stalled" ], "keys should be the five health states");
  });

  test("each value is a var(--stream-*) CSS reference", () => {

    // Every value must be a var() reference so callers can pass the string directly into a style attribute and the browser resolves it at render time.
    const vars = getStreamHealthColorVars();

    for(const [ key, value ] of Object.entries(vars)) {

      assert.match(value, /^var\(--stream-/, "value for " + key + " should start with var(--stream-");
      assert.match(value, /\)$/, "value for " + key + " should end with )");
    }
  });

  test("each key maps to its same-named --stream-* variable", () => {

    // Locks the documented contract: getStreamHealthColorVars().healthy === "var(--stream-healthy)".
    const vars = getStreamHealthColorVars();

    assert.equal(vars["buffering"], "var(--stream-buffering)");
    assert.equal(vars["error"], "var(--stream-error)");
    assert.equal(vars["healthy"], "var(--stream-healthy)");
    assert.equal(vars["recovering"], "var(--stream-recovering)");
    assert.equal(vars["stalled"], "var(--stream-stalled)");
  });

  test("returns a fresh object on each call (no shared reference mutation)", () => {

    // Boundary: callers may add properties to the returned object; doing so should not affect subsequent calls. Verifies the function builds a new object each
    // time rather than memoizing.
    const a = getStreamHealthColorVars();

    a["healthy"] = "MUTATED";

    const b = getStreamHealthColorVars();

    assert.equal(b["healthy"], "var(--stream-healthy)", "mutating one return must not affect the next call");
  });
});

describe("getLogLevelColorVars", () => {

  test("returns the documented set of log levels plus a default fallback as keys", () => {

    const vars = getLogLevelColorVars();
    const keys = Object.keys(vars).sort();

    assert.deepEqual(keys, [ "default", "error", "warn" ], "keys should be the three log levels");
  });

  test("each value is a var(--*) CSS reference", () => {

    const vars = getLogLevelColorVars();

    for(const [ key, value ] of Object.entries(vars)) {

      assert.match(value, /^var\(--/, "value for " + key + " should start with var(--");
      assert.match(value, /\)$/, "value for " + key + " should end with )");
    }
  });

  test("default maps to the secondary text color so non-error/warn entries inherit the body color", () => {

    // The default level routes to the secondary dark-text token because the logs panel renders against a dark surface in every mode.
    const vars = getLogLevelColorVars();

    assert.equal(vars["default"], "var(--dark-text-secondary)");
  });

  test("error and warn route to their dark-mode log color tokens", () => {

    const vars = getLogLevelColorVars();

    assert.equal(vars["error"], "var(--dark-text-error)");
    assert.equal(vars["warn"], "var(--dark-text-warn)");
  });

  test("returns a fresh object on each call", () => {

    const a = getLogLevelColorVars();

    a["error"] = "MUTATED";

    const b = getLogLevelColorVars();

    assert.equal(b["error"], "var(--dark-text-error)", "mutating one return must not affect the next call");
  });
});
