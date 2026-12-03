/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sheets.test.ts: Unit tests for the stylesheet composer in sheets.ts. Each page's composed sheet is read by its blocks, through the test suites' one block
 * reader: every rule of a layer outside the theme is held to coloring through the theme's tokens, each sheet's braces to balancing, the names its selectors
 * read to the markup and the page scripts that write them, and every rule that turns text selection off to the prefixed form beside the plain one.
 */
import { LAYERS, SHEETS } from "./sheets.ts";
import { describe, test } from "node:test";
import { readFileSync, readdirSync } from "node:fs";
import type { Layer } from "./sheets.ts";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { readStylesheetBlocks } from "../../testing.helpers.ts";

// The layer the sweep leaves out: the theme, which holds the color values the tokens name.
const UNSWEPT: readonly Layer[] = ["theme"];

// The source root, under which every module of the markup and the page scripts stands.
const SOURCE = fileURLToPath(new URL("../../", import.meta.url));

/**
 * Reads a composed sheet's layer blocks: each block's name and the rules it holds.
 * @param text - The sheet's text.
 * @returns Each layer's rules, by the layer's name.
 */
function readLayers(text: string): Map<string, string> {

  return new Map(readStylesheetBlocks(text).blocks.filter(({ parent, prelude }) => (parent === "") && /^@layer [a-z-]+$/.test(prelude))
    .map(({ body, prelude }) => [ prelude.slice("@layer ".length), body ]));
}

/* Every selector the composed sheets write, each the prelude of a block that is no at-rule and no keyframe of an animation, with its quoted attribute values set
 * aside so a period inside one reads as no class.
 */
const SELECTORS = Object.values(SHEETS).flatMap(({ text }) => readStylesheetBlocks(text).blocks).filter(({ parent, prelude }) => !prelude.startsWith("@") &&
  !parent.startsWith("@keyframes")).map(({ prelude }) => prelude.replaceAll(/"[^"]*"|'[^']*'/g, "\"\""));

// The classes and the attributes the selectors name.
const CLASSES = new Set(SELECTORS.flatMap((selector) => Array.from(selector.matchAll(/\.(-?[_a-zA-Z][\w-]*)/g), ([ , name = "" ]) => name)));
const ATTRIBUTES = new Set(SELECTORS.flatMap((selector) => Array.from(selector.matchAll(/\[\s*([\w-]+)/g), ([ , name = "" ]) => name)));

/* The source of the markup and the page scripts: every module under the source root but the style modules and the theme, which write the rules, the ESLint
 * rules, the declarations of types alone, and the tests and test doubles, which write none of the page.
 */
const WRITERS = readdirSync(SOURCE, { encoding: "utf8", recursive: true }).filter((file) => file.endsWith(".ts") && !file.endsWith(".test.ts") &&
  !file.endsWith(".d.ts") && !file.includes(".helpers.") && (file !== path.join("routes", "theme.ts")) &&
  ![ path.join("routes", "styles"), "lint", "testing" ].some((directory) => file.startsWith(directory + path.sep)))
  .map((file) => ({ file, text: readFileSync(path.join(SOURCE, file), "utf8") }));

describe("the composed stylesheets", () => {

  test("every rule of each page's sheet outside the theme layer reads theme tokens, with no color literal, so dark mode follows", () => {

    // A rule outside the theme colors through var() alone, so it follows the mode the theme resolves each token to. A rule with no color at all passes, because
    // the check reads only what a rule holds.
    const literal = /#[0-9a-fA-F]{3,8}\b|\b(?:hsl|hsla|oklch|rgb|rgba)\(|:\s*(?:black|white)\b/;

    for(const [ name, { text } ] of Object.entries(SHEETS)) {

      const layers = readLayers(text);
      const lines = LAYERS.filter((layer) => !UNSWEPT.includes(layer)).flatMap((layer) => (layers.get(layer) ?? "").split("\n"));

      assert.ok(lines.some((line) => line.includes("var(--")), "precondition: the " + name + " sheet holds rules outside the theme layer that read tokens");
      assert.deepEqual(lines.filter((line) => literal.test(line.replace(/var\([^)]*\)/g, ""))), [], "the " + name + " sheet's rules outside the theme layer write " +
        "no color literal");
    }
  });

  test("every class and attribute a selector names is written by the markup or a script", () => {

    /* A selector naming a class or an attribute nothing writes matches nothing: a typo on the sheet's side, a typo on the markup's side where it was the name's
     * one writer, or a rule its markup left behind. The row matches whole words in the source of the markup and the page scripts, a comment's words among them,
     * so a name spelled anywhere there vouches for a selector, and a typo that lands on another written word passes. A class a family builds by joining a value
     * from a shared table to a prefix, as the theme control's choices are built, is written where the source joins the prefix into a class, in a class
     * attribute's string, a className or a classList call, or after the space that sets a later class of a class list apart, and the rest of its name is a
     * value the source quotes. So a prefix of an element id vouches for nothing, and a typo in the part a family joins does not pass by its family's prefix.
     */
    const words = new Set(WRITERS.flatMap(({ text }) => text.match(/[\w-]+/g) ?? []));
    const quoted = new Set(WRITERS.flatMap(({ text }) => Array.from(text.matchAll(/"([\w-]+)"/g), ([ , value = "" ]) => value)));
    const families = new Set(WRITERS.flatMap(({ text }) => Array.from(text.matchAll(
      /(?:(?:class=\\"|"class":\s*"|className\s*=\s*"|classList\.[a-z]+\(\s*")(?:[\w-]+ )*|"(?:[\w-]* )+)([\w-]+-)"\s*[+,]/g), ([ , prefix = "" ]) => prefix)));
    const built = (name: string): boolean => Array.from(families).some((prefix) => name.startsWith(prefix) && quoted.has(name.slice(prefix.length)));

    assert.ok((CLASSES.size > 0) && (ATTRIBUTES.size > 0) && (words.size > 0), "precondition: the selectors name classes and attributes, and the source is read");
    assert.deepEqual({ attributes: Array.from(ATTRIBUTES).filter((name) => !words.has(name)),
      classes: Array.from(CLASSES).filter((name) => !words.has(name) && !built(name)) }, { attributes: [], classes: [] },
    "every class and attribute a selector names is written by the markup or a script");
  });

  test("every class a page script toggles by its literal name is one a selector names", () => {

    /* A class a page script adds, removes or toggles by its literal name draws only through a selector that names it. The row above reads a name as written
     * wherever any writer spells it, so a script's typo while the markup still spells the name reaches this row alone. A call's literal names are the quoted
     * names its arguments open with, so a name the script joins to a prefix, or a quoted word inside an argument's own call, is no literal of the call's.
     */
    const literals = /classList\.(?:add|remove|toggle)\(\s*((?:"[\w-]+"\s*,\s*)*"[\w-]+")\s*[,)]/g;
    const toggled = new Set(WRITERS.filter(({ file }) => file.startsWith("webui" + path.sep)).flatMap(({ text }) => Array.from(text.matchAll(literals),
      ([ , names = "" ]) => Array.from(names.matchAll(/"([\w-]+)"/g), ([ , name = "" ]) => name)).flat()));

    assert.ok(toggled.size > 0, "precondition: the page scripts toggle classes by their literal names");
    assert.deepEqual(Array.from(toggled).filter((name) => !CLASSES.has(name)), [], "every class a page script toggles by its literal name is one a selector names");
  });

  test("each composed sheet's braces balance", () => {

    // A missing closing brace folds the rules after it into the rule it leaves open, and an extra one closes its layer early, so the rules after it stand outside
    // the layer.
    for(const [ name, { text } ] of Object.entries(SHEETS)) {

      const { blocks, faults } = readStylesheetBlocks(text);

      assert.ok(blocks.length > 0, "precondition: the " + name + " sheet holds blocks");
      assert.deepEqual(faults, [], "the " + name + " sheet's braces balance");
    }
  });

  test("every rule that turns text selection off writes the prefixed form with the plain one, each to the same value", () => {

    /* Safari reads text selection only under the prefixed property, so a rule writing the plain form alone leaves its text selectable there, a double-click
     * highlighting what Chrome leaves alone. Every rule of each composed sheet holding the prefixed form or the plain one is read for the other, a block holding
     * blocks of its own being an at-rule whose rules are read in their turn.
     */
    const prefixed = /-webkit-user-select\s*:\s*([^;]+)/;
    const plain = /(?<![\w-])user-select\s*:\s*([^;]+)/;
    const rules = Object.values(SHEETS).flatMap(({ text }) => readStylesheetBlocks(text).blocks).filter(({ body, holdsBlock }) => !holdsBlock &&
      body.includes("user-select"));
    const unpaired = rules.filter(({ body }) => {

      const webkit = prefixed.exec(body)?.[1]?.trim();

      return (webkit === undefined) || (webkit !== plain.exec(body)?.[1]?.trim());
    });

    assert.ok(rules.length > 0, "precondition: the composed sheets hold rules that turn text selection off");
    assert.deepEqual(unpaired.map(({ prelude }) => prelude), [], "every rule holding a form of text selection holds the prefixed form and the plain one, each " +
      "to the same value");
  });
});
