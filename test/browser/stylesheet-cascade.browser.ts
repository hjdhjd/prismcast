/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stylesheet-cascade.browser.ts: Holds every declaration the served stylesheets ship to taking effect somewhere. A declaration that a later or more specific rule
 * always overrides is text that misleads its reader: the next person to change the look edits the line that says what they want, sees nothing move, and either
 * gives up or piles a third rule on top. The rows load the landing and debug pages in the installed Google Chrome, walk their sheets through Chrome's own CSSOM,
 * and report any declaration that lost the cascade on every element it matched, and any rule standing outside every cascade layer, which would outrank them all.
 *
 * The walk ranks two declarations of one property as the cascade does: importance first, then the cascade layer, then specificity, then the order the sheets
 * write them in. A later layer outranks an earlier one and a rule outside every layer outranks them all, and an important declaration takes the reverse, the
 * earlier layer winning. A media, container, supports or starting-style rule is a condition rather than a rank, so a rule written under one applies only where
 * it holds, and a rule under a subset of another's conditions applies whenever that one does. The walk reads every layer block and layer statement, media,
 * container, supports and starting-style rule, passes over the rules that hold no style rule, a keyframes rule and a position-try rule among them, and refuses any
 * other rule holding rules, so a sheet that grows a kind of rule the walk has not been taught fails the rows rather than going unjudged.
 *
 * These limits bound what a green row means. Chrome expands a shorthand into its longhands, so a shorthand is judged as its longhands, and a longhand that a
 * shorthand reading a custom property sets has no value of its own until the page computes it, so it is judged by the shorthand's own text. A rule that matches
 * nothing the pages hold is not judged at all - it is unobserved, not alive - so a rule whose markup appears only behind an interaction falls outside the
 * rows' reach. And a channel's edit form and its login panel are markup of that kind the audit places itself: the server builds each when the user asks, so the
 * audit fetches one channel's from those routes and places them on the landing page before it judges the page.
 *
 * The audit walks only what Chrome kept, so a declaration or a rule Chrome refused never reaches it, and a mistyped rule draws the page slightly wrong with every
 * row green. The rows of the second block hold each served sheet to what Chrome keeps of it: every rule of the served text is handed to Chrome, which judges it,
 * and every name a rule reads, a keyframes rule's, a position-try rule's, an anchor's or a container's, and every condition must point at something Chrome holds.
 */

import { describe, test } from "node:test";
import { openRow, plantStylesheet, useChrome } from "./browser.helpers.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import type { Protocol } from "puppeteer-core";
import assert from "node:assert/strict";
import { readStylesheetBlocks } from "../../src/testing.helpers.ts";

const chrome = useChrome();

// The pages the rows load. Between them they carry every stylesheet the server serves.
const PAGES = [ "/", "/debug" ];

/* Rules whose declarations lose on every element the pages render, and stay anyway. Each row names the selector and why the loss is expected rather than a
 * defect, so a new survivor cannot hide behind a blanket allowance.
 */
const EXEMPTIONS: readonly { readonly reason: string; readonly selector: string }[] = [

  { reason: "The muted dot draws the page's own Connecting state, which the bar shows only until the status stream's first event, before the pages are judged.",
    selector: ".status-dot" }
];

/**
 * One source declaration as a page's walk judged it: the rule that writes it, its property, value and importance, the layer and the conditions it is written
 * under, how many elements of the page it matched, on how many of them a rule applying whenever it applies outranked it with another value, and those rules.
 */
interface JudgedDeclaration {

  readonly conditions: readonly string[];
  readonly dead: number;
  readonly important: boolean;
  readonly killers: readonly string[];
  readonly layer: string;
  readonly matched: number;
  readonly property: string;
  readonly rule: string;
  readonly value: string;
}

/**
 * A rule the first row reads as matched under its surface: the rule's selector text, and the selector of the element its match must stand inside.
 */
interface WatchedRule {

  readonly rule: string;
  readonly within: string;
}

/**
 * Judges every declaration of a document's sheets against every element the document holds, in the page. The function runs in Chrome, so it holds every helper
 * it calls. Each declaration is one property of one selector of one style rule; its elements are found through Chrome's own matches, after the state the
 * selector names, such as :hover, and any pseudo-element are taken off into its conditions, and the rules that cannot match an element are skipped by the class,
 * id or tag of the selector's last compound first. The records of one source declaration, one per selector of its rule, are merged, so a rule alive under one
 * of its selectors is alive.
 * @param watch - The rules whose match under a surface the caller reads.
 * @returns Each source declaration as judged, and for each watched rule whether it matched an element inside its surface.
 */
function judgeDocument(watch: readonly WatchedRule[]): { declarations: JudgedDeclaration[]; watched: boolean[] } {

  // The states a rule can be written under that an element of a page read at rest does not hold, each taken off a selector into the rule's conditions.
  const STATES = [ "active", "checked", "disabled", "enabled", "focus", "focus-visible", "focus-within", "hover", "indeterminate", "placeholder-shown", "target",
    "visited" ];

  // The pseudo-elements a rule can be written for, each taken off a selector into the rule's conditions, a vendor's own among them, and those a single colon still
  // writes.
  const PSEUDO_ELEMENTS = [ "after", "backdrop", "before", "first-letter", "first-line", "marker", "placeholder", "selection" ];
  const SINGLE_COLON_ELEMENTS = [ "after", "before", "first-letter", "first-line" ];

  // A rule that holds no style rule of the page's elements, which the walk passes over.
  const PASSED_OVER = [ "CSSCounterStyleRule", "CSSFontFaceRule", "CSSFontFeatureValuesRule", "CSSKeyframesRule", "CSSPageRule", "CSSPositionTryRule",
    "CSSPropertyRule" ];

  interface Declaration {

    readonly conditions: string[];
    readonly important: boolean;
    readonly key: string;
    readonly layer: number[];
    readonly layerName: string;
    readonly matchSelector: string;
    readonly order: number;
    readonly property: string;
    readonly rule: string;
    readonly selector: string;
    readonly specificity: number[];
    readonly value: string;
  }

  // Splits a list at its top-level separators, leaving any inside parentheses, brackets or quotes.
  const splitTopLevel = (text: string, separator: string): string[] => {

    const parts: string[] = [];
    let depth = 0;
    let quote: string | null = null;
    let start = 0;

    for(const [ index, character ] of Array.from(text).entries()) {

      if(quote !== null) {

        quote = (character === quote) ? null : quote;

        continue;
      }

      if((character === "\"") || (character === "'")) {

        quote = character;
      } else if((character === "(") || (character === "[")) {

        depth++;
      } else if((character === ")") || (character === "]")) {

        depth--;
      } else if((depth === 0) && (character === separator)) {

        parts.push(text.slice(start, index));
        start = index + 1;
      }
    }

    parts.push(text.slice(start));

    return parts.map((part) => part.trim()).filter((part) => part.length > 0);
  };

  // The place of the parenthesis or bracket that closes the one opening at a place, past any nested in it and any quoted text.
  const closingOf = (text: string, open: number): number => {

    let depth = 0;
    let quote: string | null = null;

    // The scan skips an escaped character inside a quote by its index, the index math the house style names as a counting loop's exception.
    for(let index = open; index < text.length; index++) {

      const character = text[index];

      if(quote !== null) {

        if(character === "\\") {

          index++;
        } else if(character === quote) {

          quote = null;
        }

        continue;
      }

      if((character === "\"") || (character === "'")) {

        quote = character;
      } else if((character === "(") || (character === "[")) {

        depth++;
      } else if(((character === ")") || (character === "]")) && (--depth === 0)) {

        return index;
      }
    }

    return text.length - 1;
  };

  // The place just past the name that starts at a place, an escaped character counting as part of it.
  const nameEnd = (text: string, start: number): number => {

    let index = start;

    while((index < text.length) && ((text[index] === "\\") || /[\w-]/.test(text[index] ?? ""))) {

      index += (text[index] === "\\") ? 2 : 1;
    }

    return index;
  };

  // Compares two lists of ranks place by place, the first difference deciding: positive when the first outranks the second, negative the reverse, zero a tie.
  const compareRanks = (left: readonly number[], right: readonly number[]): number => {

    for(const [ index, value ] of left.entries()) {

      const other = right[index] ?? 0;

      if(value !== other) {

        return (value > other) ? 1 : -1;
      }
    }

    return 0;
  };

  /* Counts a selector's specificity as the cascade does, as ids, classes and types. An attribute selector and a pseudo-class count as a class and a pseudo-element
   * as a type. :is(), :not() and :has() count as the most specific selector of their list, :where() counts nothing, and :nth-child() with an of list counts as a
   * class and its list's most specific selector.
   */
  const specificityOf = (selector: string): number[] => {

    const total = [ 0, 0, 0 ];
    const add = (each: readonly number[]): void => {

      for(const [ place, value ] of each.entries()) {

        total[place] = (total[place] ?? 0) + value;
      }
    };
    const most = (list: string): number[] => splitTopLevel(list, ",").map(specificityOf).reduce((best, each) => (compareRanks(each, best) > 0) ? each : best,
      [ 0, 0, 0 ]);
    let index = 0;

    while(index < selector.length) {

      const character = selector[index] ?? "";

      if((character === "#") || (character === ".")) {

        add((character === "#") ? [ 1, 0, 0 ] : [ 0, 1, 0 ]);
        index = nameEnd(selector, index + 1);
      } else if(character === "[") {

        add([ 0, 1, 0 ]);
        index = closingOf(selector, index) + 1;
      } else if(character === ":") {

        const element = selector[index + 1] === ":";
        const end = nameEnd(selector, index + (element ? 2 : 1));
        const name = selector.slice(index + (element ? 2 : 1), end).toLowerCase();
        const close = (selector[end] === "(") ? closingOf(selector, end) : (end - 1);
        const list = selector.slice(end + 1, close);
        const of = /\sof\s/i.exec(list);

        if(element || SINGLE_COLON_ELEMENTS.includes(name)) {

          add([ 0, 0, 1 ]);
        } else if([ "has", "is", "not" ].includes(name)) {

          add(most(list));
        } else if(name !== "where") {

          add([ 0, 1, 0 ]);

          if([ "nth-child", "nth-last-child" ].includes(name) && of) {

            add(most(list.slice(of.index + of[0].length)));
          }
        }

        index = close + 1;
      } else if(/[a-zA-Z_-]/.test(character)) {

        add([ 0, 0, 1 ]);
        index = nameEnd(selector, index);
      } else {

        index++;
      }
    }

    return total;
  };

  /* Takes off a selector the states and the pseudo-elements it is written under, outside any functional pseudo-class, into the conditions the rule applies under,
   * so the selector left matches an element read at rest. A :not() whose list is all states applies while the element holds none of them, and an :is() or a
   * :where() whose list is all states while it holds one, so each is taken off whole into conditions of that meaning. Any other functional pseudo-class stays in the
   * selector as written, a state inside it among it, and matches the element as it stands. A compound left with nothing in it matches any element.
   */
  const conditionsOf = (selector: string): { conditions: string[]; match: string } => {

    const conditions: string[] = [];
    let match = "";
    let index = 0;

    // A taken-off part that leaves its compound empty leaves it as any element.
    const takeOff = (end: number): void => {

      if(/(^|[\s>+~(,])$/.test(match) && /^($|[\s>+~),])/.test(selector.slice(end))) {

        match += "*";
      }

      index = end;
    };

    while(index < selector.length) {

      const character = selector[index] ?? "";

      if((character === "[") || (character === "\\")) {

        const end = (character === "[") ? (closingOf(selector, index) + 1) : (index + 2);

        match += selector.slice(index, end);
        index = end;

        continue;
      }

      if(character !== ":") {

        match += character;
        index++;

        continue;
      }

      const element = selector[index + 1] === ":";
      const end = nameEnd(selector, index + (element ? 2 : 1));
      const name = selector.slice(index + (element ? 2 : 1), end).toLowerCase();
      const close = (selector[end] === "(") ? closingOf(selector, end) : (end - 1);
      const states = splitTopLevel(selector.slice(end + 1, close), ",").map((entry) => /^:([\w-]+)$/.exec(entry)?.[1]?.toLowerCase() ?? "");

      if((element || SINGLE_COLON_ELEMENTS.includes(name)) && (PSEUDO_ELEMENTS.includes(name) || /^-(webkit|moz)-/.test(name))) {

        conditions.push("pseudo:" + name);
        takeOff(close + 1);
      } else if(!element && (selector[end] !== "(") && STATES.includes(name)) {

        conditions.push("state:" + name);
        takeOff(end);
      } else if([ "is", "not", "where" ].includes(name) && (states.length > 0) && states.every((state) => STATES.includes(state))) {

        conditions.push(...((name === "not") ? states.map((state) => "state:!" + state) : ["state:" + states.toSorted().join("|")]));
        takeOff(close + 1);
      } else {

        match += selector.slice(index, close + 1);
        index = close + 1;
      }
    }

    return { conditions, match: match.trim() };
  };

  /* Whether conditions a declaration holds imply a condition another is written under. A condition held is implied, and a state that holds whenever one of a list
   * of states does is implied by any of them, or by a narrower list of them.
   */
  const implied = (held: readonly string[], condition: string): boolean => {

    if(held.includes(condition)) {

      return true;
    }

    if(!/^state:[^!]/.test(condition)) {

      return false;
    }

    const alternatives = condition.slice("state:".length).split("|");

    return held.some((each) => /^state:[^!]/.test(each) && each.slice("state:".length).split("|").every((state) => alternatives.includes(state)));
  };

  // The selector with every functional pseudo-class taken off, its list included, so what is left names what an element must carry.
  const withoutCalls = (selector: string): string => {

    let left = selector;
    let call = /:[\w-]+\(/.exec(left);

    while(call) {

      left = left.slice(0, call.index) + left.slice(closingOf(left, call.index + call[0].length - 1) + 1);
      call = /:[\w-]+\(/.exec(left);
    }

    return left;
  };

  // The rightmost compound of a complex selector, ignoring combinators inside parentheses or brackets, and the class, id and tag it requires.
  const pruneKeysOf = (matchSelector: string): { keyClass: string | null; keyId: string | null; keyTag: string | null } => {

    let depth = 0;
    let start = 0;

    for(const [ index, character ] of Array.from(matchSelector).entries()) {

      if((character === "(") || (character === "[")) {

        depth++;
      } else if((character === ")") || (character === "]")) {

        depth--;
      } else if((depth === 0) && [ " ", ">", "+", "~" ].includes(character)) {

        start = index + 1;
      }
    }

    const compound = withoutCalls(matchSelector.slice(start).trim()).replace(/\[[^\]]*\]/g, "");

    return {

      keyClass: (/\.([\w-]+)/).exec(compound)?.[1] ?? null,
      keyId: (/#([\w-]+)/).exec(compound)?.[1] ?? null,
      keyTag: (/^([a-zA-Z][\w-]*)/).exec(compound)?.[1]?.toLowerCase() ?? null
    };
  };

  // Whether a shorthand sets a longhand, read from Chrome itself through a scratch declaration block.
  const scratch = document.createElement("div").style;
  const covers = (shorthand: string, longhand: string): boolean => {

    scratch.cssText = "";
    scratch.setProperty(shorthand, "inherit");

    return scratch.getPropertyValue(longhand) === "inherit";
  };

  // A longhand's value as the rule writes it. A shorthand reading a custom property leaves each of its longhands with no value until the page computes it, so
  // such a longhand is given the shorthand's own text from the rule's block.
  const valueOf = (style: CSSStyleDeclaration, property: string): string => {

    const value = style.getPropertyValue(property);

    if(value !== "") {

      return value;
    }

    const shorthand = splitTopLevel(style.cssText, ";").find((entry) => {

      const name = entry.slice(0, entry.indexOf(":")).trim();

      return (name !== property) && covers(name, property);
    });

    return shorthand ?? "";
  };

  // Each layer's place among its siblings, by the order a layer statement or block first names it, keyed by its full dotted name.
  const layerPlaces = new Map<string, number>();
  const layerCounts = new Map<string, number>();
  let anonymous = 0;

  // The ranks of a layer, its own place after each enclosing layer's, read under the cascade's order of the names as the sheets first meet them.
  const enterLayer = (parent: { name: string; ranks: number[] }, name: string): { name: string; ranks: number[] } => {

    let scope = parent;

    for(const segment of name.split(".")) {

      const full = (scope.name === "") ? segment : (scope.name + "." + segment);

      if(!layerPlaces.has(full)) {

        const place = layerCounts.get(scope.name) ?? 0;

        layerPlaces.set(full, place);
        layerCounts.set(scope.name, place + 1);
      }

      scope = { name: full, ranks: [ ...scope.ranks, layerPlaces.get(full) ?? 0 ] };
    }

    return scope;
  };

  const declarations: Declaration[] = [];
  let order = 0;

  // Walks a list of rules under the layer and the conditions that enclose it. A style rule's place in the cascade among its layer's own rules, which outrank
  // every layer nested in it, is written as a last rank that no layer's place reaches.
  const walk = (rules: CSSRuleList, layer: { name: string; ranks: number[] }, conditions: readonly string[]): void => {

    for(const rule of Array.from(rules)) {

      const kind = rule.constructor.name;

      switch(kind) {

        case "CSSLayerStatementRule": {

          for(const name of (rule as CSSLayerStatementRule).nameList) {

            enterLayer(layer, name);
          }

          continue;
        }

        case "CSSLayerBlockRule": {

          const name = (rule as CSSLayerBlockRule).name;

          walk((rule as CSSLayerBlockRule).cssRules, enterLayer(layer, (name === "") ? ("(anonymous " + String(++anonymous) + ")") : name), conditions);

          continue;
        }

        case "CSSMediaRule":
        case "CSSContainerRule":
        case "CSSSupportsRule": {

          const grouping = rule as CSSConditionRule;

          walk(grouping.cssRules, layer, [ ...conditions, kind.replace(/^CSS|Rule$/g, "").toLowerCase() + ":" + grouping.conditionText ]);

          continue;
        }

        // A starting-style rule's rules apply only as an element takes its first style, so they are a condition as a media rule's are, one that carries no text
        // of its own.
        case "CSSStartingStyleRule": {

          walk((rule as CSSStartingStyleRule).cssRules, layer, [ ...conditions, "starting-style" ]);

          continue;
        }

        case "CSSStyleRule": {

          const styleRule = rule as CSSStyleRule;

          if(styleRule.cssRules.length > 0) {

            throw new Error("The cascade audit reads no style rule that nests rules, and " + styleRule.selectorText + " does.");
          }

          order++;

          for(const selector of splitTopLevel(styleRule.selectorText, ",")) {

            const { conditions: own, match: stateless } = conditionsOf(selector);
            const specificity = specificityOf(selector);

            // The declaration block is index-addressed rather than iterable, so a counting loop is what reads it; index math is the exception the house style
            // names.
            for(let index = 0; index < styleRule.style.length; index++) {

              const property = styleRule.style.item(index);

              // Custom properties are inherited values rather than rendered ones, and a later definition of one is a redefinition rather than an override.
              if(property.startsWith("--")) {

                continue;
              }

              const important = styleRule.style.getPropertyPriority(property) === "important";
              const value = valueOf(styleRule.style, property);

              declarations.push({ conditions: [ ...conditions, ...own ], important, key: [ styleRule.selectorText, property, value, String(important), layer.name,
                conditions.join(",") ].join("|"), layer: [ ...layer.ranks, Number.POSITIVE_INFINITY ], layerName: layer.name,
              matchSelector: (stateless.length > 0) ? stateless : "*", order, property, rule: styleRule.selectorText, selector, specificity, value });
            }
          }

          continue;
        }

        default: {

          if(PASSED_OVER.includes(kind)) {

            continue;
          }

          throw new Error("The cascade audit reads no " + kind + ", which a served sheet holds.");
        }
      }
    }
  };

  for(const sheet of Array.from(document.styleSheets)) {

    walk(sheet.cssRules, { name: "", ranks: [] }, []);
  }

  // Whether a candidate outranks a declaration of the same property: importance first, then the layer, which an important pair ranks in reverse, then
  // specificity, then order.
  const outranks = (candidate: Declaration, declaration: Declaration): boolean => {

    if(candidate.important !== declaration.important) {

      return candidate.important;
    }

    const byLayer = compareRanks(candidate.layer, declaration.layer) * (candidate.important ? -1 : 1);

    if(byLayer !== 0) {

      return byLayer > 0;
    }

    const bySpecificity = compareRanks(candidate.specificity, declaration.specificity);

    return (bySpecificity !== 0) ? (bySpecificity > 0) : (candidate.order > declaration.order);
  };

  const byClass = new Map<string, Declaration[]>();
  const byId = new Map<string, Declaration[]>();
  const byTag = new Map<string, Declaration[]>();
  const unpruned: Declaration[] = [];

  for(const declaration of declarations) {

    const { keyClass, keyId, keyTag } = pruneKeysOf(declaration.matchSelector);
    const index = keyClass ? byClass : (keyId ? byId : (keyTag ? byTag : null));
    const key = keyClass ?? keyId ?? keyTag;

    if(!index || (key === null)) {

      unpruned.push(declaration);

      continue;
    }

    index.set(key, [ ...(index.get(key) ?? []), declaration ]);
  }

  const merged = new Map<string, { dead: Set<Element>; first: Declaration; killers: Set<string>; matched: Set<Element> }>();
  const recordOf = (declaration: Declaration): { dead: Set<Element>; first: Declaration; killers: Set<string>; matched: Set<Element> } => {

    const existing = merged.get(declaration.key);

    if(existing) {

      return existing;
    }

    const record = { dead: new Set<Element>(), first: declaration, killers: new Set<string>(), matched: new Set<Element>() };

    merged.set(declaration.key, record);

    return record;
  };

  const watched = watch.map(() => false);

  for(const element of Array.from(document.querySelectorAll("*"))) {

    const candidates = [ ...unpruned, ...(byId.get(element.id) ?? []), ...(byTag.get(element.tagName.toLowerCase()) ?? []),
      ...Array.from(element.classList).flatMap((name) => byClass.get(name) ?? []) ];
    const byProperty = new Map<string, Declaration[]>();

    for(const declaration of candidates) {

      if(!element.matches(declaration.matchSelector)) {

        continue;
      }

      recordOf(declaration).matched.add(element);
      byProperty.set(declaration.property, [ ...(byProperty.get(declaration.property) ?? []), declaration ]);

      for(const [ index, { rule, within } ] of watch.entries()) {

        watched[index] = (watched[index] ?? false) || ((declaration.rule === rule) && (element.closest(within) !== null));
      }
    }

    for(const competing of byProperty.values()) {

      for(const declaration of competing) {

        // A rule beats this one when it sets another value, applies whenever this one applies, its conditions a subset of this one's, and outranks it.
        const killer = competing.find((candidate) => (candidate !== declaration) && (candidate.value !== declaration.value) &&
          candidate.conditions.every((condition) => implied(declaration.conditions, condition)) && outranks(candidate, declaration));

        if(killer) {

          const record = recordOf(declaration);

          record.dead.add(element);
          record.killers.add(killer.selector + " { " + killer.property + ": " + killer.value + " }" + ((killer.layerName === "") ? "" : " in " + killer.layerName));
        }
      }
    }
  }

  return {

    declarations: Array.from(merged.values(), ({ dead, first, killers, matched }) => ({ conditions: first.conditions.filter((condition) => !/^(state|pseudo):/.test(
      condition)), dead: dead.size, important: first.important, killers: Array.from(killers), layer: first.layerName, matched: matched.size, property: first.property,
    rule: first.rule, value: first.value })),
    watched
  };
}

/**
 * Places what the landing page fills in only as the user acts, so the audit judges those rules: abc's edit form in the channel editor's dialog, from the route the
 * dialog fetches it from when the user opens Edit, and abc's login panel in the source panel, from the route its Log in icon fetches. One channel's markup matches every
 * rule the whole catalog's matches. The health sentence and the ranked service list are in the page as served.
 * @param row - The row, showing the landing page.
 */
async function placeInteractiveMarkup(row: BrowserRow): Promise<void> {

  const editForm = await fetch(row.urlFor("/config/channels/abc/edit-form"));
  const { editor } = await editForm.json() as { editor?: string };

  assert.ok(editor, "the route should answer abc's edit form");

  const loginPanel = await fetch(row.urlFor("/config/channels/abc/login-panel"));
  const { panelHtml } = await loginPanel.json() as { panelHtml?: string };

  assert.ok(panelHtml, "the route should answer abc's login panel");

  const placed = await row.page.evaluate((form, panel) => {

    const content = document.getElementById("channel-editor-content");
    const login = document.querySelector(".source-panel-login");

    if(content) {

      content.innerHTML = form;
    }

    if(login) {

      login.innerHTML = panel;
    }

    return { content: content !== null, login: login !== null };
  }, editor, panelHtml);

  assert.deepEqual(placed, { content: true, login: true }, "the page should carry the channel editor's shell and the source panel");
}

/**
 * Loads each page in Chrome, with the markup a user's actions fill in placed on the landing page, and judges every declaration its sheets ship against every element
 * it holds.
 * @param watch - The rules whose match under a surface of the landing page the caller reads.
 * @returns Every source declaration, its matches and losses summed over the pages, whose elements are their own, and whether each watched rule matched under its
 *   surface on the landing page.
 */
async function judgePages(watch: readonly WatchedRule[]): Promise<{ declarations: JudgedDeclaration[]; watched: boolean[] }> {

  await using row = await openRow(chrome());

  const merged = new Map<string, JudgedDeclaration>();
  let watched: boolean[] = [];

  for(const page of PAGES) {

    // eslint-disable-next-line no-await-in-loop -- Each page loads in the one row in turn.
    await row.load(page);

    if(page === "/") {

      // eslint-disable-next-line no-await-in-loop -- The markup is placed on this page before its elements are judged.
      await placeInteractiveMarkup(row);
    }

    // eslint-disable-next-line no-await-in-loop -- The page is judged before the next loads.
    const judged = await row.page.evaluate(judgeDocument, watch);

    if(page === "/") {

      watched = judged.watched;
    }

    for(const declaration of judged.declarations) {

      const key = [ declaration.rule, declaration.property, declaration.value, String(declaration.important), declaration.layer, declaration.conditions.join(",") ]
        .join("|");
      const existing = merged.get(key);

      merged.set(key, existing ? { ...existing, dead: existing.dead + declaration.dead, killers: [...new Set([ ...existing.killers, ...declaration.killers ])],
        matched: existing.matched + declaration.matched } : declaration);
    }
  }

  return { declarations: Array.from(merged.values()), watched };
}

// The surfaces the first row reads as judged: each rule matching an element inside the surface shows that surface was on the page the audit read.
const SURFACES = [
  { label: "dialog", rule: ".channel-editor-status", within: "dialog#channel-editor" },
  { label: "login panel", rule: ".source-panel-heading", within: "div#channel-source-panel" },
  { label: "health panel", rule: ".source-panel-sentence", within: "div#channel-source-panel" },
  { label: "ranked list", rule: ".service-list-ranked .service-row", within: "div#channels-subtab-services" },
  { label: "Other Services", rule: ".service-list-other .service-row", within: "div#channels-subtab-services" }
];

// The rows read one judgment of the pages, because each load parses the whole channel catalog.
let judged: Promise<{ declarations: JudgedDeclaration[]; watched: boolean[] }> | undefined;

/**
 * Reports every declaration that matched at least one element and lost the cascade on all of them.
 * @param declarations - The judged declarations.
 * @returns The dead declarations, each as a line naming the rule, the property, the value, and what beat it, with the rule's selector text.
 */
function deadDeclarations(declarations: readonly JudgedDeclaration[]): { lines: string[]; selectors: string[] } {

  const dead = declarations.filter((declaration) => (declaration.matched > 0) && (declaration.dead === declaration.matched));

  return {

    lines: dead.map((declaration) => declaration.rule + " { " + declaration.property + ": " + declaration.value + " }" +
      ((declaration.layer === "") ? "" : " in " + declaration.layer) + " lost to " + declaration.killers.join(" and ")),
    selectors: dead.map((declaration) => declaration.rule)
  };
}

describe("the served stylesheets against the cascade in Chrome", () => {

  test("judges the rules of the dialog, the panels and the service list on the landing page", async () => {

    /* A rule that matches nothing passes this audit unjudged, so each surface a rule below is written for has to be on the page the audit reads. Each rule matching an
     * element inside the surface named shows that surface was judged: the placed form inside the dialog, the placed login panel and the served health sentence inside
     * the source panel, and the served rows inside each part of the service list.
     */
    const { declarations, watched } = await (judged ??= judgePages(SURFACES));

    for(const [ index, { label, rule } ] of SURFACES.entries()) {

      assert.ok(declarations.some((entry) => entry.rule === rule), "precondition: the landing sheet carries the " + label + "'s rule " + rule);
      assert.equal(watched[index], true, "the " + label + "'s rule should match an element inside it");
    }
  });

  test("ships no declaration that a rule applying whenever it applies always overrides", async () => {

    const { lines, selectors } = deadDeclarations((await (judged ??= judgePages(SURFACES))).declarations);
    const exempted = new Set(EXEMPTIONS.map((entry) => entry.selector));
    const survivors = lines.filter((_line, index) => !exempted.has(selectors[index] ?? ""));

    assert.deepEqual(survivors, [], "a declaration that never wins is text that misleads its reader; remove it, or add an exemption row saying why it stays");
  });

  test("reports a planted pair of same-specificity rules that disagree", async () => {

    /* The negative half of the row above. A walker that silently matched nothing - a broken selector split, a sheet it failed to read - would report an empty
     * dead set and read as a pass. Planting a rule that a later one of equal specificity overrides, on an element that exists, proves the row can still see, and
     * a pair across two layers, the more specific rule in the earlier layer, proves it ranks a layer ahead of specificity.
     */
    await using row = await openRow(chrome());

    await row.load("/");
    await plantStylesheet(row, ".planted-cascade-probe { color: rgb(1, 2, 3); } .planted-cascade-probe { color: rgb(4, 5, 6); } " +
      "@layer planted-early, planted-late; @layer planted-late { .planted-layer-probe { color: rgb(7, 8, 9); } } " +
      "@layer planted-early { div.planted-layer-probe { color: rgb(10, 11, 12); } }");
    await row.page.evaluate(() => {

      document.body.insertAdjacentHTML("beforeend", "<div class=\"planted-cascade-probe\">probe</div><div class=\"planted-layer-probe\">probe</div>");
    });

    const { declarations } = await row.page.evaluate(judgeDocument, []);
    const dead = declarations.filter((declaration) => (declaration.matched > 0) && (declaration.dead === declaration.matched) && declaration.rule.includes("planted-"));

    assert.deepEqual(dead.map((declaration) => declaration.property + ": " + declaration.value), [ "color: rgb(1, 2, 3)", "color: rgb(10, 11, 12)" ],
      "the walker names the overridden declaration of each planted pair, and only that one");
  });

  test("holds every rule of each served sheet inside a cascade layer", async () => {

    /* A rule outside every layer outranks each layered rule whatever its selector, so one written there would beat the state layer's rule for the hidden attribute
     * and every look the layers order. Each page's own sheet, the one its link names, is read through Chrome's CSSOM, and every rule at its top level must be the
     * statement that names the layers or a layer's block.
     */
    await using row = await openRow(chrome());
    const sheets: { outside: string[]; page: string; rules: number }[] = [];

    for(const page of PAGES) {

      /* eslint-disable no-await-in-loop -- Each page loads in the one row in turn. */
      await row.load(page);
      sheets.push({ page, ...await row.page.evaluate(() => {

        const sheet = Array.from(document.styleSheets).find((each) => (each.ownerNode instanceof HTMLLinkElement) && each.ownerNode.href.includes("/styles/"));
        const rules = Array.from(sheet?.cssRules ?? []);

        return { outside: rules.filter((rule) => !(rule instanceof CSSLayerStatementRule) && !(rule instanceof CSSLayerBlockRule))
          .map((rule) => rule.cssText.slice(0, 80)), rules: rules.length };
      }) });
      /* eslint-enable no-await-in-loop */
    }

    for(const { outside, page, rules } of sheets) {

      assert.ok(rules > 0, "precondition: the sheet " + page + " links holds rules");
      assert.deepEqual(outside, [], "every rule of the sheet " + page + " links stands inside a cascade layer");
    }
  });
});

// The element that owns each page's served sheet: the link its address names.
const SERVED_SHEET = "link[rel=\"stylesheet\"][href*=\"/styles/\"]";

// The selector a keyframe's declarations are handed to Chrome under, since a keyframe's own selector is a point of its animation rather than a style rule's.
const KEYFRAME_STAND_IN = ".stylesheet-keyframe-stand-in";

/**
 * A declaration whose value reads a custom property, which Chrome's parser keeps unjudged until the page computes it: its property, the rule that writes it and
 * its value.
 */
interface TokenValue {

  readonly property: string;
  readonly rule: string;
  readonly value: string;
}

/**
 * Judges, in the page, what the parser leaves to the page and the names the owner's sheet reads. Each value that reads a custom property is held to CSS.supports
 * with the theme's tokens standing in, since the parser keeps any such value until the page computes it; a value reading a property the root does not define,
 * a page's own, is left to the unit row that holds every token a page reads to a declaration. The sheet's object model answers the rest: the blocks Chrome
 * keeps against the blocks the text opens, so a rule Chrome drops whole by its selector leaves it a block short; the keyframes each animation names, the
 * position-try rule each fallback names, the anchor each rule positions against and the container each named container query reads, each of which must be
 * declared; and every media and container condition, which must be one the window can answer, since a condition Chrome does not understand matches neither
 * itself nor its negation. A container query is read as a media query, which holds while queries read sizes, the features a container and the window share.
 * The function runs in the page, so it holds every helper it calls.
 * @param options - What to judge.
 * @param options.blocks - The number of blocks the sheet's text opens.
 * @param options.owner - The selector of the element that owns the sheet.
 * @param options.values - The declarations whose value reads a custom property.
 * @returns The findings.
 */
function judgeInPage({ blocks, owner, values }: { blocks: number; owner: string; values: readonly TokenValue[] }): string[] {

  const findings: string[] = [];
  const root = getComputedStyle(document.documentElement);
  const reference = /var\(\s*(--[\w-]+)\s*(?:,\s*((?:[^()]|\([^()]*\))*))?\)/;

  for(const { property, rule, value } of values) {

    let resolved = value;

    for(let match = reference.exec(resolved); match && resolved; match = reference.exec(resolved)) {

      const token = root.getPropertyValue(match[1] ?? "").trim();
      const standIn = (token.length > 0) ? token : (match[2] ?? "").trim();

      resolved = (standIn.length > 0) ? resolved.slice(0, match.index) + standIn + resolved.slice(match.index + match[0].length) : "";
    }

    if(resolved && !CSS.supports(property, resolved)) {

      findings.push("In " + rule + ", " + property + ": " + value + " is no value of " + property + " once its tokens read " + resolved + ".");
    }
  }

  const ownerNode = document.querySelector(owner);
  const sheet = ((ownerNode instanceof HTMLLinkElement) || (ownerNode instanceof HTMLStyleElement)) ? ownerNode.sheet : null;
  const styles: CSSStyleDeclaration[] = [];
  const keyframes = new Set<string>();
  const tries = new Set<string>();
  const containers: CSSContainerRule[] = [];
  const media: string[] = [];
  let kept = 0;
  const walk = (rules: CSSRuleList): void => {

    for(const rule of Array.from(rules)) {

      kept += (rule instanceof CSSLayerStatementRule) ? 0 : 1;

      if((rule instanceof CSSStyleRule) || (rule instanceof CSSKeyframeRule)) {

        styles.push(rule.style);
      }

      if(rule instanceof CSSKeyframesRule) {

        keyframes.add(rule.name);
      }

      // The DOM types the project builds with declare no position-try rule, so its kind is read by its constructor's name, as the cascade walk reads a rule's.
      if(rule.constructor.name === "CSSPositionTryRule") {

        tries.add((rule as CSSRule & { readonly name: string }).name);
      }

      if(rule instanceof CSSContainerRule) {

        containers.push(rule);
      }

      // A media rule's list is judged query by query, since a not written before a list negates its first query alone, so a list judged whole is read by that
      // query and a query after it that Chrome does not understand goes unseen.
      if(rule instanceof CSSMediaRule) {

        media.push(...Array.from(rule.media));
      }

      if("cssRules" in rule) {

        walk(rule.cssRules as CSSRuleList);
      }
    }
  };

  if(!sheet) {

    return [ ...findings, "No sheet is owned by " + owner + "." ];
  }

  walk(sheet.cssRules);

  if(kept !== blocks) {

    findings.push("The sheet's text opens " + String(blocks) + " blocks and Chrome keeps " + String(kept) + ".");
  }

  const named = (property: string): string[] => styles.flatMap((style) => style.getPropertyValue(property).split(",").map((each) => each.trim())
    .filter((each) => each.length > 0));
  const understood = (condition: string): boolean => window.matchMedia(condition).matches !== window.matchMedia("not " + condition).matches;
  const anchors = new Set(named("anchor-name"));
  const declared = new Set(named("container-name"));

  findings.push(...named("animation-name").filter((name) => (name !== "none") && !keyframes.has(name)).map((name) => "An animation names " + name +
    ", which no @keyframes defines."));

  // A fallback's own name is the dashed name of its comma entry, which may stand beside the flips a try tactic writes.
  findings.push(...named("position-try-fallbacks").flatMap((entry) => entry.split(/\s+/)).filter((name) => name.startsWith("--") && !tries.has(name))
    .map((name) => "A rule falls back to " + name + ", which no @position-try defines."));
  findings.push(...named("position-anchor").filter((name) => (name !== "auto") && !anchors.has(name)).map((name) => "A rule positions against " + name +
    ", which no anchor-name declares."));
  findings.push(...containers.filter(({ containerName }) => containerName && !declared.has(containerName)).map(({ containerName }) => "@container " +
    containerName + " names a container no container-name declares."));
  findings.push(...containers.filter(({ containerQuery }) => !understood(containerQuery)).map(({ containerName, containerQuery }) => "@container " +
    [ containerName, containerQuery ].join(" ").trim() + " holds a query Chrome does not understand."));
  findings.push(...media.filter((condition) => !understood(condition)).map((condition) => "@media " + condition + " is a condition Chrome does not understand."));

  return findings;
}

/**
 * Judges one sheet of the row's page against what Chrome keeps of it. The sheet's text, the bytes its address serves or a style element's own, is read into its
 * blocks by the test suites' one block reader, which reads braces alone and judges nothing, walking into a grouping rule's block, a layer's, a condition's or a
 * keyframes rule's. The faults its braces show are findings, and so is a style rule holding a rule, which a missing closing brace makes. Each other style rule
 * and each keyframe is handed whole to Chrome through the DevTools protocol's CSS.addRule, which answers each declaration it read and whether it understood it.
 * CSS.addRule is an editing command: it is sent only to a scratch inspector sheet the judge creates, never to the page's own sheet, and the scratch sheet is
 * emptied before the judge returns. A rule Chrome refuses, a declaration it refuses and text no declaration claims are each a finding, and the page judges the
 * rest, against every block the text opens.
 * @param row - The row, its page loaded.
 * @param owner - The selector of the element that owns the sheet.
 * @returns The findings, and how many rules and values that read a custom property the judge read, so a caller can hold it to having read the sheet.
 */
async function judgeSheet(row: BrowserRow, owner: string): Promise<{ findings: string[]; rules: number; values: number }> {

  const text = await row.page.evaluate(async (selector) => {

    const node = document.querySelector(selector);

    return (node instanceof HTMLLinkElement) ? (await fetch(node.href)).text() : (node?.textContent ?? "");
  }, owner);
  const { blocks, faults } = readStylesheetBlocks(text);
  const styles = blocks.filter(({ prelude }) => !prelude.startsWith("@"));
  const rules = styles.filter(({ holdsBlock }) => !holdsBlock);
  const findings = [ ...faults, ...styles.filter(({ holdsBlock }) => holdsBlock).map(({ prelude }) => "The style rule " + prelude + " holds a rule, as a missing " +
    "closing brace makes it.") ];
  const values: TokenValue[] = [];

  await using session = await row.page.createCDPSession();

  await session.send("DOM.enable");
  await session.send("CSS.enable");

  const { frameTree } = await session.send("Page.getFrameTree");
  const { styleSheetId } = await session.send("CSS.createStyleSheet", { force: true, frameId: frameTree.frame.id });

  for(const { body, parent, prelude } of rules) {

    let properties: Protocol.CSS.CSSProperty[];

    try {

      // eslint-disable-next-line no-await-in-loop -- Each rule is handed to the one scratch sheet in turn.
      properties = (await session.send("CSS.addRule", { location: { endColumn: 0, endLine: 0, startColumn: 0, startLine: 0 },
        ruleText: (parent.startsWith("@keyframes") ? KEYFRAME_STAND_IN : prelude) + " {" + body + "}", styleSheetId })).rule.style.cssProperties;
    } catch {

      findings.push("Chrome refuses the rule " + prelude + ".");

      continue;
    }

    // The declarations the rule's text writes, each with its own text, apart from the longhands Chrome expands a shorthand into.
    const written = properties.filter((property) => property.text !== undefined);
    const unclaimed = written.reduce((left, property) => left.replace(property.text ?? "", ""), body);

    findings.push(...written.filter(({ parsedOk }) => parsedOk === false).map((property) => "In " + prelude + ", Chrome refuses " + (property.text ?? "") + "."));

    if(!/^[\s;]*$/.test(unclaimed)) {

      findings.push("In " + prelude + ", Chrome reads " + unclaimed.trim() + " as no declaration.");
    }

    values.push(...written.filter(({ name, parsedOk, value }) => (parsedOk !== false) && !name.startsWith("--") && value.includes("var("))
      .map(({ name, value }) => ({ property: name, rule: prelude, value })));
  }

  await session.send("CSS.setStyleSheetText", { styleSheetId, text: "" });
  findings.push(...await row.page.evaluate(judgeInPage, { blocks: blocks.length, owner, values }));

  return { findings, rules: rules.length, values: values.length };
}

describe("the served stylesheets against what Chrome keeps of them", () => {

  test("Chrome keeps every rule and declaration each served sheet writes, and every name a rule reads is defined", async () => {

    /* Chrome drops a declaration or a rule it cannot parse without a word, so a mistyped property, a value the property does not take, a missing semicolon or a
     * stray character in a selector draws the page slightly wrong and no other row sees it. Each page's served sheet is cut into its rules by the test suites'
     * hand-written block reader, which reads braces alone and judges nothing, and Chrome judges every rule it cuts, under any condition and in any state, matched
     * by the page or not. The rules reach Chrome through CSS.addRule, an editing command of the DevTools protocol, sent only to a scratch sheet the judge makes and
     * empties. A selector list missing a comma is a valid selector that matches nothing, which Chrome keeps and no row reads.
     */
    await using row = await openRow(chrome());
    const findings: string[] = [];

    for(const page of PAGES) {

      /* eslint-disable no-await-in-loop -- Each page loads in the one row in turn. */
      await row.load(page);

      const judged = await judgeSheet(row, SERVED_SHEET);
      /* eslint-enable no-await-in-loop */

      assert.ok((judged.rules > 0) && (judged.values > 0), "precondition: the judge reads the rules of the sheet " + page + " links and the values that read a token");
      findings.push(...judged.findings.map((finding) => page + ": " + finding));
    }

    assert.deepEqual(findings, [], "every rule and declaration each served sheet writes is one Chrome keeps, and every name a rule reads is defined");
  });

  test("reports a planted refused declaration, a refused rule, a value no token makes valid and a dangling name", async () => {

    /* The negative half of the row above, the judge run over a sheet whose mistakes are known. A judge that sees nothing, a reader that finds no rule or a protocol
     * reply that leaves out what Chrome refused would read the served sheets as clean, so the planted mistakes must each be reported and the planted rules that
     * are right must not. A media list whose first query Chrome understands and whose second names no feature stands over a rule that is right, and the judge
     * must name its second query alone. The row reads each refusal in the form Chrome reports it, so a change in how Chrome reports a refusal reddens this row
     * rather than leaving the row above green over mistakes it cannot see.
     */
    await using row = await openRow(chrome());

    await row.load("/");

    const planted = await plantStylesheet(row, ".planted-sheet-probe { colr: red; } .planted-sheet-probe. { color: red; } " +
      ".planted-sheet-probe { border-top: 1px soild var(--border-hairline); } .planted-sheet-probe { animation: planted-sheet-missing 1s; " +
      "position-try-fallbacks: flip-block, --planted-sheet-missing flip-inline; } .planted-sheet-probe { color: var(--text-primary); } " +
      "@media (min-width: 1px), (planted-sheet-missing: 1) { .planted-sheet-probe { color: var(--text-primary); } }");
    const { findings } = await judgeSheet(row, planted);
    const border = await row.page.evaluate(() => getComputedStyle(document.documentElement).getPropertyValue("--border-hairline").trim());

    assert.deepEqual(findings, [
      "In .planted-sheet-probe, Chrome refuses colr: red;.",
      "Chrome refuses the rule .planted-sheet-probe..",
      "In .planted-sheet-probe, border-top: 1px soild var(--border-hairline) is no value of border-top once its tokens read 1px soild " + border + ".",
      "The sheet's text opens 7 blocks and Chrome keeps 6.",
      "An animation names planted-sheet-missing, which no @keyframes defines.",
      "A rule falls back to --planted-sheet-missing, which no @position-try defines.",
      "@media (planted-sheet-missing: 1) is a condition Chrome does not understand."
    ], "the judge reports each planted mistake, and nothing of the planted rules that are right");
  });
});
