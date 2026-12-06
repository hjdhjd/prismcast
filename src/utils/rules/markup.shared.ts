/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * markup.shared.ts: The markup helper for PrismCast, which the server and the page run: the Markup type with the joins that build it, the HTML and XML escapes,
 * and the page's read of its own markup.
 */

/* This module is the single source of truth for markup: the one place markup is built, and the one place a value is escaped into it. Markup is a string the
 * compiler marks as safe to place in a page, and only this module makes one: html() and joinMarkup() join static markup the source spells out, escaped values,
 * numbers and other markup; escapeHtml() and serializeAttrs() escape a value into markup; scriptJson() writes the JSON a script element carries; and markupOf()
 * reads back the markup an element holds, the document's own, for a page module that places it again later. The mark exists only for the compiler, so a Markup
 * is a plain string at run time and flows into every caller that takes a string. The compiler refuses a part typed as the wide string or as any, so a value
 * read from stored data, a request or a parameter joins through escapeHtml, while a part typed as a narrower string, a union of string literals among them,
 * joins as it stands, its type trusted to name every value it holds. The lint configuration reports a cast or a type predicate to Markup outside this module,
 * the one module that declares a value to be Markup, as an error in a file the browser runs and at the preset's warning in a server file. A page's reader of a
 * server answer types the answer's fields as the answer's type declares them, so a field that type declares Markup reaches the page as Markup on the
 * declaration's word, made by this module on the server.
 *
 * HTML escaping and XML escaping (used by the macOS launchd plist generator and the HDHomeRun device description) cover the same reserved characters; only the
 * apostrophe entity differs - HTML5 spells it &#39; and XML spells it &apos;. Centralizing the HTML and XML surfaces over a shared regex and a Readonly entity
 * map per flavor keeps the character class in one place, so every flavor matches the same characters. The XML table also serves the decoder the launchd plist
 * reader uses, so the entities read back are exactly the ones written.
 */

// The brand that marks a string as markup. It exists only for the compiler, so a Markup is a plain string at run time and costs nothing to carry.
declare const MARKUP_BRAND: unique symbol;

/**
 * A string that is safe to place in a page as it stands, because it was built from static markup the source spells out, escaped values and other markup. This
 * module makes every Markup, so a plain string reaches a page as markup only through escapeHtml.
 */
export type Markup = string & { readonly [MARKUP_BRAND]: true };

/**
 * What html() and joinMarkup() take for one part: Markup and numbers as they stand, and a string as it stands when its type is narrower than the wide string, a
 * string literal or a template literal type among them. A part the checker types as the wide string is asked for as Markup, so the compiler refuses a value
 * that has not passed through escapeHtml. A part typed any, a value the checker has no type for, is asked for as never, which nothing typed any satisfies, so
 * the compiler refuses it as a part, as an element of a list literal and as an element of a spread list. What stays open is a whole list handed to joinMarkup
 * that is itself typed any, and a separator typed any.
 */
export type MarkupPart<T> = 0 extends 1 & T ? never : T extends Markup | number ? T : T extends string ? (string extends T ? Markup : T) : Markup;

/**
 * Joins static markup, escaped values, numbers and other markup into markup, in the order given with nothing between them. A number joins as String() writes it.
 * @param parts - The parts.
 * @returns The markup.
 */
export function html<const P extends readonly (Markup | number | string)[]>(...parts: { readonly [K in keyof P]: MarkupPart<P[K]> }): Markup {

  let out = "";

  // One string grows as the loop goes, where a join of the parts would flatten each part and then copy it again.
  for(const part of parts) {

    out += (typeof part === "number") ? String(part) : part;
  }

  return out as Markup;
}

/**
 * Joins a list of markup with static markup between each part and the next, as a renderer joins its lines or its rows.
 * @param parts - The parts, each taken as html() takes one.
 * @param separator - The static markup between parts, none when it is omitted.
 * @returns The markup.
 */
export function joinMarkup<const P extends readonly (Markup | number | string)[], const S extends string = "">(
  parts: { readonly [K in keyof P]: MarkupPart<P[K]> }, separator?: MarkupPart<S>): Markup {

  return parts.join(separator ?? "") as Markup;
}

// The shared character class for the HTML and XML escape sweeps. Defined once so every escape variant matches the same characters...each entity map still needs
// an entry for every character here, because escapeMarkup passes a matched character with no entry through unescaped.
const MARKUP_ENTITY_REGEX = /[&<>"']/g;

// The shared class without its global flag, for the test that answers a value holding no reserved character, which a global pattern would read from the place
// its last match left.
const MARKUP_ENTITY_TEST = new RegExp(MARKUP_ENTITY_REGEX.source);

// HTML5 entity map. The apostrophe entity is &#39; because the named entity &apos; was only added to HTML5 (older browsers fall back to the numeric reference).
const HTML_ENTITIES: Readonly<Record<string, string>> = {

  "\"": "&quot;",
  "&": "&amp;",
  "'": "&#39;",
  "<": "&lt;",
  ">": "&gt;"
};

// XML entity map. The apostrophe entity is &apos;, one of the five predefined XML entities and the form launchd expects in plist files.
const XML_ENTITIES: Readonly<Record<string, string>> = {

  "\"": "&quot;",
  "&": "&amp;",
  "'": "&apos;",
  "<": "&lt;",
  ">": "&gt;"
};

// The XML entity table read in reverse, entity to character, and the one pattern matching any of its entities, each derived from XML_ENTITIES so unescapeXml
// decodes exactly the entities escapeXml writes.
const XML_CHARACTERS: Readonly<Record<string, string>> = Object.fromEntries(Object.entries(XML_ENTITIES).map(([ character, entity ]) => [ entity, character ]));
const XML_ENTITY_REGEX = new RegExp(Object.keys(XML_CHARACTERS).join("|"), "g");

/**
 * Shared escape body for both HTML and XML. Returns the input with every character in MARKUP_ENTITY_REGEX replaced by its entity from the supplied table. The
 * private factor here is intentional: it commits each public escaper to the same regex and the same Record-based lookup, so every flavor matches the same characters.
 * @param value - The string to escape.
 * @param entities - The entity table that owns the per-character substitution.
 * @returns The escaped string.
 */
function escapeMarkup(value: string, entities: Readonly<Record<string, string>>): string {

  // Most values hold no reserved character, so a test answers them as they stand, and only a value holding one pays for the replacement's pass and its copy.
  return MARKUP_ENTITY_TEST.test(value) ? value.replaceAll(MARKUP_ENTITY_REGEX, (char) => entities[char] ?? char) : value;
}

/**
 * Escapes HTML special characters in a string to prevent XSS when displaying user-provided or dynamic content in HTML.
 * @param value - The text to escape.
 * @returns The escaped text, markup safe for HTML display.
 */
export function escapeHtml(value: string): Markup {

  return escapeMarkup(value, HTML_ENTITIES) as Markup;
}

/**
 * Escapes XML special characters in a string for safe embedding in XML documents. Every XML surface PrismCast emits, the macOS launchd plist and the HDHomeRun
 * UPnP device description among them, escapes at each interpolation point rather than trusting the shape of any particular value.
 * @param value - The text to escape.
 * @returns The escaped text safe for XML embedding.
 */
export function escapeXml(value: string): string {

  return escapeMarkup(value, XML_ENTITIES);
}

/**
 * Decodes the entities escapeXml writes back into their characters, the exact inverse of escapeXml. The decode is one pass over the text, so an escaped
 * ampersand followed by entity text, as escapeXml writes a literal &lt;, comes back as that literal text rather than as the character it names.
 * @param value - The escaped text.
 * @returns The text with each of escapeXml's entities decoded to its character.
 */
export function unescapeXml(value: string): string {

  return value.replaceAll(XML_ENTITY_REGEX, (entity) => XML_CHARACTERS[entity] ?? entity);
}

/**
 * Serializes a record of HTML attribute names to values into the inline fragment suitable for embedding in an opening tag. Value semantics keep this tied
 * to the way HTML actually shapes attributes: undefined and boolean false are omitted entirely; boolean true emits the attribute name alone (HTML5 boolean
 * attribute form, e.g. {@code <input disabled>}); string values are HTML-escaped via {@link escapeHtml} and emitted as {@code name="value"}. Each name is
 * written as given, so a caller passes names the source spells out. The returned fragment begins with a leading space when non-empty, so callers concatenate
 * it directly after a preceding attribute without any spacing arithmetic of their own. Renderers therefore pass raw values - boolean predicates and untrusted
 * strings alike - and the encoding contract for values lives in exactly one place.
 * @param attrs - Attribute name/value pairs. Keys are emitted in insertion order.
 * @returns The serialized attribute fragment as markup, or the empty string when no attribute would be emitted.
 */
export function serializeAttrs(attrs: Readonly<Record<string, string | boolean | undefined>>): Markup {

  const fragments: string[] = [];

  for(const [ name, value ] of Object.entries(attrs)) {

    if((value === undefined) || (value === false)) {

      continue;
    }

    if(value === true) {

      fragments.push(name);

      continue;
    }

    fragments.push(name + "=\"" + escapeHtml(value) + "\"");
  }

  return ((fragments.length > 0) ? (" " + fragments.join(" ")) : "") as Markup;
}

/**
 * Writes the JSON a script element carries, with each "<" as its JSON Unicode escape, so no value can end the element early: a value holding "</script" would
 * otherwise close the element the parser reads it in, and the escape reads back as the same character when the page parses the JSON. Its markup is a script
 * element's content alone, since inside an attribute its quotes would end the attribute's value.
 * @param data - The data, a wire type a shared file beside its writer declares.
 * @returns The JSON as markup, for a script element's content.
 */
export function scriptJson(data: unknown): Markup {

  return JSON.stringify(data).replaceAll("<", "\\u003c") as Markup;
}

/**
 * Reads the markup an element holds, the document's own, for a page module that places it again later. It sits in this module because every Markup is made here,
 * and only a page calls it.
 * @param element - The element.
 * @returns The markup.
 */
export function markupOf(element: Element): Markup {

  return element.innerHTML as Markup;
}
