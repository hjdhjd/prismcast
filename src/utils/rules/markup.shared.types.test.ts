/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * markup.shared.types.test.ts: Compile-time tests for markup.shared.ts: what the markup joins take, and what they refuse.
 *
 * The guarantee is the type checker's - a plain string reaches a page as markup only through escapeHtml - and no runtime assertion can observe a call that cannot
 * be written. So the rows below assert it the way this codebase asserts every other type-level relationship: the legal shapes are written plainly and the
 * illegal ones sit under @ts-expect-error, where a directive that stops being needed is itself a failure. The row still carries a runtime assertion so the suite
 * reports a real test rather than an empty one.
 */

import { describe, test } from "node:test";
import { escapeHtml, html, joinMarkup, serializeAttrs } from "./markup.shared.ts";
import type { Markup } from "./markup.shared.ts";
import assert from "node:assert/strict";

describe("the markup joins' types", () => {

  test("a value joins markup only through escapeHtml", () => {

    // The values stand for what a person stored, so each carries the wide type the store reads it as, the text a document whose parse the checker types as any.
    const stored: { readonly flag: boolean; readonly list: string[]; readonly name: string; readonly text: string } = { flag: false, list: [ "a", "b" ],
      name: "A&B", text: "{\"name\":\"A&B\"}" };
    const { flag, list, name, text } = stored;
    const items: Markup[] = [ html("<li>a</li>"), html("<li>b</li>") ];
    const LABELS = { on: "On" } as const;
    const ID = "row";
    const takesString = (text: string): number => text.length;

    // @ts-expect-error - a part typed as the wide string may hold anything a person stored, so it joins only once escapeHtml has made it markup.
    html("<b>", name, "</b>");

    // @ts-expect-error - a part typed any is a value the checker has no type for, which may hold anything a person stored, so it never joins as it stands.
    // eslint-disable-next-line @typescript-eslint/no-unsafe-argument -- The row joins a value typed any on purpose.
    html("<b>", JSON.parse(text), "</b>");

    // @ts-expect-error - a member read from a value typed any is typed any too, so it is refused as its value is.
    // eslint-disable-next-line @typescript-eslint/no-unsafe-argument, @typescript-eslint/no-unsafe-member-access -- The row joins a value typed any on purpose.
    html("<b>", JSON.parse(text).name, "</b>");

    // @ts-expect-error - each element of a spread list is a part, so a list typed any[], whose length the checker does not know, is refused as its elements are.
    // eslint-disable-next-line @typescript-eslint/no-unsafe-argument -- The row joins a value typed any on purpose.
    html("<b>", ...Array.of(JSON.parse(text)), "</b>");

    // @ts-expect-error - a conditional is the union of its branches, and a branch typed as the wide string makes the part one.
    html("<b>", flag ? name : "", "</b>");

    // @ts-expect-error - a list of plain strings joins only once each element is escaped.
    joinMarkup(list);

    // @ts-expect-error - an element of a list literal is a part, held as html() holds one.
    joinMarkup([ "<i>", name ]);

    // @ts-expect-error - an element typed any in a list literal is a part typed any, refused as one.
    joinMarkup([ "<i>", JSON.parse(text) ]);

    // @ts-expect-error - the separator is static markup, so a value typed as the wide string is refused there too.
    joinMarkup(items, name);

    // @ts-expect-error - a boolean has no markup to write, so a part never takes one.
    html("<b>", flag, "</b>");

    // @ts-expect-error - an absent value has no markup to write, so a part never takes one.
    html("<b>", undefined, "</b>");

    // @ts-expect-error - a hand join of strings is a string, which is never markup.
    const handJoined: Markup = "<b>" + name;

    const refusedList: Markup[] = [];

    // @ts-expect-error - a list of markup takes markup alone.
    refusedList.push(name);

    // @ts-expect-error - a builder's markup input typed as the wide string cannot join, so every builder takes its markup as Markup.
    const wrap = (body: string): Markup => html("<div>", body, "</div>");

    // Every part a join takes: literals, a number, a member of an as const table, a constant with a literal initializer, a conditional over literals, the
    // escapes, a spread of markup and a list of escaped values. The result is markup, which a parameter typed string takes as it stands.
    const joined = html("<b", serializeAttrs({ class: name }), " data-on=\"", LABELS.on, "\" id=\"", ID, "\"", flag ? "" : " hidden", ">", escapeHtml(name), 3,
      ...items, joinMarkup(list.map((value) => escapeHtml(value)), "<br>"), "</b>");

    assert.equal(takesString(joined), joined.length);
    assert.equal(joined, "<b class=\"A&amp;B\" data-on=\"On\" id=\"row\" hidden>A&amp;B3<li>a</li><li>b</li>a<br>b</b>");
    assert.equal(handJoined + refusedList.join("") + wrap(name), "<b>A&BA&B<div>A&B</div>", "the refused lines still run - the refusal is the compiler's");
  });
});
