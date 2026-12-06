/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.test.ts: Unit tests for the reusable HTML component generators in components.ts. The exports are pure string-building functions (badges,
 * service display spans, row grips, anchor toggles, selects, data blocks). Tests focus on output structure, attribute presence/absence, HTML escaping of
 * user-provided text, and the optional-flag fork in each generator. The wizard modal generator lives in components.wizard.test.ts to keep each file under the
 * per-file LOC cap.
 */

import { BADGE_VARIANTS, generateBadge } from "./components.shared.ts";
import { ICON_ANCHOR, ICON_GRIP } from "./icons.ts";
import { describe, test } from "node:test";
import { generateAnchorToggle, generateDataBlock, generateRowGrip, generateSelect, serviceDisplaySpan } from "./components.ts";
import assert from "node:assert/strict";

describe("serviceDisplaySpan", () => {

  test("emits the span the client's service-display pass reads, escaping the name and each attribute and leaving out each attribute it is not given", () => {

    // The pass reads data-domain, data-icon-url and data-sm to choose the icon and its size, and the span's text as the name.
    assert.equal(serviceDisplaySpan("A&B", "tv.example.test", "https://tv.example.test/icon.png?a=1&b=2", true),
      "<span class=\"provider-display\" data-domain=\"tv.example.test\" data-icon-url=\"https://tv.example.test/icon.png?a=1&amp;b=2\" data-sm>A&amp;B</span>");
    assert.equal(serviceDisplaySpan("Channel Website"), "<span class=\"provider-display\">Channel Website</span>", "a service with no domain carries its name alone");
  });
});

describe("generateDataBlock", () => {

  test("a value holding </script leaves its block whole and reads back equal", () => {

    // A value can carry any text, so the writer escapes each "<" and the block holds no end tag but its own: a parser reads the whole block, and the page parses
    // back the value it was given.
    const data = { name: "</script><script>alert(1)</script>", notes: [ "</SCRIPT >", "a < b" ] };
    const open = "<script type=\"application/json\" id=\"probe-data\">";
    const block = generateDataBlock({ id: "probe-data" }, data);

    assert.ok(block.startsWith(open), "the block opens with its JSON type and its id");
    assert.equal(block.match(/<\/script/giu)?.length, 1, "the block holds one end tag, its own");
    assert.deepEqual(JSON.parse(block.slice(open.length, -"</script>".length)), data, "the block's text parses back to the value it was given");
  });
});

describe("generateRowGrip", () => {

  test("writes the attributes its row hands it after its class and ahead of its state, and none it is not handed, the name escaped in its label", () => {

    assert.equal(generateRowGrip({ attributes: { "data-service-control": "grip" }, disabled: true, name: "A&B" }),
      "<button aria-label=\"Move A&amp;B\" class=\"service-grip\" data-service-control=\"grip\" disabled type=\"button\">" + ICON_GRIP + "</button>",
      "a Services row's grip carries the mark it is handed");
    assert.equal(generateRowGrip({ name: "A&B" }), "<button aria-label=\"Move A&amp;B\" class=\"service-grip\" type=\"button\">" + ICON_GRIP + "</button>",
      "a grip handed no attributes carries none");
  });
});

describe("generateAnchorToggle", () => {

  test("emits a box over the icon with a name for each state, the box checked while anchored and its row's attributes first, each name escaped", () => {

    const names = "<span class=\"anchor-label anchor-label-released\">Anchor A&amp;B in place</span><span class=\"anchor-label anchor-label-anchored\">Release A&amp;B" +
      "</span></label>";

    assert.equal(generateAnchorToggle({ action: "save-x", anchored: false, attributes: { "data-service-control": "anchor" }, name: "A&B" }),
      "<label class=\"anchor-toggle\" title=\"Anchor A&amp;B in place\"><input data-service-control=\"anchor\" class=\"anchor-box\" data-change-action=\"save-x\" " +
      "type=\"checkbox\">" + ICON_ANCHOR + names, "a released toggle's box is unchecked");
    assert.equal(generateAnchorToggle({ action: "save-x", anchored: true, attributes: { "data-service-control": "anchor" }, name: "A&B" }),
      "<label class=\"anchor-toggle\" title=\"Release A&amp;B\"><input data-service-control=\"anchor\" checked class=\"anchor-box\" data-change-action=\"save-x\" " +
      "type=\"checkbox\">" + ICON_ANCHOR + names, "an anchored toggle's box is checked");
  });

  test("carries a tooltip reading the label its state shows, a name holding quotes escaped alike in each", () => {

    for(const [ anchored, state ] of [ [ false, "released" ], [ true, "anchored" ] ] as const) {

      const html = generateAnchorToggle({ action: "save-x", anchored, name: "A \"B\" & C" });
      const shown = new RegExp("<span class=\"anchor-label anchor-label-" + state + "\">([^<]*)</span>").exec(html)?.[1];

      assert.ok(shown?.includes("A &quot;B&quot; &amp; C"), "precondition: the " + state + " label holds the escaped name");
      assert.equal(/^<label class="anchor-toggle" title="([^"]*)">/.exec(html)?.[1], shown, "the " + state + " toggle's tooltip reads its shown label");
    }
  });
});

describe("generateBadge", () => {

  test("emits a span with the badge-<variant> class for every variant", () => {

    for(const variant of BADGE_VARIANTS) {

      assert.equal(generateBadge("Label", { variant }), "<span class=\"badge badge-" + variant + "\">Label</span>");
    }
  });

  test("escapes the label", () => {

    const html = generateBadge("<b>", { variant: "tag" });

    assert.equal(html, "<span class=\"badge badge-tag\">&lt;b&gt;</span>");
  });

  test("emits the title through the attribute serializer, escaped, and no title attribute without one", () => {

    assert.equal(generateBadge("Restart", { title: "Takes \"effect\" <soon>", variant: "restart" }),
      "<span class=\"badge badge-restart\" title=\"Takes &quot;effect&quot; &lt;soon&gt;\">Restart</span>");
    assert.doesNotMatch(generateBadge("Restart", { variant: "restart" }), /title=/, "a badge without a title carries no title attribute");
  });

  test("a badge with a click action is a button: the class, the click action, the title, its type, then each data attribute in its own order, escaped", () => {

    const html = generateBadge("news", {

      action: "start-tag-rename",
      className: "tag-editable",
      dataAttributes: { "tag-name": "say \"hi\"", zeta: "z" },
      title: "Click to rename",
      variant: "tag"
    });

    assert.equal(html, "<button class=\"badge badge-tag tag-editable\" data-click-action=\"start-tag-rename\" title=\"Click to rename\" type=\"button\" " +
      "data-tag-name=\"say &quot;hi&quot;\" data-zeta=\"z\">news</button>");
  });
});

describe("generateSelect", () => {

  test("renders a labeled select with options", () => {

    const html = generateSelect("Mode", {

      id: "mode",
      name: "mode",
      options: [
        { label: "Fast", value: "fast" },
        { label: "Safe", selected: true, value: "safe" }
      ]
    });

    assert.match(html, /<label for="mode">Mode<\/label>/);
    assert.match(html, /<select class="form-select" id="mode" name="mode">/);
    assert.match(html, /<option value="fast">Fast<\/option>/);
    assert.match(html, /<option value="safe" selected>Safe<\/option>/);
    assert.match(html, /<\/select>/);
  });

  test("includes the required and disabled attributes when set", () => {

    const html = generateSelect("Mode", {

      disabled: true,
      id: "m",
      name: "m",
      options: [],
      required: true
    });

    assert.match(html, / required/);
    assert.match(html, / disabled/);
  });

  test("appends the hint when provided", () => {

    const html = generateSelect("Mode", { hint: "Pick one", id: "m", name: "m", options: [] });

    assert.match(html, /<div class="hint">Pick one<\/div>/);
  });

  test("escapes option labels and values", () => {

    const html = generateSelect("Mode", {

      id: "m",
      name: "m",
      options: [{ label: "<L>", value: "<V>" }]
    });

    assert.match(html, /<option value="&lt;V&gt;">&lt;L&gt;<\/option>/);
  });

  test("renders an empty select when options is empty (boundary)", () => {

    const html = generateSelect("Mode", { id: "m", name: "m", options: [] });

    assert.match(html, /<select class="form-select" id="m" name="m">/);
    assert.match(html, /<\/select>/);
    assert.doesNotMatch(html, /<option/);
  });
});
