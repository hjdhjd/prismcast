/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * components.test.ts: Unit tests for the reusable HTML component generators in components.ts. The exports are pure string-building functions (buttons,
 * badges, status indicators, service display spans, anchor toggles, text inputs, selects, sections, panel headers, data blocks). Tests focus on output structure,
 * attribute presence/absence, HTML escaping of user-provided text, and the optional-flag fork in each generator. The wizard modal generator lives in
 * components.wizard.test.ts to keep each file under the per-file LOC cap.
 */
import { BADGE_VARIANTS, generateBadge } from "./components.shared.ts";
import { describe, test } from "node:test";
import { generateAnchorToggle, generateButton, generateDataBlock, generatePanelHeader, generateSection, generateSelect, generateStatusIndicator, generateTextInput,
  serviceDisplaySpan } from "./components.ts";
import { ICON_ANCHOR } from "./icons.ts";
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
    const block = generateDataBlock("probe-data", data);

    assert.ok(block.startsWith(open), "the block opens with its JSON type and its id");
    assert.equal(block.match(/<\/script/giu)?.length, 1, "the block holds one end tag, its own");
    assert.deepEqual(JSON.parse(block.slice(open.length, -"</script>".length)), data, "the block's text parses back to the value it was given");
  });
});

describe("generateButton", () => {

  test("emits a button with type, class, and label", () => {

    const html = generateButton("Save", { variant: "primary" });

    assert.match(html, /<button /);
    assert.match(html, /type="button"/);
    assert.match(html, /class="btn btn-primary"/);
    assert.match(html, />Save<\/button>$/);
  });

  test("includes btn-sm when size is sm", () => {

    const html = generateButton("Save", { size: "sm", variant: "primary" });

    assert.match(html, /class="btn btn-primary btn-sm"/);
  });

  test("appends an extra className when provided", () => {

    const html = generateButton("Save", { className: "extra", variant: "primary" });

    assert.match(html, /class="btn btn-primary extra"/);
  });

  test("includes id when provided and escapes it", () => {

    const html = generateButton("Save", { id: "my\"id", variant: "primary" });

    assert.match(html, /id="my&quot;id"/);
  });

  test("emits data-click-action when an action is provided", () => {

    // The action attribute is dispatched at runtime by the project-wide action dispatcher in src/webui/kit/actions.ts; the button itself carries no inline onclick
    // handler.
    const html = generateButton("Save", { action: "submit-form", variant: "primary" });

    assert.match(html, /data-click-action="submit-form"/);
    assert.doesNotMatch(html, /onclick=/, "buttons should never carry an inline onclick attribute");
  });

  test("escapes the action value when it contains special characters", () => {

    // The renderer flows the value through serializeAttrs, which routes through escapeHtml. Defensive only - action names should be kebab-case identifiers in
    // practice, but the escape contract guarantees safe rendering for any string the caller passes in.
    const html = generateButton("Save", { action: "<weird>", variant: "primary" });

    assert.match(html, /data-click-action="&lt;weird&gt;"/);
  });

  test("adds the disabled attribute when disabled=true", () => {

    // The attribute is emitted in HTML5 boolean form (bare attribute name) via serializeAttrs. We match it as a standalone token rather than at end-of-tag,
    // since the attrs literal is authored alphabetically and serializeAttrs preserves that insertion order, so disabled may not be the final one.
    const html = generateButton("Save", { disabled: true, variant: "primary" });

    assert.match(html, / disabled[ >]/);
  });

  test("omits the disabled attribute when disabled is false or unset", () => {

    // Boundary: explicit false vs. unset both behave the same way (no disabled attribute).
    const a = generateButton("Save", { disabled: false, variant: "primary" });
    const b = generateButton("Save", { variant: "primary" });

    assert.doesNotMatch(a, / disabled[ >]/);
    assert.doesNotMatch(b, / disabled[ >]/);
  });

  test("escapes the label", () => {

    const html = generateButton("<b>x</b>", { variant: "primary" });

    assert.match(html, />&lt;b&gt;x&lt;\/b&gt;<\/button>$/);
  });

  test("supports each documented button variant", () => {

    for(const variant of [ "danger", "delete", "edit", "primary", "secondary" ] as const) {

      const html = generateButton("L", { variant });

      assert.match(html, new RegExp("btn-" + variant));
    }
  });

  test("defaults type to button when unset", () => {

    // Boundary: omitting type produces type="button" rather than HTML's submit default. This matters because most of these buttons are inside forms that should
    // not auto-submit on Enter.
    const html = generateButton("Save", { variant: "primary" });

    assert.match(html, /type="button"/);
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

describe("generateStatusIndicator", () => {

  test("emits a span with status-<status> class, a dot, and the escaped label", () => {

    const html = generateStatusIndicator("healthy", "All systems go");

    assert.match(html, /class="status-indicator status-healthy"/);
    assert.match(html, /class="status-dot"/);
    assert.match(html, /All systems go/);
  });

  test("escapes the status string (defensive)", () => {

    // The status comes from internal code paths but the generator escapes it as defense in depth. We lock the behavior so a future caller that passes
    // user-controlled data is still safe.
    const html = generateStatusIndicator("\"x\"", "label");

    assert.match(html, /status-&quot;x&quot;/);
  });
});

describe("generateTextInput", () => {

  test("renders a labeled text input with id, name, and value", () => {

    const html = generateTextInput("Name", { id: "fld", name: "fld", value: "abc" });

    assert.match(html, /<div class="form-row">/);
    assert.match(html, /<label for="fld">Name<\/label>/);
    assert.match(html, /<input /);
    assert.match(html, /type="text"/);
    assert.match(html, /id="fld"/);
    assert.match(html, /name="fld"/);
    assert.match(html, /value="abc"/);
  });

  test("includes the type attribute when overridden", () => {

    const html = generateTextInput("URL", { id: "u", name: "u", type: "url" });

    assert.match(html, /type="url"/);
  });

  test("uses an empty value when no value is provided", () => {

    const html = generateTextInput("Name", { id: "f", name: "f" });

    assert.match(html, /value=""/);
  });

  test("includes required, disabled, pattern, placeholder, min, max, step attributes when set", () => {

    const html = generateTextInput("Number", {

      disabled: true,
      id: "n",
      max: 100,
      min: 0,
      name: "n",
      pattern: "\\d+",
      placeholder: "Enter",
      required: true,
      step: "1",
      type: "number"
    });

    assert.match(html, / required/);
    assert.match(html, / disabled/);
    assert.match(html, /pattern="\\d\+"/);
    assert.match(html, /placeholder="Enter"/);
    assert.match(html, /min="0"/);
    assert.match(html, /max="100"/);
    assert.match(html, /step="1"/);
  });

  test("omits min/max attributes when they are undefined (boundary)", () => {

    // Boundary: min=0 is a valid number that should still produce min="0". The check is `min !== undefined`, so 0 is included.
    const withZero = generateTextInput("N", { id: "n", min: 0, name: "n" });
    const withoutZero = generateTextInput("N", { id: "n", name: "n" });

    assert.match(withZero, /min="0"/);
    assert.doesNotMatch(withoutZero, /min=/);
  });

  test("appends the hint when provided", () => {

    const html = generateTextInput("Name", { hint: "Helpful hint", id: "f", name: "f" });

    assert.match(html, /<div class="hint">Helpful hint<\/div>/);
  });

  test("escapes the label, value, placeholder, and hint", () => {

    const html = generateTextInput("<L>", { hint: "<H>", id: "f", name: "f", placeholder: "<P>", value: "<V>" });

    assert.match(html, /<label for="f">&lt;L&gt;<\/label>/);
    assert.match(html, /value="&lt;V&gt;"/);
    assert.match(html, /placeholder="&lt;P&gt;"/);
    assert.match(html, /<div class="hint">&lt;H&gt;<\/div>/);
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

describe("generateSection", () => {

  test("wraps content in a div.section without a heading by default", () => {

    const html = generateSection("<p>body</p>");

    assert.match(html, /<div class="section">/);
    assert.match(html, /<p>body<\/p>/);
    assert.doesNotMatch(html, /<h2>/);
    assert.doesNotMatch(html, /<h3>/);
  });

  test("renders the heading at level 3 by default when provided", () => {

    const html = generateSection("body", "Title");

    assert.match(html, /<h3>Title<\/h3>/);
  });

  test("respects an explicit heading level of 2", () => {

    const html = generateSection("body", "Title", 2);

    assert.match(html, /<h2>Title<\/h2>/);
    assert.doesNotMatch(html, /<h3>/);
  });

  test("escapes the heading", () => {

    const html = generateSection("body", "<X>");

    assert.match(html, /<h3>&lt;X&gt;<\/h3>/);
  });
});

describe("generatePanelHeader", () => {

  test("emits a panel header div with an h2 title", () => {

    const html = generatePanelHeader("Title");

    assert.match(html, /<div class="panel-header">/);
    assert.match(html, /<h2>Title<\/h2>/);
    assert.match(html, /<\/div>$/);
  });

  test("appends action HTML verbatim (no escaping)", () => {

    // The action HTML is generated by other component helpers (e.g., generateButton) that already escape user data, so the panel header should pass it through.
    const html = generatePanelHeader("Title", "<button>Add</button>");

    assert.match(html, /<button>Add<\/button>/);
  });

  test("escapes the title (defense in depth)", () => {

    const html = generatePanelHeader("<X>");

    assert.match(html, /<h2>&lt;X&gt;<\/h2>/);
  });
});
