/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hash-navigation.test.ts: Integration coverage for the server side of the URL-hash navigation contract. The server produces stable, URL-independent HTML that
 * carries no tab selection; all hash and tab selection is client-side.
 *
 * The server's role in tab/hash selection is structurally NIL. The landing page handler renders every tab button, subtab button and panel unselected, and emits
 * the tab selection script (generateTabSelectionScript in routes/ui.ts) as the first thing in the body. That script reads window.location.hash and the saved
 * choices and records each tab group's selection on the root element before the page draws, and the stylesheet shows the selected panels from there. No
 * req.query consultation, no hash hint via header, no server-side variation by URL.
 *
 * Therefore the server-side contract is narrow: GET / produces stable, URL-independent HTML with the selection script ahead of every tab; the script's own
 * choices are unit-tested in src/routes/ui.test.ts. The tests below assert exactly that:
 *
 *   1. No tab carries a selection on GET /, and the selection script opens the body ahead of the tab bar. Asserts the deterministic baseline and the ordering
 *      that lets the first paint show the selected tab.
 *   2. URL query parameters do not influence the response - GET /?tab=channels and GET /?something=else produce HTML byte-identical to GET /. Asserts the guarantee
 *      that the server never interprets hash or query state.
 *   3. No subtab carries a selection inside the rendered tabs - every channels and config subtab button and panel renders unselected.
 *   4. Every tab content generator renders successfully against an empty seed state. Defensive coverage: a content generator that throws on empty data
 *      becomes a 500 on the landing page.
 *
 * Architectural note: an HTML-aware DOM library would simplify the assertions but adds a dependency for one suite. The substring/regex approach matches the
 * pattern established by channels-table.test.ts and wizard-modal.test.ts; the tests stay legible and focused.
 */
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { TAB_GROUPS } from "../../../src/routes/root/tabGroups.ts";
import assert from "node:assert/strict";
import { generateTabSelectionScript } from "../../../src/routes/ui.ts";

// The top-level tabs in source order. Drives the parameterized per-tab assertions in tests 1 and 4.
const TAB_CATEGORIES = [ "overview", "channels", "logs", "config", "api", "help" ] as const;

describe("GET / - server-side hash/tab navigation contract", () => {

  test("no tab carries a selection in the served HTML, and the tab selection script opens the body ahead of the tab bar", async () => {

    /* The deterministic baseline. The landing page renders every tab button unselected, because the selection lives on the root element, which the tab
     * selection script sets from the address and the saved choice. That script must be the first thing in the body, so the root element carries the selection
     * before any tab content can draw...a script placed after the tab bar or the panels would let a page that loads slowly show the Overview first.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/"));

    assert.equal(response.status, 200, "landing page should return 200");

    const html = await response.text();

    for(const category of TAB_CATEGORIES) {

      const buttonPattern = new RegExp("<button [^>]*data-category=\"" + category + "\"[^>]*>");
      const buttonMatch = buttonPattern.exec(html);

      assert.ok(buttonMatch, "tab button for " + category + " must be present");

      const tag = buttonMatch[0];

      assert.ok(tag.includes("class=\"tab-btn\""), category + " tab carries no active class");
      assert.ok(tag.includes("aria-selected=\"false\""), category + " tab renders unselected");
    }

    const selection = html.indexOf("<body>\n" + generateTabSelectionScript(TAB_GROUPS));

    assert.notEqual(selection, -1, "the tab selection script is the first thing in the body");
    assert.ok(selection < html.indexOf("<div class=\"tab-bar\""), "and it runs before the tab bar parses");
  });

  test("server ignores URL query parameters for tab activation: GET /?tab=channels emits HTML byte-identical to GET /", async () => {

    /* The negative case. The server-side contract is "stable HTML regardless of URL state"; the client-side controller is responsible for hash-driven
     * activation after page load. This test asserts that absence by comparing two responses: one with a query string, one without. They must be byte-identical.
     *
     * A regression that quietly added req.query.tab handling in app.get("/") would silently shift this contract from "client-only activation" to "split
     * server+client activation," which is exactly the architectural smell the roadmap flagged. The byte-equality assertion catches that regression even when
     * the surface symptom (a different tab marked active server-side) might pass eyeball QA.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const responses = await Promise.all([

      fetch(urlFor("/")),
      fetch(urlFor("/?tab=channels")),
      fetch(urlFor("/?tab=config&something=else"))
    ]);

    for(const response of responses) {

      assert.equal(response.status, 200, "every variant URL should return 200");
    }

    const bodies = await Promise.all(responses.map(async (response) => response.text()));

    assert.equal(bodies[0], bodies[1], "GET /?tab=channels emits the same HTML as GET / (server does not consult req.query for tab activation)");
    assert.equal(bodies[0], bodies[2], "GET / with arbitrary query parameters emits the same HTML as GET / (server query is structurally ignored)");
  });

  test("no subtab carries a selection in the served HTML: every channels and config subtab button and panel renders unselected", async () => {

    /* Each of the multi-subtab top-level tabs (channels, config) renders its subtab buttons and panels with no selection of their own, because the tab selection
     * script records each subtab group's choice on the root element and the stylesheet shows the panel and marks the button from there.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/"));
    const html = await response.text();

    for(const [ attribute, ids, buttonClass ] of [ [ "data-channels-subtab", [ "channels", "services", "custom-profiles" ], "channels-subtab-btn" ],
      [ "data-subtab", [ "settings", "advanced", "backup" ], "subtab-btn" ] ] as const) {

      for(const id of ids) {

        const [button] = new RegExp("<button [^>]*" + attribute + "=\"" + id + "\"[^>]*>").exec(html) ?? [];

        assert.ok(button, attribute + "=" + id + " button must be present");
        assert.ok(button.includes("class=\"" + buttonClass + "\""), id + " subtab carries no active class");
        assert.ok(button.includes("aria-selected=\"false\""), id + " subtab renders unselected");
      }
    }

    assert.doesNotMatch(html, /class="(?:channels-)?subtab-panel active"/, "no subtab panel carries an active class");
  });

  test("the Services subtab sits between Channels and Custom Profiles, inactive, with the panel its hash reaches", async () => {

    /* The hash #channels/services reaches the subtab through the selection script and the handler every subtab shares, which record the subtab's name on the root
     * element, where the stylesheet shows the panel with that name under the channels prefix, so a server render holding the button and the panel keeps the hash
     * working. The DOM row in your-services.test.ts drives it.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/"));
    const html = await response.text();
    const [servicesButton] = /<button [^>]*data-channels-subtab="services"[^>]*>/.exec(html) ?? [];

    assert.ok(servicesButton, "channels-subtab=services button must be present");
    assert.doesNotMatch(servicesButton, /class="channels-subtab-btn active"/, "services subtab is NOT default active");
    assert.match(servicesButton, /aria-selected="false"/, "services subtab carries aria-selected=false");
    assert.ok(html.includes("<div id=\"channels-subtab-services\" class=\"channels-subtab-panel\">"), "the panel the hash names must be present and inactive");

    const order = [ "channels", "services", "custom-profiles" ].map((name) => html.indexOf("data-channels-subtab=\"" + name + "\""));

    assert.deepEqual(order, order.toSorted((left, right) => left - right), "the subtabs read Channels, Services, Custom Profiles");
  });

  test("every tab content panel is non-empty against an empty seed state (defensive: no content generator throws on empty data)", async () => {

    /* A defensive check. With a fresh data directory, all user channels, profiles, tags, and disabledPredefined lists are empty. Every tab content
     * generator runs against this empty state when GET / is invoked. A generator that threw on empty data (NPE on undefined.length, division by zero, an
     * assumption of at least one item) would render the entire landing page as a 500. This test runs the empty-state landing-page render and asserts that
     * (a) it returns 200, (b) every tab's panel <div> is present, (c) every tab's panel contains some HTML body content (not an empty <div>).
     *
     * The empty-states.test.ts suite covers empty-state rendering of the Channels, Profiles, Tags, and Streams surfaces; this suite's job here is the basic
     * survival check: empty seed must not crash any tab generator.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/"));

    assert.equal(response.status, 200, "landing page must render 200 against an empty seed (no generator may throw)");

    const html = await response.text();

    for(const category of TAB_CATEGORIES) {

      const panelPattern = new RegExp("<div id=\"panel-" + category + "\"[^>]*class=\"tab-panel(?: active)?\"[^>]*role=\"tabpanel\">([\\s\\S]*?)<\\/div>");
      const panelMatch = panelPattern.exec(html);

      assert.ok(panelMatch, "panel-" + category + " <div> must be rendered");

      const body = panelMatch[1] ?? "";

      assert.ok(body.trim().length > 0, "panel-" + category + " body must contain rendered content (non-empty against empty seed)");
    }
  });
});
