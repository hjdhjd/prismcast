/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hash-navigation.test.ts: Integration coverage for the server side of the URL-hash navigation contract. The server produces stable, URL-independent HTML that
 * carries no tab selection; all hash and tab selection is client-side.
 *
 * The server's role in tab/hash selection is structurally NIL. The landing page handler renders every tab button, subtab button and panel unselected, and the
 * page's entry, named in the head, runs the page's tab selection (src/webui/tabs/selection.ts) before the first paint: it reads window.location.hash and the saved
 * choices and records each tab group's selection on the root element, and the stylesheet shows the selected panels from there. No req.query consultation, no hash
 * hint via header, no server-side variation by URL.
 *
 * Therefore the server-side contract is narrow: GET / produces stable, URL-independent HTML; the selection's own choices are unit-tested in
 * src/routes/kit/pageWrapper.test.ts, and the browser rows hold every painted frame to them. The tests below assert exactly that:
 *
 *   1. URL query parameters do not influence the response - GET /?tab=channels and GET /?something=else produce HTML byte-identical to GET /. Asserts the guarantee
 *      that the server never interprets hash or query state.
 *   2. No subtab carries a selection inside the rendered tabs - every channels and config subtab button and panel renders unselected.
 *   3. Every tab content generator renders successfully against an empty seed state. Defensive coverage: a content generator that throws on empty data
 *      becomes a 500 on the landing page.
 *   4. Every tab bar renders the roles and names a screen reader reads it by: a named tablist whose tabs each control a tabpanel naming them, every id once.
 *
 * Architectural note: an HTML-aware DOM library would simplify the assertions but adds a dependency for one suite. The substring/regex approach matches the
 * pattern established by channels-table.test.ts and wizard-modal.test.ts; the tests stay legible and focused.
 */

import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

// The top-level tabs in source order. Drives the parameterized per-tab assertions of test 3.
const TAB_CATEGORIES = [ "overview", "channels", "logs", "config", "help" ] as const;

describe("GET / - server-side hash/tab navigation contract", () => {

  test("server ignores URL query parameters for tab activation: GET /?tab=channels emits HTML byte-identical to GET /", async () => {

    /* The negative case. The server-side contract is "stable HTML regardless of URL state"; the client-side controller is responsible for hash-driven
     * activation after page load. This test asserts that absence by comparing two responses: one with a query string, one without. They must be byte-identical
     * past the process's own readings.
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

    // The Overview reads the process's own running time and memory as the page renders, so each body sets those readings aside and the rest is compared.
    const bodies = await Promise.all(responses.map(async (response) => (await response.text())
      .replace(/<span class="overview-(?:memory|uptime)">[^<]*<\/span>/g, "")));

    assert.equal(bodies[0], bodies[1], "GET /?tab=channels emits the same HTML as GET / (server does not consult req.query for tab activation)");
    assert.equal(bodies[0], bodies[2], "GET / with arbitrary query parameters emits the same HTML as GET / (server query is structurally ignored)");
  });

  test("no subtab carries a selection in the served HTML: every channels and config subtab button and panel renders unselected", async () => {

    /* Each of the multi-subtab top-level tabs (channels, config) renders its subtab buttons and panels with no selection of their own, because the page's tab
     * selection records each subtab group's choice on the root element and the stylesheet shows the panel and marks the button from there.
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

    /* The hash #channels/services reaches the subtab through the page's tab selection and the handler every subtab shares, which record the subtab's name on the
     * root element, where the stylesheet shows the panel with that name under the channels prefix, so a server render holding the button and the panel keeps the hash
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
    assert.ok(html.includes("<div id=\"channels-subtab-services\" class=\"channels-subtab-panel\" role=\"tabpanel\" aria-labelledby=\"channels-tab-services\">"),
      "the panel the hash names must be present and inactive");

    const order = [ "channels", "services", "custom-profiles" ].map((name) => html.indexOf("data-channels-subtab=\"" + name + "\""));

    assert.deepEqual(order, order.toSorted((left, right) => left - right), "the subtabs read Channels, Services, Custom Profiles");
  });

  test("every tab bar served is a named tablist whose every tab controls a tabpanel the page holds that names it, and every id the bars and panels carry stands " +
    "once on the page", async () => {

    /* A screen reader names a bar as the focus enters it, and a panel by its role and the tab its aria-labelledby names, so each tab's panel is a tabpanel naming
     * that tab, the tab of its own bar, and every tabpanel is some tab's. An id held twice resolves to the first element holding it, so every id stands once on the
     * page: the main tab and the Channels subtab that share the name channels each hold an id of their own.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const html = await (await fetch(urlFor("/"))).text();
    const attribute = (tag: string, name: string): string => new RegExp("\\s" + name + "=\"([^\"]*)\"").exec(tag)?.[1] ?? "";
    const bars = Array.from(html.matchAll(/(<div [^>]*role="tablist"[^>]*>)([\s\S]*?)<\/div>/g), ([ , tag = "", body = "" ]) => ({

      name: attribute(tag, "aria-label"),
      tabs: Array.from(body.matchAll(/<button [^>]*role="tab"[^>]*>/g), ([button]) => ({ controls: attribute(button, "aria-controls"), id: attribute(button, "id") }))
    }));
    const panels = new Map(Array.from(html.matchAll(/<div [^>]*role="tabpanel"[^>]*>/g), ([tag]) => [ attribute(tag, "id"), attribute(tag, "aria-labelledby") ]));
    const tabs = bars.flatMap((bar) => bar.tabs);

    assert.ok(bars.length > 0, "precondition: the page serves its tab bars");

    for(const bar of bars) {

      assert.notEqual(bar.name, "", "each tablist carries its name");
      assert.ok(bar.tabs.length > 1, bar.name + " holds its tabs");

      for(const tab of bar.tabs) {

        assert.notEqual(tab.id, "", "each tab of " + bar.name + " carries its id");
        assert.equal(panels.get(tab.controls), tab.id, tab.id + " controls a tabpanel the page holds, which names it");
      }
    }

    assert.deepEqual(Array.from(panels.keys()).toSorted(), tabs.map((tab) => tab.controls).toSorted(), "every tabpanel on the page is a tab's panel");
    assert.deepEqual([ ...tabs.map((tab) => tab.id), ...panels.keys() ].filter((id) => html.match(new RegExp("\\sid=\"" + id + "\"", "g"))?.length !== 1), [],
      "every id the bars and panels carry stands once on the page");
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

      const panelPattern = new RegExp("<div id=\"panel-" + category + "\"[^>]*class=\"tab-panel(?: active)?\"[^>]*role=\"tabpanel\" aria-labelledby=\"main-tab-" +
        category + "\">([\\s\\S]*?)<\\/div>");
      const panelMatch = panelPattern.exec(html);

      assert.ok(panelMatch, "panel-" + category + " <div> must be rendered");

      const body = panelMatch[1] ?? "";

      assert.ok(body.trim().length > 0, "panel-" + category + " body must contain rendered content (non-empty against empty seed)");
    }
  });
});
