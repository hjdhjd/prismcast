/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * filter-combinations.test.ts: Integration coverage for the channel-table panel under combinations of service list, sort, and column-visibility settings.
 * Each individual mechanism is covered on its own, but their COMBINATION is not - and combinations are where regressions hide. A
 * mutation that "preserved sort" while quietly resetting visibleColumns, or "applied service list" while crashing on an empty visibleColumns array, would
 * not surface in any single-dimension test.
 *
 * The architectural surface under test is generateChannelsPanel() in src/routes/config/channels/table.ts. The panel reads:
 *   - serviceOrder via getServiceOrder() / getVisibleChannels() (the service list dimension).
 *   - CONFIG.channels.channelSortField / channelSortDirection (sort dimension).
 *   - CONFIG.channels.visibleColumns (column-visibility dimension).
 *
 * Each test seeds a non-default value on each axis it cares about (via mutateServiceOrder / mutateChannelDisplayPrefs), renders the panel, and asserts
 * structural reflection of the dimension. The "preservation" tests mutate one axis after another and assert the previously-set axis is unchanged at render time.
 *
 * The fixtures are the Hulu icon the Services link draws for a list naming it, the list naming the channel websites alone, and the predefined channel catalog the panel
 * renders; no user channels are seeded.
 */

import { OPTIONAL_COLUMNS, generateChannelsPanel } from "../../../src/routes/config/channels/table.ts";
import { bootApp, createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { mutateChannelDisplayPrefs } from "../../../src/config/channels/pageState.ts";
import { mutateServiceOrder } from "../../../src/config/services/services.ts";

// The Services link's strip of icons, holding Hulu's.
const LINK_HULU = /<span class="services-link-icons">.*data-logo-only>Hulu<\/span>/;

describe("generateChannelsPanel - service list / sort / column visibility combinations", () => {

  test("service list + sort + column visibility combined: each dimension is reflected in the rendered panel", async () => {

    /* The combinatorial baseline. Set a non-default value on every dimension and assert the rendered panel reflects all three:
     *   - serviceOrder = ["hulu"] - the Services link must draw Hulu's icon.
     *   - sortField = "channelNumber", sortDirection = "desc" - the table's data-sort-field / data-sort-dir attributes must reflect this.
     *   - visibleColumns = ["channelNumber"] - the table's class list must include the hide classes of a representative hidden pair (hide-col-stationid
     *     and hide-col-tags), and must NOT include hide-col-chnum for the visible column.
     *
     * A regression in any single dimension would show up here as a failing assertion on its specific marker; a regression in dimension interaction (e.g., a
     * mutation pipeline that resets columns when the list is set) would surface as a divergence between the input mutations and the output markers. The list is
     * cleared at the end, since it outlives the context.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      await mutateChannelDisplayPrefs({ channelSortDirection: "desc", channelSortField: "channelNumber", visibleColumns: ["channelNumber"] });

      const html = generateChannelsPanel();

      // Service list dimension: the link draws Hulu's icon.
      assert.match(html, LINK_HULU, "the Services link must draw Hulu's icon when serviceOrder includes hulu");

      // Sort dimension: the table's data-sort-field and data-sort-dir reflect the mutation.
      assert.match(html, /<table class="[^"]*"[^>]*data-sort-field="channelNumber"[^>]*data-sort-dir="desc"/,
        "table carries data-sort-field=channelNumber and data-sort-dir=desc");

      // Column visibility dimension: visibleColumns=["channelNumber"] means the channelNumber column is visible (no hide-col-chnum class) and every other
      // optional column is hidden (hide-col-* class present). We assert against a representative subset; the full enumeration is not necessary because the loop
      // in the renderer iterates OPTIONAL_COLUMNS uniformly.
      const tableClassMatch = /<table class="([^"]+)"/.exec(html);

      assert.ok(tableClassMatch, "table element must be present");

      const tableClasses = tableClassMatch[1] ?? "";

      assert.equal(tableClasses.includes("hide-col-chnum"), false, "hide-col-chnum must be absent (channelNumber is visible)");
      assert.equal(tableClasses.includes("hide-col-stationid"), true, "hide-col-stationid must be present (stationId is hidden)");
      assert.equal(tableClasses.includes("hide-col-tags"), true, "hide-col-tags must be present (tags is hidden)");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("changing sort after a service list is set leaves the list active in the rendered panel", async () => {

    /* Mutation-order independence: the order in which the user interacts with the list and sort must not matter. We set the list first, then change the sort,
     * and assert the list is STILL active when the panel renders. This asserts the absence of any side-effect coupling in mutateChannelDisplayPrefs that would
     * accidentally clear serviceOrder.
     *
     * The mutateChannelDisplayPrefs implementation in pageState.ts writes only the fields the request supplies, through one process write; if that write accidentally
     * reached serviceOrder and reset it, this test would fail. The list is cleared at the end, since it outlives the context.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      await mutateChannelDisplayPrefs({ channelSortField: "name" });

      const html = generateChannelsPanel();

      assert.match(html, LINK_HULU, "the Services link must still draw Hulu's icon after a sort mutation");
      assert.match(html, /data-sort-field="name"/, "sort field reflects the new value");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("changing column visibility after a service list is set leaves the list active in the rendered panel", async () => {

    /* Symmetric to the sort-change test. visibleColumns is a different shape (array vs. scalar), which its PROCESS_FIELDS state rule compares by its members
     * rather than as a string, so the persistence path is independently exercised - a regression in only the array branch of mutateChannelDisplayPrefs would
     * surface here, not in the prior test. The list is cleared at the end, since it outlives the context.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      await mutateChannelDisplayPrefs({ visibleColumns: [ "channelNumber", "stationId" ] });

      const html = generateChannelsPanel();

      assert.match(html, LINK_HULU, "the Services link must still draw Hulu's icon after a visibleColumns mutation");

      const tableClassMatch = /<table class="([^"]+)"/.exec(html);

      assert.ok(tableClassMatch, "table element must be present");

      const tableClasses = tableClassMatch[1] ?? "";

      assert.equal(tableClasses.includes("hide-col-chnum"), false, "channelNumber column must be visible (no hide-col-chnum)");
      assert.equal(tableClasses.includes("hide-col-stationid"), false, "stationId column must be visible (no hide-col-stationid)");
      assert.equal(tableClasses.includes("hide-col-tags"), true, "tags column must be hidden (visibleColumns excludes it)");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("clearing the service list does not reset the previously-set sort or column-visibility preferences", async () => {

    /* The "list and prefs are distinct" contract. A user clearing the list should restore the full listing without losing their sort/columns choices -
     * those are display preferences, not the list. mutateServiceOrder([]) writes an empty array and updates the in-memory cache; it MUST not touch
     * channelSortField, channelSortDirection, or visibleColumns. Render after the clear and assert sort + columns survive.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      await mutateChannelDisplayPrefs({ channelSortDirection: "desc", channelSortField: "channelNumber", visibleColumns: ["channelNumber"] });
    } finally {

      // The clear is this row's subject, and it runs whether or not the display-prefs write landed, so the list never outlives the row.
      await mutateServiceOrder([]);
    }

    const html = generateChannelsPanel();

    // Service list cleared: the link reads Services alone.
    assert.match(html, /<span class="services-link-icons"><\/span>/, "the Services link draws no icon when the list is empty");

    // Sort and columns survive.
    assert.match(html, /data-sort-field="channelNumber"[^>]*data-sort-dir="desc"/, "sort survives a list-clearing mutation");

    const tableClassMatch = /<table class="([^"]+)"/.exec(html);

    assert.ok(tableClassMatch, "table element must be present");

    const tableClasses = tableClassMatch[1] ?? "";

    assert.equal(tableClasses.includes("hide-col-stationid"), true, "stationId hide class survives a list-clearing mutation (column was hidden before)");
    assert.equal(tableClasses.includes("hide-col-chnum"), false, "channelNumber visibility survives a list-clearing mutation (column was visible before)");
  });

  test("a list naming the channel websites alone beside a sort: the link draws the globe alone, and the sort holds", async () => {

    /* The channel websites alone save as ["direct"], which the link draws as the globe rather than a service's icon. A sort set beside it holds, as it does beside a
     * list naming services. The list is cleared at the end, since it outlives
     * the context.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["direct"]);

    try {

      await mutateChannelDisplayPrefs({ channelSortField: "name" });

      const html = generateChannelsPanel();

      assert.match(html, /<span class="services-link-icons"><span class="provider-generic-icon"[^>]*><svg/, "the link draws the globe");
      assert.doesNotMatch(html, /<span class="services-link-icons">.*data-logo-only/, "and no service's icon");
      assert.match(html, /data-sort-field="name"/, "the sort holds beside the list");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("hiding all optional columns does not crash the renderer; the table renders with every hide-col-* class", async () => {

    /* Edge case: visibleColumns = empty array means EVERY optional column is hidden. The renderer must produce a structurally valid table -
     * the hide classes are applied uniformly, the table element is still emitted, and the panel render returns successfully. A regression that assumed
     * visibleColumns had at least one entry (NPE on a forEach over a derived collection, or an assumption about column counts) would surface here.
     *
     * We use bootApp + a real GET / instead of a bare panel call to verify the FULL landing-page render path also survives. A panel that renders cleanly in
     * isolation but breaks when wrapped by the landing-page handler would slip past a panel-only assertion.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannelDisplayPrefs({ visibleColumns: [] });

    const { urlFor } = await bootApp(ctx);
    const response = await fetch(urlFor("/"));

    assert.equal(response.status, 200, "landing page must render 200 with visibleColumns=[]");

    const html = await response.text();

    // Every optional column must carry its hide class. The loop walks OPTIONAL_COLUMNS itself and matches each hide class as a whole token of the rendered
    // table classes, so a column added there is checked here without an edit.
    const tableClassMatch = /<table class="([^"]+)"/.exec(html);

    assert.ok(tableClassMatch, "table element must be present even when visibleColumns is empty");

    const tableClasses = (tableClassMatch[1] ?? "").split(" ");

    for(const column of OPTIONAL_COLUMNS) {

      const cssClass = "hide-" + column.cssClass;

      assert.ok(tableClasses.includes(cssClass), cssClass + " must be present when its column is hidden");
    }
  });
});
