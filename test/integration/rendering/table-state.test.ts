/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * table-state.test.ts: Integration coverage for the channel-table state aggregator (buildChannelTableState), the patch builder (buildChannelTablePatch), and
 * the tag-vocabulary renderers (generateTagFilterContent, generateTagManagerBody) - composed against real channel state populated through the integration
 * harness rather than against synthetic listings. The unit tier (src/routes/config/channels/table.test.ts) covers each function's local guarantees in
 * isolation: counts.total = predefined+user, counts.enabled+counts.disabled = total, the patch shape carries counts/hdhrCounts/rows/scopeCounts, the tag
 * markers' wrapper classes appear, etc. Those are stable guarantees that hold regardless of state. This suite tests the independent surface: how the helpers
 * RESPOND to mutations through real production write paths - disabling a predefined channel, applying a service list, customizing a field, requesting a
 * patch for multiple keys at once. The bug class this catches is patch-shape regressions (too few or too many rows in the response) and state-class drift
 * (a row missing the disabled/unavailable class even though the underlying state is correct).
 *
 * Companion suite: test/integration/rendering/channels-table.test.ts asserts generateChannelRowHtml's canonical/variant/override visual classes against
 * generateChannelRowHtml directly. This suite extends to the patch path - the same state classes must travel through buildChannelTablePatch onto the rendered
 * row HTML, because every CRUD endpoint response uses that path to refresh the client-side table.
 */

import { afterEach, describe, test } from "node:test";
import { buildChannelTablePatch, buildChannelTableState, generateChannelRowHtml, generateTagFilterContent,
  generateTagManagerBody } from "../../../src/routes/config/channels/table.ts";
import { createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { disablePredefinedChannels, enablePredefinedChannels } from "../../../src/config/channels/pageState.ts";
import { getServiceGroup, getServiceTagForChannel, setServiceOrder } from "../../../src/config/services/services.ts";
import type { ChannelTablePatch } from "../../../src/routes/config/channels/table.shared.ts";
import assert from "node:assert/strict";
import { firstOf } from "../../../src/testing.helpers.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";

// PREDEFINED_KEY is a multi-service predefined channel with variants, which makes it suitable for predefined-state assertions: it exists in the catalog by
// default, carries a service tag, and supports user overrides.
const PREDEFINED_KEY = "abc";

// A patch row's display row HTML, the empty string for a remove row, which carries only its key.
function displayRowOf(row: ChannelTablePatch["rows"][number]): string {

  return (row.action === "update") ? row.displayRow : "";
}

describe("buildChannelTablePatch - composition against real channel state", () => {

  afterEach(() => {

    // Reset the service list to the no-list state. Disabled-predefined state is per-test - each test that disables a channel re-enables it before
    // exiting because the process write to config.json lands in the per-test tmp data dir, but the in-memory CONFIG.channels.disabledPredefined list is
    // process-wide.
    setServiceOrder([]);
  });

  test("returns rows ONLY for the affected keys (not the full listing)", async () => {

    /* The most common patch-shape regression: a CRUD endpoint asks for a single-key update and gets the full table back. The wire-level symptom is bloated
     * response bodies on every save; the architectural symptom is patch-shape drift between the SSOT and the consuming endpoints. We seed three real channels
     * (one predefined, one user-only, one user-override on a predefined) and request a patch for ONE of them. The response must contain exactly one row.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["custom-row"] = { name: "Custom", url: "https://example.test/custom" };
      data.channels[PREDEFINED_KEY] = { channelNumber: 99 };
    });

    const patch = buildChannelTablePatch([PREDEFINED_KEY]);

    assert.equal(patch.rows.length, 1, "exactly one row when one key is requested");

    const row = firstOf(patch.rows, "first patch row");

    assert.equal(row.key, PREDEFINED_KEY, "row key matches the requested key");
    assert.equal(row.action, "update", "an existing key produces an update action");
  });

  test("the patch row HTML matches generateChannelRowHtml for the same key (single source of truth)", async () => {

    /* The patch builder is documented as the single source of truth for refresh-after-mutation responses, and generateChannelRowHtml is the single source of
     * truth for full page-load row rendering. Both paths must produce byte-identical HTML for the same channel state - if they ever diverge, a save would
     * show different markup than a page reload, and the user-visible bug is "the table looks different after I saved than after I refreshed."
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Customize the predefined channel so the row carries the channel-override class, exercising a non-default rendering path.
    await mutateChannels((data) => {

      data.channels[PREDEFINED_KEY] = { channelNumber: 7 };
    });

    const patchRow = firstOf(buildChannelTablePatch([PREDEFINED_KEY]).rows, "patch row");
    const directRow = generateChannelRowHtml(PREDEFINED_KEY);

    assert.equal(patchRow.action, "update");
    assert.equal(displayRowOf(patchRow), directRow, "patch displayRow must equal generateChannelRowHtml's display row");
  });

  test("a disabled predefined channel renders with the channel-disabled class in the patch row HTML", async () => {

    /* The user disables a predefined channel via the column toggle. The patch response that flows back must mark the row with the channel-disabled CSS class
     * so the client-side renderer can apply the visual treatment. A regression that drops the class would render disabled channels with the same opacity as
     * enabled ones - operators have no visual cue that a channel is off.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Verify the baseline: the row is NOT marked disabled before we disable it. This is the matched-pair check.
    const beforeRow = firstOf(buildChannelTablePatch([PREDEFINED_KEY]).rows, "row before disable");

    assert.equal(beforeRow.action, "update");
    assert.doesNotMatch(displayRowOf(beforeRow), /\bclass="[^"]*\bchannel-disabled\b/, "enabled rows must NOT carry channel-disabled");

    // Disable, request a fresh patch, assert the class appears.
    await disablePredefinedChannels([PREDEFINED_KEY]);

    const afterRow = firstOf(buildChannelTablePatch([PREDEFINED_KEY]).rows, "row after disable");

    assert.equal(afterRow.action, "update", "the row stays in the patch as an update (not removed) because the channel is hidden, not deleted");
    assert.match(displayRowOf(afterRow), /\bclass="[^"]*\bchannel-disabled\b/, "disabled predefined rows MUST carry the channel-disabled class");

    // Re-enable the predefined channel before exiting. The disabledPredefined list is process-wide in-memory state, and the suite-level afterEach intentionally
    // resets only the service list, not this list, so leaving the channel disabled would leak into later tests.
    await enablePredefinedChannels([PREDEFINED_KEY]);
  });

  test("a channel off the service list renders with the channel-unavailable class in the patch row HTML", async () => {

    /* The running service list, which setServiceOrder sets below, hides channels whose service tag is not in the enabled list. Production keeps the row in the DOM
     * with reduced visibility CSS (channel-unavailable) rather than removing it - the row stays sortable and the count totals stay consistent across list
     * changes. We use "amcthrillers" because it carries only sling and yttv variants - no "direct" tag. The "direct" tag is structurally always enabled
     * (isServiceTagEnabled returns true for "direct" regardless of the list), so a channel like "abc" that has a direct/network-owned variant can never be
     * off the list. Any test asserting the channel-unavailable class must use a channel without a direct variant.
     */
    const ONE_SERVICE_KEY = "amcthrillers";

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const tag = getServiceTagForChannel(ONE_SERVICE_KEY);

    assert.ok(tag && (tag.length > 0), "predefined channel must have a resolvable service tag for this scenario to be valid");
    assert.notEqual(tag, "direct", "the channel must NOT have a direct tag - direct is always enabled, defeating the test");

    // Baseline assertion before applying the list.
    const beforeRow = firstOf(buildChannelTablePatch([ONE_SERVICE_KEY]).rows, "row before the list");

    assert.doesNotMatch(displayRowOf(beforeRow), /\bclass="[^"]*\bchannel-unavailable\b/, "rows with no list applied must NOT carry channel-unavailable");

    // Apply a list that includes a deliberately unmatching tag - none of amcthrillers' service tags match "this-tag-matches-nothing".
    setServiceOrder(["this-tag-matches-nothing"]);

    const afterRow = firstOf(buildChannelTablePatch([ONE_SERVICE_KEY]).rows, "row after the list");

    assert.match(displayRowOf(afterRow), /\bclass="[^"]*\bchannel-unavailable\b/, "rows off the service list MUST carry the channel-unavailable class");
  });

  test("a channel with every source off renders with its own class in the patch row, and the summary counts it as disabled as it does one off the list", async () => {

    /* A channel with every source switched off stays in view where one the list leaves out hides, so each row carries its own class, but neither can tune and the
     * playlist leaves each out, so the summary counts each as disabled. We use "amcthrillers" for each shape because it carries no "direct" source: first with its every
     * source off under no list, then under a list naming none of its services.
     */
    const KEY = "amcthrillers";

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const baseline = buildChannelTableState().counts.disabled;
    const sources = getServiceGroup(KEY)?.variants.map((variant) => variant.key) ?? [];

    assert.ok(sources.length > 0, "precondition: the channel holds sources");

    await mutateChannels((data) => {

      data.channelSources[KEY] = { off: sources };
    });

    const off = displayRowOf(firstOf(buildChannelTablePatch([KEY]).rows, "row with every source off"));

    assert.match(off, /\bclass="[^"]*\bchannel-sources-off\b/, "the row carries the class that stays in view");
    assert.doesNotMatch(off, /\bclass="[^"]*\bchannel-unavailable\b/, "and not the class that hides");
    assert.equal(buildChannelTableState().counts.disabled, baseline + 1, "the summary counts it as disabled");

    await mutateChannels((data) => {

      Reflect.deleteProperty(data.channelSources, KEY);
    });
    setServiceOrder(["this-tag-matches-nothing"]);

    const unlisted = displayRowOf(firstOf(buildChannelTablePatch([KEY]).rows, "row the list leaves out"));

    assert.match(unlisted, /\bclass="[^"]*\bchannel-unavailable\b/, "the row the list leaves out carries the class that hides");
    assert.doesNotMatch(unlisted, /\bclass="[^"]*\bchannel-sources-off\b/, "and not the class that stays in view");
    assert.ok(buildChannelTableState().counts.disabled > baseline, "the summary counts it as disabled too");
  });

  test("a row holds no service tag attribute for the page to read, because the server renders each row's state", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.doesNotMatch(displayRowOf(firstOf(buildChannelTablePatch([PREDEFINED_KEY]).rows, "row")), /data-provider-tags/);
  });
});

describe("buildChannelTableState - composition against real channel state", () => {

  test("disabling a predefined channel decrements counts.enabled and increments counts.disabled (no total drift)", async () => {

    /* The summary counts feed the channel summary line above the table ("200 channels (190 predefined, 10 user)", followed by the enabled and disabled
     * counts). A regression that miscounts disabled channels surfaces as a wrong summary number, which operators notice immediately. The unit suite locks the
     * local rules (total = enabled + disabled, total = predefined + user); this test asserts the transition - a single disable mutation must move exactly one
     * channel from enabled to disabled with no change in total or in user/predefined splits.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const before = buildChannelTableState();

    await disablePredefinedChannels([PREDEFINED_KEY]);

    const after = buildChannelTableState();

    assert.equal(after.counts.total, before.counts.total, "total must NOT change - the channel still exists, just disabled");
    assert.equal(after.counts.disabled, before.counts.disabled + 1, "disabled count increments by exactly one");
    assert.equal(after.counts.enabled, before.counts.enabled - 1, "enabled count decrements by exactly one (mirror of disabled)");
    assert.equal(after.counts.predefined, before.counts.predefined, "predefined/user split is unchanged - disable does not move the channel between buckets");

    await enablePredefinedChannels([PREDEFINED_KEY]);
  });

  test("scopeCounts reflect the predefined East/Pacific/all distribution and stay consistent with counts", async () => {

    /* The scopeCounts feed the Quick Actions scope toggles (All Predefined, East Variants, Pacific Variants), each rendered as "N of M enabled". Each scope
     * reports its own enabled/total, so a regression that miscomputes one would surface as an asymmetric pair of toggles (e.g., East Variants at "50 of 100
     * enabled" against Pacific Variants at "0 of 100 enabled" when both should match). We assert the structural rule: each scope's total is non-negative,
     * enabled <= total, and scopeCounts.all.total bounds the per-scope totals.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const state = buildChannelTableState();

    assert.ok(state.scopeCounts.all.total > 0, "the predefined catalog must be non-empty in the test fixture");
    assert.ok(state.scopeCounts.east.enabled <= state.scopeCounts.east.total, "East enabled cannot exceed East total");
    assert.ok(state.scopeCounts.pacific.enabled <= state.scopeCounts.pacific.total, "Pacific enabled cannot exceed Pacific total");
    assert.ok(state.scopeCounts.east.total <= state.scopeCounts.all.total, "East total cannot exceed all-scope total");
    assert.ok(state.scopeCounts.pacific.total <= state.scopeCounts.all.total, "Pacific total cannot exceed all-scope total");
  });
});

describe("tag vocabulary renderers", () => {

  test("generateTagManagerBody includes a list entry for every tag in the active vocabulary", async () => {

    /* The tag manager modal lists every tag in the active vocabulary so operators can rename or delete them. A regression that omits a tag from the list
     * makes that tag invisible to the operator - they cannot edit it through the UI. We seed two user tags via mutateChannels' tag registry, then assert each
     * one shows up in the rendered HTML as a tag-manager-item with the tag's display name.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.tagRegistry.tags = [ ...data.tagRegistry.tags, "TestTagOne", "TestTagTwo" ];
    });

    const html = generateTagManagerBody();

    assert.match(html, /data-tag="TestTagOne"/, "manager body must include TestTagOne as a tag-manager-item data attribute");
    assert.match(html, /data-tag="TestTagTwo"/, "manager body must include TestTagTwo as a tag-manager-item data attribute");
    assert.match(html, /tag-manager-input/, "the input field is present so operators can add new tags");
  });

  test("generateTagFilterContent emits a list checkbox for every tag in the active vocabulary", async () => {

    /* The tag filter dropdown drives the channels-table tag column filter. Every active vocabulary tag must appear as a tag-filter-checkbox so operators can
     * toggle column visibility per-tag. The renderer also emits a "Show None" toggle below the divider when the vocabulary is non-empty - we assert that
     * boundary too because an empty divider+toggle on an empty vocabulary would be a layout regression.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.tagRegistry.tags = [ ...data.tagRegistry.tags, "FilterTagAlpha", "FilterTagBeta" ];
    });

    const html = generateTagFilterContent();

    assert.match(html, /class="tag-filter-checkbox"[^>]*data-tag="FilterTagAlpha"/, "filter content emits a checkbox for FilterTagAlpha");
    assert.match(html, /class="tag-filter-checkbox"[^>]*data-tag="FilterTagBeta"/, "filter content emits a checkbox for FilterTagBeta");
    assert.match(html, /id="tag-filter-toggle"/, "non-empty vocabulary emits the Show None toggle below the divider");
  });
});
