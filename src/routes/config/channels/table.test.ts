/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * table.test.ts: Tests for the channel-table rendering helpers. Coverage focuses on the public surface that other modules consume - the column-definition
 * constants, the buildChannelTableState aggregator, and the buildChannelTablePatch builder. The HTML-generating helpers (generateChannelRowHtml,
 * generateChannelEditor, generateChannelsPanel, generateTagFilterContent, generateTagManagerBody) emit large strings that are
 * exercised end-to-end by the panel route handlers; we test only that they return non-empty strings and include the expected key fragments rather than diffing
 * the full markup.
 */

import { OPTIONAL_COLUMNS, VALID_OPTIONAL_COLUMNS, buildChannelTablePatch, buildChannelTableState, generateChannelRowHtml, generateChannelToolbar,
  generateChannelsPanel, generateTagFilterContent, generateTagManagerBody } from "./table.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getActiveTagVocabulary, getChannelEffectiveTags, setTagRegistry, transformChannelTags } from "../../../config/channels/tagRegistry.ts";
import { getResolvedChannel, getSourceDomain, getSourceLabel, setServiceOrder } from "../../../config/services/services.ts";
import { initializeUserChannels, mutateChannels } from "../../../config/channels/store/loadedChannels.ts";
import { markSignInNeedsLogin, markSignInVerified } from "../../../config/services/health/signInHealth.ts";
import { markSourceFailed, markSourcePlayed } from "../../../config/services/health/sourceHealth.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { ACTIONS } from "../../kit/clientActions.shared.ts";
import { CHANNEL_KEY_PATTERN } from "../../../config/channels/channelValidation.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { MarkedTune } from "../../../config/services/health/sourceHealth.ts";
import { TAG_NAME_PATTERN } from "../../../config/channels/userChannels.shared.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { VALID_SORT_FIELDS } from "../../../config/channels/channelSort.ts";
import assert from "node:assert/strict";
import { firstOf } from "../../../testing.helpers.ts";
import { generateBadge } from "../../kit/components.shared.ts";
import { generateChannelEditor } from "./editor.ts";
import { getChannelListing } from "../../../config/channels/userChannels.ts";
import { initializeDataDir } from "../../../config/paths.ts";
import { loadHealthState } from "../../../config/services/health/healthFile.ts";
import os from "node:os";
import path from "node:path";
import { resetSourceDemotion } from "../../../config/services/demotion.ts";

/**
 * Builds what a tune of a source names in its result: the source's channel and domain as a tune of it resolves them.
 * @param sourceKey - The source's key.
 * @returns The marked tune.
 */
function tuneOfSource(sourceKey: string): MarkedTune {

  const channel = getResolvedChannel(sourceKey);

  assert.ok(channel, "precondition: the source resolves");

  return { channel, domain: getSourceDomain(sourceKey), source: sourceKey };
}

describe("OPTIONAL_COLUMNS", () => {

  test("declares the six expected optional column field names", () => {

    // Lock the SSOT for which columns the user can show/hide. The set is consumed by VALID_OPTIONAL_COLUMNS and by the prefs validator, so a regression that
    // adds or removes a column field would surface here as a clear diff before the prefs endpoint quietly accepts an unsupported column.
    const fields = OPTIONAL_COLUMNS.map((c) => c.field).toSorted();

    assert.deepEqual(fields, [ "channelNumber", "channelSelector", "hdhrEnabled", "profile", "stationId", "tags" ]);
  });

  test("every column carries the structural fields the renderer expects (align, cssClass, field, label, width)", () => {

    for(const col of OPTIONAL_COLUMNS) {

      assert.equal(typeof col.align, "string", "align is a string");
      assert.equal(typeof col.cssClass, "string", "cssClass is a string");
      assert.equal(typeof col.field, "string", "field is a string");
      assert.equal(typeof col.label, "string", "label is a string");
      assert.equal(typeof col.width, "string", "width is a string");
    }
  });

  test("preserves a stable column order (number, hdhr, stationId, profile, selector, tags) so the table layout does not silently drift", () => {

    // The order is the rendered column order. Changing it would re-arrange every channel table in production.
    assert.deepEqual(
      OPTIONAL_COLUMNS.map((c) => c.field),
      [ "channelNumber", "hdhrEnabled", "stationId", "profile", "channelSelector", "tags" ]
    );
  });
});

describe("VALID_OPTIONAL_COLUMNS", () => {

  test("contains exactly the field names declared by OPTIONAL_COLUMNS", () => {

    // The validator set is derived from OPTIONAL_COLUMNS. Lock that derivation so a future hand-coded set divergence is impossible.
    assert.equal(VALID_OPTIONAL_COLUMNS.size, OPTIONAL_COLUMNS.length, "size matches column count");

    for(const col of OPTIONAL_COLUMNS) {

      assert.equal(VALID_OPTIONAL_COLUMNS.has(col.field), true, "validator includes " + col.field);
    }
  });

  test("rejects unknown column field names (negative test for the prefs endpoint validator)", () => {

    assert.equal(VALID_OPTIONAL_COLUMNS.has("definitely-not-a-real-column"), false);
    assert.equal(VALID_OPTIONAL_COLUMNS.has(""), false);
  });
});

describe("buildChannelTableState", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-table-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns counts and scopeCounts derived from the current channel listing", () => {

    const state = buildChannelTableState();

    assert.ok(state.counts, "channel-table state should carry a counts object");
    assert.equal(typeof state.counts.disabled, "number");
    assert.equal(typeof state.counts.enabled, "number");
    assert.equal(typeof state.counts.predefined, "number");
    assert.equal(typeof state.counts.total, "number");
    assert.equal(typeof state.counts.user, "number");
    assert.ok(state.scopeCounts, "channel-table state should carry a scopeCounts object");
    assert.ok(state.scopeCounts.all, "scopeCounts.all should be present");
    assert.ok(state.scopeCounts.east, "scopeCounts.east should be present");
    assert.ok(state.scopeCounts.pacific, "scopeCounts.pacific should be present");
  });

  test("counts.total equals counts.predefined + counts.user (every entry is one or the other)", () => {

    const { counts } = buildChannelTableState();

    assert.equal(counts.total, counts.predefined + counts.user);
  });

  test("counts.enabled + counts.disabled equals counts.total (every entry is enabled or disabled)", () => {

    const { counts } = buildChannelTableState();

    assert.equal(counts.enabled + counts.disabled, counts.total);
  });

  test("accepts a pre-fetched listing parameter rather than recomputing", () => {

    // Passing an empty listing proves the builder counts the listing it is handed rather than recomputing it, because the real listing is non-empty.
    const state = buildChannelTableState([]);

    assert.equal(state.counts.total, 0);
    assert.equal(state.counts.enabled, 0);
    assert.equal(state.counts.disabled, 0);
  });
});

describe("buildChannelTablePatch", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-patch-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns a patch shape with counts, hdhrCounts, rows, and scopeCounts for an empty affected-keys list", () => {

    const patch = buildChannelTablePatch([]);

    assert.ok(patch.counts, "channel-table patch should carry a counts object");
    assert.ok(patch.hdhrCounts, "channel-table patch should carry an hdhrCounts object");
    assert.deepEqual(patch.rows, []);
    assert.ok(patch.scopeCounts, "channel-table patch should carry a scopeCounts object");
  });

  test("a patch of no rows carries every count, the tag counts among them while the tags column shows", () => {

    // The setup route answers this patch, so the page's counts, scope counts, HDHR counts and tag counts all move together from it.
    const visibleColumns = CONFIG.channels.visibleColumns;

    CONFIG.channels.visibleColumns = ["tags"];

    try {

      const patch = buildChannelTablePatch([]);

      assert.deepEqual(patch.rows, [], "precondition: the patch carries no row");
      assert.deepEqual(patch.counts, buildChannelTableState().counts, "the summary counts are the table's");
      assert.deepEqual(patch.scopeCounts, buildChannelTableState().scopeCounts, "and so are the scope counts");
      assert.equal(typeof patch.hdhrCounts.total, "number", "the HDHR counts are present");
      assert.ok(patch.tagCounts && (Object.keys(patch.tagCounts).length > 0), "the tag counts are present while the tags column shows");
    } finally {

      CONFIG.channels.visibleColumns = visibleColumns;
    }
  });

  test("each patch carries its render: one run for every patch the process builds, and an order that rises by one with each build", () => {

    // The page applies a row or the counts only from a patch whose render stands above the last it holds, so every patch carries one, a patch of no rows and a
    // patch of a removal included, and each later build stands above the one before it.
    const patches = [ buildChannelTablePatch([]), buildChannelTablePatch(["abc"]), buildChannelTablePatch(["definitely-not-a-real-key"]) ];
    const first = firstOf(patches, "the first patch");

    assert.ok(first.render.run.length > 0, "the run is named");
    assert.ok(Number.isInteger(first.render.order) && (first.render.order >= 1), "the order is a whole number from one");
    assert.deepEqual(patches.map(({ render }) => render.run), patches.map(() => first.render.run), "every patch of the process names the one run");
    assert.deepEqual(patches.map(({ render }) => render.order - first.render.order), [ 0, 1, 2 ], "the order rises by one with each patch built");
  });

  test("emits a 'remove' row entry for a key that does not exist in the listing", () => {

    const patch = buildChannelTablePatch(["definitely-not-a-real-key"]);

    assert.equal(patch.rows.length, 1);

    const row = firstOf(patch.rows, "patch row");

    assert.equal(row.action, "remove");
    assert.equal(row.key, "definitely-not-a-real-key");
  });

  test("emits an 'update' row entry with rendered HTML for a real predefined key", () => {

    // 'abc' is a documented predefined channel and is in the listing by default.
    const patch = buildChannelTablePatch(["abc"]);

    assert.equal(patch.rows.length, 1);

    const row = firstOf(patch.rows, "patch row");

    assert.ok(row.action === "update", "the row is an update");
    assert.equal(row.key, "abc");
    assert.equal(typeof row.displayRow, "string", "displayRow HTML present");
  });

  test("an update row carries the channel's display row and no edit form", () => {

    // A patch reaches every open page alike, so it carries display rows only, and the server builds a channel's edit form when the user opens Edit.
    const row = firstOf(buildChannelTablePatch(["abc"]).rows, "patch row");

    assert.deepEqual(Object.keys(row).toSorted(), [ "action", "displayRow", "key" ], "the row carries no field beside its action, key and display row");
    assert.ok(row.action === "update", "the row is an update");
    assert.ok(row.displayRow.includes("id=\"display-row-abc\""), "the row's HTML is abc's display row");
    assert.equal(row.displayRow.includes("edit-channel-form-"), false, "the row's HTML holds no edit form");
  });
});

describe("the name cell draws a channel's logo beside its name", () => {

  /* The server draws a channel's logo into its row's name cell as it renders the row, so the logo shows with the page, the cell's sort value standing as it does
   * for every row. One channel's logo address and name each need escaping, one's address is refused for its scheme and one has no logo, so the cell holds the
   * image and the name side by side, the name alone for a refused address, and the name alone for no logo.
   */
  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-namecell-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await mutateChannels((data) => {

      data.channels["probe-logo"] = { logoUrl: "https://logo.example.test/a.png?x=1&y=\"2\"", name: "A & \"B\" <C>", url: "https://example.test/probe" };
      data.channels["probe-refused"] = { logoUrl: "javascript:alert(1)", name: "Refused", url: "https://example.test/refused" };
      data.channels["probe-bare"] = { name: "Bare", url: "https://example.test/bare" };
    });
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a logo is drawn beside the escaped name, a refused address draws the name alone, and so does no logo", () => {

    assert.ok(generateChannelRowHtml("probe-logo").includes("<td data-sort-value=\"a &amp; &quot;b&quot; &lt;c&gt;\"><span class=\"channel-name-cell\">" +
      "<img src=\"https://logo.example.test/a.png?x=1&amp;y=&quot;2&quot;\" class=\"channel-table-logo\" alt=\"\" title=\"A &amp; &quot;B&quot; &lt;C&gt;\" " +
      "data-img-fallback><span class=\"channel-table-text\">A &amp; &quot;B&quot; &lt;C&gt;</span></span></td>"), "the logo stands beside the name, each escaped");
    assert.ok(generateChannelRowHtml("probe-refused").includes("<td data-sort-value=\"refused\"><span class=\"channel-name-cell\">Refused</span></td>"),
      "a refused address draws the name alone");
    assert.ok(generateChannelRowHtml("probe-bare").includes("<td data-sort-value=\"bare\"><span class=\"channel-name-cell\">Bare</span></td>"),
      "no logo draws the name alone");
  });
});

describe("login icon tri-state rendering", () => {

  /* The login icon reads the login panel's answer for the source the channel's record names, the source it last tuned, or with none standing for the head of
   * the channel's rank. On a source a service stands behind it renders one of three sign-in states: verified (health-success, green), needs-login
   * (health-failed, red), or unknown (no color class).
   * We render through buildChannelTablePatch - the same primitive the health bridge uses for reactive row patches - and assert on the login button's class and title. The
   * predefined "abc" channel resolves to the site abc.com, which is what the site marks below key on.
   */
  let clock: TestClock;
  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-loginicon-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    /* Reload health state from the fresh (empty) data dir so sign-in state residue from other test files cannot color the rows rendered here. The load takes the
     * row's clock, which stamps the marks below at a fixed instant and puts their debounced flush on virtual time rather than the debounce's platform timer.
     */
    clock = new TestClock(1700000000000);

    await loadHealthState(null, clock);
    resetSourceDemotion(clock);
  });

  afterEach(async () => {

    setServiceOrder([]);
    resetSourceDemotion();
    await rm(dir, { force: true, recursive: true });
  });

  // Extracts the rendered display-row HTML for the predefined "abc" channel.
  function renderAbcRow(): string {

    const patch = buildChannelTablePatch(["abc"]);
    const row = firstOf(patch.rows, "patch row");

    assert.ok(row.action === "update", "abc renders as an update row");
    assert.equal(typeof row.displayRow, "string", "displayRow HTML present");

    return row.displayRow;
  }

  test("renders the neutral state (no color class, 'not yet verified' title) when the site's state is unknown", () => {

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-login"/, "login button carries no color class");
    assert.match(html, /not yet verified/, "title reports the unverified state");
    assert.doesNotMatch(html, /btn-icon-login health-/, "no health color on the login button");
  });

  test("renders the verified state (health-success, 'verified' title) when the site has success evidence", () => {

    markSignInVerified({ domain: "abc.com", kind: "site" });

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-login health-success"/, "login button carries the verified green class");
    assert.match(html, /Click to log in to this channel&#39;s sources\. /, "title leads with the login action");
    assert.match(html, / verified /, "title reports the verified state");
  });

  test("renders the needs-login state (health-failed, actionable title) when the site is flagged", () => {

    /* Regression assertion for the needsLogin branch in generateChannelRowHtml's login icon block: the scenario seeds a needsLogin entry for the site abc.com, so the
     * rendering enters the needsLogin arm - the appended health-failed class and the login title are the mutations under test. The title must lead with the
     * click action (the panel it opens holds the remedy) and carry the detection timestamp.
     */
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-login health-failed"/, "login button carries the needs-login red class");
    assert.match(html, /Click to log in to this channel&#39;s sources\. /, "title leads with the login action");
    assert.match(html, /needs login \(detected /, "title reports the detection state and timestamp");
    assert.match(html, /aria-label="Login status for [^"]+"/, "the icon's accessible name says what it opens and for which channel");
    assert.match(html, /<button[^>]*btn-icon-login[^>]*aria-haspopup="dialog"/, "the icon says it opens a panel");
  });

  test("the login icon and the health icon read the source the walk names first, so a channel led by another service shows that service's state", async () => {

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    markSignInVerified({ domain: "abc.com", kind: "site" });
    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    markSourcePlayed("abc", tuneOfSource("abc-hulu"), null);

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-login health-failed"/, "the login icon reads the leading source's sign-in, whatever the channel's own site holds");
    assert.match(html, /class="btn-icon btn-icon-health health-success"/, "the health icon reads the result its tune of that source left");
  });

  test("while a record stands, the login icon reads the source it names, its title naming that source, and the health title names where it played", async () => {

    // The list holds both services, so the source the record names is one a tune can use and the icon reads it.
    setServiceOrder([ "hulu", "yttv" ]);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    assert.equal(getSourceLabel("abc-yttv"), "YouTube TV", "precondition: the played source's label");

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    markSourcePlayed("abc", tuneOfSource("abc-yttv"), { id: "yttv", kind: "signIn" });

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-login health-success"/, "the login icon reads the played source's verified sign-in, not the first source's");
    assert.match(html, /title="Click to log in to this channel&#39;s sources\. YouTube TV verified /, "and its title names the played source");
    assert.match(html, /class="btn-icon btn-icon-health health-success" title="Last tune succeeded via YouTube TV /, "the health title names the played source");
  });

  test("a record stands across a move of the channel's head, since it names the source last tuned, the login icon reading that source throughout", async () => {

    // The list holds both services, so the source the record names stays one a tune can use as the head moves.
    setServiceOrder([ "hulu", "yttv" ]);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    markSourceFailed("abc", tuneOfSource("abc-hulu"), "failed");

    assert.match(renderAbcRow(), /class="btn-icon btn-icon-health health-failed" title="Last tune failed /, "precondition: the failed record stands");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-yttv"] };
    });

    const moved = renderAbcRow();

    assert.match(moved, /class="btn-icon btn-icon-health health-failed" title="Last tune failed /, "the record stands under the new head");
    assert.match(moved, /title="Click to log in to this channel&#39;s sources\. Hulu needs login /, "and the login icon reads the source it names");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    assert.match(renderAbcRow(), /class="btn-icon btn-icon-health health-failed" title="Last tune failed /, "and stands when the head returns");
  });

  test("a demoted head's row names the head in its login icon and Sources sort and reads the source it last tuned, while the cell names the walk", () => {

    // The website needs a login, so with the list saved a tune tries Hulu and YouTube TV first and the website last, the head of the rank all the same.
    setServiceOrder([ "hulu", "yttv" ]);
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });

    const demoted = renderAbcRow();
    const sortValue = /<td data-sort-value="([^"]*)"><button type="button" class="sources-cell"/.exec(demoted)?.[1];

    assert.match(demoted, /aria-label="Sources for ABC: Hulu, YouTube TV, ABC\.com"/, "the cell names the walk, the website last");
    assert.match(demoted, /class="btn-icon btn-icon-login health-failed" title="Click to log in to this channel&#39;s sources\. ABC\.com needs login /,
      "the login icon reads the head of the rank with no record standing");
    assert.equal(sortValue, getSourceLabel("abc")?.toLowerCase(), "and the Sources sort names the head");

    markSourcePlayed("abc", tuneOfSource("abc-hulu"), null);

    assert.match(renderAbcRow(), /class="btn-icon btn-icon-health health-success" title="Last tune succeeded via Hulu /, "the record names the source last tuned");
  });

  test("a result of a source the channel does not list is never read, so neither icon reads it", async () => {

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    markSourcePlayed("abc", { channel: { url: "https://www.removed.test/live" }, domain: "removed.test", source: "abc-removed" }, null);

    const html = renderAbcRow();

    assert.match(html, /class="btn-icon btn-icon-health" title="Not yet tuned\."/, "the health icon reads no record");
    assert.match(html, /class="btn-icon btn-icon-login health-failed"/, "and the login icon reads the first source");
  });

  test("returns to the neutral state after the flag is cleared by a fresh health reload", async () => {

    /* Round-trip sanity: the rendering derives entirely from current health state, so reloading from an empty data dir (clearing the in-memory flag) must return
     * the row to neutral - there is no cached red state in the renderer.
     */
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });
    assert.match(renderAbcRow(), /btn-icon-login health-failed/, "precondition: flagged renders red");

    await loadHealthState(null, clock);

    assert.match(renderAbcRow(), /class="btn-icon btn-icon-login"/, "reloaded state renders neutral again");
  });
});

describe("the Sources cell's Ranked automatically badge", () => {

  /* A row whose walk automatic ranking ordered carries the badge, after the Own order badge. The ranking orders only a walk of more than one source, so ranking
   * off, a list cutting abcnews to one of its services and no list at all each leave the cell without it.
   */
  const BADGE = "<span class=\"badge badge-tag\">Ranked automatically</span>";
  let dir: string;
  let ranking: boolean;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-ranked-badge-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    ranking = CONFIG.channels.automaticRanking;
  });

  afterEach(async () => {

    CONFIG.channels.automaticRanking = ranking;
    setServiceOrder([]);
    await rm(dir, { force: true, recursive: true });
  });

  // abcnews's Sources cell as its row renders it.
  const abcnewsCell = (): string => /<button type="button" class="sources-cell"[\s\S]*?<\/button>/.exec(generateChannelRowHtml("abcnews"))?.[0] ?? "";

  test("a ranked walk of more than one source carries the badge at the cell's end, after Own order when the channel holds one", async () => {

    setServiceOrder([ "hulu", "yttv" ]);
    CONFIG.channels.automaticRanking = true;

    assert.ok(abcnewsCell().endsWith("</span>" + BADGE + "</button>"), "the badge closes the cell");
    assert.equal(abcnewsCell().includes("Own order"), false, "precondition: the channel holds no order of its own");

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { first: ["abcnews-yttv"] };
    });

    assert.ok(abcnewsCell().endsWith("<span class=\"badge badge-next-stream\">Own order</span>" + BADGE + "</button>"), "the badge follows Own order");
  });

  test("ranking off, a walk of one source and no list each leave the badge off", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    assert.equal(CONFIG.channels.automaticRanking, false, "precondition: ranking is off by default");
    assert.equal(abcnewsCell().includes(BADGE), false, "ranking off orders nothing");

    CONFIG.channels.automaticRanking = true;
    setServiceOrder(["hulu"]);

    assert.equal(abcnewsCell().includes(BADGE), false, "a walk of one source has nothing to order");

    setServiceOrder([]);

    assert.equal(abcnewsCell().includes(BADGE), false, "with no list the walk is the head alone");
  });

  test("a ranked walk keeps the badge whatever is anchored, every source among it", async () => {

    setServiceOrder([ "hulu", "yttv" ]);
    CONFIG.channels.automaticRanking = true;

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { anchors: { "abcnews-hulu": true, "abcnews-yttv": true } };
    });

    assert.ok(abcnewsCell().includes(BADGE), "anchors leave the ranking on for the channel");
  });
});

describe("the channel editor's anchors", () => {

  /* abcnews under a list of Hulu and YouTube TV, which holds its sources on those services and leaves out the rest, its own source on Cox among them. A row reads
   * the editor the server renders for it.
   */
  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-editor-anchor-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    setServiceOrder([ "hulu", "yttv" ]);
  });

  afterEach(async () => {

    CONFIG.channels.anchoredServices = [];
    setServiceOrder([]);
    await rm(dir, { force: true, recursive: true });
  });

  // Stores abcnews's own anchors.
  const anchor = async (anchors: Record<string, boolean>): Promise<void> => {

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { anchors };
    });
  };

  // One of the editor's rows, from its opening tag to its close, and the row's anchor toggle.
  const rowOf = (editor: string, sourceKey: string): string => new RegExp("<li class=\"source-row[^\"]*\" data-source-key=\"" + sourceKey + "\"[\\s\\S]*?</li>")
    .exec(editor)?.[0] ?? "";
  const toggleOf = (row: string): string => /<input[^>]* name="anchor"[^>]*>/.exec(row)?.[0] ?? "";

  test("each row carries a toggle checked by the channel's anchor or its service's, carrying its service's, and its detail names which anchor holds it", async () => {

    CONFIG.channels.anchoredServices = ["hulu"];
    await anchor({ "abcnews-yttv": true });

    const editor = generateChannelEditor("abcnews", []);
    const hulu = rowOf(editor, "abcnews-hulu");
    const yttv = rowOf(editor, "abcnews-yttv");

    assert.ok(toggleOf(hulu).includes(" checked "), "Hulu's service anchor holds it");
    assert.ok(toggleOf(hulu).includes("data-service-anchored=\"true\""));
    assert.ok(hulu.includes("Anchored on the Services tab. Automatic ranking leaves it in this place."));
    assert.ok(hulu.includes("<span class=\"anchor-label anchor-label-released\">Anchor Hulu in place</span>") &&
      hulu.includes("<span class=\"anchor-label anchor-label-anchored\">Release Hulu</span>"), "the toggle carries the label of each state");
    assert.ok(toggleOf(yttv).includes(" checked "), "the channel's own anchor holds YouTube TV");
    assert.ok(toggleOf(yttv).includes("data-service-anchored=\"false\""));
    assert.ok(yttv.includes("Anchored. Automatic ranking leaves it in this place."));
    assert.ok(editor.includes("data-holds-hidden-choice=\"false\""), "the anchor the rows show is no hidden choice");
    assert.ok(editor.includes("data-click-action=\"" + ACTIONS.resetSourceRows + "\">Reset to Service Order"), "and Reset is lit for it");
  });

  test("the row Add Custom Source places reads released and carries a tier, and with no list saved no row carries a toggle", async () => {

    const template = /<template class="source-custom-template">[\s\S]*?<\/template>/.exec(generateChannelEditor("abcnews", []))?.[0] ?? "";

    assert.match(template, /data-ranked-tier="\d+"/);
    assert.ok(toggleOf(template).includes("data-service-anchored=\"false\"") && !toggleOf(template).includes(" checked "));

    setServiceOrder([]);

    assert.equal(generateChannelEditor("abcnews", []).includes("name=\"anchor\""), false);
  });

  test("an anchor of a source the rows do not hold is a hidden choice while it differs from its service's, and none once it equals it", async () => {

    setServiceOrder(["hulu"]);
    await anchor({ "abcnews-yttv": true });

    const held = generateChannelEditor("abcnews", []);

    assert.ok(held.includes("data-holds-hidden-choice=\"true\""));
    assert.ok(held.includes("data-click-action=\"" + ACTIONS.resetSourceRows + "\">Reset to Service Order"));

    await anchor({ "abcnews-yttv": false });

    const following = generateChannelEditor("abcnews", []);

    assert.ok(following.includes("data-holds-hidden-choice=\"false\""));
    assert.ok(following.includes("data-click-action=\"" + ACTIONS.resetSourceRows + "\" disabled>Reset to Service Order"), "the channel follows the list");
  });

  test("a move line names the nearest row no anchor holds, never an anchored row the ranked one sits below", async () => {

    const clock = new TestClock(1700000000000);
    const ranking = CONFIG.channels.automaticRanking;

    await loadHealthState(null, clock);
    setServiceOrder([ "hulu", "yttv", "sling" ]);
    CONFIG.channels.automaticRanking = true;

    try {

      // Hulu and YouTube TV each fail twice, so the ranking puts the healthy Sling above each of them, while Hulu, anchored, keeps the head of the user's order.
      for(const sourceKey of [ "abcnews-hulu", "abcnews-hulu", "abcnews-yttv", "abcnews-yttv" ]) {

        markSourceFailed("abcnews", tuneOfSource(sourceKey), "failed");
      }

      await anchor({ "abcnews-hulu": true });

      const editor = generateChannelEditor("abcnews", []);

      assert.equal(/source-next-tune-walk">([^<]*)</.exec(editor)?.[1], "Hulu → Sling TV → YouTube TV", "precondition: Hulu keeps the head, Sling ranked after it");
      assert.ok(rowOf(editor, "abcnews-sling").includes("Ranked above YouTube TV, which failed its last tries."), "Sling names YouTube TV, the row it moved above");
      assert.doesNotMatch(editor, /Ranked above Hulu/, "and no row names the anchored Hulu, which keeps its place above them");
    } finally {

      CONFIG.channels.automaticRanking = ranking;
      await loadHealthState(null, clock);
    }
  });
});

describe("generateChannelsPanel - the Services link", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-link-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("the panel holds the link to the Services tab, in the place an answer's link replaces", () => {

    const html = generateChannelsPanel();

    assert.match(html, new RegExp("<div class=\"services-link-row\" id=\"services-link-row\"><a class=\"btn btn-secondary btn-sm toolbar-icon-btn\" " +
      "href=\"#channels/services\" title=\"Rank your streaming services\">"));
    assert.doesNotMatch(html, /provider-toolbar|provider-filter-btn|provider-chips/, "the filter toolbar is gone");
  });
});

describe("generateTagFilterContent", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-tagfilter-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns a string (may be empty when no tags exist; non-empty when predefined tags are loaded)", () => {

    const html = generateTagFilterContent();

    assert.equal(typeof html, "string");

    // Predefined tags are loaded by initializeUserChannels, so the active vocabulary is non-empty and the helper emits checkbox markup.
    assert.match(html, /tag-filter-checkbox/, "contains the per-tag checkbox class");
  });
});

describe("generateTagManagerBody", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-tagmgr-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns the tag-manager HTML with the input field, button, and list container", () => {

    const html = generateTagManagerBody();

    assert.match(html, /tag-manager/, "contains the manager root class");
    assert.match(html, /tag-manager-input/, "contains the new-tag input id");
    assert.match(html, /data-click-action="create-tag"/, "contains the create-tag action reference");
  });

  test("the new-tag input's pattern attribute is the tag-name rule the server enforces", () => {

    const html = generateTagManagerBody();
    const pattern = /<input type="text" id="tag-manager-input"[^>]* pattern="([^"]*)"/u.exec(html)?.[1];

    assert.equal(pattern, TAG_NAME_PATTERN, "the attribute reads the one rule rather than a copy of it");
  });

  test("each tag's Delete and each deleted tag's Restore name their tag to a screen reader", async () => {

    const [deleted] = getActiveTagVocabulary();

    assert.ok(deleted, "precondition: the vocabulary holds a predefined tag to delete");

    await setTagRegistry({ deletedTags: [deleted], tags: ["Mine"] });

    const html = generateTagManagerBody();
    const named = (action: string): string[][] => Array.from(html.matchAll(new RegExp("data-click-action=\"" + action +
      "\" data-tag-name=\"([^\"]*)\" aria-label=\"([^\"]*)\"", "gu")), ([ , tag = "", label = "" ]) => [ tag, label ]);

    assert.deepEqual(named("delete-tag").find(([tag]) => tag === "Mine"), [ "Mine", "Delete tag Mine" ], "a tag's Delete names it");
    assert.ok(named("delete-tag").every(([ tag, label ]) => label === "Delete tag " + String(tag)), "every Delete names its own tag");
    assert.deepEqual(named("restore-tag"), [[ deleted, "Restore tag " + deleted ]], "a deleted tag's Restore names it");
  });
});

describe("generateChannelsPanel", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-panel-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("the add form's Channel Key field's pattern attribute is the channel-key rule the server enforces", () => {

    const html = generateChannelsPanel();
    const pattern = /<input class="form-input" type="text" id="add-key"[^>]* pattern="([^"]*)"/u.exec(html)?.[1];

    assert.equal(pattern, CHANNEL_KEY_PATTERN, "the attribute reads the one rule rather than a copy of it");
  });

  test("the Quick Actions menu shows one divider above the column actions, and none when no column action shows", () => {

    /**
     * Reads the dividers between the menu's last scope toggle and its first column action.
     * @param visibleColumns - The columns the panel renders under.
     * @returns Each divider's markup.
     */
    const dividersAboveColumnActions = (visibleColumns: string[]): string[] => {

      CONFIG.channels.visibleColumns = visibleColumns;

      const html = generateChannelToolbar();
      const start = html.lastIndexOf("quick-action-count", html.indexOf("id=\"quick-action-autonumber\""));

      return html.slice(start, html.indexOf("id=\"quick-action-autonumber\"")).match(/<div class="dropdown-divider"[^>]*>/gu) ?? [];
    };

    const originalVisibleColumns = CONFIG.channels.visibleColumns;

    try {

      assert.deepEqual(dividersAboveColumnActions(["channelNumber"]), ["<div class=\"dropdown-divider\" id=\"quick-action-divider\">"], "one divider shows");
      assert.deepEqual(dividersAboveColumnActions(["hdhrEnabled"]), ["<div class=\"dropdown-divider\" id=\"quick-action-divider\">"], "one divider shows");
      assert.deepEqual(dividersAboveColumnActions([]), ["<div class=\"dropdown-divider\" id=\"quick-action-divider\" hidden>"], "it hides with them");
    } finally {

      CONFIG.channels.visibleColumns = originalVisibleColumns;
    }
  });

  /**
   * Reads the Quick Actions menu from the toolbar, bounded by its own element, and each toggle row in it, as its box and its count.
   * @returns The menu's markup and its toggle rows.
   */
  const quickActions = (): { menu: string; rows: { box: string; count: string }[] } => {

    const html = generateChannelToolbar();
    const start = html.indexOf("<div class=\"dropdown quick-actions-dropdown\">");
    const menu = html.slice(start, html.indexOf("<div class=\"dropdown\">", start));
    const rows = Array.from(menu.matchAll(/<label[^>]*>(<input type="checkbox"[^>]*>)[^<]*(<span class="quick-action-count"[^>]*>[^<]*<\/span>)<\/label>/gu),
      ([ , box = "", count = "" ]) => ({ box, count }));

    return { menu, rows };
  };

  test("each Quick Actions toggle's box carries its bulk action as its change action, beside the arguments its handler reads", () => {

    const { rows } = quickActions();
    const boxes = rows.map(({ box }) => box);
    const scopes = [ "all", "east", "pacific" ];
    const tagBoxes = boxes.filter((box) => box.includes("class=\"tag-bulk-toggle\""));

    for(const scope of scopes) {

      assert.equal(boxes.filter((box) => box.includes("class=\"scope-toggle\" data-scope=\"" + scope + "\"") &&
        box.includes("data-change-action=\"" + ACTIONS.bulkTogglePredefined + "\"")).length, 1, "the " + scope + " scope's box runs the predefined toggle");
    }

    assert.equal(boxes.filter((box) => box.includes("id=\"hdhr-bulk-toggle\"") && box.includes("data-change-action=\"" + ACTIONS.bulkToggleHdhr + "\"")).length, 1,
      "the HDHomeRun box runs the HDHomeRun toggle");
    assert.ok(tagBoxes.length > 0, "precondition: the predefined tags render tag toggles");
    assert.ok(tagBoxes.every((box) => /data-tag="[^"]+"/u.test(box) && box.includes("data-change-action=\"" + ACTIONS.bulkToggleTag + "\"")),
      "each tag's box names its tag and runs the tag toggle");
    assert.equal(rows.length, scopes.length + 1 + tagBoxes.length, "and no other toggle row renders");
  });

  test("no Quick Actions label carries a click action or a prevented default, so a press on a row's text reaches its box", () => {

    const labels = quickActions().menu.match(/<label[^>]*>/gu) ?? [];

    assert.ok(labels.length > 4, "precondition: the menu renders its toggle rows");
    assert.deepEqual(labels.filter((label) => label.includes("data-click-action") || label.includes("data-click-prevent-default")), [],
      "no label carries a click action or a prevented default");
  });

  test("every Quick Actions count carries the numbers its text shows, and its box renders checked only when every channel of a nonzero total counts", () => {

    // The menu renders as served and again with every predefined channel disabled, which in the fresh data directory is every channel, so the HDHomeRun and tag
    // counts are out of a zero total and the rule is read where every channel of the total counting still leaves the box unchecked.
    const served = quickActions().rows;
    const originalDisabled = CONFIG.channels.disabledPredefined;
    let emptied: typeof served = [];

    try {

      CONFIG.channels.disabledPredefined = getChannelListing().map(({ key }) => key);
      emptied = quickActions().rows;
    } finally {

      CONFIG.channels.disabledPredefined = originalDisabled;
    }

    assert.ok(served.length > 4, "precondition: the menu renders its toggle rows");
    assert.ok(emptied.some(({ count }) => count.includes(" data-total=\"0\"")), "precondition: a count renders a zero total");

    for(const { box, count } of [ ...served, ...emptied ]) {

      const numbers = /data-enabled="(\d+)" data-total="(\d+)">(\d+) of (\d+)/u.exec(count);

      assert.ok(numbers, "the count carries its numbers: " + count);

      const [ , enabled, total, shownEnabled, shownTotal ] = numbers.map(Number);

      assert.deepEqual([ shownEnabled, shownTotal ], [ enabled, total ], "the count's text shows its numbers: " + count);
      assert.equal(/ checked[ >]/u.test(box), (Number(total) > 0) && (enabled === total), "the box's checked follows its count: " + box + count);
    }
  });

  test("every sortable header names a field the server sorts by", () => {

    // A header's field is the sort preference its click saves, and the display-prefs endpoint refuses a field outside the server's sort fields, so a header naming
    // any other field would sort the page without its sort ever being saved.
    const html = generateChannelsPanel();
    const fields = Array.from(html.matchAll(/<th class="[^"]*\bsortable\b[^"]*" data-sort-field="([^"]*)"/gu), (match) => match[1] ?? "");
    const sortFields: ReadonlySet<string> = VALID_SORT_FIELDS;

    assert.ok(fields.length > 0, "precondition: the panel renders sortable headers");
    assert.deepEqual(fields.filter((field) => !sortFields.has(field)), [], "every sortable header's field is one of the server's sort fields");
  });

  test("each sortable header holds its label in a button with the arrow hidden beside it, the sorted header alone naming its order and showing its arrow", () => {

    const original = { direction: CONFIG.channels.channelSortDirection, field: CONFIG.channels.channelSortField };

    try {

      for(const [ direction, order, arrow ] of [ [ "asc", "ascending", " &#9650;" ], [ "desc", "descending", " &#9660;" ] ] as const) {

        CONFIG.channels.channelSortDirection = direction;
        CONFIG.channels.channelSortField = "name";

        // Each header reads from its opening tag to its close, the panel's lines included.
        const headers = Array.from(generateChannelsPanel().matchAll(/<th class="[^"]*\bsortable\b[^"]*"[^>]*>(?:(?!<\/th>)[\s\S])*/gu), ([header]) => header);

        assert.ok(headers.length > 1, "precondition: the panel renders sortable headers");

        for(const header of headers) {

          const field = /data-field="([^"]*)"/u.exec(header)?.[1] ?? "";
          const sorted = field === "name";

          assert.match(header, /^<th [^>]*>\n<button type="button" class="sort-label">/u, "the " + field + " header opens on its button");
          assert.ok(header.includes("<span class=\"sort-arrow\" aria-hidden=\"true\">" + (sorted ? arrow : "") + "</span></button>"),
            "the " + field + " header's arrow sits hidden inside its button");
          assert.ok(header.startsWith("data-field=\"" + field + "\"" + (sorted ? " aria-sort=\"" + order + "\"" : "") + ">", header.indexOf("data-field=")),
            "the " + field + " header names its order after its field when it is the sorted one, and no order otherwise");
        }
      }
    } finally {

      CONFIG.channels.channelSortDirection = original.direction;
      CONFIG.channels.channelSortField = original.field;
    }
  });
});

describe("tag pills draw through the badge builder", () => {

  /* Every tag pill is the builder's tag badge, so each surface keeps its text and its escaping and takes its shape and colors from the shared variant. The
   * registry and one predefined channel's tags are seeded with tags holding markup characters through the public mutators, so each row reads the escaped form.
   */
  const MARKUP_TAG = "news <b> & \"hot\"";
  const DELETED_TAG = "gone <i>";
  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-tagbadge-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await setTagRegistry({ deletedTags: [DELETED_TAG], tags: [MARKUP_TAG] });
    await transformChannelTags((entry) => entry.key === "abc", (tags) => [ ...tags, MARKUP_TAG ]);
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a row's tags column and the edit form's checkbox labels carry the builder's tag badge, escaped", () => {

    const displayRow = generateChannelRowHtml("abc");
    const editor = generateChannelEditor("abc", []);
    const badge = generateBadge(MARKUP_TAG, { variant: "tag" });

    assert.ok(badge.includes(">news &lt;b&gt; &amp; &quot;hot&quot;<"), "precondition: the builder escapes the tag");
    assert.ok(displayRow.includes(badge), "the tags column carries the builder's badge");
    assert.ok(editor.includes(badge + "</label>"), "the edit form's checkbox label carries the builder's badge");
    assert.equal((displayRow + editor).includes(MARKUP_TAG), false, "the raw tag appears nowhere in the row");
  });

  test("the tag manager's editable item carries the builder's rename badge, and its deleted item the plain tag badge", () => {

    const html = generateTagManagerBody();
    const editable = generateBadge(MARKUP_TAG, { action: ACTIONS.startTagRename, className: "tag-editable", dataAttributes: { "tag-name": MARKUP_TAG },
      title: "Click to rename", variant: "tag" });

    assert.ok(editable.includes(" data-tag-name=\"news &lt;b&gt; &amp; &quot;hot&quot;\""), "precondition: the builder carries the rename payload, escaped");
    assert.ok(html.includes(editable), "the editable item carries the builder's rename badge");
    assert.ok(html.includes("<div class=\"tag-manager-item tag-deleted\" data-tag=\"gone &lt;i&gt;\">" + generateBadge(DELETED_TAG, { variant: "tag" })),
      "the deleted item carries the builder's tag badge");
    assert.equal(html.includes(MARKUP_TAG), false, "the raw tag appears nowhere in the tag manager");
  });
});

describe("getTagCounts (via buildChannelTablePatch tagCounts)", () => {

  /* getTagCounts is not exported, so we exercise it through its sole consumer - buildChannelTablePatch, which surfaces the result as patch.tagCounts. These
   * counts drive the Quick Actions tag bulk-toggle tri-states, so the properties under test are: the tags-column visibility gate, the per-tag enabled +
   * service-available numerator, and the shared enabled + service-available denominator. The predefined channel definitions ship with tags, so the seeded
   * vocabulary and listing produce non-trivial counts.
   */
  let dir: string;
  let originalVisibleColumns: string[];

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-tagcounts-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Snapshot the visible-column preference so per-test mutation of the tags-column gate cannot leak into other suites that share the CONFIG singleton.
    originalVisibleColumns = CONFIG.channels.visibleColumns;
  });

  afterEach(async () => {

    CONFIG.channels.visibleColumns = originalVisibleColumns;
    await rm(dir, { force: true, recursive: true });
  });

  test("omits tagCounts when the tags column is not visible", () => {

    // The tag bulk-toggle counts only exist when the tags column is shown. With the column hidden the builder must return undefined so the client skips the
    // tag-toggle refresh entirely rather than rendering counts for controls that are not on the page.
    CONFIG.channels.visibleColumns = [];

    const patch = buildChannelTablePatch([]);

    assert.equal(patch.tagCounts, undefined);
  });

  test("reports every active vocabulary tag, each denominated by the enabled + service-available channel count", () => {

    CONFIG.channels.visibleColumns = ["tags"];

    const patch = buildChannelTablePatch([]);
    const tagCounts = patch.tagCounts;

    assert.ok(tagCounts, "tagCounts must be present when the tags column is visible and the vocabulary is non-empty");

    // The keys are exactly the active tag vocabulary - every tag the user can toggle, and no others.
    const vocabulary = getActiveTagVocabulary();

    assert.ok(vocabulary.length > 0, "precondition: predefined tags seed a non-empty vocabulary");
    assert.deepEqual(Object.keys(tagCounts).toSorted(), [...vocabulary].toSorted());

    // The per-tag denominator is the number of enabled, service-available channels. buildChannelTableState derives that same figure independently as
    // counts.enabled, so a regression that changes the denominator (for example, dropping the availableByService check) breaks this cross-check.
    const enabledCount = buildChannelTableState().counts.enabled;

    // Iterate the entries rather than index the record by tag: Object.entries yields the concrete value type, so each denominator/count check reads a defined
    // entry without a per-access undefined narrow. The key-set equality asserted above guarantees these entries are exactly the active vocabulary.
    for(const [ tag, entry ] of Object.entries(tagCounts)) {

      assert.equal(entry.total, enabledCount, "denominator for " + tag + " equals the enabled channel count");
      assert.ok(entry.count >= 0, "count for " + tag + " is non-negative");
      assert.ok(entry.count <= entry.total, "count for " + tag + " does not exceed its denominator");
    }

    // The predefined channels ship with tags, so at least one tag must have a positive count - a guard against a vacuous all-zero result.
    assert.ok(Object.values(tagCounts).some((entry) => entry.count > 0), "at least one predefined tag has a positive channel count");
  });

  test("counts only enabled, service-available channels carrying each tag in their effective tags", () => {

    CONFIG.channels.visibleColumns = ["tags"];

    const patch = buildChannelTablePatch([]);
    const tagCounts = patch.tagCounts;

    assert.ok(tagCounts, "tagCounts must be present");

    // Recompute the expected per-tag counts from the same inputs the production builder consumes: the current listing filtered to enabled + service-available
    // entries, and each entry's vocabulary-filtered effective tags. This asserts the exact counting contract the Quick Actions toggles rely on.
    const vocabulary = getActiveTagVocabulary();
    const listing = getChannelListing();
    const expected: Record<string, { count: number; total: number }> = {};
    const counts = new Map<string, number>();
    let total = 0;

    for(const tag of vocabulary) {

      counts.set(tag, 0);
    }

    for(const entry of listing) {

      if(!entry.enabled || !entry.availableByService) {

        continue;
      }

      total++;

      for(const tag of getChannelEffectiveTags(entry.channel)) {

        const current = counts.get(tag);

        if(current !== undefined) {

          counts.set(tag, current + 1);
        }
      }
    }

    for(const tag of vocabulary) {

      expected[tag] = { count: counts.get(tag) ?? 0, total };
    }

    assert.deepEqual(tagCounts, expected);
  });
});
