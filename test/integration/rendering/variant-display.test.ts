/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * variant-display.test.ts: Integration coverage for the Sources cell under the service list. generateChannelRowHtml in src/routes/config/channels/table.ts names what the
 * next tune of a channel tries: the first source by name, each source after it as an icon, and no source a tune could not try. That is the contract this suite guards: a
 * source switched off or on a service off the list leaves the cell, a stored order wins over the list's, Channel Website stands in when the list holds nothing else, and
 * with no list saved the cell names the head alone, because no list means no fallback. The unit suite for services.ts asserts the rank in isolation; this suite asserts
 * what the renderer emits against a real channel listing assembled by the production buildServiceGroups pipeline.
 *
 * Why no harness `bootApp`: the row is a pure server-side string-producing function (generateChannelRowHtml), exactly like channels-table.test.ts. Booting an HTTP
 * listener would obscure the surface under test - we want to see the renderer's output, not Express's response shape.
 *
 * Each row that sets the list clears it in a finally, since the list outlives the context.
 */

import { createIntegrationContext, initializePersistence } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getChannelServiceLabel, getServiceGroup, getServiceMeta, getSourceDomain, mutateAutomaticRanking,
  mutateServiceOrder } from "../../../src/config/services/services.ts";
import { ACTIONS } from "../../../src/routes/kit/clientActions.shared.ts";
import assert from "node:assert/strict";
import { generateChannelRowHtml } from "../../../src/routes/config/channels/table.ts";
import { getChannelListing } from "../../../src/config/channels/userChannels.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { promoteSource } from "../../../src/config/channels/store/storedSources.ts";

// What a row's Sources cell says, read from the row the server renders. Every field but the label and the run is null or false when the cell does not hold it, and the
// run is empty when nothing follows the first source.
interface SourcesCell {

  // The cell's whole markup, which a negative assertion reads.
  html: string;

  // The first source's service span, as the icon pass reads it.
  icon: { domain: string | null; iconUrl: string | null } | null;

  // The button's accessible label.
  label: string;

  // The first source's name.
  name: string | null;

  // The names of the sources the cell shows as icons after the first, in order.
  next: readonly string[];

  // Whether the cell says the channel has no available sources.
  none: boolean;

  // Whether the cell carries the Own order badge.
  ownOrder: boolean;

  // Whether the cell carries the Ranked automatically badge.
  ranked: boolean;
}

/**
 * Reads a row's Sources cell. We read the server's string with patterns rather than a full HTML parser, because the renderer authors each piece in one stable form.
 * @param displayRow - The row's HTML.
 * @returns The cell.
 */
function readCell(displayRow: string): SourcesCell {

  const html = /<button type="button" class="sources-cell"[\s\S]*?<\/button>/.exec(displayRow)?.[0];

  assert.ok(html, "the row must render a Sources cell");

  const span = /<span class="provider-display"([^>]*)>([^<]*)<\/span>/.exec(html);
  const attributes = span?.[1] ?? "";

  return {

    html,
    icon: span ? { domain: /data-domain="([^"]*)"/.exec(attributes)?.[1] ?? null, iconUrl: /data-icon-url="([^"]*)"/.exec(attributes)?.[1] ?? null } : null,
    label: /aria-label="([^"]*)"/.exec(html)?.[1] ?? "",
    name: span?.[2] ?? null,
    next: Array.from(html.matchAll(/<span class="provider-display"[^>]* data-logo-only>([^<]*)<\/span>/g), (match) => match[1] ?? ""),
    none: html.includes("<em class=\"no-provider-label\">No available sources</em>"),
    ownOrder: html.includes("<span class=\"badge badge-next-stream\">Own order</span>"),
    ranked: html.includes("<span class=\"badge badge-tag\">Ranked automatically</span>")
  };
}

/**
 * Reads a source's name, as the cell names it.
 * @param channelKey - The channel's key.
 * @param sourceKey - The source's key.
 * @returns The source's label.
 */
function labelOf(channelKey: string, sourceKey: string): string {

  const label = getServiceGroup(channelKey)?.variants.find((source) => source.key === sourceKey)?.label;

  assert.ok(label, "precondition: " + channelKey + " holds " + sourceKey);

  return label;
}

/**
 * Reads the value the Sources column sorts a row by: the sort value of the cell after the Key cell, the row's third, the one holding the Sources button.
 * @param displayRow - The row's HTML.
 * @returns The sort value.
 */
function sourcesSortValue(displayRow: string): string {

  return /<td class="ch-key"[^>]*>[^<]*<\/td>\s*<td data-sort-value="([^"]*)">\s*<button type="button" class="sources-cell"/
    .exec(displayRow)?.[1] ?? "";
}

/**
 * Reads the label a channel's own binding gives it, the name a Sources key read from the listing's channel alone would sort by.
 * @param channelKey - The channel's key.
 * @returns The listing channel's service label.
 */
function bindingLabelOf(channelKey: string): string {

  const entry = getChannelListing().find(({ key }) => key === channelKey);

  assert.ok(entry, "precondition: the listing holds " + channelKey);

  return getChannelServiceLabel(entry.channel);
}

/**
 * Reads the class attribute the row's <tr> carries.
 * @param displayRow - The row's HTML.
 * @returns The row's classes.
 */
function rowClasses(displayRow: string): string[] {

  return (/<tr [^>]*class="([^"]*)"/.exec(displayRow)?.[1] ?? "").split(" ");
}

/**
 * Reads the title the row's health icon carries, the sentence the health panel shows.
 * @param displayRow - The row's HTML.
 * @returns The title.
 */
function healthTitle(displayRow: string): string {

  return /class="btn-icon btn-icon-health[^"]*" title="([^"]*)"/.exec(displayRow)?.[1] ?? "";
}

describe("the Sources cell reads the channel's own choices and the tag the list ranks each source under", () => {

  test("a channel website leads on the tag the list ranks it under, so a list leaving out its domain's service keeps it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([ "direct", "hulu" ]);

    try {

      assert.equal(readCell(generateChannelRowHtml("usa")).name, labelOf("usa", "usa"), "Channel Website, not the domain's service, keeps the source first");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a source switched off leaves the cell though its service is on the list, and marks the channel's own order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
    });
    await mutateServiceOrder([ "cox", "hulu" ]);

    try {

      const cell = readCell(generateChannelRowHtml("abcnews"));

      assert.equal(cell.name, labelOf("abcnews", "abcnews"), "the source left on leads");
      assert.deepEqual(cell.next, [], "and nothing follows it");
      assert.doesNotMatch(cell.label, new RegExp(labelOf("abcnews", "abcnews-hulu")), "the source switched off is named nowhere in the cell");
      assert.equal(cell.ownOrder, true, "a switch is an order of the channel's own");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel with every source off says so in place of its sources, and a channel with one on does not", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const sources = getServiceGroup("abcnews")?.variants.map((variant) => variant.key) ?? [];

    assert.ok(sources.length > 1, "precondition: the channel holds several sources");
    assert.equal(readCell(generateChannelRowHtml("abcnews")).none, false, "a channel with a source names it");

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: sources };
    });

    const cell = readCell(generateChannelRowHtml("abcnews"));

    assert.equal(cell.none, true, "the table says so");
    assert.equal(cell.name, null, "and names no source");
    assert.match(cell.label, /^Sources for [^:]+: none available$/, "and so does its label");
    assert.equal(cell.ownOrder, true, "the switches are the channel's own order, which the badge marks");
  });

  test("a channel with no choice of its own carries no badge, and neither does a stored empty list", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(readCell(generateChannelRowHtml("abcnews")).ownOrder, false, "nothing stored, nothing marked");

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { first: [], off: [] };
    });

    assert.equal(readCell(generateChannelRowHtml("abcnews")).ownOrder, false, "the badge tests each list's length, as the count of own orders does");
  });

  test("the cell is the button opening the channel's sources", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { html } = readCell(generateChannelRowHtml("abcnews"));

    assert.ok(html.includes("data-click-action=\"" + ACTIONS.openChannelSources + "\""), "the button takes the action the health panel's Open Sources takes");
    assert.ok(html.includes("data-channel-key=\"abcnews\""), "and names its channel");
  });
});

describe("the Sources cell marks a channel whose sources are ranked automatically", () => {

  /* Each row turns the Services tab's switch through its process write and turns it back off in a finally, since the configuration outlives the context, as the
   * list does.
   */
  test("with ranking on, a walk of several sources carries the badge, and a walk of one source or no list carries none", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    try {

      await mutateServiceOrder([ "hulu", "yttv" ]);

      assert.equal(readCell(generateChannelRowHtml("abcnews")).ranked, false, "ranking off marks nothing");

      await mutateAutomaticRanking(true);

      assert.equal(readCell(generateChannelRowHtml("abcnews")).ranked, true, "a walk of several sources is ranked");

      await mutateServiceOrder(["hulu"]);

      assert.deepEqual(readCell(generateChannelRowHtml("abcnews")).next, [], "precondition: the walk holds one source");
      assert.equal(readCell(generateChannelRowHtml("abcnews")).ranked, false, "a walk of one source has nothing to order");

      await mutateServiceOrder([]);

      assert.equal(readCell(generateChannelRowHtml("abcnews")).ranked, false, "with no list the walk is the head alone");
    } finally {

      await mutateAutomaticRanking(false);
      await mutateServiceOrder([]);
    }
  });

  test("a channel's own choice marks the cell whichever way the switch reads", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    try {

      await mutateServiceOrder([ "hulu", "yttv" ]);
      await mutateChannels((data) => {

        data.channelSources["abcnews"] = { automaticRanking: true };
        data.channelSources["cnn"] = { automaticRanking: false };
      });

      assert.equal(readCell(generateChannelRowHtml("abcnews")).ranked, true, "a channel ranking for itself with the switch off");

      await mutateAutomaticRanking(true);

      assert.equal(readCell(generateChannelRowHtml("cnn")).ranked, false, "a channel turning it off for itself with the switch on");
      assert.equal(readCell(generateChannelRowHtml("cnn")).ownOrder, false, "and a choice alone is no order of its own");
    } finally {

      await mutateAutomaticRanking(false);
      await mutateServiceOrder([]);
    }
  });
});

describe("a channel with no source a tune could try", () => {

  test("every source off stays in view with a class of its own, its health sentence saying why", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const sources = getServiceGroup("abcnews")?.variants.map((variant) => variant.key) ?? [];

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: sources };
    });

    const row = generateChannelRowHtml("abcnews");

    assert.ok(rowClasses(row).includes("channel-sources-off"), "the row dims and stays in view");
    assert.equal(rowClasses(row).includes("channel-unavailable"), false, "the class hide-disabled reads stays off");
    assert.equal(healthTitle(row), "Every source is off, so this channel has no available sources.");
  });

  test("a source off with the rest on unchecked services reads as every source off, because a source the list holds is the user's to switch back on", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
    });
    await mutateServiceOrder(["hulu"]);

    try {

      const row = generateChannelRowHtml("abcnews");

      assert.ok(rowClasses(row).includes("channel-sources-off"));
      assert.equal(rowClasses(row).includes("channel-unavailable"), false);
      assert.equal(readCell(row).none, true);
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel whose every service is off the list hides until Show disabled, its health sentence saying why", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["paramountplus"]);

    try {

      const row = generateChannelRowHtml("abcnews");

      assert.ok(rowClasses(row).includes("channel-unavailable"), "the class hide-disabled reads");
      assert.equal(rowClasses(row).includes("channel-sources-off"), false, "and not the one that stays in view");
      assert.equal(readCell(row).none, true, "the cell says so too");
      assert.equal(healthTitle(row), "None of this channel&#39;s services is on your list, so it has no available sources.");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel with a source carries neither class", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const classes = rowClasses(generateChannelRowHtml("abcnews"));

    assert.equal(classes.includes("channel-sources-off"), false);
    assert.equal(classes.includes("channel-unavailable"), false);
  });
});

describe("the Sources cell under the service list", () => {

  test("a source off the list leaves the cell, the rest named in the list's order", async () => {

    /* abcnews holds cox, directv, hulu, sling, xfinity and yttv sources and no website, so the list alone decides what the cell names. A channel with a website, abc
     * among them, would keep that source through any list, which is the subject of its own row below.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([ "sling", "hulu" ]);

    try {

      const row = generateChannelRowHtml("abcnews");
      const cell = readCell(row);
      const hulu = labelOf("abcnews", "abcnews-hulu");
      const sling = labelOf("abcnews", "abcnews-sling");

      assert.equal(cell.name, sling, "the list's first service leads");
      assert.deepEqual(cell.next, [hulu], "the next follows");
      assert.match(cell.label, new RegExp(": " + sling + ", " + hulu + "$"), "the label names each source the walk holds, and no other");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a longer walk shows every source after the first, in the walk's order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([ "cox", "hulu", "sling", "yttv" ]);

    try {

      assert.deepEqual(readCell(generateChannelRowHtml("abcnews")).next, [ "abcnews-hulu", "abcnews-sling", "abcnews-yttv" ].map((key) => labelOf("abcnews", key)));
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a stored order wins over the list's while its service is on the list", async () => {

    // The counterpart to the row below: the same channel with a stored order and a list, where only whether the list holds the stored source differs.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abcnews", "abcnews-hulu"); });
    await mutateServiceOrder([ "sling", "hulu" ]);

    try {

      const cell = readCell(generateChannelRowHtml("abcnews"));

      assert.equal(cell.name, labelOf("abcnews", "abcnews-hulu"), "the stored source leads");
      assert.deepEqual(cell.next, [labelOf("abcnews", "abcnews-sling")], "the list's order follows it");
      assert.equal(cell.ownOrder, true, "and the badge marks it");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a stored source off the list leaves the head to the first source the list holds, and the cell says nothing of it", async () => {

    /* With the stored order on yttv and a list of hulu alone, the walk holds hulu. The fallback is silent at the cell level: no class says unavailable, no fallback
     * marker shows, and the stored source is named nowhere, so a change that adds such an indicator comes to this row deliberately. The badge stands, because the stored
     * name is still the channel's own order, kept for when the service returns to the list.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abcnews", "abcnews-yttv"); });
    await mutateServiceOrder(["hulu"]);

    try {

      const cell = readCell(generateChannelRowHtml("abcnews"));

      assert.equal(cell.name, labelOf("abcnews", "abcnews-hulu"), "the source the list holds leads");
      assert.deepEqual(cell.next, [], "and nothing follows it");
      assert.doesNotMatch(cell.label, new RegExp(labelOf("abcnews", "abcnews-yttv")), "the stored source is named nowhere");
      assert.equal(cell.html.includes("class=\"unavailable\""), false, "no element carries class=\"unavailable\" inside the cell");
      assert.equal(cell.html.includes("class=\"fallback-"), false, "no element carries a class starting with \"fallback-\" inside the cell");
      assert.equal(cell.none, false, "and the cell does not say the channel has no sources");
      assert.equal(cell.ownOrder, true, "the stored name is still the channel's own");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("with no stored order and the channel's own service off the list, the source the list holds leads", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      const cell = readCell(generateChannelRowHtml("abcnews"));

      assert.equal(cell.name, labelOf("abcnews", "abcnews-hulu"));
      assert.equal(cell.ownOrder, false, "nothing is stored, so nothing is marked");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a list leaving out Channel Website still leads with a channel's website, which no list can leave out", async () => {

    /* isServiceTagEnabled answers true for "direct" whatever the list holds, because a network's own site needs no subscription. A change that consulted only the list
     * would silently take the website out of every cell here.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      const cell = readCell(generateChannelRowHtml("abc"));

      assert.equal(cell.name, labelOf("abc", "abc"), "the website leads");
      assert.deepEqual(cell.next, [labelOf("abc", "abc-hulu")], "and the listed service follows");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("Channel Website stands in when the list holds none of a channel's services, whatever is stored", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-yttv"); });
    await mutateServiceOrder(["paramountplus"]);

    try {

      const cell = readCell(generateChannelRowHtml("abc"));

      assert.equal(cell.name, labelOf("abc", "abc"), "the network's own website is the only source left");
      assert.deepEqual(cell.next, [], "and nothing follows it");
      assert.doesNotMatch(cell.label, new RegExp(labelOf("abc", "abc-yttv")), "the stored source is named nowhere");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("the Sources cell with no list saved", () => {

  test("names the head alone and no fallback, because no list means no fallback", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([]);

    const cell = readCell(generateChannelRowHtml("abcnews"));
    const first = labelOf("abcnews", "abcnews");

    assert.equal(cell.name, first, "the channel's usual source leads");
    assert.deepEqual(cell.next, [], "no second source is shown though the channel holds several");
    assert.match(cell.label, new RegExp(": " + first + "$"), "and the label names the head alone");
  });

  test("a stored order names its head alone too", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([]);
    await mutateChannels((data) => { promoteSource(data, "abcnews", "abcnews-yttv"); });

    const cell = readCell(generateChannelRowHtml("abcnews"));

    assert.equal(cell.name, labelOf("abcnews", "abcnews-yttv"), "the stored source leads, since a user can choose the first source with no list");
    assert.deepEqual(cell.next, [], "and nothing follows it");
    assert.equal(cell.ownOrder, true, "the badge marks the choice");
  });
});

describe("the Sources cell's icon", () => {

  test("a head on a service draws the icon the service's tag names", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      const meta = getServiceMeta().get("hulu");

      assert.ok(meta?.domain, "precondition: the service knows its domain");
      assert.deepEqual(readCell(generateChannelRowHtml("abcnews")).icon, { domain: meta.domain, iconUrl: meta.iconUrl ?? null });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel website, whose tag names no domain, draws its own URL's domain", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(readCell(generateChannelRowHtml("usa")).icon?.domain, getSourceDomain("usa"));
  });

  test("a URL the user entered leads under its own name, drawing its own domain", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://mytv.example.test/live" };
    });

    const cell = readCell(generateChannelRowHtml("abc"));

    assert.equal(cell.name, labelOf("abc", "abc"), "the group's label names the custom source");
    assert.equal(cell.icon?.domain, getSourceDomain("abc"));
    assert.ok(getSourceDomain("abc").endsWith("example.test"), "precondition: the domain is the entered URL's");
  });

  test("a channel with one source names it from the channel, drawing its URL's domain, with nothing after it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-own"] = { name: "My Own", url: "https://watch.example.test/live" };
    });

    const cell = readCell(generateChannelRowHtml("my-own"));

    assert.equal(cell.icon?.domain, getSourceDomain("my-own"));
    assert.ok(cell.name, "the one source has a name");
    assert.deepEqual(cell.next, []);
    assert.equal(cell.ownOrder, false);
  });

  test("a channel with no source names no icon", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["paramountplus"]);

    try {

      assert.equal(readCell(generateChannelRowHtml("abcnews")).icon, null);
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("the Sources column keeps its place and its sort", () => {

  test("the third cell sorts on the first source's label, whichever source that is", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const sortValue = (): string => sourcesSortValue(generateChannelRowHtml("abcnews"));

    assert.equal(sortValue(), labelOf("abcnews", "abcnews").toLowerCase());

    await mutateServiceOrder(["hulu"]);

    try {

      assert.equal(sortValue(), labelOf("abcnews", "abcnews-hulu").toLowerCase(), "a list moving the head moves the sort");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a custom first source sorts on the group's label the cell names it with, apart from its URL's service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://mytv.example.test/live" };
    });

    const row = generateChannelRowHtml("abc");
    const name = readCell(row).name ?? "";

    assert.equal(name, labelOf("abc", "abc"), "precondition: the cell names the custom source by its group's label");
    assert.notEqual(bindingLabelOf("abc").toLowerCase(), name.toLowerCase(), "precondition: the channel's binding names it apart");
    assert.equal(sourcesSortValue(row), name.toLowerCase());
  });

  test("a channel's original named first sorts on the group's label the cell names it with", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["cnn"] = { url: "https://example.test/my-cnn" };
      data.channelSources["cnn"] = { first: ["cnn:predefined"] };
    });

    const row = generateChannelRowHtml("cnn");
    const name = readCell(row).name ?? "";

    assert.equal(name, labelOf("cnn", "cnn:predefined"), "precondition: the original leads under its group's label");
    assert.equal(sourcesSortValue(row), name.toLowerCase());
  });

  test("with no list saved, a channel sorts on the one source its walk holds", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([]);
    await mutateChannels((data) => { promoteSource(data, "abcnews", "abcnews-yttv"); });

    const row = generateChannelRowHtml("abcnews");

    assert.deepEqual(readCell(row).next, [], "precondition: the walk holds one source");
    assert.equal(sourcesSortValue(row), labelOf("abcnews", "abcnews-yttv").toLowerCase());
  });

  test("a channel with several sources sorts on the ranked head's label", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder([ "hulu", "yttv" ]);

    try {

      await mutateChannels((data) => { promoteSource(data, "abcnews", "abcnews-yttv"); });

      const row = generateChannelRowHtml("abcnews");

      assert.ok(readCell(row).next.length > 0, "precondition: more sources follow the head");
      assert.equal(sourcesSortValue(row), labelOf("abcnews", "abcnews-yttv").toLowerCase());
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel with nothing to walk sorts by the key a channel with no tags takes, after the channels naming a source", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateServiceOrder(["paramountplus"]);

    try {

      const row = generateChannelRowHtml("abcnews");

      assert.equal(readCell(row).none, true, "precondition: the cell names no source");
      assert.equal(sourcesSortValue(row), "zz", "the key a channel with no tags takes");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel's name reaches the label escaped once", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["my-own"] = { name: "<b>\"Mine\"</b>", url: "https://watch.example.test/live" };
    });

    assert.ok(readCell(generateChannelRowHtml("my-own")).label.startsWith("Sources for &lt;b&gt;&quot;Mine&quot;&lt;/b&gt;: "));
  });
});
