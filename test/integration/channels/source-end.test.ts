/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * source-end.test.ts: HTTP-level integration coverage for what every write of the channels file does with a channel's stored switches when a source of the person's
 * own ends or begins: each switch name keeps meaning the source the person set, and a predefined channel's original switches back on when the write took away every
 * source that was on. Every setup and act goes through the real routes, the editor's save, the delete, the Undo, Browse, the Sources tab, the pack import and the
 * channels import, and the rows read what the file and the running choices hold and whether the channel stays on the playlist GET /playlist serves.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getChannelAvailability, getChannelSource, getEffectiveOrder, listChannelSources, mutateServiceOrder } from "../../../src/config/services/services.ts";
import { getChannelListing, getStoredUserChannels } from "../../../src/config/channels/userChannels.ts";
import type { BootedApp } from "../../helpers/integration.helpers.ts";
import type { ChannelSourceChoice } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { readRecordText } from "../../helpers/undo.helpers.ts";
import { readStoredSources } from "../../../src/config/channels/store/storedSources.ts";

// The catalog's one-service channel the proofs run on, Bloomberg Originals on YouTube TV, and the address a person's own source of it reaches.
const BMO = "bloombergoriginals";
const BMO_URL = "https://tv.youtube.com/live";
const BMO_CUSTOM_URL = "https://other.test/bloomberg-live";

// The identity fields the edit form posts for Bloomberg Originals and for ABC, unchanged.
const BMO_IDENTITY = { channelNumber: "", guideTitle: "", hdhrEnabled: "true", logoUrl: "", name: "Bloomberg Originals", stationId: "175656", tags: "News" };
const ABC_IDENTITY = { name: "ABC", tags: "Local" };

// The list ABC runs under, which holds some of its sources and leaves out the rest, and the address typed for a source of the person's own.
const LIST = [ "direct", "cox", "hulu", "yttv" ];
const ABC_URL = "https://abc.com/watch-live";
const MINE_URL = "https://example.test/mine";

// The rows the form posts: the custom source being added, and a channel's own row.
const customRow = (url: string): Record<string, string> => ({ channelSelector: "", key: "+custom", profile: "", url });
const bmoRow = (url = BMO_URL): Record<string, string> => ({ channelSelector: "Bloomberg Originals", key: BMO, profile: "", url });
const abcRow = (url = ABC_URL): Record<string, string> => ({ channelSelector: "", key: "abc", profile: "", url });

// A channel's entries in the file, keyed by channel, beside the metadata the file carries.
type ChannelsFile = Record<string, unknown> & { channelSources?: Record<string, ChannelSourceChoice> };

type Ctx = Awaited<ReturnType<typeof createIntegrationContext>>;

/**
 * Sends a JSON request through a route and answers its status and parsed body.
 * @param app - The booted app.
 * @param method - The HTTP method.
 * @param route - The route, starting with "/".
 * @param body - The body, or undefined for a request with none.
 * @returns The response's status and body.
 */
async function send(app: BootedApp, method: "DELETE" | "PUT", route: string, body?: unknown): Promise<{ body: Record<string, unknown>; status: number }> {

  const response = await fetch(app.urlFor(route), { method,
    ...((body === undefined) ? {} : { body: JSON.stringify(body), headers: { "content-type": "application/json" } }) });

  return { body: await response.json() as Record<string, unknown>, status: response.status };
}

/**
 * Sends an editor save for a channel and asserts it was taken.
 * @param app - The booted app.
 * @param key - The channel key.
 * @param body - The request body.
 */
async function save(app: BootedApp, key: string, body: Record<string, unknown>): Promise<void> {

  const { body: answer, status } = await send(app, "PUT", "/config/channels/" + key, body);

  assert.equal(status, 200, "the save is taken: " + JSON.stringify(answer));
}

/**
 * Reads what a person sees of a channel: the choice the file and the running choices hold, whether a source is on, and whether the playlist carries it.
 * @param ctx - The integration context.
 * @param app - The booted app.
 * @param key - The channel key.
 * @returns The channel's readings.
 */
async function observe(ctx: Ctx, app: BootedApp, key: string): Promise<{ availability: string; cached: unknown; file: unknown; onPlaylist: boolean }> {

  const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;
  const playlist = await (await fetch(app.urlFor("/playlist"))).text();

  return { availability: getChannelAvailability(key), cached: getChannelSource(key), file: file.channelSources?.[key], onPlaylist: playlist.includes("/hls/" + key +
    "/stream.m3u8") };
}

/**
 * Runs a row on a booted app under a list, and leaves no list behind.
 * @param list - The service list, empty for none.
 * @param body - The row.
 */
async function withApp(list: readonly string[], body: (app: BootedApp, ctx: Ctx) => Promise<void>): Promise<void> {

  await using ctx = await createIntegrationContext();

  await initializePersistence(ctx);

  const app = await bootApp(ctx);

  try {

    await mutateServiceOrder(list);
    await body(app, ctx);
  } finally {

    await mutateServiceOrder([]);
  }
}

// Bloomberg Originals' add of a custom source with both boxes on, the original's box off when asked.
const bmoAdd = (changes: Record<string, unknown> = {}): Record<string, unknown> => ({ ...BMO_IDENTITY, order: [ "+custom", BMO ],
  sources: [ customRow(BMO_CUSTOM_URL), bmoRow() ], ...changes });

// Browse's switch onto Hulu for Bloomberg Originals, which writes a source under the person's own key.
const BMO_HULU_SWITCH = { channels: [{ action: "switch", canonicalKey: BMO, channelSelector: "Bloomberg Originals", name: "Bloomberg Originals", serviceSlug: "hulu",
  url: "https://www.hulu.com/live" }] };

describe("a source of the person's own that was the last one on", () => {

  test("a removal of the custom source that was the last one on switches the original back on", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd({ off: [BMO] }));
      assert.deepEqual((await observe(ctx, app, BMO)).file, { off: [BMO + ":predefined"] }, "setup: the custom source is on and the original off");

      await save(app, BMO, { ...BMO_IDENTITY, order: [BMO + ":predefined"], remove: [BMO], sources: [] });

      const after = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the original's switch goes, so no choice is left");
      assert.equal(after.availability, "available", "the original is on");
      assert.equal(after.onPlaylist, true, "and the channel stays on the playlist");
    });
  });

  test("a removal of the custom source that was the last one on switches the original back on while the channel's own entry stands", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd({ channelNumber: "501", off: [BMO] }));
      assert.deepEqual((await observe(ctx, app, BMO)).file, { off: [BMO + ":predefined"] }, "setup: the custom source is on and the original off");

      await save(app, BMO, { ...BMO_IDENTITY, channelNumber: "501", order: [BMO + ":predefined"], remove: [BMO], sources: [] });

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;
      const after = await observe(ctx, app, BMO);

      assert.equal(String((file[BMO] as { channelNumber?: unknown } | undefined)?.channelNumber), "501", "the channel's own entry keeps its channel number");
      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the original's switch goes, so no choice is left");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "the original is on and the channel stays on the playlist");
    });
  });

  test("a removal of a source under the person's own key that was the one source on switches the original back on", async () => {

    await withApp([], async (app, ctx) => {

      assert.equal((await postJson(app, "/config/channels/modify", BMO_HULU_SWITCH)).status, 200, "setup: the switch is taken");
      await save(app, BMO, { ...BMO_IDENTITY, off: [BMO] });
      assert.equal((await observe(ctx, app, BMO)).availability, "available", "setup: the person's source is the one source on");

      await save(app, BMO, { ...BMO_IDENTITY, order: [BMO], remove: [BMO + "-hulu"], sources: [bmoRow()] });

      const after = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the original's switch goes");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "the original is on and the channel stays on the playlist");
    });
  });

  test("a removal of the last source on beside a switched-off custom source switches the original on and leaves the custom source off", async () => {

    await withApp([], async (app, ctx) => {

      assert.equal((await postJson(app, "/config/channels/modify", BMO_HULU_SWITCH)).status, 200, "setup: the switch is taken");
      await save(app, BMO, bmoAdd({ off: [BMO], order: [ "+custom", BMO, BMO + "-hulu" ] }));

      const switched = await send(app, "PUT", "/config/channels/" + BMO + "/sources", { off: [ BMO, BMO + ":predefined" ] });

      assert.equal(switched.status, 200, "setup: the Sources tab switches the custom source and the original off");
      assert.deepEqual(getEffectiveOrder(BMO), [BMO + "-hulu"], "setup: the person's Hulu source is the one source on");

      await save(app, BMO, { ...BMO_IDENTITY, order: [ BMO, BMO + ":predefined" ], remove: [BMO + "-hulu"], sources: [{ ...customRow(BMO_CUSTOM_URL), key: BMO }] });

      const after = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: { off: [BMO] }, file: { off: [BMO] } },
        "the custom source keeps the switch the person set, in the file as in the running choices");
      assert.deepEqual(getEffectiveOrder(BMO), [BMO + ":predefined"], "the original comes back on and the custom source stays off");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "and the channel stays on the playlist");
    });
  });

  test("a removal of the last source on of a channel the person created leaves each switch as set", async () => {

    await withApp([], async (app, ctx) => {

      assert.equal((await postJson(app, "/config/channels/modify", { channels: [{ action: "add", name: "Mine", url: MINE_URL }] })).status, 200,
        "setup: Browse creates the channel");
      assert.equal((await postJson(app, "/config/channels/modify", { channels: [{ action: "add", channelSelector: "Mine", name: "Mine", serviceSlug: "hulu",
        url: "https://www.hulu.com/live" }] })).status, 200, "setup: Browse adds its Hulu source");

      const switched = await send(app, "PUT", "/config/channels/mine/sources", { off: ["mine"] });

      assert.equal(switched.status, 200, "setup: the Sources tab switches the channel's own source off");
      assert.deepEqual(getEffectiveOrder("mine"), ["mine-hulu"], "setup: the Hulu source is the one source on");

      await save(app, "mine", { name: "Mine", order: ["mine"], remove: ["mine-hulu"], sources: [], tags: "" });

      const after = await observe(ctx, app, "mine");

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: { off: ["mine"] }, file: { off: ["mine"] } },
        "the channel's own source stays off as the person set it, in the file as in the running choices");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "sourcesOff", onPlaylist: false },
        "and the channel leaves the playlist");
    });
  });

  test("a save setting the custom row back to the catalog's address keeps the original on", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd());
      await save(app, BMO, { ...BMO_IDENTITY, off: [BMO] });
      assert.deepEqual((await observe(ctx, app, BMO)).file, { off: [BMO] }, "setup: the custom source is off and the original on");

      await save(app, BMO, { ...BMO_IDENTITY, sources: [bmoRow()] });

      const after = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the ended custom source's switch goes with it");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "the original the person left on stays on");
    });
  });

  test("a delete of the override with the custom source off keeps the original on", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd());
      await save(app, BMO, { ...BMO_IDENTITY, off: [BMO] });

      assert.equal((await send(app, "DELETE", "/config/channels/" + BMO)).status, 200, "the delete is taken");

      const after = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the ended custom source's switch goes with it");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "the original the person left on stays on");
    });
  });

  test("a delete with the custom source on and the original off leaves no :predefined name in the file and keeps the automatic-ranking choice, and an add after " +
    "it starts with every source on", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd({ automaticRanking: false, off: [BMO] }));
      assert.deepEqual((await observe(ctx, app, BMO)).file, { automaticRanking: false, off: [BMO + ":predefined"] }, "setup: the original is off");

      assert.equal((await send(app, "DELETE", "/config/channels/" + BMO)).status, 200, "the delete is taken");

      const deleted = await observe(ctx, app, BMO);

      assert.deepEqual({ cached: deleted.cached, file: deleted.file }, { cached: { automaticRanking: false }, file: { automaticRanking: false } },
        "the original's switch goes from the file as from the running choices, and the automatic-ranking choice stands");
      assert.equal(deleted.onPlaylist, true, "the original plays");

      await save(app, BMO, bmoAdd());

      assert.deepEqual((await observe(ctx, app, BMO)).file, { automaticRanking: false }, "no stale name switches the original off again");
      assert.deepEqual(new Set(getEffectiveOrder(BMO)), new Set([ BMO, BMO + ":predefined" ]), "both boxes the person left on are on");
    });
  });

  test("a delete of the override keeps the original's switch while another source stays on", async () => {

    await withApp(LIST, async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"], sources: [ customRow(MINE_URL), abcRow() ] });
      assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc:predefined"] }, "setup: the custom source is on and the original off");

      assert.equal((await send(app, "DELETE", "/config/channels/abc")).status, 200, "the delete is taken");

      const after = await observe(ctx, app, "abc");

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: { off: ["abc"] }, file: { off: ["abc"] } },
        "the original keeps the switch the person set, in the file as in the running choices");
    });
  });

  test("a pack import ending the custom source keeps the original on", async () => {

    await withApp([], async (app, ctx) => {

      await save(app, BMO, bmoAdd());
      await save(app, BMO, { ...BMO_IDENTITY, off: [BMO] });

      const pack = { channels: { [BMO]: { channelSelector: "Bloomberg Originals", name: "Bloomberg Originals", url: BMO_URL } }, name: "Probe Pack",
        profiles: { "probe-pack": { description: "probe pack profile", extends: "standard", summary: "probe" } }, version: 1 };

      assert.equal((await postJson(app, "/config/profiles/import", pack)).status, 200, "the import is taken");

      const after = await observe(ctx, app, BMO);

      assert.equal(listChannelSources(BMO).some((source) => source.custom), false, "precondition: the pack's entry ended the custom source");
      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: undefined, file: undefined }, "the ended custom source's switch goes with it");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "available", onPlaylist: true },
        "the original the person left on stays on");
    });
  });

  test("a switch name written between a delete and its Undo keeps the source it named, and the Undo leaves the channel otherwise as it stood", async () => {

    await withApp(LIST, async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"], sources: [ customRow(MINE_URL), abcRow() ] });

      const before = await readPersistedJson(ctx, "channels.json") as ChannelsFile;
      const deleted = await send(app, "DELETE", "/config/channels/abc");

      assert.equal(deleted.status, 200, "the delete is taken");
      assert.ok(readRecordText(deleted.body["previous"]), "precondition: the delete answers its record");

      // The Sources tab's write after the delete names the original by its key, the one name the channel then gives it.
      const anchored = await send(app, "PUT", "/config/channels/abc/sources", { anchors: { abc: true } });

      assert.equal(anchored.status, 200, "the Sources tab's write is taken");

      const { body, status } = await postJson(app, "/config/channels/restore", { previous: deleted.body["previous"] });

      assert.equal(status, 200, JSON.stringify(body));

      const after = await readPersistedJson(ctx, "channels.json") as ChannelsFile;
      const metadata = [ "channelSources", "migrationsApplied", "schemaVersion", "tagRegistry" ];
      const entries = (file: ChannelsFile): Record<string, unknown> => Object.fromEntries(Object.entries(file).filter(([key]) => !metadata.includes(key)));

      assert.deepEqual(entries(after), entries(before), "the channels stand as they stood before the delete");
      assert.deepEqual(after.channelSources?.["abc"], { anchors: { "abc:predefined": true }, off: ["abc:predefined"] },
        "the anchor the person set stays on the original, and the original's switch is as it stood");
    });
  });
});

describe("a save that ends a source of the person's own and switches sources off", () => {

  test("a save ending a source of the person's own and switching the original off in the same save keeps it off", async () => {

    await withApp([], async (app, ctx) => {

      assert.equal((await postJson(app, "/config/channels/modify", BMO_HULU_SWITCH)).status, 200, "setup: the switch is taken");

      const ranked = await send(app, "PUT", "/config/channels/" + BMO + "/sources", { order: [ BMO + "-hulu", BMO ] });

      assert.equal(ranked.status, 200, "setup: the Sources tab ranks Hulu first");

      await save(app, BMO, { ...BMO_IDENTITY, off: [BMO], order: [BMO], remove: [BMO + "-hulu"], sources: [bmoRow()] });

      const after = await observe(ctx, app, BMO);

      assert.deepEqual(after.file, { off: [BMO] }, "the original stays off as the person set it");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "sourcesOff", onPlaylist: false },
        "and the channel leaves the playlist");
    });
  });

  test("a save ending a source of the person's own and switching off every other source that was on keeps each off", async () => {

    await withApp([ "direct", "hulu" ], async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"], sources: [ customRow(MINE_URL), abcRow() ] });
      assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc:predefined"] }, "setup: the custom source and Hulu are on, the original off");

      await save(app, "abc", { ...ABC_IDENTITY, off: [ "abc-hulu", "abc:predefined" ], remove: ["abc"], sources: [] });

      const after = await observe(ctx, app, "abc");
      const off = (after.file as ChannelSourceChoice | undefined)?.off ?? [];

      assert.deepEqual(new Set(off), new Set([ "abc", "abc-hulu" ]), "every source the person switched off stays off");
      assert.deepEqual({ availability: after.availability, onPlaylist: after.onPlaylist }, { availability: "sourcesOff", onPlaylist: false },
        "and the channel leaves the playlist");
    });
  });
});

describe("an address typed over a predefined channel's own row", () => {

  test("an address typed over the own row starts on and leaves the original's switch on the original, and the catalog's address typed back returns the channel",
    async () => {

      await withApp(LIST, async (app, ctx) => {

        await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"] });
        await save(app, "abc", { ...ABC_IDENTITY, sources: [abcRow(MINE_URL)] });

        assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc:predefined"] }, "the original keeps its switch under its new key");
        assert.ok(getEffectiveOrder("abc").includes("abc"), "the address starts on");

        await save(app, "abc", { ...ABC_IDENTITY, sources: [abcRow()] });

        assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc"] }, "the catalog's address typed back returns the channel as it stood");
      });
    });

  test("the same address with a switch list sent keeps the original off and the address on, and with an anchor record sent keeps the original's anchor on the " +
    "original", async () => {

    await withApp(LIST, async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"] });
      await save(app, "abc", { ...ABC_IDENTITY, off: [ "abc", "abc-hulu" ], sources: [abcRow(MINE_URL)] });

      const file = (await observe(ctx, app, "abc")).file as ChannelSourceChoice | undefined;

      assert.deepEqual(new Set(file?.off), new Set([ "abc-hulu", "abc:predefined" ]),
        "the row the form showed as the original's off switch leaves the original off and the address on");
    });

    await withApp(LIST, async (app, ctx) => {

      const seeded = await send(app, "PUT", "/config/channels/abc/sources", { anchors: { abc: true }, off: ["abc"] });

      assert.equal(seeded.status, 200, "setup: the original is anchored and off");

      await save(app, "abc", { ...ABC_IDENTITY, anchors: { abc: true, "abc-hulu": true }, off: [ "abc", "abc-hulu" ], sources: [abcRow(MINE_URL)] });

      const file = (await observe(ctx, app, "abc")).file as ChannelSourceChoice | undefined;

      assert.deepEqual(file?.anchors, { "abc-hulu": true, "abc:predefined": true }, "the original keeps its anchor, and the address follows its own service");
      assert.deepEqual(new Set(file.off), new Set([ "abc-hulu", "abc:predefined" ]), "and the original stays off");
    });
  });

  test("the same address with its row unticked in that save switches the address off and leaves the original on", async () => {

    await withApp(LIST, async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"], sources: [abcRow(MINE_URL)] });

      assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc"] }, "the address is off");
      assert.ok(getEffectiveOrder("abc").includes("abc:predefined"), "and the original is on");
    });
  });
});

describe("the channels import and what a write composes", () => {

  test("a channels import that heals the channel's own binding onto a source of the person's own keeps the original's switch", async () => {

    await withApp(LIST, async (app, ctx) => {

      await save(app, "abc", { ...ABC_IDENTITY, off: ["abc"], sources: [ customRow(MINE_URL), abcRow() ] });
      assert.deepEqual((await observe(ctx, app, "abc")).file, { off: ["abc:predefined"] }, "setup: the custom source is on and the original off");

      const imported = await postJson(app, "/config/channels/import", { abc: { name: "ABC", url: "https://other.test/abc" },
        "abc-mine": { canonicalKey: "abc", url: "https://other.test/abc" } });

      assert.equal(imported.status, 200, JSON.stringify(imported.body));

      const after = await observe(ctx, app, "abc");

      assert.deepEqual({ cached: after.cached, file: after.file }, { cached: { first: ["abc-mine"], off: ["abc"] }, file: { first: ["abc-mine"], off: ["abc"] } },
        "the heal names the person's source first, and the original keeps the switch the person set");
    });
  });

  test("the sources a write composes for a channel are the ones the channel list holds", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["my-site"] = { description: "my site", extends: "standard", summary: "my site" };
      data.domains["mysite.example.test"] = { profile: "my-site", service: "My Site", serviceTag: "mysite" };
    });

    await mutateChannels((data) => {

      // Custom bindings on a channel with variants and on a one-service channel.
      data.channels["abc"] = { url: MINE_URL };
      data.channels[BMO] = { url: BMO_CUSTOM_URL };

      // An identity override and a person's own variant on a channel with variants, and a copy of a catalog variant the group folds.
      data.channels["cnn"] = { stationId: "99999" };
      data.channels["cnn-mine"] = { canonicalKey: "cnn", channelSelector: "CNN", url: "https://example.test/cnn-live" };
      data.channels["cnn-copy"] = { canonicalKey: "cnn", channelSelector: "CNN", url: "https://www.hulu.com/live" };

      // A catalog variant's delta.
      data.channels["abc-hulu"] = { channelSelector: "ABC East" };

      // An identity override on a one-service channel, and an address moved on a one-service channel's own service.
      data.channels["necn"] = { stationId: "12345" };
      data.channels["nbcsn"] = { url: "https://tv.youtube.com/live?moved=1" };

      // A channel the person created with a variant and a copy of it the group folds.
      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine-live" };
      data.channels["mine-copy"] = { canonicalKey: "mine", url: "https://example.test/mine-other" };
      data.channels["mine-other"] = { canonicalKey: "mine", url: "https://example.test/mine-other" };

      // A profile the person mapped to a service of its own, which makes a channel's own site its custom source.
      data.channels["nbc"] = { profile: "my-site" };
    });

    const keysOf = (key: string): string[] => listChannelSources(key).map((source) => source.key + (source.custom ? " (custom)" : ""));

    // The seeds reach the shapes they are for, as the channel list holds them.
    assert.deepEqual(keysOf(BMO), [ BMO + " (custom)", BMO + ":predefined" ], "precondition: a custom binding on a one-service channel gets the original beside it");
    assert.deepEqual(keysOf("necn"), ["necn"], "precondition: an identity override on a one-service channel stays its one source");
    assert.deepEqual(keysOf("nbcsn"), ["nbcsn"], "precondition: an address moved on its own service stays its one source");
    assert.equal(keysOf("cnn").includes("cnn-copy"), false, "precondition: the copy of a catalog variant folds");
    assert.ok(keysOf("cnn").includes("cnn-mine"), "precondition: the person's own variant is a source");
    assert.deepEqual(keysOf("mine"), [ "mine", "mine-copy" ], "precondition: a user channel's copy of its own variant folds");
    assert.ok(keysOf("nbc").includes("nbc (custom)"), "precondition: the mapped profile makes the channel's own site custom");

    const stored = getStoredUserChannels();

    for(const key of [ ...getChannelListing().map((entry) => entry.key), "no-such-channel" ]) {

      assert.deepEqual(readStoredSources(stored, key), listChannelSources(key), "the sources a write composes for " + key + " are the ones the channel list holds");
    }
  });
});
