/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.test.ts: HTTP-level integration coverage for the browse-modal apply endpoint (POST /config/channels/modify). The browse modal dispatches a batch of
 * entries with per-entry actions (add | enable | switch | remove); this suite exercises the endpoint through a real Express boot and asserts the on-disk shape
 * that each action produces. It is the sibling of crud.test.ts (single-channel form CRUD) and tags.test.ts (tag vocabulary): all three drive the same channels.json
 * store, but this suite asserts the browse-modal-specific contract that the others do not touch.
 *
 * The guarantees asserted are as follows. (1) buildUserChannel's variant branch: when an add resolves to a service variant of an existing predefined canonical
 * (canonicalKey set), the stored record carries binding-only fields (canonicalKey, url, channelSelector) and intentionally DROPS identity fields (name, stationId)
 * because identity is canonical-only. (2) A standalone add (no canonicalKey) preserves the submitted stationId on the identity-owning canonical record, and a batch entry
 * whose name yields no generatable key is skipped with a per-entry error while the rest of the batch still applies - the batch is not aborted. (3) The remove
 * action turns every entry the channel holds on the service off for that channel, deleting nothing and leaving its enable switch alone, apart from a channel the user
 * added on only that service, which it deletes. (4) A batch's enables of predefined channels land as one configuration write, dispatched once. (5) A switch or an
 * enable lets the channel use the service without ranking a source: the entries the channel holds there come back on and no variant is written, so a user override's
 * custom URL survives the channel store's normalizer, and a channel holding none gets the service's variant as a user channel, named nowhere in its choice. (6) An add
 * for a channel that already holds the browsed service through any entry writes nothing, read from the service groups for a committed channel and from the draft entry
 * for a channel the batch added.
 *
 * Fixtures are real predefined channels from src/config/channels/catalog.ts, with the user entries a row stores beside them: "abc" (multi-service, canonical is its own
 * "site" so the canonical tag is "direct"), "bloombergoriginals" (single-service - only YouTube TV, so its canonical tag is "yttv" and removing "yttv" leaves no
 * alternative) and "amcthrillers" (multi-service, its canonical is its sling service beside a yttv variant, so with no selection removing "sling" leaves it on
 * the removed service, and once overridden on hulu.com its group carries a :predefined entry for the sling service).
 */

import { PREDEFINED_SUFFIX, findServiceEntry, getEffectiveOrder, getFirstSource, getServiceGroup, getServiceTagForChannel, isChannelAvailableByService,
  setServiceOrder } from "../../../src/config/services/services.ts";
import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { disablePredefinedChannels, isPredefinedChannelDisabled } from "../../../src/config/channels/pageState.ts";
import assert from "node:assert/strict";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { registerConfigChangeHandler } from "../../../src/config/settings/reactivity.ts";

// What a batch that changed something ends its message with.
const RELOAD_HINT = " Reload the playlist in Channels DVR to see this change.";

// channels.json as a row reads it: the channel records at the top level beside the source choices, which the index signature's records carry too.
type PersistedFile = Record<string, { canonicalKey?: string; channelSelector?: string; url?: string } | undefined> & {
  channelSources?: Record<string, { first?: string[]; off?: string[] } | undefined>;
};

/**
 * Reads the persisted disabledPredefined list from config.json, tolerating the file's absence. The browse endpoint makes its one configuration write through
 * enablePredefinedChannels, which writes nothing for a batch with no key to enable, so a test that asserts a channel was NOT disabled must treat a missing
 * config.json as an empty disabled list rather than a read error.
 * @param ctx - The integration context whose data directory holds config.json.
 * @returns The persisted disabled-predefined keys, or an empty array when config.json does not exist.
 */
async function readDisabledPredefined(ctx: Parameters<typeof readPersistedJson>[0]): Promise<string[]> {

  try {

    const config = await readPersistedJson(ctx, "config.json") as { channels?: { disabledPredefined?: unknown } };
    const list = config.channels?.disabledPredefined;

    return Array.isArray(list) ? list.filter((key): key is string => typeof key === "string") : [];
  } catch {

    // config.json is absent because nothing wrote it - equivalent to no channels disabled.
    return [];
  }
}

describe("POST /config/channels/modify - add builds variant vs standalone records", () => {

  test("an add resolving to a variant of an existing canonical stores binding-only fields and drops identity", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* "ABC" generates the base key "abc", which is an existing predefined canonical. With a serviceSlug set, the endpoint forms the variant key "abc-custom" and
     * calls buildUserChannel with canonicalKey "abc" - the variant branch. The submitted name and stationId are identity fields and must NOT survive onto the
     * variant record; only the binding fields (canonicalKey, url, channelSelector) are stored.
     */
    const response = await fetch(urlFor("/config/channels/modify"), {

      body: JSON.stringify({ channels: [
        { action: "add", channelSelector: "ABCSEL", name: "ABC", serviceSlug: "custom", stationId: "777777", url: "https://example.test/abc-variant" }
      ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "modify should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const record = persisted["abc-custom"];

    assert.ok(record && (typeof record === "object"), "the variant record should be persisted under the derived variant key");

    const variant = record as Record<string, unknown>;

    assert.equal(variant["canonicalKey"], "abc", "the variant must bind to its canonical via canonicalKey");
    assert.equal(variant["url"], "https://example.test/abc-variant", "the variant must carry the submitted binding url");
    assert.equal(variant["channelSelector"], "ABCSEL", "the variant must carry the submitted channelSelector");
    assert.equal("name" in variant, false, "the variant must drop the identity name field - identity is canonical-only");
    assert.equal("stationId" in variant, false, "the variant must drop the identity stationId field - identity is canonical-only");
  });

  test("a standalone add preserves the submitted stationId on the identity-owning canonical record", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* "Test Standalone News" generates the base key "test-standalone-news", which matches no predefined canonical. With no canonicalKey, the endpoint stores a
     * standalone canonical that owns its own identity, so the submitted stationId is preserved (unlike the variant branch, which drops it).
     */
    const response = await fetch(urlFor("/config/channels/modify"), {

      body: JSON.stringify({ channels: [
        { action: "add", channelSelector: "TSN", name: "Test Standalone News", stationId: "424242", url: "https://example.test/standalone" }
      ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "modify should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const record = persisted["test-standalone-news"];

    assert.ok(record && (typeof record === "object"), "the standalone canonical should be persisted under its generated key");

    const channel = record as Record<string, unknown>;

    assert.equal(channel["name"], "Test Standalone News", "the standalone canonical must own its identity name");
    assert.equal(channel["stationId"], "424242", "the standalone canonical must preserve the submitted stationId");
    assert.equal(channel["url"], "https://example.test/standalone", "the standalone canonical must carry the submitted url");
    assert.equal("canonicalKey" in channel, false, "a standalone canonical must not carry a canonicalKey binding");
  });

  test("a batch entry whose name yields no key is skipped with a per-entry error while the sibling good entry still applies", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* The bad entry is listed FIRST so that if the baseKey-failure guard aborted the batch, the good sibling that follows would never apply. "!!!" sanitizes to a
     * non-empty name (so it passes the name-required and url checks) but generateChannelKey yields an empty key, tripping the per-entry "Could not generate key"
     * guard, which continues to the next entry. The good sibling must therefore land on disk, and the response must report exactly one add.
     */
    const response = await fetch(urlFor("/config/channels/modify"), {

      body: JSON.stringify({ channels: [
        { action: "add", name: "!!!", url: "https://example.test/nokey" },
        { action: "add", name: "Batch Good Channel", stationId: "555555", url: "https://example.test/good" }
      ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "modify should succeed even when one entry is skipped; body: " + (await response.clone().text()).slice(0, 200));

    const body = await response.json() as { message?: string };

    assert.ok(typeof body.message === "string", "the response must carry a summary message");
    assert.ok(body.message.includes("Added 1 channel."), "exactly one channel should be added - the bad entry is skipped, not fatal: " + body.message);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const good = persisted["batch-good-channel"];

    assert.ok(good && (typeof good === "object"), "the good sibling must apply even though it followed a skipped entry");
    assert.equal((good as Record<string, unknown>)["stationId"], "555555", "the good sibling must carry its submitted stationId");
    assert.equal("" in persisted, false, "the empty-key bad entry must not be persisted under an empty key");
  });

  test("a variant an add creates comes back on and unranked, past names an import left in the file", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channelSources["mine"] = { first: [ "mine-hulu", "mine" ], off: ["mine-hulu"] };
    });

    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: [
      { action: "add", channelSelector: "Mine", name: "Mine", serviceSlug: "hulu", url: "https://www.hulu.com/live" }
    ] });

    assert.equal(status, 200, "the request should succeed");
    assert.ok(String(body["message"]).includes("Added 1 channel."), "the response should report one added channel: " + String(body["message"]));

    const file = await readPersistedJson(ctx, "channels.json") as PersistedFile;

    assert.equal(file["mine-hulu"]?.canonicalKey, "mine", "the variant is written");
    assert.deepEqual(file.channelSources?.["mine"], { first: ["mine"] }, "its names are gone and the rest of the order stands");
    assert.ok(getEffectiveOrder("mine").includes("mine-hulu"), "the variant is on");
  });
});

describe("POST /config/channels/modify - an add for a channel already on the service adds nothing", () => {

  const SLING_GUIDE_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";

  interface PersistedAdds {

    channels: Record<string, { canonicalKey?: string; url?: string } | undefined>;
    message: string;
  }

  /**
   * Builds a browse add on the catalog's amcthrillers, whose name generates the catalog key.
   * @param serviceSlug - The browsed service.
   * @param url - The service's guide URL.
   * @returns The batch entry.
   */
  function addAmcThrillers(serviceSlug: string, url: string): Record<string, string> {

    return { action: "add", channelSelector: "AMC Thrillers", name: "AMCThrillers", serviceSlug, url };
  }

  /**
   * Posts a batch of browse adds to the modify endpoint, asserts the request succeeds, and reads the response's message and the channels.json the write leaves on disk.
   * @param ctx - The integration context whose data directory holds channels.json.
   * @param entries - The batch's entries.
   * @returns The response's message and the persisted channel records.
   */
  async function postAdds(ctx: Parameters<typeof bootApp>[0], entries: Record<string, string>[]): Promise<PersistedAdds> {

    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: entries });

    assert.equal(status, 200, "the request should succeed");

    return { channels: await readPersistedJson(ctx, "channels.json") as PersistedAdds["channels"], message: String(body["message"]) };
  }

  test("an add on the canonical's own service writes nothing and answers that no change was made", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The canonical is on the sling service, and no entry holds the amcthrillers-sling key the add would compose.
    const { channels, message } = await postAdds(ctx, [addAmcThrillers("sling", SLING_GUIDE_URL)]);

    assert.equal(message, "No changes made.");
    assert.equal("amcthrillers-sling" in channels, false, "no copy of the canonical is written");
  });

  test("an add on a single-service catalog channel's service writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(getServiceGroup("bloombergoriginals"), undefined, "precondition: the catalog's bloombergoriginals has no group");

    const { channels, message } = await postAdds(ctx, [{ action: "add", name: "BloombergOriginals", serviceSlug: "yttv", url: "https://tv.youtube.com/live" }]);

    assert.equal(message, "No changes made.");
    assert.equal("bloombergoriginals-yttv" in channels, false, "no variant is written");
  });

  test("an add on a service a variant under another key holds writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-custom"] = { canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" };
    });

    const { channels, message } = await postAdds(ctx, [{ action: "add", name: "Mine", serviceSlug: "hulu", url: "https://www.hulu.com/live" }]);

    assert.equal(message, "No changes made.");
    assert.equal("mine-hulu" in channels, false, "the variant the key convention names is not written beside the one on the service");
  });

  test("an add on a service the channel holds through its profile writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "standard", service: "Mapped Service", serviceTag: "mappedservice" };
    });

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", profile: "standard", url: "https://example.test/mine" };
    });

    const { channels, message } = await postAdds(ctx, [{ action: "add", name: "Mine", serviceSlug: "mappedservice", url: "https://example.test/other" }]);

    assert.equal(message, "No changes made.");
    assert.equal("mine-mappedservice" in channels, false, "no variant is written");
  });

  test("an add on a service the channel's group holds no entry on writes the variant", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { channels, message } = await postAdds(ctx, [addAmcThrillers("hulu", "https://www.hulu.com/live")]);

    assert.ok(message.includes("Added 1 channel."), "the response should report one added channel: " + message);
    assert.equal(channels["amcthrillers-hulu"]?.canonicalKey, "amcthrillers", "the variant binds to its canonical");
  });

  test("an add on the service of a user override's original writes no variant, because the original answers for its service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://www.hulu.com/watch/amc-thrillers" };
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");

    const { channels, message } = await postAdds(ctx, [addAmcThrillers("sling", SLING_GUIDE_URL)]);

    assert.equal(message.includes("Added"), false, "the response reports no added channel: " + message);
    assert.equal("amcthrillers-sling" in channels, false, "no copy of the original is written");
  });

  test("a second add of a channel the batch added on its own service writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The committed service groups hold neither entry yet, so the second add reads the first's draft entry, which is already on the service.
    const entry = { action: "add", name: "Batch Twin", serviceSlug: "hulu", url: "https://www.hulu.com/live" };
    const { channels, message } = await postAdds(ctx, [ entry, entry ]);

    assert.ok(message.includes("Added 1 channel."), "the response should report one added channel: " + message);
    assert.equal(channels["batch-twin"]?.url, "https://www.hulu.com/live", "the first add writes the channel");
    assert.equal("batch-twin-hulu" in channels, false, "the second add writes no variant");
  });

  test("a second add of a channel the batch added on another service writes the variant", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The first add's URL sits on an untagged domain, so its draft entry reads the direct tag and holds nothing on the batch's service.
    const { channels, message } = await postAdds(ctx, [
      { action: "add", name: "Batch Twin", serviceSlug: "sling", url: "https://example.test/first" },
      { action: "add", name: "Batch Twin", serviceSlug: "sling", url: "https://example.test/second" }
    ]);

    assert.ok(message.includes("Added 2 channels."), "the response should report two added channels: " + message);
    assert.equal(channels["batch-twin"]?.url, "https://example.test/first", "the first add writes the channel");
    assert.equal(channels["batch-twin-sling"]?.url, "https://example.test/second", "the second add writes the variant");
  });
});

describe("POST /config/channels/modify - remove turns the service off and deletes only a channel the user added on it alone", () => {

  /**
   * Posts one remove to the modify endpoint and reads the channels.json it leaves on disk.
   * @param ctx - The integration context whose data directory holds channels.json.
   * @param canonicalKey - The channel the remove names.
   * @param serviceSlug - The service being unchecked.
   * @returns The response's message and the persisted file.
   */
  async function postRemove(ctx: Parameters<typeof bootApp>[0], canonicalKey: string, serviceSlug: string): Promise<{ file: PersistedFile; message: string }> {

    const entry = { action: "remove", canonicalKey, name: canonicalKey, serviceSlug };
    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: [entry] });

    assert.equal(status, 200, "the request should succeed");

    return { file: await readPersistedJson(ctx, "channels.json") as PersistedFile, message: String(body["message"]) };
  }

  test("removing one service from a multi-service channel turns its entry off, keeps the channel's order and disables nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-directv"] };
    });

    const { file, message } = await postRemove(ctx, "abc", "hulu");

    assert.equal(message, "Turned this service off for 1 channel." + RELOAD_HINT);
    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-directv"], off: ["abc-hulu"] }, "the entry goes off and the named source stays");
    assert.deepEqual(await readDisabledPredefined(ctx), [], "a remove writes no disabled list");
  });

  test("removing the only service of a single-service predefined channel turns its source off, leaving its enable switch alone", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(getServiceGroup("bloombergoriginals"), undefined, "precondition: the catalog's bloombergoriginals has no group");

    const { file } = await postRemove(ctx, "bloombergoriginals", "yttv");

    assert.deepEqual(file.channelSources?.["bloombergoriginals"], { off: ["bloombergoriginals"] }, "its source goes off");
    assert.equal((await readDisabledPredefined(ctx)).includes("bloombergoriginals"), false, "the channel's enable switch stays as it was");
    assert.equal(isPredefinedChannelDisabled("bloombergoriginals"), false, "the running list holds the same answer");
    assert.equal(isChannelAvailableByService("bloombergoriginals"), false, "with no source left the channel leaves the lineup");
  });

  test("removing the service every entry of a predefined channel is on turns them all off and deletes none", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["bloombergoriginals-mine"] = { canonicalKey: "bloombergoriginals", channelSelector: "Own Spelling", url: "https://tv.youtube.com/live" };
    });

    const { file } = await postRemove(ctx, "bloombergoriginals", "yttv");

    assert.deepEqual(file.channelSources?.["bloombergoriginals"], { off: [ "bloombergoriginals", "bloombergoriginals-mine" ] }, "both entries go off");
    assert.equal(file["bloombergoriginals-mine"]?.channelSelector, "Own Spelling", "the user's variant stays with its selector");
    assert.equal((await readDisabledPredefined(ctx)).includes("bloombergoriginals"), false, "the channel's enable switch stays as it was");
  });

  test("removing a service holding a user channel's variant keeps the variant and its selector, with the service off for that channel", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/mine" };
    });

    const { file } = await postRemove(ctx, "mine", "hulu");

    assert.equal(file["mine-my"]?.channelSelector, "Own Spelling", "the variant stays with its selector");
    assert.deepEqual(file.channelSources?.["mine"], { off: ["mine-my"] }, "the variant goes off");
    assert.equal(file["mine"]?.url, "https://example.test/mine", "the channel stays");
  });

  test("removing the only service of a channel the user added deletes the channel", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
    });

    const { file, message } = await postRemove(ctx, "mine", "hulu");

    assert.equal(message, "Deleted 1 channel." + RELOAD_HINT, "a deleted channel counts apart from a source turned off");
    assert.equal("mine" in file, false, "the channel is deleted");
    assert.equal(file.channelSources?.["mine"], undefined, "no choice is left for a recreated key");
  });

  test("a batch names a source turned off and a channel deleted apart, each with its own count", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["yours"] = { name: "Yours", url: "https://www.hulu.com/watch/yours" };
    });

    const remove = (canonicalKey: string): Record<string, string> => ({ action: "remove", canonicalKey, name: canonicalKey, serviceSlug: "hulu" });
    const { body } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: [ remove("abc"), remove("mine"), remove("yours") ] });

    assert.equal(body["message"], "Turned this service off for 1 channel. Deleted 2 channels." + RELOAD_HINT);
  });

  test("removing the service every entry of a user channel is on deletes each of them", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/other" };
    });

    const { file } = await postRemove(ctx, "mine", "hulu");

    assert.equal("mine" in file, false, "the channel is deleted");
    assert.equal("mine-my" in file, false, "its variant on the service goes with it");
  });

  test("removing the only service of a user channel takes a copy its group folds with it, so nothing is left naming a channel that is gone", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-copy"] = { canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" };
    });

    assert.deepEqual(getServiceGroup("mine")?.variants.map((variant) => variant.key), ["mine"], "precondition: the copy adds no entry to the group");

    const { file } = await postRemove(ctx, "mine", "hulu");

    assert.equal("mine" in file, false, "the channel is deleted");
    assert.equal("mine-copy" in file, false, "the copy goes with it");
  });

  test("removing a user channel's own service keeps it while a variant on another service stands, its original turned off", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", url: "https://example.test/mine" };
    });

    const { file } = await postRemove(ctx, "mine", "hulu");

    assert.equal(file["mine"]?.url, "https://www.hulu.com/watch/mine", "the channel stays");
    assert.deepEqual(file.channelSources?.["mine"], { off: ["mine"] }, "its entry on the service goes off");
    assert.equal(getFirstSource("mine"), "mine-my", "the variant on the other service tunes next");
  });

  test("a remove naming a service the channel holds nothing on changes nothing and counts nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channelSources["mine"] = { first: ["mine"] };
    });

    const { file, message } = await postRemove(ctx, "mine", "hulu");

    assert.equal(message, "No changes made.");
    assert.deepEqual(file.channelSources?.["mine"], { first: ["mine"] }, "the channel's choice stands without an empty list beside it");
    assert.equal(file["mine"]?.url, "https://example.test/mine", "the channel stays");
  });

  test("removing a user override's original turns off the :predefined entry and leaves the custom URL on", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://www.hulu.com/watch/amc-thrillers" };
    });

    const { file } = await postRemove(ctx, "amcthrillers", "sling");

    assert.deepEqual(file.channelSources?.["amcthrillers"], { off: ["amcthrillers" + PREDEFINED_SUFFIX] }, "the original goes off under its own key");
    assert.equal(file["amcthrillers"]?.url, "https://www.hulu.com/watch/amc-thrillers", "the custom URL stays");
    assert.equal(getFirstSource("amcthrillers"), "amcthrillers", "the custom URL tunes next");
  });
});

describe("POST /config/channels/modify - a batch's enables land as one configuration write", () => {

  test("a batch that enables two predefined channels and removes a service writes the disabled list once, holding only the key it kept", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await disablePredefinedChannels([ "abc", "cnn", "nbc" ]);

    let dispatches = 0;

    registerConfigChangeHandler("channels.disabledPredefined", async () => {

      dispatches++;

      return [];
    });

    const { body, status } = await postJson({ urlFor }, "/config/channels/modify", { channels: [
      { action: "enable", canonicalKey: "abc", name: "ABC", serviceSlug: "hulu" },
      { action: "enable", canonicalKey: "nbc", name: "NBC", serviceSlug: "hulu" },
      { action: "remove", canonicalKey: "bloombergoriginals", name: "Bloomberg Originals", serviceSlug: "yttv" }
    ] });

    assert.equal(status, 200, "the batch should succeed");
    assert.equal(body["message"], "Enabled 2 channels. Turned this service off for 1 channel." + RELOAD_HINT, "the enables count apart, ahead of the turn-off");
    assert.equal(dispatches, 1, "the enables were one write, dispatched once");
    assert.deepEqual(await readDisabledPredefined(ctx), ["cnn"], "the file's disabled list holds the kept key, and the remove added none");
  });
});

describe("POST /config/channels/modify - a switch or an enable lets the channel use the service without ranking a source", () => {

  // The guide URLs a switch from the Hulu, Sling and YouTube TV lineups carries, and a user override's custom URL on the hulu.com domain at a path of its own.
  const HULU_GUIDE_URL = "https://www.hulu.com/live";
  const SLING_GUIDE_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";
  const YTTV_GUIDE_URL = "https://tv.youtube.com/live";
  const CUSTOM_URL = "https://www.hulu.com/watch/amc-thrillers";

  // The switch the Hulu lineup's submit sends for amcthrillers.
  const switchToHulu = { action: "switch", canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", name: "AMC Thrillers", serviceSlug: "hulu",
    url: HULU_GUIDE_URL };

  const switchToSling = { action: "switch", canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", name: "AMC Thrillers", serviceSlug: "sling",
    url: SLING_GUIDE_URL };

  /**
   * Posts one browse entry to the modify endpoint, asserts the request succeeds, and reads the response's message and the channels.json the endpoint's write
   * leaves on disk, whose channel records stand at the top level beside the source choices.
   * @param ctx - The integration context whose data directory holds channels.json.
   * @param entry - The browse entry, in the shape the modal's submit loop sends.
   * @returns The response's message and the persisted file.
   */
  async function postEntry(ctx: Parameters<typeof bootApp>[0], entry: Record<string, string>): Promise<{ file: PersistedFile; message: string }> {

    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: [entry] });

    assert.equal(status, 200, "the request should succeed");

    return { file: await readPersistedJson(ctx, "channels.json") as PersistedFile, message: String(body["message"]) };
  }

  /**
   * Overrides amcthrillers with a custom URL on hulu.com and asserts the user override group the write builds.
   * @param choice - The source choice to store for amcthrillers beside the override.
   */
  async function overrideOnHulu(choice: { first?: string[]; off?: string[] } = {}): Promise<void> {

    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: CUSTOM_URL };
      data.channelSources["amcthrillers"] = choice;
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");
  }

  test("a switch to a service the channel lacks writes that service's variant and names nothing first", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The catalog's amcthrillers offers its sling canonical and its yttv variant alone, so a switch from the Hulu lineup writes a hulu variant.
    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the catalog's amcthrillers group");

    const { file, message } = await postEntry(ctx, switchToHulu);

    assert.ok(message.includes("Added this service as a source for 1 channel."), "the response should report the one source: " + message);
    assert.equal(file["amcthrillers-hulu"]?.canonicalKey, "amcthrillers", "the new variant binds to its canonical");
    assert.equal(file["amcthrillers-hulu"].url, HULU_GUIDE_URL, "the new variant carries the switch's guide URL");
    assert.equal(file.channelSources?.["amcthrillers"], undefined, "the new variant is not ranked");
    assert.equal(getFirstSource("amcthrillers"), "amcthrillers", "the channel tunes what it tuned");
  });

  test("a switch adding a variant to a channel with an order of its own leaves the order as it stood", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { first: ["amcthrillers-yttv"] };
    });

    const { file } = await postEntry(ctx, switchToHulu);

    assert.equal(file["amcthrillers-hulu"]?.url, HULU_GUIDE_URL, "the new variant is written");
    assert.deepEqual(file.channelSources?.["amcthrillers"], { first: ["amcthrillers-yttv"] }, "the channel's own order gains nothing");
  });

  test("a switch to the service of a user override's original writes no copy, because the original answers for its service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await overrideOnHulu();

    const { file, message } = await postEntry(ctx, switchToSling);

    assert.equal(message, "No changes made.", "the original is already on");
    assert.equal("amcthrillers-sling" in file, false, "no copy of the original is written");
    assert.equal(file.channelSources?.["amcthrillers"], undefined, "nothing is named first");
    assert.equal(file["amcthrillers"]?.url, CUSTOM_URL, "the override keeps its custom URL");
  });

  test("a switch to a user override's own service keeps its custom URL and leaves the channel's order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    /* The override's yttv variant leads, so the Hulu lineup shows the channel as a switch. A hulu variant written for it would share the custom URL's domain, and the
     * normalizer would move the binding to that variant and strip the custom URL, so the switch writes no variant.
     */
    await overrideOnHulu({ first: ["amcthrillers-yttv"] });

    const { file, message } = await postEntry(ctx, switchToHulu);

    assert.equal(message, "No changes made.", "the override is already on");
    assert.equal(file["amcthrillers"]?.url, CUSTOM_URL, "the override keeps its custom URL");
    assert.equal("amcthrillers-hulu" in file, false, "no variant is written on the canonical's own service");
    assert.deepEqual(file.channelSources?.["amcthrillers"], { first: ["amcthrillers-yttv"] }, "the channel's own order stands");
  });

  test("a switch turns the original back on under its own key", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await overrideOnHulu({ off: [ "amcthrillers" + PREDEFINED_SUFFIX, "amcthrillers-yttv" ] });

    const { file } = await postEntry(ctx, switchToSling);

    assert.deepEqual(file.channelSources?.["amcthrillers"], { off: ["amcthrillers-yttv"] }, "only the entry on the service comes back on");
    assert.equal("amcthrillers-sling" in file, false, "no copy of the original is written");
  });

  test("a switch restores every entry the service holds and leaves another service's off", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc-custom"] = { canonicalKey: "abc", url: "https://www.hulu.com/watch/abc-custom" };
      data.channelSources["abc"] = { first: ["abc-yttv"], off: [ "abc-custom", "abc-directv", "abc-hulu" ] };
    });

    assert.deepEqual(getServiceGroup("abc")?.variants.filter((variant) => (variant.tag === "hulu")).map((variant) => variant.key), [ "abc-custom", "abc-hulu" ],
      "precondition: two entries stand on the hulu service");

    const switchAbc = { action: "switch", canonicalKey: "abc", channelSelector: "ABC", name: "ABC", serviceSlug: "hulu", url: HULU_GUIDE_URL };
    const { file, message } = await postEntry(ctx, switchAbc);

    assert.ok(message.includes("Added this service as a source for 1 channel."), "the response should report the one source: " + message);
    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-yttv"], off: ["abc-directv"] }, "both hulu entries come back on, and the rest of the choice stays");
    assert.equal(file["abc-custom"]?.url, "https://www.hulu.com/watch/abc-custom", "the user's own variant stands as it was");
    assert.equal("abc-hulu" in file, false, "no user entry is written for the catalog's variant");
  });

  test("a remove and then a switch of one service leaves the channel's choice as it stood", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    await postEntry(ctx, { action: "remove", canonicalKey: "abc", name: "ABC", serviceSlug: "hulu" });

    assert.notEqual(getFirstSource("abc"), "abc-hulu", "the named source is off, so it does not lead");

    const { file } = await postEntry(ctx, { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "hulu" });

    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-hulu"] }, "the name comes back with no empty list beside it");
    assert.equal(getFirstSource("abc"), "abc-hulu", "the named source leads again");
  });

  test("a remove and then a switch of a channel's only service leaves no choice", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await postEntry(ctx, { action: "remove", canonicalKey: "bloombergoriginals", name: "Bloomberg Originals", serviceSlug: "yttv" });

    const { file } = await postEntry(ctx, { action: "switch", canonicalKey: "bloombergoriginals", name: "Bloomberg Originals", serviceSlug: "yttv" });

    assert.equal(file.channelSources?.["bloombergoriginals"], undefined, "a choice holding nothing is no choice");
    assert.equal(isChannelAvailableByService("bloombergoriginals"), true, "the channel returns to the lineup");
  });

  test("an enable on a disabled channel's own service enables it and writes no variant", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await disablePredefinedChannels(["bloombergoriginals"]);

    assert.equal(getServiceTagForChannel("bloombergoriginals"), "yttv", "precondition: the canonical's own service is YouTube TV");

    const enable = { action: "enable", canonicalKey: "bloombergoriginals", channelSelector: "Bloomberg Originals", name: "Bloomberg Originals", serviceSlug: "yttv",
      url: YTTV_GUIDE_URL };
    const { file, message } = await postEntry(ctx, enable);

    assert.equal(message, "Enabled 1 channel." + RELOAD_HINT, "the response should report the one enable");
    assert.equal((await readDisabledPredefined(ctx)).includes("bloombergoriginals"), false, "the enable takes the channel off the disabled list");
    assert.equal("bloombergoriginals-yttv" in file, false, "no variant is written on the canonical's own service");
    assert.equal(file.channelSources?.["bloombergoriginals"], undefined, "nothing is named first");
  });

  test("a switch to the canonical's own service writes no choice and leaves a copy an earlier write stored", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // A copy of the canonical adds no entry to the group, so the switch from the Sling lineup finds the canonical and leaves the copy as it stands.
    await mutateChannels((data) => {

      data.channels["amcthrillers-sling"] = { canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", url: SLING_GUIDE_URL };
      data.channelSources["amcthrillers"] = { first: ["amcthrillers-yttv"] };
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the copy adds no entry to the group");

    const { file, message } = await postEntry(ctx, switchToSling);

    assert.equal(message, "No changes made.", "the canonical is already on");
    assert.deepEqual(file.channelSources?.["amcthrillers"], { first: ["amcthrillers-yttv"] }, "the channel's own order stands");
    assert.equal(file["amcthrillers-sling"]?.url, SLING_GUIDE_URL, "the copy stays stored");
  });

  test("a switch to a service whose variant the catalog holds writes no entry and names nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const switchToYttv = { action: "switch", canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", name: "AMC Thrillers", serviceSlug: "yttv",
      url: YTTV_GUIDE_URL };
    const { file, message } = await postEntry(ctx, switchToYttv);

    assert.equal(message, "No changes made.", "the catalog variant is already on");
    assert.equal(file.channelSources?.["amcthrillers"], undefined, "nothing is named first");
    assert.equal("amcthrillers-yttv" in file, false, "no user entry is written for a catalog variant");
  });

  test("a switch whose composed key already sits on another service writes nothing and counts nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // The user moved the catalog's yttv variant onto hulu.com, so the channel holds nothing on YouTube TV and the key a switch there composes is taken.
    await mutateChannels((data) => {

      data.channels["amcthrillers-yttv"] = { url: CUSTOM_URL };
    });

    assert.equal(getServiceTagForChannel("amcthrillers-yttv"), "hulu", "precondition: the variant reads another service");

    const { file, message } = await postEntry(ctx, { ...switchToHulu, serviceSlug: "yttv", url: YTTV_GUIDE_URL });

    assert.equal(message, "No changes made.", "the batch answers that nothing changed");
    assert.equal(file["amcthrillers-yttv"]?.url, CUSTOM_URL, "the variant keeps its URL");
  });

  test("a switch on a channel whose choice holds only another service's source off answers that nothing changed and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: ["abc-yttv"] };
    });

    const before = await readPersistedJson(ctx, "channels.json");
    const { file, message } = await postEntry(ctx, { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "hulu" });

    assert.equal(message, "No changes made.", "the channel's entry on the service is already on");
    assert.deepEqual(file, before, "the file stands as it was");
  });

  test("a batch counts the switch that turns a source on and not the one that changes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: ["abc-hulu"] };
    });

    const { body } = await postJson(await bootApp(ctx), "/config/channels/modify", { channels: [
      { action: "switch", canonicalKey: "amcthrillers", name: "AMC Thrillers", serviceSlug: "yttv" },
      { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "hulu" }
    ] });

    assert.ok(String(body["message"]).includes("Added this service as a source for 1 channel."), "only the switch that changed something counts: " +
      String(body["message"]));
    assert.ok(getEffectiveOrder("abc").includes("abc-hulu"), "and its source came back on");
  });

  test("a variant a check recreates comes back on and unranked, past names an import left in the file", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { first: [ "amcthrillers-hulu", "amcthrillers-yttv" ], off: ["amcthrillers-hulu"] };
    });

    const { file, message } = await postEntry(ctx, switchToHulu);

    assert.ok(message.includes("Added this service as a source for 1 channel."), "the response should report the one source: " + message);
    assert.equal(file["amcthrillers-hulu"]?.url, HULU_GUIDE_URL, "the variant is written");
    assert.deepEqual(file.channelSources?.["amcthrillers"], { first: ["amcthrillers-yttv"] }, "its names are gone and the rest of the order stands");
    assert.ok(getEffectiveOrder("amcthrillers").includes("amcthrillers-hulu"), "the variant is on");
  });

  test("a recreated variant's names leaving a choice empty take the choice with them", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { off: ["amcthrillers-hulu"] };
    });

    const { file } = await postEntry(ctx, switchToHulu);

    assert.equal(file.channelSources?.["amcthrillers"], undefined, "no empty choice stays");
  });

  test("a switch to a service whose guide shares a channel's domain under another service tag writes that service's variant", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    /* A user channel on www.youtube.com carries the "direct" tag, while the YouTube TV guide's URL shares its youtube.com domain under the "yttv" tag. The
     * services differ by tag, so a switch from the YouTube TV lineup writes the yttv variant, and the channel stays on what it tuned.
     */
    await mutateChannels((data) => {

      data.channels["examplelive"] = { name: "Example Live", url: "https://www.youtube.com/@example/live" };
    });

    assert.equal(getServiceTagForChannel("examplelive"), "direct", "precondition: the user channel's own tag");

    const switchExample = { action: "switch", canonicalKey: "examplelive", channelSelector: "Example Live", name: "Example Live", serviceSlug: "yttv",
      url: YTTV_GUIDE_URL };
    const { file, message } = await postEntry(ctx, switchExample);

    assert.ok(message.includes("Added this service as a source for 1 channel."), "the response should report the one source: " + message);
    assert.equal(file["examplelive-yttv"]?.url, YTTV_GUIDE_URL, "the yttv variant is written");
    assert.equal(file.channelSources?.["examplelive"], undefined, "nothing is named first");
  });
});

describe("POST /config/channels/modify - a batch on a service the list leaves out warns once", () => {

  const HULU_WARNING = { serviceLabel: "Hulu", serviceTag: "hulu" };
  const LIST = [ "direct", "sling" ];
  const HULU_GUIDE_URL = "https://www.hulu.com/live";

  /**
   * Posts a batch of Hulu entries under a list, set after the boot because a boot sets the running list from its configuration, and clears it at the end.
   * @param ctx - The integration context.
   * @param list - The service list.
   * @param entries - The batch, each entry naming a canonical key and an action.
   * @returns The answer's body.
   */
  async function postOnHulu(ctx: Parameters<typeof bootApp>[0], list: readonly string[], entries: readonly { action: string; canonicalKey: string }[]):
  Promise<Record<string, unknown>> {

    const app = await bootApp(ctx);

    setServiceOrder(list);

    try {

      const channels = entries.map(({ action, canonicalKey }) => ({ action, canonicalKey, channelSelector: canonicalKey, name: canonicalKey, serviceSlug: "hulu",
        url: HULU_GUIDE_URL }));
      const { body, status } = await postJson(app, "/config/channels/modify", { channels });

      assert.equal(status, 200);

      return body;
    } finally {

      setServiceOrder([]);
    }
  }

  test("a switch that changes nothing warns, because the channel still will not tune the service, and its answer says nothing changed", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.notEqual(findServiceEntry("abc", "hulu"), undefined, "precondition: abc holds an entry on the service");

    const body = await postOnHulu(ctx, LIST, [{ action: "switch", canonicalKey: "abc" }]);

    assert.equal(body["message"], "No changes made.");
    assert.deepEqual(body["serviceWarning"], HULU_WARNING);
  });

  test("a switch that turns a held source back on warns, reading the entry on the service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: ["abc-hulu"] };
    });

    const body = await postOnHulu(ctx, LIST, [{ action: "switch", canonicalKey: "abc" }]);

    assert.equal(body["message"], "Added this service as a source for 1 channel." + RELOAD_HINT);
    assert.deepEqual(body["serviceWarning"], HULU_WARNING);
  });

  test("a switch that creates the service's variant warns, and so does an enable", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(findServiceEntry("amcthrillers", "hulu"), undefined, "precondition: amcthrillers holds no entry on the service");

    assert.deepEqual((await postOnHulu(ctx, LIST, [{ action: "switch", canonicalKey: "amcthrillers" }]))["serviceWarning"], HULU_WARNING);
    assert.deepEqual((await postOnHulu(ctx, LIST, [{ action: "enable", canonicalKey: "abc" }]))["serviceWarning"], HULU_WARNING);
  });

  test("a batch of several entries answers one warning", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const body = await postOnHulu(ctx, LIST, [ { action: "switch", canonicalKey: "abc" }, { action: "switch", canonicalKey: "amcthrillers" },
      { action: "add", canonicalKey: "" } ]);

    assert.deepEqual(body["serviceWarning"], HULU_WARNING);
  });

  test("a batch that only turns the service off asks nothing of the list, and a service on the list warns none", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal((await postOnHulu(ctx, LIST, [{ action: "remove", canonicalKey: "abc" }]))["serviceWarning"], undefined);
    assert.equal((await postOnHulu(ctx, [ "direct", "hulu" ], [{ action: "switch", canonicalKey: "abc" }]))["serviceWarning"], undefined);
    assert.equal((await postOnHulu(ctx, [], [{ action: "switch", canonicalKey: "abc" }]))["serviceWarning"], undefined, "with no list, no service is off it");
  });
});
