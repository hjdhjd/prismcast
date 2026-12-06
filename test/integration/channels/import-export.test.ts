/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * import-export.test.ts: HTTP-level integration coverage for the channel import/export endpoints. Three operations: GET /config/channels/export returns the
 * resolved user channels as JSON; POST /config/channels/import replaces the user channels from a JSON payload; POST /config/channels/import-m3u parses an M3U
 * playlist and imports the channels (with conflict modes "skip" or "replace"). The unit tier covers the parser/validator; this suite exercises the full
 * round-trip plus persistence, the source choices and the user variants an export carries among it.
 */

import { bootApp, createIntegrationContext, initializePersistence, pathInDataDir, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { deleteUserProfile, hasProfilesParseError, initializeUserProfiles, mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { describe, test } from "node:test";
import { getChannelSources, getFirstSource, getResolvedChannel, getServiceGroup, getServiceTagForChannel } from "../../../src/config/services/services.ts";
import { getProfileForChannel, getProfileForUrl } from "../../../src/config/profiles/profiles.ts";
import { initializeUserChannels, mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import type { StoredChannelMap } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import { writeFile } from "node:fs/promises";

describe("GET /config/channels/export", () => {

  test("returns user channels as a JSON download", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Create a user channel first so the export has content.
    await fetch(urlFor("/config/channels"), {

      body: JSON.stringify({ channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "exported-channel", logoUrl: "",
        name: "Exported", profile: "", stationId: "", tags: "", url: "https://example.test/exported" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    const response = await fetch(urlFor("/config/channels/export"));

    assert.equal(response.status, 200);
    assert.match(response.headers.get("content-type") ?? "", /application\/json/);
    assert.match(response.headers.get("content-disposition") ?? "", /attachment/);

    const exported = await response.json() as Record<string, unknown>;

    assert.ok("exported-channel" in exported, "exported JSON should contain the user channel we created");
  });
});

describe("the import's answer", () => {

  test("it names the channels alone when the file holds no orders, and the channels and the orders when it does", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const channel = { name: "Mine", url: "https://example.test/mine" };
    const message = async (file: Record<string, unknown>): Promise<unknown> => (await postJson(app, "/config/channels/import", file)).body["message"];

    assert.equal(await message({ mine: channel }), "Imported 1 channel successfully.");
    assert.equal(await message({ another: channel, mine: channel }), "Imported 2 channels successfully.");
    assert.equal(await message({ channelSources: { abc: { off: ["abc-hulu"] } }, mine: channel }), "Imported 1 channel and the source orders of 1 channel.");
    assert.equal(await message({ another: channel, channelSources: { abc: { off: ["abc-hulu"] }, cnn: { off: ["cnn-hulu"] } }, mine: channel }),
      "Imported 2 channels and the source orders of 2 channels.");
  });
});

describe("the export's source choices and user variants", () => {

  // The URL the user channel's variant tunes.
  const VARIANT_URL = "https://www.hulu.com/watch/mine";

  /**
   * Seeds the store with a user channel beside a variant of its own, a user variant of a catalog channel, an override of a catalog variant, and a choice on each of two
   * channels.
   */
  async function seedVariantsAndChoices(): Promise<void> {

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: VARIANT_URL };
      data.channels["abc-own"] = { canonicalKey: "abc", channelSelector: "Own ABC", url: "https://www.hulu.com/watch/abc" };
      data.channels["abc-yttv"] = { channelSelector: "Own YouTube" };
      data.channelSources["abc"] = { first: [ "abc-yttv", "abc-own" ], off: ["abc-hulu"] };
      data.channelSources["mine"] = { off: ["mine"] };
    });
  }

  test("the export carries the choices beside the channels, each list in its own order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const { urlFor } = await bootApp(ctx);
    const exported = await (await fetch(urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    assert.deepEqual(exported["channelSources"], { abc: { first: [ "abc-yttv", "abc-own" ], off: ["abc-hulu"] }, mine: { off: ["mine"] } });
    assert.ok("mine-my" in exported, "the channels stand beside them");
  });

  test("an export with no choices carries no member for them", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
    });

    const { urlFor } = await bootApp(ctx);
    const exported = await (await fetch(urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    assert.equal("channelSources" in exported, false);
  });

  test("an export re-imports whole: its variants, its overrides and its choices all stand as they did", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const app = await bootApp(ctx);
    const before = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    // The store is emptied, so whatever the file holds afterward came through the import.
    await mutateChannels((data) => {

      data.channels = {};
      data.channelSources = {};
    });

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import succeeds: " + JSON.stringify(body));

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    for(const key of [ "mine", "mine-my", "abc-own", "abc-yttv", "channelSources" ]) {

      assert.deepEqual(after[key], before[key], key + " stands as it did");
    }

    assert.equal(getServiceGroup("mine-my")?.canonicalKey, "mine", "the variant is in its channel's group");
    assert.deepEqual(getChannelSources()["abc"], { first: [ "abc-yttv", "abc-own" ], off: ["abc-hulu"] }, "the running choices are the file's");
    assert.equal(getFirstSource("abc"), "abc-yttv", "the channel tunes what it named first");
  });

  test("a variant's profile crosses an export and an import, so the source stays on its service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "standard", service: "Mapped Service", serviceTag: "mappedservice" };
    });
    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", profile: "standard", url: VARIANT_URL };
    });

    const app = await bootApp(ctx);
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    await mutateChannels((data) => {

      data.channels = {};
    });

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import succeeds: " + JSON.stringify(body));

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string } | undefined>;

    assert.equal(after["mine-my"]?.profile, "standard", "the stored variant keeps its profile");
    assert.equal(getServiceTagForChannel("mine-my"), "mappedservice", "so it reads the service the profile puts it on");
  });

  test("an export holding only choices on catalog channels re-imports whole", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    const app = await bootApp(ctx);
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    assert.deepEqual(Object.keys(exported), ["channelSources"], "precondition: the file holds no channel");

    await mutateChannels((data) => {

      data.channelSources = {};
    });

    const { status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import succeeds");
    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-hulu"] }, "the choice stands as it did");
  });

  test("a file with no choices member keeps the choices the store holds, which drop with a channel the import removes", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const app = await bootApp(ctx);
    const { status } = await postJson(app, "/config/channels/import", { imported: { name: "Imported", url: "https://example.test/imported" } });

    assert.equal(status, 200, "the import succeeds");

    const after = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, unknown> };

    assert.ok(after.channelSources && ("abc" in after.channelSources), "a catalog channel's choice stands");
    assert.equal("mine" in after.channelSources, false, "the choice of a channel the import removed drops");
    assert.equal(getChannelSources()["mine"], undefined, "and the running choices agree");
  });

  test("a kept choice naming a variant the import removed drops the name in the file and the running choices, and the next boot keeps it so", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const { status } = await postJson(await bootApp(ctx), "/config/channels/import", { imported: { name: "Imported", url: "https://example.test/imported" } });

    assert.equal(status, 200, "the import succeeds");
    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-yttv"], off: ["abc-hulu"] }, "the running choice loses the name its group no longer holds");

    const held = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, unknown> };

    assert.deepEqual(held.channelSources?.["abc"], { first: ["abc-yttv"], off: ["abc-hulu"] }, "the import moved the channel, so its own write drops the name");

    await initializeUserChannels();

    const booted = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, unknown> };

    assert.deepEqual(booted.channelSources?.["abc"], { first: ["abc-yttv"], off: ["abc-hulu"] }, "the next boot writes what the cache holds");
  });

  test("a file carrying choices replaces the store's, an empty member clearing them", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const app = await bootApp(ctx);
    const channel = { name: "Imported", url: "https://example.test/imported" };

    await postJson(app, "/config/channels/import", { channelSources: { nbc: { first: ["nbc-hulu"] } }, imported: channel });

    assert.deepEqual(getChannelSources(), { nbc: { first: ["nbc-hulu"] } }, "the file's choices replace the store's");

    await postJson(app, "/config/channels/import", { channelSources: {}, imported: channel });

    assert.deepEqual(getChannelSources(), {}, "an empty member clears them");
  });

  test("a choices member that is not an object is refused and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const before = await readPersistedJson(ctx, "channels.json");
    const file = { channelSources: "none", imported: { name: "Imported", url: "https://example.test/imported" } };
    const { status } = await postJson(await bootApp(ctx), "/config/channels/import", file);

    assert.equal(status, 400);
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), before, "the store is untouched");
  });

  test("a file holding neither a channel nor a choice is refused and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedVariantsAndChoices();

    const before = await readPersistedJson(ctx, "channels.json");
    const { status } = await postJson(await bootApp(ctx), "/config/channels/import", { channelSources: {} });

    assert.equal(status, 400);
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), before, "the store is untouched");
  });

  test("a variant is stored as a variant, carrying its binding and none of the identity a resolved export holds beside it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { status } = await postJson(await bootApp(ctx), "/config/channels/import", {

      mine: { name: "Mine", url: "https://example.test/mine" },
      "mine-my": { canonicalKey: "mine", channelSelector: "Own Spelling", name: "Mine", stationId: "12345", url: VARIANT_URL }
    });

    assert.equal(status, 200, "the import succeeds");

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.deepEqual(after["mine-my"], { canonicalKey: "mine", channelSelector: "Own Spelling", url: VARIANT_URL });
  });

  for(const [ description, canonicalKey ] of [

    [ "a channel neither the file nor the catalog holds", "no-such-channel" ],
    [ "another variant", "abc-hulu" ],
    [ "itself", "mine-my" ]
  ] as const) {

    test("a variant naming " + description + " is refused and writes nothing", async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const { body, status } = await postJson(await bootApp(ctx), "/config/channels/import", {

        mine: { name: "Mine", url: "https://example.test/mine" },
        "mine-my": { canonicalKey, url: VARIANT_URL }
      });

      assert.equal(status, 400);
      assert.match(String(body["error"]), /A variant must name a channel this file or the catalog holds\./);

      const after = await readPersistedJson(ctx, "channels.json").catch(() => ({})) as Record<string, unknown>;

      assert.equal("mine" in after, false, "no channel of the file lands");
    });
  }
});

describe("an export of a store holding a variant its import would refuse", () => {

  test("leaves that variant out, so the file imports, and a variant the import takes stands in it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/mine" };
      data.channels["gone-my"] = { canonicalKey: "gone", url: "https://www.hulu.com/watch/gone" };
      data.channels["cnn"] = { canonicalKey: "abc", url: "https://www.hulu.com/watch/cnn" };
    });

    const app = await bootApp(ctx);
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, unknown>;

    assert.equal("gone-my" in exported, false, "a variant naming a channel gone stays out");
    assert.equal("cnn" in exported, false, "a variant holding a catalog key stays out");
    assert.ok("mine-my" in exported, "a variant the import takes stands");

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import takes its own export: " + JSON.stringify(body));
  });

  test("a variant on a catalog key whose own canonical is not the one named is refused and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/import", {

      cnn: { canonicalKey: "abc", url: "https://www.hulu.com/watch/cnn" },
      mine: { name: "Mine", url: "https://example.test/mine" }
    });

    assert.equal(status, 400);
    assert.match(String(body["error"]), /Channel 'cnn': A catalog key can only hold that channel's own entry\./);

    const after = await readPersistedJson(ctx, "channels.json").catch(() => ({})) as Record<string, unknown>;

    assert.equal("mine" in after, false, "no channel of the file lands");
  });
});

describe("an export of a store naming a profile", () => {

  // The custom profile a row's channel names, the URL a row's service binding tunes, and the user channel a variant of one names.
  const CUSTOM_PROFILE = "myprofile";
  const HULU_URL = "https://www.hulu.com/watch/mine";
  const USER_CHANNEL = { name: "Mine", url: "https://example.test/mine" };

  /**
   * Stores a custom profile, then the given channels.
   * @param channels - The stored channels to write.
   */
  async function seedProfileAndChannels(channels: StoredChannelMap): Promise<void> {

    await mutateProfiles((data) => {

      data.profiles[CUSTOM_PROFILE] = { description: "A profile a channel names." };
    });
    await mutateChannels((data) => {

      Object.assign(data.channels, channels);
    });
  }

  // Each shape a channel can name a profile in. The entry is what the row expects to stand once the name is gone, and a catalog override reads as its delta.
  for(const [ description, key, entry, siblings ] of [

    [ "a user's channel", "mine", { channelNumber: 501, name: "Mine", stationId: "12345", url: HULU_URL }, {} ],
    [ "a variant of a user channel", "mine-my", { canonicalKey: "mine", channelSelector: "Own Spelling", url: HULU_URL }, { mine: USER_CHANNEL } ],
    [ "a user variant of a catalog channel", "abc-own", { canonicalKey: "abc", channelSelector: "Own ABC", url: HULU_URL }, {} ],
    [ "a catalog override", "abc", { channelSelector: "Own ABC", url: "https://abc.com/own" }, {} ]
  ] as const) {

    test(description + " naming a deleted profile leaves the name out and keeps the rest, the file imports, and the channel reads its URL's profile", async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);
      await seedProfileAndChannels({ ...siblings, [key]: { ...entry, profile: CUSTOM_PROFILE } });
      await deleteUserProfile(CUSTOM_PROFILE);

      const app = await bootApp(ctx);
      const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, Record<string, unknown> | undefined>;

      assert.equal("profile" in (exported[key] ?? {}), false, "the file leaves the name out");

      for(const [ field, value ] of Object.entries(entry)) {

        assert.equal(exported[key]?.[field], value, "the file keeps " + field);
      }

      // The export reads a copy, so the install's channel still names the profile and resolves as it did.
      const held = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string } | undefined>;

      assert.equal(held[key]?.profile, CUSTOM_PROFILE, "the store keeps the name");
      assert.equal(getProfileForChannel(getResolvedChannel(key)).profileName, CUSTOM_PROFILE, "and the running channel reads it");

      const { body, status } = await postJson(app, "/config/channels/import", exported);

      assert.equal(status, 200, "the import takes the file: " + JSON.stringify(body));

      const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

      assert.deepEqual(after[key], entry, "the channel lands with everything but the name");
      assert.equal(getProfileForChannel(getResolvedChannel(key)).profileName, getProfileForUrl(entry.url).profileName, "and resolves by its URL");
    });
  }

  test("a profile that exists crosses unchanged on every shape, a custom one and a builtin one alike", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const channels = {

      abc: { channelSelector: "Own ABC", profile: CUSTOM_PROFILE, url: "https://abc.com/own" },
      "abc-own": { canonicalKey: "abc", channelSelector: "Own ABC", profile: "standard", url: HULU_URL },
      mine: { ...USER_CHANNEL, profile: CUSTOM_PROFILE },
      "mine-my": { canonicalKey: "mine", channelSelector: "Own Spelling", profile: CUSTOM_PROFILE, url: HULU_URL }
    };

    await seedProfileAndChannels(channels);

    const app = await bootApp(ctx);
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, { profile?: string } | undefined>;

    for(const [ key, { profile } ] of Object.entries(channels)) {

      assert.equal(exported[key]?.profile, profile, key + " carries its profile");
    }

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import takes the file: " + JSON.stringify(body));

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    for(const [ key, channel ] of Object.entries(channels)) {

      assert.deepEqual(after[key], channel, key + " lands as it stood");
      assert.equal(getProfileForChannel(getResolvedChannel(key)).profileName, channel.profile, key + " resolves by its own profile");
    }
  });

  test("a stored value the import cleans or passes over crosses as it stands, a padded name and a value that is no string alike", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // A hand edit can leave such a value in the file, and the channels parser keeps an entry's fields as they arrive.
    await seedProfileAndChannels({

      numbered: { ...USER_CHANNEL, profile: 7 as unknown as string },
      padded: { ...USER_CHANNEL, profile: " " + CUSTOM_PROFILE + " " }
    });

    const app = await bootApp(ctx);
    const response = await fetch(app.urlFor("/config/channels/export"));

    assert.equal(response.status, 200, "the export answers");

    const exported = await response.json() as Record<string, { profile?: unknown } | undefined>;

    assert.equal(exported["numbered"]?.profile, 7, "the value that is no string stands in the file");
    assert.equal(exported["padded"]?.profile, " " + CUSTOM_PROFILE + " ", "the padded name stands in the file");

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import takes the file: " + JSON.stringify(body));

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.deepEqual(after["numbered"], USER_CHANNEL, "the import passes the value over");
    assert.deepEqual(after["padded"], { ...USER_CHANNEL, profile: CUSTOM_PROFILE }, "the import cleans the name");
  });

  test("a profiles file holding invalid JSON leaves a custom profile name in the file, and the file imports once the profiles file is repaired", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { ...USER_CHANNEL, profile: CUSTOM_PROFILE };
    });

    // The profiles file holds invalid JSON at boot with no backup beside it, so the install loads no custom profile.
    await writeFile(pathInDataDir(ctx, "profiles.json"), "this-is-not-valid-json", "utf-8");
    await initializeUserProfiles();

    assert.equal(hasProfilesParseError(), true, "precondition: the profiles file did not parse");

    const app = await bootApp(ctx);
    const exported = await (await fetch(app.urlFor("/config/channels/export"))).json() as Record<string, { profile?: string } | undefined>;

    assert.equal(exported["mine"]?.profile, CUSTOM_PROFILE, "the file keeps the name");
    assert.equal((await postJson(app, "/config/channels/import", exported)).status, 400, "the import stays refused while the profile reads as unknown");

    await writeFile(pathInDataDir(ctx, "profiles.json"), JSON.stringify({ profiles: { [CUSTOM_PROFILE]: { description: "A profile a channel names." } } }), "utf-8");
    await initializeUserProfiles();

    const { body, status } = await postJson(app, "/config/channels/import", exported);

    assert.equal(status, 200, "the import takes the file after the repair: " + JSON.stringify(body));

    const after = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.deepEqual(after["mine"], { ...USER_CHANNEL, profile: CUSTOM_PROFILE }, "the channel lands with the name it kept");
  });
});

describe("POST /config/channels/import", () => {

  test("imports a JSON payload, replacing existing user channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* The import endpoint accepts a Record<string, Channel>. Each channel needs at minimum name and url. We import two channels and verify both land on disk.
     */
    const response = await fetch(urlFor("/config/channels/import"), {

      body: JSON.stringify({

        "imported-a": { name: "A", url: "https://example.test/a" },
        "imported-b": { name: "B", url: "https://example.test/b" }
      }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "import should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.ok("imported-a" in persisted, "imported-a should be on disk");
    assert.ok("imported-b" in persisted, "imported-b should be on disk");
  });

  test("imports a file naming a former builtin profile name, storing the builtin's current name", async () => {

    // A channels export taken before the builtin profiles took their current names carries the former names, which the validator would refuse the whole file over.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { body, status } = await postJson(await bootApp(ctx), "/config/channels/import", {

      "imported-a": { name: "A", profile: "keyboardIframe", url: "https://example.test/a" },
      "imported-b": { name: "B", profile: "dynamic", url: "https://example.test/b" }
    });

    assert.equal(status, 200, "the import succeeds: " + JSON.stringify(body));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string } | undefined>;

    assert.equal(persisted["imported-a"]?.profile, "embeddedPlayer", "the former name is stored as the current one");
    assert.equal(persisted["imported-b"]?.profile, "dynamic", "and a current name as it stands");
  });

  test("rejects an invalid payload (missing required fields) with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/import"), {

      body: JSON.stringify({

        "broken": {}
      }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "invalid import should reject");
  });
});

describe("POST /config/channels/import-m3u", () => {

  test("imports channels from an M3U playlist (skip conflict mode)", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const m3u = "#EXTM3U\n" +
      "#EXTINF:-1 tvg-id=\"custom-import\" tvg-name=\"Custom Import\",Custom Import\n" +
      "https://example.test/custom-import\n";

    const response = await fetch(urlFor("/config/channels/import-m3u"), {

      body: JSON.stringify({ conflictMode: "skip", content: m3u }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "M3U import should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    /* The M3U importer derives a key from the channel name. We accept any key that resolves to an entry whose name matches our import.
     */
    const importedKeys = Object.keys(persisted).filter((k) => {

      const value = persisted[k];

      if((typeof value !== "object") || (value === null)) {

        return false;
      }

      return (value as { name?: string }).name === "Custom Import";
    });

    assert.ok(importedKeys.length > 0, "the imported channel should be on disk");
  });

  test("rejects empty M3U content with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/import-m3u"), {

      body: JSON.stringify({ content: "" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "empty M3U should reject");
  });

  test("rejects an invalid conflictMode with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/import-m3u"), {

      body: JSON.stringify({ conflictMode: "merge-or-something", content: "#EXTM3U\n" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "invalid conflict mode should reject");
  });

  test("the import's Undo takes away each channel it added and puts back each channel it wrote over as it stood", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
    });

    const seeded = await readPersistedJson(ctx, "channels.json");
    const m3u = "#EXTM3U\n#EXTINF:-1,Mine\nhttps://example.test/mine-imported\n#EXTINF:-1,Added\nhttps://example.test/added\n";
    const imported = await postJson(app, "/config/channels/import-m3u", { conflictMode: "replace", content: m3u });

    assert.deepEqual({ imported: imported.body["imported"], record: typeof imported.body["previous"], replaced: imported.body["replaced"] },
      { imported: 1, record: "string", replaced: 1 }, "precondition: the import added one channel, wrote over one and answered its record");

    const { body } = await postJson(app, "/config/channels/restore", { previous: imported.body["previous"] });

    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), seeded, "the file holds what it held before the import");
    assert.deepEqual({ passedOver: body["passedOver"], playlistHint: body["playlistHint"] }, { passedOver: 0, playlistHint: true },
      "every entry went back, and the playlist hint applies, since a channel left the playlist");
  });
});
