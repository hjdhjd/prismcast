/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * variant-vs-canonical.test.ts: Integration coverage for the rules governing variant resolution. A predefined channel can have multiple service variants (e.g., abc
 * has abc-hulu, abc-yttv, etc.); the user selects which service to use by naming a source first, and the resolved channel layers identity from the canonical
 * with binding from the variant. Switching the active service must update the binding (url, channelSelector, channelSelection) without disturbing the
 * identity (name, channelNumber, stationId, tags, etc.).
 *
 * The unit tier covers the resolver functions in isolation; this suite verifies the full end-to-end flow: set selection -> resolve -> identity preserved,
 * binding updated.
 */

import { bootApp, createIntegrationContext, initializePersistence, pathInDataDir, readPersistedJson, writePersistedJson } from "../../helpers/integration.helpers.ts";
import { clearSourceOverrides, getAllChannels, hasChannelOverrides } from "../../../src/config/channels/userChannels.ts";
import { describe, test } from "node:test";
import { getChannelSources, getFirstSource, getServiceGroup, getServiceTagForChannel, mutateServiceOrder,
  setServiceOrder } from "../../../src/config/services/services.ts";
import { initializeUserChannels, mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import type { ChannelSourceChoice } from "../../../src/types/index.ts";
import { PREDEFINED_CHANNELS } from "../../../src/config/channels/catalog.ts";
import assert from "node:assert/strict";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { promoteSource } from "../../../src/config/channels/store/storedSources.ts";
import { stat } from "node:fs/promises";

describe("variant resolution guarantees", () => {

  test("setting a service selection switches the resolved binding without touching identity", async () => {

    /* Set up: abc canonical has predefined variants. Without a selection, abc resolves to the canonical. With abc-hulu named first, it should
     * resolve to the abc-hulu variant - same identity (name="ABC"), different binding (url points at hulu's player).
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Capture the canonical resolution for the identity baseline.
    const beforeMap = getAllChannels();
    const canonicalAbc = beforeMap["abc"];

    assert.ok(canonicalAbc, "abc canonical should exist");
    assert.equal(canonicalAbc.name, "ABC", "canonical name");

    // Switch to the hulu variant.
    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    const afterMap = getAllChannels();
    const resolved = afterMap["abc"];

    assert.ok(resolved, "abc still resolves after service selection");
    assert.equal(resolved.name, canonicalAbc.name, "identity (name) preserved across service switch");
    assert.notEqual(resolved.url, canonicalAbc.url, "binding (url) changed after service switch (now hulu's URL)");
    assert.match(resolved.url, /hulu/i, "the new url should reference hulu");
  });

  test("a user identity override on the canonical applies regardless of which variant is active", async () => {

    /* Identity-on-canonical means "applies to every service variant." The user sets channelNumber=7 on the canonical entry; switching the active service to
     * any variant must still report channelNumber=7 in the resolved view because identity inherits from canonical regardless of variant.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Set channelNumber=7 on the canonical entry.
    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    // Switch to a variant.
    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    const resolved = getAllChannels()["abc"];

    assert.ok(resolved, "abc resolves");
    assert.equal(resolved.channelNumber, 7, "user identity override on canonical applies through variant resolution");
  });

  test("naming the canonical first after a variant resolves the channel as the canonical again", async () => {

    /* Naming a source first moves it to the front of the channel's named sources, so the canonical leads the variant named before it and the channel resolves as the
     * canonical.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });
    await mutateChannels((data) => { promoteSource(data, "abc", "abc"); });

    const resolved = getAllChannels()["abc"];

    assert.ok(resolved, "abc still resolves");
    assert.doesNotMatch(resolved.url, /hulu/i, "the channel resolves as the canonical, with no variant binding active");
  });

  test("naming a source first takes it out of the channel's switched-off sources", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channelSources["abc"] = { off: [ "abc-hulu", "abc-yttv" ] };
    });

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-hulu"], off: ["abc-yttv"] }, "the source comes back on, and the other stays off");
    assert.equal(getFirstSource("abc"), "abc-hulu", "so the channel tunes the name its choice leads with");
  });
});

describe("default canonical resolution for multi-service predefined channels", () => {

  /* The canonical resolution rule documented in the "Canonical resolution rules" comment in src/config/channels/catalog.ts: if "site" exists in services, the canonical
   * always gets the site URL; otherwise, the alphabetically-first service key (computed via Object.keys().sort(), not source-order) becomes canonical.
   * Asserting this rule at the integration level means a future flattener change that breaks it fails this suite immediately rather than surfacing as a
   * user-visible misrouted canonical URL.
   *
   * Tests work against the public PREDEFINED_CHANNELS surface (the resolved output of flattenChannelDefinitions) - the flattener itself is not exported, but its
   * effective output is what every consumer sees. The chosen channels exercise: (a) site-presence wins; (b) alphabetical-first wins among many services with
   * different starting letters; (c) alphabetical-first wins between services that share starting letters and could be ordered either way - confirming the rule
   * is a sort, not a "first declared" / "first inserted" / "site-prefix-by-coincidence" alternative.
   */

  test("site URL wins canonical when present (abc has site + service variants)", async () => {

    /* abc declares { cox, directv, hulu, site, sling, spectrum, xfinity, yttv } - alphabetically, "cox" would win without the site rule. Asserting the canonical
     * URL is the site's value proves the "site beats alphabetical" branch, which is the highest-leverage rule because it's what makes network-owned URLs
     * (abc.com/watch-live, fox.com, etc.) outrank cable-provider URLs that would otherwise coincidentally sort first.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const abc = PREDEFINED_CHANNELS["abc"];

    assert.ok(abc, "abc canonical exists in the catalog");
    assert.equal(abc.url, "https://abc.com/watch-live", "abc canonical URL must be the site URL, not any cable-service URL");
  });

  test("alphabetically-first service wins canonical when no site exists (abcnews resolves to cox)", async () => {

    /* abcnews declares { cox, directv, hulu, sling, xfinity, yttv } and has no site. "cox" sorts first across multiple distinct starting letters - if the
     * resolver picked any other service (directv, hulu, etc.) the canonical URL would mismatch. The variants for the non-canonical services exist on the flat
     * map alongside the canonical; we sanity-check one to confirm the variant entries were emitted (and thus that the catalog's flattening path is exercising
     * the multi-service branch).
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const abcnews = PREDEFINED_CHANNELS["abcnews"];
    const abcnewsHulu = PREDEFINED_CHANNELS["abcnews-hulu"];

    assert.ok(abcnews, "abcnews canonical exists");
    assert.equal(abcnews.url, "https://watchtv.cox.com/listings", "abcnews canonical URL must be cox URL (cox sorts alphabetically first)");

    assert.ok(abcnewsHulu, "non-canonical hulu variant should exist as a separate flat entry");
    assert.equal(abcnewsHulu.canonicalKey, "abcnews", "variant entry must reference its canonical");
  });

  test("alphabetical-first principle holds for two-service channels (amcthrillers picks sling over yttv)", async () => {

    /* amcthrillers declares only { sling, yttv } - the smallest non-trivial multi-service shape. "sling" sorts before "yttv" alphabetically. If the resolver
     * were ever broken to use source-order or a different rule, this case would surface a different canonical URL. Asserting the two-service path explicitly
     * complements the multi-service abcnews case: a regression that breaks for cardinality > 2 but happens to work at exactly 2 (or vice versa) is caught by
     * having both shapes covered.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const amcThrillers = PREDEFINED_CHANNELS["amcthrillers"];
    const amcThrillersYttv = PREDEFINED_CHANNELS["amcthrillers-yttv"];

    assert.ok(amcThrillers, "amcthrillers canonical exists");
    assert.equal(amcThrillers.url, "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z",
      "amcthrillers canonical URL must be the sling URL (sling sorts alphabetically before yttv)");

    // The yttv variant must be emitted as a separate flat entry, never overwriting the canonical. A regression that picked yttv as canonical and emitted no
    // variants for the same service would surface here as a missing key.
    assert.ok(amcThrillersYttv, "amcthrillers-yttv variant must exist");
    assert.equal(amcThrillersYttv.canonicalKey, "amcthrillers");
    assert.equal(amcThrillersYttv.url, "https://tv.youtube.com/live", "the non-canonical yttv variant carries the yttv URL on the variant entry");
  });
});

describe("the overlap heal chooses the sibling on the override's own service", () => {

  // The URL an override of abc carries: on the domain of the catalog's abc-hulu, at a path of its own.
  const OVERLAP_URL = "https://www.hulu.com/watch/abc-mine";

  /**
   * Maps a user profile to a service of its own, which puts a binding carrying that profile on that service whatever domain its URL is on.
   */
  async function mapProfileToOwnService(): Promise<void> {

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "standard", service: "Mapped Service", serviceTag: "mappedservice" };
    });
  }

  /**
   * Finds a catalog channel holding no variants, and a URL of its own on its domain.
   * @returns The channel's key and the URL.
   */
  function findSingleServiceChannel(): { key: string; url: string } {

    const found = Object.entries(PREDEFINED_CHANNELS).find(([ candidate, channel ]) => (channel.canonicalKey === undefined) &&
      !Object.values(PREDEFINED_CHANNELS).some((other) => other.canonicalKey === candidate));

    assert.ok(found, "precondition: the catalog holds a single-service channel");

    return { key: found[0], url: new URL("/mine", found[1].url).href };
  }

  test("an override whose profile puts it on another service stays on the canonical, though its URL shares a sibling's domain", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    await mutateChannels((data) => {

      data.channels["abc"] = { profile: "standard", url: OVERLAP_URL };
    });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string; url?: string } | undefined>;

    assert.equal(persisted["abc"]?.url, OVERLAP_URL, "the override keeps its URL");
    assert.equal(persisted["abc"].profile, "standard", "the override keeps its profile");
    assert.equal("abc-hulu" in persisted, false, "no binding moves to the sibling on the domain");
    assert.equal(getChannelSources()["abc"], undefined, "nothing is named first");
    assert.equal(getServiceTagForChannel("abc"), "mappedservice", "the override reads its own service");
  });

  test("an override on its own service sharing a sibling's domain is a custom source, leading with the channel's original beside it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    await mutateChannels((data) => {

      data.channels["abc"] = { profile: "standard", url: OVERLAP_URL };
    });

    const entries = getServiceGroup("abc")?.variants ?? [];

    assert.deepEqual(entries[0], { custom: true, key: "abc", label: "Custom (hulu.com)", listTag: "mappedservice", tag: "mappedservice" }, "the override is custom");
    assert.equal(entries[1]?.key, "abc:predefined", "its original stands behind it");
    assert.equal(entries[1].custom, false, "and the original is no custom source");
    assert.equal(getFirstSource("abc"), "abc", "the custom source leads under a list not chosen");

    setServiceOrder([ "direct", "hulu", "mappedservice" ]);

    assert.equal(getFirstSource("abc"), "abc", "and leads a chosen list that ranks its service last");

    setServiceOrder([ "direct", "hulu" ]);

    assert.equal(getFirstSource("abc"), "abc:predefined", "a list leaving out its service tunes the original");

    setServiceOrder([]);
  });

  test("a single-service channel's override on its own service, on the channel's own domain, is a custom source beside its original", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    const { key, url } = findSingleServiceChannel();

    await mutateChannels((data) => {

      data.channels[key] = { profile: "standard", url };
    });

    assert.deepEqual(getServiceGroup(key)?.variants.map((entry) => ({ custom: entry.custom, key: entry.key })),
      [ { custom: true, key }, { custom: false, key: key + ":predefined" } ], "the override stands as a custom source, with its original beside it");
    assert.equal(getFirstSource(key), key, "the custom source leads");
  });

  test("an override carrying a profile no mapping names reads its domain's service, so it stays a property override", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { key, url } = findSingleServiceChannel();

    await mutateChannels((data) => {

      data.channels[key] = { profile: "standard", url };
    });

    assert.equal(getServiceGroup(key), undefined, "the channel keeps its one entry");
  });

  test("the same override with no profile moves to the sibling on its service, the rule the profile's override is excepted from", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: OVERLAP_URL };
    });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { url?: string } | undefined>;

    assert.equal(persisted["abc"], undefined, "no binding stays on the canonical");
    assert.equal(persisted["abc-hulu"]?.url, OVERLAP_URL, "the binding lands on the sibling");
    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-hulu"] }, "the sibling is named first");
  });

  test("a boot reading an override on another service writes nothing, because no heal is owed", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    const seeded = { abc: { profile: "standard", url: OVERLAP_URL }, schemaVersion: 6 };

    await writePersistedJson(ctx, "channels.json", seeded);

    // The store writes through a rename, so a write of identical bytes still moves the inode, which is what tells no write from a write that changed nothing.
    const { ino } = await stat(pathInDataDir(ctx, "channels.json"));

    await initializeUserChannels();

    assert.equal((await stat(pathInDataDir(ctx, "channels.json"))).ino, ino, "the boot wrote nothing");
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), seeded, "the file stands as it was seeded");
  });

  test("an edit submitting a profile on another service stays on the canonical, though its URL shares a sibling's domain", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    const { urlFor } = await bootApp(ctx);
    const response = await fetch(urlFor("/config/channels/abc"), {

      body: JSON.stringify({ name: "ABC", sources: [{ key: "abc", profile: "standard", url: OVERLAP_URL }] }),
      headers: { "content-type": "application/json" },
      method: "PUT"
    });

    assert.equal(response.status, 200, "the edit should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { profile?: string; url?: string } | undefined>;

    assert.equal(persisted["abc"]?.url, OVERLAP_URL, "the override keeps its URL");
    assert.equal(persisted["abc"].profile, "standard", "the override keeps its profile");
    assert.equal("abc-hulu" in persisted, false, "no binding moves to the sibling on the domain");
  });

  test("an override moves to the sibling reading its own service, past a sibling on the domain that reads another", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    // abc-hulu sorts first and shares the domain, and only abc-mine, a user's variant carrying the profile, reads the override's service.
    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", channelSelector: "Own Spelling", profile: "standard", url: "https://www.hulu.com/watch/abc-own" };
      data.channels["abc"] = { profile: "standard", url: OVERLAP_URL };
    });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { url?: string } | undefined>;

    assert.equal(persisted["abc"], undefined, "no binding stays on the canonical");
    assert.equal("abc-hulu" in persisted, false, "the sibling on another service takes nothing");
    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-mine"] }, "the sibling on the override's service is named first");
  });

  test("a sibling whose stored profile puts it on another service is no match for an override with no profile", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await mapProfileToOwnService();

    await mutateChannels((data) => {

      data.channels["abc-hulu"] = { profile: "standard" };
      data.channels["abc"] = { url: OVERLAP_URL };
    });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { url?: string } | undefined>;

    assert.equal(persisted["abc"]?.url, OVERLAP_URL, "the override keeps its URL");
    assert.equal(getChannelSources()["abc"], undefined, "nothing is named first");
  });
});

describe("naming a source first: persistence", () => {

  /* promoteSource goes through mutateChannels and writes to channels.json, naming the source ahead of whatever the channel named before. We assert the on-disk shape
   * directly via readPersistedJson.
   */

  test("setting a non-canonical variant persists the selection to channels.json", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    const persisted = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, ChannelSourceChoice> };

    assert.deepEqual(persisted.channelSources, { abc: { first: ["abc-hulu"] } }, "the named source persisted to disk");
  });

  test("naming the canonical moves it to the front, ahead of the source named before", async () => {

    /* A chosen list could rank a variant ahead of the canonical, so a user naming the canonical is an order of its own and the name is stored, unlike a channel with no
     * name, which follows the list as it moves.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    /* Confirm the prerequisite (entry on disk) before naming the canonical.
     */
    const before = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, ChannelSourceChoice> };

    assert.deepEqual(before.channelSources, { abc: { first: ["abc-hulu"] } });

    await mutateChannels((data) => { promoteSource(data, "abc", "abc"); });

    const after = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, ChannelSourceChoice> };

    assert.deepEqual(after.channelSources, { abc: { first: [ "abc", "abc-hulu" ] } }, "the canonical leads and the earlier name follows");
  });

  test("post-write cache hydration: getChannelSources reflects the persisted state immediately after the mutate", async () => {

    /* A write goes through mutateChannels, which re-hydrates the choices cache from the same normalized data it just wrote. This asserts
     * that after the write resolves, the in-memory getChannelSources() returns the just-written state, demonstrating the cache was hydrated as
     * part of the mutate.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    assert.deepEqual(getChannelSources(), { abc: { first: ["abc-hulu"] } }, "in-memory cache reflects the persisted write");
  });
});

describe("clearSourceOverrides and hasChannelOverrides", () => {

  /* A revert clears the catalog's half of a channel over the whole channel: the identity on its own entry and each catalog variant's stored binding, whichever source
   * leads. What the user added stands, a custom binding on the channel's own entry and a user-keyed variant, and it does not count as something to revert. The helper
   * answers the channel's own entry as it stood, which says what the playlist hint needs.
   */

  test("deletes the channel's entry and every catalog variant's, whichever source leads, and answers the channel's own entry", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    let returned: unknown;

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
      data.channels["abc-cox"] = { canonicalKey: "abc", channelSelector: "COX-CUSTOM" };
      data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "ABC-CUSTOM" };
      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    assert.equal(hasChannelOverrides("abc"), true);

    await mutateChannels((data) => {

      returned = clearSourceOverrides(data.channels, "abc");
    });

    assert.deepEqual(returned, { channelNumber: 7 });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("abc" in persisted, false, "the channel's entry is deleted");
    assert.equal("abc-hulu" in persisted, false, "the leading variant's entry is deleted");
    assert.equal("abc-cox" in persisted, false, "and so is a variant behind it");
    assert.equal(hasChannelOverrides("abc"), false, "nothing is left to revert");
  });

  test("a change on a variant alone counts, and the helper answers no entry of the channel's own", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    let returned: unknown = "unset";

    await mutateChannels((data) => {

      data.channels["abc-yttv"] = { canonicalKey: "abc", channelSelector: "ABC-VARIANT-ONLY" };
    });

    assert.equal(hasChannelOverrides("abc"), true, "a source behind the head still counts");

    await mutateChannels((data) => {

      returned = clearSourceOverrides(data.channels, "abc");
    });

    assert.equal(returned, undefined);
    assert.equal("abc-yttv" in (await readPersistedJson(ctx, "channels.json") as Record<string, unknown>), false);
  });

  test("a custom binding stands and alone does not count, and identity beside it counts and goes", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/mine" };
    });

    assert.equal(hasChannelOverrides("abc"), false, "a custom binding alone is nothing to revert");

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7, url: "https://example.test/mine" };
    });

    assert.equal(hasChannelOverrides("abc"), true, "identity beside it is");

    let returned: unknown;

    await mutateChannels((data) => {

      returned = clearSourceOverrides(data.channels, "abc");
    });

    assert.deepEqual(returned, { channelNumber: 7, url: "https://example.test/mine" }, "the answer is the entry as it stood");

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.deepEqual(persisted["abc"], { url: "https://example.test/mine" }, "the custom binding stands alone");
    assert.equal(hasChannelOverrides("abc"), false);
  });

  test("a binding on a service the channel reaches is the catalog's half, so it counts and goes", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://abc.com/another-page" };
    });

    assert.equal(hasChannelOverrides("abc"), true);

    await mutateChannels((data) => {

      clearSourceOverrides(data.channels, "abc");
    });

    assert.equal("abc" in (await readPersistedJson(ctx, "channels.json") as Record<string, unknown>), false);
  });

  test("a user-keyed variant stands and does not count, and a channel the user added or holding nothing counts as nothing to revert", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.equal(hasChannelOverrides("abc"), false, "a channel holding nothing");

    let returned: unknown = "unset";

    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://example.test/mine" };
      data.channels["my-custom"] = { name: "Custom", url: "https://example.test/custom" };
    });

    assert.equal(hasChannelOverrides("abc"), false, "the source the user added");
    assert.equal(hasChannelOverrides("my-custom"), false, "a channel the user added");

    await mutateChannels((data) => {

      returned = clearSourceOverrides(data.channels, "abc");
    });

    assert.equal(returned, undefined);
    assert.ok("abc-mine" in (await readPersistedJson(ctx, "channels.json") as Record<string, unknown>), "the source the user added stands");
  });
});

describe("mutateServiceOrder: post-write cache hydration", () => {

  /* After mutateServiceOrder writes config.json, the in-memory serviceOrder cache is hydrated from the just-persisted value.
   * This suite asserts that hydration via the service-order HTTP route plus a subsequent in-memory getServiceOrder() read.
   */

  test("after mutateServiceOrder via the service-order route, getServiceOrder reflects the new value", async () => {

    /* Mutate via the public route, then assert the in-memory cache reads back the new state. If mutateServiceOrder' post-write cache hydration regressed, the cache
     * would lag behind disk and this assertion would fail. The list is cleared at the end, since it outlives the context.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: [ "hulu", "yttv" ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    try {

      assert.equal(response.status, 200, "service-order update should succeed");

      /* In-memory cache: getServiceOrder imported from services.ts reads the same module-state cache that mutateServiceOrder hydrates.
       */
      const { getServiceOrder } = await import("../../../src/config/services/services.ts");

      assert.deepEqual(getServiceOrder(), [ "direct", "hulu", "yttv" ], "cache reflects the persisted state");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});
