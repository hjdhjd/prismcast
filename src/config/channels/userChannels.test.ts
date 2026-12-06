/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.test.ts: Direct unit tests for the read-accessor cluster - small predicates and pure value lookups whose contracts are stable enough to be locked in at
 * the unit level - and for applyChannelDelta (the merge primitive used by bulk operations). The accessors split into two coverage tiers:
 *
 *   1. Pure-relative-to-compile-time-data: getEffectiveHdhrEnabled, isVisibleChannel. These read only static module imports (PREDEFINED_CHANNELS) or their argument, so
 *      they are safe to unit-test directly without any module initialization.
 *
 *   2. Runtime-state-dependent: isUserChannel (loadedUserChannels), isPredefinedChannelDisabled (CONFIG.channels.disabledPredefined), isInVocabulary and
 *      getChannelEffectiveTags (loadedTagRegistry via getActiveTagVocabulary), isChannelAvailable (getAllChannels merge result). These depend on state populated
 *      by initializeUserChannels and the broader CONFIG bootstrap. Bringing that up cleanly in a unit test would re-implement the bootstrap; the existing pattern
 *      in this directory keeps unit tests on pure helpers and routes integration coverage through HTTP-endpoint tests where the full system is already wired
 *      up. The tier-2 accessors are exercised there transitively.
 *
 * The tests below cover tier 1 exhaustively. getDefinedChannelKeys and getDefinedSourceKeys are tested directly on their predefined half, which getChannelListing()
 * enumerates from the catalog without bring-up; the source set's user-channel half reaches the integration tier through the harness boot that hands it to the health
 * load. readListedSubjectChannels is tested the same way, over the service groups each of its rows builds. The remaining tier-2 accessors are documented at each
 * function's describe block as a deliberate transitive-coverage decision.
 */

import type { ChannelDelta, ChannelListingEntry, ResolvedChannel, StoredChannel } from "../../types/index.ts";
import { applyChannelDelta, getChannelListing, getDefinedChannelKeys, getDefinedSourceKeys, getEffectiveHdhrEnabled, isDefinedSource, isVisibleChannel,
  readListedSubjectChannels } from "./userChannels.ts";
import { buildServiceGroups, getResolvedChannel, getServiceOrder, getSourceDomain, listChannelSources, setServiceOrder } from "../services/services.ts";
import { describe, test } from "node:test";
import { CONFIG } from "../settings/configuration.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import assert from "node:assert/strict";
import { makeChannel } from "./userChannels.helpers.ts";

// A plain YouTube page, on the site youtube.com rather than on YouTube TV's record.
const YOUTUBE_URL = "https://www.youtube.com/@CNN/live";

describe("getEffectiveHdhrEnabled", () => {

  /* Sparse-storage convention: absent or true => included in the HDHR lineup; only an explicit false excludes. The function is the single source of truth for
   * that convention. Tests assert the boundary between "false" (the only excluding value) and every other valid value or shape.
   */

  test("returns true when hdhrEnabled is absent (the typical predefined-channel shape)", () => {

    const channel = { name: "ABC", url: "https://abc.com" } as ResolvedChannel;

    assert.equal(getEffectiveHdhrEnabled(channel), true);
  });

  test("returns true when hdhrEnabled is explicitly true", () => {

    const channel = { hdhrEnabled: true, name: "ABC", url: "https://abc.com" } as ResolvedChannel;

    assert.equal(getEffectiveHdhrEnabled(channel), true);
  });

  test("returns false ONLY when hdhrEnabled is explicitly false", () => {

    const channel = { hdhrEnabled: false, name: "ABC", url: "https://abc.com" } as ResolvedChannel;

    assert.equal(getEffectiveHdhrEnabled(channel), false);
  });

  test("returns true when hdhrEnabled is undefined (sparse-storage equivalence with absent)", () => {

    // undefined and absent are equivalent under the sparse-storage convention; both flow through the !== false comparison the same way.
    const channel = { hdhrEnabled: undefined, name: "ABC", url: "https://abc.com" } as ResolvedChannel;

    assert.equal(getEffectiveHdhrEnabled(channel), true);
  });
});

describe("isVisibleChannel", () => {

  /* Pure predicate over a ChannelListingEntry: visible iff enabled AND availableByService. Single source of truth for what "visible" means across bulk
   * operations, the playlist, and the merged channel map.
   */

  function makeEntry(overrides: Partial<ChannelListingEntry> = {}): ChannelListingEntry {

    return { availableByService: true, channel: makeChannel(), enabled: true, key: "test", source: "user", ...overrides };
  }

  test("returns true when both enabled and availableByService are true", () => {

    assert.equal(isVisibleChannel(makeEntry()), true);
  });

  test("returns false when enabled is false (operator-disabled predefined)", () => {

    assert.equal(isVisibleChannel(makeEntry({ enabled: false })), false);
  });

  test("returns false when availableByService is false (left out by the service list)", () => {

    assert.equal(isVisibleChannel(makeEntry({ availableByService: false })), false);
  });

  test("returns false when both are false", () => {

    assert.equal(isVisibleChannel(makeEntry({ availableByService: false, enabled: false })), false);
  });
});

describe("getDefinedChannelKeys", () => {

  /* The set an import's key diff reads: the canonical key of every channel the listing holds. A disabled channel is still defined, so it stays in the
   * set. Which keys the listing holds is getChannelListing()'s own contract - it leaves service variants out once bring-up has built the service groups, which
   * this suite does not - so the row holds the set to the listing rather than to the catalog.
   */

  test("names every listed channel's key, a disabled predefined channel included", () => {

    const savedDisabled = [...CONFIG.channels.disabledPredefined];

    try {

      CONFIG.channels.disabledPredefined = ["abc"];

      const keys = getDefinedChannelKeys();
      const listing = getChannelListing();

      assert.equal(listing.find((entry) => entry.key === "abc")?.enabled, false, "precondition: the listing holds abc as a disabled channel");
      assert.ok(keys.has("abc"), "the disabled predefined channel is defined");
      assert.equal(keys.has("nonexistent-channel-key"), false, "a key no channel holds is not");
      assert.deepEqual(Array.from(keys), listing.map((entry) => entry.key), "the set holds exactly the listing's keys, in the listing's order");
    } finally {

      CONFIG.channels.disabledPredefined = savedDisabled;
    }
  });
});

describe("getDefinedSourceKeys", () => {

  /* The set the boot's health sweep keeps, because sizes are learned and results recorded per source: every source each listed channel lists. The service groups
   * are built for the row, so a channel's variants are sources its list names while the listing itself leaves them out.
   */

  test("names every source the listed channels list, a disabled channel's and a service variant included", () => {

    const savedDisabled = [...CONFIG.channels.disabledPredefined];

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      CONFIG.channels.disabledPredefined = ["abc"];

      const keys = getDefinedSourceKeys();
      const listing = getChannelListing();

      assert.equal(listing.some((entry) => entry.key === "abc-hulu"), false, "precondition: the listing leaves the service variant out");
      assert.ok(keys.has("abc"), "the disabled channel's own entry is a defined source");
      assert.ok(keys.has("abc-hulu"), "and so is its service variant");
      assert.equal(keys.has("nonexistent-channel-key"), false, "a key no channel lists is not");
      assert.deepEqual(keys, new Set(listing.flatMap((entry) => listChannelSources(entry.key).map(({ key }) => key))),
        "the set holds exactly the sources the listed channels list");
    } finally {

      CONFIG.channels.disabledPredefined = savedDisabled;
      buildServiceGroups({});
    }
  });

  test("isDefinedSource reads the set's rule for one key, true for every key the set holds and false for a key no channel lists", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      const keys = getDefinedSourceKeys();

      assert.deepEqual(listChannelSources("unlisted-channel").map(({ key }) => key), ["unlisted-channel"],
        "precondition: a key no channel lists reads as a one-entry list of itself");
      assert.deepEqual(Array.from(keys).filter((key) => !isDefinedSource(key)), [], "every key the set holds reads defined");
      assert.equal(isDefinedSource("unlisted-channel"), false, "and a key no channel lists does not, the listing read before its sources");
      assert.equal(isDefinedSource("unlisted-channel-hulu"), false, "nor a variant-shaped key of no channel");
    } finally {

      buildServiceGroups({});
    }
  });
});

describe("readListedSubjectChannels", () => {

  /* The listing a site's login check, a row's login check and the login alert read: each sign-in subject a channel lists a source of under an enabled tag, a
   * sign-in record by its id and a site by its domain, with the channel a page of that subject is read as. Each row builds the service groups over a catalog it
   * states, as getDefinedSourceKeys's rows do, and gives the empty build and the running service list back when it ends.
   */

  test("maps a site to its first source that resolves to a channel, passing over a source the resolved channels lack", () => {

    // The catalog less abc's own entry: the walk still lists abc on its site, through the catalog's fallback, ahead of the channels on that site that follow it.
    const resolved: Record<string, ResolvedChannel> = { ...PREDEFINED_CHANNELS };

    Reflect.deleteProperty(resolved, "abc");
    buildServiceGroups(resolved);

    try {

      assert.equal(getResolvedChannel("abc"), undefined, "precondition: abc lists a source the resolved channels lack");
      assert.equal(getSourceDomain("fx"), getSourceDomain("abc"), "precondition: fx lists a source on the same site, after abc in the listing");
      assert.equal(readListedSubjectChannels().sites.get("abc.com"), resolved["fx"], "the site reads as the first of its sources that resolves");
    } finally {

      buildServiceGroups({});
    }
  });

  test("keeps a listed subject whose sources resolve to no channel, with null", () => {

    // With no resolved channels at all, every source the listing walks resolves to none, while its subject is still read through the catalog.
    buildServiceGroups({});

    const listing = readListedSubjectChannels();

    assert.ok(listing.sites.has("abc.com"), "the site stays listed");
    assert.equal(listing.sites.get("abc.com"), null, "with no channel to read it as");
    assert.ok(listing.signIns.has("hulu"), "and so does a sign-in record");
    assert.deepEqual([ ...listing.signIns.values(), ...listing.sites.values() ].filter((channel) => channel !== null), [], "with every other subject read as none");
  });

  test("leaves out a sign-in whose sources are listed only under a tag the running list turns off", () => {

    const savedOrder = getServiceOrder();

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      assert.ok(readListedSubjectChannels().signIns.has("directv"), "precondition: with no list, every listed sign-in reads");

      setServiceOrder(["cox"]);

      const listing = readListedSubjectChannels();

      assert.equal(listing.signIns.has("directv"), false, "a sign-in listed only under a turned-off tag is left out");
      assert.ok(listing.signIns.get("cox"), "while a sign-in under an enabled tag reads with its channel");
      assert.ok(listing.sites.get("abc.com"), "and so does a channel's own site, listed under Channel Website");
    } finally {

      setServiceOrder(savedOrder);
      buildServiceGroups({});
    }
  });

  test("lists a YouTube TV source under YouTube TV's record and a plain YouTube source under the site youtube.com, apart", () => {

    // CNN's own entry moves to a plain YouTube page, which no sign-in record holds, while CNN's YouTube TV source stays on YouTube TV's record, though both
    // pages sit on one registrable domain. The listing reads the real resolver over the real service groups.
    const cnn = PREDEFINED_CHANNELS["cnn"];

    assert.ok(cnn, "precondition: the catalog holds cnn");
    buildServiceGroups({ ...PREDEFINED_CHANNELS, cnn: { ...cnn, url: YOUTUBE_URL } });

    try {

      const listing = readListedSubjectChannels();

      assert.equal(listing.sites.get("youtube.com")?.url, YOUTUBE_URL, "the plain YouTube source lists under the site");
      assert.equal(listing.signIns.get("yttv")?.url, "https://tv.youtube.com/live", "and a YouTube TV source under YouTube TV's record");
    } finally {

      buildServiceGroups({});
    }
  });
});

describe("applyChannelDelta", () => {

  test("returns a fresh object with stored fields preserved and delta fields layered on top", () => {

    const stored = { name: "Old Name", url: "https://old.example.com" } as StoredChannel;
    const delta: ChannelDelta = { name: "New Name" };
    const result = applyChannelDelta(stored, delta);

    assert.equal((result as Record<string, unknown>)["name"], "New Name", "delta wins");
    assert.equal((result as Record<string, unknown>)["url"], "https://old.example.com", "stored field that delta did not touch survives");
    assert.notEqual(result, stored, "fresh reference");
  });

  test("uses an empty stored entry when undefined is passed (no-prior-overrides case)", () => {

    /* The "no entry exists yet" branch: callers like the auto-number and hdhr-bulk handlers pass undefined when the channel has no prior stored override (e.g.,
     * a channelNumber or hdhrEnabled delta on a channel that has never been customized). The function returns just the delta verbatim.
     */
    const result = applyChannelDelta(undefined, { tags: ["Sports"] });

    assert.deepEqual(result, { tags: ["Sports"] });
  });

  test("preserves null delta fields (null-as-clear semantic flows through unchanged)", () => {

    /* Null is the "clear this field" signal; the merge function does not interpret it - it just copies the null forward so the storage normalizer can decide
     * whether to keep or strip it.
     */
    const stored = { name: "ABC", stationId: "12345" } as StoredChannel;
    const result = applyChannelDelta(stored, { stationId: null });

    assert.equal((result as Record<string, unknown>)["stationId"], null);
  });

  test("returns an empty object when both stored is undefined and delta is empty", () => {

    /* Edge case: no prior data and no changes. The function still produces a fresh object so callers can safely assign it to data.channels[key] without worrying
     * about shared references.
     */
    const result = applyChannelDelta(undefined, {});

    assert.deepEqual(result, {});
  });
});

/* Runtime-state-dependent accessors deliberately not unit-tested here. Coverage for these flows comes from HTTP-endpoint integration tests (channels CRUD,
 * tag management, playlist generation) and from unit suites that call the accessor directly once module state is already populated by the boot sequence:
 *
 *   - isUserChannel: exercised by test/integration/channels/crud.test.ts through the sibling-variant match branch (editing a canonical override so it matches a
 *     sibling predefined variant), and through the duplicate-key-on-create branch inside validateChannelKey by routes/config/channels/endpoints/crud.test.ts's
 *     row "rejects a new channel whose key a channel the user added already holds, stating the key rule".
 *   - isPredefinedChannelDisabled: covered by routes/config/channels/endpoints/predefined.test.ts via toggle/bulk-toggle endpoints.
 *   - isInVocabulary, getActiveTagVocabulary: covered by routes/config/channels/endpoints/tags.test.ts via tag-vocabulary endpoints. getChannelEffectiveTags
 *     is covered separately by config/channels/channelForm.test.ts (through channelMatches) and routes/config/channels/table.test.ts (direct calls).
 *   - isChannelAvailable: covered directly by test/integration/channels/userchannels-public-api.test.ts (presence and absence in the merged channel map, including
 *     after disabling a predefined channel).
 *
 * Adding a unit-level state-bring-up here would re-implement the boot pipeline (CONFIG load, persistence framework, service-group construction). The cost
 * exceeds the benefit since each function is a one-or-two-line predicate whose contract is enforced by the integration tests. If a tier-2 accessor grows in
 * complexity (more branches, derived state, multi-step logic), revisit this decision and extract a pure variant that can be tested in isolation.
 */
