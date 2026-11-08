/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.test.ts: Unit tests for the predicates, lookups, and label dispatchers in services.ts - PREDEFINED_SUFFIX, hasPredefinedSuffix, getServiceDisplayName,
 * getCanonicalKey, isServiceTagEnabled, isChannelAvailableByService, getAllServiceTags, getAuthDomainForChannel, resolveChannelAuthDomain, resolvePredefinedVariant,
 * findPredefinedByDomain, getChannelServiceLabel, isServiceVariant, hasMultipleServices, getEnabledServices defensive copy, and getServiceTagForChannel,
 * getChannelServiceTags and hasAlternativeService over user override groups, findServiceEntry, plus the in-memory cache mutators (setEnabledServices,
 * setServiceSelections), the restriction rule that makes a persisted service list the running filter (applyServiceFilter), and the persisting mutator
 * mutateEnabledServices against a temp data directory. Service-group construction lives in services.serviceGroups.test.ts; sort-key computation lives in
 * channelSort.test.ts.
 */
import { CONFIG, initializeConfiguration } from "./index.ts";
import { PREDEFINED_SUFFIX, applyServiceFilter, buildServiceGroups, findPredefinedByDomain, findServiceEntry, getAllServiceTags, getAuthDomainForChannel, getCanonicalKey,
  getChannelServiceLabel, getChannelServiceTags, getEnabledServices, getProfilePicker, getServiceDisplayName, getServiceGroup, getServiceSelections,
  getServiceTagForChannel, hasAlternativeService, hasMultipleServices, hasPredefinedSuffix, isChannelAvailableByService, isServiceTagEnabled, isServiceVariant,
  mutateEnabledServices, resolveChannelAuthDomain, resolvePredefinedVariant, resolveServiceKey, setEnabledServices, setServiceFilterObserver,
  setServiceSelections } from "./services.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { firstOf, withTempDir } from "../testing.helpers.ts";
import type { ConfigStore } from "./index.ts";
import { LOG } from "../utils/index.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import type { ResolvedChannelMap } from "../types/index.ts";
import type { ServiceFilterChange } from "./services.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "./paths.ts";
import { makeChannel } from "./userChannels.helpers.ts";
import os from "node:os";
import { readConfig } from "./userConfig.ts";

describe("PREDEFINED_SUFFIX", () => {

  test("declares the documented :predefined sentinel", () => {

    assert.equal(PREDEFINED_SUFFIX, ":predefined");
  });
});

describe("hasPredefinedSuffix", () => {

  test("tells a synthetic :predefined key from canonical and variant keys", () => {

    assert.equal(hasPredefinedSuffix("amcthrillers" + PREDEFINED_SUFFIX), true);
    assert.equal(hasPredefinedSuffix("amcthrillers"), false);
    assert.equal(hasPredefinedSuffix("amcthrillers-yttv"), false);
    assert.equal(hasPredefinedSuffix("amcthrillers" + PREDEFINED_SUFFIX + "-yttv"), false, "the suffix counts only at the key's end");
  });
});

describe("getServiceDisplayName", () => {

  test("returns the builtin service name for a known full hostname", () => {

    assert.equal(getServiceDisplayName("https://tv.youtube.com/watch/abc"), "YouTube TV");
  });

  test("returns the builtin service name for a known concise domain", () => {

    assert.equal(getServiceDisplayName("https://www.hulu.com/live"), "Hulu");
  });

  test("returns the concise domain for an unknown URL", () => {

    assert.equal(getServiceDisplayName("https://example.example/"), "example.example");
  });

  test("returns the input verbatim for an unparseable URL (extractDomain fallback)", () => {

    // Boundary: extractDomain returns the input when URL parsing fails. The function then looks up by that input in DOMAIN_CONFIG and falls through.
    assert.equal(getServiceDisplayName("not a url"), "not a url");
  });
});

describe("getProfilePicker", () => {

  test("answers the screen a full hostname's entry declares, labeled with the service's display name", () => {

    const declared = getProfilePicker("https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z");

    assert.ok(declared, "watch.sling.com declares a screen");
    assert.equal(declared.label, "Sling TV", "the label is the service's display name");
    assert.equal((declared.picker.kind === "route") ? declared.picker.path : null, "/switch_user_profile", "Sling routes to the path its entry declares");
  });

  test("answers the screen a concise domain's entry declares, for a host the table does not name", () => {

    const declared = getProfilePicker("https://www.hulu.com/hub/home");

    assert.ok(declared, "hulu.com declares a screen");
    assert.equal(declared.label, "Hulu", "the label is the service's display name");
    assert.equal(declared.picker.kind, "overlay", "Hulu lays its screen over the page");
  });

  test("answers null for a host whose site declares no screen", () => {

    assert.equal(getProfilePicker("https://www.nbc.com/live"), null, "a site with an entry but no screen");
    assert.equal(getProfilePicker("https://example.example/"), null, "a site with no entry at all");
    assert.equal(getProfilePicker("not a url"), null, "and an address that cannot be parsed");
  });
});

describe("getCanonicalKey", () => {

  test("strips :predefined suffix to return the base key", () => {

    // The function strips the :predefined suffix first, then looks the base key up in the service-group registry, returning the group's canonical key, or the
    // base key itself when no group is found.
    assert.equal(getCanonicalKey("nbc:predefined"), "nbc");
  });

  test("returns the input unchanged when not in any service group", () => {

    assert.equal(getCanonicalKey("definitely-not-a-real-channel-key"), "definitely-not-a-real-channel-key");
  });
});

describe("isServiceTagEnabled", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];

    // Reset the enabled-services filter to empty before each case; afterEach restores the same empty baseline.
    setEnabledServices(originalEnabled);
  });

  afterEach(() => {

    setEnabledServices(originalEnabled);
  });

  test("returns true for any tag when no filter is active", () => {

    setEnabledServices([]);
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
  });

  test("returns true for 'direct' even when filter is active", () => {

    setEnabledServices(["hulu"]);
    assert.equal(isServiceTagEnabled("direct"), true, "direct is always enabled");
  });

  test("returns true for tags in the filter and false for others", () => {

    setEnabledServices([ "hulu", "yttv" ]);
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
    assert.equal(isServiceTagEnabled("sling"), false);
  });
});

describe("setEnabledServices and setServiceSelections", () => {

  let originalEnabled: string[];
  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalEnabled = [];
    originalSelections = getServiceSelections();
    setEnabledServices(originalEnabled);
  });

  afterEach(() => {

    setEnabledServices(originalEnabled);
    setServiceSelections(originalSelections);
  });

  test("setEnabledServices defensively copies the input (mutating the caller's array does not leak)", () => {

    const input = [ "hulu", "yttv" ];

    setEnabledServices(input);
    input.push("sling");

    // After the setter, internal state should still hold the original two tags. We exercise via isServiceTagEnabled which reads the same state.
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
    assert.equal(isServiceTagEnabled("sling"), false, "post-setter mutation of the input did not leak");
  });

  test("setServiceSelections replaces the cache contents wholesale", () => {

    setServiceSelections({ abc: "abc-hulu", nbc: "nbc-hulu" });
    assert.deepEqual(getServiceSelections(), { abc: "abc-hulu", nbc: "nbc-hulu" });

    setServiceSelections({});
    assert.deepEqual(getServiceSelections(), {});
  });
});

describe("isChannelAvailableByService", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];
    setEnabledServices(originalEnabled);
  });

  afterEach(() => {

    setEnabledServices(originalEnabled);
  });

  test("returns true for any channel when no filter is active", () => {

    setEnabledServices([]);
    assert.equal(isChannelAvailableByService("any-key"), true);
  });
});

describe("getAllServiceTags", () => {

  test("includes the 'direct' channel-website tag at the front", () => {

    const first = firstOf(getAllServiceTags(), "service tag");

    assert.equal(first.tag, "direct");
    assert.equal(first.displayName, "Channel Website");
  });

  test("returns each tag with displayName and tag fields populated", () => {

    const tags = getAllServiceTags();

    for(const entry of tags) {

      assert.ok(typeof entry.tag === "string", "tag is a string");
      assert.ok(typeof entry.displayName === "string", "displayName is a string");
    }
  });
});

describe("getAuthDomainForChannel", () => {

  test("returns extracted domain from the channel's URL when key is in PREDEFINED_CHANNELS", () => {

    const result = getAuthDomainForChannel("nbc");

    // nbc canonical url -> extractDomain
    const nbc = PREDEFINED_CHANNELS["nbc"];

    assert.ok(nbc, "nbc predefined exists");
    assert.equal(result.length > 0, true, "auth domain is non-empty for known channel");
  });

  test("returns empty string for an unknown channel key", () => {

    assert.equal(getAuthDomainForChannel("definitely-not-a-real-channel"), "");
  });
});

describe("resolveChannelAuthDomain", () => {

  test("answers, for every predefined channel, the auth domain of the key its service selection resolves to", () => {

    const keys = Object.keys(PREDEFINED_CHANNELS);

    assert.ok(keys.length > 0, "precondition: the catalog holds predefined channels");

    for(const key of keys) {

      // The reference is the helper's composition read apart: the service key the selection resolves to, then that key's auth domain.
      const variantKey = resolveServiceKey(key);

      assert.equal(resolveChannelAuthDomain(key), getAuthDomainForChannel(variantKey), key + " answers its selected service key's auth domain");
    }
  });

  test("answers an empty string for a key no channel holds", () => {

    assert.equal(resolveChannelAuthDomain("definitely-not-a-real-channel"), "");
  });
});

describe("resolvePredefinedVariant", () => {

  test("returns the predefined variant resolved against its canonical (identity inherited)", () => {

    // abc-hulu is a predefined variant of abc; the resolver should layer abc's identity onto the variant's binding fields.
    const result = resolvePredefinedVariant("abc-hulu");

    assert.ok(result, "abc-hulu resolves");
    assert.equal(result.canonicalKey, "abc");
    assert.equal(result.name, "ABC", "identity comes from canonical");
  });

  test("returns the canonical itself for a canonical key (no variant inheritance needed)", () => {

    const result = resolvePredefinedVariant("abc");

    assert.ok(result, "resolvePredefinedVariant should return the canonical for a canonical key");
    assert.equal(result.name, "ABC");
  });

  test("returns undefined for an unknown key", () => {

    assert.equal(resolvePredefinedVariant("not-a-real-key-xyz"), undefined);
  });
});

describe("findPredefinedByDomain", () => {

  /* The reverse index is built by buildServiceGroups; route-handler tests transitively populate it via initializePersistence. We test the map-miss fallback
   * (an unparseable or unknown domain yielding an empty array) directly since that path doesn't depend on index content.
   */

  test("returns an empty array when the URL cannot be parsed (extractDomain throws)", () => {

    /* extractDomain returns the unparseable string unchanged when new URL() fails, so the reverse-index lookup misses and the ?? [] fallback yields the empty
     * array. The outer try/catch here is defensive and unreachable given extractDomain's own internal catch. This keeps the inline-hint feature from crashing
     * the form on malformed input.
     */
    const result = findPredefinedByDomain("\x00\x01\x02 not a url");

    assert.deepEqual(result, [], "unparseable URL falls through to empty array");
  });

  test("returns an empty array for a domain not present in the index", () => {

    /* Even with a parseable URL, an unknown domain yields []. Both this case and the unparseable-input case above reach the empty array through the same
     * map-miss path: the reverse-index lookup misses and the ?? [] fallback returns the empty array.
     */
    const result = findPredefinedByDomain("https://definitely-not-a-real-tv-domain-x9z2.example/");

    assert.deepEqual(result, []);
  });
});

describe("getServiceDisplayName: extended branch coverage", () => {

  /* The function checks the builtin DOMAIN_CONFIG (full hostname first, then concise domain) before falling through to getDomainConfig (which includes user
   * domain mappings). The test in the upstream describe block covers full-hostname and concise hits; here we add the user-domain fallthrough path. Without
   * runtime initialization of user domain mappings, the user-domain branch yields the same path as no-config (returns concise domain).
   */

  test("returns the concise domain when getDomainConfig returns no service for the URL (last-resort fallthrough)", () => {

    /* No DOMAIN_CONFIG entry, no user domain mapping -> the function falls through to extractDomain at the bottom. We use a synthetic domain that we know is
     * not present in either map.
     */
    assert.equal(getServiceDisplayName("https://example.test/"), "example.test");
  });
});

describe("getChannelServiceLabel", () => {

  /* The label dispatcher checks fields in order: explicit `service` field on the channel, channel.profile resolved via user domain mappings, then URL-based
   * builtin display name. We test the explicit field and the URL fallback; the user-profile branch requires runtime user domain state (transitively covered
   * by the channels/services HTTP route tests).
   */

  test("returns the explicit `service` field when set (highest precedence)", () => {

    const channel = makeChannel({ service: "Custom Label", url: "https://www.hulu.com/" });

    assert.equal(getChannelServiceLabel(channel), "Custom Label");
  });

  test("falls back to URL-based display name when no service or profile is set", () => {

    /* With no explicit service field and no profile, the function delegates to getServiceDisplayName via the URL.
     */
    const channel = makeChannel({ url: "https://www.hulu.com/" });

    assert.equal(getChannelServiceLabel(channel), "Hulu", "URL resolves to the builtin service name");
  });

  test("returns the concise domain when URL resolves to no known service", () => {

    /* No service, no profile, unknown URL -> falls through to extractDomain via getServiceDisplayName.
     */
    const channel = makeChannel({ url: "https://example.test/" });

    assert.equal(getChannelServiceLabel(channel), "example.test");
  });
});

describe("isServiceVariant", () => {

  /* The predicate consults the runtime serviceGroups map. Without a buildServiceGroups call seeding state, the map is empty and every key returns false. We
   * exercise both a true case (post-seeding) and a false case.
   */

  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalSelections = getServiceSelections();
  });

  afterEach(() => {

    setServiceSelections(originalSelections);
  });

  test("returns false for a key not in any service group", () => {

    setServiceSelections({});
    buildServiceGroups({});

    assert.equal(isServiceVariant("nonexistent-key"), false);
  });

  test("returns true for a non-canonical variant key after buildServiceGroups runs", () => {

    /* Build a synthetic group with a canonical and a variant; the variant key should be flagged as a variant (group.canonicalKey !== key).
     */
    const channels: ResolvedChannelMap = {

      mychannel: makeChannel({ name: "Mine", url: "https://example.com/" }),
      "mychannel-variant": makeChannel({ canonicalKey: "mychannel", url: "https://other.example.com/" })
    };

    buildServiceGroups(channels);

    assert.equal(isServiceVariant("mychannel-variant"), true, "variant key returns true");
    assert.equal(isServiceVariant("mychannel"), false, "canonical key returns false");
  });
});

describe("hasMultipleServices", () => {

  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalSelections = getServiceSelections();
  });

  afterEach(() => {

    setServiceSelections(originalSelections);
  });

  test("returns false for a key not in any service group", () => {

    setServiceSelections({});
    buildServiceGroups({});

    assert.equal(hasMultipleServices("nonexistent-key"), false);
  });

  test("returns true when the channel is in a group with more than one variant entry", () => {

    /* A multi-service group: synthetic channel with at least two service variants. buildServiceGroups creates the canonical entry plus variants in the same
     * group. We seed two entries that point at the same canonical via canonicalKey.
     */
    const channels: ResolvedChannelMap = {

      mychannel: makeChannel({ name: "Mine", url: "https://example.com/" }),
      "mychannel-a": makeChannel({ canonicalKey: "mychannel", url: "https://a.example.com/" }),
      "mychannel-b": makeChannel({ canonicalKey: "mychannel", url: "https://b.example.com/" })
    };

    buildServiceGroups(channels);

    assert.equal(hasMultipleServices("mychannel"), true, "canonical with two variants has multiple services");
    assert.equal(hasMultipleServices("mychannel-a"), true, "variant key reports the same group's multi-service status");
  });
});

describe("getEnabledServices: defensive copy", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];
    setEnabledServices(originalEnabled);
  });

  afterEach(() => {

    setEnabledServices(originalEnabled);
  });

  test("mutating the returned array does not leak into module state", () => {

    /* The accessor returns [...enabledServices]. Tests assert the spread - if a future refactor removed it, mutations on the returned array would leak into the
     * module-level state and corrupt downstream filter behavior.
     */
    setEnabledServices([ "hulu", "yttv" ]);

    const snapshot1 = getEnabledServices();

    snapshot1.push("MUTATED");

    const snapshot2 = getEnabledServices();

    assert.deepEqual(snapshot2.toSorted(), [ "hulu", "yttv" ].toSorted(), "second read does not include the mutation");
  });
});

/* The running filter is the services module's cache and the persisted list is CONFIG.channels.enabledServices. Each row starts from the defaults, CONFIG
 * re-initialized from an empty in-memory store and the running filter emptied, so no row inherits the list or the filter another row left.
 */
describe("the running filter and the persisted list", () => {

  // An empty configuration file held in memory. Initializing from it resets CONFIG, the persisted list among it, to the defaults, and it writes nothing anywhere:
  // the store only seeds the initialization and no row saves through it, so a write runs its callback on an empty object it keeps nothing of, and then its
  // follow-up.
  const emptyStore: ConfigStore = {

    mutateConfigThen: async (fn) => fn({})(),
    readConfig: async () => ({ config: {}, parseError: false, readError: false })
  };

  beforeEach(async () => {

    await initializeConfiguration(undefined, emptyStore);
    setEnabledServices([]);
  });

  /**
   * Runs a row in a data directory of its own, so the writer's process write reaches a real file store, and points the data directory back at os.tmpdir(), a
   * directory that exists, once the row ends and its directory is removed, as the settings route rows leave it.
   * @param row - The row's body.
   */
  async function inDataDir(row: () => Promise<void>): Promise<void> {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await row();
      } finally {

        initializeDataDir(os.tmpdir());
      }
    });
  }

  test("setEnabledServices sets the running filter and leaves the persisted list in CONFIG untouched", () => {

    CONFIG.channels.enabledServices = [ "hulu", "sling" ];
    setEnabledServices(["yttv"]);

    assert.deepEqual(getEnabledServices(), ["yttv"], "the running filter is the list the setter was handed");
    assert.deepEqual(CONFIG.channels.enabledServices, [ "hulu", "sling" ], "the persisted list is not the setter's to write");
  });

  test("applyServiceFilter keeps the known tags in their order, warns once naming the ignored ones, and leaves the persisted list untouched", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const persisted = [ "sling", "unknown-tag-a", "hulu", "unknown-tag-b" ];

    CONFIG.channels.enabledServices = [...persisted];
    applyServiceFilter(CONFIG.channels.enabledServices);

    assert.deepEqual(getEnabledServices(), [ "sling", "hulu" ], "the running filter is the known tags in their persisted order");
    assert.equal(warn.mock.callCount(), 1, "one warning");
    assert.equal(warn.mock.calls[0]?.arguments[1], "unknown-tag-a, unknown-tag-b", "the warning names every ignored tag");
    assert.deepEqual(CONFIG.channels.enabledServices, persisted, "the persisted list keeps the user's tags");
  });

  test("applyServiceFilter turns an all-unknown list into no filter, and an empty list into no filter without a warning", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    setEnabledServices(["hulu"]);
    applyServiceFilter(["unknown-tag-c"]);

    assert.deepEqual(getEnabledServices(), [], "nothing known is left, so no filter runs");
    assert.equal(warn.mock.callCount(), 1, "precondition: the unknown tag was named");

    setEnabledServices(["hulu"]);
    applyServiceFilter([]);

    assert.deepEqual(getEnabledServices(), [], "an empty list replaces the running filter with none");
    assert.equal(warn.mock.callCount(), 1, "an empty list ignores nothing, so it adds no warning");
  });

  test("mutateEnabledServices writes the list through one process write, so the file, the persisted list in CONFIG and the running filter all hold it",
    async () => {

      await inDataDir(async () => {

        await mutateEnabledServices([ "hulu", "yttv" ]);

        assert.deepEqual((await readConfig()).config.channels?.enabledServices, [ "hulu", "yttv" ], "the file holds the list");
        assert.deepEqual(CONFIG.channels.enabledServices, [ "hulu", "yttv" ], "the persisted list in CONFIG holds it too");
        assert.deepEqual(getEnabledServices(), [ "hulu", "yttv" ], "the handler the write dispatched made it the running filter");
      });
    });

  test("mutateEnabledServices of a list holding an unknown tag writes the list as given and runs only the known tags, with one warning naming the unknown one",
    async (t) => {

      await inDataDir(async () => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

        await mutateEnabledServices([ "hulu", "unknown-tag-d" ]);

        assert.deepEqual((await readConfig()).config.channels?.enabledServices, [ "hulu", "unknown-tag-d" ], "the file keeps the list as given");
        assert.deepEqual(getEnabledServices(), ["hulu"], "the running filter holds the known tags alone");
        assert.equal(warn.mock.callCount(), 1, "one warning");
        assert.equal(warn.mock.calls[0]?.arguments[1], "unknown-tag-d", "the warning names the unknown tag");
      });
    });

  test("mutateEnabledServices of a list equal to the persisted one makes it the running filter when the running filter is narrower", async () => {

    // The write dispatches the list's handler whatever CONFIG held before, so a running filter left narrower than the persisted list is re-derived from the list
    // even though the write changes nothing CONFIG holds.
    await inDataDir(async () => {

      await mutateEnabledServices([ "hulu", "yttv" ]);
      setEnabledServices(["hulu"]);

      assert.deepEqual(CONFIG.channels.enabledServices, [ "hulu", "yttv" ], "precondition: the persisted list is the one the call below writes");

      await mutateEnabledServices([ "hulu", "yttv" ]);

      assert.deepEqual(getEnabledServices(), [ "hulu", "yttv" ], "the running filter is the persisted list again");
    });
  });

  /* The service filter's observer port. The slot holds one observer for the process, so each row below sets its own recorder and the hook after it puts a no-op
   * back, leaving no recorder for the rows that follow to feed.
   */
  describe("the service filter's observer", () => {

    let changes: { added: string[]; removed: string[] }[] = [];

    beforeEach(() => {

      changes = [];
      setServiceFilterObserver((change: ServiceFilterChange): void => {

        changes.push({ added: Array.from(change.added).toSorted(), removed: Array.from(change.removed).toSorted() });
      });
    });

    afterEach(() => {

      setServiceFilterObserver(() => { /* No observer between rows. */ });
    });

    test("hears each change to the running filter with the tags it gained and lost", async () => {

      await inDataDir(async () => {

        await mutateEnabledServices([ "hulu", "yttv" ]);
        await mutateEnabledServices([ "sling", "yttv" ]);
      });

      assert.deepEqual(changes, [ { added: [ "hulu", "yttv" ], removed: [] }, { added: ["sling"], removed: ["hulu"] } ]);
    });

    test("is not called for a write that leaves the running filter as it was", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The unknown tag's warning is not under test here. */ });

      await inDataDir(async () => {

        await mutateEnabledServices(["hulu"]);
        await mutateEnabledServices(["hulu"]);

        // An unknown tag never reaches the running filter, so a list that adds only one changes nothing a consumer reads.
        await mutateEnabledServices([ "hulu", "unknown-tag-e" ]);
      });

      assert.deepEqual(changes, [{ added: ["hulu"], removed: [] }], "only the first write changed the running filter");
    });

    test("is not called by applyServiceFilter, the boot's call", () => {

      applyServiceFilter(["hulu"]);

      assert.deepEqual(getEnabledServices(), ["hulu"], "precondition: the boot's call set the running filter");
      assert.deepEqual(changes, [], "the boot sets the filter without notifying the observer");
    });

    test("a throwing observer is logged at warn, and the handler refuses nothing, so the write commits", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      setServiceFilterObserver(() => {

        throw new Error("observer fault");
      });

      await inDataDir(async () => {

        await mutateEnabledServices(["hulu"]);
      });

      assert.equal(warn.mock.callCount(), 1, "one warning, and no handler refusal");
      assert.equal(warn.mock.calls[0]?.arguments[0], "The service filter observer failed: %s.");
      assert.match(String(warn.mock.calls[0].arguments[1]), /observer fault/, "the warning carries the observer's error");
      assert.deepEqual(CONFIG.channels.enabledServices, ["hulu"], "the dispatch committed the list, so the handler answered no rejection");
      assert.deepEqual(getEnabledServices(), ["hulu"], "the running filter holds the list");
    });
  });
});

describe("getServiceTagForChannel: missing-channel fallback", () => {

  /* getServiceTagForChannel first consults the runtime serviceGroups map (returning the exact key's pre-computed tag when its group lists it), then resolves the
   * channel through resolveLookupChannel (getResolvedChannel, then PREDEFINED_CHANNELS) and derives its tag through resolveServiceTag. When the key resolves to
   * no channel in either source, the function does NOT throw - it returns the "direct" sentinel. We assert that fallback here: rebuild the groups from an empty
   * channel map so channelsRef is empty and no group matches, then assert an obviously-unknown key yields "direct".
   */

  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalSelections = getServiceSelections();
  });

  afterEach(() => {

    setServiceSelections(originalSelections);
  });

  test("returns 'direct' (does not throw) for a key absent from both channelsRef and PREDEFINED_CHANNELS", () => {

    // Reset selections and rebuild groups from an empty map so the unknown key cannot resolve via a group or via channelsRef.
    setServiceSelections({});
    buildServiceGroups({});

    // The key is not in PREDEFINED_CHANNELS either, so both lookup sources miss and the getServiceTagForChannel fallback for an
    // unresolved channel (its "if(!channel) return direct" branch) returns the sentinel.
    assert.equal(PREDEFINED_CHANNELS["definitely-not-a-real-channel-key-q7z"], undefined, "guard: the probe key is genuinely unknown");
    assert.equal(getServiceTagForChannel("definitely-not-a-real-channel-key-q7z"), "direct");
  });
});

describe("the :predefined entry of a user override group", () => {

  /* A user override of a predefined canonical on a URL outside the group's known domains builds a group that lists the custom canonical first, its :predefined
   * entry second, and the sorted variants after them, each entry carrying the tag buildServiceGroups computed for it. The amcthrillers fixture gives every
   * entry a tag of its own: the predefined canonical is the sling service, the override points at hulu.com, and the variant is yttv. A lookup that reads the
   * wrong entry therefore returns a tag the row can see.
   */

  let originalEnabled: string[];
  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalEnabled = getEnabledServices();
    originalSelections = getServiceSelections();

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    const channels: ResolvedChannelMap = {

      amcthrillers: makeChannel({ ...predefined, url: "https://www.hulu.com/live" }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    };

    setEnabledServices([]);
    setServiceSelections({});
    buildServiceGroups(channels);

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ],
      "precondition: the custom canonical precedes the :predefined entry, and every entry carries its own tag");
  });

  afterEach(() => {

    setEnabledServices(originalEnabled);
    setServiceSelections(originalSelections);
  });

  test("getServiceTagForChannel returns the :predefined entry's own tag for a :predefined key", () => {

    assert.equal(getServiceTagForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling");
    assert.equal(getServiceTagForChannel("amcthrillers"), "hulu", "the canonical key reads the custom URL's tag");
  });

  test("getChannelServiceTags leaves out the :predefined entry's tag", () => {

    assert.deepEqual(getChannelServiceTags("amcthrillers"), [ "hulu", "yttv" ]);
  });

  test("hasAlternativeService answers with the channel's selection cleared", () => {

    setServiceSelections({ amcthrillers: "amcthrillers" + PREDEFINED_SUFFIX });

    assert.equal(hasAlternativeService("amcthrillers", "hulu"), false, "with no selection the channel falls back to the custom canonical");
    assert.equal(hasAlternativeService("amcthrillers", "sling"), true, "the stored :predefined selection is not read");
  });

  test("hasAlternativeService falls back through the first enabled variant other than the :predefined entry", () => {

    setEnabledServices(["yttv"]);

    assert.equal(hasAlternativeService("amcthrillers", "yttv"), false, "the first enabled variant is the browsed service");

    setEnabledServices(["sling"]);

    assert.equal(hasAlternativeService("amcthrillers", "sling"), true, "no other variant is enabled, so the channel falls back to the canonical");
  });

  test("getAuthDomainForChannel resolves a :predefined key to the original predefined channel's domain", () => {

    assert.equal(getAuthDomainForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling.com");
    assert.equal(getAuthDomainForChannel("amcthrillers"), "hulu.com", "the canonical key reads the custom URL's domain");
  });

  test("resolveChannelAuthDomain follows the stored selection and the filter's fallback to the domain of the service each resolves to", () => {

    /* Each case puts the canonical key under another resolution: no selection stored, a variant selected, the :predefined entry selected, and no selection with
     * the filter excluding the canonical's own service, which falls back to the first enabled variant. Every case names a different domain than the one before
     * it, so a helper that read the canonical key's own domain, or read the selection without the filter, answers a case wrongly.
     */
    const cases: { readonly domain: string; readonly enabled: string[]; readonly selections: Record<string, string> }[] = [

      { domain: "hulu.com", enabled: [], selections: {} },
      { domain: "youtube.com", enabled: [], selections: { amcthrillers: "amcthrillers-yttv" } },
      { domain: "sling.com", enabled: [], selections: { amcthrillers: "amcthrillers" + PREDEFINED_SUFFIX } },
      { domain: "youtube.com", enabled: ["yttv"], selections: {} }
    ];

    for(const { domain, enabled, selections } of cases) {

      setEnabledServices(enabled);
      setServiceSelections(selections);

      // The reference is the helper's composition read apart under the same selection and filter.
      const variantKey = resolveServiceKey("amcthrillers");
      const label = JSON.stringify({ enabled, selections });

      assert.equal(resolveChannelAuthDomain("amcthrillers"), domain, label + " resolves to " + domain);
      assert.equal(resolveChannelAuthDomain("amcthrillers"), getAuthDomainForChannel(variantKey), label + " answers its selected service key's auth domain");
    }
  });
});

describe("a :predefined key whose group carries no :predefined entry", () => {

  /* A user override of a predefined canonical on a domain one of its variants already uses builds a group with no :predefined entry: amcthrillers overridden on
   * tv.youtube.com lists the custom canonical and amcthrillers-yttv, each tagged yttv. The channel store's normalizer turns such an override into a selection of
   * that variant before it is stored, so the group is built here in memory, where it gives the custom canonical a tag the original predefined channel lacks, as
   * a stored override on the canonical's own domain does when its user profile carries a tag of its own. A hand-typed amcthrillers:predefined key finds no
   * entry of its own there, so it resolves through getResolvedChannel to the original predefined channel, the sling service a stream of that key tunes.
   */

  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalSelections = getServiceSelections();

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    const channels: ResolvedChannelMap = {

      amcthrillers: makeChannel({ ...predefined, url: "https://tv.youtube.com/live" }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    };

    setServiceSelections({});
    buildServiceGroups(channels);

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "yttv" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the group carries no :predefined entry");
  });

  afterEach(() => {

    setServiceSelections(originalSelections);
  });

  test("getServiceTagForChannel resolves the :predefined key to the original predefined channel's tag", () => {

    assert.equal(getServiceTagForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling");
    assert.equal(getServiceTagForChannel("amcthrillers"), "yttv", "the canonical key reads its own entry's tag");
  });

  test("getAuthDomainForChannel resolves the :predefined key to the channel its service tag reads", () => {

    assert.equal(getAuthDomainForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling.com");
    assert.equal(getAuthDomainForChannel("amcthrillers"), "youtube.com", "the canonical key reads the custom URL's domain");
  });

  test("getServiceTagForChannel resolves a :predefined key whose base is a variant to no channel", () => {

    assert.equal(getServiceTagForChannel("amcthrillers-yttv" + PREDEFINED_SUFFIX), "direct", "only a catalog canonical's key resolves through the suffix");
  });
});

describe("findServiceEntry", () => {

  /* Each row builds the groups it reads in memory, so an entry's tag comes from its URL's domain. The user channel's fixtures sit on an untagged domain, where they read
   * the "direct" tag, and on a builtin service's domain, where they read that service's tag.
   */
  const HULU_URL = "https://www.hulu.com/live";
  const UNTAGGED_URL = "https://example.test/mine";

  let originalSelections: Record<string, string>;

  beforeEach(() => {

    originalSelections = getServiceSelections();
    setServiceSelections({});
  });

  afterEach(() => {

    setServiceSelections(originalSelections);
  });

  test("a group answers with its first entry on the tag in group order, ahead of the variant its key convention names", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: UNTAGGED_URL }),
      "mine-custom": makeChannel({ canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" }),
      "mine-hulu": makeChannel({ canonicalKey: "mine", url: HULU_URL })
    });

    assert.equal(findServiceEntry("mine", "hulu"), "mine-custom", "the variant that sorts first answers for the service");
    assert.equal(findServiceEntry("mine", "direct"), "mine", "the canonical answers for its own tag");
  });

  test("the canonical answers ahead of a variant on its own tag", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: HULU_URL }),
      "mine-a": makeChannel({ canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" })
    });

    assert.equal(findServiceEntry("mine", "hulu"), "mine");
  });

  test("the :predefined entry answers for no service, and the walk goes on past it to a later entry", () => {

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    buildServiceGroups({

      amcthrillers: makeChannel({ ...predefined, url: HULU_URL }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");
    assert.equal(findServiceEntry("amcthrillers", "sling"), undefined, "the original's tag finds no entry");
    assert.equal(findServiceEntry("amcthrillers", "hulu"), "amcthrillers", "the custom canonical answers for its own tag");
    assert.equal(findServiceEntry("amcthrillers", "yttv"), "amcthrillers-yttv", "the walk reaches the variant past the :predefined entry");
  });

  test("a variant on the original's tag answers for that tag, past the :predefined entry ahead of it", () => {

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    buildServiceGroups({

      amcthrillers: makeChannel({ ...predefined, url: HULU_URL }),
      "amcthrillers-own": makeChannel({ canonicalKey: "amcthrillers", url: predefined.url })
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-own", "sling" ] ],
      "precondition: the :predefined entry leads on the tag");
    assert.equal(findServiceEntry("amcthrillers", "sling"), "amcthrillers-own");
  });

  test("a group with no entry on the tag answers none", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: UNTAGGED_URL }),
      "mine-hulu": makeChannel({ canonicalKey: "mine", url: HULU_URL })
    });

    assert.equal(findServiceEntry("mine", "sling"), undefined);
  });

  test("a channel with no group answers by its own tag", () => {

    buildServiceGroups({ mine: makeChannel({ name: "Mine", url: HULU_URL }) });

    assert.equal(getServiceGroup("mine"), undefined, "precondition: a single-service user channel has no group");
    assert.equal(findServiceEntry("mine", "hulu"), "mine");
    assert.equal(findServiceEntry("mine", "sling"), undefined);
  });

  test("a key the groups, the resolved map and the catalog all lack answers none, on the direct tag too", () => {

    buildServiceGroups({});

    assert.equal(getServiceTagForChannel("no-such-channel"), "direct", "precondition: such a key reads the direct tag");
    assert.equal(findServiceEntry("no-such-channel", "direct"), undefined);
  });
});
