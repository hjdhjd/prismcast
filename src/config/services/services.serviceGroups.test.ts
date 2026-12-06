/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.serviceGroups.test.ts: Unit tests for service-group construction in services.ts - buildServiceGroups (passes 1, 2, 3 across canonical/variant/override
 * scenarios), the head of the rank over a fixture group, and the source facts table the groups' build keeps through the profile and channel writes, with the
 * icon reader's answer and the facts' address read for every key against the key's own channel lookup. Predicates, lookups, and label dispatchers live in
 * services.test.ts; sort-key computation lives in channelSort.test.ts.
 */

import type { ChannelSourceChoice, ResolvedChannelMap } from "../../types/index.ts";
import { PREDEFINED_SUFFIX, buildServiceGroups, getChannelSources, getFirstSource, getResolvedChannel, getServiceGroup, getServiceOrder, getSourceFacts,
  hasPredefinedSuffix, pruneChoice, resolveSourceIcon, setChannelSources, setServiceOrder } from "./services.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { initializeUserChannels, mutateChannels } from "../channels/store/loadedChannels.ts";
import { initializeUserProfiles, mutateProfiles } from "../profiles/userProfiles.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { PREDEFINED_CHANNELS } from "../channels/catalog.ts";
import assert from "node:assert/strict";
import { extractDomain } from "../../utils/index.ts";
import { getAllChannels } from "../channels/userChannels.ts";
import { initializeDataDir } from "../paths.ts";
import { isDeepStrictEqual } from "node:util";
import { makeChannel } from "../channels/userChannels.helpers.ts";
import os from "node:os";
import path from "node:path";
import { resolveSiteIcon } from "../profiles/profiles.ts";

describe("buildServiceGroups", () => {

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("returns an empty array of stale keys when there are no service selections", () => {

    setChannelSources({});

    const channels: ResolvedChannelMap = {

      mychannel: makeChannel({ name: "Mine", url: "https://example.com/" })
    };

    const result = buildServiceGroups(channels);

    assert.deepEqual(result, [], "no stale keys to clean");
  });

  test("returns stale-key list when a stored selection no longer maps to a real variant", () => {

    setChannelSources({ nbc: { first: ["nbc-not-a-real-variant"] } });

    const channels: ResolvedChannelMap = {

      nbc: makeChannel({ name: "NBC", url: "https://www.nbc.com/live" })
    };

    const result = buildServiceGroups(channels);

    assert.deepEqual(result, ["nbc"], "stale selection's canonical key is reported");
  });
});

describe("buildServiceGroups: user-override scenarios A and B", () => {

  /* The branch matrix that buildServiceGroups applies when isUserOverride is true for a canonical key (the Scenario A / Scenario B split in services.ts):
   *
   *   Scenario A: predefined exists AND user override is on the same domain as predefined or a known variant -> single canonical entry, label = service name.
   *   Scenario B: predefined exists AND user override is on a DIFFERENT domain -> 2-entry group ["Custom (domain)", original-service-name].
   */

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("Scenario A (predefined override on same domain): emits canonical with its service label, no :predefined synthetic", () => {

    /* Pass 2 fires when at least one variant key is in the input. We seed the nbc canonical (user override) plus the nbc-hulu predefined variant so Pass 1
     * collects nbc as a canonical with one variant. The user's override URL is on nbc.com (same domain as the predefined nbc canonical's site URL), so Pass 2's
     * Scenario A branch runs - the variant entry uses getChannelServiceLabel(canonical) and no :predefined synthetic entry is added.
     */
    const nbcPredefined = PREDEFINED_CHANNELS["nbc"];

    if(!nbcPredefined) {

      // Catalog shape changed; skip rather than break.
      return;
    }

    setChannelSources({});

    /* makeChannel produces a fresh reference; spreading nbcPredefined ensures the override is detected by isUserOverride (reference comparison). The URL stays
     * on nbc.com so the userDomain matches the canonical's domain (Scenario A).
     */
    const userOverride = makeChannel({ ...nbcPredefined, name: "NBC My Custom", url: "https://www.nbc.com/different-page" });
    const huluVariant = makeChannel({ canonicalKey: "nbc", url: "https://www.hulu.com/live" });
    const channels: ResolvedChannelMap = { nbc: userOverride, "nbc-hulu": huluVariant };

    buildServiceGroups(channels);

    const group = getServiceGroup("nbc");

    assert.ok(group, "nbc group exists (Pass 2 fires because nbc-hulu carries canonicalKey)");

    /* Scenario A: no synthetic :predefined entry, and the canonical's variant entry uses the service label rather than "Custom (...)".
     */
    assert.equal(group.variants.some((v) => hasPredefinedSuffix(v.key)), false, "Scenario A does not emit a :predefined variant");

    const canonicalVariant = group.variants.find((v) => v.key === "nbc");

    assert.ok(canonicalVariant, "canonical variant entry present");
    assert.equal(canonicalVariant.label.startsWith("Custom"), false, "label is the service display name, not a 'Custom (...)' prefix");
  });

  test("Scenario B (predefined override on different domain): emits Custom + :predefined variants", () => {

    /* Same setup as Scenario A but the user's override URL is on a foreign domain. Scenario B emits the custom canonical, the :predefined synthetic with the
     * original service's label, and then the real variants. The expected entries are known answers read from the site table: the custom label carries the
     * concise domain extractDomain gives ("example.test" for "foreign.example.test"), a domain the table does not know tags "direct", nbc.com is "NBC.com" with
     * no service tag, and hulu.com is "Hulu" tagged "hulu".
     */
    const nbcPredefined = PREDEFINED_CHANNELS["nbc"];

    if(!nbcPredefined) {

      return;
    }

    setChannelSources({});

    const userOverride = makeChannel({ ...nbcPredefined, name: "NBC Custom", url: "https://foreign.example.test/feed" });
    const huluVariant = makeChannel({ canonicalKey: "nbc", url: "https://www.hulu.com/live" });
    const channels: ResolvedChannelMap = { nbc: userOverride, "nbc-hulu": huluVariant };

    buildServiceGroups(channels);

    const group = getServiceGroup("nbc");

    assert.ok(group, "nbc group exists");
    assert.deepEqual(group.variants, [

      { custom: true, key: "nbc", label: "Custom (example.test)", listTag: "direct", tag: "direct" },
      { custom: false, key: "nbc:predefined", label: "NBC.com", listTag: "direct", tag: "direct" },
      { custom: false, key: "nbc-hulu", label: "Hulu", listTag: "hulu", tag: "hulu" }
    ], "the custom canonical, then the path back to the original service, then the real variant");
  });
});

describe("buildServiceGroups: Pass 3 (single-service predefined override)", () => {

  /* Pass 3 creates synthetic 2-entry groups for user overrides of single-service predefined channels (channels with no canonicalKey-based variants). Two
   * scenarios:
   *
   *   - Scenario A: user URL domain matches predefined -> no group created (just modified-dot indicator).
   *   - Scenario B: user URL domain differs -> create 2-entry group with "Custom (domain)" + :predefined.
   */

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("Scenario A: user override of single-service predefined on the same domain -> no group created", () => {

    /* Find a single-service predefined (no variants, no canonicalKey): we'll use one whose URL we can override with a same-domain URL. ABC's site URL is on
     * abc.com. abc itself has many variants, so it's NOT single-service. We need to scan PREDEFINED_CHANNELS for a canonical with no variants.
     *
     * The 'cnbc' channel might be single-service. Skip the test if we can't find one - the test's intent (Scenario A negative) is documented above.
     */
    const candidates = Object.entries(PREDEFINED_CHANNELS).filter(
      ([ key, channel ]) => (channel.canonicalKey === undefined) && !Object.keys(PREDEFINED_CHANNELS).some((k) => PREDEFINED_CHANNELS[k]?.canonicalKey === key)
    );

    if(candidates.length === 0) {

      return;
    }

    const [ canonicalKey, predefined ] = candidates[0]!;

    setChannelSources({});

    const url = new URL(predefined.url);
    const userOverride = makeChannel({ ...predefined, name: "Override", url: url.origin + "/different-page" });
    const channels: ResolvedChannelMap = { [canonicalKey]: userOverride };

    buildServiceGroups(channels);

    const group = getServiceGroup(canonicalKey);

    assert.equal(group, undefined, "Scenario A (same-domain override) does not create a service group");
  });

  test("Scenario B: user override of single-service predefined on a DIFFERENT domain -> creates 2-entry group", () => {

    /* Same setup but URL goes to a foreign domain. Pass 3 detects the domain mismatch and emits the 2-entry group.
     */
    const candidates = Object.entries(PREDEFINED_CHANNELS).filter(
      ([ key, channel ]) => (channel.canonicalKey === undefined) && !Object.keys(PREDEFINED_CHANNELS).some((k) => PREDEFINED_CHANNELS[k]?.canonicalKey === key)
    );

    if(candidates.length === 0) {

      return;
    }

    const [ canonicalKey, predefined ] = candidates[0]!;

    setChannelSources({});

    const userOverride = makeChannel({ ...predefined, name: "Override", url: "https://foreign.example.test/different" });
    const channels: ResolvedChannelMap = { [canonicalKey]: userOverride };

    buildServiceGroups(channels);

    const group = getServiceGroup(canonicalKey);

    assert.ok(group, "Scenario B creates a synthetic group");
    assert.equal(group.variants.length, 2, "group has exactly 2 entries: Custom + :predefined");

    const keys = group.variants.map((v) => v.key).toSorted();

    assert.deepEqual(keys, [ canonicalKey, canonicalKey + ":predefined" ].toSorted());
  });
});

describe("getFirstSource: the head of the rank", () => {

  /* The head of the effective order: a named source leads while its service is enabled, and otherwise the best-ranked eligible source does. A key with no eligible source
   * answers itself. These rows read a channel with no predefined entry, so its group holds the canonical and its variants and nothing else.
   */

  let originalSelections: Record<string, ChannelSourceChoice>;
  let originalEnabled: string[];

  beforeEach(() => {

    originalSelections = getChannelSources();
    originalEnabled = getServiceOrder();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
    setServiceOrder(originalEnabled);
    buildServiceGroups({});
  });

  test("no selection + no list: returns the canonical key (happy path)", () => {

    setServiceOrder([]);
    setChannelSources({});
    buildServiceGroups({});

    assert.equal(getFirstSource("abc"), "abc");
  });

  test("no selection + list active and the channel's own tag is enabled: returns the channel's own key", () => {

    // The empty groups leave abc with no group, and a key resolving to no channel reads the direct tag, which every list enables.
    setServiceOrder(["sling"]);
    setChannelSources({});
    buildServiceGroups({});

    assert.equal(getFirstSource("abc"), "abc");
  });

  test("a selection the group lists leads when its tag is enabled, and one it does not list ranks nothing", () => {

    setServiceOrder([]);
    setChannelSources({ abc: { first: ["abc-hulu"] } });

    const channels: ResolvedChannelMap = {

      abc: makeChannel({ name: "ABC", url: "https://abc.com/" }),
      "abc-hulu": makeChannel({ canonicalKey: "abc", url: "https://hulu.com/abc" })
    };

    buildServiceGroups(channels);

    assert.equal(getFirstSource("abc"), "abc-hulu");

    setChannelSources({ abc: { first: ["abc-gone"] } });

    assert.equal(getFirstSource("abc"), "abc", "a name the group does not hold leaves the group's own order");
  });

  // A canonical on hulu.com with variants on Sling TV and YouTube TV, tagged hulu, sling and yttv by the site table. No predefined channel carries the key.
  const fallbackChannels: ResolvedChannelMap = {

    testcanon: makeChannel({ name: "Test Canonical", url: "https://www.hulu.com/live" }),
    "testcanon-sling": makeChannel({ canonicalKey: "testcanon", url: "https://watch.sling.com/x" }),
    "testcanon-yttv": makeChannel({ canonicalKey: "testcanon", url: "https://tv.youtube.com/x" })
  };

  test("no selection with the canonical's service off the list leads with the first variant on it, and answers the key when none is", () => {

    buildServiceGroups(fallbackChannels);
    setChannelSources({});
    setServiceOrder(["sling"]);

    assert.equal(getFirstSource("testcanon"), "testcanon-sling", "the first variant on the list");

    setServiceOrder(["spectrum"]);

    assert.equal(getFirstSource("testcanon"), "testcanon", "no source is eligible, so the key answers");
  });

  test("a selection whose service is off the list gives way to the first variant on it, and to the key when none is", () => {

    buildServiceGroups(fallbackChannels);
    setChannelSources({ testcanon: { first: ["testcanon-yttv"] } });
    setServiceOrder(["sling"]);

    assert.equal(getFirstSource("testcanon"), "testcanon-sling", "the first variant on the list");

    setServiceOrder(["spectrum"]);

    assert.equal(getFirstSource("testcanon"), "testcanon", "no source is eligible, so the key answers");
  });
});

describe("buildServiceGroups: the stored choices against the rebuilt groups", () => {

  // A canonical with one variant, and a channel gone from the map. The cache stands behind each row, and a row's stale keys are what boot persists.
  const channels: ResolvedChannelMap = {

    kept: makeChannel({ name: "Kept", url: "https://www.hulu.com/live" }),
    "kept-sling": makeChannel({ canonicalKey: "kept", url: "https://watch.sling.com/x" })
  };

  afterEach(() => {

    setChannelSources({});
    buildServiceGroups({});
  });

  test("a name the group no longer holds is pruned and reported, and the rest of the choice stands", () => {

    setChannelSources({ kept: { first: [ "kept-gone", "kept-sling" ], off: ["kept-gone"] } });

    assert.deepEqual(buildServiceGroups(channels), ["kept"]);
    assert.deepEqual(getChannelSources(), { kept: { first: ["kept-sling"] } });
  });

  test("a choice left holding nothing is dropped and reported", () => {

    setChannelSources({ kept: { first: ["kept-gone"] } });

    assert.deepEqual(buildServiceGroups(channels), ["kept"]);
    assert.deepEqual(getChannelSources(), {});
  });

  test("a choice whose channel is gone is dropped and reported, so a recreated key starts clean", () => {

    setChannelSources({ gone: { off: ["gone"] } });

    assert.deepEqual(buildServiceGroups(channels), ["gone"]);
    assert.deepEqual(getChannelSources(), {});
  });

  test("a choice whose channel is gone drops whatever it holds, an automatic-ranking choice included, and reports its key", () => {

    setChannelSources({ gone: { automaticRanking: true, first: ["gone-x"] }, stillgone: { automaticRanking: false } });

    assert.deepEqual(buildServiceGroups(channels), [ "gone", "stillgone" ]);
    assert.deepEqual(getChannelSources(), {});
  });

  test("a current choice stands and reports nothing, the same object kept", () => {

    const choice = { first: ["kept-sling"] };

    setChannelSources({ kept: choice });

    assert.deepEqual(buildServiceGroups(channels), []);
    assert.equal(getChannelSources()["kept"], choice);
  });

  test("the automatic-ranking choice stands when its names go", () => {

    assert.deepEqual(pruneChoice({ automaticRanking: true, first: ["kept-gone"] }, new Set(["kept"])), { automaticRanking: true });
    assert.equal(pruneChoice({ first: ["kept-gone"] }, new Set(["kept"])), null);
  });

  test("an anchor of a source the group does not hold is pruned and reported, and a choice left holding an anchor stands", () => {

    setChannelSources({ kept: { anchors: { "kept-gone": true, "kept-sling": false }, first: ["kept-gone"] } });

    assert.deepEqual(buildServiceGroups(channels), ["kept"]);
    assert.deepEqual(getChannelSources(), { kept: { anchors: { "kept-sling": false } } });
  });

  test("a choice whose anchors all go with its names answers null, and one whose every anchor is held answers itself", () => {

    const choice = { anchors: { kept: true } };

    assert.equal(pruneChoice({ anchors: { "kept-gone": true }, off: ["kept-gone"] }, new Set(["kept"])), null);
    assert.equal(pruneChoice(choice, new Set(["kept"])), choice);
  });
});

describe("the source facts table", () => {

  /* Each row loads the profile and channel stores from a data directory of its own, profiles first as the boot loads them, and writes through each store's own
   * writer, whose rebuild of the groups keeps the table. The reload after the directory's removal reads missing files, which leaves the profile and channel
   * stores empty again for the rows after. A user channel with no catalog entry and no variant has no group, and one with a variant has a group of its own.
   */
  const SOLO_URL = "https://www.solo-network.test/live";
  const DUO_URL = "https://www.duo-network.test/live";

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-facts-test-"));

    initializeDataDir(dir);
    await initializeUserProfiles();
    await initializeUserChannels();
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
    await initializeUserProfiles();
    await initializeUserChannels();
  });

  // Writes a single-source channel and a channel grouped with its own variant.
  async function writeSoloAndDuo(): Promise<void> {

    await mutateChannels((data) => {

      data.channels["solo"] = { name: "Solo", url: SOLO_URL };
      data.channels["duo"] = { name: "Duo", url: DUO_URL };
      data.channels["duo-hulu"] = { canonicalKey: "duo", url: "https://www.hulu.com/live" };
    });
  }

  // Reads the tag and the list tag a source's facts hold.
  const tagsOf = (key: string): string[] => [ getSourceFacts(key).entry.tag, getSourceFacts(key).entry.listTag ];

  test("a profile write that moves a channel's tag moves its facts' tag and list tag, a grouped channel's and a single-source channel's alike", async () => {

    await writeSoloAndDuo();

    assert.ok(getServiceGroup("duo"), "precondition: duo's variant groups it");
    assert.equal(getServiceGroup("solo"), undefined, "precondition: solo has no group");
    assert.deepEqual([ tagsOf("duo"), tagsOf("solo") ], [ [ "direct", "direct" ], [ "direct", "direct" ] ], "precondition: neither site's domain carries a tag");
    assert.equal(getSourceFacts("solo"), getSourceFacts("solo"), "the single-source channel's facts are stored, each read answering the same object");

    // Each mapping lands on the site's own host, where the domain lookup reads a user mapping first.
    await mutateProfiles((data) => {

      data.domains["www.duo-network.test"] = { profile: "standard", service: "Duo Network", serviceTag: "duotag" };
      data.domains["www.solo-network.test"] = { profile: "standard", service: "Solo Network", serviceTag: "solotag" };
    });

    assert.deepEqual(tagsOf("duo"), [ "duotag", "duotag" ], "the grouped channel's facts read the mapping's tag");
    assert.deepEqual(tagsOf("solo"), [ "solotag", "solotag" ], "and so do the single-source channel's");
    assert.equal(getSourceFacts("solo"), getSourceFacts("solo"), "which stay stored after the rebuild");
  });

  test("a channel write that moves an address moves its facts' domain, hostname and subject", async () => {

    await writeSoloAndDuo();

    const before = getSourceFacts("solo");

    assert.deepEqual([ before.domain, before.hostname, before.subject ], [ "solo-network.test", "www.solo-network.test", { domain: "solo-network.test", kind: "site" } ],
      "precondition: the facts read the site's address");

    await mutateChannels((data) => {

      data.channels["solo"] = { name: "Solo", url: "https://www.hulu.com/live" };
    });

    const after = getSourceFacts("solo");

    assert.deepEqual([ after.domain, after.hostname, after.subject ], [ "hulu.com", "www.hulu.com", { id: "hulu", kind: "signIn" } ], "the facts read the new address");
  });

  test("a catalog channel overridden onto a new domain reads the catalog's facts under its :predefined key, beside the override's own", async () => {

    // The catalog's AMC Thrillers is on Sling, so its domain, sign-in and tag each differ from the override's on a domain no builtin row knows.
    assert.equal(PREDEFINED_CHANNELS["amcthrillers"]?.url, "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z",
      "precondition: the catalog channel is on Sling");

    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://foreign.example.test/feed" };
    });

    const original = getSourceFacts("amcthrillers" + PREDEFINED_SUFFIX);
    const custom = getSourceFacts("amcthrillers");

    assert.deepEqual([ original.domain, original.subject, original.entry.tag ], [ "sling.com", { id: "sling", kind: "signIn" }, "sling" ],
      "the :predefined key reads the catalog channel's facts");
    assert.deepEqual([ custom.domain, custom.subject, custom.entry.tag ], [ "example.test", { domain: "example.test", kind: "site" }, "direct" ],
      "and the base key the override's own");
  });

  test("a :predefined key a group lists reads its address facts off the channel the key resolves to, none for a catalog variant, rather than its group's",
    async () => {

      /* The catalog's nbc-hulu is a variant on Hulu, overridden here at an address on a domain no builtin row knows, and a user channel naming it as its
       * canonical makes it a group's canonical, so the group lists its :predefined key built from the catalog variant. That key resolves to no channel, since
       * its catalog entry is a variant, so its address facts are empty, while the group's channel would read Hulu's domain and sign-in record.
       */
      const key = "nbc-hulu" + PREDEFINED_SUFFIX;

      assert.equal(PREDEFINED_CHANNELS["nbc-hulu"]?.canonicalKey, "nbc", "precondition: the catalog's nbc-hulu is a variant");

      await mutateChannels((data) => {

        data.channels["nbc-hulu"] = { url: "https://www.override-network.test/live" };
        data.channels["nbc-hulu-companion"] = { canonicalKey: "nbc-hulu", name: "Companion", url: "https://www.companion-network.test/live" };
      });

      assert.ok(getServiceGroup("nbc-hulu")?.variants.some((entry) => entry.key === key), "precondition: a group lists the :predefined key");
      assert.equal(getResolvedChannel(key), undefined, "precondition: the key resolves to no channel");

      const facts = getSourceFacts(key);

      assert.deepEqual([ facts.domain, facts.subject ], [ "", null ], "the key's address facts are those of no channel");
    });

  test("each entry a group lists is the entry of its source's facts, one object the group and the table hold", async () => {

    await writeSoloAndDuo();
    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://foreign.example.test/feed" };
    });

    for(const canonicalKey of [ "duo", "amcthrillers", "nbc" ]) {

      const group = getServiceGroup(canonicalKey);

      assert.ok(group, "precondition: " + canonicalKey + " has a group");

      for(const entry of group.variants) {

        assert.equal(getSourceFacts(entry.key).entry, entry, canonicalKey + ": the group's entry for " + entry.key + " is its facts' entry");
      }
    }
  });

  test("every key's icon reader answers the domain and the site icon of the address its own channel lookup reads, which its facts carry", async () => {

    // A catalog channel on tv.youtube.com, whose site row declares an icon other than youtube.com's, tells the channel's address apart from its registrable
    // domain read back as an address.
    const youtubeTv = PREDEFINED_CHANNELS["abc-yttv"]?.url ?? "";

    assert.equal(URL.parse(youtubeTv)?.hostname, "tv.youtube.com", "precondition: the catalog's abc-yttv is on tv.youtube.com");
    assert.notEqual(resolveSiteIcon(youtubeTv), resolveSiteIcon("https://" + extractDomain(youtubeTv) + "/"),
      "precondition: tv.youtube.com's icon differs from its registrable domain's");

    // User channels of every shape the table reads: a site of its own and one grouped with a variant on invented domains, a custom address over a catalog
    // channel, a catalog channel's address edited on its own domain, an address that does not parse, and a catalog variant overridden with a companion naming it
    // as its canonical.
    await writeSoloAndDuo();
    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://foreign.example.test/feed" };
      data.channels["abc"] = { url: "https://abc.com/edited-page" };
      data.channels["unparsed"] = { name: "Unparsed", url: "not an address" };
      data.channels["nbc-hulu"] = { url: "https://www.override-network.test/live" };
      data.channels["nbc-hulu-companion"] = { canonicalKey: "nbc-hulu", name: "Companion", url: "https://www.companion-network.test/live" };
    });

    assert.equal(getResolvedChannel("unparsed")?.url, "not an address", "precondition: the address that does not parse is held");

    const catalogKeys = Object.keys(PREDEFINED_CHANNELS);
    const keys = new Set([ ...Object.keys(getAllChannels()), ...catalogKeys, ...catalogKeys.map((key) => key + PREDEFINED_SUFFIX), "constructor",
      "no-channel-holds-this-key" ]);

    for(const key of Array.from(keys)) {

      for(const entry of getServiceGroup(key)?.variants ?? []) {

        keys.add(entry.key);
      }
    }

    // What a key's own channel lookup reads: the channel the key resolves to, or else the catalog's own entry under it, with its address's domain and site icon.
    const lookupOf = (key: string): { address: string; icon: { domain: string; iconUrl?: string } } => {

      const url = (getResolvedChannel(key) ?? (Object.hasOwn(PREDEFINED_CHANNELS, key) ? PREDEFINED_CHANNELS[key] : undefined))?.url;

      return { address: url ?? "", icon: { domain: url ? extractDomain(url) : "", iconUrl: url ? resolveSiteIcon(url) : undefined } };
    };

    const differing = Array.from(keys).filter((key) => {

      const { address, icon } = lookupOf(key);

      return !isDeepStrictEqual(resolveSourceIcon(key), icon) || (getSourceFacts(key).url !== address);
    });

    assert.ok(keys.has("abc-yttv") && keys.has("unparsed") && keys.has("nbc-hulu" + PREDEFINED_SUFFIX), "precondition: the keys hold each shape the row wrote");
    assert.deepEqual(differing, [], "every key's icon and facts' address match its own channel lookup");
  });
});
