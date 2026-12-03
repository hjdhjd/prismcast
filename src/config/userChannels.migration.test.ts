/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.migration.test.ts: Tests for collectLegacyVariantStamps (the classifier behind the schemaVersion 2 migration, channelsMigrations[2]),
 * collectDuplicateVariants (the classifier behind the schemaVersion 4 migration, channelsMigrations[4], and again behind the schemaVersion 6 one), the apply of
 * the later steps, and end-to-end regression scenarios tying directly to user-reported bugs.
 *
 * The migration classifier prevents data loss from over-eager stamping. Tests here lock in the contract: stamp shape-compatible legacy
 * variants (safe to normalize as variants), leave user standalones alone (would lose per-variant identity if misclassified). Regression tests lock in
 * end-to-end guarantees: a hyphenated user standalone survives the migration untouched, and a canonical identity edit propagates to every resolved variant.
 */
import type { CanonicalChannel, ChannelSourceChoice, StoredChannelMap } from "../types/index.ts";
import { describe, test } from "node:test";
import { makeChannelsData, normalize } from "./userChannels.helpers.ts";
import type { ChannelsFileData } from "./userChannels.ts";
import type { MigrationNote } from "./persistence.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import { __internalForTests } from "./userChannels.ts";
import assert from "node:assert/strict";

const { buildResolvedCanonicals, channelsMigrations, classifyEntry, collectDuplicateVariants, collectLegacyVariantStamps, resolveVariant } = __internalForTests;

describe("collectLegacyVariantStamps", () => {

  test("stamps a legacy full-copy variant whose identity fields match the canonical", () => {

    // Pre-v1.9.1 variants stored all identity fields redundantly from the canonical. These are shape-compatible with a legitimate variant and should be stamped
    // with canonicalKey so the delta model can start normalizing them.
    const abc = PREDEFINED_CHANNELS["abc"] as CanonicalChannel;
    const channels: StoredChannelMap = {

      "abc-hulu": {

        channelSelector: "ABC",
        name: abc.name,
        tags: abc.tags?.slice(),
        url: "https://www.hulu.com/live"
      }
    };

    assert.deepEqual(collectLegacyVariantStamps(channels), ["abc-hulu"]);
  });

  test("refuses to stamp a user standalone whose identity differs from the canonical (the abc-kabc case)", () => {

    // jsfullam's local affiliates: key like abc-kabc with custom stationId/channelNumber. The prefix matches a predefined canonical (abc), but the stored identity
    // differs from the canonical's identity, so the schemaVersion 2 migration must treat this as a user standalone and leave it alone. Stamping would trigger the
    // delta normalizer to strip the custom identity - the exact failure mode that caused the original data loss.
    const channels: StoredChannelMap = {

      "abc-kabc": {

        channelNumber: 7,
        name: "ABC Los Angeles",
        stationId: "57342",
        url: "https://stream.directv.com"
      }
    };

    assert.deepEqual(collectLegacyVariantStamps(channels), [], "user standalone with custom identity must not be stamped");
  });

  test("refuses to stamp entries whose prefix does not match a predefined canonical", () => {

    const channels: StoredChannelMap = { "not-a-real-prefix": { name: "Whatever", url: "https://example.com" } };

    assert.deepEqual(collectLegacyVariantStamps(channels), []);
  });

  test("refuses to stamp entries with no hyphen in the key", () => {

    const channels: StoredChannelMap = { "mychannel": { name: "My Channel", url: "https://example.com" } };

    assert.deepEqual(collectLegacyVariantStamps(channels), []);
  });

  test("skips entries that already declare canonicalKey", () => {

    // An already-stamped entry is already on the new model; re-stamping is a no-op and we must not count it in the return.
    const channels: StoredChannelMap = { "abc-hulu": { canonicalKey: "abc", channelSelector: "ABC" } };

    assert.deepEqual(collectLegacyVariantStamps(channels), []);
  });

  test("stamps entries with no identity fields at all (shape-compatible by vacuous truth)", () => {

    // A variant that has only service-specific fields like URL and channelSelector is shape-compatible - there is no identity to disagree with the canonical.
    const channels: StoredChannelMap = {

      "abc-sling": { channelSelector: "ABC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" }
    };

    assert.deepEqual(collectLegacyVariantStamps(channels), ["abc-sling"]);
  });

  test("handles mixed batches correctly (stamps some, leaves others alone)", () => {

    const abc = PREDEFINED_CHANNELS["abc"] as CanonicalChannel;
    const channels: StoredChannelMap = {

      "abc-hulu": { channelSelector: "ABC", name: abc.name, url: "https://www.hulu.com/live" },
      "abc-kabc": { channelNumber: 7, name: "ABC Los Angeles", stationId: "57342", url: "https://stream.directv.com" },
      "abc-sling": { channelSelector: "ABC", url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" },
      "mychannel": { name: "My Channel", url: "https://example.com" }
    };
    const stamps = collectLegacyVariantStamps(channels).toSorted();

    assert.deepEqual(stamps, [ "abc-hulu", "abc-sling" ], "only the shape-compatible legacy variants should be stamped");
  });
});

describe("regression: canonical override propagates to predefined variants", () => {

  test("user override on abc canonical surfaces through resolving abc-hulu", () => {

    // Regression guard for canonical-override propagation: an identity edit on a canonical (name, tags, anything in CHANNEL_IDENTITY_KEYS) must surface in
    // every resolved variant of that canonical. The read path leaves identity off predefined variant entries and resolveVariant layers canonical -> predefined
    // -> user, so an override on "abc" propagates to every "abc-*" variant view that resolves through it.
    const storedInput: StoredChannelMap = { "abc": { name: "American Broadcasting Custom" } };

    const resolvedCanonicals = buildResolvedCanonicals(storedInput);
    const abc = resolvedCanonicals["abc"]!;
    const abcHuluPredefined = PREDEFINED_CHANNELS["abc-hulu"]!;
    const resolved = resolveVariant(abc, abcHuluPredefined, undefined);

    assert.equal(resolved.name, "American Broadcasting Custom", "canonical rename propagates to the variant");
    assert.equal(resolved.url, abcHuluPredefined.url, "variant's service URL stays unchanged");
    assert.equal(resolved.channelSelector, abcHuluPredefined.channelSelector, "variant's service selector stays unchanged");
  });

  test("canonical tag override propagates to all variants", () => {

    const storedInput: StoredChannelMap = { "abc": { tags: [ "Local", "MyCustom" ] } };

    const resolvedCanonicals = buildResolvedCanonicals(storedInput);
    const resolved = resolveVariant(resolvedCanonicals["abc"]!, PREDEFINED_CHANNELS["abc-hulu"], undefined);

    assert.deepEqual(resolved.tags, [ "Local", "MyCustom" ]);
  });
});

describe("regression: hyphenated user standalone survives the migration", () => {

  test("abc-kabc with divergent identity stays a standalone and resolves as-is", () => {

    // Full flow: user has stored a standalone entry whose key happens to collide with the variant-shaped pattern. The schemaVersion 2 migration must not stamp
    // canonicalKey. Subsequent normalization must treat the entry as a standalone (null-strip only, no base-matching). Resolution should carry identity verbatim.
    const storedInput: StoredChannelMap = {

      "abc-kabc": {

        channelNumber: 7,
        name: "ABC Los Angeles",
        stationId: "57342",
        url: "https://stream.directv.com"
      }
    };

    // Migration classifier must refuse to stamp.
    assert.deepEqual(collectLegacyVariantStamps(storedInput), []);

    // Normalization (treats as standalone) preserves all user fields. The resulting standalone is shaped like a CanonicalChannel since it carries identity.
    const normalized = normalize(storedInput);
    const entry = normalized["abc-kabc"] as CanonicalChannel;

    assert.equal(entry.name, "ABC Los Angeles");
    assert.equal(entry.stationId, "57342");
    assert.equal(entry.channelNumber, 7);
    assert.equal("canonicalKey" in entry, false, "no canonicalKey should have been added");

    // Classification and resolution treat it as a standalone.
    const classification = classifyEntry("abc-kabc", entry);

    assert.equal(classification.kind, "standalone");
  });
});

describe("regression: predefined variant identity inherits correctly with no user data", () => {

  test("abc-hulu (no overrides) resolves with ABC's identity and hulu's service fields", () => {

    // Predefined variants under the catalog flattener carry only service-specific fields. The read path must layer canonical identity onto them. This is the base
    // case that ensures routine predefined-variant resolution works.
    const abc = PREDEFINED_CHANNELS["abc"] as CanonicalChannel;
    const abcHulu = PREDEFINED_CHANNELS["abc-hulu"]!;

    // A canonical Channel becomes a ResolvedChannel by passing it through the resolver as both canonical and predefined positions; for this test we know the
    // flattener has already populated the canonical's identity, so we cast for the contract checks below.
    const resolvedCanonicals = buildResolvedCanonicals({ "abc": abc });
    const resolved = resolveVariant(resolvedCanonicals["abc"]!, abcHulu, undefined);

    assert.equal(resolved.name, "ABC", "identity inherits from canonical");
    assert.equal(resolved.canonicalKey, "abc");
    assert.equal(resolved.channelSelector, "ABC");
    assert.equal(resolved.url, "https://www.hulu.com/live");
    assert.deepEqual(resolved.tags, abc.tags, "tags inherit from canonical");
  });
});

describe("regression: redundant predefined override collapses to nothing", () => {

  test("user saves the predefined values unchanged - delta normalizer drops the entry entirely", () => {

    // If the user opens the edit form and saves without changing anything, the form submits the currently-displayed (resolved) values. The delta normalizer must
    // recognize every field matches the predefined and drop the entry, letting the predefined shine through unchanged.
    const abc = PREDEFINED_CHANNELS["abc"] as CanonicalChannel;
    const storedInput: StoredChannelMap = {

      "abc": {

        name: abc.name,
        tags: abc.tags?.slice(),
        url: abc.url
      }
    };
    const normalized = normalize(storedInput);

    assert.equal("abc" in normalized, false, "empty override collapses to no entry");
  });
});

describe("collectLegacyVariantStamps: post-isDeepStrictEqual array semantics", () => {

  /* Tag-array equality is structural and order-independent: collectLegacyVariantStamps wraps both sides through sortTags (the one tag order)
   * before isDeepStrictEqual at the comparison site. These tests assert the cases where authoring-order or case-only differences must (or must not) be treated as
   * shape-compatible for the migration's stamp decision.
   */

  test("stamps when stored tags differ only in authoring order from the canonical's tags", () => {

    /* The stored variant supplies tags equal to the canonical's (abc's ["Local"]). sortTags wraps both sides in the one tag order before the
     * deep-equal check, so tags matching the canonical are shape-compatible and the classifier stamps. Order-independence across a reordered multi-element
     * array is exercised separately in userChannels.normalization.test.ts.
     */
    const channels: StoredChannelMap = {

      "abc-hulu": {

        channelSelector: "ABC",
        // abc canonical's tags are ["Local"]. We supply the same single-element tags here to assert that tags equal to the canonical's are shape-compatible and stamp.
        tags: ["Local"],
        url: "https://www.hulu.com/live"
      }
    };

    assert.deepEqual(collectLegacyVariantStamps(channels), ["abc-hulu"], "stored tags equal to canonical tags is shape-compatible");
  });

  test("does not stamp when stored tags differ in case alone, which the one tag order sorts alike and the deep-equal check tells apart", () => {

    /* sortTags orders both sides in the one tag order, the English collation's. If the legacy stored entry capitalized differently than the canonical (e.g.,
     * "local" vs "Local"), the sort places both alike, but isDeepStrictEqual is case-sensitive on the final element values. The classifier should NOT stamp
     * here - the stored value is genuinely different from the canonical's, even if the sort order matches.
     */
    const channels: StoredChannelMap = {

      "abc-hulu": {

        channelSelector: "ABC",
        // canonical's "Local" is capitalized; this stored value uses lowercase.
        tags: ["local"],
        url: "https://www.hulu.com/live"
      }
    };

    /* Documented current behavior: case-different tags are NOT shape-compatible. sortTags normalizes only the order; the values themselves remain case-sensitive
     * for the deep-equal check. This distinction matters: stamping a variant whose tags differ in case would silently lose the user's casing on
     * normalization.
     */
    assert.deepEqual(collectLegacyVariantStamps(channels), [], "case-differing tags are not shape-compatible (stored value preserved as standalone)");
  });

  test("refuses to stamp when stored tags differ structurally from canonical (extra entry)", () => {

    /* The variant carries an additional tag the canonical doesn't have. Definite divergence; must NOT stamp.
     */
    const channels: StoredChannelMap = {

      "abc-hulu": {

        channelSelector: "ABC",
        tags: [ "Local", "Custom" ],
        url: "https://www.hulu.com/live"
      }
    };

    assert.deepEqual(collectLegacyVariantStamps(channels), []);
  });
});

describe("channelsMigrations.2 (apply): stamping loop body", () => {

  /* The migration iterates collectLegacyVariantStamps' return and writes canonicalKey onto each stamped entry. The previous tests confirm the classifier; this
   * test asserts the apply function's loop body - that the resulting in-memory data has canonicalKey on the stamped entries with the value derived from the key
   * prefix (substring before the first hyphen).
   */

  test("stamps canonicalKey on every classifier-approved entry", () => {

    /* Build a v1-shaped data object as the framework would pass in. The apply function mutates data.channels in place.
     */
    const data = {

      channelSources: {},
      channels: {

        "abc-hulu": { channelSelector: "ABC", url: "https://www.hulu.com/live" },
        "mychannel": { name: "My Channel", url: "https://example.com" }
      } as StoredChannelMap,
      legacySelections: {},
      migrationsApplied: [],
      schemaVersion: 1,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[2]?.apply(data);

    assert.equal((data.channels["abc-hulu"] as { canonicalKey?: string }).canonicalKey, "abc", "shape-compatible variant gets canonicalKey stamped");
    assert.equal("canonicalKey" in (data.channels["mychannel"] ?? {}), false, "user standalone is left alone");
  });

  test("is a no-op when the classifier returns no stamps", () => {

    /* No hyphenated keys -> classifier returns []. The apply function's loop body never runs and data is unchanged.
     */
    const data = {

      channelSources: {},
      channels: { "mychannel": { name: "My Channel", url: "https://example.com" } } as StoredChannelMap,
      legacySelections: {},
      migrationsApplied: [],
      schemaVersion: 1,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[2]?.apply(data);

    assert.equal("canonicalKey" in (data.channels["mychannel"] ?? {}), false);
  });
});

describe("channelsMigrations.3 (apply): foxcom -> foxone rename", () => {

  /* The v2 -> v3 migration handles three rename categories:
   *
   *   - legacySelections: "*-foxcom" -> "*-foxone"
   *   - legacySelections: special case "fox" -> "fox-foxone" (was "fox-site")
   *   - data.channels keys: "*-foxcom" -> "*-foxone"
   */

  test("renames foxcom service selections to foxone", () => {

    const data = {

      channelSources: {},
      channels: {} as StoredChannelMap,
      legacySelections: {

        abc: "abc-foxcom",
        nbc: "nbc-foxcom"
      } as Record<string, string>,
      migrationsApplied: [],
      schemaVersion: 2,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[3]?.apply(data);

    assert.equal(data.legacySelections["abc"], "abc-foxone", "abc-foxcom became abc-foxone");
    assert.equal(data.legacySelections["nbc"], "nbc-foxone", "nbc-foxcom became nbc-foxone");
  });

  test("special-cases fox-site -> fox-foxone (the v1.8.0 mis-keyed FoxOne variant)", () => {

    const data = {

      channelSources: {},
      channels: {} as StoredChannelMap,
      legacySelections: { fox: "fox-site" } as Record<string, string>,
      migrationsApplied: [],
      schemaVersion: 2,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[3]?.apply(data);

    assert.equal(data.legacySelections["fox"], "fox-foxone", "the fox-site -> fox-foxone special case fires");
  });

  test("renames foxcom channel keys to foxone", () => {

    const data = {

      channelSources: {},
      channels: {

        "abc-foxcom": { canonicalKey: "abc", channelSelector: "ABC", url: "https://example.com" }
      } as StoredChannelMap,
      legacySelections: {} as Record<string, string>,
      migrationsApplied: [],
      schemaVersion: 2,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[3]?.apply(data);

    assert.equal("abc-foxcom" in data.channels, false, "old key removed");
    assert.ok(data.channels["abc-foxone"], "new key written");
    assert.equal((data.channels["abc-foxone"] as { channelSelector?: string }).channelSelector, "ABC", "value preserved");
  });

  test("leaves non-foxcom keys and selections unchanged", () => {

    const data = {

      channelSources: {},
      channels: {

        "abc-hulu": { canonicalKey: "abc", channelSelector: "ABC", url: "https://hulu.com" }
      } as StoredChannelMap,
      legacySelections: { abc: "abc-hulu" } as Record<string, string>,
      migrationsApplied: [],
      schemaVersion: 2,
      tagRegistry: { deletedTags: [], tags: [] }
    };

    channelsMigrations[3]?.apply(data);

    assert.ok(data.channels["abc-hulu"], "non-foxcom key preserved");
    assert.equal(data.legacySelections["abc"], "abc-hulu", "non-foxcom selection preserved");
  });
});

describe("collectDuplicateVariants", () => {

  /* The classifier behind the schemaVersion 4 migration, channelsMigrations[4]: it reads a stored map against the catalog and answers what the migration removes. The
   * migration suite at the integration tier drives the same rules through a real file; these rows hold the classifier's own contract.
   */
  const COPY_URL = "https://example.test/copy";
  const OWN_URL = "https://example.test/own";

  test("answers nothing when no variant is stored, so the catalog alone holds no duplicate", () => {

    assert.deepEqual(collectDuplicateVariants({}), []);
  });

  test("answers each removal with the channel it belongs to and the key it duplicates, keeping the first of each tuning", () => {

    const channels: StoredChannelMap = {

      own: { name: "Own", url: OWN_URL },
      "own-a": { canonicalKey: "own", url: COPY_URL },
      "own-b": { canonicalKey: "own", url: COPY_URL },
      "own-c": { canonicalKey: "own", url: OWN_URL }
    };

    assert.deepEqual(collectDuplicateVariants(channels), [
      { canonicalKey: "own", kept: "own-a", removed: "own-b" },
      { canonicalKey: "own", kept: "own", removed: "own-c" }
    ]);
  });

  test("compares a stored override of a catalog variant as the catalog's binding underlies it", () => {

    // amcthrillers-yttv stores only a selector, so it resolves on the catalog's yttv URL, and a user key with that selector on another URL tunes elsewhere.
    const canonical = PREDEFINED_CHANNELS["amcthrillers"] as CanonicalChannel;
    const channels: StoredChannelMap = {

      "amcthrillers-custom": { canonicalKey: "amcthrillers", channelSelector: "Own Selector", url: canonical.url },
      "amcthrillers-yttv": { channelSelector: "Own Selector" }
    };

    assert.deepEqual(collectDuplicateVariants(channels), []);
  });

  test("leaves the stored map as it found it", () => {

    const channels: StoredChannelMap = {

      own: { name: "Own", url: OWN_URL },
      "own-a": { canonicalKey: "own", url: OWN_URL }
    };
    const before = structuredClone(channels);

    collectDuplicateVariants(channels);

    assert.deepEqual(channels, before);
  });
});

describe("channelsMigrations.4 (apply): duplicate removal", () => {

  const COPY_URL = "https://example.test/copy";
  const OWN_URL = "https://example.test/own";

  /**
   * Builds the envelope of a channel with two equal stored variants, the later one selected.
   * @returns The channels file data.
   */
  function makeSelectedCopy(): ChannelsFileData {

    return makeChannelsData({

      own: { name: "Own", url: OWN_URL },
      "own-a": { canonicalKey: "own", url: COPY_URL },
      "own-b": { canonicalKey: "own", url: COPY_URL }
    }, { legacySelections: { own: "own-b" }, schemaVersion: 3 });
  }

  test("removes the duplicate, moves the selection to the kept entry and writes one note", () => {

    const data = makeSelectedCopy();
    const notes: MigrationNote[] = [];

    channelsMigrations[4]?.apply(data, notes);

    assert.deepEqual(Object.keys(data.channels).toSorted(), [ "own", "own-a" ]);
    assert.deepEqual(data.legacySelections, { own: "own-a" });
    assert.deepEqual(notes, [{ level: "info", message: "Removed the duplicate channel variant 'own-b', which tunes exactly as 'own-a'." }]);
  });

  test("applies with no notes list", () => {

    const data = makeSelectedCopy();

    channelsMigrations[4]?.apply(data);

    assert.equal("own-b" in data.channels, false);
  });

  test("clears a selection whose kept entry is the canonical, because selecting the canonical is stored as no selection", () => {

    const data = makeChannelsData({

      own: { name: "Own", url: OWN_URL },
      "own-a": { canonicalKey: "own", url: OWN_URL }
    }, { legacySelections: { other: "other-a", own: "own-a" }, schemaVersion: 3 });

    channelsMigrations[4]?.apply(data);

    assert.deepEqual(data.legacySelections, { other: "other-a" }, "another channel's selection stands");
  });

  test("a second apply finds nothing left to remove", () => {

    const data = makeSelectedCopy();
    const notes: MigrationNote[] = [];

    channelsMigrations[4]?.apply(data);
    channelsMigrations[4]?.apply(data, notes);

    assert.deepEqual(notes, []);
    assert.deepEqual(data.legacySelections, { own: "own-a" });
  });
});

describe("channelsMigrations.5 (apply): the reset of every service selection", () => {

  test("empties the selections and writes one warning naming the count", () => {

    const data = makeChannelsData({}, { legacySelections: { abc: "abc-hulu", nbc: "nbc-yttv" }, schemaVersion: 4 });
    const notes: MigrationNote[] = [];

    channelsMigrations[5]?.apply(data, notes);

    assert.deepEqual(data.legacySelections, {});
    assert.deepEqual(data.channelSources, {}, "the reset names no source");
    assert.deepEqual(notes, [{ level: "warn",
      message: "The upgrade to channel sources reset the service choice of 2 channels. Set your service order on the Services tab." }]);
  });

  test("says channel in the singular for one", () => {

    const notes: MigrationNote[] = [];

    channelsMigrations[5]?.apply(makeChannelsData({}, { legacySelections: { abc: "abc-hulu" }, schemaVersion: 4 }), notes);

    assert.deepEqual(notes, [{ level: "warn",
      message: "The upgrade to channel sources reset the service choice of 1 channel. Set your service order on the Services tab." }]);
  });

  test("writes no line for a file with no selections", () => {

    const notes: MigrationNote[] = [];

    channelsMigrations[5]?.apply(makeChannelsData({}, { schemaVersion: 4 }), notes);

    assert.deepEqual(notes, []);
  });

  test("applies with no notes list", () => {

    const data = makeChannelsData({}, { legacySelections: { abc: "abc-hulu" }, schemaVersion: 4 });

    channelsMigrations[5]?.apply(data);

    assert.deepEqual(data.legacySelections, {});
  });
});

describe("channelsMigrations.6 (apply): the current builtin profile names", () => {

  const COPY_URL = "https://example.test/copy";
  const OWN_URL = "https://example.test/own";

  /**
   * Builds the envelope of a channel whose stored variants differ only by the former and the current name of one builtin, the later one named by the channel's choice.
   * @param choice - The channel's source choice.
   * @returns The channels file data.
   */
  function makeMergedPair(choice: ChannelSourceChoice): ChannelsFileData {

    return makeChannelsData({

      own: { name: "Own", url: OWN_URL },
      "own-a": { canonicalKey: "own", profile: "embeddedPlayer", url: COPY_URL },
      "own-b": { canonicalKey: "own", profile: "keyboardIframe", url: COPY_URL }
    }, { channelSources: { own: choice }, schemaVersion: 5 });
  }

  test("gives every stored profile its current name, on a user channel, a delta over a catalog channel and a variant", () => {

    const data = makeChannelsData({

      abc: { profile: "keyboardDynamic" },
      mine: { name: "Mine", profile: "fullscreenApi", url: OWN_URL },
      "mine-a": { canonicalKey: "mine", profile: "apiMultiVideo", url: COPY_URL },
      plain: { name: "Plain", profile: null, url: "https://example.test/plain" },
      saved: { name: "Saved", profile: "my-own", url: "https://example.test/saved" }
    }, { schemaVersion: 5 });

    channelsMigrations[6]?.apply(data);

    assert.deepEqual([ data.channels["abc"]?.profile, data.channels["mine"]?.profile, data.channels["mine-a"]?.profile ],
      [ "dynamic", "standard", "multiChannelTiles" ], "each former name takes the builtin's current name");
    assert.equal(data.channels["plain"]?.profile, null, "an explicit autodetect stays");
    assert.equal(data.channels["saved"]?.profile, "my-own", "and a custom profile's name stays");
  });

  test("gives a stored current builtin name the custom name, whichever custom profile holds it", () => {

    // A channel file written under the former names could name such a profile only as a custom one, which the profiles step names <name>-custom, or which
    // already holds that name when the step leaves the custom profile behind the builtin.
    const data = makeChannelsData({ mine: { name: "Mine", profile: "multiVideo", url: OWN_URL } }, { schemaVersion: 5 });

    channelsMigrations[6]?.apply(data);

    assert.equal(data.channels["mine"]?.profile, "multiVideo-custom");
  });

  test("removes the variant the merge leaves duplicated, moving the choice naming it to the variant that stays, with one note", () => {

    const data = makeMergedPair({ anchors: { "own-b": true }, first: ["own-b"] });
    const notes: MigrationNote[] = [];

    channelsMigrations[6]?.apply(data, notes);

    assert.deepEqual(Object.keys(data.channels).toSorted(), [ "own", "own-a" ], "the later of the equal variants goes");
    assert.deepEqual(data.channelSources, { own: { anchors: { "own-a": true }, first: ["own-a"] } }, "and its place and anchor pass to the one that stays");
    assert.deepEqual(notes, [{ level: "info", message: "Removed the duplicate channel variant 'own-b', which tunes exactly as 'own-a'." }]);
  });

  test("takes the removed variant out of a choice that already names the variant that stays", () => {

    const data = makeMergedPair({ anchors: { "own-a": false, "own-b": true }, first: [ "own-b", "own-a" ], off: ["own-b"] });

    channelsMigrations[6]?.apply(data);

    assert.deepEqual(data.channelSources, { own: { anchors: { "own-a": false }, first: ["own-a"] } }, "the kept variant keeps its own place and anchor");
  });

  test("moves the removed variant's place to the variant that stays in a field that does not name it, though another field does", () => {

    const data = makeMergedPair({ anchors: { "own-a": true }, first: ["own-b"] });

    channelsMigrations[6]?.apply(data);

    assert.deepEqual(data.channelSources, { own: { anchors: { "own-a": true }, first: ["own-a"] } }, "the first place passes beside the kept variant's own anchor");
  });

  test("keeps the variant that stays first and takes it out of the switched-off sources when the move would name it in each", () => {

    const data = makeMergedPair({ first: ["own-b"], off: ["own-a"] });

    channelsMigrations[6]?.apply(data);

    assert.deepEqual(data.channelSources, { own: { first: ["own-a"] } }, "the place the user gave that tuning wins over the switch");
  });

  test("keeps the anchor of the variant that stays when the removed variant holds one too", () => {

    const data = makeMergedPair({ anchors: { "own-a": true, "own-b": false } });

    channelsMigrations[6]?.apply(data);

    assert.deepEqual(data.channelSources, { own: { anchors: { "own-a": true } } }, "the removed variant's anchor leaves");
  });

  test("applies with no notes list", () => {

    const data = makeMergedPair({ first: ["own-b"] });

    channelsMigrations[6]?.apply(data);

    assert.equal("own-b" in data.channels, false);
  });
});
