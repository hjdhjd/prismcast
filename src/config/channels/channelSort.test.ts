/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSort.test.ts: Unit tests for sort-key computation in channelSort.ts - getChannelSortKey across the primary fields and the profile-field switch, plus
 * sortChannels including the null-name tiebreaker path, the key order of full ties and its one read of each entry, and the Sources field naming the head of the
 * rank while a tune tries that source last. The comparison sortChannels orders by lives in channelSort.shared.test.ts; service-group construction lives in
 * services.serviceGroups.test.ts; predicates and lookups live in services.test.ts.
 */

import type { ChannelSortField, ResolvedChannel, SortDirection } from "../../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getResolvedChannel, getSourceLabel, readTuneWalk, setServiceOrder } from "../services/services.ts";
import { getChannelSortKey, sortChannels } from "./channelSort.ts";
import { recordSourceFailure, resetSourceDemotion } from "../services/demotion.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import assert from "node:assert/strict";
import { makeChannel } from "./userChannels.helpers.ts";

// A channel and its key, the shape the table's listing holds.
interface SortEntry {

  readonly channel: ResolvedChannel;
  readonly key: string;
}

/**
 * Sorts entries through sortChannels and answers their keys in sort order.
 * @param entries - The entries to sort.
 * @param field - The sort field.
 * @param direction - The primary field's direction.
 * @returns The keys in sort order.
 */
function sortedKeys(entries: readonly SortEntry[], field: ChannelSortField, direction: SortDirection): string[] {

  return sortChannels(entries, { direction, field, read: (entry) => entry }).map(({ key }) => key);
}

describe("getChannelSortKey", () => {

  test("returns zero-padded channel number for channelNumber field", () => {

    const channel = makeChannel({ channelNumber: 7 });

    assert.equal(getChannelSortKey(channel, "test", "channelNumber"), "000007");
  });

  test("returns 'zzzzzz' for missing channelNumber so it sorts last in ascending order", () => {

    const channel = makeChannel({ channelNumber: undefined });

    assert.equal(getChannelSortKey(channel, "test", "channelNumber"), "zzzzzz");
  });

  test("returns the lowercased name for the name field", () => {

    const channel = makeChannel({ name: "ABC News" });

    assert.equal(getChannelSortKey(channel, "test", "name"), "abc news");
  });

  test("falls back to the key when name is missing", () => {

    const channel = makeChannel({ name: undefined });

    assert.equal(getChannelSortKey(channel, "abc-key", "name"), "abc-key");
  });

  test("returns lowercase channelSelector when set", () => {

    const channel = makeChannel({ channelSelector: "ESPN-HD" });

    assert.equal(getChannelSortKey(channel, "espn", "channelSelector"), "espn-hd");
  });

  test("returns empty string when channelSelector is absent", () => {

    const channel = makeChannel();

    assert.equal(getChannelSortKey(channel, "test", "channelSelector"), "");
  });

  test("returns padded stationId when set, 'zzzzzz' otherwise", () => {

    assert.equal(getChannelSortKey(makeChannel({ stationId: "12345" }), "test", "stationId"), "012345");
    assert.equal(getChannelSortKey(makeChannel(), "test", "stationId"), "zzzzzz");
  });

  test("returns key unchanged for the 'key' sort field (lowercased)", () => {

    assert.equal(getChannelSortKey(makeChannel(), "ESPN-Hulu", "key"), "espn-hulu");
  });

  test("returns '0' for hdhrEnabled when effectively true, '1' when false", () => {

    // The implementation uses getEffectiveHdhrEnabled which treats hdhrEnabled !== false as enabled.
    assert.equal(getChannelSortKey(makeChannel({ hdhrEnabled: true }), "test", "hdhrEnabled"), "0");
    assert.equal(getChannelSortKey(makeChannel({ hdhrEnabled: false }), "test", "hdhrEnabled"), "1");
  });
});

describe("sortChannels", () => {

  test("ascending name sort orders alphabetically", () => {

    const entries = [ { channel: makeChannel({ name: "Banana" }), key: "b" }, { channel: makeChannel({ name: "Apple" }), key: "a" } ];

    assert.deepEqual(sortedKeys(entries, "name", "asc"), [ "a", "b" ], "Apple sorts before Banana");
  });

  test("descending name sort reverses the order", () => {

    const entries = [ { channel: makeChannel({ name: "Apple" }), key: "a" }, { channel: makeChannel({ name: "Banana" }), key: "b" } ];

    assert.deepEqual(sortedKeys(entries, "name", "desc"), [ "b", "a" ]);
  });

  test("ties on the primary field break by ascending name regardless of direction", () => {

    // Both have channelNumber 5 - tie. Tiebreaker: name ascending. Even when direction is descending, the tiebreaker stays ascending.
    const entries = [ { channel: makeChannel({ channelNumber: 5, name: "ZZZ" }), key: "b" }, { channel: makeChannel({ channelNumber: 5, name: "AAA" }), key: "a" } ];

    assert.deepEqual(sortedKeys(entries, "channelNumber", "asc"), [ "a", "b" ], "AAA before ZZZ ascending");
    assert.deepEqual(sortedKeys(entries, "channelNumber", "desc"), [ "a", "b" ], "AAA still before ZZZ even when primary is descending");
  });

  test("orders the key in the requested direction across groups, the name ascending within each group whatever the direction", () => {

    const entries = [
      { channel: makeChannel({ channelNumber: 2, name: "Delta" }), key: "d" }, { channel: makeChannel({ channelNumber: 1, name: "Bravo" }), key: "b" },
      { channel: makeChannel({ channelNumber: 2, name: "Charlie" }), key: "c" }, { channel: makeChannel({ channelNumber: 1, name: "Alpha" }), key: "a" }
    ];

    assert.deepEqual(sortedKeys(entries, "channelNumber", "asc"), [ "a", "b", "c", "d" ]);
    assert.deepEqual(sortedKeys(entries, "channelNumber", "desc"), [ "c", "d", "a", "b" ]);
  });

  test("orders channels that tie on the sort value and the name by key, whatever order the input stands in and whatever the direction", () => {

    const entries = [ "twin-c", "twin-a", "twin-b" ].map((key) => ({ channel: makeChannel({ channelNumber: 5, name: "Twin" }), key }));

    for(const input of [ entries, entries.toReversed() ]) {

      for(const direction of [ "asc", "desc" ] as const) {

        assert.deepEqual(sortedKeys(input, "channelNumber", direction), [ "twin-a", "twin-b", "twin-c" ], "the keys order the full ties " + direction);
      }
    }
  });

  test("reads each entry's channel and key once, however many comparisons the sort makes, and leaves its input in place", () => {

    // Enough entries that a comparison sort compares each one several times, so a read per comparison would read an entry more than once.
    const entries = Array.from({ length: 12 }, (_, index) => ({ channel: makeChannel({ name: "Channel " + String(12 - index).padStart(2, "0") }),
      key: "key-" + String(index) }));
    const reads = new Map<string, number>();
    const sorted = sortChannels(entries, { direction: "asc", field: "name", read: (entry) => {

      reads.set(entry.key, (reads.get(entry.key) ?? 0) + 1);

      return entry;
    } });

    assert.equal(reads.size, entries.length, "every entry is read");
    assert.ok(Array.from(reads.values()).every((count) => count === 1), "and each one once");
    assert.deepEqual(sorted.map(({ key }) => key), entries.map(({ key }) => key).toReversed(), "the names order the entries");
    assert.equal(entries[0]?.key, "key-0", "the input keeps its order");
  });
});

describe("getChannelSortKey: profile field switch", () => {

  /* The profile branch has three sub-branches:
   *
   *   - explicit profile set -> profile name lowercased
   *   - auto-detect resolves to "default" -> empty string
   *   - auto-detect resolves to a non-default service -> "!" + label.lowercase
   *
   * The "!" prefix sorts auto-detected channels between explicit-profile channels and empty-profile channels in ascending order.
   */

  test("returns the profile name lowercased when an explicit profile is set", () => {

    const channel = makeChannel({ profile: "Hulu" });

    assert.equal(getChannelSortKey(channel, "test", "profile"), "hulu");
  });

  test("returns empty string when profile auto-detects to 'default' (no recognizable service URL)", () => {

    /* getProfileForChannel returns { profileName: "default" } for an unknown URL. The sort key collapses to empty string so these channels sort first in
     * ascending order.
     */
    const channel = makeChannel({ url: "https://example.test/" });

    assert.equal(getChannelSortKey(channel, "test", "profile"), "");
  });

  test("returns '!' prefixed label when profile auto-detects to a non-default service (URL resolves to a known service)", () => {

    /* getProfileForChannel returns a non-default profile for known URLs (e.g., hulu.com -> "hulu"). The sort key is "!" + serviceLabel.lowercase. The "!"
     * prefix sorts auto-detected entries between explicit profiles and empty profiles in ASCII order.
     */
    const channel = makeChannel({ url: "https://www.hulu.com/" });

    assert.equal(getChannelSortKey(channel, "test", "profile"), "!hulu", "auto-detected non-default profile gets ! prefix + lowercase label");
  });

  test("falls through to key-lowercase for unknown sort field (default branch)", () => {

    /* The switch's default branch returns key.toLowerCase(). This is the "unknown sort field" safety - in production VALID_SORT_FIELDS gates input, but the
     * switch's default exists for defense in depth.
     */
    const channel = makeChannel();

    assert.equal(getChannelSortKey(channel, "Test-Key", "unknown-field" as never), "test-key");
  });
});

describe("sortChannels: tiebreaker null-name path", () => {

  test("uses each entry's key when channel.name is undefined for the tiebreaker", () => {

    /* The tiebreaker reads `channel.name ?? key` so a channel with no name falls back to its key. Two channels both lacking name and tied on the primary
     * field sort by their keys ascending.
     */
    const a = makeChannel({ channelNumber: 5 });
    const b = makeChannel({ channelNumber: 5 });

    /* Both have name="Test" via makeChannel default. Override to undefined to trigger the null-fallback in the tiebreaker.
     */
    a.name = undefined;
    b.name = undefined;

    assert.deepEqual(sortedKeys([ { channel: b, key: "beta" }, { channel: a, key: "alpha" } ], "channelNumber", "asc"), [ "alpha", "beta" ],
      "tied on channelNumber, tiebreaker uses keys: 'alpha' < 'beta'");
  });

  test("falls back to key for whichever side has a null name (mixed null/non-null)", () => {

    /* One side has a name, the other doesn't. The tiebreaker compares the lowercased name on the side that has it against the key on the side that doesn't.
     */
    const a = makeChannel({ channelNumber: 5, name: "ZZZ" });
    const b = makeChannel({ channelNumber: 5 });

    b.name = undefined;

    /* a's name lowercased is "zzz"; b's fallback key is "alpha-key". "alpha-key" < "zzz", so a sorts after b.
     */
    assert.deepEqual(sortedKeys([ { channel: a, key: "test-a" }, { channel: b, key: "alpha-key" } ], "channelNumber", "asc"), [ "alpha-key", "test-a" ],
      "name='zzz' sorts after key='alpha-key' in the tiebreaker");
  });
});

describe("getChannelSortKey: the Sources field under a demoted head", () => {

  beforeEach(() => {

    buildServiceGroups(PREDEFINED_CHANNELS);
    setServiceOrder([ "direct", "hulu", "yttv" ]);
    resetSourceDemotion();
  });

  afterEach(() => {

    setServiceOrder([]);
    buildServiceGroups({});
    resetSourceDemotion();
  });

  test("names the head of the rank though it failed recently, so a sort never follows a transient state", () => {

    const channel = getResolvedChannel("cnn");

    assert.ok(channel, "precondition: the catalog holds cnn");
    recordSourceFailure({ channel, phrase: "did not find the channel", sourceKey: "cnn" });

    assert.equal(readTuneWalk("cnn").walk[0], "cnn-hulu", "precondition: a tune starts past the head");
    assert.equal(getChannelSortKey(channel, "cnn", "service"), getSourceLabel("cnn")?.toLowerCase(), "the key names the website, the head of the rank");
    assert.notEqual(getChannelSortKey(channel, "cnn", "service"), getSourceLabel("cnn-hulu")?.toLowerCase(), "rather than the source a tune tries first");
  });
});
