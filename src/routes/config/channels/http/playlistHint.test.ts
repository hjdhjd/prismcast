/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playlistHint.test.ts: Unit tests for the playlist-reload hint helpers. The module is the SSOT for which fields surface in the M3U playlist and for the prose
 * appended to user-facing messages when those fields change. Tests assert the M3U_FIELDS membership, the PLAYLIST_HINT literal, and the predicate helpers
 * (stored, delta, change). Locking these behaviors prevents an accidental field-list drift from silently suppressing the playlist-reload nudge after a real
 * mutation.
 */

import type { ChannelDelta, StoredChannel } from "../../../../types/index.ts";
import { M3U_FIELDS, playlistHintForChange, playlistHintForDelta, playlistHintForStored } from "./playlistHint.ts";
import { describe, test } from "node:test";
import { PLAYLIST_HINT } from "./playlistHint.shared.ts";
import assert from "node:assert/strict";
import { makeChannel } from "../../../../config/channels/userChannels.helpers.ts";

describe("M3U_FIELDS", () => {

  test("declares the expected playlist-affecting fields", () => {

    // The set is the canonical declaration of which fields surface in the generated M3U. Locking the membership prevents a silent expansion or contraction that
    // would change the playlist-reload nudge policy across the codebase.
    assert.deepEqual(
      [...M3U_FIELDS].toSorted(),
      [ "channelNumber", "guideTitle", "logoUrl", "name", "stationId", "tags", "tvgShift" ]
    );
  });
});

describe("PLAYLIST_HINT", () => {

  test("starts with a leading space so callers can concatenate directly", () => {

    // Boundary: the leading space lets callers do `message + PLAYLIST_HINT` without inserting a separator. Locking the leading whitespace catches an accidental
    // trim that would produce "...successfully.Reload..." in user-facing toasts.
    assert.equal(PLAYLIST_HINT[0], " ", "first character must be a space");
  });

  test("ends with a period (full sentence)", () => {

    assert.equal(PLAYLIST_HINT.at(-1), ".");
  });

  test("mentions reloading the playlist in Channels DVR", () => {

    assert.match(PLAYLIST_HINT, /Reload the playlist in Channels DVR/);
  });
});

describe("playlistHintForStored", () => {

  test("returns PLAYLIST_HINT when at least one M3U-affecting field is present", () => {

    const stored: StoredChannel = { name: "ABC Custom" };

    assert.equal(playlistHintForStored(stored), PLAYLIST_HINT);
  });

  test("returns PLAYLIST_HINT for each individual M3U-affecting field", () => {

    // We exercise every field in the SSOT list to lock the "any one is enough" semantics.
    for(const field of M3U_FIELDS) {

      const stored: Record<string, unknown> = { [field]: "value" };

      assert.equal(playlistHintForStored(stored as StoredChannel), PLAYLIST_HINT, "field " + field + " should trigger the hint");
    }
  });

  test("returns an empty string when no M3U-affecting fields are present", () => {

    // Channel-binding fields like url/channelSelector are not playlist-visible, so a stored entry containing only those should not trigger the hint.
    const stored: StoredChannel = { channelSelector: "ABC", url: "https://example.com" };

    assert.equal(playlistHintForStored(stored), "");
  });

  test("returns an empty string for undefined input (boundary)", () => {

    assert.equal(playlistHintForStored(undefined), "");
  });

  test("returns an empty string for an empty object", () => {

    assert.equal(playlistHintForStored({}), "");
  });

  test("returns the hint when a field is present even with a null value (clear semantics)", () => {

    // The presence check uses `field in stored`, not value-truthiness, so an explicit clear (null) still counts as a playlist-visible change.
    const stored: StoredChannel = { channelNumber: null };

    assert.equal(playlistHintForStored(stored), PLAYLIST_HINT, "presence-based check honors null-for-clear semantics");
  });
});

describe("playlistHintForDelta", () => {

  test("returns PLAYLIST_HINT when the delta touches at least one M3U-affecting field", () => {

    const delta: ChannelDelta = { name: "Renamed" };

    assert.equal(playlistHintForDelta(delta), PLAYLIST_HINT);
  });

  test("returns the hint for each individual M3U-affecting field in turn", () => {

    for(const field of M3U_FIELDS) {

      const delta: Record<string, unknown> = { [field]: "value" };

      assert.equal(playlistHintForDelta(delta as ChannelDelta), PLAYLIST_HINT, "field " + field + " should trigger the hint");
    }
  });

  test("returns an empty string when the delta touches only non-M3U fields", () => {

    const delta: ChannelDelta = { channelSelector: "ABC", url: "https://example.com" };

    assert.equal(playlistHintForDelta(delta), "");
  });

  test("returns an empty string for an empty delta", () => {

    assert.equal(playlistHintForDelta({}), "");
  });
});

describe("playlistHintForChange", () => {

  test("returns PLAYLIST_HINT for an add (no previous channel)", () => {

    // Boundary: a new channel is inherently a new M3U entry, so an add always triggers the hint regardless of which fields are populated.
    const next = makeChannel();

    assert.equal(playlistHintForChange(undefined, next), PLAYLIST_HINT);
  });

  test("returns PLAYLIST_HINT when name changes", () => {

    const previous = makeChannel({ name: "ABC" });
    const next = makeChannel({ name: "ABC Custom" });

    assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT);
  });

  test("returns the hint when channelNumber changes", () => {

    const previous = makeChannel({ channelNumber: 4 });
    const next = makeChannel({ channelNumber: 7 });

    assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT);
  });

  test("returns the hint when stationId changes", () => {

    const previous = makeChannel({ stationId: "12345" });
    const next = makeChannel({ stationId: "57342" });

    assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT);
  });

  test("returns the hint for each individual M3U-affecting field in turn", () => {

    /* Lock the "any field difference is enough" semantics across the SSOT. We toggle one field at a time so a regression where the iteration shrinks would
     * surface as a per-field failure. tags needs its own pair of values: it is the one array-valued field in the list, and the comparator reads it through the
     * effective-tags filter, so it takes vocabulary members rather than the scalar strings every other field uses.
     */
    const fieldValues: Partial<Record<(typeof M3U_FIELDS)[number], { after: string[]; before: string[] }>> = { tags: { after: ["Sports"], before: ["Local"] } };

    for(const field of M3U_FIELDS) {

      const values = fieldValues[field] ?? { after: "after", before: "before" };
      const previous = makeChannel({ [field]: values.before });
      const next = makeChannel({ [field]: values.after });

      assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT, "field " + field + " difference should trigger the hint");
    }
  });

  test("returns an empty string when no M3U-affecting field differs", () => {

    // Both snapshots share identity; only a non-M3U field (url) differs. The helper must report no playlist-visible change.
    const previous = makeChannel({ name: "ABC", url: "https://old.example.com" });
    const next = makeChannel({ name: "ABC", url: "https://new.example.com" });

    assert.equal(playlistHintForChange(previous, next), "");
  });

  test("returns an empty string when previous and next are identical (boundary)", () => {

    const channel = makeChannel({ name: "ABC", stationId: "12345" });

    assert.equal(playlistHintForChange(channel, channel), "");
  });

  test("uses strict !== so type-coerced equality is treated as a difference", () => {

    // The helper uses `previous[f] !== next[f]`, not loose comparison. A channelNumber stored as 4 versus "4" would be reported as different - lock that
    // contract since storage normalizes types and an accidental relaxation would mask a real channelNumber mismatch.
    const previous = makeChannel({ channelNumber: 4 });
    const next = makeChannel({ channelNumber: "4" as unknown as number });

    assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT, "type difference must be treated as a real change");
  });

  /* tags is compared by content the way the playlist renders it, not by array identity. The assertions below use members of the predefined vocabulary, because the
   * comparator reads effective tags - a fixture tag outside the active vocabulary filters to nothing and would silently invert what the assertion proves.
   */

  test("returns an empty string when the tag arrays hold the same tags in a different order", () => {

    // Every edit rebuilds the tags array, so identity comparison would report a change on every save. Ordering is not playlist-visible either: the comparison is
    // order-independent, so a reordered but equal set produces no hint.
    const previous = makeChannel({ tags: [ "Sports", "Local" ] });
    const next = makeChannel({ tags: [ "Local", "Sports" ] });

    assert.equal(playlistHintForChange(previous, next), "");
  });

  test("returns PLAYLIST_HINT when the tag content genuinely changes", () => {

    const previous = makeChannel({ tags: ["Local"] });
    const next = makeChannel({ tags: ["Sports"] });

    assert.equal(playlistHintForChange(previous, next), PLAYLIST_HINT);
  });

  test("returns an empty string when the difference is confined to tags outside the active vocabulary", () => {

    // Tags outside the vocabulary never reach the M3U, so swapping one for another changes nothing the playlist shows and must not nudge the user to reload.
    const previous = makeChannel({ tags: [ "Local", "NotAVocabularyTag" ] });
    const next = makeChannel({ tags: [ "Local", "AlsoNotAVocabularyTag" ] });

    assert.equal(playlistHintForChange(previous, next), "");
  });

  test("returns an empty string when absent tags become an empty array (boundary)", () => {

    // Neither shape renders anything in the playlist, so the two are equal for hint purposes - the effective-tags read maps an absent field to an empty list.
    const previous = makeChannel();
    const next = makeChannel({ tags: [] });

    assert.equal(playlistHintForChange(previous, next), "");
  });
});
