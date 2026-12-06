/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelIdentity.test.ts: Direct unit tests for pickIdentity (defensive copy + identity-only projection), a pure function over its argument, so it is unit-testable
 * without runtime initialization.
 */

import { describe, test } from "node:test";
import type { ResolvedChannel } from "../../types/index.ts";
import assert from "node:assert/strict";
import { pickIdentity } from "./channelIdentity.ts";

describe("pickIdentity", () => {

  /* The function copies the CHANNEL_IDENTITY_KEYS partition off a ResolvedChannel into a fresh object, defensively cloning the tags array so callers cannot
   * mutate the source. Used during variant resolution to strip canonical's binding while preserving identity.
   */

  test("copies the identity-only fields and drops binding fields", () => {

    const channel = {

      channelNumber: 7,
      channelSelector: "ABC",
      hdhrEnabled: true,
      logoUrl: "https://example.com/logo.png",
      name: "ABC",
      profile: "default",
      stationId: "12345",
      tags: ["Local"],
      tvgShift: 0,
      url: "https://example.com"
    } as ResolvedChannel;

    const identity = pickIdentity(channel);

    assert.equal(identity.name, "ABC", "name (identity) is copied");
    assert.equal(identity.channelNumber, 7, "channelNumber is copied");
    assert.equal(identity.stationId, "12345", "stationId is copied");
    assert.deepEqual(identity.tags, ["Local"]);
    assert.equal(identity.hdhrEnabled, true);
    assert.equal((identity as Record<string, unknown>)["url"], undefined, "url (binding) is NOT copied");
    assert.equal((identity as Record<string, unknown>)["channelSelector"], undefined, "channelSelector (binding) is NOT copied");
    assert.equal((identity as Record<string, unknown>)["profile"], undefined, "profile (binding) is NOT copied");
  });

  test("returns a fresh object", () => {

    const channel = { name: "ABC", url: "https://example.com" } as ResolvedChannel;
    const identity = pickIdentity(channel);

    assert.notEqual(identity, channel);
  });

  test("defensively copies tags so mutations on the result do not leak to the source", () => {

    /* Without the defensive copy via tags &&= identity.tags.slice(), the result would share a reference with the source, and downstream callers
     * mutating identity.tags (e.g., during variant overlay) would corrupt the canonical's tags array.
     */
    const original = [ "Local", "News" ];
    const channel = { name: "ABC", tags: original, url: "https://example.com" } as ResolvedChannel;
    const identity = pickIdentity(channel);

    identity.tags!.push("Mutated");
    assert.deepEqual(original, [ "Local", "News" ], "source tags array survives mutation on the result");
  });

  test("skips fields that are undefined on the source (does not write them as undefined)", () => {

    /* The for-loop continues on undefined values, so the result has no key for an absent identity field. We verify presence with the `in` operator, which is
     * sufficient here because the result is a plain object literal with no inherited enumerable identity keys, so `in` and an own-property check coincide.
     */
    const channel = { name: "ABC", url: "https://example.com" } as ResolvedChannel;
    const identity = pickIdentity(channel);

    assert.equal("name" in identity, true);
    assert.equal("channelNumber" in identity, false, "absent identity field is not written");
    assert.equal("stationId" in identity, false);
    assert.equal("tags" in identity, false);
  });

  test("returns an empty identity object when source has no identity fields at all", () => {

    /* A pure-binding source (e.g., a ResolvedChannel constructed from variant entries with no identity inheritance) yields an empty identity object.
     */
    const channel = { url: "https://example.com" } as ResolvedChannel;
    const identity = pickIdentity(channel);

    assert.deepEqual(identity, {});
  });

  test("preserves hdhrEnabled=false (the only non-default disable signal)", () => {

    /* hdhrEnabled has a sparse-storage convention where absent or true means enabled. The only way to disable is an explicit false. pickIdentity must preserve
     * the false value so it survives variant resolution intact.
     */
    const channel = { hdhrEnabled: false, name: "ABC", url: "https://example.com" } as ResolvedChannel;
    const identity = pickIdentity(channel);

    assert.equal(identity.hdhrEnabled, false);
  });
});
