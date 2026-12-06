/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelResolution.test.ts: Tests for the channel resolution primitives - classifyEntry, overlayDelta, resolveVariant, resolveStoredChannel, buildResolvedCanonicals.
 * The regressions beside them lock in that a canonical identity edit propagates to every resolved variant and that a predefined variant's identity inherits correctly
 * with no user data.
 *
 * These are the pure building blocks that power getMergedChannelMap and normalizeChannelDeltas. Unit-testing them in isolation verifies the algorithm without
 * relying on the full initialization pipeline (file store, service groups, config loading).
 */

import type { CanonicalChannel, ResolvedChannel, StoredChannel, StoredChannelMap, VariantChannel } from "../../types/index.ts";
import { buildResolvedCanonicals, classifyEntry, overlayDelta, resolveStoredChannel, resolveVariant } from "./channelResolution.ts";
import { describe, test } from "node:test";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import assert from "node:assert/strict";

describe("classifyEntry", () => {

  test("classifies a predefined canonical (no stored delta) as canonical", () => {

    const result = classifyEntry("abc", undefined);

    assert.equal(result.kind, "canonical");
  });

  test("classifies a predefined canonical with a user override as canonical with stored delta", () => {

    const stored = { name: "ABC Custom" } as StoredChannel;
    const result = classifyEntry("abc", stored);

    assert.equal(result.kind, "canonical");
  });

  test("classifies a predefined variant (canonicalKey declared in PREDEFINED_CHANNELS) as variant", () => {

    const result = classifyEntry("abc-hulu", undefined);

    // assert.equal narrows the discriminated union via its assertion-function signature, so result.canonicalKey is reachable below without a separate if guard.
    assert.equal(result.kind, "variant");
    assert.equal(result.canonicalKey, "abc");
  });

  test("classifies a user variant (canonicalKey declared in stored, no predefined) as variant", () => {

    const stored = { canonicalKey: "abc", channelSelector: "KABC", url: "https://stream.directv.com" } as StoredChannel;
    const result = classifyEntry("abc-kabc", stored);

    assert.equal(result.kind, "variant");
    assert.equal(result.canonicalKey, "abc");
  });

  test("classifies a user-only entry with no canonicalKey as standalone", () => {

    const stored = { name: "My Custom Channel", url: "https://example.com/live" } as StoredChannel;
    const result = classifyEntry("mychannel", stored);

    assert.equal(result.kind, "standalone");
  });

  test("user canonicalKey takes precedence over predefined canonicalKey when both declare one", () => {

    // A user override on a predefined variant key: the user's declared canonicalKey wins. This matches production semantics where user data has the highest
    // priority during classification.
    const stored = { canonicalKey: "abc" } as StoredChannel;
    const result = classifyEntry("abc-hulu", stored);

    assert.equal(result.kind, "variant");
    assert.equal(result.canonicalKey, "abc");
  });

  test("throws when neither predefined nor stored has the key", () => {

    // Precondition violation: the function's contract requires at least one source to carry the key. Callers iterate over the union of key sets, so this branch
    // is unreachable in production; the throw exists to surface a bug if a future caller drops the precondition.
    assert.throws(() => classifyEntry("nonexistent-key-that-does-not-exist", undefined), /exists in neither/);
  });
});

describe("overlayDelta", () => {

  test("returns a copy with the base's fields when the delta is empty", () => {

    const base = { name: "ABC", url: "https://abc.com/watch-live" } as ResolvedChannel;
    const result = overlayDelta(base, {});

    assert.deepEqual(result, base);
    assert.notEqual(result, base, "expected a fresh reference, not the base itself");
  });

  test("overlays defined delta fields onto the base", () => {

    const base = { name: "ABC", url: "https://abc.com" } as ResolvedChannel;
    const delta = { name: "ABC Custom" } as StoredChannel;
    const result = overlayDelta(base, delta);

    assert.equal(result.name, "ABC Custom");
    assert.equal(result.url, "https://abc.com");
  });

  test("null in a delta clears the field on the base", () => {

    const base = { name: "ABC", stationId: "12345", url: "https://abc.com" } as ResolvedChannel;
    const delta = { stationId: null } as StoredChannel;
    const result = overlayDelta(base, delta);

    assert.equal(result.name, "ABC");
    assert.equal(result.url, "https://abc.com");
    assert.equal("stationId" in result, false, "null delta should have removed stationId");
  });

  test("undefined in a delta inherits from the base", () => {

    const base = { name: "ABC", url: "https://abc.com" } as ResolvedChannel;
    const delta = { name: undefined } as StoredChannel;
    const result = overlayDelta(base, delta);

    assert.equal(result.name, "ABC");
  });

  test("non-delta fields (canonicalKey) on the stored entry pass through", () => {

    const base = { name: "ABC", url: "https://abc.com" } as ResolvedChannel;
    const delta = { canonicalKey: "abc", url: "https://hulu.com/live" } as StoredChannel;
    const result = overlayDelta(base, delta);

    assert.equal(result.canonicalKey, "abc");
    assert.equal(result.url, "https://hulu.com/live");
  });

  test("defensively copies tags so mutations to the result do not affect the base", () => {

    const base = { name: "ABC", tags: [ "Local", "News" ], url: "https://abc.com" } as ResolvedChannel;
    const result = overlayDelta(base, {});

    result.tags!.push("Mutated");
    assert.deepEqual(base.tags, [ "Local", "News" ], "base.tags should not have been affected by a push on the result");
  });

  test("delta tags replace base tags entirely (not merge)", () => {

    const base = { name: "ABC", tags: [ "Local", "News" ], url: "https://abc.com" } as ResolvedChannel;
    const delta = { tags: ["Sports"] } as StoredChannel;
    const result = overlayDelta(base, delta);

    assert.deepEqual(result.tags, ["Sports"]);
  });
});

describe("resolveVariant", () => {

  test("overlays the predefined variant's service fields onto the canonical", () => {

    const canonical = { name: "ABC", tags: ["Local"], url: "https://abc.com/watch-live" } as ResolvedChannel;
    const predefined = { canonicalKey: "abc", channelSelector: "ABC", url: "https://www.hulu.com/live" } as VariantChannel;
    const result = resolveVariant(canonical, predefined, undefined);

    assert.equal(result.name, "ABC", "identity inherits from canonical");
    assert.equal(result.url, "https://www.hulu.com/live", "service URL comes from variant");
    assert.equal(result.channelSelector, "ABC");
    assert.equal(result.canonicalKey, "abc");
    assert.deepEqual(result.tags, ["Local"], "tags inherit from canonical");
  });

  test("user stored delta overrides binding fields on the predefined variant", () => {

    /* A user stored delta overrides binding fields on a variant, but identity (such as stationId) from the delta is silently dropped: variant identity always
     * inherits from the canonical, and per-affiliate identity is expressed via the standalone classification path. We assert only the binding-override behavior
     * here; the per-affiliate identity path (the abc-kabc divergent-identity case) is exercised by the standalone-classification tests in the migration suite.
     */
    const canonical = { name: "ABC", url: "https://abc.com/watch-live" } as ResolvedChannel;
    const predefined = { canonicalKey: "abc", channelSelector: "ABC", url: "https://www.hulu.com/live" } as VariantChannel;
    const stored = { channelSelector: "ABC-CUSTOM" } as StoredChannel;
    const result = resolveVariant(canonical, predefined, stored);

    assert.equal(result.name, "ABC", "identity inherits from canonical");
    assert.equal(result.channelSelector, "ABC-CUSTOM", "stored binding override wins over predefined variant");
    assert.equal(result.url, "https://www.hulu.com/live", "predefined variant URL survives since stored did not override it");
  });
});

describe("resolveStoredChannel", () => {

  test("resolves a predefined-key stored entry as a delta against the predefined definition", () => {

    const stored = { name: "ABC Custom" } as StoredChannel;
    const result = resolveStoredChannel("abc", stored);
    const base = PREDEFINED_CHANNELS["abc"] as CanonicalChannel;

    assert.equal(result.name, "ABC Custom");
    assert.equal(result.url, base.url, "unoverridden fields inherit from predefined");
    assert.notEqual(result, base, "result is a fresh reference (so it compares !== to PREDEFINED_CHANNELS for isUserOverride)");
  });

  test("returns a defensive copy for a standalone user channel", () => {

    const stored = { name: "My Channel", tags: [ "Custom", "Test" ], url: "https://example.com" } as StoredChannel;
    const result = resolveStoredChannel("custom-channel-key", stored);

    assert.notEqual(result, stored);
    assert.notEqual(result.tags, (stored as { tags: string[] }).tags, "tags should be a defensive copy");
    assert.deepEqual(result, stored, "content should match");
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

describe("buildResolvedCanonicals", () => {

  test("resolves predefined canonicals without user overrides as the predefined reference itself", () => {

    const result = buildResolvedCanonicals({});

    assert.equal(result["abc"], PREDEFINED_CHANNELS["abc"], "without an override, the reference is preserved (so isUserOverride returns false)");
  });

  test("resolves a predefined canonical with a user override as a fresh object with overridden fields", () => {

    const stored: StoredChannelMap = { abc: { name: "ABC Custom" } };
    const result = buildResolvedCanonicals(stored);

    assert.equal(result["abc"]?.name, "ABC Custom");
    assert.notEqual(result["abc"], PREDEFINED_CHANNELS["abc"], "override should produce a fresh reference");
  });

  test("skips variants (they are resolved in Pass 2 by the caller)", () => {

    // A user variant's key should not appear in the resolved canonical map; it is a variant, not a canonical.
    const stored: StoredChannelMap = { "abc-kabc": { canonicalKey: "abc", channelSelector: "KABC", url: "https://stream.directv.com" } };
    const result = buildResolvedCanonicals(stored);

    assert.equal("abc-kabc" in result, false, "variant key should not land in the canonical map");
  });

  test("resolves a user standalone as a defensive copy", () => {

    const stored: StoredChannelMap = { mychannel: { name: "My Channel", url: "https://example.com" } };
    const result = buildResolvedCanonicals(stored);

    assert.deepEqual(result["mychannel"], stored["mychannel"]);
    assert.notEqual(result["mychannel"], stored["mychannel"], "defensive copy so mutations don't leak");
  });
});
