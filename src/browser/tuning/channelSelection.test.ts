/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSelection.test.ts: Unit tests for the channel-selection coordinator's pure surface in channelSelection.ts. The module bundles distinct concerns:
 *
 *   1. The provider-module registry plus its lookup helpers (getProviderBySlug, getProviderByStrategy, getProviderSlugs, getProviderModuleInfo,
 *      getProviderDomainMap, getProviderGuideUrls, getCachedProviderChannels, clearChannelSelectionCaches). These are testable as pure data accessors against the
 *      registered provider modules - the registry is built at module evaluation time and is stable across tests.
 *
 *   2. The selectChannel coordinator and its companions resolveDirectUrl/invalidateDirectUrl. The bulk of selectChannel drives Puppeteer through provider-specific
 *      tuning strategies and is deferred to end-to-end testing. The unit tests here cover the no-op short-circuit branches, strategy "none" and missing channelSelector,
 *      and the pre-selection waits, each holding its window on the shared page wait and ending with the stream, over the general page double with the strategy stubbed.
 *
 * Strategy execute paths that drive Chrome (every provider's tune flow, category resolution against page DOM) are outside the unit-test scope and listed in the
 * deferred-coverage block at the bottom of this file.
 */

import type { ChannelSelectionConfig, ChannelStrategyEntry, ResolvedSiteProfile, SignIn } from "../../types/index.ts";
import { EvaluateAbortError, LOG, extractDomain, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import { SIGN_INS, getSignIn, getSignInForDomain } from "../../providers/registry.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearChannelSelectionCaches, getCachedProviderChannels, getProviderBySlug, getProviderByStrategy, getProviderDomainMap, getProviderForDomain,
  getProviderGuideUrls, getProviderModuleInfo, getProviderSlugs, getSessionRenewalProviders, invalidateDirectUrl, isDomainStreaming, isSignInInUse,
  needsSavedLoginApproval, resolveDirectUrl, selectChannel } from "./channelSelection.ts";
import { getPersistedWatchUrl, loadProviderLineups, persistProviderLineup } from "../../config/services/providerLineups.ts";
import { getServiceOrder, setServiceOrder } from "../../config/services/services.ts";
import { makeFakePage as makePageDouble, withTempDir } from "../../testing.helpers.ts";
import { makeRegistryEntry, makeSourceAttempt } from "../../streaming/registry.helpers.ts";
import { markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { HEALTH_TTL } from "../../config/services/health/healthRecords.ts";
import type { Page } from "puppeteer-core";
import { ProfilePickerError } from "../page/profilePicker.ts";
import type { StreamRegistryEntry } from "../../streaming/registry.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import { installChannelNameNormalizer } from "./shared.ts";
import { isChannelSelectionProfile } from "../../types/index.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { settleProviderLineupWrites } from "../../config/services/providerLineups.helpers.ts";
import { tileClickStrategy } from "./tileClick.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

/* makeProfile builds a ResolvedSiteProfile literal with all required fields populated. selectChannel only inspects channelSelection and channelSelector; the rest
 * are present to satisfy the interface. Tests override only the fields they care about.
 */

/* makeFakePage returns a minimal Page stub - selectChannel's no-op branches don't touch the page, but the function signature requires a Page reference. The cast
 * through unknown bypasses the Puppeteer Page interface.
 */
function makeFakePage(): Page {

  return {} as unknown as Page;
}

describe("getProviderBySlug", () => {

  test("returns the provider module for each registered slug", () => {

    // Iterating the slug list rather than hard-coding pairs keeps this test stable when providers are added or relabeled. The slug-to-slug round-trip is the
    // contract: if a slug is registered, the lookup must return a module whose slug matches.
    for(const slug of getProviderSlugs()) {

      const provider = getProviderBySlug(slug);

      assert.ok(provider, "provider exists for slug " + slug);
      assert.equal(provider.slug, slug, "returned module's slug matches the lookup");
    }
  });

  test("returns undefined for an unknown slug", () => {

    assert.equal(getProviderBySlug("never-registered"), undefined, "unknown slug -> undefined");
  });

  test("returns undefined for an empty slug", () => {

    // Boundary: an empty string is not a valid slug. The lookup falls through Array.find without matching.
    assert.equal(getProviderBySlug(""), undefined, "empty slug -> undefined");
  });
});

describe("getProviderByStrategy", () => {

  test("returns the provider module whose strategyName matches", () => {

    // Iterate the slug list, look up each module, then verify the round-trip from strategyName back to the same module.
    for(const slug of getProviderSlugs()) {

      const bySlug = getProviderBySlug(slug);

      assert.ok(bySlug, "slug lookup succeeded");

      const byStrategy = getProviderByStrategy(bySlug.strategyName);

      assert.equal(byStrategy?.slug, slug, "strategyName lookup returns the same provider");
    }
  });

  test("returns undefined for a generic strategy name (thumbnailRow is not a provider)", () => {

    // Negative test: thumbnailRow and tileClick are bare strategies registered alongside provider modules but not associated with a ProviderModule. The lookup
    // must report undefined so callers know to fall through.
    assert.equal(getProviderByStrategy("thumbnailRow"), undefined, "thumbnailRow is not a provider");
    assert.equal(getProviderByStrategy("tileClick"), undefined, "tileClick is not a provider");
  });

  test("returns undefined for an unknown strategy name", () => {

    assert.equal(getProviderByStrategy("never-registered-strategy"), undefined, "unknown strategy -> undefined");
  });
});

describe("the shared channel name normalizer's preparers", () => {

  test("every provider whose page code matches a channel by name prepares its pages with the shared normalizer", () => {

    // Each of these providers' page functions matches names through the global, and the suites that run those functions seed it themselves, so they stay green without
    // the declaration that installs it. This row reads that declaration.
    for(const slug of [ "directv", "hulu", "sling" ]) {

      assert.equal(getProviderBySlug(slug)?.strategy.prepare, installChannelNameNormalizer, slug + " prepares its pages with the normalizer");
    }
  });
});

describe("getProviderSlugs", () => {

  test("returns a non-empty array of unique slugs", () => {

    const slugs = getProviderSlugs();

    assert.ok(slugs.length > 0, "at least one provider registered");
    assert.equal(slugs.length, new Set(slugs).size, "every slug is unique");
  });

  test("includes the documented core providers (sanity check on the registry)", () => {

    // We assert a stable subset rather than an exact list so adding a provider does not break the test. The core providers below have been part of the registry
    // since the multi-provider system landed.
    const slugs = new Set(getProviderSlugs());

    for(const expected of [ "cox", "directv", "hbomax", "hulu", "sling", "spectrum", "xfinity", "yttv" ]) {

      assert.ok(slugs.has(expected), "registered slug includes " + expected);
    }
  });
});

/* The one statement of a sign-in record's service in use, read against the real service list and the real health store, which each row establishes on a clock of
 * its own so a verified mark can be aged past its expiry. Each row's stand-in record has an id of its own, so no mark from one row colors another, and a
 * name apart from its id, so a rule reading the name in the id's place admits none of them.
 */
describe("isSignInInUse", () => {

  let clock = new TestClock();
  let disposeHealthStore: () => Promise<void>;
  let originalEnabled: string[];

  /**
   * Builds a stand-in sign-in record, a bare record with no module naming it.
   * @param id - The record's id, which is also its domain's first label.
   * @returns The record.
   */
  function inUseRecord(id: string): SignIn {

    return { domain: id + ".test", id, name: "Stand-In Service", startPage: "https://www." + id + ".test/login" };
  }

  beforeEach(async () => {

    clock = new TestClock();
    disposeHealthStore = await useHealthStoreOnClock(clock);
    originalEnabled = getServiceOrder();
    setServiceOrder([]);
  });

  afterEach(async () => {

    setServiceOrder(originalEnabled);
    await disposeHealthStore();
  });

  test("with a service list set, admits the records whose ids the list names and leaves out every other, whatever its login state", () => {

    markSignInVerified({ id: "use-filtered-out", kind: "signIn" });
    setServiceOrder([ "use-admitted", "disneyplus" ]);

    assert.equal(isSignInInUse(inUseRecord("use-admitted")), true, "a record the list names is in use with no login state at all");
    assert.equal(isSignInInUse(inUseRecord("use-filtered-out")), false, "a verified record the list leaves out is not");

    setServiceOrder(["disneyplus"]);

    assert.equal(isSignInInUse(inUseRecord("use-admitted")), false, "and a list that leaves a record's id out leaves the record out");
    assert.equal(isSignInInUse(getSignIn("disneyplus") ?? inUseRecord("no-row")), true, "while a row the list names is in use as any record is");
  });

  test("with no list set, admits a record whose state is verified or flagged as needing login, and leaves out an unknown one", () => {

    markSignInVerified({ id: "use-verified", kind: "signIn" });
    markSignInNeedsLogin({ id: "use-flagged", kind: "signIn" });

    assert.equal(isSignInInUse(inUseRecord("use-verified")), true, "a verified record is in use");
    assert.equal(isSignInInUse(inUseRecord("use-flagged")), true, "a record flagged as needing login is in use");
    assert.equal(isSignInInUse(inUseRecord("use-unknown")), false, "a record with no recorded state is not");
  });

  test("with no list set, leaves out a record whose verified mark has expired, and keeps a flagged one past the same age", () => {

    markSignInVerified({ id: "use-expired", kind: "signIn" });
    markSignInNeedsLogin({ id: "use-flag-aged", kind: "signIn" });

    clock.advance(HEALTH_TTL - 1);

    assert.equal(isSignInInUse(inUseRecord("use-expired")), true, "a verified mark counts until its expiry");

    clock.advance(1);

    assert.equal(isSignInInUse(inUseRecord("use-expired")), false, "and not from its expiry on");
    assert.equal(isSignInInUse(inUseRecord("use-flag-aged")), true, "while a flag never ages out");
  });
});

/* The one statement of a stream on a registrable domain, read over the stream registry read its caller hands in: a page counts when its registrable domain
 * is the one asked about, so a page on a host under the domain counts and a page whose host alone would be read does not. Each stream is a registry entry, so
 * the rule reads its pages as the registry's page reader names them.
 */
describe("isDomainStreaming", () => {

  test("counts a stream whose page is on a host under the domain, and no other domain", () => {

    const reads = { getAllStreams: (): StreamRegistryEntry[] => [makeRegistryEntry({ url: "https://watch.stream-stand-in.test/live/1" })] };

    assert.equal(isDomainStreaming("stream-stand-in.test", reads), true, "the stream on a host under the domain counts for it");
    assert.equal(isDomainStreaming("stream-other.test", reads), false, "and for no other domain");
    assert.equal(isDomainStreaming("stream-stand-in.test", { getAllStreams: (): StreamRegistryEntry[] => [] }), false, "and no stream counts for none");
  });

  test("counts a stream on a registered provider's site for that provider's domain alone", () => {

    const sling = getProviderBySlug("sling");
    const hulu = getProviderBySlug("hulu");

    assert.ok(sling && hulu, "the sling and hulu providers are registered");

    const reads = { getAllStreams: (): StreamRegistryEntry[] => [makeRegistryEntry({ url: sling.guideUrl })] };

    assert.equal(isDomainStreaming(sling.signIn.domain, reads), true, "a stream on the provider's guide counts for its domain");
    assert.equal(isDomainStreaming(hulu.signIn.domain, reads), false, "and not for another record's domain");
  });

  test("counts an attempt tuning the service beside an established stream on another site, and not once the attempt settles", () => {

    const provider = getProviderBySlug("sling");

    assert.ok(provider, "the sling provider is registered");

    // The stream plays on another site while its record holds an attempt tuning the service, a page on the service's site the page reader names.
    const tuning = makeSourceAttempt({ key: "sling-source", url: provider.guideUrl });
    const reads = { getAllStreams: (): StreamRegistryEntry[] => [makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [tuning],
      url: "https://www.other-site.test/live" })] };

    assert.equal(isDomainStreaming(provider.signIn.domain, reads), true, "the attempt tuning the service counts for its domain");

    tuning.outcome = { excused: true, kind: "next", marks: false, phrase: "is at its stream limit", reason: "limit" };
    tuning.settledAt = 0;

    assert.equal(isDomainStreaming(provider.signIn.domain, reads), false, "and a settled attempt names no page, so the stream elsewhere does not count");
  });
});

describe("getProviderModuleInfo", () => {

  test("returns one entry per provider with slug, label, and domain populated", () => {

    const info = getProviderModuleInfo();

    assert.equal(info.length, getProviderSlugs().length, "one entry per provider");

    for(const entry of info) {

      assert.equal(typeof entry.slug, "string", "slug is a string");
      assert.equal(typeof entry.label, "string", "label is a string");
      assert.equal(typeof entry.domain, "string", "domain is a string");
      assert.ok(entry.slug.length > 0, "slug is non-empty");
      assert.ok(entry.label.length > 0, "label is non-empty");
      assert.ok(entry.domain.length > 0, "domain is non-empty");
    }
  });

  test("derives the domain from the provider's guide URL hostname", () => {

    // The contract is that domain matches the hostname of the corresponding provider's guideUrl. We verify by looking up the provider and comparing.
    for(const entry of getProviderModuleInfo()) {

      const provider = getProviderBySlug(entry.slug);

      assert.ok(provider, "provider lookup succeeded for " + entry.slug);

      const expectedHost = new URL(provider.guideUrl).hostname;

      assert.equal(entry.domain, expectedHost, "domain matches guideUrl hostname for " + entry.slug);
    }
  });
});

describe("getProviderDomainMap", () => {

  test("maps each provider's hostname to its slug", () => {

    const map = getProviderDomainMap();

    for(const slug of getProviderSlugs()) {

      const provider = getProviderBySlug(slug);

      assert.ok(provider, "provider lookup succeeded");

      const host = new URL(provider.guideUrl).hostname;

      assert.equal(map[host], slug, "hostname " + host + " maps to slug " + slug);
    }
  });

  test("the result has exactly one entry per provider (no duplicate hostnames)", () => {

    const map = getProviderDomainMap();

    assert.equal(Object.keys(map).length, getProviderSlugs().length, "one mapping per provider");
  });
});

describe("getProviderGuideUrls", () => {

  test("maps each slug to its registered guide URL", () => {

    const urls = getProviderGuideUrls();

    for(const slug of getProviderSlugs()) {

      const provider = getProviderBySlug(slug);

      assert.ok(provider, "provider lookup succeeded");
      assert.equal(urls[slug], provider.guideUrl, "guide URL matches for slug " + slug);
    }
  });

  test("returns one entry per provider", () => {

    assert.equal(Object.keys(getProviderGuideUrls()).length, getProviderSlugs().length, "one URL per provider");
  });
});

describe("getProviderForDomain", () => {

  test("returns the provider whose guide lives on the given domain", () => {

    // sling.com is the registrable domain of the sling provider's guide URL (watch.sling.com/...). extractDomain collapses the "watch." subdomain, so the lookup
    // must return the sling provider.
    assert.equal(getProviderForDomain("sling.com")?.slug, "sling", "sling.com maps to the sling provider");
  });

  test("returns undefined when no registered provider's guide lives on the domain, a row's record's domain included", () => {

    // A domain no record holds matches no provider, and so does the domain of a record the sign-in rows table declares, which no module names.
    assert.equal(getProviderForDomain("no-such-provider.example"), undefined, "an unregistered domain matches no provider");
    assert.equal(getSignInForDomain("disneyplus.com")?.id, "disneyplus", "precondition: a row's record holds disneyplus.com");
    assert.equal(getProviderForDomain("disneyplus.com"), undefined, "and its domain matches no provider, since no module names that record");
  });

  test("answers each provider for its own domain, the module naming the record the registry holds that domain under", () => {

    // Property check across the whole registry: for each provider, look up by its own guide-URL domain. The answer must be that provider, and it must be the
    // module naming the record the registry's index of records by domain answers, so the lookup reads that one index rather than an index of its own.
    for(const slug of getProviderSlugs()) {

      const provider = getProviderBySlug(slug);

      assert.ok(provider, "provider lookup succeeded for " + slug);

      const domain = extractDomain(provider.guideUrl);

      assert.equal(getProviderForDomain(domain), provider, "domain " + domain + " answers provider " + slug);
      assert.equal(getSignInForDomain(domain), provider.signIn, "and the registry holds that domain under the record the provider names");
    }
  });

  test("returns undefined for the empty-string domain (no provider guide is domain-less)", () => {

    // Boundary: the empty string is not the registrable domain of any provider guide URL, so it matches nothing.
    assert.equal(getProviderForDomain(""), undefined, "empty domain -> no provider");
  });
});

describe("getCachedProviderChannels", () => {

  test("returns an array (possibly empty) of cached channel groups", () => {

    // The cache is populated by tune flows and precaching - in a unit-test environment we expect either zero entries (no provider has cached) or a small number
    // from previous test runs in the same process. The contract is that the function does not throw and the result is iterable.
    const cached = getCachedProviderChannels();

    assert.ok(Array.isArray(cached), "result is an array");
  });

  test("each entry has hostname and entries fields when present", () => {

    // Boundary: when an entry exists, it must have the documented shape. Even with no entries this test passes; with entries the shape is locked.
    for(const group of getCachedProviderChannels()) {

      assert.equal(typeof group.hostname, "string", "hostname is a string");
      assert.ok(Array.isArray(group.entries), "entries is an array");

      for(const entry of group.entries) {

        assert.equal(typeof entry.label, "string", "entry label is a string");
        assert.equal(typeof entry.value, "string", "entry value is a string");
      }
    }
  });
});

describe("clearChannelSelectionCaches", () => {

  test("does not throw when called against the registry with no populated caches", () => {

    // Negative test: clearChannelSelectionCaches iterates every strategy's optional clearCache hook. Even when no caches are populated, the call must be a clean
    // no-op. We exercise the iteration to lock the contract that the optional-chain handles strategies without clearCache.
    assert.doesNotThrow(() => {

      clearChannelSelectionCaches();
    }, "clearing empty caches must not throw");
  });

  test("tolerates multiple back-to-back invocations", () => {

    // Boundary: browser/chrome/browserAdapter.ts calls this from relinquishBrowserReadiness, which the adapter's disconnect handler invokes, and from the browser
    // restart, so it may be called multiple times back to back. Each call must succeed independently.
    for(let i = 0; i < 3; i++) {

      assert.doesNotThrow(() => {

        clearChannelSelectionCaches();
      }, "iteration " + String(i + 1));
    }
  });
});

describe("isChannelSelectionProfile (re-checked here since selectChannel relies on it)", () => {

  test("returns false when channelSelector is null", () => {

    assert.equal(isChannelSelectionProfile(makeProfile({ channelSelector: null })), false, "null selector -> not a selection profile");
  });

  test("returns false when channelSelector is the empty string", () => {

    // Boundary: empty string is rejected the same way null is, mirroring the original truthiness check.
    assert.equal(isChannelSelectionProfile(makeProfile({ channelSelector: "" })), false, "empty string selector -> not a selection profile");
  });

  test("returns true when channelSelector is a non-empty string", () => {

    assert.equal(isChannelSelectionProfile(makeProfile({ channelSelector: "ESPN" })), true, "non-empty selector -> is a selection profile");
  });
});

describe("selectChannel", () => {

  test("returns success immediately when the strategy is 'none' (single-channel sites)", async () => {

    // Happy path 1: the no-op short-circuit. Strategy "none" means there is nothing to select - the caller already navigated to the right page.
    const result = await selectChannel(makeFakePage(), makeProfile({ channelSelection: { strategy: "none" }, channelSelector: "anything" }));

    assert.deepEqual(result, { success: true }, "strategy 'none' returns immediate success");
  });

  test("returns success immediately when channelSelector is null (no target to select)", async () => {

    // Happy path 2: even when a strategy is configured, missing a channelSelector means the caller is not routing to a specific channel. The coordinator
    // short-circuits to success without dispatching to the strategy. Mirrors the !isChannelSelectionProfile path.
    const result = await selectChannel(makeFakePage(), makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: null }));

    assert.deepEqual(result, { success: true }, "missing channelSelector returns immediate success");
  });

  test("returns success immediately when channelSelector is the empty string", async () => {

    // Boundary: empty string is treated as missing by isChannelSelectionProfile and produces the same short-circuit.
    const result = await selectChannel(makeFakePage(), makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: "" }));

    assert.deepEqual(result, { success: true }, "empty channelSelector returns immediate success");
  });
});

describe("resolveDirectUrl", () => {

  test("returns null when the profile has no channelSelector (nothing to resolve)", async () => {

    // Negative test: without a channelSelector there is no identity to look up. The coordinator must return null without calling into any strategy.
    const result = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: null }), makeFakePage());

    assert.equal(result, null, "no selector -> null");
  });

  test("returns null when the profile has empty-string channelSelector", async () => {

    // The check is `if(!channelSelector)` which rejects both null and empty. We lock the contract for the empty-string case.
    const result = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: "" }), makeFakePage());

    assert.equal(result, null, "empty selector -> null");
  });

  test("returns null when the strategy is 'none' (no resolver registered)", async () => {

    // The "none" strategy is not in the strategies registry under that key (only providers contribute to the registry). The optional-chain access returns null.
    const result = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "none" }, channelSelector: "anything" }), makeFakePage());

    assert.equal(result, null, "no strategy entry -> null");
  });
});

describe("invalidateDirectUrl", () => {

  test("returns silently when the profile has no channelSelector (no-op)", () => {

    // Mirrors resolveDirectUrl's null-channelSelector guard. Locks the contract that callers can pass any profile without precondition checks. The cause is a
    // generic failure - one the policy would treat as evidence - so the guard is shown to short-circuit ahead of the retention decision.
    assert.doesNotThrow(() => {

      invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: null }), new Error("tune failed"));
    }, "no selector -> no-op");
  });

  test("returns silently when the profile has empty-string channelSelector", () => {

    assert.doesNotThrow(() => {

      invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "guideGrid" }, channelSelector: "" }), new Error("tune failed"));
    }, "empty selector -> no-op");
  });

  test("returns silently for the 'none' strategy", () => {

    // The strategy is not in the registry under key "none" so the optional-chain access produces undefined - the call is a clean no-op.
    assert.doesNotThrow(() => {

      invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "none" }, channelSelector: "anything" }), new Error("tune failed"));
    }, "none strategy -> no-op");
  });
});

/* The retention policy decides whether a tune failure is evidence against the cached watch URL. The cases below drive it through a profile naming a registered
 * strategy and observe the dispatch on that strategy's own invalidator, which is the decision's only visible effect. HBO is incidental: it is simply a
 * registered provider that publishes an invalidateDirectUrl hook.
 */
describe("invalidateDirectUrl retention policy", () => {

  /* Resolves the registered HBO strategy entry - the exact object the coordinator dispatches through for an hboGrid profile, so instrumenting it observes the
   * real decision rather than a stand-in. The assertion establishes the hook is present; the cast then expresses that checked fact for t.mock.method, which
   * requires a method the type system knows is there. node:test restores the method when the case ends, which is what makes instrumenting the shared provider
   * object safe.
   */
  function hboStrategy(): Required<Pick<ChannelStrategyEntry, "invalidateDirectUrl">> {

    const strategy = getProviderBySlug("hbomax")?.strategy;

    assert.ok(strategy?.invalidateDirectUrl, "the HBO strategy publishes an invalidateDirectUrl hook");

    return strategy as Required<Pick<ChannelStrategyEntry, "invalidateDirectUrl">>;
  }

  // A profile whose strategy name routes to the HBO entry, carrying the channelSelector the provider would evict by.
  function hboProfile(): ResolvedSiteProfile {

    return makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" });
  }

  test("dispatches to the provider's invalidator for a generic tune failure", (t) => {

    // A failure that reached a verdict on the page it navigated to - the video never appeared - is evidence the cached URL is wrong, so the entry goes.
    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });

    invalidateDirectUrl(hboProfile(), new Error("Waiting for selector `video` failed: timeout 30000ms exceeded"));

    assert.equal(invalidate.mock.calls.length, 1, "a genuine tune failure evicts");
    assert.equal(invalidate.mock.calls[0]?.arguments[0], "HBO", "the provider is told which channel's entry to drop");
  });

  test("retains the cached URL when the frame was detached", (t) => {

    // The incident shape: the page died under the tune, which says nothing about the URL. Evicting here forces every later tune through guide navigation.
    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });

    invalidateDirectUrl(hboProfile(), new Error("Attempted to use detached Frame '5D2393C3BF7A9BFEAB6C38D638EA01D8'"));

    assert.equal(invalidate.mock.calls.length, 0, "a dead frame is not evidence against the URL");
  });

  test("retains the cached URL when the execution context was destroyed", (t) => {

    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });

    invalidateDirectUrl(hboProfile(), new Error("Execution context was destroyed, most likely because of a navigation"));

    assert.equal(invalidate.mock.calls.length, 0, "a torn-down context is not evidence against the URL");
  });

  test("retains the cached URL when the stream was cancelled mid-tune", (t) => {

    // An EvaluateAbortError means this stream was terminated while the tune ran. The tune reached no verdict at all, so the entry survives for the next stream.
    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });

    invalidateDirectUrl(hboProfile(), new EvaluateAbortError());

    assert.equal(invalidate.mock.calls.length, 0, "the stream's own cancellation is not evidence against the URL");
  });

  test("retains the cached URL when the stream's own signal ended a wait mid-tune", (t) => {

    // A stream is stopped with no reason, so a wait its signal ends rejects with the platform's AbortError, and that wait reached no verdict about the URL either.
    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });
    const stream = new AbortController();

    stream.abort();

    assert.equal(invalidateDirectUrl(hboProfile(), stream.signal.reason), false, "the coordinator reports the retention");
    assert.equal(invalidate.mock.calls.length, 0, "a wait the stream ended is not evidence against the URL");
  });

  test("retains the cached URL when a profile selection screen stopped the tune", (t) => {

    // The screen stands in front of every address on the site, the cached watch URL included, so a tune it stopped reached no verdict about that URL.
    const strategy = hboStrategy();
    const invalidate = t.mock.method(strategy, "invalidateDirectUrl", () => { /* Captured via the mock. */ });

    assert.equal(invalidateDirectUrl(hboProfile(), new ProfilePickerError("The profile screen stayed open.")), false, "the coordinator reports the retention");
    assert.equal(invalidate.mock.calls.length, 0, "a profile screen is not evidence against the URL");
  });
});

describe("exportDurableLineup registration", () => {

  test("only the providers with a session-independent watch address publish the hook", () => {

    /* The structural guarantee behind the whole persisted fallback: a provider that tunes by interacting with its own guide has no address worth carrying across
     * a restart, so it publishes no hook and its persisted slice can only ever hold channel identities. That is what makes the coordinator's fallback inert for
     * those providers rather than conditionally skipped - there is nothing in the store for it to find.
     */
    const exporters = getProviderSlugs().filter((slug) => getProviderBySlug(slug)?.exportDurableLineup !== undefined).sort();

    assert.deepEqual(exporters, [ "discovery", "hbomax", "spectrum", "yttv" ], "the page-independent providers are the only ones that export a durable lineup");
  });

  test("every published hook reports nothing while its cache is cold", () => {

    // A hook that answered with an empty array on a cold cache would look to the recorder like a statement that the provider carries no channels. Null is the
    // only answer the state supports before a walk has happened, and the store's own empty-array guard is what would otherwise have to catch the mistake.
    clearChannelSelectionCaches();

    for(const slug of [ "discovery", "hbomax", "spectrum", "yttv" ]) {

      assert.equal(getProviderBySlug(slug)?.exportDurableLineup?.(), null, slug + " exports nothing before its cache is filled");
    }
  });
});

describe("sessionRenewal registration", () => {

  test("only the providers whose short-lived sign-in their site renews from an open page declare session renewal, and the scheduler's reader returns them", () => {

    /* The scheduler opens a provider's site on a timer only for a provider that declares the capability, so a declaration on the wrong provider would open its
     * site around the clock, and a missing one would let a short-lived session lapse. The census reads the declarations off the registry directly, and the reader
     * the scheduler arms from has to return exactly that set.
     */
    const declaring = getProviderSlugs().filter((slug) => getProviderBySlug(slug)?.signIn.renewal !== undefined).sort();

    assert.deepEqual(declaring, ["fios"], "Fios TV is the one provider that declares session renewal");
    assert.deepEqual(getSessionRenewalProviders().map((provider) => provider.slug).sort(), declaring,
      "and the scheduler's reader returns exactly the declaring providers");
  });
});

describe("automaticLogin registration", () => {

  test("exactly the sign-in records PrismCast can log in to automatically declare a route, each with the route its sign-in pages need", () => {

    /* The declaration is the offer: a record declaring a route can have its automatic login turned on, a provider's folder record or a row alike, and the route
     * that asks Chrome makes Chrome's saved-login approval a need while it is on. A route on the wrong record offers a login no run has proved, and a wrong
     * value seeds the approval for a service that never asks Chrome or withholds it from one that does.
     */
    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, route }) => (route === undefined) ? [] : [[ id, route ] as const]));

    assert.deepEqual(declared, { cox: "chromeFill", directv: "askChrome", disneyplus: "askChrome", hbomax: "chromeFill", hulu: "askChrome",
      paramountplus: "chromeFill", sling: "chromeFill", xfinity: "askChrome" }, "the offered records declare their routes and no other record declares one");
  });

  test("Hulu alone among the sign-in records offering a route declares a page partway through its login that needs a person, its emailed-code page", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, route, wall }) => ((route === undefined) || (wall?.askPages === undefined)) ? [] :
      [[ id, wall.askPages ] as const]));

    assert.deepEqual(declared, { hulu: [{ ask: "oneTimeCode", page: "auth.hulu.com/web/login/enter-passcode" }] }, "Hulu's code page, and no other offering record's");
  });

  test("Xfinity alone among the sign-in records declares a keep-signed-in box for its automatic login to tick", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, steps }) => (steps?.remember === undefined) ? [] : [[ id, steps.remember ] as const]));

    assert.deepEqual(declared, { xfinity: "input[name=\"rm\"]" }, "Xfinity's box named rm, and no other record's");
  });

  test("Xfinity alone among the sign-in records declares the answer its automatic login waits for, its page's DRM session call", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, settled }) => (settled === undefined) ? [] : [[ id, settled ] as const]));

    assert.deepEqual(declared, { xfinity: { host: "xtvapi.cloudtv.comcast.net", path: "/partner/drm/create-session/" } },
      "Xfinity's DRM session call at its host and path, and no other record's");
  });

  test("the sign-in records declaring the agree control of a terms prompt over their pages each declare their own, and no other record declares one", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, steps }) => (steps?.agree === undefined) ? [] : [[ id, steps.agree ] as const]));

    assert.deepEqual(declared, { discovery: "div[role=\"alertdialog\"][data-testid=\"consent-modal-dialog\"] button[data-testid=\"consent-modal-button-0\"]",
      hbomax: "#modal-test-id-consent-modal button" }, "Discovery Networks' and HBO Max's Agree buttons, and no other record's");
  });

  test("Hulu alone among the sign-in records declares the close control of a popup over its sign-in", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, steps }) => (steps?.close === undefined) ? [] : [[ id, steps.close ] as const]));

    assert.deepEqual(declared, { hulu: "#exit-intent-modal button.modal--close" }, "Hulu's bundle advertisement's close button, and no other record's");
  });

  test("Disney+ alone among the sign-in records declares a sign-in choice, its control choosing the password over an emailed link", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, steps }) => (steps?.choice === undefined) ? [] : [[ id, steps.choice ] as const]));

    assert.deepEqual(declared, { disneyplus: "[data-testid=\"passwordless-login-with-pwd-btn\"]" }, "Disney+'s choice of the password, and no other record's");
  });

  test("Sling TV alone among the sign-in records declares signed-out markers", () => {

    const declared = Object.fromEntries(SIGN_INS.flatMap(({ id, signedOutMarkers }) => (signedOutMarkers === undefined) ? [] : [[ id, signedOutMarkers ] as const]));

    assert.deepEqual(declared, { sling: ["div.icon-style.profile"] }, "Sling TV's generic profile icon, and no other record's");
  });
});

/* The one statement of when Chrome's saved-login approval is needed, read against the running setting. Each row sets the setting itself and the suite restores
 * the default after it, and the health row runs on a store of its own so a mark on a real provider's domain colors nothing else.
 */
describe("needsSavedLoginApproval", () => {

  afterEach(() => {

    CONFIG.channels.automaticLoginServices = [];
  });

  test("is not needed while automatic login is off for every service", () => {

    assert.deepEqual(CONFIG.channels.automaticLoginServices, [], "precondition: the default turns automatic login off for every service");
    assert.equal(needsSavedLoginApproval(), false);
  });

  test("is needed while any service whose route asks Chrome has its automatic login on, a row's as a provider's", () => {

    for(const id of [ "directv", "disneyplus", "hulu", "xfinity" ]) {

      CONFIG.channels.automaticLoginServices = [id];

      assert.equal(needsSavedLoginApproval(), true, id + " asks Chrome, so its automatic login needs the approval");
    }

    CONFIG.channels.automaticLoginServices = [ "cox", "hulu" ];

    assert.equal(needsSavedLoginApproval(), true, "one service that asks Chrome among others is enough");
  });

  test("is not needed for services Chrome fills on its own or for a service that offers no automatic login", () => {

    CONFIG.channels.automaticLoginServices = [ "cox", "hbomax", "paramountplus" ];

    assert.equal(needsSavedLoginApproval(), false, "Chrome fills these services' pages without the approval");

    CONFIG.channels.automaticLoginServices = [ "sling", "yttv" ];

    assert.equal(needsSavedLoginApproval(), false, "a service with no route never needs the approval, whatever the setting names");
  });

  test("is not needed for a service that asks Chrome while a saved list leaves it out, and is needed once the list names it", (t) => {

    const original = getServiceOrder();

    t.after(() => { setServiceOrder(original); });
    CONFIG.channels.automaticLoginServices = ["hulu"];
    setServiceOrder(["yttv"]);

    assert.equal(needsSavedLoginApproval(), false, "Hulu's switch on needs no approval while the saved list leaves Hulu out");

    setServiceOrder([ "yttv", "hulu" ]);

    assert.equal(needsSavedLoginApproval(), true, "and needs it once the list names Hulu");
  });

  test("reads the setting alone, so a login mark on a provider that asks Chrome never moves it", async () => {

    const disposeHealthStore = await useHealthStoreOnClock(new TestClock());
    const hulu = getProviderBySlug("hulu");

    try {

      assert.ok(hulu, "precondition: the hulu provider is registered");

      markSignInNeedsLogin({ id: hulu.signIn.id, kind: "signIn" });

      assert.equal(needsSavedLoginApproval(), false, "a provider that needs login with its automatic login off needs no approval");

      CONFIG.channels.automaticLoginServices = ["hulu"];
      markSignInVerified({ id: hulu.signIn.id, kind: "signIn" });

      assert.equal(needsSavedLoginApproval(), true, "and a verified login with its automatic login on still needs it");
    } finally {

      await disposeHealthStore();
    }
  });
});

/* The persisted lineup is the coordinator's second source for a direct watch URL and its second eviction target. The cases below seed the real store against a
 * temp data directory and drive the coordinator's own resolution and invalidation, so what is observed is the coordinator's decision rather than a stand-in for
 * it. Every provider cache is cleared first, so the strategy resolvers have nothing to offer and the fallback is genuinely the thing under test.
 */
describe("resolveDirectUrl persisted fallback", () => {

  test("serves the persisted watch URL when the live cache has nothing", async () => {

    /* The cold-boot path: this browser session has walked no guide, so the provider's own resolver comes back empty and the lineup an earlier session persisted
     * is what lets the tune skip the guide entirely.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      clearChannelSelectionCaches();

      await loadProviderLineups();

      await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://play.hbomax.test/channel/watch/cold-boot" }]);

      const resolved = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" }), makeFakePage());

      assert.equal(resolved, "https://play.hbomax.test/channel/watch/cold-boot", "the persisted hint stands in for a cache this session never filled");
    });
  });

  test("never crosses providers: a hint persisted under another slug is invisible", async () => {

    /* The guard that keeps the fallback accurate. A lineup seeded under a real but different provider proves the slug lookup is doing work - without it, a
     * selector-only match would hand an HBO tune a YouTube TV address, and the assertion would pass vacuously against an empty store.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      clearChannelSelectionCaches();

      await loadProviderLineups();

      await persistProviderLineup("yttv", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://tv.youtube.test/watch/hbo" }]);

      const resolved = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" }), makeFakePage());

      assert.equal(resolved, null, "the HBO strategy sees nothing of the YouTube TV slice");
    });
  });

  test("returns null for a strategy no provider registers", async () => {

    // The generic strategies (thumbnailRow, tileClick) belong to no provider, so there is no slug to look a lineup up under and the fallback has nothing to do.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      clearChannelSelectionCaches();

      await loadProviderLineups();

      await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://play.hbomax.test/channel/watch/unreachable" }]);

      const resolved = await resolveDirectUrl(makeProfile({ channelSelection: { strategy: "tileClick" }, channelSelector: "HBO" }), makeFakePage());

      assert.equal(resolved, null, "a non-provider strategy has no persisted lineup to reach");
    });
  });
});

describe("invalidateDirectUrl persisted eviction", () => {

  test("evicts the persisted hint and reports the URL-evidence verdict", async () => {

    // One policy statement, two hints. A failure the policy blames on the URL has to reach the durable copy too, or the next boot resurrects exactly the address
    // this tune just proved wrong.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadProviderLineups();
      await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://play.hbomax.test/channel/watch/discredited" }]);

      const evicted = invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" }),
        new Error("Waiting for selector `video` failed: timeout 30000ms exceeded"));

      assert.equal(evicted, true, "the coordinator reports that the failure was evidence against the URL");
      assert.equal(getPersistedWatchUrl("hbomax", "HBO"), null, "the durable hint is gone");

      // The eviction's own write is fire-and-forget, so the settle lets it finish before this scope removes the directory underneath it.
      await settleProviderLineupWrites();
    });
  });

  test("retains the persisted hint and reports no verdict when the page died", async () => {

    // The retention arm, on the durable copy. A dead page reached no verdict about the URL, and dropping the hint here would force every later boot through the
    // guide navigation an incident is most likely to have broken as well.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadProviderLineups();
      await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://play.hbomax.test/channel/watch/retained" }]);

      const evicted = invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: "HBO" }),
        new Error("Attempted to use detached Frame '5D2393C3BF7A9BFEAB6C38D638EA01D8'"));

      assert.equal(evicted, false, "the coordinator reports that the retention policy kept the entry");
      assert.equal(getPersistedWatchUrl("hbomax", "HBO"), "https://play.hbomax.test/channel/watch/retained", "the durable hint survives");
    });
  });

  test("reports no verdict when there is no channel selector to act on", () => {

    // The guard ahead of the policy. Nothing is evicted and nothing is claimed, so a caller branching on the answer treats it like a retention.
    assert.equal(invalidateDirectUrl(makeProfile({ channelSelection: { strategy: "hboGrid" }, channelSelector: null }), new Error("tune failed")), false,
      "no selector -> no verdict");
  });
});

describe("getCachedProviderChannels persisted fallback", () => {

  test("serves a provider's persisted lineup when this session has walked no guide", async () => {

    /* The channel form's suggestion list, on a boot whose precache came back empty. Without this the list is simply missing every provider channel until a tune
     * or a manual discovery fills a cache, which is exactly the state the incident this feature answers leaves behind.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      clearChannelSelectionCaches();

      await loadProviderLineups();

      await persistProviderLineup("hbomax", [{ channelSelector: "HBO", name: "HBO", watchUrl: "https://play.hbomax.test/channel/watch/hbo" }]);

      const group = getCachedProviderChannels().find((entry) => entry.hostname === "play.hbomax.com");

      assert.ok(group, "the provider appears in the suggestion groups on the strength of its persisted lineup alone");
      assert.deepEqual(group.entries, [{ label: "HBO", stationId: undefined, value: "HBO" }], "the persisted rows are projected as label and value pairs");
    });
  });

  test("omits a provider with neither a live cache nor a persisted lineup", async () => {

    // The negative half: the fallback adds a source, it does not invent entries. A provider nothing has ever discovered stays out of the list.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      clearChannelSelectionCaches();

      await loadProviderLineups();

      assert.equal(getCachedProviderChannels().length, 0, "no provider has anything to contribute");
    });
  });
});

describe("selectChannel - the pre-selection waits on the shared page wait", () => {

  // The debug lines each pre-selection wait's give-up writes before selection goes on.
  const SCROLLABLE_LINE = "Page did not become scrollable within %sms (scrollHeight: %s, innerHeight: %s). Proceeding anyway.";
  const SCROLL_ELEMENTS_LINE = "No \"%s\" elements appeared within %sms. Page may not have rendered.";
  const SCROLL_TARGET_LINE = "Scroll target \"%s\" via \"%s\": not found after %sms. Found headings: %s.";
  const MATCH_LINE = "matchSelector poll timed out after %sms. Element not found or not visible.";

  // The selection settings each wait runs under: the scroll to the bottom, the scroll to a target, and the channel element's wait.
  const SCROLL_TO_BOTTOM: ChannelSelectionConfig = { scrollToBottom: true, strategy: "tileClick" };
  const SCROLL_TO_TARGET: ChannelSelectionConfig = { scrollSelector: "h2.row-title", scrollTarget: "Live Channels", strategy: "tileClick" };
  const MATCH_ELEMENT: ChannelSelectionConfig = { matchSelector: "img.channel-logo", strategy: "tileClick" };

  /**
   * Starts a selection on the general page double, on the row's clock, under the row's stream when it names one. Every evaluate answers false, so a scroll
   * read misses and the scroll steps on, the page presses keys, and an element wait is answered only when the row asks for it.
   * @param clock - The row's virtual clock.
   * @param channelSelection - The selection settings.
   * @param options - Whether element waits are answered at once, an error the first evaluate fails with in place of its answer, and the stream the selection
   *   runs under.
   * @returns The selection's outcome reader.
   */
  function startSelection(clock: TestClock, channelSelection: ChannelSelectionConfig,
    options: { answerElements?: boolean; firstReadFailure?: Error; streamId?: string } = {}): () => unknown {

    const fake = makePageDouble({

      clock,
      documentReadyState: "complete",
      onEvaluate: (call, index): void => {

        if((index === 0) && options.firstReadFailure) {

          call.reject(options.firstReadFailure);

          return;
        }

        call.resolve(false);
      },
      onWaitForSelector: (call): void => {

        if(options.answerElements === true) {

          call.resolve({});
        }
      }
    });

    Object.assign(fake.page, { keyboard: { press: async (): Promise<void> => undefined } });

    const select = async (): Promise<unknown> => selectChannel(fake.page, makeProfile({ channelSelection, channelSelector: "ESPN" }), { clock });
    let outcome: unknown = "pending";

    ((options.streamId === undefined) ? select() : runWithStreamContext({ streamId: options.streamId }, select))
      .then((result) => { outcome = result; }, (error: unknown) => { outcome = error; });

    return (): unknown => outcome;
  }

  /**
   * Moves the row's clock in steps, letting every continuation each step released run before the next, so a poll's cadence keeps pace with the clock.
   * @param clock - The row's virtual clock.
   * @param ms - How far to move it.
   */
  async function step(clock: TestClock, ms: number): Promise<void> {

    for(let moved = 0; moved < ms; moved += 100) {

      clock.advance(Math.min(100, ms - moved));

      // eslint-disable-next-line no-await-in-loop -- Each step lets the selection read the clock's move before the next.
      await settle();
    }
  }

  /**
   * Captures the debug lines a row's selection writes, each with the time on the row's clock it was written at, and stubs the strategy the selection dispatches
   * to, so a selection that goes on past its waits succeeds.
   * @param t - The row's test context.
   * @param clock - The row's virtual clock.
   * @returns The lines, the times they were written at, and a count of the dispatches.
   */
  function watchSelection(t: TestContext, clock: TestClock): { dispatches: () => number; linesAt: (line: string) => number[] } {

    const written: { at: number; message: string }[] = [];
    const execute = t.mock.method(tileClickStrategy, "execute", async (): Promise<{ success: boolean }> => ({ success: true }));

    t.mock.method(LOG, "debug", (_category: string, message: string) => { written.push({ at: clock.now(), message }); });

    return { dispatches: (): number => execute.mock.callCount(), linesAt: (line: string): number[] => written.filter((entry) => entry.message === line)
      .map((entry) => entry.at) };
  }

  test("the scrollable wait holds the video timeout on the selection's clock, then selection presses End and goes on", async (t) => {

    const clock = new TestClock();
    const { dispatches, linesAt } = watchSelection(t, clock);
    const outcome = startSelection(clock, SCROLL_TO_BOTTOM);

    await step(clock, CONFIG.streaming.videoTimeout - 1);

    assert.deepEqual(linesAt(SCROLLABLE_LINE), [], "the wait holds for the video timeout");

    await step(clock, 1);

    assert.deepEqual(linesAt(SCROLLABLE_LINE), [CONFIG.streaming.videoTimeout], "and gives up there, writing its line");
    assert.deepEqual(outcome(), { success: true }, "after which selection goes on to its strategy");
    assert.equal(dispatches(), 1, "once");
  });

  test("the scroll selector's element wait and the progressive scroll each hold the video timeout, and a scroll that finds nothing goes on", async (t) => {

    const clock = new TestClock();
    const { linesAt } = watchSelection(t, clock);
    const outcome = startSelection(clock, SCROLL_TO_TARGET);

    await step(clock, CONFIG.streaming.videoTimeout);

    assert.deepEqual(linesAt(SCROLL_ELEMENTS_LINE), [CONFIG.streaming.videoTimeout], "the element wait gives up at the video timeout");

    await step(clock, CONFIG.streaming.videoTimeout - 1);

    assert.deepEqual(linesAt(SCROLL_TARGET_LINE), [], "the progressive scroll holds a video timeout of its own");

    await step(clock, 1);

    assert.deepEqual(linesAt(SCROLL_TARGET_LINE), [2 * CONFIG.streaming.videoTimeout], "and finds nothing at its end");
    assert.deepEqual(outcome(), { success: true }, "after which selection goes on to its strategy");
  });

  test("a progressive scroll whose own read fails ends selection with that failure, as only the wait's give-up finds nothing", async (t) => {

    const clock = new TestClock();
    const { dispatches } = watchSelection(t, clock);
    const destroyed = new Error("Execution context was destroyed, most likely because of a navigation.");
    const outcome = startSelection(clock, SCROLL_TO_TARGET, { answerElements: true, firstReadFailure: destroyed });

    await settle();

    assert.equal(outcome(), destroyed, "the read's failure ends selection as it arrived");
    assert.equal(dispatches(), 0, "with no dispatch to the strategy");
  });

  test("the channel element's wait holds the channel selector delay, then selection goes on to its strategy", async (t) => {

    const clock = new TestClock();
    const { dispatches, linesAt } = watchSelection(t, clock);
    const outcome = startSelection(clock, MATCH_ELEMENT);

    await step(clock, CONFIG.playback.channelSelectorDelay - 1);

    assert.deepEqual(linesAt(MATCH_LINE), [], "the wait holds for the channel selector delay");

    await step(clock, 1);

    assert.deepEqual(linesAt(MATCH_LINE), [CONFIG.playback.channelSelectorDelay], "and gives up there, writing its line");
    assert.deepEqual(outcome(), { success: true }, "after which selection goes on to its strategy");
    assert.equal(dispatches(), 1, "once");
  });

  test("each pre-selection wait ends at once when the stream ends, with no wait for its window", async (t) => {

    const clock = new TestClock();

    watchSelection(t, clock);

    const cases: { answerElements?: boolean; channelSelection: ChannelSelectionConfig; name: string }[] = [
      { channelSelection: SCROLL_TO_BOTTOM, name: "the scrollable wait" },
      { channelSelection: SCROLL_TO_TARGET, name: "the scroll selector's element wait" },
      { answerElements: true, channelSelection: SCROLL_TO_TARGET, name: "the progressive scroll" },
      { channelSelection: MATCH_ELEMENT, name: "the channel element's wait" }
    ];

    for(const [ index, entry ] of cases.entries()) {

      const streamId = "selection-waits-stream-" + String(index);
      const stream = new AbortController();

      registerAbortController(streamId, stream);
      t.after(() => { unregisterAbortController(streamId); });

      const outcome = startSelection(clock, entry.channelSelection, { answerElements: entry.answerElements, streamId });

      // eslint-disable-next-line no-await-in-loop -- Each wait runs on the clock in turn.
      await step(clock, 1000);

      assert.equal(outcome(), "pending", "precondition: " + entry.name + " is still waiting");

      stream.abort(new Error("The stream ended."));

      // eslint-disable-next-line no-await-in-loop -- Each wait runs on the clock in turn.
      await settle();

      assert.notEqual(outcome(), "pending", entry.name + " ends at once with the stream, its selection answered with no move of the clock");
    }
  });
});

/* Deferred to end-to-end testing (require Puppeteer/Chrome integration):
 *
 * - selectChannel dispatch into strategy.execute for any of the registered providers (every provider tune flow drives page.evaluate, page.waitForSelector,
 *   page.click, page.mouse.click, page.keyboard, etc.).
 *
 * - the page state the pre-selection waits read (scroll height, the scroll target's text, the channel element's size and image load), which the rows above
 *   answer for the page rather than measure.
 *
 * - selectChannel category resolution path (categoryResolution.resolve drives provider DOM/API logic against a real page).
 *
 * - resolveDirectUrl/invalidateDirectUrl positive paths (require a real strategy.resolveDirectUrl which performs response interception or async API calls against
 *   the live provider).
 *
 * - clearChannelSelectionCaches positive observation (asserting that caches were actually populated and then cleared - populating requires a real tune).
 *
 * The shared utilities re-exported through this module (logAvailableChannels, normalizeChannelName, resolveMatchSelector) are exported by
 * tuning/shared.ts and are part of the e2e-only tuning surface.
 */
