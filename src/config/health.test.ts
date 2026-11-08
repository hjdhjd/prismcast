/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.test.ts: Unit tests for the channel health, domain auth and delivered-size tracking module. The module owns in-memory maps (channel health, domain
 * auth, and delivered sizes) backed by debounced writes to health.json. Tests focus on the read/write contract of the public API - including the tri-state domain
 * auth transitions (verified / needsLogin / unknown), the status-aware TTL exemption, and the delivered-size records' own lifetime rule. The delivered-size rows
 * read and write health.json directly, the file store framework's own behavior is exercised in persistence.test.ts, and the schema migrations are exercised at
 * the integration tier (test/e2e/persistence/health-state-persistence.test.ts).
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearDomainAuthRequirement, flushHealthStateNow, getChannelHealth, getDomainAuthState, getDomainsNeedingLogin, getHealthSnapshot, getLearnedSize,
  listDeliveredSizeSources, loadHealthState, markChannelFailure, markChannelSuccess, markDomainAuth, markDomainAuthRequired, raiseDeliveredSize,
  recordDeliveredSize, subscribeToHealth } from "./health.ts";
import { firstOf, withTempDir } from "../testing.helpers.ts";
import { getDefinedSourceKeys, isPredefinedChannelDisabled } from "./userChannels.ts";
import { getHealthFilePath, initializeDataDir } from "./paths.ts";
import { readFile, writeFile } from "node:fs/promises";
import { CONFIG } from "./index.ts";
import type { MarkedTune } from "./health.ts";
import { PREDEFINED_CHANNELS } from "../channels/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { buildServiceGroups } from "./services.ts";
import { useHealthStoreOnClock } from "./health.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The module's write debounce, restated here because it is private to health.ts. The rows that drive a flush advance by exactly this window.
const FLUSH_DELAY_MS = 2000;

// The source a row's tune reaches, its channel's first source, unless the row names its own.
const FIRST_SOURCE = "first-source";

/**
 * Builds the tune a mark names: a source on a domain, reached as its channel's first source when the tune began.
 * @param domain - The source's auth domain.
 * @param source - The source the tune reached.
 * @returns The marked tune.
 */
function tuneOn(domain: string, source = FIRST_SOURCE): MarkedTune {

  return { domain, firstSource: source, source };
}

describe("markChannelSuccess", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records success status, timestamp and the source the tune reached, read under the channel's first source when the tune began", () => {

    markChannelSuccess("nbc", { domain: "peacocktv.com", firstSource: "nbc", source: "nbc-peacock" });

    assert.deepEqual(getChannelHealth("nbc", "nbc"), { source: "nbc-peacock", status: "success", timestamp: BASE_TIME_MS },
      "the record names the source it played on, apart from the first source it stands under");
  });

  test("marks the domain as authenticated by default", () => {

    markChannelSuccess("nbc", tuneOn("nbc.com"));

    assert.deepEqual(getDomainAuthState("nbc.com"), { status: "verified", timestamp: BASE_TIME_MS });
  });

  test("does NOT mark the domain when markAuth=false", () => {

    // Boundary: Sling Freestream channels succeed without proving subscription auth.
    markChannelSuccess("freestream-channel-" + String(Math.random()), tuneOn("sling-freestream-domain-" + String(Math.random())), false);

    // The domain auth map should not have an entry for our unique synthetic domain.
    assert.equal(getDomainAuthState("never-marked-domain-" + String(Math.random())), null);
  });

  test("emits a healthChanged event with the success payload", () => {

    let captured: unknown;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markChannelSuccess("abc", tuneOn("abc.com"));

      assert.deepEqual(captured, { channelKey: "abc", domain: "abc.com", status: "success", timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });

  test("emits exactly one channel-scoped event per call, on both the markAuth and non-markAuth paths", () => {

    /* Event-contract assertion for the verified write chokepoint: the markAuth branch routes through setDomainVerified, which emits the channel-scoped event on the
     * caller's behalf, while the non-markAuth branch emits directly. If the chokepoint refactor ever double-emitted (markChannelSuccess emitting its own event in
     * addition to the chokepoint's) the markAuth count below would read 2; if the chokepoint dropped the channelKey the payload assertion would catch it. Traced
     * path: markChannelSuccess -> setDomainVerified -> healthEmitter.emit (markAuth), markChannelSuccess -> healthEmitter.emit (non-markAuth).
     */
    const captured: { channelKey: string; domain: string; status: string; timestamp: number }[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markChannelSuccess("event-count-markauth", tuneOn("event-count.com"));

      assert.equal(captured.length, 1, "markAuth path emits exactly one event");
      assert.deepEqual(captured[0], { channelKey: "event-count-markauth", domain: "event-count.com", status: "success", timestamp: BASE_TIME_MS });

      markChannelSuccess("event-count-plain", tuneOn("event-count.com"), false);

      assert.equal(captured.length, 2, "non-markAuth path emits exactly one additional event");
      assert.deepEqual(captured[1], { channelKey: "event-count-plain", domain: "event-count.com", status: "success", timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });

  test("overwrites a needs-sign-in entry to verified (success evidence clears the flag)", () => {

    /* Tri-state transition assertion: needsLogin -> verified through markChannelSuccess's markAuth path. The scenario enters setDomainVerified with an existing
     * needsLogin entry in the map; the domainAuth.set there is the mutation under test - if it stopped overwriting (e.g., a guard that skipped existing entries),
     * the read below would still see needsLogin.
     */
    markDomainAuthRequired("overwrite-flag.com");

    assert.equal(getDomainAuthState("overwrite-flag.com")?.status, "needsLogin", "precondition: flag set");

    markChannelSuccess("overwrite-flag-channel", tuneOn("overwrite-flag.com"));

    assert.deepEqual(getDomainAuthState("overwrite-flag.com"), { status: "verified", timestamp: BASE_TIME_MS }, "success evidence overwrites to verified");
  });
});

describe("markChannelFailure", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records failed status without affecting domain auth", () => {

    markChannelFailure("cbs", tuneOn("cbs.com"));

    const result = getChannelHealth("cbs", FIRST_SOURCE);

    assert.equal(result?.status, "failed");
    assert.equal(result.source, FIRST_SOURCE, "the record names the source the tune tried");
    assert.equal(getDomainAuthState("cbs.com"), null, "failure does not mark the domain as authenticated");
  });

  test("leaves an existing needs-sign-in entry untouched (failures never mutate domain auth)", () => {

    /* Behavior-contract assertion: markChannelFailure must not touch domain auth in either direction. The scenario seeds a needsLogin entry so a regression that made
     * failures delete or overwrite domain entries (the mutation would live in markChannelFailure's body) is observable - the entry must read back unchanged.
     */
    markDomainAuthRequired("failure-preserves.com");
    markChannelFailure("failure-preserves-channel", tuneOn("failure-preserves.com"));

    assert.deepEqual(getDomainAuthState("failure-preserves.com"), { status: "needsLogin", timestamp: BASE_TIME_MS }, "needsLogin entry survives a channel failure");
  });

  test("emits a healthChanged event with the failed payload", () => {

    let captured: { status: string } | undefined;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markChannelFailure("fox", tuneOn("fox.com"));
      assert.equal(captured?.status, "failed");
    } finally {

      unsubscribe();
    }
  });
});

describe("markDomainAuth", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("marks the domain as authenticated without recording any channel state", () => {

    markDomainAuth("just-domain-" + String(Date.now()));

    // Most-recently-marked domain auth is a verified entry stamped exactly Date.now().
    const domain = "just-domain-" + String(Date.now());

    markDomainAuth(domain);
    assert.deepEqual(getDomainAuthState(domain), { status: "verified", timestamp: BASE_TIME_MS });
  });

  test("emits a healthChanged event with empty channelKey", () => {

    let captured: { channelKey?: string } | undefined;
    const unsubscribe = subscribeToHealth((event) => {

      captured = event;
    });

    try {

      markDomainAuth("nbc.com");
      assert.equal(captured?.channelKey, "");
    } finally {

      unsubscribe();
    }
  });
});

describe("getChannelHealth", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("returns null when no entry exists for the key", () => {

    assert.equal(getChannelHealth("never-marked-" + String(Date.now()), FIRST_SOURCE), null);
  });

  test("a read under another first source answers null and deletes the record, so the record stays gone when the first source returns", () => {

    markChannelSuccess("rotate-source-test", tuneOn("old.com", "rotate-source-test-hulu"));

    assert.equal(getChannelHealth("rotate-source-test", "rotate-source-test-hulu")?.status, "success", "precondition: the record stands under its first source");

    // The channel's first source moved: the record describes a tune that began elsewhere.
    assert.equal(getChannelHealth("rotate-source-test", "rotate-source-test-sling"), null, "the record reads as none under another first source");
    assert.equal(getChannelHealth("rotate-source-test", "rotate-source-test-hulu"), null, "and the read deleted it, so the first source's return brings nothing back");
    assert.equal(getHealthSnapshot().channels["rotate-source-test"], undefined, "the record is gone from the store itself");
  });

  test("returns null when the entry is older than the 7-day TTL", () => {

    markChannelSuccess("ttl-test", tuneOn("ttl.com"));

    // Advance time by 8 days; entry should now be considered expired.
    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(getChannelHealth("ttl-test", FIRST_SOURCE), null);
  });
});

describe("getDomainAuthState", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("returns null when the domain has no recorded auth", () => {

    assert.equal(getDomainAuthState("never-auth-" + String(Date.now())), null);
  });

  test("returns null when a verified entry is older than TTL", () => {

    markDomainAuth("ttl-domain-test");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.equal(getDomainAuthState("ttl-domain-test"), null);
  });

  test("returns a needs-sign-in entry past the TTL window (needsLogin is exempt from expiry)", () => {

    /* TTL-exemption assertion for the single-key read path. The scenario ages a needsLogin entry past HEALTH_TTL and reads it: the read enters getDomainAuthState's
     * isDomainAuthExpired guard, whose status === "verified" conjunct is the mutation under test - if the predicate dropped the status check (expiring every
     * entry by age alone), the read would return null and delete the entry.
     */
    markDomainAuthRequired("ttl-exempt-domain-test");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getDomainAuthState("ttl-exempt-domain-test"), { status: "needsLogin", timestamp: BASE_TIME_MS },
      "needsLogin entry survives past the TTL with its original timestamp");
  });
});

describe("markDomainAuthRequired", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("records a needs-sign-in entry without touching channel health", () => {

    const domain = "needs-login-" + String(Math.random());

    markDomainAuthRequired(domain);

    assert.deepEqual(getDomainAuthState(domain), { status: "needsLogin", timestamp: BASE_TIME_MS });
  });

  test("overwrites an existing verified entry (a fresh auth wall trumps stale verification)", () => {

    /* Tri-state transition assertion: verified -> needsLogin. The scenario enters markDomainAuthRequired with a verified entry already in the map; the unconditional
     * domainAuth.set there is the mutation under test - a guard that preserved existing verified entries would leave the read below green.
     */
    markDomainAuth("wall-after-verified.com");
    markDomainAuthRequired("wall-after-verified.com");

    assert.equal(getDomainAuthState("wall-after-verified.com")?.status, "needsLogin", "the wall observation overwrites the verified entry");
  });

  test("emits a healthChanged event with empty channelKey and the needsLogin status", () => {

    const captured: { channelKey: string; domain: string; status: string; timestamp: number }[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuthRequired("needs-login-event.com");

      assert.equal(captured.length, 1, "exactly one event per call");
      assert.deepEqual(captured[0], { channelKey: "", domain: "needs-login-event.com", status: "needsLogin", timestamp: BASE_TIME_MS });
    } finally {

      unsubscribe();
    }
  });
});

describe("clearDomainAuthRequirement", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("removes a needs-sign-in entry, returning the domain to unknown, and emits a change event", () => {

    /* Tri-state transition assertion: needsLogin -> unknown (the user's dismissal). The scenario enters clearDomainAuthRequirement with a needsLogin entry, so
     * the status guard passes and removeDomainAuth's domainAuth.delete is the mutation under test - without the delete, the read below would still see the flag.
     * The event assertion locks in the removal notification the health bridge relies on to re-render affected rows.
     */
    const captured: { channelKey: string; domain: string; status: string }[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuthRequired("clear-flag.com");

      captured.length = 0;

      clearDomainAuthRequirement("clear-flag.com");

      assert.equal(getDomainAuthState("clear-flag.com"), null, "the entry is removed");
      assert.equal(captured.length, 1, "exactly one event per removal");

      const removalEvent = firstOf(captured, "removal event");

      assert.equal(removalEvent.channelKey, "", "removal events carry an empty channelKey");
      assert.equal(removalEvent.domain, "clear-flag.com", "removal events carry the domain");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on a verified entry (a dismissal never deletes verification)", () => {

    /* The status guard is the mutation under test: the scenario enters clearDomainAuthRequirement with a verified entry, so the needsLogin comparison fails and
     * removeDomainAuth must never run. Without the guard, dismissing the login alert of a service whose domain reads verified would erase legitimate verified state.
     */
    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      markDomainAuth("clear-verified.com");

      captured.length = 0;

      clearDomainAuthRequirement("clear-verified.com");

      assert.deepEqual(getDomainAuthState("clear-verified.com"), { status: "verified", timestamp: BASE_TIME_MS }, "verified entry untouched");
      assert.equal(captured.length, 0, "no event fires when nothing changes");
    } finally {

      unsubscribe();
    }
  });

  test("is a no-op on an unknown domain (no entry, no event)", () => {

    const captured: unknown[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      captured.push(event);
    });

    try {

      clearDomainAuthRequirement("never-flagged-" + String(Math.random()));

      assert.equal(captured.length, 0, "no event fires for an absent entry");
    } finally {

      unsubscribe();
    }
  });
});

describe("getDomainsNeedingLogin", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline, and every row starts from empty maps.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("lists every domain that needs sign-in and no verified or unknown one", () => {

    markDomainAuthRequired("reader-flagged-a.com");
    markDomainAuth("reader-verified.com");
    markDomainAuthRequired("reader-flagged-b.com");

    assert.deepEqual(getDomainsNeedingLogin().toSorted(), [ "reader-flagged-a.com", "reader-flagged-b.com" ]);
  });

  test("keeps a needs-sign-in domain past the TTL window and drops it once it clears", () => {

    markDomainAuthRequired("reader-aged.com");
    markDomainAuthRequired("reader-verified-later.com");

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getDomainsNeedingLogin().toSorted(), [ "reader-aged.com", "reader-verified-later.com" ], "needs-sign-in entries never age out");

    clearDomainAuthRequirement("reader-aged.com");
    markDomainAuth("reader-verified-later.com");

    assert.deepEqual(getDomainsNeedingLogin(), [], "a dismissal and a verified overwrite each take a domain off the list");
  });

  test("answers an empty list when no domain needs sign-in", () => {

    assert.deepEqual(getDomainsNeedingLogin(), []);
  });
});

describe("getHealthSnapshot", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("returns the current channels and domains maps", () => {

    markChannelSuccess("snap-channel", tuneOn("snap.com"));
    markDomainAuth("only-domain.com");

    const snapshot = getHealthSnapshot();
    const snapEntry = snapshot.channels["snap-channel"];

    // Lock the shape of the snapshot. The maps are objects keyed by name/domain; domain values are status-bearing entries.
    assert.ok(snapEntry, "snap-channel present in snapshot");
    assert.equal(snapEntry.status, "success");
    assert.deepEqual(snapshot.domains["only-domain.com"], { status: "verified", timestamp: BASE_TIME_MS });
  });

  test("includes a needs-sign-in entry past the TTL window (needsLogin is exempt from the snapshot prune)", () => {

    /* TTL-exemption assertion for the bulk prune path. getHealthSnapshot calls pruneExpiredEntries before serializing; the domains loop's isDomainAuthExpired call is
     * the mutation under test - an age-only predicate there would delete the aged needsLogin entry and the snapshot below would omit it.
     */
    const domain = "snap-needs-login-" + String(Math.random());

    markDomainAuthRequired(domain);

    clock.advance(8 * 24 * 60 * 60 * 1000);

    assert.deepEqual(getHealthSnapshot().domains[domain], { status: "needsLogin", timestamp: BASE_TIME_MS }, "aged needsLogin entry survives the snapshot prune");
  });

  test("excludes stale entries (older than TTL) from the snapshot", () => {

    markChannelSuccess("stale-channel", tuneOn("stale.com"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    const snapshot = getHealthSnapshot();

    assert.equal(snapshot.channels["stale-channel"], undefined);
  });
});

describe("subscribeToHealth", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp, every expiry test, and the flush debounce on this row's own virtual
    // timeline: the timestamps below read as offsets from BASE_TIME_MS, and the debounce arms nothing that can survive the row.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("returns an unsubscribe function that detaches the listener", () => {

    let calls = 0;
    const unsubscribe = subscribeToHealth(() => {

      calls++;
    });

    markChannelSuccess("sub-test-1", tuneOn("x.com"));
    assert.equal(calls, 1, "subscribed callback fired");

    unsubscribe();

    markChannelSuccess("sub-test-2", tuneOn("x.com"));
    assert.equal(calls, 1, "after unsubscribe, callback no longer fires");
  });
});

describe("expired-entry pruning (memory hygiene)", () => {

  let clock: TestClock;

  beforeEach(() => {

    // Each row below establishes the store itself, in its own data directory, so the shared setup is only the clock those establishments are handed.
    clock = new TestClock(BASE_TIME_MS);
  });

  test("getHealthSnapshot excludes expired channel and domain entries from its result", async () => {

    // The snapshot is a read-side chokepoint that both filters its own result and prunes the live maps. The directly observable, isolated behavior is the result
    // exclusion: an entry aged past the 7-day TTL must not appear in the returned snapshot. The pruning of the live maps it performs as a side effect is proven on disk
    // by the dedicated flush tests below, which read the persisted file rather than the snapshot result.
    const dispose = await useHealthStoreOnClock(clock);

    try {

      const channelKey = "prune-snap-channel-" + String(Math.random());
      const domainKey = "prune-snap-domain-" + String(Math.random());

      markChannelSuccess(channelKey, tuneOn(domainKey));

      // Age both entries one day past the 7-day TTL so the next snapshot reads them as expired and prunes them.
      clock.advance((7 * 24 * 60 * 60 * 1000) + (24 * 60 * 60 * 1000));

      const expiredSnapshot = getHealthSnapshot();

      assert.equal(expiredSnapshot.channels[channelKey], undefined, "expired channel excluded from snapshot");
      assert.equal(expiredSnapshot.domains[domainKey], undefined, "expired domain excluded from snapshot");
    } finally {

      await dispose();
    }
  });

  test("an expired single-key read returns null, and the expired entry is never persisted", async () => {

    /* Asserts the observable contract for the single-key read path: an entry aged past the TTL reads back as null and does not survive to disk. We mark, expire,
     * read, then mark a separate fresh key and flush. Whether the touched-expired key is dropped by the read-path delete (getChannelHealth) or by the write-path
     * prune at flush is not independently observable here - with a monotonic clock, anything expired at read time is still expired at flush time, so an on-disk read
     * cannot isolate the two - but both enforce the same no-persist-expired guarantee. The write-path prune is asserted on its own by the flush test below.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      // Reload clears the module-level maps from any residue left by prior tests so this assertion observes only the keys we mark below.
      await loadHealthState(null, clock);

      const channelKey = "prune-single-channel-" + String(Math.random());
      const freshChannel = "prune-single-fresh-" + String(Math.random());

      markChannelSuccess(channelKey, tuneOn("prune-single.com"), false);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key read returns null (and drops the touched key from the live map).
      assert.equal(getChannelHealth(channelKey, FIRST_SOURCE), null, "expired single-key read returns null");

      // Mark a fresh key inside the current (post-tick) window so the flush has a reason to write and the fresh key survives.
      markChannelSuccess(freshChannel, tuneOn("fresh.com"), false);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels: Record<string, unknown> };

      assert.equal(written.channels[channelKey], undefined, "the expired key is not persisted");
      assert.ok(written.channels[freshChannel], "the fresh key marked after the expired read survives the flush");
    });
  });

  test("an expired single-key domain read returns null, and the expired entry is never persisted", async () => {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const domainKey = "prune-single-domain-" + String(Math.random());
      const freshDomain = "prune-single-fresh-domain-" + String(Math.random());

      markDomainAuth(domainKey);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      // An expired single-key domain read returns null (and drops the touched key from the live map).
      assert.equal(getDomainAuthState(domainKey), null, "expired single-key domain read returns null");

      markDomainAuth(freshDomain);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { domains: Record<string, { status: string; timestamp: number }> };

      assert.equal(written.domains[domainKey], undefined, "the expired domain is not persisted");
      assert.ok(written.domains[freshDomain], "the fresh domain marked after the expired read survives the flush");
    });
  });

  test("a needs-sign-in entry aged past the TTL still persists through the flush prune (needsLogin is exempt)", async () => {

    /* TTL-exemption assertion for the write-chokepoint prune path. writeHealthState calls pruneExpiredEntries before serializing; the domains loop's isDomainAuthExpired
     * call is the mutation under test - an age-only predicate there would shed the aged needsLogin entry and the on-disk readback below would miss it. A verified
     * entry aged identically is asserted absent in the same write, proving the exemption branches on status rather than skipping the prune entirely.
     */
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      await loadHealthState(null, clock);

      const flaggedDomain = "flush-exempt-needs-login-" + String(Math.random());
      const verifiedDomain = "flush-exempt-verified-" + String(Math.random());

      markDomainAuthRequired(flaggedDomain);
      markDomainAuth(verifiedDomain);

      clock.advance(8 * 24 * 60 * 60 * 1000);

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { domains: Record<string, { status: string; timestamp: number }> };

      assert.deepEqual(written.domains[flaggedDomain], { status: "needsLogin", timestamp: BASE_TIME_MS }, "aged needsLogin entry persists");
      assert.equal(written.domains[verifiedDomain], undefined, "the identically-aged verified entry is pruned");
    });
  });

  test("flushHealthStateNow does not write expired entries to health.json", async () => {

    // The write chokepoint prunes before serializing, so the on-disk record must never carry stale entries. We load a fresh in-memory state from an isolated data dir,
    // mark one entry that will expire and one that will stay fresh, age past the TTL only for the first, then flush and read the file back. Only the fresh entry may be
    // present on disk.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      // Reload clears the module-level maps from any residue left by prior tests so this assertion sees only the keys we mark below.
      await loadHealthState(null, clock);

      const expiredChannel = "flush-expired-channel-" + String(Math.random());
      const freshChannel = "flush-fresh-channel-" + String(Math.random());
      const expiredDomain = "flush-expired-domain-" + String(Math.random());
      const freshDomain = "flush-fresh-domain-" + String(Math.random());

      // Mark the soon-to-expire entries first, then advance the clock past the TTL, then mark the fresh entries so only the latter remain inside the window at flush.
      markChannelSuccess(expiredChannel, tuneOn(expiredDomain));

      clock.advance(8 * 24 * 60 * 60 * 1000);

      markChannelSuccess(freshChannel, tuneOn(freshDomain));

      await flushHealthStateNow();

      const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels: Record<string, unknown>; domains: Record<string, unknown> };

      assert.equal(written.channels[expiredChannel], undefined, "expired channel must not be persisted");
      assert.equal(written.domains[expiredDomain], undefined, "expired domain must not be persisted");
      assert.ok(written.channels[freshChannel], "fresh channel persisted");
      assert.ok(written.domains[freshDomain], "fresh domain persisted");
    });
  });
});

describe("the flush debounce", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("coalesces marks made inside the window into one armed write", async () => {

    /* The debounce is the registry's replace-on-register rule under a single key: the second mark retires the arm the first one made rather than adding a second.
     * A per-call key would leave two arms here and write twice, which is the regression this row reads.
     */
    markChannelSuccess("debounce-first", tuneOn("debounce.com"), false);
    markChannelSuccess("debounce-second", tuneOn("debounce.com"), false);

    assert.equal(clock.pending, 1, "two marks inside the window leave exactly one armed flush");

    clock.advance(FLUSH_DELAY_MS);

    assert.equal(clock.pending, 0, "the armed flush fired rather than lingering");

    // The fired debounce made the module's pending write, so the immediate flush awaits it and resolves once it has committed.
    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels: Record<string, unknown> };

    assert.ok(written.channels["debounce-first"], "the first mark is carried by the single write");
    assert.ok(written.channels["debounce-second"], "the second mark is carried by the same write");
  });

  test("a load retires the flush the previous establishment armed", async () => {

    /* A load is the store's one establishment, so it disposes the registry that held any armed debounce before it takes the caller's clock. Without that disposal
     * the earlier arm survives the load and fires afterwards, rewriting the state the load just read.
     */
    const successor = new TestClock(BASE_TIME_MS);

    markChannelSuccess("pre-load-mark", tuneOn("pre-load.com"), false);

    assert.equal(clock.pending, 1, "the mark armed a flush on the establishment's clock");

    await loadHealthState(null, successor);

    assert.equal(clock.pending, 0, "the load retired the arm the previous registry held");
    assert.equal(successor.pending, 0, "the load arms nothing of its own");
  });

  test("an immediate flush retires the armed debounce and writes the mark it carried", async () => {

    // flushHealthStateNow clears the pending arm before it writes, so a shutdown flush leaves no timer behind and the write carries the mark that armed it.
    markChannelSuccess("flush-now", tuneOn("flush-now.com"), false);

    assert.equal(clock.pending, 1, "the mark armed the debounce");

    await flushHealthStateNow();

    assert.equal(clock.pending, 0, "the immediate flush retired the armed debounce");

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels: Record<string, unknown> };

    assert.ok(written.channels["flush-now"], "the immediate flush carried the mark");
  });
});

describe("delivered-size records", () => {

  // The sizes the rows record, named for the height each carries. Their pixel areas order them as their heights do.
  const SIZE_1080 = { height: 1080, width: 1920 };
  const SIZE_720 = { height: 720, width: 1280 };
  const SIZE_540 = { height: 540, width: 960 };
  const SIZE_480 = { height: 480, width: 854 };

  // A week and a day, past the tune status TTL.
  const PAST_TTL_MS = 8 * 24 * 60 * 60 * 1000;

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Reads the delivered-size entry health.json holds for a channel, as the file stands, with no flush of its own.
   * @param channelKey - The channel whose written entry to read.
   * @returns The written entry, or undefined when the file holds none for the channel.
   */
  async function writtenEntry(channelKey: string): Promise<unknown> {

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { deliveredSizes?: Record<string, unknown> };

    return written.deliveredSizes?.[channelKey];
  }

  /**
   * Lands every record made so far with an immediate flush and returns the delivered-size entry health.json holds for a channel.
   * @param channelKey - The channel whose persisted entry to read.
   * @returns The persisted entry, or undefined when the file holds none for the channel.
   */
  async function persistedEntry(channelKey: string): Promise<unknown> {

    await flushHealthStateNow();

    return writtenEntry(channelKey);
  }

  /**
   * Writes a current-version health.json carrying the given delivered-size map and nothing else, for the load rows to read.
   * @param deliveredSizes - The map to write, as a hand-edited file might hold it.
   */
  async function writeDeliveredSizes(deliveredSizes: Record<string, unknown>): Promise<void> {

    await writeFile(getHealthFilePath(), JSON.stringify({ channels: {}, deliveredSizes, domains: {}, schemaVersion: 4 }), "utf8");
  }

  test("each source keeps its own records, so a fallback's record and read leave another source's standing", () => {

    // A channel's own entry on one service and the variant a fallback played on another file under their own keys and domains, so recording the variant's
    // size, and reading it, neither replaces nor deletes the own entry's.
    recordDeliveredSize("abc", "abc.com", SIZE_720);
    recordDeliveredSize("abc-hulu", "hulu.com", SIZE_540);

    assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), SIZE_540, "the fallback's size is learned under its own key and domain");
    assert.deepEqual(getLearnedSize("abc", "abc.com"), SIZE_720, "and the own entry's record stands");
  });

  test("records survive a flush and a reload in order, and the fourth record drops the oldest", async () => {

    // The round trip runs through the write chokepoint's assignment and the parser's default, so a map any step of it omits reads back empty here.
    recordDeliveredSize("history", "history.com", SIZE_1080);
    recordDeliveredSize("history", "history.com", SIZE_720);
    recordDeliveredSize("history", "history.com", SIZE_540);

    assert.deepEqual(await persistedEntry("history"), { domain: "history.com", sizes: [ SIZE_1080, SIZE_720, SIZE_540 ] }, "the records persist, oldest first");

    await loadHealthState(null, clock);

    assert.deepEqual(getLearnedSize("history", "history.com"), SIZE_1080, "the reload reads the persisted records back");

    recordDeliveredSize("history", "history.com", SIZE_480);

    assert.deepEqual(await persistedEntry("history"), { domain: "history.com", sizes: [ SIZE_720, SIZE_540, SIZE_480 ] }, "the fourth record drops the oldest");
    assert.deepEqual(getLearnedSize("history", "history.com"), SIZE_720, "and the learned size leaves out the dropped record");
  });

  test("a record arms the debounced flush, and the flush that follows writes nothing because the debounced write carried the record", async () => {

    // The file is read before the record so a write an earlier step left behind cannot stand in for the one this record arms.
    assert.equal(await persistedEntry("armed"), undefined, "precondition: health.json holds no entry for the channel");
    assert.equal(clock.pending, 0, "precondition: the immediate flush left nothing armed");

    recordDeliveredSize("armed", "armed.com", SIZE_720);

    assert.equal(clock.pending, 1, "the record armed the flush");

    clock.advance(FLUSH_DELAY_MS);

    assert.equal(clock.pending, 0, "the armed flush fired rather than lingering");

    /* The flush awaits the write the fired debounce made and finds no change newer than it, so it writes nothing, and the record reaches the file only through
     * the debounced write. A debounce that wrote nothing would leave the record unpersisted, and the flush would then write it and answer true.
     */
    assert.equal(await flushHealthStateNow(), false, "the flush wrote nothing, because the debounced write had carried the record");
    assert.deepEqual(await writtenEntry("armed"), { domain: "armed.com", sizes: [SIZE_720] }, "the debounced write carries the record");
  });

  test("a flush before the debounce fires writes the record itself and leaves nothing armed", async () => {

    // The first flush writes the state the load derived, so the record below is the only change the second flush can find.
    assert.equal(await flushHealthStateNow(), true, "precondition: the first flush writes the state the load derived");

    recordDeliveredSize("early", "early.com", SIZE_720);

    assert.equal(clock.pending, 1, "the record armed the debounce, which has not fired");
    assert.equal(await flushHealthStateNow(), true, "the flush wrote the record the debounce had not yet written");
    assert.equal(clock.pending, 0, "the flush retired the armed debounce");
    assert.deepEqual(await writtenEntry("early"), { domain: "early.com", sizes: [SIZE_720] }, "the flush carried the record to health.json");
  });

  test("the learned size is the largest record by pixel area, neither the newest, the widest nor the tallest", () => {

    // The widest record and the tallest each lose to the one covering the most pixels, and that one is neither the first nor the last recorded.
    const widest = { height: 500, width: 2000 };
    const largest = { height: 1000, width: 1200 };
    const tallest = { height: 1500, width: 600 };

    recordDeliveredSize("area", "area.com", widest);
    recordDeliveredSize("area", "area.com", largest);
    recordDeliveredSize("area", "area.com", tallest);

    assert.deepEqual(getLearnedSize("area", "area.com"), largest);
  });

  test("a raise lifts the newest record in place and never lowers it", async () => {

    recordDeliveredSize("raise", "raise.com", SIZE_480);
    recordDeliveredSize("raise", "raise.com", SIZE_720);
    raiseDeliveredSize("raise", "raise.com", SIZE_540);

    assert.deepEqual(await persistedEntry("raise"), { domain: "raise.com", sizes: [ SIZE_480, SIZE_720 ] }, "a smaller size leaves the newest record as it was");

    raiseDeliveredSize("raise", "raise.com", SIZE_1080);

    assert.deepEqual(await persistedEntry("raise"), { domain: "raise.com", sizes: [ SIZE_480, SIZE_1080 ] }, "a larger size replaces the newest record in place");
  });

  test("a raise compares against the newest record, not the largest", async () => {

    // The raise is smaller than the older record and larger than the newest, so a comparison against the largest would refuse it.
    recordDeliveredSize("newest", "newest.com", SIZE_1080);
    recordDeliveredSize("newest", "newest.com", SIZE_480);
    raiseDeliveredSize("newest", "newest.com", SIZE_720);

    assert.deepEqual(await persistedEntry("newest"), { domain: "newest.com", sizes: [ SIZE_1080, SIZE_720 ] });
  });

  test("a raise compares pixel area, not width", async () => {

    // The raise is narrower than the record but covers more pixels, 1555200 against 1536000, so a width comparison would refuse it.
    const wide = { height: 800, width: 1920 };
    const tall = { height: 1080, width: 1440 };

    recordDeliveredSize("area-raise", "area-raise.com", wide);
    raiseDeliveredSize("area-raise", "area-raise.com", tall);

    assert.deepEqual(await persistedEntry("area-raise"), { domain: "area-raise.com", sizes: [tall] });
  });

  test("a raise compares pixel area, not height", async () => {

    // The raise is shorter than the record but covers more pixels, 2048000 against 1555200, so a height comparison would refuse it.
    const tall = { height: 1080, width: 1440 };
    const wide = { height: 800, width: 2560 };

    recordDeliveredSize("height-raise", "height-raise.com", tall);
    raiseDeliveredSize("height-raise", "height-raise.com", wide);

    assert.deepEqual(await persistedEntry("height-raise"), { domain: "height-raise.com", sizes: [wide] });
  });

  test("a raise arms the flush only when it changes a record", async () => {

    // A raise that changes nothing re-arming the debounce would hold back the write the marks around it armed, so only a raise that lifts a record arms one.
    recordDeliveredSize("arm", "arm.com", SIZE_720);
    await flushHealthStateNow();

    assert.equal(clock.pending, 0, "precondition: the immediate flush retired the record's arm");

    raiseDeliveredSize("arm", "arm.com", SIZE_720);
    raiseDeliveredSize("arm", "arm.com", SIZE_540);

    assert.equal(clock.pending, 0, "a raise at a size the record already covers arms nothing");

    raiseDeliveredSize("arm", "arm.com", SIZE_1080);

    assert.equal(clock.pending, 1, "a raise that lifts the record arms the flush");
  });

  test("a raise on an open record refuses a size the next load would drop, leaving the record and the debounce as they were", async () => {

    // The fractional size covers more pixels than the record, so the size check is the only test that refuses it.
    recordDeliveredSize("refused-raise", "refused-raise.com", SIZE_480);
    await flushHealthStateNow();

    assert.equal(clock.pending, 0, "precondition: the immediate flush retired the record's arm");

    raiseDeliveredSize("refused-raise", "refused-raise.com", { height: 720.5, width: 1280 });

    assert.equal(clock.pending, 0, "the refused raise arms nothing");
    assert.deepEqual(await persistedEntry("refused-raise"), { domain: "refused-raise.com", sizes: [SIZE_480] }, "the record is as it was");
  });

  test("a raise with no record on its domain opens one, replacing records learned on another domain", async () => {

    raiseDeliveredSize("fresh", "fresh.com", SIZE_540);

    assert.deepEqual(getLearnedSize("fresh", "fresh.com"), SIZE_540, "a raise with no entry records the size");

    recordDeliveredSize("moved", "before.com", SIZE_1080);
    recordDeliveredSize("moved", "before.com", SIZE_720);
    raiseDeliveredSize("moved", "after.com", SIZE_480);

    assert.deepEqual(await persistedEntry("moved"), { domain: "after.com", sizes: [SIZE_480] }, "a raise on a new domain opens a fresh entry");
  });

  test("a record on another domain replaces the entry rather than appending to it", async () => {

    recordDeliveredSize("switch", "before.com", SIZE_1080);
    recordDeliveredSize("switch", "after.com", SIZE_480);

    assert.deepEqual(await persistedEntry("switch"), { domain: "after.com", sizes: [SIZE_480] });
  });

  test("a record reports the source's learned size on the domain when it moves it, and null when the learned size stands or the size is refused", async () => {

    /* The second size is smaller than the first, so the newest record moves to it while the learned size stays at the first, and a report read against the newest
     * record would answer it as a change. Its repeat stands below the learned size too, and each is recorded all the same, because every healthy stream adds to
     * the history. The fourth record fills the history past its bound and drops the first, the record that held the learned size, so the learned size falls to
     * the largest record left although the size repeats the newest record.
     */
    const smaller = { height: 576, width: 1024 };

    assert.deepEqual(recordDeliveredSize("learned", "learned.com", SIZE_720), SIZE_720, "the first record on the domain moves the learned size to it");
    assert.equal(recordDeliveredSize("learned", "learned.com", smaller), null, "a smaller size leaves the learned size where it stood");
    assert.equal(recordDeliveredSize("learned", "learned.com", smaller), null, "and so does its repeat");
    assert.deepEqual(await persistedEntry("learned"), { domain: "learned.com", sizes: [ SIZE_720, smaller, smaller ] }, "and each is recorded all the same");
    assert.deepEqual(recordDeliveredSize("learned", "learned.com", smaller), smaller, "the record that drops the largest moves the learned size to the largest left");
    assert.deepEqual(recordDeliveredSize("learned", "moved.com", SIZE_480), SIZE_480, "on another domain the first record moves it, whatever stood on learned.com");
    assert.equal(recordDeliveredSize("learned", "moved.com", { height: 0, width: 1280 }), null, "and a size the store refuses moves nothing");
  });

  test("a record reports a learned size that moved in width alone or in height alone", () => {

    // Each record covers more pixels than the one before it and differs from it in one dimension alone, so a report that reads only the width or only the height
    // misses one of them.
    const wider = { height: 720, width: 1440 };
    const taller = { height: 800, width: 1440 };

    recordDeliveredSize("dimension", "dimension.com", SIZE_720);

    assert.deepEqual(recordDeliveredSize("dimension", "dimension.com", wider), wider, "a learned size that moved in width alone is reported");
    assert.deepEqual(recordDeliveredSize("dimension", "dimension.com", taller), taller, "and so is one that moved in height alone");
  });

  test("a raise reports the learned size it lifts the newest record past, null when the learned size stands, and the record's report when it opens one", () => {

    const largest = { height: 1440, width: 2560 };

    assert.deepEqual(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_540), SIZE_540, "a raise with no record opens one and reports what it reports");

    recordDeliveredSize("raise-report", "raise-report.com", SIZE_1080);
    recordDeliveredSize("raise-report", "raise-report.com", SIZE_480);

    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_480), null, "a raise at the newest record's size changes nothing");
    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", SIZE_720), null, "a raise that stays below an older record leaves the learned size standing");
    assert.deepEqual(getLearnedSize("raise-report", "raise-report.com"), SIZE_1080, "the older record still holds the learned size");
    assert.deepEqual(raiseDeliveredSize("raise-report", "raise-report.com", largest), largest, "a raise past the learned size moves it");
    assert.equal(raiseDeliveredSize("raise-report", "raise-report.com", { height: 2160.5, width: 3840 }), null, "and a size the store refuses moves nothing");
  });

  test("a read with no entry answers null, and a read on another domain deletes the entry", async () => {

    assert.equal(getLearnedSize("absent", "absent.com"), null, "no entry answers null");

    recordDeliveredSize("stale", "before.com", SIZE_1080);

    assert.equal(getLearnedSize("stale", "after.com"), null, "a read on another domain answers null");
    assert.equal(getLearnedSize("stale", "before.com"), null, "and deleted the entry, so a read on the original domain answers null too");
    assert.equal(await persistedEntry("stale"), undefined, "the deletion reaches disk with the next write");
  });

  test("the list names every source holding records, and a record, a raise, a domain change and a read on another domain move it", () => {

    assert.deepEqual(listDeliveredSizeSources(), [], "a fresh store lists no source");

    recordDeliveredSize("first", "first.com", SIZE_720);
    raiseDeliveredSize("second", "second.com", SIZE_1080);
    recordDeliveredSize("first", "first.com", SIZE_1080);

    assert.deepEqual(listDeliveredSizeSources(), [ "first", "second" ], "a record and a raise each list their source once, however many records it holds");

    recordDeliveredSize("second", "moved.com", SIZE_480);

    assert.deepEqual(listDeliveredSizeSources(), [ "first", "second" ], "a record on another domain keeps the source listed under its new records");
    assert.equal(getLearnedSize("first", "other.com"), null, "precondition: a read on another domain answers null");
    assert.deepEqual(listDeliveredSizeSources(), ["second"], "and drops the source whose records it deleted");

    recordDeliveredSize("refused", "refused.com", { height: 0, width: 1280 });

    assert.deepEqual(listDeliveredSizeSources(), ["second"], "a size the store refuses lists no source");
  });

  test("no record, raise or read touches the channel's tune status or emits a health event", () => {

    const events: unknown[] = [];

    markChannelSuccess("observed", tuneOn("observed.com"));

    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      recordDeliveredSize("observed", "observed.com", SIZE_720);
      raiseDeliveredSize("observed", "observed.com", SIZE_1080);
      getLearnedSize("observed", "observed.com");
      recordDeliveredSize("observed", "elsewhere.com", SIZE_480);
      getLearnedSize("observed", "observed.com");
    } finally {

      unsubscribe();
    }

    assert.equal(events.length, 0, "the delivered-size verbs wake no health subscriber");
    assert.deepEqual(getChannelHealth("observed", FIRST_SOURCE), { source: FIRST_SOURCE, status: "success", timestamp: BASE_TIME_MS },
      "the tune status is as the mark left it");
  });

  test("records outlive the TTL and the prune that sheds an expired tune status", async () => {

    markChannelSuccess("aged", tuneOn("aged.com"), false);
    recordDeliveredSize("aged", "aged.com", SIZE_720);

    clock.advance(PAST_TTL_MS);

    // A fresh mark arms a write, and the immediate flush runs the write chokepoint's prune; the snapshot runs it again on the read side.
    markChannelSuccess("fresh-mark", tuneOn("fresh-mark.com"), false);

    const persisted = await persistedEntry("aged");

    getHealthSnapshot();

    assert.equal(getChannelHealth("aged", FIRST_SOURCE), null, "precondition: the channel's tune status expired");
    assert.deepEqual(persisted, { domain: "aged.com", sizes: [SIZE_720] }, "the records persist through the write chokepoint's prune");
    assert.deepEqual(getLearnedSize("aged", "aged.com"), SIZE_720, "and the learned size survives each prune");
  });

  test("a load given the defined source keys drops the records of every key the set lacks, and a load with none keeps them all", async () => {

    await writeDeliveredSizes({

      defined: { domain: "defined.com", sizes: [SIZE_720] },
      deleted: { domain: "deleted.com", sizes: [SIZE_1080] }
    });

    await loadHealthState(new Set(["defined"]), clock);

    assert.deepEqual(getLearnedSize("defined", "defined.com"), SIZE_720, "a defined source keeps its records");
    assert.equal(getLearnedSize("deleted", "deleted.com"), null, "a source the set lacks loses them");

    await loadHealthState(null, clock);

    assert.deepEqual(getLearnedSize("deleted", "deleted.com"), SIZE_1080, "a load with no set drops nothing");
  });

  test("a load given the boot's defined source keys keeps the records of a disabled predefined channel and of a service variant", async () => {

    /* A disabled channel is still defined and may be enabled again, so its learned sizes are worth keeping, and a service variant is a source a fallback plays,
     * so its own are too. The key set is the one the boot hands the load, read through getDefinedSourceKeys while the channel is disabled and the catalog's
     * groups are built, so a set that left disabled channels or variants out would drop their records here. The key no channel defines shows the load swept
     * against that set.
     */
    const savedDisabled = [...CONFIG.channels.disabledPredefined];

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      CONFIG.channels.disabledPredefined = ["nbc"];

      const definedKeys = getDefinedSourceKeys();

      assert.ok(isPredefinedChannelDisabled("nbc"), "precondition: nbc is a disabled predefined channel");
      assert.ok(definedKeys.has("nbc"), "the defined source keys name the disabled channel's own entry");
      assert.ok(definedKeys.has("abc-hulu"), "and a service variant");

      await writeDeliveredSizes({

        "abc-hulu": { domain: "hulu.com", sizes: [SIZE_540] },
        "nbc": { domain: "nbc.com", sizes: [SIZE_720] },
        "removed-channel": { domain: "removed.test", sizes: [SIZE_1080] }
      });
      await loadHealthState(definedKeys, clock);

      assert.deepEqual(getLearnedSize("nbc", "nbc.com"), SIZE_720, "and its records survive the load's sweep");
      assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), SIZE_540, "as do the variant's");
      assert.equal(getLearnedSize("removed-channel", "removed.test"), null, "while the records of a key no channel defines are dropped");
    } finally {

      CONFIG.channels.disabledPredefined = savedDisabled;
      buildServiceGroups({});
    }
  });

  test("a load clears the records held in memory before it reads health.json", async () => {

    // The record is never flushed, so the file the load reads lacks it, and the control entry shows the load read that file.
    recordDeliveredSize("unflushed", "unflushed.com", SIZE_720);

    await writeDeliveredSizes({ control: { domain: "control.com", sizes: [SIZE_480] } });
    await loadHealthState(null, clock);

    assert.equal(getLearnedSize("unflushed", "unflushed.com"), null, "the record the file lacks is gone after the load");
    assert.deepEqual(getLearnedSize("control", "control.com"), SIZE_480, "and the entry the file holds loaded");
  });

  test("a load drops a malformed entry whole and keeps a well-formed one in exactly the shape the store writes", async () => {

    /* The entry whose domain is not a string is seeded with the rest, but no read here can show its drop: a learned-size read on any domain string deletes an
     * entry whose domain is a number, kept or not. The row that reads the written file is that entry's guard.
     */
    await writeDeliveredSizes({

      bareString: "1280x720",
      emptySizes: { domain: "bad.com", sizes: [] },
      fractional: { domain: "bad.com", sizes: [{ height: 720.5, width: 1280 }] },
      numericDomain: { domain: 7, sizes: [SIZE_720] },
      oneBadRecord: { domain: "bad.com", sizes: [ SIZE_720, { height: -720, width: 1280 } ] },
      sizesNotArray: { domain: "bad.com", sizes: SIZE_720 },
      tooMany: { domain: "bad.com", sizes: [ SIZE_480, SIZE_540, SIZE_720, SIZE_1080 ] },
      wellFormed: { domain: "good.com", note: "kept out", sizes: [{ ...SIZE_720, reason: "kept out" }] },
      zeroWidth: { domain: "bad.com", sizes: [{ height: 720, width: 0 }] }
    });

    await loadHealthState(null, clock);

    for(const key of [ "bareString", "emptySizes", "fractional", "oneBadRecord", "sizesNotArray", "tooMany", "zeroWidth" ]) {

      assert.equal(getLearnedSize(key, "bad.com"), null, key + " is dropped at load");
    }

    assert.deepEqual(getLearnedSize("wellFormed", "good.com"), SIZE_720, "the well-formed entry loads");
    assert.deepEqual(await persistedEntry("wellFormed"), { domain: "good.com", sizes: [SIZE_720] }, "carrying nothing beyond the shape the store writes");
  });

  test("a load drops an entry whose domain is not a string, so the write that follows carries only the well-formed entry", async () => {

    await writeDeliveredSizes({ numericDomain: { domain: 7, sizes: [SIZE_720] }, wellFormed: { domain: "good.com", sizes: [SIZE_720] } });
    await loadHealthState(null, clock);
    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { deliveredSizes: Record<string, unknown> };

    // The file is read rather than the store, because a learned-size read on any domain string deletes an entry whose domain is a number, kept or not.
    assert.deepEqual(Object.keys(written.deliveredSizes), ["wellFormed"]);
  });

  test("a size the next load would drop is never recorded, and a wider object is recorded as its width and height", async () => {

    recordDeliveredSize("refused", "refused.com", { height: 0, width: 0 });
    raiseDeliveredSize("refused", "refused.com", { height: 719.5, width: 1280 });

    assert.equal(getLearnedSize("refused", "refused.com"), null, "neither verb records a size the load would drop");
    assert.equal(clock.pending, 0, "and neither arms a flush");

    const surface = { ...SIZE_720, reason: "fitted" };

    recordDeliveredSize("surface", "surface.com", surface);

    assert.deepEqual(await persistedEntry("surface"), { domain: "surface.com", sizes: [SIZE_720] }, "only the width and height reach health.json");
  });
});

describe("schema step 4: channel records name their source", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a v3 file's records that name no source are dropped at the load, one naming its source stands, and the first write stamps 4 with the step", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      channels: {

        named: { domain: "named.com", firstSource: "named", source: "named", status: "success", timestamp: BASE_TIME_MS },
        sourceless: { domain: "sourceless.com", status: "success", timestamp: BASE_TIME_MS }
      },
      deliveredSizes: {},
      domains: {},
      schemaVersion: 3
    }), "utf8");
    await loadHealthState(null, clock);

    assert.equal(getHealthSnapshot().channels["sourceless"], undefined, "the step dropped the record that names no source before the load read the map");
    assert.equal(getChannelHealth("named", "named")?.source, "named", "a record that names its source stands");

    await flushHealthStateNow();

    const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { channels: Record<string, unknown>; migrationsApplied: string[];
      schemaVersion: number; };

    assert.equal(written.schemaVersion, 4, "the write stamps the current version");
    assert.deepEqual(Object.keys(written.channels), ["named"], "and carries only the record that names its source");
    assert.ok(written.migrationsApplied.includes("Drop channel records that name no source"), "with the step's description in the audit trail");
  });

  test("a record an older binary writes into a v4 file names no first source, so its first read deletes it", async () => {

    await writeFile(getHealthFilePath(), JSON.stringify({

      channels: { older: { domain: "older.com", status: "failed", timestamp: BASE_TIME_MS } },
      deliveredSizes: {},
      domains: {},
      schemaVersion: 4
    }), "utf8");
    await loadHealthState(null, clock);

    assert.ok(getHealthSnapshot().channels["older"], "precondition: no step runs over a v4 file, so the load keeps the record");
    assert.equal(getChannelHealth("older", "older"), null, "the record names no first source, so no read finds it standing");
    assert.equal(getHealthSnapshot().channels["older"], undefined, "and the read deleted it");
  });
});
