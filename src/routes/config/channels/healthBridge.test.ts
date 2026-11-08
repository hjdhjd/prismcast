/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthBridge.test.ts: Tests for the reactive bridge that translates health/auth state changes into channel table patches over SSE. The bridge enforces the
 * single-source-of-truth rule for channel row presentation - server renders, client applies. These tests assert the routing behavior, the affected-keys
 * resolution, the reach of the domain fan-out across rows the listing hides and across every source a row's walk names, the demotion memory's patches, the
 * snapshot-time catch-up patch, and the unsubscribe contract.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildSnapshotChannelPatch, installHealthBridge, resolveAffectedKeys } from "./healthBridge.ts";
import { clearSourceFailure, recordSourceFailure, recordStreamLimit, resetSourceDemotion, setServiceStreamReader } from "../../../config/demotion.ts";
import { disablePredefinedChannels, enablePredefinedChannels, getChannelListing, initializeUserChannels } from "../../../config/userChannels.ts";
import { getAuthDomainForChannel, getResolvedChannel, mutateServiceOrder, readTuneWalk, setChannelSources, setServiceOrder } from "../../../config/services.ts";
import { loadHealthState, markChannelFailure, markChannelSuccess, markDomainAuth } from "../../../config/health.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../../config/paths.ts";
import os from "node:os";
import path from "node:path";
import { subscribeToStatus } from "../../../streaming/statusEmitter.ts";

// Every row starts with no list saved and an empty demotion memory and leaves them so, because each moves which sources a row's walk names.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  setServiceOrder([]);
  resetSourceDemotion();
});

/**
 * Records a recent failure of a source under the binding a tune of it reads, as a walk that failed it would.
 * @param sourceKey - The source's key.
 */
function failRecently(sourceKey: string): void {

  const channel = getResolvedChannel(sourceKey);

  assert.ok(channel, "precondition: the source resolves");
  recordSourceFailure({ channel, phrase: "did not find the channel", sourceKey });
}

describe("resolveAffectedKeys", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-keys-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope channelHealth and domainAuth maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns just the event's channelKey when no domain is supplied", () => {

    const keys = resolveAffectedKeys({ channelKey: "nbc", domain: "", status: "success", timestamp: 0 });

    assert.deepEqual(keys, ["nbc"]);
  });

  test("returns an empty array when neither channelKey nor domain is set (defensive against a malformed event)", () => {

    const keys = resolveAffectedKeys({ channelKey: "", domain: "", status: "success", timestamp: 0 });

    assert.deepEqual(keys, []);
  });

  test("returns just the channelKey when the domain matches no channels in the listing", () => {

    const keys = resolveAffectedKeys({ channelKey: "nbc", domain: "no-channel-matches-this-domain.invalid", status: "success", timestamp: 0 });

    assert.deepEqual(keys, ["nbc"]);
  });

  test("includes every channel sharing the event's resolved auth domain alongside the explicit channelKey, deduplicated", () => {

    // ABC is a multi-service predefined channel with site at abc.com. The canonical key resolves to the site service variant whose URL extracts to abc.com,
    // so an event for that domain should include "abc" in the affected set. Also pass the same key as channelKey to verify Set-based dedup.
    const keys = resolveAffectedKeys({ channelKey: "abc", domain: "abc.com", status: "success", timestamp: 0 });

    assert.equal(new Set(keys).size, keys.length, "no duplicates");
    assert.ok(keys.includes("abc"), "channelKey present");
  });

  test("includes a row whose standing record names a source on the event's domain, which its login icon reads, though its first source is elsewhere", () => {

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    try {

      const played = getAuthDomainForChannel("abc-yttv");
      const event = { channelKey: "", domain: played, status: "needsLogin", timestamp: 0 } as const;

      assert.notEqual(getAuthDomainForChannel("abc-hulu"), played, "precondition: the first source is on another domain");
      assert.equal(resolveAffectedKeys(event).includes("abc"), false, "precondition: with no record standing, the row reads nothing of that domain");

      markChannelSuccess("abc", { domain: played, firstSource: "abc-hulu", source: "abc-yttv" });

      assert.ok(resolveAffectedKeys(event).includes("abc"), "the row whose record names a source on the domain is re-rendered");
    } finally {

      setChannelSources({});
    }
  });

  test("includes a row whose walk holds a later source on the event's domain, since a login there moves that source in the row's Sources cell", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    const later = getAuthDomainForChannel("abc-yttv");
    const event = { channelKey: "", domain: later, status: "needsLogin", timestamp: 0 } as const;

    assert.notEqual(getAuthDomainForChannel("abc"), later, "precondition: the head of the rank is on another domain");
    assert.ok(resolveAffectedKeys(event).includes("abc"), "the row naming the later source is re-rendered");
  });

  test("reads which sources a row's walk holds without reading any source's reasons, since the walk orders those same sources", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    let declaredReads = 0;

    setServiceStreamReader({ declaredLimit: (): undefined => { declaredReads++; }, heldCount: (): number => 0 });
    readTuneWalk("abc");

    assert.ok(declaredReads > 0, "precondition: reading the walk asks the registered reader for each source's limit");

    declaredReads = 0;

    const later = getAuthDomainForChannel("abc-yttv");

    assert.ok(resolveAffectedKeys({ channelKey: "", domain: later, status: "needsLogin", timestamp: 0 }).includes("abc"),
      "the row naming the later source is re-rendered");
    assert.equal(declaredReads, 0, "and finding it asked no source's limit");
  });

  test("includes a row under a demoted head whose record, filed under the head of its rank, names a source on the event's domain the walk does not hold", () => {

    // YouTube TV leaves the list after the tune that played there, so only the record names it, and the website's recent failure moves the head of the walk.
    setServiceOrder(["hulu"]);
    failRecently("abc");

    const played = getAuthDomainForChannel("abc-yttv");
    const event = { channelKey: "", domain: played, status: "needsLogin", timestamp: 0 } as const;

    assert.deepEqual(readTuneWalk("abc").walk, [ "abc-hulu", "abc" ], "precondition: the walk starts past the head and holds no YouTube TV source");

    markChannelSuccess("abc", { domain: played, firstSource: "abc", source: "abc-yttv" });

    assert.ok(resolveAffectedKeys(event).includes("abc"), "the record read under the head of the rank names the event's domain");
  });
});

describe("installHealthBridge", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-install-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope channelHealth and domainAuth maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("emits a channelUpdate event with a ChannelTablePatch when a health event fires", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      markChannelSuccess("nbc", { domain: "nbc.com", firstSource: "nbc", source: "nbc" });

      const channelUpdates = captured.filter((e) => e.event === "channelUpdate");

      assert.equal(channelUpdates.length, 1, "exactly one channelUpdate emission per health event");

      const patch = channelUpdates[0]?.data as { rows: { action: string; key: string }[] } | undefined;

      assert.ok(patch, "patch payload present");
      assert.ok(patch.rows.length >= 1, "patch carries at least the row for the channelKey");
      assert.ok(patch.rows.some((r) => r.key === "nbc"), "patch includes the channelKey row");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("emits a patch for a failure event (the health icon and login button both reflect the new state)", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      markChannelFailure("nbc", { domain: "nbc.com", firstSource: "nbc", source: "nbc" });

      const channelUpdates = captured.filter((e) => e.event === "channelUpdate");

      assert.equal(channelUpdates.length, 1, "failure events route through the bridge same as successes");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("emits a patch for markDomainAuth even though the event carries an empty channelKey", () => {

    /* markDomainAuth fires when a domain action proves auth without tuning a specific channel (e.g., precaching landing succeeds). The event's channelKey is
     * empty, so the affected-keys logic must rely on the domain alone to enumerate sibling rows.
     */
    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      markDomainAuth("abc.com");

      const channelUpdates = captured.filter((e) => e.event === "channelUpdate");

      assert.equal(channelUpdates.length, 1, "domain-only events still produce a patch when the domain matches at least one channel");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("unsubscribe halts further emissions - the bridge stops responding once torn down", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    markChannelSuccess("nbc", { domain: "nbc.com", firstSource: "nbc", source: "nbc" });
    unsubscribeBridge();

    const beforeUnsubscribe = captured.filter((e) => e.event === "channelUpdate").length;

    try {

      markChannelSuccess("abc", { domain: "abc.com", firstSource: "abc", source: "abc" });

      const afterUnsubscribe = captured.filter((e) => e.event === "channelUpdate").length;

      assert.equal(afterUnsubscribe, beforeUnsubscribe, "no channelUpdate events fire after the bridge unsubscribes");
    } finally {

      unsubscribeStatus();
    }
  });

  test("emits one patch of a source's channel for each change of the demotion memory, and none once torn down", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();
    const rowKeys = (data: unknown): string[] => (data as { rows: { key: string }[] }).rows.map(({ key }) => key);
    const patchedKeys = (): string[][] => captured.filter((e) => e.event === "channelUpdate").map((e) => rowKeys(e.data));

    try {

      const channel = getResolvedChannel("abc-hulu");

      assert.ok(channel, "precondition: the source resolves");
      failRecently("abc-hulu");
      clearSourceFailure({ channel, sourceKey: "abc-hulu" });

      assert.deepEqual(patchedKeys(), [ ["abc"], ["abc"] ], "the record and the clear each patch the source's channel alone");

      unsubscribeBridge();
      failRecently("abc-hulu");

      assert.equal(patchedKeys().length, 2, "and a torn-down bridge patches nothing more");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("emits one patch of every channel whose row reads a domain when that service's at-limit reading turns", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();
    const rowKeys = (data: unknown): string[] => (data as { rows: { key: string }[] }).rows.map(({ key }) => key);

    try {

      setServiceOrder(["hulu"]);
      recordStreamLimit({ domain: "hulu.com", held: 0 });

      const patches = captured.filter((e) => e.event === "channelUpdate").map((e) => rowKeys(e.data));
      const reading = resolveAffectedKeys({ channelKey: "", domain: "hulu.com", status: "needsLogin", timestamp: 0 });

      assert.equal(patches.length, 1, "the reading's turn patches once");
      assert.ok(patches[0]?.includes("abc"), "covering a channel whose walk holds a Hulu source");
      assert.deepEqual(patches[0]?.toSorted(), reading.toSorted(), "and exactly the channels whose row reads the domain");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });
});

describe("buildSnapshotChannelPatch", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-snapshot-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope channelHealth and domainAuth maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns a patch with an empty rows array when no health or domain auth state exists (fresh install case)", () => {

    const patch = buildSnapshotChannelPatch();

    assert.ok(patch, "patch returned");
    assert.ok(Array.isArray(patch.rows), "rows is an array");
    assert.deepEqual(patch.rows, [], "no rows when no health state");
  });

  test("returns a patch covering every channel touched by the in-memory health state (channel entries + domain siblings)", () => {

    markChannelSuccess("nbc", { domain: "nbc.com", firstSource: "nbc", source: "nbc" });
    markDomainAuth("abc.com");

    const patch = buildSnapshotChannelPatch();

    assert.ok(patch.rows.length >= 1, "snapshot patch covers at least the explicitly-recorded channel");
    assert.ok(patch.rows.some((r) => r.key === "nbc"), "snapshot patch covers the recorded channelKey");
  });

  test("the snapshot patch carries display rows and no edit form", () => {

    // The snapshot reaches every page that connects, so its rows carry display rows only, and the server builds a channel's edit form when the user opens Edit.
    markChannelSuccess("nbc", { domain: "nbc.com", firstSource: "nbc", source: "nbc" });

    const row = buildSnapshotChannelPatch().rows.find((r) => r.key === "nbc");

    assert.ok(row?.action === "update", "the snapshot carries an update row for the recorded channel");
    assert.deepEqual(Object.keys(row).toSorted(), [ "action", "displayRow", "key" ], "the row carries no field beside its action, key and display row");
    assert.ok(row.displayRow.includes("id=\"display-row-nbc\""), "the row's HTML is nbc's display row");
    assert.equal(row.displayRow.includes("edit-channel-form-"), false, "the row's HTML holds no edit form");
  });

  test("covers the channel of every source the demotion memory holds a failure for, which a page that missed the change would show in its old order", () => {

    failRecently("abc-hulu");

    assert.deepEqual(buildSnapshotChannelPatch().rows.map(({ key }) => key), ["abc"], "the snapshot patch covers the failed source's channel");
  });

  test("covers every channel whose row reads a domain the demotion memory holds a stream limit for, which the health store holds nothing for", () => {

    setServiceOrder(["hulu"]);
    recordStreamLimit({ domain: "hulu.com", held: 0 });

    assert.ok(buildSnapshotChannelPatch().rows.some(({ key }) => (key === "abc")), "the snapshot patch covers a channel whose walk holds a Hulu source");
  });
});

describe("domain fan-out across rows the listing hides", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-hidden-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope channelHealth and domainAuth maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a disabled predefined channel sharing the domain stays in the affected set and the snapshot patch", async () => {

    /* A disabled row is hidden by a class rather than removed from the table, and the client applies an update to it wherever it sits. A fan-out that skipped
     * it would leave the operator toggling "show disabled" onto a health indicator frozen at whatever it showed when the row was last rendered. The catalog is
     * restored inside the test so the rows that follow see the same channel set this one started from.
     */
    await disablePredefinedChannels(["abc"]);

    try {

      const hidden = getChannelListing().find((entry) => entry.key === "abc");

      assert.equal(hidden?.enabled, false, "the channel is disabled, so the listing hides its row");

      const affected = resolveAffectedKeys({ channelKey: "", domain: "abc.com", status: "success", timestamp: 0 });

      assert.ok(affected.includes("abc"), "a disabled channel sharing the domain belongs in the affected set");

      markDomainAuth("abc.com");

      assert.ok(buildSnapshotChannelPatch().rows.some((row) => row.key === "abc"), "the catch-up snapshot patch carries the disabled channel's row");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("a channel the service list excludes stays in the affected set and the snapshot patch", async () => {

    /* The service list hides a row the same way the disabled flag does. "msg" is the channel to test it with because it carries only the DirecTV tag, so a
     * list naming another service excludes it; a channel carrying the "direct" tag could not be excluded by any list at all, since that tag counts as
     * enabled whatever the list says.
     */
    await mutateServiceOrder(["hulu"]);

    try {

      const hidden = getChannelListing().find((entry) => entry.key === "msg");

      assert.equal(hidden?.availableByService, false, "the service list excludes the channel, so the listing hides its row");

      const affected = resolveAffectedKeys({ channelKey: "", domain: "directv.com", status: "success", timestamp: 0 });

      assert.ok(affected.includes("msg"), "a channel off the service list sharing the domain belongs in the affected set");

      markDomainAuth("directv.com");

      assert.ok(buildSnapshotChannelPatch().rows.some((row) => row.key === "msg"), "the catch-up snapshot patch carries the row of the channel off the service list");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});
