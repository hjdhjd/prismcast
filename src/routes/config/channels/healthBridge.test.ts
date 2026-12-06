/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthBridge.test.ts: Tests for the reactive bridge that translates health/auth state changes into channel table patches over SSE. The bridge enforces the
 * single-source-of-truth rule for channel row presentation - server renders, client applies. These tests assert the routing behavior, the affected-keys
 * resolution, the reach of the sign-in fan-out across rows the listing hides and across every source a row's walk or its editor names, the demotion memory's
 * patches, the snapshot-time catch-up patch, the changes naming a source no channel lists, and the unsubscribe contract.
 */

import { RECENT_FAILURE_MS, clearSourceFailure, recordSourceFailure, recordStreamLimit, resetSourceDemotion,
  setServiceStreamReader } from "../../../config/services/demotion.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildChannelTablePatch, readChannelRecord } from "./table.ts";
import { buildSnapshotChannelPatch, installHealthBridge, resolveAffectedKeys } from "./healthBridge.ts";
import { disablePredefinedChannels, enablePredefinedChannels } from "../../../config/channels/pageState.ts";
import { flushHealthStateNow, loadHealthState } from "../../../config/services/health/healthFile.ts";
import { getChannelListing, removeUserChannel } from "../../../config/channels/userChannels.ts";
import { getResolvedChannel, getSourceDomain, getSourceRows, getSourceSignInSubject, getUnlistedSources, mutateServiceOrder, readTuneWalk, setChannelSources,
  setServiceOrder } from "../../../config/services/services.ts";
import { initializeUserChannels, mutateChannels } from "../../../config/channels/store/loadedChannels.ts";
import { markSourceFailed, markSourcePlayed } from "../../../config/services/health/sourceHealth.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { BAND_WINDOW_MS } from "../../../config/services/health/healthRecords.ts";
import type { ChannelTablePatch } from "./table.shared.ts";
import type { HealthEvent } from "../../../config/services/health/healthFile.ts";
import type { MarkedTune } from "../../../config/services/health/sourceHealth.ts";
import type { SignInSubject } from "../../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../../config/paths.ts";
import { markSignInVerified } from "../../../config/services/health/signInHealth.ts";
import os from "node:os";
import path from "node:path";
import { subscribeToHealth } from "../../../config/services/health/health.ts";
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

/**
 * Builds what a tune of a source names in its result: the source's channel and domain as a tune of it resolves them.
 * @param sourceKey - The source's key.
 * @returns The marked tune.
 */
function tuneOfSource(sourceKey: string): MarkedTune {

  const channel = getResolvedChannel(sourceKey);

  assert.ok(channel, "precondition: the source resolves");

  return { channel, domain: getSourceDomain(sourceKey), source: sourceKey };
}

/**
 * Reads the row keys of each channelUpdate a status subscriber captured.
 * @param captured - The captured status events.
 * @returns Each patch's row keys, in emission order.
 */
function patchedKeys(captured: readonly { event: string; data: unknown }[]): string[][] {

  return captured.filter((entry) => entry.event === "channelUpdate").map((entry) => (entry.data as { rows: { key: string }[] }).rows.map(({ key }) => key));
}

describe("resolveAffectedKeys", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-keys-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope source and sign-in state maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns just the event's channelKey when no subject is supplied", () => {

    const keys = resolveAffectedKeys({ channelKey: "nbc", status: "success", subject: null, timestamp: 0 });

    assert.deepEqual(keys, ["nbc"]);
  });

  test("returns an empty array when neither channelKey nor subject is set (defensive against a malformed event)", () => {

    const keys = resolveAffectedKeys({ channelKey: "", status: "success", subject: null, timestamp: 0 });

    assert.deepEqual(keys, []);
  });

  test("returns just the channelKey when the subject matches no channels in the listing", () => {

    const keys = resolveAffectedKeys({ channelKey: "nbc", status: "success", subject: { domain: "no-channel-matches-this-domain.invalid", kind: "site" },
      timestamp: 0 });

    assert.deepEqual(keys, ["nbc"]);
  });

  test("includes every channel sharing the event's sign-in subject alongside the explicit channelKey, deduplicated", () => {

    // ABC is a multi-service predefined channel with site at abc.com. The canonical key resolves to the site service variant whose URL resolves to the site
    // abc.com, so an event for that site should include "abc" in the affected set. Also pass the same key as channelKey to verify Set-based dedup.
    const keys = resolveAffectedKeys({ channelKey: "abc", status: "success", subject: { domain: "abc.com", kind: "site" }, timestamp: 0 });

    assert.equal(new Set(keys).size, keys.length, "no duplicates");
    assert.ok(keys.includes("abc"), "channelKey present");
  });

  test("includes a row with no list chosen for the sign-in of any source its editor lists, a record standing or not, though its first source is elsewhere", () => {

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    try {

      const listed: SignInSubject = { id: "yttv", kind: "signIn" };
      const event = { channelKey: "", status: "needsLogin", subject: listed, timestamp: 0 } as const;

      assert.notDeepEqual(getSourceSignInSubject("abc-hulu"), listed, "precondition: the first source reads another sign-in");
      assert.deepEqual(readTuneWalk("abc").walk, ["abc-hulu"], "precondition: with no list chosen, the walk holds the first source alone");
      assert.ok(getSourceRows("abc").some(({ key }) => (key === "abc-yttv")), "precondition: the editor lists the YouTube TV source");
      assert.ok(resolveAffectedKeys(event).includes("abc"), "with no record standing, the row whose editor lists a source of the sign-in is re-rendered");

      markSourcePlayed("abc", tuneOfSource("abc-yttv"), null);

      assert.ok(resolveAffectedKeys(event).includes("abc"), "and so it is with a record naming that source");
    } finally {

      setChannelSources({});
    }
  });

  test("includes a row whose editor lists a switched-off source of the event's sign-in, which the walk leaves out", () => {

    setServiceOrder([ "hulu", "yttv" ]);
    setChannelSources({ abc: { off: ["abc-yttv"] } });

    try {

      const event = { channelKey: "", status: "needsLogin", subject: { id: "yttv", kind: "signIn" }, timestamp: 0 } as const;

      assert.equal(readTuneWalk("abc").walk.includes("abc-yttv"), false, "precondition: the walk leaves the switched-off source out");
      assert.ok(getSourceRows("abc").some(({ key, off }) => (key === "abc-yttv") && off), "precondition: the editor lists it, switched off");
      assert.ok(resolveAffectedKeys(event).includes("abc"), "the row whose editor draws the switched-off source's login chip is re-rendered");
    } finally {

      setChannelSources({});
    }
  });

  test("includes a row whose every listed source is switched off, since no tune can use it but its editor still draws each source's login chip", () => {

    setServiceOrder([ "hulu", "yttv" ]);
    setChannelSources({ abc: { off: getSourceRows("abc").map(({ key }) => key) } });

    try {

      const event = { channelKey: "", status: "needsLogin", subject: { id: "yttv", kind: "signIn" }, timestamp: 0 } as const;

      assert.deepEqual(readTuneWalk("abc").walk, [], "precondition: with every listed source off, no tune can use the channel");
      assert.ok(getSourceRows("abc").some(({ key, off }) => (key === "abc-yttv") && off), "precondition: the editor still lists YouTube TV, switched off");
      assert.ok(resolveAffectedKeys(event).includes("abc"), "the row whose editor draws that source's login chip is re-rendered");
    } finally {

      setChannelSources({});
    }
  });

  test("includes a row whose walk holds a later source of the event's sign-in, since a login there moves that source in the row's Sources cell", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    const later: SignInSubject = { id: "yttv", kind: "signIn" };
    const event = { channelKey: "", status: "needsLogin", subject: later, timestamp: 0 } as const;

    assert.notDeepEqual(getSourceSignInSubject("abc"), later, "precondition: the head of the rank reads another sign-in");
    assert.ok(resolveAffectedKeys(event).includes("abc"), "the row naming the later source is re-rendered");
  });

  test("reads which sources a row's walk holds without reading any source's reasons, since the walk orders those same sources", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    let declaredReads = 0;

    setServiceStreamReader({ declaredLimit: (): undefined => { declaredReads++; }, heldCount: (): number => 0 });
    readTuneWalk("abc");

    assert.ok(declaredReads > 0, "precondition: reading the walk asks the registered reader for each source's limit");

    declaredReads = 0;

    assert.ok(resolveAffectedKeys({ channelKey: "", status: "needsLogin", subject: { id: "yttv", kind: "signIn" }, timestamp: 0 }).includes("abc"),
      "the row naming the later source is re-rendered");
    assert.equal(declaredReads, 0, "and finding it asked no source's limit");
  });

  test("leaves out a row under a demoted head whose record names a source of the event's sign-in the list leaves out, since no chip shows an unlisted source", () => {

    // YouTube TV leaves the list after the tune that played there, so only the record names it: the walk, which the website's recent failure starts past its
    // head, holds no YouTube TV source, and the editor, which names an unlisted source in its foot line alone, draws no chip for one.
    setServiceOrder(["hulu"]);
    failRecently("abc");

    const event = { channelKey: "", status: "needsLogin", subject: { id: "yttv", kind: "signIn" }, timestamp: 0 } as const;

    assert.deepEqual(readTuneWalk("abc").walk, [ "abc-hulu", "abc" ], "precondition: the walk starts past the head and holds no YouTube TV source");

    markSourcePlayed("abc", tuneOfSource("abc-yttv"), null);

    assert.equal(readChannelRecord("abc")?.source, "abc-yttv", "precondition: the record, the source the channel last tuned, names the YouTube TV source");
    assert.equal(getSourceRows("abc").some(({ key }) => (key === "abc-yttv")), false, "precondition: the editor lists no YouTube TV source");
    assert.equal(resolveAffectedKeys(event).includes("abc"), false, "the row, which shows no YouTube TV source, is left out");
  });

  test("a YouTube TV event reaches a row on tv.youtube.com and none on a plain YouTube page alone, and the site youtube.com's event the reverse", async () => {

    // A channel the user adds on a plain YouTube page reads the site youtube.com, which no sign-in record holds, while ABC led by its YouTube TV source reads
    // YouTube TV's record, though both pages sit on one registrable domain.
    await mutateChannels((data) => { data.channels["bridge-youtube"] = { name: "Bridge YouTube", url: "https://www.youtube.com/@bridge/live" }; });
    setChannelSources({ abc: { first: ["abc-yttv"] } });

    try {

      const record = resolveAffectedKeys({ channelKey: "", status: "needsLogin", subject: { id: "yttv", kind: "signIn" }, timestamp: 0 });
      const site = resolveAffectedKeys({ channelKey: "", status: "needsLogin", subject: { domain: "youtube.com", kind: "site" }, timestamp: 0 });

      assert.ok(record.includes("abc"), "YouTube TV's event reaches the row led by its tv.youtube.com source");
      assert.equal(record.includes("bridge-youtube"), false, "and not the row on a plain YouTube page alone");
      assert.ok(site.includes("bridge-youtube"), "the site's event reaches the row on a plain YouTube page");
      assert.equal(site.includes("abc"), false, "and not the row led by a YouTube TV source");
    } finally {

      setChannelSources({});
    }
  });
});

describe("installHealthBridge", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-install-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope source and sign-in state maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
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

      markSourcePlayed("nbc", tuneOfSource("nbc"), null);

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

  test("the emitted patch carries the builder's render, standing above a patch built before the event", () => {

    // The page orders a status event's patch against a route's answer by this render, so the bridge's patch carries the one the builder gives every patch.
    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      const before = buildChannelTablePatch([]).render;

      markSourcePlayed("nbc", tuneOfSource("nbc"), null);

      const patch = captured.find((e) => e.event === "channelUpdate")?.data as ChannelTablePatch | undefined;

      assert.ok(patch, "precondition: the event emitted a patch");
      assert.equal(patch.render.run, before.run, "the patch names the process's run");
      assert.ok(patch.render.order > before.order, "and stands above the patch built before the event");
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

      markSourceFailed("nbc", tuneOfSource("nbc"), "failed");

      const channelUpdates = captured.filter((e) => e.event === "channelUpdate");

      assert.equal(channelUpdates.length, 1, "failure events route through the bridge same as successes");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("emits a patch for markSignInVerified even though the event carries an empty channelKey", () => {

    /* markSignInVerified fires when a sign-in action proves auth without tuning a specific channel (e.g., precaching landing succeeds). The event's channelKey
     * is empty, so the affected-keys logic must rely on the subject alone to enumerate sibling rows.
     */
    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      markSignInVerified({ domain: "abc.com", kind: "site" });

      const channelUpdates = captured.filter((e) => e.event === "channelUpdate");

      assert.equal(channelUpdates.length, 1, "subject-only events still produce a patch when the subject matches at least one channel");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("unsubscribe halts further emissions - the bridge stops responding once torn down", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    markSourcePlayed("nbc", tuneOfSource("nbc"), null);
    unsubscribeBridge();

    const beforeUnsubscribe = captured.filter((e) => e.event === "channelUpdate").length;

    try {

      markSourcePlayed("abc", tuneOfSource("abc"), null);

      const afterUnsubscribe = captured.filter((e) => e.event === "channelUpdate").length;

      assert.equal(afterUnsubscribe, beforeUnsubscribe, "no channelUpdate events fire after the bridge unsubscribes");
    } finally {

      unsubscribeStatus();
    }
  });

  test("a result patches its source's channel alone, another channel on the service untouched, while a play that verifies the sign-in sweeps the service", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      setServiceOrder(["hulu"]);

      const service = resolveAffectedKeys({ channelKey: "", status: "needsLogin", subject: { id: "hulu", kind: "signIn" }, timestamp: 0 });

      assert.ok(service.includes("abc") && (service.length > 1), "precondition: channels besides ABC read Hulu's sign-in");

      markSourceFailed("abc", tuneOfSource("abc-hulu"), "failed");
      markSourcePlayed("abc", tuneOfSource("abc-hulu"), null);

      assert.deepEqual(patchedKeys(captured), [ ["abc"], ["abc"] ], "a failure and a play that verifies nothing each patch the source's channel alone");

      markSourcePlayed("abc", tuneOfSource("abc-hulu"), { id: "hulu", kind: "signIn" });

      assert.deepEqual(patchedKeys(captured)[2]?.toSorted(), service.toSorted(), "a play that verifies the sign-in patches every channel reading it");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("a change naming a source whose channel was deleted while PrismCast runs patches no row and throws nothing, where its channel's row patched before", async () => {

    const clock = new TestClock();
    const captured: { event: string; data: unknown }[] = [];
    const key = "bridge-deleted-channel";
    const tune: MarkedTune = { channel: { url: "https://www.bridge-deleted.test/live" }, domain: "bridge-deleted.test", source: key };

    resetSourceDemotion(clock);
    await mutateChannels((data) => { data.channels[key] = { name: "Bridge Deleted", url: tune.channel.url }; });

    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      markSourceFailed(key, tune, "failed");

      assert.deepEqual(patchedKeys(captured), [[key]], "precondition: while the channel stands, its source's result patches its row");

      await mutateChannels((data) => { removeUserChannel(data.channels, key); });

      captured.length = 0;
      markSourceFailed(key, tune, "failed");
      recordSourceFailure({ channel: tune.channel, phrase: "did not find the channel", sourceKey: key });

      assert.deepEqual(patchedKeys(captured), [], "a result and a recent failure naming the deleted channel's source patch no row");
      assert.equal(buildSnapshotChannelPatch().rows.some((row) => row.key === key), false, "and the snapshot carries no row for it");

      clock.advance(RECENT_FAILURE_MS);

      assert.deepEqual(patchedKeys(captured), [], "nor does the recent failure's expiry");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("a band's lapse naming a source whose channel was deleted while PrismCast runs patches no row and throws nothing, though the lapse fires", async () => {

    const clock = new TestClock();
    const captured: { event: string; data: unknown }[] = [];
    const lapses: HealthEvent[] = [];
    const key = "bridge-lapsed-channel";
    const tune: MarkedTune = { channel: { url: "https://www.bridge-lapsed.test/live" }, domain: "bridge-lapsed.test", source: key };

    // The store on the row's clock, so the row moves the source's band window.
    await loadHealthState(null, clock);
    await mutateChannels((data) => { data.channels[key] = { name: "Bridge Lapsed", url: tune.channel.url }; });

    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeHealth = subscribeToHealth((event) => { if((event.source === key) && (event.status === undefined)) { lapses.push(event); } });
    const unsubscribeBridge = installHealthBridge();

    try {

      markSourceFailed(key, tune, "failed");

      assert.deepEqual(patchedKeys(captured), [[key]], "precondition: while the channel stands, its source's result patches its row");

      await mutateChannels((data) => { removeUserChannel(data.channels, key); });

      captured.length = 0;

      assert.doesNotThrow(() => { clock.advance(BAND_WINDOW_MS); }, "the lapse fires and throws nothing");
      assert.equal(lapses.length, 1, "precondition: the source's lapse fired once its failure left the window");
      assert.deepEqual(patchedKeys(captured), [], "and its change naming the deleted channel's source patches no row");
    } finally {

      unsubscribeBridge();
      unsubscribeHealth();
      unsubscribeStatus();

      // The advance fired the store's debounced write on the row's clock, so the row lands it before the data directory goes.
      await flushHealthStateNow();
    }
  });

  test("emits one patch of a source's channel for each change of the demotion memory, and none once torn down", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      const channel = getResolvedChannel("abc-hulu");

      assert.ok(channel, "precondition: the source resolves");
      failRecently("abc-hulu");
      clearSourceFailure({ channel, sourceKey: "abc-hulu" });

      assert.deepEqual(patchedKeys(captured), [ ["abc"], ["abc"] ], "the record and the clear each patch the source's channel alone");

      unsubscribeBridge();
      failRecently("abc-hulu");

      assert.equal(patchedKeys(captured).length, 2, "and a torn-down bridge patches nothing more");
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
      // Hulu's sources are the ones on hulu.com, so the rows an event of Hulu's sign-in reaches are the rows reading the domain.
      const reading = resolveAffectedKeys({ channelKey: "", status: "needsLogin", subject: { id: "hulu", kind: "signIn" }, timestamp: 0 });

      assert.equal(patches.length, 1, "the reading's turn patches once");
      assert.ok(patches[0]?.includes("abc"), "covering a channel whose walk holds a Hulu source");
      assert.deepEqual(patches[0]?.toSorted(), reading.toSorted(), "and exactly the channels whose row reads the domain");
    } finally {

      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("patches a row whose editor lists a switched-off source on a domain when that service's at-limit reading turns, though the walk leaves it out", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      setServiceOrder([ "hulu", "yttv" ]);
      setChannelSources({ abc: { off: ["abc-yttv"] } });

      assert.equal(readTuneWalk("abc").walk.includes("abc-yttv"), false, "precondition: the walk leaves the switched-off source out");

      recordStreamLimit({ domain: getSourceDomain("abc-yttv"), held: 0 });

      const patches = patchedKeys(captured);

      assert.equal(patches.length, 1, "the reading's turn patches once");
      assert.ok(patches[0]?.includes("abc"), "covering the row whose editor draws the switched-off source's at-limit chip");
    } finally {

      setChannelSources({});
      unsubscribeBridge();
      unsubscribeStatus();
    }
  });

  test("a source on a service the list leaves out patches no row of its channel, through its sign-in or its service's at-limit reading", () => {

    const captured: { event: string; data: unknown }[] = [];
    const unsubscribeStatus = subscribeToStatus((event, data) => { captured.push({ data, event }); });
    const unsubscribeBridge = installHealthBridge();

    try {

      setServiceOrder(["hulu"]);

      assert.ok(getUnlistedSources("abc").some(({ key }) => (key === "abc-yttv")), "precondition: the list leaves ABC's YouTube TV source out");

      markSignInVerified({ id: "yttv", kind: "signIn" });
      recordStreamLimit({ domain: getSourceDomain("abc-yttv"), held: 0 });

      const unlisted = patchedKeys(captured);

      // A listed source's sign-in patching ABC's row shows the capture sees a patch of that row when one comes.
      markSignInVerified({ id: "hulu", kind: "signIn" });

      assert.ok(patchedKeys(captured).at(-1)?.includes("abc"), "precondition: a listed source's sign-in patches ABC's row");
      assert.equal(unlisted.some((keys) => keys.includes("abc")), false, "the unlisted source's sign-in and reading patch no row of ABC, which shows neither");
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

    // Clear the module-scope source and sign-in state maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns a patch with an empty rows array when no health or sign-in state exists (fresh install case)", () => {

    const patch = buildSnapshotChannelPatch();

    assert.ok(patch, "patch returned");
    assert.ok(Array.isArray(patch.rows), "rows is an array");
    assert.deepEqual(patch.rows, [], "no rows when no health state");
  });

  test("the snapshot patch carries the builder's render, standing above a patch built before it", () => {

    // A page that connects orders the snapshot's patch against the answers it receives by this render, the empty patch of a fresh install included.
    const before = buildChannelTablePatch([]).render;
    const { render } = buildSnapshotChannelPatch();

    assert.equal(render.run, before.run, "the snapshot names the process's run");
    assert.ok(render.order > before.order, "and stands above the patch built before it");
  });

  test("returns a patch covering every channel touched by the in-memory health state (the channels of sources holding results + sign-in siblings)", () => {

    markSourcePlayed("nbc", tuneOfSource("nbc-hulu"), null);
    markSignInVerified({ domain: "abc.com", kind: "site" });

    const patch = buildSnapshotChannelPatch();

    assert.ok(patch.rows.length >= 1, "snapshot patch covers at least the channel of the source holding a result");
    assert.ok(patch.rows.some((r) => r.key === "nbc"), "snapshot patch covers the channel of the source holding a result");
  });

  test("the snapshot patch carries display rows and no edit form", () => {

    // The snapshot reaches every page that connects, so its rows carry display rows only, and the server builds a channel's edit form when the user opens Edit.
    markSourcePlayed("nbc", tuneOfSource("nbc"), null);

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

describe("sign-in fan-out across rows the listing hides", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bridge-hidden-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    // Clear the module-scope source and sign-in state maps by re-loading from the fresh (empty) data dir. Without this, in-memory state from prior tests
    // bleeds into the snapshot patch and the affected-keys resolution.
    await loadHealthState(null, new TestClock());
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a disabled predefined channel sharing the site stays in the affected set and the snapshot patch", async () => {

    /* A disabled row is hidden by a class rather than removed from the table, and the client applies an update to it wherever it sits. A fan-out that skipped
     * it would leave the operator toggling "show disabled" onto a health indicator frozen at whatever it showed when the row was last rendered. The catalog is
     * restored inside the test so the rows that follow see the same channel set this one started from.
     */
    await disablePredefinedChannels(["abc"]);

    try {

      const hidden = getChannelListing().find((entry) => entry.key === "abc");

      assert.equal(hidden?.enabled, false, "the channel is disabled, so the listing hides its row");

      const affected = resolveAffectedKeys({ channelKey: "", status: "success", subject: { domain: "abc.com", kind: "site" }, timestamp: 0 });

      assert.ok(affected.includes("abc"), "a disabled channel sharing the site belongs in the affected set");

      markSignInVerified({ domain: "abc.com", kind: "site" });

      assert.ok(buildSnapshotChannelPatch().rows.some((row) => row.key === "abc"), "the catch-up snapshot patch carries the disabled channel's row");
    } finally {

      await enablePredefinedChannels(["abc"]);
    }
  });

  test("a channel the service list excludes leaves the affected set and the snapshot patch, its row and editor showing none of its sources", async () => {

    /* The service list hides a row the same way the disabled flag does. "msg" is the channel to test it with because it carries only the DirecTV tag, so a
     * list naming another service excludes it; a channel carrying the "direct" tag could not be excluded by any list at all, since that tag counts as
     * enabled whatever the list says. With every source off the list, no tune can use the channel, so its login cell holds a placeholder and its editor lists
     * no source, and DirecTV's state reaches nothing the page draws for it.
     */
    await mutateServiceOrder(["hulu"]);

    try {

      const hidden = getChannelListing().find((entry) => entry.key === "msg");

      assert.equal(hidden?.availableByService, false, "the service list excludes the channel, so the listing hides its row");

      const affected = resolveAffectedKeys({ channelKey: "", status: "success", subject: { id: "directv", kind: "signIn" }, timestamp: 0 });

      assert.equal(affected.includes("msg"), false, "a channel off the service list leaves the affected set, though its key reads the sign-in");

      markSignInVerified({ id: "directv", kind: "signIn" });

      assert.equal(buildSnapshotChannelPatch().rows.some((row) => row.key === "msg"), false, "and the catch-up snapshot patch carries no row for it");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});
