/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.test.ts: Unit tests for the snapshot, the change subscription and the verbs of Chrome's version record in health.ts.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { flushHealthStateNow, loadHealthState } from "./healthFile.ts";
import { getChromeVersionRecord, getHealthSnapshot, noteChromeLaunchVersion, subscribeToHealth } from "./health.ts";
import { markSignInNeedsLogin, markSignInVerified } from "./signInHealth.ts";
import { markSourceFailed, markSourcePlayed } from "./sourceHealth.ts";
import { signInOf, site } from "./signInHealth.helpers.ts";
import { LOG } from "../../../utils/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { getHealthFilePath } from "../../paths.ts";
import { readFile } from "node:fs/promises";
import { tuneOn } from "./sourceHealth.helpers.ts";
import { useHealthStoreOnClock } from "./healthFile.helpers.ts";

// The reference instant every clock in this file counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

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

  test("returns each source's newest result, each sign-in record's state and each site's", () => {

    markSourceFailed("snap-channel", tuneOn("snap.com", "snap-source"), "failed");
    clock.advance(1000);
    markSourcePlayed("snap-channel", tuneOn("snap.com", "snap-source"), null);
    markSignInVerified(site("only-domain.com"));
    markSignInNeedsLogin(signInOf("only-record"), { ask: "zipCode" });

    // Lock the shape of the snapshot. The maps are objects keyed by source, by record id and by site domain; a source's value is its newest result, and a
    // record's or a site's its status-bearing entry.
    assert.deepEqual(getHealthSnapshot(), {

      signIns: { "only-record": { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS + 1000 } },
      sites: { "only-domain.com": { status: "verified", timestamp: BASE_TIME_MS + 1000 } },
      sources: { "snap-source": { at: BASE_TIME_MS + 1000, outcome: "played" } }
    });
  });

  test("includes a needs-sign-in entry past the TTL window (needsLogin is exempt from the snapshot prune)", () => {

    /* TTL-exemption assertion for the bulk prune path. getHealthSnapshot calls pruneExpiredEntries before serializing; the state maps' isSignInStateExpired call is
     * the mutation under test - an age-only predicate there would delete the aged needsLogin entry and the snapshot below would omit it.
     */
    markSignInNeedsLogin(site("snap-needs-login.test"));
    markSignInNeedsLogin(signInOf("snap-needs-login"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    const { signIns, sites } = getHealthSnapshot();

    assert.deepEqual(sites["snap-needs-login.test"], { status: "needsLogin", timestamp: BASE_TIME_MS }, "the aged needsLogin site survives the snapshot prune");
    assert.deepEqual(signIns["snap-needs-login"], { status: "needsLogin", timestamp: BASE_TIME_MS }, "and so does the aged needsLogin record");
  });

  test("excludes stale entries (older than TTL) from the snapshot", () => {

    markSourcePlayed("stale-channel", tuneOn("stale.com", "stale-source"), site("stale.com"));

    clock.advance(8 * 24 * 60 * 60 * 1000);

    const snapshot = getHealthSnapshot();

    assert.equal(snapshot.sources["stale-source"], undefined);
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

    markSourcePlayed("sub-test-1", tuneOn("x.com"), site("x.com"));
    assert.equal(calls, 1, "subscribed callback fired");

    unsubscribe();

    markSourcePlayed("sub-test-2", tuneOn("x.com"), site("x.com"));
    assert.equal(calls, 1, "after unsubscribe, callback no longer fires");
  });
});

describe("Chrome's version", () => {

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
   * Lands every write made so far and reads the Chrome version record health.json holds.
   * @returns The record as the file holds it, or undefined when the file holds none.
   */
  async function persistedChrome(): Promise<unknown> {

    await flushHealthStateNow();

    return (JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { chrome?: unknown }).chrome;
  }

  test("a first launch saves its version with no previous one and logs nothing, the same version saves nothing, and a new version after a restart saves the " +
    "previous one and the date and logs once", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    // Each load counts a change of its own, which a flush lands before the note, so the write each read below finds is the one the note asked for.
    await flushHealthStateNow();
    noteChromeLaunchVersion("Chrome/150.0.0.0");

    assert.deepEqual(await persistedChrome(), { version: "Chrome/150.0.0.0" }, "a launch with no saved version saves its own with no previous one");

    noteChromeLaunchVersion("Chrome/150.0.0.0");

    assert.equal(await flushHealthStateNow(), false, "a launch on the saved version leaves nothing to write");

    // A restart reads the record back, so the launch after it compares against the version the run before it saved.
    await loadHealthState(null, clock);
    await flushHealthStateNow();
    clock.advance(60000);
    noteChromeLaunchVersion("Chrome/151.0.0.0");

    const upgraded = { upgrade: { at: BASE_TIME_MS + 60000, from: "Chrome/150.0.0.0" }, version: "Chrome/151.0.0.0" };

    assert.deepEqual(await persistedChrome(), upgraded, "a launch on a new version saves it with the previous one and the instant of the launch");
    assert.deepEqual(getChromeVersionRecord(), upgraded, "and the record reads back as saved");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments), [[ "Chrome was upgraded from %s to %s.", "Chrome/150.0.0.0", "Chrome/151.0.0.0" ]],
      "one line names the previous version and the new one, and only the upgrade logs");
  });
});
