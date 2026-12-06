/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * showInfo.test.ts: Unit tests for the show name and channel logo subsystem. showInfo.ts integrates with the Channels DVR API to discover the active DVR host,
 * fetch active recording jobs and program guide entries, and populate channel logos in two tiers. The module exposes a small public API (getDvrHost, setDvrHost,
 * getShowName, clearShowName, triggerShowNameUpdate, fetchFromDvr, getDeviceMappings, matchesM3uDevice, updateChannelLogo) plus the start/stop polling
 * lifecycle. Tests focus on the show-name cache, the DVR host accessor and its configuration write, fetchFromDvr's success, failure and lapse paths,
 * matchesM3uDevice's overlap boundaries, the device-mappings cache getDeviceMappings fills and stopShowInfoPolling clears, and the cache's refresh across a step
 * of the time of day. They start the polling only on a test clock, whose intervals fire only as a row advances it, and a stop with no polling started only clears
 * the caches. The DVR host is the running configuration's, and setDvrHost writes it through a process write, so each host row runs in a temporary data directory
 * of its own and boots the configuration from that directory's empty file through the real store; the rows covering a save that changes the host or the port run
 * in test/integration/streaming/show-info.test.ts.
 */

import { CONFIG, initializeConfiguration } from "../../config/settings/configuration.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { clearShowName, fetchFromDvr, getDeviceMappings, getDvrHost, getShowName, matchesM3uDevice, setDvrHost, startShowInfoPolling,
  stopShowInfoPolling } from "./showInfo.ts";
import { pendingBodyFetch, withTempDir } from "../../testing.helpers.ts";
import { registerStream, unregisterStream } from "../registry.ts";
import { DEFAULTS } from "../../config/settings/userConfig.ts";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import os from "node:os";
import { readConfig } from "../../config/settings/store/configFile.ts";

// The DVR request's own window, mirrored from showInfo.ts so a row advances exactly the bound the module arms.
const API_TIMEOUT_MS = 5000;

// The macrotask boundaries a drain crosses so a request chain the module fired without awaiting has run to completion before the next row starts.
const SETTLE_TURNS = 10;

// The Channels DVR port the defaults carry, which the running configuration holds in every row that does not change it.
const DEFAULT_DVR_PORT = DEFAULTS.channelsDvr.port;

// The most macrotask boundaries a row crosses while it waits for the logo populations a write started to complete.
const POPULATION_TURNS = 100;

/**
 * Runs a row in a data directory of its own: the configuration store reads and writes there, the configuration boots from that directory's empty file through
 * the real store, so CONFIG starts from the defaults with no DVR host, and the data directory points back at os.tmpdir(), a directory that exists, once the row
 * ends and its directory is removed.
 * @param row - The row's body.
 */
async function inDataDir(row: () => Promise<void>): Promise<void> {

  await withTempDir(async (dir) => {

    initializeDataDir(dir);

    try {

      await initializeConfiguration();
      await row();
    } finally {

      initializeDataDir(os.tmpdir());
    }
  });
}

/* Counts the debug lines carrying the module's fetch-failure template for one host - the line a lapse must not produce and a real failure must. The host narrows
 * the count to the calling row's own request, because the spy sits on a logger every row in the file shares.
 */
function failureLines(spy: ReturnType<typeof mock.method>, host: string): number {

  return spy.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Failed to fetch") && (call.arguments[3] === host)).length;
}

describe("getShowName / clearShowName", () => {

  test("returns the empty string for unknown stream IDs", () => {

    // The cache is a private Map keyed by stream ID. A never-set ID must surface as the empty string, not undefined - this is the contract the SSE status emitter
    // depends on for falling back to the empty string in StreamStatus.
    assert.equal(getShowName(999999), "");
  });

  test("clear is a no-op for an unknown ID", () => {

    // Negative test: cleanup paths in lifecycle.terminateStream call clearShowName for every stream regardless of whether a name was ever cached.
    assert.doesNotThrow(() => {

      clearShowName(999999);
    });
  });
});

describe("getDvrHost / setDvrHost", () => {

  let originalFetch: typeof globalThis.fetch;

  /* A write of a new host dispatches the handler, which starts the logo population without awaiting it, and its device-mapping request would otherwise reach
   * the sentinel host after the row has finished and log its failure during a later row. A stub answering every request with an empty listing lets that
   * population settle, silently, inside the row that started it; the drain before the restore is what keeps a late request from reaching the real fetch.
   */
  beforeEach(() => {

    originalFetch = globalThis.fetch;
    globalThis.fetch = (async (): Promise<Response> => new Response("[]", { status: 200 }));
  });

  afterEach(async () => {

    await settle(SETTLE_TURNS);
    globalThis.fetch = originalFetch;
  });

  test("getDvrHost answers the host the running configuration holds, and null while it holds none", async () => {

    await inDataDir(async () => {

      CONFIG.channelsDvr.host = "test-host-0.example.invalid";

      assert.equal(getDvrHost(), "test-host-0.example.invalid", "the running configuration's host is the DVR host");

      CONFIG.channelsDvr.host = "";

      assert.equal(getDvrHost(), null, "an empty host means no DVR host is known");
    });
  });

  test("setDvrHost writes the host into the file and the running configuration so getDvrHost surfaces it", async () => {

    await inDataDir(async () => {

      // Use a sentinel host that won't collide with real hostnames. The write also starts the logo population, which this row does not read and the stub above
      // answers.
      await setDvrHost("test-host-1.example.invalid");

      assert.equal((await readConfig()).config.channelsDvr?.host, "test-host-1.example.invalid", "the file holds the host once the call resolves");
      assert.equal(CONFIG.channelsDvr.host, "test-host-1.example.invalid", "the running configuration holds it too");
      assert.equal(getDvrHost(), "test-host-1.example.invalid");
    });
  });

  test("setDvrHost is safe to call twice with the same value - it does not change behavior", async () => {

    await inDataDir(async () => {

      await setDvrHost("test-host-2.example.invalid");
      await setDvrHost("test-host-2.example.invalid");

      assert.equal(getDvrHost(), "test-host-2.example.invalid");
    });
  });

  test("setDvrHost rejects colon-bearing inputs so post-migration drift cannot reintroduce host:port at runtime", async () => {

    /* The runtime safety net for the v3 migration's architectural cleanup. The schema migration splits any legacy host:port value at read time, but only on
     * disk - a future caller mistakenly passing "1.2.3.4:8089" through setDvrHost would silently reintroduce the embedded-port form into module state and (via
     * its write) onto disk. The colon-rejection in setDvrHost prevents that drift: colon-bearing inputs are dropped (with a debug log; not asserted here because
     * the observable contract is the absent state change). This test asserts both halves of the contract - a valid host updates state, a colon-bearing host does
     * not - so a refactor that loosens the rejection (e.g., to "strip the port portion") would fail loudly instead of silently undoing the migration's intent.
     */
    await inDataDir(async () => {

      await setDvrHost("1.2.3.4");

      assert.equal(getDvrHost(), "1.2.3.4", "a host-only input updates the running host");

      await setDvrHost("1.2.3.4:8089");

      assert.equal(getDvrHost(), "1.2.3.4", "a colon-bearing input leaves the running host unchanged - the prior accepted value is preserved");
      assert.equal(CONFIG.channelsDvr.host, "1.2.3.4", "and the running configuration with it");
      assert.equal((await readConfig()).config.channelsDvr?.host, "1.2.3.4", "and the file with it");
    });
  });

  test("calls naming one new host, started together, each write it and start a population, and a later call naming the running host starts none",
    async (t) => {

      /* The early return reads CONFIG, which a write moves only in its follow-up, so calls started in one turn each pass it: each writes the host, the second
       * changing nothing in the file, and each dispatches the handler, which starts a logo population. Once a write has committed, a call naming the running host
       * returns before it writes, so it starts no population. Each population logs one completion line at debug, which is what the row counts.
       */
      await inDataDir(async () => {

        const debug = t.mock.method(LOG, "debug", () => undefined);
        const populations = (): number => debug.mock.calls.filter((call) => String(call.arguments[1]).startsWith("Logo population complete")).length;

        await Promise.all([ setDvrHost("test-host-3.example.invalid"), setDvrHost("test-host-3.example.invalid") ]);

        assert.equal((await readConfig()).config.channelsDvr?.host, "test-host-3.example.invalid", "the file holds the host");
        assert.equal(CONFIG.channelsDvr.host, "test-host-3.example.invalid", "the running configuration holds the host");

        for(let turn = 0; (turn < POPULATION_TURNS) && (populations() < 2); turn++) {

          // eslint-disable-next-line no-await-in-loop -- the loop is the drain: each turn lets the populations the writes started run further.
          await settle();
        }

        assert.equal(populations(), 2, "each write dispatched the handler, and each dispatch started a population");

        await setDvrHost("test-host-3.example.invalid");
        await settle(SETTLE_TURNS);

        assert.equal(populations(), 2, "a call naming the running host writes nothing and starts no third population");
      });
    });
});

describe("fetchFromDvr", () => {

  let originalFetch: typeof globalThis.fetch;

  beforeEach(() => {

    originalFetch = globalThis.fetch;
  });

  afterEach(() => {

    globalThis.fetch = originalFetch;
    mock.reset();
  });

  test("returns the parsed JSON array on a 200 response", async () => {

    // Happy path: fetch resolves with status 200 and a JSON array body. The function returns the parsed array verbatim.
    globalThis.fetch = (async (): Promise<Response> => new Response(JSON.stringify([ { Name: "Show A" }, { Name: "Show B" } ]), { status: 200 }));

    const result = await fetchFromDvr<{ Name: string }>("dvr.example.invalid", DEFAULT_DVR_PORT, "/dvr/jobs");

    assert.equal(result.length, 2);
    assert.equal(result[0]?.Name, "Show A");
    assert.equal(result[1]?.Name, "Show B");
  });

  test("returns an empty array on a non-OK status (4xx, 5xx)", async () => {

    // Negative test: the function silently swallows non-OK status codes and surfaces an empty array. This is the failure-graceful contract - show name lookup
    // never breaks streaming.
    globalThis.fetch = (async (): Promise<Response> => new Response("Not found", { status: 404 }));

    const result = await fetchFromDvr<unknown>("dvr.example.invalid", DEFAULT_DVR_PORT, "/dvr/jobs");

    assert.deepEqual(result, []);
  });

  test("returns an empty array on a 500 status", async () => {

    globalThis.fetch = (async (): Promise<Response> => new Response("server error", { status: 500 }));

    const result = await fetchFromDvr<unknown>("dvr.example.invalid", DEFAULT_DVR_PORT, "/anything");

    assert.deepEqual(result, []);
  });

  test("returns an empty array when fetch throws (network error)", async () => {

    // Negative test: any thrown error from fetch (network down, DNS failure, etc.) is caught and surfaced as an empty array.
    const debug = mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    globalThis.fetch = (async (): Promise<Response> => {

      throw new Error("Network unreachable");
    });

    const result = await fetchFromDvr<unknown>("dvr.example.invalid", DEFAULT_DVR_PORT, "/anything");

    assert.deepEqual(result, []);

    // The other half of the silence contract: a failure that is not this fetch's own lapse still reports itself, so the silence below is selective rather than total.
    assert.equal(failureLines(debug, "dvr.example.invalid"), 1, "a real failure logs exactly one line");
  });

  test("stays silent and returns an empty array when its own bound lapses", async () => {

    /* An unreachable DVR is the ordinary case here, so a lapse of this fetch's own bound has to leave no line behind while every other failure still reports
     * itself. The bound carries the module's own error as its abort reason, which is what lets the catch tell the two apart by reference. The stub errors its
     * body only on the request signal's abort, so the bound also has to span the json() read for this row to end at all.
     */
    const clock = new TestClock();
    const debug = mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    mock.method(globalThis, "fetch", async (_url: string | URL, init?: RequestInit): Promise<Response> => pendingBodyFetch(init));

    const resultPromise = fetchFromDvr<unknown>("dvr.example.invalid", DEFAULT_DVR_PORT, "/anything", clock);

    assert.equal(clock.pending, 1, "the request's bound is armed on the clock it was handed");
    assert.deepEqual(clock.requested, [API_TIMEOUT_MS], "and it waits the DVR request's own window");

    // Let the headers land and the body read begin, so the advance below lapses a bound that is spanning an open body rather than an unstarted request.
    await settle();

    clock.advance(API_TIMEOUT_MS);

    assert.deepEqual(await resultPromise, [], "the lapsed bound abandons the open body and the call surfaces an empty array");
    assert.equal(clock.pending, 0, "and the bound was cancelled rather than left armed");
    assert.equal(failureLines(debug, "dvr.example.invalid"), 0, "the fetch's own lapse leaves no failure line behind");
  });

  test("constructs the URL from the host and the port it is handed, whatever port the running configuration holds", async () => {

    // The caller hands the port in, so a request made while a save is reconciled reaches the port the candidate names. The running configuration holds the
    // default port throughout, which is the negative control: a URL built from CONFIG would carry the default port.
    let observedUrl = "";

    globalThis.fetch = (async (input: Request | URL | string): Promise<Response> => {

      // The implementation passes a plain URL string, but fetch's type union admits Request and URL too. We narrow explicitly so eslint's no-base-to-string rule
      // does not fire on a record.toString() path that fetchFromDvr never exercises.
      observedUrl = (typeof input === "string") ? input : (input instanceof URL ? input.toString() : input.url);

      return new Response("[]", { status: 200 });
    });

    assert.equal(CONFIG.channelsDvr.port, DEFAULT_DVR_PORT, "precondition: the running configuration holds the default port");

    await fetchFromDvr<unknown>("192.168.1.99", 19191, "/devices");

    assert.equal(observedUrl, "http://192.168.1.99:19191/devices");
  });

  test("sends the Accept: application/json header", async () => {

    let observedHeaders: Headers | undefined;

    globalThis.fetch = (async (_input: Request | URL | string, init?: RequestInit): Promise<Response> => {

      observedHeaders = new Headers(init?.headers);

      return new Response("[]", { status: 200 });
    });

    await fetchFromDvr<unknown>("dvr.example.invalid", DEFAULT_DVR_PORT, "/dvr/jobs");

    assert.equal(observedHeaders?.get("accept"), "application/json");
  });
});

describe("getDeviceMappings / stopShowInfoPolling", () => {

  let originalFetch: typeof globalThis.fetch;

  beforeEach(() => {

    originalFetch = globalThis.fetch;
  });

  // The row's last read leaves its host's mappings cached, and the stop clears them, so no row after it starts from a filled cache.
  afterEach(() => {

    globalThis.fetch = originalFetch;
    stopShowInfoPolling();
  });

  test("stopShowInfoPolling clears the device mappings, so the next read for the host fetches them again", async () => {

    /* A read inside the refresh window is answered from the mappings cached for its host, with no request, so the request count after the stop tells a
     * cleared cache from one still holding the host's mappings. Every read passes the same instant, so no read finds the cached mappings aged out.
     */
    let requests = 0;

    globalThis.fetch = (async (): Promise<Response> => {

      requests++;

      return new Response("[]", { status: 200 });
    });

    await getDeviceMappings("dvr.example.invalid", DEFAULT_DVR_PORT, 0);
    await getDeviceMappings("dvr.example.invalid", DEFAULT_DVR_PORT, 0);

    assert.equal(requests, 1, "precondition: the second read inside the refresh window is answered from the cache");

    stopShowInfoPolling();

    await getDeviceMappings("dvr.example.invalid", DEFAULT_DVR_PORT, 0);

    assert.equal(requests, 2, "the read after the stop fetches the host's mappings again");
  });
});

describe("the device mappings' refresh across a step of the time of day", () => {

  /* The show-name poll tries each stream client's address for a DVR's device mappings, which a fetch holds for MAPPINGS_REFRESH_INTERVAL_MS of the polling clock's
   * elapsed time whatever the time of day does meanwhile. Each row starts the poll on a test clock beside a stream whose client stands at a documentation address,
   * so the poll's start fetches that address's mappings, steps the time of day, and walks the poll's ticks: the last tick short of the refresh interval reads the
   * mappings from the cache, and the tick at it fetches them again. The poll's intervals run on the test clock, so they fire only as the row advances it.
   */

  // Mirrors POLL_INTERVAL_MS and MAPPINGS_REFRESH_INTERVAL_MS in showInfo.ts, private to the module: the poll's cadence and the mapping cache's refresh window.
  const POLL_INTERVAL_MS = 30000;
  const MAPPINGS_REFRESH_INTERVAL_MS = 300000;

  // An hour, the step of the time of day each row takes.
  const WALL_STEP_MS = 3600000;

  // The stream's client, at an address set aside for documentation, which the poll's discovery tries as a DVR host.
  const CLIENT_ADDRESS = "192.0.2.10";

  let originalFetch: typeof globalThis.fetch;

  beforeEach(() => {

    originalFetch = globalThis.fetch;
  });

  // The stop disposes the poll's intervals and clears the mappings, and the drain before the restore keeps a request the poll started from reaching the real fetch.
  afterEach(async () => {

    stopShowInfoPolling();
    await settle(SETTLE_TURNS);
    globalThis.fetch = originalFetch;
  });

  /**
   * Starts the poll beside a stream with a client, steps the time of day, and counts the client address's mapping fetches at the ticks around the refresh interval.
   * @param stepMs - The step of the time of day, forward when positive.
   */
  async function readRefresh(stepMs: number): Promise<void> {

    await inDataDir(async () => {

      const clock = new TestClock();
      const entry = makeRegistryEntry({ clientAddress: CLIENT_ADDRESS });
      let mappingFetches = 0;

      globalThis.fetch = (async (input: Request | URL | string): Promise<Response> => {

        // The poll hands a plain URL string, and the narrowing reads the other members of fetch's union without a record's toString() path.
        const url = (typeof input === "string") ? input : (input instanceof URL ? input.toString() : input.url);

        if(url === ("http://" + CLIENT_ADDRESS + ":" + String(DEFAULT_DVR_PORT) + "/devices")) {

          mappingFetches++;
        }

        return new Response("[]", { status: 200 });
      });

      registerStream(entry);

      try {

        startShowInfoPolling(clock);
        await settle(SETTLE_TURNS);

        assert.equal(mappingFetches, 1, "precondition: the poll's start fetched the client address's mappings");

        clock.stepWall(stepMs);
        clock.advance(MAPPINGS_REFRESH_INTERVAL_MS - POLL_INTERVAL_MS);
        await settle(SETTLE_TURNS);

        assert.equal(mappingFetches, 1, "the last tick short of the refresh interval reads the mappings from the cache");

        clock.advance(POLL_INTERVAL_MS);
        await settle(SETTLE_TURNS);

        assert.equal(mappingFetches, 2, "the tick at the refresh interval fetches them again");
      } finally {

        stopShowInfoPolling();
        unregisterStream(entry.id);
      }
    });
  }

  test("the device mappings are fetched again at the refresh interval and not before when the time of day steps forward an hour", async () => {

    await readRefresh(WALL_STEP_MS);
  });

  test("the device mappings are fetched again at the refresh interval and not before when the time of day steps back an hour", async () => {

    await readRefresh(-WALL_STEP_MS);
  });
});

describe("matchesM3uDevice", () => {

  test("matches at exactly 80% overlap", () => {

    // Device and prismcast sets are both size 5, sharing 4 entries (a, b, c, d). maxSize is 5, so overlapRatio is exactly 0.8. The accept test is
    // `!(overlapRatio < 0.8)`, which must accept the boundary value itself - a regression to `overlapRatio >= 0.8` would also pass this case, but a strict
    // `overlapRatio > 0.8`, which rejects the boundary, would not.
    const deviceChannelIds = new Set([ "a", "b", "c", "d", "f" ]);
    const prismcastChannelKeys = new Set([ "a", "b", "c", "d", "e" ]);

    const overlap = matchesM3uDevice(deviceChannelIds, prismcastChannelKeys);

    assert.equal(overlap.overlapCount, 4);
    assert.equal(overlap.maxSize, 5);
    assert.equal(overlap.overlapRatio, 0.8);
    assert.equal(overlap.matches, true);
  });

  test("does not match just below 80% overlap", () => {

    // Negative path: the passing gate is exercised elsewhere (getDeviceMappings' own integration coverage); this test locks the reject branch.
    // 3 of 5 keys overlap (a, b, c), giving overlapRatio 0.6 - well under the 0.8 threshold.
    const deviceChannelIds = new Set([ "a", "b", "c" ]);
    const prismcastChannelKeys = new Set([ "a", "b", "c", "d", "e" ]);

    const overlap = matchesM3uDevice(deviceChannelIds, prismcastChannelKeys);

    assert.equal(overlap.overlapCount, 3);
    assert.equal(overlap.maxSize, 5);
    assert.equal(overlap.overlapRatio, 0.6);
    assert.equal(overlap.matches, false);
  });

  test("matches on full overlap with ratio 1", () => {

    // Identical sets: every key overlaps, and neither set has an extra entry to dilute the ratio.
    const deviceChannelIds = new Set([ "a", "b", "c" ]);
    const prismcastChannelKeys = new Set([ "a", "b", "c" ]);

    const overlap = matchesM3uDevice(deviceChannelIds, prismcastChannelKeys);

    assert.equal(overlap.overlapCount, 3);
    assert.equal(overlap.maxSize, 3);
    assert.equal(overlap.overlapRatio, 1);
    assert.equal(overlap.matches, true);
  });

  test("a superset device dilutes the ratio via the larger maxSize denominator", () => {

    // Every prismcast key (a, b, c, d) is found in the device, so a denominator drawn from the smaller (prismcast) set would wrongly report 100% overlap.
    // The device carries two extra channels (e, f) that PrismCast does not have, so maxSize must be drawn from the larger device set (6), yielding
    // overlapRatio 4/6 - below the 0.8 threshold. This asserts Math.max(deviceChannelIds.size, prismcastChannelKeys.size) as the denominator rather than either
    // set's size alone.
    const deviceChannelIds = new Set([ "a", "b", "c", "d", "e", "f" ]);
    const prismcastChannelKeys = new Set([ "a", "b", "c", "d" ]);

    const overlap = matchesM3uDevice(deviceChannelIds, prismcastChannelKeys);

    assert.equal(overlap.overlapCount, 4);
    assert.equal(overlap.maxSize, 6);
    assert.ok(overlap.overlapRatio < 0.8);
    assert.equal(overlap.matches, false);
  });

  test("both-empty sets yield a NaN ratio that is treated as a match", () => {

    // Edge case: 0 overlapping keys divided by a maxSize of 0 is NaN in JavaScript. `!(NaN < 0.8)` evaluates to true, so the function accepts this case -
    // this is why the implementation is written as a negated less-than rather than `overlapRatio >= 0.8` (`NaN >= 0.8` is false, which would reject). In
    // practice getDeviceMappings never reaches this function with an empty deviceChannelIds, because it continues past any device whose Channels list is
    // empty before calling matchesM3uDevice - this test documents the predicate's own boundary behavior in isolation.
    const deviceChannelIds = new Set<string>();
    const prismcastChannelKeys = new Set<string>();

    const overlap = matchesM3uDevice(deviceChannelIds, prismcastChannelKeys);

    assert.equal(overlap.overlapCount, 0);
    assert.equal(overlap.maxSize, 0);
    assert.ok(Number.isNaN(overlap.overlapRatio));
    assert.equal(overlap.matches, true);
  });
});
