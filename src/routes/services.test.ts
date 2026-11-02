/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.test.ts: Unit tests for the service channel discovery route in services.ts. setupServicesEndpoint registers GET /services/:slug/channels which
 * dispatches to a provider's discoverChannels function inside a temporary browser page. The full discovery walk requires a real Chrome browser and a live
 * service guide, and no automated suite covers it; the e2e suite covers only the route's error envelope. Here we cover the synchronous validation branches that
 * run before any browser interaction: unknown slug returns 404 with a descriptive error, and the documented response shape for the unknown-slug branch is
 * locked. We also cover the lineup annotation a provider's warm cache answers, which runs before any browser work too, against the real channel store in a temp
 * data directory: the alternatives each channel reports and the lineups a user override's :predefined entry and selection annotate a discovered channel in.
 * And we cover what a refresh answers, and what it logs, when its walk, stubbed at the route's injection point, finds nothing or fails, and the deferred re-attempt
 * each such walk arms on the route's own precaching collaborators; and what it answers and logs when it never walks, because another page of the service stayed
 * open past the wait's bound or a shutdown had begun, neither of which arms a re-attempt.
 */
import type { DiscoveredChannel, Nullable, ProviderModule } from "../types/index.ts";
import { PREDEFINED_SUFFIX, getServiceGroup, setEnabledServices } from "../config/services.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { armDeferredRetry, awaitProviderPageNotice, defaultPrecachingDeps, isProviderPageHeld, joinBackgroundRead, recordDiscoveryOutcome,
  withProviderGuidePage } from "../browser/precaching.ts";
import { initializeUserChannels, mutateChannels } from "../config/userChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { CONFIG } from "../config/index.ts";
import { LOG } from "../utils/index.ts";
import type { Server } from "node:http";
import type { ServiceDiscoveryDeps } from "./services.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import express from "express";
import { initializeDataDir } from "../config/paths.ts";
import os from "node:os";
import path from "node:path";
import { setupServicesEndpoint } from "./services.ts";

function makeServer(deps?: ServiceDiscoveryDeps): Promise<{ port: number; server: Server }> {

  const app = express();

  setupServicesEndpoint(app, deps);

  return new Promise((resolve, reject) => {

    const server = app.listen(0, "127.0.0.1", () => {

      const address = server.address() as AddressInfo;

      resolve({ port: address.port, server });
    });

    server.on("error", reject);
  });
}

function closeServer(server: Server): Promise<void> {

  return new Promise((resolve) => {

    // Every connection still open is closed first, so a row that fails with its request outstanding cannot hold the close, or the hook awaiting it, open.
    server.closeAllConnections();
    server.close(() => {

      resolve();
    });
  });
}

let sharedServer: Server;
let sharedPort = 0;

function urlFor(path: string): string {

  return "http://127.0.0.1:" + String(sharedPort) + path;
}

before(async () => {

  const created = await makeServer();

  sharedServer = created.server;
  sharedPort = created.port;
});

after(async () => {

  await closeServer(sharedServer);
});

describe("setupServicesEndpoint - GET /services/:slug/channels (unknown slug)", () => {

  test("returns 404 for an unknown service slug (locks the validation branch)", async () => {

    // Negative test: the handler calls getProviderBySlug() and returns 404 with a descriptive error before any browser interaction. This lets the test exercise
    // the route registration and validation pass-through without a real Chrome browser running.
    const res = await fetch(urlFor("/services/totally-not-a-real-service-x9z2/channels"));

    assert.equal(res.status, 404);
  });

  test("response body for unknown slug includes the slug name in the error message", async () => {

    // The error message is "Unknown service: <slug>." - we lock the format so a regression that loses the specific slug surfaces as a real diff.
    const res = await fetch(urlFor("/services/madeUpSlug/channels"));
    const body = await res.json() as { error: string };

    assert.match(body.error, /Unknown service/);
    assert.match(body.error, /madeUpSlug/);
  });

  test("emits Content-Type application/json for the 404 response", async () => {

    const res = await fetch(urlFor("/services/bogus/channels"));

    assert.match(res.headers.get("content-type") ?? "", /application\/json/);
    await res.json();
  });

  test("a path that does not match the documented :slug/channels shape falls through to Express's default 404", async () => {

    // Boundary: only /services/:slug/channels is registered. A nearby path like /services should not be picked up by this route.
    const res = await fetch(urlFor("/services"));

    assert.equal(res.status, 404);
    await res.text();
  });

  test("an empty slug segment falls through to Express's default 404 (path-to-regexp does not match)", async () => {

    // Boundary: an empty path segment for :slug doesn't satisfy path-to-regexp, so the route doesn't match. Express returns its default 404.
    const res = await fetch(urlFor("/services//channels"));

    assert.equal(res.status, 404);
    await res.text();
  });
});

describe("setupServicesEndpoint - GET /services/:slug/channels (refresh/lineup query parameters)", () => {

  test("refresh=true with unknown slug still returns 404 (validation runs before refresh handling)", async () => {

    // Boundary: the slug check is the first thing the handler does. The refresh=true branch runs only when a known provider is found, so unknown+refresh still
    // produces a 404 with the standard error.
    const res = await fetch(urlFor("/services/totally-not-a-real-service-x9z2/channels?refresh=true"));

    assert.equal(res.status, 404);
    await res.json();
  });

  test("lineup=true with unknown slug still returns 404", async () => {

    const res = await fetch(urlFor("/services/totally-not-a-real-service-x9z2/channels?lineup=true"));

    assert.equal(res.status, 404);
    await res.json();
  });
});

describe("setupServicesEndpoint - GET /services/:slug/channels (a refresh whose read finds nothing or fails answers the held lineup, marked incomplete)", () => {

  /* A refresh reads the guide afresh, and the provider keeps its lineup until a read replaces it, so a refresh whose walk comes back empty or fails leaves the
   * held lineup in place and answers it, marked by a response header so the caller knows the refresh did not complete. With nothing held, the answer is what
   * the walk gave: an empty list, or the error. A failed walk logs the discovery-failure warning once whichever answer it gets, and an empty one logs nothing,
   * since finding nothing is not a failure. Each row serves one request from a server of its own, its stub provider holding the lineup the row names and its
   * stub guide-page session answering or failing the walk.
   */
  const HELD = [{ channelSelector: "Held", name: "Held" }] as unknown as DiscoveredChannel[];
  const WALKED = [{ channelSelector: "Walked", name: "Walked" }] as unknown as DiscoveredChannel[];

  // The re-attempts the route's own failed walks armed, each with its slug, its cause, and whether it was handed the route's own precaching collaborators.
  let reattempts: (readonly [ string, string, boolean ])[] = [];

  beforeEach(() => {

    reattempts = [];
  });

  /**
   * Serves one refresh request against a stub provider and answers the response's status, refresh header and body.
   * @param walk - What the stub guide-page session does with the walk.
   * @param held - The lineup the stub provider's cache holds, or null.
   * @param overrides - The held-page check, the notice and the precaching collaborators a row drives itself, in place of the real ones.
   * @returns The response's status, its refresh header, and its parsed body.
   */
  async function refreshWith(walk: () => Promise<DiscoveredChannel[]>, held: Nullable<DiscoveredChannel[]>,
    overrides: Partial<Pick<ServiceDiscoveryDeps, "awaitProviderPageNotice" | "isProviderPageHeld" | "precachingDeps">> = {}):
  Promise<{ body: unknown; header: Nullable<string>; status: number }> {

    const provider = { getCachedChannels: (): Nullable<DiscoveredChannel[]> => held, label: "Stub Refresh", slug: "stub-refresh", strategy: {} } as unknown as
      ProviderModule;
    const created = await makeServer({

      armDeferredRetry: (armedProvider, cause, armedDeps): boolean => {

        reattempts.push([ armedProvider.slug, cause, armedDeps === defaultPrecachingDeps ]);

        return true;
      },
      awaitProviderPageNotice,
      getProviderBySlug: (): ProviderModule => provider,
      isProviderPageHeld,
      joinBackgroundRead,
      precachingDeps: defaultPrecachingDeps,
      recordDiscoveryOutcome,
      withProviderGuidePage: walk,
      ...overrides
    });

    try {

      const res = await fetch("http://127.0.0.1:" + String(created.port) + "/services/stub-refresh/channels?refresh=true");

      return { body: await res.json(), header: res.headers.get("x-prismcast-refresh"), status: res.status };
    } finally {

      await closeServer(created.server);
    }
  }

  test("a refresh whose walk comes back empty answers the held lineup, marked incomplete", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });

    assert.deepEqual(await refreshWith(async () => [], HELD), { body: HELD, header: "incomplete", status: 200 });
    assert.equal(warn.mock.callCount(), 0, "a walk that found nothing logs no failure");
    assert.deepEqual(reattempts, [[ "stub-refresh", "empty", true ]], "and arms the re-attempt for a read that found nothing, on the route's collaborators");
  });

  test("a refresh whose walk throws answers the held lineup, marked incomplete", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });

    assert.deepEqual(await refreshWith(async () => { throw new Error("The guide failed to render."); }, HELD), { body: HELD, header: "incomplete", status: 200 });
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Channel discovery failed for %s: %s.", "Stub Refresh", "The guide failed to render" ]],
      "the failure logs the discovery-failure warning once, as an error answer would");
    assert.deepEqual(reattempts, [[ "stub-refresh", "rejected", true ]], "and arms the re-attempt for a read that rejected, on the route's collaborators");
  });

  test("a refresh whose walk comes back empty with nothing held answers the empty list, unmarked", async () => {

    assert.deepEqual(await refreshWith(async () => [], null), { body: [], header: null, status: 200 });
  });

  test("a refresh whose walk throws with nothing held answers the error", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });

    const answer = await refreshWith(async () => { throw new Error("The guide failed to render."); }, null);

    assert.equal(answer.status, 500, "the failure is the answer");
    assert.equal(answer.header, null, "unmarked");
    assert.match((answer.body as { error: string }).error, /The guide failed to render/, "naming the walk's own error");
    assert.equal(warn.mock.callCount(), 1, "and the failure logs its warning exactly once");
  });

  test("a refresh whose walk reads the guide answers that read, unmarked, whatever is held", async () => {

    assert.deepEqual(await refreshWith(async () => WALKED, HELD), { body: WALKED, header: null, status: 200 });
    assert.deepEqual(reattempts, [], "a walk that read the guide arms no re-attempt");
  });

  /**
   * Serves one refresh request while another page of the service stays open past every wait: the held-page check always finds it, and each wait on the notice
   * lapses at once. The navigation timeout is raised for the request, so the bound the busy failure names shows it does not follow that timeout: it is the
   * document load's ceiling plus the held-page allowance.
   * @param held - The lineup the stub provider's cache holds, or null.
   * @returns The response, and the bound each wait was handed.
   */
  async function refreshBesideOpenPage(held: Nullable<DiscoveredChannel[]>): Promise<{ answer: { body: unknown; header: Nullable<string>; status: number };
    waits: number[]; }> {

    const original = CONFIG.streaming.navigationTimeout;
    const waits: number[] = [];

    CONFIG.streaming.navigationTimeout = 25000;

    try {

      const answer = await refreshWith(async () => { throw new Error("The walk ran beside the open page."); }, held, {

        awaitProviderPageNotice: async (_slug, { timeoutMs }): Promise<boolean> => {

          waits.push(timeoutMs);

          return false;
        },
        isProviderPageHeld: (): boolean => true,

        // A clock that stands still, so the bound the wait is handed reads exactly what the deadline leaves.
        precachingDeps: { ...defaultPrecachingDeps, clock: new TestClock() }
      });

      return { answer, waits };
    } finally {

      CONFIG.streaming.navigationTimeout = original;
    }
  }

  test("a refresh whose wait for another page of the service runs out answers the held lineup, marked incomplete, and arms nothing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });
    const { answer, waits } = await refreshBesideOpenPage(HELD);

    assert.deepEqual(answer, { body: HELD, header: "incomplete", status: 200 }, "the held lineup answers, marked incomplete");
    assert.deepEqual(waits, [80000], "the wait took the held-page bound, whatever the navigation timeout");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Channel discovery failed for %s: %s.", "Stub Refresh",
      "Another page of Stub Refresh stayed open for 80 seconds" ]], "the busy failure logs the discovery-failure warning, naming that bound in seconds");
    assert.deepEqual(reattempts, [], "and arms no re-attempt, since no walk ran");
  });

  test("a refresh whose wait for another page of the service runs out with nothing held answers the error", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });
    const { answer } = await refreshBesideOpenPage(null);

    assert.equal(answer.status, 500, "the busy failure is the answer");
    assert.equal((answer.body as { error: string }).error, "Channel discovery failed: Another page of Stub Refresh stayed open for 80 seconds.",
      "naming the bound in force");
    assert.equal(warn.mock.callCount(), 1, "and it logs its warning once");
    assert.deepEqual(reattempts, [], "and arms no re-attempt");
  });

  /**
   * Serves one refresh request during a graceful shutdown.
   * @param held - The lineup the stub provider's cache holds, or null.
   * @returns The response's status, its refresh header, and its parsed body.
   */
  async function refreshDuringShutdown(held: Nullable<DiscoveredChannel[]>): Promise<{ body: unknown; header: Nullable<string>; status: number }> {

    return refreshWith(async () => { throw new Error("The walk ran during the shutdown."); }, held,
      { precachingDeps: { ...defaultPrecachingDeps, isGracefulShutdown: (): boolean => true } });
  }

  // The sentence a read the shutdown declined carries, as formatError renders it in a log line.
  const SHUTDOWN_FAILURE = "PrismCast is shutting down, so the channel list for Stub Refresh was not read";

  test("a refresh during a graceful shutdown opens no page and answers the held lineup, marked incomplete, logging at debug", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* The failure's line is read from the mock's calls. */ });
    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });

    assert.deepEqual(await refreshDuringShutdown(HELD), { body: HELD, header: "incomplete", status: 200 }, "the held lineup answers, marked incomplete");
    assert.ok(debug.mock.calls.some((call) => (call.arguments[1] === "Channel discovery failed for %s: %s.") && (call.arguments[3] === SHUTDOWN_FAILURE)),
      "the shutdown failure logs at debug");
    assert.equal(warn.mock.callCount(), 0, "and warns nothing");
    assert.deepEqual(reattempts, [], "and arms no re-attempt");
  });

  test("a refresh during a graceful shutdown with nothing held answers the error, logging at debug", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });

    t.mock.method(LOG, "debug", () => { /* The failure's line is not under test here. */ });

    const answer = await refreshDuringShutdown(null);

    assert.equal(answer.status, 500, "the shutdown failure is the answer");
    assert.equal((answer.body as { error: string }).error, "Channel discovery failed: " + SHUTDOWN_FAILURE + ".", "naming the shutdown");
    assert.equal(warn.mock.callCount(), 0, "and warns nothing");
    assert.deepEqual(reattempts, [], "and arms no re-attempt");
  });
});

describe("setupServicesEndpoint - GET /services/:slug/channels (lineup annotation from a warm cache)", () => {

  /* A provider whose cache is warm answers a lineup request through annotateWithLineupState before any browser work, and the annotation reads the real channel
   * listing and service groups, which each row builds in a data directory of its own. The stub provider answers the hulu, sling and yttv slugs with one cached
   * channel whose selector the amcthrillers entries carry, and the discovery collaborators are the real ones, which the warm-cache branch never calls. The
   * catalog's amcthrillers defaults to its sling service beside its yttv variant, and a row that overrides it on hulu.com builds a user override group whose
   * entries are the custom canonical (tag hulu), its :predefined entry (tag sling) and amcthrillers-yttv (tag yttv).
   */

  interface LineupEntry {

    lineup?: { canonicalKey: string; currentTag: string; hasAlternatives: boolean };
  }

  const lineupChannels = [{ channelSelector: "AMC Thrillers", name: "AMC Thrillers" }] as unknown as DiscoveredChannel[];

  const lineupProvider = {

    getCachedChannels: (): DiscoveredChannel[] => lineupChannels,
    label: "Stub Lineup",
    slug: "stub-lineup",
    strategy: {}
  } as unknown as ProviderModule;

  let dir: string;
  let lineupPort = 0;
  let lineupServer: Server;

  before(async () => {

    const created = await makeServer({

      armDeferredRetry,
      awaitProviderPageNotice,
      getProviderBySlug: (slug: string): ProviderModule | undefined => ([ "hulu", "sling", "yttv" ].includes(slug) ? lineupProvider : undefined),
      isProviderPageHeld,
      joinBackgroundRead,
      precachingDeps: defaultPrecachingDeps,
      recordDiscoveryOutcome,
      withProviderGuidePage
    });

    lineupPort = created.port;
    lineupServer = created.server;
  });

  after(async () => {

    await closeServer(lineupServer);
  });

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-lineup-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  // The service filter is cleared and the data directory pointed back at os.tmpdir(), a directory that exists, before the row's directory is removed.
  afterEach(async () => {

    setEnabledServices([]);
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Fetches a service's lineup from the stub server and asserts the request succeeds.
   * @param slug - The service slug.
   * @returns The annotated channels.
   */
  async function fetchLineup(slug: string): Promise<LineupEntry[]> {

    const res = await fetch("http://127.0.0.1:" + String(lineupPort) + "/services/" + slug + "/channels?lineup=true");
    const body = await res.json() as LineupEntry[];

    assert.equal(res.status, 200);

    return body;
  }

  /**
   * Overrides amcthrillers on hulu.com, storing a service selection with the override when one is named, and asserts the user override group the write builds.
   * @param selection - The service selection to store for amcthrillers, or undefined to store none.
   */
  async function overrideOnHulu(selection?: string): Promise<void> {

    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { url: "https://www.hulu.com/live" };

      if(selection !== undefined) {

        data.serviceSelections["amcthrillers"] = selection;
      }
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");
  }

  test("hasAlternatives reads false while the browsed service is the one the channel falls back to with no selection", async () => {

    const sling = await fetchLineup("sling");
    const yttv = await fetchLineup("yttv");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the catalog's amcthrillers defaults to its sling service");
    assert.equal(sling[0].lineup.hasAlternatives, false, "removing the default service disables the channel");
    assert.equal(yttv[0]?.lineup?.hasAlternatives, true, "removing the yttv service leaves the sling default");
  });

  test("a stored :predefined selection keeps an alternative while the filter excludes the custom URL's service", async () => {

    await overrideOnHulu("amcthrillers" + PREDEFINED_SUFFIX);
    setEnabledServices(["sling"]);

    const sling = await fetchLineup("sling");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the selection reads as the sling service");
    assert.equal(sling[0].lineup.hasAlternatives, true, "removing sling falls back to the custom canonical, so the channel stays");
  });

  test("a stored :predefined selection reads as current in the predefined service's lineup and as a switch in the custom URL's", async () => {

    await overrideOnHulu("amcthrillers" + PREDEFINED_SUFFIX);

    const sling = await fetchLineup("sling");
    const hulu = await fetchLineup("hulu");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the sling lineup annotates the channel through the listing entry's own selector");
    assert.equal(hulu[0]?.lineup?.currentTag, "sling", "the hulu lineup annotates it through the custom canonical, as a switch");
  });

  test("the selector match never annotates a discovered channel through the :predefined entry", async () => {

    await overrideOnHulu();

    const sling = await fetchLineup("sling");
    const yttv = await fetchLineup("yttv");

    assert.equal(sling.length, 1, "the cached lineup is answered");
    assert.equal(sling[0]?.lineup, undefined, "the sling tag on the :predefined entry annotates nothing without a selection");
    assert.equal(yttv[0]?.lineup?.canonicalKey, "amcthrillers", "the loop goes on past the :predefined entry to the yttv variant");
  });
});
