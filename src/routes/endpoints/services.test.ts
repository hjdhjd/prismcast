/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.test.ts: Unit tests for the service channel discovery route in services.ts. setupServicesEndpoint registers GET /services/:slug/channels which
 * dispatches to a provider's discoverChannels function inside a temporary browser page. The full discovery walk requires a real Chrome browser and a live
 * service guide, and no automated suite covers it; the integration suite covers only the route's error envelope. Here we cover the synchronous validation branches that
 * run before any browser interaction: unknown slug returns 404 with a descriptive error, and the documented response shape for the unknown-slug branch is
 * locked. We also cover the lineup annotation a provider's warm cache answers, which runs before any browser work too, against the real channel store in a temp
 * data directory: the alternatives each channel reports, the service each channel reads as current, and the lineups a user override's :predefined entry annotates a
 * discovered channel in.
 * And we cover what a refresh answers, and what it logs, when its walk, stubbed at the route's injection point, finds nothing or fails, and the deferred re-attempt
 * each such walk arms on the route's own precaching collaborators; and what it answers and logs when it never walks, because another page of the service stayed
 * open past the wait's bound or a shutdown had begun, neither of which arms a re-attempt. And we cover the answer for a service that needs a login: the empty
 * list a request with nothing cached and no read running is answered with at once, and the login header every read the recorder judges logged out carries.
 */

import type { DiscoveredChannel, LoginVerdict, Nullable, ProviderModule } from "../../types/index.ts";
import { PREDEFINED_SUFFIX, getServiceGroup, setServiceOrder } from "../../config/services/services.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { awaitBackgroundPageNotice, isBackgroundPageHeld } from "../../browser/background/backgroundPage.ts";
import { initializeUserChannels, mutateChannels } from "../../config/channels/store/loadedChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { GuideRead } from "../../browser/background/lineup/guideRead.ts";
import { LOG } from "../../utils/index.ts";
import type { Page } from "puppeteer-core";
import type { Server } from "node:http";
import type { ServiceDiscoveryDeps } from "./services.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { armDeferredRetry } from "../../browser/background/precaching.ts";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import { defaultPrecachingDeps } from "../../browser/background/precachingDeps.ts";
import express from "express";
import { initializeDataDir } from "../../config/paths.ts";
import { joinBackgroundRead } from "../../browser/background/lineup/guideRead.ts";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import os from "node:os";
import path from "node:path";
import { providerNeedsLogin } from "../../browser/tuning/channelSelection.ts";
import { recordDiscoveryOutcome } from "../../browser/background/lineup/outcome.ts";
import { serviceChannelsPath } from "./services.shared.ts";
import { setupServicesEndpoint } from "./services.ts";
import { withProviderGuidePage } from "../../browser/background/lineup/guideWalk.ts";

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
    const res = await fetch(urlFor(serviceChannelsPath("totally-not-a-real-service-x9z2")));

    assert.equal(res.status, 404);
  });

  test("response body for an unknown slug states the rule a service must meet", async () => {

    // The refusal states the rule the slug broke in one sentence and repeats nothing the request sent, so the slug is absent from it.
    const res = await fetch(urlFor(serviceChannelsPath("madeUpSlug")));
    const body = await res.json() as { error: string };

    assert.equal(body.error, "The service must be one PrismCast can discover channels from.");
  });

  test("emits Content-Type application/json for the 404 response", async () => {

    const res = await fetch(urlFor(serviceChannelsPath("bogus")));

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
    const res = await fetch(urlFor(serviceChannelsPath("totally-not-a-real-service-x9z2", { refresh: true })));

    assert.equal(res.status, 404);
    await res.json();
  });

  test("lineup=true with unknown slug still returns 404", async () => {

    const res = await fetch(urlFor(serviceChannelsPath("totally-not-a-real-service-x9z2", { lineup: true })));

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
   * Serves one refresh request against a stub provider and answers the response's status, refresh header and body. The stub guide-page session runs the route's
   * afterWalk hook on the walk's answer as the real one does, the recorder a stand-in that writes nothing, and the answer reads as the whole lineup when the walk
   * found channels unless the row says otherwise.
   * @param walk - What the stub guide-page session does with the walk.
   * @param held - The lineup the stub provider's cache holds, or null.
   * @param overrides - The held-page check, the notice and the precaching collaborators a row drives itself, in place of the real ones.
   * @param options - Whether a walk that found channels read the whole lineup, and whether the request asks for the refresh, which it does unless the row says
   *   otherwise. A request without the refresh finds nothing at its first cache check, the one that sends it to the walk, and the lineup at any later one.
   * @returns The response's status, its refresh header, and its parsed body.
   */
  async function refreshWith(walk: () => Promise<DiscoveredChannel[]>, held: Nullable<DiscoveredChannel[]>,
    overrides: Partial<Pick<ServiceDiscoveryDeps, "awaitBackgroundPageNotice" | "isBackgroundPageHeld" | "joinBackgroundRead" | "precachingDeps">> = {},
    { complete = true, refresh = true }: { complete?: boolean; refresh?: boolean } = {}): Promise<{ body: unknown; header: Nullable<string>; status: number }> {

    let checks = 0;

    const stub = { getCachedChannels: (): Nullable<DiscoveredChannel[]> => ((refresh || (checks++ > 0)) ? held : null), label: "Stub Refresh",
      slug: "stub-refresh", strategy: {} };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
    const created = await makeServer({

      armDeferredRetry: (armedProvider, cause, armedDeps): boolean => {

        reattempts.push([ armedProvider.slug, cause, armedDeps === defaultPrecachingDeps ]);

        return true;
      },
      awaitBackgroundPageNotice,
      getProviderBySlug: (): ProviderModule => provider,
      isBackgroundPageHeld,
      joinBackgroundRead,
      precachingDeps: defaultPrecachingDeps,
      providerNeedsLogin: (): boolean => false,
      recordDiscoveryOutcome: async (): Promise<LoginVerdict> => "unconfirmed",
      withProviderGuidePage: async (_provider, options): Promise<DiscoveredChannel[]> => {

        const channels = await walk();

        await options?.afterWalk?.({} as unknown as Page, { channels, complete: complete && (channels.length > 0) });

        return channels;
      },
      ...overrides
    });

    try {

      const res = await fetch("http://127.0.0.1:" + String(created.port) + serviceChannelsPath("stub-refresh", { refresh }));

      return { body: await res.json(), header: res.headers.get("x-prismcast-refresh"), status: res.status };
    } finally {

      await closeServer(created.server);
    }
  }

  test("a refresh whose walk comes back empty answers the held lineup, marked incomplete", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });

    assert.deepEqual(await refreshWith(async () => [], HELD), { body: HELD, header: "incomplete", status: 200 });
    assert.equal(warn.mock.callCount(), 0, "a walk that found nothing logs no failure");
    assert.deepEqual(reattempts, [[ "stub-refresh", "incomplete", true ]], "and arms the re-attempt for a read that found nothing, on the route's collaborators");
  });

  test("a walk of the route's own short of the whole lineup answers what it read with nothing held, and arms the re-attempt", async () => {

    assert.deepEqual(await refreshWith(async () => WALKED, null, {}, { complete: false }), { body: WALKED, header: null, status: 200 });
    assert.deepEqual(reattempts, [[ "stub-refresh", "incomplete", true ]], "the read short of the whole lineup armed the re-attempt, on the route's collaborators");
  });

  test("a refresh whose walk falls short of the whole lineup answers the held lineup, marked incomplete, and logs no failure", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Any warning is read from the mock's calls. */ });

    assert.deepEqual(await refreshWith(async () => WALKED, HELD, {}, { complete: false }), { body: HELD, header: "incomplete", status: 200 });
    assert.equal(warn.mock.callCount(), 0, "a read short of the lineup logs no failure");
    assert.deepEqual(reattempts, [[ "stub-refresh", "incomplete", true ]], "and arms the re-attempt");
  });

  test("a refresh that joins a background read short of the whole lineup answers the held lineup, marked incomplete, and arms nothing", async () => {

    const answer = await refreshWith(async () => { throw new Error("The walk ran beside the background read."); }, HELD,
      { joinBackgroundRead: (): Promise<GuideRead> => Promise.resolve({ channels: WALKED, complete: false, verdict: "confirmed" }) });

    assert.deepEqual(answer, { body: HELD, header: "incomplete", status: 200 }, "the joined read's mark reaches the refresh");
    assert.deepEqual(reattempts, [], "and the background read applies its own outcome policy");
  });

  test("a request without refresh=true answers what its walk read, short of the whole lineup or not", async () => {

    assert.deepEqual(await refreshWith(async () => WALKED, HELD, {}, { complete: false, refresh: false }), { body: WALKED, header: null, status: 200 },
      "the held lineup answers a refresh alone");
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
   * document load's ceiling plus the longest renewal hold a sign-in record declares plus the held-page margin.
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

        awaitBackgroundPageNotice: async (_slug, { timeoutMs }): Promise<boolean> => {

          waits.push(timeoutMs);

          return false;
        },
        isBackgroundPageHeld: (): boolean => true,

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
    assert.deepEqual(waits, [125000], "the wait took the held-page bound, whatever the navigation timeout");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "Channel discovery failed for %s: %s.", "Stub Refresh",
      "Another page of Stub Refresh stayed open for 125 seconds" ]], "the busy failure logs the discovery-failure warning, naming that bound in seconds");
    assert.deepEqual(reattempts, [], "and arms no re-attempt, since no walk ran");
  });

  test("a refresh whose wait for another page of the service runs out with nothing held answers the error", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* The failure's warning is read from the mock's calls. */ });
    const { answer } = await refreshBesideOpenPage(null);

    assert.equal(answer.status, 500, "the busy failure is the answer");
    assert.equal((answer.body as { error: string }).error, "Channel discovery failed: Another page of Stub Refresh stayed open for 125 seconds.",
      "naming the bound in force");
    assert.equal(warn.mock.callCount(), 1, "and it logs its warning once");
    assert.deepEqual(reattempts, [], "and arms no re-attempt");
  });

  // The wait's deadline is a monotonic reading of the clock, so what a later pass's wait is handed is what the deadline leaves whatever the time of day does.
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a pass after a notice waits what the held-page bound leaves when the time of day steps " + direction + " an hour during the first wait", async (t) => {

      const clock = new TestClock();
      const waits: number[] = [];

      t.mock.method(LOG, "warn", () => { /* The busy failure's warning is read by the rows above. */ });

      // The first wait runs 30 seconds and the time of day steps during it, then the notice comes with the page still open; the second wait lapses at once.
      const answer = await refreshWith(async () => { throw new Error("The walk ran beside the open page."); }, HELD, {

        awaitBackgroundPageNotice: async (_slug, { timeoutMs }): Promise<boolean> => {

          waits.push(timeoutMs);

          if(waits.length > 1) {

            return false;
          }

          clock.stepWall(stepMs);
          clock.advance(30000);

          return true;
        },
        isBackgroundPageHeld: (): boolean => true,
        precachingDeps: { ...defaultPrecachingDeps, clock }
      });

      assert.deepEqual(waits, [ 125000, 95000 ], "the second wait is handed what the bound leaves after the first wait's 30 seconds");
      assert.deepEqual(answer, { body: HELD, header: "incomplete", status: 200 }, "and its lapse answers the held lineup, marked incomplete");
    });
  }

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

describe("setupServicesEndpoint - GET /services/:slug/channels (a service that needs a login)", () => {

  /* A service marked as needing a login, with nothing cached and no read of it running, is answered an empty list at once with the login header, and every
   * read the recorder judges logged out carries the same header beside the answer the existing rules give. Each row serves its requests from a server of its
   * own: the stub provider holds the lineup the row names, the login flag answers what the row sets, the stub guide-page session runs the route's afterWalk on
   * the walk's channels as the real session does, and the stub recorder answers the row's verdict, so the row reads which verdict reached the answer.
   */
  const HELD = [{ channelSelector: "Held", name: "Held" }] as unknown as DiscoveredChannel[];
  const WALKED = [{ channelSelector: "Walked", name: "Walked" }] as unknown as DiscoveredChannel[];

  // The line the flag's answer logs at debug, as the route writes it.
  const FLAG_ANSWER_LINE = "%s needs a login and holds no channel lineup, so the request is answered without reading its guide.";

  /**
   * What a row sets: whether the service is flagged, the lineup its cache holds, the lineup validator its provider declares, none unless the row names one, the
   * walk's channels or the deferred it waits on, and the recorder's verdict.
   */
  interface LoginRow {

    readonly flagged: boolean;
    readonly held: Nullable<DiscoveredChannel[]>;
    readonly validatePrecache?: (channels: DiscoveredChannel[]) => boolean;
    readonly verdict: LoginVerdict;
    readonly walk: () => Promise<DiscoveredChannel[]>;
  }

  /**
   * The answer to one request, read whole: its status, the login and refresh headers, and its parsed body.
   */
  interface LoginAnswer {

    readonly body: unknown;
    readonly login: Nullable<string>;
    readonly refresh: Nullable<string>;
    readonly status: number;
  }

  /**
   * Starts a server whose route reads the row's stubs, and counts what the route did with them.
   * @param row - What the row sets.
   * @returns The request function, the counts of walks, recordings and re-attempts, the barriers for the first walk's start and the second cache check, and the
   *   server's close.
   */
  async function loginServer(row: LoginRow): Promise<{ close: () => Promise<void>; reattempted: () => number; recorded: () => number;
    request: (options?: { readonly refresh?: boolean }) => Promise<LoginAnswer>; secondCheck: Promise<void>; walkStarted: Promise<void>; walks: () => number; }> {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const secondCheck = Promise.withResolvers<void>();
    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const walkStarted = Promise.withResolvers<void>();

    let checks = 0;
    let recorded = 0;
    let reattempted = 0;
    let walks = 0;

    const stub = { getCachedChannels: (): Nullable<DiscoveredChannel[]> => {

      if(++checks === 2) {

        secondCheck.resolve();
      }

      return row.held;
    }, label: "Stub Login", slug: "stub-login", strategy: {}, validatePrecache: row.validatePrecache };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    const created = await makeServer({

      armDeferredRetry: (): boolean => {

        reattempted++;

        return true;
      },
      awaitBackgroundPageNotice,
      getProviderBySlug: (): ProviderModule => provider,
      isBackgroundPageHeld: (): boolean => false,
      joinBackgroundRead: (): Nullable<Promise<GuideRead>> => null,
      precachingDeps: defaultPrecachingDeps,
      providerNeedsLogin: (): boolean => row.flagged,
      recordDiscoveryOutcome: async (): Promise<LoginVerdict> => {

        recorded++;

        return row.verdict;
      },
      withProviderGuidePage: async (_provider, options): Promise<DiscoveredChannel[]> => {

        walks++;
        walkStarted.resolve();

        const channels = await row.walk();

        await options?.afterWalk?.({} as unknown as Page, { channels, complete: channels.length > 0 });

        return channels;
      }
    });

    return {

      close: async (): Promise<void> => closeServer(created.server),
      reattempted: (): number => reattempted,
      recorded: (): number => recorded,
      request: async (options?: { readonly refresh?: boolean }): Promise<LoginAnswer> => {

        const res = await fetch("http://127.0.0.1:" + String(created.port) + serviceChannelsPath("stub-login", options));

        return { body: await res.json(), login: res.headers.get("x-prismcast-login"), refresh: res.headers.get("x-prismcast-refresh"), status: res.status };
      },
      secondCheck: secondCheck.promise,
      walkStarted: walkStarted.promise,
      walks: (): number => walks
    };
  }

  test("a request for a service marked as needing a login, with nothing cached and no read running, answers an empty list at once, marked, walking nothing",
    async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* The flag's line is read from the mock's calls. */ });
      const server = await loginServer({ flagged: true, held: null, verdict: "unconfirmed", walk: async () => WALKED });

      try {

        assert.deepEqual(await server.request(), { body: [], login: "needed", refresh: null, status: 200 }, "the empty list, marked as needing a login");
        assert.equal(server.walks(), 0, "with no walk");
        assert.equal(server.recorded(), 0, "nothing recorded");
        assert.equal(server.reattempted(), 0, "and no re-attempt armed");
        assert.ok(debug.mock.calls.some((call) => (call.arguments[0] === "precache") && (call.arguments[1] === FLAG_ANSWER_LINE) &&
          (call.arguments[2] === "Stub Login")), "the answer logs its line at debug, naming the service");
      } finally {

        await server.close();
      }
    });

  test("the same request for a flagged service whose provider declares a lineup validator walks once and answers the walk's channels, marked as needing a " +
    "login when the walk answers logged out", async () => {

    for(const [ verdict, login ] of [ [ "loggedOut", "needed" ], [ "unconfirmed", null ] ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each verdict's server answers its request and closes before the next verdict's starts.
      const server = await loginServer({ flagged: true, held: null, validatePrecache: (): boolean => false, verdict, walk: async () => WALKED });

      try {

        // eslint-disable-next-line no-await-in-loop -- As above.
        assert.deepEqual(await server.request(), { body: WALKED, login, refresh: null, status: 200 }, verdict + ": the walk's channels, its verdict deciding the header");
        assert.equal(server.walks(), 1, verdict + ": after one walk");
        assert.equal(server.recorded(), 1, verdict + ": whose verdict the recorder gave");
      } finally {

        // eslint-disable-next-line no-await-in-loop -- As above.
        await server.close();
      }
    }
  });

  test("a request for a flagged service with a lineup cached answers that lineup, unmarked", async () => {

    const server = await loginServer({ flagged: true, held: HELD, verdict: "loggedOut", walk: async () => WALKED });

    try {

      assert.deepEqual(await server.request(), { body: HELD, login: null, refresh: null, status: 200 }, "the cached lineup, with no login header");
      assert.equal(server.walks(), 0, "and no walk");
    } finally {

      await server.close();
    }
  });

  test("a refresh for a flagged service reads the guide, and its logged-out verdict marks the empty answer", async () => {

    const server = await loginServer({ flagged: true, held: null, verdict: "loggedOut", walk: async () => [] });

    try {

      assert.deepEqual(await server.request({ refresh: true }), { body: [], login: "needed", refresh: null, status: 200 },
        "the walk's empty list, marked from the read's verdict");
      assert.equal(server.walks(), 1, "the flag never answers a refresh, which walked the guide once");
      assert.equal(server.recorded(), 1, "and recorded its read");
    } finally {

      await server.close();
    }
  });

  test("a refresh with a held lineup whose read is judged logged out answers the held lineup, marked incomplete and as needing a login", async () => {

    const server = await loginServer({ flagged: false, held: HELD, verdict: "loggedOut", walk: async () => [] });

    try {

      assert.deepEqual(await server.request({ refresh: true }), { body: HELD, login: "needed", refresh: "incomplete", status: 200 },
        "the held lineup, marked incomplete and as needing a login");
    } finally {

      await server.close();
    }
  });

  test("a request's own walk the recorder judges logged out answers its channels with the login header", async () => {

    const server = await loginServer({ flagged: false, held: null, verdict: "loggedOut", walk: async () => [] });

    try {

      assert.deepEqual(await server.request(), { body: [], login: "needed", refresh: null, status: 200 }, "the walk's empty list, marked from its verdict");
      assert.equal(server.walks(), 1, "after the request's own walk");
    } finally {

      await server.close();
    }
  });

  test("requests coalesced onto a walk the recorder judges logged out each carry the login header", async () => {

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const server = await loginServer({ flagged: false, held: null, verdict: "loggedOut", walk: async () => gate.promise });

    try {

      const first = server.request();

      // The second request is sent once the first has started its walk, and the walk is released only once the second has checked the cache, from which it runs
      // into the coalesce block with nothing to await, so it coalesces onto the first one's entry.
      await server.walkStarted;

      const second = server.request();

      await server.secondCheck;

      gate.resolve([]);

      const answers = await Promise.all([ first, second ]);

      assert.deepEqual(answers, [ { body: [], login: "needed", refresh: null, status: 200 }, { body: [], login: "needed", refresh: null, status: 200 } ],
        "each request is marked from the one read's verdict");
      assert.equal(server.walks(), 1, "which one walk answered");
    } finally {

      await server.close();
    }
  });

  for(const [ verdict, walked ] of [ [ "confirmed", WALKED ], [ "unconfirmed", [] ] ] as const) {

    test("a walk the recorder judges " + verdict + " answers unmarked", async () => {

      const server = await loginServer({ flagged: false, held: null, verdict, walk: async () => [...walked] });

      try {

        assert.deepEqual(await server.request(), { body: [...walked], login: null, refresh: null, status: 200 }, "the walk's channels, with no login header");
      } finally {

        await server.close();
      }
    });
  }
});

describe("setupServicesEndpoint - GET /services/:slug/channels (lineup annotation from a warm cache)", () => {

  /* A provider whose cache is warm answers a lineup request through annotateWithLineupState before any browser work, and the annotation reads the real channel
   * listing and service groups, which each row builds in a data directory of its own. The stub provider answers the hulu, sling and yttv slugs with one cached
   * channel whose selector the amcthrillers entries carry, and the discovery collaborators are the real ones, which the warm-cache branch never calls. The
   * catalog's amcthrillers defaults to its sling service beside its yttv variant, and a row that overrides it on hulu.com builds a user override group whose
   * entries are the custom canonical (tag hulu), its :predefined entry (tag sling) and amcthrillers-yttv (tag yttv). A row reading a catalog channel that holds no other
   * service caches the bloombergoriginals channel in its place.
   */

  interface LineupEntry {

    lineup?: { canonicalKey: string; currentService: string; currentTag: string; hasAlternatives: boolean };
  }

  const lineupChannels = [{ channelSelector: "AMC Thrillers", name: "AMC Thrillers" }] as unknown as DiscoveredChannel[];
  const bloombergChannels = [{ channelSelector: "Bloomberg Originals", name: "Bloomberg Originals" }] as unknown as DiscoveredChannel[];

  let cachedChannels = lineupChannels;

  const lineupStub = {

    getCachedChannels: (): DiscoveredChannel[] => cachedChannels,
    label: "Stub Lineup",
    slug: "stub-lineup",
    strategy: {}
  };
  const lineupProvider = { ...lineupStub, signIn: makeSignIn(lineupStub) } as unknown as ProviderModule;

  let dir: string;
  let lineupPort = 0;
  let lineupServer: Server;

  before(async () => {

    const created = await makeServer({

      armDeferredRetry,
      awaitBackgroundPageNotice,
      getProviderBySlug: (slug: string): ProviderModule | undefined => ([ "hulu", "sling", "yttv" ].includes(slug) ? lineupProvider : undefined),
      isBackgroundPageHeld,
      joinBackgroundRead,
      precachingDeps: defaultPrecachingDeps,
      providerNeedsLogin,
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

    cachedChannels = lineupChannels;
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-lineup-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
  });

  // The service list is cleared and the data directory pointed back at os.tmpdir(), a directory that exists, before the row's directory is removed.
  afterEach(async () => {

    setServiceOrder([]);
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Fetches a service's lineup from the stub server and asserts the request succeeds.
   * @param slug - The service slug.
   * @returns The annotated channels.
   */
  async function fetchLineup(slug: string): Promise<LineupEntry[]> {

    const res = await fetch("http://127.0.0.1:" + String(lineupPort) + serviceChannelsPath(slug, { lineup: true }));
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

        data.channelSources["amcthrillers"] = { first: [selection] };
      }
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");
  }

  test("hasAlternatives reads true while the channel holds an entry on another service", async () => {

    const sling = await fetchLineup("sling");
    const yttv = await fetchLineup("yttv");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the catalog's amcthrillers defaults to its sling service");
    assert.equal(sling[0].lineup.hasAlternatives, true, "removing the default service leaves the yttv variant");
    assert.equal(yttv[0]?.lineup?.hasAlternatives, true, "removing the yttv service leaves the sling default");
  });

  test("hasAlternatives reads true for a predefined channel with no other service, because the remove only turns its entry off", async () => {

    cachedChannels = bloombergChannels;

    const yttv = await fetchLineup("yttv");

    assert.equal(yttv[0]?.lineup?.canonicalKey, "bloombergoriginals");
    assert.equal(yttv[0].lineup.hasAlternatives, true);
  });

  test("hasAlternatives reads false for a user channel with no entry on another service and true for one with an entry there", async () => {

    await mutateChannels((data) => {

      data.channels["single-service"] = { channelSelector: "AMC Thrillers", name: "Single Service", url: "https://www.hulu.com/live" };
    });

    assert.equal((await fetchLineup("hulu"))[0]?.lineup?.hasAlternatives, false, "the channel the remove would delete");

    await mutateChannels((data) => {

      data.channels["single-service-other"] = { canonicalKey: "single-service", url: "https://example.test/other" };
    });

    assert.equal((await fetchLineup("hulu"))[0]?.lineup?.hasAlternatives, true, "the channel the remove would keep");
  });

  test("a channel with every source off reads no current service, whichever lineup is browsed", async () => {

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { off: [ "amcthrillers", "amcthrillers-yttv" ] };
    });

    const sling = await fetchLineup("sling");
    const yttv = await fetchLineup("yttv");

    assert.equal(sling[0]?.lineup?.currentTag, "", "the sling lineup reads it as current nowhere");
    assert.equal(sling[0].lineup.hasAlternatives, true, "a predefined channel stays");
    assert.equal(yttv[0]?.lineup?.currentTag, "", "the yttv lineup reads it as current nowhere");
  });

  test("the current service's label reads empty only for a channel with no eligible source, its sources off or the list leaving them out", async () => {

    const label = async (): Promise<string | undefined> => (await fetchLineup("yttv"))[0]?.lineup?.currentService;

    assert.notEqual(await label(), "", "a channel with a source to tune names its service");

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { off: ["amcthrillers-yttv"] };
    });

    assert.notEqual(await label(), "", "and one source off leaves another to name");

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { off: [ "amcthrillers", "amcthrillers-yttv" ] };
    });

    assert.equal(await label(), "", "every source off leaves none");

    await mutateChannels((data) => {

      delete data.channelSources["amcthrillers"];
    });

    setServiceOrder(["hulu"]);

    assert.equal(await label(), "", "and so does a list leaving every source out");
  });

  test("a single-service channel with its source off reads no current service on its own lineup", async () => {

    await mutateChannels((data) => {

      data.channelSources["bloombergoriginals"] = { off: ["bloombergoriginals"] };
    });

    cachedChannels = bloombergChannels;

    assert.equal((await fetchLineup("yttv"))[0]?.lineup?.currentTag, "");
  });

  test("a channel reads as current on any service whose entry its order holds, whatever leads the order", async () => {

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { first: ["amcthrillers-yttv"] };
    });

    assert.equal((await fetchLineup("sling"))[0]?.lineup?.currentTag, "sling", "the sling entry follows the named source");
    assert.equal((await fetchLineup("yttv"))[0]?.lineup?.currentTag, "yttv", "the named source reads as current on its own service");
  });

  test("a channel whose entry on the browsed service is off reads the tag of the source it tunes first", async () => {

    await mutateChannels((data) => {

      data.channelSources["amcthrillers"] = { off: ["amcthrillers"] };
    });

    assert.equal((await fetchLineup("sling"))[0]?.lineup?.currentTag, "yttv");
  });

  test("a channel whose entry on the browsed service is left off the service list reads the tag of the source it tunes first", async () => {

    setServiceOrder(["sling"]);

    assert.equal((await fetchLineup("yttv"))[0]?.lineup?.currentTag, "sling");
  });

  test("a stored :predefined name keeps an alternative while the list excludes the custom URL's service", async () => {

    await overrideOnHulu("amcthrillers" + PREDEFINED_SUFFIX);
    setServiceOrder(["sling"]);

    const sling = await fetchLineup("sling");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the name reads as the sling service");
    assert.equal(sling[0].lineup.hasAlternatives, true, "removing sling turns its entry off, so the channel stays");
  });

  test("a stored :predefined name reads as current on the predefined service's lineup and on the custom URL's", async () => {

    await overrideOnHulu("amcthrillers" + PREDEFINED_SUFFIX);

    const sling = await fetchLineup("sling");
    const hulu = await fetchLineup("hulu");

    assert.equal(sling[0]?.lineup?.currentTag, "sling", "the sling lineup annotates the channel through the original's own selector");
    assert.equal(hulu[0]?.lineup?.currentTag, "hulu", "the hulu lineup annotates it through the custom canonical, whose entry the order holds");
  });

  test("the selector match annotates a discovered channel through the :predefined entry when nothing else is on the service", async () => {

    await overrideOnHulu();

    const sling = await fetchLineup("sling");
    const yttv = await fetchLineup("yttv");

    assert.equal(sling.length, 1, "the cached lineup is answered");
    assert.equal(sling[0]?.lineup?.canonicalKey, "amcthrillers", "the original answers for its service, so the sling lineup finds the channel");
    assert.equal(yttv[0]?.lineup?.canonicalKey, "amcthrillers", "the yttv variant answers for its own");
  });

  test("the selector match reads a real entry on the service ahead of the :predefined entry", async () => {

    await overrideOnHulu();

    // The channel's active entry is the custom canonical on hulu, so the selector the walk reads on the sling service is the one path into the sling lineup. The variant
    // carries a selector of its own, because a copy tuning exactly as the original adds no entry.
    await mutateChannels((data) => {

      data.channels["amcthrillers-own"] = { canonicalKey: "amcthrillers", channelSelector: "Own Spelling",
        url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" };
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-own", "sling" ], [ "amcthrillers-yttv", "yttv" ] ],
      "precondition: the :predefined entry leads on the tag");

    const sling = await fetchLineup("sling");

    assert.equal(sling[0]?.lineup, undefined, "the original's selector is not read past the real entry on the service");
  });

  test("the selector match reads every real entry on the browsed service, so a channel whose head is the later one still finds its row", async () => {

    // A user's variant on the yttv service sorts ahead of the catalog's amcthrillers-yttv and carries a selector of its own, and the catalog's entry is the one leading.
    await mutateChannels((data) => {

      data.channels["amcthrillers-aaa"] = { canonicalKey: "amcthrillers", channelSelector: "Own Spelling", url: "https://tv.youtube.com/live" };
      data.channelSources["amcthrillers"] = { first: ["amcthrillers-yttv"] };
    });

    const yttv = await fetchLineup("yttv");

    assert.equal(yttv[0]?.lineup?.canonicalKey, "amcthrillers", "the later entry's selector finds the channel");
    assert.equal(yttv[0].lineup.currentTag, "yttv", "and the row reads the channel as current on the service");

    cachedChannels = [{ channelSelector: "Own Spelling", name: "Own Spelling" }];

    assert.equal((await fetchLineup("yttv"))[0]?.lineup?.canonicalKey, "amcthrillers", "and so does the first entry's");
  });

  test("a channel with no group annotates the lineup of its own service", async () => {

    await mutateChannels((data) => {

      data.channels["single-service"] = { channelSelector: "AMC Thrillers", name: "Single Service", url: "https://www.hulu.com/live" };
    });

    assert.equal(getServiceGroup("single-service"), undefined, "precondition: a single-service user channel has no group");

    const hulu = await fetchLineup("hulu");

    assert.equal(hulu[0]?.lineup?.canonicalKey, "single-service");
  });
});
