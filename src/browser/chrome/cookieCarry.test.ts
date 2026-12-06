/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cookieCarry.test.ts: Unit tests for the session-cookie carry and its schedule. carrySessionCookies is driven over the shared session double, whose cookie read
 * answers a jar read by read, on a TestClock seeded at a real epoch, with LOG.debug mocked, so no row starts Chrome. The carry's rows read the target, written out
 * rather than computed: a session cookie and a cookie on the mark below it set at it, a cookie at it or past it left unsent, a cookie off the mark left unsent and
 * uncounted on the one read, an expiry a fraction off its whole second, the instant the target moves a day, a value that moves between the read and the re-read,
 * and one name across partitions. The fields each set carries, and the carry under the close's bound, are read in gracefulClose.test.ts.
 *
 * The schedule's rows drive startCookieCarrying and requestCookieCarry over a browser double reached through its connection flag and its target alone, with every
 * guard read from a state the row writes and every session the double opens recorded, on one TestClock. They read the interval, each guard holding a request back
 * and letting the next through, an established stream holding nothing back, the join, the deadline with its detach, a session that opens late, and the stop.
 */

import type { Browser, CDPSession, Protocol, Target } from "puppeteer-core";
import type { SourceAttempt, StreamRegistryEntry } from "../../streaming/registry.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, describe, test } from "node:test";
import { carrySessionCookies, requestCookieCarry, startCookieCarrying, stopCookieCarrying } from "./cookieCarry.ts";
import type { CdpAnswer } from "../../testing.helpers.ts";
import type { CookieCarryDeps } from "./cookieCarry.ts";
import { FakeCdpSession } from "../../testing.helpers.ts";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";

// The schedule's private deadline and interval, restated, so the rows read each to the millisecond.
const BOUND_MS = 2000;
const COOKIE_CARRY_INTERVAL_MS = 600000;

// The instant every row's clock starts at, a real epoch, unless the row states its own.
const CLOCK_START = 1700000000000;

const DAY_S = 86400;
const LIFETIME_S = 7 * DAY_S;

// The first second on the mark, 09:41:37 UTC, at least seven days past the clock's start, written out so a move of the mark or of the arithmetic reads here.
const TARGET = 1700646097;

// The instant, in milliseconds, exactly seven days before the target, so the target is the current one until this instant has passed.
const TARGET_HOLDS_UNTIL = (TARGET - LIFETIME_S) * 1000;

/**
 * A session cookie as Chrome exports one, every field a row leaves alone at a plain value and no optional field present.
 * @param overrides - The fields the row sets.
 * @returns The cookie.
 */
function makeCookie(overrides: Partial<Protocol.Network.Cookie>): Protocol.Network.Cookie {

  return { domain: ".provider.example", expires: -1, httpOnly: true, name: "session", path: "/", priority: "Medium", secure: true, session: true, size: 14,
    sourcePort: 443, sourceScheme: "Secure", value: "value", ...overrides };
}

/**
 * The answer Chrome gives a cookie read, jar by jar: the first read answers the first jar, and every later read the last.
 * @param answers - The jars the reads answer, in order.
 * @returns The answer.
 */
function jars(...answers: Protocol.Network.Cookie[][]): CdpAnswer {

  let reads = 0;

  return async (): Promise<Protocol.Storage.GetCookiesResponse> => ({ cookies: [...(answers[Math.min(reads++, answers.length - 1)] ?? [])] });
}

// The methods a session was sent, in the order they went out.
const methods = (session: FakeCdpSession): string[] => session.sent.map((call) => call.method);

// The parameters of every cookie a session was sent to set, in the order they went out.
const setsSent = (session: FakeCdpSession): Protocol.Network.CookieParam[] => session.sent.filter((call) => (call.method === "Storage.setCookies"))
  .flatMap((call) => (call.params as Protocol.Storage.SetCookiesRequest).cookies);

// The name and the expiry of every cookie a session was sent to set, in the order they went out.
const expiriesSet = (session: FakeCdpSession): [ string, number | undefined ][] => setsSent(session).map((cookie) => [ cookie.name, cookie.expires ]);

/**
 * Runs the carry over a session to its end, under a deadline that never lapses.
 * @param session - The session the carry reads and sets on.
 * @param clock - The clock the target is read from, at the rows' start unless the row states its own.
 */
async function carryOver(session: FakeCdpSession, clock = new TestClock(CLOCK_START)): Promise<void> {

  await carrySessionCookies({ clock, session: session as unknown as CDPSession, signal: new AbortController().signal });
}

describe("the carry's mark", () => {

  test("the target is the first second on the mark at least seven days out, so a carried cookie lasts seven to eight days", () => {

    assert.equal(TARGET % DAY_S, 34897, "the mark is 09:41:37 UTC");
    assert.ok(((TARGET * 1000) - CLOCK_START) >= (LIFETIME_S * 1000), "at least seven days out");
    assert.ok(((TARGET * 1000) - CLOCK_START) < ((LIFETIME_S + DAY_S) * 1000), "and under eight");
  });

  test("a session cookie is set at the target", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ name: "fresh" })]) });

    await carryOver(session);

    assert.deepEqual(expiriesSet(session), [[ "fresh", TARGET ]]);
  });

  test("a cookie on the mark at an earlier target is set at the current target, with no record of it anywhere but the cookie", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET - DAY_S, name: "kept", session: false })]) });

    await carryOver(session);

    assert.deepEqual(expiriesSet(session), [[ "kept", TARGET ]]);
  });

  test("a persistent cookie off the mark is left unsent and uncounted, on one read", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET - DAY_S - 1, name: "own", session: false })]) });

    await carryOver(session);

    assert.deepEqual(methods(session), ["Storage.getCookies"]);
    assert.deepEqual(debug.mock.calls[0]?.arguments.slice(2), [ 0, 0, 0, 0 ]);
  });

  test("a cookie at the current target takes no set and no re-read, and the line counts it among the carried", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET, name: "done", session: false })]) });

    await carryOver(session);

    assert.deepEqual(methods(session), ["Storage.getCookies"]);
    assert.deepEqual(debug.mock.calls[0]?.arguments.slice(2), [ 0, 0, 1, 0 ]);
  });

  test("a site's own expiry on the mark is renewed once the target passes it, and left until then", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const nearer = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET - (2 * DAY_S), name: "own", session: false })]) });
    const further = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET + (300 * DAY_S), name: "own", session: false })]) });

    await carryOver(nearer);
    await carryOver(further);

    assert.deepEqual(expiriesSet(nearer), [[ "own", TARGET ]], "renewed too");
    assert.deepEqual(setsSent(further), [], "and an expiry past the target is never cut to it");
  });

  test("an expiry Chrome reports a fraction off the whole second still reads on the mark, and the new expiry is a whole second", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const moved = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET - DAY_S + 0.0000002, name: "kept", session: false })]) });
    const current = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ expires: TARGET - 0.0000002, name: "done", session: false })]) });

    await carryOver(moved, new TestClock(CLOCK_START + 999));
    await carryOver(current, new TestClock(CLOCK_START + 999));

    assert.deepEqual(expiriesSet(moved), [[ "kept", TARGET ]]);
    assert.deepEqual(setsSent(current), []);
  });

  test("the target holds up to exactly seven days out and moves a day on the next millisecond", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const last = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ name: "last" })]) });
    const next = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ name: "next" })]) });
    const morning = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({ name: "morning" })]) });

    await carryOver(last, new TestClock(TARGET_HOLDS_UNTIL));
    await carryOver(next, new TestClock(TARGET_HOLDS_UNTIL + 1));
    await carryOver(morning, new TestClock(TARGET_HOLDS_UNTIL - 3600000));

    assert.deepEqual(expiriesSet(last), [[ "last", TARGET ]]);
    assert.deepEqual(expiriesSet(next), [[ "next", TARGET + DAY_S ]]);
    assert.deepEqual(expiriesSet(morning), [[ "morning", TARGET ]], "an hour before the mark's second, the same day's target");
  });

  test("a cookie whose value moves between the read and the re-read is left unsent and counted", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([ makeCookie({ name: "rotating", value: "a" }), makeCookie({ name: "steady" }) ],
      [ makeCookie({ name: "rotating", value: "b" }), makeCookie({ name: "steady" }) ]) });

    await carryOver(session);

    assert.deepEqual(setsSent(session).map((cookie) => cookie.name), ["steady"]);
    assert.deepEqual(debug.mock.calls[0]?.arguments.slice(2), [ 1, 1, 2, 1 ]);
  });

  test("two cookies of one name, domain and path in two partitions each read against their own value", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const one = makeCookie({ name: "shared", partitionKey: { hasCrossSiteAncestor: false, topLevelSite: "https://one.example" }, value: "x" });
    const two = makeCookie({ name: "shared", partitionKey: { hasCrossSiteAncestor: false, topLevelSite: "https://two.example" }, value: "y" });
    const session = new FakeCdpSession(null, { "Storage.getCookies": jars([ one, two ]) });

    await carryOver(session);

    assert.deepEqual(setsSent(session).map((cookie) => cookie.value), [ "x", "y" ]);
  });
});

describe("the carry's schedule", () => {

  // One row's world: the clock the schedule runs on, every session the browser double has opened, and the state each guard reads, which the row writes.
  interface World {

    readonly clock: TestClock;
    readonly opened: FakeCdpSession[];
    readonly state: { connected: boolean; loginOnScreen: boolean; present: boolean; shuttingDown: boolean; streams: StreamRegistryEntry[] };
  }

  /**
   * Starts the schedule over a browser double whose target opens a recorded session answering one session cookie, with every guard open.
   * @param answers - The answers each session gives over that default, by method.
   * @param open - What the target's createCDPSession does in place of opening a recorded session.
   * @returns The row's world.
   */
  function makeWorld(answers: Readonly<Record<string, CdpAnswer>> = {}, open?: () => Promise<CDPSession>): World {

    const clock = new TestClock(CLOCK_START);
    const opened: FakeCdpSession[] = [];
    const state = { connected: true, loginOnScreen: false, present: true, shuttingDown: false, streams: [] as StreamRegistryEntry[] };
    const browser = { get connected(): boolean { return state.connected; }, target: (): Target => ({ createCDPSession: open ?? (async (): Promise<CDPSession> => {

      const session = new FakeCdpSession(null, { "Storage.getCookies": jars([makeCookie({})]), ...answers });

      opened.push(session);

      return session as unknown as CDPSession;
    }) }) as unknown as Target } as unknown as Browser;
    const deps: CookieCarryDeps = { clock, getAllStreams: () => state.streams, getBrowserInstance: () => (state.present ? browser : null),
      isGracefulShutdown: () => state.shuttingDown, isLoginOnScreen: () => state.loginOnScreen };

    startCookieCarrying(deps);

    return { clock, opened, state };
  }

  afterEach(() => { stopCookieCarrying(); });

  test("carries once every interval on its own session, detached after the carry", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const world = makeWorld();

    world.clock.advance(COOKIE_CARRY_INTERVAL_MS - 1);
    await settle();

    assert.equal(world.opened.length, 0);

    world.clock.advance(1);
    await settle();

    assert.equal(world.opened.length, 1);
    assert.deepEqual(world.opened.flatMap((session) => methods(session)), [ "Storage.getCookies", "Storage.getCookies", "Storage.setCookies" ]);
    assert.equal(world.opened.reduce((calls, session) => calls + session.detachCalls, 0), 1);
  });

  for(const { gate, name } of [
    { gate: (world: World): void => { world.state.shuttingDown = true; }, name: "a graceful shutdown" },
    { gate: (world: World): void => { world.state.loginOnScreen = true; }, name: "a login on screen" },
    { gate: (world: World): void => { world.state.streams = [{ page: null, sourceAttempts: [] } as unknown as StreamRegistryEntry]; }, name: "a tune in progress" },
    { gate: (world: World): void => { world.state.present = false; }, name: "no browser" },
    { gate: (world: World): void => { world.state.connected = false; }, name: "a disconnected browser" }
  ]) {

    test("opens no session during " + name + ", and carries once it has passed", async (t) => {

      t.mock.method(LOG, "debug", () => { /* Silenced. */ });

      const world = makeWorld();

      gate(world);
      requestCookieCarry();
      await settle();

      assert.equal(world.opened.length, 0);

      Object.assign(world.state, { connected: true, loginOnScreen: false, present: true, shuttingDown: false, streams: [] });
      requestCookieCarry();
      await settle();

      assert.equal(world.opened.length, 1);
    });
  }

  test("an established stream holding an attempt still tuning holds the carry back, and carries once every attempt has settled", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const world = makeWorld();
    const tuning = { key: "candidate", label: "Candidate", outcome: null, settledAt: null, startMonotonic: 0, url: "https://candidate.test/live" } as SourceAttempt;

    world.state.streams = [{ page: {}, sourceAttempts: [tuning], url: "https://played.test/live" } as unknown as StreamRegistryEntry];
    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 0, "a page still tuning holds the carry back, though the stream plays");

    tuning.outcome = { kind: "played" };
    tuning.settledAt = 2000;
    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 1, "and with every attempt settled the carry runs");
  });

  test("an established stream does not hold the carry back", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const world = makeWorld();

    world.state.streams = [{ page: {}, sourceAttempts: [], url: "https://played.test/live" } as unknown as StreamRegistryEntry];
    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 1);
  });

  test("a request while a carry runs joins it", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const world = makeWorld({ "Storage.getCookies": async (): Promise<never> => Promise.withResolvers<never>().promise });

    requestCookieCarry();
    await settle();
    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 1);

    // The row ends the carry it started, so no later row waits on it.
    world.clock.advance(BOUND_MS);
    await settle();
  });

  test("a read that never answers ends at the bound, the session detached, and a later request carries again", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const world = makeWorld({ "Storage.getCookies": async (): Promise<never> => Promise.withResolvers<never>().promise });

    requestCookieCarry();
    await settle();
    world.clock.advance(BOUND_MS - 1);
    await settle();

    assert.deepEqual(world.opened.flatMap((session) => methods(session)), ["Storage.getCookies"], "the read went out and waits unanswered");
    assert.equal(world.opened.reduce((calls, session) => calls + session.detachCalls, 0), 0);

    world.clock.advance(1);
    await settle();

    assert.equal(world.opened.reduce((calls, session) => calls + session.detachCalls, 0), 1);
    assert.equal(debug.mock.calls[0]?.arguments[1], "Chrome's session cookies were not carried: %s.");

    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 2);
    assert.equal(world.clock.pending, 2, "the interval and the second carry's bound");

    world.clock.advance(BOUND_MS);
    await settle();
  });

  test("a session that opens after the bound is detached as it arrives", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const opening = Promise.withResolvers<CDPSession>();
    const world = makeWorld({}, async () => opening.promise);
    const late = new FakeCdpSession(null, {});

    requestCookieCarry();
    await settle();
    world.clock.advance(BOUND_MS);
    await settle();
    opening.resolve(late as unknown as CDPSession);
    await settle();

    assert.deepEqual(late.sent, []);
    assert.equal(late.detachCalls, 1);
  });

  test("the stop disposes the interval, and a request after it carries nothing", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const world = makeWorld();

    stopCookieCarrying();
    world.clock.advance(COOKIE_CARRY_INTERVAL_MS);
    requestCookieCarry();
    await settle();

    assert.equal(world.opened.length, 0);
    assert.equal(world.clock.pending, 0);
  });
});
