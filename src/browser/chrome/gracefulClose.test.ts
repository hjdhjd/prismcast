/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gracefulClose.test.ts: Unit tests for Chrome's own close. closeChromeGracefully is driven over a browser double reached through its target alone, whose
 * session answers each method as the row decides and records every call, a TestClock seeded at a real epoch and an exit the row resolves, with LOG.debug mocked,
 * so no row starts Chrome. The rows read the close going out on the browser target's session and the answer true on the exit, false at the exit wait's bound
 * for a Chrome that neither answers the close nor exits, a refused close absorbed with no unhandled rejection, and false with nothing sent for a browser target
 * or a session open that throws, an open that rejects, and an open that does not land within the preparation's bound, whose late session is sent nothing.
 *
 * The carry's rows read the close's carry through closeChromeGracefully: the exact parameters each session cookie is set again with, a domain cookie's and a
 * host-only cookie's, no SameSite for a cookie exported without one and a partition key carried, every cookie exporting partitionKeyOpaque and every persistent
 * cookie off the mark left unsent and uncounted, one call per cookie with a refused call leaving the rest sent, the read and the re-read ahead of every set and
 * every set ahead of the close, a read or a set that never answers ending at the preparation's bound with the close still sent and every set out before any
 * answers, a session that opens late leaving the carry only what remains of that bound, a read that rejects with the close still sent, and no line logged at any
 * level holding a cookie's name or value. The carry's mark, its re-read and its schedule have their rows in cookieCarry.test.ts.
 */

import type { Browser, CDPSession, Protocol, Target } from "puppeteer-core";
import { FakeCdpSession, assertNoUnhandledRejections } from "../../testing.helpers.ts";
import { GRACEFUL_CLOSE_BOUND_MS, closeChromeGracefully } from "./gracefulClose.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { describe, test } from "node:test";
import type { CdpAnswer } from "../../testing.helpers.ts";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";
import { inspect } from "node:util";

// The instant the rig's clock starts at, a real epoch, so every reading of the clock is a plausible wall-clock time.
const CLOCK_START = 1700000000000;

// The stage's private bounds, restated: the preparation's and the exit wait's. The lapse rows read each to the millisecond, and the sum row holds the exported
// worst case to the two of them.
const PREPARATION_BOUND_MS = 2000;
const EXIT_WAIT_MS = 5000;

// The expiry every carried cookie is given on the rig's clock: the first second on the mark at least seven days past the clock's instant, in seconds since the epoch.
const CARRIED_EXPIRES = 1700646097;

// The category every line of the stage logs under, the lines themselves, and the reason a lapse of the preparation's bound carries.
const ACCEPTED_LINE = "Chrome accepted %d of %d sets over the %d carried cookies, and %d that changed during the carry were left as they were.";
const CATEGORY = "browser:lifecycle";
const CLOSED_LINE = "Chrome closed %dms after it was asked to.";
const LAPSED_LINE = "Chrome did not close within %dms of being asked to.";
const NOT_CARRIED_LINE = "Chrome's session cookies were not carried: %s.";
const PREPARATION_LAPSE = "The preparation for Chrome's close ran past 2 seconds";
const UNASKED_LINE = "Chrome could not be asked to close: %s.";

/**
 * The answer Chrome gives a cookie read over the given jar.
 * @param cookies - The cookies the read answers.
 * @returns The answer.
 */
function answerCookies(cookies: readonly Protocol.Network.Cookie[]): CdpAnswer {

  return async (): Promise<Protocol.Storage.GetCookiesResponse> => ({ cookies: [...cookies] });
}

/**
 * The shared session double with the answers a row gives it, method by method: refused, held without an answer, or resolved. Every call is recorded and answered
 * after its microtask as the double answers every command. A cookie read answers an empty jar unless the row gives the session a jar of its own.
 * @param answers - The row's answers, by method.
 * @returns The session.
 */
function answeringSession(answers: Readonly<Record<string, CdpAnswer>> = {}): FakeCdpSession {

  return new FakeCdpSession(null, { "Storage.getCookies": answerCookies([]), ...answers });
}

// A promise that never settles, the stand-in for a call Chrome never answers.
const neverSettles = async (): Promise<never> => Promise.withResolvers<never>().promise;

// The session double as the stage receives it, a CDPSession.
const asSession = (session: FakeCdpSession): CDPSession => session as unknown as CDPSession;

// The methods a session was sent, in the order they went out.
const methodsSent = (session: FakeCdpSession): string[] => session.sent.map((call) => call.method);

// The parameters of every cookie set a session was sent, in the order they went out.
const setsSent = (session: FakeCdpSession): Protocol.Storage.SetCookiesRequest[] => session.sent.filter((call) => (call.method === "Storage.setCookies"))
  .map((call) => call.params as Protocol.Storage.SetCookiesRequest);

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
 * A browser double reached through its target alone, as the stage reaches it: the target's createCDPSession is the opener the row hands in.
 * @param open - What the browser target's createCDPSession does.
 * @returns The double.
 */
function makeBrowser(open: () => Promise<CDPSession>): Pick<Browser, "target"> {

  return { target: (): Target => ({ createCDPSession: open }) as unknown as Target };
}

// One row's world: the clock the stage's bounds run on, the exit the teardown would listen for, and the call that resolves it.
interface Rig {

  readonly clock: TestClock;
  readonly exit: () => void;
  readonly exited: Promise<true>;
}

/**
 * Builds a row's world with its clock at a real epoch and its exit still to come.
 * @returns The rig.
 */
function makeRig(): Rig {

  const { promise: exited, resolve } = Promise.withResolvers<true>();

  return { clock: new TestClock(CLOCK_START), exit: (): void => { resolve(true); }, exited };
}

/**
 * Reads the stage's answer once it has settled, without waiting on it.
 * @param answer - The stage's promise.
 * @returns A reader answering the stage's answer, or undefined while it has not answered.
 */
function watchAnswer(answer: Promise<boolean>): () => boolean | undefined {

  let value: boolean | undefined;

  void answer.then((settled) => { value = settled; });

  return (): boolean | undefined => value;
}

/**
 * Runs the stage over a session to its end, with Chrome exiting once everything the stage sends ahead of its exit wait has gone out, on a clock that never
 * moves, so each carried cookie's expiry reads against the clock's instant.
 * @param session - The session the browser target hands the stage.
 */
async function closeOver(session: FakeCdpSession): Promise<void> {

  const rig = makeRig();
  const answering = closeChromeGracefully({ browser: makeBrowser(async () => asSession(session)), clock: rig.clock, exited: rig.exited });

  await settle();
  rig.exit();

  assert.equal(await answering, true, "the stage answers true once Chrome exits");
}

describe("closeChromeGracefully", () => {

  test("sends Browser.close on the browser target's session and answers true once Chrome exits, logging how long the close took", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const rig = makeRig();
    const session = answeringSession();
    const answer = watchAnswer(closeChromeGracefully({ browser: makeBrowser(async () => asSession(session)), clock: rig.clock, exited: rig.exited }));

    await settle();

    assert.deepEqual(session.sent, [ { method: "Storage.getCookies", params: undefined }, { method: "Browser.close", params: undefined } ],
      "the close went out on the session the browser target opened, after the carry's read of an empty jar");
    assert.equal(answer(), undefined, "and the stage waits on Chrome's exit, which the close's reply does not stand in for");

    rig.clock.advance(400);
    rig.exit();
    await settle();

    assert.equal(answer(), true, "the exit answers true");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [ [ CATEGORY, ACCEPTED_LINE, 0, 0, 0, 0 ], [ CATEGORY, CLOSED_LINE, 400 ] ],
      "with the interval from the close to the exit logged after the carry's line");
    assert.equal(rig.clock.pending, 0, "and no bound is left armed");
  });

  test("answers false at the exit wait's bound for a Chrome that neither answers the close nor exits, and waits on nothing past it", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const rig = makeRig();
    const session = answeringSession({ "Browser.close": neverSettles });
    const answer = watchAnswer(closeChromeGracefully({ browser: makeBrowser(async () => asSession(session)), clock: rig.clock, exited: rig.exited }));

    await settle();

    rig.clock.advance(EXIT_WAIT_MS - 1);
    await settle();

    assert.equal(answer(), undefined, "one millisecond short of the exit wait, the stage still waits");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ CATEGORY, ACCEPTED_LINE, 0, 0, 0, 0 ]], "and has logged no lapse");

    rig.clock.advance(1);
    await settle();

    assert.equal(answer(), false, "at the exit wait's bound the stage answers false, with the close's reply still unanswered");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [ [ CATEGORY, ACCEPTED_LINE, 0, 0, 0, 0 ], [ CATEGORY, LAPSED_LINE, EXIT_WAIT_MS ] ],
      "and logs the lapse with the exit wait");
    assert.equal(rig.clock.pending, 0, "and leaves no wait armed past its bound");
  });

  test("absorbs a Browser.close that Chrome refuses, and still answers true on the exit with no unhandled rejection", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const restore = assertNoUnhandledRejections();
    const rig = makeRig();
    const session = answeringSession({ "Browser.close": async (): Promise<never> => { throw new Error("Protocol error (Browser.close): Target closed."); } });
    const answering = closeChromeGracefully({ browser: makeBrowser(async () => asSession(session)), clock: rig.clock, exited: rig.exited });

    await settle();

    rig.exit();

    assert.equal(await answering, true, "the exit answers true although the close's reply was a refusal");
    assert.deepEqual(methodsSent(session), [ "Storage.getCookies", "Browser.close" ], "precondition: the refused close was sent");

    await settle();
    restore();
  });

  test("answers false and sends nothing when the browser target, or the session open on it, throws before it returns a promise", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const missingTarget: Pick<Browser, "target"> = { target: (): Target => { throw new Error("Browser target is not found"); } };
    const throwingOpen = makeBrowser((): Promise<CDPSession> => { throw new Error("sessionFactory is not initialized"); });

    for(const browser of [ missingTarget, throwingOpen ]) {

      const rig = makeRig();

      // eslint-disable-next-line no-await-in-loop -- Each browser is read on its own rig, one after the other.
      assert.equal(await closeChromeGracefully({ browser, clock: rig.clock, exited: rig.exited }), false, "a throw ahead of the open answers false");
      assert.equal(rig.clock.pending, 0, "and leaves no bound armed");
    }

    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [ [ CATEGORY, UNASKED_LINE, "Browser target is not found" ],
      [ CATEGORY, UNASKED_LINE, "sessionFactory is not initialized" ] ], "each throw is logged as the reason Chrome could not be asked to close");
  });

  test("answers false when the session open rejects, logging the rejection", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const rig = makeRig();
    const browser = makeBrowser(async (): Promise<never> => { throw new Error("Protocol error (Target.attachToTarget): Target closed."); });

    assert.equal(await closeChromeGracefully({ browser, clock: rig.clock, exited: rig.exited }), false, "a rejected open answers false");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ CATEGORY, UNASKED_LINE, "Protocol error (Target.attachToTarget): Target closed" ]],
      "with the rejection logged as the reason");
    assert.equal(rig.clock.pending, 0, "and no bound is left armed");
  });

  test("answers false at the preparation's bound for a session that never opens, and sends nothing on it once it opens late", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const rig = makeRig();
    const opening = Promise.withResolvers<CDPSession>();
    const session = answeringSession();
    const answer = watchAnswer(closeChromeGracefully({ browser: makeBrowser(async () => opening.promise), clock: rig.clock, exited: rig.exited }));

    await settle();

    rig.clock.advance(PREPARATION_BOUND_MS - 1);
    await settle();

    assert.equal(answer(), undefined, "one millisecond short of the preparation's bound, the stage still waits on the open");

    rig.clock.advance(1);
    await settle();

    assert.equal(answer(), false, "at the preparation's bound the stage answers false");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ CATEGORY, UNASKED_LINE, PREPARATION_LAPSE ]], "with the lapse's own reason logged");

    opening.resolve(asSession(session));
    await settle();

    assert.deepEqual(session.sent, [], "the session that opened after the lapse is sent nothing");
    assert.equal(rig.clock.pending, 0, "and no bound is left armed");
  });

  test("the stage's worst case is the preparation's bound and then the exit wait", () => {

    assert.equal(GRACEFUL_CLOSE_BOUND_MS, PREPARATION_BOUND_MS + EXIT_WAIT_MS, "the exported bound is the sum the teardown's drain bound adds to the ladder");
  });
});

describe("closeChromeGracefully's session-cookie carry", () => {

  // The names of the cookies each set a session was sent carries, set by set.
  const namesSet = (session: FakeCdpSession): string[][] => setsSent(session).map((set) => set.cookies.map((cookie) => cookie.name));

  // A cookie set Chrome refuses for any cookie the row names, answered as Chrome answers a set it cannot parse, and taken for every other cookie.
  const refusingSets = (refused: string): CdpAnswer => async (params: unknown): Promise<unknown> => {

    if((params as Protocol.Storage.SetCookiesRequest).cookies.some((cookie) => (cookie.name === refused))) {

      throw new Error("Protocol error (Storage.setCookies): Invalid cookie fields.");
    }

    return {};
  };

  test("sets a domain cookie and a host-only cookie again with exactly the fields Chrome exported, each a persistent cookie expiring on the mark", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const domainCookie: Protocol.Network.Cookie = { domain: ".provider.example", expires: -1, httpOnly: true, name: "domain-session", path: "/",
      priority: "High", sameSite: "None", secure: true, session: true, size: 26, sourcePort: 443, sourceScheme: "Secure", value: "domain-value" };
    const hostCookie: Protocol.Network.Cookie = { domain: "login.provider.example", expires: -1, httpOnly: false, name: "host-session", path: "/oauth",
      priority: "Low", sameSite: "Strict", secure: false, session: true, size: 22, sourcePort: 8080, sourceScheme: "NonSecure", value: "host-value" };
    const session = answeringSession({ "Storage.getCookies": answerCookies([ domainCookie, hostCookie ]) });

    await closeOver(session);

    assert.deepEqual(setsSent(session), [
      { cookies: [{ domain: ".provider.example", expires: CARRIED_EXPIRES, httpOnly: true, name: "domain-session", path: "/", priority: "High", sameSite: "None",
        secure: true, sourcePort: 443, sourceScheme: "Secure", value: "domain-value" }] },
      { cookies: [{ domain: "login.provider.example", expires: CARRIED_EXPIRES, httpOnly: false, name: "host-session", path: "/oauth", priority: "Low",
        sameSite: "Strict", secure: false, sourcePort: 8080, sourceScheme: "NonSecure", value: "host-value" }] }
    ], "each cookie goes back under its own domain, with a leading dot or without one, every field Chrome exported but its size and session flag, and the expiry");
  });

  test("leaves SameSite out of a cookie Chrome exported without one, so the cookie stays unspecified", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const session = answeringSession({ "Storage.getCookies": answerCookies([makeCookie({ name: "unspecified" })]) });

    await closeOver(session);

    assert.deepEqual(setsSent(session), [{ cookies: [{ domain: ".provider.example", expires: CARRIED_EXPIRES, httpOnly: true, name: "unspecified", path: "/",
      priority: "Medium", secure: true, sourcePort: 443, sourceScheme: "Secure", value: "value" }] }], "the cookie goes back with no sameSite key at all");
  });

  test("carries a partitioned cookie's partition key with it", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const partitionKey: Protocol.Network.CookiePartitionKey = { hasCrossSiteAncestor: true, topLevelSite: "https://site.example" };
    const session = answeringSession({ "Storage.getCookies": answerCookies([makeCookie({ name: "partitioned", partitionKey })]) });

    await closeOver(session);

    assert.deepEqual(setsSent(session).map((set) => set.cookies[0]?.partitionKey), [partitionKey], "the cookie is set again within the partition it was read from");
  });

  test("leaves every cookie that exports partitionKeyOpaque unsent and uncounted, whether the flag reads true or false", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = answeringSession({ "Storage.getCookies": answerCookies([ makeCookie({ name: "opaque", partitionKeyOpaque: true }),
      makeCookie({ name: "nonce", partitionKeyOpaque: false }), makeCookie({ name: "plain" }) ]) });

    await closeOver(session);

    assert.deepEqual(namesSet(session), [["plain"]], "only the cookie that exports no partitionKeyOpaque goes back");
    assert.deepEqual(debug.mock.calls[0]?.arguments, [ CATEGORY, ACCEPTED_LINE, 1, 1, 1, 0 ], "and the line counts the one cookie carried");
  });

  test("leaves every persistent cookie off the mark as Chrome holds it", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = answeringSession({ "Storage.getCookies": answerCookies([ makeCookie({ expires: 1800000000, name: "remembered", session: false }),
      makeCookie({ expires: 1900000000, name: "preference", session: false }), makeCookie({ name: "plain" }) ]) });

    await closeOver(session);

    assert.deepEqual(namesSet(session), [["plain"]], "only the session cookie goes back");
    assert.deepEqual(debug.mock.calls[0]?.arguments, [ CATEGORY, ACCEPTED_LINE, 1, 1, 1, 0 ], "and the line counts the session cookie alone");
  });

  test("sets each session cookie in a call of its own, so a cookie Chrome refuses leaves the others sent", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const session = answeringSession({ "Storage.getCookies": answerCookies([ makeCookie({ name: "first" }), makeCookie({ name: "refused" }),
      makeCookie({ name: "third" }) ]), "Storage.setCookies": refusingSets("refused") });

    await closeOver(session);

    assert.deepEqual(namesSet(session), [ ["first"], ["refused"], ["third"] ], "every cookie had a call of its own");
    assert.deepEqual(debug.mock.calls[0]?.arguments, [ CATEGORY, ACCEPTED_LINE, 2, 3, 3, 0 ], "and the line counts the sets Chrome took over the sets sent");
    assert.equal(methodsSent(session).at(-1), "Browser.close", "and the close still went out");
  });

  test("reads the cookies before any set, and sends every set before the close", async (t) => {

    t.mock.method(LOG, "debug", () => { /* Silenced. */ });

    const session = answeringSession({ "Storage.getCookies": answerCookies([ makeCookie({ name: "first" }), makeCookie({ name: "second" }) ]) });

    await closeOver(session);

    assert.deepEqual(methodsSent(session), [ "Storage.getCookies", "Storage.getCookies", "Storage.setCookies", "Storage.setCookies", "Browser.close" ],
      "the read and the re-read went out first, then each set, and the close last");
  });

  // A read or a set that never answers. Each row reads the close still waiting one millisecond short of the preparation's bound, and sent at the bound. The set
  // row's jar holds more than one cookie, and every set has gone out by then with none answered, because the carry sends every set at once rather than one by one.
  for(const { held, jar, name } of [ { held: "Storage.getCookies", jar: [], name: "a cookie read" },
    { held: "Storage.setCookies", jar: [ makeCookie({ name: "first" }), makeCookie({ name: "second" }) ], name: "a cookie set" } ]) {

    test("ends " + name + " that never answers at the preparation's bound, and still sends the close", async (t) => {

      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
      const rig = makeRig();
      const session = answeringSession({ "Storage.getCookies": answerCookies(jar), [held]: neverSettles });
      const answer = watchAnswer(closeChromeGracefully({ browser: makeBrowser(async () => asSession(session)), clock: rig.clock, exited: rig.exited }));
      const carried = (held === "Storage.getCookies") ? ["Storage.getCookies"] :
        [ "Storage.getCookies", "Storage.getCookies", "Storage.setCookies", "Storage.setCookies" ];

      await settle();

      rig.clock.advance(PREPARATION_BOUND_MS - 1);
      await settle();

      assert.deepEqual(methodsSent(session), carried, "one millisecond short of the preparation's bound, the close waits on the carry, whose calls have all gone out");

      rig.clock.advance(1);
      await settle();

      assert.deepEqual(methodsSent(session), [ ...carried, "Browser.close" ], "at the bound the close goes out");
      assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ CATEGORY, NOT_CARRIED_LINE, PREPARATION_LAPSE ]],
        "with the lapse logged as the reason the cookies were not carried");

      rig.exit();
      await settle();

      assert.equal(answer(), true, "and Chrome's exit answers true");
    });
  }

  test("holds the carry over a session that opens late to what remains of the preparation's bound, counted from the stage's start", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const opensAt = 1500;
    const opening = Promise.withResolvers<CDPSession>();
    const rig = makeRig();
    const session = answeringSession({ "Storage.getCookies": neverSettles });
    const answer = watchAnswer(closeChromeGracefully({ browser: makeBrowser(async () => opening.promise), clock: rig.clock, exited: rig.exited }));

    await settle();

    rig.clock.advance(opensAt);
    opening.resolve(asSession(session));
    await settle();

    rig.clock.advance(PREPARATION_BOUND_MS - opensAt - 1);
    await settle();

    assert.deepEqual(methodsSent(session), ["Storage.getCookies"], "one millisecond short of the bound counted from the stage's start, the close waits on the read");

    rig.clock.advance(1);
    await settle();

    assert.deepEqual(methodsSent(session), [ "Storage.getCookies", "Browser.close" ], "at that bound the close goes out, the carry given no deadline of its own");
    assert.deepEqual(debug.mock.calls.map((call) => call.arguments), [[ CATEGORY, NOT_CARRIED_LINE, PREPARATION_LAPSE ]],
      "with the lapse logged as the reason the cookies were not carried");

    rig.exit();
    await settle();

    assert.equal(answer(), true, "and Chrome's exit answers true");
    assert.equal(rig.clock.pending, 0, "and no bound is left armed");
  });

  test("still sends the close when Chrome refuses the cookie read, logging the refusal", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const refusal = async (): Promise<never> => { throw new Error("Protocol error (Storage.getCookies): Internal error."); };
    const session = answeringSession({ "Storage.getCookies": refusal });

    await closeOver(session);

    assert.deepEqual(methodsSent(session), [ "Storage.getCookies", "Browser.close" ], "the close went out after the refused read");
    assert.deepEqual(debug.mock.calls[0]?.arguments, [ CATEGORY, NOT_CARRIED_LINE, "Protocol error (Storage.getCookies): Internal error" ],
      "with the refusal logged as the reason the cookies were not carried");
  });

  test("logs no line that holds a cookie's name or value", async (t) => {

    const logged: string[] = [];

    // Every level is captured, and each argument is read as inspect renders it, so a name or a value inside a structured context object is read as well.
    for(const level of [ "debug", "error", "info", "warn" ] as const) {

      t.mock.method(LOG, level, (...received: unknown[]): void => {

        logged.push(...received.map((argument) => inspect(argument, { depth: Infinity })));
      });
    }

    const secrets = [ "carried-name-7f3a", "carried-value-91c2", "refused-name-04be", "refused-value-d8e1", "opaque-name-5a6c", "opaque-value-b27f" ];
    const session = answeringSession({ "Storage.getCookies": answerCookies([ makeCookie({ name: "carried-name-7f3a", value: "carried-value-91c2" }),
      makeCookie({ name: "refused-name-04be", value: "refused-value-d8e1" }),
      makeCookie({ name: "opaque-name-5a6c", partitionKeyOpaque: true, value: "opaque-value-b27f" }) ]), "Storage.setCookies": refusingSets("refused-name-04be") });

    await closeOver(session);

    assert.deepEqual(namesSet(session), [ ["carried-name-7f3a"], ["refused-name-04be"] ], "precondition: the carry sent the cookies the row named");
    assert.ok(logged.length > 0, "precondition: the carry and the close logged their lines");
    assert.deepEqual(secrets.filter((secret) => logged.some((text) => text.includes(secret))), [], "no line logged at any level holds a cookie's name or value");
  });
});
