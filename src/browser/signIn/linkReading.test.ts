/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * linkReading.test.ts: Unit tests for the network reading of a channel website's TV provider link. The family readers' rows hand the pure reader answers built
 * from the shapes the recorded readings show, each value invented: an unlinked page's, a preview's and a linked page's answer of each family, and the answers
 * each reader must read as nothing. The watch's rows run the real watch over a page double whose response events a row emits with a response double, on a
 * TestClock, so each answer's arrival instant is the row's own.
 */

import type { LinkAnswer, LinkVerdict, LinkWatch } from "./linkReading.ts";
import { afterEach, describe, test } from "node:test";
import { flushMicrotasks, makeFakePage, makePageResponse } from "../../testing.helpers.ts";
import { readLinkAnswer, readPlanRefusal, readTuneRefusal, watchLinkAnswers, watchTuneLink } from "./linkReading.ts";
import type { FakePage } from "../../testing.helpers.ts";
import type { HTTPResponse } from "puppeteer-core";
import type { Nullable } from "../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";

// The instant every reader row's answer arrives at, so an expiry reads as an offset from it.
const NOW_MS = 1800000000000;

// The hosts and paths the families answer from, as the recordings show them.
const ADOBE_SP = "sp.auth.adobe.com";
const ADOBE_API = "api.auth.adobe.com";
const FOOD_HOST = "us1-prod-direct.watch.foodnetwork.com";

/**
 * Builds an answer arriving at the rows' instant, a successful GET unless the row says otherwise.
 * @param host - The answer's host.
 * @param path - The answer's path.
 * @param body - The answer's body, a value serialized as JSON or a string taken as it is.
 * @param overrides - The method or status a row sets.
 * @returns The answer.
 */
function answerOf(host: string, path: string, body: unknown, overrides: Partial<Pick<LinkAnswer, "arrivedAt" | "method" | "status">> = {}): LinkAnswer {

  return { arrivedAt: NOW_MS, body: (typeof body === "string") ? body : JSON.stringify(body), host, method: "GET", path, status: 200, ...overrides };
}

/**
 * Builds an Adobe REST profiles body holding one profile under a provider id.
 * @param mvpd - The provider id the profile is keyed by.
 * @param profile - The profile's type, start and end.
 * @param profile.notAfter - The profile's end, in epoch milliseconds.
 * @param profile.notBefore - The profile's start, in epoch milliseconds.
 * @param profile.type - The profile's type.
 * @returns The body.
 */
function profilesOf(mvpd: string, { notAfter, notBefore, type }: { notAfter: number; notBefore: number; type: string }): unknown {

  return { profiles: { [mvpd]: { attributes: { mvpd: { state: "plain", value: "case" } }, issuer: "Case", notAfter, notBefore, sessionId: "case-session", type } } };
}

/**
 * Builds an Adobe REST authorize body holding one decision.
 * @param mvpd - The provider id the decision names.
 * @param authorized - Whether the decision authorizes.
 * @returns The body.
 */
function decisionOf(mvpd: string, authorized = true): unknown {

  return { decisions: [{ authorized, mvpd, notAfter: NOW_MS + 600000, notBefore: NOW_MS, resource: "case", serviceProvider: "casenetwork", source: "case" }] };
}

// The error code Adobe's REST authorize answer carries on a decision the TV provider itself refused.
const PROVIDER_DENIAL = "authorization_denied_by_mvpd";

/**
 * Builds an Adobe REST authorize body holding one refused decision, in the shape a recorded refusal takes, with the error it carries or none.
 * @param mvpd - The provider id the decision names.
 * @param code - The error's code, or null for a decision carrying no error.
 * @returns The body.
 */
function refusalOf(mvpd: string, code: Nullable<string> = PROVIDER_DENIAL): unknown {

  const decision = { authorized: false, mvpd, resource: "case", serviceProvider: "casenetwork", source: "case" };

  return { decisions: [(code === null) ? decision : { ...decision, error: { action: "none", code, details: "case details", helpUrl: "https://case.test/help",
    message: "case message", status: 403 } }] };
}

/**
 * Builds an Adobe classic shortAuthorize body, whose provider id element the row names or leaves out.
 * @param mvpdId - The provider id, or null for a body carrying no such element.
 * @returns The body.
 */
function shortAuthorizeOf(mvpdId: Nullable<string>): string {

  return "<signatureInfo>case</signatureInfo><authToken><sessionGUID>case</sessionGUID><requestorID>CASE</requestorID><resourceID>CASE</resourceID>" +
    "<ttl>420000</ttl>" + ((mvpdId === null) ? "" : "<mvpdId>" + mvpdId + "</mvpdId>") + "</authToken>";
}

/**
 * Builds an Adobe classic session body, a result element holding the sign-in token element the row fills or leaves out and a userMeta element. No temporary
 * pass's session answer was recorded, so the shape the temporary pass rows give it, the pass named in the token's text, inside its escaped markup or outside
 * the token, is inferred.
 * @param token - The token's text, or null for a body carrying no token element.
 * @param userMeta - The userMeta element's text.
 * @returns The body.
 */
function sessionOf(token: Nullable<string>, userMeta = "case"): string {

  return "<result>" + ((token === null) ? "" : "<authnToken>" + token + "</authnToken>") + "<userMeta>" + userMeta + "</userMeta></result>";
}

/**
 * Builds a Food Network user body.
 * @param attributes - The user's anonymous flag, sign-in methods and packages.
 * @returns The body.
 */
function userOf(attributes: Record<string, unknown>): unknown {

  return { data: { attributes: { bucket: "A", realm: "case", ...attributes }, id: "case-user", type: "user" }, meta: { site: { id: "case", type: "site" } } };
}

/**
 * Builds a Food Network partners body.
 * @param data - The partner entries.
 * @returns The body.
 */
function partnersOf(data: unknown[]): unknown {

  return { data, meta: { site: { id: "case", type: "site" } } };
}

/**
 * Replaces a response double's body read with a row's own, so a row decides when the body finishes reading.
 * @param response - The response double.
 * @param text - The row's body read.
 */
function holdBody(response: HTTPResponse, text: () => Promise<string>): void {

  Object.assign(response, { text });
}

// Each row's reading of an answer, beside the row's own name for it.
type ReaderRow = readonly [ string, LinkAnswer, Nullable<LinkVerdict> ];

describe("readLinkAnswer", () => {

  test("reads Adobe's REST profiles answer: a regular profile not yet expired confirms, an empty profiles object reads logged out", () => {

    const rows: readonly ReaderRow[] = [

      [ "an unlinked page's empty profiles", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", { profiles: {} }), "loggedOut" ],
      [ "a preview's empty profiles beside its playing preview", answerOf(ADOBE_SP, "/api/v2/CASEPREVIEW/profiles", { profiles: {} }), "loggedOut" ],
      [ "a linked page's regular profile", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", profilesOf("CaseProvider",
        { notAfter: NOW_MS + 86400000, notBefore: NOW_MS - 1000, type: "regular" })), "confirmed" ],
      [ "a regular profile on the other REST host", answerOf(ADOBE_API, "/api/v2/casemedia/profiles", profilesOf("CaseProvider",
        { notAfter: NOW_MS + 86400000, notBefore: NOW_MS - 1000, type: "regular" })), "confirmed" ],
      [ "a fresh profile arriving 15 ms before its own start", answerOf(ADOBE_SP, "/api/v2/caseentertainment/profiles/CaseProvider", profilesOf("CaseProvider",
        { notAfter: NOW_MS + 86400000, notBefore: NOW_MS + 15, type: "regular" })), "confirmed" ],
      [ "a regular profile past its end", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", profilesOf("CaseProvider",
        { notAfter: NOW_MS - 1, notBefore: NOW_MS - 86400000, type: "regular" })), null ],
      [ "a profiles object holding a profile of another type alone", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", profilesOf("CaseProvider",
        { notAfter: NOW_MS + 86400000, notBefore: NOW_MS - 1000, type: "temporary" })), "loggedOut" ],
      [ "a body with no profiles object", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", { status: "case" }), null ],
      [ "a body that is no JSON", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", "<html></html>"), null ],
      [ "a profiles answer with a status other than 200", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", { profiles: {} }, { status: 401 }), null ],
      [ "a profiles answer to a POST", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", { profiles: {} }, { method: "POST" }), null ],
      [ "an OPTIONS answer at the profiles address", answerOf(ADOBE_SP, "/api/v2/CASEREQ/profiles", { profiles: {} }, { method: "OPTIONS" }), null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });

  test("reads Adobe's REST authorize answer: a provider's authorized decision confirms, and a temporary pass's or a refusal decides nothing", () => {

    const path = (mvpd: string): string => "/api/v2/casemedia/decisions/authorize/" + mvpd;
    const rows: readonly ReaderRow[] = [

      [ "a decision authorized under a provider on the REST host", answerOf(ADOBE_API, path("CaseProvider"), decisionOf("CaseProvider"), { method: "POST" }),
        "confirmed" ],
      [ "a decision authorized under a provider on the other REST host", answerOf(ADOBE_SP, path("CaseTV"), decisionOf("CaseTV"), { method: "POST" }),
        "confirmed" ],
      [ "a preview's decision authorized under a temporary pass", answerOf(ADOBE_API, path("TempPass_CASE"), decisionOf("TempPass_CASE"), { method: "POST" }),
        null ],
      [ "a decision refused", answerOf(ADOBE_API, path("CaseProvider"), decisionOf("CaseProvider", false), { method: "POST" }), null ],
      [ "a decision naming no provider", answerOf(ADOBE_API, path("CaseProvider"), decisionOf(""), { method: "POST" }), null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });

  test("reads Adobe's classic authorize answer: a provider id confirms, and none or a temporary pass's decides nothing", () => {

    const rows: readonly ReaderRow[] = [

      [ "a provider id", answerOf(ADOBE_SP, "/adobe-services/shortAuthorize", shortAuthorizeOf("CaseProvider"), { method: "POST" }), "confirmed" ],
      [ "no provider id", answerOf(ADOBE_SP, "/adobe-services/shortAuthorize", shortAuthorizeOf(null), { method: "POST" }), null ],
      [ "an empty provider id", answerOf(ADOBE_SP, "/adobe-services/shortAuthorize", shortAuthorizeOf(""), { method: "POST" }), null ],
      [ "a temporary pass's id", answerOf(ADOBE_SP, "/adobe-services/shortAuthorize", shortAuthorizeOf("TempPass-CASE"), { method: "POST" }), null ],
      [ "a provider id holding the temporary pass word past its start", answerOf(ADOBE_SP, "/adobe-services/shortAuthorize", shortAuthorizeOf("CaseTempPassTV"),
        { method: "POST" }), "confirmed" ],
      [ "the classic path on the other REST host", answerOf(ADOBE_API, "/adobe-services/shortAuthorize", shortAuthorizeOf("CaseProvider"), { method: "POST" }),
        null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });

  test("reads Adobe's classic session answer: a sign-in token confirms, and an empty or missing token or a temporary pass's decides nothing", () => {

    const path = "/adobe-services/session";
    const session = (body: string, overrides: Partial<Pick<LinkAnswer, "method" | "status">> = {}): LinkAnswer => answerOf(ADOBE_SP, path, body,
      { method: "POST", ...overrides });
    const linked = sessionOf("case-token-CaseProvider");
    const rows: readonly ReaderRow[] = [

      [ "a token naming a provider", session(linked), "confirmed" ],
      [ "an empty token", session(sessionOf("")), null ],
      [ "a token of spaces", session(sessionOf("   ")), null ],
      [ "a body with no token", session(sessionOf(null)), null ],
      [ "a token naming a temporary pass", session(sessionOf("case-token-TempPass-CASE")), null ],
      [ "a token naming a temporary pass inside its escaped markup", session(sessionOf("&lt;mvpd&gt;TempPass_CASE&lt;/mvpd&gt;")), null ],
      [ "a token naming a provider in a body naming a temporary pass outside it", session(sessionOf("case-token-CaseProvider", "TempPass_CASE")), null ],
      [ "the same answer to a GET", session(linked, { method: "GET" }), null ],
      [ "the same answer with a status other than 200", session(linked, { status: 401 }), null ],
      [ "the same answer on the other REST host", answerOf(ADOBE_API, path, linked, { method: "POST" }), null ],
      [ "the same answer on a path that extends the session path", answerOf(ADOBE_SP, path + "/case", linked, { method: "POST" }), null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });

  test("reads nothing from the answers no family reads: Viewlift's entitlement, Adobe's REST sessions and Fox One's entitlements", () => {

    const rows: readonly ReaderRow[] = [

      [ "a preview's Viewlift entitlement answering playable", answerOf("case.api.viewlift.com", "/v3/entitlement/video/case", { playable: true, success: true }),
        null ],
      [ "an unlinked page's Viewlift entitlement refusal", answerOf("case.api.viewlift.com", "/v3/entitlement/video/case",
        { errorCode: "TVE_SUBSCRIPTION_NOT_FOUND" }, { status: 403 }), null ],
      [ "a sessions answer naming a provider at a tile's click", answerOf(ADOBE_SP, "/api/v2/CASEREQ/sessions", { mvpd: "CaseProvider", notAfter: String(NOW_MS),
        serviceProvider: "CASEREQ" }, { method: "POST" }), null ],
      [ "another site's sessions answer naming a provider", answerOf(ADOBE_SP, "/api/v2/caseentertainment/sessions", { mvpd: "CaseTV" }, { method: "POST" }), null ],
      [ "Fox One's identity entitlement naming a provider", answerOf("id.fox.com", "/entitlements", { mvpd: "CaseProvider", success: true }), null ],
      [ "Fox One's entitlement service naming a provider", answerOf("ent.fox.com", "/entitlements", { mvpd: "CaseProvider", success: true }), null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });

  test("reads Food Network's user answer: a TV provider sign-in confirms, an anonymous account reads logged out, and any other account decides nothing",
    () => {

      const rows: readonly ReaderRow[] = [

        [ "an unlinked page's anonymous account on its free package", answerOf(FOOD_HOST, "/users/me", userOf({ anonymous: true, packages: ["Free"] })),
          "loggedOut" ],
        [ "a linked page's account signed in through its TV provider", answerOf(FOOD_HOST, "/users/me", userOf({ anonymous: false, authProviders: ["gauth"],
          packages: [ "Free", "CasePackage" ] })), "confirmed" ],
        [ "an account signed in with no TV provider sign-in", answerOf(FOOD_HOST, "/users/me", userOf({ anonymous: false, authProviders: [] })), null ],
        [ "an account signed in another way", answerOf(FOOD_HOST, "/users/me", userOf({ anonymous: false, authProviders: ["casepass"] })), null ],
        [ "the token refusal a first load answers", answerOf(FOOD_HOST, "/users/me", { errors: [{ code: "invalid.token" }] }, { status: 400 }), null ],
        [ "the same linked shape from another host of the platform", answerOf("us1-prod-direct.watch.case-network.test", "/users/me",
          userOf({ anonymous: false, authProviders: ["gauth"] })), null ]
      ];

      for(const [ name, answer, verdict ] of rows) {

        assert.equal(readLinkAnswer(answer), verdict, name);
      }
    });

  test("reads Food Network's partners answer: a named partner confirms, an empty list reads logged out, and an entry of another type decides nothing", () => {

    const rows: readonly ReaderRow[] = [

      [ "an unlinked page's empty partners", answerOf(FOOD_HOST, "/users/me/partners", partnersOf([])), "loggedOut" ],
      [ "a linked page's partner", answerOf(FOOD_HOST, "/users/me/partners", partnersOf([{ attributes: { displayPriority: 20, name: "CaseProvider",
        productCodes: ["CASE"] }, id: "case-partner", type: "partner" }])), "confirmed" ],
      [ "an entry of another type", answerOf(FOOD_HOST, "/users/me/partners", partnersOf([{ attributes: { name: "CaseOffer" }, id: "case-offer",
        type: "promotion" }])), null ],
      [ "a partner with no name", answerOf(FOOD_HOST, "/users/me/partners", partnersOf([{ attributes: { name: "" }, id: "case-partner", type: "partner" }])),
        null ],
      [ "a body with no list", answerOf(FOOD_HOST, "/users/me/partners", { meta: {} }), null ]
    ];

    for(const [ name, answer, verdict ] of rows) {

      assert.equal(readLinkAnswer(answer), verdict, name);
    }
  });
});

describe("readPlanRefusal", () => {

  test("reads a provider's decision refused with the TV provider's own denial as the plan's refusal, and every other answer as nothing", () => {

    const path = (kind: string, mvpd: string): string => "/api/v2/casemedia/decisions/" + kind + "/" + mvpd;
    const authorize = (body: unknown, overrides: Partial<Pick<LinkAnswer, "method" | "status">> = {}): LinkAnswer => answerOf(ADOBE_API, path("authorize",
      "CaseProvider"), body, { method: "POST", ...overrides });
    const authorized = decisionOf("CaseProvider");
    const rows: readonly (readonly [ string, LinkAnswer, boolean ])[] = [

      [ "a provider's decision refused with the TV provider's denial", authorize(refusalOf("CaseProvider")), true ],
      [ "the same refusal on the other REST host", answerOf(ADOBE_SP, path("authorize", "CaseTV"), refusalOf("CaseTV"), { method: "POST" }), true ],
      [ "the same decision carrying another code", authorize(refusalOf("CaseProvider", "authorization_denied_by_parental_controls")), false ],
      [ "a refused decision carrying no error", authorize(refusalOf("CaseProvider", null)), false ],
      [ "an authorized decision", authorize(authorized), false ],
      [ "a temporary pass's refused decision", authorize(refusalOf("TempPass_CASE")), false ],
      [ "a body naming no provider", authorize(refusalOf("")), false ],
      [ "a body with no decisions", authorize({ status: "case" }), false ],
      [ "a body that is no JSON", authorize("<html></html>"), false ],
      [ "a refused and an authorized decision together", authorize({ decisions: [ ...(refusalOf("CaseProvider") as { decisions: unknown[] }).decisions,
        ...(authorized as { decisions: unknown[] }).decisions ] }), false ],
      [ "a preauthorize answer carrying the refusal", answerOf(ADOBE_API, path("preauthorize", "CaseProvider"), refusalOf("CaseProvider"), { method: "POST" }),
        false ],
      [ "a GET at the authorize address", authorize(refusalOf("CaseProvider"), { method: "GET" }), false ],
      [ "an answer at the authorize address with a status other than 200", authorize(refusalOf("CaseProvider"), { status: 403 }), false ]
    ];

    for(const [ name, answer, refused ] of rows) {

      assert.equal(readPlanRefusal(answer), refused, name);
    }

    assert.equal(readLinkAnswer(authorize(refusalOf("CaseProvider"))), null, "and the plan's refusal is no link verdict");
  });
});

describe("watchLinkAnswers", () => {

  // The rows' clock, and the watches a row started, each stopped at its row's end.
  const clock = new TestClock(NOW_MS);
  const started: { stop: () => void }[] = [];

  afterEach(() => {

    for(const watch of started.splice(0)) {

      watch.stop();
    }
  });

  /**
   * Starts a watch on a page double, stopped at the row's end.
   * @returns The page double and its watch.
   */
  function watchPage(): { fake: FakePage; watch: LinkWatch } {

    const fake = makeFakePage({ clock });
    const watch = watchLinkAnswers({ clock, page: fake.page });

    started.push(watch);

    return { fake, watch };
  }

  /**
   * Builds a Food Network answer of the platform's host, as a response double.
   * @param path - The answer's path, with any query.
   * @param body - The answer's body.
   * @param status - The answer's status.
   * @returns The response double.
   */
  function foodAnswer(path: string, body: unknown, status = 200): HTTPResponse {

    return makePageResponse({ body: JSON.stringify(body), status, url: "https://" + FOOD_HOST + path });
  }

  test("keeps each deciding reading with its arrival instant, and the latest since a tile click reads confirmed after a logged-out answer that came before it",
    async () => {

      // The order a TV Everywhere login's page met: logged out at its load and before its tile click, the click at 6.3 s, then logged out at 7.3 s and
      // confirmed at 7.6 s.
      const { fake, watch } = watchPage();
      const start = clock.monotonic();
      const at = async (seconds: number, response: HTTPResponse): Promise<void> => {

        clock.advance((start + (seconds * 1000)) - clock.monotonic());
        fake.emit("response", response);
        await flushMicrotasks();
      };

      await at(0.2, foodAnswer("/users/me", userOf({ anonymous: true, packages: ["Free"] })));
      await at(0.2, foodAnswer("/users/me/partners", partnersOf([])));
      await at(5.3, foodAnswer("/users/me?include=case", userOf({ anonymous: true, packages: ["Free"] })));

      const tileClick = start + 6300;

      assert.equal(watch.latest(tileClick), null, "nothing has arrived since the tile click before it");

      await at(7.3, foodAnswer("/users/me", userOf({ anonymous: true, packages: ["Free"] })));

      assert.deepEqual(watch.latest(tileClick), { arrivedAt: start + 7300, verdict: "loggedOut" }, "an answer after the click and before the link took reads out");

      await at(7.6, foodAnswer("/users/me", userOf({ anonymous: false, authProviders: ["gauth"] })));

      assert.deepEqual(watch.latest(tileClick), { arrivedAt: start + 7600, verdict: "confirmed" }, "the latest since the click reads confirmed");
      assert.deepEqual(watch.latest(start + 7600), null, "an answer arriving at the instant itself is not since it");
      assert.deepEqual(watch.latest(), { arrivedAt: start + 7600, verdict: "confirmed" }, "and the latest of all is the same answer");
    });

  test("reads a body only for an answer a family names, never an OPTIONS answer's, and gives no reading for a body it cannot read", async (t) => {

    const { fake, watch } = watchPage();
    const unnamed = makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://www.case-site.test/api/profiles" });
    const preflight = makePageResponse({ body: "", method: "OPTIONS", url: "https://" + ADOBE_SP + "/api/v2/CASEREQ/profiles" });
    const unreadable = makePageResponse({ body: null, url: "https://" + ADOBE_SP + "/api/v2/CASEREQ/profiles" });
    const named = makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://" + ADOBE_SP + "/api/v2/CASEREQ/profiles?client=case" });
    const reads = [ unnamed, preflight, unreadable, named ].map((response) => t.mock.method(response, "text"));

    for(const response of [ unnamed, preflight, unreadable ]) {

      fake.emit("response", response);
    }

    await flushMicrotasks();

    assert.deepEqual(reads.map((read) => read.mock.callCount()), [ 0, 0, 1, 0 ], "only the named answer's body was read, the unreadable one's");
    assert.equal(watch.latest(), null, "and an unreadable body gave no reading");

    fake.emit("response", named);
    await flushMicrotasks();

    assert.equal(reads[3]?.mock.callCount(), 1, "a named answer with a query has its body read");
    assert.equal(watch.latest()?.verdict, "loggedOut", "and reads by its path alone");
  });

  test("keeps a reading in its answer's arrival order when its body finishes reading after a later answer's", async () => {

    const { fake, watch } = watchPage();
    const slow = Promise.withResolvers<string>();
    const early = makePageResponse({ url: "https://" + FOOD_HOST + "/users/me" });

    holdBody(early, async (): Promise<string> => slow.promise);
    fake.emit("response", early);
    clock.advance(500);
    fake.emit("response", foodAnswer("/users/me/partners", partnersOf([])));
    await flushMicrotasks();

    slow.resolve(JSON.stringify(userOf({ anonymous: false, authProviders: ["gauth"] })));
    await flushMicrotasks();

    assert.equal(watch.latest()?.verdict, "loggedOut", "the later answer stays the latest, though the earlier one's body finished last");
  });

  test("reads the answers of a window it follows, and once stopped takes itself off every page and keeps nothing more", async () => {

    const { fake, watch } = watchPage();
    const window = makeFakePage({ clock });
    const slow = Promise.withResolvers<string>();
    const pending = makePageResponse({ url: "https://" + FOOD_HOST + "/users/me" });

    watch.follow(window.page);
    watch.follow(window.page);

    assert.equal(window.listeners.filter(({ event }) => event === "response").length, 1, "a window followed twice is listened on once");

    window.emit("response", foodAnswer("/users/me", userOf({ anonymous: false, authProviders: ["gauth"] })));
    await flushMicrotasks();

    assert.equal(watch.latest()?.verdict, "confirmed", "the window's answer counts as the page's own");

    holdBody(pending, async (): Promise<string> => slow.promise);
    clock.advance(1000);
    fake.emit("response", pending);
    watch.stop();
    watch.stop();
    slow.resolve(JSON.stringify(userOf({ anonymous: true })));
    fake.emit("response", foodAnswer("/users/me", userOf({ anonymous: true })));
    await flushMicrotasks();

    assert.equal(watch.latest()?.verdict, "confirmed", "a body finishing after the stop and an answer arriving after it keep nothing");
    assert.equal([ ...fake.listeners, ...window.listeners ].filter(({ event }) => event === "response").length, 0, "and no page keeps the watch's listener");
  });

  /**
   * Builds an answer of Adobe's REST profiles family holding one regular profile, as a response double: by default one not yet expired, which confirms.
   * @param notAfter - The profile's end, a time of day in epoch milliseconds, a day past the clock's time of day by default.
   * @returns The response double.
   */
  function profilesAnswer(notAfter = clock.now() + 86400000): HTTPResponse {

    return makePageResponse({ body: JSON.stringify(profilesOf("CaseProvider", { notAfter, notBefore: notAfter - 86401000, type: "regular" })),
      url: "https://" + ADOBE_API + "/api/v2/casemedia/profiles" });
  }

  /**
   * Builds the confirming answer of Adobe's REST authorize family, a decision authorized under a provider, as a response double.
   * @returns The response double.
   */
  function authorizeAnswer(): HTTPResponse {

    return makePageResponse({ body: JSON.stringify(decisionOf("CaseProvider")), method: "POST", url: "https://" + ADOBE_API +
      "/api/v2/casemedia/decisions/authorize/CaseProvider" });
  }

  /**
   * Builds the confirming answer of Adobe's classic session family, a sign-in token naming a provider, as a response double.
   * @returns The response double.
   */
  function sessionAnswer(): HTTPResponse {

    return makePageResponse({ body: sessionOf("case-token-CaseProvider"), method: "POST", url: "https://" + ADOBE_SP + "/adobe-services/session" });
  }

  test("answers that Adobe's REST profiles answer and its classic session answer each show no use of the link alone, though each reads confirmed", async () => {

    const rows: readonly (readonly [ string, () => HTTPResponse ])[] = [

      [ "Adobe's REST profiles answer", profilesAnswer ],
      [ "Adobe's classic session answer", sessionAnswer ]
    ];

    for(const [ name, answer ] of rows) {

      const { fake, watch } = watchPage();
      const before = clock.monotonic() - 1;

      fake.emit("response", answer());
      // eslint-disable-next-line no-await-in-loop -- Each row's answer is read before the row is asked about it.
      await flushMicrotasks();

      assert.equal(watch.latest()?.verdict, "confirmed", "precondition: " + name + " reads confirmed");
      assert.equal(watch.used(), false, name + " says only that the provider's login took");
      assert.equal(watch.used(before), false, name + " says the same read since an instant before it");
    }
  });

  test("answers that each other family's confirmed answer shows the site using its link, and none of their answers that read logged out or decide nothing",
    async () => {

      const rows: readonly (readonly [ string, HTTPResponse, boolean ])[] = [

        [ "Adobe's REST authorize answer under a provider", authorizeAnswer(), true ],
        [ "Adobe's classic authorize answer naming a provider", makePageResponse({ body: shortAuthorizeOf("CaseProvider"), method: "POST",
          url: "https://" + ADOBE_SP + "/adobe-services/shortAuthorize" }), true ],
        [ "Food Network's user answer signed in through a TV provider", foodAnswer("/users/me", userOf({ anonymous: false, authProviders: ["gauth"] })), true ],
        [ "Food Network's partners answer naming a partner", foodAnswer("/users/me/partners", partnersOf([{ attributes: { name: "CaseProvider" },
          id: "case-partner", type: "partner" }])), true ],
        [ "Food Network's user answer for an anonymous account", foodAnswer("/users/me", userOf({ anonymous: true })), false ],
        [ "Adobe's REST authorize answer under a temporary pass", makePageResponse({ body: JSON.stringify(decisionOf("TempPass_CASE")), method: "POST",
          url: "https://" + ADOBE_API + "/api/v2/casemedia/decisions/authorize/TempPass_CASE" }), false ]
      ];

      for(const [ name, response, used ] of rows) {

        const { fake, watch } = watchPage();

        fake.emit("response", response);
        // eslint-disable-next-line no-await-in-loop -- Each row's answer is read before the row is asked about it.
        await flushMicrotasks();

        assert.equal(watch.used(), used, name);
      }
    });

  test("answers only for answers that arrived after its instant", async () => {

    const { fake, watch } = watchPage();
    const authorizedAt = clock.monotonic();

    fake.emit("response", authorizeAnswer());
    clock.advance(1000);

    const profiledAt = clock.monotonic();

    fake.emit("response", profilesAnswer());
    await flushMicrotasks();

    assert.equal(watch.used(authorizedAt - 1), true, "the authorize answer arrived after an instant before it");
    assert.equal(watch.used(authorizedAt), false, "an answer arriving at the instant itself is not since it, and the profiles answer after it shows no use");
    assert.equal(watch.used(profiledAt), false, "nothing arrived after the profiles answer");
    assert.deepEqual(watch.latest(authorizedAt), { arrivedAt: profiledAt, verdict: "confirmed" }, "and the latest reading since it stands as it reads");
  });

  test("reads a regular profile's end against the time of day its answer arrived when the time of day steps forward an hour", async () => {

    /* The rows' time of day is seeded decades past the clock's monotonic reading, so a profile ending half an hour before the stepped time of day, and half an
     * hour after the time of day before the step, reads expired only when its family reads the time of day the answer arrived at. The step is undone after the
     * row, since the describe's rows share the clock.
     */
    clock.stepWall(3600000);

    try {

      const expired = watchPage();

      expired.fake.emit("response", profilesAnswer(clock.now() - 1800000));
      await flushMicrotasks();

      assert.equal(expired.watch.latest(), null, "a profile whose end lies behind the time of day the answer arrived at confirms nothing");

      const current = watchPage();

      current.fake.emit("response", profilesAnswer(clock.now() + 1800000));
      await flushMicrotasks();

      assert.equal(current.watch.latest()?.verdict, "confirmed", "and one whose end lies ahead of it confirms");
    } finally {

      clock.stepWall(-3600000);
    }
  });

  describe("the plan's refusal", () => {

    /**
     * Builds an Adobe REST authorize answer refusing the channel under the TV provider's denial, as a response double.
     * @returns The response double.
     */
    function refusalAnswer(): HTTPResponse {

      return makePageResponse({ body: JSON.stringify(refusalOf("CaseProvider")), method: "POST", url: "https://" + ADOBE_API +
        "/api/v2/casemedia/decisions/authorize/CaseProvider" });
    }

    test("answers whether the latest authorize answer, or the latest after an instant, refused the channel, while latest and used read as without the refusal",
      async () => {

        const { fake, watch } = watchPage();
        const refusedAt = clock.monotonic();

        fake.emit("response", refusalAnswer());
        await flushMicrotasks();

        assert.equal(watch.refused(), true, "the latest authorize answer refused the channel");
        assert.equal(watch.refused(refusedAt - 1), true, "and arrived after an instant before it");
        assert.equal(watch.refused(refusedAt), false, "an answer arriving at the instant itself is not since it");
        assert.equal(watch.latest(), null, "the refusal is no deciding reading");
        assert.equal(watch.used(), false, "and shows no use of the link");

        clock.advance(1000);

        const authorizedAt = clock.monotonic();

        fake.emit("response", authorizeAnswer());
        await flushMicrotasks();

        assert.equal(watch.refused(), false, "an authorized answer after the refusal stands over it");
        assert.equal(watch.refused(refusedAt - 1), false, "read since an instant before both as well");
        assert.deepEqual(watch.latest(), { arrivedAt: authorizedAt, verdict: "confirmed" }, "the authorized answer is the latest reading");
        assert.equal(watch.used(), true, "and shows the site using its link");

        clock.advance(1000);

        const refusedAgainAt = clock.monotonic();

        fake.emit("response", refusalAnswer());
        await flushMicrotasks();

        assert.equal(watch.refused(), true, "a refusal after the authorized answer is the latest again");
        assert.equal(watch.refused(authorizedAt), true, "and arrived after the authorized answer");
        assert.equal(watch.refused(refusedAgainAt), false, "while nothing arrived after it");
        assert.deepEqual(watch.latest(), { arrivedAt: authorizedAt, verdict: "confirmed" }, "and the latest reading stands as the authorized answer left it");
        assert.equal(watch.used(), true, "as does the use of the link");
      });

    test("keeps a refusal whose body finishes after a later authorized answer's in its arrival order, and drops one that finishes after the stop", async () => {

      const { fake, watch } = watchPage();
      const slow = Promise.withResolvers<string>();
      const early = makePageResponse({ method: "POST", url: "https://" + ADOBE_API + "/api/v2/casemedia/decisions/authorize/CaseProvider" });

      holdBody(early, async (): Promise<string> => slow.promise);
      fake.emit("response", early);
      clock.advance(500);
      fake.emit("response", authorizeAnswer());
      await flushMicrotasks();

      slow.resolve(JSON.stringify(refusalOf("CaseProvider")));
      await flushMicrotasks();

      assert.equal(watch.refused(), false, "the later authorized answer stays the latest, though the refusal's body finished last");

      const late = Promise.withResolvers<string>();
      const pending = makePageResponse({ method: "POST", url: "https://" + ADOBE_API + "/api/v2/casemedia/decisions/authorize/CaseProvider" });

      holdBody(pending, async (): Promise<string> => late.promise);
      clock.advance(500);
      fake.emit("response", pending);
      watch.stop();
      late.resolve(JSON.stringify(refusalOf("CaseProvider")));
      await flushMicrotasks();

      assert.equal(watch.refused(), false, "a refusal whose body finished after the stop is dropped");
    });

    test("the page entry answers its tune's refusal after the instant its caller hands it, and none for a page whose tune ran no watch", async () => {

      const tuned = makeFakePage({ clock });
      const untuned = makeFakePage({ clock });
      const watch = watchTuneLink(tuned.page, clock);
      const refusedAt = clock.monotonic();

      started.push(watch);
      tuned.emit("response", refusalAnswer());
      untuned.emit("response", refusalAnswer());
      await flushMicrotasks();

      assert.equal(readTuneRefusal(tuned.page), true, "the tune's latest authorize answer refused the channel");
      assert.equal(readTuneRefusal(tuned.page, refusedAt - 1), true, "after an instant before it");
      assert.equal(readTuneRefusal(tuned.page, refusedAt), false, "and not after the instant it arrived at");
      assert.equal(readTuneRefusal(untuned.page), false, "a page whose tune ran no watch answers no refusal");
    });
  });
});
