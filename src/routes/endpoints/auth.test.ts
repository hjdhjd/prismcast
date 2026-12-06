/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.test.ts: Unit tests for the TV provider login routes in auth.ts. setupAuthEndpoint registers POST /auth/login, POST /auth/done, POST /auth/dismiss, and
 * GET /auth/status. The login flow requires a real Chrome browser to actually authenticate; without one, startLoginMode() returns success=false with "Browser is
 * not connected." We cover the paths that can be exercised as written in a unit test: the request validation (channel, service and url missing or not text), the
 * unknown-channel and unknown-service 404s, the channel taken ahead of a service posted beside it, the login-when-disconnected 409 by URL and by service, the noop
 * endLoginMode (a no-op when login mode is already inactive), the dismissal of a service's or a site's login alert against a health store on a test clock, and
 * the always-on getLoginStatus. resolveServiceLoginUrl is covered directly: the page each kind of tag resolves to, and every sign-in record's page against the
 * domain its service list page is on. The last describe stands a stub browser in for Chrome, so a login starts, and reads the service each kind of login carries
 * into its session, and the page a site row's login page moves it to, through the login-end observer.
 */

import type { Browser, Page } from "puppeteer-core";
import type { Nullable, SignInSubject } from "../../types/index.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getAllServiceTags } from "../../config/services/services.ts";
import { clearLoginState, setLoginDeps, setLoginModeEndObserver } from "../../browser/window/loginMode.ts";
import { getSignInState, markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { resolveServiceLoginUrl, setupAuthEndpoint } from "./auth.ts";
import type { AddressInfo } from "node:net";
import type { EndedLoginSession } from "../../browser/window/loginMode.ts";
import type { HealthEvent } from "../../config/services/health/healthFile.ts";
import { SIGN_INS } from "../../providers/registry.ts";
import type { Server } from "node:http";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import express from "express";
import { extractDomain } from "../../utils/index.ts";
import { installRequestPipeline } from "../http/requestPipeline.ts";
import { resolveLoginPage } from "../../config/profiles/profiles.ts";
import { subscribeToHealth } from "../../config/services/health/health.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

interface AuthResponse {

  active?: boolean;
  error?: string;
  message?: string;
  startTime?: number | null;
  success?: boolean;
  url?: string | null;
}

function makeServer(): Promise<{ port: number; server: Server }> {

  const app = express();

  // The auth handlers read req.body, so the routes take requests through the production request pipeline: its body parsers, the routes, then its error handling.
  installRequestPipeline(app, setupAuthEndpoint);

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

describe("setupAuthEndpoint - POST /auth/login (validation paths)", () => {

  test("returns 400 when none of channel, service and url is provided", async () => {

    // Negative test: the handler expects body.channel, body.service or body.url. An empty body must produce a 400 with a descriptive error.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({}),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 400);
    assert.equal(body.success, false);
    assert.match(body.error ?? "", /Either channel, service or url must be provided/);
  });

  test("returns 404 when an unknown channel key is provided", async () => {

    // Negative test: an unknown channel slug short-circuits before any browser interaction. The 404 status confirms the handler routed through the channel
    // lookup branch rather than the URL branch.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({ channel: "totally-not-a-real-channel-x9z2" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 404);
    assert.equal(body.success, false);
    assert.match(body.error ?? "", /Channel not found/);
  });

  test("returns 404 when a service tag resolves to no page", async () => {

    // Negative test: a tag that no sign-in record has as its id and that the service list gives no domain short-circuits before any browser interaction, and the
    // 404 confirms the handler routed through the service branch rather than falling through to the URL validation.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({ service: "totally-not-a-real-service-x9z2" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 404);
    assert.equal(body.success, false);
    assert.equal(body.error, "Service not found.");
  });

  test("takes the channel ahead of a service posted beside it, answering the unknown channel's 404", async () => {

    // The route uses the first of channel, service and url present, in that order. A provider's tag reaches the login start and answers 409 without Chrome, so
    // a route that took the service first would answer that 409 rather than the unknown channel's 404.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({ channel: "totally-not-a-real-channel-x9z2", service: "fios" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 404);
    assert.equal(body.success, false);
    assert.equal(body.error, "Channel not found.");
  });

  test("returns 400 with the required sentence when the channel, the service or the url is not text", async () => {

    // Each field is read as text, so a value of another type reads as empty and the request names nothing to log in to.
    const answers = await Promise.all([ { channel: 7 }, { service: ["fios"] }, { url: 5 } ].map(async (login) => {

      const res = await fetch(urlFor("/auth/login"), {

        body: JSON.stringify(login),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      return { body: await res.json() as AuthResponse, label: JSON.stringify(login), status: res.status };
    }));

    for(const { body, label, status } of answers) {

      assert.equal(status, 400, label + " answers 400");
      assert.equal(body.error, "Either channel, service or url must be provided.", label + " answers the required sentence");
    }
  });

  test("returns 409 when a provider's service tag is provided but no browser is connected (the service branch reaches the login start)", async () => {

    // A provider's tag resolves to its guide page, so the handler goes on to startLoginMode(), which answers "Chrome is not connected." without Chrome.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({ service: "fios" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 409);
    assert.equal(body.success, false);
    assert.match(body.error ?? "", /Chrome is not connected/);
  });

  test("returns 409 when a URL is provided but no browser is connected (locks the disconnected branch)", async () => {

    // The test environment never launches Chrome, so startLoginMode() returns success=false with "Chrome is not connected." The handler maps that to HTTP 409
    // (Conflict). This is the unhealthy-state branch most production deployments would hit if they tried to login while Chrome was being restarted.
    const res = await fetch(urlFor("/auth/login"), {

      body: JSON.stringify({ url: "https://example.test/login" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 409);
    assert.equal(body.success, false);
    assert.match(body.error ?? "", /Chrome is not connected/);
  });
});

describe("resolveServiceLoginUrl", () => {

  test("answers a provider's start page for its slug, ahead of the domain the service list gives it", () => {

    // The service list gives fios the domain tv.verizon.com, so a resolution that read the list before the provider registry would answer that domain's root.
    assert.equal(resolveServiceLoginUrl("fios"), "https://tv.verizon.com/watch/home/");
  });

  test("answers a row's start page for its id, ahead of the home page of the domain the service list gives it", () => {

    // The service list gives disneyplus the domain disneyplus.com, so a resolution that read the list before the sign-in records would answer its home page.
    assert.equal(resolveServiceLoginUrl("disneyplus"), "https://www.disneyplus.com/identity/login");
    assert.equal(resolveServiceLoginUrl("paramountplus"), "https://www.paramountplus.com/account/signin/");
  });

  test("answers the home page of the service list's domain for a service no sign-in record has as its id", () => {

    assert.equal(resolveServiceLoginUrl("usa"), "https://usanetwork.com/");
  });

  test("answers null for a tag that names no sign-in record and that the service list gives no domain", () => {

    assert.equal(resolveServiceLoginUrl("totally-not-a-real-service-x9z2"), null);
  });

  test("every sign-in record's page, after the login page override, is on the registrable domain of the page its service list domain opens", () => {

    /* The login-end observer resumes session renewal by the registrable domain of the page a login opened, and checks the login by that domain when the login
     * named no service, so a record whose chosen page moved to another domain would resume the wrong one. Each page is read through the route's own step, the
     * one login page override.
     */
    const tags = getAllServiceTags();

    assert.ok(SIGN_INS.length > 0, "the registry should list sign-in records");

    for(const { id } of SIGN_INS) {

      const chosen = resolveServiceLoginUrl(id);
      const domain = tags.find((entry) => (entry.tag === id))?.domain;

      assert.ok(chosen, id + " should resolve to a page");
      assert.ok(domain, id + " should carry a domain in the service list");
      assert.equal(extractDomain(resolveLoginPage(chosen)), extractDomain(resolveLoginPage("https://" + domain + "/")),
        id + " should log in on the registrable domain of its service list page");
    }
  });
});

describe("setupAuthEndpoint - POST /auth/done", () => {

  test("returns 200 success even when login mode was not active (repeat-safe)", async () => {

    // Boundary: endLoginMode is documented as a no-op when login mode isn't running. The endpoint always reports success - no error path - so callers can use
    // it as a defensive cleanup without checking state first.
    const res = await fetch(urlFor("/auth/done"), { method: "POST" });
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 200);
    assert.equal(body.success, true);
    assert.match(body.message ?? "", /Login mode ended/);
  });

  test("repeated calls are still successful (repeat-safe across invocations)", async () => {

    // Boundary: this confirms the no-op contract holds across two consecutive calls.
    const a = await fetch(urlFor("/auth/done"), { method: "POST" });
    const aBody = await a.json() as AuthResponse;
    const b = await fetch(urlFor("/auth/done"), { method: "POST" });
    const bBody = await b.json() as AuthResponse;

    assert.equal(aBody.success, true);
    assert.equal(bBody.success, true);
  });
});

describe("setupAuthEndpoint - POST /auth/dismiss", () => {

  // The reference instant the store's clock starts at, so a row's expected timestamps read as that instant rather than an absolute epoch.
  const BASE_TIME_MS = 1700000000000;

  // The Fios provider's sign-in record, whose needs-login flag is recorded under its id, and a site no provider owns, its flag kept under its domain.
  const FIOS: SignInSubject = { id: "fios", kind: "signIn" };
  const SITE_DOMAIN = "usanetwork.com";
  const SITE: SignInSubject = { domain: SITE_DOMAIN, kind: "site" };

  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The store's establishment on a test clock: every row starts from empty maps, and the flush a mark arms waits on virtual time rather than outliving the row.
    dispose = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));
  });

  afterEach(async () => {

    await dispose();
  });

  /**
   * Posts a dismissal and reads its answer.
   * @param body - The request body.
   * @returns The response status and its parsed body.
   */
  async function postDismiss(body: unknown): Promise<{ body: AuthResponse; status: number }> {

    const res = await fetch(urlFor("/auth/dismiss"), { body: JSON.stringify(body), headers: { "content-type": "application/json" }, method: "POST" });

    return { body: await res.json() as AuthResponse, status: res.status };
  }

  test("returns 400 when no service is provided", async () => {

    const { body, status } = await postDismiss({});

    assert.equal(status, 400);
    assert.equal(body.success, false);
    assert.equal(body.error, "A service or a domain must be provided.");
  });

  // The service is read as text, so a value of another type answers as no service does, rather than missing every provider's slug as not found.
  for(const [ description, service ] of [ [ "a number", 7 ], [ "a list", ["fios"] ], [ "an object", { slug: "fios" } ] ] as const) {

    test("returns 400 with the required sentence when the service is " + description, async () => {

      const { body, status } = await postDismiss({ service });

      assert.equal(status, 400);
      assert.equal(body.error, "A service or a domain must be provided.");
    });
  }

  test("returns 400 with the required sentence when the domain is not text and no service is given", async () => {

    // The domain is read as text as the service is, so a value of another type clears nothing and answers the required sentence.
    const { body, status } = await postDismiss({ domain: 7 });

    assert.equal(status, 400);
    assert.equal(body.error, "A service or a domain must be provided.");
  });

  test("returns 404 for a service tag no sign-in record has as its id", async () => {

    // USA Network is a service the service list knows, but no sign-in record has its tag as its id, so the tag names no sign-in a dismissal by service could
    // clear; a flag on USA Network's own site is dismissed by its domain.
    const { body, status } = await postDismiss({ service: "usa" });

    assert.equal(status, 404);
    assert.equal(body.success, false);
    assert.equal(body.error, "Service not found.");
  });

  test("clears a flagged row's sign-in, given its service, back to unknown with one health event", async () => {

    // Disney+ is a row of the sign-in rows table, so a dismissal by its service clears the flag kept under its record's id.
    const captured: HealthEvent[] = [];

    markSignInNeedsLogin({ id: "disneyplus", kind: "signIn" });

    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      const { body, status } = await postDismiss({ service: "disneyplus" });

      assert.equal(status, 200);
      assert.equal(body.success, true);
      assert.equal(getSignInState({ id: "disneyplus", kind: "signIn" }), null, "the needs-login flag is cleared");
      assert.equal(captured.length, 1, "exactly one health event");
      assert.deepEqual(captured[0]?.subject, { id: "disneyplus", kind: "signIn" }, "the event names the row's sign-in");
    } finally {

      unsubscribe();
    }
  });

  test("clears a flagged provider's sign-in back to unknown with one health event", async () => {

    const captured: HealthEvent[] = [];

    markSignInNeedsLogin(FIOS);

    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      const { body, status } = await postDismiss({ service: "fios" });

      assert.equal(status, 200);
      assert.equal(body.success, true);
      assert.equal(getSignInState(FIOS), null, "the needs-login flag is cleared");
      assert.equal(captured.length, 1, "exactly one health event");
      assert.deepEqual(captured[0]?.subject, FIOS, "the event names the provider's sign-in");
    } finally {

      unsubscribe();
    }
  });

  test("clears a flagged site, given as its domain, back to unknown with one health event", async () => {

    // A site no provider owns is dismissed by the domain its flag is kept under, which the alert's Dismiss carries for it.
    const captured: HealthEvent[] = [];

    markSignInNeedsLogin(SITE);

    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      const { body, status } = await postDismiss({ domain: SITE_DOMAIN });

      assert.equal(status, 200);
      assert.equal(body.success, true);
      assert.equal(getSignInState(SITE), null, "the needs-login flag is cleared");
      assert.equal(captured.length, 1, "exactly one health event");
      assert.deepEqual(captured[0]?.subject, SITE, "the event names the site");
    } finally {

      unsubscribe();
    }
  });

  test("leaves a verified provider's sign-in untouched and emits nothing", async () => {

    const captured: HealthEvent[] = [];

    markSignInVerified(FIOS);

    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      const { body, status } = await postDismiss({ service: "fios" });

      assert.equal(status, 200);
      assert.equal(body.success, true);
      assert.deepEqual(getSignInState(FIOS), { status: "verified", timestamp: BASE_TIME_MS }, "the verified entry stands");
      assert.equal(captured.length, 0, "no health event");
    } finally {

      unsubscribe();
    }
  });

  test("answers success with no health event for a provider whose sign-in is not flagged", async () => {

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      const { body, status } = await postDismiss({ service: "hulu" });

      assert.equal(status, 200);
      assert.equal(body.success, true);
      assert.equal(captured.length, 0, "no health event");
    } finally {

      unsubscribe();
    }
  });

  test("a dismissal by service clears that sign-in alone and one by domain that site alone, so a sign-in record's domain clears nothing of the record's", async () => {

    // A record's flag and a site's stand side by side, so each dismissal is read against the flag it leaves. A body domain names a site whatever record holds
    // it, so verizon.com, the domain of the Fios record, names a site holding no flag and clears nothing.
    markSignInNeedsLogin(FIOS);
    markSignInNeedsLogin(SITE);

    const captured: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => { captured.push(event); });

    try {

      assert.equal((await postDismiss({ domain: "verizon.com" })).status, 200, "a domain a sign-in record holds answers success");
      assert.equal(getSignInState(FIOS)?.status, "needsLogin", "and leaves the record's flag standing");

      assert.equal((await postDismiss({ service: "fios" })).status, 200);
      assert.equal(getSignInState(FIOS), null, "a service clears its sign-in's flag");
      assert.equal(getSignInState(SITE)?.status, "needsLogin", "and leaves the site's flag standing");

      assert.equal((await postDismiss({ domain: SITE_DOMAIN })).status, 200);
      assert.equal(getSignInState(SITE), null, "a site's domain clears that site's flag");
      assert.deepEqual(captured.map(({ status, subject }) => ({ status, subject })), [ { status: "failed", subject: FIOS }, { status: "failed", subject: SITE } ],
        "one removal event for each flag a dismissal cleared, naming its subject");
    } finally {

      unsubscribe();
    }
  });
});

describe("setupAuthEndpoint - GET /auth/status", () => {

  test("returns the documented LoginStatus shape (active, startTime, url)", async () => {

    const res = await fetch(urlFor("/auth/status"));
    const body = await res.json() as AuthResponse;

    assert.equal(res.status, 200);
    assert.equal(typeof body.active, "boolean", "active should be a boolean");

    // startTime and url are nullable when not active.
    assert.ok((body.startTime === null) || (typeof body.startTime === "number"), "startTime should be null or number");
    assert.ok((body.url === null) || (typeof body.url === "string"), "url should be null or string");
  });

  test("active=false in a fresh test environment (no login has been started)", async () => {

    // Because POST /auth/login could not have succeeded (no browser), login mode must remain inactive throughout the suite.
    const res = await fetch(urlFor("/auth/status"));
    const body = await res.json() as AuthResponse;

    assert.equal(body.active, false);
    assert.equal(body.startTime, null, "startTime should be null when inactive");
    assert.equal(body.url, null, "url should be null when inactive");
  });

  test("emits Content-Type application/json", async () => {

    const res = await fetch(urlFor("/auth/status"));

    assert.match(res.headers.get("content-type") ?? "", /application\/json/);
    await res.json();
  });
});

/* The login route carries the tag of a login by service into the session, which the login-end observer hands the check after the login, and a login by channel
 * or by URL carries none. The rows drive the real login module behind the route: a stub browser stands in for Chrome so the start succeeds, POST /auth/done
 * ends the session, and the observer records what each end handed over. The describe runs last and leaves a browser that reads as gone, as the rows above
 * expect, and an empty channel map behind it.
 */
describe("setupAuthEndpoint - POST /auth/login (the service the session carries)", () => {

  // A channel the channel branch resolves, on a page of its own.
  const CHANNEL_KEY = "session-channel";

  let sessions: EndedLoginSession[] = [];

  // A login tab with the surface the login module touches.
  const makeLoginPage = (): Page => ({

    close: async (): Promise<void> => { /* Nothing to close on a stub. */ },
    goto: async (): Promise<void> => { /* Nothing to load on a stub. */ },
    isClosed: (): boolean => false,
    off: (): void => { /* Nothing to remove on a stub. */ },
    on: (): void => { /* The tab never closes on its own here. */ }
  }) as unknown as Page;

  // The login dependencies with the browser the row needs: a connected stub, or none.
  const installBrowser = (browser: Nullable<Browser>): void => {

    setLoginDeps({

      getBrowserInstance: (): Nullable<Browser> => browser,
      openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
      prepareLoginPage: async (): Promise<void> => { /* No site on a stub page needs preparing. */ },
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to settle. */ }
    });
  };

  before(() => {

    buildServiceGroups({ [CHANNEL_KEY]: { name: "Session Channel", url: "https://www.session-channel.test/watch" } });
    installBrowser({ connected: true, newPage: async (): Promise<Page> => makeLoginPage() } as unknown as Browser);
    setLoginModeEndObserver((session) => {

      sessions.push({ ...session });
    });
  });

  after(() => {

    setLoginModeEndObserver(() => { /* No observer once the rows end. */ });
    installBrowser(null);
    clearLoginState();
    buildServiceGroups({});
  });

  beforeEach(() => {

    sessions = [];
  });

  /**
   * Starts a login through the route with the body given, then ends it through POST /auth/done.
   * @param body - The login request's body.
   */
  async function loginThenDone(body: Readonly<Record<string, string>>): Promise<void> {

    const res = await fetch(urlFor("/auth/login"), { body: JSON.stringify(body), headers: { "content-type": "application/json" }, method: "POST" });

    assert.equal(res.status, 200, "the login started");

    const started = await res.json() as AuthResponse;

    assert.equal(started.message, "Login mode started. Finish logging in through the Chrome window.", "the start's message asks the user to finish logging in");

    await (await fetch(urlFor("/auth/done"), { method: "POST" })).json();
  }

  test("a login by service carries its tag into the session the login-end observer hears of", async () => {

    await loginThenDone({ service: "fios" });

    assert.deepEqual(sessions.map(({ service }) => service), ["fios"], "the session named the service the login was started for");
  });

  test("a login by service on a row, as Service Setup's login step asks for, opens the row's start page and carries its tag", async () => {

    await loginThenDone({ service: "disneyplus" });

    assert.deepEqual(sessions, [{ service: "disneyplus", url: "https://www.disneyplus.com/identity/login" }],
      "the session opened the row's start page and named its service");
  });

  test("a login by channel and a login by URL carry no tag", async () => {

    await loginThenDone({ channel: CHANNEL_KEY });
    await loginThenDone({ url: "https://www.session-url.test/login" });

    assert.deepEqual(sessions, [ { service: null, url: "https://www.session-channel.test/watch" }, { service: null, url: "https://www.session-url.test/login" } ],
      "each session named no service, and the check falls back to its page's domain");
  });

  test("a login on a page whose site row declares a login page opens that page, through the one login page override", async () => {

    // Fox One's site row declares its home page as its login page, so a login posted on its player page opens the home page in its place.
    await loginThenDone({ url: "https://www.fox.com/live/channels" });

    assert.deepEqual(sessions, [{ service: null, url: "https://www.fox.com" }], "the session opened the site row's login page");
  });
});
