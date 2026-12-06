/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.test.ts: Unit tests for the Overview's render in overview.ts and the shared builders it composes from in overview.shared.ts. The render is a pure
 * function of the address the page was reached at, the facts, the login alert's view and the system status, so each row hands it literal inputs and reads the
 * places the status display writes into, the addresses Connect a player gives, and the escaping of a version the package registry sent.
 */

import type { OverviewFacts, OverviewService } from "./overviewFacts.shared.ts";
import { describe, test } from "node:test";
import { renderAttentionRows, renderGetStarted, renderOverviewStatus, renderSystemFacts } from "./overview.shared.ts";
import type { LoginAlertView } from "../loginAlert.shared.ts";
import type { OverviewView } from "./overview.shared.ts";
import type { SystemStatus } from "../../../streaming/statusEmitter.shared.ts";
import assert from "node:assert/strict";
import { generateOverviewContent } from "./overview.ts";
import { html } from "../../../utils/index.ts";
import { renderLoginAlert } from "../loginAlert.ts";

// The login alert's view while no service needs login, the view the Overview renders with in every row that is not about the alert.
const NO_LOGIN_ALERT: LoginAlertView = { badge: "", count: 0, lines: html(), menu: html(), serviceLogins: {} };

// The facts of a server that runs normally with nothing to attend to.
const FACTS: OverviewFacts = { channels: 12, channelsFileError: false, chrome: { version: "140.0.1" }, getStartedDone: true, hdhrPort: 5004, restartPending: [],
  runsAsService: false, services: [], setupCompleted: true, sitesNeedingLogin: [], tunes: { made: true, played: true }, unlistedServicesNeedingLogin: [],
  update: null, upgradeRestartOwed: false, version: "1.0.0" };

// A system status with Chrome ready and nothing playing.
const SYSTEM: SystemStatus = { browser: { captureImpaired: false, connected: true, pageCount: 1 }, memory: 412, streams: { active: 0, limit: 10 }, uptime: 600 };

// A version string carrying markup: the latest version arrives from the package registry, so a response carrying this payload would inject it into the page if a
// renderer trusted the string. The network path never has to produce it for the escaping to be worth asserting.
const HOSTILE_VERSION = "1.2.3<img src=x onerror=1>";

/**
 * Renders the Overview from the fixtures, with whatever a row sets beside them.
 * @param options - What the row sets.
 * @param options.baseUrl - The address the page was reached at.
 * @param options.facts - The Overview's facts.
 * @param options.loginAlert - The login alert's view.
 * @returns The Overview's markup.
 */
function renderOverview({ baseUrl = "http://localhost:5589", facts = FACTS, loginAlert = NO_LOGIN_ALERT }: { baseUrl?: string; facts?: OverviewFacts;
  loginAlert?: LoginAlertView; } = {}): string {

  return generateOverviewContent({ baseUrl, facts, loginAlert, system: SYSTEM });
}

describe("generateOverviewContent", () => {

  test("renders the streams card with its table and the empty row the status display writes into", () => {

    // The status display fills #streams-tbody as streams come and go, so the tab renders the table and the row that says no stream plays.
    const markup = renderOverview();

    assert.match(markup, /id="streams-container"/);
    assert.match(markup, /id="streams-tbody"/);
    assert.match(markup, /No streams are playing/);
  });

  test("holds the login alert's lines in Needs attention ahead of the streams, its container empty while the view names no service", () => {

    // The lines container stands in Needs attention whatever the view holds, so the status display always has a target to write a change into, and a view
    // naming a service renders its lines inside it ahead of the streams.
    const view = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);
    const markup = renderOverview({ loginAlert: view });

    assert.ok(markup.includes("<div id=\"login-alert-lines\">" + view.lines + "</div>"), "Needs attention carries the view's lines");
    assert.ok(markup.indexOf(view.lines) < markup.indexOf("id=\"streams-container\""), "the lines sit above the streams");
    assert.ok(renderOverview().includes("<div id=\"login-alert-lines\"></div>"), "an empty view leaves the container empty");
  });

  test("gives Channels DVR the playlist under the address the page was reached at, in the place its Copy reads", () => {

    const baseUrl = "https://prismcast.example.test:5589";

    assert.ok(renderOverview({ baseUrl }).includes("id=\"overview-playlist-url\">" + baseUrl + "/playlist</code>"), "the playlist address names the page's address");
  });

  test("gives Plex the page's host at the configured HDHomeRun port", () => {

    // Plex adds PrismCast at the address it is reached at, so the card renders the port the facts carry from the running configuration. The row moves the port off
    // its default, so a card that printed a fixed port would name the wrong one.
    assert.ok(renderOverview({ baseUrl: "http://192.168.1.100:5589", facts: { ...FACTS, hdhrPort: 5104 } }).includes("id=\"overview-plex-address\">" +
      "192.168.1.100:5104</code>"), "the Plex address names the page's host and the configured HDHomeRun port");
  });
});

describe("the System card and Needs attention's update row", () => {

  test("escape the running version and a newer version the package registry sent", () => {

    const view = { facts: { ...FACTS, update: HOSTILE_VERSION, version: HOSTILE_VERSION }, figuresInMarkup: true, logins: 0, system: SYSTEM, uptime: 600 };
    const markup = renderSystemFacts(view) + renderAttentionRows(view);

    // The running version stands in the System card and the update row, and the newer one in each of them as well, so the encoded form is counted to confirm
    // each was escaped rather than just the first.
    assert.equal((markup.match(/&lt;img src=x onerror=1&gt;/g) ?? []).length, 4, "every version string must be entity-encoded");
    assert.doesNotMatch(markup, /<img/, "no raw tag may reach the rendered markup");
  });

  test("render the running version with What's new and the check for updates, and the newer version only while one is available", () => {

    const current = renderSystemFacts({ facts: FACTS, figuresInMarkup: true, logins: 0, system: SYSTEM, uptime: 600 });
    const update = { facts: { ...FACTS, update: "1.1.0" }, figuresInMarkup: true, logins: 0, system: SYSTEM, uptime: 600 };

    assert.match(current, /<span class="version-container">1\.0\.0 &middot; <a href="#" class="version"/, "the version renders with What's new beside it");
    assert.match(current, /class="btn btn-secondary btn-sm version-check"/, "the check for updates renders beside its answer");
    assert.match(current, /Up to date/, "no update reads as up to date");
    assert.equal(renderAttentionRows({ facts: FACTS, figuresInMarkup: true, logins: 0, system: SYSTEM, uptime: 600 }), "", "and raises no update row");
    assert.match(renderSystemFacts(update), /1\.1\.0 available/, "an available update names its version");
    assert.match(renderAttentionRows(update), /PrismCast v1\.1\.0 is available/, "and raises its row");
  });
});

describe("the Overview's sentences whose words agree with a count", () => {

  /* The status line, Get started's login step and the System card's services fact each choose their words by a count, and the captures render the Overview of a
   * fresh data directory alone, so each sentence is read here at one and at two. Get started shows while it is not done, with setup completed so the services
   * step holds, and the System card reads the same facts.
   */

  // A chosen service by its name, needing a login or logged in.
  const service = (name: string, needsLogin: boolean): OverviewService => ({ name, needsLogin, tag: name.toLowerCase() });

  // The chosen services at one and at two, and a site that needs a login of its own.
  const ONE = ["NBC"];
  const TWO = [ "Hulu", "NBC" ];
  const SITE = "Example Site";

  // The Overview's view of the facts, with how many services the login alert names.
  const viewOf = (facts: OverviewFacts, logins = 0): OverviewView => ({ facts, figuresInMarkup: true, logins, system: SYSTEM, uptime: 600 });

  // Get started's facts, its steps shown, with the chosen services and the sites that need a login.
  const startedFacts = (services: readonly OverviewService[], sitesNeedingLogin: readonly string[] = []): OverviewFacts => {

    return { ...FACTS, getStartedDone: false, services: [...services], sitesNeedingLogin: [...sitesNeedingLogin] };
  };

  // The status line's title, the words beneath Get started's login step, and the System card's services fact, each read from the markup that holds it.
  const statusTitle = (view: OverviewView): string => /<h2 class="overview-status-title">([^<]*)<\/h2>/.exec(renderOverviewStatus(view))?.[1] ?? "";
  const loginStepWords = (facts: OverviewFacts): string => {

    return /Log in to your services<\/span><span class="overview-row-sub">([^<]*)<\/span>/.exec(renderGetStarted(facts))?.[1] ?? "";
  };
  const servicesFact = (facts: OverviewFacts): string => /<dt>Services<\/dt><dd><a href="[^"]*">([^<]*)<\/a><\/dd>/.exec(renderSystemFacts(viewOf(facts)))?.[1] ?? "";

  test("the status line counts the things that need attention", () => {

    assert.equal(statusTitle(viewOf(FACTS, 1)), "1 thing needs your attention");
    assert.equal(statusTitle(viewOf(FACTS, 2)), "2 things need your attention");
  });

  test("Get started's login step names the chosen services that still need a login", () => {

    assert.equal(loginStepWords(startedFacts(ONE.map((name) => service(name, true)))), "0 of 1 logged in. NBC still needs a login.");
    assert.equal(loginStepWords(startedFacts(TWO.map((name) => service(name, true)))), "0 of 2 logged in. Hulu and NBC still need a login.");
  });

  test("Get started's login step says the chosen services are logged in, ahead of a site that still needs a login", () => {

    assert.equal(loginStepWords(startedFacts(ONE.map((name) => service(name, false)), [SITE])), "NBC is logged in. Example Site still needs a login.");
    assert.equal(loginStepWords(startedFacts(TWO.map((name) => service(name, false)), [SITE])), "All 2 services are logged in. Example Site still needs a login.");
  });

  test("Get started's login step says the chosen services are logged in while no site needs a login", () => {

    assert.equal(loginStepWords(startedFacts(ONE.map((name) => service(name, false)))), "Logged in.");
    assert.equal(loginStepWords(startedFacts(TWO.map((name) => service(name, false)))), "All 2 are logged in.");
  });

  test("the System card's services fact says the chosen services are logged in", () => {

    assert.equal(servicesFact(startedFacts(ONE.map((name) => service(name, false)))), "1, logged in");
    assert.equal(servicesFact(startedFacts(TWO.map((name) => service(name, false)))), "2, all logged in");
  });
});
