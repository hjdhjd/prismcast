/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.test.ts: Unit tests for the login alert in loginAlert.ts. collectLoginAlerts is read against a health store on a test clock and the running service
 * list: who it names, by which name, with which domain and icon URL, and in what order, and the stop an automatic login attempt's record ends in, carried while
 * the service's automatic login is on. renderLoginAlert is read for the view's strings: the badge's words, the service display span and the escaping of each
 * name, each line's words for a login, an ask and a stop, and the buttons each line and menu row carries. refreshLoginAlert and installLoginAlertBridge are
 * read through the status stream: one emit per change, a seeded install that sends nothing the page already shows, a health event refreshing the alert, and
 * the unsubscribe ending that. renderLoginCheck is read for each state's text, kind and state, and for naming a service as the alert does, and reportLoginCheck
 * through the status stream, one loginCheck event per report. collectLoginChecks is read for the checks in progress the reports keep: a checking report listing
 * its service and a verdict removing it, one entry per service, the order the checks started, the names read at the collect, and none during a graceful shutdown.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginAttempt, endLoginAttempt, markDomainAuth, markDomainAuthRequired, recordLoginAttempt } from "../../config/health.ts";
import { collectLoginAlerts, collectLoginChecks, installLoginAlertBridge, refreshLoginAlert, renderLoginAlert, renderLoginCheck,
  reportLoginCheck } from "./loginAlert.ts";
import { getAllServiceTags, setServiceOrder } from "../../config/services.ts";
import { noteAutomaticLoginCheck, setAutomaticLoginStopObserver } from "../../browser/automaticLogin.ts";
import { ACTIONS } from "../clientActions.ts";
import { CONFIG } from "../../config/index.ts";
import { LOG } from "../../utils/index.ts";
import type { LoginAlertView } from "./loginAlert.ts";
import type { LoginAttemptStop } from "../../config/health.ts";
import { PREDEFINED_CHANNELS } from "../../channels/index.ts";
import type { StatusEventType } from "../../streaming/statusEmitter.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { setGracefulShutdown } from "../../browser/index.ts";
import { subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { useHealthStoreOnClock } from "../../config/health.helpers.ts";

// The reference instant the store's clock starts at.
const BASE_TIME_MS = 1700000000000;

// The registrable domains of the Fios TV, Fox One and Hulu guide pages, the keys their needs-login flags are recorded under.
const FIOS_DOMAIN = "verizon.com";
const FOX_DOMAIN = "fox.com";
const HULU_DOMAIN = "hulu.com";

// Domains no provider owns, each carrying a builtin domain configuration: Disney+'s and USA Network's channel website.
const DISNEY_DOMAIN = "disneyplus.com";
const SITE_DOMAIN = "usanetwork.com";

// The domains and icon URLs the service list carries for Fios TV and Hulu, the ones the Services link draws each service's icon from.
const FIOS_ICON_URL = "https://tv.verizon.com/favicon.ico";
const FIOS_SERVICE_DOMAIN = "tv.verizon.com";
const HULU_ICON_URL = "https://www.hulu.com/static/icons/apple-touch-icon.png";
const HULU_SERVICE_DOMAIN = "hulu.com";

let dispose: () => Promise<void>;

beforeEach(async () => {

  // Every row starts from an empty store on a test clock, so the flush a mark arms waits on virtual time, and from no service list, so every service is enabled.
  dispose = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));
  setServiceOrder([]);
});

afterEach(async () => {

  CONFIG.channels.automaticLoginServices = [];
  setServiceOrder([]);
  await dispose();
});

/**
 * Reads every button in a fragment of markup as its attributes and its label.
 * @param html - The markup.
 * @returns Each button's attribute text and label, in document order.
 */
function buttonsOf(html: string): { attrs: string; label: string }[] {

  return Array.from(html.matchAll(/<button([^>]*)>([^<]*)<\/button>/g), (match) => ({ attrs: match[1] ?? "", label: match[2] ?? "" }));
}

/**
 * Collects the views the status stream carries as events of one type while a body runs.
 * @param body - The body to run.
 * @param type - The event type to collect, the login alert's by default.
 * @returns The views emitted, in order.
 */
function statusEmits(body: () => void, type: StatusEventType = "loginAlert"): unknown[] {

  const views: unknown[] = [];
  const unsubscribe = subscribeToStatus((event, data) => {

    if(event === type) {

      views.push(data);
    }
  });

  try {

    body();
  } finally {

    unsubscribe();
  }

  return views;
}

describe("collectLoginAlerts", () => {

  test("lists a provider whose domain needs login, named by its Service Setup name", () => {

    markDomainAuthRequired(FIOS_DOMAIN);

    assert.deepEqual(collectLoginAlerts(), [{ domain: FIOS_SERVICE_DOMAIN, iconUrl: FIOS_ICON_URL, name: "Fios TV", tag: "fios" }]);
  });

  test("omits a provider whose service the running list turns off", () => {

    markDomainAuthRequired(FIOS_DOMAIN);
    markDomainAuthRequired(HULU_DOMAIN);
    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", tag: "hulu" }], "only the enabled service is named");
  });

  test("carries the domain and icon URL the service list gives the service, the ones the Services link draws from, rather than its login domain", () => {

    // Fios TV's login is recorded under its registrable domain, which differs from the service's own, so an entry carrying the login domain reads apart here.
    markDomainAuthRequired(FIOS_DOMAIN);

    const chip = getAllServiceTags().find(({ tag }) => tag === "fios");
    const [entry] = collectLoginAlerts();

    assert.ok(chip?.domain && (chip.domain !== FIOS_DOMAIN), "precondition: the service's own domain differs from its login domain");
    assert.ok(entry, "the alert names the service");
    assert.equal(entry.domain, chip.domain, "the entry carries the service's own domain");
    assert.equal(entry.iconUrl, chip.iconUrl, "and the icon URL the chips read");
  });

  test("omits a provider whose domain is verified or unknown", () => {

    markDomainAuth(FIOS_DOMAIN);

    assert.deepEqual(collectLoginAlerts(), [], "a verified domain and an unknown one need no login");
  });

  test("sorts the services by name", () => {

    // Hulu is flagged first, so an answer in the order the flags were recorded would put it ahead of Fios TV.
    markDomainAuthRequired(HULU_DOMAIN);
    markDomainAuthRequired(FIOS_DOMAIN);

    assert.deepEqual(collectLoginAlerts().map(({ name }) => name), [ "Fios TV", "Hulu" ]);
  });

  test("answers an empty list when no domain needs login", () => {

    assert.deepEqual(collectLoginAlerts(), []);
  });

  test("lists a site no provider owns whose domain needs login while a channel lists a source there, named and drawn by its domain", () => {

    // USA Network's channel website carries no provider, and catalog channels list their own site there under Channel Website, which every list enables.
    markDomainAuthRequired(SITE_DOMAIN);
    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [{ domain: SITE_DOMAIN, name: "USA Network" }], "the site is named by its domain's service name");
  });

  test("omits a site once no channel lists a source on its domain under a tag the running list enables", () => {

    // The catalog lists Disney+ sources under Disney+'s own tag alone, so the site leaves the alert once the list turns Disney+ off.
    markDomainAuthRequired(DISNEY_DOMAIN);

    assert.deepEqual(collectLoginAlerts(), [{ domain: DISNEY_DOMAIN, name: "Disney+" }], "with every service enabled, the site is named");

    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [], "and with Disney+ off, it is not");
  });

  test("carries the ask of a needs-login entry raised by a page asking for something besides a login", () => {

    markDomainAuthRequired(FOX_DOMAIN, "zipCode");

    assert.deepEqual(collectLoginAlerts().map((entry) => ({ ask: entry.ask, name: entry.name, tag: ("tag" in entry) ? entry.tag : null })),
      [{ ask: "zipCode", name: "Fox One", tag: "foxone" }]);
  });

  test("carries the ask of a site's needs-login entry as it carries a provider's", () => {

    markDomainAuthRequired(SITE_DOMAIN, "zipCode");

    assert.deepEqual(collectLoginAlerts(), [{ ask: "zipCode", domain: SITE_DOMAIN, name: "USA Network" }]);
  });
});

describe("renderLoginAlert", () => {

  test("renders the singular badge for one service, with no warning sign and no surrounding whitespace", () => {

    // The stylesheet draws the badge's dot, so the badge is the count and its words alone, while each line keeps its warning sign.
    const { badge } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    assert.equal(badge, "1 service needs login");
    assert.equal(badge, badge.trim(), "the badge carries no surrounding whitespace");
  });

  test("renders the plural badge for several services", () => {

    const { badge } = renderLoginAlert([ { name: "Fios TV", tag: "fios" }, { name: "Hulu", tag: "hulu" } ]);

    assert.equal(badge, "2 services need login");
  });

  test("renders each line as a service row naming the service", () => {

    const { lines } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    assert.match(lines, /class="login-alert-row"/, "the line is a service row");
    assert.ok(lines.replaceAll(/<[^>]*>/g, "").includes("Fios TV needs you to log in."), "the line names the service");
  });

  test("names the service in each menu row and line through its small service display span, with its domain and icon URL and its name escaped once", () => {

    // The page's service-display pass reads the span's attributes and text to draw the icon, so the span carries the entry's domain and icon URL as given.
    const { lines, menu } = renderLoginAlert([{ domain: "tv.example.test", iconUrl: "https://tv.example.test/icon.png", name: "A&B", tag: "fios" }]);
    const span = "<span class=\"provider-display\" data-domain=\"tv.example.test\" data-icon-url=\"https://tv.example.test/icon.png\" data-sm>A&amp;B</span>";

    assert.ok(menu.includes("<span class=\"login-alert-service\">" + span + "</span>"), "the menu row names the service through its span");
    assert.ok(lines.includes("<span class=\"login-alert-service\">" + span + "</span> <span class=\"login-alert-words\">needs you to log in.</span>"),
      "the line names it through its span, before the sentence's own words");

    for(const [ place, html ] of Object.entries({ lines, menu })) {

      assert.ok(!html.includes("&amp;amp;"), "the " + place + " escape the name once");
    }
  });

  test("escapes each service name in the lines and the menu", () => {

    const { lines, menu } = renderLoginAlert([{ name: "A&B <Service>", tag: "fios" }]);

    for(const [ place, html ] of Object.entries({ lines, menu })) {

      assert.ok(html.includes("A&amp;B &lt;Service&gt;"), "the " + place + " carry the escaped name");
      assert.ok(!html.includes("<Service>"), "the " + place + " never carry the raw name");
    }
  });

  test("gives each line and menu row a Log in and a Dismiss button carrying the service tag", () => {

    const { lines, menu } = renderLoginAlert([ { name: "Fios TV", tag: "fios" }, { name: "Hulu", tag: "hulu" } ]);

    for(const html of [ lines, menu ]) {

      const buttons = buttonsOf(html);

      assert.deepEqual(buttons.map(({ label }) => label), [ "Log in", "Dismiss", "Log in", "Dismiss" ], "each service carries its Log in and Dismiss buttons");

      for(const [ index, tag ] of [ "fios", "fios", "hulu", "hulu" ].entries()) {

        const button = buttons[index];
        const action = (button?.label === "Log in") ? ACTIONS.startServiceLogin : ACTIONS.dismissServiceLogin;

        assert.ok(button?.attrs.includes("data-click-action=\"" + action + "\""), "the " + String(button?.label) + " button carries its action");
        assert.ok(button?.attrs.includes("data-service=\"" + tag + "\""), "the " + String(button?.label) + " button carries the service tag");
      }
    }
  });

  test("gives a site's line and menu row a Log in opening the site's home page as a source's login does, and a Dismiss carrying its domain", () => {

    const { lines, menu } = renderLoginAlert([{ domain: SITE_DOMAIN, name: "USA Network" }]);

    for(const html of [ lines, menu ]) {

      const [ login, dismiss ] = buttonsOf(html);

      assert.deepEqual([ login?.label, dismiss?.label ], [ "Log in", "Dismiss" ], "the site carries its Log in and Dismiss buttons");
      assert.ok(login?.attrs.includes("data-click-action=\"" + ACTIONS.startSourceLogin + "\""), "the Log in starts a login at a URL");
      assert.ok(login?.attrs.includes("data-url=\"https://" + SITE_DOMAIN + "/\""), "the site's home page");
      assert.ok(dismiss?.attrs.includes("data-click-action=\"" + ACTIONS.dismissServiceLogin + "\""), "the Dismiss dismisses the alert's row");
      assert.ok(dismiss?.attrs.includes("data-domain=\"" + SITE_DOMAIN + "\""), "carrying the site's domain");
      assert.ok(!html.includes("data-service="), "and no button carries a service tag");
    }
  });

  test("closes the dropdown from the menu's Log in alone", () => {

    const { lines, menu } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);
    const closers = (html: string): string[] => buttonsOf(html).filter(({ attrs }) => attrs.includes("data-click-close-dropdown")).map(({ label }) => label);

    assert.deepEqual(closers(menu), ["Log in"], "the menu's Log in closes the dropdown and its Dismiss leaves it open");
    assert.deepEqual(closers(lines), [], "no line's button closes a dropdown");
  });

  test("renders every string empty when no service needs login", () => {

    assert.deepEqual(renderLoginAlert([]), { badge: "", lines: "", menu: "" });
  });

  test("renders an entry with an ask as an unfinished login in its line, and its menu row, badge and buttons as a login's", () => {

    const { badge, lines, menu } = renderLoginAlert([{ ask: "zipCode", name: "Fox One", tag: "foxone" }]);
    const textOf = (html: string): string => html.replaceAll(/<[^>]*>/g, "");

    assert.equal(textOf(lines), "Fox One needs you to finish logging in. Its page is asking for something PrismCast can't complete on its own.Log inDismiss",
      "the line says the login is unfinished, ahead of its buttons");
    assert.equal(textOf(menu), "Fox OneLog inDismiss", "the menu row carries no words");
    assert.equal(badge, "1 service needs login", "the badge reads as a login's");

    for(const html of [ lines, menu ]) {

      assert.deepEqual(buttonsOf(html).map(({ label }) => label), [ "Log in", "Dismiss" ], "and the buttons are a login's");
    }
  });
});

describe("refreshLoginAlert", () => {

  test("emits once for each change to the view", () => {

    // A refresh over the empty store first sets the last view to the empty one, whatever an earlier row left, so the statements below start from a known view.
    refreshLoginAlert();

    const views = statusEmits(() => {

      markDomainAuthRequired(FIOS_DOMAIN);
      refreshLoginAlert();
      refreshLoginAlert();
      markDomainAuthRequired(HULU_DOMAIN);
      refreshLoginAlert();
    });

    assert.equal(views.length, 2, "one emit for each change, and none for the unchanged refresh between them");
    assert.equal((views[0] as LoginAlertView).badge, "1 service needs login");
    assert.equal((views[1] as LoginAlertView).badge, "2 services need login");
  });
});

describe("installLoginAlertBridge", () => {

  test("seeds the last view, so an unchanged first refresh emits nothing", () => {

    // The last view is set to the empty one before the flag, so only a seed at install can make it match the flagged view the refresh renders.
    refreshLoginAlert();
    markDomainAuthRequired(FIOS_DOMAIN);

    const unsubscribe = installLoginAlertBridge();

    try {

      assert.deepEqual(statusEmits(() => { refreshLoginAlert(); }), [], "the page already renders the seeded view");
    } finally {

      unsubscribe();
    }
  });

  test("refreshes the alert on a health event that changes it", () => {

    const unsubscribe = installLoginAlertBridge();

    try {

      const views = statusEmits(() => { markDomainAuthRequired(FIOS_DOMAIN); });

      assert.equal(views.length, 1, "one emit for the flag");
      assert.deepEqual(views[0], renderLoginAlert([{ domain: FIOS_SERVICE_DOMAIN, iconUrl: FIOS_ICON_URL, name: "Fios TV", tag: "fios" }]));
    } finally {

      unsubscribe();
    }
  });

  test("refreshes the alert once when a standing flag gains an ask", () => {

    // The plain flag stands before the install, so the seeded view already names the service as a login, and the ask is the one change the refresh can send.
    markDomainAuthRequired(FOX_DOMAIN);

    const unsubscribe = installLoginAlertBridge();

    try {

      const views = statusEmits(() => { markDomainAuthRequired(FOX_DOMAIN, "zipCode"); });

      assert.equal(views.length, 1, "one emit for the ask");
      assert.ok((views[0] as LoginAlertView).lines.includes("needs you to finish logging in."), "carrying the unfinished login's words");
    } finally {

      unsubscribe();
    }
  });

  test("stops refreshing once unsubscribed", () => {

    const unsubscribe = installLoginAlertBridge();

    unsubscribe();

    assert.deepEqual(statusEmits(() => { markDomainAuthRequired(FIOS_DOMAIN); }), [], "a health event after the unsubscribe emits nothing");
  });
});

/* The stop of an automatic login: Hulu's needs-login flag stands, a record of an automatic login attempt on its domain ends in a stop, and the running list of
 * services whose automatic login is on, which the suite's teardown empties, says whether the line shows it. Each row reads the line's text with its tags
 * stripped, so the words are read byte for byte as a person reads them.
 */
describe("an automatic login's stop", () => {

  // The line's words for each stop, after the service's name and ahead of its buttons.
  const STOP_WORDS: Readonly<Record<LoginAttemptStop, string>> = {

    needsPerson: " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page asked for something PrismCast can't complete on " +
      "its own.",
    unrecognized: " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page showed something PrismCast didn't recognize."
  };

  /**
   * Reads the text of a fragment of markup with its tags stripped.
   * @param html - The markup.
   * @returns The text.
   */
  function textOf(html: string): string {

    return html.replaceAll(/<[^>]*>/g, "");
  }

  /**
   * Records an automatic login attempt on a domain and ends it with a stop, each step asserted as the precondition it is.
   * @param domain - The auth domain.
   * @param stop - The stop to end the record with.
   */
  async function stopAttempt(domain: string, stop: LoginAttemptStop): Promise<void> {

    assert.equal(await recordLoginAttempt(domain), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(domain, stop), true, "precondition: the stop ended the record");
  }

  test("each stop shows in the line in its own words, while the menu row, the badge, the buttons and the logged-out pop-up stay a login's", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markDomainAuthRequired(HULU_DOMAIN);

    for(const stop of [ "needsPerson", "unrecognized" ] as const) {

      // eslint-disable-next-line no-await-in-loop
      await stopAttempt(HULU_DOMAIN, stop);

      const entries = collectLoginAlerts();
      const { badge, lines, menu } = renderLoginAlert(entries);

      assert.deepEqual(entries.map((entry) => ("tag" in entry) ? { carried: entry.stop, tag: entry.tag } : { domain: entry.domain }),
        [{ carried: stop, tag: "hulu" }], "the entry carries the " + stop + " stop");
      assert.equal(textOf(lines), "Hulu" + STOP_WORDS[stop] + "Log inDismiss", "the line says the " + stop + " stop's words, ahead of its buttons");
      assert.equal(textOf(menu), "HuluLog inDismiss", "the menu row carries no words");
      assert.equal(badge, "1 service needs login", "the badge reads as a login's");
      assert.deepEqual(buttonsOf(lines).map(({ label }) => label), [ "Log in", "Dismiss" ], "and the buttons are a login's");
      assert.equal(renderLoginCheck({ service: "hulu", state: "loggedOut" }).message, "Hulu still needs you to log in.", "the logged-out pop-up says nothing of it");

      // The lift a confirmed login check makes, so the next stop starts from no record.
      clearLoginAttempt(HULU_DOMAIN);
    }
  });

  test("a stop shows only while the service's automatic login is on", async () => {

    markDomainAuthRequired(HULU_DOMAIN);
    await stopAttempt(HULU_DOMAIN, "unrecognized");
    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + STOP_WORDS.unrecognized + "Log inDismiss", "precondition: the stop shows");

    CONFIG.channels.automaticLoginServices = [];

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", tag: "hulu" }], "the entry carries no stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Log inDismiss", "and the line says a login's words");

    CONFIG.channels.automaticLoginServices = ["cox"];

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Log inDismiss", "another service's automatic login shows none");
  });

  test("an unfinished record, and no record at all, show a login's words while the service's automatic login is on", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markDomainAuthRequired(HULU_DOMAIN);

    assert.deepEqual(collectLoginAlerts().map((entry) => "stop" in entry), [false], "no record stands, so the entry carries no stop");

    assert.equal(await recordLoginAttempt(HULU_DOMAIN), true, "precondition: the record landed, unfinished");

    assert.deepEqual(collectLoginAlerts().map((entry) => "stop" in entry), [false], "an unfinished record carries no stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Log inDismiss", "and the line says a login's words");
  });

  test("an ask's words take the line's place ahead of a stop's", () => {

    const { lines } = renderLoginAlert([{ ask: "zipCode", name: "Fox One", stop: "unrecognized", tag: "foxone" }]);

    assert.equal(textOf(lines), "Fox One needs you to finish logging in. Its page is asking for something PrismCast can't complete on its own.Log inDismiss");
  });

  test("escapes the service name the stop's words carry", () => {

    const { lines } = renderLoginAlert([{ name: "A&B <Service>", stop: "needsPerson", tag: "hulu" }]);

    assert.ok(lines.includes("couldn't finish logging in to A&amp;B &lt;Service&gt; automatically."), "the words carry the escaped name");
    assert.ok(!lines.includes("<Service>"), "and never the raw one");
  });

  test("an end emits no health event, so the bridge sends nothing, and a refresh sends the stop's words once", async () => {

    // The record stands unfinished before the install, so the seeded view says a login's words, and the stop is the one change a refresh can send.
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markDomainAuthRequired(HULU_DOMAIN);

    assert.equal(await recordLoginAttempt(HULU_DOMAIN), true, "precondition: the record landed");

    const unsubscribe = installLoginAlertBridge();

    try {

      assert.deepEqual(statusEmits(() => { endLoginAttempt(HULU_DOMAIN, "needsPerson"); }), [], "the end raised no health event for the bridge to refresh on");

      const views = statusEmits(() => {

        refreshLoginAlert();
        refreshLoginAlert();
      });

      assert.equal(views.length, 1, "the first refresh sent the changed view, and the second nothing");
      assert.equal(textOf((views[0] as LoginAlertView).lines), "Hulu" + STOP_WORDS.needsPerson + "Log inDismiss", "carrying the stop's words");
    } finally {

      unsubscribe();
    }
  });

  test("a stop the automatic login writes refreshes the alert once through the stop observer, as the composition root wires it", async (t) => {

    // The automatic login check's logged-out answer is the stop written outside an attempt's page, on the default ports, so the row reads the real end and the
    // real observer call app.ts wires.
    t.mock.method(LOG, "warn", () => { /* The stop's warning is the automatic login suite's to read. */ });
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markDomainAuthRequired(HULU_DOMAIN);

    assert.equal(await recordLoginAttempt(HULU_DOMAIN), true, "precondition: the record landed");

    const unsubscribe = installLoginAlertBridge();

    setAutomaticLoginStopObserver(refreshLoginAlert);

    try {

      const views = statusEmits(() => { noteAutomaticLoginCheck({ service: "hulu", state: "loggedOut" }); });

      assert.equal(views.length, 1, "the stop refreshed the alert once");
      assert.equal(textOf((views[0] as LoginAlertView).lines), "Hulu" + STOP_WORDS.unrecognized + "Log inDismiss", "carrying the stop's words");
    } finally {

      setAutomaticLoginStopObserver(() => { /* No page to refresh. */ });
      unsubscribe();
    }
  });
});

describe("renderLoginCheck", () => {

  test("renders each state's text and kind, with the check's service and state beside them", () => {

    assert.deepEqual(([ "checking", "confirmed", "loggedOut", "unconfirmed" ] as const).map((state) => renderLoginCheck({ service: "fios", state })), [
      { message: "Checking your Fios TV login...", service: "fios", state: "checking", type: "info" },
      { message: "You're logged in to Fios TV.", service: "fios", state: "confirmed", type: "success" },
      { message: "Fios TV still needs you to log in.", service: "fios", state: "loggedOut", type: "warning" },
      { message: "PrismCast couldn't confirm your Fios TV login.", service: "fios", state: "unconfirmed", type: "warning" }
    ]);
  });

  test("names a service through the login alert's lookup", () => {

    // The pop-up and the alert's line read the service's name through the same lookup, so the two name the service alike.
    markDomainAuthRequired(FOX_DOMAIN);

    assert.deepEqual(collectLoginAlerts().map((entry) => ({ name: entry.name, tag: ("tag" in entry) ? entry.tag : null })), [{ name: "Fox One", tag: "foxone" }],
      "the alert names the service by its Service Setup name");
    assert.equal(renderLoginCheck({ service: "foxone", state: "checking" }).message, "Checking your Fox One login...", "the pop-up names it the same way");
  });

  test("renders a logged-out check of a service whose domain's entry carries an ask in the unfinished login's words", () => {

    markDomainAuthRequired(FOX_DOMAIN, "zipCode");

    assert.deepEqual(renderLoginCheck({ service: "foxone", state: "loggedOut" }), { message: "Fox One still needs you to finish logging in. Its page is asking for " +
      "something PrismCast can't complete on its own.", service: "foxone", state: "loggedOut", type: "warning" });
  });
});

describe("reportLoginCheck", () => {

  test("emits the check's view on the status stream as one loginCheck event", () => {

    const check = { service: "fios", state: "loggedOut" } as const;
    const views = statusEmits(() => { reportLoginCheck(check); }, "loginCheck");

    assert.deepEqual(views, [renderLoginCheck(check)], "one event carrying the rendered view");
  });
});

/* The checks in progress are the module's own state, written by the reports alone, so each row reports a verdict for every service it started a check for once
 * it ends, and the next row starts from an empty list with no reset made for the tests.
 */
describe("collectLoginChecks", () => {

  // The services a row started a check for, each answered once the row ends.
  let started: string[] = [];

  /**
   * Reports a check's start, remembering its service for the row's cleanup.
   * @param service - The service whose check starts.
   */
  function startCheck(service: string): void {

    started.push(service);
    reportLoginCheck({ service, state: "checking" });
  }

  afterEach(() => {

    setGracefulShutdown(false);

    for(const service of started) {

      reportLoginCheck({ service, state: "unconfirmed" });
    }

    started = [];
  });

  test("a checking report lists the service's Checking view, and each verdict removes it", () => {

    for(const verdict of [ "confirmed", "loggedOut", "unconfirmed" ] as const) {

      startCheck("fios");

      assert.deepEqual(collectLoginChecks(), [renderLoginCheck({ service: "fios", state: "checking" })], "the check in progress is listed as the page shows it");

      reportLoginCheck({ service: "fios", state: verdict });

      assert.deepEqual(collectLoginChecks(), [], "the " + verdict + " verdict removed it");
    }
  });

  test("a second checking report for a service keeps one entry", () => {

    startCheck("fios");
    startCheck("fios");

    assert.deepEqual(collectLoginChecks().map(({ service }) => service), ["fios"], "the service is listed once");
  });

  test("lists the checks in the order they started, whatever their names", () => {

    // Hulu's check starts first, so a list sorted by name would put Fios TV ahead of it.
    startCheck("hulu");
    startCheck("fios");

    assert.deepEqual(collectLoginChecks().map(({ message }) => message), [ "Checking your Hulu login...", "Checking your Fios TV login..." ]);
  });

  test("names the services at the collect, reading the service list once for the whole list and not at all while no check is in progress", (t) => {

    /* The service list read scans every channel, and its first step reads the keys of the predefined channels, which nothing else a collect runs reads, so the
     * row counts the reads by those calls. Each view also shows the collect names a service through the alert's lookup.
     */
    const keys = t.mock.method(Object, "keys");
    const reads = (): number => keys.mock.calls.filter((call) => call.arguments[0] === PREDEFINED_CHANNELS).length;

    assert.deepEqual(collectLoginChecks(), [], "no check is in progress");
    assert.equal(reads(), 0, "and the empty collect read no names");

    startCheck("foxone");
    startCheck("hulu");

    const before = reads();
    const views = collectLoginChecks();

    assert.equal(reads() - before, 1, "one read of the service list named every check the collect lists");
    assert.deepEqual(views.map(({ message }) => message), [ "Checking your Fox One login...", "Checking your Hulu login..." ], "each named as the alert names it");
  });

  test("answers none once a graceful shutdown has begun", () => {

    startCheck("fios");
    setGracefulShutdown(true);

    assert.deepEqual(collectLoginChecks(), [], "a page connecting during the shutdown takes no Checking");

    setGracefulShutdown(false);

    assert.equal(collectLoginChecks().length, 1, "while the check stays listed, so the shutdown alone answered none");
  });
});
