/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.test.ts: Unit tests for the login alert in loginAlert.ts. collectLoginAlerts is read against a health store on a test clock and the running service list:
 * who it names, a provider's service, a sign-in row's and a site, by which name, with which domain and icon URL, and in what order, and the stop an automatic login
 * attempt's record ends in, carried while the service's automatic login is on, beside a flag and on a sign-in whose flag a dismissal cleared, and the too-slow line, at
 * and past its count of slow tries in a row and through a try begun there, and gone at a dismissal or with the setting off, and the stop a TV Everywhere login ended in,
 * a site's and Fox One's, carried while the switch that login reads is on, a site's only while its mark records a TV provider link and its row keeping its Dismiss
 * through it, and the link a line carries to the automatic login switch its subject could use while that switch is off, in the form the switch takes, on the lines alone
 * and never on a line carrying an ask, gone the moment a switch turned through its writer turns on.
 * renderLoginAlert is read for the view's strings: the badge's words, the service display span and the escaping of each name, each line's words for a login, an ask and a
 * stop, and the buttons each line and menu row carries.
 * refreshLoginAlert and installLoginAlertBridge are read through the status stream: one emit per change, a seeded install that sends nothing the page already
 * shows, a health event refreshing the alert, and the unsubscribe ending that.
 * renderLoginCheck is read for each state's text, kind and state, and for naming a service as the alert does, and reportLoginCheck through the status stream,
 * one loginCheck event per report. collectLoginChecks is read for the checks in progress the reports keep: a checking report listing its service and a
 * verdict removing it, one entry per service, the order the checks started, the names read at the collect, and none during a graceful shutdown.
 */

import { DOMAIN_CONFIG, getSignIn } from "../../providers/registry.ts";
import { LOG, setGracefulShutdown } from "../../utils/index.ts";
import { LOGIN_ATTEMPT_STOPS, TV_EVERYWHERE_LOGIN_STOPS } from "../../config/services/health/healthRecords.ts";
import type { LoginAttemptStop, TvEverywhereLoginStop } from "../../config/services/health/healthRecords.ts";
import type { SignIn, SignInSubject } from "../../types/index.ts";
import { TestClock, waitUntil } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getAllServiceTags, mutateAutomaticLoginService, setAutomaticLoginListObserver, setServiceOrder } from "../../config/services/services.ts";
import { clearLoginAttempt, clearSignInNeedsLogin, endLoginAttempt, endLoginAttemptTooSlow, endTvEverywhereLogin, getLinkEntry, markSignInNeedsLogin, markSignInVerified,
  recordLoginAttempt, recordTvEverywhereLoginStart } from "../../config/services/health/signInHealth.ts";
import { collectLoginAlerts, collectLoginChecks, installLoginAlertBridge, refreshLoginAlert, renderLoginAlert, renderLoginCheck, renderServiceLoginButton,
  reportLoginCheck } from "./loginAlert.ts";
import { defaultAutomaticLoginDeps, noteAutomaticLoginCheck, requestAutomaticLogin, setAutomaticLoginStopObserver,
  stopAutomaticLogin } from "../../browser/background/automaticLogin/automaticLogin.ts";
import { initializeUserChannels, mutateChannels } from "../../config/channels/store/loadedChannels.ts";
import { ACTIONS } from "../kit/clientActions.shared.ts";
import type { AutomaticLoginDeps } from "../../browser/background/automaticLogin/automaticLogin.ts";
import type { Browser } from "puppeteer-core";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { LoginAlertView } from "./loginAlert.shared.ts";
import { PREDEFINED_CHANNELS } from "../../config/channels/catalog.ts";
import type { StatusEventType } from "../../streaming/statusEmitter.shared.ts";
import assert from "node:assert/strict";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import { mutateProfiles } from "../../config/profiles/userProfiles.ts";
import { readListedSubjectChannels } from "../../config/channels/userChannels.ts";
import { subscribeToHealth } from "../../config/services/health/health.ts";
import { subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The reference instant the store's clock starts at.
const BASE_TIME_MS = 1700000000000;

// The Fios TV, Fox One and Hulu sign-in records' subjects, the keys their needs-login flags are recorded under.
const FIOS: SignInSubject = { id: "fios", kind: "signIn" };
const FOX: SignInSubject = { id: "foxone", kind: "signIn" };
const HULU: SignInSubject = { id: "hulu", kind: "signIn" };

// The subject of Disney+'s sign-in row, a record no provider's module names, whose site row declares the icon its service shows.
const DISNEY: SignInSubject = { id: "disneyplus", kind: "signIn" };

// A domain no sign-in record holds, carrying a builtin domain configuration: USA Network's channel website, and the site it stands as.
const SITE_DOMAIN = "usanetwork.com";
const SITE: SignInSubject = { domain: SITE_DOMAIN, kind: "site" };

/**
 * Reads a sign-in record from the registry by its id, the record an automatic login attempt's record is filed by.
 * @param id - The record's id.
 * @returns The record.
 */
function signInOf(id: string): SignIn {

  const signIn = getSignIn(id);

  assert.ok(signIn, "precondition: the registry holds the record " + id);

  return signIn;
}

// The Hulu and Disney+ sign-in records, each automatic login attempt's record a row writes being filed by its record.
const HULU_SIGN_IN = signInOf("hulu");
const DISNEY_SIGN_IN = signInOf("disneyplus");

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
 * Reads the text of a fragment of markup with its tags stripped, so a line's words are read byte for byte as a person reads them.
 * @param html - The markup.
 * @returns The text.
 */
function textOf(html: string): string {

  return html.replaceAll(/<[^>]*>/g, "");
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

  test("lists a provider whose sign-in needs login, named by its Service Setup name", () => {

    markSignInNeedsLogin(FIOS);

    assert.deepEqual(collectLoginAlerts(), [{ domain: FIOS_SERVICE_DOMAIN, iconUrl: FIOS_ICON_URL, name: "Fios TV", tag: "fios" }]);
  });

  test("omits a provider whose service the running list turns off", () => {

    markSignInNeedsLogin(FIOS);
    markSignInNeedsLogin(HULU);
    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", setUpTag: "hulu", tag: "hulu" }],
      "only the enabled service is named");
  });

  test("carries the domain and icon URL the service list gives the service, the ones the Services link draws from, rather than its login domain", () => {

    // Fios TV's sign-in record sits on its registrable domain, verizon.com, which differs from the service's own, so an entry carrying it reads apart here.
    markSignInNeedsLogin(FIOS);

    const chip = getAllServiceTags().find(({ tag }) => tag === "fios");
    const [entry] = collectLoginAlerts();

    assert.ok(chip?.domain && (chip.domain !== "verizon.com"), "precondition: the service's own domain differs from its sign-in record's domain");
    assert.ok(entry, "the alert names the service");
    assert.equal(entry.domain, chip.domain, "the entry carries the service's own domain");
    assert.equal(entry.iconUrl, chip.iconUrl, "and the icon URL the chips read");
  });

  test("omits a provider whose sign-in is verified or unknown", () => {

    markSignInVerified(FIOS);

    assert.deepEqual(collectLoginAlerts(), [], "a verified sign-in and an unknown one need no login");
  });

  test("sorts the services by name", () => {

    // Hulu is flagged first, so an answer in the order the flags were recorded would put it ahead of Fios TV.
    markSignInNeedsLogin(HULU);
    markSignInNeedsLogin(FIOS);

    assert.deepEqual(collectLoginAlerts().map(({ name }) => name), [ "Fios TV", "Hulu" ]);
  });

  test("answers an empty list when no subject needs login", () => {

    assert.deepEqual(collectLoginAlerts(), []);
  });

  test("lists a site no provider owns that needs login while a channel lists a source there, named by its domain and drawn by its site row's icon", () => {

    // USA Network's channel website carries no provider, and catalog channels list their own site there under Channel Website, which every list enables.
    markSignInNeedsLogin(SITE);
    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [{ domain: SITE_DOMAIN, iconUrl: DOMAIN_CONFIG[SITE_DOMAIN]?.iconUrl, name: "USA Network" }],
      "the site is named by its domain's service name and drawn by the icon its site row declares");
  });

  test("omits a site no record holds once no channel lists a source on its domain under a tag the running list enables", () => {

    // An invented domain no record holds and no channel lists a source on, so its flag names no site whatever the list enables.
    markSignInNeedsLogin({ domain: "unlisted-site.test", kind: "site" });

    assert.deepEqual(collectLoginAlerts(), [], "with every service enabled, the unlisted site is not named");
  });

  test("lists a site no record holds while a user channel lists it under a tag the running list enables, and omits it once the list turns that tag off",
    async () => {

      // An invented site a user's mapping gives a service tag of its own, so its one channel lists it under that tag rather than under Channel Website, which
      // every list enables. The mapping and the channel land through their stores on the row's data directory and leave with the row.
      await initializeUserChannels();
      await mutateProfiles((data) => {

        data.domains["tagged-site.test"] = { profile: "standard", service: "Tagged Site", serviceTag: "taggedsite" };
      });
      await mutateChannels((data) => {

        data.channels["tagged-site-live"] = { name: "Tagged Site Live", url: "https://www.tagged-site.test/live" };
      });

      try {

        markSignInNeedsLogin({ domain: "tagged-site.test", kind: "site" });
        setServiceOrder([ "hulu", "taggedsite" ]);

        assert.deepEqual(collectLoginAlerts(), [{ domain: "tagged-site.test", iconUrl: undefined, name: "Tagged Site" }],
          "the site is named while the list enables its tag, with no icon a mapping declares");

        setServiceOrder(["hulu"]);

        assert.deepEqual(collectLoginAlerts(), [], "and once the list turns its tag off, it is not named");
      } finally {

        await mutateChannels((data) => {

          Reflect.deleteProperty(data.channels, "tagged-site-live");
        });
        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "tagged-site.test");
        });
        buildServiceGroups({});
      }
    });

  test("names no row for a flagged site youtube.com while only YouTube TV sources sit on its domain, and one once a channel lists a plain YouTube source",
    async () => {

      // The catalog lists youtube.com only through YouTube TV sources, which read YouTube TV's record, so the site holds no listed source until a user's channel
      // on a plain YouTube page lists one under Channel Website, which every list enables.
      await initializeUserChannels();

      try {

        markSignInNeedsLogin({ domain: "youtube.com", kind: "site" });

        assert.ok(readListedSubjectChannels().signIns.has("yttv"), "precondition: YouTube TV sources list");
        assert.deepEqual(collectLoginAlerts(), [], "the site is not named while only YouTube TV sources sit on its domain");

        await mutateChannels((data) => {

          data.channels["plain-youtube-live"] = { name: "Plain YouTube Live", url: "https://www.youtube.com/@plain/live" };
        });

        assert.deepEqual(collectLoginAlerts(), [{ domain: "youtube.com", iconUrl: DOMAIN_CONFIG["youtube.com"]?.iconUrl, name: "YouTube" }],
          "and is named once a plain YouTube source lists");
      } finally {

        await mutateChannels((data) => {

          Reflect.deleteProperty(data.channels, "plain-youtube-live");
        });
        buildServiceGroups({});
      }
    });

  test("lists a sign-in row's flagged service by its record's id, drawn by its site row's icon, while the running list enables its tag", () => {

    // Disney+'s row is a record no module names, and the service list gives its tag the domain and the icon its site row declares. With no list saved every tag
    // reads as enabled, so the row shows whether or not a channel lists a Disney+ source.
    const chip = getAllServiceTags().find(({ tag }) => tag === "disneyplus");

    markSignInNeedsLogin(DISNEY);

    assert.equal(chip?.iconUrl, DOMAIN_CONFIG["disneyplus.com"]?.iconUrl, "precondition: the service list draws Disney+ by its site row's icon");
    assert.deepEqual(collectLoginAlerts(), [{ domain: chip?.domain, iconUrl: chip?.iconUrl, name: "Disney+", setUpTag: "disneyplus", tag: "disneyplus" }],
      "the row is named as a service, keyed by its record's id, with its site row's icon");

    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [], "and with Disney+ off the list, it is not named");
  });

  test("carries the ask of a needs-login entry raised by a page asking for something besides a login", () => {

    markSignInNeedsLogin(FOX, { ask: "zipCode" });

    assert.deepEqual(collectLoginAlerts().map((entry) => ({ ask: entry.ask, name: entry.name, tag: ("tag" in entry) ? entry.tag : null })),
      [{ ask: "zipCode", name: "Fox One", tag: "foxone" }]);
  });

  test("carries the ask of a site's needs-login entry as it carries a provider's", () => {

    markSignInNeedsLogin(SITE, { ask: "zipCode" });

    assert.deepEqual(collectLoginAlerts(), [{ ask: "zipCode", domain: SITE_DOMAIN, iconUrl: DOMAIN_CONFIG[SITE_DOMAIN]?.iconUrl, name: "USA Network" }]);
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

    // A line reads Log in first, and the badge's menu reads Dismiss first, as the bar draws it.
    const { lines, menu } = renderLoginAlert([ { name: "Fios TV", tag: "fios" }, { name: "Hulu", tag: "hulu" } ]);

    for(const [ html, labels ] of [ [ lines, [ "Log in", "Dismiss", "Log in", "Dismiss" ] ], [ menu, [ "Dismiss", "Log in", "Dismiss", "Log in" ] ] ] as const) {

      const buttons = buttonsOf(html);

      assert.deepEqual(buttons.map(({ label }) => label), labels, "each service carries its Log in and Dismiss buttons");

      for(const [ index, tag ] of [ "fios", "fios", "hulu", "hulu" ].entries()) {

        const button = buttons[index];
        const action = (button?.label === "Log in") ? ACTIONS.startServiceLogin : ACTIONS.dismissServiceLogin;

        assert.ok(button?.attrs.includes("data-click-action=\"" + action + "\""), "the " + String(button?.label) + " button carries its action");
        assert.ok(button?.attrs.includes("data-service=\"" + tag + "\""), "the " + String(button?.label) + " button carries the service tag");
      }
    }
  });

  test("gives the line and menu row of an entry carrying a stop a Log in alone, carrying the service tag", () => {

    const { lines, menu } = renderLoginAlert([{ name: "Hulu", stop: "needsPerson", tag: "hulu" }]);

    for(const html of [ lines, menu ]) {

      assert.deepEqual(buttonsOf(html).map(({ attrs, label }) => [ label, attrs.includes("data-click-action=\"" + ACTIONS.startServiceLogin + "\""),
        attrs.includes("data-service=\"hulu\"") ]), [[ "Log in", true, true ]], "the row offers the service's Log in alone");
    }
  });

  test("gives a site's line and menu row a Log in opening the site's home page as a source's login does, and a Dismiss carrying its domain", () => {

    // A line reads Log in first, and the badge's menu reads Dismiss first, as the bar draws it.
    const { lines, menu } = renderLoginAlert([{ domain: SITE_DOMAIN, name: "USA Network" }]);

    for(const [ html, labels ] of [ [ lines, [ "Log in", "Dismiss" ] ], [ menu, [ "Dismiss", "Log in" ] ] ] as const) {

      const buttons = buttonsOf(html);
      const login = buttons.find(({ label }) => label === "Log in");
      const dismiss = buttons.find(({ label }) => label === "Dismiss");

      assert.deepEqual(buttons.map(({ label }) => label), labels, "the site carries its Log in and Dismiss buttons");
      assert.ok(login?.attrs.includes("data-click-action=\"" + ACTIONS.startSourceLogin + "\""), "the Log in starts a login at a URL");
      assert.ok(login?.attrs.includes("data-url=\"https://" + SITE_DOMAIN + "/\""), "the site's home page");
      assert.ok(dismiss?.attrs.includes("data-click-action=\"" + ACTIONS.dismissServiceLogin + "\""), "the Dismiss dismisses the alert's row");
      assert.ok(dismiss?.attrs.includes("data-domain=\"" + SITE_DOMAIN + "\""), "carrying the site's domain");
      assert.ok(!html.includes("data-service="), "and no button carries a service tag");
    }
  });

  test("closes the dropdown from the menu's Log in alone", () => {

    const { lines, menu } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);
    const closers = (html: string): string[] => buttonsOf(html).filter(({ attrs }) => attrs.includes("popovertarget=\"login-alert-menu\" popovertargetaction=\"hide\""))
      .map(({ label }) => label);

    assert.deepEqual(closers(menu), ["Log in"], "the menu's Log in carries the menu's hide action and its Dismiss leaves it open");
    assert.deepEqual(closers(lines), [], "no line's button closes a dropdown");
  });

  test("renders every alert string empty when no service needs login", () => {

    const { badge, lines, menu } = renderLoginAlert([]);

    assert.deepEqual({ badge, lines, menu }, { badge: "", lines: "", menu: "" });
  });

  test("renders each service's login button for its Services tab row, colored by its login, and a blank for a service with no login of its own", () => {

    markSignInVerified(HULU);
    markSignInNeedsLogin({ id: "sling", kind: "signIn" });

    const { serviceLogins } = renderLoginAlert([]);
    const button = (tag: string): string => serviceLogins[tag] ?? "";

    assert.match(button("hulu"), /^<span class="service-login-icon" data-service-login="hulu"><button /, "each button sits in the place its row swaps");
    assert.match(button("hulu"), /class="btn-icon btn-icon-login health-success"/, "a verified login reads green");
    assert.match(button("hulu"), new RegExp("data-click-action=\"" + ACTIONS.startServiceLogin + "\" data-service=\"hulu\""), "and starts the service's login");
    assert.match(button("hulu"), /aria-label="Log in to Hulu"/);
    assert.match(button("sling"), /class="btn-icon btn-icon-login health-failed"/, "a login needed reads red");
    assert.match(button("cox"), /class="btn-icon btn-icon-login"/, "a login not yet verified reads plain");
    assert.match(button("hulu"), /data-service-control="sign-in"/, "and each carries the control mark a panel's placement gives the focus back by");
    assert.equal(serviceLogins["direct"], undefined, "a service with no sign-in record has nothing that changes, so the view carries none");
    assert.equal(renderServiceLoginButton("direct"), "<span class=\"service-login-icon\" data-service-login=\"direct\"><span class=\"btn-icon-placeholder\">" +
      "</span></span>", "Channel Website, whose sites log in through a TV provider, holds a blank");
  });

  test("renders an entry with an ask as an unfinished login in its line, and its menu row, badge and buttons as a login's", () => {

    const { badge, lines, menu } = renderLoginAlert([{ ask: "zipCode", name: "Fox One", tag: "foxone" }]);

    assert.equal(textOf(lines), "Fox One needs you to finish logging in. Its page is asking for something PrismCast can't complete on its own.Log inDismiss",
      "the line says the login is unfinished, ahead of its buttons");
    assert.equal(textOf(menu), "Fox OneDismissLog in", "the menu row carries no words");
    assert.equal(badge, "1 service needs login", "the badge reads as a login's");

    for(const [ html, labels ] of [ [ lines, [ "Log in", "Dismiss" ] ], [ menu, [ "Dismiss", "Log in" ] ] ] as const) {

      assert.deepEqual(buttonsOf(html).map(({ label }) => label), labels, "and the buttons are a login's");
    }
  });
});

describe("refreshLoginAlert", () => {

  test("emits once for each change to the view", () => {

    // A refresh over the empty store first sets the last view to the empty one, whatever an earlier row left, so the statements below start from a known view.
    refreshLoginAlert();

    const views = statusEmits(() => {

      markSignInNeedsLogin(FIOS);
      refreshLoginAlert();
      refreshLoginAlert();
      markSignInNeedsLogin(HULU);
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
    markSignInNeedsLogin(FIOS);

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

      const views = statusEmits(() => { markSignInNeedsLogin(FIOS); });

      assert.equal(views.length, 1, "one emit for the flag");
      assert.deepEqual(views[0], renderLoginAlert([{ domain: FIOS_SERVICE_DOMAIN, iconUrl: FIOS_ICON_URL, name: "Fios TV", tag: "fios" }]));
    } finally {

      unsubscribe();
    }
  });

  test("refreshes the alert once when a standing flag gains an ask", () => {

    // The plain flag stands before the install, so the seeded view already names the service as a login, and the ask is the one change the refresh can send.
    markSignInNeedsLogin(FOX);

    const unsubscribe = installLoginAlertBridge();

    try {

      const views = statusEmits(() => { markSignInNeedsLogin(FOX, { ask: "zipCode" }); });

      assert.equal(views.length, 1, "one emit for the ask");
      assert.ok((views[0] as LoginAlertView).lines.includes("needs you to finish logging in."), "carrying the unfinished login's words");
    } finally {

      unsubscribe();
    }
  });

  test("stops refreshing once unsubscribed", () => {

    const unsubscribe = installLoginAlertBridge();

    unsubscribe();

    assert.deepEqual(statusEmits(() => { markSignInNeedsLogin(FIOS); }), [], "a health event after the unsubscribe emits nothing");
  });
});

/* The stop of an automatic login: Hulu's needs-login flag stands, a record of an automatic login attempt on its sign-in ends in a stop, and the running list of
 * services whose automatic login is on, which the suite's teardown empties, says whether the line shows it. Each row reads the line's text with its tags
 * stripped, so the words are read byte for byte as a person reads them.
 */
describe("an automatic login's stop", () => {

  // The line's words for each stop, after the service's name and ahead of its buttons.
  const STOP_WORDS: Readonly<Record<LoginAttemptStop, string>> = {

    needsPerson: " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page asked for something PrismCast can't complete on " +
      "its own.",
    stayedSlow: " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page stayed too slow to load.",
    unrecognized: " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page showed something PrismCast didn't recognize."
  };

  /**
   * Records an automatic login attempt on a sign-in record and ends it with a stop, each step asserted as the precondition it is.
   * @param signIn - The sign-in record.
   * @param stop - The stop to end the record with.
   */
  async function stopAttempt(signIn: SignIn, stop: LoginAttemptStop): Promise<void> {

    assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(signIn, stop), true, "precondition: the stop ended the record");
  }

  test("each stop shows in its own words, the line and menu row offering Log in alone, while the badge and the logged-out pop-up stay a login's", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      // eslint-disable-next-line no-await-in-loop
      await stopAttempt(HULU_SIGN_IN, stop);

      const entries = collectLoginAlerts();
      const { badge, lines, menu } = renderLoginAlert(entries);

      assert.deepEqual(entries.map((entry) => ("tag" in entry) ? { carried: entry.stop, tag: entry.tag } : { domain: entry.domain }),
        [{ carried: stop, tag: "hulu" }], "the entry carries the " + stop + " stop");
      assert.equal(textOf(lines), "Hulu" + STOP_WORDS[stop] + "Log in", "the line says the " + stop + " stop's words, ahead of its Log in alone");
      assert.equal(textOf(menu), "HuluLog in", "the menu row carries no words, and its Log in alone");
      assert.equal(badge, "1 service needs login", "the badge reads as a login's");
      assert.deepEqual(buttonsOf(lines).map(({ label }) => label), ["Log in"], "and the line offers Log in alone");
      assert.equal(renderLoginCheck({ service: "hulu", state: "loggedOut" }).message, "Hulu still needs you to log in.", "the logged-out pop-up says nothing of it");

      // The lift a confirmed login check makes, so the next stop starts from no record.
      clearLoginAttempt(HULU_SIGN_IN);
    }
  });

  test("a stop shows only while the service's automatic login is on", async () => {

    markSignInNeedsLogin(HULU);
    await stopAttempt(HULU_SIGN_IN, "unrecognized");
    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + STOP_WORDS.unrecognized + "Log in", "precondition: the stop shows");

    CONFIG.channels.automaticLoginServices = [];

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", setUpTag: "hulu", tag: "hulu" }],
      "the entry carries no stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Set up automatic loginLog inDismiss",
      "and the line says a login's words");

    CONFIG.channels.automaticLoginServices = ["cox"];

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Set up automatic loginLog inDismiss",
      "another service's automatic login shows none");
  });

  test("an unfinished record, and no record at all, show a login's words while the service's automatic login is on", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    assert.deepEqual(collectLoginAlerts().map((entry) => "stop" in entry), [false], "no record stands, so the entry carries no stop");

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed, unfinished");

    assert.deepEqual(collectLoginAlerts().map((entry) => "stop" in entry), [false], "an unfinished record carries no stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Log inDismiss", "and the line says a login's words");
  });

  test("an ask's words take the line's place ahead of a stop's", () => {

    const { lines } = renderLoginAlert([{ ask: "zipCode", name: "Fox One", stop: "unrecognized", tag: "foxone" }]);

    assert.equal(textOf(lines), "Fox One needs you to finish logging in. Its page is asking for something PrismCast can't complete on its own.Log in");
  });

  test("escapes the service name the stop's words carry", () => {

    const { lines } = renderLoginAlert([{ name: "A&B <Service>", stop: "needsPerson", tag: "hulu" }]);

    assert.ok(lines.includes("couldn't finish logging in to A&amp;B &lt;Service&gt; automatically."), "the words carry the escaped name");
    assert.ok(!lines.includes("<Service>"), "and never the raw one");
  });

  test("an end emits no health event, so the bridge sends nothing, and a refresh sends the stop's words once", async () => {

    // The record stands unfinished before the install, so the seeded view says a login's words, and the stop is the one change a refresh can send.
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed");

    const unsubscribe = installLoginAlertBridge();

    try {

      assert.deepEqual(statusEmits(() => { endLoginAttempt(HULU_SIGN_IN, "needsPerson"); }), [], "the end raised no health event for the bridge to refresh on");

      const views = statusEmits(() => {

        refreshLoginAlert();
        refreshLoginAlert();
      });

      assert.equal(views.length, 1, "the first refresh sent the changed view, and the second nothing");
      assert.equal(textOf((views[0] as LoginAlertView).lines), "Hulu" + STOP_WORDS.needsPerson + "Log in", "carrying the stop's words");
    } finally {

      unsubscribe();
    }
  });

  test("a stop the automatic login writes refreshes the alert once through the stop observer, as the composition root wires it", async (t) => {

    // The automatic login check's logged-out answer is the stop written outside an attempt's page, on the default ports, so the row reads the real end and the
    // real observer call app.ts wires.
    t.mock.method(LOG, "warn", () => { /* The stop's warning is the automatic login suite's to read. */ });
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed");

    const unsubscribe = installLoginAlertBridge();

    setAutomaticLoginStopObserver(refreshLoginAlert);

    try {

      const views = statusEmits(() => { noteAutomaticLoginCheck({ service: "hulu", state: "loggedOut" }); });

      assert.equal(views.length, 1, "the stop refreshed the alert once");
      assert.equal(textOf((views[0] as LoginAlertView).lines), "Hulu" + STOP_WORDS.unrecognized + "Log in", "carrying the stop's words");
    } finally {

      setAutomaticLoginStopObserver(() => { /* No page to refresh. */ });
      unsubscribe();
    }
  });

  test("a dismissed flag beside a stopped record leaves the row on the stop's words, and the dismissal sends only Hulu's login button anew", async () => {

    // The flag carries no ask, so the seeded view already says the stop's words, and the dismissal leaves the stop holding the same row. The flag it clears was
    // what colored Hulu's login button, so the one view it sends changes that button alone.
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);
    await stopAttempt(HULU_SIGN_IN, "needsPerson");

    const unsubscribe = installLoginAlertBridge();
    const before = renderLoginAlert(collectLoginAlerts());

    try {

      const views = statusEmits(() => { clearSignInNeedsLogin(HULU); }) as LoginAlertView[];
      const [view] = views;

      assert.equal(views.length, 1, "the dismissal's refresh sends one view");
      assert.deepEqual([ view?.badge, view?.lines, view?.menu ], [ before.badge, before.lines, before.menu ], "whose alert is the one the page already holds");
      assert.match(before.serviceLogins["hulu"] ?? "", /btn-icon-login health-failed/, "precondition: Hulu's button read the flag");
      assert.match(view?.serviceLogins["hulu"] ?? "", /class="btn-icon btn-icon-login"/, "and the view's reads Hulu as not yet verified");
      assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", stop: "needsPerson", tag: "hulu" }],
        "the stopped record alone holds the row");
      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + STOP_WORDS.needsPerson + "Log in", "on the stop's words");
    } finally {

      unsubscribe();
    }
  });

  test("a dismissed flag carrying an ask beside a stopped record leaves the row on the stop's words, in one emit", async () => {

    // The ask's words take the seeded line's place, so the dismissal that clears the ask with its flag is the one change the refresh sends.
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU, { ask: "oneTimeCode" });
    await stopAttempt(HULU_SIGN_IN, "needsPerson");

    const unsubscribe = installLoginAlertBridge();

    try {

      const views = statusEmits(() => { clearSignInNeedsLogin(HULU); });

      assert.equal(views.length, 1, "one emit for the dismissal");
      assert.equal(textOf((views[0] as LoginAlertView).lines), "Hulu" + STOP_WORDS.needsPerson + "Log in", "the ask's words give way to the stop's");
    } finally {

      unsubscribe();
    }
  });

  test("a verified entry hides the row a stopped record holds alone", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    await stopAttempt(HULU_SIGN_IN, "unrecognized");

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + STOP_WORDS.unrecognized + "Log in", "precondition: the stop alone holds a row");

    markSignInVerified(HULU);

    assert.deepEqual(collectLoginAlerts(), [], "the verified entry hides it");
  });

  test("the setting off, or the service off, hides the row a stopped record holds alone", async () => {

    await stopAttempt(HULU_SIGN_IN, "unrecognized");

    assert.deepEqual(collectLoginAlerts(), [], "with the service's automatic login off, the stop holds no row");

    CONFIG.channels.automaticLoginServices = ["hulu"];
    setServiceOrder(["fios"]);

    assert.deepEqual(collectLoginAlerts(), [], "and with the service off the running list, it holds none as well");
  });

  test("an unfinished record with no flag holds no row", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed, unfinished");
    assert.deepEqual(collectLoginAlerts(), [], "an unfinished record is no stop");
  });

  test("a flagged sign-in whose record ended too slow shows a login's words, and a too-slow record on a sign-in with no entry holds no row", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(HULU_SIGN_IN, 1), true, "precondition: the record ended too slow");
    assert.deepEqual(collectLoginAlerts(), [], "a too-slow record is no stop, so with no entry it holds no row");

    markSignInNeedsLogin(HULU);

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", tag: "hulu" }], "the flag's entry carries no stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Log inDismiss", "and the line says a login's words");
  });

  test("a sign-in row's stop, its id in the automatic login setting, shows in its line, the line and menu row offering Log in alone with its tag", async () => {

    // The record and its stop an automatic login of Disney+'s row writes, landed here through the store's own writers, with the row's id in the setting.
    CONFIG.channels.automaticLoginServices = ["disneyplus"];
    markSignInNeedsLogin(DISNEY);
    await stopAttempt(DISNEY_SIGN_IN, "needsPerson");

    const entries = collectLoginAlerts();
    const { lines, menu } = renderLoginAlert(entries);

    assert.deepEqual(entries.map((entry) => ("tag" in entry) ? { carried: entry.stop, tag: entry.tag } : { domain: entry.domain }),
      [{ carried: "needsPerson", tag: "disneyplus" }], "the row's entry carries the stop under its record's id");
    assert.equal(textOf(lines), "Disney+ needs you to log in. PrismCast couldn't finish logging in to Disney+ automatically. Its login page asked for something " +
      "PrismCast can't complete on its own.Log in", "the line says the stop's words");

    for(const html of [ lines, menu ]) {

      assert.deepEqual(buttonsOf(html).map(({ attrs, label }) => [ label, attrs.includes("data-service=\"disneyplus\"") ]), [[ "Log in", true ]],
        "the line and the menu row offer Log in alone, carrying the row's tag");
    }
  });

  test("a stopped record under an id no sign-in record holds shows no row alone, and a site's row never carries a stop", async () => {

    // A site holds no attempt record, so the nearest a stop comes to one is a record filed under USA Network's tag, which names no sign-in record.
    await stopAttempt(makeSignIn({ guideUrl: "https://www." + SITE_DOMAIN + "/", label: "USA Network", slug: "usa" }), "unrecognized");

    assert.deepEqual(collectLoginAlerts(), [], "a stopped record no sign-in record holds shows no row");

    markSignInNeedsLogin(SITE);

    assert.deepEqual(collectLoginAlerts(), [{ domain: SITE_DOMAIN, iconUrl: DOMAIN_CONFIG[SITE_DOMAIN]?.iconUrl, name: "USA Network" }],
      "and its flag's row carries no stop");
  });
});

/* The stop of a TV Everywhere login: a subject's link entry ends in a stop, a site's or Fox One's record's, and the running list of services whose automatic login is on,
 * which the suite's teardown empties, says whether the line shows it by the switch that login reads: direct, Channel Website's, for a site, and the record's
 * own id for a sign-in record. Each row reads the line's text with its tags stripped, so the words are read byte for byte as a person reads them.
 */
describe("a TV Everywhere login's stop", () => {

  // The reason a line gives for each stop, after the words saying PrismCast couldn't finish linking the subject to your TV provider automatically.
  const TV_EVERYWHERE_LOGIN_REASONS: Readonly<Record<TvEverywhereLoginStop, string>> = {

    needsPerson: "Its page asked for something PrismCast can't complete on its own.",
    noAnswer: "It ran out of time before the link was confirmed.",
    noService: "None of the services you are logged in to could link it.",
    unrecognized: "Its page showed something PrismCast didn't recognize."
  };

  /**
   * Composes the words a line says after a subject's name for a stopped TV Everywhere login.
   * @param name - The subject's name.
   * @param stop - The stop the TV Everywhere login ended in.
   * @returns The words.
   */
  function linkWords(name: string, stop: TvEverywhereLoginStop): string {

    return " needs you to log in. PrismCast couldn't finish linking " + name + " to your TV provider automatically. " + TV_EVERYWHERE_LOGIN_REASONS[stop];
  }

  test("each stop shows in its own words on a site's line and on Fox One's, each only while the switch its TV Everywhere login reads is on", () => {

    // The site is marked at its TV provider link, as a TV Everywhere login's own mark is raised, and Fox One by its record's wall.
    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInNeedsLogin(FOX);

    for(const stop of TV_EVERYWHERE_LOGIN_STOPS) {

      assert.equal(endTvEverywhereLogin(SITE, stop), true, "precondition: the site's TV Everywhere login ended in the " + stop + " stop");
      assert.equal(endTvEverywhereLogin(FOX, stop), true, "precondition: Fox One's TV Everywhere login ended in the " + stop + " stop");

      CONFIG.channels.automaticLoginServices = [];

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Fox One needs you to log in.Set up automatic TV Everywhere loginLog inDismissUSA Network " +
        "needs you to log in.Log inDismiss", "with Channel Website's and Fox One's switches off, each line says a login's words and keeps its Dismiss");

      CONFIG.channels.automaticLoginServices = ["direct"];

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Fox One needs you to log in.Set up automatic TV Everywhere loginLog inDismissUSA Network" +
        linkWords("USA Network", stop) + "Log inDismiss", "Channel Website's switch shows the site's " + stop + " stop alone, the site's row keeping its Dismiss");

      CONFIG.channels.automaticLoginServices = ["foxone"];

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Fox One" + linkWords("Fox One", stop) + "Log inUSA Network needs you to log in.Log inDismiss",
        "Fox One's own switch shows its " + stop + " stop alone, its row offering Log in alone");

      CONFIG.channels.automaticLoginServices = [ "direct", "foxone" ];

      assert.deepEqual(collectLoginAlerts().map((entry) => ({ tvEverywhereLoginStop: entry.tvEverywhereLoginStop,
        ...(("tag" in entry) ? { tag: entry.tag } : { domain: entry.domain }) })), [ { tag: "foxone", tvEverywhereLoginStop: stop },
        { domain: SITE_DOMAIN, tvEverywhereLoginStop: stop } ], "with each switch on, each entry carries its own " + stop + " stop");
    }
  });

  test("a site's row keeps its Dismiss beside a stop, and a dismissal clears its flag and leaves the stop, which the site's next mark shows again", () => {

    CONFIG.channels.automaticLoginServices = ["direct"];
    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(endTvEverywhereLogin(SITE, "noService"), true, "precondition: the site's TV Everywhere login stopped");

    const { lines, menu } = renderLoginAlert(collectLoginAlerts());

    assert.equal(textOf(lines), "USA Network" + linkWords("USA Network", "noService") + "Log inDismiss", "precondition: the line shows the stop");

    // A line reads Log in first, and the badge's menu reads Dismiss first, as the bar draws it.
    for(const [ html, pairs ] of [ [ lines, [ [ "Log in", false ], [ "Dismiss", true ] ] ], [ menu, [ [ "Dismiss", true ], [ "Log in", false ] ] ] ] as const) {

      assert.deepEqual(buttonsOf(html).map(({ attrs, label }) => [ label, attrs.includes("data-domain=\"" + SITE_DOMAIN + "\"") ]), pairs,
        "the line and the menu row keep the Dismiss carrying the site's domain");
    }

    clearSignInNeedsLogin(SITE);

    assert.deepEqual(collectLoginAlerts(), [], "the dismissal took the row with the flag");
    assert.equal(getLinkEntry(SITE)?.end, "noService", "and left the stop standing");

    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network" + linkWords("USA Network", "noService") + "Log inDismiss",
      "the site's next mark shows the stop's words again");
  });

  test("a site's line shows its stop only while its mark records a TV provider link, a mark at its own sign-in over the stop reading a login's words",
    () => {

      CONFIG.channels.automaticLoginServices = ["direct"];
      markSignInNeedsLogin(SITE, { providerLink: true });

      assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), true, "precondition: the site's TV Everywhere login stopped");
      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network" + linkWords("USA Network", "unrecognized") + "Log inDismiss",
        "marked at its TV provider link, the line shows the stop's words");

      // A mark at the site's own account's sign-in writes its state whole, with no TV provider link kind, while the stop stands in its link entry.
      markSignInNeedsLogin(SITE);

      const entries = collectLoginAlerts();
      const { lines } = renderLoginAlert(entries);

      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "precondition: the stop still stands");
      assert.deepEqual(entries.map((entry) => "tvEverywhereLoginStop" in entry), [false], "the site's entry carries no stop");
      assert.equal(textOf(lines), "USA Network needs you to log in.Log inDismiss", "and its line says a login's words");
      assert.deepEqual(buttonsOf(lines).map(({ label }) => label), [ "Log in", "Dismiss" ], "with its Log in and Dismiss");

      markSignInNeedsLogin(SITE, { providerLink: true });

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network" + linkWords("USA Network", "unrecognized") + "Log inDismiss",
        "marked at its TV provider link again, the line shows the stop's words again");
    });

  test("an unfinished end is no stop: a site's line says a login's words and Fox One holding it and no state is not named", async () => {

    CONFIG.channels.automaticLoginServices = [ "direct", "foxone" ];
    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(await recordTvEverywhereLoginStart(SITE), true, "precondition: the site's TV Everywhere login start landed");
    assert.equal(await recordTvEverywhereLoginStart(FOX), true, "precondition: Fox One's TV Everywhere login start landed");
    assert.deepEqual(collectLoginAlerts(), [{ domain: SITE_DOMAIN, iconUrl: DOMAIN_CONFIG[SITE_DOMAIN]?.iconUrl, name: "USA Network" }],
      "the site's entry carries no stop, and Fox One is not named");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network needs you to log in.Log inDismiss", "and the line says a login's words");
  });

  test("a site holding a stop and no state is never named, alone or beside another service's row", () => {

    CONFIG.channels.automaticLoginServices = ["direct"];

    assert.equal(endTvEverywhereLogin(SITE, "unrecognized"), true, "precondition: the site's TV Everywhere login stopped");
    assert.deepEqual(collectLoginAlerts(), [], "the stop alone holds no site's row");

    // A flagged service has the collect walk its subjects, so the site's absence is the walk's own and not the early answer for an alert naming nothing.
    markSignInNeedsLogin(FIOS);

    assert.deepEqual(collectLoginAlerts().map(({ name }) => name), ["Fios TV"], "and the walk names the flagged service alone");
  });

  test("Fox One holding a TV Everywhere login stop and no state is named while its switch is on, offering Log in alone, and not with its switch or service off", () => {

    assert.equal(endTvEverywhereLogin(FOX, "unrecognized"), true, "precondition: Fox One's TV Everywhere login stopped");
    assert.deepEqual(collectLoginAlerts(), [], "with its switch off the stop holds no row");

    CONFIG.channels.automaticLoginServices = ["direct"];

    assert.deepEqual(collectLoginAlerts(), [], "nor with Channel Website's switch alone on");

    CONFIG.channels.automaticLoginServices = ["foxone"];

    const entries = collectLoginAlerts();
    const { lines, menu } = renderLoginAlert(entries);

    assert.deepEqual(entries.map((entry) => ({ tag: ("tag" in entry) ? entry.tag : null, tvEverywhereLoginStop: entry.tvEverywhereLoginStop })),
      [{ tag: "foxone", tvEverywhereLoginStop: "unrecognized" }], "the record holding no state is named for its stop");
    assert.equal(textOf(lines), "Fox One" + linkWords("Fox One", "unrecognized") + "Log in", "the line says the stop's words");

    for(const html of [ lines, menu ]) {

      assert.deepEqual(buttonsOf(html).map(({ attrs, label }) => [ label, attrs.includes("data-service=\"foxone\"") ]), [[ "Log in", true ]],
        "the line and the menu row offer Log in alone, carrying the record's tag");
    }

    setServiceOrder(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [], "with Fox One off the running list, it holds no row");
  });

  test("Fox One's TV Everywhere login that ran out of time shows its own words on Fox One's row, offering Log in alone with its flag standing and with none", () => {

    CONFIG.channels.automaticLoginServices = ["foxone"];
    markSignInNeedsLogin(FOX);

    assert.equal(endTvEverywhereLogin(FOX, "noAnswer"), true, "precondition: Fox One's TV Everywhere login ran out of time");

    for(const state of [ "with its flag standing", "with no state" ]) {

      const { lines, menu } = renderLoginAlert(collectLoginAlerts());

      assert.equal(textOf(lines), "Fox One needs you to log in. PrismCast couldn't finish linking Fox One to your TV provider automatically. It ran out of time " +
        "before the link was confirmed.Log in", state + ", the line gives the stop's reason");
      assert.deepEqual([ lines, menu ].map((html) => buttonsOf(html).map(({ label }) => label)), [ ["Log in"], ["Log in"] ],
        state + ", the line and the menu row offer Log in alone");

      clearSignInNeedsLogin(FOX);
    }
  });

  test("a record's automatic login stop shows ahead of its TV Everywhere login's, which shows once the attempt's record lifts", async () => {

    // Hulu's record holds an automatic login stop and a TV Everywhere login stop here so one collect reads them side by side, each written through the
    // store's own writers.
    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the attempt's record landed");
    assert.equal(endLoginAttempt(HULU_SIGN_IN, "unrecognized"), true, "precondition: the attempt stopped");
    assert.equal(endTvEverywhereLogin(HULU, "noService"), true, "precondition: the TV Everywhere login stopped");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its " +
      "login page showed something PrismCast didn't recognize.Log in", "the automatic login's stop shows first");

    clearLoginAttempt(HULU_SIGN_IN);

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + linkWords("Hulu", "noService") + "Log in",
      "and the TV Everywhere login's once that record lifts");
    // The render alone, with an automatic login stop and a TV Everywhere login stop on one entry.
    const { lines } = renderLoginAlert([{ name: "Fox One", stop: "needsPerson", tag: "foxone", tvEverywhereLoginStop: "noService" }]);

    assert.equal(textOf(lines), "Fox One needs you to log in. PrismCast couldn't finish logging in to Fox One automatically. Its login page asked for something " +
      "PrismCast can't complete on its own.Log in", "the render reads the automatic login's stop first");
  });

  test("an ask's words take the line's place ahead of a TV Everywhere login's stop, Fox One's ZIP code row offering Log in alone", () => {

    CONFIG.channels.automaticLoginServices = ["foxone"];
    markSignInNeedsLogin(FOX, { ask: "zipCode" });

    assert.equal(endTvEverywhereLogin(FOX, "needsPerson"), true, "precondition: the TV Everywhere login stopped at the ZIP code page");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Fox One needs you to finish logging in. Its page is asking for something PrismCast can't " +
      "complete on its own.Log in");
  });

  test("escapes the subject's name the TV Everywhere login stop's words carry", () => {

    const { lines } = renderLoginAlert([{ domain: "site.example.test", name: "A&B <Site>", tvEverywhereLoginStop: "noService" }]);

    assert.ok(lines.includes("couldn't finish linking A&amp;B &lt;Site&gt; to your TV provider automatically."), "the words carry the escaped name");
    assert.ok(!lines.includes("<Site>"), "and never the raw one");
  });
});

/* The too-slow line: Hulu's needs-login flag stands, a record of an automatic login attempt on its sign-in ended too slow with a count of slow tries in a row,
 * and the running list of services whose automatic login is on, which the suite's teardown empties, says whether the line shows it.
 */
describe("the too-slow line", () => {

  // The slow tries in a row from which the line shows, mirroring the automatic login's own count, which the module keeps to itself.
  const SLOW_TRIES_IN_A_ROW = 3;

  // The line's words after the service's name and ahead of its buttons, from that count on, and a login's words below it.
  const TOO_SLOW_WORDS = " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page is too slow to load right now, and " +
    "PrismCast will try again later.";
  const LOGIN_WORDS = " needs you to log in.";

  // The words of the stop a slow series ends in at the automatic login's ceiling, which take the too-slow words' place.
  const STAYED_SLOW_WORDS = " needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page stayed too slow to load.";

  /**
   * Records an automatic login attempt on a sign-in record and ends it too slow with a count of slow tries in a row, each step asserted as the precondition it
   * is.
   * @param signIn - The sign-in record.
   * @param slowTries - The count the record ends with.
   */
  async function slowRecord(signIn: SignIn, slowTries: number): Promise<void> {

    assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(signIn, slowTries), true, "precondition: the record ended too slow");
  }

  test("the line shows at and past the count on a flagged sign-in, and a login's words below it", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);

    for(const slowTries of [ 1, SLOW_TRIES_IN_A_ROW - 1, SLOW_TRIES_IN_A_ROW, SLOW_TRIES_IN_A_ROW + 1 ]) {

      // eslint-disable-next-line no-await-in-loop -- Each record lands before its line is read.
      await slowRecord(HULU_SIGN_IN, slowTries);

      const shown = slowTries >= SLOW_TRIES_IN_A_ROW;

      assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", tag: "hulu", ...(shown ? { tooSlow: true } : {}) }],
        "the entry carries the too-slow mark " + (shown ? "at " : "below ") + String(slowTries) + " slow tries in a row");
      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + (shown ? TOO_SLOW_WORDS : LOGIN_WORDS) + "Log inDismiss",
        "the line's words at " + String(slowTries) + " slow tries in a row");
    }
  });

  test("the row carries a login's Log in and Dismiss, and its menu row and badge read as a login's", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);
    await slowRecord(HULU_SIGN_IN, SLOW_TRIES_IN_A_ROW);

    const { badge, lines, menu } = renderLoginAlert(collectLoginAlerts());

    assert.equal(textOf(lines), "Hulu" + TOO_SLOW_WORDS + "Log inDismiss", "precondition: the line says the too-slow words");
    assert.deepEqual(buttonsOf(lines).map(({ attrs, label }) => [ label, attrs.includes("data-service=\"hulu\"") ]), [ [ "Log in", true ], [ "Dismiss", true ] ],
      "the line carries Log in and Dismiss, each with the service tag");
    assert.equal(textOf(menu), "HuluDismissLog in", "the menu row carries no words");
    assert.equal(badge, "1 service needs login", "and the badge reads as a login's");
  });

  test("the too-slow words give way to the stop's once the next record ends in the ceiling's stop, its row offering Log in alone", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);
    await slowRecord(HULU_SIGN_IN, SLOW_TRIES_IN_A_ROW);

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + TOO_SLOW_WORDS + "Log inDismiss", "the too-slow words, with Log in and Dismiss");
    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the next try's record landed");
    assert.equal(endLoginAttempt(HULU_SIGN_IN, "stayedSlow"), true, "precondition: the next record ended in the ceiling's stop");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + STAYED_SLOW_WORDS + "Log in", "the stop's words, with Log in alone");
  });

  test("a dismissal takes the row with its flag, the record keeping its count", async () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);
    await slowRecord(HULU_SIGN_IN, SLOW_TRIES_IN_A_ROW);

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + TOO_SLOW_WORDS + "Log inDismiss", "precondition: the line shows");

    clearSignInNeedsLogin(HULU);

    assert.deepEqual(collectLoginAlerts(), [], "the dismissal took the row");
  });

  test("the setting turned off shows a login's words", async () => {

    markSignInNeedsLogin(HULU);
    await slowRecord(HULU_SIGN_IN, SLOW_TRIES_IN_A_ROW);
    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + TOO_SLOW_WORDS + "Log inDismiss", "precondition: the line shows");

    CONFIG.channels.automaticLoginServices = [];

    assert.deepEqual(collectLoginAlerts(), [{ domain: HULU_SERVICE_DOMAIN, iconUrl: HULU_ICON_URL, name: "Hulu", setUpTag: "hulu", tag: "hulu" }],
      "the entry carries no mark");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + LOGIN_WORDS + "Set up automatic loginLog inDismiss",
      "and the line says a login's words");
  });

  test("a try begun at the count keeps the line while its own record stands plain and unfinished, and its end takes the line away", async (t) => {

    // The try fails once the row fails its browser, and its warning is the automatic login suite's to read.
    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    const clock = new TestClock(BASE_TIME_MS);
    const browser = Promise.withResolvers<Browser>();
    let told = 0;

    // The try runs on the default ports but for its clock, a browser that waits for the row, a window pass with nothing to settle, and the gates a test process
    // cannot pass on its own.
    const deps: AutomaticLoginDeps = { ...defaultAutomaticLoginDeps, clock, getAllStreams: () => [], getCaptureImpairment: () => null,
      getCurrentBrowser: async (): Promise<Browser> => browser.promise, isBackgroundPageHeld: () => false, isBrowserConnected: () => true, isLoginOnScreen: () => false,
      isSavedLoginApprovalOn: () => true, isSignInInUse: () => true, syncWindowVisibility: async (): Promise<void> => { /* No window to settle. */ } };

    CONFIG.channels.automaticLoginServices = ["hulu"];
    markSignInNeedsLogin(HULU);
    await slowRecord(HULU_SIGN_IN, SLOW_TRIES_IN_A_ROW);
    setAutomaticLoginStopObserver(() => { told++; });

    try {

      requestAutomaticLogin("hulu", deps);
      clock.advanceToNext();

      // A try's own record lands once its page opens, plain and unfinished, so the row lands it in the try's place while the try waits for its browser.
      assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "the try's record landed plain and unfinished");
      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + TOO_SLOW_WORDS + "Log inDismiss", "the running try keeps the line");

      browser.reject(new Error("The row's browser never came."));

      await waitUntil(() => told > 0, { description: "the try's end" });

      assert.equal(told, 1, "the try's end told the stop observer once");
      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu" + LOGIN_WORDS + "Log inDismiss", "and the line says a login's words");
    } finally {

      setAutomaticLoginStopObserver(() => { /* No page to refresh. */ });
      stopAutomaticLogin();
    }
  });
});

/* The link to a switch: a line whose subject could use an automatic login switch that is off links to that switch's row on the Services tab, a route record's
 * in the service form and Fox One's and a site's in the TV Everywhere form. The running list of services whose automatic login is on, which the suite's teardown
 * empties, is set directly where a row reads one state, and through the switch's own writer with the alert's refresh as its observer, as the composition root
 * wires it, where a row reads what a switch's change sends.
 */
describe("the link to a switch", () => {

  // The link each form renders on a line, after the words and ahead of the buttons.
  const linkOf = (tag: string, words: string): string => "<a class=\"login-alert-setup\" href=\"#channels/services/" + tag + "\">" + words + "</a>";

  // The words a line says after a site's name for a TV Everywhere login that stopped with no service to link it.
  const NO_SERVICE_WORDS = " needs you to log in. PrismCast couldn't finish linking USA Network to your TV provider automatically. None of the services you are " +
    "logged in to could link it.";

  /**
   * Turns a service's switch through its writer while the alert's refresh observes the list, and collects the views the status stream carries meanwhile, the
   * last view the page holds being the one the row's state renders, so only a change is sent.
   * @param tag - The switch's service tag.
   * @param enabled - Whether the switch ends on.
   * @returns The views emitted, and the health events raised meanwhile.
   */
  async function turnSwitch(tag: string, enabled: boolean): Promise<{ events: number; views: LoginAlertView[] }> {

    const views: LoginAlertView[] = [];
    let events = 0;

    refreshLoginAlert();
    setAutomaticLoginListObserver(refreshLoginAlert);

    const unsubscribeStatus = subscribeToStatus((event, data) => {

      if(event === "loginAlert") {

        views.push(data as LoginAlertView);
      }
    });
    const unsubscribeHealth = subscribeToHealth(() => { events++; });

    try {

      await mutateAutomaticLoginService(tag, enabled);
    } finally {

      unsubscribeHealth();
      unsubscribeStatus();
      setAutomaticLoginListObserver(() => { /* No page to refresh. */ });
    }

    return { events, views };
  }

  /**
   * Runs a row with the channel store loaded, so a site's listed channel resolves as it does once PrismCast has started, and empties the resolved channels again
   * at the row's end, as the suite's other rows that load the store do, so no later row reads a channel it did not load.
   * @param row - The row's body.
   */
  async function withChannels(row: () => Promise<void> | void): Promise<void> {

    await initializeUserChannels();

    try {

      await row();
    } finally {

      buildServiceGroups({});
    }
  }

  test("a route record's line links to its switch while the switch is off, and the refresh at the switch's change sends the view without it", async () => {

    markSignInNeedsLogin(HULU);

    const { lines } = renderLoginAlert(collectLoginAlerts());

    assert.deepEqual(collectLoginAlerts().map(({ setUpTag }) => setUpTag), ["hulu"], "the entry names Hulu's own switch");
    assert.ok(lines.includes("needs you to log in.</span>" + linkOf("hulu", "Set up automatic login") + "<span class=\"login-alert-actions\">"),
      "the line links to Hulu's row in the service form, after its words and ahead of its buttons");

    const on = await turnSwitch("hulu", true);

    assert.equal(on.views.length, 1, "the switch's change sends one view");
    assert.equal(textOf(on.views[0]?.lines ?? ""), "Hulu needs you to log in.Log inDismiss", "and its line carries no link");

    const off = await turnSwitch("hulu", false);

    assert.equal(textOf(off.views[0]?.lines ?? ""), "Hulu needs you to log in.Set up automatic loginLog inDismiss", "turning the switch off brings the link back");
  });

  test("Fox One's line links to its own switch and a site's line marked at its TV provider link to Channel Website's, each in the TV Everywhere form",
    async () => {

      await withChannels(() => {

        markSignInNeedsLogin(FOX);
        markSignInNeedsLogin(SITE, { providerLink: true });

        const { lines } = renderLoginAlert(collectLoginAlerts());

        assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [ [ "Fox One", "foxone" ], [ "USA Network", "direct" ] ],
          "Fox One names its own switch and the site Channel Website's");
        assert.ok(lines.includes(linkOf("foxone", "Set up automatic TV Everywhere login")), "Fox One's line links in the TV Everywhere form");
        assert.ok(lines.includes(linkOf("direct", "Set up automatic TV Everywhere login")), "and so does the site's");
        assert.ok(!lines.includes("Set up automatic login<"), "and neither takes the service form");
      });
    });

  test("a site's line carries no link while its listed channel is none, its sources resolving to no channel", () => {

    // With no channel loaded the resolved channels are empty, so the catalog's sources on the site resolve to none and the listing answers no channel for it.
    buildServiceGroups({});
    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(readListedSubjectChannels().sites.get(SITE_DOMAIN), null, "precondition: the site is listed with no channel");
    assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "USA Network", undefined ]], "the site is named and names no switch");
  });

  test("a site's line carries no link where its listed channel is no channel website", async () => {

    // An invented site a user's mapping gives a service tag of its own, so its one channel lists it as that service's rather than a channel website's.
    await initializeUserChannels();
    await mutateProfiles((data) => {

      data.domains["tagged-site.test"] = { profile: "standard", service: "Tagged Site", serviceTag: "taggedsite" };
    });
    await mutateChannels((data) => {

      data.channels["tagged-site-live"] = { name: "Tagged Site Live", url: "https://www.tagged-site.test/live" };
    });

    try {

      markSignInNeedsLogin({ domain: "tagged-site.test", kind: "site" }, { providerLink: true });

      assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "Tagged Site", undefined ]],
        "the site is named and names no switch");
    } finally {

      await mutateChannels((data) => {

        Reflect.deleteProperty(data.channels, "tagged-site-live");
      });
      await mutateProfiles((data) => {

        Reflect.deleteProperty(data.domains, "tagged-site.test");
      });
      buildServiceGroups({});
    }
  });

  test("a youtube.com channel website marked at its own sign-in carries no link with Channel Website's switch off", async () => {

    // A user channel on a plain YouTube page lists the site under Channel Website, so its listed channel reads as a channel website.
    await initializeUserChannels();
    await mutateChannels((data) => {

      data.channels["plain-youtube-live"] = { name: "Plain YouTube Live", url: "https://www.youtube.com/@plain/live" };
    });

    try {

      markSignInNeedsLogin({ domain: "youtube.com", kind: "site" });

      assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "YouTube", undefined ]], "the site is named with no link");
    } finally {

      await mutateChannels((data) => {

        Reflect.deleteProperty(data.channels, "plain-youtube-live");
      });
      buildServiceGroups({});
    }
  });

  test("a site marked first at its own sign-in carries no link, and gains it once marked at its TV provider link", async () => {

    await withChannels(() => {

      markSignInNeedsLogin(SITE);

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network needs you to log in.Log inDismiss",
        "the mark at its own sign-in links nothing");

      markSignInNeedsLogin(SITE, { providerLink: true });

      assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network needs you to log in.Set up automatic TV Everywhere loginLog inDismiss",
        "the mark at its TV provider link links to Channel Website's switch");
    });
  });

  test("Hulu's one-time code line and Fox One's ZIP code line carry no link with their switches off", () => {

    markSignInNeedsLogin(HULU, { ask: "oneTimeCode" });
    markSignInNeedsLogin(FOX, { ask: "zipCode" });

    assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [ [ "Fox One", undefined ], [ "Hulu", undefined ] ],
      "neither entry names a switch");
    assert.ok(!renderLoginAlert(collectLoginAlerts()).lines.includes("login-alert-setup"), "and neither line links to one");
  });

  test("a site's line carries no link while no TV provider is among the enabled services, and carries it with one enabled and logged out", async () => {

    await withChannels(() => {

      markSignInNeedsLogin(SITE, { providerLink: true });
      setServiceOrder(["disneyplus"]);

      assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "USA Network", undefined ]],
        "with Disney+ alone enabled, no TV provider could link the site");

      setServiceOrder(["hulu"]);

      assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "USA Network", "direct" ]],
        "with Hulu enabled, logged in or not, the line links to Channel Website's switch");
    });
  });

  test("Fox One's line carries no link while no TV provider is among the enabled services, and links to its own switch with one enabled", () => {

    markSignInNeedsLogin(FOX);
    setServiceOrder(["foxone"]);

    assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "Fox One", undefined ]],
      "with Fox One enabled and no TV provider, none could link it");

    setServiceOrder([ "foxone", "hulu" ]);

    assert.deepEqual(collectLoginAlerts().map((entry) => [ entry.name, entry.setUpTag ]), [[ "Fox One", "foxone" ]],
      "with Hulu enabled beside it, logged in or not, the line links to Fox One's switch");
  });

  test("the lines of Fios, Spectrum and YouTube TV, records serving no switch, carry no link", () => {

    for(const id of [ "fios", "spectrum", "yttv" ]) {

      markSignInNeedsLogin({ id, kind: "signIn" });
    }

    assert.deepEqual(collectLoginAlerts().map((entry) => entry.setUpTag), [ undefined, undefined, undefined ], "no entry names a switch");
    assert.ok(!renderLoginAlert(collectLoginAlerts()).lines.includes("login-alert-setup"), "and no line links to one");
  });

  test("the badge menu's rows carry no link, while the lines do", async () => {

    await withChannels(() => {

      markSignInNeedsLogin(HULU);
      markSignInNeedsLogin(SITE, { providerLink: true });

      const { lines, menu } = renderLoginAlert(collectLoginAlerts());

      assert.equal(lines.split("login-alert-setup").length - 1, 2, "precondition: each line links to its switch");
      assert.equal(textOf(menu), "HuluDismissLog inUSA NetworkDismissLog in", "the menu rows carry their names and buttons alone");
      assert.ok(!menu.includes("login-alert-setup"), "and no link");
    });
  });

  test("a line whose switch is on carries no link", async () => {

    await withChannels(() => {

      CONFIG.channels.automaticLoginServices = [ "direct", "foxone", "hulu" ];
      markSignInNeedsLogin(HULU);
      markSignInNeedsLogin(FOX);
      markSignInNeedsLogin(SITE, { providerLink: true });

      assert.deepEqual(collectLoginAlerts().map((entry) => entry.setUpTag), [ undefined, undefined, undefined ], "no entry names a switch that is on");
      assert.ok(!renderLoginAlert(collectLoginAlerts()).lines.includes("login-alert-setup"), "and no line links to one");
    });
  });

  test("a record holding an old automatic login stop links to its switch while it is off, and shows the stop's words and Log in alone once it is on, " +
    "with nothing armed", async () => {

    markSignInNeedsLogin(HULU);

    assert.equal(await recordLoginAttempt(HULU_SIGN_IN), true, "precondition: the record landed");
    assert.equal(endLoginAttempt(HULU_SIGN_IN, "needsPerson"), true, "precondition: the attempt stopped");
    assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "Hulu needs you to log in.Set up automatic loginLog inDismiss",
      "with the switch off, the line links to it and shows no stop");

    const { events, views } = await turnSwitch("hulu", true);

    assert.equal(textOf(views[0]?.lines ?? ""), "Hulu needs you to log in. PrismCast couldn't finish logging in to Hulu automatically. Its login page asked for " +
      "something PrismCast can't complete on its own.Log in", "the switch turned on shows the stop's words and Log in alone, and no link");
    assert.equal(events, 0, "and raises no health event, the one thing an automatic login arms on");
  });

  test("a site holding an old TV Everywhere login stop links to Channel Website's switch while it is off, and shows the stop's words with its Dismiss once it is on",
    async () => {

      await withChannels(async () => {

        markSignInNeedsLogin(SITE, { providerLink: true });

        assert.equal(endTvEverywhereLogin(SITE, "noService"), true, "precondition: the site's TV Everywhere login stopped");
        assert.equal(textOf(renderLoginAlert(collectLoginAlerts()).lines), "USA Network needs you to log in.Set up automatic TV Everywhere loginLog inDismiss",
          "with the switch off, the line links to it and shows no stop");

        const { events, views } = await turnSwitch("direct", true);

        assert.equal(textOf(views[0]?.lines ?? ""), "USA Network" + NO_SERVICE_WORDS + "Log inDismiss",
          "the switch turned on shows the stop's words with Log in and Dismiss, and no link");
        assert.equal(events, 0, "and raises no health event, the one thing a TV Everywhere login arms on");
      });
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
    markSignInNeedsLogin(FOX);

    assert.deepEqual(collectLoginAlerts().map((entry) => ({ name: entry.name, tag: ("tag" in entry) ? entry.tag : null })), [{ name: "Fox One", tag: "foxone" }],
      "the alert names the service by its Service Setup name");
    assert.equal(renderLoginCheck({ service: "foxone", state: "checking" }).message, "Checking your Fox One login...", "the pop-up names it the same way");
  });

  test("renders a logged-out check of a service whose sign-in's entry carries an ask in the unfinished login's words", () => {

    markSignInNeedsLogin(FOX, { ask: "zipCode" });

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
