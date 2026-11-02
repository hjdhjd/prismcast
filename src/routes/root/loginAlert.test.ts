/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.test.ts: Unit tests for the login alert in loginAlert.ts. collectLoginAlerts is read against a health store on a test clock and the running service
 * filter: who it names, by which name, and in what order. renderLoginAlert is read for the view's strings: the badge's words, the escaping of each name, and
 * the buttons each line and menu row carries. refreshLoginAlert and installLoginAlertBridge are read through the status stream: one emit per change, a seeded
 * install that sends nothing the page already shows, a health event refreshing the alert, and the unsubscribe ending that.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { collectLoginAlerts, installLoginAlertBridge, refreshLoginAlert, renderLoginAlert } from "./loginAlert.ts";
import { markDomainAuth, markDomainAuthRequired } from "../../config/health.ts";
import { ACTIONS } from "../clientActions.ts";
import type { LoginAlertView } from "./loginAlert.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { setEnabledServices } from "../../config/services.ts";
import { subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { useHealthStoreOnClock } from "../../config/health.helpers.ts";

// The reference instant the store's clock starts at.
const BASE_TIME_MS = 1700000000000;

// The registrable domains of the Fios TV and Hulu guide pages, the keys their needs-login flags are recorded under.
const FIOS_DOMAIN = "verizon.com";
const HULU_DOMAIN = "hulu.com";

// The warning sign the badge and each line open with.
const WARNING_SIGN = "\u26A0";

let dispose: () => Promise<void>;

beforeEach(async () => {

  // Every row starts from an empty store on a test clock, so the flush a mark arms waits on virtual time, and from no service filter, so every service is enabled.
  dispose = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));
  setEnabledServices([]);
});

afterEach(async () => {

  setEnabledServices([]);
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
 * Collects the views the status stream carries as loginAlert events while a body runs.
 * @param body - The body to run.
 * @returns The views emitted, in order.
 */
function loginAlertEmits(body: () => void): unknown[] {

  const views: unknown[] = [];
  const unsubscribe = subscribeToStatus((event, data) => {

    if(event === "loginAlert") {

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

    assert.deepEqual(collectLoginAlerts(), [{ name: "Fios TV", tag: "fios" }]);
  });

  test("omits a provider whose service the running filter turns off", () => {

    markDomainAuthRequired(FIOS_DOMAIN);
    markDomainAuthRequired(HULU_DOMAIN);
    setEnabledServices(["hulu"]);

    assert.deepEqual(collectLoginAlerts(), [{ name: "Hulu", tag: "hulu" }], "only the enabled service is named");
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
});

describe("renderLoginAlert", () => {

  test("renders the singular badge for one service, with no surrounding whitespace", () => {

    const { badge } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    assert.equal(badge, WARNING_SIGN + " 1 service needs login");
    assert.equal(badge, badge.trim(), "the badge carries no surrounding whitespace");
  });

  test("renders the plural badge for several services", () => {

    const { badge } = renderLoginAlert([ { name: "Fios TV", tag: "fios" }, { name: "Hulu", tag: "hulu" } ]);

    assert.equal(badge, WARNING_SIGN + " 2 services need login");
  });

  test("renders each line as a warning alert naming the service", () => {

    const { lines } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);

    assert.match(lines, /class="alert alert-warning"/, "the line is a warning alert");
    assert.ok(lines.includes(WARNING_SIGN + " Fios TV needs you to log in."), "the line names the service");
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

  test("closes the dropdown from the menu's Log in alone", () => {

    const { lines, menu } = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);
    const closers = (html: string): string[] => buttonsOf(html).filter(({ attrs }) => attrs.includes("data-click-close-dropdown")).map(({ label }) => label);

    assert.deepEqual(closers(menu), ["Log in"], "the menu's Log in closes the dropdown and its Dismiss leaves it open");
    assert.deepEqual(closers(lines), [], "no line's button closes a dropdown");
  });

  test("renders every string empty when no service needs login", () => {

    assert.deepEqual(renderLoginAlert([]), { badge: "", lines: "", menu: "" });
  });
});

describe("refreshLoginAlert", () => {

  test("emits once for each change to the view", () => {

    // A refresh over the empty store first sets the last view to the empty one, whatever an earlier row left, so the statements below start from a known view.
    refreshLoginAlert();

    const views = loginAlertEmits(() => {

      markDomainAuthRequired(FIOS_DOMAIN);
      refreshLoginAlert();
      refreshLoginAlert();
      markDomainAuthRequired(HULU_DOMAIN);
      refreshLoginAlert();
    });

    assert.equal(views.length, 2, "one emit for each change, and none for the unchanged refresh between them");
    assert.equal((views[0] as LoginAlertView).badge, WARNING_SIGN + " 1 service needs login");
    assert.equal((views[1] as LoginAlertView).badge, WARNING_SIGN + " 2 services need login");
  });
});

describe("installLoginAlertBridge", () => {

  test("seeds the last view, so an unchanged first refresh emits nothing", () => {

    // The last view is set to the empty one before the flag, so only a seed at install can make it match the flagged view the refresh renders.
    refreshLoginAlert();
    markDomainAuthRequired(FIOS_DOMAIN);

    const unsubscribe = installLoginAlertBridge();

    try {

      assert.deepEqual(loginAlertEmits(() => { refreshLoginAlert(); }), [], "the page already renders the seeded view");
    } finally {

      unsubscribe();
    }
  });

  test("refreshes the alert on a health event that changes it", () => {

    const unsubscribe = installLoginAlertBridge();

    try {

      const views = loginAlertEmits(() => { markDomainAuthRequired(FIOS_DOMAIN); });

      assert.equal(views.length, 1, "one emit for the flag");
      assert.deepEqual(views[0], renderLoginAlert([{ name: "Fios TV", tag: "fios" }]));
    } finally {

      unsubscribe();
    }
  });

  test("stops refreshing once unsubscribed", () => {

    const unsubscribe = installLoginAlertBridge();

    unsubscribe();

    assert.deepEqual(loginAlertEmits(() => { markDomainAuthRequired(FIOS_DOMAIN); }), [], "a health event after the unsubscribe emits nothing");
  });
});
