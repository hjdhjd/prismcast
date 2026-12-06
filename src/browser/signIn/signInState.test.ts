/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInState.test.ts: Unit tests for sign-in state reading. The one writer every source's verdict goes through is read on the real health store as
 * signInHealth.test.ts drives it, each row reading the entry the verdict leaves and the health events it emits. The page reading's rule runs as a live page reads
 * it: the decision table's pages, the provider link's words and the page function's own rows are happy-dom documents at an invented address, read by the
 * real page function with the markers a row declares and decided by the real decision, with each control and each signed-out marker a row means to show laid
 * out, since happy-dom lays out nothing, and each document reading as loaded unless a row has it still loading. The watch reads a page whose every read
 * answers what its row scripts, on a TestClock, so its wait, cadence, ceiling and each read's bound run on one virtual timeline and no row arms a platform
 * timer, and each row reads the view the watch answers beside its reading.
 */

import type { AskPage, Nullable, ProfilePicker, SignInReading, SignInSubject } from "../../types/index.ts";
import { SIGN_IN_PAGE_RULE, decideSignInPage, readSignInOnce, readSignInPage, recordSignInVerdict, watchSignInPage } from "./signInState.ts";
import type { SignInMarkers, SignInPageSite, SignInPageView, SignInWatchAnswer, SignInWordKind } from "./signInState.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getSignInState, markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { requireElement, stubRect, withDocument } from "../../testing.helpers.ts";
import type { HealthEvent } from "../../config/services/health/healthFile.ts";
import type { Page } from "puppeteer-core";
import { SERVICE_ASKS } from "../../types/index.ts";
import assert from "node:assert/strict";
import { extractDomain } from "../../utils/index.ts";
import { subscribeToHealth } from "../../config/services/health/health.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The reference instant the store's clock counts from, so a row's expected timestamps read as offsets rather than absolute epochs.
const BASE_TIME_MS = 1700000000000;

// The sign-in subject a row records its verdict under, a site no sign-in record holds.
const SUBJECT: SignInSubject = { domain: "signin-writer.test", kind: "site" };

/**
 * Records a reading under the row's subject and answers the health events the write emitted.
 * @param reading - The reading to record.
 * @returns Every health event the write emitted, in order.
 */
function recordAndCapture(reading: SignInReading): HealthEvent[] {

  const captured: HealthEvent[] = [];
  const unsubscribe = subscribeToHealth((event) => {

    captured.push(event);
  });

  try {

    recordSignInVerdict(SUBJECT, reading);
  } finally {

    unsubscribe();
  }

  return captured;
}

describe("recordSignInVerdict", () => {

  let clock: TestClock;
  let dispose: () => Promise<void>;

  beforeEach(async () => {

    // The load is the store's establishment, so a fresh clock handed to it puts every stamp and the flush debounce on this row's own virtual timeline.
    clock = new TestClock(BASE_TIME_MS);
    dispose = await useHealthStoreOnClock(clock);
  });

  afterEach(async () => {

    await dispose();
  });

  test("a confirmed verdict marks the entry verified and emits one success event", () => {

    assert.deepEqual(recordAndCapture({ verdict: "confirmed" }), [{ channelKey: "", status: "success", subject: SUBJECT, timestamp: BASE_TIME_MS }],
      "one subject-scoped success event");
    assert.deepEqual(getSignInState(SUBJECT), { status: "verified", timestamp: BASE_TIME_MS }, "the entry reads verified");
  });

  test("a logged-out verdict with no ask marks the entry needing login with no ask key and emits one needs-login event", () => {

    assert.deepEqual(recordAndCapture({ verdict: "loggedOut" }), [{ channelKey: "", status: "needsLogin", subject: SUBJECT, timestamp: BASE_TIME_MS }],
      "one subject-scoped needs-login event");
    assert.deepEqual(getSignInState(SUBJECT), { status: "needsLogin", timestamp: BASE_TIME_MS }, "the entry reads needing login with no ask key");
  });

  test("a logged-out verdict carrying each ask SERVICE_ASKS holds marks the entry needing login with that ask and emits one needs-login event", () => {

    for(const ask of SERVICE_ASKS) {

      assert.deepEqual(recordAndCapture({ ask, verdict: "loggedOut" }), [{ channelKey: "", status: "needsLogin", subject: SUBJECT, timestamp: BASE_TIME_MS }],
        ask + " emits one needs-login event");
      assert.deepEqual(getSignInState(SUBJECT), { ask, status: "needsLogin", timestamp: BASE_TIME_MS }, "the entry carries " + ask);
    }
  });

  test("a logged-out verdict replaces a verified entry, and a confirmed one replaces a flag carrying an ask", () => {

    markSignInVerified(SUBJECT);

    assert.equal(recordAndCapture({ ask: "zipCode", verdict: "loggedOut" }).length, 1, "one event for the logged-out verdict");
    assert.deepEqual(getSignInState(SUBJECT), { ask: "zipCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "the flag replaces the verified entry");

    clock.advance(1000);

    assert.equal(recordAndCapture({ verdict: "confirmed" }).length, 1, "one event for the confirmed verdict");
    assert.deepEqual(getSignInState(SUBJECT), { status: "verified", timestamp: BASE_TIME_MS + 1000 }, "the verified entry replaces the flag and its ask");
  });

  test("an unconfirmed verdict writes nothing and emits nothing, whatever the entry holds", () => {

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over an unknown entry");
    assert.equal(getSignInState(SUBJECT), null, "an unknown entry stays unknown");

    markSignInNeedsLogin(SUBJECT, { ask: "oneTimeCode" });

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over a flag");
    assert.deepEqual(getSignInState(SUBJECT), { ask: "oneTimeCode", status: "needsLogin", timestamp: BASE_TIME_MS }, "a flag stands with its ask");

    markSignInVerified(SUBJECT);

    assert.deepEqual(recordAndCapture({ verdict: "unconfirmed" }), [], "no event over a verified entry");
    assert.deepEqual(getSignInState(SUBJECT), { status: "verified", timestamp: BASE_TIME_MS }, "a verified entry stands");
  });
});

// The box a row lays a control out with, since happy-dom lays out nothing and a control with no box reads as not shown.
const LAID_OUT = { height: 32, width: 120, x: 10, y: 10 };

// The sites a watch row reads, each on the watch rows' domain: an account site and a channel website, neither declaring an ask page or a profile picker.
const ACCOUNT_SITE: SignInPageSite = { askPages: [], channelWebsite: false, domain: "stream.test" };
const CHANNEL_SITE: SignInPageSite = { askPages: [], channelWebsite: true, domain: "stream.test" };

// The profile pickers a decision row declares: a route picker with a lock path, and an overlay picker whose declaration carries a route picker's paths as well,
// so a decision that read the paths without the kind would read the overlay's landing as a route picker's.
const ROUTE_PICKER: ProfilePicker = { kind: "route", lock: ["/profile-lock"], path: "/choose-profile", tile: "[data-testid=\"case-profile-tile\"]" };
const OVERLAY_PICKER = { kind: "overlay", lock: ["/profile-lock"], path: "/choose-profile", selector: ".profile-overlay", tile: ".profile-tile" } as unknown as
  ProfilePicker;

/**
 * Lays out every control and every element a declared signed-out marker matches in a root and in each open shadow root under it, the way a page that shows
 * them lays them out.
 * @param root - The root whose controls and signed-out markers to lay out.
 * @param signedOut - The signed-out markers the row declares.
 */
function layOutControls(root: Document | ShadowRoot, signedOut: readonly string[]): void {

  // A selector a row declares invalid lays out nothing, as the page function reads it as matching nothing.
  const matches = (element: Element, selector: string): boolean => {

    try {

      return element.matches(selector);
    } catch {

      return false;
    }
  };

  for(const element of Array.from(root.querySelectorAll("*"))) {

    if([ SIGN_IN_PAGE_RULE.controlSelector, ...signedOut ].some((selector) => matches(element, selector))) {

      stubRect(element, LAID_OUT);
    }

    if(element.shadowRoot) {

      layOutControls(element.shadowRoot, signedOut);
    }
  }
}

// The markers a row declares for its record: a signed-in marker and a signed-out marker, each an element no rule's word names.
const MARKERS: SignInMarkers = { signedIn: ["a.signed-in-marker"], signedOut: ["div.signed-out-marker"] };

// The markers of a site no record holds or a record declaring none.
const NO_MARKERS: SignInMarkers = { signedIn: [], signedOut: [] };

/**
 * What a row adds to a fixture page and its read.
 */
interface ReadFixtureOptions {

  // The markers the read looks for; none unless the row declares them.
  readonly markers?: SignInMarkers;

  // Builds what markup cannot, such as an open shadow root or a document still loading, before the controls are laid out.
  readonly prepare?: () => void;
}

/**
 * Reads a fixture page through the page function with the production rule and the markers a row declares: the fixture installed as the document at the
 * address, its readyState reading complete as a loaded page's does, and every control and every element a declared signed-out marker matches laid out.
 * @param html - The fixture markup.
 * @param address - The page's host and path.
 * @param options - The markers and the preparation the row adds. See ReadFixtureOptions.
 * @returns What the page function answers of the page.
 */
function readFixture(html: string, address: string, { markers = NO_MARKERS, prepare = (): void => undefined }: ReadFixtureOptions = {}): SignInPageView {

  return withDocument(html, (window) => {

    window.happyDOM.setURL("https://" + address);
    Object.defineProperty(document, "readyState", { configurable: true, value: "complete" });
    prepare();
    layOutControls(document, markers.signedOut);

    return readSignInPage(SIGN_IN_PAGE_RULE, markers);
  });
}

// One row of the decision table: the page's address, the site's declared ask pages, picker, domain and class, the controls the page shows, the markers its
// record declares, and what the page reads as. A row's site is on the address's own registrable domain unless the row names another.
interface DecisionRow {

  readonly address: string;
  readonly askPages?: readonly AskPage[];
  readonly channelWebsite: boolean;
  readonly domain?: string;
  readonly expected: SignInReading;
  readonly html: string;
  readonly markers?: SignInMarkers;
  readonly name: string;
  readonly picker?: ProfilePicker;
}

// The decision table: each row a page at an invented address showing the controls it names, read by the page function and decided by the decision.
const DECISION_ROWS: readonly DecisionRow[] = [

  { address: "www.stream.test/account/signup/live-tv/", channelWebsite: false, expected: { verdict: "loggedOut" }, html: "<button>SIGN IN</button>",
    name: "an account site on a signup path reads logged out" },
  { address: "auth.stream.test/web/login/enter-passcode", askPages: [{ ask: "oneTimeCode", page: "auth.stream.test/web/login/enter-passcode" }],
    channelWebsite: false, expected: { ask: "oneTimeCode", verdict: "loggedOut" }, html: "",
    name: "a declared ask page reads logged out with its ask, ahead of its login host and path" },
  { address: "id.stream.test/session", channelWebsite: false, expected: { verdict: "loggedOut" }, html: "", name: "a login host's first label reads logged out" },
  { address: "tv.stream.test/welcome/", channelWebsite: false, expected: { verdict: "loggedOut" }, html: "", name: "a welcome path reads logged out" },
  { address: "www.stream.test/channels", channelWebsite: false, expected: { verdict: "confirmed" }, html: "<button data-testid=\"profile_button\"></button>",
    name: "an account site showing a profile button's test id reads confirmed" },
  { address: "watch.stream.test/guide", channelWebsite: false, expected: { verdict: "confirmed" }, html: "<div role=\"button\" data-testid=\"profiles-label\"></div>",
    name: "an account site showing a profiles label's test id reads confirmed" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "confirmed" }, html: "<a href=\"/account\" aria-label=\"Account Menu\"></a>",
    name: "an account site showing an account menu's aria-label reads confirmed" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" }, html: "<button>Connect Provider</button>",
    name: "an account site's offer to connect a provider decides nothing" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" }, html: "<button>Sign Out</button><button>Sign In</button>",
    name: "an account site showing sign-out and sign-in together reads unconfirmed" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<button aria-label=\"Avatar\"></button><a href=\"/account\">Your Account</a>", name: "an avatar's aria-label and a text naming an account decide nothing" },
  { address: "www.network.test/videos/live", channelWebsite: true, expected: { verdict: "confirmed" },
    html: "<button aria-label=\"Provider options\"></button><button aria-label=\"Log In\"></button>",
    name: "a channel website showing its provider options reads confirmed, its own log in deciding nothing" },
  { address: "www.network.test/live", channelWebsite: true, expected: { verdict: "unconfirmed" }, html: "<a href=\"/sign-in\">Sign In</a>",
    name: "a channel website's own sign-in decides nothing" },
  { address: "play.network.test/live", channelWebsite: true, expected: { verdict: "loggedOut" }, html: "<a href=\"https://www.network.test/mvpd-auth\">Sign In</a>",
    name: "a channel website's sign-in linking to a provider picker reads logged out" },
  { address: "watch.network.test/channel/live", channelWebsite: true, expected: { verdict: "loggedOut" },
    html: "<a href=\"https://auth.watch.network.test/login-affiliates\">Watch Live</a>", name: "a channel website's link to its affiliate login reads logged out" },
  { address: "www.network.test/live", channelWebsite: true, expected: { verdict: "loggedOut" }, html: "<button>Link to TV Provider</button>",
    name: "a channel website offering to link a TV provider reads logged out" },
  { address: "www.network.test/live-tv/", channelWebsite: true, expected: { verdict: "loggedOut" },
    html: "<button>More Providers</button><a href=\"/account/signin/\">Sign In</a>",
    name: "a channel website's provider chooser reads logged out, its own sign-in deciding nothing" },
  { address: "www.stream.test/choose-profile", channelWebsite: false, expected: { verdict: "confirmed" }, html: "",
    name: "a landing on the site's own domain under its route picker's path reads confirmed with no control to read", picker: ROUTE_PICKER },
  { address: "www.stream.test/profile-lock/first", channelWebsite: false, expected: { verdict: "confirmed" }, html: "",
    name: "a landing under one of the route picker's lock paths reads confirmed", picker: ROUTE_PICKER },
  { address: "www.other-stream.test/choose-profile", channelWebsite: false, domain: "stream.test", expected: { verdict: "unconfirmed" }, html: "",
    name: "the route picker's path on another domain decides nothing", picker: ROUTE_PICKER },
  { address: "www.stream.test/choose-profile", channelWebsite: false, expected: { verdict: "unconfirmed" }, html: "",
    name: "an overlay picker decides nothing from the address, whatever paths its declaration carries", picker: OVERLAY_PICKER },
  { address: "www.stream.test/choose-profile", channelWebsite: false, expected: { verdict: "unconfirmed" }, html: "",
    name: "a picker's path on a site declaring no picker decides nothing" },
  { address: "id.stream.test/choose-profile", channelWebsite: false, expected: { verdict: "loggedOut" }, html: "",
    name: "a login host under the route picker's path reads logged out, the login address deciding first", picker: ROUTE_PICKER },
  { address: "www.stream.test/live-tv/", channelWebsite: false, expected: { verdict: "confirmed" },
    html: "<div style=\"display: none\"><a class=\"signed-in-marker\" href=\"/account/signout/\">Sign Out</a></div>", markers: MARKERS,
    name: "a declared marker alone reads confirmed though hidden, where the hidden sign-out it carries counts for nothing" },
  { address: "www.stream.test/live-tv/", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<a class=\"signed-in-marker\" style=\"display: none\"></a><button>Sign In</button>", markers: MARKERS,
    name: "a declared marker beside a shown sign-in word reads unconfirmed" },
  { address: "www.stream.test/account/signin/", channelWebsite: false, expected: { verdict: "loggedOut" },
    html: "<a class=\"signed-in-marker\" style=\"display: none\"></a>", markers: MARKERS,
    name: "a declared marker on a login path reads logged out, the address deciding first" },
  { address: "www.network.test/live", channelWebsite: true, expected: { verdict: "unconfirmed" }, html: "<a class=\"signed-in-marker\" style=\"display: none\"></a>",
    markers: MARKERS, name: "a declared marker on a channel website decides nothing, its sign-in being its provider link" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "loggedOut" }, html: "<div class=\"signed-out-marker\"></div>", markers: MARKERS,
    name: "a shown declared signed-out marker alone reads logged out" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<div class=\"signed-out-marker\" style=\"display: none\"></div>", markers: MARKERS, name: "a hidden declared signed-out marker decides nothing" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<div style=\"opacity: 0\"><div class=\"signed-out-marker\"></div></div>", markers: MARKERS,
    name: "a declared signed-out marker inside a fully transparent container decides nothing" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<div class=\"signed-out-marker\"></div><button>Sign Out</button>", markers: MARKERS,
    name: "a shown declared signed-out marker beside a shown sign-out word reads unconfirmed" },
  { address: "www.stream.test/live", channelWebsite: false, expected: { verdict: "unconfirmed" },
    html: "<div class=\"signed-out-marker\"></div><a class=\"signed-in-marker\" style=\"display: none\"></a>", markers: MARKERS,
    name: "a shown declared signed-out marker beside a declared signed-in marker reads unconfirmed" },
  { address: "www.network.test/live", channelWebsite: true, expected: { verdict: "unconfirmed" }, html: "<div class=\"signed-out-marker\"></div>",
    markers: MARKERS, name: "a shown declared signed-out marker on a channel website decides nothing, its sign-in being its provider link" },
  { address: "www.stream.test/choose-profile", channelWebsite: false, expected: { verdict: "confirmed" }, html: "<div class=\"signed-out-marker\"></div>",
    markers: MARKERS, name: "a shown declared signed-out marker under the route picker's path reads confirmed, the address deciding first", picker: ROUTE_PICKER }
];

describe("decideSignInPage - the decision table, read through the page function", () => {

  for(const { address, askPages = [], channelWebsite, domain = extractDomain("https://" + address), expected, html, markers = NO_MARKERS, name, picker } of
    DECISION_ROWS) {

    test(name, () => {

      assert.deepEqual(decideSignInPage(readFixture(html, address, { markers }), { askPages, channelWebsite, domain, picker }), expected);
    });
  }
});

// The ways a channel website words its TV provider link, each with whether the rule reads it as one, beside controls whose words carry no link: an account's own
// sign-in, a longer offer, another company's sign-in, the unlink, a play control, a bare provider label and a hyphenated sign-in.
const PROVIDER_LINK_WORDS: readonly { readonly link: boolean; readonly text: string }[] = [

  { link: true, text: "Sign in with TV Provider" },
  { link: true, text: "SIGN IN TO WATCH" },
  { link: true, text: "Sign in with your TV provider" },
  { link: true, text: "Sign in to watch" },
  { link: true, text: "LINK TV PROVIDER" },
  { link: true, text: "Link to TV Provider" },
  { link: true, text: "More Providers" },
  { link: true, text: "View All TV Providers" },
  { link: true, text: "Not My TV Provider" },
  { link: false, text: "Sign In" },
  { link: false, text: "Sign in to watch more" },
  { link: false, text: "Sign in with Google" },
  { link: false, text: "Unlink TV Provider" },
  { link: false, text: "Watch Live" },
  { link: false, text: "TV Provider" },
  { link: false, text: "Sign-in with TV Provider" }
];

describe("the provider link's words, read on a channel website and on a site that is not one", () => {

  // The sites the words are read for, on the address's own domain: a channel website, whose sign-in is its link, and a site that is not one.
  const NETWORK_SITE: SignInPageSite = { askPages: [], channelWebsite: true, domain: "network.test" };
  const NETWORK_ACCOUNT_SITE: SignInPageSite = { ...NETWORK_SITE, channelWebsite: false };

  for(const { link, text } of PROVIDER_LINK_WORDS) {

    const name = link ? ("\"" + text + "\" reads as a TV provider link on a channel website and decides nothing on a site that is not one") :
      ("\"" + text + "\" reads as no TV provider link");

    test(name, () => {

      const view = readFixture("<button>" + text + "</button>", "www.network.test/live");

      assert.equal(view.controls.some((kinds) => kinds.includes("providerOut")), link, "the control carries the link's kind only when its words are a link's");
      assert.equal(decideSignInPage(view, NETWORK_SITE).verdict === "loggedOut", link, "a channel website reads logged out by a link's words alone");

      if(link) {

        assert.deepEqual(decideSignInPage(view, NETWORK_ACCOUNT_SITE), { verdict: "unconfirmed" }, "and a site that is not one reads nothing from them");
      }
    });
  }
});

describe("readSignInPage", () => {

  test("answers the page's host and path and the word kinds of each shown control carrying any, never a control's text", () => {

    const view = readFixture("<nav><a href=\"/home\">Home</a><div role=\"menuitem\">Log Out</div><span role=\"link\">Sign In</span></nav>" +
      "<div role=\"button\" aria-label=\"Account Menu\"></div><button data-testid=\"avatar\"></button><p>Sign In</p>", "www.stream.test/live");

    assert.deepEqual(view, { controls: [ ["accountIn"], ["accountOut"], ["accountIn"], ["accountIn"] ], host: "www.stream.test", loaded: true, marked: false,
      markedOut: false, path: "/live" }, "each element the rule names is a control, a paragraph is none, and a control carrying no word is left out");
  });

  test("answers whether a declared marker matches an element in any root, shown or not, and whether the document has finished loading", () => {

    // An invalid selector ahead of the valid one is queried on its own, so its throw voids nothing.
    const markers = { ...MARKERS, signedIn: [ "a[", ...MARKERS.signedIn ] };
    const hidden = readFixture("<div style=\"display: none\"><a class=\"signed-in-marker\"></a></div>", "www.stream.test/live", { markers });
    const shadowed = readFixture("<div id=\"host\"></div>", "www.stream.test/live", { markers, prepare: (): void => {

      requireElement("#host").attachShadow({ mode: "open" }).innerHTML = "<a class=\"signed-in-marker\"></a>";
    } });
    const loading = readFixture("<a class=\"signed-in-marker\"></a>", "www.stream.test/live", { markers, prepare: (): void => {

      Object.defineProperty(document, "readyState", { configurable: true, value: "interactive" });
    } });

    assert.equal(hidden.marked, true, "a marker in a hidden container counts");
    assert.equal(shadowed.marked, true, "and so does one in an open shadow root");
    assert.equal(readFixture("<a class=\"signed-out\"></a>", "www.stream.test/live", { markers }).marked, false, "a page with no marker element reads unmarked");
    assert.equal(readFixture("<a class=\"signed-in-marker\"></a>", "www.stream.test/live", { markers: { ...NO_MARKERS, signedIn: ["a["] } }).marked, false,
      "an invalid selector matches nothing, and its throw ends no read");
    assert.equal(readFixture("<a class=\"signed-in-marker\"></a>", "www.stream.test/live").marked, false, "a record declaring no marker reads unmarked");
    assert.deepEqual([ hidden.loaded, loading.loaded ], [ true, false ], "a document reads loaded once its readyState reads complete, and not while interactive");
    assert.equal(loading.marked, true, "a marker counts on a page still loading, which only the loaded answer tells apart");
  });

  test("answers whether a declared signed-out marker matches an element shown in any root, an invalid selector or none declared reading none", () => {

    // An invalid selector ahead of the valid one is queried on its own, so its throw voids nothing.
    const markers = { ...NO_MARKERS, signedOut: [ "div[", ...MARKERS.signedOut ] };
    const shadowed = readFixture("<div id=\"host\"></div>", "www.stream.test/live", { markers, prepare: (): void => {

      requireElement("#host").attachShadow({ mode: "open" }).innerHTML = "<div class=\"signed-out-marker\"></div>";
    } });

    assert.equal(shadowed.markedOut, true, "a shown marker in an open shadow root counts");
    assert.equal(readFixture("<div class=\"signed-out-marker\"></div>", "www.stream.test/live", { markers: { ...NO_MARKERS, signedOut: ["div["] } }).markedOut,
      false, "an invalid selector matches nothing, and its throw ends no read");
    assert.equal(readFixture("<div class=\"signed-out-marker\"></div>", "www.stream.test/live").markedOut, false,
      "a record declaring no signed-out marker reads none");
  });

  test("a control in a closed or hidden container counts for nothing, each way a container hides it", () => {

    for(const [ container, html ] of [

      [ "a closed dialog", "<dialog><button>Sign Out</button></dialog>" ],
      [ "a container with no display", "<div style=\"display: none\"><button>Sign Out</button></div>" ],
      [ "a fully transparent container", "<div style=\"opacity: 0\"><button>Sign Out</button></div>" ],
      [ "a hidden container", "<div style=\"visibility: hidden\"><button>Sign Out</button></div>" ]
    ] as const) {

      assert.deepEqual(readFixture(html, "www.stream.test/live").controls, [], container);
    }
  });

  test("a control with no box counts for nothing", () => {

    const view = withDocument("<button>Sign Out</button>", (window) => {

      window.happyDOM.setURL("https://www.stream.test/live");

      return readSignInPage(SIGN_IN_PAGE_RULE, NO_MARKERS);
    });

    assert.deepEqual(view.controls, [], "a control a page keeps without drawing it has no box");
  });

  test("a control in an open shadow root counts, at any depth", () => {

    const view = readFixture("<div id=\"outer\"></div>", "www.stream.test/live", { prepare: (): void => {

      const outer = requireElement("#outer").attachShadow({ mode: "open" });

      outer.innerHTML = "<button>Log Out</button><div id=\"inner\"></div>";

      const innerHost = outer.querySelector("#inner");

      assert.ok(innerHost, "the outer shadow root holds the inner host");

      innerHost.attachShadow({ mode: "open" }).innerHTML = "<a href=\"/signin\">Sign In</a>";
    } });

    assert.deepEqual(view.controls, [ ["accountIn"], ["accountOut"] ], "the outer root's control and the inner root's");
  });

  test("a control's text is read with its whitespace collapsed and trimmed, cut at the rule's limit, and matched whole", () => {

    const view = readFixture("<button>\n  Sign\n  Out \n</button><button>Sign Out here</button>" +
      "<button>Sign Out of every device this account has ever used</button>", "www.stream.test/live");

    assert.deepEqual(view.controls, [["accountIn"]], "the spaced-out sign-out reads as one, and a longer text holding the words reads as none");
  });
});

// One step of a watch row's clock, the watch's cadence.
const SECOND_MS = 1000;

// The most steps a watch row runs before it reads the watch as never answering, well past the watch's wait, its ceiling and a last read's bound.
const WATCH_STEP_LIMIT = 30;

// What a watch answered and the clock's time when it did, each unset until it answers.
interface WatchEnd {

  answer?: SignInWatchAnswer;
  at: Nullable<number>;
}

describe("watchSignInPage", () => {

  // The reads a row scripts at the account site's live page, loaded and carrying no marker: its signed-in and signed-out words, and a read deciding nothing.
  const viewOf = (path: string, ...controls: (readonly SignInWordKind[])[]): SignInPageView => ({ controls, host: "www.stream.test", loaded: true, marked: false,
    markedOut: false, path });
  const SIGNED_IN = viewOf("/live", ["accountIn"]);
  const SIGNED_OUT = viewOf("/live", ["accountOut"]);
  const NEITHER = viewOf("/live");

  /* A page whose every read answers what its row scripts, in turn and the last entry again once the script runs out: a view, a read that fails as one on a
   * page navigating mid-read does, or a read that never answers. It records the clock's time at each read and what each read evaluated.
   */
  function scriptedPage(clock: TestClock, script: readonly ("fails" | "hangs" | SignInPageView)[]): {
    calls: { fn: unknown; markers: SignInMarkers; rule: unknown }[]; page: Page; readsAt: number[];
  } {

    const calls: { fn: unknown; markers: SignInMarkers; rule: unknown }[] = [];
    const readsAt: number[] = [];
    const page = {

      evaluate: async (fn: unknown, rule: unknown, markers: SignInMarkers): Promise<SignInPageView> => {

        const next = script[Math.min(readsAt.length, script.length - 1)] ?? "fails";

        calls.push({ fn, markers, rule });
        readsAt.push(clock.now());

        if(next === "fails") {

          throw new Error("Execution context was destroyed.");
        }

        return (next === "hangs") ? Promise.withResolvers<SignInPageView>().promise : next;
      }
    } as unknown as Page;

    return { calls, page, readsAt };
  }

  /* Starts a watch on a row's clock with its own signal and the markers the row declares, none unless it names them, and records its answer and the clock's
   * time when it came, so a row reads whether the watch has answered after each step rather than awaiting a promise that may never settle. A step lets what is
   * due settle, advances the clock a second and lets what that releases settle in turn.
   */
  function startWatch(clock: TestClock, page: Page, site: SignInPageSite = ACCOUNT_SITE, markers: SignInMarkers = NO_MARKERS): {
    end: WatchEnd; step: () => Promise<void>; stop: () => void;
  } {

    const controller = new AbortController();
    const end: WatchEnd = { at: null };

    void watchSignInPage(page, { ...site, clock, markers, signal: controller.signal }).then((answer) => {

      end.answer = answer;
      end.at = clock.now();
    });

    return {

      end,
      step: async (): Promise<void> => {

        await settle();
        clock.advance(SECOND_MS);
        await settle();
      },
      stop: (): void => {

        controller.abort();
      }
    };
  }

  // Runs a watch a second at a time until it answers, or until the step limit reads it as never answering.
  async function runWatch(clock: TestClock, page: Page, site: SignInPageSite = ACCOUNT_SITE, markers: SignInMarkers = NO_MARKERS): Promise<WatchEnd> {

    const watch = startWatch(clock, page, site, markers);

    for(let steps = 0; (watch.end.at === null) && (steps < WATCH_STEP_LIMIT); steps++) {

      // eslint-disable-next-line no-await-in-loop -- Each step settles before the clock releases the next.
      await watch.step();
    }

    return watch.end;
  }

  test("reads agreeing on one verdict at one address answer it, a changed verdict starting its run at one: out, in, in, in answers at the fourth read",
    async () => {

      const clock = new TestClock();
      const { calls, page, readsAt } = scriptedPage(clock, [ SIGNED_OUT, SIGNED_IN ]);

      assert.deepEqual(await runWatch(clock, page, ACCOUNT_SITE, MARKERS), { answer: { last: SIGNED_IN, reading: { verdict: "confirmed" } }, at: 6000 },
        "confirmed at the fourth read, whose view it answers beside");
      assert.deepEqual(readsAt, [ 3000, 4000, 5000, 6000 ], "the first read waits out the delay and the rest follow at the cadence");
      assert.ok(calls.every(({ fn, markers, rule }) => (fn === readSignInPage) && (rule === SIGN_IN_PAGE_RULE) && (markers === MARKERS)),
        "each read evaluates the page function with the rule and the record's markers, signed in and signed out, as one value");
      assert.equal(clock.pending, 0, "nothing the watch armed outlives its answer");
    });

  test("a read at a moved address counts none: a page moving at 13 seconds answers unconfirmed at 15, at the ceiling", async () => {

    // Reads deciding nothing hold the page until it moves, and the moved page's signed-in words hold from there. Had the moved read counted one, the read at the
    // ceiling would be the third and answer confirmed.
    const clock = new TestClock();
    const moved = viewOf("/home", ["accountIn"]);
    const { page, readsAt } = scriptedPage(clock, [ ...Array.from({ length: 10 }, () => NEITHER), moved ]);

    assert.deepEqual(await runWatch(clock, page), { answer: { last: moved, reading: { verdict: "unconfirmed" } }, at: 15000 },
      "the ceiling answers unconfirmed beside its last read's view");
    assert.equal(readsAt.length, 13, "a read at every cadence from the first through the ceiling");
    assert.equal(clock.pending, 0, "nothing the watch armed outlives its answer");
  });

  test("a read that never answers fails at its bound, and a watch whose every read hangs answers unconfirmed by 17 seconds", async () => {

    const clock = new TestClock();
    const { page, readsAt } = scriptedPage(clock, ["hangs"]);

    assert.deepEqual(await runWatch(clock, page), { answer: { last: null, reading: { verdict: "unconfirmed" } }, at: 17000 },
      "the last read's bound past the ceiling answers, with no read having answered");
    assert.deepEqual(readsAt, [ 3000, 6000, 9000, 12000, 15000 ], "each read fails at its bound and the next follows at the cadence");
    assert.equal(clock.pending, 0, "nothing the watch armed outlives its answer");
  });

  test("a watch whose every read fails answers unconfirmed at its ceiling with no view", async () => {

    const clock = new TestClock();
    const { page } = scriptedPage(clock, ["fails"]);

    assert.deepEqual(await runWatch(clock, page), { answer: { last: null, reading: { verdict: "unconfirmed" } }, at: 15000 },
      "a failed read leaves no view, so none is answered");
    assert.equal(clock.pending, 0, "nothing the watch armed outlives its answer");
  });

  test("a watch whose read that answered is followed by reads failing to its ceiling answers no view, and one whose final read answered answers that view",
    async () => {

      const failedClock = new TestClock();
      const failedLast = scriptedPage(failedClock, [ NEITHER, "fails" ]);

      assert.deepEqual(await runWatch(failedClock, failedLast.page), { answer: { last: null, reading: { verdict: "unconfirmed" } }, at: 15000 },
        "a final read that failed answers no view, whatever an earlier read saw");

      // Every read fails until the read at the ceiling, the watch's final read, which answers.
      const answeredClock = new TestClock();
      const answeredLast = scriptedPage(answeredClock, [ ...Array.from({ length: 12 }, (): "fails" => "fails"), NEITHER ]);

      assert.deepEqual(await runWatch(answeredClock, answeredLast.page), { answer: { last: NEITHER, reading: { verdict: "unconfirmed" } }, at: 15000 },
        "a final read that answered answers its view, whatever the reads before it did");
      assert.equal(answeredLast.readsAt.length, 13, "the read that answered was the watch's final read, at its ceiling");
    });

  test("a failed read or an unconfirmed read ends the run of agreeing reads, and the run starts again at the next read", async () => {

    for(const [ name, gap ] of [ [ "a failed read", "fails" ], [ "an unconfirmed read", NEITHER ] ] as const) {

      const clock = new TestClock();
      const { page } = scriptedPage(clock, [ SIGNED_IN, SIGNED_IN, gap, SIGNED_IN ]);

      // eslint-disable-next-line no-await-in-loop -- Each gap's watch runs on its own clock, one after the other.
      assert.deepEqual(await runWatch(clock, page), { answer: { last: SIGNED_IN, reading: { verdict: "confirmed" } }, at: 8000 },
        name + " leaves the answer to the reads that follow it");
      assert.equal(clock.pending, 0, name + ": nothing the watch armed outlives its answer");
    }
  });

  test("an abort answers nothing, during the wait or between reads, and no read follows it", async () => {

    const waitClock = new TestClock();
    const waiting = scriptedPage(waitClock, [SIGNED_IN]);
    const early = startWatch(waitClock, waiting.page);

    await early.step();
    early.stop();
    await early.step();

    assert.deepEqual(early.end, { answer: { last: null, reading: null }, at: 1000 }, "an abort during the wait answers nothing, as soon as it lands");

    const readClock = new TestClock();
    const reading = scriptedPage(readClock, [SIGNED_IN]);
    const late = startWatch(readClock, reading.page);

    for(let second = 0; second < 4; second++) {

      // eslint-disable-next-line no-await-in-loop -- Each step settles before the clock releases the next.
      await late.step();
    }

    late.stop();
    await late.step();
    await late.step();

    assert.deepEqual(late.end, { answer: { last: SIGNED_IN, reading: null }, at: 4000 },
      "an abort between reads answers no reading, as soon as it lands, beside the view its reads saw");
    assert.deepEqual([ waiting.readsAt, reading.readsAt ], [ [], [ 3000, 4000 ] ], "no read before the wait ends, and none after the abort");
    assert.equal(waitClock.pending + readClock.pending, 0, "nothing the watches armed outlives their answers");
  });

  test("the watch decides by the site it is handed: a channel website by its provider words, and a declared ask page by its ask", async () => {

    const channelClock = new TestClock();
    const channelView = viewOf("/live", ["providerOut"], ["accountIn"]);
    const channel = scriptedPage(channelClock, [channelView]);

    assert.deepEqual(await runWatch(channelClock, channel.page, CHANNEL_SITE), { answer: { last: channelView, reading: { verdict: "loggedOut" } }, at: 5000 },
      "the provider link's words decide and the account's do not");

    const askClock = new TestClock();
    const askView = viewOf("/onboarding/code");
    const ask = scriptedPage(askClock, [askView]);
    const askSite: SignInPageSite = { askPages: [{ ask: "oneTimeCode", page: "www.stream.test/onboarding/code" }], channelWebsite: false, domain: "stream.test" };

    assert.deepEqual(await runWatch(askClock, ask.page, askSite), { answer: { last: askView, reading: { ask: "oneTimeCode", verdict: "loggedOut" } }, at: 5000 },
      "the declared ask page answers its ask once its reads agree");
  });
});

describe("readSignInOnce", () => {

  // The bound on the one read, mirroring the module-private SIGN_IN_READ_TIMEOUT_MS in signInState.ts so a row reads it as a number it states.
  const READ_BOUND_MS = 2000;

  // A confirming view at the account site's live page.
  const SIGNED_IN: SignInPageView = { controls: [["accountIn"]], host: "www.stream.test", loaded: true, marked: false, markedOut: false, path: "/live" };

  /**
   * A page whose one read answers what the row scripts: a view, a read that fails as one on a page navigating mid-read does, or a read that never answers.
   * @param answer - What the read answers.
   * @returns The page.
   */
  function pageOf(answer: "fails" | "hangs" | SignInPageView): Page {

    return {

      evaluate: async (): Promise<SignInPageView> => {

        if(answer === "fails") {

          throw new Error("Execution context was destroyed.");
        }

        return (answer === "hangs") ? Promise.withResolvers<SignInPageView>().promise : answer;
      }
    } as unknown as Page;
  }

  test("answers a read that confirms with its reading and the view it read, at once", async () => {

    const clock = new TestClock();

    assert.deepEqual(await readSignInOnce(pageOf(SIGNED_IN), { ...ACCOUNT_SITE, clock, markers: NO_MARKERS }),
      { last: SIGNED_IN, reading: { verdict: "confirmed" } }, "the decided view and its reading");
    assert.equal(clock.pending, 0, "nothing the read armed outlives its answer");
  });

  test("answers a read that fails unconfirmed with no view", async () => {

    const clock = new TestClock();

    assert.deepEqual(await readSignInOnce(pageOf("fails"), { ...ACCOUNT_SITE, clock, markers: NO_MARKERS }), { last: null, reading: { verdict: "unconfirmed" } },
      "a failed read says nothing of the sign-in");
    assert.equal(clock.pending, 0, "nothing the read armed outlives its answer");
  });

  test("answers a read that never answers unconfirmed with no view, at the read's bound", async () => {

    const clock = new TestClock();
    const end: WatchEnd = { at: null };

    void readSignInOnce(pageOf("hangs"), { ...ACCOUNT_SITE, clock, markers: NO_MARKERS }).then((answer) => {

      end.answer = answer;
      end.at = clock.now();
    });

    await settle();
    clock.advance(READ_BOUND_MS - 1);
    await settle();

    assert.equal(end.at, null, "precondition: nothing answers before the bound");

    clock.advance(1);
    await settle();

    assert.deepEqual(end, { answer: { last: null, reading: { verdict: "unconfirmed" } }, at: READ_BOUND_MS }, "the bound answers unconfirmed with no view");
    assert.equal(clock.pending, 0, "nothing the read armed outlives its answer");
  });
});
