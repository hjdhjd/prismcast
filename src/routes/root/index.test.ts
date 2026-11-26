/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.test.ts: Unit tests for the landing page route handler. The module exports setupRootEndpoint, which registers three Express routes plus internal HTML
 * generators for the page header, version display, and changelog modal, and renderVersionHtml, the pure renderer behind the version display. We attach the setup
 * to a real Express app on an OS-assigned port and exercise the routes via HTTP, then assert the rendered HTML body and the JSON envelopes returned by the version
 * endpoints have the expected shape. The renderer is exercised directly, since only a pure call can supply the crafted version strings the network path never
 * produces. The health store is established on a test clock, so a row can render the page while a provider's sign-in needs login and read the login alert the
 * page carries.
 */
import { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } from "./loadNotice.shared.ts";
import { after, before, describe, test } from "node:test";
import { clearSignInNeedsLogin, markSignInNeedsLogin } from "../../config/health.ts";
import { renderVersionHtml, setupRootEndpoint } from "./index.ts";
import { ACTIONS } from "../clientActions.shared.ts";
import type { AddressInfo } from "node:net";
import { MAIN_TAB_GROUP } from "./tabGroups.shared.ts";
import { QUESTION_IDS } from "./question.shared.ts";
import { SHEETS } from "../styles/sheets.ts";
import type { Server } from "node:http";
import type { SignInSubject } from "../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { closeServer } from "../../testing.helpers.ts";
import express from "express";
import { readPageModules } from "../../webui/browserModules.helpers.ts";
import { renderLoginAlert } from "./loginAlert.ts";
import { useHealthStoreOnClock } from "../../config/health.helpers.ts";

// The reference instant the health store's clock starts at.
const BASE_TIME_MS = 1700000000000;

// The Fios TV sign-in record's subject, the key its needs-login flag is recorded under.
const FIOS: SignInSubject = { id: "fios", kind: "signIn" };

// makeServer spins up an Express app on an OS-assigned port and registers the root endpoints.
function makeServer(): Promise<{ port: number; server: Server }> {

  const app = express();

  setupRootEndpoint(app);

  return new Promise((resolve, reject) => {

    const server = app.listen(0, "127.0.0.1", () => {

      const address = server.address() as AddressInfo;

      resolve({ port: address.port, server });
    });

    server.on("error", reject);
  });
}

let disposeHealthStore: () => Promise<void>;
let sharedServer: Server;
let sharedPort = 0;

function urlFor(path: string): string {

  return "http://127.0.0.1:" + String(sharedPort) + path;
}

/**
 * Fetches the landing page while the Fios TV sign-in needs login, so the render carries the login alert's badge, menu rows and lines, and clears the flag
 * after, so no other row reads it.
 * @returns The page's HTML.
 */
async function fetchPageWithLoginAlert(): Promise<string> {

  markSignInNeedsLogin(FIOS);

  try {

    return await (await fetch(urlFor("/"))).text();
  } finally {

    clearSignInNeedsLogin(FIOS);
  }
}

/**
 * Reads a page's markup with its scripts set aside, because their string literals carry markup the browser never parses as elements.
 * @param body - The page's HTML.
 * @returns The page's HTML less every script element.
 */
function pageMarkup(body: string): string {

  return body.replace(/<script\b[^>]*>[\s\S]*?<\/script>/g, "");
}

/**
 * Counts the div elements open where a marker opens in a page's markup, every div opened before it less every div closed.
 * @param body - The page's HTML.
 * @param marker - The text an element's opening tag starts with.
 * @returns The number of div elements enclosing the marked element.
 */
function divDepthAt(body: string, marker: string): number {

  const markup = pageMarkup(body);
  const index = markup.indexOf(marker);

  assert.ok(index >= 0, "the page renders " + marker);

  const preceding = markup.slice(0, index);

  return (preceding.match(/<div\b/g) ?? []).length - (preceding.match(/<\/div>/g) ?? []).length;
}

describe("setupRootEndpoint", () => {

  before(async () => {

    // Establish the health store on a test clock, backed by a per-suite data directory, so the route handler's transitive call to getConfigFilePath has a
    // populated module-level path and a flag a row records waits on virtual time to flush. The lifetime spans every test in the describe block, so after()
    // disposes it.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(BASE_TIME_MS));

    const { port, server } = await makeServer();

    sharedPort = port;
    sharedServer = server;
  });

  after(async () => {

    await closeServer(sharedServer);
    await disposeHealthStore();
  });

  test("registers the GET / route and the response is a complete HTML document", async () => {

    // The landing page is built from generatePageWrapper("PrismCast", ...) which emits a full <!DOCTYPE html> wrapper. The body contains the page-level chrome
    // the route handler assembles: tab bar, header, status container.
    const res = await fetch(urlFor("/"));
    const body = await res.text();

    assert.equal(res.status, 200, "GET / should return 200");
    assert.match(body, /<!DOCTYPE html>/i, "should be a full HTML document");
    assert.match(body, /<title>[^<]*PrismCast[^<]*<\/title>/, "title should mention PrismCast");
  });

  test("sends Cache-Control: no-cache, so the page revalidates on every load", async () => {

    // A page module's address moves with its bytes, so a page a browser kept would name addresses the server has stopped serving.
    const res = await fetch(urlFor("/"));

    await res.text();
    assert.equal(res.headers.get("cache-control"), "no-cache");
  });

  test("includes the header with logo, title, and version display", async () => {

    // The bar is the page's header element. Its static pieces, the brand's logo image and name and the version container, are non-conditional.
    const body = await (await fetch(urlFor("/"))).text();

    assert.match(body, /<header class="header">/, "the bar is the page's header element");
    assert.match(body, /<img src="\/logo\.svg"/, "logo img present");
    assert.match(body, /<span class="brand-name">PrismCast<\/span>/, "the brand's name present");
    assert.match(body, /class="version-container"/, "version container present");
  });

  test("gives each icon of the theme control the image role, a label and a title", async () => {

    // The control shows the icon of the choice the page is on, so each icon names the button by its choice: the label for a screen reader, the title on hover.
    const body = await (await fetch(urlFor("/"))).text();
    const choices = Array.from(body.matchAll(/<span class="theme-choice [^"]+"[^>]*>/g), ([span]) => span);

    assert.ok(choices.length > 0, "the page renders the theme control's icons");

    for(const span of choices) {

      assert.match(span, / role="img"/, span + " carries the image role");
      assert.match(span, / aria-label="[^"]+"/, span + " carries a label");
      assert.match(span, / title="[^"]+"/, span + " carries a title");
    }
  });

  test("renders the theme control once, as the last of the status group after the stream count, and none in the links' group", async () => {

    /* The links' group runs to the tab bar's opening tag, which stands inside the bar after it, and the status group to the bar's close, so the control's button
     * closing just ahead of the status group's closing tags is the last thing the group holds, in the box it shares with the stream count.
     */
    const markup = pageMarkup(await (await fetch(urlFor("/"))).text());
    const links = markup.slice(markup.indexOf("<div class=\"header-links\">"), markup.indexOf("<div class=\"tab-bar\""));
    const status = markup.slice(markup.indexOf("<div id=\"system-status\""), markup.indexOf("</header>"));
    const count = status.indexOf(" id=\"stream-count\"");
    const control = status.indexOf("<button type=\"button\" id=\"theme-toggle\"");

    assert.equal((markup.match(/ id="theme-toggle"/g) ?? []).length, 1, "the page renders one theme control");
    assert.ok(links.startsWith("<div class=\"header-links\">") && links.includes(">More by HJD</a>") && (status.length > 0),
      "precondition: the page renders the links' group and the status group");
    assert.ok((count !== -1) && (control > count), "the control follows the stream count inside the status group");
    assert.match(status.slice(status.indexOf("</button>", control)), /^<\/button>\s*<\/div>\s*<\/div>\s*$/, "the control's button is the last thing the group holds");
    assert.equal([ "theme-toggle", "theme-choice" ].some((needle) => links.includes(needle)), false, "the links' group holds no theme control");
  });

  test("includes the system status bar with health and stream count placeholders", async () => {

    // generateHeaderStatusHtml renders #system-status with #system-health and #stream-count placeholders that the status display populates on load.
    const body = await (await fetch(urlFor("/"))).text();

    assert.match(body, /id="system-status"/);
    assert.match(body, /id="system-health"/);
    assert.match(body, /id="stream-count"/);
  });

  test("renders the browser health indicator as a button opening the panel that explains it, its state line naming the Connecting state", async () => {

    // The indicator's dot and text sit inside the button that names the panel, a popover, so a tap on the dot or the text opens it, and the server renders the
    // Connecting state in the indicator and in the panel's state line, which the status display rewrites with each state it writes.
    const body = await (await fetch(urlFor("/"))).text();
    const button = "<button type=\"button\" id=\"health-popover-toggle\" aria-label=\"PrismCast Chrome browser health\" popovertarget=\"health-popover-menu\">" +
      "<span id=\"system-health\"><span class=\"status-dot\" data-health=\"connecting\">&#9679;</span> Connecting...</span></button>";
    const menu = body.slice(body.indexOf("<div class=\"dropdown-menu\" id=\"health-popover-menu\" popover>"), body.indexOf("<div class=\"dropdown stream-popover\">"));
    const text = menu.replaceAll(/<[^>]*>/g, "").split("\n").filter((line) => line.length > 0);

    assert.ok(body.includes("<div class=\"dropdown health-popover\">\n" + button), "the health dropdown opens with its button holding the indicator");
    assert.ok(menu.includes("Current status: <span id=\"health-popover-state\">Connecting</span>"), "the state line names the Connecting state");
    // The markup is read with its tags taken out, so each legend row opens with its dot's character reference.
    assert.deepEqual(text, [ "PrismCast Chrome browser health", "Current status: Connecting", "&#9679;Chrome is connected and ready to capture.",
      "&#9679;Chrome could not start a capture, and new tunes are refused until it relaunches.", "&#9679;Chrome is offline, or this page's live updates have paused.",
      "&#9679;This page is connecting to PrismCast." ],
    "the panel reads its title, its state line and what each color means");

    // Each legend row's dot names the state whose color it explains, which the stylesheet draws, so the menu carries no color of its own.
    assert.deepEqual(Array.from(menu.matchAll(/<span class="status-dot"([^>]*)>&#9679;<\/span>/g), ([ , attributes ]) => attributes),
      [ " data-health=\"healthy\"", " data-health=\"recovering\"", " data-health=\"error\"", " data-health=\"connecting\"" ], "each legend row's dot names its state");
  });

  test("renders the login alert first in the status group with an empty badge and menu while no sign-in needs login", async () => {

    // The badge renders with nothing between its tags, which is what lets the stylesheet hide the alert while the badge is empty, and names no menu while it
    // names no service, and the Overview's lines container renders empty, so the status display has every place to write a later view into. The group reads the
    // login alert, then the browser's health, then the stream count.
    const body = await (await fetch(urlFor("/"))).text();
    const alert = "<div id=\"login-alert\" class=\"dropdown login-alert\">\n<button type=\"button\" id=\"login-alert-badge\" aria-label=\"Services that need " +
      "login\"></button>\n<div class=\"dropdown-menu\" id=\"login-alert-menu\" popover></div>\n</div>";
    const order = [ "id=\"system-status\"", "id=\"login-alert\"", "id=\"system-health\"", "id=\"stream-count\"" ].map((marker) => body.indexOf(marker));

    assert.ok(body.includes(alert), "the alert renders its empty badge and menu");
    assert.ok(order.every((index) => index !== -1), "every item of the group renders");
    assert.deepEqual(order, order.toSorted((left, right) => left - right), "the group reads the login alert, the browser's health, then the stream count");
    assert.ok(body.includes("<div id=\"login-alert-lines\"></div>"), "the Overview's lines container renders empty");
  });

  test("renders the login alert's badge, menu rows and lines while a provider's sign-in needs login", async () => {

    // The page renders the view once and hands it to every place that shows it, so the header and the Overview carry the render a loginAlert event would carry,
    // the service named with the domain and icon URL the service list carries for it.
    const view = renderLoginAlert([{ domain: "tv.verizon.com", iconUrl: "https://tv.verizon.com/favicon.ico", name: "Fios TV", tag: "fios" }]);
    const body = await fetchPageWithLoginAlert();

    assert.ok(body.includes("popovertarget=\"login-alert-menu\">" + view.badge + "</button>"), "the badge names its menu and carries the view's text alone");
    assert.ok(body.includes("<div class=\"dropdown-menu\" id=\"login-alert-menu\" popover>" + view.menu + "</div>"), "the menu carries the view's rows");
    assert.ok(body.includes("<div id=\"login-alert-lines\">" + view.lines + "</div>"), "the Overview carries the view's lines");

    for(const action of [ ACTIONS.startServiceLogin, ACTIONS.dismissServiceLogin ]) {

      assert.ok(body.includes("data-click-action=\"" + action + "\""), "the render emits the " + action + " action the coverage rows read");
    }
  });

  test("includes all six tab buttons for the landing page", async () => {

    // Every tab in the landing page's tabbed interface is wrapped by generateTabButton with role=tab. We confirm each tab name below appears as either a
    // data attribute or an id reference in the tab bar markup.
    const body = await (await fetch(urlFor("/"))).text();

    for(const tab of [ "overview", "channels", "logs", "config", "api", "help" ]) {

      const re = new RegExp("(data-(?:category|tab)=\"" + tab + "\")|(id=\"tab-" + tab + "\")|(tab-btn[^>]*\\b" + tab + "\\b)");

      assert.match(body, re, "should include tab marker for " + tab);
    }
  });

  test("includes the changelog modal with placeholder content", async () => {

    const body = await (await fetch(urlFor("/"))).text();

    const open = body.indexOf("<dialog id=\"changelog-modal\"");
    const dialog = body.slice(open, body.indexOf("</dialog>", open));

    assert.match(body, /id="changelog-modal"/);
    assert.match(body, /<dialog id="changelog-modal" class="wizard-modal" closedby="none" aria-labelledby="changelog-modal-title">/,
      "the changelog is a dialog in the one shell, its own box, named by its title");
    assert.ok(dialog.includes("class=\"wizard-close\" data-click-action=\"" + ACTIONS.closeChangelogModal + "\""), "its X closes it");
    assert.match(body, /class="changelog-loading"/, "loading placeholder before async fetch");
    assert.match(body, /data-click-action="close-changelog-modal"/, "close button wired to the close-changelog-modal action");
  });

  test("includes the restart modal hidden by default", async () => {

    // The restart modal is rendered hidden and shown via JavaScript when a deferred restart needs operator confirmation. The data is non-conditional - present
    // on every page render.
    const body = await (await fetch(urlFor("/"))).text();

    assert.match(body, /id="restart-dialog"/);
    assert.match(body, /id="restart-stream-count"/);
    assert.match(body, /data-click-action="cancel-pending-restart"/);
    assert.match(body, /data-click-action="force-restart"/);
  });

  test("includes the login modal hidden at page level, outside every tab panel, with its sentence on new streams", async () => {

    /* A channel's login icon opens the modal from the Channels tab and the login alert's Log in opens it from whichever tab is showing, so the modal sits at
     * page level beside the restart dialog: a tab panel holding it would hide it whenever that panel is hidden. The div depth where it opens equals the depth
     * where a tab panel opens, which holds only for an element that is a sibling of the panels rather than inside one.
     */
    const body = await (await fetch(urlFor("/"))).text();
    const open = body.indexOf("<dialog id=\"login-modal\"");
    const modal = body.slice(open, body.indexOf("data-click-action=\"" + ACTIONS.endLogin + "\""));
    const sentence = "<p>PrismCast starts no new streams, recordings included, until you click Done.</p>";

    assert.match(body, /<dialog id="login-modal" class="wizard-modal" closedby="none" aria-labelledby="login-modal-title">/,
      "the modal renders closed as a dialog in the one shell its title names");
    assert.ok(modal.includes("<h3 id=\"login-modal-title\">Channel Login</h3>"), "the modal carries its heading");
    assert.ok(modal.includes(sentence), "the modal says new streams wait for Done");
    assert.ok(modal.includes("This login session will automatically close after 15 minutes.</p>\n" + sentence), "the sentence follows the modal's existing paragraph");
    assert.match(body, /data-click-action="end-login" type="button">Done<\/button>/, "Done button wired to the end-login action");
    assert.equal(body.slice(open, body.indexOf("</dialog>", open)).includes("wizard-close"), false, "it holds no X, so Escape leaves it open");
    assert.equal(divDepthAt(body, "<dialog id=\"login-modal\""), divDepthAt(body, "<div id=\"panel-overview\""), "the modal sits beside the tab panels");
    assert.equal(divDepthAt(body, "<dialog id=\"login-modal\""), divDepthAt(body, "<dialog id=\"restart-dialog\""), "the modal sits beside the restart dialog");
  });

  test("includes the page's one question dialog at page level, outside every tab panel, its way out declining and its act's button accepting", async () => {

    // A question shows whichever tab asks it, so the dialog sits beside the tab panels, and the page writes each question's words into it as it asks.
    const body = await (await fetch(urlFor("/"))).text();
    const open = body.indexOf("<dialog id=\"" + QUESTION_IDS.dialog + "\"");
    const dialog = body.slice(open, body.indexOf("</dialog>", open));

    assert.equal(body.split("<dialog id=\"" + QUESTION_IDS.dialog + "\"").length, 2, "the page renders one question dialog");
    assert.match(dialog, /closedby="none" aria-labelledby="page-question-title" aria-describedby="page-question-sentence"/,
      "it is a dialog its title names and its sentence describes");
    assert.equal(dialog.includes("wizard-close"), false, "it holds no X");
    assert.match(dialog, /data-click-action="decline-question" id="page-question-way-out" type="button" data-dialog-escape>/,
      "its way out declines, and Escape presses it");
    assert.match(dialog, /class="btn btn-danger" data-click-action="accept-question" id="page-question-act"/, "and its act's button accepts");
    assert.equal(divDepthAt(body, "<dialog id=\"" + QUESTION_IDS.dialog + "\""), divDepthAt(body, "<div id=\"panel-overview\""), "it sits beside the tab panels");
  });

  test("includes the toast container for client-side notifications", async () => {

    // The kit's showToast() appends to #toast-container. The container is rendered server-side so it's available before any script runs.
    const body = await (await fetch(urlFor("/"))).text();

    assert.match(body, /id="toast-container"/);
    assert.match(body, /class="toast-container"/);
  });

  test("holds the load notice once, hidden, right after the bar, with one rule that shows it while the root carries no main tab and no pending load", async () => {

    // The notice is the page's only word when its module files fail to load, so no script shows it: the stylesheet does, from the root element's attributes alone.
    const body = await (await fetch(urlFor("/"))).text();
    const notice = "<p class=\"" + LOAD_NOTICE_CLASS + "\" hidden>The PrismCast webUI didn't finish loading. Reload the page to try again.</p>";
    const [ open = -1, tabs = -1, close = -1 ] = [ "<header class=\"header\">", "<div class=\"tab-bar\"", "</header>" ].map((marker) => body.indexOf(marker));

    assert.equal(body.split(notice).length - 1, 1, "the page holds the notice once");
    assert.equal(body.split("class=\"" + LOAD_NOTICE_CLASS + "\"").length - 1, 1, "and no other element of its class");
    assert.ok(body.includes("</header>\n" + notice + "\n<div id=\"panel-"), "it follows the bar's close, ahead of the first panel");
    assert.ok((open !== -1) && (open < tabs) && (tabs < close), "the tab bar stands inside the bar");
  });

  test("names the load guard's tag ahead of the entry's in the head, carrying the attribute names the notice's rule reads", async () => {

    const body = await (await fetch(urlFor("/"))).text();
    const head = body.slice(body.indexOf("<head>"), body.indexOf("</head>"));
    const tags = head.match(/<script\b[^>]*>/g) ?? [];

    assert.deepEqual(tags.map((tag) => /\ssrc="\/static\/[0-9a-f]{16}\/([^"]+)"/.exec(tag)?.[1]), [ "webui/loadGuard.js", "webui/landing.js" ],
      "the head names the guard, then the entry");
    assert.match(tags[0] ?? "", new RegExp("^<script blocking=\"render\" src=\"[^\"]+\" type=\"module\" data-pending-attribute=\"" + LOAD_PENDING_ATTRIBUTE +
      "\" data-ready-attribute=\"" + MAIN_TAB_GROUP.attribute + "\">$"), "the guard's tag blocks the first paint and names each attribute");
    assert.match(tags[1] ?? "", /^<script blocking="render" src="[^"]+" type="module">$/, "the entry's tag blocks the first paint too");
    assert.doesNotMatch(body.slice(body.indexOf("</head>")), /<script\b[^>]*\ssrc=/, "and the body names no module");
  });

  test("links its stylesheet at the sheet's versioned address and names its entry in the head, with no style element and no inline script", async () => {

    /* The page wrapper writes the stylesheet's link and the head's tags. The page's code reaches it as modules, the head naming the entry, so every other script
     * element the page holds is a JSON data block, which no browser runs.
     */
    const body = await (await fetch(urlFor("/"))).text();
    const head = body.slice(body.indexOf("<head>"), body.indexOf("</head>"));
    const inline = (body.match(/<script\b[^>]*>/g) ?? []).filter((tag) => !/\ssrc="/.test(tag) && !tag.startsWith("<script type=\"application/json\" "));

    assert.doesNotMatch(body, /<style\b/i, "the page holds no style element");
    assert.deepEqual(head.match(/<link rel="stylesheet"[^>]*>/g), ["<link rel=\"stylesheet\" href=\"/styles/" + SHEETS.landing.version + "/landing.css\">"],
      "the head links one stylesheet, at the landing sheet's versioned address");
    assert.match(head, /<script blocking="render" src="\/static\/[0-9a-f]{16}\/webui\/landing\.js" type="module">/, "the head names the page's entry");
    assert.deepEqual(inline, [], "the page carries no inline script but its data blocks");
  });

  test("does not produce template-literal artifacts in the rendered body", async () => {

    // Sanity check for stringified missing values - either undefined leaked into a string or [object Object] from a coerced object.
    const body = await (await fetch(urlFor("/"))).text();

    assert.doesNotMatch(body, /\$\{undefined\}/);
    assert.doesNotMatch(body, /\[object Object\]/);
  });

  test("registers the POST /version/check endpoint and responds with JSON containing currentVersion", async () => {

    // The endpoint always returns { currentVersion, latestVersion, updateAvailable } as JSON. We do not assert on values - the latest version may or may not be
    // populated depending on prior /version/check calls during the process lifetime - but the response shape and JSON content type should hold.
    const res = await fetch(urlFor("/version/check"), { method: "POST" });

    assert.equal(res.status, 200);

    const parsed = await res.json() as Record<string, unknown>;

    assert.ok("currentVersion" in parsed, "currentVersion field present");
    assert.ok("updateAvailable" in parsed, "updateAvailable field present");
    assert.equal(typeof parsed["currentVersion"], "string", "currentVersion should be a string");
  });

  test("registers the GET /version/changelog endpoint and responds with JSON containing displayVersion", async () => {

    const res = await fetch(urlFor("/version/changelog"));

    assert.equal(res.status, 200);

    const parsed = await res.json() as Record<string, unknown>;

    assert.ok("displayVersion" in parsed, "displayVersion field present");
    assert.ok("items" in parsed, "items field present (may be null if not found)");
    assert.ok("updateAvailable" in parsed, "updateAvailable field present");
  });

  test("renders the same HTML body on repeated requests (deterministic page generation)", async () => {

    // The route handler should be deterministic for a given runtime configuration. Two back-to-back requests should produce identical body text. This locks
    // out accidental Date.now() or random number creep in the page generator.
    const a = await (await fetch(urlFor("/"))).text();
    const b = await (await fetch(urlFor("/"))).text();

    assert.equal(a, b, "two identical requests should produce identical pages");
  });

  test("includes the global #toast-container plus the SSE-driven status placeholders", async () => {

    // Spot check that the toast notifications system + system status placeholders both render. These have to coexist for the page to function as designed.
    const body = await (await fetch(urlFor("/"))).text();

    assert.match(body, /id="toast-container"/);
    assert.match(body, /id="system-status"/);
  });

  test("every emitted data-<event>-(action|prevent-default) attribute uses a supported event type", async () => {

    /* The dispatcher listens for exactly four event types: click, change, keydown, submit. A typo (data-keydon-action, missing "w") or an unsupported event
     * type (data-pointerdown-prevent-default) silently no-ops at runtime - the modifier or action never fires, and nothing catches it. This test walks every
     * data-*-(action|prevent-default) attribute in the rendered HTML and in the page modules' sources, since a module writes markup the page shows as the
     * served HTML does, and asserts the event prefix is in the supported set. Class of bug it catches: any future emission of an attribute name whose event
     * word is misspelled or out of scope for the dispatcher. The page is read while a provider's sign-in needs login, so the login alert menu's rows are among
     * those read.
     */
    const body = [ await fetchPageWithLoginAlert(), ...(await readPageModules([ "webui/loadGuard.ts", "webui/landing.ts" ])).values() ].join("\n");

    const SUPPORTED_EVENTS = new Set([ "change", "click", "keydown", "submit" ]);
    const attrRegex = /data-([a-z]+)-(action|prevent-default)\b/g;
    const offenders = new Set<string>();
    let m: RegExpExecArray | null;

    while((m = attrRegex.exec(body)) !== null) {

      const eventName = m[1];

      if((eventName !== undefined) && !SUPPORTED_EVENTS.has(eventName)) {

        offenders.add("data-" + eventName + "-" + String(m[2]));
      }
    }

    assert.deepEqual(Array.from(offenders).sort(), [],
      "every modifier/action attribute must use a supported event type (click/change/keydown/submit); offenders: " +
      JSON.stringify(Array.from(offenders).sort()));
  });
});

describe("renderVersionHtml", () => {

  // A version string carrying markup is the whole point of the renderer being pure: the latest version arrives from the npm registry, and a registry response
  // that carried this payload would inject it straight into the page header if the renderer trusted the string. The network path never has to produce it for
  // the escaping to be worth asserting.
  const HOSTILE_VERSION = "1.2.3<img src=x onerror=1>";

  test("escapes the current version on the no-update branch", () => {

    const html = renderVersionHtml(HOSTILE_VERSION, { latestVersion: null, updateAvailable: false });

    assert.match(html, /&lt;img src=x onerror=1&gt;/, "the markup in the current version must be entity-encoded");
    assert.doesNotMatch(html, /<img/, "no raw tag may reach the rendered markup");
  });

  test("escapes both the current version and the latest version on the update branch", () => {

    const html = renderVersionHtml(HOSTILE_VERSION, { latestVersion: HOSTILE_VERSION, updateAvailable: true });

    // Both interpolation sites sit inside the same anchor, so a single unescaped one is enough to break out of the text node. We count the encoded form to
    // confirm both were escaped rather than just the first.
    assert.equal((html.match(/&lt;img src=x onerror=1&gt;/g) ?? []).length, 2, "both version strings must be entity-encoded");
    assert.doesNotMatch(html, /<img/, "no raw tag may reach the rendered markup");
  });

  test("renders the update anchor with both versions when an update is available", () => {

    // Ordinary semantic versions contain no reserved characters, so escaping is the identity function on them and the markup is exactly what the page header
    // renders. This is the parity half of the escaping rows: escaping must not alter the shape of the normal case.
    const html = renderVersionHtml("1.0.0", { latestVersion: "1.1.0", updateAvailable: true });

    assert.match(html, /<span class="version-container">/, "the update branch renders the plain container");
    assert.match(html, /class="version version-update"/, "the update branch carries the version-update class");
    assert.match(html, /v1\.0\.0 &rarr; v1\.1\.0/, "both versions render with the arrow separator");
    assert.match(html, /class="version-check"/, "the refresh button renders on the update branch");
  });

  test("renders the current-version anchor and no arrow when no update is available", () => {

    const html = renderVersionHtml("1.0.0", { latestVersion: null, updateAvailable: false });

    assert.match(html, /<span class="version-container" id="version-display">/, "the no-update branch renders the identified container");
    assert.match(html, />v1\.0\.0<\/a>/, "the running version renders as the anchor text");
    assert.doesNotMatch(html, /&rarr;/, "no arrow separator without an update");
    assert.doesNotMatch(html, /version-update/, "no update class without an update");
  });

  test("renders the no-update branch when updateAvailable is true but no latest version was recorded", () => {

    // Boundary: the branch reads the flag and the version together, so a truthy flag with a null version falls through to the current-version form rather than
    // rendering an anchor that ends in "v null".
    const html = renderVersionHtml("1.0.0", { latestVersion: null, updateAvailable: true });

    assert.match(html, /id="version-display"/, "a missing latest version falls through to the no-update branch");
    assert.doesNotMatch(html, /&rarr;/, "no arrow separator without a latest version");
  });
});
