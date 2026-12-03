/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * content.test.ts: Unit tests for the tab content HTML generators on the landing page. The module exports one generator per tab (Overview, Help, API
 * Reference, Channels, Logs, Configuration) plus several internal helpers. Each tab is a pure HTML-string generator with no DOM, so we lock in structural
 * properties (presence of the major sections, absence of template-literal artifacts) rather than running any real DOM logic. Configuration's footer reads
 * configuration state during generation (it needs the data directory initialized via getConfigFilePath), so we initialize a per-suite temp data directory
 * in before(); the Logs tab does not read configuration state.
 */
import { after, before, describe, test } from "node:test";
import { escapeHtml, html } from "../../utils/index.ts";
import { generateApiReferenceContent, generateChannelsTabContent, generateConfigContent, generateHelpContent, generateLogsContent,
  generateOverviewContent } from "./content.ts";
import { mkdtempSync, rmSync } from "node:fs";
import { ACTIONS } from "../clientActions.shared.ts";
import { CONFIG } from "../../config/index.ts";
import type { LoginAlertView } from "./loginAlert.shared.ts";
import assert from "node:assert/strict";
import { getProviderModuleInfo } from "../../browser/channelSelection.ts";
import { initializeDataDir } from "../../config/paths.ts";
import { renderLoginAlert } from "./loginAlert.ts";
import { tmpdir } from "node:os";

// The login alert's view while no service needs login, the view the Overview renders with in every row that is not about the alert.
const NO_LOGIN_ALERT: LoginAlertView = { badge: "", lines: html(), menu: html(), serviceLogins: {} };

let sharedTempDir = "";

before(() => {

  // Initialize a per-suite data directory so generators that transitively read getConfigFilePath have a populated module-level path.
  sharedTempDir = mkdtempSync(tmpdir() + "/prismcast-content-test-");
  initializeDataDir(sharedTempDir);
});

after(() => {

  if(sharedTempDir) {

    rmSync(sharedTempDir, { force: true, recursive: true });
  }
});

/**
 * Renders the Configuration tab with the service flag set to a value, or unset, and restores the caller's value after, so a row can read the page each mode
 * renders without leaving the flag behind for the next row.
 * @param service - The PRISMCAST_SERVICE value to render with, or undefined to render with the flag unset.
 * @returns The rendered HTML.
 */
function renderConfigContentWithService(service: string | undefined): string {

  const original = process.env["PRISMCAST_SERVICE"];
  const assign = (value: string | undefined): void => {

    if(value === undefined) {

      Reflect.deleteProperty(process.env, "PRISMCAST_SERVICE");

      return;
    }

    process.env["PRISMCAST_SERVICE"] = value;
  };

  assign(service);

  try {

    return generateConfigContent();
  } finally {

    assign(original);
  }
}

describe("generateOverviewContent", () => {

  test("returns a non-empty HTML string with multiple section blocks", () => {

    // Overview is the largest tab by content - a series of <h3>-led sections covering the user guide. A length floor of 2000 catches an empty/truncated
    // generator without locking in a brittle exact byte count.
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.equal(typeof html, "string");
    assert.ok(html.length > 2000, "Overview should be substantial; got " + String(html.length));

    const sectionCount = (html.match(/<h3>/g) ?? []).length;

    assert.ok(sectionCount >= 5, "should have at least 5 h3 sections; got " + String(sectionCount));
  });

  test("includes the active streams section table", () => {

    // generateActiveStreamsSection puts a #streams-container with a tbody#streams-tbody and an empty-row placeholder. The status display populates this on
    // load. The tab must render the placeholder so the SSE handler has a target.
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.match(html, /id="streams-container"/);
    assert.match(html, /id="streams-tbody"/);
    assert.match(html, /No active streams/);
  });

  test("opens with the login alert's lines, above the active streams", () => {

    // The lines container is the tab's first element whatever the view holds, so the status display always has a target to write a change into, and a view
    // naming a service renders its lines inside it ahead of the streams.
    const view = renderLoginAlert([{ name: "Fios TV", tag: "fios" }]);
    const html = generateOverviewContent("http://localhost:5589", view);

    assert.ok(html.startsWith("<div id=\"login-alert-lines\">" + view.lines + "</div>"), "the tab opens with the view's lines");
    assert.ok(html.indexOf(view.lines) < html.indexOf("id=\"streams-container\""), "the lines sit above the active streams");
    assert.ok(generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT).startsWith("<div id=\"login-alert-lines\"></div>"),
      "an empty view leaves the container empty and first");
  });

  test("opens the Channel Login section with the paragraph on the login alert", () => {

    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);
    const paragraph = "<h3>Channel Login</h3>\n<p>When a service needs you to log in, PrismCast shows an alert at the top of every page and above the " +
      "Overview's streams. \nClick its Log in button to open that service in PrismCast's Chrome window.</p>";

    assert.ok(html.includes(paragraph), "the section's first paragraph says where the alert shows and what its Log in opens");
  });

  test("follows the Channel Login section's first paragraph with the one on saved logins and automatic login", () => {

    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);
    const first = html.indexOf("Click its Log in button to open that service in PrismCast's Chrome window.</p>");
    const next = html.indexOf("<p>", first);

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const paragraph = html.slice(next, html.indexOf("</p>", next)).replace(/\s+/g, " ");

    assert.ok(first > 0, "the section's first paragraph stands");
    assert.ok(paragraph.startsWith("<p>PrismCast can also log a service back in on its own"), "the paragraph after it is the automatic login's");

    for(const words of [ "Chrome's basic protection", "a backup or copy of that folder, a Docker volume", "off for every service",
      "until you turn on the service's <strong>Automatic login</strong> switch on the <a href=\"#channels/services\">Services tab</a>",
      "The note beside each switch sums up what PrismCast does for that service",
      "HBO Max, Cox, DirecTV, Disney+, Hulu, Paramount+, Sling TV and Xfinity", "tries again later when the service's login page was too slow to load",
      "makes no other until a login is confirmed", "automatic login ticks that box the way you do when you sign in", "leaves every other box on the form alone",
      "When HBO Max asks you to agree to its terms before you sign in", "automatic login agrees the way you do",
      "On Xfinity, automatic login also ticks Keep me signed in", "While automatic login is on for Disney+, Hulu, DirecTV or Xfinity",
      "third-party scripts included, can ask Chrome for that login without a prompt", "once nothing has streamed for five minutes",
      "Chrome does not fill their login pages on its own", "at once when the running Chrome started with any of them on", "stops its attempts at once",
      "until the quiet restart after it is off for all of them" ]) {

      assert.ok(paragraph.includes(words), "the paragraph says " + JSON.stringify(words));
    }

    assert.ok(!paragraph.includes("depends on PrismCast asking Chrome"), "the paragraph says what the prompt-free answers mean for the reader");

    for(const route of [ "config.json", "automaticLoginServices", "No setting on the Configuration tab turns it on", "import it there" ]) {

      assert.ok(!paragraph.includes(route), "the paragraph sends no one to " + JSON.stringify(route) + " to turn automatic login on");
    }
  });

  test("follows the Channel Login section's Dismiss sentence with the ones on a stopped row, a channel website's row and the link to a switch", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT).replace(/\s+/g, " ");

    assert.ok(html.includes("If you do not want to log in to a service the alert names, click its <strong>Dismiss</strong>. When automatic login stops at a step " +
      "it cannot complete, the alert says why, and a service's row offers <strong>Log in</strong> alone until a login is confirmed, while a channel website's " +
      "row keeps its <strong>Dismiss</strong>. A line that automatic login could handle while its switch is off links to that switch on the Services tab.</p>"),
    "the paragraph says a stopped service's row offers Log in alone, a channel website's row keeps its Dismiss, and a line links to a switch that is off");
  });

  test("follows the paragraph on a stopped automatic login with the one on signing in to a channel website through a TV provider", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT).replace(/\s+/g, " ");
    const after = html.indexOf("automatic login runs again the next time the login lapses.</p>");
    const next = html.indexOf("<p>", after);
    const paragraph = html.slice(next, html.indexOf("</p>", next) + "</p>".length);

    assert.ok(after > 0, "precondition: the paragraph on a stopped automatic login stands");
    assert.ok(paragraph.startsWith("<p>PrismCast can also sign you in to a channel website you watch through your TV provider, such as CNN.com or Food Network"),
      "the paragraph after it is the channel website's");

    for(const words of [ "whether for the first time or after its link lapses",
      "turn on the <strong>Automatic TV Everywhere login</strong> switch on Channel Website's row of the <a href=\"#channels/services\">Services tab</a>",
      "one switch covers every channel website", "About once a day, while nothing is playing, PrismCast checks the channel websites it has signed you in to",
      "signs you in again where a site has dropped its link", "Some sites cannot be checked this way", "only when a tune finds the site asking",
      "or fails when it has none to try", "tries to sign you in for the next tune", "To sign you in, PrismCast works in the background",
      "the only thing it ever types is your TV provider's name", "over your service in its list",
      "When a site asks whether one of your services is your TV provider, PrismCast answers yes for the service it is trying and no for any other.",
      "declines a cookie banner it recognizes", "waits briefly for anything else in the way to clear, and stops if it does not",
      "stops wherever the site's own page asks for a password or email", "chooses your Google account when Google shows only one",
      "where the site's row keeps its <strong>Dismiss</strong>", "PrismCast tries that site again on its own while nothing is playing: an hour later, then six " +
      "hours later, then once a day, and right away after you update PrismCast, until the site is linked or you log in to it yourself",
      "Fox One the same way once its own <strong>Automatic TV Everywhere login</strong> switch is on" ]) {

      assert.ok(paragraph.includes(words), "the paragraph says " + JSON.stringify(words));
    }
  });

  test("says that after Done the service's login is checked with a fresh read of its guide or its page", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT).replace(/\s+/g, " ");

    assert.ok(html.includes("After you click Done, PrismCast checks the service's login with a fresh read of its guide or its page and shows the result."),
      "the sentence after Done names the read of the guide and of the page");
    assert.ok(!html.includes("with a fresh guide read"), "and names no guide read alone");
  });

  test("interpolates the baseUrl into the playlist URL exactly once for the copy-target span", () => {

    // The Quick Start section uses #overview-playlist-url to mark the copy-to-clipboard target. The baseUrl appears literally in the rendered HTML.
    const baseUrl = "https://prismcast.example.test:5589";
    const html = generateOverviewContent(baseUrl, NO_LOGIN_ALERT);

    assert.match(html, /id="overview-playlist-url"/);
    assert.ok(html.includes(baseUrl + "/playlist"), "baseUrl + /playlist should appear verbatim");
    assert.ok(html.includes(baseUrl + "/hls/nbc/stream.m3u8"), "baseUrl + sample HLS URL should appear");
  });

  test("includes the Plex Integration block naming the configured HDHomeRun port", () => {

    // The Plex section tells the user the address to enter, so it renders the port the running configuration names. The row moves the port off its default, so a
    // section that printed a fixed port would name the wrong one.
    const original = CONFIG.hdhr.port;

    CONFIG.hdhr.port = 5104;

    try {

      const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

      assert.match(html, /<h3>Plex Integration<\/h3>/);
      assert.ok(html.includes("with port 5104 (e.g., <code>192.168.1.100:5104</code>)"), "the address the section gives names the configured HDHomeRun port");
    } finally {

      CONFIG.hdhr.port = original;
    }
  });

  test("includes the Tuning Speed section with the documented timing tiers", () => {

    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.match(html, /Tuning Speed/);
    assert.match(html, /Direct URL Channels/);
    assert.match(html, /Guide-Based Services/);
  });

  test("lists three or more services slow to initialize as an English list in the Tuning Speed notes", () => {

    // The slow services come from the provider registry, and the list form shows only with three or more of them, which the first assertion holds. The
    // expected list is built by hand, commas between the names and "and" before the last, so a join of every name with "and" fails it.
    const labels = getProviderModuleInfo().filter((p) => p.noDirectTuneOptimization).map((p) => escapeHtml(p.label)).sort();

    assert.ok(labels.length >= 3, "the registry names three or more services slow to initialize; got " + String(labels.length));

    const list = labels.slice(0, -1).join(", ") + ", and " + String(labels.at(-1));
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.ok(html.includes("Note: " + list + " players are slow to initialize"), "the note lists the slow services");
    assert.ok(html.includes(" " + list + " do not benefit from this optimization"), "the Subsequent Tunes sentence lists them the same way");
  });

  test("does not produce template-literal artifacts in the rendered HTML", () => {

    /* Sanity check for these rendering artifacts. The first assertion matches only the literal text "${undefined}" in the output...it does not catch an undefined
     * value joined with + or passed through join, which renders as the bare word "undefined". The second catches [object Object] from an object coerced into a
     * string.
     */
    const html = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });

  test("returns identical output for the same baseUrl input (deterministic)", () => {

    // Provider info lookup and label sorting should be deterministic for any given baseUrl.
    const a = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);
    const b = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);

    assert.equal(a, b, "two calls with the same input must produce byte-identical output");
  });
});

describe("generateHelpContent", () => {

  test("returns a non-empty HTML string with the documented top-level sections", () => {

    const html = generateHelpContent();

    assert.equal(typeof html, "string");
    assert.ok(html.length > 1000, "Help content should be substantial; got " + String(html.length));
    assert.match(html, /Updating PrismCast/);
    assert.match(html, /Backup and Migration/);
    assert.match(html, /Display and Resolution/);
    assert.match(html, /Platform Notes/);
    assert.match(html, /Troubleshooting/);
    assert.match(html, /Known Limitations/);
  });

  test("names the automatic login records in Backup and Migration's health.json sentence, and that a new machine starts without them", () => {

    const html = generateHelpContent();
    const section = html.slice(html.indexOf("<h3>Backup and Migration</h3>"), html.indexOf("<h3>Display and Resolution</h3>"));
    const sentence = section.slice(section.indexOf("The <code>health.json</code> file"), section.indexOf("</p>", section.indexOf("The <code>health.json</code> file")));

    assert.ok(sentence.includes("the records of automatic login attempts"), "the sentence names the records");
    assert.ok(sentence.includes("new machine starts without the automatic login records"), "and that a new machine starts without them");
  });

  test("includes a troubleshooting table with at least one row per documented problem", () => {

    // The troubleshooting matrix has 8+ rows. A floor of 5 keeps the assertion stable across edits while still catching a structural regression that drops the
    // table.
    const html = generateHelpContent();
    const tableMatch = html.match(/<table>[\s\S]*?<\/table>/g);

    assert.ok(tableMatch && (tableMatch.length >= 1), "should contain at least one HTML table");

    const rowCount = (html.match(/<tr>/g) ?? []).length;

    assert.ok(rowCount >= 5, "should have multiple troubleshooting rows; got " + String(rowCount));
  });

  test("the port-conflict row names the configured server port", () => {

    // The row moves the server port off its default, so a troubleshooting row that printed a fixed port would name a port the server does not use.
    const original = CONFIG.server.port;

    CONFIG.server.port = 5689;

    try {

      assert.ok(generateHelpContent().includes("<td>Another service using port 5689.</td>"), "the port-conflict cause names the configured server port");
    } finally {

      CONFIG.server.port = original;
    }
  });

  test("includes Homebrew, npm, and Docker upgrade command examples", () => {

    // The Updating PrismCast section documents an upgrade command for each install method. The literal command examples are part of the user-visible content.
    const html = generateHelpContent();

    assert.match(html, /brew upgrade prismcast/);
    assert.match(html, /npm install -g prismcast/);
    assert.match(html, /docker pull/);
  });

  test("does not produce template-literal artifacts", () => {

    const html = generateHelpContent();

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });
});

describe("generateApiReferenceContent", () => {

  test("returns HTML with every API category group", () => {

    // The API index groups its endpoints into named categories: Streaming, Playlist, Channels, Services, Profiles, Login, Management, Settings and
    // Diagnostics. We verify every category group's heading anchor is present so each category surfaces for users.
    const html = generateApiReferenceContent();
    const anchors = [ "api-streaming", "api-playlist", "api-channels", "api-services", "api-profiles", "api-auth", "api-management", "api-settings",
      "api-diagnostics" ];

    for(const id of anchors) {

      assert.ok(html.includes("id=\"" + id + "\""), "API section " + id + " heading missing");
    }
  });

  test("documents core HLS streaming endpoints", () => {

    // The Streaming section lists key HTTP routes. We confirm the documented endpoint URLs survive in the rendered HTML.
    const html = generateApiReferenceContent();

    assert.match(html, /GET \/hls\/:name\/stream\.m3u8/);
    assert.match(html, /GET \/play/);
    assert.match(html, /GET \/stream\/:name/);
  });

  test("includes the example health response JSON block", () => {

    // The Example: Health Check Response section embeds a literal JSON sample inside <pre>. The fields documented include browser, chrome, clients, etc.
    const html = generateApiReferenceContent();

    assert.match(html, /Example: Health Check Response/);
    assert.match(html, /<pre>\{/);
    assert.match(html, /"browser":/);
    assert.match(html, /"chrome":/);
  });

  test("documents what a settings save answers under changes and pending, and the login alert's dismissal", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateApiReferenceContent().replace(/\s+/g, " ");

    assert.ok(html.includes("<code>changes</code> lists the settings this save's reconcile applied live and applied to new streams, a retried value included, " +
      "and the settings this save held for a restart or that were refused;"), "the POST /config row says what changes lists");
    assert.ok(html.includes("<code>pending</code> lists every saved setting the running server has not taken.</td>"), "the POST /config row says what pending lists");
    assert.ok(html.includes("<td class=\"endpoint\"><code>POST /auth/dismiss</code></td> <td>Dismiss a service's login alert."),
      "the Login section documents the dismissal");
    assert.ok(html.includes("A service's row showing that automatic login stopped stays until a login is confirmed, because a dismissal leaves the stop in place, " +
      "while a channel website's row leaves at a dismissal and shows its stop again the next time the site needs a login.</td>"),
    "and what a dismissal does to a stopped service's row and to a channel website's");
  });

  test("documents the check after POST /auth/done as a fresh read of the service's guide or its page", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateApiReferenceContent().replace(/\s+/g, " ");

    assert.ok(html.includes("<td class=\"endpoint\"><code>POST /auth/done</code></td> <td>End login mode and close the login browser tab. PrismCast then " +
      "checks the service's login with a fresh read of its guide or its page and shows the result on the page.</td>"),
    "the row names the read of the guide and of the page");
    assert.ok(!html.includes("with a fresh guide read"), "and names no guide read alone");
  });

  test("documents every case in which a lineup refresh answers the cached lineup marked incomplete", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateApiReferenceContent().replace(/\s+/g, " ");

    assert.ok(html.includes("When a refresh's walk finds nothing, reads short of the whole lineup or fails, the background read it shares fails, the other page of the " +
      "service stays open past that wait, or PrismCast is shutting down, the refresh answers the cached lineup when there is one, with the response header " +
      "<code>X-PrismCast-Refresh: incomplete</code>."), "the channels row names the walk, the shared read, the held page's wait and the shutdown");
  });

  test("documents the answer for a service that needs a login and the header that marks it", () => {

    // A row's sentences are written across source lines the generator joins with newlines, so the reading collapses each run of whitespace before it looks.
    const html = generateApiReferenceContent().replace(/\s+/g, " ");

    assert.ok(html.includes("While a service is marked as needing a login, nothing is cached and no read of it is running, a read without " +
      "<code>refresh=true</code> answers an empty list at once without walking the guide, and a read that reaches the service's login page answers the same " +
      "way; each carries the response header <code>X-PrismCast-Login: needed</code>, which a refresh that answers the cached lineup carries beside " +
      "<code>X-PrismCast-Refresh: incomplete</code>. A service whose guide lists channels while signed out, " +
      "as Sling TV's does, is walked instead and answers the channels it read, with that header when the read finds it signed out.</td>"),
    "the channels row names each answer, the header that marks it, and the refresh that carries it beside the refresh header");
  });

  test("does not produce template-literal artifacts", () => {

    const html = generateApiReferenceContent();

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });

  test("returns identical output across calls (deterministic)", () => {

    // The provider slug list is sorted; output should be byte-identical.
    assert.equal(generateApiReferenceContent(), generateApiReferenceContent());
  });
});

describe("the page's words for the service list and channel sources", () => {

  // A string as the page reads it, its tags gone and its white space run together, so a row reads a sentence and not how the source breaks it.
  const words = (html: string): string => html.replace(/<[^>]+>/g, "").replace(/\s+/g, " ");

  test("the help ranks services on the Services tab and opens a channel's Sources, and names no filter or dropdown", () => {

    const overview = generateOverviewContent("http://localhost:5589", NO_LOGIN_ALERT);
    const channelWords = words(overview) + words(generateHelpContent());

    assert.ok(channelWords.includes("Optionally, go to the Services tab of the Channels tab and rank the streaming services you subscribe to. This controls which " +
      "channels Channels DVR sees in the playlist."));
    assert.ok(overview.includes("<a href=\"#channels/services\">Services tab</a>"), "the words link to the tab they name");
    assert.ok(channelWords.includes("Click the login icon next to the channel, then Log in beside the source you want."));
    assert.ok(channelWords.includes("A browser window will open with that source's page."));
    assert.ok(channelWords.includes("Some channels (Comedy Central, Fox, NBC, etc.) are available from several sources. Click a channel's Sources in the table to give " +
      "it an order of its own, switch a source off, or add a custom source. Otherwise it follows Your Services."));
    assert.ok(channelWords.includes("Rank the services you subscribe to on the Services tab. A channel appears in the playlist that Channels DVR imports when one of " +
      "its sources is on your list, so set this before adding the playlist source in the Quick Start. With no list saved, each channel tunes from its usual source and " +
      "does not fall back. You can also narrow a playlist with the ?service= query parameter on its URL."));

    // The filter's words are cut at their opening letter, which reads the upper and the lower case alike and keeps the repository's sweep of those words clean.
    for(const gone of [ "ervice filter", "ervice Filter", "service dropdown", "Service Variants" ]) {

      assert.equal(channelWords.includes(gone), false, "no word says " + gone);
    }
  });

  test("the API reference holds a row for every source route, and none for a route that is gone", () => {

    const api = generateApiReferenceContent();

    for(const route of [ "POST /config/service-order", "POST /config/automatic-ranking", "POST /config/service-anchors", "POST /config/automatic-login",
      "GET /config/services-panel", "PUT /config/channels/:key/sources", "GET /config/channels/:key/login-panel", "POST /config/channels/reset-sources",
      "POST /config/channels/restore-sources", "POST /config/channels/services-prompt-closed" ]) {

      assert.ok(api.includes("<td class=\"endpoint\"><code>" + route + "</code></td>"), "a row names " + route);
      assert.ok(api.includes("<a href=\"#api-services\"><code>" + route + "</code></a>"), "and the index links to it");
    }

    const text = words(api);

    assert.equal(text.split("Channel discovery, the service list, and channel source orders.").length - 1, 2, "the index and the section read alike");
    assert.ok(text.includes("?service= keeps the channels whose first source in your order is one of these services, ahead of any source PrismCast tries last " +
      "because it cannot play right now. On its own, it does not change which service a tune uses."));
    assert.ok(text.includes("?fallback=off tunes each listed channel from the first source in your order alone, with no fallback to another source, so a channel " +
      "whose first source cannot play fails at once with the reason. The playlist lists the same channels with or without it."));
    assert.ok(text.includes("?tag= keeps the channels with any of the listed tags, or leaves them out when each starts with -."));
    assert.ok(text.includes("Turn automatic ranking on or off for every channel that follows it. Body: { \"enabled\": true }. Refused until your service order is " +
      "saved. Returns a channel table patch of every row whose order moved."), "the switch's row says what it does and when it is refused");
    assert.ok(api.indexOf("<code>POST /config/automatic-ranking</code></td>") > api.indexOf("<code>POST /config/service-order</code></td>"),
      "the switch's row follows the list's");
    assert.ok(text.includes("Anchor a service, or release it, for every channel that holds no anchor of its own for its source there. Body: { \"anchored\": true, " +
      "\"service\": \"hulu\" }. An anchored service's sources keep the place your order gives them under automatic ranking. Refused until your service order is " +
      "saved. Returns a channel table patch of every row whose order moved."), "the anchor's row says what it does and when it is refused");
    assert.ok(api.indexOf("<code>POST /config/service-anchors</code></td>") > api.indexOf("<code>POST /config/automatic-ranking</code></td>"),
      "the anchor's row follows the switch's");
    assert.ok(api.includes("<td>Turn one service's automatic login on or off. Body: <code>{ \"enabled\": true, \"service\": \"hulu\" }</code>. The service is one " +
      "whose row on the Services tab shows an Automatic login or Automatic TV Everywhere login switch: a service PrismCast can log back in with the password Chrome " +
      "saved, Channel Website or Fox One. Off by default for every service. Returns the Services panel.</td>"), "the automatic login switch's row says what it does");

    // The automatic login switch's row and index link each sit between the anchor's and the channel sources route's.
    for(const [ form, place ] of [ [ (route: string): string => "<code>" + route + "</code></td>", "row" ],
      [ (route: string): string => "<a href=\"#api-services\"><code>" + route + "</code></a>", "index link" ] ] as const) {

      const at = api.indexOf(form("POST /config/automatic-login"));

      assert.ok((at > api.indexOf(form("POST /config/service-anchors"))) && (at < api.indexOf(form("PUT /config/channels/:key/sources"))),
        "the automatic login switch's " + place + " follows the anchor's");
    }

    const sourcesRow = "<td>Save a channel's whole source order, its switches, its anchors and its automatic-ranking choice. Body: <code>{ \"anchors\": " +
      "{ \"nbc\": true }, \"automaticRanking\": true, \"off\": [\"nbc-hulu\"], \"order\": [\"nbc-yttv\", \"nbc\"] }</code>. <code>anchors</code> maps a source " +
      "to <code>true</code> to keep it in the place the order gives it under automatic ranking, or to <code>false</code> to let the ranking move it, for each source " +
      "whose anchor differs from its service's on the Services tab, and replaces the channel's anchors of the sources your list holds. <code>automaticRanking</code> " +
      "is <code>true</code> or <code>false</code> for the channel's own choice, or <code>null</code> to follow the Services tab. A field the body leaves out keeps " +
      "what is stored.</td>";

    assert.ok(api.includes(sourcesRow), "the sources route's row names the anchors and the automatic-ranking choice, its example carrying each");
    assert.ok(text.includes("Save a channel. Body holds its identity fields, and optionally sources, order, off, anchors, automaticRanking, reset and remove."));
    assert.ok(text.includes("anchors maps a source to true or false as PUT /config/channels/:key/sources takes it."), "the save row points to the anchors' shape");
    assert.ok(text.includes("Clear every channel's own order, switches and anchors, so each follows the service list."), "the reset row names the anchors");
    assert.ok(text.includes("Restore the channel orders, switches and anchors a reset cleared. Body: { \"previous\": \"...\" }, the text the reset returned, " +
      "each channel's entry merging over its current one."), "and the restore row, its body the text the reset returned");
    assert.ok(text.includes("serviceWarning when the new channel's service isn't on your list."));
    assert.ok(text.includes("each channel's source order, switches and anchors as a JSON file download."), "the export names the orders and the anchors");
    assert.ok(text.includes("replacing all existing user channels, and their source orders when the file holds them."), "and the import");

    for(const gone of [ "/config/channels/:key/service<", "ervice filter", "service selection", "active filter" ]) {

      assert.equal(api.includes(gone), false, "no row says " + gone);
    }
  });

  test("the backup panel says what a download holds and what an import replaces", () => {

    const backup = words(generateConfigContent());

    assert.ok(backup.includes("Download your channel definitions as a JSON file. This includes the channels you added, your changes to predefined channels, and each " +
      "channel's source order, switches and anchors."));
    assert.ok(backup.includes("Import channel definitions from a previously saved file. This will replace all existing user channels, and their source orders when the " +
      "file holds them."));
  });
});

describe("generateChannelsTabContent", () => {

  test("returns HTML with both subtab panels", () => {

    // The tab's subtabs are 'channels' (default active) and 'custom-profiles'. Each subtab panel and its subtab bar button render unconditionally on every page.
    const html = generateChannelsTabContent();

    assert.match(html, /class="channels-subtab-bar"/);
    assert.match(html, /data-channels-subtab="channels"/);
    assert.match(html, /data-channels-subtab="custom-profiles"/);
    assert.match(html, /id="channels-subtab-channels"/);
    assert.match(html, /id="channels-subtab-custom-profiles"/);
  });

  test("includes the test modal for profile testing", () => {

    // Profile test flow uses a separate modal showing live page testing controls. checkSelectors and endProfileTest are wired here.
    const html = generateChannelsTabContent();

    assert.match(html, /id="test-modal"[^>]*aria-labelledby="test-modal-title"/, "the modal is a dialog its title names");
    assert.match(html, /<h3 id="test-modal-title">Profile Test<\/h3>/);
    assert.match(html, /data-click-action="check-selectors"/);
    assert.match(html, /data-click-action="end-profile-test"/);
  });

  test("does not produce template-literal artifacts", () => {

    const html = generateChannelsTabContent();

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });
});

describe("generateLogsContent", () => {

  test("returns HTML with the log viewer container and level filter radio group", () => {

    // The Logs tab has a #log-container that the page's log viewer populates and a radio group labelled Level: that filters by severity: All, which asks for no
    // level, then each level the logs route filters on, All checked as the page is served, each radio's change running the level's action.
    const html = generateLogsContent();
    const group = /<div id="log-level"[^>]* role="radiogroup" aria-labelledby="([^"]+)">([\s\S]*?)<\/div>/.exec(html);
    const radios = Array.from((group?.[2] ?? "").matchAll(/<input type="radio"[^>]*>/g), ([radio]) => radio);

    assert.match(html, /id="log-container"/);
    assert.match(html, /class="log-viewer"/);
    assert.ok(group, "the level filter is a radio group");
    assert.match(html, new RegExp("id=\"" + (group[1] ?? "") + "\"[^>]*>Level:<"), "labelled Level:");
    assert.deepEqual(radios.map((radio) => /value="([^"]*)"/.exec(radio)?.[1]), [ "", "error", "warn", "info" ], "of All and each level");
    assert.deepEqual(radios.map((radio) => / checked\b/.test(radio)), [ true, false, false, false ], "with All checked");
    assert.ok(radios.every((radio) => radio.includes("data-change-action=\"" + ACTIONS.logLevelChange + "\"")), "each carrying the level's change action");
  });

  test("does not produce template-literal artifacts", () => {

    const html = generateLogsContent();

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });
});

describe("generateConfigContent", () => {

  test("returns HTML with a subtab bar including Backup", () => {

    // The Configuration tab has Settings + Advanced + Backup as subtabs. Settings is default active. The Backup subtab is appended unconditionally after the
    // dynamic tab list.
    const html = generateConfigContent();

    assert.match(html, /class="subtab-bar"/);
    assert.match(html, /data-subtab="backup"/, "Backup subtab button should always render");
  });

  test("includes the settings form with the save and reset buttons", () => {

    // The settings form wraps the settings + advanced subtabs, and this row checks that the form renders with its Save and Reset All to Defaults buttons. The
    // Save button's label in each mode is the next row's.
    const html = generateConfigContent();

    assert.match(html, /id="settings-form"/);
    assert.match(html, /id="save-btn"/);
    assert.match(html, /data-click-action="reset-all-to-defaults"/);
  });

  test("labels the Save button Save Settings with the service flag set and unset", () => {

    // The label promises no restart, because each field's badge says when a save of it takes effect, so the service flag must not change it. Rendering with
    // the flag set and with it unset, restoring it after, holds the one label whatever the flag says.
    for(const service of [ "1", undefined ]) {

      assert.match(renderConfigContentWithService(service), /<button type="submit" class="btn btn-primary" id="save-btn">Save Settings<\/button>/,
        "the Save button reads Save Settings with PRISMCAST_SERVICE " + (service ?? "unset"));
    }
  });

  test("renders the one import note on the Backup panel with the service flag set and unset", () => {

    // An import applies each setting as a save would, so the note names only the settings that wait for a restart, in the restart badge's words, whatever
    // the mode.
    const note = "<p>Import a previously saved settings file. Imported settings apply when the import completes, except those marked Restart, which take " +
      "effect after PrismCast restarts.</p>";

    for(const service of [ "1", undefined ]) {

      assert.ok(renderConfigContentWithService(service).includes(note), "the import note reads the one string with PRISMCAST_SERVICE " + (service ?? "unset"));
    }
  });

  test("includes the Backup subtab panel with download/import controls", () => {

    // generateBackupPanel renders the backup section including download Settings/Channels and import buttons.
    const html = generateConfigContent();

    assert.match(html, /id="subtab-backup"/);
    assert.match(html, /data-click-action="export-config"/);
    assert.match(html, /data-click-action="export-channels"/);
    assert.match(html, /id="import-settings-file"/);
    assert.match(html, /id="import-channels-file"/);
  });

  test("does not produce template-literal artifacts", () => {

    const html = generateConfigContent();

    assert.doesNotMatch(html, /\$\{undefined\}/);
    assert.doesNotMatch(html, /\[object Object\]/);
  });

  test("resolves the environment overrides once and hands the same map to both subtab generators", () => {

    /* The render root reads getEnvOverrides() a single time and passes the result down, so a variable set for a settings-tab field and one set for an
     * advanced-section field both have to surface from one call. Setting one of each and finding both disabled fields with their badges, inside their own
     * subtab panels, is what distinguishes a map that travelled from a root that quietly handed a generator nothing.
     */
    const originalAdvanced = process.env["HLS_MAX_SEGMENTS"];
    const originalPort = process.env["PORT"];

    process.env["HLS_MAX_SEGMENTS"] = "42";
    process.env["PORT"] = "8080";

    try {

      const html = generateConfigContent();
      const settingsPanel = html.slice(html.indexOf("id=\"subtab-settings\""), html.indexOf("id=\"subtab-advanced\""));
      const advancedPanel = html.slice(html.indexOf("id=\"subtab-advanced\""));

      assert.match(html, /class="warning-title">Environment Variable Overrides/, "the override banner renders from the one resolved map");
      assert.match(settingsPanel, /id="server-port"[^>]*disabled/, "the settings subtab renders its overridden field disabled");
      assert.match(settingsPanel, /<code>PORT=8080<\/code>/, "the settings subtab renders the badge for its overridden field");
      assert.match(advancedPanel, /id="hls-maxSegments"[^>]*disabled/, "the advanced subtab renders its overridden field disabled");
      assert.match(advancedPanel, /<code>HLS_MAX_SEGMENTS=42<\/code>/, "the advanced subtab renders the badge for its overridden field");
    } finally {

      for(const [ name, value ] of [ [ "HLS_MAX_SEGMENTS", originalAdvanced ], [ "PORT", originalPort ] ] as const) {

        if(value === undefined) {

          Reflect.deleteProperty(process.env, name);

          continue;
        }

        process.env[name] = value;
      }
    }
  });

  test("opens settings-form correctly with closing form tag (balanced)", () => {

    // Crude balance check: the form must have a closing tag. If a refactor accidentally drops it, every input below would be parented to the wrong ancestor.
    const html = generateConfigContent();
    const opens = (html.match(/<form\b/g) ?? []).length;
    const closes = (html.match(/<\/form>/g) ?? []).length;

    assert.equal(opens, closes, "form tag balance (opens=" + String(opens) + ", closes=" + String(closes) + ")");
  });
});
