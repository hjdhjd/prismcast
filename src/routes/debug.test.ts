/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * debug.test.ts: Unit tests for the debug logging endpoint in debug.ts. setupDebugEndpoint registers GET /debug (renders the category management page) and
 * POST /debug (applies a new filter pattern and persists it). The page builder is a deterministic HTML generator over DEBUG_CATEGORIES; the POST handler
 * mutates the runtime filter via initDebugFilter and persists through the validated save, whose reconcile commits the pattern to CONFIG and the loaded
 * snapshot. Tests run against an Express server with a temp data directory so the save has a concrete file to write, and each POST row re-initializes CONFIG
 * and the loaded snapshot to the defaults through an in-memory store, so the pattern a row asserts reached CONFIG through the reconcile. The HTML structure is
 * verified by checking for the documented sections and section headers, and a page module snapshot that cannot load by the 500 the request pipeline answers. A
 * save the validation refuses is covered in test/e2e/routes/debug-filter.test.ts; a save a handler partly refuses and a save whose write fails are covered here.
 */
import { CONFIG, getLoadedConfiguration, initializeConfiguration } from "../config/index.ts";
import { DEBUG_CATEGORIES, LOG, initDebugFilter } from "../utils/index.ts";
import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { chmod, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import type { AddressInfo } from "node:net";
import type { ChangeRejection } from "../config/reactivity.ts";
import type { ConfigStore } from "../config/index.ts";
import { SEEDED_DEVICE_ID } from "../config/index.helpers.ts";
import type { Server } from "node:http";
import assert from "node:assert/strict";
import { closeServer } from "../testing.helpers.ts";
import express from "express";
import { initializeDataDir } from "../config/paths.ts";
import { installRequestPipeline } from "./requestPipeline.ts";
import os from "node:os";
import path from "node:path";
import { registerConfigChangeHandler } from "../config/reactivity.ts";
import { setStaticRoot } from "./static.ts";
import { setupDebugEndpoint } from "./debug.ts";

function makeServer(): Promise<{ port: number; server: Server }> {

  const app = express();

  // The POST handler reads req.body, which the page posts as a form, so the routes take requests through the production request pipeline, whose urlencoded
  // parser reads that form.
  installRequestPipeline(app, setupDebugEndpoint);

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
let tempDataDir = "";
const ORIGINAL_DEBUG_FILTER = CONFIG.logging.debugFilter;

// A store that reads a file holding only a valid DeviceID, which re-initializes CONFIG and the loaded snapshot to the defaults with nothing for the boot to
// correct. Only the boot reads through it; the route saves through the real file store in the temp data directory.
const emptyStore: ConfigStore = {

  mutateConfigThen: async (): Promise<never> => {

    throw new Error("The empty store takes no writes.");
  },
  readConfig: async () => ({ config: { hdhr: { deviceId: SEEDED_DEVICE_ID } }, parseError: false, readError: false })
};

/**
 * Reads the debug filter the configuration file in the temp data directory holds.
 * @returns The persisted pattern, or undefined when the file holds none.
 */
async function readPersistedFilter(): Promise<unknown> {

  const persisted = JSON.parse(await readFile(path.join(tempDataDir, "config.json"), "utf8")) as { logging?: { debugFilter?: unknown } };

  return persisted.logging?.debugFilter;
}

function urlFor(p: string): string {

  return "http://127.0.0.1:" + String(sharedPort) + p;
}

before(async () => {

  // The POST handler persists through the validated save, which needs a data directory and a config.json file to exist. We seed a minimal empty JSON object so
  // the configStore can read-modify-write it without complaining about missing/corrupt content.
  tempDataDir = await mkdtemp(path.join(os.tmpdir(), "prismcast-debug-test-"));
  initializeDataDir(tempDataDir);
  await writeFile(path.join(tempDataDir, "config.json"), "{}\n");

  const created = await makeServer();

  sharedServer = created.server;
  sharedPort = created.port;
});

after(async () => {

  await closeServer(sharedServer);
  await rm(tempDataDir, { force: true, recursive: true });

  // Restore the runtime filter, CONFIG, and the loaded snapshot so other test files see the original.
  initDebugFilter(ORIGINAL_DEBUG_FILTER);
  await initializeConfiguration(undefined, emptyStore);
});

describe("setupDebugEndpoint - GET /debug (HTML page render)", () => {

  test("returns 200 with text/html content type", async () => {

    const res = await fetch(urlFor("/debug"));

    assert.equal(res.status, 200);
    assert.match(res.headers.get("content-type") ?? "", /text\/html/);

    // Drain the body so the connection can release.
    await res.text();
  });

  test("sends Cache-Control: no-cache, so the page revalidates on every load", async () => {

    // A page module's address moves with its bytes, so a page a browser kept would name addresses the server has stopped serving.
    const res = await fetch(urlFor("/debug"));

    await res.text();
    assert.equal(res.headers.get("cache-control"), "no-cache");
  });

  test("page body is a complete HTML document with the documented title", async () => {

    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /^<!DOCTYPE html>/, "should start with DOCTYPE");
    assert.match(body, /<title>Debug Logging<\/title>/, "should render the page title");
    assert.match(body, /<\/html>$/, "should close the html element");
  });

  test("renders the page header and intro paragraph", async () => {

    // Locks the documented hero copy.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /<h1>Debug Logging<\/h1>/);
    assert.match(body, /Select categories to enable debug output/);
  });

  test("renders the action buttons (Apply, Select All, Deselect All)", async () => {

    // serializeAttrs emits attributes in insertion order, so we slice the button tag by label and check the data-debug-action attribute independently rather
    // than asserting a positional layout (which would couple the test to insertion order).
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    for(const [ label, action ] of [ [ "Apply", "apply" ], [ "Select All", "select-all" ], [ "Deselect All", "deselect-all" ] ] as const) {

      const tagMatch = new RegExp("<button [^>]*>" + label + "</button>").exec(body);

      assert.ok(tagMatch, label + " button is rendered");
      assert.match(tagMatch[0], new RegExp("data-debug-action=\"" + action + "\""), label + " button carries data-debug-action=\"" + action + "\"");
    }
  });

  test("renders the raw pattern input field", async () => {

    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /<input type="text" id="raw-pattern"/);
    assert.match(body, /placeholder="e\.g\. \*,-streaming:ffmpeg or tuning:hulu,recovery"/);
  });

  test("renders the hidden form for POST submission", async () => {

    // The Apply button submits a hidden form that posts the pattern field.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /<form id="debug-form" method="POST" action="\/debug"/);
    assert.match(body, /<input type="hidden" id="debug-form-pattern" name="pattern"/);
  });

  test("renders the category sections container", async () => {

    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /<div class="debug-pane">/);
    // The pane should hold at least one section card based on DEBUG_CATEGORIES content.
    assert.match(body, /<section class="debug-section">/);
  });

  test("the head names the page's entry after a preload link for each module of its graph, and the page carries no inline script", async () => {

    /* The page's script is the page module src/webui/debug.ts, its entry, which the head names in one render-blocking module tag under the static route's current
     * token, after a modulepreload link for each module the entry reaches, the entry first, so a first visit fetches the whole graph at once. The row points the
     * static route at a compiled tree of its own, an entry importing modules, one of which imports a shared file, and puts the default back for the rows after
     * it.
     */
    const compiled = path.join(tempDataDir, "compiled");
    const files: [ string, string ][] = [

      [ "webui/debug.js", "import { dom } from \"./kit/dom.js\";\nimport { theme } from \"./kit/theme.js\";\nexport const pageController = new AbortController();\n" ],
      [ "webui/kit/dom.js", "export const dom = 1;\n" ],
      [ "webui/kit/theme.js", "import { shared } from \"../../routes/theme.shared.js\";\nexport const theme = shared;\n" ],
      [ "routes/theme.shared.js", "export const shared = 1;\n" ]
    ];

    await Promise.all(files.map(async ([ file, text ]) => {

      await mkdir(path.dirname(path.join(compiled, file)), { recursive: true });
      await writeFile(path.join(compiled, file), text);
    }));

    setStaticRoot(compiled);

    try {

      const body = await (await fetch(urlFor("/debug"))).text();
      const [ head = "", content = "" ] = body.split("<body>");
      const tags = head.match(/<script\b[^>]*>/g) ?? [];
      const links = Array.from(head.matchAll(/<link href="\/static\/[0-9a-f]{16}\/([^"]+)" rel="modulepreload">/g), ([ , file = "" ]) => file);
      const [tag = ""] = tags;

      assert.equal(tags.length, 1, "the head carries one script tag: " + tags.join(" "));
      assert.match(tag, /^<script blocking="render" src="\/static\/[0-9a-f]{16}\/webui\/debug\.js" type="module">$/, "the tag is the entry's render-blocking module");
      assert.ok(head.includes(tag + "</script>"), "the tag carries no inline body");
      assert.deepEqual(links, [ "webui/debug.js", "webui/kit/dom.js", "webui/kit/theme.js", "routes/theme.shared.js" ], "a preload link names each module");
      assert.ok(head.lastIndexOf("modulepreload") < head.indexOf(tag), "the links stand ahead of the entry's tag");
      assert.doesNotMatch(content, /<script\b/, "the body carries no script");
    } finally {

      setStaticRoot();
    }
  });

  test("answers 500 through the request pipeline's error handling when the page modules cannot be read, leaving the page no module address to name",
    async (t) => {

      // The static route holds its root and snapshot for the whole process, so the row points it at a missing tree to fail the load and puts the default back
      // for the rows after it.
      const error = t.mock.method(LOG, "error", () => undefined);
      const missing = path.join(tempDataDir, "missing");

      setStaticRoot(missing);

      try {

        const res = await fetch(urlFor("/debug"));

        assert.deepEqual([ res.status, await res.text() ], [ 500, "Internal server error." ], "the request error handler answers with its sentence");
      } finally {

        setStaticRoot();
      }

      assert.deepEqual(error.mock.calls.map((call) => call.arguments), [[ "A %s request to %s failed with an unhandled error: %s.", "GET", "/debug",
        "The page modules under " + missing + " could not be read" ]], "the failure is logged once, naming the tree the load could not read");
    });

  test("includes theme styles in the rendered page", async () => {

    // generatePageWrapper composes theme + page styles. We verify a known token is present.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /--surface-page:/, "should include the theme variable declarations");
  });

  test("every row in the pane contains exactly one input, one label, and one description span", async () => {

    // Structural rule: the row template emits a 1:1:1:1 shape - one wrapper div, one checkbox, one label, one description span - for every variant. This
    // is what lets the named-track grid slot each variant's cells into their tracks and land every row's description in the shared [desc] column. If the
    // renderer ever drifts (e.g., header rows stop emitting an empty desc span), the counts diverge and this test fails before the visual misalignment can ship.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();
    const paneMatch = (/<div class="debug-pane">([\s\S]*?)<form id="debug-form"/).exec(body);
    const pane = paneMatch?.[1] ?? "";

    assert.ok(pane.length > 0, "should find the debug-pane container");

    const rowOpenings = (pane.match(/<div class="debug-row\b/g) ?? []).length;
    const checkboxes = (pane.match(/<input type="checkbox"/g) ?? []).length;
    const labels = (pane.match(/<label for="/g) ?? []).length;
    const descs = (pane.match(/<span class="debug-row__desc"/g) ?? []).length;

    assert.ok(rowOpenings > 10, "there should be many rows (sanity check)");
    assert.equal(checkboxes, rowOpenings, "each row should have exactly one checkbox");
    assert.equal(labels, rowOpenings, "each row should have exactly one label");
    assert.equal(descs, rowOpenings, "each row should have exactly one description span");
  });

  test("namespaceless categories render with --standalone; namespaced categories do not", async () => {

    // Variant slotting is what makes alignment work. Standalones must carry the --standalone modifier so the CSS places their cells in the header tracks
    // (label spanning [checkbox]/[desc], description still in [desc]); grouped leaves must NOT carry it so they sit in the default leaf tracks. Drive the
    // expectation directly off DEBUG_CATEGORIES so the test grows with the registry rather than capturing today's list.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    for(const cat of DEBUG_CATEGORIES) {

      const isStandalone = !cat.category.includes(":");
      const escapedCategory = cat.category.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      const standaloneRegex = new RegExp("<div class=\"debug-row debug-row--standalone\">[\\s\\S]{0,500}?id=\"cat-" + escapedCategory + "\"");
      const leafRegex = new RegExp("<div class=\"debug-row\">[\\s\\S]{0,500}?id=\"cat-" + escapedCategory + "\"");

      if(isStandalone) {

        assert.match(body, standaloneRegex, "namespaceless category '" + cat.category + "' should be in a --standalone row");
      } else {

        assert.match(body, leafRegex, "namespaced category '" + cat.category + "' should be in a default leaf row");
      }
    }
  });

  test("CSS owns the named-track grid on .debug-section and rows inherit via subgrid", async () => {

    // The CSS the layout depends on: the section is the grid container that declares the named column tracks the cell rules place into, and every .debug-row
    // inherits those tracks via "grid-template-columns: subgrid". This is the single source of truth for column geometry; if either side is missing the
    // layout falls back to per-row "auto" sizing and descriptions drift across variants.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();

    assert.match(body, /\.debug-section\b[^}]*grid-template-columns:[^}]*\[indent\][^}]*\[checkbox\][^}]*\[label\][^}]*\[desc\][^}]*\}/);
    assert.match(body, /\.debug-row\b[^}]*grid-template-columns:\s*subgrid/);
  });

  test("checkboxes carry no inline onchange handlers (change events flow through the delegated listener)", async () => {

    // A single delegated change listener on .debug-pane handles every checkbox; the rendered HTML must not embed inline onchange handlers (which would
    // duplicate the dispatch logic into the markup and put a function name in the markup that the script must match).
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();
    const checkboxTags = body.match(/<input type="checkbox"[^>]*>/g) ?? [];

    assert.ok(checkboxTags.length > 10, "there should be many checkboxes (sanity check)");

    for(const tag of checkboxTags) {

      assert.ok(!tag.includes("onchange="), "checkbox should not carry inline onchange: " + tag);
    }
  });

  test("action buttons carry no inline onclick handlers (clicks flow through the delegated listener)", async () => {

    // The action-bar buttons declare their intent via data-debug-action and the delegated click listener on .debug-actions reads it. The rendered HTML must
    // not embed inline onclick handlers, which would tie the markup to the names of global functions in the script.
    const res = await fetch(urlFor("/debug"));
    const body = await res.text();
    const buttonTags = body.match(/<button[^>]*>/g) ?? [];

    assert.ok(buttonTags.length >= 3, "should render at least the three action buttons");

    for(const tag of buttonTags) {

      assert.ok(!tag.includes("onclick="), "button should not carry inline onclick: " + tag);
      assert.ok(tag.includes("data-debug-action="), "button should declare its action via data-debug-action: " + tag);
    }
  });
});

describe("setupDebugEndpoint - POST /debug (filter persistence)", () => {

  beforeEach(async () => {

    // Reset the file, the runtime filter, CONFIG, and the loaded snapshot before each test so prior pattern state doesn't leak through. The runtime filter is
    // cleared first, because the boot measures whether a launch source owns the filter from it.
    await writeFile(path.join(tempDataDir, "config.json"), "{}\n");
    initDebugFilter("");
    await initializeConfiguration(undefined, emptyStore);
  });

  afterEach(() => {

    // Restore between tests for safety. The after() hook does the final restore.
    initDebugFilter("");
  });

  test("redirects (HTTP 303 See Other) to /debug after applying a pattern", async () => {

    // The handler responds with res.redirect(303, "/debug"). We disable redirect following so we can verify the 303 status directly.
    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "tuning:hulu" }),
      method: "POST",
      redirect: "manual"
    });

    assert.equal(res.status, 303);
    assert.equal(res.headers.get("location"), "/debug");
    await res.text();
  });

  test("saves the normalized pattern, and the reconcile commits it to CONFIG and the loaded snapshot", async () => {

    // Boundary: initDebugFilter normalizes "tuning:hulu, recovery" to "tuning:hulu,recovery". The handler saves the canonical form, and the save's reconcile
    // commits it to CONFIG and records it as the loaded snapshot.
    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "tuning:hulu, recovery" }),
      method: "POST",
      redirect: "manual"
    });

    await res.text();

    assert.equal(await readPersistedFilter(), "tuning:hulu,recovery", "the file holds the normalized form");
    assert.equal(CONFIG.logging.debugFilter, "tuning:hulu,recovery", "in-memory CONFIG should hold the normalized form");
    assert.equal(getLoadedConfiguration().logging.debugFilter, "tuning:hulu,recovery", "the loaded snapshot follows the save");
  });

  test("reads a form-encoded body as it reads the same members sent as JSON", async () => {

    // The page posts its form urlencoded, so the object the urlencoded parser builds must reach the body reader and the save as the parsed JSON object does.
    const members = { pattern: "tuning:hulu" };
    const answer = async (init: RequestInit): Promise<[ number, unknown ]> => {

      await writeFile(path.join(tempDataDir, "config.json"), "{}\n");

      const res = await fetch(urlFor("/debug"), { ...init, method: "POST", redirect: "manual" });

      await res.text();

      return [ res.status, await readPersistedFilter() ];
    };
    const form = await answer({ body: new URLSearchParams(members) });
    const json = await answer({ body: JSON.stringify(members), headers: { "content-type": "application/json" } });

    assert.deepEqual(form, [ 303, "tuning:hulu" ], "the form body redirects and saves the pattern");
    assert.deepEqual(json, form, "the JSON body answers as the form body does");
  });

  test("logs the save's outcome at info, because the redirect carries no response body", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "tuning:hulu" }),
      method: "POST",
      redirect: "manual"
    });

    await res.text();

    assert.equal(info.mock.calls.filter((call) => call.arguments[0] === "Configuration saved. 1 setting applied live.").length, 1,
      "the outcome of the save is logged once");
  });

  test("logs each change a handler refused at warn with its path and reason, the outcome sentence staying at info", async (t) => {

    /* A hand edit leaves a live playback value in the file, so the debug save picks it up beside the filter, and the handler this row registers refuses it. No
     * other row changes the playback category, so the handler, registered once for this file's process, is never dispatched again.
     */
    const reason = "The playback setting cannot be applied.";

    registerConfigChangeHandler("playback.", async (changes): Promise<readonly ChangeRejection[]> => changes.map((change) => ({ path: change.path, reason })));
    await writeFile(path.join(tempDataDir, "config.json"), JSON.stringify({ playback: { stallThreshold: 0.2 } }) + "\n");

    const info = t.mock.method(LOG, "info", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);

    await (await fetch(urlFor("/debug"), { body: new URLSearchParams({ pattern: "tuning:hulu" }), method: "POST", redirect: "manual" })).text();

    const refusals = warn.mock.calls.filter((call) => call.arguments[0] === "A configuration handler refused %s in the debug filter save (%s).");

    assert.deepEqual(refusals.map((call) => call.arguments.slice(1)), [[ "playback.stallThreshold", reason ]], "one warning per refusal, carrying its path and reason");
    assert.equal(info.mock.calls.filter((call) => call.arguments[0] === "Configuration saved, but 1 change was rejected: " + reason).length, 1,
      "the outcome sentence is logged at info");
  });

  test("logs a save that fails for a reason other than a refusal at error, as the fault it is", async (t) => {

    // A data directory the process cannot write to fails the store's write itself, which is neither a store refusal nor a validation refusal.
    const error = t.mock.method(LOG, "error", () => undefined);
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const NOT_PERSISTED = "The debug filter is applied but was not persisted: %s.";

    await chmod(tempDataDir, 0o555);

    try {

      await (await fetch(urlFor("/debug"), { body: new URLSearchParams({ pattern: "tuning:hulu" }), method: "POST", redirect: "manual" })).text();
    } finally {

      await chmod(tempDataDir, 0o755);
    }

    const faults = error.mock.calls.filter((call) => call.arguments[0] === NOT_PERSISTED);

    assert.equal(faults.length, 1, "the fault is logged once at error");
    assert.match(String(faults[0]?.arguments[1]), /EACCES/, "the log carries the formatted write error");
    assert.equal(warn.mock.calls.filter((call) => call.arguments[0] === NOT_PERSISTED).length, 0, "the fault is not logged at warn");
  });

  test("accepts an empty pattern (clears the filter)", async () => {

    // Boundary: a POST whose pattern field is empty, as the page's hidden input posts it when nothing is selected, sets the filter to "" (empty). A pattern is
    // saved first, so clearing it is a change the save has to commit.
    await (await fetch(urlFor("/debug"), { body: new URLSearchParams({ pattern: "tuning:hulu" }), method: "POST", redirect: "manual" })).text();

    assert.equal(CONFIG.logging.debugFilter, "tuning:hulu", "precondition: a pattern is committed");

    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "" }),
      method: "POST",
      redirect: "manual"
    });

    assert.equal(res.status, 303);
    await res.text();
    assert.equal(CONFIG.logging.debugFilter, "");
  });

  test("trims surrounding whitespace from the pattern", async () => {

    // Boundary: the handler calls .trim() on the body field before passing to initDebugFilter.
    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "   tuning:hulu   " }),
      method: "POST",
      redirect: "manual"
    });

    await res.text();
    assert.equal(CONFIG.logging.debugFilter, "tuning:hulu");
  });

  test("accepts the wildcard pattern", async () => {

    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "*" }),
      method: "POST",
      redirect: "manual"
    });

    assert.equal(res.status, 303);
    await res.text();
    assert.equal(CONFIG.logging.debugFilter, "*");
  });

  test("accepts an exclusion pattern (e.g., '*,-streaming:ffmpeg')", async () => {

    // Boundary: the canonical form preserves negation and the wildcard. We lock the round-trip.
    const res = await fetch(urlFor("/debug"), {

      body: new URLSearchParams({ pattern: "*,-streaming:ffmpeg" }),
      method: "POST",
      redirect: "manual"
    });

    assert.equal(res.status, 303);
    await res.text();
    assert.equal(CONFIG.logging.debugFilter, "*,-streaming:ffmpeg");
  });
});
