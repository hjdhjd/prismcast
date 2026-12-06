/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * importExport.test.ts: Tests for the channel import/export endpoints. Coverage focuses on the validation surface (M3U body presence, conflict-mode literals,
 * imported-channels validation) and the export response headers; the channel-replacement and conflict-detection paths delegate to validateImportedChannels and
 * mutateChannels which are tested in their own files.
 */

import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { initializeUserChannels, mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import assert from "node:assert/strict";
import { getUserChannels } from "../../../../config/channels/userChannels.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerImportExportRoutes } from "./importExport.ts";

interface CapturedRoute {

  handler: RequestHandler;
  method: "delete" | "get" | "patch" | "post" | "put";
  path: string;
}

function makeMockApp(): { app: Express; routes: CapturedRoute[] } {

  const routes: CapturedRoute[] = [];

  function capture(method: CapturedRoute["method"]) {

    return (routePath: string, handler: RequestHandler): unknown => {

      routes.push({ handler, method, path: routePath });

      return undefined;
    };
  }

  const app = {

    delete: capture("delete"),
    get: capture("get"),
    patch: capture("patch"),
    post: capture("post"),
    put: capture("put")
  } as unknown as Express;

  return { app, routes };
}

function findRoute(routes: CapturedRoute[], method: CapturedRoute["method"], routePath: string): RequestHandler {

  const route = routes.find((r) => (r.method === method) && (r.path === routePath));

  assert.ok(route, "no route registered for " + method + " " + routePath);

  return route.handler;
}

describe("registerImportExportRoutes", () => {

  test("registers export, import, and import-m3u endpoints", () => {

    const { app, routes } = makeMockApp();

    registerImportExportRoutes(app);

    assert.ok(routes.find((r) => (r.method === "get") && (r.path === "/config/channels/export")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/import")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/import-m3u")));
  });
});

describe("GET /config/channels/export", () => {

  let dir: string;
  let exporter: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-export-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerImportExportRoutes(app);

    exporter = findRoute(routes, "get", "/config/channels/export");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("sets the Content-Type header to application/json", () => {

    const { req, res, setHeader } = makeReqRes();

    void exporter(req, res, () => undefined);

    const headerCalls = setHeader.mock.calls.map((c) => c.arguments);
    const contentType = headerCalls.find((args) => args[0] === "Content-Type");

    assert.ok(contentType, "Content-Type header set");
    assert.equal(contentType[1], "application/json");
  });

  test("sets the Content-Disposition header to attachment", () => {

    const { req, res, setHeader } = makeReqRes();

    void exporter(req, res, () => undefined);

    const headerCalls = setHeader.mock.calls.map((c) => c.arguments);
    const disposition = headerCalls.find((args) => args[0] === "Content-Disposition");

    assert.ok(disposition, "Content-Disposition header set");
    assert.match(disposition[1] as string, /attachment/);
    assert.match(disposition[1] as string, /\.json/);
  });

  test("emits a JSON-serialized body via res.send", () => {

    const { req, res, send } = makeReqRes();

    void exporter(req, res, () => undefined);

    assert.equal(send.mock.callCount(), 1, "send must be called once");

    const body = send.mock.calls[0]?.arguments[0] as string;

    // The body is JSON; on an empty user-channels store it should still parse into an empty object.
    const parsed = JSON.parse(body) as Record<string, unknown>;

    assert.equal(typeof parsed, "object");
  });
});

describe("POST /config/channels/import", () => {

  let dir: string;
  let importer: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-import-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerImportExportRoutes(app);

    importer = findRoute(routes, "post", "/config/channels/import");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when validation fails (e.g., missing required fields)", async () => {

    // The validator requires name and url as strings on every entry. An entry missing both fails validation.
    const { json, req, res, status } = makeReqRes({ body: { foo: { /* missing required fields */ } } });

    await importer(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /^A channels file imports only when every channel in it is valid\.\nChannel 'foo': /,
      "the lead, then each item behind its channel prefix");
  });

  test("succeeds for a valid import payload (single user channel)", async () => {

    // Round-trip through the handler. The mutateChannels callback receives the full ChannelsFileData and reassigns data.channels rather than mutating top-level
    // keys; this exercises the import path end-to-end against the real persistence layer.
    const payload = { mychannel: { name: "My Channel", url: "https://example.com/live.m3u8" } };
    const { json, req, res } = makeReqRes({ body: payload });

    await importer(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "Imported 1 channel successfully.");
  });

  test("refuses an empty object with the no-channels sentence, and an imported channel stays", async () => {

    // The import replaces every user channel, so a file holding no entries is refused before anything is removed. A channel imported first is the one that has
    // to survive the refusal.
    const first = makeReqRes({ body: { mychannel: { name: "My Channel", url: "https://example.com/live.m3u8" } } });

    await importer(first.req, first.res, () => undefined);

    assert.equal((first.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "precondition: a channel is imported");

    const { json, req, res, status } = makeReqRes({ body: {} });

    await importer(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "This file holds no channels.", success: false });
    assert.ok(Object.hasOwn(getUserChannels(), "mychannel"), "the imported channel stays");
  });

  test("accepts a channel whose profile names a provider profile", async () => {

    /* A channel may legitimately reference a provider profile - disneyNow lives in the provider table, not the general one, and never appears in the web UI's
     * profile picker. The handler answers the existence question through the single builtin lookup, so this document validates; an oracle built from the UI
     * profile catalog would reject it as an unknown profile.
     */
    const payload = { disney: { name: "Disney Channel", profile: "disneyNow", url: "https://example.com/live.m3u8" } };
    const { json, req, res } = makeReqRes({ body: payload });

    await importer(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true, "the import succeeds; error: " + String(body["error"]));
  });

  test("rejects a channel whose profile names nothing at all", async () => {

    // The complement of the case above: the lookup is wider than the UI catalog, not absent, so a name no source owns is still rejected.
    const payload = { bogus: { name: "Bogus", profile: "noSuchProfileAnywhere", url: "https://example.com/live.m3u8" } };
    const { json, req, res, status } = makeReqRes({ body: payload });

    await importer(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "A channels file imports only when every channel in it is valid.\nChannel 'bogus': The profile must be a builtin or custom profile.");
  });

  test("re-imports a key the store holds outside the channel key rule, and refuses one the store does not hold", async () => {

    // The key rule governs a new name, so a channel saved before the rule re-imports under the key the store holds, and a store re-imports its own export.
    const heldKey = "My_Channel";
    const channel = { name: "Legacy", url: "https://example.com/legacy.m3u8" };

    await mutateChannels((data) => {

      data.channels[heldKey] = channel;
    });

    const held = makeReqRes({ body: Object.fromEntries([[ heldKey, channel ]]) });

    await importer(held.req, held.res, () => undefined);

    const heldBody = held.json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(heldBody["success"], true, "the held key imports; error: " + String(heldBody["error"]));
    assert.ok(Object.hasOwn(getUserChannels(), heldKey), "the store still holds the key");

    const unheld = makeReqRes({ body: Object.fromEntries([[ "Other_Channel", channel ]]) });

    await importer(unheld.req, unheld.res, () => undefined);

    assert.equal(unheld.status.mock.calls[0]?.arguments[0], 400);
    assert.equal((unheld.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "A channels file imports only when every channel in it is valid.\n" +
      "Channel 'Other_Channel': Channel key must contain only lowercase letters, numbers, and hyphens.");
  });
});

describe("POST /config/channels/import-m3u", () => {

  let dir: string;
  let importM3u: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-impm3u-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerImportExportRoutes(app);

    importM3u = findRoute(routes, "post", "/config/channels/import-m3u");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when content is empty", async () => {

    const { json, req, res, status } = makeReqRes({ body: { content: "" } });

    await importM3u(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /No M3U content/);
  });

  test("rejects when content is missing entirely", async () => {

    const { json, req, res, status } = makeReqRes({ body: {} });

    await importM3u(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /No M3U content/);
  });

  test("rejects an invalid conflictMode", async () => {

    const { json, req, res, status } = makeReqRes({ body: { conflictMode: "merge", content: "#EXTM3U\n#EXTINF:-1,Channel\nhttps://example.com/live" } });

    await importM3u(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /skip.*replace/);
  });

  test("rejects when the M3U content yields no parsed channels", async () => {

    const { json, req, res, status } = makeReqRes({ body: { content: "garbage that is not m3u" } });

    await importM3u(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "An M3U file must hold at least one channel PrismCast can read.");
  });

  test("a file whose only entry has no URL is refused with the rule and the parse error on its own line", async () => {

    const { json, req, res, status } = makeReqRes({ body: { content: "#EXTM3U\n#EXTINF:-1,Orphan" } });

    await importM3u(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "An M3U file must hold at least one channel PrismCast can read.\nLine 2: An #EXTINF line must be followed by its URL.");
  });

  test("an entry whose name makes no channel key is reported under its channel prefix while its sibling imports", async () => {

    const m3u = "#EXTM3U\n#EXTINF:-1,!!!\nhttps://example.com/nokey\n#EXTINF:-1,Good Channel\nhttps://example.com/good";
    const { json, req, res } = makeReqRes({ body: { content: m3u } });

    await importM3u(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["imported"], 1, "the sibling imports");
    assert.deepEqual(body["errors"], ["Channel '!!!': PrismCast could not make a channel key from its name."]);
  });

  test("succeeds for a valid M3U payload (single channel)", async () => {

    const m3u = "#EXTM3U\n#EXTINF:-1,My Channel\nhttps://example.com/live";
    const { json, req, res } = makeReqRes({ body: { content: m3u } });

    await importM3u(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["imported"], 1, "one channel imported");
  });
});
