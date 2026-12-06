/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * predefined.test.ts: Tests for the predefined channel toggle endpoints. These endpoints validate input shape, route to enable/disable helpers, and return a patch-style
 * success envelope. We exercise the validation paths with mock req/res objects since the success path delegates entirely to helpers - pageState.ts's, which the
 * integration tier drives, and predefinedChannels.ts's, which have a suite of their own - and the unsaved-change warning a success carries when the configuration file
 * refuses the write.
 */

import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { LOG } from "../../../../utils/index.ts";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { getPredefinedScopeCounts } from "../../../../config/channels/predefinedChannels.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { initializeUserChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerPredefinedRoutes } from "./predefined.ts";

interface CapturedRoute {

  handler: RequestHandler;
  method: "delete" | "patch" | "post" | "put";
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

  const app = { delete: capture("delete"), patch: capture("patch"), post: capture("post"), put: capture("put") } as unknown as Express;

  return { app, routes };
}

function findRoute(routes: CapturedRoute[], method: CapturedRoute["method"], routePath: string): RequestHandler {

  const route = routes.find((r) => (r.method === method) && (r.path === routePath));

  assert.ok(route, "no route registered for " + method + " " + routePath);

  return route.handler;
}

describe("registerPredefinedRoutes", () => {

  test("registers the toggle and bulk-toggle endpoints", () => {

    const { app, routes } = makeMockApp();

    registerPredefinedRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/toggle-predefined")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/bulk-toggle-predefined")));
  });
});

describe("POST /config/channels/toggle-predefined", () => {

  let dir: string;
  let toggle: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-predefined-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerPredefinedRoutes(app);

    toggle = findRoute(routes, "post", "/config/channels/toggle-predefined");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when key is missing", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: true } });

    await toggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /Channel key is required/);
  });

  test("a key that is not text reads as empty, answering 400 with the required-key sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: true, key: 7 } });

    await toggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Channel key is required.");
  });

  test("rejects when enabled is not a boolean", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: "yes", key: "abc" } });

    await toggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /true\/false/);
  });

  test("rejects when key is not a predefined channel", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: true, key: "not-a-real-key" } });

    await toggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "Only a predefined channel can be enabled or disabled.");
  });

  test("succeeds when toggling a real predefined channel (enable path)", async () => {

    const { json, req, res } = makeReqRes({ body: { enabled: true, key: "abc" } });

    await toggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("succeeds when toggling a real predefined channel (disable path)", async () => {

    const { json, req, res } = makeReqRes({ body: { enabled: false, key: "abc" } });

    await toggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
  });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone. Any
    // file the boot already wrote there is removed first.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({ body: { enabled: true, key: "abc" } });

    await toggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });
});

describe("POST /config/channels/bulk-toggle-predefined", () => {

  let dir: string;
  let bulkToggle: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-bulk-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerPredefinedRoutes(app);

    bulkToggle = findRoute(routes, "post", "/config/channels/bulk-toggle-predefined");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when enabled is missing", async () => {

    const { json, req, res, status } = makeReqRes({ body: { scope: "all" } });

    await bulkToggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /true\/false/);
  });

  test("rejects when scope is invalid", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: true, scope: "garbage" } });

    await bulkToggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /'all', 'east', or 'pacific'/);
  });

  test("rejects when scope is missing entirely", async () => {

    const { json, req, res, status } = makeReqRes({ body: { enabled: true } });

    await bulkToggle(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /Scope must be/);
  });

  test("a scope naming a member every object inherits, or one that is no string, refuses with the scope sentence and toggles nothing", async () => {

    // Each body asks to disable, which a scope read as every predefined channel would carry out, so the enabled count holds whether anything was toggled.
    const before = getPredefinedScopeCounts().all.enabled;

    for(const scope of [ "constructor", "__proto__", ["east"], 7 ]) {

      const { json, req, res, status } = makeReqRes({ body: { enabled: false, scope } });

      // eslint-disable-next-line no-await-in-loop -- each scope is sent in turn against the one store.
      await bulkToggle(req, res, () => undefined);

      assert.equal(status.mock.calls[0]?.arguments[0], 400, JSON.stringify(scope) + " is refused");
      assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Scope must be 'all', 'east', or 'pacific'.",
        JSON.stringify(scope) + " is refused with the scope sentence");
    }

    assert.equal(getPredefinedScopeCounts().all.enabled, before, "and no channel was toggled");
  });

  test("the toggle's log line names each scope's channels by the scope's own name", async (t) => {

    // Other lines the toggle's helpers log are passed over, so the row reads the toggle's own line alone.
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });

    for(const scope of [ "pacific", "east", "all" ]) {

      const { req, res } = makeReqRes({ body: { enabled: true, scope } });

      // eslint-disable-next-line no-await-in-loop -- each scope is toggled in turn against the one store.
      await bulkToggle(req, res, () => undefined);
    }

    assert.deepEqual(info.mock.calls.filter((call) => call.arguments[0] === "%s predefined channels %s (%d affected).").map((call) => call.arguments[1]),
      [ "Pacific", "East", "All" ], "each line names its scope");
  });

  test("succeeds for scope='all' enable", async () => {

    const { json, req, res } = makeReqRes({ body: { enabled: true, scope: "all" } });

    await bulkToggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("succeeds for scope='pacific' enable", async () => {

    const { json, req, res } = makeReqRes({ body: { enabled: true, scope: "pacific" } });

    await bulkToggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("succeeds for scope='east' disable (covers the disable branch)", async () => {

    const { json, req, res } = makeReqRes({ body: { enabled: false, scope: "east" } });

    await bulkToggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
  });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone. Any
    // file the boot already wrote there is removed first.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({ body: { enabled: true, scope: "east" } });

    await bulkToggle(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });
});
