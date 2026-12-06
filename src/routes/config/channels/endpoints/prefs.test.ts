/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * prefs.test.ts: Tests for the channel display-preferences and setup-completed endpoints. The endpoints validate input shape and route to mutateChannelDisplayPrefs /
 * markSetupCompleted helpers - the validation logic lives at the HTTP boundary, the persistence lives in config/channels/pageState.ts. We test the validation branches
 * with mock req/res and confirm the success path returns the expected envelope shape, with the unsaved-change warning when the file refuses the write.
 */

import type { Express, RequestHandler } from "express";
import { UNKNOWN_COLUMN_MESSAGE, registerPrefsRoutes } from "./prefs.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import type { ChannelTablePatch } from "../table.shared.ts";
import { UNKNOWN_SORT_FIELD_MESSAGE } from "../../../../config/channels/channelSort.ts";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { buildChannelTablePatch } from "../table.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { initializeUserChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";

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

describe("registerPrefsRoutes", () => {

  test("registers the display-prefs, setup-completed and services-prompt endpoints", () => {

    const { app, routes } = makeMockApp();

    registerPrefsRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/display-prefs")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/setup-completed")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/services-prompt-closed")));
  });
});

describe("POST /config/channels/display-prefs", () => {

  let dir: string;
  let prefs: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-prefs-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerPrefsRoutes(app);

    prefs = findRoute(routes, "post", "/config/channels/display-prefs");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when visibleColumns is not an array", async () => {

    const { json, req, res, status } = makeReqRes({ body: { visibleColumns: "not-an-array" } });

    await prefs(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /must be an array/);
  });

  test("rejects when visibleColumns contains an unknown column name", async () => {

    const { json, req, res, status } = makeReqRes({ body: { visibleColumns: [ "channelNumber", "totally-bogus" ] } });

    await prefs(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_COLUMN_MESSAGE);
  });

  test("rejects when sortField is not a recognized field", async () => {

    const { json, req, res, status } = makeReqRes({ body: { sortField: "not-a-real-field" } });

    await prefs(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_SORT_FIELD_MESSAGE);
  });

  test("rejects when sortField is no string, with the unknown sort field sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { sortField: 5 } });

    await prefs(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_SORT_FIELD_MESSAGE);
  });

  test("rejects when sortDirection is neither 'asc' nor 'desc'", async () => {

    const { json, req, res, status } = makeReqRes({ body: { sortDirection: "sideways" } });

    await prefs(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /asc.*desc/);
  });

  test("succeeds when given a valid sortField + sortDirection combination", async () => {

    const { json, req, res } = makeReqRes({ body: { sortDirection: "desc", sortField: "name" } });

    await prefs(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
  });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone. Any
    // file the boot already wrote there is removed first.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({ body: { sortField: "name" } });

    await prefs(req, res, () => undefined);

    assert.deepEqual(json.mock.calls[0]?.arguments[0], { persistenceWarning: UNSAVED_CHANGE_WARNING, success: true });
  });

  test("accepts an empty body and returns success (every field is optional)", async () => {

    const { json, req, res } = makeReqRes({ body: {} });

    await prefs(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("accepts a valid visibleColumns array", async () => {

    const { json, req, res } = makeReqRes({ body: { visibleColumns: [ "channelNumber", "tags" ] } });

    await prefs(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });
});

describe("POST /config/channels/setup-completed", () => {

  let dir: string;
  let setup: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-setup-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerPrefsRoutes(app);

    setup = findRoute(routes, "post", "/config/channels/setup-completed");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns the builder's patch of no rows on success", async () => {

    const { json, req, res } = makeReqRes({});

    await setup(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const patch = body["patch"] as ChannelTablePatch | undefined;

    // The answer is the builder's patch of no rows, so it carries every count the builder renders and the render the page orders it by.
    assert.ok(patch, "patch should be present");
    assert.deepEqual(patch.rows, [], "the patch carries no row");
    assert.deepEqual(Object.keys(patch).toSorted(), Object.keys(buildChannelTablePatch([])).toSorted(), "the patch carries every count and field the builder's does");
    assert.deepEqual(patch.counts, buildChannelTablePatch([]).counts, "its counts are the table's");
    assert.ok(patch.render.run.length > 0, "the patch carries the builder's render");
    assert.equal(body["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
  });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone. Any
    // file the boot already wrote there is removed first.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({});

    await setup(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });
});
