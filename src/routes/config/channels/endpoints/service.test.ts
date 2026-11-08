/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.test.ts: Tests for the channel source and service-order endpoints. The endpoints validate input shape and route to setFirstSource /
 * mutateServiceOrder helpers. Each endpoint describe builds the real channel store in a temp data directory, and we drive the validation paths and the success
 * responses with mock req/res against it; one filter row reads the unsaved-change warning a success carries when the configuration file refuses the write.
 */
import type { Express, RequestHandler } from "express";
import { REPEATED_SERVICE_MESSAGE, UNKNOWN_SERVICE_MESSAGE, registerServiceRoutes } from "./service.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getServiceOrder, mutateServiceOrder, setServiceOrder } from "../../../../config/services.ts";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../../../config/paths.ts";
import { initializeUserChannels } from "../../../../config/userChannels.ts";
import { makeReqRes } from "../../../express.helpers.ts";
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

describe("registerServiceRoutes", () => {

  test("registers each service-related endpoint", () => {

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/reset-sources")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/restore-sources")));
    assert.ok(routes.find((r) => (r.method === "put") && (r.path === "/config/channels/:key/sources")));
    assert.ok(routes.find((r) => (r.method === "put") && (r.path === "/config/channels/:key/service")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/service-order")));
    assert.equal(routes.length, 5, "the service routes are these and no other");
  });
});

describe("PUT /config/channels/:key/service", () => {

  let dir: string;
  let updateService: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-svc-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    updateService = findRoute(routes, "put", "/config/channels/:key/service");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when key is missing", async () => {

    const { json, req, res, status } = makeReqRes({ body: { service: "abc-hulu" }, params: {} });

    await updateService(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /Channel key is required/);
  });

  test("rejects when service is missing", async () => {

    const { json, req, res, status } = makeReqRes({ body: {}, params: { key: "abc" } });

    await updateService(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /Service key is required/);
  });

  test("a service that is not text reads as empty, answering 400 with the required-service sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { service: 7 }, params: { key: "abc" } });

    await updateService(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Service key is required.");
  });

  test("rejects when channel does not have multiple services", async () => {

    // Use a key that's not in any service group. The handler queries getServiceGroup and rejects with the documented message.
    const { json, req, res, status } = makeReqRes({ body: { service: "whatever" }, params: { key: "not-a-real-channel-key" } });

    await updateService(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "Only a channel offered by more than one service has a service to choose.");
  });

  test("rejects when service is not a valid variant for the channel", async () => {

    const { json, req, res, status } = makeReqRes({ body: { service: "abc-not-a-real-service" }, params: { key: "abc" } });

    await updateService(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "The service must be one of the channel's services.");
  });

  test("succeeds when given a valid channel key + service variant pair", async () => {

    const { json, req, res } = makeReqRes({ body: { service: "abc-hulu" }, params: { key: "abc" } });

    await updateService(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });
});

describe("POST /config/service-order", () => {

  let dir: string;
  let filter: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-filter-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    filter = findRoute(routes, "post", "/config/service-order");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when services is not an array", async () => {

    const { json, req, res, status } = makeReqRes({ body: { services: "not-an-array" } });

    await filter(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /must be an array/);
  });

  test("a service named twice answers 400 with its sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { services: [ "direct", "hulu", "hulu" ] } });

    await filter(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], REPEATED_SERVICE_MESSAGE);
  });

  test("a tag already on the list is accepted though no store knows it, so a stale tag can be removed or kept", async () => {

    setServiceOrder([ "direct", "no-such-service" ]);

    const { json, req, res } = makeReqRes({ body: { services: [ "direct", "no-such-service", "hulu" ] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    await mutateServiceOrder([]);

    assert.equal(body["success"], true);
    assert.deepEqual(body["services"], [ "direct", "no-such-service", "hulu" ]);
  });

  test("rejects when an unknown service tag is provided", async () => {

    const { json, req, res, status } = makeReqRes({ body: { services: ["definitely-not-a-known-service"] } });

    await filter(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_SERVICE_MESSAGE);
  });

  test("accepts an empty array (no filter, all services visible)", async () => {

    const { json, req, res } = makeReqRes({ body: { services: [] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const patch = body["patch"] as Record<string, unknown>;

    assert.ok(patch, "the filter's success response should include a patch object");
    assert.deepEqual(patch["rows"], [], "counts-only patch (rows empty)");
  });

  test("saves the channel websites alone as the running filter and in the configuration file", async () => {

    // The filter dropdown saves ["direct"] with every service unchecked, a list distinct from the empty filter, which enables every service.
    const { json, req, res } = makeReqRes({ body: { services: ["direct"] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;
    const saved = JSON.parse(await readFile(path.join(dir, "config.json"), "utf8")) as { channels?: { serviceOrder?: unknown } };

    assert.equal(body["success"], true);
    assert.deepEqual(getServiceOrder(), ["direct"], "the running filter reads the channel websites alone");
    assert.deepEqual(saved.channels?.serviceOrder, ["direct"], "the configuration file reads them back");
  });

  test("puts Channel Website first on a chosen list that leaves it out, and keeps a position the list gives it", async () => {

    const { req, res } = makeReqRes({ body: { services: [ "yttv", "hulu" ] } });

    await filter(req, res, () => undefined);

    assert.deepEqual(getServiceOrder(), [ "direct", "yttv", "hulu" ], "the body's own order follows Channel Website");

    const named = makeReqRes({ body: { services: [ "yttv", "direct", "hulu" ] } });

    await filter(named.req, named.res, () => undefined);

    assert.deepEqual(getServiceOrder(), [ "yttv", "direct", "hulu" ], "a list naming Channel Website holds it where it names it");
  });

  test("accepts an array of known service tags", async () => {

    const { json, req, res } = makeReqRes({ body: { services: ["hulu"] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
  });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone. Any
    // file the boot already wrote there is removed first. The row writes the list the row above left running, so the describes after it keep that filter.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({ body: { services: ["hulu"] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });
});
