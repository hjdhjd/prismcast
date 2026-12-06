/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.test.ts: Tests for the channel source, service-order, automatic-ranking, service anchor and automatic login endpoints and the Services panel's read. The
 * endpoints validate input shape and route to the channel store's mutateChannels, mutateServiceOrder, mutateAutomaticRanking, mutateServiceAnchor and
 * mutateAutomaticLoginService. Each endpoint describe builds the real channel store in a temp data directory, and we drive the validation paths and the success
 * responses with mock req/res against it; a list row and an automatic login row read the unsaved-change warning a success carries when the configuration file
 * refuses the write. The Services panel's read waits for the configuration writes in progress, so a row holding the configuration store's queue reads whether
 * the read has answered once a bounded real-time interval has passed, since the store's file I/O never completes in microtask turns, and opens its gate in a
 * finally, so a failed row leaves no later row waiting on the store's queue.
 */

import { ANCHORED_NOT_BOOLEAN_MESSAGE, ANCHOR_NEEDS_LIST_MESSAGE, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE, ENABLED_NOT_BOOLEAN_MESSAGE, RANKING_NEEDS_LIST_MESSAGE,
  REPEATED_SERVICE_MESSAGE, UNKNOWN_SERVICE_MESSAGE, registerServiceRoutes } from "./service.ts";
import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { format, isDeepStrictEqual } from "node:util";
import { getChannelSource, getServiceOrder, getTuneWalk, mutateServiceOrder, readTuneWalk, setServiceOrder } from "../../../../config/services/services.ts";
import { mkdir, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { CONFIG } from "../../../../config/settings/configuration.ts";
import { LOG } from "../../../../utils/index.ts";
import { UNHELD_CHANNEL_MESSAGE } from "./crud.ts";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { setTimeout as delay } from "node:timers/promises";
import { generateServicesPanel } from "../servicesPanel.ts";
import { getChannelListing } from "../../../../config/channels/userChannels.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { initializeUserChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import { mutateConfigThen } from "../../../../config/settings/store/configFile.ts";
import os from "node:os";
import path from "node:path";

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

  const app = { delete: capture("delete"), get: capture("get"), patch: capture("patch"), post: capture("post"), put: capture("put") } as unknown as Express;

  return { app, routes };
}

function findRoute(routes: CapturedRoute[], method: CapturedRoute["method"], routePath: string): RequestHandler {

  const route = routes.find((r) => (r.method === method) && (r.path === routePath));

  assert.ok(route, "no route registered for " + method + " " + routePath);

  return route.handler;
}

/**
 * Reads the patch an answer carries as the kind of its counts and the rows it renders, which the builder's patch of no row reads as [ "object", [] ].
 * @param answer - The answer.
 * @returns The counts' kind and the rows, each undefined for an answer carrying no patch.
 */
function patchShape(answer: Record<string, unknown>): [ string, unknown ] {

  const patch = answer["patch"] as Record<string, unknown> | undefined;

  return [ typeof patch?.["counts"], patch?.["rows"] ];
}

/**
 * Reads a service row's switch in an answer's panel.
 * @param answer - The answer, carrying the Services panel.
 * @param tag - The row's service tag.
 * @returns The switch's input tag, or an empty string when the row holds none.
 */
function switchOf(answer: Record<string, unknown>, tag: string): string {

  const panel = answer["panelHtml"] as string;
  const start = panel.indexOf("data-tag=\"" + tag + "\"");

  return /<input[^>]*data-service-control="login"[^>]*>/.exec(panel.slice(start, panel.indexOf("</li>", start)))?.[0] ?? "";
}

describe("registerServiceRoutes", () => {

  test("registers each service-related endpoint", () => {

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    assert.ok(routes.find((r) => (r.method === "get") && (r.path === "/config/channels/:key/login-panel")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/reset-sources")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/restore-sources")));
    assert.ok(routes.find((r) => (r.method === "put") && (r.path === "/config/channels/:key/sources")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/service-order")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/automatic-ranking")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/service-anchors")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/automatic-login")));
    assert.ok(routes.find((r) => (r.method === "get") && (r.path === "/config/services-panel")));
    assert.equal(routes.length, 9, "the service routes are these and no other");
  });
});

describe("PUT /config/channels/:key/sources", () => {

  let dir: string;
  let updateSources: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-svc-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    updateSources = findRoute(routes, "put", "/config/channels/:key/sources");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a request with no key names no channel the list holds, answering 404 with its sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { order: ["abc-hulu"] }, params: {} });

    await updateSources(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], UNHELD_CHANNEL_MESSAGE);
  });

  test("a key the list does not hold answers 404 with its sentence, and stores no choice for it", async () => {

    const { json, req, res, status } = makeReqRes({ body: { order: ["not-a-real-channel-key"] }, params: { key: "not-a-real-channel-key" } });

    await updateSources(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], UNHELD_CHANNEL_MESSAGE);
    assert.equal(getChannelSource("not-a-real-channel-key"), undefined);
  });

  test("an order that is not a list answers 400 with its sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { order: 7 }, params: { key: "abc" } });

    await updateSources(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "order must be an array.");
  });

  test("an order naming a source the channel does not list answers 400 with its sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { order: ["abc-not-a-real-service"] }, params: { key: "abc" } });

    await updateSources(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Each source must be one of the channel's sources.");
  });

  test("a body naming neither field leaves the channel as it stands", async () => {

    const { json, req, res } = makeReqRes({ body: {}, params: { key: "abc" } });

    await updateSources(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true);
    assert.equal(getChannelSource("abc")?.first?.length ?? 0, 0, "nothing was named first");
  });

  test("a valid channel key and order store the source ahead of the rest", async () => {

    const { json, req, res } = makeReqRes({ body: { order: ["abc-hulu"] }, params: { key: "abc" } });

    await updateSources(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true);
    assert.deepEqual(getChannelSource("abc")?.first, ["abc-hulu"]);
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

  test("a server exception on the save reads the sentence a failed request does", async () => {

    const { json, req, res, status } = makeReqRes({ body: { get services(): never {

      throw new Error("The list could not be read");
    } } });

    await filter(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 500);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Failed to save your services: The list could not be read");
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

  test("accepts an empty array (no list, all services visible)", async () => {

    const { json, req, res } = makeReqRes({ body: { services: [] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const patch = body["patch"] as Record<string, unknown>;

    assert.ok(patch, "the list's success response should include a patch object");
    assert.deepEqual(patch["rows"], [], "the builder's patch moves no row");
  });

  test("saves the channel websites alone as the running list and in the configuration file", async () => {

    // The Services tab saves ["direct"] with every service unchecked, a list distinct from the empty list, which enables every service.
    const { json, req, res } = makeReqRes({ body: { services: ["direct"] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;
    const saved = JSON.parse(await readFile(path.join(dir, "config.json"), "utf8")) as { channels?: { serviceOrder?: unknown } };

    assert.equal(body["success"], true);
    assert.deepEqual(getServiceOrder(), ["direct"], "the running list reads the channel websites alone");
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
    // file the boot already wrote there is removed first. The row writes the list the row above left running, so the describes after it keep that list.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { json, req, res } = makeReqRes({ body: { services: ["hulu"] } });

    await filter(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });
});

describe("POST /config/automatic-ranking", () => {

  let dir: string;
  let originalOrder: string[];
  let originalRanking: boolean;
  let rank: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-ranking-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    originalOrder = getServiceOrder();
    originalRanking = CONFIG.channels.automaticRanking;
    CONFIG.channels.automaticRanking = false;

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    rank = findRoute(routes, "post", "/config/automatic-ranking");
  });

  afterEach(async () => {

    CONFIG.channels.automaticRanking = originalRanking;
    setServiceOrder(originalOrder);
    await rm(dir, { force: true, recursive: true });
  });

  // Posts a body to the route, answering the status it set, absent for a success, and the body it answered.
  const post = async (body: unknown): Promise<{ readonly answer: Record<string, unknown>; readonly status: unknown }> => {

    const { json, req, res, status } = makeReqRes({ body });

    await rank(req, res, () => undefined);

    return { answer: json.mock.calls[0]?.arguments[0] as Record<string, unknown>, status: status.mock.calls[0]?.arguments[0] };
  };

  // The keys of the rows an answer's patch renders, in its order.
  const rowKeys = (answer: Record<string, unknown>): string[] => (answer["patch"] as { rows: { key: string }[] }).rows.map(({ key }) => key);

  // What a channel's row shows of its walk: the walk and whether automatic ranking ordered it, which the Sources cell's badge marks.
  const readShown = (key: string): { readonly ranked: boolean; readonly walk: readonly string[] } => {

    const { ranked, walk } = readTuneWalk(key);

    return { ranked, walk };
  };

  test("a switch that is not true or false answers 400 with its sentence and writes nothing", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    for(const { answer, status } of await Promise.all([ post({ enabled: "true" }), post({}) ])) {

      assert.equal(status, 400);
      assert.equal(answer["error"], ENABLED_NOT_BOOLEAN_MESSAGE);
    }

    assert.equal(CONFIG.channels.automaticRanking, false, "the switch stands");
  });

  test("with no list saved, turning ranking on or off answers 400 with its sentence and writes nothing", async () => {

    setServiceOrder([]);

    for(const { answer, status } of await Promise.all([ post({ enabled: true }), post({ enabled: false }) ])) {

      assert.equal(status, 400);
      assert.equal(answer["error"], RANKING_NEEDS_LIST_MESSAGE);
    }

    assert.equal(CONFIG.channels.automaticRanking, false, "the switch stands");
  });

  test("with a list saved, the switch writes the running configuration and the file and patches every row whose walk or badge it moved and no other", async (t) => {

    // The list puts Hulu ahead of the channel websites, so with ranking on a website, which holds no stream limit, ranks ahead of the Hulu source wherever no
    // health result or delivery tells them apart.
    setServiceOrder([ "hulu", "direct" ]);

    const info = t.mock.method(LOG, "info", () => undefined);
    const keys = getChannelListing().map(({ key }) => key);
    const shownOff = new Map(keys.map((key) => [ key, readShown(key) ]));

    assert.deepEqual(getTuneWalk("abc"), [ "abc-hulu", "abc" ], "precondition: the list puts the Hulu source ahead of the website");

    const on = await post({ enabled: true });
    const moved = keys.filter((key) => !isDeepStrictEqual(readShown(key), shownOff.get(key)));
    const saved = JSON.parse(await readFile(path.join(dir, "config.json"), "utf8")) as { channels?: { automaticRanking?: unknown } };

    assert.equal(on.status, undefined, "the write succeeds");
    assert.equal(on.answer["success"], true);
    assert.equal(on.answer["enabled"], true, "the answer names the switch as written");
    assert.equal(on.answer["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
    assert.equal(CONFIG.channels.automaticRanking, true, "the running configuration holds the switch");
    assert.equal(saved.channels?.automaticRanking, true, "the configuration file reads it back");
    assert.deepEqual(getTuneWalk("abc"), [ "abc", "abc-hulu" ], "the website ranks ahead of the Hulu source");
    assert.ok(moved.includes("abc") && (moved.length < keys.length), "precondition: the switch moves some rows and leaves others");
    assert.deepEqual(rowKeys(on.answer), moved, "the patch renders every row whose walk or badge moved and no other");
    assert.match(on.answer["panelHtml"] as string, /id="automatic-ranking"[^>]* checked/, "the answer's panel shows the switch on");
    assert.equal(typeof on.answer["linkHtml"], "string", "the answer carries the link above the channel table");

    const off = await post({ enabled: false });

    assert.equal(CONFIG.channels.automaticRanking, false, "the switch turns off");
    assert.deepEqual(getTuneWalk("abc"), [ "abc-hulu", "abc" ], "the walk follows the list again");
    assert.deepEqual(rowKeys(off.answer), moved, "turning it off renders the same rows again");
    assert.doesNotMatch(off.answer["panelHtml"] as string, /id="automatic-ranking"[^>]* checked/, "the answer's panel shows the switch off");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments).filter(([format]) => format === "Automatic ranking was turned %s."),
      [ [ "Automatic ranking was turned %s.", "on" ], [ "Automatic ranking was turned %s.", "off" ] ], "each save logs the switch's new state");
  });

  test("a row whose walk the switch leaves in place renders again, because its badge moves", async () => {

    // With the websites first on the list, ranking orders abc's walk as the list does, so the badge alone tells the two renders apart.
    setServiceOrder([ "direct", "hulu" ]);

    const walk = getTuneWalk("abc");

    assert.deepEqual(walk, [ "abc", "abc-hulu" ], "precondition: the list puts the website first");

    const { answer } = await post({ enabled: true });
    const row = (answer["patch"] as { rows: { displayRow?: string; key: string }[] }).rows.find(({ key }) => key === "abc");

    assert.deepEqual(getTuneWalk("abc"), walk, "the walk stands");
    assert.ok(row?.displayRow?.includes(">Ranked automatically</span>"), "the patch renders the row again with its badge");
  });
});

describe("POST /config/service-anchors", () => {

  let anchor: RequestHandler;
  let dir: string;
  let originalOrder: string[];
  let originalRanking: boolean;
  let updateSources: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-anchor-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    originalOrder = getServiceOrder();
    originalRanking = CONFIG.channels.automaticRanking;
    CONFIG.channels.anchoredServices = [];
    CONFIG.channels.automaticRanking = false;

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    anchor = findRoute(routes, "post", "/config/service-anchors");
    updateSources = findRoute(routes, "put", "/config/channels/:key/sources");
  });

  afterEach(async () => {

    CONFIG.channels.anchoredServices = [];
    CONFIG.channels.automaticRanking = originalRanking;
    setServiceOrder(originalOrder);
    await rm(dir, { force: true, recursive: true });
  });

  // Posts a body to the route, answering the status it set, absent for a success, and the body it answered.
  const post = async (body: unknown): Promise<{ readonly answer: Record<string, unknown>; readonly status: unknown }> => {

    const { json, req, res, status } = makeReqRes({ body });

    await anchor(req, res, () => undefined);

    return { answer: json.mock.calls[0]?.arguments[0] as Record<string, unknown>, status: status.mock.calls[0]?.arguments[0] };
  };

  // A row an answer's patch renders: its key and the display row it renders again.
  interface PatchRow {

    readonly displayRow?: string;
    readonly key: string;
  }

  // The rows an answer's patch renders, in its order.
  const patchRows = (answer: Record<string, unknown>): PatchRow[] => (answer["patch"] as { rows: PatchRow[] }).rows;

  test("an anchor that is not true or false, or a service PrismCast does not offer, is refused with its sentence and writes nothing", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const refusals = await Promise.all([ { anchored: "true", service: "hulu" }, { service: "hulu" }, { anchored: true, service: "no-such-service" },
      { anchored: true, service: ["hulu"] }, { anchored: true } ].map(async (body) => ({ body, ...(await post(body)) })));

    assert.deepEqual(refusals.map(({ answer, status }) => [ status, answer["error"] ]), [ [ 400, ANCHORED_NOT_BOOLEAN_MESSAGE ], [ 400, ANCHORED_NOT_BOOLEAN_MESSAGE ],
      [ 400, UNKNOWN_SERVICE_MESSAGE ], [ 400, UNKNOWN_SERVICE_MESSAGE ], [ 400, UNKNOWN_SERVICE_MESSAGE ] ], "each body is refused with its sentence");
    assert.deepEqual(CONFIG.channels.anchoredServices, [], "no service is anchored");
  });

  test("a tag the saved list names though no store knows it is accepted, as the list's own route accepts it", async () => {

    setServiceOrder([ "direct", "gone-service" ]);

    const { status } = await post({ anchored: true, service: "gone-service" });

    assert.equal(status, undefined, "the write succeeds");
    assert.deepEqual(CONFIG.channels.anchoredServices, ["gone-service"]);
  });

  test("a service padded with spaces reads as the service it pads, as every request's text field reads", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const { status } = await post({ anchored: true, service: " hulu " });

    assert.equal(status, undefined, "the write succeeds");
    assert.deepEqual(CONFIG.channels.anchoredServices, ["hulu"], "the list holds the service's own tag");
  });

  test("with no list saved, anchoring or releasing a service is refused with its sentence and writes nothing", async () => {

    setServiceOrder([]);

    for(const { answer, status } of await Promise.all([ post({ anchored: true, service: "hulu" }), post({ anchored: false, service: "hulu" }) ])) {

      assert.equal(status, 400);
      assert.equal(answer["error"], ANCHOR_NEEDS_LIST_MESSAGE);
    }

    assert.deepEqual(CONFIG.channels.anchoredServices, [], "no service is anchored");
  });

  test("with a list saved, an anchor writes the running configuration and the file, logs, and patches every row whose walk it moved and no other", async (t) => {

    // The list puts Hulu ahead of the channel websites, and with ranking on a website ranks ahead of the Hulu source, so anchoring Hulu puts its source back first.
    setServiceOrder([ "hulu", "direct" ]);
    CONFIG.channels.automaticRanking = true;

    const info = t.mock.method(LOG, "info", () => undefined);
    const keys = getChannelListing().map(({ key }) => key);
    const walks = new Map(keys.map((key) => [ key, readTuneWalk(key).walk ]));

    assert.deepEqual(getTuneWalk("abc"), [ "abc", "abc-hulu" ], "precondition: the ranking puts the website ahead of the Hulu source");

    const anchored = await post({ anchored: true, service: "hulu" });
    const moved = keys.filter((key) => !isDeepStrictEqual(readTuneWalk(key).walk, walks.get(key)));
    const saved = JSON.parse(await readFile(path.join(dir, "config.json"), "utf8")) as { channels?: { anchoredServices?: unknown } };

    assert.equal(anchored.status, undefined, "the write succeeds");
    assert.equal(anchored.answer["success"], true);
    assert.equal(anchored.answer["anchored"], true, "the answer names the anchor as written");
    assert.equal(anchored.answer["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
    assert.deepEqual(CONFIG.channels.anchoredServices, ["hulu"], "the running configuration holds the anchor");
    assert.deepEqual(saved.channels?.anchoredServices, ["hulu"], "the configuration file reads it back");
    assert.deepEqual(getTuneWalk("abc"), [ "abc-hulu", "abc" ], "the Hulu source keeps the place the list gives it");
    assert.ok(moved.includes("abc") && (moved.length < keys.length), "precondition: the anchor moves some rows and leaves others");
    assert.deepEqual(patchRows(anchored.answer).map(({ key }) => key), moved, "the patch renders every row whose walk moved and no other");
    assert.match(anchored.answer["panelHtml"] as string, /data-tag="hulu"(?:(?!<\/li>)[^])*<input data-service-control="anchor" checked /,
      "the answer's panel shows Hulu's row anchored");
    assert.equal(typeof anchored.answer["linkHtml"], "string", "the answer carries the link above the channel table");

    const released = await post({ anchored: false, service: "hulu" });

    assert.deepEqual(CONFIG.channels.anchoredServices, [], "the release drops the anchor");
    assert.deepEqual(getTuneWalk("abc"), [ "abc", "abc-hulu" ], "the ranking orders the Hulu source again");
    assert.deepEqual(patchRows(released.answer).map(({ key }) => key), moved, "releasing renders the same rows again");
    assert.deepEqual(info.mock.calls.map((call) => call.arguments).filter(([format]) => format === "Service anchors were saved."),
      [ ["Service anchors were saved."], ["Service anchors were saved."] ], "each save logs");
  });

  test("an anchor of one service leaves another's standing", async () => {

    setServiceOrder([ "direct", "hulu", "sling" ]);

    await post({ anchored: true, service: "hulu" });
    await post({ anchored: true, service: "sling" });
    await post({ anchored: false, service: "hulu" });

    assert.deepEqual(CONFIG.channels.anchoredServices, ["sling"]);
  });

  test("a row whose walk an anchor leaves in place renders again when its Own order badge moves", async () => {

    // With ranking off an anchor moves no walk, so a channel whose stored anchor comes to equal its service's moves its badge alone.
    setServiceOrder([ "direct", "hulu" ]);

    const { req, res } = makeReqRes({ body: { anchors: { "abc-hulu": true } }, params: { key: "abc" } });

    await updateSources(req, res, () => undefined);

    assert.deepEqual(getChannelSource("abc")?.anchors, { "abc-hulu": true }, "precondition: the channel anchors its Hulu source");

    const walk = getTuneWalk("abc");
    const { answer } = await post({ anchored: true, service: "hulu" });
    const rows = patchRows(answer);

    assert.deepEqual(getTuneWalk("abc"), walk, "the walk stands");
    assert.deepEqual(rows.map(({ key }) => key), ["abc"], "the one row whose badge moved renders again");
    assert.ok(!(rows[0]?.displayRow ?? "").includes(">Own order</span>"), "and it follows the list");
  });
});

describe("POST /config/automatic-login", () => {

  let dir: string;
  let originalOrder: string[];
  let turn: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-automatic-login-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    originalOrder = getServiceOrder();
    CONFIG.channels.automaticLoginServices = [];

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    turn = findRoute(routes, "post", "/config/automatic-login");
  });

  afterEach(async () => {

    CONFIG.channels.automaticLoginServices = [];
    setServiceOrder(originalOrder);
    await rm(dir, { force: true, recursive: true });
  });

  // Posts a body to the route, answering the status it set, absent for a success, and the body it answered.
  const post = async (body: unknown): Promise<{ readonly answer: Record<string, unknown>; readonly status: unknown }> => {

    const { json, req, res, status } = makeReqRes({ body });

    await turn(req, res, () => undefined);

    return { answer: json.mock.calls[0]?.arguments[0] as Record<string, unknown>, status: status.mock.calls[0]?.arguments[0] };
  };

  // Reads the list the configuration file holds.
  const savedList = async (): Promise<unknown> => (JSON.parse(await readFile(path.join(dir, "config.json"), "utf8")) as {
    channels?: { automaticLoginServices?: unknown };
  }).channels?.automaticLoginServices;

  test("a switch that is not true or false is refused with the shared sentence, and a service no switch serves with its own, each writing nothing", async () => {

    setServiceOrder([]);

    const refusals = await Promise.all([ { enabled: "true", service: "hulu" }, { service: "hulu" }, { enabled: true, service: "fios" },
      { enabled: true, service: "no-such-service" }, { enabled: true, service: ["hulu"] }, { enabled: true } ].map(async (body) => post(body)));

    assert.deepEqual(refusals.map(({ answer, status }) => [ status, answer["error"] ]), [ [ 400, ENABLED_NOT_BOOLEAN_MESSAGE ], [ 400, ENABLED_NOT_BOOLEAN_MESSAGE ],
      [ 400, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE ], [ 400, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE ], [ 400, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE ],
      [ 400, AUTOMATIC_LOGIN_UNOFFERED_MESSAGE ] ], "each body is refused with its sentence, Fios's record declaring neither a route nor a TV provider link");
    assert.equal(ENABLED_NOT_BOOLEAN_MESSAGE, "enabled must be true or false.", "the shared sentence reads as the automatic-ranking route's did");
    assert.deepEqual(CONFIG.channels.automaticLoginServices, [], "no service's automatic login is on");
  });

  for(const { list, saved } of [ { list: [], saved: "with no list saved" }, { list: [ "direct", "hulu" ], saved: "with a list saved" } ]) {

    test(saved + ", a switch writes the running configuration and the file, logs in its row's form and answers the panel holding the switch as written",
      async (t) => {

        setServiceOrder(list);

        const info = t.mock.method(LOG, "info", () => undefined);
        const hulu = await post({ enabled: true, service: "hulu" });

        assert.equal(hulu.status, undefined, "the write succeeds");
        assert.equal(hulu.answer["success"], true);
        assert.deepEqual([ hulu.answer["enabled"], hulu.answer["service"] ], [ true, "hulu" ], "the answer names the switch as written");
        assert.equal(hulu.answer["persistenceWarning"], undefined, "a write the file took carries no unsaved-change warning");
        assert.deepEqual(patchShape(hulu.answer), [ "object", [] ], "the answer carries the builder's patch, holding the counts and no row");
        assert.deepEqual(CONFIG.channels.automaticLoginServices, ["hulu"], "the running configuration holds the list");
        assert.deepEqual(await savedList(), ["hulu"], "the configuration file reads it back");
        assert.match(switchOf(hulu.answer, "hulu"), / checked /, "the answer's panel shows Hulu's switch on");

        const direct = await post({ enabled: true, service: " direct " });

        assert.deepEqual(CONFIG.channels.automaticLoginServices, [ "hulu", "direct" ], "a padded tag reads as the tag it pads, joining the list's end");
        assert.match(switchOf(direct.answer, "direct"), / checked /, "the answer's panel shows Channel Website's switch on");

        const off = await post({ enabled: false, service: "hulu" });

        assert.deepEqual(CONFIG.channels.automaticLoginServices, ["direct"], "turning one off drops its tag alone");
        assert.deepEqual(await savedList(), ["direct"]);
        assert.match(switchOf(off.answer, "hulu"), /data-service-control="login"/, "precondition: the answer's panel holds Hulu's switch");
        assert.doesNotMatch(switchOf(off.answer, "hulu"), / checked /, "the answer's panel shows Hulu's switch off");
        assert.deepEqual(info.mock.calls.map((call) => call.arguments).filter(([message]) => String(message).endsWith(" was turned %s for %s."))
          .map((args) => format(...args)), [ "Automatic login was turned on for Hulu.", "Automatic TV Everywhere login was turned on for Channel Website.",
          "Automatic login was turned off for Hulu." ], "each save logs in its row's form, naming the service as its row does");
      });
  }

  test("with a saved list leaving Hulu out, turning Hulu's switch on answers enabled, the file holds the switch and the answered panel draws it on, as saved",
    async () => {

      setServiceOrder([ "direct", "yttv" ]);

      const { answer, status } = await post({ enabled: true, service: "hulu" });

      assert.equal(status, undefined, "the write succeeds");
      assert.deepEqual([ answer["enabled"], answer["service"] ], [ true, "hulu" ], "the answer names the switch as written");
      assert.deepEqual(await savedList(), ["hulu"], "the configuration file holds Hulu's switch");
      assert.match(switchOf(answer, "hulu"), / checked /, "the answer's panel shows Hulu's switch on though the list leaves Hulu out");
    });

  test("answers its success with the unsaved-change warning when the configuration file refuses the write, the running list holding the switch", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the process write applies to the running configuration alone.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const { answer, status } = await post({ enabled: true, service: "hulu" });

    assert.equal(status, undefined, "the write succeeds");
    assert.equal(answer["persistenceWarning"], UNSAVED_CHANGE_WARNING);
    assert.deepEqual(CONFIG.channels.automaticLoginServices, ["hulu"], "the running configuration holds the list");
  });

  test("a throw after the write answers 500 naming the switch in its row's form, each form in its own words, and the error log reads the same", async (t) => {

    setServiceOrder([]);

    // The route's own log line throws, after the store has taken the write.
    t.mock.method(LOG, "info", (message: string) => {

      if(message.endsWith(" was turned %s for %s.")) {

        throw new Error("The log is unwritable");
      }
    });

    const error = t.mock.method(LOG, "error", () => undefined);
    const hulu = await post({ enabled: true, service: "hulu" });
    const direct = await post({ enabled: true, service: "direct" });

    assert.deepEqual([ hulu, direct ].map(({ answer, status }) => [ status, answer["error"] ]), [
      [ 500, "Failed to save the Automatic login switch: The log is unwritable" ],
      [ 500, "Failed to save the Automatic TV Everywhere login switch: The log is unwritable" ] ], "each answer names the switch as its row does");
    assert.deepEqual(error.mock.calls.map((call) => format(...call.arguments)), [ "Failed to save the Automatic login switch: The log is unwritable.",
      "Failed to save the Automatic TV Everywhere login switch: The log is unwritable." ], "and the error log reads the same");
    assert.deepEqual(CONFIG.channels.automaticLoginServices, [ "hulu", "direct" ], "precondition: each write landed before its line threw");
  });
});

describe("GET /config/services-panel", () => {

  let dir: string;
  let originalOrder: string[];
  let read: RequestHandler;
  let turn: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-services-panel-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    originalOrder = getServiceOrder();
    CONFIG.channels.automaticLoginServices = [];

    const { app, routes } = makeMockApp();

    registerServiceRoutes(app);

    read = findRoute(routes, "get", "/config/services-panel");
    turn = findRoute(routes, "post", "/config/automatic-login");
  });

  afterEach(async () => {

    CONFIG.channels.automaticLoginServices = [];
    setServiceOrder(originalOrder);
    await rm(dir, { force: true, recursive: true });
  });

  // Reads the panel as the route answers it, with the headers the route set.
  const readPanel = async (): Promise<{ readonly answer: Record<string, unknown>; readonly headers: unknown[][] }> => {

    const { json, req, res, setHeader } = makeReqRes();

    await read(req, res, () => undefined);

    return { answer: json.mock.calls[0]?.arguments[0] as Record<string, unknown>, headers: setHeader.mock.calls.map((call) => [...call.arguments]) };
  };

  // The real time a row gives a read to answer while it holds the store's queue: the interval the configuration layer's ordering suite gives a pending write,
  // the store's read, write and readback of a small file with room to spare, so a read that waited for nothing has answered by then.
  const FILE_IO_SETTLE_MS = 300;

  /**
   * Holds the configuration store's queue with a store write whose follow-up waits until the row opens the gate, so every configuration write made after it
   * queues behind it.
   * @returns entered, which resolves once the held write has landed and its follow-up holds the queue; held, the held write; and open, which opens the gate.
   */
  const holdStore = (): { readonly entered: Promise<null>; readonly held: Promise<void>; readonly open: () => void } => {

    const entered = Promise.withResolvers<null>();
    const gate = Promise.withResolvers<null>();
    const held = mutateConfigThen(() => async (): Promise<void> => {

      entered.resolve(null);
      await gate.promise;
    });

    return { entered: entered.promise, held, open: (): void => gate.resolve(null) };
  };

  /**
   * Sends a request to a route without waiting for its answer.
   * @param handler - The route.
   * @param body - The request's body, absent for a read.
   * @returns answer, which reads what the route answered; answered, which reads whether it has answered yet; and done, which settles once the route has.
   */
  const request = (handler: RequestHandler, body?: unknown): { readonly answer: () => Record<string, unknown>; readonly answered: () => boolean;
    readonly done: Promise<unknown>; } => {

    const { json, req, res } = makeReqRes((body === undefined) ? {} : { body });

    return { answer: (): Record<string, unknown> => json.mock.calls[0]?.arguments[0] as Record<string, unknown>, answered: (): boolean => json.mock.callCount() > 0,
      done: Promise.resolve(handler(req, res, () => undefined)) };
  };

  // Reads the inode of the configuration file. Every landed write renames a new file over it, so an inode the same after a call shows the store wrote nothing.
  const configFileInode = async (): Promise<number> => (await stat(path.join(dir, "config.json"))).ino;

  test("answers the panel the builder renders, the builder's patch holding the counts and rendering every listed row, and is never stored", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const { answer, headers } = await readPanel();
    const [ counts, rows ] = patchShape(answer);
    const listed = getChannelListing().map(({ key }) => key);

    assert.ok(listed.length > 0, "precondition: the listing holds channels");
    assert.equal(answer["success"], true);
    assert.equal(answer["panelHtml"], generateServicesPanel(), "the answer carries the panel the builder renders");
    assert.equal(counts, "object", "and the builder's patch, holding the counts");
    assert.deepEqual((rows as { key: string }[]).map(({ key }) => key), listed, "and rendering every listed row, its keys the listing's in order");
    assert.deepEqual(headers, [[ "Cache-Control", "no-store" ]], "and the answer is never stored");
  });

  test("after the switch route turned Hulu's switch on, the panel reads Hulu's switch checked", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const { json, req, res } = makeReqRes({ body: { enabled: true, service: "hulu" } });

    await turn(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "precondition: the switch saved");

    assert.match(switchOf((await readPanel()).answer, "hulu"), / checked /, "the panel shows Hulu's switch on");
  });

  test("a read made while a switch save waits on the configuration store answers once that save lands, its panel showing the switch as saved", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const hold = holdStore();
    const switched = request(turn, { enabled: true, service: "hulu" });
    const shown = request(read);
    let answeredWhileHeld = true;

    try {

      await delay(FILE_IO_SETTLE_MS);
      answeredWhileHeld = shown.answered();
    } finally {

      hold.open();
    }

    await Promise.all([ hold.held, switched.done, shown.done ]);

    assert.equal(answeredWhileHeld, false, "the read waits while the switch's save does");
    assert.equal(switched.answer()["success"], true, "precondition: the switch saved");
    assert.deepEqual(CONFIG.channels.automaticLoginServices, ["hulu"], "the running configuration holds the switch");
    assert.match(switchOf(shown.answer(), "hulu"), / checked /, "the read's panel shows Hulu's switch on, as the save left it");
  });

  test("a read made with no save in progress writes nothing to the configuration file and answers the panel as the server holds it", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    const switched = request(turn, { enabled: true, service: "hulu" });

    await switched.done;

    assert.equal(switched.answer()["success"], true, "precondition: the switch saved");

    const inode = await configFileInode();
    const shown = request(read);

    await shown.done;

    assert.equal(await configFileInode(), inode, "the read wrote nothing to the configuration file");
    assert.match(switchOf(shown.answer(), "hulu"), / checked /, "the read's panel shows Hulu's switch on, as the server holds it");
  });

  test("a read made while a switch save the configuration file refuses waits on the store answers once that save commits, its panel showing the switch on",
    async (t) => {

      t.mock.method(LOG, "warn", () => undefined);
      setServiceOrder([ "direct", "hulu" ]);

      const hold = holdStore();
      const switched = request(turn, { enabled: true, service: "hulu" });
      const shown = request(read);
      let answeredWhileHeld = true;

      try {

        // The held write has landed its own file once its follow-up runs, so a directory put where that file stands fails the switch's write at the store's
        // read once the queue lets it go, as the switch describe's refusal row fails it.
        await hold.entered;
        await rm(path.join(dir, "config.json"), { force: true });
        await mkdir(path.join(dir, "config.json"));
        await delay(FILE_IO_SETTLE_MS);
        answeredWhileHeld = shown.answered();
      } finally {

        hold.open();
      }

      await Promise.all([ hold.held, switched.done, shown.done ]);

      assert.equal(answeredWhileHeld, false, "the read waits while the switch's save does");
      assert.equal(switched.answer()["success"], true, "the switch answers its success");
      assert.equal(switched.answer()["persistenceWarning"], UNSAVED_CHANGE_WARNING, "with the unsaved-change warning, since the file refused the write");
      assert.deepEqual(CONFIG.channels.automaticLoginServices, ["hulu"], "the running configuration holds the switch");
      assert.match(switchOf(shown.answer(), "hulu"), / checked /, "the read's panel shows Hulu's switch on, as the running configuration holds it");
    });
});
