/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service.test.ts: Tests for the channel source, service-order and automatic-ranking endpoints. The endpoints validate input shape and route to the channel
 * store's mutateChannels, mutateServiceOrder and mutateAutomaticRanking. Each endpoint describe builds the real channel store in a temp data directory, and we drive
 * the validation paths and the success responses with mock req/res against it; one list row reads the unsaved-change warning a success carries when the
 * configuration file refuses the write.
 */
import { ANCHORED_NOT_BOOLEAN_MESSAGE, ANCHOR_NEEDS_LIST_MESSAGE, RANKING_NEEDS_LIST_MESSAGE, RANKING_NOT_BOOLEAN_MESSAGE, REPEATED_SERVICE_MESSAGE,
  UNKNOWN_SERVICE_MESSAGE, registerServiceRoutes } from "./service.ts";
import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getChannelListing, initializeUserChannels } from "../../../../config/userChannels.ts";
import { getChannelSource, getServiceOrder, getTuneWalk, mutateServiceOrder, readTuneWalk, setServiceOrder } from "../../../../config/services.ts";
import { mkdir, mkdtemp, readFile, rm } from "node:fs/promises";
import { CONFIG } from "../../../../config/index.ts";
import { LOG } from "../../../../utils/index.ts";
import { UNHELD_CHANNEL_MESSAGE } from "./crud.ts";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../../../config/paths.ts";
import { isDeepStrictEqual } from "node:util";
import { makeReqRes } from "../../../express.helpers.ts";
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
    assert.equal(routes.length, 7, "the service routes are these and no other");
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
      assert.equal(answer["error"], RANKING_NOT_BOOLEAN_MESSAGE);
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
