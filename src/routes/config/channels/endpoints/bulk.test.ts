/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bulk.test.ts: Tests for the bulk channel-operation endpoints (auto-number, hdhr-bulk, bulk-tags), each handler called with mock req/res. The rows cover the
 * validation paths, the no-op paths, the success answers, the store's read and parse refusals, auto-number's order under the sort field and direction it is
 * passed, and a write queued ahead of a request, which the handler reads because it decides inside its own write. The queued-write rows live here rather than in
 * the integration suite, since over HTTP the request would race the write it means to follow.
 */

import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { initializeUserChannels, mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { PLAYLIST_HINT } from "../http/playlistHint.shared.ts";
import { UNKNOWN_SORT_FIELD_MESSAGE } from "../../../../config/channels/channelSort.ts";
import assert from "node:assert/strict";
import { getResolvedChannel } from "../../../../config/services/services.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerBulkRoutes } from "./bulk.ts";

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

describe("registerBulkRoutes", () => {

  test("registers the three bulk-operation endpoints", () => {

    const { app, routes } = makeMockApp();

    registerBulkRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/auto-number")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/hdhr-bulk")));
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/bulk-tags")));
  });
});

describe("POST /config/channels/auto-number", () => {

  let dir: string;
  let autoNumber: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-autonum-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerBulkRoutes(app);

    autoNumber = findRoute(routes, "post", "/config/channels/auto-number");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects a starting number outside [1, 99999] (negative)", async () => {

    const { json, req, res, status } = makeReqRes({ body: { start: -5 } });

    await autoNumber(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /between 1 and 99999/);
  });

  test("rejects a starting number outside [1, 99999] (too large)", async () => {

    const { json, req, res, status } = makeReqRes({ body: { start: 100000 } });

    await autoNumber(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /between 1 and 99999/);
  });

  test("rejects an unknown sortField", async () => {

    const { json, req, res, status } = makeReqRes({ body: { sortField: "garbage" } });

    await autoNumber(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_SORT_FIELD_MESSAGE);
  });

  test("rejects a sortField that is no string with the unknown sort field sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { sortField: 5 } });

    await autoNumber(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], UNKNOWN_SORT_FIELD_MESSAGE);
  });

  test("accepts a sortField the channel table sorts by", async () => {

    const { json, req, res } = makeReqRes({ body: { sortField: "service", start: 1 } });

    await autoNumber(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("accepts start=0 (clear-mode boundary), bypassing the [1, 99999] range check", async () => {

    // Boundary: start=0 is the documented "clear all channel numbers" sentinel. The range check explicitly excludes this case via the !clearMode guard.
    const { json, req, res } = makeReqRes({ body: { start: 0 } });

    await autoNumber(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("accepts a valid request and returns a success envelope", async () => {

    const { json, req, res } = makeReqRes({ body: { start: 1 } });

    await autoNumber(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
  });

  test("appends the playlist reload hint when channels were numbered", async () => {

    // Channel numbers are playlist-visible, so a run that actually numbered channels tells the user to reload. The default listing is non-empty, so this is the
    // hinted direction; the hint is gated on the affected count, which an empty visible listing would drive to zero.
    const { json, req, res } = makeReqRes({ body: { start: 1 } });

    await autoNumber(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.ok(((body["patch"] as { rows?: unknown[] } | undefined)?.rows?.length ?? 0) > 0, "the run numbered at least one channel");
    assert.ok((body["message"] as string).endsWith(PLAYLIST_HINT), "the success message carries the reload hint");
  });

  test("numbers a channel that a write queued ahead of the request adds", async () => {

    // The add is queued and left unawaited, so its write lands after the handler starts and ahead of the handler's own write.
    const added = mutateChannels((data) => {

      data.channels["bulk-queued"] = { name: "Queued Channel", url: "https://example.test/queued" };
    });
    const { json, req, res } = makeReqRes({ body: { start: 1 } });

    await autoNumber(req, res, () => undefined);
    await added;

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true);
    assert.equal(typeof getResolvedChannel("bulk-queued")?.channelNumber, "number", "the channel the queued write added is numbered");
  });

  test("numbers the visible channels by the sort field and direction it is passed", async () => {

    // Each channel's key sorts opposite to its name, so the field and the direction each decide which of them numbers first. The key pass names a field other
    // than the default, so a handler that sorted by the default whatever field it is passed would fail it.
    await mutateChannels((data) => {

      data.channels["aa-bulk-zulu"] = { name: "Zulu Sort Channel", url: "https://example.test/zulu" };
      data.channels["zz-bulk-alpha"] = { name: "Alpha Sort Channel", url: "https://example.test/alpha" };
    });

    for(const [ sortField, sortDirection, alphaFirst ] of [ [ "name", "asc", true ], [ "name", "desc", false ], [ "key", "asc", false ] ] as const) {

      const { req, res } = makeReqRes({ body: { sortDirection, sortField, start: 1 } });

      // eslint-disable-next-line no-await-in-loop
      await autoNumber(req, res, () => undefined);

      const alpha = getResolvedChannel("zz-bulk-alpha")?.channelNumber;
      const zulu = getResolvedChannel("aa-bulk-zulu")?.channelNumber;

      assert.ok((typeof alpha === "number") && (typeof zulu === "number"), "each channel is numbered by " + sortField + " " + sortDirection);
      assert.equal(alpha < zulu, alphaFirst, "the " + sortField + " sort " + sortDirection + " decides which channel numbers first");
    }
  });
});

describe("POST /config/channels/hdhr-bulk", () => {

  let dir: string;
  let hdhrBulk: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-hdhr-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerBulkRoutes(app);

    hdhrBulk = findRoute(routes, "post", "/config/channels/hdhr-bulk");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("returns 'No changes needed' when every visible channel already matches the requested state", async () => {

    // Default state: all predefined channels are HDHR-enabled. Requesting enable=true is a no-op since current === enable for every entry.
    const { json, req, res } = makeReqRes({ body: { enable: true } });

    await hdhrBulk(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes needed.");
  });

  test("excludes every visible channel from the lineup when enable is false", async () => {

    const { json, req, res } = makeReqRes({ body: { enable: false } });

    await hdhrBulk(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /^\d+ channel\(s\) excluded from the HDHomeRun lineup\.$/);
  });

  test("includes in the lineup a channel that a write queued ahead of the request adds out of it", async () => {

    // Every predefined channel starts in the lineup, so the channel the queued write adds is the one channel the request has to change.
    const added = mutateChannels((data) => {

      data.channels["bulk-queued"] = { hdhrEnabled: false, name: "Queued Channel", url: "https://example.test/queued" };
    });
    const { json, req, res } = makeReqRes({ body: { enable: true } });

    await hdhrBulk(req, res, () => undefined);
    await added;

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "1 channel(s) included in the HDHomeRun lineup.");
  });

  for(const [ description, requestBody ] of [

    [ "a missing enable", {} ],
    [ "an enable that is not a boolean", { enable: "true" } ]
  ] as const) {

    test("refuses " + description + " with the enabled-state sentence and changes no channel", async () => {

      const { json, req, res, status } = makeReqRes({ body: requestBody });

      await hdhrBulk(req, res, () => undefined);

      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Enabled state (true/false) is required.", success: false });

      // Every predefined channel starts in the lineup, so a request to include them all still finds nothing to change after the refusal.
      const after = makeReqRes({ body: { enable: true } });

      await hdhrBulk(after.req, after.res, () => undefined);

      assert.equal((after.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "No changes needed.", "no channel left the lineup");
    });
  }
});

describe("POST /config/channels/bulk-tags", () => {

  let dir: string;
  let bulkTags: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-tags-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerBulkRoutes(app);

    bulkTags = findRoute(routes, "post", "/config/channels/bulk-tags");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects an action other than 'add' or 'remove'", async () => {

    const { json, req, res, status } = makeReqRes({ body: { action: "swap", tag: "Sports" } });

    await bulkTags(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /'add' or 'remove'/);
  });

  test("rejects an empty tag", async () => {

    const { json, req, res, status } = makeReqRes({ body: { action: "add", tag: "" } });

    await bulkTags(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /Tag is required/);
  });

  test("rejects a tag that is not in the active vocabulary", async () => {

    const { json, req, res, status } = makeReqRes({ body: { action: "add", tag: "DefinitelyNotAKnownTag" } });

    await bulkTags(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "The tag must be one of the tags in the tag manager.");
  });

  test("appends the playlist reload hint when a tag was applied to channels", async () => {

    // Tags render in the playlist as group-title and tvc-guide-tags, so a bulk retag is a playlist-visible change and the success message says so.
    const { json, req, res } = makeReqRes({ body: { action: "add", tag: "Sports" } });

    await bulkTags(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.ok((body["message"] as string).endsWith(PLAYLIST_HINT), "the success message carries the reload hint");
  });

  test("answers a channels file the store cannot read 409 with the store's refusal, writing nothing", async () => {

    // A directory standing where the channels file belongs fails the store's read for a reason other than absence, so the tag cascade's write is refused. Any
    // file the boot already wrote there is removed first.
    await rm(path.join(dir, "channels.json"), { force: true });
    await mkdir(path.join(dir, "channels.json"));

    const { json, req, res, status } = makeReqRes({ body: { action: "add", tag: "Sports" } });

    await bulkTags(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 409, "a store refusal is a conflict with the file's state");

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.match(body["error"] as string, /^The channels file .+ could not be read \(EISDIR.*\), so nothing was written\.$/, "the body carries the refusal's sentence");
  });

  test("answers a channels file that does not parse 409 with the store's refusal, writing nothing", async () => {

    // Invalid JSON where the channels file belongs, with no backup to recover from, fails the store's parse, so the tag cascade's write is refused. A parse
    // refusal reaches the route wrapper as a read refusal does, so it answers the same status with the store's own sentence. Any backup the boot wrote is removed
    // first, and the boot's file is overwritten.
    const channelsPath = path.join(dir, "channels.json");
    const corrupt = "{ \"channels\": ";

    await rm(channelsPath + ".bak", { force: true });
    await writeFile(channelsPath, corrupt);

    const { json, req, res, status } = makeReqRes({ body: { action: "add", tag: "Sports" } });

    await bulkTags(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 409, "A parse refusal answers the status a read refusal does.");

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.match(body["error"] as string, /^Cannot modify channels \(.+\): file contains invalid JSON\. .+$/, "The body carries the parse refusal's sentence.");
    assert.equal(await readFile(channelsPath, "utf8"), corrupt, "The channels file keeps the bytes the store refused to write over.");
  });
});
