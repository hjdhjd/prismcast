/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.test.ts: Tests for the browse-channels modal endpoint. Every supported action ('add', 'enable', 'switch', 'remove') is dispatched from a single
 * batch. Coverage focuses on the validation surface, the no-op response, the per-entry error reporting (missing fields, invalid URLs, an unheld canonical key,
 * a composed key outside the channel key rule, a field that is not text, an unknown action, a missing service, a new variant's unusable URL), the refusal of
 * an entry that is not an object, the service-list warning an applied add carries, and the unsaved-change warning a success carries when the configuration
 * file refuses the predefined-list write. Each skip is asserted by its effect, because the per-entry errors reach no response.
 */

import type { Express, RequestHandler } from "express";
import { LOG, generateChannelKey } from "../../../../utils/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getChannelSources, setServiceOrder } from "../../../../config/services/services.ts";
import { initializeUserChannels, mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mkdir, mkdtemp, rm } from "node:fs/promises";
import { UNSAVED_CHANGE_WARNING } from "../../http/envelope.ts";
import assert from "node:assert/strict";
import { format } from "node:util";
import { initializeDataDir } from "../../../../config/paths.ts";
import { isPredefinedChannelDisabled } from "../../../../config/channels/pageState.ts";
import { isUserChannel } from "../../../../config/channels/userChannels.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { promoteSource } from "../../../../config/channels/store/storedSources.ts";
import { registerBrowseRoutes } from "./browse.ts";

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

describe("registerBrowseRoutes", () => {

  test("registers POST /config/channels/modify", () => {

    const { app, routes } = makeMockApp();

    registerBrowseRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/modify")));
  });
});

describe("POST /config/channels/modify", () => {

  let dir: string;
  let modify: RequestHandler;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-browse-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();

    const { app, routes } = makeMockApp();

    registerBrowseRoutes(app);

    modify = findRoute(routes, "post", "/config/channels/modify");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when channels is missing", async () => {

    const { json, req, res, status } = makeReqRes({ body: {} });

    await modify(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /No channels provided/);
  });

  test("rejects when channels is not an array", async () => {

    const { req, res, status } = makeReqRes({ body: { channels: "not-an-array" } });

    await modify(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
  });

  test("rejects when channels is an empty array", async () => {

    const { json, req, res, status } = makeReqRes({ body: { channels: [] } });

    await modify(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["error"] as string, /No channels provided/);
  });

  test("returns 'No changes made.' when given an entry that produces no effect (add with no name/url)", async () => {

    // Per-entry validation failures are intentionally non-fatal: a bulk browse batch applies its valid entries and silently drops the invalid ones, so an entry
    // with no add/switch/remove effect leaves nothing counted and the envelope deliberately reports only the success counts with 'No changes made.' here.
    const { json, req, res } = makeReqRes({ body: { channels: [{ action: "add" }] } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes made.");
  });

  test("counts and reports added channels in the success message", async () => {

    const channels = [{ action: "add", name: "My New Channel", url: "https://example.com/live" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /Added 1 channel/);
  });

  test("counts and reports a switch action", async () => {

    const channels = [{ action: "switch", canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", serviceSlug: "hulu", url: "https://www.hulu.com/live" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /Added this service as a source for 1 channel\./);
  });

  test("an enable whose predefined-list write the configuration file refuses answers its success with the unsaved-change warning", async () => {

    // A directory standing where the configuration file belongs fails the store's read, so the enable applies to the running configuration alone, while the
    // channels file the enable also writes is one the refusal does not touch. Any file the boot already wrote there is removed first.
    await rm(path.join(dir, "config.json"), { force: true });
    await mkdir(path.join(dir, "config.json"));

    const channels = [{ action: "enable", canonicalKey: "abc", channelSelector: "ABC", serviceSlug: "hulu", url: "https://www.hulu.com/live" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /^Enabled 1 channel\./);
    assert.equal(body["persistenceWarning"], UNSAVED_CHANGE_WARNING);
  });

  test("an enable whose predefined-list write lands answers its success with no unsaved-change warning", async () => {

    const channels = [{ action: "enable", canonicalKey: "abc", channelSelector: "ABC", serviceSlug: "hulu", url: "https://www.hulu.com/live" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /^Enabled 1 channel\./);
    assert.equal(body["persistenceWarning"], undefined);
  });

  test("an enable counts apart from a switch, its sentence between the source sentence and the turn-off, and the log line names the count", async (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const url = "https://www.hulu.com/live";
    const channels = [
      { action: "switch", canonicalKey: "amcthrillers", channelSelector: "AMC Thrillers", serviceSlug: "hulu", url },
      { action: "enable", canonicalKey: "abc", channelSelector: "ABC", serviceSlug: "hulu", url },
      { action: "enable", canonicalKey: "nbc", channelSelector: "NBC", serviceSlug: "hulu", url },
      { action: "remove", canonicalKey: "abcnews", serviceSlug: "hulu" }
    ];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.match(body["message"] as string, /^Added this service as a source for 1 channel\. Enabled 2 channels\. Turned this service off for 1 channel\./);
    assert.ok(info.mock.calls.some(({ arguments: logged }) => format(...logged) ===
      "Browse channels completed: 0 added, 1 added as a source, 2 enabled, 1 turned off, 0 deleted."));
  });

  test("a server exception answers 500 with the route's whole sentence", async () => {

    const { json, req, res, status } = makeReqRes({ body: { channels: [{ get action(): never {

      throw new Error("The channel file could not be read");
    } }] } });

    await modify(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 500);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Failed to apply the changes: The channel file could not be read");
  });

  test("rejects a switch entry that is missing canonicalKey but still returns 200 with no changes", async () => {

    // Per-entry validation failures are intentionally non-fatal, so when nothing succeeds the envelope deliberately returns 200 with the no-changes message.
    const channels = [{ action: "switch", channelSelector: "ABC", name: "ABC", serviceSlug: "hulu" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes made.");
  });

  test("rejects an add entry that is missing the URL", async () => {

    const channels = [{ action: "add", name: "My Channel" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true, "envelope still success even when per-entry validation fails");
    assert.equal(body["message"], "No changes made.");
  });

  test("rejects an add entry with an invalid URL (validateChannelUrl path)", async () => {

    const channels = [{ action: "add", name: "My Channel", url: "definitely not a url" }];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes made.");
  });

  test("skips a switch, an enable or a remove whose canonical key no store holds, writing no variant and no choice", async () => {

    // Each action acts on a channel the listing holds, so a canonical key neither the catalog nor the store holds is skipped before any write.
    const canonicalKey = "not-a-held-channel";
    const channels = [ "switch", "enable", "remove" ].map((action) => ({ action, canonicalKey, name: "Unheld", serviceSlug: "hulu", url: "https://www.hulu.com/live" }));
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes made.", "every entry is skipped");
    assert.equal(isUserChannel(canonicalKey + "-hulu"), false, "no variant is written");
    assert.equal(getChannelSources()[canonicalKey], undefined, "no choice is written");
  });

  test("skips a switch or an add whose composed key falls outside the channel key rule", async () => {

    /* Every key browse composes meets the channel key rule. The switch names the held canonical abc on a slug outside the rule, the add's name generates abc,
     * which the catalog holds, so its composed variant key carries the same slug, and the last switch names a held canonical saved before the rule.
     */
    await mutateChannels((data) => {

      data.channels["Legacy_Key"] = { name: "Legacy", url: "https://example.com/legacy.m3u8" };
    });

    const channels = [
      { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "My_Slug", url: "https://www.hulu.com/live" },
      { action: "add", name: "ABC", serviceSlug: "My_Slug", url: "https://www.hulu.com/live" },
      { action: "switch", canonicalKey: "Legacy_Key", name: "Legacy", serviceSlug: "hulu", url: "https://www.hulu.com/live" }
    ];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes made.", "every entry is skipped");
    assert.equal(isUserChannel("abc-My_Slug"), false, "no variant is written under the slug");
    assert.equal(isUserChannel("Legacy_Key-hulu"), false, "no variant is written under the held key");
    assert.equal(getChannelSources()["abc"], undefined, "no choice is written for abc");
    assert.equal(getChannelSources()["Legacy_Key"], undefined, "no choice is written for the held key");
  });

  test("an entry field that is not text reads as empty, skipping the entry", async () => {

    const channels = [
      { action: "add", name: 7, url: "https://example.com/live" },
      { action: "add", name: "Numbered URL", url: ["https://example.com/live"] },
      { action: "switch", canonicalKey: 7, name: "ABC", serviceSlug: "hulu" },
      { action: "remove", canonicalKey: ["abc"], name: "ABC", serviceSlug: "hulu" }
    ];
    const { json, req, res, status } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    assert.equal(status.mock.calls.length, 0, "the batch answers 200");
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "No changes made.", "every entry is skipped");
  });

  for(const [ description, entry ] of [ [ "null", null ], [ "text", "abc" ], [ "a number", 5 ], [ "a list", ["abc"] ] ] as const) {

    test("refuses a batch carrying an entry that is " + description + " with 400, writing none of its entries", async () => {

      const channels = [ { action: "add", name: "Object Entry", url: "https://example.com/live" }, entry ];
      const { json, req, res, status } = makeReqRes({ body: { channels } });

      await modify(req, res, () => undefined);

      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Each channel entry must be a JSON object.", success: false });
      assert.equal(isUserChannel(generateChannelKey("Object Entry")), false, "the batch's object entry is not written");
    });
  }

  test("skips an entry whose action the batch does not know, adding no channel", async () => {

    // Each entry carries a name and a usable URL, so only the action check keeps it from applying as an add.
    const channels = [
      { action: "rename", name: "Renamed Channel", url: "https://example.com/live" },
      { action: " add", name: "Padded Action", url: "https://example.com/live" },
      { action: 7, name: "Numbered Action", url: "https://example.com/live" }
    ];
    const { json, req, res } = makeReqRes({ body: { channels } });

    await modify(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "No changes made.", "every entry is skipped");

    for(const name of [ "Renamed Channel", "Padded Action", "Numbered Action" ]) {

      assert.equal(isUserChannel(generateChannelKey(name)), false, name + " is not added");
    }
  });

  // A choice stands on abc, so a remove that applied would show in it, and each switch or enable carries a usable URL for the variant it would create, so only the
  // service check keeps it from applying.
  for(const [ description, entry ] of [

    [ "a switch whose service is a number", { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: 7, url: "https://www.hulu.com/live" } ],
    [ "an enable whose service is a list", { action: "enable", canonicalKey: "abc", name: "ABC", serviceSlug: ["hulu"], url: "https://www.hulu.com/live" } ],
    [ "a switch naming no service", { action: "switch", canonicalKey: "abc", name: "ABC", url: "https://www.hulu.com/live" } ],
    [ "a remove whose service is a number", { action: "remove", canonicalKey: "abc", name: "ABC", serviceSlug: 7 } ]
  ] as const) {

    test("skips " + description + ", writing no variant and leaving the choice as it stood", async () => {

      await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

      const { json, req, res } = makeReqRes({ body: { channels: [entry] } });

      await modify(req, res, () => undefined);

      assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "No changes made.");
      assert.equal(isUserChannel("abc-"), false, "no variant is written under an empty slug");
      assert.deepEqual(getChannelSources()["abc"], { first: ["abc-hulu"] }, "the choice stands");
      assert.equal(isPredefinedChannelDisabled("abc"), false, "the channel stays enabled");
    });
  }

  // No variant of abc exists on the slug, so each entry would create one, and a switch onto an existing variant needs no URL.
  for(const [ description, entry ] of [

    [ "a switch whose URL is a number", { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "zzz", url: 7 } ],
    [ "a switch whose URL is malformed", { action: "switch", canonicalKey: "abc", name: "ABC", serviceSlug: "zzz", url: "definitely not a url" } ],
    [ "an enable with no URL", { action: "enable", canonicalKey: "abc", name: "ABC", serviceSlug: "zzz" } ]
  ] as const) {

    test("skips " + description + " onto a service with no variant, writing no variant and no choice", async () => {

      const { json, req, res } = makeReqRes({ body: { channels: [entry] } });

      await modify(req, res, () => undefined);

      assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["message"], "No changes made.");
      assert.equal(isUserChannel("abc-zzz"), false, "no variant is written");
      assert.equal(getChannelSources()["abc"], undefined, "no choice is written");
    });
  }

  test("the service-list warning reads the sanitized URL of the first add the batch applied", async () => {

    // The first entry the batch marks as an add carries no URL and is skipped, and the add that applies carries no action, so only the applied add names the
    // service the list leaves out.
    setServiceOrder(["sling"]);

    try {

      const channels = [ { action: "add", name: "Skipped Add" }, { name: "Hulu Add", url: "  https://www.hulu.com/live  " } ];
      const { json, req, res } = makeReqRes({ body: { channels } });

      await modify(req, res, () => undefined);

      const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

      assert.match(body["message"] as string, /Added 1 channel/);
      assert.deepEqual(body["serviceWarning"], { serviceLabel: "Hulu", serviceTag: "hulu" });
    } finally {

      setServiceOrder([]);
    }
  });
});
