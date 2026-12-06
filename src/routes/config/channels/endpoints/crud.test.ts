/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * crud.test.ts: Integration tests for the channel CRUD endpoints. The priority target is the save, which routes per-field edits to the correct stored entry:
 * identity fields land on the canonical entry, and each source's binding fields on that source's entry. Tests stand up a temporary data directory and
 * exercise the real persistence layer end-to-end - no mocked persistence boundary - so verified behavior matches what production users see.
 */

import type { Express, RequestHandler } from "express";
import { afterEach, beforeEach, describe, test } from "node:test";
import { getChannelSources, getFirstSource, setServiceOrder } from "../../../../config/services/services.ts";
import { initializeUserChannels, mutateChannels } from "../../../../config/channels/store/loadedChannels.ts";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { ChannelSourceChoice } from "../../../../types/index.ts";
import { LOG } from "../../../../utils/index.ts";
import { PLAYLIST_HINT } from "../http/playlistHint.shared.ts";
import { PREDEFINED_CHANNELS } from "../../../../config/channels/catalog.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../../../config/paths.ts";
import { makeReqRes } from "../../../http/express.helpers.ts";
import os from "node:os";
import path from "node:path";
import { readChannels } from "../../../../config/channels/store/channelsFile.ts";
import { readFileSync } from "node:fs";
import { registerCrudRoutes } from "./crud.ts";

/* CapturedRoute mirrors the registration shape of an Express app entry. Keys identify the verb+path combination so tests can look up the registered handler
 * directly instead of routing through a real HTTP server.
 */
interface CapturedRoute {

  handler: RequestHandler;
  method: "delete" | "get" | "patch" | "post" | "put";
  path: string;
}

/* Minimal Express stub. The crud endpoints register via app.get / app.post / app.put / app.delete / app.patch with a string path and a single RequestHandler.
 * We capture each registration in order so tests can dispatch by method+path. Other Express surface area is unused by these endpoints, so we don't model it.
 */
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

/* Resolves a registered handler by method+path. Throws if no match is found so a test that mistypes the path fails loudly instead of skipping silently.
 */
function findRoute(routes: CapturedRoute[], method: CapturedRoute["method"], routePath: string): RequestHandler {

  const route = routes.find((r) => (r.method === method) && (r.path === routePath));

  assert.ok(route, "no route registered for " + method + " " + routePath);

  return route.handler;
}

/* makeFormBody constructs a complete form-body record from per-test overrides. The handler's parseFormBody reads every field, so callers must supply every
 * field even if just to declare it absent (empty string). Centralizing the defaults keeps each test focused on the values that matter for the scenario rather
 * than restating the full shape.
 */
function makeFormBody(overrides: Partial<Record<string, string>> = {}): Record<string, string> {

  return {

    channelNumber: "",
    channelSelector: "",
    guideTitle: "",
    hdhrEnabled: "true",
    logoUrl: "",
    name: "",
    profile: "",
    stationId: "",
    tags: "",
    url: "",
    ...overrides
  };
}

/* makeSaveBody constructs a save's body from the same overrides: the identity fields at the top, and the binding fields as the row of the named source, which is what the
 * edit form posts for the source it shows.
 */
function makeSaveBody(sourceKey: string, overrides: Partial<Record<string, string>> = {}): Record<string, unknown> {

  const { channelSelector, profile, url, ...identity } = makeFormBody(overrides);

  return { ...identity, sources: [{ channelSelector, key: sourceKey, profile, url }] };
}

/* setupTempDataDir builds a fresh temp dir, points the data-dir resolver at it, and runs initializeUserChannels so the in-memory state matches the empty
 * channels.json that the file store will lazily create on first write. Tests use this once per test and rm() in afterEach.
 */
async function setupTempDataDir(): Promise<string> {

  const dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-crud-test-"));

  initializeDataDir(dir);
  await initializeUserChannels();

  return dir;
}

/* Reads channels.json from the temp data dir. Returns the stored entries map (channel-key -> stored fields) by stripping the framework's metadata fields. The
 * file format spreads each channel entry at the top level alongside framework keys (schemaVersion, migrationsApplied, channelSources, tagRegistry). We
 * extract just the channel entries so test assertions can index by channel key without dancing around metadata.
 */
async function readChannelsFile(dir: string): Promise<Record<string, Record<string, unknown>>> {

  try {

    const raw = await readFile(path.join(dir, "channels.json"), "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const result: Record<string, Record<string, unknown>> = {};
    const metaFields = new Set([ "migrationsApplied", "schemaVersion", "channelSources", "tagRegistry" ]);

    for(const [ key, value ] of Object.entries(parsed)) {

      if(!metaFields.has(key) && (typeof value === "object") && (value !== null)) {

        result[key] = value as Record<string, unknown>;
      }
    }

    return result;
  } catch {

    return {};
  }
}

describe("registerCrudRoutes", () => {

  test("registers each RESTful endpoint with the expected verb+path combinations", () => {

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels")), "POST /config/channels");
    assert.ok(routes.find((r) => (r.method === "get") && (r.path === "/config/channels/:key/edit-form")), "GET /config/channels/:key/edit-form");
    assert.ok(routes.find((r) => (r.method === "put") && (r.path === "/config/channels/:key")), "PUT /config/channels/:key");
    assert.ok(routes.find((r) => (r.method === "delete") && (r.path === "/config/channels/:key")), "DELETE /config/channels/:key");
    assert.ok(routes.find((r) => (r.method === "post") && (r.path === "/config/channels/:key/revert")), "POST /config/channels/:key/revert");
    assert.ok(routes.find((r) => (r.method === "patch") && (r.path === "/config/channels/:key")), "PATCH /config/channels/:key");
  });
});

describe("PUT /config/channels/:key on a catalog channel", () => {

  let dir: string;
  let put: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    put = findRoute(routes, "put", "/config/channels/:key");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  /* The form values used by the edit form mirror the resolved display channel. When the user opens the edit dialog for a predefined channel like 'abc' (no
   * variant active), the form is pre-populated with ABC's identity (name "ABC", tags ["Local"]) and the canonical site URL. Tests construct realistic form
   * payloads from those known values so the comparison logic the handler runs is deterministic.
   */

  test("no-op save: submitting unchanged form values does not write a stored override and reports 'No changes to save.'", async () => {

    // Submission matches the resolved display channel exactly. The handler short-circuits via channelMatches and returns the no-op message without writing.
    const formBody = makeSaveBody("abc", { name: "ABC", tags: "Local", url: "https://abc.com/watch-live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "No changes to save.", "no-op message");

    const stored = await readChannelsFile(dir);

    assert.equal(stored["abc"], undefined, "no canonical override should be written for an unchanged save");
  });

  test("identity edit (no variant active): the canonical entry receives an identity-only delta", async () => {

    // The user renames ABC. Since no variant is active for this canonical, the entire delta routes to the canonical entry. The stored entry should carry the
    // renamed identity field only; URL and other binding fields stay absent (they match canonical).
    const formBody = makeSaveBody("abc", { name: "ABC Custom Rename", tags: "Local", url: "https://abc.com/watch-live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /updated successfully/);

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];

    assert.ok(abcEntry, "canonical entry must be written when an identity field changed");
    assert.equal(abcEntry["name"], "ABC Custom Rename", "name override stored on canonical");
    assert.equal(abcEntry["url"], undefined, "URL must not be stored as it matches the canonical default");
  });

  /* The variant-routing tests below lock the rule that when a variant is active and a user submits mixed identity+binding edits, identity values land on
   * the canonical entry and binding values land on the variant entry. A regression that misroutes either direction would silently lose customization or
   * apply the wrong value at resolution time.
   */

  test("identity-vs-binding routing (variant active): identity goes to canonical, binding goes to the variant entry", async () => {

    // Name Hulu first for ABC through the channels file before the test exercises the PUT, rather than through the channel's sources route, because the test surface is
    // the PUT handler. Writing the choice directly stores what naming the source first stores.
    const { mutateChannels } = await import("../../../../config/channels/store/loadedChannels.ts");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    // Submit a save that customizes both an identity field (name -> "ABC Custom") and a binding field (channelSelector -> "ABC-CUSTOM"). The handler must split
    // these between abc (canonical) and abc-hulu (variant).
    const formBody = makeSaveBody("abc-hulu", { channelSelector: "ABC-CUSTOM", name: "ABC Custom", tags: "Local", url: "https://www.hulu.com/live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true, "save should succeed");

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];
    const variantEntry = stored["abc-hulu"];

    // Canonical entry: identity-only. Should have the renamed name field; should NOT have the channelSelector binding field.
    assert.ok(abcEntry, "canonical entry must exist for the identity edit");
    assert.equal(abcEntry["name"], "ABC Custom", "identity field routed to the canonical entry");
    assert.equal(abcEntry["channelSelector"], undefined, "binding field must NOT be written on the canonical entry");

    // Variant entry: binding-only. Should have the channelSelector override; should NOT have the name identity field. canonicalKey may be present (preserved
    // by replaceVariantBinding from the prior entry) but is not an identity field, so it doesn't violate the partition.
    assert.ok(variantEntry, "variant entry must exist for the binding edit");
    assert.equal(variantEntry["channelSelector"], "ABC-CUSTOM", "binding field routed to the variant entry");
    assert.equal(variantEntry["name"], undefined, "identity field must NOT be written on the variant entry");
  });

  test("identity-only edit with a variant active routes nothing to the variant entry (canonical-only write)", async () => {

    // When only identity fields differ, the canonical-relative delta has identity changes but the binding-relative delta against the variant is empty (the
    // user's submitted URL still matches the variant's predefined URL). The handler must NOT create an empty variant override row - it should leave the
    // variant entry alone (no key in the stored map).
    const { mutateChannels } = await import("../../../../config/channels/store/loadedChannels.ts");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    const formBody = makeSaveBody("abc-hulu", { channelSelector: "ABC", name: "ABC Identity Only", tags: "Local", url: "https://www.hulu.com/live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];

    assert.ok(abcEntry, "canonical entry must carry the identity edit");
    assert.equal(abcEntry["name"], "ABC Identity Only");

    // The variant entry must not exist - there's no binding override and no preserved canonicalKey to keep around (the variant didn't have one stored).
    assert.equal(stored["abc-hulu"], undefined, "variant entry must NOT be written when no binding-field override applies");
  });

  test("a save matching the catalog's values collapses the stored override, naming the change a playlist shows", async () => {

    const { mutateChannels } = await import("../../../../config/channels/store/loadedChannels.ts");

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "ABC Override" };
    });

    const formBody = makeSaveBody("abc", { name: "ABC", tags: "Local", url: "https://abc.com/watch-live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.equal(body["message"], "Channel 'abc' updated successfully." + PLAYLIST_HINT, "the stored name left the playlist, so the answer says to reload it");

    const stored = await readChannelsFile(dir);

    assert.equal(stored["abc"], undefined, "an entry holding nothing goes");
  });

  test("forceCapture round-trip: a checked box stores the flag on the canonical entry and a later unchecked save removes it", async () => {

    // A rename goes along with the flag so the second save still leaves an entry, because an entry left empty goes whole, which would prove nothing about how the field
    // itself is stored.
    const setBody = makeSaveBody("abc", { forceCapture: "true", name: "ABC Renamed", tags: "Local", url: "https://abc.com/watch-live" });
    const set = makeReqRes({ body: setBody, params: { key: "abc" } });

    await put(set.req, set.res, () => undefined);

    const afterSet = (await readChannelsFile(dir))["abc"];

    assert.ok(afterSet, "the canonical entry must be written");
    assert.equal(afterSet["forceCapture"], true, "a checked box stores the flag on the canonical entry");

    // Second save with the box clear. The stored delta is replaced wholesale, so the field goes away rather than persisting as an explicit null.
    const clearBody = makeSaveBody("abc", { name: "ABC Renamed", tags: "Local", url: "https://abc.com/watch-live" });
    const clear = makeReqRes({ body: clearBody, params: { key: "abc" } });

    await put(clear.req, clear.res, () => undefined);

    const afterClear = (await readChannelsFile(dir))["abc"];

    assert.ok(afterClear, "the rename override still stands");
    assert.equal(afterClear["name"], "ABC Renamed", "the unrelated override survives the clear");
    assert.equal("forceCapture" in afterClear, false, "unchecking removes the field rather than storing null");
  });

  test("missing key in URL produces a 400 validation error", async () => {

    const { json, req, res, status } = makeReqRes({ body: {}, params: {} });

    await put(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.match(body["error"] as string, /Channel key is required/);
  });

  test("invalid form values produce a 400 with the field-keyed errors map", async () => {

    // Channel name is required by validateChannelName. An empty form name with a valid URL surfaces only the name error.
    const formBody = makeSaveBody("abc", { url: "https://abc.com/watch-live" });
    const { json, req, res, status } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], false);
    assert.ok(body["errors"], "field-keyed errors map should be present");
  });

  test("an optional field present as anything but text answers 400 with the text sentence, leaving the stored override as it was", async () => {

    // The parse would read a guide title of another type as absent, which on an edit is an explicit clear of the override, so the field is refused before it.
    await mutateChannels((data) => {

      data.channels["abc"] = { guideTitle: "Kept Title" };
    });

    const formBody = { ...makeSaveBody("abc", { name: "ABC", tags: "Local", url: "https://abc.com/watch-live" }), guideTitle: 7 };
    const { json, req, res, status } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Each channel field must be text.", success: false });
    assert.equal((await readChannelsFile(dir))["abc"]?.["guideTitle"], "Kept Title", "the stored override is unchanged");
  });

  /* Sibling-variant inference. The earlier identity-vs-binding routing tests above post a row naming the variant. The tests below cover the channel's own row: no
   * channelSources entry exists, but its URL's domain matches a sibling variant. The handler routes per-field and records channelSources[key] = inferred variant. This
   * is the producer-side enforcement of the sibling-variant non-overlap rule documented in types/channels.ts (CanonicalChannel block).
   */

  test("PUT with submitted URL matching a sibling variant's domain (no pre-existing selection) routes per-field and records the redirect", async () => {

    /* User opens the Edit form for ABC (no service selection set). Form pre-populates with the canonical (site URL = abc.com/watch-live). User adds a
     * stationId AND changes the URL to hulu.com/live (intending "default ABC to Hulu"). Expected: stationId lands on the canonical entry, URL is recognized as
     * matching the abc-hulu sibling and is NOT stored on the canonical (binding matches predefined exactly so no variant override is created either),
     * channelSources.abc = "abc-hulu".
     */
    const formBody = makeSaveBody("abc", { name: "ABC", stationId: "20456", tags: "Local", url: "https://www.hulu.com/live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];
    const variantEntry = stored["abc-hulu"];

    assert.ok(abcEntry, "canonical entry must carry the identity edit (stationId)");
    assert.equal(abcEntry["stationId"], "20456", "stationId routed to the canonical entry");
    assert.equal(abcEntry["url"], undefined, "URL must NOT land on the canonical (it matches a sibling variant's domain)");
    assert.equal(abcEntry["channelSelector"], undefined, "channelSelector must NOT land on the canonical");

    assert.equal(variantEntry, undefined, "no variant override created when binding matches predefined exactly");

    const raw = await readFile(path.join(dir, "channels.json"), "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const selections = (parsed["channelSources"] ?? {}) as Record<string, ChannelSourceChoice>;

    assert.deepEqual(selections["abc"], { first: ["abc-hulu"] }, "channelSources records the URL-inferred redirect");
  });

  test("PUT with submitted URL matching a sibling AND a divergent binding field persists the divergence as a variant binding-only override", async () => {

    /* Same as above but the user also customizes channelSelector. The matching sibling abc-hulu has predefined channelSelector "ABC"; the user submits
     * "MyCustomABC". The handler routes the divergent binding to the variant entry, leaving the canonical with identity-only fields.
     */
    const formBody = makeSaveBody("abc", { channelSelector: "MyCustomABC", name: "ABC", stationId: "20456", tags: "Local", url: "https://www.hulu.com/live" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];
    const variantEntry = stored["abc-hulu"];

    assert.deepEqual(abcEntry, { stationId: "20456" }, "canonical retains identity-only delta");
    assert.ok(variantEntry, "variant entry must exist when binding diverges from predefined");
    assert.equal(variantEntry["channelSelector"], "MyCustomABC", "divergent channelSelector persisted as variant binding override");
    assert.equal(variantEntry["url"], undefined, "URL not stored on variant - it matches the predefined Hulu URL");
  });

  test("PUT with a truly custom URL (no sibling match) leaves the full delta on the canonical and names nothing", async () => {

    /* The legitimate Custom-URL case: user enters a URL whose domain matches no sibling variant. The handler treats this as a real custom override - full delta lands on
     * the canonical, and the save names nothing, the group reading a "Custom (domain)" entry via buildServiceGroups Scenario B.
     */
    const formBody = makeSaveBody("abc", { name: "ABC", stationId: "20456", tags: "Local", url: "https://example.com/abc-mirror" });
    const { json, req, res } = makeReqRes({ body: formBody, params: { key: "abc" } });

    await put(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);

    const stored = await readChannelsFile(dir);
    const abcEntry = stored["abc"];

    assert.ok(abcEntry, "canonical entry must exist for the identity edit");
    assert.equal(abcEntry["stationId"], "20456");
    assert.equal(abcEntry["url"], "https://example.com/abc-mirror", "custom URL stays on the canonical when no sibling matches");

    const raw = await readFile(path.join(dir, "channels.json"), "utf8");
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    const selections = (parsed["channelSources"] ?? {}) as Record<string, ChannelSourceChoice>;

    assert.equal(selections["abc"], undefined, "a custom URL names nothing");
  });
});

describe("a custom URL and a revert in the channel's choices", () => {

  /* The rank leads with a custom source, so a save of one names nothing, and any order or switch stands as it was until a save asks otherwise. A revert leaves what the
   * user added and the choices alone, since nothing it clears can be named. Each row walks the same real channel, abcnews, whose catalog canonical sits on Cox.
   */
  let dir: string;
  let put: RequestHandler;
  let revert: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);
    put = findRoute(routes, "put", "/config/channels/:key");
    revert = findRoute(routes, "post", "/config/channels/:key/revert");
  });

  afterEach(async () => {

    setServiceOrder([]);
    await rm(dir, { force: true, recursive: true });
  });

  const CUSTOM_BODY = makeSaveBody("abcnews", { name: "ABC News Live", tags: "News", url: "https://example.test/my-feed" });

  /**
   * Runs one handler over a request naming abcnews.
   * @param handler - The route handler.
   * @param body - The request body.
   */
  async function onAbcNews(handler: RequestHandler, body: Record<string, unknown> = {}): Promise<void> {

    const { json, req, res } = makeReqRes({ body, params: { key: "abcnews" } });

    await handler(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as { success?: boolean }).success, true, "the request succeeds");
  }

  test("a custom URL on a channel with no order names nothing, so the channel follows the list once the URL goes", async () => {

    setServiceOrder([ "direct", "cox", "hulu" ]);

    await onAbcNews(put, CUSTOM_BODY);

    assert.equal(getChannelSources()["abcnews"], undefined, "the rank already leads with the custom source");
    assert.equal(getFirstSource("abcnews"), "abcnews");

    await onAbcNews(put, makeSaveBody("abcnews", { name: "ABC News Live", tags: "News", url: PREDEFINED_CHANNELS["abcnews"]?.url ?? "" }));

    assert.equal(getChannelSources()["abcnews"], undefined, "the save leaves no name behind");
    assert.equal(getFirstSource("abcnews"), "abcnews", "Cox leads while the list ranks it first");

    setServiceOrder([ "direct", "hulu", "cox" ]);

    assert.equal(getFirstSource("abcnews"), "abcnews-hulu", "ranking Hulu above Cox moves the channel, because no name holds it");
  });

  test("a custom URL on a channel with an order leaves that order as it stands", async () => {

    setServiceOrder([ "direct", "cox" ]);

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { first: [ "abcnews-hulu", "abcnews" ] };
    });

    await onAbcNews(put, CUSTOM_BODY);

    assert.deepEqual(getChannelSources()["abcnews"], { first: [ "abcnews-hulu", "abcnews:predefined" ] }, "the original keeps the own row's place under its new key");
  });

  test("a custom URL on a channel with a switched-off source leaves each switch as it stands", async () => {

    setServiceOrder([ "direct", "hulu" ]);

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: [ "abcnews", "abcnews-hulu" ] };
    });

    await onAbcNews(put, CUSTOM_BODY);

    assert.deepEqual(getChannelSources()["abcnews"], { off: [ "abcnews:predefined", "abcnews-hulu" ] }, "the original keeps the own row's switch under its new key");
  });

  test("a revert keeps the custom source and the original it stands beside, each with its names, and a switched-off website stays off", async () => {

    await mutateChannels((data) => {

      data.channels["abc"] = { stationId: "99999" };
      data.channelSources["abc"] = { off: ["abc"] };
      data.channels["abcnews"] = { stationId: "99999", url: "https://example.test/my-feed" };
      data.channelSources["abcnews"] = { first: [ "abcnews", "abcnews-hulu" ], off: ["abcnews:predefined"] };
    });

    await onAbcNews(revert);

    // The channel's own entry is its website, which abcnews has none of, so abc is the row's website: its identity goes and its switch stands.
    const { req, res } = makeReqRes({ body: {}, params: { key: "abc" } });

    await revert(req, res, () => undefined);

    assert.equal("abc" in (await readChannels()).channels, false, "the website's channel reverts");
    assert.deepEqual(getChannelSources()["abc"], { off: ["abc"] }, "the switched-off website stays off");

    assert.deepEqual((await readChannels()).channels["abcnews"], { url: "https://example.test/my-feed" }, "the identity field goes and the custom binding stands");
    assert.deepEqual(getChannelSources()["abcnews"], { first: [ "abcnews", "abcnews-hulu" ], off: ["abcnews:predefined"] });
  });

  test("a save of the catalog's URL ends the custom source, taking its names, and gives the original's names the channel's key, keeping the other names", async () => {

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/my-feed" };
      data.channelSources["abc"] = { first: [ "abc", "abc-hulu" ], off: ["abc:predefined"] };
    });

    const { json, req, res } = makeReqRes({ body: makeSaveBody("abc", { name: "ABC", tags: "Local", url: "https://abc.com/watch-live" }), params: { key: "abc" } });

    await put(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as { message: string }).message, "Channel 'abc' updated successfully.");
    assert.deepEqual((await readChannels()).channelSources["abc"], { first: ["abc-hulu"], off: ["abc"] },
      "the file drops the custom source's abc and gives the original's switch the key");
    assert.deepEqual(getChannelSources()["abc"], { first: ["abc-hulu"], off: ["abc"] }, "and so do the running choices");
  });

  test("a revert keeps a user-keyed variant and every name, and clears a catalog variant's binding", async () => {

    await mutateChannels((data) => {

      data.channels["abcnews-hulu"] = { canonicalKey: "abcnews", channelSelector: "Changed Spelling" };
      data.channels["abcnews-mine"] = { canonicalKey: "abcnews", channelSelector: "Own Spelling", url: "https://www.hulu.com/live" };
      data.channelSources["abcnews"] = { first: [ "abcnews-mine", "abcnews-yttv" ] };
    });

    await onAbcNews(revert);

    const { channels } = await readChannels();

    assert.equal("abcnews-mine" in channels, true, "the source the user added stands");
    assert.equal("abcnews-hulu" in channels, false, "the catalog variant's change goes");
    assert.deepEqual(getChannelSources()["abcnews"], { first: [ "abcnews-mine", "abcnews-yttv" ] });
  });
});

describe("GET /config/channels/:key/edit-form", () => {

  /* The page carries no edit form, so the channel table fetches a channel's form from this route when the user opens Edit. Each row reads the form the route
   * answers in the envelope's data, for each kind of channel the listing holds, and the not-found answer for a key it lacks.
   */
  let dir: string;
  let editForm: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    editForm = findRoute(routes, "get", "/config/channels/:key/edit-form");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  // Dispatches the route for a key and answers the status it set, 200 when it set none, beside the body it sent and the headers it set.
  async function requestEditForm(key: string): Promise<{ body: Record<string, unknown>; headers: unknown[][]; status: unknown }> {

    const { json, req, res, setHeader, status } = makeReqRes({ params: { key } });

    await editForm(req, res, () => undefined);

    return { body: json.mock.calls[0]?.arguments[0] as Record<string, unknown>, headers: setHeader.mock.calls.map((call) => [...call.arguments]),
      status: status.mock.calls[0]?.arguments[0] ?? 200 };
  }

  test("answers a predefined channel's edit form, with no Revert button, in the envelope's data", async () => {

    const { body, headers, status } = await requestEditForm("abc");
    const editor = body["editor"] as string;

    assert.equal(status, 200);
    assert.equal(body["success"], true);
    assert.deepEqual(headers, [[ "Cache-Control", "no-store" ]], "the answer is the channel as it stands, so no cache keeps it");
    assert.ok(editor.startsWith("<div class=\"channel-form\">"), "the answer is what the shell shows, with no table row around it");
    assert.ok(editor.includes("id=\"edit-channel-form-abc\""), "the answer holds abc's form");
    assert.equal(editor.includes("Revert to Defaults"), false, "a channel with no override has no Revert button");
  });

  test("the form lists every source the list holds in the order the next tune walks, a switched-off one in its place, each with its own binding", async () => {

    const rowKeysOf = async (): Promise<string[]> => Array.from(((await requestEditForm("abc")).body["editor"] as string)
      .matchAll(/<li class="source-row[^"]*" data-source-key="([^"]*)"/g), ([ , key ]) => key ?? "");

    assert.equal((await rowKeysOf())[0], "abc", "a channel with no order leads with its own");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: [ "abc-yttv", "abc-hulu" ], off: ["abc-yttv"] };
    });

    const rows = await rowKeysOf();

    assert.deepEqual(rows.slice(0, 2), [ "abc-yttv", "abc-hulu" ], "the first source named leads though it is off");

    const editor = (await requestEditForm("abc")).body["editor"] as string;

    assert.match(editor, /id="edit-url-abc-hulu"[^>]*value="https:\/\/www\.hulu\.com\/live"/, "and each row's fields show that source");
    assert.match(editor, /<input type="checkbox"[^>]*name="on" value="abc-yttv"(?![^>]*checked)/, "a source switched off shows its box off");
    assert.match(editor, /<input type="checkbox"[^>]*name="on" value="abc-hulu"[^>]* checked/, "and one switched on shows its box on");
    assert.equal(editor.includes("data-source-key=\"abc\" data-default-rank=\"0\""), true, "the rows carry the places they take with no order of their own");
  });

  test("answers an override's edit form with its customized value and its Revert button", async () => {

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    const { body, status } = await requestEditForm("abc");
    const editor = body["editor"] as string;

    assert.equal(status, 200);
    assert.match(editor, /id="edit-abc-channelNumber"[^>]*value="7"/, "the form carries the override's channel number");
    assert.ok(editor.includes("Revert to Defaults"), "an override's form has its Revert button");
  });

  test("answers a user channel's edit form", async () => {

    await mutateChannels((data) => {

      data.channels["crud-user-channel"] = { name: "Crud User", url: "https://example.test/crud-user" };
    });

    const { body, status } = await requestEditForm("crud-user-channel");
    const editor = body["editor"] as string;

    assert.equal(status, 200);
    assert.ok(editor.includes("id=\"edit-channel-form-crud-user-channel\""), "the answer holds the user channel's form");
    assert.match(editor, /id="edit-url-crud-user-channel"[^>]*value="https:\/\/example\.test\/crud-user"/, "the form carries the user channel's URL");
  });

  test("answers 404 with the rule for a key the channel list lacks", async () => {

    const { body, status } = await requestEditForm("definitely-not-a-real-channel");

    assert.equal(status, 404);
    assert.equal(body["editor"], undefined, "no form is answered");
    assert.equal(body["error"], "Only a channel in the channel list has an edit form.");
  });
});

describe("DELETE /config/channels/:key and POST /config/channels/:key/revert (validation paths)", () => {

  let dir: string;
  let del: RequestHandler;
  let revert: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    del = findRoute(routes, "delete", "/config/channels/:key");
    revert = findRoute(routes, "post", "/config/channels/:key/revert");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("DELETE rejects deletion of a key that is not a user-defined channel (predefined cannot be deleted)", async () => {

    const { json, req, res, status } = makeReqRes({ params: { key: "abc" } });

    await del(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "Only a channel you added or changed can be deleted.");
  });

  test("DELETE rejects when the key is missing entirely", async () => {

    const { req, res, status } = makeReqRes({ params: {} });

    await del(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
  });

  test("POST /revert rejects when key is not a predefined channel", async () => {

    const { json, req, res, status } = makeReqRes({ params: { key: "definitely-not-a-real-channel" } });

    await revert(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "Only a predefined channel can be reverted to its defaults.");
  });

  test("POST /revert rejects when no override exists for an otherwise-valid predefined key", async () => {

    const { json, req, res, status } = makeReqRes({ params: { key: "abc" } });

    await revert(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["error"], "Only a predefined channel you changed can be reverted to its defaults.");
  });
});

describe("POST /config/channels - profile reference validation", () => {

  let dir: string;
  let create: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    create = findRoute(routes, "post", "/config/channels");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("accepts a channel whose profile names a provider profile", async () => {

    /* The editor save answers the profile-existence question through the single builtin lookup. disneyNow lives in the provider table and never appears in the
     * web UI's profile picker, so an oracle built from that catalog would reject this save as an unknown profile.
     */
    const { json, req, res } = makeReqRes({

      body: { key: "disney-user", name: "Disney Channel", profile: "disneyNow", url: "https://example.com/live.m3u8" }
    });

    await create(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true, "the save succeeds; errors: " + JSON.stringify(body["errors"] ?? body["error"]));
  });

  test("rejects a channel whose profile names nothing at all", async () => {

    // The lookup is wider than the UI catalog, not absent - a name no source owns still draws a field error stating the rule a profile must meet.
    const { json, req, res, status } = makeReqRes({

      body: { key: "bogus-user", name: "Bogus", profile: "noSuchProfileAnywhere", url: "https://example.com/live.m3u8" }
    });

    await create(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;
    const errors = body["errors"] as Record<string, string>;

    assert.equal(errors["profile"], "The profile must be a builtin or custom profile.");
  });
});

describe("POST /config/channels - key validation", () => {

  let dir: string;
  let create: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    create = findRoute(routes, "post", "/config/channels");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects a new channel whose key a channel the user added already holds, stating the key rule", async () => {

    const makeBody = (): Record<string, string> => ({ key: "duplicate-user", name: "Duplicate", url: "https://example.com/live.m3u8" });
    const first = makeReqRes({ body: makeBody() });

    await create(first.req, first.res, () => undefined);

    assert.equal((first.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "the first save adds the channel");

    const { json, req, res, status } = makeReqRes({ body: makeBody() });

    await create(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);

    const errors = (json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["errors"] as Record<string, string>;

    assert.deepEqual(errors, { key: "A new channel's key must differ from the key of every channel you have added or changed." });
  });

  test("creates a channel keyed constructor, a name every object inherits and no channel holds", async () => {

    // The duplicate check asks the store for an own entry, so a key the store holds only through its prototype is a new channel's to take.
    const key = "constructor";
    const { json, req, res } = makeReqRes({ body: { key, name: "Constructor", url: "https://example.com/live.m3u8" } });

    await create(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;
    const stored = await readChannelsFile(dir);

    assert.equal(body["success"], true, "the create succeeds; errors: " + JSON.stringify(body["errors"] ?? body["error"]));
    assert.ok(Object.hasOwn(stored, key), "the channel is stored under its key");
    assert.equal(stored[key]?.["name"], "Constructor", "and carries its name");
  });

  test("a key or a form field that is not text reads as empty, answering the required sentence with 400", async () => {

    const keyCall = makeReqRes({ body: { key: 7, name: "Numbered", url: "https://example.com/live.m3u8" } });

    await create(keyCall.req, keyCall.res, () => undefined);

    assert.equal(keyCall.status.mock.calls[0]?.arguments[0], 400, "a key that is not text answers 400");
    assert.equal((keyCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Channel key is required.");

    const nameCall = makeReqRes({ body: { key: "text-row", name: 7, url: "https://example.com/live.m3u8" } });

    await create(nameCall.req, nameCall.res, () => undefined);

    assert.equal(nameCall.status.mock.calls[0]?.arguments[0], 400, "a name that is not text answers 400");
    assert.deepEqual((nameCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["errors"], { name: "Channel name is required." });
  });

  // The page posts every form field as text, so an optional field of another type is refused before the parse, which would read it as absent.
  for(const [ field, value ] of [

    [ "channelNumber", 7 ],
    [ "channelSelector", 5 ],
    [ "forceCapture", true ],
    [ "guideTitle", 5 ],
    [ "hdhrEnabled", false ],
    [ "logoUrl", 5 ],
    [ "profile", 5 ],
    [ "stationId", 12345 ],
    [ "tags", ["News"] ]
  ] as const) {

    test("an optional " + field + " present as anything but text answers 400 with the text sentence and stores nothing", async () => {

      const { json, req, res, status } = makeReqRes({ body: { [field]: value, key: "typed-field", name: "Typed", url: "https://example.com/live.m3u8" } });

      await create(req, res, () => undefined);

      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: "Each channel field must be text.", success: false });
      assert.equal(Object.keys(await readChannelsFile(dir)).length, 0, "the store holds no entry");
    });
  }

  test("an optional field sent as null reads as absent, and a URL that is not text answers its required sentence", async () => {

    // A field sent as null is not present, so it reads as absent, as a field the request leaves out does.
    const nullCall = makeReqRes({ body: { key: "null-field", name: "Null Field", stationId: null, url: "https://example.com/live.m3u8" } });

    await create(nullCall.req, nullCall.res, () => undefined);

    assert.equal((nullCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "a null optional field saves");

    const urlCall = makeReqRes({ body: { key: "text-url", name: "Typed URL", url: 7 } });

    await create(urlCall.req, urlCall.res, () => undefined);

    assert.equal(urlCall.status.mock.calls[0]?.arguments[0], 400, "a URL that is not text answers 400");
    assert.deepEqual((urlCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["errors"], { url: "URL is required." });
  });
});

describe("forceCapture on the user-channel path (POST /config/channels, PUT /config/channels/:key)", () => {

  let dir: string;
  let create: RequestHandler;
  let put: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    create = findRoute(routes, "post", "/config/channels");
    put = findRoute(routes, "put", "/config/channels/:key");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("create with the box checked stores the flag, and a later save with the box clear removes it", async () => {

    /* A channel with no predefined base never reaches the delta machinery: buildUserChannelFromForm hand-enumerates each field onto a fresh record, and both
     * the create and the standalone-channel replace go through it. No predefined-path test exercises that builder, so this is the assertion that covers it.
     */
    const createBody = makeFormBody({ forceCapture: "true", key: "forced-user", name: "Forced", url: "https://example.com/live.m3u8" });
    const created = makeReqRes({ body: createBody });

    await create(created.req, created.res, () => undefined);

    const createdBody = created.json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(createdBody["success"], true, "the create succeeds; errors: " + JSON.stringify(createdBody["errors"] ?? createdBody["error"]));

    const afterCreate = (await readChannelsFile(dir))["forced-user"];

    assert.ok(afterCreate, "the created record must be written");
    assert.equal(afterCreate["forceCapture"], true, "a checked box stores the flag on the user record");

    // The standalone-channel PUT replaces the record wholesale, so leaving the box clear drops the field.
    const clearBody = makeSaveBody("forced-user", { name: "Forced", url: "https://example.com/live.m3u8" });
    const cleared = makeReqRes({ body: clearBody, params: { key: "forced-user" } });

    await put(cleared.req, cleared.res, () => undefined);

    const afterClear = (await readChannelsFile(dir))["forced-user"];

    assert.ok(afterClear, "the record still exists after the second save");
    assert.equal("forceCapture" in afterClear, false, "unchecking removes the field from the stored record");
  });
});

describe("PATCH /config/channels/:key", () => {

  let dir: string;
  let patch: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    patch = findRoute(routes, "patch", "/config/channels/:key");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("rejects when no inline-edit field is provided and when more than one is provided", async () => {

    const { json: jsonNone, req: reqNone, res: resNone, status: statusNone } = makeReqRes({ body: {}, params: { key: "abc" } });

    await patch(reqNone, resNone, () => undefined);

    assert.equal(statusNone.mock.calls[0]?.arguments[0], 400);
    assert.match((jsonNone.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"] as string, /No field provided/);

    const { json: jsonMulti, req: reqMulti, res: resMulti, status: statusMulti } = makeReqRes({ body: { channelNumber: 5, stationId: "12345" }, params: { key: "abc" } });

    await patch(reqMulti, resMulti, () => undefined);

    assert.equal(statusMulti.mock.calls[0]?.arguments[0], 400);
    assert.match((jsonMulti.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"] as string, /Only one field/);
  });

  test("rejects an out-of-range channelNumber via the shared validator", async () => {

    const { req, res, status } = makeReqRes({ body: { channelNumber: 999999 }, params: { key: "abc" } });

    await patch(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
  });

  test("rejects a channelNumber another channel already uses, naming the channel that holds it", async () => {

    const first = makeReqRes({ body: { channelNumber: 4321 }, params: { key: "abc" } });

    await patch(first.req, first.res, () => undefined);

    assert.equal((first.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "the first channel takes the number");

    const { json, req, res, status } = makeReqRes({ body: { channelNumber: 4321 }, params: { key: "cbs" } });

    await patch(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 400);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Channel 'abc' already uses this channel number.");
  });

  test("accepts a valid channelNumber and persists it as a delta on the canonical entry", async () => {

    const { json, req, res } = makeReqRes({ body: { channelNumber: 7 }, params: { key: "abc" } });

    await patch(req, res, () => undefined);

    const body = json.mock.calls[0]?.arguments[0] as Record<string, unknown>;

    assert.equal(body["success"], true);
    assert.match(body["message"] as string, /Channel number/);

    const abcEntry = (await readChannelsFile(dir))["abc"];

    assert.ok(abcEntry, "canonical entry must exist after patch");
    assert.equal(abcEntry["channelNumber"], 7, "delta must persist the new channel number");
  });

  test("refuses __proto__ with 404 and the change sentence, and no object gains the field", async () => {

    // The key names no channel the catalog or the store holds, so the edit is refused before the store's write, which would otherwise reach the shared prototype.
    const { json, req, res, status } = makeReqRes({ body: { stationId: "12345" }, params: { key: "__proto__" } });

    await patch(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Only a channel in the channel list can be changed.");
    assert.equal(Object.hasOwn(Object.prototype, "stationId"), false, "Object.prototype gains no stationId");
    assert.equal(Object.keys(await readChannelsFile(dir)).length, 0, "the store holds no entry");
  });

  // Each inline editor sends its field in one type, so a value of any other type answers that field's sentence before the write.
  for(const [ description, body, sentence ] of [

    [ "a station ID that is not text", { stationId: 12345 }, "Station ID must be text." ],
    [ "tags that are not a list", { tags: "News" }, "Tags must be a list of text." ],
    [ "a tag list holding something other than text", { tags: [ "News", 7 ] }, "Tags must be a list of text." ],
    [ "a channel number sent as text", { channelNumber: "12" }, "Channel number must be a whole number." ],
    [ "a channel number that is not whole", { channelNumber: 7.5 }, "Channel number must be a whole number." ],
    [ "an HDHomeRun inclusion that is not a boolean", { hdhrEnabled: "false" }, "HDHomeRun inclusion (true/false) is required." ]
  ] as const) {

    test("refuses " + description + " with 400 and its sentence, storing nothing", async () => {

      const { json, req, res, status } = makeReqRes({ body, params: { key: "abc" } });

      await patch(req, res, () => undefined);

      assert.equal(status.mock.calls[0]?.arguments[0], 400);
      assert.deepEqual(json.mock.calls[0]?.arguments[0], { error: sentence, success: false });
      assert.equal(Object.keys(await readChannelsFile(dir)).length, 0, "the store holds no entry");
    });
  }

  test("stores a station ID sanitized and names the stored value in its log line", async (t) => {

    const info = t.mock.method(LOG, "info", () => undefined);
    const { json, req, res } = makeReqRes({ body: { stationId: "  123\u200B45  " }, params: { key: "abc" } });

    await patch(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true);
    assert.equal((await readChannelsFile(dir))["abc"]?.["stationId"], "12345", "the station ID is stored without its padding or invisible character");

    const logged = info.mock.calls.find((call) => (call.arguments[0] === "Inline edit: %s for '%s' set to '%s'."));

    assert.deepEqual(logged?.arguments.slice(1), [ "Station ID", "abc", "12345" ], "the log line names the stored value");
  });

  test("stores tags as the channel form does: trimmed, deduplicated, with empty tags dropped", async () => {

    const { json, req, res } = makeReqRes({ body: { tags: [ " News ", "News", "", "   ", "Sports" ] }, params: { key: "abc" } });

    await patch(req, res, () => undefined);

    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true);
    assert.deepEqual((await readChannelsFile(dir))["abc"]?.["tags"], [ "News", "Sports" ]);
  });

  test("stores tags carrying an invisible character as the channel form stores the same text, without the character", async () => {

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    const patched = makeReqRes({ body: { tags: [ "News\u200B", "\u200BSports", "\u200B" ] }, params: { key: "abc" } });

    await patch(patched.req, patched.res, () => undefined);

    const created = makeReqRes({ body: { key: "form-tags", name: "Form Tags", tags: "News\u200B, \u200BSports, \u200B", url: "https://example.com/live.m3u8" } });

    await findRoute(routes, "post", "/config/channels")(created.req, created.res, () => undefined);

    const stored = await readChannelsFile(dir);

    assert.deepEqual(stored["abc"]?.["tags"], [ "News", "Sports" ], "each tag is stored without its invisible character, and a tag holding nothing else is dropped");
    assert.deepEqual(stored["form-tags"]?.["tags"], [ "News", "Sports" ], "the channel form stores the same tags");
  });
});

describe("PUT and PATCH /config/channels/:key on a key the stores hold or do not hold", () => {

  let dir: string;
  let del: RequestHandler;
  let patch: RequestHandler;
  let put: RequestHandler;

  beforeEach(async () => {

    dir = await setupTempDataDir();

    const { app, routes } = makeMockApp();

    registerCrudRoutes(app);

    del = findRoute(routes, "delete", "/config/channels/:key");
    patch = findRoute(routes, "patch", "/config/channels/:key");
    put = findRoute(routes, "put", "/config/channels/:key");
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("a key neither store holds answers 404 with the change sentence once its body is valid, and the store gains nothing", async () => {

    const key = "not-a-held-channel";
    const formBody = makeSaveBody(key, { name: "Unheld", url: "https://example.com/live.m3u8" });
    const putCall = makeReqRes({ body: formBody, params: { key } });

    await put(putCall.req, putCall.res, () => undefined);

    assert.equal(putCall.status.mock.calls[0]?.arguments[0], 404, "PUT answers 404");
    assert.equal((putCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Only a channel in the channel list can be changed.");

    const patchCall = makeReqRes({ body: { channelNumber: 7 }, params: { key } });

    await patch(patchCall.req, patchCall.res, () => undefined);

    assert.equal(patchCall.status.mock.calls[0]?.arguments[0], 404, "PATCH answers 404");
    assert.equal((patchCall.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Only a channel in the channel list can be changed.");
    assert.equal(Object.keys(await readChannelsFile(dir)).length, 0, "the store holds no entry");

    // The held-key check runs after each route's own validation, so an invalid body on the same key still answers that validation's 400.
    const invalidPut = makeReqRes({ body: makeSaveBody(key), params: { key } });

    await put(invalidPut.req, invalidPut.res, () => undefined);

    assert.equal(invalidPut.status.mock.calls[0]?.arguments[0], 400, "an invalid form answers 400 first");
    assert.ok((invalidPut.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["errors"], "with the field-keyed errors map");

    const emptyPatch = makeReqRes({ body: {}, params: { key } });

    await patch(emptyPatch.req, emptyPatch.res, () => undefined);

    assert.equal(emptyPatch.status.mock.calls[0]?.arguments[0], 400, "a body with no field answers 400 first");
  });

  test("PUT refuses __proto__ with 404 and the change sentence, and no object gains the field", async () => {

    const { json, req, res, status } = makeReqRes({ body: makeSaveBody("__proto__", { name: "Unheld", stationId: "12345", url: "https://example.com/live.m3u8" }),
      params: { key: "__proto__" } });

    await put(req, res, () => undefined);

    assert.equal(status.mock.calls[0]?.arguments[0], 404);
    assert.equal((json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Only a channel in the channel list can be changed.");
    assert.equal(Object.hasOwn(Object.prototype, "stationId"), false, "Object.prototype gains no stationId");
    assert.equal(Object.keys(await readChannelsFile(dir)).length, 0, "the store holds no entry");
  });

  test("a saved key outside the channel key rule is edited by PUT and PATCH and then deleted", async () => {

    // The key rule governs a new name, so a channel saved before the rule stays editable and deletable under the key it holds.
    const key = "My_Channel";

    await mutateChannels((data) => {

      data.channels[key] = { name: "Legacy", url: "https://example.com/legacy.m3u8" };
    });

    const edited = makeReqRes({ body: makeSaveBody(key, { name: "Legacy Renamed", url: "https://example.com/legacy.m3u8" }), params: { key } });

    await put(edited.req, edited.res, () => undefined);

    assert.equal((edited.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "PUT edits the channel");
    assert.equal((await readChannelsFile(dir))[key]?.["name"], "Legacy Renamed", "the edit is stored under the held key");

    const patched = makeReqRes({ body: { stationId: "12345" }, params: { key } });

    await patch(patched.req, patched.res, () => undefined);

    assert.equal((patched.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "PATCH edits the channel");
    assert.equal((await readChannelsFile(dir))[key]?.["stationId"], "12345", "the inline edit is stored under the held key");

    const deleted = makeReqRes({ params: { key } });

    await del(deleted.req, deleted.res, () => undefined);

    assert.equal((deleted.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "DELETE removes the channel");
    assert.equal(Object.hasOwn(await readChannelsFile(dir), key), false, "the store holds no entry under the key");
  });

  test("a PUT issued behind a DELETE of the user-keyed source it names answers with the sentence, and the source does not come back as a channel", async () => {

    const url = "https://example.com/mine.m3u8";

    await mutateChannels((data) => {

      data.channels["abc"] = { stationId: "20456" };
      data.channels["abc-mine"] = { canonicalKey: "abc", url };
    });

    const deletion = makeReqRes({ params: { key: "abc-mine" } });
    const body = { name: "ABC", sources: [{ channelSelector: "Other", key: "abc-mine", url }], stationId: "20456", tags: "Local" };
    const edit = makeReqRes({ body, params: { key: "abc" } });

    await Promise.all([ del(deletion.req, deletion.res, () => undefined), put(edit.req, edit.res, () => undefined) ]);

    assert.equal((deletion.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "the delete applies");
    assert.equal(edit.status.mock.calls[0]?.arguments[0], 400, "the edit is refused");
    assert.equal((edit.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "This channel's sources changed. Open its editor again.");
    assert.equal(Object.hasOwn(await readChannelsFile(dir), "abc-mine"), false, "the store holds no entry under the source's key");
  });

  /* An edit racing a delete of the same user channel. The requests are issued without awaiting, as concurrent requests arrive, and each passes every check
   * made before a write, so the store's queue orders them: the delete's write runs first and the edit's mutation then reads the file the delete left. The
   * delete answers once its write has landed, and the edit's write cannot land before the I/O its own read of the file waits on, so the main file and its .bak
   * read as the delete answers are the ones the delete's write left. The main file and its .bak still holding those bytes once the requests settle is what
   * shows the edit wrote nothing: a write of the same bytes leaves the main file as it was, but its rotation still replaces the .bak.
   */
  for(const [ method, editBody ] of [

    [ "PUT", makeSaveBody("racing-channel", { name: "Racing Rename", url: "https://example.com/racing.m3u8" }) ],
    [ "PATCH", { stationId: "12345" } ]
  ] as const) {

    test("a " + method + " issued behind a DELETE of the same user channel answers 404 with the change sentence and writes nothing", async () => {

      const key = "racing-channel";

      await mutateChannels((data) => {

        data.channels[key] = { name: "Racing", url: "https://example.com/racing.m3u8" };
      });

      const deletion = makeReqRes({ params: { key } });
      const edit = makeReqRes({ body: editBody, params: { key } });
      let deletedBytes: Buffer | undefined;
      let deletedBackup: Buffer | undefined;

      deletion.json.mock.mockImplementation(() => {

        deletedBytes = readFileSync(path.join(dir, "channels.json"));
        deletedBackup = readFileSync(path.join(dir, "channels.json.bak"));
      });

      await Promise.all([ del(deletion.req, deletion.res, () => undefined), (method === "PUT" ? put : patch)(edit.req, edit.res, () => undefined) ]);

      assert.equal((deletion.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["success"], true, "the delete applies");
      assert.equal(edit.status.mock.calls[0]?.arguments[0], 404, "the edit answers 404");
      assert.equal((edit.json.mock.calls[0]?.arguments[0] as Record<string, unknown>)["error"], "Only a channel in the channel list can be changed.");
      assert.ok(deletedBytes, "the delete's answer read the file");
      assert.ok(deletedBackup, "the delete's answer read the .bak");
      assert.deepEqual(await readFile(path.join(dir, "channels.json")), deletedBytes, "the file holds what the delete wrote");
      assert.deepEqual(await readFile(path.join(dir, "channels.json.bak")), deletedBackup, "the .bak holds what the delete's rotation left");
    });
  }
});
