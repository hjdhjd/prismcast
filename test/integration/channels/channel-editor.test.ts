/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-editor.test.ts: HTTP-level integration coverage for the channel editor's one write and its Revert: PUT /config/channels/:key saving a channel's identity, each
 * source's binding, its order and its switches together, and POST /config/channels/:key/revert. The rows read what each route leaves in channels.json, because the stored
 * shape is what decides which source a tune reaches and whether a channel keeps following the service list.
 */

import { bootApp, createIntegrationContext, initializePersistence, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getChannelAvailability, getChannelSource, getEffectiveOrder, getResolvedChannel, getSourceDomain, getSourceLabel, listChannelSources,
  mutateServiceOrder } from "../../../src/config/services/services.ts";
import type { BootedApp } from "../../helpers/integration.helpers.ts";
import type { ChannelSourceChoice } from "../../../src/types/index.ts";
import { PLAYLIST_HINT } from "../../../src/routes/config/channels/http/playlistHint.shared.ts";
import assert from "node:assert/strict";
import fs from "node:fs";
import { markSourcePlayed } from "../../../src/config/services/health/sourceHealth.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";

// The list most rows run under, which holds four of abc's sources and leaves out the rest of them.
const LIST = [ "direct", "cox", "hulu", "yttv" ];

// The order those sources take under it, and the sources' catalog bindings.
const LISTED_ORDER = [ "abc", "abc-cox", "abc-hulu", "abc-yttv" ];
const ABC_URL = "https://abc.com/watch-live";
const COX_URL = "https://watchtv.cox.com/listings";
const HULU_URL = "https://www.hulu.com/live";

// A channel's entries in the file, keyed by channel, beside the metadata the file carries.
type ChannelsFile = Record<string, Record<string, unknown>> & { channelSources?: Record<string, ChannelSourceChoice> };

// The answer a save gives, the fields these rows read.
interface SaveAnswer {

  error?: string;
  errors?: Record<string, string>;
  key?: string;
  message?: string;
  patch?: { rows: { key: string }[] };
  serviceWarning?: { serviceLabel: string; serviceTag: string };
  success: boolean;
}

/**
 * Sends a save for a channel.
 * @param app - The booted app.
 * @param key - The channel key the request names.
 * @param body - The request body.
 * @returns The response's status and body.
 */
async function putSave(app: BootedApp, key: string, body: Record<string, unknown>): Promise<{ body: SaveAnswer; status: number }> {

  const response = await fetch(app.urlFor("/config/channels/" + key), { body: JSON.stringify(body), headers: { "content-type": "application/json" }, method: "PUT" });

  return { body: await response.json() as SaveAnswer, status: response.status };
}

/**
 * Sends a revert for a channel.
 * @param app - The booted app.
 * @param key - The channel key the request names.
 * @returns The response's status and body.
 */
async function postRevert(app: BootedApp, key: string): Promise<{ body: SaveAnswer; status: number }> {

  const response = await fetch(app.urlFor("/config/channels/" + key + "/revert"), { method: "POST" });

  return { body: await response.json() as SaveAnswer, status: response.status };
}

// Identity as abc's catalog entry reads it, over which a row states what it changes, as the form posts each field.
const abcIdentity = (changes: Record<string, unknown> = {}): Record<string, unknown> => ({ name: "ABC", tags: "Local", ...changes });

// A row of abc's catalog variant on Hulu as the form shows it, over which a row states what it changes.
const huluRow = (changes: Record<string, string> = {}): Record<string, string> => ({ channelSelector: "ABC", key: "abc-hulu", profile: "", url: HULU_URL, ...changes });

// A row of abc's own catalog binding, over which a row states what it changes.
const abcRow = (changes: Record<string, string> = {}): Record<string, string> => ({ channelSelector: "", key: "abc", profile: "", url: ABC_URL, ...changes });

describe("PUT /config/channels/:key - the body", () => {

  for(const [ field, value ] of [ [ "url", ABC_URL ], [ "profile", "keyboardF" ], [ "channelSelector", "ABC" ], [ "url", "" ] ] as const) {

    test("a top-level " + field + " reading '" + value + "' is refused by name and writes nothing", async (t) => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);
      const rename = t.mock.method(fs.promises, "rename");
      const { body, status } = await putSave(app, "abc", abcIdentity({ [field]: value, name: "Renamed" }));

      assert.equal(status, 400);
      assert.equal(body.error, "A channel's URL, profile and selector belong under sources.");
      assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
    });
  }

  for(const [ description, field, value, sentence ] of [

    [ "sources that are not a list", "sources", { key: "abc" }, "sources must be an array." ],
    [ "an order that is not a list", "order", "abc", "order must be an array." ],
    [ "switches that are not a list", "off", "abc", "off must be an array." ],
    [ "removals that are not a list", "remove", "abc", "remove must be an array." ],
    [ "a reset that is not a boolean", "reset", "true", "reset must be true or false." ],
    [ "a row that is not an object", "sources", ["abc"], "Each source must be one of the channel's sources." ],
    [ "a row whose selector is not text", "sources", [{ channelSelector: 7, key: "abc", url: ABC_URL }], "Each channel field must be text." ],
    [ "a row whose profile is not text", "sources", [{ key: "abc", profile: 7, url: ABC_URL }], "Each channel field must be text." ],
    [ "a row naming a source the channel does not list", "sources", [{ key: "cbs-hulu", url: HULU_URL }], "Each source must be one of the channel's sources." ],
    [ "a row with no key", "sources", [{ url: HULU_URL }], "Each source must be one of the channel's sources." ],
    [ "two rows naming one source", "sources", [ huluRow(), huluRow() ], "A source can be named only once." ],
    [ "an order naming a source the channel does not list", "order", ["cbs-hulu"], "Each source must be one of the channel's sources." ],
    [ "an order naming one source twice", "order", [ "abc", "abc" ], "A source can be named only once." ],
    [ "switches naming a source the channel does not list", "off", ["cbs-hulu"], "Each source must be one of the channel's sources." ],
    [ "an order placing a source the list leaves out", "order", [ "abc-sling", "abc" ], "This channel's sources changed. Open its editor again." ],
    [ "anchors that are not an object", "anchors", ["abc"], "anchors must map each source to true or false." ],
    [ "an anchor that is not true or false", "anchors", { abc: "yes" }, "anchors must map each source to true or false." ],
    [ "anchors naming a source the channel does not list", "anchors", { "cbs-hulu": true }, "Each source must be one of the channel's sources." ],
    [ "an anchor under an inherited name", "anchors", JSON.parse("{ \"__proto__\": true }") as unknown, "Each source must be one of the channel's sources." ]
  ] as const) {

    test(description + " answers 400 with its sentence and writes nothing", async (t) => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);

      try {

        await mutateServiceOrder(LIST);

        const rename = t.mock.method(fs.promises, "rename");
        const { body, status } = await putSave(app, "abc", abcIdentity({ [field]: value, name: "Renamed" }));

        assert.equal(status, 400);
        assert.equal(body.error, sentence);
        assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
      } finally {

        await mutateServiceOrder([]);
      }
    });
  }

  test("a row's errors are keyed by its source and field, each opening with the source's name, beside the identity errors", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const { body, status } = await putSave(app, "abc", { name: "", sources: [ huluRow({ url: "" }), abcRow({ profile: "noSuchProfileAnywhere" }) ] });

    assert.equal(status, 400);
    assert.deepEqual(body.errors, {

      "abc-hulu.url": "Hulu: URL is required.",
      "abc.profile": "ABC.com: The profile must be a builtin or custom profile.",
      "name": "Channel name is required."
    });
  });

  test("a row of the channel's predefined source stands when it shows the catalog's values and is refused when it does not", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/mine" };
    });

    const predefinedRow = abcRow({ key: "abc:predefined" });
    const shown = await putSave(app, "abc", abcIdentity({ sources: [predefinedRow], stationId: "20456" }));

    assert.equal(shown.status, 200, "the row changes nothing, so the identity edit saves");

    const refused = await putSave(app, "abc", abcIdentity({ sources: [{ ...predefinedRow, url: "https://abc.com/another-page" }] }));

    assert.equal(refused.status, 400);
    assert.deepEqual(Object.keys(refused.body.errors ?? {}), ["abc:predefined.url"]);
    assert.match(refused.body.errors?.["abc:predefined.url"] ?? "", /: This is the channel's predefined source, so its values cannot change here\.$/);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["abc"], { stationId: "20456", url: "https://example.test/mine" }, "the custom binding stands through each");
  });

  test("a save names its channel by any of its keys, so a variant's key saves the channel and leaves the variant's entry alone", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const { body, status } = await putSave(app, "abc-hulu", abcIdentity({ name: "Renamed", sources: [huluRow()] }));

    assert.equal(status, 200);
    assert.equal(body.key, "abc");

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["abc"], { name: "Renamed" });
    assert.equal("abc-hulu" in file, false);
  });
});

describe("PUT /config/channels/:key - nothing changed", () => {

  test("the channel as it stands, every row, and an order and switches as they read answer so, with no write", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "Mine" };
        data.channelSources["abc"] = { first: ["abc-hulu"], off: ["abc-yttv"] };
      });

      const rename = t.mock.method(fs.promises, "rename");
      const rows = [ huluRow({ channelSelector: "Mine" }), abcRow() ];
      const order = [ "abc-hulu", "abc", "abc-cox", "abc-yttv" ];

      for(const asked of [ {}, { order }, { off: ["abc-yttv"] }, { off: ["abc-yttv"], order } ]) {

        // eslint-disable-next-line no-await-in-loop -- each save reads the file the one before it left.
        const { body, status } = await putSave(app, "abc", abcIdentity({ sources: rows, ...asked }));

        assert.equal(status, 200);
        assert.equal(body.message, "No changes to save.");
        assert.equal(body.patch, undefined, "no row needs rendering");
      }

      assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a reset on a channel holding no order of its own writes nothing, and a body holding only its identity reads the stored binding", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/mine" };
    });

    const rename = t.mock.method(fs.promises, "rename");

    for(const body of [ abcIdentity(), abcIdentity({ reset: true }) ]) {

      // eslint-disable-next-line no-await-in-loop -- each save reads the file the one before it left.
      assert.equal((await putSave(app, "abc", body)).body.message, "No changes to save.");
    }

    assert.equal(rename.mock.callCount(), 0);
  });

  test("a save changing only an anchor writes it, and the same anchors posted again answer no change with no write", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const saved = await putSave(app, "abc", abcIdentity({ anchors: { "abc-hulu": true } }));

      assert.equal(saved.body.message?.startsWith("Channel 'abc' updated successfully."), true, JSON.stringify(saved.body));
      assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { anchors: { "abc-hulu": true } });

      const rename = t.mock.method(fs.promises, "rename");

      assert.equal((await putSave(app, "abc", abcIdentity({ anchors: { "abc-hulu": true } }))).body.message, "No changes to save.");
      assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  for(const [ description, asked ] of [

    [ "a changed identity field", { stationId: "20456" } ],
    [ "a changed row", { sources: [huluRow({ channelSelector: "Other" })] } ],
    [ "a moved order", { order: [ "abc-yttv", "abc" ] } ],
    [ "a switch", { off: ["abc-yttv"] } ]
  ] as const) {

    test(description + " is a change", async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);

      try {

        await mutateServiceOrder(LIST);

        assert.equal((await putSave(app, "abc", abcIdentity(asked))).body.message?.startsWith("Channel 'abc' updated successfully."), true);
      } finally {

        await mutateServiceOrder([]);
      }
    });
  }
});

describe("PUT /config/channels/:key - what a save writes", () => {

  test("identity, two rows, an order and a switch land in one write, which leaves each on its own entry", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const rename = t.mock.method(fs.promises, "rename");
      const { body, status } = await putSave(app, "abc", abcIdentity({

        name: "Renamed",
        off: ["abc-yttv"],
        order: [ "abc-hulu", "abc", "abc-cox", "abc-yttv" ],
        sources: [ abcRow({ channelSelector: "Own" }), huluRow({ channelSelector: "Mine" }) ]
      }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.patch?.rows.map((row) => row.key), ["abc"]);

      const writes = rename.mock.calls.filter((call) => String(call.arguments[1]).endsWith("channels.json"));

      assert.equal(writes.length, 1, "the save is one write of the channels file");

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file["abc"], { channelSelector: "Own", name: "Renamed" }, "the channel's entry holds its identity and its own binding");
      assert.equal(file["abc-hulu"]?.["channelSelector"], "Mine", "the source's entry holds its binding");
      assert.equal(file["abc-hulu"]["name"], undefined, "and none of the identity");
      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-hulu"], off: ["abc-yttv"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("with no row for the channel itself its stored binding stands, and an empty catalog delta deletes the entry", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "Renamed", url: "https://example.test/mine" };
    });

    assert.equal((await putSave(app, "abc", abcIdentity({ name: "Renamed Again" }))).status, 200);

    const kept = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(kept["abc"], { name: "Renamed Again", url: "https://example.test/mine" }, "the binding the body did not name stands");

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [abcRow()] }))).status, 200);
    assert.equal("abc" in (await readPersistedJson(ctx, "channels.json") as ChannelsFile), false, "values matching the catalog collapse to no entry");
  });

  test("a catalog variant's row stores what differs from the catalog, replacing what it held, and a row matching the catalog leaves no entry", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "Mine", url: "https://www.hulu.com/live/old" };
    });

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [huluRow({ channelSelector: "Other" })] }))).status, 200);

    const changed = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.equal(changed["abc-hulu"]?.["channelSelector"], "Other");
    assert.equal("url" in (changed["abc-hulu"] ?? {}), false, "the URL the row returned to the catalog's goes");

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [huluRow()] }))).status, 200);
    assert.equal("abc-hulu" in (await readPersistedJson(ctx, "channels.json") as ChannelsFile), false, "a row matching the catalog leaves no entry");
  });

  test("a user-keyed variant's row stores its whole binding, so a change to its selector alone keeps its URL and its tie to the channel", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const url = "https://example.test/mine";

    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", channelSelector: "Own Spelling", url };
    });

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [{ channelSelector: "Other", key: "abc-mine", profile: "", url }] }))).status, 200);

    const changed = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(changed["abc-mine"], { canonicalKey: "abc", channelSelector: "Other", url });

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [{ channelSelector: "", key: "abc-mine", profile: "", url }] }))).status, 200);

    const emptied = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(emptied["abc-mine"], { canonicalKey: "abc", url }, "an emptied selector is absent, with no null");
  });

  test("a channel the user added replaces its record whole, and its variant takes its own row", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", stationId: "12345", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", url: "https://example.test/other" };
    });

    const { status } = await putSave(app, "mine", { name: "Renamed", sources: [ { key: "mine", url: "https://example.test/mine" },
      { channelSelector: "Spelled", key: "mine-my", url: "https://example.test/other" } ] });

    assert.equal(status, 200);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["mine"], { name: "Renamed", url: "https://example.test/mine" }, "the station ID the body left empty goes with the replace");
    assert.deepEqual(file["mine-my"], { canonicalKey: "mine", channelSelector: "Spelled", url: "https://example.test/other" });
  });
});

describe("PUT /config/channels/:key - a URL on a sibling's service", () => {

  test("the typed URL wins over what the sibling stored, the channel's entry keeps its identity, and the sibling leads", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const typed = "https://www.hulu.com/live/typed";

    await mutateChannels((data) => {

      data.channels["abc-hulu"] = { canonicalKey: "abc", channelSelector: "Stored", url: "https://www.hulu.com/live/stored" };
    });

    const { status } = await putSave(app, "abc", abcIdentity({ sources: [abcRow({ url: typed })], stationId: "20456" }));

    assert.equal(status, 200);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["abc"], { stationId: "20456" }, "the channel's entry holds no binding, so the normalizer finds nothing to heal");
    assert.equal(file["abc-hulu"]?.["url"], typed, "the sibling holds the typed URL over the one it stored");
    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-hulu"] });
  });

  test("the order the same save asks for applies after the sibling leads, and so do its switches", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const { status } = await putSave(app, "abc", abcIdentity({ off: ["abc-hulu"], order: [ "abc-cox", "abc", "abc-hulu", "abc-yttv" ],
        sources: [abcRow({ url: HULU_URL })] }));

      assert.equal(status, 200);

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-cox"], off: ["abc-hulu"] }, "the asked order and switch stand over what the routing named");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a user-keyed sibling takes the row's whole binding, with its tie to the channel", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const typed = "https://example.test/typed";

    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", channelSelector: "Own Spelling", url: "https://example.test/mine" };
    });

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [abcRow({ channelSelector: "Typed", url: typed })] }))).status, 200);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.equal("abc" in file, false, "the channel's entry holds nothing");
    assert.deepEqual(file["abc-mine"], { canonicalKey: "abc", channelSelector: "Typed", url: typed });
    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-mine"] });
  });

  test("a field the row left as the channel's catalog value is no clear against the sibling's own", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    // The row's selector reads empty, as abc's catalog entry does, and the sibling's catalog selector is its own.
    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [abcRow({ url: "https://www.hulu.com/live/typed" })] }))).status, 200);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["abc-hulu"], { url: "https://www.hulu.com/live/typed" }, "the sibling's catalog selector stands, with no null over it");
  });
});

describe("PUT /config/channels/:key - the order a save stores", () => {

  test("a change to a following channel's URL or identity names no source, with or without the order the form shows", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      for(const asked of [

        { name: "Renamed" },
        { sources: [abcRow({ url: "https://abc.com/fixed" })] },
        { sources: [huluRow({ url: "https://www.hulu.com/live/fixed" })] },
        { order: LISTED_ORDER, sources: [huluRow({ url: "https://www.hulu.com/live/moved" })] },
        { order: LISTED_ORDER, sources: [abcRow({ url: "https://abc.com/moved" })] }
      ]) {

        // eslint-disable-next-line no-await-in-loop -- each save reads the file the one before it left.
        const { status } = await putSave(app, "abc", abcIdentity(asked));

        assert.equal(status, 200);

        // eslint-disable-next-line no-await-in-loop -- each save reads the file the one before it left.
        const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

        assert.equal(file.channelSources?.["abc"], undefined, "no name holds the channel, so it keeps following the list");
      }
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a name change leaves the channel's own order and switches exactly as they stand", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: ["abc-yttv"], off: ["abc-cox"] };
      });

      assert.equal((await putSave(app, "abc", abcIdentity({ name: "Renamed" }))).status, 200);

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-yttv"], off: ["abc-cox"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("the order ranks what the save's rows leave, so a URL moved onto another service names nothing when the order reads as the rank does", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      // Under this list Cox ranks last, so as the group stands abc-cox after abc asks for a name. The row moves abc-cox onto Hulu, where it ranks ahead of abc-hulu.
      await mutateServiceOrder([ "direct", "hulu", "yttv", "cox" ]);

      const { status } = await putSave(app, "abc", abcIdentity({ order: LISTED_ORDER, sources: [{ channelSelector: "ABC", key: "abc-cox", profile: "",
        url: "https://www.hulu.com/watch/abc" }] }));

      assert.equal(status, 200);
      assert.equal((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], undefined);
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a custom URL with an order asked holds that order, the predefined source it stands beside following in rank", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder([ "direct", "hulu", "cox", "yttv" ]);

      const { status } = await putSave(app, "abc", abcIdentity({ order: [ "abc", "abc-hulu", "abc-cox", "abc-yttv" ],
        sources: [abcRow({ url: "https://example.test/mine" })] }));

      assert.equal(status, 200);

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.equal(file["abc"]?.["url"], "https://example.test/mine");
      assert.deepEqual(file.channelSources?.["abc"], { first: [ "abc", "abc-hulu", "abc-cox", "abc-yttv" ] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a moved source stores that source alone, and a reset clears the order and switches, names of unlisted sources included", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      assert.equal((await putSave(app, "abc", abcIdentity({ order: [ "abc-yttv", "abc", "abc-cox", "abc-hulu" ] }))).status, 200);
      assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { first: ["abc-yttv"] });

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: [ "abc-sling", "abc-yttv" ], off: [ "abc-directv", "abc-cox" ] };
      });

      assert.equal((await putSave(app, "abc", abcIdentity({ reset: true }))).status, 200);
      assert.equal((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], undefined);
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a save ending a custom source gives the original's names the channel's key, whichever list holds them", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/mine" };
      data.channelSources["abc"] = { first: ["abc:predefined"], off: ["abc-hulu"] };
    });

    assert.equal((await putSave(app, "abc", abcIdentity({ sources: [abcRow()] }))).status, 200);
    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { first: ["abc"], off: ["abc-hulu"] });
  });
});

describe("PUT /config/channels/:key - a custom source", () => {

  // A row for the custom source being added.
  const customRow = (url: string, changes: Record<string, string> = {}): Record<string, string> => ({ channelSelector: "", key: "+custom", profile: "", url,
    ...changes });

  const CUSTOM_URL = "https://example.test/my-abc";

  // Runs a row on a booted app under a list, and leaves no list behind.
  const withApp = async (list: readonly string[], body: (app: BootedApp, ctx: Awaited<ReturnType<typeof createIntegrationContext>>) => Promise<void>): Promise<void> => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(list);
      await body(app, ctx);
    } finally {

      await mutateServiceOrder([]);
    }
  };

  test("an add stores the URL as the channel's binding, and the names map inside the write, so a stored name of the channel means the original", async () => {

    await withApp(LIST, async (app, ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: ["abc"], off: ["abc"] };
      });

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [ customRow(CUSTOM_URL, { channelSelector: "Mine" }), abcRow() ] }));

      assert.equal(status, 200, JSON.stringify(body));

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file["abc"], { channelSelector: "Mine", url: CUSTOM_URL }, "the custom source's values are the channel's binding, and identity stands");
      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc:predefined"], off: ["abc:predefined"] }, "the choice still means the source it named");
      assert.equal(listChannelSources("abc").find((source) => source.key === "abc")?.custom, true);
      assert.equal(getResolvedChannel("abc:predefined")?.url, ABC_URL, "the original stands beside it");
    });
  });

  test("anchors a save asks read the token as the custom source and the channel's key as the original", async () => {

    await withApp(LIST, async (app, ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { anchors: { abc: true } };
      });

      const asked = await putSave(app, "abc", abcIdentity({ anchors: { "+custom": false, abc: true }, sources: [customRow(CUSTOM_URL)] }));

      assert.equal(asked.status, 200, JSON.stringify(asked.body));
      assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { anchors: { abc: false, "abc:predefined": true } },
        "the custom source's release is stored under the channel's key, and the original keeps its anchor under its new key");
    });
  });

  test("the order and switches a save asks read the token as the custom source and the channel's key as the original", async () => {

    await withApp(LIST, async (app, ctx) => {

      const asked = await putSave(app, "abc", abcIdentity({ off: ["+custom"], order: [ "abc", "+custom", "abc-cox", "abc-hulu", "abc-yttv" ],
        sources: [customRow(CUSTOM_URL)] }));

      assert.equal(asked.status, 200, JSON.stringify(asked.body));

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc:predefined"], off: ["abc"] }, "the original leads, and the custom source is what went off");
      assert.equal(getEffectiveOrder("abc")[0], "abc:predefined");
    });
  });

  test("the rows as the list reads them store no order, so the channel keeps following the list with its custom source first", async () => {

    await withApp(LIST, async (app, ctx) => {

      const { status } = await putSave(app, "abc", abcIdentity({ order: [ "+custom", "abc", "abc-cox", "abc-hulu", "abc-yttv" ], sources: [customRow(CUSTOM_URL)] }));

      assert.equal(status, 200);
      assert.equal((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], undefined);
      assert.equal(getEffectiveOrder("abc")[0], "abc");
    });
  });

  for(const [ description, url, label ] of [

    [ "the channel's own service", "https://abc.com/elsewhere", "ABC.com" ],
    [ "a catalog sibling's service", "https://www.hulu.com/elsewhere", "Hulu" ]
  ] as const) {

    test("a URL on " + description + " is refused, naming the row to edit, with no name mapped and no write", async (t) => {

      await withApp(LIST, async (app) => {

        await mutateChannels((data) => {

          data.channelSources["abc"] = { first: ["abc-hulu"] };
        });

        const rename = t.mock.method(fs.promises, "rename");
        const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow(url)] }));

        assert.equal(status, 400);
        assert.equal(body.errors?.["+custom.url"], "This URL is on " + label + ", which this channel already has. Edit " + label + "'s URL in its Settings.");
        assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
        assert.deepEqual(getChannelSource("abc"), { first: ["abc-hulu"] });
      });
    });
  }

  test("a URL on a user-keyed sibling's service is refused by that source's name", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["ahc-other"] = { canonicalKey: "ahc", name: "AHC", url: "https://other.test/ahc" };
      });

      const { body, status } = await putSave(app, "ahc", { name: "AHC", sources: [customRow("https://other.test/elsewhere")] });

      assert.equal(status, 400);
      assert.equal(body.errors?.["+custom.url"], "This URL is on other.test, which this channel already has. Edit other.test's URL in its Settings.");
    });
  });

  test("an add onto a channel holding a binding override is refused, naming its reset, and so is one changing the channel's row beside it", async () => {

    await withApp(LIST, async (app) => {

      const sentence = "Reset this channel's changed URL, profile or selector in its Settings before adding a custom source.";
      const beside = await putSave(app, "abc", abcIdentity({ sources: [ customRow(CUSTOM_URL), abcRow({ channelSelector: "Mine" }) ] }));

      assert.equal(beside.status, 400);
      assert.equal(beside.body.errors?.["+custom.url"], sentence);

      await mutateChannels((data) => {

        data.channels["abc"] = { channelSelector: "Held" };
      });

      const held = await putSave(app, "abc", abcIdentity({ sources: [customRow(CUSTOM_URL)] }));

      assert.equal(held.status, 400);
      assert.equal(held.body.errors?.["+custom.url"], sentence);
    });
  });

  test("a second custom source is refused, one on a service the list leaves out holding the place too, and so is one on a channel the user added", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["ahc"] = { url: "https://watch.sling.com/mine" };
        data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };
      });

      const unchecked = await putSave(app, "ahc", { name: "AHC", sources: [customRow(CUSTOM_URL)] });

      assert.equal(unchecked.status, 400);
      assert.equal(unchecked.body.error, "A channel holds one custom source.");

      const added = await putSave(app, "my-channel", { name: "My Channel", sources: [customRow(CUSTOM_URL)] });

      assert.equal(added.status, 400);
      assert.equal(added.body.error, "A channel holds one custom source.");
    });
  });

  test("a custom source's empty URL answers its row's sentence", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow("")] }));

      assert.equal(status, 400);
      assert.equal(body.errors?.["+custom.url"], "Your URL: URL is required.");
    });
  });

  test("the add is one write, whose answer carries the channel's row", async (t) => {

    await withApp(LIST, async (app) => {

      const rename = t.mock.method(fs.promises, "rename");
      const { body } = await putSave(app, "abc", abcIdentity({ order: [ "+custom", "abc", "abc-cox", "abc-hulu", "abc-yttv" ], sources: [customRow(CUSTOM_URL)] }));

      assert.equal(rename.mock.calls.filter((call) => String(call.arguments[1]).endsWith("channels.json")).length, 1);
      assert.deepEqual(body.patch?.rows.map((row) => row.key), ["abc"]);
    });
  });

  test("two adds at once land one custom source, the other refused, so names map once", async () => {

    await withApp(LIST, async (app, ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: ["abc"] };
      });

      const answers = await Promise.all([ putSave(app, "abc", abcIdentity({ sources: [customRow(CUSTOM_URL)] })),
        putSave(app, "abc", abcIdentity({ sources: [customRow("https://example.test/other")] })) ]);

      assert.deepEqual(answers.map(({ status }) => status).toSorted(), [ 200, 400 ]);
      assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { first: ["abc:predefined"] });
    });
  });

  // A URL on a service abc holds no source on, so it reads as a custom source, and the warning a list leaving that service out answers for it.
  const FOX_URL = "https://www.fox.com/my-abc";
  const FOX_WARNING = { serviceLabel: "Fox One", serviceTag: "foxone" };

  test("an add on a service the list leaves out warns of that service, read from the URL it wrote", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow(FOX_URL)] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, FOX_WARNING);
    });
  });

  test("an add on a service the list holds warns none", async () => {

    await withApp([ ...LIST, "foxone" ], async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow(FOX_URL)] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.equal(body.serviceWarning, undefined);
    });
  });

  test("a change of the custom source's URL warns from the new URL, and a save leaving that URL as it stands warns none", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["abc"] = { url: CUSTOM_URL };
      });

      const changed = await putSave(app, "abc", abcIdentity({ sources: [customRow(FOX_URL, { key: "abc" })] }));

      assert.equal(changed.status, 200, JSON.stringify(changed.body));
      assert.deepEqual(changed.body.serviceWarning, FOX_WARNING);

      const kept = await putSave(app, "abc", abcIdentity({ guideTitle: "Own Title", sources: [customRow(FOX_URL, { key: "abc" })] }));

      assert.equal(kept.status, 200, JSON.stringify(kept.body));
      assert.ok(kept.body.message?.startsWith("Channel 'abc' updated successfully."), "the save writes");
      assert.equal(kept.body.serviceWarning, undefined, "the source already stood off the list, so this save has nothing new to say");
    });
  });

  test("a changed URL on the channel's own row that reads as a custom source warns as an add does", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow(FOX_URL, { key: "abc" })] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, FOX_WARNING);
    });
  });

  test("a save changing no row's URL or profile warns none, whichever service the list leaves out", async () => {

    await withApp([ "direct", "yttv" ], async (app) => {

      const identity = await putSave(app, "abcnews", { guideTitle: "Own Title", name: "ABC News Live", tags: "News" });

      assert.equal(identity.status, 200, JSON.stringify(identity.body));
      assert.equal(identity.body.serviceWarning, undefined, "a save of the identity fields alone");

      const row = getResolvedChannel("abcnews-hulu");
      const selector = await putSave(app, "abcnews", { name: "ABC News Live", sources: [{ channelSelector: "Own Spelling", key: "abcnews-hulu",
        profile: row?.profile ?? "", url: row?.url ?? "" }], tags: "News" });

      assert.equal(selector.status, 200, JSON.stringify(selector.body));
      assert.equal(getResolvedChannel("abcnews-hulu")?.channelSelector, "Own Spelling", "precondition: the row wrote");
      assert.equal(selector.body.serviceWarning, undefined, "a row changing its selector alone points nowhere new");
    });
  });

  // A catalog channel whose own site is a service with a tag of its own, which the list ranks as Channel Website, and the row of that site as the form posts it.
  const ownSiteSave = (changes: Record<string, string>): Record<string, unknown> => ({ name: "E!", sources: [{ channelSelector: "E-_East", key: "e", profile: "",
    url: "https://www.usanetwork.com/elsewhere", ...changes }], tags: "Entertainment" });

  test("a catalog channel's own site row changed on its site warns none, its service off the list, because the list ranks it as Channel Website", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "e", ownSiteSave({}));

      assert.equal(status, 200, JSON.stringify(body));
      assert.equal(body.serviceWarning, undefined);
    });
  });

  test("a changed URL on the channel's own row or a service's row warns from where it landed, while the service the list holds warns none", async () => {

    await withApp([ "direct", "yttv" ], async (app) => {

      const own = await putSave(app, "abcnews", { name: "ABC News Live", sources: [customRow("https://watchtv.cox.com/elsewhere", { key: "abcnews" })], tags: "News" });

      assert.equal(own.status, 200, JSON.stringify(own.body));
      assert.deepEqual(own.body.serviceWarning, { serviceLabel: "Cox Contour TV", serviceTag: "cox" }, "the channel's own row, on the service its catalog entry reaches");

      const other = await putSave(app, "abcnews", { name: "ABC News Live", sources: [customRow("https://www.hulu.com/elsewhere", { key: "abcnews-hulu" })],
        tags: "News" });

      assert.equal(other.status, 200, JSON.stringify(other.body));
      assert.deepEqual(other.body.serviceWarning, { serviceLabel: "Hulu", serviceTag: "hulu" }, "a service's row staying on its service");
    });

    await withApp([ "direct", "yttv", "cox", "hulu" ], async (app) => {

      const listed = await putSave(app, "abcnews", { name: "ABC News Live", sources: [customRow("https://watchtv.cox.com/elsewhere", { key: "abcnews" })],
        tags: "News" });

      assert.equal(listed.status, 200, JSON.stringify(listed.body));
      assert.equal(listed.body.serviceWarning, undefined, "a row landing on a service the list holds");
    });
  });

  test("a sibling row moved off the list warns of the service it landed on", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [huluRow({ url: FOX_URL })] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, FOX_WARNING);
    });
  });

  test("the first of a save's moved rows that warns is the answer's one warning, and a moved row the list holds passes to the next", async () => {

    await withApp(LIST, async (app) => {

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [ huluRow({ url: "https://www.hulu.com/elsewhere" }), abcRow({ url: FOX_URL }) ] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, FOX_WARNING, "Hulu stays on the list, so the next row answers");
    });
  });

  test("a channel the user added warns when its URL moves off the list", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["my-channel"] = { name: "My Channel", url: "https://www.hulu.com/mine" };
      });

      const moved = await putSave(app, "my-channel", { name: "My Channel", sources: [customRow(FOX_URL, { key: "my-channel" })], tags: "" });

      assert.equal(moved.status, 200, JSON.stringify(moved.body));
      assert.deepEqual(moved.body.serviceWarning, FOX_WARNING);

      const kept = await putSave(app, "my-channel", { guideTitle: "Own Title", name: "My Channel", sources: [customRow(FOX_URL, { key: "my-channel" })], tags: "" });

      assert.equal(kept.status, 200, JSON.stringify(kept.body));
      assert.equal(kept.body.serviceWarning, undefined, "the source already stood off the list");
    });
  });

  // A user's profile mapped to a service, which a row's service reads ahead of its URL.
  const seedMappedProfile = async (): Promise<void> => {

    await mutateProfiles((data) => {

      data.profiles["myMappedProfile"] = { description: "A mapped profile.", extends: "standard" };
      data.domains["mapped.example.test"] = { profile: "myMappedProfile", service: "Mapped Service", serviceTag: "mappedservice" };
    });
  };
  const MAPPED_WARNING = { serviceLabel: "Mapped Service", serviceTag: "mappedservice" };

  test("a mapped profile on a channel's own site reads as a custom source, so it warns of the profile's service", async () => {

    await withApp(LIST, async (app) => {

      await seedMappedProfile();

      const { body, status } = await putSave(app, "e", ownSiteSave({ profile: "myMappedProfile" }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, MAPPED_WARNING);
    });
  });

  test("a custom source moved by its profile alone warns of the profile's service", async () => {

    await withApp(LIST, async (app) => {

      await seedMappedProfile();
      await mutateChannels((data) => {

        data.channels["abc"] = { url: CUSTOM_URL };
      });

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [customRow(CUSTOM_URL, { key: "abc", profile: "myMappedProfile" })] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.deepEqual(body.serviceWarning, MAPPED_WARNING);
    });
  });

  test("a channel's own row made a custom source by its profile alone warns of the profile's service", async () => {

    await withApp(LIST, async (app) => {

      await seedMappedProfile();

      const { body, status } = await putSave(app, "abc", abcIdentity({ sources: [abcRow({ profile: "myMappedProfile" })] }));

      assert.equal(status, 200, JSON.stringify(body));
      assert.equal(listChannelSources("abc").some((source) => source.custom), true, "precondition: the save made a custom source");
      assert.deepEqual(body.serviceWarning, MAPPED_WARNING);
    });
  });

  test("a removal of the custom source strips the channel's binding, leaves its identity, and gives the original's names the channel's key back", async () => {

    await withApp(LIST, async (app, ctx) => {

      await mutateChannels((data) => {

        data.channels["abc"] = { channelSelector: "Mine", guideTitle: "Own Title", url: CUSTOM_URL };
        data.channelSources["abc"] = { first: [ "abc", "abc:predefined" ], off: ["abc:predefined"] };
      });

      const { body, status } = await putSave(app, "abc", abcIdentity({ guideTitle: "Own Title", remove: ["abc"] }));

      assert.equal(status, 200, JSON.stringify(body));

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.deepEqual(file["abc"], { guideTitle: "Own Title" }, "identity stands, and the binding goes");
      assert.deepEqual(file.channelSources?.["abc"], { first: ["abc"], off: ["abc"] }, "the custom source's name goes and the original's becomes the channel's key");
      assert.equal(listChannelSources("abc").some((source) => source.key === "abc:predefined"), false);
    });
  });

  test("the order a removal asks reads against what it leaves, so under a list ranking a service first the original's place stands", async () => {

    await withApp([ "hulu", "direct", "cox" ], async (app, ctx) => {

      await mutateChannels((data) => {

        data.channels["abc"] = { url: CUSTOM_URL };
      });

      const { status } = await putSave(app, "abc", abcIdentity({ order: [ "abc:predefined", "abc-hulu", "abc-cox" ], remove: ["abc"] }));

      assert.equal(status, 200);
      assert.deepEqual((await readPersistedJson(ctx, "channels.json") as ChannelsFile).channelSources?.["abc"], { first: ["abc"] });
      assert.deepEqual(getEffectiveOrder("abc"), [ "abc", "abc-hulu", "abc-cox" ], "the order asked is the order read back");
    });
  });

  test("a removal of a source the user added takes its entry and its names, and a variant left behind stands", async () => {

    await withApp([ "direct", "hulu", "sling" ], async (app, ctx) => {

      await mutateChannels((data) => {

        data.channels["ahc-mine"] = { canonicalKey: "ahc", name: "AHC", url: "https://www.hulu.com/watch/ahc" };
        data.channelSources["ahc"] = { first: ["ahc-mine"], off: ["ahc-mine"] };
      });

      const { status } = await putSave(app, "ahc", { name: "AHC", remove: ["ahc-mine"] });

      assert.equal(status, 200);

      const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

      assert.equal(file["ahc-mine"], undefined);
      assert.equal(file.channelSources?.["ahc"], undefined, "its names go, and a choice holding nothing goes");
      assert.equal(listChannelSources("ahc").some((source) => source.key === "ahc-mine"), false);
    });
  });

  for(const [ description, key, name, seeded ] of [

    [ "a catalog source", "abc", "abc-hulu", false ],
    [ "the channel's own catalog source", "abc", "abc", false ],
    [ "the original beside a custom source", "abc", "abc:predefined", true ],
    [ "the one source of a channel the user added", "my-channel", "my-channel", false ],
    [ "a key the channel does not list", "abc", "cbs-hulu", false ]
  ] as const) {

    test("a removal of " + description + " is refused with its sentence and writes nothing", async (t) => {

      await withApp(LIST, async (app) => {

        await mutateChannels((data) => {

          data.channels["my-channel"] = { name: "My Channel", url: "https://example.test/mine" };

          if(seeded) {

            data.channels["abc"] = { url: CUSTOM_URL };
          }
        });

        const rename = t.mock.method(fs.promises, "rename");
        const { body, status } = await putSave(app, key, { name: (key === "abc") ? "ABC" : "My Channel", remove: [name] });

        assert.equal(status, 400);
        assert.equal(body.error, "Only a source you added can be removed.");
        assert.equal(rename.mock.callCount(), 0);
      });
    });
  }

  test("an order naming a source the same save removes is refused, and a source named twice in removals answers its sentence", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["ahc-mine"] = { canonicalKey: "ahc", name: "AHC", url: "https://www.hulu.com/watch/ahc" };
      });

      const named = await putSave(app, "ahc", { name: "AHC", order: ["ahc-mine"], remove: ["ahc-mine"] });

      assert.equal(named.status, 400);
      assert.equal(named.body.error, "Each source must be one of the channel's sources.");

      const twice = await putSave(app, "ahc", { name: "AHC", remove: [ "ahc-mine", "ahc-mine" ] });

      assert.equal(twice.status, 400);
      assert.equal(twice.body.error, "A source can be named only once.");
    });
  });

  test("a reset never deletes a source, a custom source or a user-keyed one standing after it", async () => {

    await withApp(LIST, async (app) => {

      await mutateChannels((data) => {

        data.channels["abc"] = { url: CUSTOM_URL };
        data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/abc" };
        data.channelSources["abc"] = { first: ["abc:predefined"] };
      });

      const { status } = await putSave(app, "abc", abcIdentity({ reset: true }));

      assert.equal(status, 200);
      assert.deepEqual(listChannelSources("abc").filter((source) => [ "abc", "abc:predefined", "abc-mine" ].includes(source.key)).map((source) => source.key).toSorted(),
        [ "abc", "abc-mine", "abc:predefined" ]);
    });
  });
});

describe("PUT /config/channels/:key - the playlist hint", () => {

  test("a save turning every source off carries the hint with no playlist field changed, and a save turning one back on carries it again", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder([ "direct", "hulu" ]);

      const off = await putSave(app, "abc", abcIdentity({ off: [ "abc", "abc-hulu" ] }));

      assert.equal(off.body.message, "Channel 'abc' updated successfully." + PLAYLIST_HINT);
      assert.equal(getChannelAvailability("abc"), "sourcesOff", "precondition: the channel left the playlist");

      const on = await putSave(app, "abc", abcIdentity({ off: ["abc"] }));

      assert.equal(on.body.message, "Channel 'abc' updated successfully." + PLAYLIST_HINT);
      assert.equal(getChannelAvailability("abc"), "available", "precondition: the channel came back");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a playlist field carries the hint once, and a stored one still reads as a playlist field beside another change", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder([ "direct", "hulu" ]);

      assert.equal((await putSave(app, "abc", abcIdentity({ off: ["abc"], stationId: "20456" }))).body.message, "Channel 'abc' updated successfully." + PLAYLIST_HINT);
      assert.equal((await putSave(app, "abc", abcIdentity({ sources: [huluRow({ channelSelector: "Other" })], stationId: "20456" }))).body.message,
        "Channel 'abc' updated successfully." + PLAYLIST_HINT, "the hint reads the delta's fields, as a delta holding one always has");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a change no playlist shows, with the channel's availability standing, carries no hint", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const { body } = await putSave(app, "abc", abcIdentity({ off: ["abc-yttv"], order: [ "abc-hulu", "abc", "abc-cox", "abc-yttv" ],
        sources: [huluRow({ url: COX_URL })] }));

      assert.equal(body.message, "Channel 'abc' updated successfully.");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/channels/:key/revert", () => {

  test("clears identity and every catalog source's binding, keeping a custom source and a source the user added", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const custom = "https://example.test/mine";

    await mutateChannels((data) => {

      data.channels["abc"] = { stationId: "20456", url: custom };
      data.channels["abc-cox"] = { canonicalKey: "abc", channelSelector: "Behind The Head" };
      data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/mine" };
    });

    const { body, status } = await postRevert(app, "abc");

    assert.equal(status, 200);
    assert.equal(body.message, "Channel 'abc' reverted to defaults." + PLAYLIST_HINT, "the station ID left the playlist, so the answer says to reload it");

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.deepEqual(file["abc"], { url: custom }, "the custom source stands");
    assert.equal("abc-cox" in file, false, "a change behind the head goes");
    assert.deepEqual(file["abc-mine"], { canonicalKey: "abc", url: "https://other.test/mine" }, "the source the user added stands");
  });

  test("leaves the order and the switches alone, a switched-off website staying off", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { name: "Renamed" };
      data.channelSources["abc"] = { first: ["abc-hulu"], off: ["abc"] };
    });

    assert.equal((await postRevert(app, "abc")).status, 200);

    const file = await readPersistedJson(ctx, "channels.json") as ChannelsFile;

    assert.equal("abc" in file, false);
    assert.deepEqual(file.channelSources?.["abc"], { first: ["abc-hulu"], off: ["abc"] });
  });

  test("a custom binding alone or a user's own source alone is nothing to revert, and a change behind the head is, by any of the channel's keys", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { url: "https://example.test/mine" };
      data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/mine" };
    });

    const refused = await postRevert(app, "abc");

    assert.equal(refused.status, 400);
    assert.equal(refused.body.error, "Only a predefined channel you changed can be reverted to its defaults.");

    await mutateChannels((data) => {

      data.channels["abc-yttv"] = { canonicalKey: "abc", channelSelector: "Mine" };
    });

    const { body, status } = await postRevert(app, "abc-hulu");

    assert.equal(status, 200);
    assert.equal(body.key, "abc");
    assert.equal(body.message, "Channel 'abc' reverted to defaults.", "a binding change shows in no playlist");
    assert.equal("abc-yttv" in (await readPersistedJson(ctx, "channels.json") as ChannelsFile), false);
  });
});

describe("GET /config/channels/:key/edit-form - the head's health sentence", () => {

  test("the head reads the record the row's health icon reads, naming the source a success played on, which stands when the first source moves", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const first = getEffectiveOrder("abc")[0] ?? "abc";
    const headOf = async (): Promise<string> => ((await (await fetch(app.urlFor("/config/channels/abc/edit-form"))).json()) as { editor: string }).editor;

    const channel = getResolvedChannel(first);

    assert.ok(channel, "precondition: the first source resolves");
    markSourcePlayed("abc", { channel, domain: getSourceDomain(first), source: first }, null);

    assert.ok((await headOf()).includes("Last tune succeeded via " + (getSourceLabel(first) ?? "") + " just now."), "the head names where the tune played");

    await mutateChannels((data) => {

      data.channelSources["abc"] = { first: [getEffectiveOrder("abc").find((key) => (key !== first)) ?? first] };
    });

    assert.ok((await headOf()).includes("Last tune succeeded via " + (getSourceLabel(first) ?? "") + " just now."), "and the record stands once the first source moves");
  });
});
