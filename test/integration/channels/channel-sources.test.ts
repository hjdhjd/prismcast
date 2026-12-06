/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-sources.test.ts: HTTP-level integration coverage for a channel's own source order: the whole-order route that saves one channel's order and switches, the
 * routes that reset every channel's own order and restore it, and the automatic-ranking choice the whole-order route and the editor's save each write. The rows read
 * what each route leaves in channels.json, because the stored shape is what decides whether a channel keeps following the service list.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { countOwnOrders, getChannelSource, hasOwnOrder, isSourceAnchored, mutateServiceOrder } from "../../../src/config/services/services.ts";
import { describe, test } from "node:test";
import { forgeRecordText, readRecordText } from "../../helpers/undo.helpers.ts";
import type { BootedApp } from "../../helpers/integration.helpers.ts";
import type { ChannelSourceChoice } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import fs from "node:fs";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";

// The list most rows run under, which holds four of cnn's sources and leaves out the rest of them, cnn-sling among them.
const LIST = [ "direct", "cox", "hulu", "yttv" ];

// The answer a whole-table write gives, the fields these rows read.
interface OrdersAnswer {

  count: number;
  error?: string;
  message?: string;
  panelHtml?: string;
  patch?: { counts: { ownOrders: number }; rows: { key: string }[] };
  previous?: string;
  success: boolean;
}

// The answer a whole-order write gives, the fields these rows read.
interface SourcesAnswer {

  error?: string;
  message?: string;
  patch?: { rows: { key: string }[] };
  success: boolean;
}

/**
 * Sends a whole-order write for a channel.
 * @param app - The booted app.
 * @param key - The channel key the request names.
 * @param body - The request body.
 * @returns The response's status and body.
 */
async function putSources(app: BootedApp, key: string, body: Record<string, unknown>): Promise<{ body: SourcesAnswer; status: number }> {

  const response = await fetch(app.urlFor("/config/channels/" + key + "/sources"), {

    body: JSON.stringify(body),
    headers: { "content-type": "application/json" },
    method: "PUT"
  });

  return { body: await response.json() as SourcesAnswer, status: response.status };
}

/**
 * Sends an editor's save for a channel, the write the editor's one Save makes.
 * @param app - The booted app.
 * @param key - The channel key the request names.
 * @param body - The request body.
 * @returns The response's status and body.
 */
async function putSave(app: BootedApp, key: string, body: Record<string, unknown>): Promise<{ body: SourcesAnswer; status: number }> {

  const response = await fetch(app.urlFor("/config/channels/" + key), { body: JSON.stringify(body), headers: { "content-type": "application/json" }, method: "PUT" });

  return { body: await response.json() as SourcesAnswer, status: response.status };
}

// abc's identity as its catalog entry reads it, which an editor's save posts beside what it changes.
const ABC_IDENTITY = { name: "ABC", tags: "Local" };

/**
 * Sends a whole-table order write.
 * @param app - The booted app.
 * @param route - The route.
 * @param body - The request body.
 * @returns The response's status and body.
 */
async function postOrders(app: BootedApp, route: string, body: unknown): Promise<{ body: OrdersAnswer; status: number }> {

  return await postJson(app, route, body) as unknown as { body: OrdersAnswer; status: number };
}

describe("PUT /config/channels/:key/sources - the stored order", () => {

  test("a moved source stores that source alone, and the answer carries the channel's row", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const { body, status } = await putSources(app, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });

      assert.equal(status, 200);
      assert.deepEqual(body.patch?.rows.map((row) => row.key), ["cnn"]);
      assert.equal(body.message, undefined, "a channel that stays available carries no hint");

      const file = await readPersistedJson(ctx, "channels.json") as { channelSources: Record<string, ChannelSourceChoice> };

      assert.deepEqual(file.channelSources["cnn"], { first: ["cnn-yttv"] }, "the file holds the shortest first, so the rest keeps following the list");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("the order as the list reads it stores nothing, so the channel keeps following the list", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });

      assert.equal((await putSources(app, "cnn", { order: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] })).status, 200);

      const file = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, ChannelSourceChoice> };

      assert.equal(file.channelSources?.["cnn"], undefined, "the choice goes from the file");
      assert.equal(getChannelSource("cnn"), undefined, "and from the cache");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a body naming only switches leaves the order, and one naming only an order leaves the switches", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });
      await putSources(app, "cnn", { off: ["cnn-cox"] });

      assert.deepEqual(getChannelSource("cnn"), { first: ["cnn-yttv"], off: ["cnn-cox"] });

      await putSources(app, "cnn", { order: [ "cnn-hulu", "cnn", "cnn-cox", "cnn-yttv" ] });

      assert.deepEqual(getChannelSource("cnn"), { first: ["cnn-hulu"], off: ["cnn-cox"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a name of a source the list has since left out survives a move and leads again when its service returns", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder([ ...LIST, "sling" ]);
      await putSources(app, "cnn", { order: [ "cnn-sling", "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] });
      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });

      assert.deepEqual(getChannelSource("cnn"), { first: [ "cnn-yttv", "cnn-sling" ] }, "the unchecked source's name stands behind the move");

      await mutateServiceOrder([ ...LIST, "sling" ]);

      assert.deepEqual(getChannelSource("cnn")?.first?.slice(0, 2), [ "cnn-yttv", "cnn-sling" ]);
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a variant key saves under its canonical, and a channel's automatic-ranking choice stands", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      await mutateChannels((data) => {

        data.channelSources["cnn"] = { automaticRanking: true };
      });

      const { body } = await putSources(app, "cnn-hulu", { order: [ "cnn-hulu", "cnn", "cnn-cox", "cnn-yttv" ] });

      assert.deepEqual(body.patch?.rows.map((row) => row.key), ["cnn"]);
      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: true, first: ["cnn-hulu"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("anchors replace the stored anchors of the sources the list holds, an unlisted source's stored anchor stands, and a body leaving them out keeps them",
    async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);

      try {

        await mutateServiceOrder(LIST);
        await mutateChannels((data) => {

          data.channelSources["cnn"] = { anchors: { "cnn-hulu": true, "cnn-sling": true } };
        });

        const { body, status } = await putSources(app, "cnn", { anchors: { "cnn-cox": true } });

        assert.equal(status, 200, JSON.stringify(body));
        assert.deepEqual(body.patch?.rows.map((row) => row.key), ["cnn"]);
        assert.deepEqual(getChannelSource("cnn"), { anchors: { "cnn-cox": true, "cnn-sling": true } });

        await putSources(app, "cnn", { order: [ "cnn-hulu", "cnn", "cnn-cox", "cnn-yttv" ] });

        assert.deepEqual(getChannelSource("cnn"), { anchors: { "cnn-cox": true, "cnn-sling": true }, first: ["cnn-hulu"] }, "an order alone keeps the anchors");

        const file = await readPersistedJson(ctx, "channels.json") as { channelSources: Record<string, ChannelSourceChoice> };

        assert.deepEqual(file.channelSources["cnn"], getChannelSource("cnn"), "the file holds what the cache does");
      } finally {

        await mutateServiceOrder([]);
      }
    });
});

describe("PUT /config/channels/:key/sources - the playlist hint", () => {

  test("a write that takes a channel's last eligible source adds the hint, and the write that brings it back adds it again", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const hint = "Reload the playlist in Channels DVR to see this change.";
      const allOff = await putSources(app, "cnn", { off: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] });

      assert.equal(allOff.status, 200);
      assert.equal(allOff.body.message, hint);

      const stillOff = await putSources(app, "cnn", { off: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] });

      assert.equal(stillOff.body.message, undefined, "a write leaving the availability alone carries none");

      const backOn = await putSources(app, "cnn", { off: [] });

      assert.equal(backOn.body.message, hint);
      assert.equal(getChannelSource("cnn"), undefined, "every switch on leaves no choice");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a channel with one source takes a switch as any other does", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const { body, status } = await putSources(app, "bloombergoriginals", { off: ["bloombergoriginals"] });

    assert.equal(status, 200);
    assert.deepEqual(body.patch?.rows.map((row) => row.key), ["bloombergoriginals"]);
    assert.ok(body.message?.includes("Reload the playlist"), "the channel left the playlist, so the answer says so");
    assert.deepEqual(getChannelSource("bloombergoriginals"), { off: ["bloombergoriginals"] });
  });
});

describe("PUT /config/channels/:key/sources - refusals", () => {

  test("a channel the store does not hold answers 404 and writes nothing", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const { body, status } = await putSources(app, "no-such-channel", { off: ["no-such-channel"], order: ["no-such-channel"] });

    assert.equal(status, 404);
    assert.equal(body.error, "Only a channel in the channel list can be changed.");
    assert.equal(getChannelSource("no-such-channel"), undefined);
  });

  test("each refused body answers 400 with its sentence and leaves the stored choice", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });

      const rows: readonly { body: Record<string, unknown>; error: string }[] = [

        { body: { order: "cnn" }, error: "order must be an array." },
        { body: { off: "cnn" }, error: "off must be an array." },
        { body: { order: [ "cnn", "cnn" ] }, error: "A source can be named only once." },
        { body: { off: [ "cnn", "cnn" ] }, error: "A source can be named only once." },
        { body: { order: ["abcnews-hulu"] }, error: "Each source must be one of the channel's sources." },
        { body: { off: ["abcnews-hulu"] }, error: "Each source must be one of the channel's sources." },
        { body: { order: [5] }, error: "Each source must be one of the channel's sources." },
        { body: { order: [ "cnn-sling", "cnn" ] }, error: "This channel's sources changed. Open its editor again." },
        { body: { anchors: ["cnn"] }, error: "anchors must map each source to true or false." },
        { body: { anchors: { cnn: 1 } }, error: "anchors must map each source to true or false." },
        { body: { anchors: { "abcnews-hulu": true } }, error: "Each source must be one of the channel's sources." }
      ];

      for(const { body, error } of rows) {

        // eslint-disable-next-line no-await-in-loop
        const answer = await putSources(app, "cnn", body);

        assert.equal(answer.status, 400, JSON.stringify(body));
        assert.equal(answer.body.error, error);
      }

      assert.deepEqual(getChannelSource("cnn"), { first: ["cnn-yttv"] }, "no refused body moved the stored choice");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a switch on a source the list leaves out is accepted, since a switch needs no place in the order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      assert.equal((await putSources(app, "cnn", { off: ["cnn-sling"] })).status, 200);
      assert.deepEqual(getChannelSource("cnn"), { off: ["cnn-sling"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("a channel's automatic-ranking choice through each write of its sources", () => {

  test("the whole-order route sets the choice, keeps it when the body leaves it out, and clears it with null, patching the channel's row", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const set = await putSources(app, "cnn", { automaticRanking: true });

      assert.equal(set.status, 200);
      assert.deepEqual(set.body.patch?.rows.map((row) => row.key), ["cnn"], "the row renders again with the choice");
      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: true });

      await putSources(app, "cnn", { order: [ "cnn-hulu", "cnn", "cnn-cox", "cnn-yttv" ] });

      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: true, first: ["cnn-hulu"] }, "an order alone keeps the choice");

      await putSources(app, "cnn", { automaticRanking: false });

      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: false, first: ["cnn-hulu"] }, "a choice alone keeps the order");

      await putSources(app, "cnn", { automaticRanking: null });

      const file = await readPersistedJson(ctx, "channels.json") as { channelSources?: Record<string, ChannelSourceChoice> };

      assert.deepEqual(getChannelSource("cnn"), { first: ["cnn-hulu"] }, "null clears the choice, so the channel follows the Services tab");
      assert.deepEqual(file.channelSources?.["cnn"], { first: ["cnn-hulu"] }, "the file holds what the cache does");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("the editor's save sets the choice as a change, reads the stored one as none, keeps it through a reset, and clears it with null", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const set = await putSave(app, "abc", { ...ABC_IDENTITY, automaticRanking: true });

      assert.equal(set.body.message, "Channel 'abc' updated successfully.", "a choice alone is a change");
      assert.deepEqual(getChannelSource("abc"), { automaticRanking: true });
      assert.equal((await putSave(app, "abc", { ...ABC_IDENTITY, automaticRanking: true })).body.message, "No changes to save.", "the stored choice is none");

      await putSave(app, "abc", { ...ABC_IDENTITY, order: [ "abc-yttv", "abc", "abc-cox", "abc-hulu" ] });

      assert.deepEqual(getChannelSource("abc"), { automaticRanking: true, first: ["abc-yttv"] }, "an order alone keeps the choice");

      await putSave(app, "abc", { ...ABC_IDENTITY, reset: true });

      assert.deepEqual(getChannelSource("abc"), { automaticRanking: true }, "Reset to Service Order leaves the choice");

      await putSave(app, "abc", { ...ABC_IDENTITY, automaticRanking: null });

      assert.equal(getChannelSource("abc"), undefined, "null clears the choice, and a channel holding nothing else holds no choice");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("each write refuses a choice that is neither a boolean nor null with its sentence and writes nothing", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const rename = t.mock.method(fs.promises, "rename");

      for(const automaticRanking of [ "true", 0, {} ]) {

        // eslint-disable-next-line no-await-in-loop -- each refusal is read on its own.
        for(const answer of [ await putSources(app, "cnn", { automaticRanking }), await putSave(app, "abc", { ...ABC_IDENTITY, automaticRanking }) ]) {

          assert.equal(answer.status, 400, JSON.stringify(automaticRanking));
          assert.equal(answer.body.error, "automaticRanking must be true, false or null.");
        }
      }

      assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
      assert.equal(getChannelSource("cnn"), undefined);
      assert.equal(getChannelSource("abc"), undefined);
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/channels/reset-sources", () => {

  test("the whole-order route, a reset and a restore each make one write of the channels file", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);

      const rename = t.mock.method(fs.promises, "rename");
      const readWrites = (): number => {

        const writes = rename.mock.calls.filter((call) => String(call.arguments[1]).endsWith("channels.json")).length;

        rename.mock.resetCalls();

        return writes;
      };

      const moved = await putSources(app, "cnn", { off: ["cnn-yttv"], order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ] });

      assert.equal(moved.status, 200, JSON.stringify(moved.body));
      assert.equal(readWrites(), 1, "an order and its switches go in one write");

      const reset = await postOrders(app, "/config/channels/reset-sources", {});

      assert.equal(reset.body.count, 1);
      assert.equal(readWrites(), 1, "a reset is one write");

      const restored = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

      assert.equal(restored.body.count, 1);
      assert.equal(readWrites(), 1, "a restore is one write");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("every channel's order and switches go, names of unlisted sources included, automatic ranking stands, and the answer carries what each held", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
        data.channelSources["amc"] = { automaticRanking: true };
        data.channelSources["cnn"] = { automaticRanking: false, first: [ "cnn-sling", "cnn-yttv" ], off: ["cnn-sling"] };
      });

      assert.equal(countOwnOrders(), 2, "precondition: the automatic-ranking choice alone is no own order");

      const { body, status } = await postOrders(app, "/config/channels/reset-sources", {});

      assert.equal(status, 200);
      assert.equal(body.count, 2);
      assert.equal(body.message, "2 channels now follow your service order.");
      assert.deepEqual(readRecordText(body.previous), { channelSources: { abcnews: { added: [], fields: { off: ["abcnews-hulu"] }, removed: true },
        cnn: { added: [], fields: { first: [ "cnn-sling", "cnn-yttv" ], off: ["cnn-sling"] }, removed: false } }, channels: {},
      tagRegistry: { deletedTags: { added: [], removed: [] }, tags: { added: [], removed: [] } } }, "the record holds the first and off each channel held, with no " +
        "automatic ranking");
      assert.deepEqual(body.patch?.rows.map((row) => row.key).sort(), [ "abcnews", "cnn" ], "the rows that changed re-render");
      assert.equal(body.patch.counts.ownOrders, 0, "the patch's count reads none left");
      assert.equal(countOwnOrders(), 0);
      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: false }, "the automatic-ranking choice stands, and the unlisted name is gone");
      assert.deepEqual(getChannelSource("amc"), { automaticRanking: true }, "a channel with no order keeps its choice");
      assert.equal(getChannelSource("abcnews"), undefined, "a choice left holding nothing goes");

      const file = await readPersistedJson(ctx, "channels.json") as { channelSources: Record<string, ChannelSourceChoice> };

      assert.deepEqual(file.channelSources, { amc: { automaticRanking: true }, cnn: { automaticRanking: false } }, "the file holds what the cache does");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("one channel reads as a sentence about one channel, and a reset of none answers a patch of no rows beside its panel and link", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await putSources(app, "cnn", { off: ["cnn-hulu"] });

    const one = await postOrders(app, "/config/channels/reset-sources", {});

    assert.equal(one.body.message, "1 channel now follows your service order.");

    const none = await postOrders(app, "/config/channels/reset-sources", {});

    assert.equal(none.body.count, 0);
    assert.equal(none.body.previous, undefined, "a reset that cleared nothing carries no record");
    assert.equal(typeof none.body.panelHtml, "string", "the answer carries the Services panel");
    assert.deepEqual(none.body.patch?.rows, [], "and beside it the builder's patch, with no row moved");
    assert.equal(none.body.patch.counts.ownOrders, 0, "whose counts read none left");
  });

  test("a reset bringing a channel back into the playlist adds the hint, and one leaving availability alone does not", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { off: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] });

      const back = await postOrders(app, "/config/channels/reset-sources", {});

      assert.equal(back.body.message, "1 channel now follows your service order. Reload the playlist in Channels DVR to see this change.");

      await putSources(app, "cnn", { off: ["cnn-cox"] });

      const same = await postOrders(app, "/config/channels/reset-sources", {});

      assert.equal(same.body.message, "1 channel now follows your service order.");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/channels/restore-sources", () => {

  test("an Undo posts a reset's previous back, restoring each channel's order and switches", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
        data.channelSources["cnn"] = { automaticRanking: false, first: [ "cnn-sling", "cnn-yttv" ], off: ["cnn-sling"] };
      });

      const reset = await postOrders(app, "/config/channels/reset-sources", {});
      const { body, status } = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

      assert.equal(status, 200);
      assert.equal(body.count, 2);
      assert.equal(body.message, "2 channels have their own order again.");
      assert.deepEqual(body.patch?.rows.map((row) => row.key).sort(), [ "abcnews", "cnn" ]);
      assert.equal(body.patch.counts.ownOrders, 2);
      assert.deepEqual(getChannelSource("abcnews"), { off: ["abcnews-hulu"] });
      assert.deepEqual(getChannelSource("cnn"), { automaticRanking: false, first: [ "cnn-sling", "cnn-yttv" ], off: ["cnn-sling"] });
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a reset takes every anchor, one held by anchors alone and one equal to its service's among them, counts the own orders alone, and an Undo puts each back",
    async () => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);

      const app = await bootApp(ctx);

      try {

        await mutateServiceOrder(LIST);
        await mutateChannels((data) => {

          data.channelSources["abcnews"] = { anchors: { "abcnews-hulu": false } };
          data.channelSources["cnn"] = { anchors: { "cnn-hulu": true, "cnn-sling": false } };
        });

        assert.equal(countOwnOrders(), 1, "precondition: an anchor equal to its service's is no own order");

        const reset = await postOrders(app, "/config/channels/reset-sources", {});

        assert.equal(reset.body.count, 1, "the count names the channel that held an order of its own");
        assert.ok(reset.body.message?.startsWith("1 channel "), "and so does the message");
        assert.deepEqual(reset.body.patch?.rows.map((row) => row.key), ["cnn"], "the row that changed re-renders");
        assert.deepEqual((readRecordText(reset.body.previous) as { channelSources: unknown }).channelSources, { abcnews: { added: [],
          fields: { anchors: { "abcnews-hulu": false } }, removed: true }, cnn: { added: [], fields: { anchors: { "cnn-hulu": true, "cnn-sling": false } },
          removed: true } }, "the record holds every anchor, the unlisted source's and the one equal to its service's included");
        assert.equal(getChannelSource("cnn"), undefined, "a choice left holding nothing goes");
        assert.equal(getChannelSource("abcnews"), undefined, "and so does the one whose anchor equaled its service's");

        const restored = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

        assert.equal(restored.body.count, 1, "the count names the channel the Undo gives an order of its own");
        assert.deepEqual(getChannelSource("cnn"), { anchors: { "cnn-hulu": true, "cnn-sling": false } });
        assert.deepEqual(getChannelSource("abcnews"), { anchors: { "abcnews-hulu": false } }, "the anchor equal to its service's comes back too");

        const file = await readPersistedJson(ctx, "channels.json") as { channelSources: Record<string, ChannelSourceChoice> };

        assert.deepEqual(file.channelSources, { abcnews: { anchors: { "abcnews-hulu": false } }, cnn: { anchors: { "cnn-hulu": true, "cnn-sling": false } } },
          "the file holds the restored anchors");
      } finally {

        await mutateServiceOrder([]);
      }
    });

  test("a reset clears an anchor equal to its service's, so the channel still follows the list once the Services tab releases that service", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
        data.channelSources["cnn"] = { anchors: { "cnn-hulu": true } };
      });
      await postOrders(app, "/config/service-anchors", { anchored: true, service: "hulu" });

      assert.equal(hasOwnOrder(getChannelSource("cnn")), false, "precondition: cnn's anchor equals Hulu's on the Services tab, so cnn follows the list");

      const reset = await postOrders(app, "/config/channels/reset-sources", {});

      assert.equal(reset.body.count, 1, "precondition: the reset counts abcnews's order alone");

      await postOrders(app, "/config/service-anchors", { anchored: false, service: "hulu" });

      assert.equal(countOwnOrders(), 0, "no channel reads as holding an order of its own");
      assert.equal(getChannelSource("cnn"), undefined, "cnn holds nothing");
      assert.equal(isSourceAnchored("cnn", "cnn-hulu"), false, "so its Hulu source is released as Hulu's is");
    } finally {

      await postOrders(app, "/config/service-anchors", { anchored: false, service: "hulu" });
      await mutateServiceOrder([]);
    }
  });

  test("each merges over the current choice, a removed channel is passed over, a name since gone prunes at the rebuild, and the singular reads as one", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await mutateChannels((data) => {

        data.channels["user-news"] = { name: "User News", url: "https://example.test/user-news" };
        data.channelSources["cnn"] = { first: [ "cnn-gone", "cnn-yttv" ] };
        data.channelSources["user-news"] = { first: ["user-news"] };
      });

      const reset = await postOrders(app, "/config/channels/reset-sources", {});

      // Between the reset and its Undo, the user channel is removed and cnn takes a switch of its own.
      await mutateChannels((data) => {

        Reflect.deleteProperty(data.channels, "user-news");
      });
      await putSources(app, "cnn", { off: ["cnn-cox"] });

      const { body } = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

      assert.equal(body.count, 1, "only the channel held with a name to restore counts");
      assert.equal(body.message, "1 channel has its own order again.");
      assert.deepEqual(body.patch?.rows.map((row) => row.key), ["cnn"]);
      assert.deepEqual(getChannelSource("cnn"), { first: ["cnn-yttv"], off: ["cnn-cox"] }, "the switch stands, and the gone name prunes");
      assert.equal(getChannelSource("user-news"), undefined, "the removed channel is passed over");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a restore that brings a channel's switches back adds the hint when it leaves the playlist", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    try {

      await mutateServiceOrder(LIST);
      await putSources(app, "cnn", { off: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ] });

      const reset = await postOrders(app, "/config/channels/reset-sources", {});
      const { body } = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

      assert.equal(body.message, "1 channel has its own order again. Reload the playlist in Channels DVR to see this change.");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a restore that gives no channel an order of its own answers a patch of no rows beside its panel and link", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["user-news"] = { name: "User News", url: "https://example.test/user-news" };
      data.channelSources["user-news"] = { first: ["user-news"] };
    });

    const reset = await postOrders(app, "/config/channels/reset-sources", {});

    await mutateChannels((data) => {

      Reflect.deleteProperty(data.channels, "user-news");
    });

    const { body } = await postOrders(app, "/config/channels/restore-sources", { previous: reset.body.previous });

    assert.equal(body.count, 0, "precondition: the restore gives no channel an order of its own");
    assert.equal(typeof body.panelHtml, "string", "the answer carries the Services panel");
    assert.deepEqual(body.patch?.rows, [], "and beside it the builder's patch, with no row moved");
    assert.equal(body.patch.counts.ownOrders, 0, "whose counts read none");
  });

  test("a body holding no record this process signed answers 400 with the refusal's sentence and writes nothing", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);
    const rename = t.mock.method(fs.promises, "rename");
    const record = { channelSources: { cnn: { added: [], fields: { off: ["cnn-cox"] }, removed: false } }, channels: {},
      tagRegistry: { deletedTags: { added: [], removed: [] }, tags: { added: [], removed: [] } } };

    for(const previous of [ undefined, "cnn", ["cnn"], forgeRecordText(record) ]) {

      // eslint-disable-next-line no-await-in-loop
      const { body, status } = await postOrders(app, "/config/channels/restore-sources", { previous });

      assert.equal(status, 400);
      assert.equal(body.error, "This change can no longer be undone.");
    }

    assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
    assert.equal(getChannelSource("cnn"), undefined, "and the forged record put nothing back");
  });
});
