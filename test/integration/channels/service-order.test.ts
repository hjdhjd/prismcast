/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service-order.test.ts: HTTP-level integration coverage for the service-order endpoint. The ranked list restricts which channels appear in the table/playlist based
 * on which streaming services the user subscribes to, and ranks them, which keeps channel availability in production consistent with what the user actually configures.
 */

import { bootApp, createIntegrationContext, initializePersistence, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getEffectiveOrder, getServiceGroup, getServiceOrder, mutateServiceOrder } from "../../../src/config/services/services.ts";
import assert from "node:assert/strict";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";

describe("POST /config/service-order - the rows whose order moved", () => {

  test("a list moving any of a channel's order answers with its row, the head or a source behind it, so the page and the server name one order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const post = async (services: string[]): Promise<{ patch: { rows: { key: string }[] } }> => {

      const response = await fetch(urlFor("/config/service-order"), {

        body: JSON.stringify({ services }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200);

      return await response.json() as { patch: { rows: { key: string }[] } };
    };

    try {

      await post([ "direct", "cox", "hulu" ]);

      const moved = await post([ "direct", "hulu", "cox" ]);

      assert.equal(moved.patch.rows.some((row) => row.key === "abcnews"), true, "abcnews's first source moved from Cox to Hulu, so its row re-renders");
      assert.equal(moved.patch.rows.some((row) => row.key === "cnn"), true, "cnn's own website stays first and the sources behind it moved, so its row re-renders");
      assert.equal(moved.patch.rows.some((row) => row.key === "amcthrillers"), false, "a channel with no source on the lists moved nothing, so its row does not");

      const same = await post([ "direct", "hulu", "cox" ]);

      assert.deepEqual(same.patch.rows, [], "a repeat of the list moves no order");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/service-order - the Sources cell each moved row carries", () => {

  /**
   * Boots the application and returns a poster of lists, answering each row the save rendered by its key.
   * @param urlFor - The booted application's URL builder.
   * @returns The poster.
   */
  const postListWith = (urlFor: (path: string) => string) => async (services: string[]): Promise<Map<string, string>> => {

    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200);

    const { patch } = await response.json() as { patch: { rows: { displayRow: string; key: string }[] } };

    return new Map(patch.rows.map((row) => [ row.key, row.displayRow ]));
  };

  /**
   * Reads what a row's Sources cell shows after its first source: the first icon's name, and how many sources follow in all, the icons and the count past them.
   * @param row - The row's HTML.
   * @returns The source behind the head, null when none follows, and the number following it.
   */
  const followingOf = (row: string): { next: string | null; total: number } => {

    const icons = Array.from(row.matchAll(/<span class="provider-display"[^>]* data-logo-only>([^<]*)<\/span>/g), (match) => match[1] ?? "");
    const more = Number(/<span class="sources-cell-more" title="[^"]*">\+(\d+)<\/span>/.exec(row)?.[1] ?? "0");

    return { next: icons[0] ?? null, total: icons.length + more };
  };

  test("a list moving only a channel's second source answers its row, whose cell names the new second source", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const post = postListWith(urlFor);

    try {

      const before = await post([ "direct", "cox", "hulu", "yttv" ]);

      assert.deepEqual(followingOf(before.get("cnn") ?? ""), { next: "Cox Contour TV", total: 3 }, "precondition: Cox follows the channel's website");

      const after = await post([ "direct", "hulu", "cox", "yttv" ]);

      assert.deepEqual(followingOf(after.get("cnn") ?? ""), { next: "Hulu", total: 3 }, "the head stands and the cell names the source behind it");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a first list answers the rows whose walk grew though their order stands, and no list cuts them back to the head", async () => {

    /* No list cuts a walk to its head, so a first list can leave a channel's order exactly as it stood and still put names in its cell. A channel whose sources are
     * already in the list's order is that case: the compare has to read the walk the cell names rather than the order behind it.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const post = postListWith(urlFor);
    const order = getEffectiveOrder("cnn");
    const sources = getServiceGroup("cnn")?.variants ?? [];

    assert.ok(order.length > 2, "precondition: the channel holds a walk to grow into");

    try {

      // The list names the channel's own services in the channel's own order, which moves nothing.
      const first = await post(sources.map((source) => source.listTag));

      assert.deepEqual(getEffectiveOrder("cnn"), order, "precondition: the first list moved no order");
      assert.deepEqual(followingOf(first.get("cnn") ?? ""), { next: sources[1]?.label ?? null, total: order.length - 1 }, "the row's cell grows to the whole walk");

      const none = await post([]);

      assert.ok(none.has("cnn"), "taking the list away moves the walk again");
      assert.doesNotMatch(none.get("cnn") ?? "", /sources-cell-more/, "and the cell names the head alone");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("a list moving a channel from one reason to the other answers its row, with its walk standing empty", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const post = postListWith(urlFor);

    await mutateChannels((data) => {

      data.channelSources["abcnews"] = { off: ["abcnews-hulu"] };
    });

    try {

      assert.match((await post(["hulu"])).get("abcnews") ?? "", /class="[^"]*\bchannel-sources-off\b/,
        "precondition: the channel's one listed source is off, so it stays in view");
      assert.deepEqual(getEffectiveOrder("abcnews"), [], "precondition: its walk is empty");

      const left = await post(["paramountplus"]);

      assert.deepEqual(getEffectiveOrder("abcnews"), [], "precondition: its walk stands empty");
      assert.match(left.get("abcnews") ?? "", /class="[^"]*\bchannel-unavailable\b/, "with its every service off the list the row takes the class that hides");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/service-order - the list", () => {

  test("a repeated service answers 400 with its sentence and leaves the list as it was", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    try {

      await mutateServiceOrder([ "direct", "cox" ]);

      const response = await fetch(urlFor("/config/service-order"), {

        body: JSON.stringify({ services: [ "direct", "hulu", "hulu" ] }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 400);
      assert.equal((await response.json() as { error: string }).error, "A service can be on the list only once.");
      assert.deepEqual(getServiceOrder(), [ "direct", "cox" ], "the running list stands");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("the answer carries the list as written, Channel Website first when the body leaves it out and where the body puts it otherwise", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const post = async (services: string[]): Promise<{ services: string[] }> => {

      const response = await fetch(urlFor("/config/service-order"), {

        body: JSON.stringify({ services }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      return await response.json() as { services: string[] };
    };

    try {

      assert.deepEqual((await post([ "hulu", "cox" ])).services, [ "direct", "hulu", "cox" ]);
      assert.deepEqual((await post([ "hulu", "direct", "cox" ])).services, [ "hulu", "direct", "cox" ]);
      assert.deepEqual((await post([])).services, [], "an empty list stays the list a user has not chosen");
    } finally {

      await mutateServiceOrder([]);
    }
  });
});

describe("POST /config/service-order", () => {

  test("sets the enabled services list and persists it to config.json", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: [ "hulu", "sling" ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // The list is cleared at the end, since it outlives the context.
    try {

      assert.equal(response.status, 200, "service-order update should succeed; body: " + (await response.clone().text()).slice(0, 200));

      const persisted = await readPersistedJson(ctx, "config.json") as { channels?: { serviceOrder?: string[] } };
      const enabled = persisted.channels?.serviceOrder ?? [];

      assert.deepEqual(enabled, [ "direct", "hulu", "sling" ], "serviceOrder should hold the request behind Channel Website, which a chosen list always holds");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("rejects a non-array body with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: "not-an-array" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "non-array body should reject");
  });

  test("rejects an unknown service tag with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: [ "hulu", "totally-unknown-service-x9z2" ] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "unknown service tag should reject");
  });

  test("an empty services array means 'no list saved' (clears the list)", async () => {

    /* The semantic of an empty array is "all services pass." After clearing, channels.serviceOrder on disk should be either absent or empty. We don't assert
     * which because filterDefaults may strip an empty array; we just confirm no list remains.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Set a list first.
    await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: ["hulu"] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // Clear it.
    const response = await fetch(urlFor("/config/service-order"), {

      body: JSON.stringify({ services: [] }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "config.json") as { channels?: { serviceOrder?: string[] } };
    const enabled = persisted.channels?.serviceOrder ?? [];

    assert.equal(enabled.length, 0, "serviceOrder should be empty (list cleared)");
  });
});
