/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * service-order.test.ts: HTTP-level integration coverage for the service-order endpoint. The ranked list restricts which channels appear in the table/playlist based
 * on which streaming services the user subscribes to, and ranks them, which keeps channel availability in production consistent with what the user actually configures.
 */
import { bootApp, createIntegrationContext, initializePersistence, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { getServiceOrder, mutateServiceOrder } from "../../../src/config/services.ts";
import assert from "node:assert/strict";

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

    // The filter is cleared at the end, since it outlives the context.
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

  test("an empty services array means 'no filter active' (clears the filter)", async () => {

    /* The semantic of an empty array is "all services pass." After clearing, channels.serviceOrder on disk should be either absent or empty. We don't assert
     * which because filterDefaults may strip an empty array; we just confirm no filter remains.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Set a filter first.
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

    assert.equal(enabled.length, 0, "serviceOrder should be empty (filter cleared)");
  });
});
