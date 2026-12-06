/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bulk.test.ts: HTTP-level integration coverage for the bulk channel-operation endpoints. Three operations are exposed: auto-number assigns sequential numbers
 * to all visible channels, hdhr-bulk toggles HDHomeRun inclusion across the visible set, and bulk-tags applies tag operations to the visible set. The unit
 * tier covers the validation surface; this suite verifies the bulk operations actually mutate the persisted state across many channels in one transaction.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateServiceOrder } from "../../../src/config/services/services.ts";

describe("POST /config/channels/auto-number", () => {

  test("assigns sequential channel numbers starting from the requested start value", async () => {

    /* Auto-number takes a starting integer and assigns N, N+1, N+2, ... to the visible channels in sort order. With predefined channels populated, the first
     * few visible channels should receive the sequential numbers we requested.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/auto-number"), {

      body: JSON.stringify({ sortDirection: "asc", sortField: "name", start: 100 }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "auto-number should succeed; body: " + (await response.clone().text()).slice(0, 200));

    /* The first visible channel by name (alphabetical) should have channelNumber: 100. We don't assert a specific channel because the predefined catalog evolves;
     * we just confirm at least one entry has the assigned number.
     */
    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const entries = Object.entries(persisted).filter(([ , v ]) => v && (typeof v === "object") && ("channelNumber" in (v as Record<string, unknown>)));

    assert.ok(entries.length > 0, "at least one channel should have a channelNumber after auto-number");

    const numbers = entries.map(([ , v ]) => (v as { channelNumber: number }).channelNumber).toSorted((a, b) => a - b);

    assert.equal(numbers[0], 100, "the lowest assigned number should match start");
  });

  test("rejects an out-of-range start value with 400", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/auto-number"), {

      body: JSON.stringify({ start: 999999 }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "out-of-range start should reject");
  });

  test("clear mode (start: 0) removes channelNumber from all visible channels", async () => {

    /* Clear mode is a sentinel: start=0 means "remove all channel numbers." After running, no visible channel should carry a channelNumber.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // First assign numbers.
    await fetch(urlFor("/config/channels/auto-number"), {

      body: JSON.stringify({ start: 100 }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // Then clear.
    const response = await fetch(urlFor("/config/channels/auto-number"), {

      body: JSON.stringify({ start: 0 }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const withNumbers = Object.entries(persisted).filter(([ , v ]) => v && (typeof v === "object") && ("channelNumber" in (v as Record<string, unknown>)));

    assert.equal(withNumbers.length, 0, "no channel should carry a channelNumber after clear");
  });
});

describe("POST /config/channels/hdhr-bulk", () => {

  test("disables HDHR inclusion for all visible channels when enable=false", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/hdhr-bulk"), {

      body: JSON.stringify({ enable: false }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "hdhr-bulk disable should succeed; body: " + (await response.clone().text()).slice(0, 200));

    /* At least one channel should now carry hdhrEnabled: false. We don't assert all channels because the override may write only those that DIFFER from the
     * predefined default, but the change should land somewhere.
     */
    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const disabled = Object.entries(persisted).filter(([ , v ]) => (v as { hdhrEnabled?: boolean }).hdhrEnabled === false);

    assert.ok(disabled.length > 0, "hdhr-bulk disable should produce at least one channel with hdhrEnabled: false");
  });
});

describe("POST /config/channels/bulk-tags", () => {

  test("rejects an unknown action with 400", async () => {

    /* The endpoint validates action ∈ {"add", "remove"}. An unknown action is rejected with a clear error message before any tag manipulation runs.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/bulk-tags"), {

      body: JSON.stringify({ action: "delete", tag: "any-tag" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "unknown action should reject");
  });

  test("rejects an unknown tag (not in vocabulary) with 400", async () => {

    /* Tags must be in the vocabulary (managed via /config/tags). bulk-tags is a no-op-or-error operation: applying an unknown tag should reject rather than
     * silently no-op so operators see the misconfiguration immediately.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/bulk-tags"), {

      body: JSON.stringify({ action: "add", tag: "totally-unknown-tag-x9z2" }),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "unknown tag should reject");
  });
});

describe("POST /config/channels/restore - a bulk change put back", () => {

  test("auto-number's Undo takes each number back off, and passes over a numbered channel removed since with no fragment left for it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
    });

    const seeded = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const numbered = await postJson(app, "/config/channels/auto-number", { sortDirection: "asc", sortField: "name", start: 1 });

    assert.equal(typeof numbered.body["previous"], "string", "precondition: the answer carries the record");

    await mutateChannels((data) => {

      Reflect.deleteProperty(data.channels, "mine");
    });

    const { body } = await postJson(app, "/config/channels/restore", { previous: numbered.body["previous"] });
    const { mine: _mine, ...rest } = seeded;

    assert.deepEqual({ message: body["message"], passedOver: body["passedOver"], playlistHint: body["playlistHint"] }, { message: "Part of the change was " +
      "undone, because the rest of what it touched has changed since.", passedOver: 1, playlistHint: true }, "the removed channel is passed over");
    assert.ok((body["restored"] as number) > 0, "and every other number went back");
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), rest, "the file holds what it held before the numbers, the removed channel left out");
  });

  test("the HDHomeRun lineup's Undo puts each channel back in the lineup and carries no playlist hint", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
    });

    const seeded = await readPersistedJson(ctx, "channels.json");
    const excluded = await postJson(app, "/config/channels/hdhr-bulk", { enable: false });
    const { body } = await postJson(app, "/config/channels/restore", { previous: excluded.body["previous"] });

    assert.deepEqual({ passedOver: body["passedOver"], playlistHint: body["playlistHint"] }, { passedOver: 0, playlistHint: false },
      "an HDHomeRun field alone carries no hint");
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), seeded, "the file holds what it held before the change");
  });

  test("the bulk tag's Undo takes the tag back off each channel and carries the tag bundle", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.tagRegistry.tags = ["Favorites"];
    });

    const seeded = await readPersistedJson(ctx, "channels.json");
    const tagged = await postJson(app, "/config/channels/bulk-tags", { action: "add", tag: "Favorites" });
    const { body } = await postJson(app, "/config/channels/restore", { previous: tagged.body["previous"] });

    assert.deepEqual({ passedOver: body["passedOver"], playlistHint: body["playlistHint"] }, { passedOver: 0, playlistHint: true });
    assert.ok(Array.isArray(body["active"]) && (typeof body["modalBody"] === "string"), "the answer carries the tag bundle a tag route answers");
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), seeded, "the file holds what it held before the tag");
  });

  test("a bulk tag removal's Undo after that tag was deleted puts back on its channels only the tags the vocabulary holds", async () => {

    // The deleted name would stay out of sight until a tag of that name was made again, which would then find these channels carrying it unasked.
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.tagRegistry.tags = [ "Favorites", "Mine" ];
      data.channels["seed-a"] = { name: "Seed A", tags: [ "Favorites", "Mine" ], url: "https://example.test/a" };
    });

    const removed = await postJson(app, "/config/channels/bulk-tags", { action: "remove", tag: "Favorites" });
    const deleted = await fetch(app.urlFor("/config/tags/Favorites"), { method: "DELETE" });

    assert.deepEqual({ deleted: deleted.status, record: typeof removed.body["previous"] }, { deleted: 200, record: "string" },
      "precondition: the removal answered its record, and the tag is deleted");

    await postJson(app, "/config/channels/restore", { previous: removed.body["previous"] });

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, { tags?: string[] }>;

    assert.deepEqual(persisted["seed-a"]?.tags, ["Mine"], "the channel takes back the tags the vocabulary still holds");
  });
});

describe("bulk operations × service list scoping", () => {

  /* Bulk endpoints operate on getVisibleChannels() - the intersection of "enabled" and "available under the current service list." A user toggling the list
   * and then running a bulk operation expects the bulk to apply to what they see, not to the full catalog. This is the UX contract that a list-scoping
   * regression would violate.
   *
   * The canonical fixture for this suite: serviceOrder = ["hulu"]. abcnews has variants { cox, directv, hulu, sling, xfinity, yttv } and no site, so its
   * service tag set excludes "direct"; the service list is the only thing that determines whether abcnews appears in getVisibleChannels. amcthrillers has
   * only { sling, yttv } and no site, so it has no overlap with the list and falls out of getVisibleChannels. Channels with a "site" entry (e.g., abc) are
   * excluded from this fixture because their "direct" service tag is structurally always enabled by design, which would mask the list-scoping rule under
   * test.
   *
   * Each row clears the list in a finally, since the list outlives the context.
   */

  test("bulk auto-number under an active service list assigns numbers only to visible channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Apply a list that includes abcnews (has a hulu variant) and excludes amcthrillers (sling + yttv only). mutateServiceOrder owns both the persistence
    // write and the in-memory cache that getVisibleChannels reads through, so isPredefinedChannelDisabled / isChannelAvailableByService take effect immediately.
    await mutateServiceOrder(["hulu"]);

    try {

      const response = await fetch(urlFor("/config/channels/auto-number"), {

        body: JSON.stringify({ start: 100 }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200, "auto-number should succeed; body: " + (await response.clone().text()).slice(0, 200));

      const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
      const abcnews = persisted["abcnews"] as { channelNumber?: number } | undefined;
      const amcThrillers = persisted["amcthrillers"] as { channelNumber?: number } | undefined;

      assert.equal(typeof abcnews?.channelNumber, "number", "abcnews (hulu-available) must receive a channelNumber");
      assert.equal(amcThrillers?.channelNumber, undefined, "amcthrillers (off the list) must not receive a channelNumber");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("bulk HDHR toggle under an active service list applies only to visible channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      const response = await fetch(urlFor("/config/channels/hdhr-bulk"), {

        body: JSON.stringify({ enable: false }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200, "hdhr-bulk should succeed; body: " + (await response.clone().text()).slice(0, 200));

      const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
      const abcnews = persisted["abcnews"] as { hdhrEnabled?: boolean } | undefined;
      const amcThrillers = persisted["amcthrillers"] as { hdhrEnabled?: boolean } | undefined;

      assert.equal(abcnews?.hdhrEnabled, false, "abcnews (hulu-available) must have hdhrEnabled flipped to false");
      assert.equal(amcThrillers?.hdhrEnabled, undefined, "amcthrillers (off the list) must remain at the predefined default (no entry needed)");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("bulk tag assign under an active service list applies only to visible channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      /* "Sports" is a predefined tag in the active vocabulary. abcnews's predefined tags are ["News"] (Sports absent -> would gain Sports if visible).
       * amcthrillers's predefined tags are ["Entertainment", "Movies"] (Sports absent -> would gain Sports if visible). With the hulu list, only abcnews is
       * visible; the bulk-add must touch abcnews and skip amcthrillers.
       */
      const response = await fetch(urlFor("/config/channels/bulk-tags"), {

        body: JSON.stringify({ action: "add", tag: "Sports" }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200, "bulk-tags should succeed; body: " + (await response.clone().text()).slice(0, 200));

      const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
      const abcnews = persisted["abcnews"] as { tags?: string[] } | undefined;
      const amcThrillers = persisted["amcthrillers"] as { tags?: string[] } | undefined;

      assert.ok(abcnews?.tags?.includes("Sports"), "abcnews (hulu-available) must have Sports added");
      assert.equal(amcThrillers?.tags?.includes("Sports") ?? false, false, "amcthrillers (off the list) must not have Sports added");
    } finally {

      await mutateServiceOrder([]);
    }
  });

  test("clearing the service list after a scoped bulk reveals the original split between touched and untouched channels", async () => {

    /* Run an auto-number under a hulu-only list, then clear the list and inspect the listing. The visible channels (abcnews) carry the assigned numbers;
     * the channels the list left out (amcthrillers) carry no number. No orphan or duplicate entries appear - the bulk's list scope was the only thing
     * limiting its reach. This asserts the cross-cutting state-consistency guarantee: list scoping is a soft window into a coherent global state, not a way to
     * fork the state into two divergent halves.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateServiceOrder(["hulu"]);

    try {

      await fetch(urlFor("/config/channels/auto-number"), {

        body: JSON.stringify({ start: 100 }),
        headers: { "content-type": "application/json" },
        method: "POST"
      });
    } finally {

      // Clear the list, whether or not the auto-number call answered. Subsequent reads see the union of visible (numbered) and left-out
      // (un-numbered) channels.
      await mutateServiceOrder([]);
    }

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const abcnews = persisted["abcnews"] as { channelNumber?: number } | undefined;
    const amcThrillers = persisted["amcthrillers"] as { channelNumber?: number } | undefined;

    assert.equal(typeof abcnews?.channelNumber, "number", "abcnews keeps its assigned number after the list clears");
    assert.equal(amcThrillers?.channelNumber, undefined, "amcthrillers still has no channelNumber after the list clears (the bulk never touched it)");
  });
});
