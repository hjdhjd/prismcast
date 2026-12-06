/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * crud.test.ts: HTTP-level integration coverage for the channel CRUD lifecycle. The unit tier (crud.test.ts under src/) covers the route handlers' branching
 * logic against synthetic Express stubs; this suite exercises the same handlers through a real Express boot, end-to-end with persistence. The pattern across
 * tests: POST creates, PUT edits, DELETE removes, POST/:key/revert restores predefined defaults. Each test verifies on-disk state matches the API response.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { forgeRecordText, readRecordText } from "../../helpers/undo.helpers.ts";
import { PLAYLIST_HINT } from "../../../src/routes/config/channels/http/playlistHint.shared.ts";
import assert from "node:assert/strict";
import fs from "node:fs";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { setServiceOrder } from "../../../src/config/services/services.ts";

/**
 * Builds a complete form-shape body for the channel CRUD endpoints. Defaults to the abc canonical shape; callers override fields they want to test. The keys
 * mirror what the channel edit form submits.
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

describe("POST /config/channels - create user channel", () => {

  test("creates a new user channel with the submitted fields", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ key: "my-custom", name: "Custom", url: "https://example.test/custom" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "POST should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.ok("my-custom" in persisted, "user channel should be persisted on disk");

    const entry = persisted["my-custom"] as { name: string; url: string };

    assert.equal(entry.name, "Custom");
    assert.equal(entry.url, "https://example.test/custom");
  });

  test("an add on a user profile answers the warning for the profile's service when the list leaves it out", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* The channel's URL sits on a domain no mapping answers, so it reads the direct tag and would warn of nothing. Its profile maps to a service the list leaves out,
     * so the add's answer carries that service.
     */
    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "standard", service: "Mapped Service", serviceTag: "mappedservice" };
    });

    setServiceOrder(["hulu"]);

    try {

      const response = await fetch(urlFor("/config/channels"), {

        body: JSON.stringify(makeFormBody({ key: "profile-bound", name: "Profile Bound", profile: "standard", url: "https://unmapped.example.test/watch" })),
        headers: { "content-type": "application/json" },
        method: "POST"
      });

      assert.equal(response.status, 200, "POST should succeed; body: " + (await response.clone().text()).slice(0, 200));

      const body = await response.json() as { serviceWarning?: unknown };

      assert.deepEqual(body.serviceWarning, { serviceLabel: "Mapped Service", serviceTag: "mappedservice" });
    } finally {

      setServiceOrder([]);
    }
  });

  test("rejects creation without a key", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ name: "Custom", url: "https://example.test/custom" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "creation without a key should reject with 400");
  });

  test("refuses a profile under a former builtin name and writes nothing, because an edit stores the name as typed", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const response = await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ key: "former-name", name: "Former Name", profile: "keyboardIframe", url: "https://example.test/former" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "the former name is refused");
    assert.match(await response.text(), /The profile must be a builtin or custom profile\./, "as a profile no builtin or custom profile carries");
    await assert.rejects(readPersistedJson(ctx, "channels.json"), { code: "ENOENT" }, "and no channels file is written");
  });
});

describe("DELETE /config/channels/:key - delete user channel", () => {

  test("deletes a user channel from disk", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Seed via POST.
    await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ key: "my-custom", name: "Custom", url: "https://example.test/custom" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // Delete.
    const response = await fetch(urlFor("/config/channels/my-custom"), { method: "DELETE" });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("my-custom" in persisted, false, "user channel should be removed from disk");
  });

  test("rejects deletion of a non-user channel (predefined-only)", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // abc is a predefined-only channel - no user override exists.
    const response = await fetch(urlFor("/config/channels/abc"), { method: "DELETE" });

    // Predefined-only channels can't be deleted; the endpoint refuses.
    assert.notEqual(response.status, 200, "predefined-only channels should not be deleteable");
  });

  test("deleting a channel the user added removes every stored entry naming it, a copy its group folds included", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-copy"] = { canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/other" };
      data.channels["other"] = { name: "Other", url: "https://example.test/other" };
      data.channelSources["mine"] = { first: ["mine-my"] };
    });

    const response = await fetch(urlFor("/config/channels/mine"), { method: "DELETE" });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    for(const key of [ "mine", "mine-copy", "mine-my" ]) {

      assert.equal(key in persisted, false, key + " should be removed from disk");
    }

    assert.ok("other" in persisted, "another channel stands");
    assert.equal("channelSources" in persisted, false, "the channel's choice goes with it");
  });

  test("deleting a predefined channel's override removes that one key, and a user variant of the channel stands", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
      data.channels["abc-own"] = { canonicalKey: "abc", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/abc" };
    });

    const response = await fetch(urlFor("/config/channels/abc"), { method: "DELETE" });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("abc" in persisted, false, "the override is removed");
    assert.ok("abc-own" in persisted, "the user's variant of the channel stands");
  });

  test("deleting a variant's key removes that one key, and its channel stands", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/other" };
    });

    const response = await fetch(urlFor("/config/channels/mine-my"), { method: "DELETE" });

    assert.equal(response.status, 200);

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("mine-my" in persisted, false, "the variant is removed");
    assert.ok("mine" in persisted, "its channel stands");
  });
});

describe("POST /config/channels/:key/revert - revert override to predefined", () => {

  test("removes the user override and restores the predefined defaults", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    /* Seed a channelNumber override via PUT, then revert. The on-disk file should no longer carry the override entry. */
    await fetch(urlFor("/config/channels/abc"), {

      body: JSON.stringify({ channelNumber: "7", name: "ABC", sources: [{ channelSelector: "ABC", key: "abc", url: "https://abc.com/watch-live" }] }),
      headers: { "content-type": "application/json" },
      method: "PUT"
    });

    const beforePersisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.ok("abc" in beforePersisted, "override should be on disk before revert");

    // Revert.
    const response = await fetch(urlFor("/config/channels/abc/revert"), { method: "POST" });

    assert.equal(response.status, 200, "revert should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const afterPersisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("abc" in afterPersisted, false, "override entry should be deleted by revert");
  });
});

describe("POST /config/channels/restore - a delete and a revert put back", () => {

  // A channel the user added with a variant of its own and a source choice naming it, so the delete's prune of the choice is in its record.
  const seedMine = async (): Promise<void> => {

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://www.hulu.com/watch/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "Own Spelling", url: "https://www.hulu.com/watch/other" };
      data.channelSources["mine"] = { first: ["mine-my"] };
    });
  };

  test("a delete's record holds the channel, its variant and the choice the prune took, and its Undo puts each back with the playlist hint", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await seedMine();

    const seeded = await readPersistedJson(ctx, "channels.json");
    const deleted = await (await fetch(app.urlFor("/config/channels/mine"), { method: "DELETE" })).json() as { previous?: string };
    const record = readRecordText(deleted.previous) as { channelSources: Record<string, unknown>; channels: Record<string, { removed: boolean }> };

    assert.deepEqual({ choice: record.channelSources["mine"], removed: Object.entries(record.channels).map(([ key, change ]) => [ key, change.removed ]) },
      { choice: { added: [], fields: { first: ["mine-my"] }, removed: true }, removed: [ [ "mine", true ], [ "mine-my", true ] ] },
      "the record holds the channel and its variant removed whole, and the choice the prune took");

    const { body, status } = await postJson(app, "/config/channels/restore", { previous: deleted.previous });

    assert.equal(status, 200, JSON.stringify(body));
    assert.deepEqual({ message: body["message"], passedOver: body["passedOver"], playlistHint: body["playlistHint"], restored: body["restored"] },
      { message: "The change was undone.", passedOver: 0, playlistHint: true, restored: 3 }, "every entry went back, and the hint is a member of its own");
    assert.ok((body["patch"] as { rows: { key: string }[] }).rows.some((row) => row.key === "mine"), "the patch holds the channel's row");
    assert.deepEqual(await readPersistedJson(ctx, "channels.json"), seeded, "the file holds what it held before the delete");
  });

  test("a delete's Undo after another channel took the key passes over the channel, and its variant and its choice stay out with it", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await seedMine();

    const deleted = await (await fetch(app.urlFor("/config/channels/mine"), { method: "DELETE" })).json() as { previous?: string };

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Another", url: "https://example.test/another" };
    });

    const { body, status } = await postJson(app, "/config/channels/restore", { previous: deleted.previous });
    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal(status, 200, JSON.stringify(body));
    assert.deepEqual({ message: body["message"], passedOver: body["passedOver"], patch: body["patch"], restored: body["restored"] },
      { message: "Nothing was restored, because everything this change touched has changed since.", passedOver: 3, patch: undefined, restored: 0 },
      "nothing went back, so the answer says so and carries no patch");
    assert.deepEqual({ channelSources: persisted["channelSources"], mine: persisted["mine"], variant: persisted["mine-my"] },
      { channelSources: undefined, mine: { name: "Another", url: "https://example.test/another" }, variant: undefined },
      "the channel that took the key stands, and the variant and the choice stay out");
  });

  test("text whose signature does not hold, as a record an earlier run signed, is refused with nothing written", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await seedMine();

    const deleted = await (await fetch(app.urlFor("/config/channels/mine"), { method: "DELETE" })).json() as { previous?: string };
    const rename = t.mock.method(fs.promises, "rename");
    const { body, status } = await postJson(app, "/config/channels/restore", { previous: forgeRecordText(readRecordText(deleted.previous)) });

    assert.deepEqual({ error: body["error"], status }, { error: "This change can no longer be undone.", status: 400 });
    assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
    assert.equal("mine" in (await readPersistedJson(ctx, "channels.json") as Record<string, unknown>), false, "and the channel stays deleted");
  });

  test("a revert's record holds the override's fields on the catalog key, and its Undo puts them back", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const app = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["abc"] = { channelNumber: 7 };
    });

    const reverted = await postJson(app, "/config/channels/abc/revert", {});

    assert.deepEqual((readRecordText(reverted.body["previous"]) as { channels: unknown }).channels, { abc: { added: [], fields: { channelNumber: 7 }, removed: false } },
      "a catalog key's entry is recorded as the fields it held, since that key always stands");

    const { body } = await postJson(app, "/config/channels/restore", { previous: reverted.body["previous"] });

    assert.deepEqual({ playlistHint: body["playlistHint"], restored: body["restored"] }, { playlistHint: true, restored: 1 });
    assert.deepEqual((await readPersistedJson(ctx, "channels.json") as Record<string, unknown>)["abc"], { channelNumber: 7 }, "the override is back");
  });
});

describe("PUT /config/channels/:key - user-only channel full replace", () => {

  /* The user-only PUT path (no predefined base for the key) rebuilds the entire stored record from the submitted form and replaces the old one wholesale - it is
   * not a field-merge. A field present on the original record but absent from the edit must vanish from disk. The response's playlist-reload hint is derived from
   * the actual old-to-new M3U-field diff (playlistHintForChange over M3U_FIELDS), so an edit that changes an M3U-visible field carries the hint and an edit that
   * touches only non-M3U fields does not. These tests assert both halves: full replacement and diff-derived hinting.
   */

  test("replaces the whole record - a field cleared in the edit is removed from disk - and an M3U change yields the reload hint", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Seed a user channel carrying both a stationId and a channelNumber (both M3U-visible identity fields).
    await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ channelNumber: "7", key: "my-custom", name: "Custom", stationId: "12345", url: "https://example.test/custom" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // Edit: rename the channel and clear both the stationId and channelNumber by submitting them empty. The rebuilt record should carry only name and url.
    const response = await fetch(urlFor("/config/channels/my-custom"), {

      body: JSON.stringify({ name: "Renamed", sources: [{ key: "my-custom", url: "https://example.test/custom" }] }),
      headers: { "content-type": "application/json" },
      method: "PUT"
    });

    assert.equal(response.status, 200, "PUT should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const body = await response.json() as { message: string; success: boolean };

    // The name (an M3U field) changed, so the reload hint must be appended to the message.
    assert.ok(body.message.endsWith(PLAYLIST_HINT), "an M3U field change must append the playlist reload hint");

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.ok("my-custom" in persisted, "the edited channel should still be on disk");

    const entry = persisted["my-custom"] as Record<string, unknown>;

    assert.equal(entry["name"], "Renamed", "the name should reflect the edit");
    assert.equal("stationId" in entry, false, "the cleared stationId must be dropped by the full-record replace");
    assert.equal("channelNumber" in entry, false, "the cleared channelNumber must be dropped by the full-record replace");
  });

  test("an edit that touches no M3U field omits the reload hint while still replacing the record", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Seed with a channelSelector (a non-M3U binding field) and an initial URL.
    await fetch(urlFor("/config/channels"), {

      body: JSON.stringify(makeFormBody({ channelSelector: "OLD", key: "my-custom", name: "Custom", url: "https://example.test/a" })),
      headers: { "content-type": "application/json" },
      method: "POST"
    });

    // Edit: keep every M3U field identical (name unchanged, no station/number/logo/guide) and change only the channelSelector and the URL. Neither is an M3U field,
    // so the response must NOT carry the reload hint even though the record genuinely changed.
    const response = await fetch(urlFor("/config/channels/my-custom"), {

      body: JSON.stringify({ name: "Custom", sources: [{ channelSelector: "NEW", key: "my-custom", url: "https://example.test/b" }] }),
      headers: { "content-type": "application/json" },
      method: "PUT"
    });

    assert.equal(response.status, 200, "PUT should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const body = await response.json() as { message: string; success: boolean };

    assert.equal(body.message.includes(PLAYLIST_HINT), false, "a non-M3U-only edit must not append the playlist reload hint");

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const entry = persisted["my-custom"] as Record<string, unknown>;

    assert.equal(entry["channelSelector"], "NEW", "the channelSelector should reflect the edit");
    assert.equal(entry["url"], "https://example.test/b", "the url should reflect the edit");
  });
});

describe("PATCH /config/channels/:key - inline cell edits", () => {

  /* PATCH updates exactly one inline-editable cell per request. These tests assert the storage contract for the value-shaping branches on a predefined channel
   * (abcnews ships with stationId "113380" and tags ["News"]), where an override is stored as a delta against the predefined base so an explicit "clear" survives
   * as an on-disk null rather than being dropped:
   *   - stationId "" clears the stored override to null (the predefined base has a stationId, so the null-clear is preserved).
   *   - hdhrEnabled stores false only when disabling; enabling clears the override (persisting neither true nor false).
   *   - tags are sorted before storage so the normalizer's order-independent equality check sees a canonical order regardless of submitted order.
   */

  test("stationId submitted empty clears the stored override to null", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/channels/abcnews"), {

      body: JSON.stringify({ stationId: "" }),
      headers: { "content-type": "application/json" },
      method: "PATCH"
    });

    assert.equal(response.status, 200, "PATCH should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const entry = persisted["abcnews"] as Record<string, unknown>;

    assert.equal("stationId" in entry, true, "the cleared stationId must persist as an explicit override key");
    assert.equal(entry["stationId"], null, "clearing the stationId against a predefined base stores null, not an absent field");
  });

  test("hdhrEnabled stores false only when disabling; enabling clears the override", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Disable: false is stored as an explicit override against the predefined base (which has no hdhrEnabled field, defaulting to included).
    const disableResponse = await fetch(urlFor("/config/channels/abcnews"), {

      body: JSON.stringify({ hdhrEnabled: false }),
      headers: { "content-type": "application/json" },
      method: "PATCH"
    });

    assert.equal(disableResponse.status, 200, "disabling PATCH should succeed; body: " + (await disableResponse.clone().text()).slice(0, 200));

    const disabled = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const disabledEntry = disabled["abcnews"] as Record<string, unknown>;

    assert.equal(disabledEntry["hdhrEnabled"], false, "disabling must persist hdhrEnabled false");

    // Enable: true maps to null in the handler, which is a no-op against the base and collapses the override entry entirely - neither true nor false is stored.
    const enableResponse = await fetch(urlFor("/config/channels/abcnews"), {

      body: JSON.stringify({ hdhrEnabled: true }),
      headers: { "content-type": "application/json" },
      method: "PATCH"
    });

    assert.equal(enableResponse.status, 200, "enabling PATCH should succeed; body: " + (await enableResponse.clone().text()).slice(0, 200));

    const enabled = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;

    assert.equal("abcnews" in enabled, false, "enabling must clear the override entirely, storing neither true nor false");
  });

  test("tags are sorted before storage regardless of submitted order", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    // Submit three predefined tags in a deliberately unsorted order. They differ from the base's ["News"] so the override is stored rather than collapsed.
    const response = await fetch(urlFor("/config/channels/abcnews"), {

      body: JSON.stringify({ tags: [ "Sports", "News", "Documentary" ] }),
      headers: { "content-type": "application/json" },
      method: "PATCH"
    });

    assert.equal(response.status, 200, "PATCH should succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "channels.json") as Record<string, unknown>;
    const entry = persisted["abcnews"] as { tags?: unknown };

    assert.deepEqual(entry.tags, [ "Documentary", "News", "Sports" ], "tags must be persisted in canonical sorted order");
  });
});
