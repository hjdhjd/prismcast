/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profile-management.test.ts: Integration coverage for the profile/domain HTTP route handlers in src/routes/config/profiles.ts. Phase 1's profiles.test.ts
 * drives mutateProfiles directly - this suite exercises the wire-level surface that the UI actually hits, end-to-end through Express. The route handlers are
 * the concentrated entry point for every user-facing profile and domain change; a save-drops-state regression in any of them (POST that wholesale-replaces
 * profile state instead of merging, DELETE that orphans domain mappings) would slip past Phase 1's per-mutator coverage entirely.
 *
 * What's asserted:
 *
 *   1. POST /config/profiles creates a profile and its domain mappings together as one transaction - both land on disk in the right shape, and the domain's
 *      `profile` reference points at the just-created key (no orphan domain entries).
 *   2. POST /config/profiles is a per-key partial update - posting an update to one profile leaves the other profiles' on-disk bytes byte-identical. This is
 *      the cross-profile analog of cross-store-isolation (which asserted the cross-FILE rule; this suite asserts the cross-PROFILE rule inside one file).
 *   3. DELETE /config/profiles/:key cascades to every domain mapping that referenced that profile - no orphan domain entries remain, and other profiles'
 *      domain mappings are untouched.
 *   4. POST /config/profiles with an invalid profile body produces a 400 envelope and zero on-disk state mutation - profiles.json is byte-identical pre/post.
 *   5. Concurrent POSTs to two distinct profile keys both succeed and both land on disk - the per-store mutator queue serializes the writes correctly without
 *      either losing the other's update.
 *   6. GET /config/profiles projects each profile into one summary entry: channelCount, the reverse-looked-up domains that reference it, the extends and
 *      channel-selection-strategy fields (falling back to the "default"/"inherited" sentinels when the profile declares neither), and the whole list sorted
 *      by key.
 *   7. POST /config/profiles drops a retired flag the posted profile carries before validation, so the wizard's resave of a profile an older build wrote the
 *      flag into saves without it rather than answering 400.
 *
 * Why bootApp instead of calling mutateProfiles directly: every route handler ships its own validation, sanitization, and merge logic ahead of the mutator
 * call, and those layers ARE under test. Calling the mutator directly would exercise the persistence layer but skip the HTTP-side logic that the UI depends
 * on. Cross-profile isolation, validation rejection, and the delete cascade are all behaviors that live in the route handler, not the persistence layer.
 *
 * Why we use a non-builtin domain ("myservice.example.test"): src/config/profiles/userProfiles.ts validateDomain rejects domains that collide with the builtin
 * DOMAIN_CONFIG map. Picking a fictitious .example.test hostname keeps the test self-contained and avoids coupling test fidelity to the builtin catalog.
 */

import { bootApp, createIntegrationContext, initializePersistence, postJson, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { describe, test } from "node:test";
import { firstOf, nthOf } from "../../../src/testing.helpers.ts";
import { forgeRecordText, readRecordText } from "../../helpers/undo.helpers.ts";
import type { BootedApp } from "../../helpers/integration.helpers.ts";
import assert from "node:assert/strict";
import fs from "node:fs";
import { getChannelListing } from "../../../src/config/channels/userChannels.ts";
import { mutateChannels } from "../../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../../src/config/profiles/userProfiles.ts";
import { readFile } from "node:fs/promises";

/**
 * Builds the JSON body for a POST /config/profiles request. The route handler expects `{ key, profile, domains? }`; this helper centralizes the shape so each
 * test focuses on the values being exercised rather than re-asserting the request shape on every call. standard is the canonical builtin base profile
 * for "extends" since it's the simplest user-extensible base in src/config/profiles/siteProfiles.ts.
 * @param key - User profile key.
 * @param description - Profile description.
 * @param domains - Optional domain mappings keyed by hostname.
 * @returns The JSON-stringifiable request body.
 */
function makePostBody(key: string, description: string, domains?: Record<string, { profile?: string; service?: string; serviceTag?: string }>): unknown {

  return {

    domains,
    key,
    profile: { description, extends: "standard", summary: description }
  };
}

describe("POST /config/profiles - create and update", () => {

  test("a POST that includes both a profile and a domain mapping creates them together in one transaction", async () => {

    /* The wizard's "Save" button ships a single POST carrying the new profile AND every domain mapping the user assigned to it. The route handler must save
     * both atomically so the UI never sees an intermediate state where the profile exists but its domain mappings don't (or vice versa). Without this, a UI
     * refresh between sub-saves would surface a half-built profile to the operator. The integration assertion is that profiles.json - on disk after the POST -
     * carries both the new profile entry under the right key and the new domain entry pointing at that key.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const body = makePostBody("integration-test", "integration test profile", {

      "myservice.example.test": { profile: "integration-test", service: "MyService", serviceTag: "myservice" }
    });

    const response = await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify(body),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "POST /config/profiles must succeed; body: " + (await response.clone().text()).slice(0, 200));

    // Disk-side assertion: profiles.json carries both the new profile and the new domain mapping. We narrow the unknown into the documented on-disk shape
    // (profiles.ts persistence layer emits { profiles: ..., domains: ..., schemaVersion, migrationsApplied? } via prepareProfilesForWrite).
    const persisted = await readPersistedJson(ctx, "profiles.json") as { profiles?: Record<string, unknown>; domains?: Record<string, unknown> };

    assert.equal(typeof persisted.profiles, "object", "profiles.json must persist a profiles map");
    assert.ok(persisted.profiles && ("integration-test" in persisted.profiles), "the new profile must be present under its key");

    assert.equal(typeof persisted.domains, "object", "profiles.json must persist a domains map");
    assert.ok(persisted.domains && ("myservice.example.test" in persisted.domains), "the new domain mapping must be present under its hostname");

    const domainEntry = (persisted.domains as Record<string, { profile?: string }>)["myservice.example.test"];

    assert.equal(domainEntry?.profile, "integration-test", "the domain mapping's profile reference must point at the just-created profile key");
  });

  test("a POST whose domain mapping references a provider profile is accepted", async () => {

    /* Mapping a domain onto a provider profile is coherent - the builtin DOMAIN_CONFIG entries do exactly that. disneyNow is absent from the UI profile
     * catalog, which lists only the general table plus the user's own profiles, so this mapping validates only because the reference is tested against the
     * single builtin lookup rather than that catalog.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const body = makePostBody("provider-ref-test", "provider reference profile", {

      "providerref.example.test": { profile: "disneyNow", service: "MyService", serviceTag: "myservice" }
    });

    const response = await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify(body),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "a domain mapping naming a provider profile must save; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "profiles.json") as { domains?: Record<string, { profile?: string }> };

    assert.equal(persisted.domains?.["providerref.example.test"]?.profile, "disneyNow", "the domain mapping persists its provider-profile reference");
  });

  test("a POST whose profile carries each retired flag saves with every one dropped", async () => {

    /* The wizard posts back every stored field it does not render, so a profile an older build wrote a retired flag into comes back carrying it on a resave. The
     * route drops the flag before validation, so the save lands rather than answering 400, and the file holds the profile without it.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);
    const saved = { description: "retired flags", extends: "standard", fullscreenSelector: ".maximize", summary: "retired flags" };

    const response = await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify({ key: "retired-flags", profile: { ...saved, fullscreenKey: "f", useRequestFullscreen: true } }),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "a profile carrying retired flags must save; body: " + (await response.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "profiles.json") as { profiles?: Record<string, unknown> };

    assert.deepEqual(persisted.profiles?.["retired-flags"], saved, "the stored profile holds every posted field but the retired flags");
  });

  test("a POST update to one profile leaves all other profile entries byte-identical on disk", async () => {

    /* The cross-profile isolation rule. The wizard's edit flow loads one profile, lets the user mutate it, and POSTs the result. The route handler
     * cleans up stale domain mappings for the targeted profile and merges the new profile entry into the existing profiles map. Both happen in-place inside the
     * mutateProfiles callback: the stale-mapping loop deletes domains whose `profile` field matches the key, then the per-key write `data.profiles[key] = profile`
     * adds or replaces just that one entry without disturbing any other. A regression that wholesale-replaced profile state - that re-emitted the profiles map
     * without copying every untouched entry - is the save-drops-state class upgrade-preservation.test.ts guards, here on the profiles surface.
     *
     * We seed three profiles (a, b, c), capture the full profiles.json bytes, POST an edit to profile-b, and assert that profile-a's and profile-c's per-key
     * JSON projections (via stringifySorted-equivalent JSON.stringify with sorted keys) are byte-identical pre/post. We compare per-entry rather than full-file
     * because the targeted entry's bytes change and the metadata (schemaVersion ordering) may shift if the file's overall key set changes.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed three distinct profiles via the production mutator (skipping the route layer; the test is about isolation under route-driven update, not initial
    // creation - the seed shape just needs to be on disk).
    await mutateProfiles((data) => {

      data.profiles["profile-a"] = { description: "A", extends: "standard", summary: "A summary" };
      data.profiles["profile-b"] = { description: "B", extends: "standard", summary: "B summary" };
      data.profiles["profile-c"] = { description: "C", extends: "standard", summary: "C summary" };
    });

    // Capture pre-update bytes for each non-targeted entry. JSON.stringify with a sorted-key replacer matches what the persistence layer produces, so this
    // projection is the same one the file store uses end-to-end.
    const persistedBefore = await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> };
    const profileABefore = JSON.stringify(persistedBefore.profiles["profile-a"]);
    const profileCBefore = JSON.stringify(persistedBefore.profiles["profile-c"]);

    const { urlFor } = await bootApp(ctx);

    // Post an update to profile-b only.
    const response = await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify(makePostBody("profile-b", "B updated", undefined)),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 200, "POST update to profile-b must succeed; body: " + (await response.clone().text()).slice(0, 200));

    // Per-entry assertion: profile-a and profile-c are byte-identical pre/post. profile-b's bytes have changed (the description was rewritten); the assertion
    // is exclusively on the untouched entries.
    const persistedAfter = await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> };

    assert.equal(JSON.stringify(persistedAfter.profiles["profile-a"]), profileABefore,
      "profile-a's on-disk projection must be byte-identical after a POST update targeting only profile-b");
    assert.equal(JSON.stringify(persistedAfter.profiles["profile-c"]), profileCBefore,
      "profile-c's on-disk projection must be byte-identical after a POST update targeting only profile-b");

    // Sanity: profile-b's description did get updated (proves the POST took effect at all - so the byte-identity check above is meaningful).
    const profileB = persistedAfter.profiles["profile-b"] as { description?: string };

    assert.equal(profileB.description, "B updated", "profile-b's description must reflect the POST update");
  });
});

describe("DELETE /config/profiles/:key - cascade", () => {

  test("DELETE removes every domain mapping that referenced the deleted profile while leaving unrelated mappings untouched", async () => {

    /* The cascade contract. deleteUserProfile in config/profiles/userProfiles.ts removes the profile entry and walks the domains map removing every entry whose `profile`
     * field references the deleted key. A regression that skipped the cascade would orphan domain entries pointing at a non-existent profile - those
     * entries would surface in the wizard's domain list with a broken reference and silently fail to resolve at request time.
     *
     * Setup: seed two profiles (target, bystander), each with two domain mappings (4 mappings total). DELETE the target profile. Assert: target profile gone,
     * its 2 domains gone, bystander profile and its 2 domains byte-identical pre/post.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["target"] = { description: "target", extends: "standard", summary: "target" };
      data.profiles["bystander"] = { description: "bystander", extends: "standard", summary: "bystander" };

      data.domains["target-1.example.test"] = { profile: "target" };
      data.domains["target-2.example.test"] = { profile: "target" };
      data.domains["bystander-1.example.test"] = { profile: "bystander" };
      data.domains["bystander-2.example.test"] = { profile: "bystander" };
    });

    const persistedBefore = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, unknown> };
    const bystander1Before = JSON.stringify(persistedBefore.domains["bystander-1.example.test"]);
    const bystander2Before = JSON.stringify(persistedBefore.domains["bystander-2.example.test"]);

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/profiles/target"), { method: "DELETE" });

    assert.equal(response.status, 200, "DELETE must succeed; body: " + (await response.clone().text()).slice(0, 200));

    const persistedAfter = await readPersistedJson(ctx, "profiles.json") as { profiles?: Record<string, unknown>; domains?: Record<string, unknown> };

    // Profile gone.
    assert.equal((persistedAfter.profiles && ("target" in persistedAfter.profiles)) ?? false, false, "the target profile must be removed from disk");
    assert.equal((persistedAfter.profiles && ("bystander" in persistedAfter.profiles)) ?? false, true, "the bystander profile must remain on disk");

    // Cascade: both target-* domain mappings gone.
    const domainsAfter = persistedAfter.domains ?? {};

    assert.equal("target-1.example.test" in domainsAfter, false, "target-1 domain mapping must be cascaded away");
    assert.equal("target-2.example.test" in domainsAfter, false, "target-2 domain mapping must be cascaded away");

    // Bystander mappings byte-identical pre/post.
    assert.equal(JSON.stringify(domainsAfter["bystander-1.example.test"]), bystander1Before,
      "bystander-1 domain mapping must be byte-identical pre/post a DELETE targeting an unrelated profile");
    assert.equal(JSON.stringify(domainsAfter["bystander-2.example.test"]), bystander2Before,
      "bystander-2 domain mapping must be byte-identical pre/post a DELETE targeting an unrelated profile");
  });
});

describe("POST /config/profiles/restore - a deleted profile put back", () => {

  // A custom profile with domain mappings of its own, and a second profile a mapping can move to.
  const seedTarget = async (): Promise<void> => {

    await mutateProfiles((data) => {

      data.profiles["target"] = { description: "target", extends: "standard", summary: "target" };
      data.profiles["bystander"] = { description: "bystander", extends: "standard", summary: "bystander" };
      data.domains["target-1.example.test"] = { profile: "target" };
      data.domains["target-2.example.test"] = { profile: "target" };
    });
  };

  // Deletes the target profile through its route, answering the text its answer carries in previous.
  const deleteTarget = async (app: BootedApp): Promise<unknown> => (await (await fetch(app.urlFor("/config/profiles/target"), { method: "DELETE" })).json() as
    { previous?: unknown }).previous;

  test("a delete's record holds the profile and its mappings, and its Undo puts them back and answers as the delete does", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedTarget();

    const app = await bootApp(ctx);
    const seeded = await readPersistedJson(ctx, "profiles.json");
    const previous = await deleteTarget(app);

    assert.deepEqual(readRecordText(previous), { domains: { "target-1.example.test": { profile: "target" }, "target-2.example.test": { profile: "target" } },
      key: "target", profile: { description: "target", extends: "standard", summary: "target" } }, "the record holds the profile and each mapping it removed");

    const { body, status } = await postJson(app, "/config/profiles/restore", { previous });

    assert.equal(status, 200, JSON.stringify(body));
    assert.deepEqual({ key: body["key"], message: body["message"], panel: typeof body["panelHtml"] }, { key: "target",
      message: "Profile 'target' restored successfully.", panel: "string" }, "the answer is the delete's, with the panels drawn after the write");
    assert.deepEqual(await readPersistedJson(ctx, "profiles.json"), seeded, "the file holds what it held before the delete");
  });

  test("an Undo after a profile of that name was made again is refused whole, and one after a mapping's domain was mapped again passes over that mapping",
    async (t) => {

      await using ctx = await createIntegrationContext();

      await initializePersistence(ctx);
      await seedTarget();

      const app = await bootApp(ctx);
      const previous = await deleteTarget(app);

      await mutateProfiles((data) => {

        data.profiles["target"] = { description: "made again", extends: "standard", summary: "made again" };
      });

      const rename = t.mock.method(fs.promises, "rename");
      const refused = await postJson(app, "/config/profiles/restore", { previous });

      assert.deepEqual({ error: refused.body["error"], status: refused.status }, { error: "A profile named 'target' exists again, so its delete cannot be undone.",
        status: 400 });
      assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");

      rename.mock.restore();
      await mutateProfiles((data) => {

        Reflect.deleteProperty(data.profiles, "target");
        data.domains["target-1.example.test"] = { profile: "bystander" };
      });

      const { status } = await postJson(app, "/config/profiles/restore", { previous });
      const persisted = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, unknown>; profiles: Record<string, unknown> };

      assert.equal(status, 200);
      assert.deepEqual({ domains: persisted.domains, target: "target" in persisted.profiles }, { domains: { "target-1.example.test": { profile: "bystander" },
        "target-2.example.test": { profile: "target" } }, target: true }, "the profile and its free mapping return, and the mapping taken since stands");
    });

  test("text whose signature does not hold is refused with nothing written", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedTarget();

    const app = await bootApp(ctx);
    const previous = await deleteTarget(app);
    const { body, status } = await postJson(app, "/config/profiles/restore", { previous: forgeRecordText(readRecordText(previous)) });

    assert.deepEqual({ error: body["error"], status }, { error: "This change can no longer be undone.", status: 400 });
    assert.equal("target" in ((await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> }).profiles), false,
      "the profile stays deleted");
  });

  test("text signed for a profile, posted to the channels restore, is refused with nothing written", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await seedTarget();

    const app = await bootApp(ctx);
    const previous = await deleteTarget(app);
    const rename = t.mock.method(fs.promises, "rename");
    const { body, status } = await postJson(app, "/config/channels/restore", { previous });

    assert.deepEqual({ error: body["error"], status }, { error: "This change can no longer be undone.", status: 400 });
    assert.equal(rename.mock.callCount(), 0, "the store wrote nothing");
  });
});

describe("POST /config/profiles - validation rejection", () => {

  test("a POST with an invalid profile body returns a 400 envelope and writes nothing to disk", async () => {

    /* Validation rejections must be transactional in the disk sense: a 400 response must mean profiles.json is byte-identical pre/post. The route handler at
     * routes/config/profiles.ts calls validateProfile and short-circuits with status 400 when errors come back. A regression that bypassed the early return (or
     * partial-saved before validating) would corrupt state on every malformed POST.
     *
     * Validation trip: extends="" - validateProfile in config/profiles/userProfiles.ts rejects a profile that extends no builtin profile. The same code path also rejects
     * unknown extends targets, non-generic strategies, and unrecognized flags; the assertion below documents the envelope shape, not the specific error string.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed one profile so profiles.json has on-disk content; the byte-identity check is meaningful only against non-empty state.
    await mutateProfiles((data) => {

      data.profiles["seed"] = { description: "seed", extends: "standard", summary: "seed" };
    });

    const beforeBytes = await readFile(ctx.dataDir + "/profiles.json", "utf-8");

    const { urlFor } = await bootApp(ctx);

    // Invalid profile: extends is missing/empty. The route handler must surface a 400 with an error message and write nothing.
    const response = await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify({ key: "bad-profile", profile: { description: "no extends" } }),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    });

    assert.equal(response.status, 400, "an invalid profile body must produce a 400 status");

    const responseBody = await response.json() as { success?: boolean; error?: string };

    assert.equal(responseBody.success, false, "the response envelope must carry success: false on validation failure");
    assert.equal(typeof responseBody.error, "string", "the response envelope must carry a string error message on validation failure");

    // Disk-side: profiles.json bytes are unchanged.
    const afterBytes = await readFile(ctx.dataDir + "/profiles.json", "utf-8");

    assert.equal(afterBytes, beforeBytes, "profiles.json must be byte-identical after a 400-rejected POST - validation rejection means zero state mutation");
  });
});

describe("POST /config/profiles - per-store mutator queue under contention", () => {

  test("concurrent POSTs to different keys both land on disk - the route handler does its read-modify-write inside the mutator callback", async () => {

    /* The serialized RMW contract. The route handler's mutateProfiles callback in src/routes/config/profiles.ts does the merge so each write applies against the latest
     * serialized state under the per-store queue's lock. Two concurrent POSTs to different keys serialize correctly: the first mutator writes profile A,
     * the second's callback then sees profiles = { A: ... } as its starting state and adds B alongside it. Both keys land on disk; neither overwrites the other.
     *
     * This asserts the rule that any read-modify-write against profiles.json must happen inside the mutator's callback. A regression that lifts the
     * read out of the callback - even partially, e.g., by capturing a snapshot of `data.profiles` before mutating - reintroduces the lost-update bug because the
     * snapshot freezes a baseline that may already be stale by the time the mutate function returns. Asserted here so any such regression fails loud immediately.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    const [ responseA, responseB ] = await Promise.all([

      fetch(urlFor("/config/profiles"), {

        body: JSON.stringify(makePostBody("concurrent-a", "concurrent A", undefined)),
        headers: { "Content-Type": "application/json" },
        method: "POST"
      }),
      fetch(urlFor("/config/profiles"), {

        body: JSON.stringify(makePostBody("concurrent-b", "concurrent B", undefined)),
        headers: { "Content-Type": "application/json" },
        method: "POST"
      })
    ]);

    assert.equal(responseA.status, 200, "concurrent POST A must succeed; body: " + (await responseA.clone().text()).slice(0, 200));
    assert.equal(responseB.status, 200, "concurrent POST B must succeed; body: " + (await responseB.clone().text()).slice(0, 200));

    const persisted = await readPersistedJson(ctx, "profiles.json") as { profiles?: Record<string, unknown> };
    const profilesMap = persisted.profiles ?? {};

    assert.ok("concurrent-a" in profilesMap, "concurrent-a must be present on disk after the parallel POSTs settle");
    assert.ok("concurrent-b" in profilesMap, "concurrent-b must be present on disk after the parallel POSTs settle");
  });
});

describe("GET /config/profiles - list projection", () => {

  test("the list maps each profile to its channel count, reverse-looked-up domains, extends/strategy fallbacks, sorted by key", async () => {

    /* The read-side projection contract. The GET handler in src/routes/config/profiles.ts is what the Custom Profiles subtab fetches to render (and re-render after a
     * mutation). For every user profile it emits, in one entry: channelCount (scanned from the channel listing), the reverse-looked-up domain mappings that
     * reference the profile, the extends base (falling back to "default" when the profile declares no base), and the channel-selection strategy (falling back to
     * "inherited" when the profile declares no channelSelection block). The whole list is sorted by key via localeCompare. A regression in any one of those five
     * projections - a channel-count that stops scanning the listing, a domain reverse-lookup that attributes a mapping to the wrong profile, a fallback that
     * emits undefined instead of the "default"/"inherited" sentinel, or a list that loses its sort - would surface to the operator as a mis-rendered profile
     * table even though the underlying stores are correct. sendSuccess flattens the payload's data to the envelope top level, so the wire body is
     * { domains, profiles: [...], success: true } rather than a nested data object.
     *
     * We seed two profiles that exercise both sides of the fallbacks: "zebra" declares an explicit base ("standard") and an explicit strategy ("tileClick"),
     * while "alpha" declares neither, so it must project extends "default" and strategy "inherited". The keys are chosen so insertion order (alpha seeded after
     * zebra below) is the reverse of sorted order, which makes the sort assertion meaningful. Channels and domains are seeded to distinct profiles so the
     * per-profile counts and reverse-lookups are unambiguous, plus a profile-less channel that must be counted against nobody.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed the two profiles. "zebra" is inserted first so that a handler which forgot to sort would emit zebra before alpha; the sort assertion below catches
    // exactly that. "alpha" deliberately omits both extends and channelSelection so its projection must fall back to the "default"/"inherited" sentinels.
    await mutateProfiles((data) => {

      data.profiles["zebra"] = { channelSelection: { strategy: "tileClick" }, description: "Z", extends: "standard", summary: "Z summary" };
      data.profiles["alpha"] = { description: "A", summary: "A summary" };

      // Reverse-lookup fixtures: one domain per profile. alpha's mapping carries service/serviceTag; zebra's omits them so the handler's `?? ""` fallback is
      // exercised. A bystander domain references a non-existent profile and must appear in neither profile's domains array.
      data.domains["a1.example.test"] = { profile: "alpha", service: "AlphaTV", serviceTag: "alpha" };
      data.domains["z1.example.test"] = { profile: "zebra" };
      data.domains["orphan.example.test"] = { profile: "does-not-exist" };
    });

    // Seed channels: two bound to alpha, one to zebra, one with no profile at all. countChannelsByProfile scans getChannelListing() and buckets on
    // channel.profile, so these drive channelCount to 2 (alpha) and 1 (zebra); the profile-less channel must not be counted against anyone.
    await mutateChannels((data) => {

      data.channels["alpha-one"] = { name: "Alpha One", profile: "alpha", url: "https://a1.example.test/one" };
      data.channels["alpha-two"] = { name: "Alpha Two", profile: "alpha", url: "https://a1.example.test/two" };
      data.channels["zebra-one"] = { name: "Zebra One", profile: "zebra", url: "https://z1.example.test/one" };
      data.channels["no-profile"] = { name: "No Profile", url: "https://n.example.test/x" };
    });

    const { urlFor } = await bootApp(ctx);

    const response = await fetch(urlFor("/config/profiles"));

    assert.equal(response.status, 200, "GET /config/profiles must succeed; body: " + (await response.clone().text()).slice(0, 200));

    // The envelope: sendSuccess flattens data to the top level, so success/profiles/domains all sit at the root of the parsed body.
    const body = await response.json() as {
      profiles?: { channelCount?: number; domains?: { config?: Record<string, unknown>; domain?: string; service?: string; serviceTag?: string }[];
        extends?: string; key?: string;
        strategy?: string; }[];
      success?: boolean;
    };

    assert.equal(body.success, true, "the envelope must carry success: true");
    assert.ok(Array.isArray(body.profiles), "the response must carry a profiles array");

    const profiles = body.profiles ?? [];

    // Sort: the two seeded keys must come back in localeCompare order (alpha before zebra) regardless of insertion order.
    assert.deepEqual(profiles.map((p) => p.key), [ "alpha", "zebra" ], "the profile list must be sorted by key ascending");

    const alpha = firstOf(profiles);
    const zebra = nthOf(profiles, 1);

    // Channel counts: alpha has two bound channels, zebra one; the profile-less channel is counted against neither.
    assert.equal(alpha.channelCount, 2, "alpha's channelCount must reflect its two bound channels");
    assert.equal(zebra.channelCount, 1, "zebra's channelCount must reflect its single bound channel");

    // Fallbacks: alpha declared neither base nor strategy, so it must project the "default"/"inherited" sentinels; zebra declared both, so it must project them
    // verbatim.
    assert.equal(alpha.extends, "default", "a profile with no extends must project extends: 'default'");
    assert.equal(alpha.strategy, "inherited", "a profile with no channelSelection must project strategy: 'inherited'");
    assert.equal(zebra.extends, "standard", "a profile with an explicit base must project that base verbatim");
    assert.equal(zebra.strategy, "tileClick", "a profile with an explicit strategy must project that strategy verbatim");

    // Reverse-looked-up domains: exactly the mapping that references each profile, with the service/serviceTag `?? ""` fallback applied and the full raw
    // DomainConfig carried as config (the wizard round-trips unrendered domain-level fields from it). The bystander mapping for a non-existent profile must
    // appear in neither array.
    assert.deepEqual(alpha.domains,
      [{ config: { profile: "alpha", service: "AlphaTV", serviceTag: "alpha" }, domain: "a1.example.test", iconUrl: "", service: "AlphaTV", serviceTag: "alpha" }],
      "alpha's domains must be exactly its one mapping with service/serviceTag preserved");
    assert.deepEqual(zebra.domains, [{ config: { profile: "zebra" }, domain: "z1.example.test", iconUrl: "", service: "", serviceTag: "" }],
      "zebra's domains must carry the '' fallback for the absent iconUrl/service/serviceTag fields");
  });
});

describe("the answer a profile write carries", () => {

  /**
   * Reads what a profile write answered that an open page follows: the row of the channel on the profile's domain, the keys its patch re-renders, and the Services panel.
   * @param response - The route's response.
   * @returns The parts of the answer.
   */
  const followed = async (response: Response): Promise<{ keys: string[]; link: string; panel: string; row: string }> => {

    assert.equal(response.status, 200, "the write must succeed; body: " + (await response.clone().text()).slice(0, 200));

    const { linkHtml, patch, servicesPanelHtml } = await response.json() as { linkHtml?: string;
      patch?: { rows: { displayRow?: string; key: string }[] }; servicesPanelHtml?: string; };
    const rows = patch?.rows ?? [];

    return { keys: rows.map((row) => row.key), link: linkHtml ?? "", panel: servicesPanelHtml ?? "",
      row: rows.find((row) => row.key === "on-my-service")?.displayRow ?? "" };
  };

  test("the save, the delete and the pack import each answer every listed channel's row and the Services panel, so an open page follows the tags", async () => {

    /* A profile and its domain mappings decide the service tag and label of every channel on that domain, and the channel table renders them on the server, so an open
     * table can only follow through a patch. A channel on the domain reads the service the mapping names once it is saved, reads something else once it is deleted, and
     * reads it again once a pack brings the mapping back, and the Services panel offers the tag in the same steps.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const { urlFor } = await bootApp(ctx);

    await mutateChannels((data) => {

      data.channels["on-my-service"] = { name: "On My Service", url: "https://myservice.example.test/live" };
    });

    const listed = (): string[] => getChannelListing().map((entry) => entry.key);
    const saved = await followed(await fetch(urlFor("/config/profiles"), {

      body: JSON.stringify(makePostBody("integration-test", "integration test profile", {

        "myservice.example.test": { profile: "integration-test", service: "MyService", serviceTag: "myservice" }
      })),
      headers: { "Content-Type": "application/json" },
      method: "POST"
    }));

    assert.deepEqual(saved.keys, listed(), "the save re-renders every listed channel");
    assert.ok(saved.row.includes("MyService"), "the channel on the domain reads the service the mapping names");
    assert.ok(saved.panel.includes("data-tag=\"myservice\""), "the Services panel offers the new service");
    assert.ok(saved.link.includes("services-link"), "the answer carries the Services link, whose icons read the same mapping");

    const pack = await (await fetch(urlFor("/config/profiles/export?profile=integration-test"))).text();
    const deleted = await followed(await fetch(urlFor("/config/profiles/integration-test"), { method: "DELETE" }));

    assert.deepEqual(deleted.keys, listed(), "the delete re-renders every listed channel");
    assert.ok((deleted.row !== "") && !deleted.row.includes("MyService"), "the channel on the domain no longer reads the service the mapping named");
    assert.ok(!deleted.panel.includes("data-tag=\"myservice\""), "the Services panel no longer offers the service");
    assert.ok(deleted.link.includes("services-link"), "so does the delete's");

    const imported = await followed(await fetch(urlFor("/config/profiles/import"), { body: pack, headers: { "Content-Type": "application/json" }, method: "POST" }));

    assert.deepEqual(imported.keys, listed(), "the pack import re-renders every listed channel");
    assert.ok(imported.row.includes("MyService"), "the channel on the domain reads the service the pack maps");
    assert.ok(imported.panel.includes("data-tag=\"myservice\""), "the Services panel offers the service the pack brought");
    assert.ok(imported.link.includes("services-link"), "and the pack import's");
  });
});
