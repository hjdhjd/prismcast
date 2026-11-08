/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.test.ts: Integration coverage for the user profiles persistence layer. User profiles are custom site profiles + domain mappings the user creates
 * via the profile builder; they live in profiles.json alongside the channels and config files. This suite verifies CRUD behavior at the integration tier:
 * mutate -> persist -> reload -> retrieve, with the same fidelity production code sees.
 *
 * The unit tier covers the parsing/validation logic in isolation. The integration value here is the cross-layer composition: the persisted shape goes
 * through the file store framework's serialization, the schema migration runner, and the readback verification - any layer breaking the round-trip would
 * silently corrupt user-authored profiles, and operators would only notice via a missing profile in the dropdown.
 */
import { createIntegrationContext, initializePersistence, pathInDataDir, readPersistedJson } from "../../helpers/integration.helpers.ts";
import { deleteUserProfile, getProfilesParseErrorMessage, getUserDomains, getUserProfiles, hasProfilesParseError, initializeUserProfiles,
  mutateProfiles, subscribeToProfileWrites, validateProfile, validateProfileKey } from "../../../src/config/userProfiles.ts";
import { describe, test } from "node:test";
import { getAllServiceTags, getChannelServiceLabel, getChannelSources, getResolvedChannel, getServiceGroup,
  getServiceTagForChannel } from "../../../src/config/services.ts";
import { getProfiles, resolveProfile } from "../../../src/config/profiles.ts";
import { mkdir, rm, writeFile } from "node:fs/promises";
import { FileStoreParseError } from "../../../src/config/persistence.ts";
import { LOG } from "../../../src/utils/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../../src/types/index.ts";
import assert from "node:assert/strict";
import { firstOf } from "../../../src/testing.helpers.ts";
import { format } from "node:util";
import { mutateChannels } from "../../../src/config/userChannels.ts";

describe("user profiles persistence", () => {

  test("a profile written via mutateProfiles surfaces via getUserProfiles after reload", async () => {

    /* The save -> load round-trip. We write a profile, simulate a restart by re-running initializeUserProfiles, and assert the profile is in the loaded
     * in-memory map. Profile shape is intentionally minimal (description only) - we are exercising the persistence boundary, not the profile schema.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["test-custom"] = { description: "test-custom-description" };
    });

    // Simulated restart: re-init reloads from disk into module state.
    await initializeUserProfiles();

    const profiles = getUserProfiles();

    assert.ok("test-custom" in profiles, "test-custom profile should be present after reload");
    assert.equal(profiles["test-custom"].description, "test-custom-description", "description preserved");
  });

  test("a domain mapping written via mutateProfiles surfaces via getUserDomains after reload", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.domains["custom.example.test"] = { profile: "test-custom" };
    });

    await initializeUserProfiles();

    const domains = getUserDomains();

    assert.ok("custom.example.test" in domains, "domain mapping should be present after reload");
    assert.equal(domains["custom.example.test"].profile, "test-custom", "profile reference preserved");
  });

  test("deleteUserProfile removes the profile from disk and the in-memory map", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed.
    await mutateProfiles((data) => {

      data.profiles["to-delete"] = { description: "doomed" };
    });

    await deleteUserProfile("to-delete");

    // Module state should reflect the delete immediately.
    assert.equal("to-delete" in getUserProfiles(), false, "profile should be gone from module state");

    // Disk should also reflect it - read raw to confirm.
    const persisted = await readPersistedJson(ctx, "profiles.json") as { profiles?: Record<string, unknown> };
    const onDisk = persisted.profiles ?? {};

    assert.equal("to-delete" in onDisk, false, "profile should be gone from disk");
  });

  test("multiple writes to different profile keys all persist (no last-write-wins overwrite)", async () => {

    /* The mutate path is serialized; consecutive calls each apply their delta against the latest disk state. Three distinct profile additions should all
     * survive a reload.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => { data.profiles["profile-a"] = { description: "A" }; });
    await mutateProfiles((data) => { data.profiles["profile-b"] = { description: "B" }; });
    await mutateProfiles((data) => { data.profiles["profile-c"] = { description: "C" }; });

    await initializeUserProfiles();

    const profiles = getUserProfiles();

    assert.ok("profile-a" in profiles, "profile-a survives");
    assert.ok("profile-b" in profiles, "profile-b survives");
    assert.ok("profile-c" in profiles, "profile-c survives");
  });

  test("hasProfilesParseError and getProfilesParseErrorMessage surface a corrupt profiles.json after init", async () => {

    /* The accessor surface for the file-store framework's "loud, recoverable, never silent" parse-error contract. When profiles.json is unparseable AND the
     * .bak rotation has nothing usable, initializeUserProfiles loads defaults and stamps the parse-error flag plus an operator-facing message. Web UI banners
     * read these accessors to surface the failure.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    /* Corrupt the on-disk profiles.json directly. The integration harness's framework already initialized the data dir; we overwrite the live file with
     * non-JSON content and re-initialize the user-profiles loader to drive the parse-error path.
     */
    await writeFile(pathInDataDir(ctx, "profiles.json"), "this-is-not-valid-json", "utf-8");
    await initializeUserProfiles();

    assert.equal(hasProfilesParseError(), true, "parse-error flag set after a corrupt file load");

    const message = getProfilesParseErrorMessage();

    assert.ok(message, "parse-error message populated after a corrupt file load");
    assert.equal(typeof message, "string", "message is a string for UI display");

    /* Reset module state for subsequent tests by overwriting the file with valid empty JSON and re-initializing. The accessors should return cleanly. */
    await writeFile(pathInDataDir(ctx, "profiles.json"), JSON.stringify({ schemaVersion: 2 }), "utf-8");
    await initializeUserProfiles();
  });
});

/* The accessors below are not thin persistence round-trips - they compose the loaded user-profile and user-domain state with builtin tables to derive the
 * profile dropdown, the service list, and per-channel service identity. Each needs the persistence tier to seed real user state (a profile, a domain mapping,
 * or a channel that references one) before the derivation can be exercised, which is why they belong here rather than at the pure unit tier.
 */
describe("profile-derived accessors", () => {

  test("getProfiles emits a user profile as source user with default custom category and a summary that falls back to description, merged and sorted", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed a single user profile that carries only a description - no explicit category, no summary. getProfiles must tag it source: "user", default its
    // category to "custom", and fill the summary from the description fallback. The key is deliberately non-builtin so it merges alongside the builtin
    // SITE_PROFILES entries rather than colliding with one.
    await mutateProfiles((data) => {

      data.profiles["myCustomTestProfile"] = { description: "A custom user profile for testing.", extends: "fullscreenApi" };
    });

    await initializeUserProfiles();

    const profiles = getProfiles();
    const mine = profiles.find((p) => (p.name === "myCustomTestProfile"));

    assert.ok(mine, "the seeded user profile should appear in the getProfiles output");
    assert.equal(mine.source, "user", "a user-defined profile is tagged source: user");
    assert.equal(mine.category, "custom", "a user profile with no explicit category defaults to custom");
    assert.equal(mine.description, "A custom user profile for testing.", "the description is carried through verbatim");
    assert.equal(mine.summary, "A custom user profile for testing.", "the summary falls back to the description when no summary is set");

    // The merged list carries builtin profiles too, and the whole result is re-sorted alphabetically by name. A regression that appended user profiles without
    // re-sorting, or dropped the builtins entirely, would break one of these.
    assert.ok(profiles.length > 1, "builtin profiles are merged with the user profile");
    assert.ok(profiles.some((p) => (p.source === "builtin")), "builtin profiles are present in the merged list");

    const names = profiles.map((p) => p.name);

    assert.deepEqual(names, [...names].toSorted((a, b) => a.localeCompare(b)), "the merged builtin + user profile list is sorted alphabetically by name");
  });

  test("getAllServiceTags surfaces a serviceTag declared only in a user domain mapping, keeping direct first", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed a user domain mapping that carries a serviceTag and service display name but references no channels. getAllServiceTags scans user domain mappings in
    // addition to channels, so a freshly-created service surfaces in the service list before any channel is assigned to it. The domain is non-builtin, so its metadata
    // is taken from the user mapping rather than shadowed by DOMAIN_CONFIG.
    await mutateProfiles((data) => {

      data.domains["my-user-service.example"] = { profile: "myCustomTestProfile", service: "My User Service", serviceTag: "myuserservice" };
    });

    await initializeUserProfiles();

    const tags = getAllServiceTags();
    const mine = tags.find((t) => (t.tag === "myuserservice"));

    assert.ok(mine, "the user domain's serviceTag surfaces in getAllServiceTags");
    assert.equal(mine.displayName, "My User Service", "the display name comes from the user domain's service field");

    // The direct tag is always emitted first regardless of alphabetical order.
    assert.equal(firstOf(tags).tag, "direct", "the direct tag is always emitted first");

    // Everything after direct is sorted by display name. A regression that stopped sorting, or sorted by tag instead of display name, would break this.
    const remainderNames = tags.slice(1).map((t) => t.displayName);

    assert.deepEqual(remainderNames, [...remainderNames].toSorted((a, b) => a.localeCompare(b)), "non-direct service tags are sorted by display name");
  });

  test("a channel assigned an explicit user profile derives its service tag and label from the profile's domain mapping", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    // Seed a user profile plus a domain mapping that binds the profile key to a custom serviceTag and service name.
    await mutateProfiles((data) => {

      data.profiles["myProviderProfile"] = { description: "Provider profile.", extends: "fullscreenApi" };
      data.domains["provider.example"] = { profile: "myProviderProfile", service: "My Provider", serviceTag: "myprovider" };
    });

    // Seed a channel whose URL domain has no builtin service identity but which explicitly references the user profile. mutateChannels rebuilds the service
    // groups so the channel resolves through getResolvedChannel afterward.
    await mutateChannels((data) => {

      data.channels["profile-bound"] = { name: "Profile Bound", profile: "myProviderProfile", url: "https://unmapped-domain.example/watch" };
    });

    // The service tag comes from the profile's domain mapping (myprovider), overriding the URL-domain-derived builtin identity - which for an unmapped domain
    // would fall back to "direct".
    assert.equal(getServiceTagForChannel("profile-bound"), "myprovider", "the service tag is taken from the user profile's domain mapping");

    const channel = getResolvedChannel("profile-bound");

    assert.ok(channel, "the seeded channel resolves via the merged channel map");
    assert.equal(getChannelServiceLabel(channel), "My Provider", "the service label is taken from the user profile's domain mapping, not the URL domain");
  });

  test("validateProfileKey rejects a key that already exists among the loaded user profiles", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["existingUserProfile"] = { description: "Already here.", extends: "fullscreenApi" };
    });

    await initializeUserProfiles();

    // isNew = true triggers the duplicate check against the loaded user profiles map. The co-located unit test in src/config/userProfiles.test.ts covers the
    // format and required-field branches, but not this duplicate branch, which needs loaded module state to have a key to collide with.
    const message = validateProfileKey("existingUserProfile", true);

    assert.equal(message, "A new profile's key must differ from every custom profile's key.", "the duplicate-key message states the rule the key breaks");
  });
});

/* Resolution has to be total over whatever profiles.json holds. The profile editor rejects a user profile that extends another user profile, but the file is
 * hand-editable and a service pack can be assembled by hand, so the store can carry an extends chain that closes back on itself. Resolution runs on the
 * playlist, channel table, and tune paths, so a stored cycle that resolution could not survive would take the settings page, the M3U feed, or a timer-driven
 * tune down with it.
 *
 * These fixtures live at the integration tier because the resolver reads the module-level user profile map, which is populated only by real file I/O -
 * mutateProfiles writes the store and initializeUserProfiles loads it back, exactly as a restart would.
 */
describe("profile resolution over stored user profiles", () => {

  test("a two-profile cycle resolves to the collected chain over defaults instead of exhausting the stack", async () => {

    /* The mutual-reference case: cycleAlpha extends cycleBeta, which extends cycleAlpha. Both profiles set channelSelector, to different values, so the
     * assertion proves merge ORDER rather than mere presence - the named profile's value has to win over the value of what it extends. cycleBeta also sets a
     * flag cycleAlpha leaves alone, so the assertions prove that both members of the cycle contribute.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["cycleAlpha"] = { channelSelector: "alpha-wins", extends: "cycleBeta" };
      data.profiles["cycleBeta"] = { channelSelector: "beta-loses", extends: "cycleAlpha", lockVolumeProperties: true };
    });

    await initializeUserProfiles();

    const resolved = resolveProfile("cycleAlpha");

    assert.equal(resolved.channelSelector, "alpha-wins", "the named profile's value overrides the value of the profile it extends");
    assert.equal(resolved.lockVolumeProperties, true, "the profile reached through the extends hop still contributes its own flags");
    assert.equal(resolved.staticCapture, false, "flags set by neither profile fall back to the default");

    // Resolving the same cycle a second time must produce the same result. The visited set is per-call state; hoisting or memoizing it would leak the first
    // resolution's bookkeeping into the second and silently truncate the chain here.
    assert.deepEqual(resolveProfile("cycleAlpha"), resolved, "a second resolution of the same cyclic profile returns an identical result");
  });

  test("a profile that extends itself resolves to its own flags over defaults", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["selfExtending"] = { channelSelector: "self-wins", extends: "selfExtending", waitForNetworkIdle: true };
    });

    await initializeUserProfiles();

    const resolved = resolveProfile("selfExtending");

    assert.equal(resolved.channelSelector, "self-wins", "the profile's own flags apply");
    assert.equal(resolved.waitForNetworkIdle, true, "every flag the profile sets applies");
    assert.equal(resolved.useRequestFullscreen, false, "unset flags fall back to the default");
  });

  test("a user profile extending a builtin resolves to the builtin's flags with the user profile's own flags on top", async () => {

    /* The parity check for the ordinary case: embeddedPlayer contributes needsIframeHandling, and the user profile sets that same flag to the OPPOSITE value, so
     * the assertion proves precedence rather than mere inheritance - a merge applied in the wrong order resolves it to true here. The second flag is the option
     * a profile turns the native Fullscreen API on through, and the user profile and embeddedPlayer both set it, so it reaches the resolved shape whichever of
     * the two the merge takes it from.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["userOverBuiltin"] = { channelSelector: "user-value", extends: "embeddedPlayer", needsIframeHandling: false, useRequestFullscreen: true };
    });

    await initializeUserProfiles();

    const resolved = resolveProfile("userOverBuiltin");

    assert.equal(resolved.needsIframeHandling, false, "the user profile's value overrides the value set further up the chain");
    assert.equal(resolved.useRequestFullscreen, true, "the flag both the user profile and the builtin set reaches the resolved shape");
    assert.equal(resolved.channelSelector, "user-value", "the user profile's own flag applies");
    assert.equal(resolved.selectReadyVideo, false, "flags no profile in the chain sets fall back to the default");
  });

  test("a user profile turns the native fullscreen call on over a chain that contributes none of its own", async () => {

    /* The opt-in proof the precedence case above cannot give. clickToPlayApi extends fullscreenApi and neither sets the flag that drives the native
     * requestFullscreen call, so a resolved profile carrying it can only have taken it from the user profile. The second assertion is the control that keeps
     * that true: should the parent chain ever start contributing the flag, it fails here rather than leaving the opt-in assertion to pass on an inherited value.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["userNativeFullscreen"] = { channelSelector: "opt-in-value", extends: "clickToPlayApi", useRequestFullscreen: true };
    });

    await initializeUserProfiles();

    const resolved = resolveProfile("userNativeFullscreen");

    assert.equal(resolved.useRequestFullscreen, true, "the user profile's own opt-in reaches the resolved shape");
    assert.equal(resolveProfile("clickToPlayApi").useRequestFullscreen, false, "no profile in the parent chain sets the native fullscreen flag");
    assert.equal(resolved.channelSelector, "opt-in-value", "the user profile's own flag applies");
  });

  test("a builtin chain two hops deep resolves every ancestor's flags and carries no metadata fields", async () => {

    /* embeddedDynamicMultiVideo extends embeddedPlayer, which extends fullscreenApi - flags contributed at every level below the named profile except the root,
     * and metadata carried at every level. Asserting that the metadata keys are structurally ABSENT is what catches an implementation that strips them from only the
     * last entry it merges: object spread accepts the extra properties, so flag equality alone would pass against a resolved profile still carrying a stale
     * category or extends.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await initializeUserProfiles();

    const resolved = resolveProfile("embeddedDynamicMultiVideo");

    assert.equal(resolved.useRequestFullscreen, true, "the intermediate ancestor's native call is inherited, the root ancestor contributing no flag of its own");
    assert.equal(resolved.needsIframeHandling, true, "the intermediate ancestor's flag is inherited");
    assert.equal(resolved.selectReadyVideo, true, "the named profile's own flags apply");
    assert.equal(resolved.waitForNetworkIdle, true, "every flag the named profile sets applies");

    for(const metadataField of [ "category", "description", "extends", "summary" ]) {

      assert.equal(metadataField in resolved, false, "the resolved profile carries no " + metadataField + " field from any level of the chain");
    }
  });

  test("an extends target that exists nowhere ends the walk and the flags collected before it still apply", async () => {

    /* The unresolvable hop sits BEYOND the first one, so the fixture proves the walk keeps what it collected rather than discarding the whole chain. Against a
     * resolver that abandoned the collection on a miss, chainHead would resolve to bare defaults.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["chainHead"] = { channelSelector: "head-value", extends: "chainMiddle" };
      data.profiles["chainMiddle"] = { extends: "noSuchProfileAnywhere", lockVolumeProperties: true };
    });

    await initializeUserProfiles();

    const resolved = resolveProfile("chainHead");

    assert.equal(resolved.channelSelector, "head-value", "the named profile's flags apply");
    assert.equal(resolved.lockVolumeProperties, true, "the resolvable hop before the missing one still contributes");
    assert.equal(resolved.waitForNetworkIdle, false, "flags no collected profile sets fall back to the default");
  });

  test("validateProfile states the builtin-extends rule when the target is a profile in the store and when it is nothing at all", async () => {

    /* The reporting half of the same story: resolution degrades quietly, validation is what tells the user which rule the stored profile breaks. A target that
     * exists as a user profile is the hop every cycle is built from, and the refusal states the rule it breaks rather than calling it missing, which would send
     * the user looking for a profile they can plainly see. validateProfile is called directly here because initializeUserProfiles does not invoke it - that
     * wiring lives in validateProfiles on the boot path.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["parentProfile"] = { extends: "fullscreenApi" };
    });

    await initializeUserProfiles();

    const userTargetErrors = validateProfile("childProfile", { extends: "parentProfile" });

    assert.deepEqual(userTargetErrors, ["Profile 'childProfile': A custom profile must extend one of PrismCast's builtin profiles."],
      "a user-profile extends target produces the rule alone");

    // A target that exists in neither the builtin tables nor the store breaks the same rule, so it draws the same sentence.
    const missingTargetErrors = validateProfile("childProfile", { extends: "noSuchProfileAnywhere" });

    assert.deepEqual(missingTargetErrors, ["Profile 'childProfile': A custom profile must extend one of PrismCast's builtin profiles."],
      "an unresolvable target produces the same rule");
  });
});

/* Builtin profile keys are reserved for names that are not already user data, which makes the rule depend on the loaded user store - module state that only
 * real file I/O populates. The unit tier covers the reservation itself against an empty store; the grandfather clause needs a key to already be there, so its
 * assertions live here.
 */
describe("validateProfileKey grandfathering of keys already in the store", () => {

  test("a stored key that shadows a provider profile stays editable", async () => {

    /* A profile saved under a provider-profile name before the reservation covered that table is permanently shadowed at resolution, but it is still the user's
     * data. Rejecting the key on every save would leave it uneditable and undeletable behind a message asking for a name the user cannot change. isNew is false
     * (the edit path) so the pre-existing duplicate-key check cannot be what decides this case - only the builtin-collision clause is in play.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["disneyNow"] = { description: "A legacy shadowed profile.", extends: "fullscreenApi" };
    });

    await initializeUserProfiles();

    assert.equal(validateProfileKey("disneyNow", false), undefined, "a stored key that shadows a provider profile is accepted on edit");
  });

  test("a stored key that shadows a general builtin profile stays editable", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["fullscreenApi"] = { description: "A legacy shadowed profile.", extends: "keyboardFullscreen" };
    });

    await initializeUserProfiles();

    assert.equal(validateProfileKey("fullscreenApi", false), undefined, "a stored key that shadows a general builtin profile is accepted on edit");
  });

  test("a builtin-colliding key absent from the store is rejected on both the create and the import framing", async () => {

    /* The other side of the clause. The store here holds an unrelated profile, so the key under test is absent from it and the reservation applies whichever
     * value isNew carries - an implementation that keyed the reservation off the isNew flag instead of store membership would accept the false case.
     */
    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    await mutateProfiles((data) => {

      data.profiles["unrelatedProfile"] = { extends: "fullscreenApi" };
    });

    await initializeUserProfiles();

    assert.equal(validateProfileKey("disneyNow", true), "A custom profile's key must differ from every builtin profile's key.", "the create framing is rejected");
    assert.equal(validateProfileKey("disneyNow", false), "A custom profile's key must differ from every builtin profile's key.", "the import framing is rejected");
  });
});

/* A domain's video timeout over PAGE_WAIT_LIMIT_MS is held at the limit in the loaded mappings, while the file keeps its value until that mapping is saved. The
 * hold lives on the in-memory cache every write reassigns from the file, so whether it survives a write is a question only real file I/O answers.
 */
describe("a domain's video timeout over the page wait limit", () => {

  const LOAD_WARNING = "The video timeout of %s seconds set for %s is above its %s second limit. PrismCast uses %s seconds.";

  /**
   * Stores a domain mapping whose video timeout is over the limit, the way a hand-edited file or an older release leaves one, since a save refuses it.
   */
  async function storeOverLimitDomain(): Promise<void> {

    await mutateProfiles((data) => {

      data.domains["example.com"] = { videoTimeout: 90000 };
    });
  }

  test("the load holds it at the limit with one warning and leaves the file as it was", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeOverLimitDomain();

    const warn = t.mock.method(LOG, "warn", () => undefined);

    // Simulated restart: the load reads the stored mapping.
    await initializeUserProfiles();

    const warnings = warn.mock.calls.map((call) => call.arguments).filter(([message]) => message === LOAD_WARNING).map((args) => format(...args));
    const file = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, { videoTimeout?: number }> };

    assert.equal(getUserDomains()["example.com"]?.videoTimeout, PAGE_WAIT_LIMIT_MS, "the loaded mapping holds the limit");
    assert.deepEqual(warnings, ["The video timeout of 90 seconds set for example.com is above its 50 second limit. PrismCast uses 50 seconds."],
      "exactly one warning fired for the lowered domain");
    assert.equal(file.domains["example.com"]?.videoTimeout, 90000, "the load writes nothing, so the file keeps its value");
  });

  test("a save of another profile keeps the untouched domain held at the limit, and the file keeps its value", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeOverLimitDomain();

    t.mock.method(LOG, "warn", () => undefined);

    await initializeUserProfiles();

    // Every write reassigns the cache from the file it wrote, so this save of an unrelated profile is the write that would put the stored value back.
    await mutateProfiles((data) => {

      data.profiles["other-profile"] = { description: "An unrelated profile." };
    });

    const file = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, { videoTimeout?: number }> };

    assert.equal(getUserDomains()["example.com"]?.videoTimeout, PAGE_WAIT_LIMIT_MS, "the untouched mapping still holds the limit after the write");
    assert.equal(file.domains["example.com"]?.videoTimeout, 90000, "the file keeps its value until that mapping is saved");
  });
});

describe("the service groups on a profile write", () => {

  /* A grouped channel's tag and label are held by its group's entries, so only a rebuild moves them, where an ungrouped channel reads its tag live. "mine" carries a
   * profile and sits on a domain no mapping answers until a row writes one, beside a variant that gives it a group, so its entry shows whether the write rebuilt.
   */
  const MAPPED_ENTRY = { label: "Mapped Service", tag: "mappedservice" };
  const UNMAPPED_ENTRY = { label: "example.test", tag: "direct" };

  /**
   * Reads the tag and the label the group holds for the channel's own entry.
   * @returns The entry's tag and label.
   */
  function readMineEntry(): { label?: string; tag?: string } {

    const entry = getServiceGroup("mine")?.variants.find((variant) => (variant.key === "mine"));

    return { label: entry?.label, tag: entry?.tag };
  }

  /**
   * Stores the grouped channel, with its variant selected, and asserts the entry it reads before any domain mapping names its profile.
   */
  async function storeGroupedChannel(): Promise<void> {

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", profile: "mappedProfile", url: "https://unmapped.example.test/watch" };
      data.channels["mine-other"] = { canonicalKey: "mine", url: "https://other.example.test/watch" };
      data.channelSources["mine"] = { first: ["mine-other"] };
    });

    assert.deepEqual(readMineEntry(), UNMAPPED_ENTRY, "precondition: no mapping names the channel's profile");
  }

  /**
   * Writes the domain mapping that names the channel's profile.
   */
  async function writeMapping(): Promise<void> {

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "mappedProfile", service: "Mapped Service", serviceTag: "mappedservice" };
    });
  }

  test("a grouped channel's tag and label move on a landed write", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeGroupedChannel();
    await writeMapping();

    assert.deepEqual(readMineEntry(), MAPPED_ENTRY);
    assert.equal(getServiceTagForChannel("mine"), "mappedservice", "the key lookup reads the entry the rebuild moved");
  });

  test("a grouped channel's list tag moves with its tag on a landed write", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeGroupedChannel();

    const listTag = (): string | undefined => getServiceGroup("mine")?.variants.find((variant) => (variant.key === "mine"))?.listTag;

    assert.equal(listTag(), "direct", "precondition: no mapping names the channel's profile");

    await writeMapping();

    assert.equal(listTag(), "mappedservice", "the list ranks the channel under the service the write gave it");
  });

  test("a grouped channel's tag and label move back when deleting the profile removes its mapping", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeGroupedChannel();
    await writeMapping();

    assert.deepEqual(readMineEntry(), MAPPED_ENTRY, "precondition: the mapping moved the entry");

    await deleteUserProfile("mappedProfile");

    assert.deepEqual(readMineEntry(), UNMAPPED_ENTRY);
  });

  test("a write that fails after its mutation ran moves nothing and calls no listener", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeGroupedChannel();
    await writeMapping();

    const listener = t.mock.fn();
    const otherMapping = { profile: "mappedProfile", service: "Other Service", serviceTag: "otherservice" };
    const tmpPath = pathInDataDir(ctx, "profiles.json.tmp");
    const writeOtherMapping = async (): Promise<void> => mutateProfiles((data) => {

      data.domains["mapped.example.test"] = otherMapping;
    });

    t.after(subscribeToProfileWrites(listener));

    // A directory standing at the store's temp path fails the atomic write before the rename, once the mutation has run, whichever user runs the suite.
    await mkdir(tmpPath);

    await assert.rejects(writeOtherMapping, { code: "EISDIR" });

    assert.deepEqual(readMineEntry(), MAPPED_ENTRY, "the entry reads as before");
    assert.equal(getUserDomains()["mapped.example.test"]?.serviceTag, "mappedservice", "the cache reads as before");
    assert.equal(listener.mock.callCount(), 0, "the failed write calls no listener");

    await rm(tmpPath, { recursive: true });
    await writeOtherMapping();

    const file = await readPersistedJson(ctx, "profiles.json") as { domains: Record<string, unknown> };

    assert.deepEqual(file.domains["mapped.example.test"], otherMapping, "the next write lands");
    assert.equal(listener.mock.callCount(), 1, "the landed write calls the listener once");
  });

  test("a rebuild keeps a stored selection, because a write moves no key", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);
    await storeGroupedChannel();

    const warn = t.mock.method(LOG, "warn", () => undefined);

    await writeMapping();

    assert.equal(getChannelSources()["mine"]?.first?.[0], "mine-other", "the selection stays");
    assert.equal(warn.mock.callCount(), 0, "no selection reads as stale");
  });
});

describe("subscribeToProfileWrites", () => {

  test("a listener runs once for each landed write, after the caches hold what the write stored, and stops when unsubscribed", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const seen: boolean[] = [];
    const unsubscribe = subscribeToProfileWrites(() => { seen.push("mapped.example.test" in getUserDomains()); });

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "mappedProfile" };
    });

    assert.deepEqual(seen, [true], "the one write called the listener once, with the mapping already in the cache");

    unsubscribe();

    await mutateProfiles((data) => {

      data.profiles["another"] = { description: "Another write." };
    });

    assert.deepEqual(seen, [true], "a write after the unsubscribe calls nothing");
  });

  test("a refused write calls no listener", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const listener = t.mock.fn();

    t.after(subscribeToProfileWrites(listener));

    await writeFile(pathInDataDir(ctx, "profiles.json"), "this-is-not-valid-json", "utf-8");

    await assert.rejects(async () => mutateProfiles(() => undefined), FileStoreParseError);

    assert.equal(listener.mock.callCount(), 0);
  });

  test("a throwing listener is logged, the write's caller reads success, and the listeners after it still run", async (t) => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    const warn = t.mock.method(LOG, "warn", () => undefined);
    const later = t.mock.fn();

    t.after(subscribeToProfileWrites(() => { throw new Error("Listener failure"); }));
    t.after(subscribeToProfileWrites(later));

    await mutateProfiles((data) => {

      data.profiles["landed"] = { description: "A write that lands." };
    });

    const file = await readPersistedJson(ctx, "profiles.json") as { profiles: Record<string, unknown> };

    assert.ok("landed" in file.profiles, "the write landed");
    assert.equal(later.mock.callCount(), 1, "the listener after the throwing one ran");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[ "A profile write listener failed: %s.", "Listener failure" ]], "the throw is logged once");
  });
});
