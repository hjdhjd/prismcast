/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userProfiles.test.ts: Unit tests for the validation predicates of the user profiles and domain mappings module - normalizeLegacyProfileFlags,
 * dropRetiredProfileFlags, normalizeProfileCategories, validateProfileKey, validateProfile, validateDomain, validateImportedProfiles - and readProfiles, the
 * parse and schema migration of the profiles file, on a temporary data directory. Snapshot accessors live in userProfiles.accessors.test.ts; persistence
 * orchestrators (initializeUserProfiles, mutateProfiles) are exercised at the integration tier in test/integration/persistence/profiles.test.ts.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { dropRetiredProfileFlags, normalizeLegacyProfileFlags, normalizeProfileCategories, readProfiles, validateDomain, validateImportedProfiles,
  validateProfile, validateProfileKey } from "./userProfiles.ts";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { LOG } from "../../utils/index.ts";
import { PAGE_WAIT_LIMIT_MS } from "../../types/index.ts";
import type { SiteProfile } from "../../types/index.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../paths.ts";
import os from "node:os";
import path from "node:path";
import { registerProviderModuleProfile } from "./siteProfiles.ts";

describe("normalizeLegacyProfileFlags", () => {

  test("renames noVideo to staticCapture in place", () => {

    const profiles: Record<string, SiteProfile> = {

      // Cast to permissive shape so we can write the legacy flag.
      myProfile: { extends: "standard", noVideo: true } as unknown as SiteProfile
    };
    const changed = normalizeLegacyProfileFlags(profiles);

    assert.equal(changed, true, "function reports a rename happened");
    assert.equal((profiles["myProfile"] as Record<string, unknown>)["staticCapture"], true);
    assert.equal("noVideo" in profiles["myProfile"]!, false, "legacy field removed");
  });

  test("does not overwrite the current field when both legacy and current are present", () => {

    const profiles: Record<string, SiteProfile> = {

      myProfile: { extends: "standard", noVideo: true, staticCapture: false } as unknown as SiteProfile
    };

    normalizeLegacyProfileFlags(profiles);

    // Current value (staticCapture: false) wins; the legacy noVideo: true does not overwrite it.
    assert.equal((profiles["myProfile"] as Record<string, unknown>)["staticCapture"], false);
    assert.equal("noVideo" in profiles["myProfile"]!, false, "legacy field still removed");
  });

  test("returns false and makes no changes when no legacy flags are present", () => {

    const profiles: Record<string, SiteProfile> = {

      myProfile: { extends: "standard", staticCapture: true }
    };

    const changed = normalizeLegacyProfileFlags(profiles);

    assert.equal(changed, false);
  });

  test("renames noVideo to staticCapture even when the legacy value is false (rename is value-independent)", () => {

    /* The contract documented at the top of normalizeLegacyProfileFlags: it ports values verbatim regardless of truthiness. A user who explicitly disabled the
     * legacy flag (noVideo: false) must still see the rename, because their disabled state is a real configuration choice that should survive the rename.
     */
    const profiles: Record<string, SiteProfile> = {

      myProfile: { extends: "standard", noVideo: false } as unknown as SiteProfile
    };
    const changed = normalizeLegacyProfileFlags(profiles);

    assert.equal(changed, true, "function reports the rename happened even with a falsy legacy value");
    assert.equal((profiles["myProfile"] as Record<string, unknown>)["staticCapture"], false, "false value carried over verbatim");
    assert.equal("noVideo" in profiles["myProfile"]!, false, "legacy field removed");
  });
});

describe("dropRetiredProfileFlags", () => {

  // A profile for each shape the drop meets, each beside a field the drop keeps: holding the retired key, holding the retired request flag, holding the key
  // and the request flag together, and holding neither, the last carrying fullscreenSelector, which stays a flag.
  const makeShapes = (): Record<string, SiteProfile> => ({

    both: { extends: "embeddedPlayer", fullscreenKey: "f", needsIframeHandling: true, useRequestFullscreen: true } as unknown as SiteProfile,
    key: { extends: "standard", fullscreenKey: "f", selectReadyVideo: true } as unknown as SiteProfile,
    neither: { extends: "standard", fullscreenSelector: ".maximize" },
    request: { extends: "standard", lockVolumeProperties: true, useRequestFullscreen: true } as unknown as SiteProfile
  });

  // What each shape keeps once the drop has run.
  const cleaned: Record<string, SiteProfile> = {

    both: { extends: "embeddedPlayer", needsIframeHandling: true },
    key: { extends: "standard", selectReadyVideo: true },
    neither: { extends: "standard", fullscreenSelector: ".maximize" },
    request: { extends: "standard", lockVolumeProperties: true }
  };

  test("drops each retired flag from a profile holding it, every one from a profile holding them together, and leaves one holding neither as it was", () => {

    const profiles = makeShapes();

    dropRetiredProfileFlags(profiles);

    assert.deepEqual(profiles, cleaned);
  });

  test("leaves a profile it already cleaned as it is when called again", () => {

    const profiles = makeShapes();

    dropRetiredProfileFlags(profiles);
    dropRetiredProfileFlags(profiles);

    assert.deepEqual(profiles, cleaned);
  });
});

describe("normalizeProfileCategories", () => {

  test("gives a retired category key the category of the builtin the profile extends, standard or embedded, and standard otherwise", () => {

    // Each profile's extends already carries the builtin's current name, as each caller leaves it before this runs.
    const profiles = {

      embedded: { category: "api", extends: "embeddedVolumeLock" },
      multiChannel: { category: "keyboard", extends: "multiChannelTiles" },
      standard: { category: "keyboard", extends: "dynamic" },
      unextended: { category: "api" }
    } as unknown as Record<string, SiteProfile>;

    normalizeProfileCategories(profiles);

    assert.deepEqual(Object.fromEntries(Object.entries(profiles).map(([ key, profile ]) => [ key, profile.category ])),
      { embedded: "embedded", multiChannel: "standard", standard: "standard", unextended: "standard" });
  });

  test("leaves every current category, and a profile with none, as it is", () => {

    const profiles: Record<string, SiteProfile> = {

      custom: { category: "custom", extends: "embeddedPlayer" },
      none: { extends: "embeddedPlayer" },
      special: { category: "special", extends: "standard" }
    };
    const before = structuredClone(profiles);

    normalizeProfileCategories(profiles);

    assert.deepEqual(profiles, before);
  });
});

describe("validateProfileKey", () => {

  test("rejects empty key", () => {

    assert.match(validateProfileKey("", false) ?? "", /required/);
    assert.match(validateProfileKey("   ", false) ?? "", /required/);
  });

  test("rejects invalid format (starts with digit, contains underscore, ends with hyphen)", () => {

    assert.match(validateProfileKey("1abc", false) ?? "", /must start with a letter/);
    assert.match(validateProfileKey("foo_bar", false) ?? "", /must start with a letter/);
    assert.match(validateProfileKey("foo-", false) ?? "", /must start with a letter/);
  });

  test("accepts a valid camelCase key", () => {

    assert.equal(validateProfileKey("myCustomProfile", false), undefined);
  });

  test("accepts a valid kebab-case key", () => {

    assert.equal(validateProfileKey("my-custom-profile", false), undefined);
  });

  test("rejects keys longer than 50 characters", () => {

    const longKey = "a".repeat(51);

    assert.match(validateProfileKey(longKey, false) ?? "", /50 characters or less/);
  });

  test("accepts a key of exactly 50 characters (boundary)", () => {

    const exactKey = "a".repeat(50);

    assert.equal(validateProfileKey(exactKey, false), undefined);
  });

  test("rejects keys that collide with builtin profiles", () => {

    /* These names live in the general SITE_PROFILES table. Every call here passes isNew=false - the framing an import takes - and is still rejected, which is
     * also the assertion against gating the builtin check on the isNew flag: an implementation that only reserved builtin names while creating would let an import
     * introduce a shadowed key here.
     */
    assert.equal(validateProfileKey("standard", false), "A custom profile's key must differ from every builtin profile's key.");
    assert.equal(validateProfileKey("embeddedPlayer", false), "A custom profile's key must differ from every builtin profile's key.");
  });

  test("rejects a new key that is a builtin profile's former name, read through the former-name map", () => {

    // Every stream URL and import maps a former name to the builtin it became, so a custom profile created under one would answer only the routes that edit it.
    assert.equal(validateProfileKey("keyboardIframe", true), "A custom profile's key must differ from every builtin profile's name, current or former.");
    assert.equal(validateProfileKey("fullscreenApi", false), "A custom profile's key must differ from every builtin profile's name, current or former.",
      "the import framing as well");
    assert.equal(validateProfileKey("constructor", true), undefined, "and a name the map holds only through its prototype stays free");
  });

  test("rejects a key that collides with a provider profile", () => {

    // disneyNow lives in the PROVIDER_PROFILES table rather than the general one. A profile saved under this name would be permanently shadowed at resolution,
    // because resolution consults every builtin source before the user store.
    assert.equal(validateProfileKey("disneyNow", true), "A custom profile's key must differ from every builtin profile's key.");
    assert.equal(validateProfileKey("disneyPlus", false), "A custom profile's key must differ from every builtin profile's key.");
  });

  test("rejects a key that collides with a profile a provider module registered", () => {

    /* Provider modules register their profiles at import time, so those names exist in neither static table. The registry has no unregister call and this
     * process outlives the test, so the name below is deliberately synthetic and used by no other suite - registering a real provider name here would collide
     * with the static-table guard in registerProviderModuleProfile.
     */
    registerProviderModuleProfile("syntheticProviderProfileForKeyValidation", { description: "Registered by this test only.", extends: "standard" });

    assert.equal(validateProfileKey("syntheticProviderProfileForKeyValidation", true), "A custom profile's key must differ from every builtin profile's key.");
  });

  test("isNew=true returns undefined for a non-colliding key (no duplicate among loaded user profiles in unit-test state)", () => {

    /* The isNew=true branch checks loadedUserProfiles for a duplicate key. In unit tests no user profiles are loaded, so any non-builtin non-colliding key
     * returns undefined. This asserts the contract that the check fires (it does not fall through to the builtin check) and that isNew=true produces a clean
     * result for the empty-state. The duplicate-among-user-profiles branch requires module state that only the integration tier provides.
     */
    assert.equal(validateProfileKey("brand-new-user-key", true), undefined);
  });
});

describe("validateProfile", () => {

  test("requires extends field", () => {

    // A profile with no extends reports that rule alone, so the unknown flag beside it draws no item of its own.
    const errors = validateProfile("test", { bogusFlag: true } as unknown as SiteProfile);

    assert.deepEqual(errors, ["Profile 'test': A custom profile must extend one of PrismCast's builtin profiles."]);
  });

  test("rejects extends pointing to a non-existent builtin profile", () => {

    const errors = validateProfile("test", { extends: "not-a-real-profile" });

    assert.deepEqual(errors, ["Profile 'test': A custom profile must extend one of PrismCast's builtin profiles."]);
  });

  test("accepts valid profile extending a general builtin", () => {

    const errors = validateProfile("test", { extends: "standard" });

    assert.equal(errors.length, 0);
  });

  test("rejects extends pointing at a provider profile (DOM-coupled)", () => {

    // disneyNow is a static provider profile; users cannot extend it.
    const errors = validateProfile("test", { extends: "disneyNow" });

    assert.deepEqual(errors, ["Profile 'test': A service's own profile works only through its predefined channels."]);
  });

  test("rejects unrecognized strategy", () => {

    const profile: SiteProfile = {

      channelSelection: { strategy: "wonky-strategy" as never },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.deepEqual(errors, ["Profile 'test': A custom profile's channel selection strategy must be tileClick, thumbnailRow, or none."]);
  });

  test("rejects use of a provider-specific strategy by user profiles", () => {

    // huluLive uses guideGrid; user profiles cannot use guideGrid (only generic strategies).
    const profile: SiteProfile = {

      channelSelection: { strategy: "guideGrid" as never },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.deepEqual(errors, ["Profile 'test': A custom profile's channel selection strategy must be tileClick, thumbnailRow, or none."]);
  });

  test("requires matchSelector for tileClick strategy", () => {

    const profile: SiteProfile = {

      channelSelection: { strategy: "tileClick" },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.deepEqual(errors, ["Profile 'test': matchSelector is required for the tileClick and thumbnailRow strategies."]);
  });

  test("requires matchSelector for thumbnailRow strategy", () => {

    const profile: SiteProfile = {

      channelSelection: { strategy: "thumbnailRow" },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.deepEqual(errors, ["Profile 'test': matchSelector is required for the tileClick and thumbnailRow strategies."]);
  });

  test("does not require matchSelector for 'none' strategy", () => {

    const profile: SiteProfile = {

      channelSelection: { strategy: "none" },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.equal(errors.length, 0);
  });

  test("rejects unrecognized top-level flags", () => {

    // Each unknown flag is its own item, the flag named in the item's locating prefix because it is a key in the user's own profile.
    const profile = {

      bogusFlag: true,
      extends: "standard",
      otherFlag: 1
    } as unknown as SiteProfile;
    const errors = validateProfile("test", profile);

    assert.deepEqual(errors, [
      "Profile 'test', flag 'bogusFlag': A flag must be one of the site profile flags PrismCast supports.",
      "Profile 'test', flag 'otherFlag': A flag must be one of the site profile flags PrismCast supports."
    ]);
  });

  test("accepts every valid SiteProfile flag without error", () => {

    const profile: SiteProfile = {

      clickToPlay: true,
      extends: "standard",
      lockVolumeProperties: true,
      needsIframeHandling: true,
      selectReadyVideo: true,
      staticCapture: false,
      waitForNetworkIdle: true
    };
    const errors = validateProfile("test", profile);

    assert.equal(errors.length, 0);
  });

  test("refuses each retired fullscreen flag as a flag PrismCast does not support", () => {

    // The retired flags are dropped wherever a stored, imported or posted profile enters, so the refusal is what any path that skipped the drop would meet.
    const profile = { extends: "standard", fullscreenKey: "f", useRequestFullscreen: true } as unknown as SiteProfile;

    assert.deepEqual(validateProfile("test", profile), [
      "Profile 'test', flag 'fullscreenKey': A flag must be one of the site profile flags PrismCast supports.",
      "Profile 'test', flag 'useRequestFullscreen': A flag must be one of the site profile flags PrismCast supports."
    ]);
  });

  test("accepts a strategy from STRATEGIES_REQUIRING_MATCH_SELECTOR when matchSelector is supplied (combination boundary)", () => {

    /* Asserts the intersection: the strategy is generic AND requires a match selector AND the selector is supplied. The rows above cover each branch in
     * isolation; this combination test verifies the happy intersection so a regression that demands match-selector even when present surfaces here.
     */
    const profile: SiteProfile = {

      channelSelection: { matchSelector: ".my-tile", strategy: "tileClick" },
      extends: "standard"
    };
    const errors = validateProfile("test", profile);

    assert.equal(errors.length, 0, "tileClick + matchSelector is the happy intersection");
  });
});

describe("validateDomain", () => {

  // The profile-reference check consults a caller-supplied predicate rather than a name table, so each case supplies the oracle its assertion needs. Cases that
  // exercise a check unrelated to the profile field answer that no name is known.
  const noKnownProfiles = (): boolean => false;

  test("rejects empty domain", () => {

    const errors = validateDomain("", {}, noKnownProfiles);

    assert.match(errors[0] ?? "", /required/);
  });

  test("rejects domain with invalid hostname format (missing TLD)", () => {

    const errors = validateDomain("nodot", {}, noKnownProfiles);

    assert.deepEqual(errors, ["Domain 'nodot': The domain must be a hostname, such as example.com."]);
  });

  test("accepts a valid domain", () => {

    const errors = validateDomain("custom-site.example", {}, noKnownProfiles);

    assert.equal(errors.length, 0);
  });

  test("rejects collision with builtin DOMAIN_CONFIG entry", () => {

    // The refusal names the service PrismCast maps the domain to, because the clash is with PrismCast's own entry rather than anything the user sent.
    const errors = validateDomain("hulu.com", {}, noKnownProfiles);

    assert.deepEqual(errors, ["Domain 'hulu.com': PrismCast already maps this domain to Hulu, so a custom profile reaches it through each channel's profile field."]);
  });

  test("rejects a builtin full-hostname key, which is as exact a collision as a builtin root", () => {

    // "tv.youtube.com" is a DOMAIN_CONFIG key in its own right, sitting beside the "youtube.com" root. Mapping it shadows the YouTube TV entry, so the same
    // refusal applies - the rule is about exact keys, not about how many labels a hostname has.
    const errors = validateDomain("tv.youtube.com", {}, noKnownProfiles);

    assert.deepEqual(errors, ["Domain 'tv.youtube.com': PrismCast already maps this domain to YouTube TV, so a custom profile reaches it through each channel's " +
      "profile field."], "an exact builtin full-hostname key is refused");
  });

  test("accepts a full hostname under a builtin root, which shadows nothing", () => {

    /* "watch.hulu.com" is not a builtin key; "hulu.com" is. getDomainConfig resolves a user full-hostname entry ahead of any builtin, so this mapping governs
     * that one host and the builtin Hulu entry keeps every other host under the root - nothing is shadowed and there is nothing to refuse. Refusing it would
     * leave an operator no way to profile one subdomain of a supported service, since a builtin domain cannot be narrowed any other way.
     */
    const errors = validateDomain("watch.hulu.com", {}, noKnownProfiles);

    assert.equal(errors.length, 0, "a subdomain of a builtin root is accepted: " + errors.join(" "));
  });

  test("reports a mapping keyed constructor by its hostname format alone, since no builtin entry is a member every object inherits", () => {

    // The collision check reads the builtin table's own entries, so the constructor every object inherits is no builtin domain for the mapping to collide with.
    const errors = validateDomain("constructor", {}, noKnownProfiles);

    assert.deepEqual(errors, ["Domain 'constructor': The domain must be a hostname, such as example.com."], "the format line alone, with no collision line");
  });

  test("rejects a profile reference the caller's predicate does not recognize", () => {

    const errors = validateDomain("custom-site.example", { profile: "missing-profile" }, (name) => name === "other-profile");

    assert.deepEqual(errors, ["Domain 'custom-site.example': The profile must be a builtin or custom profile."]);
  });

  test("accepts a profile reference the caller's predicate recognizes", () => {

    const errors = validateDomain("custom-site.example", { profile: "myProfile" }, (name) => name === "myProfile");

    assert.equal(errors.length, 0);
  });

  test("rejects empty service string", () => {

    const errors = validateDomain("custom-site.example", { service: "" }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("service must be a non-empty string")));
  });

  test("rejects empty serviceTag", () => {

    const errors = validateDomain("custom-site.example", { serviceTag: "" }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("serviceTag must be a non-empty string")));
  });

  test("rejects loginUrl that's not a valid URL", () => {

    const errors = validateDomain("custom-site.example", { loginUrl: "not a url" }, noKnownProfiles);

    assert.deepEqual(errors, ["Domain 'custom-site.example': loginUrl must be a valid URL."]);
  });

  test("rejects loginUrl with non-http(s) protocol", () => {

    const errors = validateDomain("custom-site.example", { loginUrl: "ftp://example.com" }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("must use http or https")));
  });

  test("accepts a valid http loginUrl", () => {

    const errors = validateDomain("custom-site.example", { loginUrl: "https://login.example.com" }, noKnownProfiles);

    assert.equal(errors.length, 0);
  });

  test("rejects negative or zero maxContinuousPlayback", () => {

    const errors = validateDomain("custom-site.example", { maxContinuousPlayback: 0 }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("maxContinuousPlayback must be a positive number")));
  });

  test("rejects non-integer videoTimeout", () => {

    const errors = validateDomain("custom-site.example", { videoTimeout: 1.5 }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("videoTimeout must be a positive integer")));
  });

  test("rejects an empty dismissSelector string when the field is supplied", () => {

    /* The validator accepts a missing dismissSelector but rejects an explicit empty string. Asserts the asymmetry so a future refactor that flipped to "any
     * string is fine" loses no signal here.
     */
    const errors = validateDomain("custom-site.example", { dismissSelector: "" }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("dismissSelector must be a non-empty string")));
  });

  test("rejects an empty hideSelector string when the field is supplied", () => {

    /* The validator treats hideSelector with the same asymmetry it applies to dismissSelector: a missing field is fine, an explicit empty string is not. Asserts
     * it here so the domain-level field keeps the guarantee its sibling has.
     */
    const errors = validateDomain("custom-site.example", { hideSelector: "" }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("hideSelector must be a non-empty string")));
  });

  test("accepts an http or https iconUrl and rejects any other value, since the page draws it as an image source", () => {

    assert.deepEqual(validateDomain("custom-site.example", { iconUrl: "https://custom-site.example/icon.png" }, noKnownProfiles), [], "an https address passes");

    for(const iconUrl of [ "", "javascript:alert(1)", "not a url", 42 as unknown as string ]) {

      assert.ok(validateDomain("custom-site.example", { iconUrl }, noKnownProfiles).some((e) => e.includes("iconUrl must be an http or https address")),
        JSON.stringify(iconUrl) + " is refused");
    }
  });

  test("rejects a non-string dismissSelector (defensive against hand-edited JSON)", () => {

    const errors = validateDomain("custom-site.example", { dismissSelector: 42 as unknown as string }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("dismissSelector must be a non-empty string")));
  });

  test("rejects a negative videoTimeout (boundary on the positivity check)", () => {

    /* Companion to the non-integer rejection: the validator also rejects zero and negative integer values. We test -1 to lock the lower bound; positive
     * integers and the existing non-integer rejection cover the rest of the space.
     */
    const errors = validateDomain("custom-site.example", { videoTimeout: -1 }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("videoTimeout must be a positive integer")));
  });

  test("rejects Infinity for maxContinuousPlayback (Number.isFinite gate)", () => {

    /* The validator's Number.isFinite gate rejects Infinity and NaN explicitly, beyond the typeof === number check. Asserts the gate so a refactor that loosened
     * to typeof-only would surface here.
     */
    const errors = validateDomain("custom-site.example", { maxContinuousPlayback: Number.POSITIVE_INFINITY }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("maxContinuousPlayback must be a positive number")));
  });

  test("rejects Infinity for videoTimeout (Number.isFinite gate)", () => {

    const errors = validateDomain("custom-site.example", { videoTimeout: Number.POSITIVE_INFINITY }, noKnownProfiles);

    assert.ok(errors.some((e) => e.includes("videoTimeout must be a positive integer")));
  });

  test("refuses a videoTimeout above the page wait limit in seconds, and accepts one at the limit", () => {

    /* A domain's video timeout is one page wait, so it is held to the limit the protocol timeout leaves room for, and the refusal states that limit in the
     * seconds the Video Timeout setting reads in, naming no value. A wait exactly at the limit runs its course, so it passes.
     */
    assert.deepEqual(validateDomain("example.com", { videoTimeout: 90000 }, noKnownProfiles), ["Domain 'example.com': videoTimeout must be at most 50 seconds."]);
    assert.deepEqual(validateDomain("example.com", { videoTimeout: PAGE_WAIT_LIMIT_MS }, noKnownProfiles), [], "a wait at the limit passes");
  });
});

describe("validateImportedProfiles", () => {

  test("rejects non-object input", () => {

    const result = validateImportedProfiles(null);

    assert.equal(result.valid, false);
    assert.deepEqual(result.errors, ["A service pack's profiles and domains must be a JSON object."]);
  });

  test("rejects array input (must be an object)", () => {

    const result = validateImportedProfiles([]);

    assert.equal(result.valid, false);
  });

  test("validates an empty object successfully (nothing to validate)", () => {

    const result = validateImportedProfiles({});

    assert.equal(result.valid, true);
    assert.deepEqual(result.profiles, {});
    assert.deepEqual(result.domains, {});
  });

  test("validates a profiles-only batch and returns the validated entries", () => {

    const result = validateImportedProfiles({

      profiles: {

        myProfile: { extends: "standard", staticCapture: true }
      }
    });

    assert.equal(result.valid, true);
    assert.ok(result.profiles["myProfile"], "myProfile included");
  });

  test("collects per-profile errors but still includes valid entries in the result", () => {

    const result = validateImportedProfiles({

      profiles: {

        bad: { extends: "not-a-real-profile" },
        good: { extends: "standard" }
      }
    });

    assert.equal(result.valid, false, "any error makes the batch invalid");
    assert.ok(result.profiles["good"], "valid entries are still included so partial imports are possible");
    assert.equal(result.profiles["bad"], undefined, "invalid entry is excluded");
    assert.deepEqual(result.errors, ["Profile 'bad': A custom profile must extend one of PrismCast's builtin profiles."]);
  });

  test("an imported profile whose key a builtin profile already uses is refused naming the profile once", () => {

    const result = validateImportedProfiles({ profiles: { standard: { extends: "standard" } } });

    assert.equal(result.valid, false);
    assert.deepEqual(result.errors, ["Profile 'standard': A custom profile's key must differ from every builtin profile's key."]);
  });

  test("rejects domain with hostname that collides with builtin", () => {

    const result = validateImportedProfiles({

      domains: {

        "hulu.com": {}
      }
    });

    assert.equal(result.valid, false);
  });

  test("a domain referencing a profile from the same import batch resolves to that profile", () => {

    /* The cross-reference rule: a referenced name counts as known when it is a builtin, a profile validated earlier in this same batch, or a profile already in
     * the store. A domain mapping that references a profile validated within the SAME batch must resolve cleanly without a profile-reference error. Asserts
     * that in-batch resolution actually fires (an implementation that only recognized builtins would fail here).
     */
    const result = validateImportedProfiles({

      domains: {

        "custom-cross-ref.example": { profile: "newCustomProfile" }
      },
      profiles: {

        newCustomProfile: { extends: "standard" }
      }
    });

    assert.equal(result.valid, true, "domain referencing a same-batch profile is valid");
    assert.ok(result.profiles["newCustomProfile"], "profile included in result");
    assert.ok(result.domains["custom-cross-ref.example"], "domain included in result");
  });

  test("a domain referencing a provider profile is accepted", () => {

    /* Mapping a domain onto a provider profile is coherent - the builtin DOMAIN_CONFIG entries do exactly that - so an imported mapping naming one has to
     * validate. disneyNow is absent from the general profile table, so only a check that asks every builtin source can accept this document.
     */
    const result = validateImportedProfiles({

      domains: {

        "provider-ref.example": { profile: "disneyNow" }
      }
    });

    assert.equal(result.valid, true, "a domain naming a provider profile is valid; errors: " + result.errors.join(" "));
    assert.ok(result.domains["provider-ref.example"], "the domain mapping is collected");
  });
});

describe("validateImportedProfiles field-type guards", () => {

  test("reports the profiles field-shape error when profiles is present but is an array", () => {

    /* The profiles top-level key is guarded by a plain-object check ((typeof !== "object") || Array.isArray). An array passes the truthiness gate that enters the
     * profiles branch but fails the plain-object shape check, so the batch is rejected with the field-shape error rather than being iterated as entries.
     */
    const result = validateImportedProfiles({ profiles: [] });

    assert.equal(result.valid, false, "an array profiles field invalidates the batch");
    assert.deepEqual(result.errors, ["A service pack's profiles must be a JSON object."], "expected the profiles field-shape error");
    assert.deepEqual(result.profiles, {}, "no profiles are collected from a malformed profiles field");
  });

  test("reports the profiles field-shape error when profiles is present but is a string", () => {

    // A string profiles field fails the typeof === "object" arm of the shape guard, producing the same field-shape error as the array case.
    const result = validateImportedProfiles({ profiles: "not-an-object" });

    assert.equal(result.valid, false, "a string profiles field invalidates the batch");
    assert.deepEqual(result.errors, ["A service pack's profiles must be a JSON object."], "expected the profiles field-shape error");
    assert.deepEqual(result.profiles, {}, "no profiles are collected from a malformed profiles field");
  });

  test("reports the domains field-shape error when domains is present but is an array", () => {

    // The domains top-level key carries the same plain-object guard as profiles; an array enters the domains branch but fails the shape check and is rejected.
    const result = validateImportedProfiles({ domains: [] });

    assert.equal(result.valid, false, "an array domains field invalidates the batch");
    assert.deepEqual(result.errors, ["A service pack's domains must be a JSON object."], "expected the domains field-shape error");
    assert.deepEqual(result.domains, {}, "no domains are collected from a malformed domains field");
  });

  test("reports the domains field-shape error when domains is present but is a string", () => {

    // A string domains field fails the typeof === "object" arm of the guard, producing the field-shape error rather than iterating characters as entries.
    const result = validateImportedProfiles({ domains: "not-an-object" });

    assert.equal(result.valid, false, "a string domains field invalidates the batch");
    assert.deepEqual(result.errors, ["A service pack's domains must be a JSON object."], "expected the domains field-shape error");
    assert.deepEqual(result.domains, {}, "no domains are collected from a malformed domains field");
  });

  test("skips a single profile that fails validateProfile while collecting every valid sibling", () => {

    /* One profile failing validateProfile must not discard the whole import: the validator continues past the bad entry and still collects the valid siblings.
     * The existing single-sibling test asserts that one good entry survives one bad entry; this strengthens the guarantee to two good siblings so a regression that
     * kept only the first valid entry (or aborted the loop on the first error) surfaces here.
     */
    const result = validateImportedProfiles({

      profiles: {

        bad: { extends: "not-a-real-profile" },
        goodOne: { extends: "standard" },
        goodTwo: { extends: "standard" }
      }
    });

    assert.equal(result.valid, false, "the bad profile makes the batch invalid");
    assert.ok(result.profiles["goodOne"], "first valid sibling collected");
    assert.ok(result.profiles["goodTwo"], "second valid sibling collected past the bad entry");
    assert.equal(result.profiles["bad"], undefined, "the failing profile is skipped, not collected");
    assert.deepEqual(result.errors, ["Profile 'bad': A custom profile must extend one of PrismCast's builtin profiles."],
      "the skipped profile's validateProfile error is reported");
  });
});

describe("readProfiles (temporary data directory)", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-profiles-load-test-"));

    initializeDataDir(dir);
  });

  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
  });

  test("skips the profile named __proto__ with one warning, keeping every other profile and the map's prototype", async (t) => {

    // Object.fromEntries makes __proto__ an own key, so the stringified file carries it as JSON.parse reads it from disk.
    const warn = t.mock.method(LOG, "warn", () => undefined);
    const profiles = Object.fromEntries([ [ "__proto__", { extends: "standard" } ], [ "kept", { extends: "standard" } ] ]);

    await writeFile(path.join(dir, "profiles.json"), JSON.stringify({ profiles, schemaVersion: 2 }));

    const result = await readProfiles();

    assert.deepEqual(Object.keys(result.profiles), ["kept"], "every other profile is kept");
    assert.equal(Object.getPrototypeOf(result.profiles), Object.prototype, "the map keeps Object.prototype");
    assert.equal(warn.mock.callCount(), 1, "the loader warns once");
    assert.equal(warn.mock.calls[0]?.arguments[0], "PrismCast skips the %s named __proto__ in the profiles file, because that name cannot be a %s key.");
    assert.deepEqual(warn.mock.calls[0].arguments.slice(1), [ "profile", "profile" ], "the warning names the profile store's entries");
  });

  test("migrates a v2 file through v3, dropping each retired flag from every stored profile and keeping every other field", async () => {

    // A file an older build wrote holds the retired flags at schema 2, under the builtin names of its day. The read runs the v3 step in memory, the same step
    // the release boot persists, and the v4 step after it gives the extends its current name.
    const profiles = {

      both: { extends: "embeddedPlayer", fullscreenKey: "f", needsIframeHandling: true, useRequestFullscreen: true },
      kept: { extends: "fullscreenApi", fullscreenSelector: ".maximize" }
    };

    await writeFile(path.join(dir, "profiles.json"), JSON.stringify({ profiles, schemaVersion: 2 }));

    const result = await readProfiles();

    assert.equal(result.parseError, false, "precondition: the file parses");
    assert.deepEqual(result.profiles, { both: { extends: "embeddedPlayer", needsIframeHandling: true }, kept: { extends: "standard", fullscreenSelector: ".maximize" } },
      "each retired flag is gone, and every other field stands");
  });

  test("migrates a v3 file to v4: each extends and domain profile takes its current name, a custom key under a current builtin name is renamed, and " +
    "categories move", async () => {

    // A file an older build wrote names builtins by their former names, holds a custom profile under a current builtin name with a hand-edited profile
    // extending it, and declares retired category keys. The read runs the v4 step in memory, the same step the release boot persists.
    const profiles = {

      mine: { category: "api", extends: "keyboardIframe", needsIframeHandling: true },
      own: { extends: "standard" },
      standard: { category: "keyboard", extends: "keyboardMultiVideo" }
    };
    const domains = {

      "a.example.test": { profile: "standard" },
      "b.example.test": { profile: "keyboardDynamicMultiVideo" },
      "c.example.test": { profile: "mine" }
    };

    await writeFile(path.join(dir, "profiles.json"), JSON.stringify({ domains, profiles, schemaVersion: 3 }));

    const result = await readProfiles();

    assert.deepEqual(result.profiles, {

      mine: { category: "embedded", extends: "embeddedPlayer", needsIframeHandling: true },
      own: { extends: "standard-custom" },
      "standard-custom": { category: "standard", extends: "multiVideo" }
    }, "the custom profile a builtin shadows takes its custom name, each extends names the current builtin or that custom name, and each category is a current one");
    assert.deepEqual(result.domains, {

      "a.example.test": { profile: "standard-custom" },
      "b.example.test": { profile: "multiChannelThumbnails" },
      "c.example.test": { profile: "mine" }
    }, "a domain naming the renamed custom profile follows it, one naming a former builtin name takes the current one, and another stays");
  });

  test("keeps a custom profile behind the builtin when its custom name is taken, every reference reaching the profile that holds the name", async () => {

    const profiles = {

      dynamic: { extends: "fullscreenApi" },
      "dynamic-custom": { extends: "keyboardDynamic" }
    };

    await writeFile(path.join(dir, "profiles.json"), JSON.stringify({ domains: { "a.example.test": { profile: "dynamic" } }, profiles, schemaVersion: 3 }));

    const result = await readProfiles();

    assert.deepEqual(result.profiles, { dynamic: { extends: "standard" }, "dynamic-custom": { extends: "dynamic" } }, "each profile keeps its key");
    assert.deepEqual(result.domains, { "a.example.test": { profile: "dynamic-custom" } }, "and the domain reaches the profile already holding the custom name");
  });
});
