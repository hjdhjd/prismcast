/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * siteProfiles.test.ts: Unit tests for the site profile module and the builtin site table. The module is the SSOT for builtin profile data, the default profile,
 * the map of former builtin profile names and the provider-module profile registry, and the providers' registry composes the table of domain-to-profile
 * mappings. We exercise each table's contents, each profile's resolution, the readings of the former-name map, and the profile registration guards.
 */

import { DEFAULT_SITE_PROFILE, FORMER_PROFILE_NAMES, INTRODUCED_PROFILE_NAMES, PROVIDER_PROFILES, SITE_PROFILES, currentProfileName, getBuiltinProfile,
  getRegisteredProviderModuleProfiles, isProviderProfile, migrateStoredProfileName, registerProviderModuleProfile } from "./siteProfiles.ts";
import type { ResolvedSiteProfile, SiteProfile } from "../../types/index.ts";
import { describe, test } from "node:test";
import { DOMAIN_CONFIG } from "../../providers/registry.ts";
import assert from "node:assert/strict";
import { resolveProfile } from "./profiles.ts";

// The flags every profile resolves from, as the default profile states them, written out so the table below reads each profile's whole resolution.
const DEFAULT_FLAGS: ResolvedSiteProfile = {

  channelSelection: { strategy: "none" }, channelSelector: null, clickSelector: null, clickToPlay: false, dismissSelector: null, fullscreenSelector: null,
  hideSelector: null, lockVolumeProperties: false, maxContinuousPlayback: null, needsIframeHandling: false, selectReadyVideo: false, staticCapture: false,
  videoTimeout: null, waitForNetworkIdle: false
};

// What each builtin profile resolves to, written out so a change to any profile's resolved flags reads as a red row.
const RESOLVED_FLAGS: Readonly<Record<string, ResolvedSiteProfile>> = {

  brightcove: { ...DEFAULT_FLAGS, selectReadyVideo: true, waitForNetworkIdle: true },
  clickToPlay: { ...DEFAULT_FLAGS, clickToPlay: true },
  disneyNow: { ...DEFAULT_FLAGS, clickSelector: ".overlay__button button", clickToPlay: true, selectReadyVideo: true },
  disneyPlus: { ...DEFAULT_FLAGS, channelSelection: { matchSelector: "img[src*=\"{channel}\" i]", playSelector: "[data-testid=\"live-modal-watch-live-action-button\"]",
    scrollToBottom: true, strategy: "tileClick" }, hideSelector: ".controls__footer__wrapper", selectReadyVideo: true },
  dynamic: { ...DEFAULT_FLAGS, waitForNetworkIdle: true },
  embeddedDynamicMultiVideo: { ...DEFAULT_FLAGS, needsIframeHandling: true, selectReadyVideo: true, waitForNetworkIdle: true },
  embeddedPlayer: { ...DEFAULT_FLAGS, needsIframeHandling: true },
  embeddedVolumeLock: { ...DEFAULT_FLAGS, lockVolumeProperties: true, needsIframeHandling: true },
  multiChannelThumbnails: { ...DEFAULT_FLAGS, channelSelection: { matchSelector: "img[src*=\"{channel}\" i]", strategy: "thumbnailRow" }, selectReadyVideo: true,
    waitForNetworkIdle: true },
  multiChannelTiles: { ...DEFAULT_FLAGS, channelSelection: { matchSelector: "img[src*=\"{channel}\" i]", strategy: "tileClick" }, selectReadyVideo: true },
  multiVideo: { ...DEFAULT_FLAGS, selectReadyVideo: true },
  standard: { ...DEFAULT_FLAGS },
  staticPage: { ...DEFAULT_FLAGS, staticCapture: true }
};

describe("SITE_PROFILES", () => {

  test("declares each general profile under its current name", () => {

    assert.deepEqual(Object.keys(SITE_PROFILES), [ "brightcove", "clickToPlay", "dynamic", "embeddedDynamicMultiVideo", "embeddedPlayer", "embeddedVolumeLock",
      "multiChannelThumbnails", "multiChannelTiles", "multiVideo", "standard", "staticPage" ]);
  });

  test("derived profiles set the correct extends target", () => {

    // Locking the inheritance chain prevents accidental rewiring during refactors. The base profiles extend nothing.
    assert.deepEqual(Object.fromEntries(Object.entries(SITE_PROFILES).map(([ name, profile ]) => [ name, profile.extends ?? null ])), {

      brightcove: "standard", clickToPlay: "standard", dynamic: "standard", embeddedDynamicMultiVideo: "embeddedPlayer", embeddedPlayer: "standard",
      embeddedVolumeLock: "embeddedPlayer", multiChannelThumbnails: "dynamic", multiChannelTiles: "standard", multiVideo: "standard", standard: null,
      staticPage: null
    });
    assert.deepEqual([ PROVIDER_PROFILES["disneyNow"]?.extends, PROVIDER_PROFILES["disneyPlus"]?.extends ], [ "clickToPlay", "standard" ],
      "and the static provider profiles extend the current names");
  });

  test("resolves each builtin profile to the flags written out for it", () => {

    for(const [ name, flags ] of Object.entries(RESOLVED_FLAGS)) {

      assert.deepEqual(resolveProfile(name), flags, name + " resolves to the flags written out for it");
    }

    assert.deepEqual(Object.keys(RESOLVED_FLAGS).toSorted(), [ ...Object.keys(SITE_PROFILES), ...Object.keys(PROVIDER_PROFILES) ].toSorted(),
      "and the table reads every static builtin profile");
  });

  test("names no fullscreen mechanism in any description or summary", () => {

    for(const [ name, profile ] of Object.entries(SITE_PROFILES)) {

      assert.doesNotMatch((profile.description ?? "") + " " + (profile.summary ?? ""), /fullscreen|keyboard|['"]f['"] key/i, name + " says what PrismCast does");
    }
  });

  test("every profile carries description and summary metadata for UI surfacing", () => {

    for(const [ name, profile ] of Object.entries(SITE_PROFILES)) {

      assert.ok(profile.description, name + " has description");
      assert.ok(profile.summary, name + " has summary");
    }
  });
});

describe("the former profile names", () => {

  test("maps each former name to the current builtin name it became, every one of them a builtin", () => {

    assert.deepEqual(FORMER_PROFILE_NAMES, {

      apiMultiVideo: "multiChannelTiles", clickToPlayApi: "clickToPlay", clickToPlayKeyboard: "clickToPlay", fullscreenApi: "standard", keyboardDynamic: "dynamic",
      keyboardDynamicMultiVideo: "multiChannelThumbnails", keyboardFullscreen: "standard", keyboardIframe: "embeddedPlayer", keyboardMultiVideo: "multiVideo"
    });

    for(const [ former, current ] of Object.entries(FORMER_PROFILE_NAMES)) {

      assert.ok(getBuiltinProfile(current), former + " maps to the builtin " + current);
      assert.equal(getBuiltinProfile(former), undefined, "and " + former + " names no builtin");
    }
  });

  test("holds as introduced every name the map gives a builtin bar embeddedPlayer, the one a builtin carried before", () => {

    assert.deepEqual([...INTRODUCED_PROFILE_NAMES].toSorted(), [ "clickToPlay", "dynamic", "multiChannelThumbnails", "multiChannelTiles", "multiVideo", "standard" ]);
    assert.deepEqual([...INTRODUCED_PROFILE_NAMES].toSorted(), [...new Set(Object.values(FORMER_PROFILE_NAMES))].filter((name) => (name !== "embeddedPlayer"))
      .toSorted(), "each a target of the map");
  });

  test("currentProfileName answers a former name's current one and passes every other name through, an inherited name among them", () => {

    assert.equal(currentProfileName("keyboardIframe"), "embeddedPlayer", "a former name answers the builtin it became");
    assert.equal(currentProfileName("fullscreenApi"), "standard", "and so does each name of a merged pair");
    assert.equal(currentProfileName("dynamic"), "dynamic", "a current name passes through");
    assert.equal(currentProfileName("my-profile"), "my-profile", "and so does a custom profile's name");
    assert.equal(currentProfileName("constructor"), "constructor", "an inherited name reads no entry of the map");
    assert.equal(currentProfileName("toString"), "toString", "toString among them");
  });

  test("migrateStoredProfileName answers an introduced name's custom name, a former name's current one, and any other name as it is", () => {

    assert.equal(migrateStoredProfileName("standard"), "standard-custom", "a current builtin name named only a custom profile in stored data");
    assert.equal(migrateStoredProfileName("multiChannelTiles"), "multiChannelTiles-custom", "for every introduced name");
    assert.equal(migrateStoredProfileName("keyboardDynamic"), "dynamic", "a former name answers its current one");
    assert.equal(migrateStoredProfileName("embeddedPlayer"), "embeddedPlayer", "a name a builtin carried before stays");
    assert.equal(migrateStoredProfileName("standard-custom"), "standard-custom", "a custom name stays, so the form maps an introduced name once");
    assert.equal(migrateStoredProfileName("constructor"), "constructor", "and an inherited name stays");
  });
});

describe("PROVIDER_PROFILES", () => {

  test("contains the static provider entries (disneyNow, disneyPlus)", () => {

    assert.ok(PROVIDER_PROFILES["disneyNow"], "disneyNow present");
    assert.ok(PROVIDER_PROFILES["disneyPlus"], "disneyPlus present");
  });
});

describe("DOMAIN_CONFIG", () => {

  test("maps full hostnames to subdomain-specific entries (tv.youtube.com -> youtubeTV)", () => {

    assert.equal(DOMAIN_CONFIG["tv.youtube.com"]?.profile, "youtubeTV");
  });

  test("maps concise domains to base profiles (youtube.com -> dynamic)", () => {

    assert.equal(DOMAIN_CONFIG["youtube.com"]?.profile, "dynamic");
  });

  test("entries with serviceTag participate in the service list", () => {

    assert.equal(DOMAIN_CONFIG["hulu.com"]?.serviceTag, "hulu");
    assert.equal(DOMAIN_CONFIG["disneyplus.com"]?.serviceTag, "disneyplus");
  });
});

describe("DEFAULT_SITE_PROFILE", () => {

  test("declares every flag with an explicit (non-undefined) value", () => {

    // The resolution code starts with a copy of DEFAULT_SITE_PROFILE; missing flags would surface as undefined in resolved profiles. Locking the keys ensures
    // the resolved shape is always complete.
    assert.equal(DEFAULT_SITE_PROFILE.staticCapture, false);
    assert.equal(DEFAULT_SITE_PROFILE.needsIframeHandling, false);
    assert.equal(DEFAULT_SITE_PROFILE.channelSelector, null);
  });
});

describe("getBuiltinProfile", () => {

  test("returns a SITE_PROFILES entry by name", () => {

    const result = getBuiltinProfile("standard");

    assert.equal(result, SITE_PROFILES["standard"]);
  });

  test("returns a PROVIDER_PROFILES entry by name (falls through SITE_PROFILES first)", () => {

    const result = getBuiltinProfile("disneyNow");

    assert.equal(result, PROVIDER_PROFILES["disneyNow"]);
  });

  test("returns undefined for an unknown profile name", () => {

    assert.equal(getBuiltinProfile("not-a-profile"), undefined);
  });

  test("returns undefined for a name every object inherits, toString among them", () => {

    // A profile name is user data, so a name the tables hold only through their prototype names no builtin profile.
    assert.equal(getBuiltinProfile("toString"), undefined, "toString names no builtin profile");
    assert.equal(getBuiltinProfile("constructor"), undefined, "constructor names no builtin profile");
  });

  test("returns undefined for an empty string", () => {

    assert.equal(getBuiltinProfile(""), undefined);
  });
});

describe("isProviderProfile", () => {

  test("returns true for static PROVIDER_PROFILES entries", () => {

    assert.equal(isProviderProfile("disneyNow"), true);
    assert.equal(isProviderProfile("disneyPlus"), true);
  });

  test("returns false for general SITE_PROFILES entries", () => {

    assert.equal(isProviderProfile("standard"), false);
    assert.equal(isProviderProfile("embeddedPlayer"), false);
  });

  test("returns false for unknown profile names", () => {

    assert.equal(isProviderProfile("not-a-profile"), false);
  });
});

describe("registerProviderModuleProfile", () => {

  test("registers a new profile so getBuiltinProfile and isProviderProfile both find it", () => {

    const name = "test-provider-" + String(Date.now()) + "-" + String(Math.random());
    const profile: SiteProfile = { description: "test", extends: "standard", summary: "test" };

    registerProviderModuleProfile(name, profile);

    assert.equal(getBuiltinProfile(name), profile, "registered profile resolves via getBuiltinProfile");
    assert.equal(isProviderProfile(name), true, "registered profile is recognized as a provider profile");

    // The dynamic registry has no public deregister helper; the suite's profile names embed Date.now/Math.random to avoid collisions across runs.
  });

  test("throws when the name collides with a static SITE_PROFILES entry", () => {

    assert.throws(() => {

      registerProviderModuleProfile("standard",
        { description: "x", summary: "x" });
    }, /collides with an existing static profile/);
  });

  test("throws when the name collides with a static PROVIDER_PROFILES entry", () => {

    assert.throws(() => { registerProviderModuleProfile("disneyNow", { description: "x", summary: "x" }); },
      /collides with an existing static profile/);
  });
});

describe("getRegisteredProviderModuleProfiles", () => {

  test("yields entries in [name, profile] tuple form", () => {

    // Register a known marker so the iteration has at least one identifiable entry from this test's perspective.
    const name = "iter-marker-" + String(Date.now()) + "-" + String(Math.random());
    const profile: SiteProfile = { description: "iter", extends: "standard", summary: "iter" };

    registerProviderModuleProfile(name, profile);

    const entries = [...getRegisteredProviderModuleProfiles()];
    const found = entries.find(([key]) => key === name);

    assert.ok(found, "iteration yields the registered marker entry");
    assert.equal(found[1], profile, "tuple value is the registered profile");
  });
});
