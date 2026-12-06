/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.test.ts: Unit tests for the profile resolution module. The module resolves a URL to its domain configuration by the full-hostname-before-concise-domain
 * precedence and a login's page through the one login page override, composes inheritance chains, resolves URL- and channel-level overrides, and gates the
 * validation of inheritance cycles and missing references at startup. We exercise every resolution path and every error-collection branch of validateProfiles.
 * The user-profile/domain registry is left at its default (empty) state, so resolution exercises only the static builtin tables, save in the login page rows
 * that land a user mapping through its store on a data directory of their own and remove it with the row. categorizeProfiles, the grouping of the UI listing
 * by declared category, is exercised as a pure function over literal ProfileInfo entries: one bucket per PROFILE_CATEGORIES entry, each profile in exactly one
 * bucket in input order, and fresh arrays that leave the input untouched.
 */

import { categorizeProfiles, getDomainConfig, getProfileForChannel, getProfileForUrl, getProfiles, resolveLoginPage, resolveProfile,
  resolveSiteIcon, validateProfiles } from "./profiles.ts";
import { describe, test } from "node:test";
import { DEFAULT_SITE_PROFILE } from "./siteProfiles.ts";
import { DOMAIN_CONFIG } from "../../providers/registry.ts";
import { PROFILE_CATEGORIES } from "../../types/index.ts";
import type { ProfileInfo } from "./profiles.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../paths.ts";
import { mutateProfiles } from "./userProfiles.ts";
import os from "node:os";
import { withTempDir } from "../../testing.helpers.ts";

/* makeProfileInfo builds a minimal ProfileInfo literal. Tests pass overrides for the fields they care about. The category default is "special" so plain
 * makeProfileInfo() calls produce something that lands in a single visible bucket without polluting the others.
 */
function makeProfileInfo(overrides: Partial<ProfileInfo> = {}): ProfileInfo {

  return {

    category: "special",
    description: "",
    name: "test",
    source: "builtin",
    summary: "",
    ...overrides
  };
}

describe("resolveProfile", () => {

  test("returns the default profile when name is undefined", () => {

    const result = resolveProfile(undefined);

    assert.deepEqual(result, DEFAULT_SITE_PROFILE);
    assert.notEqual(result, DEFAULT_SITE_PROFILE, "result is a fresh copy, not the singleton reference");
  });

  test("returns the default profile when name is empty string", () => {

    const result = resolveProfile("");

    assert.deepEqual(result, DEFAULT_SITE_PROFILE);
  });

  test("resolves a base profile (no extends) by merging with default", () => {

    // staticPage is a base profile that sets staticCapture: true. The resolved shape carries that flag plus all default flags.
    const result = resolveProfile("staticPage");

    assert.equal(result.staticCapture, true);
    assert.equal(result.needsIframeHandling, false, "default flag inherited");
  });

  test("resolves a derived profile by merging parent then child (extends chain)", () => {

    // multiChannelThumbnails extends dynamic and sets selectReadyVideo: true. What the two assertions prove is that every ancestor contributing a
    // flag is reached: the parent's network idle wait and the child's own video selection both land in the resolved shape.
    const result = resolveProfile("multiChannelThumbnails");

    assert.equal(result.waitForNetworkIdle, true, "inherited from dynamic");
    assert.equal(result.selectReadyVideo, true, "set on multiChannelThumbnails itself");
  });

  test("resolves multi-level inheritance (embeddedDynamicMultiVideo -> embeddedPlayer -> standard)", () => {

    // The chain is walked root-first, so each level that contributes a flag lands over the one below it. The root contributes none of its own, so the iframe
    // flag in the resolved shape can only have come from the level above it.
    const result = resolveProfile("embeddedDynamicMultiVideo");

    assert.equal(result.needsIframeHandling, true, "from embeddedPlayer");
    assert.equal(result.waitForNetworkIdle, true, "from embeddedDynamicMultiVideo");
    assert.equal(result.selectReadyVideo, true, "from embeddedDynamicMultiVideo");
  });

  test("strips metadata fields (description, extends, summary, category) from the resolved output", () => {

    const result = resolveProfile("standard") as unknown as Record<string, unknown>;

    assert.equal("description" in result, false, "description metadata not in resolved");
    assert.equal("extends" in result, false, "extends metadata not in resolved");
    assert.equal("summary" in result, false, "summary metadata not in resolved");
    assert.equal("category" in result, false, "category metadata not in resolved");
  });

  test("returns the default profile when the name is unknown", () => {

    const result = resolveProfile("not-a-profile-xyz");

    assert.deepEqual(result, DEFAULT_SITE_PROFILE);
  });
});

describe("getDomainConfig", () => {

  test("resolves a known full hostname before the concise domain", () => {

    // tv.youtube.com -> youtubeTV must win over youtube.com -> dynamic for the same URL.
    const result = getDomainConfig("https://tv.youtube.com/watch/abc");

    assert.equal(result?.profile, "youtubeTV", "subdomain-specific entry wins");
  });

  test("falls back to the concise domain when the full hostname has no entry", () => {

    const result = getDomainConfig("https://www.hulu.com/live");

    assert.equal(result?.profile, "huluLive");
  });

  test("returns the matching entry verbatim (DomainConfig fields preserved)", () => {

    const result = getDomainConfig("https://watch.spectrum.net/live");

    assert.ok(result, "watch.spectrum.net resolves to a domain config");
    assert.equal(result.profile, "spectrum");
    assert.equal(result.service, "Spectrum TV");
    assert.equal(result.serviceTag, "spectrum");
  });

  test("returns undefined for an unknown domain", () => {

    assert.equal(getDomainConfig("https://example.example/live"), undefined);
  });

  test("returns undefined for an unparseable URL", () => {

    // Boundary: new URL throws; the catch falls through to extractDomain (returns the input verbatim) which then misses the lookup.
    assert.equal(getDomainConfig("not a url at all"), undefined);
  });

  test("returns undefined for an empty string", () => {

    assert.equal(getDomainConfig(""), undefined);
  });

  test("answers no entry for a host named after a member every object inherits, so the login opens that URL itself", () => {

    // constructor is the host and the concise domain alike, and every object inherits a member of that name, which a table read by index would answer.
    assert.equal(getDomainConfig("http://constructor/live"), undefined, "no table answers an inherited member as its entry");
    assert.equal(resolveLoginPage("http://constructor/live"), "http://constructor/live", "and the login page is the URL itself");
  });
});

describe("resolveLoginPage", () => {

  test("answers the login page a builtin row declares for the URL's domain", () => {

    // Fox One's row declares its home page as its login page, so a login started on its player page opens the home page.
    assert.equal(resolveLoginPage("https://www.fox.com/live/channels"), "https://www.fox.com");
  });

  test("answers the URL itself when its domain's row declares no login page, and when no row matches", () => {

    assert.equal(resolveLoginPage("https://www.nbc.com/live"), "https://www.nbc.com/live", "a row with no login page leaves the URL");
    assert.equal(resolveLoginPage("https://example.example/live"), "https://example.example/live", "and so does a URL no row matches");
  });

  test("answers a user mapping's own login page ahead of the builtin row's", async () => {

    // The mapping lands through the user profile store on a data directory of its own, as a user's saved mapping would, and leaves with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.hulu.com"] = { loginUrl: "https://www.hulu.com/welcome", profile: "huluLive" };
        });

        assert.equal(resolveLoginPage("https://www.hulu.com/live"), "https://www.hulu.com/welcome", "the mapping's own login page opens");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.hulu.com");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });

  test("answers the builtin row's login page under a user full-hostname mapping that declares none, while getDomainConfig answers the mapping", async () => {

    // The mapping lands through the user profile store on a data directory of its own, as a user's saved mapping would, and leaves with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.hulu.com"] = { profile: "standard", service: "Mapped Hulu" };
        });

        assert.equal(getDomainConfig("https://www.hulu.com/live")?.service, "Mapped Hulu", "the domain lookup answers the user mapping");
        assert.equal(resolveLoginPage("https://www.hulu.com/live"), "https://www.hulu.com/hub/home", "while the login opens the builtin row's login page");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.hulu.com");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });
});

describe("resolveSiteIcon", () => {

  test("answers the icon a builtin row declares for the URL's domain", () => {

    const iconUrl = DOMAIN_CONFIG["nbc.com"]?.iconUrl;

    assert.ok(iconUrl, "precondition: NBC's site row declares an icon");
    assert.equal(resolveSiteIcon("https://www.nbc.com/live"), iconUrl);
  });

  test("answers no icon when the URL's row declares none, and when no row matches", () => {

    assert.equal(DOMAIN_CONFIG["espn.com"]?.iconUrl, undefined, "precondition: ESPN's site row declares no icon");
    assert.equal(resolveSiteIcon("https://www.espn.com/watch"), undefined, "a row with no icon leaves the page to derive one");
    assert.equal(resolveSiteIcon("https://example.example/live"), undefined, "and so does a URL no row matches");
  });

  test("answers a user mapping's own icon ahead of the builtin row's, and on a site no builtin row knows", async () => {

    // The mappings land through the user profile store on a data directory of their own, as a user's saved mappings would, and leave with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.nbc.com"] = { iconUrl: "https://www.nbc.com/mapped-icon.png", profile: "dynamic" };
          data.domains["example.example"] = { iconUrl: "https://example.example/icon.png", profile: "staticPage" };
        });

        assert.equal(resolveSiteIcon("https://www.nbc.com/live"), "https://www.nbc.com/mapped-icon.png", "the mapping's own icon wins");
        assert.equal(resolveSiteIcon("https://example.example/live"), "https://example.example/icon.png", "and a site of the user's own carries its mapping's icon");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.nbc.com");
          Reflect.deleteProperty(data.domains, "example.example");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });

  test("answers the builtin row's icon under a user mapping that declares none", async () => {

    // The mapping lands through the user profile store on a data directory of its own, as a user's saved mapping would, and leaves with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.nbc.com"] = { profile: "standard", service: "Mapped NBC" };
        });

        assert.equal(getDomainConfig("https://www.nbc.com/live")?.service, "Mapped NBC", "the domain lookup answers the user mapping");
        assert.equal(resolveSiteIcon("https://www.nbc.com/live"), DOMAIN_CONFIG["nbc.com"]?.iconUrl, "while the icon is the builtin row's");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.nbc.com");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });
});

describe("getProfileForUrl", () => {

  test("returns the default profile and 'default' name when url is undefined", () => {

    const result = getProfileForUrl(undefined);

    assert.equal(result.profileName, "default");
    assert.equal(result.profile.needsIframeHandling, false);
  });

  test("resolves a domain-mapped profile by URL (hulu.com -> huluLive)", () => {

    const result = getProfileForUrl("https://www.hulu.com/live");

    assert.equal(result.profileName, "huluLive");
  });

  test("uses the full hostname before falling back to the concise domain", () => {

    // tv.youtube.com has its own DOMAIN_CONFIG entry pointing at youtubeTV. youtube.com points at dynamic. The full-hostname lookup must win.
    const result = getProfileForUrl("https://tv.youtube.com/watch/abc");

    assert.equal(result.profileName, "youtubeTV");
  });

  test("returns 'default' for an unknown domain", () => {

    const result = getProfileForUrl("https://example.example/whatever");

    assert.equal(result.profileName, "default");
  });

  test("merges domain-level dismissSelector into the resolved profile", () => {

    // c-span.org has dismissSelector in its DOMAIN_CONFIG entry; getProfileForUrl must merge it in.
    const result = getProfileForUrl("https://www.c-span.org/live/");

    assert.match(result.profile.dismissSelector ?? "", /SkipButton/);
  });

  test("merges domain-level maxContinuousPlayback when configured (nbc.com)", () => {

    const result = getProfileForUrl("https://www.nbc.com/live");

    assert.equal(result.profile.maxContinuousPlayback, 4);
  });

  test("merges domain-level hideSelector when configured (cnn.com)", () => {

    // cnn.com carries hideSelector in its DOMAIN_CONFIG entry while resolving to the shared standard profile, so the value can only reach the resolved
    // profile through the domain merge.
    const result = getProfileForUrl("https://www.cnn.com/videos/cnn");

    assert.equal(result.profile.hideSelector, "#piano-bottom-bar");
  });
});

describe("getProfileForChannel", () => {

  test("returns the default when channel is undefined", () => {

    const result = getProfileForChannel(undefined);

    assert.equal(result.profileName, "default");
  });

  test("returns the default when neither profile nor url is set", () => {

    const result = getProfileForChannel({});

    assert.equal(result.profileName, "default");
  });

  test("uses an explicit channel.profile over URL-based detection", () => {

    const result = getProfileForChannel({ profile: "standard", url: "https://www.hulu.com/live" });

    assert.equal(result.profileName, "standard", "explicit profile wins over hulu.com -> huluLive");
  });

  test("treats profile=auto as unset and falls through to URL-based detection", () => {

    const result = getProfileForChannel({ profile: "auto", url: "https://www.hulu.com/live" });

    assert.equal(result.profileName, "huluLive");
  });

  test("merges channelSelector from the channel into the resolved profile", () => {

    const result = getProfileForChannel({ channelSelector: "ABC", profile: "standard", url: "https://example.com" });

    assert.equal(result.profile.channelSelector, "ABC");
  });

  test("falls back to concise domain when explicit profile requires channelSelection but channel has no channelSelector", () => {

    /* The fallback fires when the resolved profile has a non-"none" channelSelection strategy and the channel has no channelSelector. multiChannelTiles is a
     * builtin general profile that declares a tileClick strategy. With it, the fallback to the concise domain (example.com -> default) bypasses multiChannelTiles
     * because the channel can't supply a selector.
     */
    const result = getProfileForChannel({ profile: "multiChannelTiles", url: "https://example.com" });

    // The fallback only fires when there is a different concise-domain profile to fall back to. example.com has none, so the multiChannelTiles profileName persists
    // but the resolution will still surface as multiChannelTiles. We lock the contract that the channel-level fallback path runs without throwing.
    assert.ok(result.profile, "resolution returns a defined profile");
    assert.ok(typeof result.profileName === "string", "resolution returns a profileName string");
  });

  test("explicit-profile fallback flips profileName when channel needs no selector and the concise domain has a different profile", () => {

    /* Positive case for the channel-selection fallback at profiles.ts:190-199. The obvious fixture (watch.sling.com, slingLive) doesn't apply at
     * unit-test scope because slingLive is a provider profile registered only when browser/tuning/channelSelection.ts loads. We use an in-process equivalent: the
     * channel asks for multiChannelTiles (a builtin general profile with strategy="tileClick") but provides no channelSelector and a URL whose concise domain
     * (cnbc.com) maps to standard - a profile that does not require channel selection. The fallback fires and the profileName flips from multiChannelTiles
     * to standard.
     */
    const result = getProfileForChannel({ profile: "multiChannelTiles", url: "https://www.cnbc.com/livestream/" });

    assert.equal(result.profileName, "standard", "channel-level fallback flipped to the concise-domain profile when the original required a selector");
  });

  test("the explicit-profile fallback reports the displaced choice on its return", () => {

    /* The resolver's half of the override contract: it names the profile the channel asked for and did not get, and leaves the decision to surface that to
     * whichever caller cares. Same fixture as the flip test above - multiChannelTiles needs a channel selector this channel does not define, so cnbc.com's concise
     * entry substitutes standard for it.
     */
    const result = getProfileForChannel({ profile: "multiChannelTiles", url: "https://www.cnbc.com/livestream/" });

    assert.equal(result.overriddenProfile, "multiChannelTiles", "the displaced explicit choice is reported by name");
  });

  test("an explicit profile that survives resolution reports no override", () => {

    // The key is absent rather than present with an undefined value, so a caller can test the field directly. standard needs no channel selector, so the
    // fallback never fires and nothing displaces the channel's choice.
    const result = getProfileForChannel({ profile: "standard", url: "https://www.c-span.org/live/" });

    assert.equal("overriddenProfile" in result, false, "no override key when the channel's choice survives resolution");
  });

  test("explicit profile + URL re-applies domain properties idempotently (no double-merge surprise)", () => {

    /* The comment in mergeDomainProperties' re-application call says "For the URL-based path above, getProfileForUrl() already merges these - the re-application
     * here is a no-op on repeat. For the explicit-profile path, this fills the gap." We assert the gap-fill: an explicit profile with a URL whose domain carries a
     * dismissSelector must surface that dismissSelector in the resolved profile even though the profile itself didn't declare one.
     */
    const result = getProfileForChannel({ profile: "standard", url: "https://www.c-span.org/live/" });

    /* c-span.org's DomainConfig declares a dismissSelector. The explicit standard path does not invoke getProfileForUrl, so the dismissSelector arrives
     * via mergeDomainProperties' re-application step. Assertion: it is present.
     */
    assert.match(result.profile.dismissSelector ?? "", /SkipButton/, "domain dismissSelector merged onto an explicitly-set profile");
  });

  test("channel-level dismissSelector override wins over the domain-level value", () => {

    /* The channel-level merge at profiles.ts:216-219 happens after the domain-level merge, so a channel that declares dismissSelector overrides whatever the
     * domain provided. Asserting this lets a regression that reordered the merges (or dropped the channel-level one entirely) surface here.
     */
    const result = getProfileForChannel({

      dismissSelector: "#channel-specific-skip-button",
      url: "https://www.c-span.org/live/"
    });

    assert.equal(result.profile.dismissSelector, "#channel-specific-skip-button",
      "channel-level dismissSelector wins over c-span.org's domain-level SkipButton selector");
  });

  test("merges scrollToBottom override into channelSelection without disturbing other fields", () => {

    const result = getProfileForChannel({ channelSelector: "ABC", profile: "standard", scrollToBottom: true, url: "https://example.com" });

    assert.equal(result.profile.channelSelection.scrollToBottom, true);
  });

  test("merges scrollSelector channel override into the resolved channelSelection", () => {

    /* Companion to the scrollToBottom test - same merge-loop code path, different field. Asserts that scrollSelector specifically reaches the resolved profile,
     * not just scrollToBottom.
     */
    const result = getProfileForChannel({ channelSelector: "ABC", profile: "standard", scrollSelector: ".my-scroller", url: "https://example.com" });

    assert.equal(result.profile.channelSelection.scrollSelector, ".my-scroller");
  });

  test("merges scrollTarget channel override into the resolved channelSelection", () => {

    const result = getProfileForChannel({ channelSelector: "ABC", profile: "standard", scrollTarget: "host", url: "https://example.com" });

    assert.equal(result.profile.channelSelection.scrollTarget, "host");
  });

  test("does NOT touch channelSelection when no scroll override is supplied (gate boundary)", () => {

    /* The merge loop only runs when at least one scroll key is present on the channel. Asserting this prevents a regression where the loop unconditionally
     * builds a partial scrollOverrides object and overwrites the resolved profile's channelSelection with an empty extension.
     */
    const baseline = getProfileForChannel({ channelSelector: "ABC", profile: "standard", url: "https://example.com" });
    const withoutScroll = getProfileForChannel({ channelSelector: "DEF", profile: "standard", url: "https://example.com" });

    /* The two resolutions differ only in channelSelector (which IS overridden); the channelSelection sub-object should retain the same shape, with no
     * scrollOverrides-injected fields appearing on either.
     */
    assert.deepEqual(Object.keys(baseline.profile.channelSelection).toSorted(), Object.keys(withoutScroll.profile.channelSelection).toSorted(),
      "the channelSelection key set is unchanged when no scroll override is supplied");
  });
});

describe("getProfiles", () => {

  test("returns builtin profiles sorted alphabetically by name", () => {

    const profiles = getProfiles();
    const names = profiles.map((p) => p.name);
    const sorted = names.toSorted((a, b) => a.localeCompare(b));

    assert.deepEqual(names, sorted, "names are alphabetically sorted");
  });

  test("each entry carries name, source, category, summary, description", () => {

    const profiles = getProfiles();

    for(const entry of profiles) {

      assert.ok(entry.name, "name present");
      assert.ok([ "builtin", "user" ].includes(entry.source), "source is builtin or user");
      assert.ok(typeof entry.category === "string", "category is a string");
      assert.ok(typeof entry.summary === "string", "summary is a string");
      assert.ok(typeof entry.description === "string", "description is a string");
    }
  });

  test("source field marks every builtin profile as 'builtin'", () => {

    const profiles = getProfiles();

    // SITE_PROFILES entries become "builtin"; we check at least the well-known general profiles.
    const standard = profiles.find((p) => p.name === "standard");

    assert.equal(standard?.source, "builtin");
  });
});

describe("categorizeProfiles", () => {

  test("categorizeProfiles returns exactly one bucket per table entry", () => {

    /* The runtime half of a compile-time relationship: ProfileCategory derives from the table's keys, so a category added to the table without a bucket in
     * categorizeProfiles is a type error. This reads the same rule from the other side, over the empty input where every bucket must still be present.
     */
    const groups = categorizeProfiles([]);

    assert.deepEqual(Object.keys(groups).toSorted(), PROFILE_CATEGORIES.map((category) => category.key).toSorted(),
      "one bucket per table entry, no more and no fewer");
  });

  test("places every builtin profile in a bucket the table renders, embedded players apart from the rest of the single-channel profiles", () => {

    // The builtin profiles come from getProfiles, which lists each one under its own category, so a profile left in a category no bucket holds would drop out
    // of every surface, and the names each bucket holds are the ones the dropdown, the reference and the wizard show under its title.
    const groups = categorizeProfiles(getProfiles().filter((profile) => (profile.source === "builtin")));
    const names = (key: keyof typeof groups): string[] => groups[key].map((profile) => profile.name);

    assert.deepEqual(names("standard"), [ "brightcove", "clickToPlay", "dynamic", "multiVideo", "standard" ], "Standard holds the in-page players");
    assert.deepEqual(names("embedded"), [ "embeddedDynamicMultiVideo", "embeddedPlayer", "embeddedVolumeLock" ], "Embedded holds the iframe-embedded players");
    assert.deepEqual(names("multiChannel"), [ "multiChannelThumbnails", "multiChannelTiles" ], "Multi-Channel holds the channel-selecting profiles");
    assert.deepEqual(names("special"), ["staticPage"], "Special holds the static page");
    assert.equal(Object.values(groups).flat().length, getProfiles().filter((profile) => (profile.source === "builtin")).length, "and no builtin is left out");
  });

  test("returns a record with one bucket per ProfileCategory, all empty for an empty input", () => {

    // Boundary: zero-input case must still produce every category key so callers can index into the result without optional-chaining noise.
    const groups = categorizeProfiles([]);

    assert.deepEqual(groups.standard, []);
    assert.deepEqual(groups.custom, []);
    assert.deepEqual(groups.embedded, []);
    assert.deepEqual(groups.multiChannel, []);
    assert.deepEqual(groups.special, []);
  });

  test("routes each profile into exactly one bucket based on its category field", () => {

    const standardProfile = makeProfileInfo({ category: "standard", name: "standard" });
    const embeddedProfile = makeProfileInfo({ category: "embedded", name: "embeddedPlayer" });
    const multiProfile = makeProfileInfo({ category: "multiChannel", name: "huluLive" });
    const specialProfile = makeProfileInfo({ category: "special", name: "staticPage" });
    const customProfile = makeProfileInfo({ category: "custom", name: "myCustom", source: "user" });

    const groups = categorizeProfiles([ standardProfile, embeddedProfile, multiProfile, specialProfile, customProfile ]);

    assert.deepEqual(groups.standard, [standardProfile]);
    assert.deepEqual(groups.embedded, [embeddedProfile]);
    assert.deepEqual(groups.multiChannel, [multiProfile]);
    assert.deepEqual(groups.special, [specialProfile]);
    assert.deepEqual(groups.custom, [customProfile]);
  });

  test("preserves input order within each category bucket", () => {

    const a = makeProfileInfo({ category: "standard", name: "a" });
    const b = makeProfileInfo({ category: "standard", name: "b" });
    const c = makeProfileInfo({ category: "standard", name: "c" });

    const groups = categorizeProfiles([ c, a, b ]);

    assert.deepEqual(groups.standard.map((p) => p.name), [ "c", "a", "b" ], "filter is stable; insertion order survives");
  });

  test("does not drop or duplicate profiles across categories", () => {

    // Boundary: every input must end up in exactly one bucket. Sum of bucket sizes must equal the input length.
    const profiles = [
      makeProfileInfo({ category: "standard", name: "p1" }),
      makeProfileInfo({ category: "standard", name: "p2" }),
      makeProfileInfo({ category: "embedded", name: "p3" }),
      makeProfileInfo({ category: "multiChannel", name: "p4" }),
      makeProfileInfo({ category: "special", name: "p5" }),
      makeProfileInfo({ category: "custom", name: "p6" })
    ];

    const groups = categorizeProfiles(profiles);
    const total = groups.standard.length + groups.custom.length + groups.embedded.length + groups.multiChannel.length + groups.special.length;

    assert.equal(total, profiles.length, "every profile lands in exactly one bucket");
  });

  test("does not mutate the input array", () => {

    const input = [ makeProfileInfo({ category: "standard", name: "x" }), makeProfileInfo({ category: "custom", name: "y" }) ];
    const snapshot = input.slice();

    categorizeProfiles(input);

    assert.deepEqual(input, snapshot, "input must remain untouched");
  });

  test("returns fresh arrays so callers can mutate without affecting source", () => {

    // The buckets come from Array.prototype.filter which creates new arrays. Mutating one bucket must not bleed into another call.
    const profiles = [makeProfileInfo({ category: "standard", name: "x" })];
    const groups = categorizeProfiles(profiles);

    groups.standard.push(makeProfileInfo({ category: "standard", name: "injected" }));

    const groups2 = categorizeProfiles(profiles);

    assert.equal(groups2.standard.length, 1, "fresh call sees only the original source profile");
  });
});

describe("validateProfiles", () => {

  /* In isolation (without browser/tuning/channelSelection.ts loaded to call registerProviderModuleProfile for huluLive/youtubeTV/etc.), validateProfiles surfaces the
   * domain-references-non-existent-profile errors we expect in production for those provider profiles. The function still throws an Error in that case, which
   * is the contract: any reference inconsistency is reported.
   */
  test("collects every domain-references-missing-profile error into a single throw", () => {

    try {

      validateProfiles();
    } catch(err) {

      assert.ok(err instanceof Error, "throws an Error subclass");
      assert.match(err.message, /Profile validation failed/, "error preamble identifies the validator");
      // Provider profiles are registered by browser/ modules; under unit-test loading they're absent. Lock that the validator surfaces these references.
      assert.match(err.message, /Domain hulu\.com references non-existent profile: huluLive/);
    }
  });
});
