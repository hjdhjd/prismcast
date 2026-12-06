/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.test.ts: Unit tests for the predicates, lookups, and label dispatchers in services.ts - PREDEFINED_SUFFIX, hasPredefinedSuffix, getServiceDisplayName,
 * isChannelWebsite, getCanonicalKey, isServiceTagEnabled, isAutomaticLoginSwitchOn, isAutomaticLoginInEffect, offersAutomaticLogin, linksThroughTvProvider,
 * isChannelAvailableByService, getAllServiceTags, getSourceDomain, the sign-in subject resolvers resolveSignInSubject and getSourceSignInSubject with the subject guard
 * sameSignInSubject, resolvePredefinedVariant, findPredefinedByDomain, getChannelServiceLabel, isSameService, isServiceVariant, getServiceOrder defensive copy, and
 * getServiceTagForChannel, getSourceSignInSubject, getChannelServiceTags and hasAlternativeService over user override groups, findServiceEntry, the name carry a write
 * takes (readNameCarry), plus the in-memory cache mutators (setServiceOrder, setChannelSources), the restriction rule that makes a persisted service list the running
 * list (applyServiceOrder), and the persisting mutators mutateServiceOrder, mutateServiceAnchor and mutateAutomaticLoginService against a temp data directory, with the
 * observer the last one tells. Service-group construction lives in services.serviceGroups.test.ts; sort-key computation lives in channelSort.test.ts.
 */

import { CONFIG, initializeConfiguration } from "../settings/configuration.ts";
import { CUSTOM_SOURCE_TOKEN, PREDEFINED_SUFFIX, applyServiceOrder, buildServiceGroups, countOwnOrders, defaultServiceOrder, findPredefinedByDomain, findServiceEntry,
  getAllServiceTags, getCanonicalKey, getChannelAvailability, getChannelServiceLabel, getChannelServiceTags, getChannelSource, getChannelSources, getDefaultSourceRows,
  getEffectiveOrder, getFirstSource, getProfilePicker, getResolvedChannel, getServiceDisplayName, getServiceGroup, getServiceOrder, getServiceTagForChannel,
  getSiteAskPages, getSourceDomain, getSourceLabel, getSourceRows, getSourceSignInSubject, getTuneWalk, getUnlistedSources, hasAlternativeService, hasOwnOrder,
  hasPredefinedSuffix, isAutomaticLoginInEffect, isAutomaticLoginSwitchOn, isAutomaticRanking, isChannelAvailableByService, isChannelWebsite, isSameService,
  isServiceAnchored, isServiceTagEnabled, isServiceVariant, isSourceAnchored, linksThroughTvProvider, listChannelSources, mapChoiceSources, mutateAutomaticLoginService,
  mutateServiceAnchor, mutateServiceOrder, offersAutomaticLogin, rankListedSources, readNameCarry, readTuneWalk, resolvePredefinedVariant, resolveServiceTag,
  resolveSignInSubject, resolveSourceIcon, setAutomaticLoginListObserver, setChannelSources, setServiceOrder, setServiceOrderObserver, shortestFirst,
  wouldBeCustomSource } from "./services.ts";
import type { ChannelSourceChoice, Nullable, PixelSize, ResolvedChannelMap, SignInSubject } from "../../types/index.ts";
import { DOMAIN_CONFIG, SIGN_INS, getSignInForDomain } from "../../providers/registry.ts";
import { LOG, extractDomain } from "../../utils/index.ts";
import type { ServiceOrderChange, SourceEntry } from "./services.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { firstOf, withTempDir } from "../../testing.helpers.ts";
import { getDataDir, initializeDataDir } from "../paths.ts";
import { markSourceFailed, readSourceBand, recordDeliveredSize, recordSourceDelivery } from "./health/sourceHealth.ts";
import { mkdir, readFile, rm } from "node:fs/promises";
import { recordSourceFailure, resetSourceDemotion, setServiceStreamReader } from "./demotion.ts";
import type { ChannelsFileData } from "../channels/store/channelsFile.ts";
import type { ConfigStore } from "../settings/configuration.ts";
import { PREDEFINED_CHANNELS } from "../channels/catalog.ts";
import type { SourceRead } from "./health/sourceHealth.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import { applySourceOrder } from "../channels/store/storedSources.ts";
import assert from "node:assert/strict";
import { getDomainConfig } from "../profiles/profiles.ts";
import { join } from "node:path";
import { makeChannel } from "../channels/userChannels.helpers.ts";
import { mutateProfiles } from "../profiles/userProfiles.ts";
import os from "node:os";
import { placeAnchored } from "./services.shared.ts";
import { readConfig } from "../settings/store/configFile.ts";
import { sameSignInSubject } from "../../types/index.ts";
import { useHealthStoreOnClock } from "./health/healthFile.helpers.ts";

describe("PREDEFINED_SUFFIX", () => {

  test("declares the documented :predefined sentinel", () => {

    assert.equal(PREDEFINED_SUFFIX, ":predefined");
  });
});

describe("hasPredefinedSuffix", () => {

  test("tells a synthetic :predefined key from canonical and variant keys", () => {

    assert.equal(hasPredefinedSuffix("amcthrillers" + PREDEFINED_SUFFIX), true);
    assert.equal(hasPredefinedSuffix("amcthrillers"), false);
    assert.equal(hasPredefinedSuffix("amcthrillers-yttv"), false);
    assert.equal(hasPredefinedSuffix("amcthrillers" + PREDEFINED_SUFFIX + "-yttv"), false, "the suffix counts only at the key's end");
  });
});

describe("getServiceDisplayName", () => {

  test("returns the builtin service name for a known full hostname", () => {

    assert.equal(getServiceDisplayName("https://tv.youtube.com/watch/abc"), "YouTube TV");
  });

  test("returns the builtin service name for a known concise domain", () => {

    assert.equal(getServiceDisplayName("https://www.hulu.com/live"), "Hulu");
  });

  test("returns the concise domain for an unknown URL", () => {

    assert.equal(getServiceDisplayName("https://example.example/"), "example.example");
  });

  test("returns the input verbatim for an unparseable URL (extractDomain fallback)", () => {

    // Boundary: extractDomain returns the input when URL parsing fails. The function then looks up by that input in DOMAIN_CONFIG and falls through.
    assert.equal(getServiceDisplayName("not a url"), "not a url");
  });
});

describe("getProfilePicker", () => {

  test("answers the screen a full hostname's entry declares, labeled with the service's display name", () => {

    const declared = getProfilePicker("https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z");

    assert.ok(declared, "watch.sling.com declares a screen");
    assert.equal(declared.label, "Sling TV", "the label is the service's display name");
    assert.equal((declared.picker.kind === "route") ? declared.picker.path : null, "/switch_user_profile", "Sling routes to the path its entry declares");
  });

  test("answers the screen a concise domain's entry declares, for a host the table does not name", () => {

    const declared = getProfilePicker("https://www.hulu.com/hub/home");

    assert.ok(declared, "hulu.com declares a screen");
    assert.equal(declared.label, "Hulu", "the label is the service's display name");
    assert.equal(declared.picker.kind, "overlay", "Hulu lays its screen over the page");
  });

  test("answers Disney+'s live page the route picker at the profile selection screen's address, labeled with the service's display name", () => {

    const declared = getProfilePicker("https://www.disneyplus.com/browse/live");

    assert.ok(declared, "disneyplus.com declares a screen");
    assert.equal(declared.label, "Disney+", "the label is the service's display name");
    assert.equal((declared.picker.kind === "route") ? declared.picker.path : null, "/profiles/select", "Disney+ routes to the address its screen is met at");
  });

  test("answers Disney+'s screen a tile that names the button inside a profile's list item", () => {

    const declared = getProfilePicker("https://www.disneyplus.com/browse/live");

    assert.ok(declared, "disneyplus.com declares a screen");
    assert.equal(declared.picker.tile, "[role=\"listitem\"] button", "the declared tile is the button inside a profile's list item");
  });

  test("answers null for a host whose site declares no screen", () => {

    assert.equal(getProfilePicker("https://www.nbc.com/live"), null, "a site with an entry but no screen");
    assert.equal(getProfilePicker("https://example.example/"), null, "a site with no entry at all");
    assert.equal(getProfilePicker("not a url"), null, "and an address that cannot be parsed");
  });
});

describe("getSiteAskPages", () => {

  // The page Fox One's site row declares, which its site shows after a TV provider link until a person enters a ZIP code.
  const FOX_ZIP_PAGE = [{ ask: "zipCode", page: "www.fox.com/onboarding/zipcode" }];

  test("answers the ask pages a site's builtin row declares, and none for a site whose row declares none", () => {

    assert.deepEqual(getSiteAskPages("https://www.fox.com/live/channels"), FOX_ZIP_PAGE, "fox.com declares its ZIP code page");
    assert.deepEqual(getSiteAskPages("https://www.nbc.com/live"), [], "a site with a row but no ask page");
    assert.deepEqual(getSiteAskPages("https://example.example/"), [], "a site with no row at all");
    assert.deepEqual(getSiteAskPages("not a url"), [], "and an address that cannot be parsed");
  });

  test("reads the builtin row alone, so a user mapping on the site's host leaves its ask pages in place", async () => {

    // The mapping lands through the user profile store on a data directory of its own, as a user's saved mapping would, and leaves with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.fox.com"] = { profile: "standard", service: "Mapped Fox" };
        });

        assert.equal(getDomainConfig("https://www.fox.com/live/channels")?.service, "Mapped Fox", "precondition: the domain lookup answers the user mapping");
        assert.deepEqual(getSiteAskPages("https://www.fox.com/live/channels"), FOX_ZIP_PAGE, "while the site's ask pages are its builtin row's");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.fox.com");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });
});

describe("isChannelWebsite", () => {

  test("reads a catalog channel's untagged site, and a tagged builtin row that declares channelWebsite, as a channel website", () => {

    const cnn = { url: "https://www.cnn.com/videos/cnn" };
    const usa = { url: "https://www.usanetwork.com/live" };

    assert.equal(getDomainConfig(cnn.url)?.serviceTag, undefined, "precondition: CNN's site row carries no service tag");
    assert.equal(isChannelWebsite(cnn), true, "so CNN's site is a channel website");
    assert.equal(getDomainConfig(usa.url)?.serviceTag, "usa", "precondition: USA Network's row carries a service tag of its own");
    assert.equal(isChannelWebsite(usa), true, "and USA Network's row declares channelWebsite beside it");
  });

  test("reads a subscription service's site as no channel website", () => {

    assert.equal(isChannelWebsite({ url: "https://www.disneyplus.com/browse/live" }), false, "Disney+'s row carries a tag and no channelWebsite");
    assert.equal(isChannelWebsite({ url: "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z" }), false, "and so does Sling's player host");
  });

  test("reads a source on bare sling.com or youtube.com as a channel website, since neither row carries a tag", () => {

    assert.equal(isChannelWebsite({ url: "https://sling.com/" }), true, "bare sling.com carries no tag");
    assert.equal(isChannelWebsite({ url: "https://www.youtube.com/live" }), true, "nor does youtube.com");
    assert.equal(isChannelWebsite({ url: "https://tv.youtube.com/live" }), false, "while YouTube TV's own host carries its tag");
  });

  test("reads a user mapping's tag as a service of its own, and a user mapping with no tag as a channel website", async () => {

    // The mappings land through the user profile store on a data directory of their own, as a user's saved mappings would, and leave with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.mapped-network.test"] = { profile: "standard", service: "Mapped Network", serviceTag: "mappednetwork" };
          data.domains["www.unmapped-network.test"] = { profile: "standard", service: "Unmapped Network" };
        });

        assert.equal(isChannelWebsite({ url: "https://www.mapped-network.test/live" }), false, "a mapping's tag is a service of its own");
        assert.equal(isChannelWebsite({ url: "https://www.unmapped-network.test/live" }), true, "and a mapping with no tag reads as Channel Website");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.mapped-network.test");
          Reflect.deleteProperty(data.domains, "www.unmapped-network.test");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });
});

describe("getCanonicalKey", () => {

  test("strips :predefined suffix to return the base key", () => {

    // The function strips the :predefined suffix first, then looks the base key up in the service-group registry, returning the group's canonical key, or the
    // base key itself when no group is found.
    assert.equal(getCanonicalKey("nbc:predefined"), "nbc");
  });

  test("returns the input unchanged when not in any service group", () => {

    assert.equal(getCanonicalKey("definitely-not-a-real-channel-key"), "definitely-not-a-real-channel-key");
  });
});

describe("isServiceTagEnabled", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];

    // Reset the service list to empty before each case; afterEach restores the same empty baseline.
    setServiceOrder(originalEnabled);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
  });

  test("returns true for any tag when no list is active", () => {

    setServiceOrder([]);
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
  });

  test("returns true for 'direct' even when the service list is set", () => {

    setServiceOrder(["hulu"]);
    assert.equal(isServiceTagEnabled("direct"), true, "direct is always enabled");
  });

  test("returns true for tags in the list and false for others", () => {

    setServiceOrder([ "hulu", "yttv" ]);
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
    assert.equal(isServiceTagEnabled("sling"), false);
  });
});

describe("isAutomaticLoginSwitchOn", () => {

  afterEach(() => {

    CONFIG.channels.automaticLoginServices = [];
  });

  test("answers false for every tag under the default list, so automatic login is off for every service", () => {

    assert.deepEqual(CONFIG.channels.automaticLoginServices, [], "precondition: the default list is empty");
    assert.equal(isAutomaticLoginSwitchOn("hulu"), false);
    assert.equal(isAutomaticLoginSwitchOn("direct"), false, "no tag is on by default, the always-enabled list tag among them");
  });

  test("answers true for exactly the tags the running list names, read at each call", () => {

    CONFIG.channels.automaticLoginServices = [ "cox", "hulu" ];

    assert.equal(isAutomaticLoginSwitchOn("cox"), true);
    assert.equal(isAutomaticLoginSwitchOn("hulu"), true);
    assert.equal(isAutomaticLoginSwitchOn("sling"), false, "a tag the list does not name stays off");

    CONFIG.channels.automaticLoginServices = ["sling"];

    assert.equal(isAutomaticLoginSwitchOn("hulu"), false, "a list the configuration replaced reaches the next call");
    assert.equal(isAutomaticLoginSwitchOn("sling"), true);
  });

  test("reads its own list and never the service list", () => {

    setServiceOrder(["hulu"]);

    try {

      assert.equal(isAutomaticLoginSwitchOn("hulu"), false, "a listed service is not thereby logged in automatically");
    } finally {

      setServiceOrder([]);
    }
  });
});

/* Whether automatic login acts for a service, read over the running configuration's switches and the running service list, so each row turns a switch on in
 * CONFIG and saves a list through setServiceOrder, and the hook after it puts the switches and the list back to their defaults.
 */
describe("isAutomaticLoginInEffect", () => {

  afterEach(() => {

    CONFIG.channels.automaticLoginServices = [];
    setServiceOrder([]);
  });

  test("answers true for a switch on with no list saved, false while a saved list leaves its service out, and true again once the list names it", () => {

    CONFIG.channels.automaticLoginServices = ["hulu"];

    assert.equal(isAutomaticLoginInEffect("hulu"), true, "with no list saved every service counts enabled");

    setServiceOrder(["yttv"]);

    assert.equal(isAutomaticLoginInEffect("hulu"), false, "a saved list leaving Hulu out takes its automatic login out of effect");
    assert.equal(isAutomaticLoginSwitchOn("hulu"), true, "while its switch stays saved on");

    setServiceOrder([ "yttv", "hulu" ]);

    assert.equal(isAutomaticLoginInEffect("hulu"), true, "the list naming Hulu brings it back");
  });

  test("answers false for a switch off whatever the list, and true for Channel Website's switch on whatever the list", () => {

    setServiceOrder(["hulu"]);

    assert.equal(isAutomaticLoginInEffect("hulu"), false, "a listed service whose switch is off");

    setServiceOrder([]);

    assert.equal(isAutomaticLoginInEffect("hulu"), false, "and with no list saved");

    CONFIG.channels.automaticLoginServices = ["direct"];

    assert.equal(isAutomaticLoginInEffect("direct"), true, "Channel Website's switch with no list saved");

    setServiceOrder(["hulu"]);

    assert.equal(isAutomaticLoginInEffect("direct"), true, "and under a saved list that leaves it out, since its tag is always enabled");
  });
});

/* The answers every surface of the automatic login switch reads: whether a service has a switch, and which form its words take. Each reads the sign-in record
 * the tag names, so a record declaring an automatic login route, one declaring the control that opens its TV provider picker and one declaring neither each
 * answer by their own declarations.
 */
describe("offersAutomaticLogin and linksThroughTvProvider", () => {

  // The sign-in records of each kind: those declaring an automatic login route, those declaring a TV provider link control, and those declaring neither.
  const ROUTE_IDS = SIGN_INS.filter(({ route }) => route !== undefined).map(({ id }) => id);
  const TV_PROVIDER_IDS = SIGN_INS.filter(({ tvProviderLink }) => tvProviderLink !== undefined).map(({ id }) => id);
  const NEITHER_IDS = SIGN_INS.filter(({ route, tvProviderLink }) => (route === undefined) && (tvProviderLink === undefined)).map(({ id }) => id);

  test("Channel Website, every record declaring a route and every record declaring a TV provider link have a switch, and no other service has one", () => {

    assert.ok(ROUTE_IDS.includes("hulu") && TV_PROVIDER_IDS.includes("foxone") && NEITHER_IDS.includes("fios"), "precondition: each kind holds a record");
    assert.equal(offersAutomaticLogin("direct"), true, "Channel Website's switch turns on every channel website's TV Everywhere login");
    assert.deepEqual(ROUTE_IDS.filter((id) => !offersAutomaticLogin(id)), [], "every route record has a switch");
    assert.equal(offersAutomaticLogin("foxone"), true, "Fox One, which declares its TV provider link, has a switch");
    assert.deepEqual(NEITHER_IDS.filter((id) => offersAutomaticLogin(id)), [], "a record declaring neither has none");
    assert.equal(offersAutomaticLogin("no-such-service"), false, "nor does a tag no record holds");
  });

  test("Channel Website's and Fox One's switches sign in through a TV provider, and a route record's and a record serving none do not", () => {

    assert.equal(linksThroughTvProvider("direct"), true);
    assert.equal(linksThroughTvProvider("foxone"), true);
    assert.deepEqual(ROUTE_IDS.filter((id) => linksThroughTvProvider(id)), [], "a route record's switch logs back in with the password Chrome saved");
    assert.deepEqual(NEITHER_IDS.filter((id) => linksThroughTvProvider(id)), [], "a record serving no switch takes neither form");
    assert.equal(linksThroughTvProvider("no-such-service"), false);
  });
});

describe("isServiceAnchored", () => {

  afterEach(() => {

    CONFIG.channels.anchoredServices = [];
  });

  test("answers false for every tag under the default list, and true for exactly the tags the running list names, read at each call", () => {

    assert.deepEqual(CONFIG.channels.anchoredServices, [], "precondition: the default list is empty");
    assert.equal(isServiceAnchored("hulu"), false);

    CONFIG.channels.anchoredServices = [ "direct", "hulu" ];

    assert.equal(isServiceAnchored("hulu"), true);
    assert.equal(isServiceAnchored("direct"), true);
    assert.equal(isServiceAnchored("sling"), false, "a tag the list does not name is released");

    CONFIG.channels.anchoredServices = ["sling"];

    assert.equal(isServiceAnchored("hulu"), false, "a new list the configuration holds reaches the next call");
  });
});

describe("placeAnchored", () => {

  // Each row's order is the user's and its ranked items the ones no anchor holds, in the ranking's order, each list its items apart by spaces, and an upper-case item
  // is anchored.
  const ROWS: readonly { readonly name: string; readonly order: string; readonly placed: string; readonly ranked: string }[] = [

    { name: "nothing anchored takes the ranked order whole", order: "a b c d", placed: "d c b a", ranked: "d c b a" },
    { name: "an anchored first item keeps the head", order: "A b c d", placed: "A d c b", ranked: "d c b" },
    { name: "an anchored last item keeps the end", order: "a b c D", placed: "c b a D", ranked: "c b a" },
    { name: "an anchored middle item keeps its place between ranked ones", order: "a B c d", placed: "d B c a", ranked: "d c a" },
    { name: "several anchored items each keep their places", order: "A b C d", placed: "A d C b", ranked: "d b" },
    { name: "every item anchored is the order itself", order: "A B C D", placed: "A B C D", ranked: "" },
    { name: "a place the ranked items run short of keeps its own item", order: "a b c d", placed: "d b c d", ranked: "d" }
  ];

  // A row's list as its items.
  const items = (list: string): string[] => ((list === "") ? [] : list.split(" "));

  for(const { name, order, placed, ranked } of ROWS) {

    test(name, () => {

      assert.equal(placeAnchored(items(order), items(ranked), (item) => (item.toUpperCase() === item)).join(" "), placed);
    });
  }
});

describe("setServiceOrder and setChannelSources", () => {

  let originalEnabled: string[];
  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalEnabled = [];
    originalSelections = getChannelSources();
    setServiceOrder(originalEnabled);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
    setChannelSources(originalSelections);
  });

  test("setServiceOrder defensively copies the input (mutating the caller's array does not leak)", () => {

    const input = [ "hulu", "yttv" ];

    setServiceOrder(input);
    input.push("sling");

    // After the setter, internal state should still hold the original two tags. We exercise via isServiceTagEnabled which reads the same state.
    assert.equal(isServiceTagEnabled("hulu"), true);
    assert.equal(isServiceTagEnabled("yttv"), true);
    assert.equal(isServiceTagEnabled("sling"), false, "post-setter mutation of the input did not leak");
  });

  test("setChannelSources replaces the cache contents wholesale", () => {

    setChannelSources({ abc: { first: ["abc-hulu"] }, nbc: { first: ["nbc-hulu"] } });
    assert.deepEqual(getChannelSources(), { abc: { first: ["abc-hulu"] }, nbc: { first: ["nbc-hulu"] } });

    setChannelSources({});
    assert.deepEqual(getChannelSources(), {});
  });
});

describe("isChannelAvailableByService", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];
    setServiceOrder(originalEnabled);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
  });

  test("returns true for any channel when no list is active", () => {

    setServiceOrder([]);
    assert.equal(isChannelAvailableByService("any-key"), true);
  });
});

describe("getAllServiceTags", () => {

  test("includes the 'direct' channel-website tag at the front", () => {

    const first = firstOf(getAllServiceTags(), "service tag");

    assert.equal(first.tag, "direct");
    assert.equal(first.displayName, "Channel Website");
  });

  test("counts a service only a channel's original holds, so a list can name it", () => {

    // Every catalog channel on HBO Max moves to a URL elsewhere, which leaves the service to their :predefined entries alone.
    const overrides = Object.fromEntries(Object.entries(PREDEFINED_CHANNELS).filter(([key]) => getServiceTagForChannel(key) === "hbomax")
      .map(([ key, channel ]) => [ key, { ...channel, url: "https://example.test/" + key } ]));

    buildServiceGroups({ ...PREDEFINED_CHANNELS, ...overrides });

    const holders = Object.keys(overrides).flatMap((key) => getServiceGroup(key)?.variants ?? []).filter((entry) => entry.tag === "hbomax");

    assert.ok(holders.length > 0, "precondition: the originals hold the service");
    assert.ok(holders.every((entry) => hasPredefinedSuffix(entry.key)), "precondition: only the originals do");
    assert.equal(getAllServiceTags().some((entry) => entry.tag === "hbomax"), true);

    buildServiceGroups({});
  });

  test("returns each tag with displayName and tag fields populated", () => {

    const tags = getAllServiceTags();

    for(const entry of tags) {

      assert.ok(typeof entry.tag === "string", "tag is a string");
      assert.ok(typeof entry.displayName === "string", "displayName is a string");
    }
  });
});

describe("getSourceDomain", () => {

  test("returns extracted domain from the channel's URL when key is in PREDEFINED_CHANNELS", () => {

    const result = getSourceDomain("nbc");

    // nbc canonical url -> extractDomain
    const nbc = PREDEFINED_CHANNELS["nbc"];

    assert.ok(nbc, "nbc predefined exists");
    assert.equal(result.length > 0, true, "the source's domain is non-empty for known channel");
  });

  test("returns empty string for an unknown channel key", () => {

    assert.equal(getSourceDomain("definitely-not-a-real-channel"), "");
  });
});

describe("resolveSourceIcon", () => {

  test("draws a channel's own website from its channel's domain and the icon that site's row declares", () => {

    // The abc key is ABC's own website, a source whose service, Channel Website, carries no domain or icon of its own.
    const domain = getSourceDomain("abc");
    const iconUrl = DOMAIN_CONFIG["abc.com"]?.iconUrl;

    assert.equal(domain, "abc.com", "precondition: the abc key is ABC's own website");
    assert.ok(iconUrl, "precondition: ABC's site row declares an icon");
    assert.deepEqual(resolveSourceIcon("abc", {}), { domain, iconUrl }, "a service carrying neither takes the channel's domain and its site's icon");
    assert.deepEqual(resolveSourceIcon("abc"), { domain, iconUrl }, "and so does a source whose service the list does not carry");
  });

  test("keeps the domain and icon a service carries, and reads the site's icon only where the service carries none", () => {

    assert.deepEqual(resolveSourceIcon("abc", { domain: "service.example", iconUrl: "https://service.example/icon.png" }),
      { domain: "service.example", iconUrl: "https://service.example/icon.png" }, "a service's own domain and icon win");
    assert.deepEqual(resolveSourceIcon("abc", { domain: "service.example" }), { domain: "service.example", iconUrl: DOMAIN_CONFIG["abc.com"]?.iconUrl },
      "a service with no icon of its own takes the source site's");
  });

  test("answers an empty domain and no icon for a key no channel holds", () => {

    assert.deepEqual(resolveSourceIcon("definitely-not-a-real-channel"), { domain: "", iconUrl: undefined });
  });
});

describe("resolveSignInSubject", () => {

  /* Each input is a full URL, because the resolver reads an address as every read of the builtin rows reads one. The expectations are the builtin tables'
   * answers: a row declaring a record, or whose service tag names one, answers that record, any other row answers the site, and an address no row matches
   * answers the record whose domain is its registrable domain, else that site.
   */
  test("answers each address by the builtin row it matches, else by the record holding its registrable domain, else as its site", () => {

    const cases: readonly { readonly host: string; readonly subject: SignInSubject; readonly why: string }[] = [

      { host: "tv.youtube.com", subject: { id: "yttv", kind: "signIn" }, why: "its host row's tag names YouTube TV's record" },
      { host: "www.youtube.com", subject: { domain: "youtube.com", kind: "site" }, why: "the youtube.com row carries no tag, so YouTube's site is its own" },
      { host: "watch.sling.com", subject: { id: "sling", kind: "signIn" }, why: "its host row's tag names Sling's record" },
      { host: "www.sling.com", subject: { id: "sling", kind: "signIn" }, why: "the untagged sling.com row declares Sling's record" },
      { host: "tv.verizon.com", subject: { id: "fios", kind: "signIn" }, why: "its host row's tag names Fios's record" },
      { host: "secure.verizon.com", subject: { id: "fios", kind: "signIn" }, why: "no row matches it, and Fios's record holds verizon.com" },
      { host: "www.fox.com", subject: { id: "foxone", kind: "signIn" }, why: "the fox.com row's tag names Fox One's record" },
      { host: "www.usanetwork.com", subject: { domain: "usanetwork.com", kind: "site" }, why: "the usanetwork.com row's tag names no record" },
      { host: "accounts.google.com", subject: { domain: "google.com", kind: "site" }, why: "no row matches it and no record holds google.com" },
      { host: "www.disneyplus.com", subject: { id: "disneyplus", kind: "signIn" }, why: "the disneyplus.com row's tag names a row's record" },
      { host: "localhost", subject: { domain: "localhost", kind: "site" }, why: "a dotless host is a site of its own" },
      { host: "10.0.1.50", subject: { domain: "10.0.1.50", kind: "site" }, why: "an address literal is a site of its own" }
    ];

    for(const { host, subject, why } of cases) {

      assert.deepEqual(resolveSignInSubject("https://" + host + "/"), subject, host + ": " + why);
    }
  });

  test("answers each sign-in record's start page that record, a folder's and a row's alike", () => {

    for(const signIn of SIGN_INS) {

      assert.deepEqual(resolveSignInSubject(signIn.startPage), { id: signIn.id, kind: "signIn" }, signIn.name + "'s start page " + signIn.startPage +
        " belongs to its record");
    }
  });

  test("answers every catalog channel's URL the record holding its registrable domain, else that site", () => {

    const channels = Object.entries(PREDEFINED_CHANNELS);

    assert.ok(channels.length > 0, "precondition: the catalog holds predefined channels");

    for(const [ key, { url } ] of channels) {

      assert.ok(url, "precondition: " + key + " carries a URL");

      const domain = extractDomain(url);
      const signIn = getSignInForDomain(domain);

      assert.deepEqual(resolveSignInSubject(url), signIn ? { id: signIn.id, kind: "signIn" } : { domain, kind: "site" },
        key + " answers the record holding " + domain + ", else that site");
    }
  });

  test("reads an address that does not parse as written: the record whose domain is that text, else the site it names", () => {

    assert.equal(URL.canParse("hulu.com"), false, "precondition: a bare domain does not parse as an address");
    assert.equal(URL.canParse("www.hulu.com"), false, "precondition: nor does a bare host under it");
    assert.deepEqual(resolveSignInSubject("hulu.com"), { id: "hulu", kind: "signIn" }, "hulu.com as written is Hulu's domain, so it answers Hulu's record");
    assert.deepEqual(resolveSignInSubject("www.hulu.com"), { domain: "www.hulu.com", kind: "site" },
      "www.hulu.com as written is no record's domain, so it is the site it names, unshortened");
  });

  test("reads the builtin tables alone, so a user mapping re-tagging a record's domain or a host under it moves no address off its subject", async () => {

    // The mappings land through the user profile store on a data directory of their own, as a user's saved mappings would, and leave with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["hulu.com"] = { profile: "standard", service: "My Hulu", serviceTag: "myhulu" };
          data.domains["www.hulu.com"] = { profile: "standard", service: "My Hulu", serviceTag: "myhulu" };
          data.domains["youtube.com"] = { profile: "standard", service: "My YouTube", serviceTag: "yttv" };
        });

        assert.equal(getDomainConfig("https://hulu.com/")?.serviceTag, "myhulu", "precondition: the domain lookup answers the re-tag of Hulu's domain");
        assert.equal(getDomainConfig("https://www.hulu.com/")?.serviceTag, "myhulu", "precondition: and the re-tag of a host under it");
        assert.equal(getDomainConfig("https://www.youtube.com/")?.serviceTag, "yttv", "precondition: and the re-tag of youtube.com as YouTube TV");
        assert.deepEqual(resolveSignInSubject("https://hulu.com/"), { id: "hulu", kind: "signIn" }, "hulu.com stays on Hulu's record");
        assert.deepEqual(resolveSignInSubject("https://www.hulu.com/"), { id: "hulu", kind: "signIn" }, "and so does www.hulu.com");
        assert.deepEqual(resolveSignInSubject("https://www.youtube.com/"), { domain: "youtube.com", kind: "site" }, "while www.youtube.com stays its own site");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "hulu.com");
          Reflect.deleteProperty(data.domains, "www.hulu.com");
          Reflect.deleteProperty(data.domains, "youtube.com");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });

  test("leaves a user's own service on its site, even one the user's mapping tags as a record's service", async () => {

    // The mapping lands through the user profile store on a data directory of its own, as a user's saved mapping would, and leaves with the row.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await mutateProfiles((data) => {

          data.domains["www.example-tv.test"] = { profile: "standard", service: "Example TV", serviceTag: "hulu" };
        });

        assert.equal(resolveServiceTag({ url: "https://www.example-tv.test/" }), "hulu", "precondition: the service tag reads the user's mapping first");
        assert.deepEqual(resolveSignInSubject("https://www.example-tv.test/"), { domain: "example-tv.test", kind: "site" }, "while the subject is the user's own site");
      } finally {

        await mutateProfiles((data) => {

          Reflect.deleteProperty(data.domains, "www.example-tv.test");
        });
        initializeDataDir(os.tmpdir());
      }
    });
  });

  test("answers one frozen value for a record, whether a row's id or the domain finds it", () => {

    assert.equal(DOMAIN_CONFIG["tv.verizon.com"]?.serviceTag, "fios", "precondition: the tv.verizon.com row's tag names Fios's record");
    assert.equal([ "secure.verizon.com", "verizon.com" ].some((key) => Object.hasOwn(DOMAIN_CONFIG, key)), false,
      "precondition: and no row matches secure.verizon.com, so its record is found by its domain");

    const byRow = resolveSignInSubject("https://tv.verizon.com/");
    const byDomain = resolveSignInSubject("https://secure.verizon.com/");

    assert.equal(byRow, byDomain, "each address answers the one value Fios's record keeps");
    assert.deepEqual(byRow, { id: "fios", kind: "signIn" }, "which names Fios's record");
    assert.equal(Object.isFrozen(byRow), true, "and which no reader can change");
  });

  test("getSourceSignInSubject answers the subject of the URL a source's key resolves to, and null for a key no channel holds", () => {

    assert.deepEqual(getSourceSignInSubject("abc-hulu"), { id: "hulu", kind: "signIn" }, "a source on Hulu belongs to Hulu's record");
    assert.deepEqual(getSourceSignInSubject("nbc"), { domain: "nbc.com", kind: "site" }, "a source on a channel website is that site");
    assert.equal(getSourceSignInSubject("definitely-not-a-real-channel"), null, "a key no channel holds has no subject");
  });

  test("sameSignInSubject holds two subjects the same only for one record's id or one site's domain", () => {

    assert.equal(sameSignInSubject({ id: "hulu", kind: "signIn" }, { id: "hulu", kind: "signIn" }), true, "one record");
    assert.equal(sameSignInSubject({ id: "hulu", kind: "signIn" }, { id: "yttv", kind: "signIn" }), false, "two records");
    assert.equal(sameSignInSubject({ domain: "nbc.com", kind: "site" }, { domain: "nbc.com", kind: "site" }), true, "one site");
    assert.equal(sameSignInSubject({ domain: "nbc.com", kind: "site" }, { domain: "cbs.com", kind: "site" }), false, "two sites");
    assert.equal(sameSignInSubject({ id: "localhost", kind: "signIn" }, { domain: "localhost", kind: "site" }), false, "a record and a site sharing a string");
    assert.equal(sameSignInSubject({ domain: "localhost", kind: "site" }, { id: "localhost", kind: "signIn" }), false, "either way round");
  });
});

describe("resolvePredefinedVariant", () => {

  test("returns the predefined variant resolved against its canonical (identity inherited)", () => {

    // abc-hulu is a predefined variant of abc; the resolver should layer abc's identity onto the variant's binding fields.
    const result = resolvePredefinedVariant("abc-hulu");

    assert.ok(result, "abc-hulu resolves");
    assert.equal(result.canonicalKey, "abc");
    assert.equal(result.name, "ABC", "identity comes from canonical");
  });

  test("returns the canonical itself for a canonical key (no variant inheritance needed)", () => {

    const result = resolvePredefinedVariant("abc");

    assert.ok(result, "resolvePredefinedVariant should return the canonical for a canonical key");
    assert.equal(result.name, "ABC");
  });

  test("returns undefined for an unknown key", () => {

    assert.equal(resolvePredefinedVariant("not-a-real-key-xyz"), undefined);
  });
});

describe("findPredefinedByDomain", () => {

  /* The reverse index is built by buildServiceGroups; route-handler tests transitively populate it via initializePersistence. We test the map-miss fallback
   * (an unparseable or unknown domain yielding an empty array) directly since that path doesn't depend on index content.
   */

  test("returns an empty array when the URL cannot be parsed (extractDomain throws)", () => {

    /* extractDomain returns the unparseable string unchanged when new URL() fails, so the reverse-index lookup misses and the ?? [] fallback yields the empty
     * array. The outer try/catch here is defensive and unreachable given extractDomain's own internal catch. This keeps the inline-hint feature from crashing
     * the form on malformed input.
     */
    const result = findPredefinedByDomain("\x00\x01\x02 not a url");

    assert.deepEqual(result, [], "unparseable URL falls through to empty array");
  });

  test("returns an empty array for a domain not present in the index", () => {

    /* Even with a parseable URL, an unknown domain yields []. Both this case and the unparseable-input case above reach the empty array through the same
     * map-miss path: the reverse-index lookup misses and the ?? [] fallback returns the empty array.
     */
    const result = findPredefinedByDomain("https://definitely-not-a-real-tv-domain-x9z2.example/");

    assert.deepEqual(result, []);
  });
});

describe("getServiceDisplayName: extended branch coverage", () => {

  /* The function checks the builtin DOMAIN_CONFIG (full hostname first, then concise domain) before falling through to getDomainConfig (which includes user
   * domain mappings). The test in the upstream describe block covers full-hostname and concise hits; here we add the user-domain fallthrough path. Without
   * runtime initialization of user domain mappings, the user-domain branch yields the same path as no-config (returns concise domain).
   */

  test("returns the concise domain when getDomainConfig returns no service for the URL (last-resort fallthrough)", () => {

    /* No DOMAIN_CONFIG entry, no user domain mapping -> the function falls through to extractDomain at the bottom. We use a synthetic domain that we know is
     * not present in either map.
     */
    assert.equal(getServiceDisplayName("https://example.test/"), "example.test");
  });
});

describe("getChannelServiceLabel", () => {

  /* The label dispatcher checks fields in order: explicit `service` field on the channel, channel.profile resolved via user domain mappings, then URL-based
   * builtin display name. We test the explicit field and the URL fallback; the user-profile branch requires runtime user domain state (transitively covered
   * by the channels/services HTTP route tests).
   */

  test("returns the explicit `service` field when set (highest precedence)", () => {

    const channel = makeChannel({ service: "Custom Label", url: "https://www.hulu.com/" });

    assert.equal(getChannelServiceLabel(channel), "Custom Label");
  });

  test("falls back to URL-based display name when no service or profile is set", () => {

    /* With no explicit service field and no profile, the function delegates to getServiceDisplayName via the URL.
     */
    const channel = makeChannel({ url: "https://www.hulu.com/" });

    assert.equal(getChannelServiceLabel(channel), "Hulu", "URL resolves to the builtin service name");
  });

  test("returns the concise domain when URL resolves to no known service", () => {

    /* No service, no profile, unknown URL -> falls through to extractDomain via getServiceDisplayName.
     */
    const channel = makeChannel({ url: "https://example.test/" });

    assert.equal(getChannelServiceLabel(channel), "example.test");
  });
});

describe("isSameService", () => {

  test("two URLs read their domains' service, whichever path each carries", () => {

    assert.equal(isSameService({ url: "https://www.hulu.com/live" }, { url: "https://www.hulu.com/watch/abc" }), true);
    assert.equal(isSameService({ url: "https://www.hulu.com/live" }, { url: "https://tv.youtube.com/live" }), false);
  });

  test("two domains with no service tag both read as a channel's own website", () => {

    assert.equal(isSameService({ url: "https://example.test/one" }, { url: "https://example.org/two" }), true);
  });

  test("a profile no user domain maps to a service leaves the URL's domain to answer", () => {

    assert.equal(isSameService({ profile: "standard", url: "https://www.hulu.com/live" }, { url: "https://www.hulu.com/live" }), true);
  });
});

describe("isServiceVariant", () => {

  /* The predicate consults the runtime serviceGroups map. Without a buildServiceGroups call seeding state, the map is empty and every key returns false. We
   * exercise both a true case (post-seeding) and a false case.
   */

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("returns false for a key not in any service group", () => {

    setChannelSources({});
    buildServiceGroups({});

    assert.equal(isServiceVariant("nonexistent-key"), false);
  });

  test("returns true for a non-canonical variant key after buildServiceGroups runs", () => {

    /* Build a synthetic group with a canonical and a variant; the variant key should be flagged as a variant (group.canonicalKey !== key).
     */
    const channels: ResolvedChannelMap = {

      mychannel: makeChannel({ name: "Mine", url: "https://example.com/" }),
      "mychannel-variant": makeChannel({ canonicalKey: "mychannel", url: "https://other.example.com/" })
    };

    buildServiceGroups(channels);

    assert.equal(isServiceVariant("mychannel-variant"), true, "variant key returns true");
    assert.equal(isServiceVariant("mychannel"), false, "canonical key returns false");
  });
});

describe("getServiceOrder: defensive copy", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = [];
    setServiceOrder(originalEnabled);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
  });

  test("defaultServiceOrder puts Channel Website first, the known tags in display order and a tag no store knows last, and keeps an empty list empty", () => {

    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      const knownOrder = getAllServiceTags().map((tag) => tag.tag).filter((tag) => [ "direct", "hulu", "yttv" ].includes(tag));

      assert.deepEqual(knownOrder, [ "direct", "hulu", "yttv" ], "precondition: the display order these rows expect");
      assert.deepEqual(defaultServiceOrder([ "yttv", "hulu" ]), [ "direct", "hulu", "yttv" ], "Channel Website comes first though the list leaves it out");
      assert.deepEqual(defaultServiceOrder([ "unknown-tag-f", "yttv", "direct", "unknown-tag-a" ]), [ "direct", "yttv", "unknown-tag-f", "unknown-tag-a" ],
        "tags no store knows follow, in the list's order");
      assert.deepEqual(defaultServiceOrder([]), [], "a list the user has not chosen stays empty");
    } finally {

      buildServiceGroups({});
    }
  });

  test("mutating the returned array does not leak into module state", () => {

    /* The accessor returns [...serviceOrder]. Tests assert the spread - if a future refactor removed it, mutations on the returned array would leak into the
     * module-level state and corrupt what later reads of the list answer.
     */
    setServiceOrder([ "hulu", "yttv" ]);

    const snapshot1 = getServiceOrder();

    snapshot1.push("MUTATED");

    const snapshot2 = getServiceOrder();

    assert.deepEqual(snapshot2.toSorted(), [ "hulu", "yttv" ].toSorted(), "second read does not include the mutation");
  });
});

/* The running list is the services module's cache and the persisted list is CONFIG.channels.serviceOrder. Each row starts from the defaults, CONFIG
 * re-initialized from an empty in-memory store and the running list emptied, so no row inherits a list another row left.
 */
describe("the running list and the persisted list", () => {

  // An empty configuration file held in memory. Initializing from it resets CONFIG, the persisted list among it, to the defaults, and it writes nothing anywhere:
  // the store only seeds the initialization and no row saves through it, so a write runs its callback on an empty object it keeps nothing of, and then its
  // follow-up.
  const emptyStore: ConfigStore = {

    mutateConfigThen: async (fn) => fn({})(),
    readConfig: async () => ({ config: {}, parseError: false, readError: false })
  };

  beforeEach(async () => {

    await initializeConfiguration(undefined, emptyStore);
    setServiceOrder([]);
  });

  /**
   * Runs a row in a data directory of its own, so the writer's process write reaches a real file store, and points the data directory back at os.tmpdir(), a
   * directory that exists, once the row ends and its directory is removed, as the settings route rows leave it.
   * @param row - The row's body.
   */
  async function inDataDir(row: () => Promise<void>): Promise<void> {

    await withTempDir(async (dir) => {

      initializeDataDir(dir);

      try {

        await row();
      } finally {

        initializeDataDir(os.tmpdir());
      }
    });
  }

  test("setServiceOrder sets the running list and leaves the persisted list in CONFIG untouched", () => {

    CONFIG.channels.serviceOrder = [ "hulu", "sling" ];
    setServiceOrder(["yttv"]);

    assert.deepEqual(getServiceOrder(), ["yttv"], "the running list is the list the setter was handed");
    assert.deepEqual(CONFIG.channels.serviceOrder, [ "hulu", "sling" ], "the persisted list is not the setter's to write");
  });

  test("applyServiceOrder keeps the known tags in their order, warns once naming the ignored ones, and leaves the persisted list untouched", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const persisted = [ "sling", "unknown-tag-a", "hulu", "unknown-tag-b" ];

    CONFIG.channels.serviceOrder = [...persisted];
    applyServiceOrder(CONFIG.channels.serviceOrder);

    assert.deepEqual(getServiceOrder(), [ "sling", "hulu" ], "the running list is the known tags in their persisted order");
    assert.equal(warn.mock.callCount(), 1, "one warning");
    assert.equal(warn.mock.calls[0]?.arguments[1], "unknown-tag-a, unknown-tag-b", "the warning names every ignored tag");
    assert.deepEqual(CONFIG.channels.serviceOrder, persisted, "the persisted list keeps the user's tags");
  });

  test("applyServiceOrder turns an all-unknown list into no list, and an empty list into no list without a warning", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    setServiceOrder(["hulu"]);
    applyServiceOrder(["unknown-tag-c"]);

    assert.deepEqual(getServiceOrder(), [], "nothing known is left, so no list runs");
    assert.equal(warn.mock.callCount(), 1, "precondition: the unknown tag was named");

    setServiceOrder(["hulu"]);
    applyServiceOrder([]);

    assert.deepEqual(getServiceOrder(), [], "an empty list replaces the running list with none");
    assert.equal(warn.mock.callCount(), 1, "an empty list ignores nothing, so it adds no warning");
  });

  test("mutateServiceOrder writes the list through one process write, so the file, the persisted list in CONFIG and the running list all hold it",
    async () => {

      await inDataDir(async () => {

        await mutateServiceOrder([ "hulu", "yttv" ]);

        assert.deepEqual((await readConfig()).config.channels?.serviceOrder, [ "hulu", "yttv" ], "the file holds the list");
        assert.deepEqual(CONFIG.channels.serviceOrder, [ "hulu", "yttv" ], "the persisted list in CONFIG holds it too");
        assert.deepEqual(getServiceOrder(), [ "hulu", "yttv" ], "the handler the write dispatched made it the running list");
      });
    });

  test("mutateServiceOrder of a list holding an unknown tag writes the list as given and runs only the known tags, with one warning naming the unknown one",
    async (t) => {

      await inDataDir(async () => {

        const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

        await mutateServiceOrder([ "hulu", "unknown-tag-d" ]);

        assert.deepEqual((await readConfig()).config.channels?.serviceOrder, [ "hulu", "unknown-tag-d" ], "the file keeps the list as given");
        assert.deepEqual(getServiceOrder(), ["hulu"], "the running list holds the known tags alone");
        assert.equal(warn.mock.callCount(), 1, "one warning");
        assert.equal(warn.mock.calls[0]?.arguments[1], "unknown-tag-d", "the warning names the unknown tag");
      });
    });

  test("mutateServiceOrder of a list equal to the persisted one makes it the running list when the running list is narrower", async () => {

    // The write dispatches the list's handler whatever CONFIG held before, so a running list left narrower than the persisted list is re-derived from the list
    // even though the write changes nothing CONFIG holds.
    await inDataDir(async () => {

      await mutateServiceOrder([ "hulu", "yttv" ]);
      setServiceOrder(["hulu"]);

      assert.deepEqual(CONFIG.channels.serviceOrder, [ "hulu", "yttv" ], "precondition: the persisted list is the one the call below writes");

      await mutateServiceOrder([ "hulu", "yttv" ]);

      assert.deepEqual(getServiceOrder(), [ "hulu", "yttv" ], "the running list is the persisted list again");
    });
  });

  test("mutateServiceAnchor adds or drops its one tag in the stored list, so each save keeps the others' and the file and CONFIG hold the list", async () => {

    await inDataDir(async () => {

      await mutateServiceAnchor("hulu", true);
      await mutateServiceAnchor("yttv", true);
      await mutateServiceAnchor("yttv", true);

      assert.deepEqual((await readConfig()).config.channels?.anchoredServices, [ "hulu", "yttv" ], "the file holds each tag once");
      assert.deepEqual(CONFIG.channels.anchoredServices, [ "hulu", "yttv" ], "CONFIG holds the list");
      assert.equal(isServiceAnchored("yttv"), true);

      await mutateServiceAnchor("hulu", false);

      assert.deepEqual((await readConfig()).config.channels?.anchoredServices, ["yttv"], "a release drops its tag alone");

      await mutateServiceAnchor("yttv", false);

      assert.deepEqual(CONFIG.channels.anchoredServices, [], "the last release leaves no service anchored");
    });
  });

  /* The automatic login list's writer and its observer port. The slot holds one observer for the process, so each row sets its own recorder and the hook after
   * it clears the slot with a no-op, leaving no recorder for the rows that follow to feed.
   */
  describe("mutateAutomaticLoginService", () => {

    afterEach(() => {

      setAutomaticLoginListObserver(() => { /* No observer between rows. */ });
    });

    test("adds its one tag at the list's end or drops it, so the file and CONFIG hold the list and saves in quick succession each keep the others'", async () => {

      await inDataDir(async () => {

        await mutateAutomaticLoginService("hulu", true);
        await Promise.all([ mutateAutomaticLoginService("direct", true), mutateAutomaticLoginService("foxone", true) ]);

        assert.deepEqual((await readConfig()).config.channels?.automaticLoginServices, [ "hulu", "direct", "foxone" ], "the file holds each tag at the end it joined");
        assert.deepEqual(CONFIG.channels.automaticLoginServices, [ "hulu", "direct", "foxone" ], "CONFIG holds the list");
        assert.equal(isAutomaticLoginSwitchOn("foxone"), true);

        await mutateAutomaticLoginService("direct", true);

        assert.deepEqual(CONFIG.channels.automaticLoginServices, [ "hulu", "foxone", "direct" ], "a tag turned on again moves to the end, held once");

        await Promise.all([ mutateAutomaticLoginService("hulu", false), mutateAutomaticLoginService("foxone", false) ]);

        assert.deepEqual((await readConfig()).config.channels?.automaticLoginServices, ["direct"], "each save dropped its own tag alone");
        assert.deepEqual(CONFIG.channels.automaticLoginServices, ["direct"]);
      });
    });

    test("tells the list's observer once per write, after CONFIG holds the list and not before", async () => {

      const heard: boolean[] = [];

      setAutomaticLoginListObserver(() => { heard.push(isAutomaticLoginSwitchOn("hulu")); });

      await inDataDir(async () => {

        await mutateAutomaticLoginService("hulu", true);

        assert.deepEqual(heard, [true], "the observer read the switch on");

        await mutateAutomaticLoginService("hulu", false);
      });

      assert.deepEqual(heard, [ true, false ], "one call per write, each reading the list the write landed");
    });

    test("tells the list's observer when the file refuses the write, CONFIG holding the list all the same", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* The store's refusal warning is not under test here. */ });
      const heard: boolean[] = [];

      setAutomaticLoginListObserver(() => { heard.push(isAutomaticLoginSwitchOn("hulu")); });

      await inDataDir(async () => {

        // A directory standing where the configuration file belongs fails the store's read, so the write applies to the running configuration alone.
        await rm(join(getDataDir(), "config.json"), { force: true });
        await mkdir(join(getDataDir(), "config.json"));

        const { persisted } = await mutateAutomaticLoginService("hulu", true);

        assert.equal(persisted, false, "precondition: the store refused the write");
      });

      assert.ok(warn.mock.callCount() > 0, "precondition: the refusal warned");
      assert.deepEqual(heard, [true], "the observer heard the write and read the list CONFIG holds");
    });

    test("a throwing observer is logged at warn and fails nothing, so the write stands", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      setAutomaticLoginListObserver(() => {

        throw new Error("observer fault");
      });

      await inDataDir(async () => {

        const { persisted } = await mutateAutomaticLoginService("hulu", true);

        assert.equal(persisted, true, "the write landed");
      });

      assert.equal(warn.mock.callCount(), 1, "one warning");
      assert.equal(warn.mock.calls[0]?.arguments[0], "The %s observer failed: %s.");
      assert.equal(warn.mock.calls[0].arguments[1], "automatic login list", "the warning names the observer");
      assert.match(String(warn.mock.calls[0].arguments[2]), /observer fault/, "the warning carries the observer's error");
      assert.deepEqual(CONFIG.channels.automaticLoginServices, ["hulu"], "CONFIG holds the list");
    });
  });

  /* The service list's observer port. The slot holds one observer for the process, so each row below sets its own recorder and the hook after it puts a no-op
   * back, leaving no recorder for the rows that follow to feed.
   */
  describe("the service list's observer", () => {

    let changes: { added: string[]; removed: string[] }[] = [];

    beforeEach(() => {

      changes = [];
      setServiceOrderObserver((change: ServiceOrderChange): void => {

        changes.push({ added: Array.from(change.added).toSorted(), removed: Array.from(change.removed).toSorted() });
      });
    });

    afterEach(() => {

      setServiceOrderObserver(() => { /* No observer between rows. */ });
    });

    test("hears each change to the running list with the tags it gained and lost", async () => {

      await inDataDir(async () => {

        await mutateServiceOrder([ "hulu", "yttv" ]);
        await mutateServiceOrder([ "sling", "yttv" ]);
      });

      assert.deepEqual(changes, [ { added: [ "hulu", "yttv" ], removed: [] }, { added: ["sling"], removed: ["hulu"] } ]);
    });

    test("is not called for a write that leaves the running list as it was", async (t) => {

      t.mock.method(LOG, "warn", () => { /* The unknown tag's warning is not under test here. */ });

      await inDataDir(async () => {

        await mutateServiceOrder(["hulu"]);
        await mutateServiceOrder(["hulu"]);

        // An unknown tag never reaches the running list, so a list that adds only one changes nothing a consumer reads.
        await mutateServiceOrder([ "hulu", "unknown-tag-e" ]);
      });

      assert.deepEqual(changes, [{ added: ["hulu"], removed: [] }], "only the first write changed the running list");
    });

    test("is not called for a reorder of a chosen list, and a first write from the empty list reports every tag it lists as added", async () => {

      await inDataDir(async () => {

        await mutateServiceOrder([ "hulu", "yttv" ]);
        await mutateServiceOrder([ "yttv", "hulu" ]);
      });

      assert.deepEqual(changes, [{ added: [ "hulu", "yttv" ], removed: [] }], "only the first write changes the list's membership");
      assert.deepEqual(getServiceOrder(), [ "yttv", "hulu" ], "the reorder still moved the running list");
    });

    test("the composition root wires the observer after the channels load, so the upgrade boot's order write requests no patch", async () => {

      // The upgrade boot writes the list through its handler, which notifies a wired observer, so only this order keeps that write from requesting a guide read.
      const app = await readFile(new URL("../../app.ts", import.meta.url), "utf8");
      const loaded = app.indexOf("await initializeUserChannels();");
      const wired = app.indexOf("setServiceOrderObserver(");

      assert.ok((loaded >= 0) && (wired >= 0), "precondition: the composition root holds each call");
      assert.ok(loaded < wired, "the observer is wired once the boot's write has landed");
    });

    test("is not called by applyServiceOrder, an ordinary boot's call", () => {

      applyServiceOrder(["hulu"]);

      assert.deepEqual(getServiceOrder(), ["hulu"], "precondition: the boot's call set the running list");
      assert.deepEqual(changes, [], "the boot sets the list without notifying the observer");
    });

    test("a throwing observer is logged at warn, and the handler refuses nothing, so the write commits", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

      setServiceOrderObserver(() => {

        throw new Error("observer fault");
      });

      await inDataDir(async () => {

        await mutateServiceOrder(["hulu"]);
      });

      assert.equal(warn.mock.callCount(), 1, "one warning, and no handler refusal");
      assert.equal(warn.mock.calls[0]?.arguments[0], "The %s observer failed: %s.");
      assert.equal(warn.mock.calls[0].arguments[1], "service list", "the warning names the observer");
      assert.match(String(warn.mock.calls[0].arguments[2]), /observer fault/, "the warning carries the observer's error");
      assert.deepEqual(CONFIG.channels.serviceOrder, ["hulu"], "the dispatch committed the list, so the handler answered no rejection");
      assert.deepEqual(getServiceOrder(), ["hulu"], "the running list holds the list");
    });
  });
});

describe("getServiceTagForChannel: missing-channel fallback", () => {

  /* getServiceTagForChannel reads the tag of the key's source facts: the facts the last group build filed under the key, or, for a key the table lacks, the
   * facts derived for the channel resolveLookupChannel resolves (getResolvedChannel, then PREDEFINED_CHANNELS). When the key resolves to no channel in the
   * resolved map or the catalog, the function does NOT throw - it returns the "direct" sentinel. We assert that fallback here: rebuild the groups from an empty
   * channel map so channelsRef is empty and the table holds nothing, then assert an obviously-unknown key yields "direct".
   */

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("returns 'direct' (does not throw) for a key absent from both channelsRef and PREDEFINED_CHANNELS", () => {

    // Reset selections and rebuild groups from an empty map so the unknown key cannot resolve via a group or via channelsRef.
    setChannelSources({});
    buildServiceGroups({});

    // The key is not in PREDEFINED_CHANNELS, so the lookup misses in the resolved map and in the catalog, and the facts derived for a key that resolves to no
    // channel carry the sentinel.
    assert.equal(PREDEFINED_CHANNELS["definitely-not-a-real-channel-key-q7z"], undefined, "guard: the probe key is genuinely unknown");
    assert.equal(getServiceTagForChannel("definitely-not-a-real-channel-key-q7z"), "direct");
  });
});

describe("the :predefined entry of a user override group", () => {

  /* A user override of a predefined canonical on a URL outside the group's known domains builds a group that lists the custom canonical first, its :predefined
   * entry second, and the sorted variants after them, each entry carrying the tag buildServiceGroups computed for it. The amcthrillers fixture gives every
   * entry a tag of its own: the predefined canonical is the sling service, the override points at hulu.com, and the variant is yttv. A lookup that reads the
   * wrong entry therefore returns a tag the row can see.
   */

  let originalEnabled: string[];
  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalEnabled = getServiceOrder();
    originalSelections = getChannelSources();

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    const channels: ResolvedChannelMap = {

      amcthrillers: makeChannel({ ...predefined, url: "https://www.hulu.com/live" }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    };

    setServiceOrder([]);
    setChannelSources({});
    buildServiceGroups(channels);

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ],
      "precondition: the custom canonical precedes the :predefined entry, and every entry carries its own tag");
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
    setChannelSources(originalSelections);
  });

  test("getServiceTagForChannel returns the :predefined entry's own tag for a :predefined key", () => {

    assert.equal(getServiceTagForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling");
    assert.equal(getServiceTagForChannel("amcthrillers"), "hulu", "the canonical key reads the custom URL's tag");
  });

  test("getChannelServiceTags holds the :predefined entry's tag, because the original counts as a source", () => {

    assert.deepEqual(getChannelServiceTags("amcthrillers"), [ "hulu", "sling", "yttv" ]);
  });

  test("hasAlternativeService reads the group's entries, whatever the channel's selection names", () => {

    setChannelSources({ amcthrillers: { first: ["amcthrillers" + PREDEFINED_SUFFIX] } });

    assert.equal(hasAlternativeService("amcthrillers", "hulu"), true, "the original and the variant are on other services");
    assert.equal(hasAlternativeService("amcthrillers", "sling"), true, "the custom canonical and the variant are on other services");
  });

  test("hasAlternativeService counts an entry whatever the list reads of it", () => {

    setServiceOrder(["yttv"]);

    assert.equal(hasAlternativeService("amcthrillers", "yttv"), true, "the custom canonical and the original are on other services, though neither is eligible");
  });

  test("getSourceDomain resolves a :predefined key to the original predefined channel's domain", () => {

    assert.equal(getSourceDomain("amcthrillers" + PREDEFINED_SUFFIX), "sling.com");
    assert.equal(getSourceDomain("amcthrillers"), "hulu.com", "the canonical key reads the custom URL's domain");
  });

  test("getSourceSignInSubject resolves a :predefined key to the original predefined channel's subject", () => {

    assert.deepEqual(getSourceSignInSubject("amcthrillers" + PREDEFINED_SUFFIX), { id: "sling", kind: "signIn" }, "the original sits on Sling's player host");
    assert.deepEqual(getSourceSignInSubject("amcthrillers"), { id: "hulu", kind: "signIn" }, "the canonical key reads the custom URL's subject");
  });
});

describe("a :predefined key whose group carries no :predefined entry", () => {

  /* A user override of a predefined canonical on a domain one of its variants already uses builds a group with no :predefined entry: amcthrillers overridden on
   * tv.youtube.com lists the custom canonical and amcthrillers-yttv, each tagged yttv. The channel store's normalizer turns such an override into a selection of
   * that variant before it is stored, so the group is built here in memory, where it gives the custom canonical a tag the original predefined channel lacks, as
   * a stored override on the canonical's own domain does when its user profile carries a tag of its own. A hand-typed amcthrillers:predefined key finds no
   * entry of its own there, so it resolves through getResolvedChannel to the original predefined channel, the sling service a stream of that key tunes.
   */

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    const channels: ResolvedChannelMap = {

      amcthrillers: makeChannel({ ...predefined, url: "https://tv.youtube.com/live" }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    };

    setChannelSources({});
    buildServiceGroups(channels);

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "yttv" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the group carries no :predefined entry");
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("getServiceTagForChannel resolves the :predefined key to the original predefined channel's tag", () => {

    assert.equal(getServiceTagForChannel("amcthrillers" + PREDEFINED_SUFFIX), "sling");
    assert.equal(getServiceTagForChannel("amcthrillers"), "yttv", "the canonical key reads its own entry's tag");
  });

  test("getSourceDomain resolves the :predefined key to the channel its service tag reads", () => {

    assert.equal(getSourceDomain("amcthrillers" + PREDEFINED_SUFFIX), "sling.com");
    assert.equal(getSourceDomain("amcthrillers"), "youtube.com", "the canonical key reads the custom URL's domain");
  });

  test("getServiceTagForChannel resolves a :predefined key whose base is a variant to no channel", () => {

    assert.equal(getServiceTagForChannel("amcthrillers-yttv" + PREDEFINED_SUFFIX), "direct", "only a catalog canonical's key resolves through the suffix");
  });
});

describe("findServiceEntry", () => {

  /* Each row builds the groups it reads in memory, so an entry's tag comes from its URL's domain. The user channel's fixtures sit on an untagged domain, where they read
   * the "direct" tag, and on a builtin service's domain, where they read that service's tag.
   */
  const HULU_URL = "https://www.hulu.com/live";
  const UNTAGGED_URL = "https://example.test/mine";

  let originalSelections: Record<string, ChannelSourceChoice>;

  beforeEach(() => {

    originalSelections = getChannelSources();
    setChannelSources({});
  });

  afterEach(() => {

    setChannelSources(originalSelections);
  });

  test("a group answers with its first entry on the tag in group order, ahead of the variant its key convention names", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: UNTAGGED_URL }),
      "mine-custom": makeChannel({ canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" }),
      "mine-hulu": makeChannel({ canonicalKey: "mine", url: HULU_URL })
    });

    assert.equal(findServiceEntry("mine", "hulu"), "mine-custom", "the variant that sorts first answers for the service");
    assert.equal(findServiceEntry("mine", "direct"), "mine", "the canonical answers for its own tag");
  });

  test("the canonical answers ahead of a variant on its own tag", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: HULU_URL }),
      "mine-a": makeChannel({ canonicalKey: "mine", url: "https://www.hulu.com/watch/mine" })
    });

    assert.equal(findServiceEntry("mine", "hulu"), "mine");
  });

  test("the :predefined entry answers for its service when no other entry does, and the walk reaches a later entry", () => {

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    buildServiceGroups({

      amcthrillers: makeChannel({ ...predefined, url: HULU_URL }),
      "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-yttv", "yttv" ] ], "precondition: the user override group");
    assert.equal(findServiceEntry("amcthrillers", "sling"), "amcthrillers" + PREDEFINED_SUFFIX, "the original answers for its own tag");
    assert.equal(findServiceEntry("amcthrillers", "hulu"), "amcthrillers", "the custom canonical answers for its own tag");
    assert.equal(findServiceEntry("amcthrillers", "yttv"), "amcthrillers-yttv", "the walk reaches the variant past the :predefined entry");
  });

  test("a variant on the original's tag answers for that tag, past the :predefined entry ahead of it", () => {

    const predefined = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

    buildServiceGroups({

      amcthrillers: makeChannel({ ...predefined, url: HULU_URL }),
      "amcthrillers-own": makeChannel({ canonicalKey: "amcthrillers", url: predefined.url })
    });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => [ variant.key, variant.tag ]),
      [ [ "amcthrillers", "hulu" ], [ "amcthrillers" + PREDEFINED_SUFFIX, "sling" ], [ "amcthrillers-own", "sling" ] ],
      "precondition: the :predefined entry leads on the tag");
    assert.equal(findServiceEntry("amcthrillers", "sling"), "amcthrillers-own");
  });

  test("a group with no entry on the tag answers none", () => {

    buildServiceGroups({

      mine: makeChannel({ name: "Mine", url: UNTAGGED_URL }),
      "mine-hulu": makeChannel({ canonicalKey: "mine", url: HULU_URL })
    });

    assert.equal(findServiceEntry("mine", "sling"), undefined);
  });

  test("a channel with no group answers by its own tag", () => {

    buildServiceGroups({ mine: makeChannel({ name: "Mine", url: HULU_URL }) });

    assert.equal(getServiceGroup("mine"), undefined, "precondition: a single-service user channel has no group");
    assert.equal(findServiceEntry("mine", "hulu"), "mine");
    assert.equal(findServiceEntry("mine", "sling"), undefined);
  });

  test("a key the groups, the resolved map and the catalog all lack answers none, on the direct tag too", () => {

    buildServiceGroups({});

    assert.equal(getServiceTagForChannel("no-such-channel"), "direct", "precondition: such a key reads the direct tag");
    assert.equal(findServiceEntry("no-such-channel", "direct"), undefined);
  });
});

describe("a channel's source order", () => {

  /* The rows a channel's own order reads, over one group whose every entry carries a tag of its own: chan on Hulu, chan-sling on Sling and chan-yttv on YouTube TV. The
   * channel has no Channel Website source, so a list can leave out every source it holds.
   */
  let originalEnabled: string[];
  let originalSelections: Record<string, ChannelSourceChoice>;

  const rowKeys = (rows: readonly { key: string }[]): string[] => rows.map((row) => row.key);

  beforeEach(() => {

    originalEnabled = getServiceOrder();
    originalSelections = getChannelSources();

    setServiceOrder([]);
    setChannelSources({});
    buildServiceGroups({

      chan: makeChannel({ name: "Chan", url: "https://www.hulu.com/live" }),
      "chan-sling": makeChannel({ canonicalKey: "chan", url: PREDEFINED_CHANNELS["amcthrillers"]?.url ?? "" }),
      "chan-yttv": makeChannel({ canonicalKey: "chan", url: "https://tv.youtube.com/live" }),
      solo: makeChannel({ name: "Solo", url: "https://www.hulu.com/live" })
    });

    assert.deepEqual(getServiceGroup("chan")?.variants.map((variant) => [ variant.key, variant.listTag ]),
      [ [ "chan", "hulu" ], [ "chan-sling", "sling" ], [ "chan-yttv", "yttv" ] ], "precondition: each entry reads its own service");
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
    setChannelSources(originalSelections);
  });

  describe("getChannelSource", () => {

    test("answers the cached choice itself, with no copy, and undefined for a channel holding none", () => {

      const choice: ChannelSourceChoice = { first: ["chan-yttv"] };

      setChannelSources({ chan: choice });

      assert.strictEqual(getChannelSource("chan"), choice);
      assert.equal(getChannelSource("solo"), undefined);
    });
  });

  describe("countOwnOrders", () => {

    test("counts a choice whose first or off names a source, and neither an empty list nor a lone automatic-ranking choice", () => {

      setChannelSources({

        emptyLists: { first: [], off: [] },
        justRanking: { automaticRanking: true },
        namedFirst: { first: ["a"] },
        namedOff: { first: [], off: ["b"] }
      });

      assert.equal(countOwnOrders(), 2);
      assert.equal(hasOwnOrder(undefined), false);
    });
  });

  describe("anchors", () => {

    afterEach(() => {

      CONFIG.channels.anchoredServices = [];
    });

    test("a stored anchor is an own order only while it differs from its service's, read again as the Services tab's anchor moves", () => {

      setChannelSources({ chan: { anchors: { "chan-yttv": true } } });

      assert.equal(hasOwnOrder(getChannelSource("chan")), true, "an anchor YouTube TV's service does not hold");
      assert.equal(countOwnOrders(), 1);

      CONFIG.channels.anchoredServices = ["yttv"];

      assert.equal(hasOwnOrder(getChannelSource("chan")), false, "the service's anchor moved to equal it, so the channel follows the list");
      assert.equal(countOwnOrders(), 0);

      setChannelSources({ chan: { anchors: { "chan-yttv": false } } });

      assert.equal(hasOwnOrder(getChannelSource("chan")), true, "a release of an anchored service's source");
    });

    test("a source reads the channel's own anchor over its service's, an anchor or a release, and its service's with none of its own", () => {

      CONFIG.channels.anchoredServices = ["sling"];
      setChannelSources({ chan: { anchors: { chan: true, "chan-sling": false } } });

      assert.equal(isSourceAnchored("chan", "chan"), true, "an own anchor on a service the Services tab leaves released");
      assert.equal(isSourceAnchored("chan", "chan-sling"), false, "an own release of a service the Services tab anchors");
      assert.equal(isSourceAnchored("chan", "chan-yttv"), false, "no anchor of its own and a released service");

      CONFIG.channels.anchoredServices = [ "sling", "yttv" ];

      assert.equal(isSourceAnchored("chan", "chan-yttv"), true, "no anchor of its own and an anchored service");
    });

    test("a saved custom source follows the anchor of the service its URL is on, and one not yet saved reads released", () => {

      const predefined = PREDEFINED_CHANNELS["amcthrillers"];

      assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

      buildServiceGroups({ amcthrillers: makeChannel({ ...predefined, url: "https://www.hulu.com/live" }) });
      CONFIG.channels.anchoredServices = [ "direct", "hulu" ];

      assert.equal(listChannelSources("amcthrillers").find((source) => source.custom)?.listTag, "hulu", "precondition: the custom source ranks under Hulu");
      assert.equal(isSourceAnchored("amcthrillers", "amcthrillers"), true, "the saved custom source follows Hulu's anchor");
      assert.equal(isSourceAnchored("amcthrillers", CUSTOM_SOURCE_TOKEN), false, "a custom source not yet saved reads released");

      CONFIG.channels.anchoredServices = ["direct"];

      assert.equal(isSourceAnchored("amcthrillers", "amcthrillers"), false, "Hulu released releases it");
    });
  });

  describe("listChannelSources", () => {

    test("answers a group's entries in group order, and the one labeled entry a channel with no group is", () => {

      assert.deepEqual(rowKeys(listChannelSources("chan")), [ "chan", "chan-sling", "chan-yttv" ]);
      assert.deepEqual(listChannelSources("solo").map((source) => [ source.key, source.label ]), [[ "solo", "Hulu" ]]);
    });
  });

  describe("getSourceLabel", () => {

    test("a group's source reads its group label, and a channel with no group reads the label of the one entry it is", () => {

      assert.equal(getSourceLabel("chan-yttv"), "YouTube TV");
      assert.equal(getSourceLabel("solo"), "Hulu");
    });

    test("a custom source and a channel's original read their group's labels, which name the source apart from the service its URL is on", () => {

      const predefined = PREDEFINED_CHANNELS["amcthrillers"];

      assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

      const custom = makeChannel({ ...predefined, url: "https://www.hulu.com/live" });

      buildServiceGroups({ amcthrillers: custom });

      assert.equal(getSourceLabel("amcthrillers"), "Custom (hulu.com)");
      assert.notEqual(getSourceLabel("amcthrillers"), getChannelServiceLabel(custom), "the custom source's label is its group's, apart from its URL's service");
      assert.equal(getSourceLabel("amcthrillers" + PREDEFINED_SUFFIX), predefined.service ?? getServiceDisplayName(predefined.url));
    });

    test("a key no channel lists a source under reads null", () => {

      assert.equal(getSourceLabel("no-such-channel"), null, "a key resolving to no channel");
      assert.equal(getSourceLabel("chan" + PREDEFINED_SUFFIX), null, "a key whose group holds no entry under it");
    });
  });

  describe("getSourceRows and getDefaultSourceRows", () => {

    test("a switched-off source keeps its place in the rows, and the rows leave out a source the list does not hold", () => {

      setServiceOrder([ "direct", "yttv", "hulu" ]);
      setChannelSources({ chan: { off: ["chan-yttv"] } });

      assert.deepEqual(getSourceRows("chan").map((row) => [ row.key, row.off ]), [ [ "chan-yttv", true ], [ "chan", false ] ]);
      assert.deepEqual(getEffectiveOrder("chan"), ["chan"], "a tune walks past the switched-off source, and the reading is the rows less it");
    });

    test("named sources lead the rows in the order named, and a name the list leaves out takes no row", () => {

      setServiceOrder([ "direct", "hulu", "yttv" ]);
      setChannelSources({ chan: { first: [ "chan-sling", "chan-yttv" ] } });

      assert.deepEqual(rowKeys(getSourceRows("chan")), [ "chan-yttv", "chan" ]);
    });

    test("the default rows read no choice, with every switch on", () => {

      setServiceOrder([ "direct", "yttv", "sling", "hulu" ]);
      setChannelSources({ chan: { first: ["chan"], off: ["chan-yttv"] } });

      assert.deepEqual(getDefaultSourceRows("chan").map((row) => [ row.key, row.off ]), [ [ "chan-yttv", false ], [ "chan-sling", false ], [ "chan", false ] ]);
    });

    test("a channel with no group shows one labeled row", () => {

      setChannelSources({ solo: { off: ["solo"] } });

      assert.deepEqual(getSourceRows("solo").map((row) => [ row.key, row.label, row.off ]), [[ "solo", "Hulu", true ]]);
    });
  });

  describe("getUnlistedSources", () => {

    test("answers the sources the list leaves out, in group order, and none with no list", () => {

      assert.deepEqual(getUnlistedSources("chan"), []);

      setServiceOrder([ "direct", "hulu" ]);

      assert.deepEqual(rowKeys(getUnlistedSources("chan")), [ "chan-sling", "chan-yttv" ]);
    });
  });

  describe("getTuneWalk", () => {

    test("with a list saved it is the whole effective order", () => {

      setServiceOrder([ "direct", "yttv", "hulu" ]);

      assert.deepEqual(getTuneWalk("chan"), [ "chan-yttv", "chan" ]);
    });

    test("with no list saved it is the head alone, the head a stored name leads", () => {

      assert.deepEqual(getTuneWalk("chan"), ["chan"], "no list means no fallback");
      assert.deepEqual(getEffectiveOrder("chan"), [ "chan", "chan-sling", "chan-yttv" ], "while the effective order keeps every source");

      setChannelSources({ chan: { first: ["chan-yttv"] } });

      assert.deepEqual(getTuneWalk("chan"), ["chan-yttv"]);
    });

    test("every source off leaves nothing to walk", () => {

      setServiceOrder([ "direct", "hulu" ]);
      setChannelSources({ chan: { off: ["chan"] } });

      assert.deepEqual(getTuneWalk("chan"), []);
    });

    test("a variant key walks itself alone while it is eligible, and the head of the rank alone while the list leaves it out", () => {

      setServiceOrder([ "direct", "yttv", "hulu" ]);

      assert.deepEqual(getTuneWalk("chan-yttv"), ["chan-yttv"], "a URL naming an eligible source tunes it alone");
      assert.deepEqual(getEffectiveOrder("chan-yttv"), [ "chan-yttv", "chan" ], "while its effective order keeps the channel's other sources");
      assert.deepEqual(getTuneWalk("chan-sling"), ["chan-yttv"], "a URL naming a source the list leaves out tunes the head alone");
      assert.deepEqual(getTuneWalk("chan"), [ "chan-yttv", "chan" ], "and the canonical key walks the whole order");
    });

    test("readTuneWalk answers the walk beside the head of the rank, the head getFirstSource reads, with a list, with none, for a variant key and with nothing to walk",
      () => {

        // With no list the walk is cut to its head, and the head is still the rank's.
        assert.deepEqual(readTuneWalk("chan"), { first: "chan", ranked: false, walk: ["chan"] }, "no list: the head alone, which is the rank's");
        assert.equal(readTuneWalk("chan").first, getFirstSource("chan"), "the head getFirstSource reads");

        setServiceOrder([ "direct", "yttv", "hulu" ]);

        assert.deepEqual(readTuneWalk("chan"), { first: "chan-yttv", ranked: false, walk: [ "chan-yttv", "chan" ] }, "a list: the whole order, led by the rank's head");
        assert.equal(readTuneWalk("chan").first, getFirstSource("chan"), "the head getFirstSource reads");
        assert.deepEqual(readTuneWalk("chan-sling"), { first: "chan-yttv", ranked: false, walk: ["chan-yttv"] },
          "a variant key the list leaves out: the head of the rank alone");
        assert.equal(readTuneWalk("chan-sling").first, getFirstSource("chan-sling"), "the head getFirstSource reads");
        assert.deepEqual(readTuneWalk("chan-yttv"), { first: "chan-yttv", ranked: false, walk: ["chan-yttv"] }, "an eligible variant key: itself alone, its own head");

        setChannelSources({ chan: { off: [ "chan", "chan-yttv" ] } });

        assert.deepEqual(readTuneWalk("chan"), { first: "chan", ranked: false, walk: [] }, "nothing to walk: the key itself as the head");
        assert.equal(readTuneWalk("chan").first, getFirstSource("chan"), "the head getFirstSource reads");
      });
  });

  describe("getChannelAvailability", () => {

    test("a channel with an eligible source is available", () => {

      setServiceOrder([ "direct", "hulu" ]);

      assert.equal(getChannelAvailability("chan"), "available");
    });

    test("a channel whose listed sources are all off reads sourcesOff, its other sources on unchecked services", () => {

      setServiceOrder([ "direct", "hulu" ]);
      setChannelSources({ chan: { off: ["chan"] } });

      assert.equal(getChannelAvailability("chan"), "sourcesOff");
    });

    test("a channel the list holds no source of reads unlisted, a stored switch on an unlisted source aside", () => {

      setServiceOrder([ "direct", "cox" ]);

      assert.equal(getChannelAvailability("chan"), "unlisted");

      setChannelSources({ chan: { off: ["chan-yttv"] } });

      assert.equal(getChannelAvailability("chan"), "unlisted");
    });
  });

  describe("wouldBeCustomSource", () => {

    test("a binding on a service the catalog entry or a variant reaches is no custom source, and a binding on any other is one", () => {

      const predefined = PREDEFINED_CHANNELS["amcthrillers"];

      assert.ok(predefined, "precondition: amcthrillers is a predefined channel");

      buildServiceGroups({

        amcthrillers: makeChannel({ ...predefined }),
        "amcthrillers-yttv": makeChannel({ canonicalKey: "amcthrillers", url: "https://tv.youtube.com/live" })
      });

      assert.equal(wouldBeCustomSource("amcthrillers", { url: predefined.url }), false, "the channel's own service");
      assert.equal(wouldBeCustomSource("amcthrillers", { url: "https://tv.youtube.com/other" }), false, "a sibling's service");
      assert.equal(wouldBeCustomSource("amcthrillers", { url: "https://www.hulu.com/live" }), true, "a service the channel does not reach");
      assert.equal(wouldBeCustomSource("no-such-catalog-channel", { url: "https://www.hulu.com/live" }), false, "a channel the catalog does not hold has no original");
    });
  });
});

describe("shortestFirst", () => {

  const entry = (key: string, listTag: string, custom = false): SourceEntry => ({ custom, key, label: key, listTag, tag: listTag });
  const CNN = [ entry("cnn", "direct"), entry("cnn-cox", "cox"), entry("cnn-hulu", "hulu"), entry("cnn-yttv", "yttv") ];
  const CUSTOM = [ entry("cnn", "sling", true), entry("cnn:predefined", "direct"), entry("cnn-cox", "cox"), entry("cnn-hulu", "hulu") ];
  const LISTED = [ "direct", "cox", "hulu", "yttv" ];
  const CUSTOM_LISTED = [ "direct", "cox", "hulu", "sling" ];

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = getServiceOrder();
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
  });

  const rows: readonly { first: readonly string[]; list: readonly string[]; name: string; order: readonly string[]; sources: readonly SourceEntry[] }[] = [

    { first: [], list: LISTED, name: "as listed", order: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ], sources: CNN },
    { first: ["cnn-yttv"], list: LISTED, name: "the last source moved first", order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: CNN },
    { first: [ "cnn", "cnn-cox", "cnn-yttv" ], list: LISTED, name: "the last two swapped", order: [ "cnn", "cnn-cox", "cnn-yttv", "cnn-hulu" ], sources: CNN },
    { first: ["cnn-hulu"], list: [], name: "no list, one moved", order: [ "cnn-hulu", "cnn", "cnn-cox", "cnn-yttv" ], sources: CNN },
    { first: [], list: CUSTOM_LISTED, name: "a custom source first by default", order: [ "cnn", "cnn:predefined", "cnn-cox", "cnn-hulu" ], sources: CUSTOM },
    { first: ["cnn:predefined"], list: CUSTOM_LISTED, name: "a custom source as a fallback", order: [ "cnn:predefined", "cnn", "cnn-cox", "cnn-hulu" ], sources: CUSTOM }
  ];

  for(const { first, list, name, order, sources } of rows) {

    test(name + " stores the shortest first, and that first reads the order back", () => {

      setServiceOrder(list);

      assert.deepEqual(shortestFirst(order, sources), first);
      assert.deepEqual(rankListedSources(sources, first).map((source) => source.key), order, "the rank reproduces the order");
    });
  }

  test("an empty order and a one-source order name nothing", () => {

    setServiceOrder(LISTED);

    assert.deepEqual(shortestFirst([], CNN), []);
    assert.deepEqual(shortestFirst(["cnn-hulu"], CNN), []);
  });
});

describe("applySourceOrder", () => {

  const entry = (key: string, listTag: string): SourceEntry => ({ custom: false, key, label: key, listTag, tag: listTag });
  const SOURCES = [ entry("cnn", "direct"), entry("cnn-cox", "cox"), entry("cnn-hulu", "hulu"), entry("cnn-sling", "sling"), entry("cnn-yttv", "yttv") ];
  const draft = (choice?: ChannelSourceChoice): ChannelsFileData => ({ channelSources: choice ? { cnn: choice } : {} }) as unknown as ChannelsFileData;

  let originalEnabled: string[];

  beforeEach(() => {

    originalEnabled = getServiceOrder();
    setServiceOrder([ "direct", "cox", "hulu", "yttv" ]);
  });

  afterEach(() => {

    setServiceOrder(originalEnabled);
  });

  test("a moved source stores that source alone, so the rest keeps following the list", () => {

    const data = draft();

    applySourceOrder(data, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { first: ["cnn-yttv"] });
  });

  test("the order asked as the list reads it stores nothing, and a stored order goes", () => {

    const data = draft({ first: ["cnn-hulu"] });

    applySourceOrder(data, "cnn", { order: [ "cnn", "cnn-cox", "cnn-hulu", "cnn-yttv" ], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], {});
  });

  test("listed sources an order leaves out follow it in rank", () => {

    const data = draft();

    applySourceOrder(data, "cnn", { order: ["cnn-yttv"], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { first: ["cnn-yttv"] });
  });

  test("the rank reads the caller's entries, so an order those entries already rank names nothing though the cached group differs", () => {

    const data = draft();
    const moved = [ entry("cnn", "yttv"), entry("cnn-cox", "cox"), entry("cnn-hulu", "hulu"), entry("cnn-yttv", "direct") ];

    applySourceOrder(data, "cnn", { order: [ "cnn-yttv", "cnn-cox", "cnn-hulu", "cnn" ], sources: moved });

    assert.deepEqual(data.channelSources["cnn"], {}, "a URL fix that moved a source's service stores no name");
  });

  test("an absent order leaves first, and an absent off leaves off", () => {

    const orderOnly = draft({ first: ["cnn-hulu"], off: ["cnn-cox"] });

    applySourceOrder(orderOnly, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: SOURCES });

    assert.deepEqual(orderOnly.channelSources["cnn"], { first: ["cnn-yttv"], off: ["cnn-cox"] });

    const offOnly = draft({ first: ["cnn-hulu"], off: ["cnn-cox"] });

    applySourceOrder(offOnly, "cnn", { off: ["cnn"], sources: SOURCES });

    assert.deepEqual(offOnly.channelSources["cnn"], { first: ["cnn-hulu"], off: ["cnn"] });
  });

  test("a stored name of an unlisted source stands beside a new order and new switches, and leads again when its service returns", () => {

    const data = draft({ first: [ "cnn-sling", "cnn-hulu" ], off: [ "cnn-sling", "cnn-cox" ] });

    applySourceOrder(data, "cnn", { off: ["cnn-hulu"], order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { first: [ "cnn-yttv", "cnn-sling" ], off: [ "cnn-hulu", "cnn-sling" ] });

    setServiceOrder([ "direct", "cox", "hulu", "sling", "yttv" ]);

    assert.deepEqual(rankListedSources(SOURCES, data.channelSources["cnn"].first).map((source) => source.key).slice(0, 2), [ "cnn-yttv", "cnn-sling" ]);
  });

  test("a reset clears the order and the switches, names of unlisted sources included, and leaves automatic ranking", () => {

    const data = draft({ automaticRanking: false, first: [ "cnn-sling", "cnn-hulu" ], off: ["cnn-sling"] });

    applySourceOrder(data, "cnn", { reset: true, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: false });
  });

  test("a reset clears before an order applies, so the order stands alone", () => {

    const data = draft({ first: ["cnn-sling"], off: ["cnn-sling"] });

    applySourceOrder(data, "cnn", { order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], reset: true, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { first: ["cnn-yttv"] });
  });

  test("a stored automatic-ranking choice stands through an order and a switch", () => {

    const data = draft({ automaticRanking: true });

    applySourceOrder(data, "cnn", { off: ["cnn"], order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: true, first: ["cnn-yttv"], off: ["cnn"] });
  });

  test("a write sets the automatic-ranking choice, clears it with null and keeps it when absent, a reset among its writes", () => {

    const data = draft({ first: ["cnn-hulu"] });

    applySourceOrder(data, "cnn", { automaticRanking: false, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: false, first: ["cnn-hulu"] }, "a choice sets alone, the order standing");

    applySourceOrder(data, "cnn", { automaticRanking: true, reset: true, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: true }, "a reset clears the order and the choice it carries sets");

    applySourceOrder(data, "cnn", { off: ["cnn"], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: true, off: ["cnn"] }, "an absent choice keeps the stored one");

    applySourceOrder(data, "cnn", { automaticRanking: null, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { off: ["cnn"] }, "null clears it, so the channel follows the Services tab");
  });

  test("a write's anchors replace the stored anchors of listed sources, and an unlisted source's stored anchor stands", () => {

    const data = draft({ anchors: { "cnn-hulu": true, "cnn-sling": false, "cnn-yttv": false } });

    applySourceOrder(data, "cnn", { anchors: { "cnn-cox": true }, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { anchors: { "cnn-cox": true, "cnn-sling": false } });
  });

  test("absent anchors keep the stored ones through an order, a switch and an automatic-ranking choice, and empty ones clear the listed ones", () => {

    const data = draft({ anchors: { "cnn-hulu": true, "cnn-sling": true } });

    applySourceOrder(data, "cnn", { automaticRanking: true, off: ["cnn"], order: [ "cnn-yttv", "cnn", "cnn-cox", "cnn-hulu" ], sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { anchors: { "cnn-hulu": true, "cnn-sling": true }, automaticRanking: true, first: ["cnn-yttv"], off: ["cnn"] });

    applySourceOrder(data, "cnn", { anchors: {}, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { anchors: { "cnn-sling": true }, automaticRanking: true, first: ["cnn-yttv"], off: ["cnn"] });
  });

  test("a reset clears every anchor, an unlisted source's among them, and the anchors a reset carries set", () => {

    const data = draft({ anchors: { "cnn-hulu": true, "cnn-sling": false }, automaticRanking: true });

    applySourceOrder(data, "cnn", { reset: true, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { automaticRanking: true });

    applySourceOrder(data, "cnn", { anchors: { "cnn-yttv": true }, reset: true, sources: SOURCES });

    assert.deepEqual(data.channelSources["cnn"], { anchors: { "cnn-yttv": true }, automaticRanking: true });
  });

});

describe("readNameCarry", () => {

  /* A write that ends a channel's custom source carries the choice's names from the sources it found to the ones it leaves: the custom source, at the channel's
   * key, goes with its names, and the original beside it takes the key, its `:predefined` names with it. Each choice is rebuilt through mapChoiceSources, the
   * rebuild the store's carry takes.
   */
  const entry = (key: string, custom = false): SourceEntry => ({ custom, key, label: key, listTag: "direct", tag: "direct" });
  const FOUND = [ entry("cnn", true), entry("cnn:predefined"), entry("cnn-hulu") ];
  const LEFT = [ entry("cnn"), entry("cnn-hulu") ];
  const carry = readNameCarry("cnn", FOUND, LEFT);

  test("a carry takes an ended custom source's names and anchors, gives the original's the key, and keeps a choice left with an anchor", () => {

    assert.deepEqual(mapChoiceSources({ anchors: { cnn: true, "cnn:predefined": false }, first: [ "cnn", "cnn-hulu" ], off: ["cnn:predefined"] }, carry),
      { anchors: { cnn: false }, first: ["cnn-hulu"], off: ["cnn"] }, "the custom source's names go, and the original's switch, place and anchor take the key");
    assert.deepEqual(mapChoiceSources({ anchors: { "cnn:predefined": true }, first: ["cnn"] }, carry), { anchors: { cnn: true } },
      "a choice left with the original's anchor stands");
    assert.equal(mapChoiceSources({ first: ["cnn"] }, carry), null, "a choice left holding nothing goes");
  });
});

describe("automatic ranking", () => {

  /* One channel with a source on each of several services, each on a domain of its own: its website, Hulu, YouTube TV, Sling and DirecTV. A row turns off the
   * sources it does not compare, saves the list in the order it reads, and writes each source's results and delivery under the binding and domain a tune of
   * the source reads, so the walk ranks exactly what the row set. The health store runs on a clock of its own, and the stream reader is the row's stub, so a
   * declared limit is whatever the row declares.
   */
  const CHANNEL_KEY = "rank";
  const SOURCES: Readonly<Record<string, { readonly tag: string; readonly url: string }>> = {

    rank: { tag: "direct", url: "https://www.rank-website.test/live" },
    "rank-directv": { tag: "directv", url: "https://stream.directv.com/guide" },
    "rank-hulu": { tag: "hulu", url: "https://www.hulu.com/live" },
    "rank-sling": { tag: "sling", url: PREDEFINED_CHANNELS["amcthrillers"]?.url ?? "" },
    "rank-yttv": { tag: "yttv", url: "https://tv.youtube.com/live" }
  };

  // The sizes the rows deliver.
  const SIZE_1080 = { height: 1080, width: 1920 };
  const SIZE_720 = { height: 720, width: 1280 };

  let originalEnabled: string[];
  let originalRanking: boolean;
  let originalSelections: Record<string, ChannelSourceChoice>;
  let disposeHealth: () => Promise<void>;

  // The domains whose service the row's stub reader declares to hold one stream at a time, and how many declared limits it has been asked for.
  let oneStream: Set<string>;
  let declaredReads: number;

  beforeEach(async () => {

    originalEnabled = getServiceOrder();
    originalRanking = CONFIG.channels.automaticRanking;
    originalSelections = getChannelSources();
    oneStream = new Set();
    declaredReads = 0;
    setServiceOrder([]);
    setChannelSources({});
    disposeHealth = await useHealthStoreOnClock(new TestClock(1700000000000));
    resetSourceDemotion();
    setServiceStreamReader({ declaredLimit: (domain): number | undefined => {

      declaredReads++;

      return oneStream.has(domain) ? 1 : undefined;
    }, heldCount: (): number => 0 });
    buildServiceGroups(Object.fromEntries(Object.entries(SOURCES).map(([ key, { url } ]) => [ key, makeChannel({ name: "Rank", url,
      ...((key === CHANNEL_KEY) ? {} : { canonicalKey: CHANNEL_KEY }) }) ])));
    CONFIG.channels.automaticRanking = true;

    assert.deepEqual(getServiceGroup(CHANNEL_KEY)?.variants.map(({ key, listTag }) => [ key, listTag ]).toSorted(),
      Object.entries(SOURCES).map(([ key, { tag } ]) => [ key, tag ]).toSorted(), "precondition: each source reads its own service");
  });

  afterEach(async () => {

    CONFIG.channels.automaticRanking = originalRanking;
    setServiceOrder(originalEnabled);
    setChannelSources(originalSelections);
    resetSourceDemotion();
    buildServiceGroups({});
    await disposeHealth();
  });

  // The read a source's facts are written and read under: its channel and its domain as a tune of it resolves them.
  const readOf = (sourceKey: string): SourceRead => {

    const channel = getResolvedChannel(sourceKey);

    assert.ok(channel, "precondition: the source resolves");

    return { channel, domain: getSourceDomain(sourceKey) };
  };

  // Records failures of a source, which lower its band.
  const fail = (sourceKey: string, times: number): void => {

    for(let failure = 0; failure < times; failure++) {

      markSourceFailed(CHANNEL_KEY, { ...readOf(sourceKey), source: sourceKey }, "failed");
    }
  };

  // The facts a row's relay declares, the relay helper's 1080p picture and bandwidth with no frame rate unless the row says otherwise.
  interface RelayFacts {

    readonly bandwidth?: number;
    readonly frameRate?: number;
    readonly size?: Nullable<PixelSize>;
  }

  // Records a source's establishment as a relay declaring the given facts.
  const relay = (sourceKey: string, facts: RelayFacts = {}): void => {

    recordSourceDelivery(sourceKey, readOf(sourceKey), { bandwidth: facts.bandwidth ?? 6000000, frameRate: facts.frameRate ?? null, mode: "native",
      size: (facts.size === undefined) ? SIZE_1080 : facts.size });
  };

  // Records the row's pair, Hulu and YouTube TV, as relays declaring the given facts.
  const relays = (hulu: RelayFacts, yttv: RelayFacts): void => {

    relay("rank-hulu", hulu);
    relay("rank-yttv", yttv);
  };

  // Records a source's establishment as a capture, with the size its first minute learned when one is given.
  const capture = (sourceKey: string, size?: PixelSize): void => {

    recordSourceDelivery(sourceKey, readOf(sourceKey), { mode: "capture" });

    if(size) {

      recordDeliveredSize(sourceKey, readOf(sourceKey).domain, size);
    }
  };

  // Saves the list in the order of the given sources' services and turns every other source off, so the walk ranks the given sources alone.
  const compare = (sourceKeys: readonly string[]): void => {

    setServiceOrder(sourceKeys.map((key) => SOURCES[key]?.tag ?? ""));
    setChannelSources({ [CHANNEL_KEY]: { off: Object.keys(SOURCES).filter((key) => !sourceKeys.includes(key)) } });
  };

  /* Each row puts Hulu ahead of YouTube TV in the user's order and gives YouTube TV the edge at one key, every earlier key tied, so YouTube TV ranking first
   * shows that key decided. The website row puts Hulu ahead of the website instead, and the last row ties at every key, so the user's order stands.
   */
  const KEY_ROWS: readonly { readonly name: string; readonly setup: () => void; readonly walk: readonly string[] }[] = [

    { name: "a healthy source above a shaky one", setup: (): void => fail("rank-hulu", 1), walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a shaky source above a failing one", setup: (): void => { fail("rank-hulu", 2); fail("rank-yttv", 1); }, walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a service with no declared limit above one that holds one stream", setup: (): void => { oneStream.add(readOf("rank-hulu").domain); },
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a never-played source above an established relay, so it gets its one try", setup: (): void => relay("rank-hulu"), walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a relay above a capture", setup: (): void => { capture("rank-hulu", SIZE_1080); relay("rank-yttv", { size: SIZE_720 }); },
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a larger relayed picture above a smaller one", setup: (): void => relays({ size: SIZE_720 }, {}),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a larger learned capture size above a smaller one", setup: (): void => { capture("rank-hulu", SIZE_720); capture("rank-yttv", SIZE_1080); },
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a known picture size above an established relay's unknown one", setup: (): void => relays({ size: null }, { size: SIZE_720 }),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a higher frame rate above a lower one", setup: (): void => relays({ frameRate: 30 }, { frameRate: 60 }),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a known frame rate above an established source's unknown one", setup: (): void => relays({}, { frameRate: 30 }),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a higher relayed bitrate above a lower one", setup: (): void => relays({ bandwidth: 3000000 }, {}),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a known bitrate above a relay's undeclared one", setup: (): void => relays({ bandwidth: 0 }, {}),
      walk: [ "rank-yttv", "rank-hulu" ] },
    { name: "a channel website above a service", setup: (): void => undefined, walk: [ "rank", "rank-hulu" ] },
    { name: "the user's order where every key ties", setup: (): void => { capture("rank-hulu", SIZE_720); capture("rank-yttv", SIZE_720); },
      walk: [ "rank-hulu", "rank-yttv" ] }
  ];

  for(const row of KEY_ROWS) {

    test("ranks " + row.name, () => {

      compare((row.walk[0] === CHANNEL_KEY) ? [ "rank-hulu", CHANNEL_KEY ] : [ "rank-hulu", "rank-yttv" ]);
      row.setup();

      assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: getFirstSource(CHANNEL_KEY), ranked: true, walk: row.walk });
    });
  }

  /* Each row gives YouTube TV, second in the user's order, the edge at one key and Hulu the edge at the next, so YouTube TV ranking first shows the earlier key
   * outranks the later one. The website row compares the website, first in the user's order, with Hulu instead.
   */
  const ORDER_ROWS: readonly { readonly name: string; readonly setup: () => void }[] = [

    { name: "the band before one stream", setup: (): void => { oneStream.add(readOf("rank-yttv").domain); fail("rank-hulu", 1); } },
    { name: "one stream before relay", setup: (): void => { oneStream.add(readOf("rank-hulu").domain); relay("rank-hulu"); capture("rank-yttv", SIZE_1080); } },
    { name: "resolution before frame rate", setup: (): void => relays({ frameRate: 60, size: SIZE_720 }, { frameRate: 30 }) },
    { name: "frame rate before bitrate", setup: (): void => relays({ bandwidth: 9000000, frameRate: 30 }, { bandwidth: 3000000, frameRate: 60 }) },
    { name: "bitrate before a channel website", setup: (): void => { relay(CHANNEL_KEY, { bandwidth: 3000000 }); relay("rank-hulu"); } }
  ];

  for(const row of ORDER_ROWS) {

    test("ranks " + row.name, () => {

      const website = row.name.endsWith("website");

      compare(website ? [ CHANNEL_KEY, "rank-hulu" ] : [ "rank-hulu", "rank-yttv" ]);
      row.setup();

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, website ? [ "rank-hulu", CHANNEL_KEY ] : [ "rank-yttv", "rank-hulu" ]);
    });
  }

  test("sources in every order the user can give them rank alike, so the comparison is a total order", () => {

    const ranked = [ "rank-sling", "rank-hulu", "rank-yttv" ];
    const orders = [ [ "rank-hulu", "rank-yttv", "rank-sling" ], [ "rank-hulu", "rank-sling", "rank-yttv" ], [ "rank-yttv", "rank-hulu", "rank-sling" ],
      [ "rank-yttv", "rank-sling", "rank-hulu" ], [ "rank-sling", "rank-hulu", "rank-yttv" ], [ "rank-sling", "rank-yttv", "rank-hulu" ] ];

    // Sling has never played, Hulu relays and YouTube TV captures, so they rank apart at the relay key whatever the user's order.
    relay("rank-hulu");
    capture("rank-yttv", SIZE_1080);

    for(const order of orders) {

      compare(order);

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, ranked, "the user's order " + order.join(", ") + " ranks alike");
    }
  });

  test("the walk reads each source's declared limit once more with ranking on than off, so each source's inputs are read once per walk", () => {

    setServiceOrder([ "direct", "hulu", "yttv", "sling", "directv" ]);
    relay("rank-hulu");
    relay("rank-yttv", { size: SIZE_720 });
    capture("rank-sling", SIZE_720);

    CONFIG.channels.automaticRanking = false;
    declaredReads = 0;
    readTuneWalk(CHANNEL_KEY);

    const off = declaredReads;

    CONFIG.channels.automaticRanking = true;
    declaredReads = 0;
    readTuneWalk(CHANNEL_KEY);

    assert.equal(declaredReads - off, Object.keys(SOURCES).length, "one more read per source");
  });

  test("with ranking off the walk reads each source's declared limit once, so each source's demotion is read once per walk", () => {

    setServiceOrder([ "direct", "hulu", "yttv", "sling", "directv" ]);
    relay("rank-hulu");
    relay("rank-yttv", { size: SIZE_720 });
    capture("rank-sling", SIZE_720);

    CONFIG.channels.automaticRanking = false;
    declaredReads = 0;
    readTuneWalk(CHANNEL_KEY);

    assert.equal(declaredReads, Object.keys(SOURCES).length, "one read per source");
  });

  test("the head of the walk moves under ranking while first stays the user's head", () => {

    compare([ "rank-hulu", "rank-yttv" ]);
    fail("rank-hulu", 2);

    const { first, walk } = readTuneWalk(CHANNEL_KEY);

    assert.equal(walk[0], "rank-yttv", "precondition: the ranking moved YouTube TV ahead");
    assert.equal(first, "rank-hulu", "first stays the head of the user's order");
    assert.equal(first, getFirstSource(CHANNEL_KEY), "the head getFirstSource reads");
  });

  test("no list saved, a variant key and ranking turned off each read the walk as the user's order, unranked", () => {

    fail(CHANNEL_KEY, 2);

    assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: CHANNEL_KEY, ranked: false, walk: [CHANNEL_KEY] }, "no list: the head alone, unranked");

    compare([ CHANNEL_KEY, "rank-hulu" ]);

    assert.deepEqual(readTuneWalk("rank-hulu"), { first: "rank-hulu", ranked: false, walk: ["rank-hulu"] }, "a variant key: itself alone, unranked");
    assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-hulu", CHANNEL_KEY ], "precondition: ranking moves the failing website down");

    CONFIG.channels.automaticRanking = false;

    assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: CHANNEL_KEY, ranked: false, walk: [ CHANNEL_KEY, "rank-hulu" ] }, "ranking off: the user's order");
  });

  test("a source that failed recently goes after every other though its band and its picture rank it first, the demotion applying after the ranking", () => {

    compare([ "rank-hulu", "rank-yttv", "rank-sling" ]);
    relay("rank-hulu");
    relay("rank-yttv", { size: SIZE_720 });
    capture("rank-sling", SIZE_720);
    recordSourceFailure({ channel: readOf("rank-hulu").channel, phrase: "did not find the channel", sourceKey: "rank-hulu" });

    assert.equal(readSourceBand("rank-hulu", readOf("rank-hulu")).band, "healthy", "precondition: the recent failure lowers no band");
    assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-yttv", "rank-sling", "rank-hulu" ], "the ranking orders the rest and the demotion moves Hulu last");
  });

  test("a channel's own choice overrides the Services tab's switch both ways", () => {

    compare([ "rank-hulu", "rank-yttv" ]);
    fail("rank-hulu", 2);

    CONFIG.channels.automaticRanking = false;
    setChannelSources({ [CHANNEL_KEY]: { ...getChannelSource(CHANNEL_KEY), automaticRanking: true } });

    assert.equal(isAutomaticRanking(CHANNEL_KEY), true, "a channel turning ranking on ranks with the switch off");
    assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-yttv", "rank-hulu" ], "so its walk is ranked");

    CONFIG.channels.automaticRanking = true;
    setChannelSources({ [CHANNEL_KEY]: { ...getChannelSource(CHANNEL_KEY), automaticRanking: false } });

    assert.equal(isAutomaticRanking(CHANNEL_KEY), false, "a channel turning ranking off does not rank with the switch on");
    assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: "rank-hulu", ranked: false, walk: [ "rank-hulu", "rank-yttv" ] }, "so its walk is the user's order");
  });

  describe("anchored sources", () => {

    /* The user's order and the order the ranking gives it with nothing anchored: Hulu fails, YouTube TV is shaky, and Sling and DirecTV, healthy and never
     * established, tie on every key but the user's order, so the ranking puts them first in that order.
     */
    const USER_ORDER = [ "rank-hulu", "rank-yttv", "rank-sling", "rank-directv" ];
    const RANKED = [ "rank-sling", "rank-directv", "rank-yttv", "rank-hulu" ];

    beforeEach(() => {

      CONFIG.channels.anchoredServices = [];
      compare(USER_ORDER);
      fail("rank-hulu", 2);
      fail("rank-yttv", 1);
    });

    afterEach(() => {

      CONFIG.channels.anchoredServices = [];
    });

    // Stores the channel's own anchors beside the switches the row's list left it.
    const anchor = (anchors: Record<string, boolean>): void => {

      setChannelSources({ [CHANNEL_KEY]: { ...getChannelSource(CHANNEL_KEY), anchors } });
    };

    const PLACEMENT_ROWS: readonly { readonly anchors: Record<string, boolean>; readonly name: string; readonly walk: readonly string[] }[] = [

      { anchors: {}, name: "nothing anchored ranks every source, as with no anchor stored", walk: RANKED },
      { anchors: { "rank-hulu": false, "rank-yttv": false }, name: "released sources rank as sources with no anchor do", walk: RANKED },
      { anchors: { "rank-hulu": true }, name: "a source anchored first keeps the head of the walk", walk: [ "rank-hulu", "rank-sling", "rank-directv", "rank-yttv" ] },
      { anchors: { "rank-directv": true }, name: "a source anchored last keeps the end", walk: [ "rank-sling", "rank-yttv", "rank-hulu", "rank-directv" ] },
      { anchors: { "rank-yttv": true }, name: "a source anchored in the middle keeps its place", walk: [ "rank-sling", "rank-yttv", "rank-directv", "rank-hulu" ] },
      { anchors: { "rank-hulu": true, "rank-sling": true }, name: "several anchored sources each keep their places",
        walk: [ "rank-hulu", "rank-directv", "rank-sling", "rank-yttv" ] },
      { anchors: Object.fromEntries(USER_ORDER.map((sourceKey) => [ sourceKey, true ])), name: "every source anchored walks the user's order", walk: USER_ORDER }
    ];

    for(const row of PLACEMENT_ROWS) {

      test(row.name + ", the walk still reading as ranked", () => {

        anchor(row.anchors);

        assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: "rank-hulu", ranked: true, walk: row.walk });
      });
    }

    test("one source left to rank stands in the user's order and reads no input, as with ranking off", () => {

      CONFIG.channels.automaticRanking = false;
      declaredReads = 0;
      readTuneWalk(CHANNEL_KEY);

      const off = declaredReads;

      CONFIG.channels.automaticRanking = true;
      anchor({ "rank-hulu": true, "rank-sling": true, "rank-yttv": true });
      declaredReads = 0;

      assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: "rank-hulu", ranked: true, walk: USER_ORDER });
      assert.equal(declaredReads, off, "no source's inputs were read");
    });

    test("a ranked walk with no anchor stored for the channel and none on the Services tab reads no source's anchor", () => {

      // The Services tab's list counts each read of a service's anchor, which a source's anchor falls through to when the channel stores none for it.
      const anchoredServices: string[] = [];
      let anchorReads = 0;

      anchoredServices.includes = (): boolean => {

        anchorReads++;

        return false;
      };
      CONFIG.channels.anchoredServices = anchoredServices;

      assert.deepEqual(readTuneWalk(CHANNEL_KEY), { first: "rank-hulu", ranked: true, walk: RANKED });
      assert.equal(anchorReads, 0, "no source's anchor was read");

      anchor({});
      readTuneWalk(CHANNEL_KEY);

      assert.equal(anchorReads, USER_ORDER.length, "and with the channel's anchors stored, each source's anchor reads the list");
    });

    test("an anchored source that probably cannot play still goes after the rest, the try-last split applying after the placement", () => {

      anchor({ "rank-yttv": true });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-sling", "rank-yttv", "rank-directv", "rank-hulu" ], "precondition: YouTube TV keeps its place");

      recordSourceFailure({ channel: readOf("rank-yttv").channel, phrase: "did not find the channel", sourceKey: "rank-yttv" });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-sling", "rank-directv", "rank-hulu", "rank-yttv" ]);
    });

    test("a source no anchor holds that probably cannot play goes after the rest though the ranking places it ahead of an anchored one", () => {

      anchor({ "rank-yttv": true });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-sling", "rank-yttv", "rank-directv", "rank-hulu" ], "precondition: the ranking places Sling first");

      recordSourceFailure({ channel: readOf("rank-sling").channel, phrase: "did not find the channel", sourceKey: "rank-sling" });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, [ "rank-yttv", "rank-directv", "rank-hulu", "rank-sling" ],
        "the try-last split runs after the placement, so Sling leaves the place it took ahead of YouTube TV and goes last");
    });

    test("the Services tab's anchor holds a source with no anchor of its own, and the channel's own anchor or release wins over it", () => {

      const anchoredHead = [ "rank-hulu", "rank-sling", "rank-directv", "rank-yttv" ];

      CONFIG.channels.anchoredServices = ["hulu"];

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, anchoredHead, "Hulu's service anchor holds it first");

      anchor({ "rank-hulu": false });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, RANKED, "the channel's release ranks it");

      CONFIG.channels.anchoredServices = [];
      anchor({ "rank-hulu": true });

      assert.deepEqual(readTuneWalk(CHANNEL_KEY).walk, anchoredHead, "the channel's anchor holds it with Hulu released");
    });
  });
});
