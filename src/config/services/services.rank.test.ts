/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.rank.test.ts: The effective order a tune walks, read over the real catalog, so a row's input is a channel a user holds and its answer is what that user's next
 * tune tries. The service list and the channel's named sources are set directly, because the store's lifecycle has its own rows in test/integration/persistence, and a
 * row with a user override builds the groups over a copy of the catalog carrying it, as the merged map does. The walk's last describe reads the sources that probably
 * cannot play, each moved after the rest, with the health store on a test clock and the demotion memory emptied for every row, a service at its stream limit read through
 * the production stream reader its rows register.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, findServiceEntries, findServiceEntry, getChannelServiceTags, getDemotionReasons, getEffectiveOrder, getFirstSource,
  getResolvedChannel, getServiceGroup, getServiceTagForChannel, getSourceDomain, getSourceListTag, getSourceSignInSubject, hasAlternativeService,
  isChannelAvailableByService, readTuneWalk, setChannelSources, setServiceOrder } from "./services.ts";
import { recordSourceFailure, recordStreamLimit, resetSourceDemotion, setServiceStreamReader } from "./demotion.ts";
import { PREDEFINED_CHANNELS } from "../channels/catalog.ts";
import type { ResolvedChannelMap } from "../../types/index.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { markSignInNeedsLogin } from "./health/signInHealth.ts";
import { serviceStreamReader } from "../../streaming/capacity.ts";
import { useHealthStoreOnClock } from "./health/healthFile.helpers.ts";

// The catalog's amcthrillers on sling, with its yttv variant, and a user override of it on another service's URL.
const OVERRIDE_URL = "https://www.hulu.com/live";

/**
 * Builds the groups over the catalog with extra entries laid over it, as the merged map holds a user's channels.
 * @param entries - The user's entries, each laid over the catalog's by key.
 */
function buildOver(entries: ResolvedChannelMap): void {

  buildServiceGroups({ ...PREDEFINED_CHANNELS, ...entries });
}

/**
 * Lays a user override of amcthrillers over the catalog: its binding on the given URL under the catalog's identity, so it reads as a custom source when no other entry
 * of the channel sits on that domain.
 * @param extra - Further entries to lay beside it.
 */
function overrideAmcThrillers(extra: ResolvedChannelMap = {}): void {

  const catalog = PREDEFINED_CHANNELS["amcthrillers"];

  assert.ok(catalog, "precondition: the catalog holds amcthrillers");

  buildOver({ amcthrillers: { ...catalog, url: OVERRIDE_URL }, ...extra });
}

beforeEach(() => {

  setServiceOrder([]);
  setChannelSources({});
  buildServiceGroups(PREDEFINED_CHANNELS);
  resetSourceDemotion();
});

afterEach(() => {

  setServiceOrder([]);
  setChannelSources({});
  buildServiceGroups({});
  resetSourceDemotion();
});

describe("the effective order under a list not chosen", () => {

  test("every catalog channel leads with its canonical and walks its group in group order", () => {

    for(const [ key, channel ] of Object.entries(PREDEFINED_CHANNELS)) {

      if(channel.canonicalKey !== undefined) {

        continue;
      }

      assert.equal(getFirstSource(key), key, key + " tunes its canonical, as a never-chosen install does");

      const group = getServiceGroup(key);

      if(group) {

        assert.deepEqual(getEffectiveOrder(key), group.variants.map((variant) => variant.key), key + " walks its group in group order");
      }
    }
  });

  test("a subscription service's own site still leads its channel with no list, ahead of a service that sorts first", () => {

    assert.equal(getFirstSource("hbo"), "hbo", "the empty list ranks by group order rather than by the services' names");
    assert.equal(getEffectiveOrder("hbo")[1], "hbo-cox");
  });

  test("every source is eligible and every channel available", () => {

    assert.equal(isChannelAvailableByService("amcthrillers"), true);
    assert.equal(isChannelAvailableByService("hbo"), true);
  });
});

describe("the effective order under a chosen list", () => {

  test("a named source leads ahead of the list's own order", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);
    setChannelSources({ cnn: { first: ["cnn-yttv"] } });

    assert.equal(getFirstSource("cnn"), "cnn-yttv");
    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-yttv", "cnn", "cnn-hulu" ], "the rest follow by the list");
  });

  test("the rest follow by the list's position, whatever the group's order", () => {

    setServiceOrder([ "direct", "yttv", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn", "cnn-yttv", "cnn-hulu" ]);
  });

  test("a list that puts another service above Channel Website leads with that service", () => {

    setServiceOrder([ "yttv", "direct", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-yttv", "cnn", "cnn-hulu" ]);
  });

  test("a chosen list that leaves out Channel Website ranks it first", () => {

    setServiceOrder([ "hulu", "yttv" ]);

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn", "cnn-hulu", "cnn-yttv" ]);
  });

  test("a channel with no source on the list has none eligible, is not available, and answers its own key", () => {

    setServiceOrder([ "direct", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("amcthrillers"), []);
    assert.equal(isChannelAvailableByService("amcthrillers"), false);
    assert.equal(getFirstSource("amcthrillers"), "amcthrillers");
  });

  test("a variant key answers itself first while it is eligible, and otherwise the channel's order", () => {

    setServiceOrder([ "direct", "yttv", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("cnn-yttv"), [ "cnn-yttv", "cnn", "cnn-hulu" ]);

    setServiceOrder([ "direct", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("cnn-yttv"), [ "cnn", "cnn-hulu" ], "a variant off the list gives way");
  });
});

describe("a channel's switched-off sources", () => {

  test("a source switched off leaves the order, whatever its rank", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);
    setChannelSources({ cnn: { off: ["cnn"] } });

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-hulu", "cnn-yttv" ]);
    assert.equal(getFirstSource("cnn"), "cnn-hulu");
  });

  test("a source switched off gives way though the channel names it first", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);
    setChannelSources({ cnn: { first: [ "cnn-yttv", "cnn-hulu" ], off: ["cnn-yttv"] } });

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-hulu", "cnn" ]);
  });

  test("a channel with every source off is not available, and its tags read none", () => {

    const every = getServiceGroup("amcthrillers")?.variants.map((variant) => variant.key) ?? [];

    assert.equal(every.length > 0, true, "precondition: the group holds entries");
    setChannelSources({ amcthrillers: { off: every } });

    assert.deepEqual(getEffectiveOrder("amcthrillers"), []);
    assert.equal(isChannelAvailableByService("amcthrillers"), false);
    assert.deepEqual(getChannelServiceTags("amcthrillers"), []);
  });

  test("a source switched off still counts for the client's tags only while another source of the tag stays on", () => {

    const catalog = PREDEFINED_CHANNELS["cnn-yttv"];

    assert.ok(catalog, "precondition: the catalog holds cnn-yttv");
    buildOver({ "cnn-own": { ...catalog, channelSelector: "Own Spelling" } });
    setChannelSources({ cnn: { off: ["cnn-yttv"] } });

    assert.equal(getChannelServiceTags("cnn").includes("yttv"), true, "the tag's other source stays on");

    setChannelSources({ cnn: { off: [ "cnn-own", "cnn-yttv" ] } });

    assert.equal(getChannelServiceTags("cnn").includes("yttv"), false, "neither source of the tag stays on");
    assert.equal(getChannelServiceTags("cnn").includes("hulu"), true, "and another tag's source counts");
  });

  test("several named sources lead in the order the channel names them", () => {

    setServiceOrder([ "direct", "hulu", "yttv", "sling" ]);
    setChannelSources({ cnn: { first: [ "cnn-sling", "cnn-yttv" ] } });

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-sling", "cnn-yttv", "cnn", "cnn-hulu" ]);
  });

  test("a repeated name counts once, and a name off the list gives way", () => {

    setServiceOrder([ "direct", "hulu" ]);
    setChannelSources({ cnn: { first: [ "cnn-hulu", "cnn-hulu", "cnn-yttv" ] } });

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn-hulu", "cnn" ]);
  });
});

describe("a catalog channel's own website", () => {

  test("a channel website ranks as Channel Website though its domain carries a tag", () => {

    setServiceOrder([ "direct", "hulu" ]);

    assert.equal(getServiceTagForChannel("e"), "usa", "the entry's own tag stays, because providers and Browse read it");
    assert.equal(getSourceListTag("e"), "direct", "the list reads it as Channel Website");
    assert.deepEqual(getEffectiveOrder("e"), [ "e", "e-hulu" ], "Channel Website leads the list, so the own website leads the channel");
    assert.equal(getChannelServiceTags("e").includes("direct"), true, "the client's copy of availability reads the list tag");
    assert.equal(getChannelServiceTags("e").includes("usa"), false);
  });

  test("a channel website stays eligible when its domain's tag is off the list", () => {

    setServiceOrder(["direct"]);

    assert.deepEqual(getEffectiveOrder("e"), ["e"]);
    assert.equal(isChannelAvailableByService("e"), true);
  });

  test("a channel website's override keeps its original ranking as Channel Website, and the original tunes while its domain's tag is off the list", () => {

    const catalog = PREDEFINED_CHANNELS["usa"];

    assert.ok(catalog, "precondition: the catalog holds usa");
    buildOver({ usa: { ...catalog, url: "https://example.test/mine" } });

    assert.equal(getServiceTagForChannel("usa:predefined"), "usa", "the original's own service");
    assert.equal(getSourceListTag("usa:predefined"), "direct", "and the tag the list ranks it under");

    setServiceOrder([ "direct", "hulu" ]);

    assert.equal(getEffectiveOrder("usa").includes("usa:predefined"), true, "the list leaves out usa and keeps the original");
  });

  test("a subscription service's own site ranks as that service", () => {

    setServiceOrder([ "direct", "yttv" ]);

    assert.equal(getSourceListTag("hbo"), "hbomax");
    assert.deepEqual(getEffectiveOrder("hbo"), ["hbo-yttv"], "a list without HBO Max takes it off, and the service on the list leads");

    setServiceOrder([ "direct", "cox", "hbomax" ]);

    assert.deepEqual(getEffectiveOrder("hbo"), [ "hbo-cox", "hbo" ], "a service ranked above HBO Max leads");
  });

  test("a variant on the channel website's domain under another channel ranks by its tag", () => {

    const onUsa = Object.values(getServiceGroup("cnbc")?.variants ?? []).find((variant) => variant.tag === "usa");

    assert.ok(onUsa, "precondition: the catalog carries a channel on that domain as an ordinary service");
    assert.equal(onUsa.listTag, "usa", "USA Network is a service for a channel that is not its own");
  });
});

describe("a custom source", () => {

  test("leads its channel over the list's own order for its tag, while its service is on the list", () => {

    overrideAmcThrillers();
    setServiceOrder([ "direct", "sling", "hulu" ]);

    assert.deepEqual(getEffectiveOrder("amcthrillers"), [ "amcthrillers", "amcthrillers:predefined" ], "the custom source leads though sling ranks above hulu");
  });

  test("leads under a list not chosen", () => {

    overrideAmcThrillers();

    assert.equal(getFirstSource("amcthrillers"), "amcthrillers");
  });

  test("comes off with its service, and the channel's original tunes while it is eligible", () => {

    overrideAmcThrillers();
    setServiceOrder([ "direct", "sling" ]);

    assert.deepEqual(getEffectiveOrder("amcthrillers"), ["amcthrillers:predefined"]);
    assert.equal(isChannelAvailableByService("amcthrillers"), true, "the original counts as a source");
    assert.equal(getFirstSource("amcthrillers"), "amcthrillers:predefined");
    assert.deepEqual(getChannelServiceTags("amcthrillers").toSorted(), [ "hulu", "sling", "yttv" ], "the custom source reports its real tag, and the original counts");
  });

  test("a URL on no service reads direct and stays", () => {

    const catalog = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(catalog, "precondition: the catalog holds amcthrillers");
    buildOver({ amcthrillers: { ...catalog, url: "https://example.test/mine" } });
    setServiceOrder([ "direct", "yttv" ]);

    assert.equal(getSourceListTag("amcthrillers"), "direct");
    assert.deepEqual(getEffectiveOrder("amcthrillers"), [ "amcthrillers", "amcthrillers-yttv" ]);
  });
});

describe("the walk of a channel's entries on a service", () => {

  test("a real entry beside the original answers ahead of it, and the walk lists both", () => {

    overrideAmcThrillers({ "amcthrillers-own": { canonicalKey: "amcthrillers", channelSelector: "Own Spelling", name: "AMC Thrillers",
      url: PREDEFINED_CHANNELS["amcthrillers"]?.url ?? "" } });

    assert.equal(findServiceEntry("amcthrillers", "sling"), "amcthrillers-own");
    assert.deepEqual(findServiceEntries("amcthrillers", "sling"), [ "amcthrillers:predefined", "amcthrillers-own" ]);
  });

  test("the original alone answers for its service", () => {

    overrideAmcThrillers();

    assert.equal(findServiceEntry("amcthrillers", "sling"), "amcthrillers:predefined");
    assert.deepEqual(findServiceEntries("amcthrillers", "sling"), ["amcthrillers:predefined"]);
  });

  test("a service the channel holds no entry on answers none", () => {

    assert.equal(findServiceEntry("amcthrillers", "hulu"), undefined);
    assert.deepEqual(findServiceEntries("amcthrillers", "hulu"), []);
  });

  test("hasAlternativeService answers for an entry on another service, eligible or not", () => {

    setServiceOrder(["direct"]);

    assert.equal(hasAlternativeService("amcthrillers", "sling"), true, "the yttv variant is off the list and still counts");
    assert.equal(hasAlternativeService("amcthrillers", "hulu"), true);
    assert.equal(hasAlternativeService("no-such-channel", "direct"), false, "a key with one entry on the service holds nothing else");
  });
});

describe("a copy of a source the group holds", () => {

  test("a user-keyed copy of the canonical adds no entry and stays in the group map", () => {

    const catalog = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(catalog, "precondition: the catalog holds amcthrillers");
    buildOver({ "amcthrillers-sling": { ...catalog, canonicalKey: "amcthrillers" } });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => variant.key), [ "amcthrillers", "amcthrillers-yttv" ]);
    assert.equal(getServiceGroup("amcthrillers-sling")?.canonicalKey, "amcthrillers", "the key still resolves to its group");
  });

  test("a user-keyed copy of a catalog variant adds no entry whichever key sorts first, and the variants keep their order", () => {

    const catalog = PREDEFINED_CHANNELS["cnn-hulu"];
    const order = getServiceGroup("cnn")?.variants.map((variant) => variant.key);

    assert.ok(catalog, "precondition: the catalog holds cnn-hulu");
    assert.ok(order?.includes("cnn-hulu"), "precondition: the group lists cnn-hulu");

    buildOver({ "cnn-ahulu": { ...catalog }, "cnn-zhulu": { ...catalog } });

    assert.deepEqual(getServiceGroup("cnn")?.variants.map((variant) => variant.key), order, "neither copy adds a source, and the catalog's entry stays where it sorts");
    assert.equal(getServiceGroup("cnn-ahulu")?.canonicalKey, "cnn", "the key still resolves to its group");
  });

  test("a user-keyed copy of an override's original adds no entry", () => {

    const catalog = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(catalog, "precondition: the catalog holds amcthrillers");
    overrideAmcThrillers({ "amcthrillers-copy": { ...catalog, canonicalKey: "amcthrillers" } });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => variant.key), [ "amcthrillers", "amcthrillers:predefined", "amcthrillers-yttv" ]);
  });

  test("a user-keyed entry with a selector of its own adds an entry", () => {

    const catalog = PREDEFINED_CHANNELS["amcthrillers"];

    assert.ok(catalog, "precondition: the catalog holds amcthrillers");
    buildOver({ "amcthrillers-own": { ...catalog, canonicalKey: "amcthrillers", channelSelector: "Own Spelling" } });

    assert.deepEqual(getServiceGroup("amcthrillers")?.variants.map((variant) => variant.key), [ "amcthrillers", "amcthrillers-own", "amcthrillers-yttv" ]);
  });
});

describe("the walk with sources that probably cannot play", () => {

  let disposeHealthStore: () => Promise<void>;

  beforeEach(async () => {

    // The health store on a clock of its own, so a needs-login mark stamps virtual time and its debounced flush never writes to a real data directory.
    disposeHealthStore = await useHealthStoreOnClock(new TestClock(1700000000000));
  });

  afterEach(async () => {

    await disposeHealthStore();
  });

  /**
   * Records a recent failure of a source under the binding a tune of it reads, as a walk that failed it would.
   * @param sourceKey - The source's key.
   */
  function failRecently(sourceKey: string): void {

    const channel = getResolvedChannel(sourceKey);

    assert.ok(channel, "precondition: the source resolves");
    recordSourceFailure({ channel, phrase: "did not find the channel", sourceKey });
  }

  test("moves a source whose site needs login and one that failed recently after the rest, each part in its rank order", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);
    markSignInNeedsLogin({ domain: "cnn.com", kind: "site" });
    failRecently("cnn-hulu");

    assert.deepEqual(readTuneWalk("cnn"), { first: "cnn", ranked: false, walk: [ "cnn-yttv", "cnn", "cnn-hulu" ] },
      "the head of the rank stays the website, tried after YouTube TV");
    assert.deepEqual(getDemotionReasons("cnn"), ["needsLogin"]);
    assert.deepEqual(getDemotionReasons("cnn-hulu"), ["failedRecently"]);
    assert.deepEqual(getDemotionReasons("cnn-yttv"), []);
  });

  test("moves a source whose sign-in record needs login after the rest", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);

    assert.deepEqual(getSourceSignInSubject("cnn-hulu"), { id: "hulu", kind: "signIn" }, "precondition: the Hulu source's subject is Hulu's sign-in record");

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    assert.deepEqual(readTuneWalk("cnn"), { first: "cnn", ranked: false, walk: [ "cnn", "cnn-yttv", "cnn-hulu" ] }, "the Hulu source is tried last");
    assert.deepEqual(getDemotionReasons("cnn-hulu"), ["needsLogin"], "for its sign-in's login");
    assert.deepEqual(getDemotionReasons("cnn"), [], "while the website, on a site of its own, stays");
  });

  test("leaves the rank and its head unmoved, so the record, the filter and the bindings read the source the user ranked first", () => {

    setServiceOrder([ "direct", "hulu", "yttv" ]);
    markSignInNeedsLogin({ domain: "cnn.com", kind: "site" });

    assert.deepEqual(getEffectiveOrder("cnn"), [ "cnn", "cnn-hulu", "cnn-yttv" ]);
    assert.equal(getFirstSource("cnn"), "cnn");
  });

  test("moves nothing with no list saved or for a variant key, each walking its head alone", () => {

    markSignInNeedsLogin({ domain: "cnn.com", kind: "site" });
    failRecently("cnn-hulu");

    assert.deepEqual(readTuneWalk("cnn").walk, ["cnn"], "with no list the walk is its head alone, though the head needs a login");

    setServiceOrder([ "direct", "hulu", "yttv" ]);

    assert.deepEqual(readTuneWalk("cnn-hulu").walk, ["cnn-hulu"], "a URL naming a source tunes that source, though it failed recently");
  });

  test("never moves an untracked source for its service's login, and moves it when it failed recently", () => {

    overrideAmcThrillers();
    setServiceOrder([ "direct", "sling", "hulu" ]);

    assert.deepEqual(getSourceSignInSubject("amcthrillers"), { id: "hulu", kind: "signIn" }, "precondition: the custom source's subject is Hulu's sign-in record");

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    assert.deepEqual(getDemotionReasons("amcthrillers"), [], "the custom source's login is tracked by nothing");
    assert.deepEqual(readTuneWalk("amcthrillers").walk, [ "amcthrillers", "amcthrillers:predefined" ], "so it stays first");

    failRecently("amcthrillers");

    assert.deepEqual(readTuneWalk("amcthrillers").walk, [ "amcthrillers:predefined", "amcthrillers" ], "while its own failure moves it last");
  });

  describe("a service at its stream limit, with the production stream reader registered", () => {

    beforeEach(() => {

      setServiceStreamReader(serviceStreamReader);
    });

    test("moves a source on a domain a held-none mark holds after the rest, which needs no stream registered", () => {

      setServiceOrder([ "direct", "hulu", "yttv" ]);
      recordStreamLimit({ domain: getSourceDomain("cnn-hulu"), held: 0 });

      assert.deepEqual(readTuneWalk("cnn"), { first: "cnn", ranked: false, walk: [ "cnn", "cnn-yttv", "cnn-hulu" ] }, "Hulu is tried last, the head of the rank unmoved");
      assert.deepEqual(getDemotionReasons("cnn-hulu"), ["atLimit"]);
    });

    test("asks the held count only for a domain a limit is known for, so a service with none costs no read of the registry", () => {

      const asked: string[] = [];

      setServiceStreamReader({ ...serviceStreamReader, heldCount: (domain, omitStreamId): number => {

        asked.push(domain);

        return serviceStreamReader.heldCount(domain, omitStreamId);
      } });
      setServiceOrder([ "direct", "directv", "hulu" ]);

      assert.deepEqual(readTuneWalk("abc").walk, [ "abc", "abc-directv", "abc-hulu" ], "with no stream held nothing moves");
      assert.deepEqual(asked, [getSourceDomain("abc-directv")], "and the count is asked once, for the one service that declares a limit");
    });
  });
});
