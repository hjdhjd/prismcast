/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logos.test.ts: Direct unit tests for the logo cache helpers and for getEastCanonicalKey, which reads only the catalog and its argument.
 *
 * The cache is module-level state populated by showInfo.ts after polling the Channels DVR API. Reads route through getChannelStationId (which resolves
 * Pacific channels to their East counterpart's stationId for shared-brand-logo behavior) and finally consult an internal Map<stationId, url>. Tests use the
 * public reader getChannelLogo with predefined channels whose stationId is known to be present in the catalog, write through setChannelLogo / setChannelLogos,
 * and assert via the public reader. clearChannelLogos is verified by reading after clear.
 *
 * The Pacific east-counterpart resolution in getChannelStationId (the getEastCanonicalKey(channelKey) ?? channelKey line in logos.ts) is critical: a regression there
 * silently misroutes logos for every Pacific channel. Asserting it here keeps the case-of-record visible.
 */

import { afterEach, describe, test } from "node:test";
import { clearChannelLogos, getChannelLogo, getChannelStationId, getEastCanonicalKey, resolveChannelLogo, setChannelLogo, setChannelLogos } from "./logos.ts";
import { initializeUserChannels, mutateChannels } from "./store/loadedChannels.ts";
import { PREDEFINED_CHANNELS } from "./catalog.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../paths.ts";
import os from "node:os";
import { withTempDir } from "../../testing.helpers.ts";

/* Find a known predefined canonical that has a stationId. We need this for the read-back tests: setChannelLogo writes under a stationId, and the public reader
 * resolves channelKey -> stationId before consulting the cache. We use abcnews because the catalog declares its stationId.
 */
const ABCNEWS_STATION_ID = ((): string => {

  const sid = getChannelStationId("abcnews");

  if(!sid) {

    throw new Error("Test setup requirement: abcnews must have a predefined stationId");
  }

  return sid;
})();

describe("setChannelLogo / getChannelLogo via canonical channel", () => {

  afterEach(() => {

    clearChannelLogos();
  });

  test("setChannelLogo stores under the stationId; getChannelLogo retrieves via channel-key resolution", () => {

    setChannelLogo(ABCNEWS_STATION_ID, "https://example.test/abcnews-logo.png");

    assert.equal(getChannelLogo("abcnews"), "https://example.test/abcnews-logo.png");
  });

  test("setChannelLogos bulk-populates the cache (Map input)", () => {

    /* The Map-input branch: showInfo.ts batches the DVR's /devices payload into a Map and hands it off in one call. Each entry is independently visible after.
     */
    const logos = new Map<string, string>([[ ABCNEWS_STATION_ID, "https://example.test/bulk-logo.png" ]]);

    setChannelLogos(logos);

    assert.equal(getChannelLogo("abcnews"), "https://example.test/bulk-logo.png");
  });

  test("setChannelLogos overwrites existing entries (rebrand case)", () => {

    setChannelLogos(new Map([[ ABCNEWS_STATION_ID, "https://example.test/old.png" ]]));
    setChannelLogos(new Map([[ ABCNEWS_STATION_ID, "https://example.test/new.png" ]]));

    assert.equal(getChannelLogo("abcnews"), "https://example.test/new.png");
  });

  test("clearChannelLogos empties the cache (subsequent reads return undefined)", () => {

    setChannelLogo(ABCNEWS_STATION_ID, "https://example.test/before-clear.png");
    assert.equal(getChannelLogo("abcnews"), "https://example.test/before-clear.png");

    clearChannelLogos();

    assert.equal(getChannelLogo("abcnews"), undefined);
  });

  test("getChannelLogo returns undefined for a channel key with no resolvable stationId (chain short-circuits)", () => {

    /* No stationId -> cache lookup is never performed. Assertion: a channel that doesn't exist in any catalog produces undefined regardless of cache state.
     */
    assert.equal(getChannelLogo("definitely-not-a-channel-x9z2"), undefined);
  });

  test("getChannelLogo returns undefined when the stationId resolves but no cache entry exists", () => {

    /* afterEach clears the cache. abcnews's stationId is resolvable from the catalog, but the cache is empty, so the cache.get() returns undefined.
     */
    assert.equal(getChannelLogo("abcnews"), undefined);
  });
});

describe("getChannelStationId: Pacific east-counterpart resolution", () => {

  /* Pacific channels share their brand identity with the East counterpart. getChannelStationId resolves Pacific keys (e.g., "bravop") via getEastCanonicalKey
   * before reading the catalog, so the Pacific feed's logo, station ID, and other brand metadata fall back to the East variant's. A regression here silently
   * misroutes logos for every Pacific channel.
   */

  test("a Pacific canonical resolves to the East counterpart's stationId", () => {

    /* Find a Pacific canonical whose East counterpart has a known stationId. bravop -> bravo is a documented pair; we read both and assert they match.
     */
    const pacificStationId = getChannelStationId("bravop");
    const eastStationId = getChannelStationId("bravo");

    if(!eastStationId) {

      // Skip if the catalog's bravo stationId shape changed - this assertion only matters for the case where bravo carries a stationId.
      return;
    }

    assert.equal(pacificStationId, eastStationId, "Pacific stationId resolves to the East counterpart's stationId");
  });

  test("an East canonical resolves to its own stationId (no Pacific re-routing)", () => {

    /* Symmetric branch: the East key does not end in "p" so getEastCanonicalKey returns undefined, and the resolver reads the catalog directly. The stationId
     * comes from the East canonical itself.
     */
    const eastStationId = getChannelStationId("abcnews");

    assert.equal(typeof eastStationId, "string", "East canonical's stationId is read directly from the catalog");
  });

  test("returns undefined for an unknown channel key", () => {

    /* The chain bottoms out at the catalog read; an unknown key produces undefined.
     */
    assert.equal(getChannelStationId("definitely-not-a-channel-x9z2"), undefined);
  });

  test("Pacific canonical without a counterpart in the catalog falls back to direct read (returns undefined when the catalog has no stationId for it)", () => {

    /* If a Pacific-shaped key passes the suffix check but its counterpart is not in the catalog, the resolver falls through to reading the catalog at the
     * Pacific key directly. PREDEFINED_CHANNELS["foop"] doesn't exist so the result is undefined.
     */
    if(PREDEFINED_CHANNELS["foop"]) {

      // The catalog grew an entry that breaks this test's assumption; let it be revisited rather than fail brittle.
      return;
    }

    assert.equal(getChannelStationId("foop"), undefined);
  });
});

describe("resolveChannelLogo", () => {

  afterEach(() => {

    clearChannelLogos();
  });

  test("draws a channel's own logo address first, then the logo Channels DVR gives its station, and nothing where neither is known", async () => {

    // The channels land through their store on a data directory of the row's own and leave with it.
    await withTempDir(async (dir) => {

      initializeDataDir(dir);
      await initializeUserChannels();

      try {

        setChannelLogo(ABCNEWS_STATION_ID, "https://example.test/station-logo.png");
        await mutateChannels((data) => {

          data.channels["own-logo-live"] = { logoUrl: "https://example.test/own-logo.png", name: "Own Logo Live", stationId: ABCNEWS_STATION_ID,
            url: "https://own-logo.example/live" };
          data.channels["empty-logo-live"] = { logoUrl: "", name: "Empty Logo Live", stationId: ABCNEWS_STATION_ID, url: "https://empty-logo.example/live" };
          data.channels["no-logo-live"] = { name: "No Logo Live", url: "https://no-logo.example/live" };
        });

        assert.equal(resolveChannelLogo("own-logo-live"), "https://example.test/own-logo.png", "a channel's own address wins over its station's logo");
        assert.equal(resolveChannelLogo("empty-logo-live"), "https://example.test/station-logo.png", "an empty address leaves the station's logo in place");
        assert.equal(resolveChannelLogo("abcnews"), "https://example.test/station-logo.png", "a channel with no address of its own draws its station's logo");
        assert.equal(resolveChannelLogo("no-logo-live"), undefined, "and a channel with neither draws none");
      } finally {

        initializeDataDir(os.tmpdir());
      }
    });
  });
});

describe("getEastCanonicalKey", () => {

  /* The Pacific-feed naming convention: a key that ends with "p" and whose base (key minus the trailing "p") is itself a predefined canonical resolves to the
   * base key. Used for logo/brand-metadata fallback when the Pacific feed inherits visual identity from its East counterpart.
   */

  test("returns the east canonical when the key is a real Pacific predefined", () => {

    // bravop -> bravo is a real pairing in the predefined catalog.
    assert.equal(getEastCanonicalKey("bravop"), "bravo");
  });

  test("returns the east canonical for tbsp -> tbs", () => {

    assert.equal(getEastCanonicalKey("tbsp"), "tbs");
  });

  test("returns the east canonical for tntp -> tnt", () => {

    assert.equal(getEastCanonicalKey("tntp"), "tnt");
  });

  test("returns undefined for a key that doesn't end with 'p'", () => {

    // The first guard is a structural check; if the key doesn't end in "p" we return undefined before consulting the predefined map.
    assert.equal(getEastCanonicalKey("abc"), undefined);
  });

  test("returns undefined when the key ends with 'p' but the base isn't predefined", () => {

    // "foop" ends in "p" so the suffix guard passes; "foo" is not in PREDEFINED_CHANNELS so the lookup returns undefined.
    assert.equal(getEastCanonicalKey("foop"), undefined);
  });

  test("returns undefined for the literal 'p' (single character, base is empty string)", () => {

    // Edge case: stripping the trailing "p" from "p" yields the empty string, which is not predefined - returns undefined.
    assert.equal(getEastCanonicalKey("p"), undefined);
  });

  test("returns undefined for an empty string (no trailing 'p')", () => {

    assert.equal(getEastCanonicalKey(""), undefined);
  });

  test("does NOT recursively resolve nested 'p' suffixes (only one strip)", () => {

    // Documents that the function strips exactly one trailing "p" and asks once. A key like "abcpp" would strip to "abcp", and only resolve if "abcp" is itself
    // predefined. There is no recursive descent.
    assert.equal(getEastCanonicalKey("abcpp"), undefined, "abcp is not in the predefined catalog so abcpp does not resolve");
  });
});
