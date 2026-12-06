/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * catalog.helpers.test.ts: Tests for the page-test catalog swap. The file swaps the catalog in first, as every page-test file does, and reads the catalog, the
 * channel listing and the row check through dynamic imports after it, so each row asserts what a page-test file's PrismCast modules see.
 */

import { PAGE_TEST_CHANNEL_KEYS, checkPageTestCatalogRows, pageTestCatalogActive, usePageTestCatalog } from "./catalog.helpers.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const catalog = await import("../../src/config/channels/catalog.ts");
const { createIntegrationContext, initializePersistence } = await import("./integration.helpers.ts");
const { getChannelListing } = await import("../../src/config/channels/userChannels.ts");

// A page's channel display row for a key, the markup the row check counts.
const displayRow = (key: string): string => "<tr id=\"display-row-" + key + "\"><td></td></tr>";

describe("usePageTestCatalog - the swapped catalog", () => {

  test("holds each listed channel and nothing outside the listed channels and their service variants", () => {

    const listed = new Set(PAGE_TEST_CHANNEL_KEYS);

    for(const key of PAGE_TEST_CHANNEL_KEYS) {

      assert.ok(key in catalog.PREDEFINED_CHANNELS, "the swapped catalog should hold " + key);
    }

    for(const [ key, channel ] of Object.entries(catalog.PREDEFINED_CHANNELS)) {

      assert.ok(listed.has(key) || listed.has(channel.canonicalKey ?? ""), "the swapped catalog should hold only listed channels and their variants, and holds " + key);
    }

    assert.equal(catalog.CHANNELS, catalog.PREDEFINED_CHANNELS, "CHANNELS and PREDEFINED_CHANNELS should be the one subset");
  });

  test("carries a listed channel's service variants beside it, abc's among them", () => {

    const variants = Object.values(catalog.PREDEFINED_CHANNELS).filter((channel) => (channel.canonicalKey === "abc"));

    assert.ok(variants.length > 0, "abc should carry at least one service variant in the swapped catalog");
  });

  test("re-exports the rest of the real catalog module", () => {

    assert.ok(catalog.PREDEFINED_TAGS.length > 0, "the tag vocabulary should be the real one");
    assert.equal(typeof catalog.isTimezoneSpecificSelector, "function", "the selector helper should be the real one");
  });

  test("a repeat call changes nothing", async () => {

    const keys = Object.keys(catalog.PREDEFINED_CHANNELS);

    usePageTestCatalog();

    const again = await import("../../src/config/channels/catalog.ts");

    assert.ok(pageTestCatalogActive, "the swap should still be active");
    assert.equal(again, catalog, "an import after the repeat call should answer the same catalog module");
    assert.deepEqual(Object.keys(again.PREDEFINED_CHANNELS), keys, "the swapped channel map should hold the keys it held before the repeat call");
  });

  test("the channel listing the app renders holds exactly the listed channels", async () => {

    await using ctx = await createIntegrationContext();

    await initializePersistence(ctx);

    assert.deepEqual(getChannelListing().map(({ key }) => key).toSorted(), PAGE_TEST_CHANNEL_KEYS.toSorted(),
      "the listing should hold exactly the page-test channels, read through the same catalog the app's modules import");
  });
});

describe("checkPageTestCatalogRows", () => {

  test("passes a page holding a display row for each listed channel", () => {

    assert.doesNotThrow(() => checkPageTestCatalogRows(PAGE_TEST_CHANNEL_KEYS.map(displayRow).join("")));
  });

  test("throws on a page holding one display row more than the catalog lists", () => {

    const html = [ ...PAGE_TEST_CHANNEL_KEYS, "extra" ].map(displayRow).join("");

    assert.throws(() => checkPageTestCatalogRows(html), /imports every PrismCast module dynamically after usePageTestCatalog\(\)/);
  });
});
