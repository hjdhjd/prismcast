/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * catalog.helpers.ts: The page-test catalog, a real subset of the builtin channel list that the browser page tests render in place of the whole list. The landing
 * page renders a display row for every builtin channel, and parsing those rows into the synthetic DOM is most of what a page test spends, so a page test serves
 * the same page over a few channels instead. The page stays production's own rendering: the subset is the catalog's own definitions, each
 * listed channel with its service variants, so the rows, the channel counts, the scope, HDHomeRun and tag counts, the selector data and the server's patches
 * are all derived from one catalog and agree with each other.
 *
 * The swap is a module load hook (module.registerHooks) that answers the catalog module's URL with a module re-exporting the real catalog, loaded beneath it under
 * a URL of its own, with the channel map narrowed to the subset. No production module changes, and the hook lives only in the process that registers it, because
 * each test file runs in its own process. A hook reaches only the modules loaded after it is registered, and a file's static imports all load before its first
 * statement runs, so a page-test file calls usePageTestCatalog() as its first statement and takes every value import of PrismCast through a dynamic import
 * after it. A PrismCast module imported ahead of the swap loads the whole catalog for the process, and the row check createDomTestContext runs on every page
 * it fetches then fails the file's first page test.
 *
 * The stylesheet cascade audit keeps the whole list: it judges each rule against every element the page renders, so it needs every variant of a channel row the
 * whole catalog renders, and a page over a subset would leave rules unjudged.
 */

import type { LoadFnOutput } from "node:module";
import { registerHooks } from "node:module";

// The builtin channels a page test renders, each with its service variants. A page test reads a builtin channel by key only from this list.
export const PAGE_TEST_CHANNEL_KEYS: readonly string[] = [ "abc", "ae", "cnn", "nbc" ];

// The URL every PrismCast module imports the catalog at, and the URL the swapped module loads the real catalog under. The query makes the real catalog a module
// of its own beneath the swap, so the process holds the real definitions once and every consumer of the catalog reads the subset.
const CATALOG_URL = new URL("../../src/config/channels/catalog.ts", import.meta.url).href;
const FULL_CATALOG_URL = CATALOG_URL + "?catalog=full";

// The swapped catalog module: every export of the real one, with the channel map narrowed to the listed channels and the variants whose canonical is listed.
const SUBSET_SOURCE = "import { CHANNELS as all } from " + JSON.stringify(FULL_CATALOG_URL) + ";\n" +
  "export * from " + JSON.stringify(FULL_CATALOG_URL) + ";\n" +
  "const keys = new Set(" + JSON.stringify(PAGE_TEST_CHANNEL_KEYS) + ");\n" +
  "const subset = Object.fromEntries(Object.entries(all).filter(([ key, channel ]) => keys.has(key) || keys.has(channel.canonicalKey)));\n" +
  "export { subset as CHANNELS, subset as PREDEFINED_CHANNELS };\n";

// The opening of a channel display row, which the channel table renders once for each channel its listing holds.
const DISPLAY_ROW_OPENING = /<tr id="display-row-/g;

/**
 * Indicates whether this process swapped the page-test catalog in for the builtin channel list.
 */
export let pageTestCatalogActive = false;

/**
 * Swaps the page-test catalog in for the builtin channel list, for every PrismCast module this process loads from here on. The hook is registered once per
 * process, so a repeat call is a no-op.
 */
export function usePageTestCatalog(): void {

  if(pageTestCatalogActive) {

    return;
  }

  registerHooks({

    load(url, context, nextLoad): LoadFnOutput {

      if(url !== CATALOG_URL) {

        return nextLoad(url, context);
      }

      return { format: "module", shortCircuit: true, source: SUBSET_SOURCE };
    }
  });

  pageTestCatalogActive = true;
}

/**
 * Proves a served page renders the page-test catalog once the swap is active: a page holding more channel display rows than the catalog lists was rendered over
 * the whole builtin list, by a PrismCast module loaded before the swap. A process that never swapped the catalog in passes every page.
 * @param html - The served page's HTML.
 */
export function checkPageTestCatalogRows(html: string): void {

  if(!pageTestCatalogActive) {

    return;
  }

  const rows = html.match(DISPLAY_ROW_OPENING)?.length ?? 0;

  if(rows > PAGE_TEST_CHANNEL_KEYS.length) {

    throw new Error("A page-test file imports every PrismCast module dynamically after usePageTestCatalog(), because a module loaded before the swap renders the " +
      "whole builtin channel list, and this page renders " + String(rows) + " channel rows where the page-test catalog lists " + String(PAGE_TEST_CHANNEL_KEYS.length) +
      ".");
  }
}
