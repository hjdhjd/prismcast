/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: HBO Max provider module. Reads the "Everything You Love From HBO" rail on the /channels hub for live linear channel watch paths, on the shared
 * channel hub factory in wbdHub.ts.
 */

import { ProfilePickerError, waitPastProfilePicker } from "../../browser/page/profilePicker.ts";
import type { WbdHubRead, WbdHubReadOptions } from "../wbdHub.ts";
import { settleGuideRead, untilSelector, waitOnGuide } from "../../browser/tuning/shared.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Page } from "puppeteer-core";
import type { ProviderModule } from "../../types/index.ts";
import { createWbdHubProvider } from "../wbdHub.ts";
import { evaluateWithAbort } from "../../utils/index.ts";
import { hboSignIn as signIn } from "./signIn.ts";

// The /channels hub URL where HBO Max surfaces all live linear channels, and the one page the channel rail is read from. It is the factory's hub: discovery lands
// here through provider.guideUrl, which withProviderGuidePage loads before it walks, and a tune lands here through the strategy's navigator, so this is the single
// landing URL for tuning and discovery alike, and a profile screen's pass loads it back.
const HBO_CHANNELS_URL = "https://play.hbomax.com/channels";

/**
 * Reads the channel tiles the rail holds now. Each tile contains an anchor with the watch URL and a backup text paragraph with the channel name, and a tile with no
 * name yet is one the read does not keep.
 * @param page - The Puppeteer page object, on the /channels hub.
 * @param railSelector - The rail section's selector.
 * @returns The channel names and watch paths the tiles carry.
 */
async function readHboRailTiles(page: Page, railSelector: string): Promise<{ name: string; watchPath: string }[]> {

  return evaluateWithAbort(page, (selector: string): { name: string; watchPath: string }[] => {

    const rail = document.querySelector(selector);

    if(!rail) {

      return [];
    }

    const results: { name: string; watchPath: string }[] = [];

    for(const anchor of Array.from(rail.querySelectorAll("a"))) {

      const nameEl = anchor.querySelector("p[aria-hidden=\"true\"]");

      if(!nameEl) {

        continue;
      }

      const name = (nameEl.textContent || "").trim();

      if(name.length === 0) {

        continue;
      }

      const href = anchor.getAttribute("href");

      // Validate that the href points to a live channel watch page. Watch URLs follow the pattern /channel/watch/{channelUUID}/{programUUID}.
      if(href?.includes("/channel/watch/")) {

        results.push({ name, watchPath: href });
      }
    }

    return results;
  }, [railSelector]);
}

/**
 * Reads all channels from the "Everything You Love From HBO" rail on the /channels hub. The rail section contains tiles for each live linear channel, each with
 * a `<p aria-hidden="true">` element containing the channel name and an `<a>` whose href points to the watch page. Returns all discovered channels so the factory
 * can populate the cache in bulk. The rail lists no channel as outside the account's plan, since every tile it keeps links to a watch page.
 * @param page - The Puppeteer page object, expected to be on https://play.hbomax.com/channels.
 * @param options - The clock the read's waits, its settle and a load back from the profile screen run on, and the navigator that load back takes. See
 *   WbdHubReadOptions.
 * @returns Whether the rail section was present, all discovered channel names and watch paths, no refused channel, and whether the rail's tile count held.
 */
async function readHboChannelRail(page: Page, { clock, navigate }: WbdHubReadOptions): Promise<WbdHubRead> {

  const HBO_RAIL_SELECTOR = "section[data-testid=\"channels-hub-page-everything-you-love-hbo-rail-us_rail\"]";

  /* Wait for the HBO channel rail section to appear. If it doesn't appear, the page structure may have changed or the user's HBO Max subscription may not be
   * active. The wait passes the "Who's watching?" screen HBO Max can route to first, loading the hub back through the strategy's own navigator under the
   * navigation timeout once a profile is chosen. A profile screen the pass could not answer ends the read on the pass's own error rather than as a missing rail,
   * which a tune's guide retry or a walk's incomplete-walk retry would answer by loading the same screen again. The rail waits through the shared guide wait, the
   * pass's race ending a wait it superseded beside the tune's stream: on a tune for the video timeout, and on a background read while the hub makes progress, up
   * to the walk's budget.
   */
  try {

    await waitPastProfilePicker(page, { clock, navigate: async (url: string) => navigate(page, url, { ceilingMs: CONFIG.streaming.navigationTimeout, clock }),
      url: HBO_CHANNELS_URL, wait: async (signal: AbortSignal) => waitOnGuide({ clock, describe: "the HBO Max channel rail", page,
        ready: untilSelector(page, HBO_RAIL_SELECTOR), signal }) });
  } catch(error) {

    if(error instanceof ProfilePickerError) {

      throw error;
    }

    return { channels: [], found: false, refused: [], settled: false };
  }

  // The rail uses lazy loading via IntersectionObserver - tile content only populates when the rail is visible in the viewport. The rail section element appears
  // immediately with skeleton PhantomTile placeholders, but the actual channel tiles (with names and watch URLs) are fetched asynchronously after the rail scrolls
  // into view. We scroll the rail into view and then wait for anchor elements to appear, indicating the tiles have loaded.
  await evaluateWithAbort(page, (selector: string): void => {

    document.querySelector(selector)?.scrollIntoView({ behavior: "instant", block: "center" });
  }, [HBO_RAIL_SELECTOR]);

  try {

    // This second wait only needs to catch the lazy-loaded tile content populating after the scroll above; the rail section itself already exists, so a
    // short, fixed five-second budget is sufficient here, unlike CONFIG.streaming.videoTimeout used above for the section's initial appearance. It goes through the
    // shared guide wait so it ends with a tune's stream.
    await waitOnGuide({ clock, describe: "the HBO Max channel rail's first tile", page, ready: untilSelector(page, HBO_RAIL_SELECTOR + " a"), windowMs: 5000 });
  } catch {

    return { channels: [], found: false, refused: [], settled: false };
  }

  /* Read the tiles until the count of those the read keeps has held for the settle's quiet window. The wait above resolves the instant the FIRST anchor appears, while
   * the IntersectionObserver-driven lazy load is still filling in tiles, so a read taken at that moment can be non-empty yet partial - and the cache population
   * downstream trusts a settled read to BE the current rail, so a partial read would shrink the cache on ordinary tuning traffic. A wait that gives up answers what it
   * last read, unmarked. A tune races the whole playback initialization against channelPlayback.ts's 45-second deadline. On a page with no profile screen this read's
   * worst case - the section wait and the settle each at the video timeout, and the five-second tile wait - leaves that deadline room. A page that shows the screen adds
   * the passes the wait races, each bounded by its own ceilings and a load back under the navigation timeout, and the section wait taken again after each, which together
   * can outrun the deadline; the deadline then ends the tune as it ends any overrun, and a pass that fails ends it sooner on its own error.
   */
  const { rows: channels, settled } = await settleGuideRead({ clock, describe: "the HBO Max channel rail to fill in", page,
    read: async (): Promise<{ name: string; watchPath: string }[]> => readHboRailTiles(page, HBO_RAIL_SELECTOR) });

  return { channels, found: true, refused: [], settled };
}

// HBO Max's module on the shared hub factory. The /channels hub contains an "Everything You Love From HBO" rail showing the current live linear channels (e.g.,
// HBO, HBO Hits) as tiles, and the hboGrid strategy reads the rail for the watch URL matching the channelSelector name and navigates to it.
export const hboProvider: ProviderModule = createWbdHubProvider({

  debugCategory: "tuning:hbo",
  hubName: "HBO channel rail",
  hubUrl: HBO_CHANNELS_URL,
  profileDescription: "HBO Max with live channel rail selection. Set Channel Selector to the channel name (e.g., HBO, HBO Hits).",
  profileName: "hboMax",
  profileSummary: "HBO Max (live channels, needs selector)",
  readHub: readHboChannelRail,
  signIn,
  strategyName: "hboGrid"
});
