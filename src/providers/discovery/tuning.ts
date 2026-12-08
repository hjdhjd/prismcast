/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: Discovery Networks provider module. Reads the rails of the /schedule hub, one live channel tile each, for the channels' watch paths, on the shared
 * channel hub factory in wbdHub.ts.
 */

import { LOG, evaluateWithAbort } from "../../utils/index.ts";
import type { Nullable, ProviderModule } from "../../types/index.ts";
import type { WbdHubRead, WbdHubReadOptions, WbdHubTile } from "../wbdHub.ts";
import { settleGuideRead, untilRead, untilSelector, waitOnGuide } from "../../browser/tuning/shared.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { createWbdHubProvider } from "../wbdHub.ts";
import { discoverySignIn as signIn } from "./signIn.ts";

// The /schedule hub, where Discovery Networks lists its live channels and the one page they are read from. It is the factory's hub: discovery lands here through
// provider.guideUrl, and a tune lands here through the strategy's navigator.
const DISCOVERY_SCHEDULE_URL = "https://play.discovery.com/schedule";

// A rail section of the schedule. Each holds one tile, the channel's live program, whose anchor links to the channel's watch page, to the TV provider picker on a
// signed-out page, or to the plan's offer for a channel the account's plan leaves out.
const SCHEDULE_RAIL = "section[data-testid^=\"schedule-page-multilevel-\"]";

// The window a rail's tile is waited for once the rail is in view, in milliseconds. A rail renders its tile as it scrolls into view, so a tile that has not shown
// in this long belongs to a rail that is not going to render, and the read ends there rather than waiting out every rail after it.
const RAIL_TILE_WINDOW_MS = 5000;

// How often a rail's tile is read while the read waits for it to show, in milliseconds.
const RAIL_TILE_CADENCE_MS = 100;

// The schedule's own loading indicator, which the page shows from its load until the last part of the schedule has rendered its rails.
const SCHEDULE_LOADING = "[data-testid=\"loadingIndicator\"]";

// The window the loading indicator is waited out for once a tile shows, in milliseconds. The parts of the schedule arrive within a moment of each other, so an
// indicator still standing this long marks a load that is not going to finish, and the read goes on without the proof that it saw every part.
const SCHEDULE_LOADING_WINDOW_MS = 5000;

// What a rail's tile carries: the link its anchor holds and the name the anchor shows.
interface ScheduleTile {

  readonly href: string;
  readonly name: string;
}

/**
 * Reads the schedule's rail sections in document order, each as the data-testid it carries.
 * @param selector - The rail sections' selector.
 * @returns Each rail's data-testid.
 */
function readScheduleRails(selector: string): string[] {

  return Array.from(document.querySelectorAll(selector), (rail) => rail.getAttribute("data-testid") ?? "");
}

/**
 * Reads whether the schedule still shows its loading indicator.
 * @param selector - The loading indicator's selector.
 * @returns True while the indicator is in the page.
 */
function isScheduleLoading(selector: string): boolean {

  return document.querySelector(selector) !== null;
}

/**
 * Brings one schedule rail into view, which is what makes the rail render its tile.
 * @param selector - The rail sections' selector.
 * @param index - The rail's position in document order.
 */
function scrollScheduleRail(selector: string, index: number): void {

  document.querySelectorAll(selector)[index]?.scrollIntoView({ behavior: "instant", block: "center" });
}

/**
 * Reads the tile one schedule rail holds. A rail whose anchor shows no name yet reads as a rail with no tile.
 * @param selector - The rail sections' selector.
 * @param index - The rail's position in document order.
 * @returns The link the rail's anchor holds and the name it shows, or null while the rail holds no named anchor.
 */
function readScheduleTile(selector: string, index: number): Nullable<ScheduleTile> {

  const anchor = document.querySelectorAll(selector)[index]?.querySelector("a");
  const name = anchor?.querySelector("p[aria-hidden=\"true\"]")?.textContent.trim() ?? "";

  if(!anchor || (name.length === 0)) {

    return null;
  }

  return { href: anchor.getAttribute("href") ?? "", name };
}

/**
 * Brings one rail into view and reads its tile, waiting for the tile through the shared guide wait under the rail's own window, so the wait ends with a tune's
 * stream as every guide wait does.
 * @param page - The Puppeteer page object, on the schedule.
 * @param index - The rail's position in document order.
 * @param clock - The clock the read's waits run on.
 * @returns The rail's tile, or null when none showed within the window.
 */
async function readRailTile(page: Page, index: number, clock: Clock): Promise<Nullable<ScheduleTile>> {

  await evaluateWithAbort(page, scrollScheduleRail, [ SCHEDULE_RAIL, index ], { clock });

  try {

    return await waitOnGuide({ clock, describe: "the Discovery Networks schedule rail's tile", page, ready: untilRead({ cadenceMs: RAIL_TILE_CADENCE_MS, clock,
      read: async (): Promise<Nullable<ScheduleTile>> => evaluateWithAbort(page, readScheduleTile, [ SCHEDULE_RAIL, index ], { clock }),
      until: (tile: Nullable<ScheduleTile>): boolean => tile !== null }), windowMs: RAIL_TILE_WINDOW_MS });
  } catch {

    return null;
  }
}

/**
 * Reads every channel the schedule lists. Each rail holds one tile, the live one, and a rail renders its tile only once it is in view, so the read visits the
 * rails one at a time in document order: it brings the rail into view, waits for its tile and reads it. A tile linking to a watch page is a channel to cache,
 * one linking to the plan's offer names a channel the account's plan leaves out, and one linking to the TV provider picker is the signed-out schedule, which the
 * read keeps nowhere and the sign-in record's wall reads.
 *
 * The schedule arrives in parts, and a rail count can hold between one part and the next, so the read first waits out the page's own loading indicator, which
 * stands until the last part has rendered its rails. Nor does it work from the rail list it read first: once every rail it knows of is visited, it settles
 * the rail count, visits any rail that arrived meanwhile, and ends when a settle finds none left. Rails below the first screen render only once in view, so no
 * held tile count could prove the read whole: the read is settled only when the indicator went, every rail was visited and gave a tile, and the closing settle
 * held with none unvisited. A read short of that answers what it read, unmarked, so it replaces no complete lineup and reaches no saved lineup.
 * @param page - The Puppeteer page object, expected to be on https://play.discovery.com/schedule.
 * @param options - The clock the read's waits and settles run on. See WbdHubReadOptions.
 * @returns Whether the schedule rendered, the channels with a watch path, the channels the plan leaves out, and whether the read proved it saw every rail.
 */
async function readDiscoverySchedule(page: Page, { clock }: WbdHubReadOptions): Promise<WbdHubRead> {

  const missing: WbdHubRead = { channels: [], found: false, refused: [], settled: false };

  // Wait for a tile rather than for a rail alone, because the rail sections can stand before any of them holds a tile. The wait is the shared guide wait: on a
  // tune for the video timeout, and on a background read while the schedule makes progress, up to the walk's budget.
  try {

    await waitOnGuide({ clock, describe: "the Discovery Networks schedule's first tile", page, ready: untilSelector(page, SCHEDULE_RAIL + " a") });
  } catch {

    return missing;
  }

  // Wait out the schedule's loading indicator before the rail list is read, so the list holds every part's rails. An indicator still standing at the window's end
  // leaves the read unmarked, because nothing then says the list is whole.
  let loaded = true;

  try {

    await waitOnGuide({ clock, describe: "the Discovery Networks schedule to finish loading", page, ready: untilRead({ cadenceMs: RAIL_TILE_CADENCE_MS, clock,
      read: async (): Promise<boolean> => evaluateWithAbort(page, isScheduleLoading, [SCHEDULE_LOADING], { clock }),
      until: (loading: boolean): boolean => !loading }), windowMs: SCHEDULE_LOADING_WINDOW_MS });
  } catch {

    loaded = false;
  }

  const channels: WbdHubTile[] = [];
  const refused: string[] = [];
  const readRails = async (): Promise<string[]> => evaluateWithAbort(page, readScheduleRails, [SCHEDULE_RAIL], { clock });

  let rails = await readRails();
  let settled = false;
  let visited = 0;

  /* A tune races the whole playback initialization against channelPlayback.ts's playback deadline. This read's waits are the first tile's, at the video timeout;
   * the loading indicator's, at its own window; each rail's own render time, a rail that shows no tile ending the read at its window; and a settle of the rail
   * count per part of the schedule that arrives, brief while the count holds and the video timeout for one that gives up, which ends the read. Stalled rails
   * therefore cost one window rather than one each, and a schedule that stalls anywhere leaves the deadline room. Rails that each render just short of their
   * window could together outrun it, and the deadline then ends the tune as it ends any overrun.
   */
  do {

    for(; visited < rails.length; visited++) {

      // eslint-disable-next-line no-await-in-loop -- A rail renders its tile only in view, so the rails are visited one at a time.
      const tile = await readRailTile(page, visited, clock);

      // A rail that does not render ends the read as a schedule that did not render, which a tune answers with its one reload and a walk with its retry.
      if(tile === null) {

        LOG.debug("tuning:discovery", "The schedule rail %s showed no tile within its window, so the read ends as a schedule that did not render.", rails[visited]);

        return missing;
      }

      if(tile.href.includes("/channel/watch/")) {

        channels.push({ name: tile.name, watchPath: tile.href });
      } else if(tile.href.includes("/auth/product")) {

        refused.push(tile.name);
      }
    }

    // eslint-disable-next-line no-await-in-loop -- The settle reads the rails the visits above have left, so it follows them.
    ({ rows: rails, settled } = await settleGuideRead({ clock, describe: "the Discovery Networks schedule's rails to arrive", page, read: readRails }));
  } while(settled && (rails.length > visited));

  return { channels, found: true, refused, settled: loaded && settled && (rails.length === visited) };
}

// Discovery Networks' module on the shared hub factory. The /schedule hub lists the live channels, one rail each, and the discoveryHub strategy reads the rails for
// the watch URL matching the channelSelector name and navigates to it.
export const discoveryProvider: ProviderModule = createWbdHubProvider({

  debugCategory: "tuning:discovery",
  hubName: "Discovery Networks schedule",
  hubUrl: DISCOVERY_SCHEDULE_URL,
  profileDescription: "Discovery Networks with live schedule selection. Set Channel Selector to the channel name (e.g., Food Network, HGTV).",
  profileName: "discoveryNetworks",
  profileSummary: "Discovery Networks (live channels, needs selector)",
  readHub: readDiscoverySchedule,
  signIn,
  strategyName: "discoveryHub"
});
