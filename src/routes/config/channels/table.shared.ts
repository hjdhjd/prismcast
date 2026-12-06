/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * table.shared.ts: The channel table's patch and the channel updates the status stream carries, which the server builds and the page's channel table applies, the
 * ids of a channel's display row and edit form, which the server renders and the page's channel table finds them by, the classes and the builder of a channel
 * row's name cell, which the server draws each row's cell through, the page's channel table draws a late logo through and the stylesheet sizes the logo by, the
 * words of the summary's user count and of the Quick Actions toggles' counts, which the server's first render and the page's channel table write as each patch
 * lands, and the Channels tab's data blocks, each named with its wire type, which the server writes into the page and the page's channel features read.
 */

import { escapeHtml, html } from "../../../utils/rules/markup.shared.ts";
import type { CheckboxCount } from "../../kit/components.shared.ts";
import type { DataBlock } from "../../kit/dataBlock.shared.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";
import { channelDisplayHtml } from "../../kit/components.shared.ts";
import { safeUrl } from "../../../utils/rules/webUrl.shared.ts";

/**
 * What every channel's display row id starts with, ahead of the channel's key, by which the page tells the table's channel rows from its other rows and reads a
 * row's key back.
 */
export const CHANNEL_ROW_ID_PREFIX = "display-row-";

/**
 * Composes the id of a channel's display row.
 * @param key - The channel's key.
 * @returns The id.
 */
export function channelRowId(key: string): string {

  return CHANNEL_ROW_ID_PREFIX + key;
}

/**
 * Composes the id of a channel's edit form.
 * @param key - The channel's key.
 * @returns The id.
 */
export function editFormId(key: string): string {

  return "edit-channel-form-" + key;
}

/**
 * The classes of a channel row's name cell: the cell's own, by which the page's channel table finds a row's cell and the stylesheet lays it out, and the ones the
 * cell draws the channel's logo and its name with, by which the stylesheet sizes the logo.
 */
export const CHANNEL_NAME_CLASSES = { cell: "channel-name-cell", logo: "channel-table-logo", text: "channel-table-text" } as const;

// The name cell's classes as the channel display takes them, built once because every row with a logo draws through them.
const NAME_LOGO_CLASS = html(CHANNEL_NAME_CLASSES.logo);
const NAME_TEXT_CLASS = html(CHANNEL_NAME_CLASSES.text);

/**
 * The channel channelNameHtml draws a row's name cell for.
 */
export interface ChannelNameOptions {

  // The address of the channel's logo, empty for none.
  readonly logoUrl: string;

  // The channel's name.
  readonly name: string;
}

/**
 * Draws what a channel row's name cell holds: the channel's logo and its name side by side through the channel display when the logo's address passes the
 * scheme check, and the name alone when it does not or the channel has none. The server draws each row's cell through this as it renders the row, and the page
 * draws a logo that arrives after the row through it, so a refused or absent address draws no image in the server's row or the page's late logo, and a late
 * logo draws as a reload would.
 * @param options - The channel.
 * @returns The cell's markup.
 */
export function channelNameHtml({ logoUrl, name }: ChannelNameOptions): Markup {

  if(!safeUrl(logoUrl)) {

    return escapeHtml(name);
  }

  return channelDisplayHtml({ logoClass: NAME_LOGO_CLASS, logoUrl, mode: "both", name, textClass: NAME_TEXT_CLASS });
}

/**
 * A Quick Actions toggle's count: how many channels it counts, how many it counts out of, which its box is drawn from by the tri-state rule, and the words after
 * the numbers, none when absent.
 */
export interface BulkCount extends CheckboxCount {

  readonly unit?: string;
}

/**
 * The words after a predefined scope toggle's numbers, which say what its count counts.
 */
export const SCOPE_COUNT_UNIT = " enabled";

/**
 * Reads a Quick Actions toggle's count as its row shows it: how many it counts of how many, then its unit.
 * @param count - The count.
 * @returns The count's text.
 */
export function bulkCountText({ enabled, total, unit = "" }: BulkCount): string {

  return String(enabled) + " of " + String(total) + unit;
}

/**
 * Reads the user's part of the channel summary: its comma, count and word, or nothing while the user has no channel of their own.
 * @param user - How many channels are the user's.
 * @returns The part's text.
 */
export function userCountText(user: number): string {

  return (user > 0) ? ", " + String(user) + " user" : "";
}

/**
 * Channel table state snapshot. Represents the complete set of summary counts for the channel header and scope toggles. Computed server-side as the single
 * source of truth - the client applies these values directly to DOM elements without recalculation.
 */
export interface ChannelTableCounts {

  // Number of channels that are disabled or unavailable by the service list (predefined or user).
  disabled: number;

  // Number of channels that are enabled and available by service list.
  enabled: number;

  // Number of channels holding an order of their own, which do not follow the service list.
  ownOrders: number;

  // Number of predefined channels (regardless of disabled state).
  predefined: number;

  // Total number of canonical channels in the listing (predefined + user, excluding service variants).
  total: number;

  // Number of user-defined channels (pure user + overrides of predefined).
  user: number;
}

/**
 * Patch response structure for channel table mutations. Contains everything the client needs to update the UI without a page reload. Mutation endpoints return
 * this alongside their existing success/message fields. The client's channelTable.applyPatch function applies whichever fields are present.
 */
export interface ChannelTablePatch {

  // Summary counts for the channel header.
  counts: ChannelTableCounts;

  // HDHR bulk toggle counts (enabled channels vs total) for the Quick Actions tri-state checkbox.
  hdhrCounts: { enabled: number; total: number };

  // Channel logos keyed by channel key: the map the logo population's update carries over the status stream, and the logo the page's release of a held row
  // carries, recorded while the row waited.
  logos?: Record<string, string>;

  // Where this patch stands among the server's renders: the run of the process that built it, and its order among that run's patches, counted from one. The page
  // applies a row, a removal or the counts only from a patch that stands above the last it holds for them.
  render: { order: number; run: string };

  // Affected rows: an update carries the channel's display row HTML, and a remove carries only its key. A patch carries no edit form, because a broadcast
  // reaches every open page alike, and the server builds a channel's form on request when the user opens Edit.
  rows: ({ action: "remove"; key: string } | { action: "update"; displayRow: Markup; key: string })[];

  // Scope toggle counts for Quick Actions (all/east/pacific, each with total and enabled).
  scopeCounts: { all: { enabled: number; total: number }; east: { enabled: number; total: number }; pacific: { enabled: number; total: number } };

  // Tag bulk toggle counts for Quick Actions. Maps each active tag to how many enabled channels have it vs total enabled channels. Omitted when the tags column
  // is hidden or the active tag vocabulary is empty (no tag toggles to update).
  tagCounts?: Record<string, { count: number; total: number }>;
}

/**
 * The channel update the logo population sends over the status stream once a pass resolves logos: the logos map alone, which the page's channel table applies
 * as it applies a full patch's.
 */
export type ChannelLogosUpdate = Required<Pick<ChannelTablePatch, "logos">>;

/**
 * A channel update the status stream carries: a full channel table patch, or a patch carrying the logos map alone.
 */
export type ChannelUpdate = ChannelLogosUpdate | ChannelTablePatch;

/**
 * One service the Browse Channels window offers, as its data block carries it: the service's slug and label, the domain its icon is read from, and its own icon
 * when it names one.
 */
export interface BrowseService {

  readonly domain: string;
  readonly iconUrl?: string;
  readonly label: string;
  readonly noDirectTuneOptimization?: boolean;
  readonly slug: string;
}

/**
 * The data block of the services the Browse Channels window offers.
 */
export const BROWSE_SERVICES_DATA: DataBlock<readonly BrowseService[]> = { id: "browse-services-data" };

/**
 * The guide page of each service the Browse Channels window offers, by the service's slug, as its data block carries it.
 */
export type BrowseGuideUrls = Readonly<Record<string, string>>;

/**
 * The data block of the guide page of each service the Browse Channels window offers.
 */
export const BROWSE_GUIDE_URLS_DATA: DataBlock<BrowseGuideUrls> = { id: "browse-guide-urls-data" };

/**
 * One service the Setup Wizard's login step names, as its data block carries it: the service's tag and name, the domain it logs in at and its own icon, each
 * absent where the service names none.
 */
export interface SetupService {

  readonly displayName: string;
  readonly domain?: string;
  readonly iconUrl?: string;
  readonly tag: string;
}

/**
 * The data block of the services the Setup Wizard's login step names.
 */
export const SETUP_SERVICES_DATA: DataBlock<readonly SetupService[]> = { id: "setup-services-data" };

/**
 * A channel selector the add form and the channel editor suggest for a site: the selector, its label, and the station ID a predefined channel on it carries.
 */
export interface SelectorSuggestion {

  readonly label: string;
  readonly stationId?: string;
  readonly value: string;
}

/**
 * A predefined channel the add form names when the address it is given is on that channel's site: the channel's name and how many sources it holds.
 */
export interface PredefinedChannelHint {

  readonly name: string;
  readonly serviceCount: number;
}

/**
 * The data the page suggests channel selectors from: the selectors each site offers, by its hostname, the service each provider domain belongs to and each
 * service's guide page, by its slug, and the predefined channels on each site, by its concise domain.
 */
export interface ChannelSelectorData {

  readonly channelSelectorsByDomain: Readonly<Record<string, readonly SelectorSuggestion[]>>;
  readonly predefinedByDomain: Readonly<Record<string, readonly PredefinedChannelHint[]>>;
  readonly serviceByDomain: Readonly<Record<string, string>>;
  readonly serviceGuideUrl: Readonly<Record<string, string>>;
}

/**
 * The data block the page suggests channel selectors from.
 */
export const CHANNEL_SELECTOR_DATA: DataBlock<ChannelSelectorData> = { id: "channel-selector-data" };
