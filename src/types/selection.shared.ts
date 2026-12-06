/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * selection.shared.ts: The channel discovery types the server and the page read.
 */

/**
 * Standardized output shape for a channel discovered from a provider's guide. Produced by each provider's discoverChannels implementation and returned as
 * a JSON array from the GET /services/:slug/channels endpoint. Mirrors the shape of channel definitions in config/channels/catalog.ts so discovery output can be
 * used directly to populate new entries.
 */
export interface DiscoveredChannel {

  // Parent network name when the channel is a local affiliate, or the per-market call sign for a Fox category member. Populated by providers whose guide data
  // identifies an affiliate. Omitted when not applicable.
  affiliate?: string;

  // Category-selector membership. When the discovered channel belongs to a category that the provider declares in ProviderModule.categoryResolution.selectors, this field
  // names which category selector value the channel belongs to (one of the strings in that array) - e.g., "FOXD2C" for every Fox-owned local affiliate Fox.com
  // surfaces in the user's market. The membership names one of the strings in the provider's categoryResolution.selectors catalog, making the relationship explicit:
  // the catalog lives on the provider, the membership lives on each discovered channel. Consumed by the resolver (to find the user's specific instance of a
  // category) and the verifier (to confirm a captured URL's call sign belongs to the expected category set). Omitted for entries that are not category members.
  categorySelector?: string;

  // The value to use as channelSelector in config/channels/catalog.ts for tuning to this channel. Always present. For most channels this equals name. For Hulu affiliates
  // this is the network name. For YTTV affiliates this is the network name. For Fox FOXD2C entries this is the internal call sign.
  channelSelector: string;

  // Human-readable display name as the provider shows it in their guide grid.
  name: string;

  // Gracenote station ID extracted from the provider's guide data, when available. Used by Channels DVR for automatic guide data matching via the
  // tvc-guide-stationid M3U attribute. Populated by providers whose guide data exposes a Gracenote ID.
  stationId?: string;

  // Channel tier: "paid" for subscription channels, "free" for free ad-supported channels, or "addon" for channels requiring TV provider authentication. Present
  // on a channel whose provider's guide marks its tier, and omitted on every other channel.
  tier?: string;
}
