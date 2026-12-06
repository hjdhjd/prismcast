/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.shared.ts: The channel discovery route's address, its answer and the header it marks a service that needs a login with, which the route writes and the
 * page's channel browser reads.
 */

import type { DiscoveredChannel } from "../../types/selection.shared.ts";

// The response header that marks an answer for a service that needs a login, and the value it carries: the empty list a request without refresh=true is answered at once
// while the service is marked as needing a login with nothing cached and no read of it running, its provider declaring no lineup validator, and every answer whose read
// the recorder judged logged out, a channel list among them for a walk whose channels the validator rejects. The API reference documents the header and its value, and
// the Browse window reads them to offer the login.
export const LOGIN_STATUS_HEADER = "X-PrismCast-Login";
export const LOGIN_NEEDED = "needed";

/**
 * Composes the discovery route's address for a service, the one address every read of a service's channels the page makes goes to.
 * @param slug - The service's slug.
 * @param options - What the read asks for.
 * @param options.lineup - Whether each channel carries its lineup state, as the Browse window reads it, none when absent.
 * @param options.refresh - Whether the server reads the guide again whatever it holds, none when absent.
 * @returns The address.
 */
export function serviceChannelsPath(slug: string, { lineup = false, refresh = false }: { readonly lineup?: boolean; readonly refresh?: boolean } = {}): string {

  const query = [ ...(lineup ? ["lineup=true"] : []), ...(refresh ? ["refresh=true"] : []) ];

  return "/services/" + encodeURIComponent(slug) + "/channels" + ((query.length > 0) ? "?" + query.join("&") : "");
}

/**
 * Lineup state for a discovered channel that matches an existing channel in the user's lineup. Attached to each discovered channel by the annotation step
 * so the client can render three-state checkboxes without any matching logic of its own.
 */
export interface LineupState {

  // The canonical channel key (e.g., "animal" for Animal Planet). Used by the client to send back to the server for service switch/remove operations.
  canonicalKey: string;

  // Human-readable label for the currently active service (e.g., "Hulu", "Spectrum"), or empty when the channel has no eligible source. Displayed in the browse modal's
  // state label, which reads empty as the channel having no available sources.
  currentService: string;

  // The browsed service's slug when an entry the channel holds on it is in the channel's order, else the service tag of the source the channel tunes first, or
  // empty when it has none. Compared against the browsed service's slug to determine checked vs indeterminate state.
  currentTag: string;

  // The canonical channel's display name from the predefined or user-defined definition (e.g., "Disney", "Disney (Pacific)", "A&E"). The client renders
  // this instead of the raw discovery name when present, ensuring the browse modal shows the same names users see in the channels table.
  displayName: string;

  // Whether the channel is currently enabled in the lineup.
  enabled: boolean;

  // Whether the channel stays once the browsed service is removed: a predefined channel always does, because the remove only turns its entries off, and a user channel
  // does while it holds an entry on another service, as the browse remove handler decides. Used by the client to determine the visual state when unchecking a "current"
  // channel: indeterminate if the channel persists, empty if it will be deleted.
  hasAlternatives: boolean;

  // Channel logo URL from the DVR logo cache. Used by the client to render logos alongside channel names via channelDisplayHtml.
  logoUrl?: string;

  // The stationId (Gracenote ID) for this canonical channel. Used to disambiguate when two canonicals (East and Pacific) share the same channelSelector
  // for a service - the discovery entry's stationId is matched against this value to assign the correct canonical.
  stationId?: string;

  // Whether the channel is predefined or user-defined.
  source: string;
}

/**
 * Annotated discovery result that extends DiscoveredChannel with optional lineup state. When a discovered channel matches an existing channel in the user's
 * lineup (by channelSelector, or by display name as a fallback, as annotateWithLineupState resolves it), the lineup field provides the current service state.
 * When absent, the channel is new (not in the lineup).
 */
export interface AnnotatedChannel extends DiscoveredChannel {

  lineup?: LineupState;
}
