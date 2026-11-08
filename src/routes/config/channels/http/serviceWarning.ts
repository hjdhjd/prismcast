/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceWarning.ts: Shared helper for building the "service not in active filter" warning.
 *
 * When a user adds a channel whose service tag isn't in the active service filter, the channel would be hidden from the playlist and table immediately. The
 * warning payload tells the client to show a toast with a one-click enable action. Both the browse endpoint (bulk add) and the CRUD endpoint (single add) use this
 * helper so the warning policy is defined exactly once.
 */
import { getChannelServiceLabel, getEnabledServices, isServiceTagEnabled, resolveServiceTag } from "../../../../config/services.ts";
import type { ResolvedChannel } from "../../../../types/index.ts";

/**
 * Builds a service filter warning payload when a channel's service tag is not in the active filter. The tag and the label read the channel's profile first and
 * then its URL, as a service group's entries read them, so the warning names the service the filter hides. Returns undefined when no filter is active or when the
 * tag is enabled, which the "direct" tag of a channel on no service always is.
 * @param channel - The channel's profile and URL.
 * @returns The warning with display label and tag, or undefined when no warning is needed.
 */
export function buildServiceFilterWarning(channel: Pick<ResolvedChannel, "profile" | "url">): { serviceLabel: string; serviceTag: string } | undefined {

  // No active filter means every service is visible - no warning needed.
  if(getEnabledServices().length === 0) {

    return undefined;
  }

  const tag = resolveServiceTag(channel);

  if(isServiceTagEnabled(tag)) {

    return undefined;
  }

  return { serviceLabel: getChannelServiceLabel(channel), serviceTag: tag };
}
