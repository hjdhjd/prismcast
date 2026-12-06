/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceWarning.ts: Shared helper for building the "service not on the list" warning.
 *
 * When a user adds a channel whose service tag isn't on the service list, the channel would be hidden from the playlist and table immediately. The
 * warning payload tells the client to show a toast with an Add X action. The browse endpoint (bulk add) and the CRUD endpoint (single add and each source a save moves)
 * use this helper so the warning policy is defined exactly once.
 */

import { getChannelServiceLabel, getServiceOrder, isServiceTagEnabled, resolveServiceTag } from "../../../../config/services/services.ts";
import type { ResolvedChannel } from "../../../../types/index.ts";

/**
 * Builds a service list warning payload when a channel's service tag is not in the list. The tag and the label read the channel's profile first and
 * then its URL, as a service group's entries read them, so the warning names the service the list leaves out. Returns undefined when no list is active or when the
 * tag is enabled, which the "direct" tag of a channel on no service always is.
 * @param channel - The channel's profile and URL.
 * @returns The warning with display label and tag, or undefined when no warning is needed.
 */
export function buildServiceOrderWarning(channel: Pick<ResolvedChannel, "profile" | "url">): { serviceLabel: string; serviceTag: string } | undefined {

  // With no list saved, every service is visible - no warning needed.
  if(getServiceOrder().length === 0) {

    return undefined;
  }

  const tag = resolveServiceTag(channel);

  if(isServiceTagEnabled(tag)) {

    return undefined;
  }

  return { serviceLabel: getChannelServiceLabel(channel), serviceTag: tag };
}
