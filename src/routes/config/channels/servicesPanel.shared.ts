/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicesPanel.shared.ts: The words of the Services tab's own-order count and its leave notice, which the server renders and the page rewrites as a patch's
 * counts apply and the list's boxes change.
 */

/* This module is the single source of truth for the own-order count's words and the leave notice's sentence. The server renders them into the Services tab and the
 * link above the channel table, and the page rewrites each as a patch's counts apply or the list's boxes change, so each reads one function, which the server and
 * the page both import. Words written out on each side would read apart the first time one side changed.
 */
import { CHANNEL_WEBSITE_TAG } from "../../../config/services.shared.ts";

/**
 * Words the count of channels holding an order of their own.
 * @param count - The number of channels holding an order of their own.
 * @returns The count as a note, and as the sentence the count card reads.
 */
export function ownOrderLabel(count: number): { note: string; sentence: string } {

  if(count === 1) {

    return { note: "1 channel has its own order", sentence: "1 channel has its own order and does not follow this list." };
  }

  return { note: String(count) + " channels have their own order", sentence: String(count) + " channels have their own order and do not follow this list." };
}

/**
 * The channels holding one set of service tags: the visible ones for the leave notice, which recounts from them as boxes change, and the enabled ones for each row's
 * channel count.
 */
export interface ChannelTagSet {

  // How many of those channels hold this set.
  readonly count: number;

  // The tags the service list ranks those channels' sources under, each source not switched off counting.
  readonly tags: readonly string[];
}

/**
 * Reads what a list would leave out as the leave notice says it: the visible channels whose every source sits on a service the list does not hold, in the sentence the
 * list's state asks for. A channel with a Channel Website source never leaves, because that source stays in every list, so the page's recount as boxes change reads
 * as this render does.
 * @param options - The notice's options.
 * @param options.chosen - Whether the user has a list saved.
 * @param options.services - The service tags the list being offered holds.
 * @param options.sets - The visible channels, by the tags their sources are ranked under.
 * @returns The sentence, empty when a saved list leaves nothing out, since the notice then shows nothing.
 */
export function leaveNoticeLabel({ chosen, services, sets }: { chosen: boolean; services: readonly string[]; sets: readonly ChannelTagSet[] }): string {

  let leaving = 0;
  let total = 0;

  for(const { count, tags } of sets) {

    total += count;

    if(!tags.includes(CHANNEL_WEBSITE_TAG) && !tags.some((tag) => services.includes(tag))) {

      leaving += count;
    }
  }

  const one = leaving === 1;
  const verb = (one ? " leaves" : " leave") + " your playlist and lineup, because " + (one ? "it is" : "they are");

  if(chosen) {

    return (leaving === 0) ? "" : "If you save this list, " + String(leaving) + " of your channels" + verb + " only on services you unchecked.";
  }

  return (leaving === 0) ? "Every channel stays in your playlist and lineup with this list." : "If you save this list, " + String(leaving) + " of your " +
    String(total) + " channels" + verb + " only on services left off it. Check a service to keep its channels.";
}
