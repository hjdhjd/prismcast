/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSort.shared.ts: The channel order's one comparison, which the server's sort and the page's channel table order channels by.
 */
import type { SortDirection } from "../types/common.shared.ts";

/* The one collation of the channel order: English, named rather than read from the host's locale or the browser's language, so the server's render and the
 * page's rows order every letter alike whatever locale each runs under, and a host or a browser whose language orders an alphabet of its own lists channels
 * in English order. It is made once, because a collator costs far more to make than a comparison through it.
 */
const CHANNEL_COLLATION = new Intl.Collator("en");

/**
 * A channel as the channel order compares it.
 */
export interface ChannelSortEntry {

  // The channel's key, which orders channels whose sort values and names tie.
  readonly key: string;

  // The channel's tiebreak name: its name lowercased, or its key where it has no name.
  readonly name: string;

  // The channel's sort value for the field the order sorts by.
  readonly value: string;
}

/**
 * Compares two channels in the channel order: their sort values in the direction, then their tiebreak names ascending, then their keys ascending, each level
 * under the one collation, so channels that tie on value and name stand in key order and a row put back among its equals returns to its place. This is the one
 * statement of the channel order, which the server's sort and the page's channel table order by.
 * @param a - The first channel.
 * @param b - The second channel.
 * @param direction - The direction the sort values order in.
 * @returns A negative number when a orders first, a positive one when b does, and zero when every level ties.
 */
export function compareChannels(a: ChannelSortEntry, b: ChannelSortEntry, direction: SortDirection): number {

  const value = (direction === "asc") ? CHANNEL_COLLATION.compare(a.value, b.value) : CHANNEL_COLLATION.compare(b.value, a.value);

  return value || CHANNEL_COLLATION.compare(a.name, b.name) || CHANNEL_COLLATION.compare(a.key, b.key);
}
