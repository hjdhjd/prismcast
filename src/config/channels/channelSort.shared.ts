/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSort.shared.ts: The channel order's one comparison, which the server's sort and the page's channel table order channels by, and the marks a sorted
 * header carries for its direction, which the server's header render and the page's sort write.
 */

import { ENGLISH_COLLATION } from "../../utils/rules/collation.shared.ts";
import type { SortDirection } from "../../types/common.shared.ts";

/**
 * A channel as the channel order compares it.
 */
export interface ChannelSortEntry {

  // The channel's key, which orders channels whose sort values and names tie.
  readonly key: string;

  // The channel's tiebreak name: its name, or its key where it has none, lowercased.
  readonly name: string;

  // The channel's sort value for the field the order sorts by.
  readonly value: string;
}

/**
 * Compares two channels in the channel order: their sort values in the direction, then their tiebreak names ascending, then their keys ascending, each level
 * under the one English collation, so channels that tie on value and name stand in key order and a row put back among its equals returns to its place. This is
 * the one statement of the channel order, which the server's sort and the page's channel table order by.
 * @param a - The first channel.
 * @param b - The second channel.
 * @param direction - The direction the sort values order in.
 * @returns A negative number when a orders first, a positive one when b does, and zero when every level ties.
 */
export function compareChannels(a: ChannelSortEntry, b: ChannelSortEntry, direction: SortDirection): number {

  const value = (direction === "asc") ? ENGLISH_COLLATION.compare(a.value, b.value) : ENGLISH_COLLATION.compare(b.value, a.value);

  return value || ENGLISH_COLLATION.compare(a.name, b.name) || ENGLISH_COLLATION.compare(a.key, b.key);
}

/**
 * The marks a sorted column's header carries: the arrow drawn after its label and the word its aria-sort attribute speaks the order by.
 */
export interface SortMarks {

  readonly ariaSort: "ascending" | "descending";
  readonly arrow: "▲" | "▼";
}

/**
 * Reads the marks a sorted column's header carries for a direction, the one statement of them, so the server's first render of the header and every sort the page
 * makes after it agree. The arrow is the glyph alone, which each writer sets off from the label by a space.
 * @param direction - The direction the column sorts in.
 * @returns The marks.
 */
export function sortMarks(direction: SortDirection): SortMarks {

  return (direction === "asc") ? { ariaSort: "ascending", arrow: "▲" } : { ariaSort: "descending", arrow: "▼" };
}
