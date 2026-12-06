/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.shared.ts: Channel Website's service tag, the ranking of Channel Website into a service list, the order of services by name, the placement of
 * anchored sources and the order a tune walks, which the server and the page read.
 */

import { ENGLISH_COLLATION } from "../../utils/rules/collation.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";

// Channel Website's service tag: the tag of a source on a channel's own website, which every service list holds, and the one its switch is kept under in the
// automatic login list.
export const CHANNEL_WEBSITE_TAG = "direct";

/**
 * Ranks Channel Website into a service list: it always ranks, because a list leaving it out still tunes it, so a list that leaves it out takes it first. The
 * server's render of a ranked list and the page's showing of one both rank by this, so the list the page shows reads as the one the server drew.
 * @param order - The service tags in rank order.
 * @returns The order with Channel Website ranked, the order itself when it already holds Channel Website.
 */
export function rankChannelWebsite(order: readonly string[]): readonly string[] {

  return order.includes(CHANNEL_WEBSITE_TAG) ? order : [ CHANNEL_WEBSITE_TAG, ...order ];
}

/**
 * Compares two services by display name under the English collation, the order Other Services reads in. The server sorts its service list by this and the page
 * places an unchecked row by it, so the two agree whatever locale each runs under.
 * @param a - The first service's display name.
 * @param b - The second service's display name.
 * @returns A negative number when a sorts first, a positive one when b does, and zero when they sort together.
 */
export function compareServiceNames(a: string, b: string): number {

  return ENGLISH_COLLATION.compare(a, b);
}

/**
 * Places the ranked items around the anchored ones: each anchored item keeps its place in the order, and each place no anchor holds takes the next ranked item in
 * turn, a place the ranked items run short of keeping its own item. This is the one statement of where an anchored source stands, which the walk and the channel
 * editor's Sources tab both place by.
 * @param order - The items in the user's order.
 * @param ranked - The items no anchor holds, in the order automatic ranking puts them.
 * @param isAnchored - Whether an item keeps its place.
 * @returns The items as the placement leaves them.
 */
export function placeAnchored<T>(order: readonly T[], ranked: readonly T[], isAnchored: (item: T) => boolean): T[] {

  let next = 0;

  return order.map((item) => (isAnchored(item) ? item : (ranked[next++] ?? item)));
}

/**
 * How automatic ranking orders a walk: which items keep their places and how the rest are ranked.
 */
export interface WalkRanking<T> {

  // Whether an item keeps its place in the order.
  readonly isAnchored: (item: T) => boolean;

  // Ranks the items no anchor holds, called only when more than one of them is left to rank.
  readonly rank: (free: readonly T[]) => readonly T[];
}

/**
 * What a walk's order is read from: which items probably cannot play, and how automatic ranking orders the rest, null when it does not.
 */
export interface WalkOrdering<T> {

  // Whether an item probably cannot play, so the walk tries it after the rest.
  readonly isDemoted: (item: T) => boolean;

  // How automatic ranking orders the walk, or null when the walk keeps the user's order.
  readonly ranking: Nullable<WalkRanking<T>>;
}

/**
 * Orders a walk: with ranking on and more than one item no anchor holds, each anchored item keeps its place and the rest are ranked into the places left, and
 * then every item that probably cannot play moves after the rest, each part keeping its order. This is the one statement of the order a tune walks, which the
 * walk reads over its sources and the channel editor's Sources tab over its rows. Each item's demotion is read once, in the one pass that splits the order, and a
 * walk with ranking off reads no anchor and ranks nothing, so the walk on its hot path reads each input it needs once.
 * @param order - The items in the user's order.
 * @param ordering - What the order is read from.
 * @param ordering.isDemoted - Whether an item probably cannot play.
 * @param ordering.ranking - How automatic ranking orders the walk, or null when it does not.
 * @returns The items in the order the walk tries them.
 */
export function orderWalk<T>(order: readonly T[], { isDemoted, ranking }: WalkOrdering<T>): T[] {

  const free = ranking ? order.filter((item) => !ranking.isAnchored(item)) : [];
  const placed = (ranking && (free.length > 1)) ? placeAnchored(order, ranking.rank(free), ranking.isAnchored) : order;
  const ahead: T[] = [];
  const demoted: T[] = [];

  for(const item of placed) {

    (isDemoted(item) ? demoted : ahead).push(item);
  }

  return [ ...ahead, ...demoted ];
}
