/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.shared.ts: Channel Website's service tag and the placement of anchored sources, which the server and the page read.
 */

// Channel Website's service tag: the tag of a source on a channel's own website, which every service list holds, and the one its switch is kept under in the
// automatic login list.
export const CHANNEL_WEBSITE_TAG = "direct";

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
