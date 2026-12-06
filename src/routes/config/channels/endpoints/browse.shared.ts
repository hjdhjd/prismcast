/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.shared.ts: The actions a Browse batch entry carries, which the modify route compares each entry's action against and the page's Browse window sends, and
 * the batch as the page sends it, which the modify route reads untrusted and the Browse window's Apply posts.
 */

import type { Nullable } from "../../../../types/common.shared.ts";

/**
 * The actions a Browse batch entry carries: an add of a channel the lineup lacks, an enable of a disabled predefined channel, a remove that turns the browsed
 * service off for a channel, and a switch that lets a channel use the browsed service. The modify route compares an entry's action against each of them as sent,
 * an entry with no action reading as an add.
 */
export const MODIFY_ACTIONS = [ "add", "enable", "remove", "switch" ] as const;

/**
 * One action a Browse batch entry carries.
 */
export type ModifyAction = (typeof MODIFY_ACTIONS)[number];

/**
 * One change Apply sends: what to do with the channel on the browsed service, and the channel as the service names it.
 */
export interface ModifyEntry {

  readonly action: ModifyAction;
  readonly canonicalKey: string;
  readonly channelSelector: string;
  readonly name: string;
  readonly serviceSlug: Nullable<string> | undefined;
  readonly stationId?: string;
  readonly url: string;
}

/**
 * What Apply posts: each change the window's boxes ask for.
 */
export interface ModifyBody {

  readonly channels: readonly ModifyEntry[];
}
