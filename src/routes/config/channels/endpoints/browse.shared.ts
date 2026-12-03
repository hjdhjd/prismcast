/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browse.shared.ts: The actions a Browse batch entry carries, which the modify route compares each entry's action against and the page's Browse window sends.
 */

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
