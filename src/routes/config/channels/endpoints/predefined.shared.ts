/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * predefined.shared.ts: The bodies the predefined channel toggles read as the page sends them, which the toggle routes read untrusted and the page's More menu
 * and Quick Actions post.
 */

/**
 * What a predefined channel's toggle posts: whether the channel is enabled, and its key.
 */
export interface PredefinedToggleBody {

  readonly enabled: boolean;
  readonly key: string;
}

/**
 * What a predefined scope's toggle posts: whether the scope's channels are enabled, and the scope, named by its key in the scope table.
 */
export interface PredefinedBulkBody {

  readonly enabled: boolean;
  readonly scope: string;
}
