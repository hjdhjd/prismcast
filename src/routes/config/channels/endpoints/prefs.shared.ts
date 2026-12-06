/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * prefs.shared.ts: The body the display preferences route reads as the page sends it, which the route reads untrusted and the page's one save of the channel
 * table's display preferences posts.
 */

import type { SortDirection } from "../../../../types/common.shared.ts";

/**
 * What a save of the channel table's display preferences posts: the preferences it changes, each one it leaves out keeping what the file holds. The table's sort
 * posts its direction and field, and the column picker the columns it shows.
 */
export interface DisplayPrefsBody {

  readonly sortDirection?: SortDirection;
  readonly sortField?: string;
  readonly visibleColumns?: readonly string[];
}
