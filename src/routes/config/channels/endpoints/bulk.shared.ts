/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * bulk.shared.ts: The bodies the bulk channel routes read as the page sends them, which the auto-number, HDHomeRun lineup and bulk tag routes read untrusted and
 * the page's Quick Actions post.
 */

import type { SortDirection } from "../../../../types/common.shared.ts";

/**
 * What an auto-number posts: the table's sort order, which the numbers follow, and the number the first channel takes, 0 clearing every visible channel's number.
 */
export interface AutoNumberBody {

  readonly sortDirection: SortDirection;
  readonly sortField: string;
  readonly start: number;
}

/**
 * What the HDHomeRun lineup's bulk toggle posts: whether every visible channel is included in the lineup.
 */
export interface HdhrBulkBody {

  readonly enable: boolean;
}

/**
 * What a bulk tag change posts: whether the tag is added to every visible channel or removed from each, and the tag.
 */
export interface BulkTagBody {

  readonly action: "add" | "remove";
  readonly tag: string;
}
