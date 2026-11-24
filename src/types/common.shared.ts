/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * common.shared.ts: The utility types every PrismCast type domain uses, which the server's types and the page's wire types read.
 */

/**
 * A utility type that represents a value that can be null.
 * @typeParam T - The type that can be nullable.
 */
export type Nullable<T> = T | null;

// Sortable column field names for the channels table.
export type ChannelSortField = "channelNumber" | "channelSelector" | "hdhrEnabled" | "key" | "name" | "profile" | "service" | "stationId" | "tags";

// Sort direction for the channels table.
export type SortDirection = "asc" | "desc";
