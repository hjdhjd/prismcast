/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * common.shared.ts: The utility types every PrismCast type domain uses, which the server's types and the page's wire types read, and the untrusted view of a
 * request body, which a route reads a body the page's code declares through.
 */

/**
 * A utility type that represents a value that can be null.
 * @typeParam T - The type that can be nullable.
 */
export type Nullable<T> = T | null;

/**
 * A request body as its route reads it: each field the body's declared shape names, absent or holding any value, because a request is untrusted input. The page
 * posts the declared shape, and the route reads each field through a check of its own, so a field the shape types as a string is never read as one unchecked
 * and a field the shape does not declare is never read at all.
 * @typeParam T - The body's shape as the page sends it.
 */
export type UntrustedBody<T> = { readonly [K in keyof T]?: unknown };

// Sortable column field names for the channels table.
export type ChannelSortField = "channelNumber" | "channelSelector" | "hdhrEnabled" | "key" | "name" | "profile" | "service" | "stationId" | "tags";

// Sort direction for the channels table.
export type SortDirection = "asc" | "desc";
