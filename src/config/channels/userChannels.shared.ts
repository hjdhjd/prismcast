/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.shared.ts: The tag registry's shape, which the channels file keeps and a tag management answer carries to the page, the tag-name rule the
 * server enforces and the page's tag inputs read, the one form of a channel's tag list as an attribute, which the server's channel rows write and the page's
 * channel table and inline tag menu read, the one tag order, which the server's sortTags stores tags in and the page's channel editor writes its tags field in,
 * and the tags field's join and its read, which the server's editor render writes and reads back, the server's channel save reads as posted and the page's
 * channel editor writes.
 */

import { ENGLISH_COLLATION } from "../../utils/rules/collation.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";

// The longest tag name a channel can carry. The tag endpoint's validateTagName enforces it and each tag input, the Tag Manager's and a tag's rename, reads it as
// its maximum length, so none can drift from the others.
export const TAG_NAME_MAX_LENGTH = 30;

/* The tag-name rule: a name starts and ends with a letter or number, with only letters, numbers, spaces and hyphens between. It is one source string that the
 * tag endpoint anchors into the RegExp validateTagName tests and each tag input, the Tag Manager's and a tag's rename, reads as its pattern, so each field
 * marks exactly the names the server refuses. The class's hyphen is escaped because a browser compiles a pattern under the v flag, where an unescaped hyphen
 * inside a class makes the whole pattern invalid and the field marks nothing.
 */
export const TAG_NAME_PATTERN = "[a-zA-Z0-9]([a-zA-Z0-9 \\-]*[a-zA-Z0-9])?";

// What a channel's tag list is joined with where it crosses to the page as one attribute. The tag-name rule allows no comma in a name, so a list reads back whole.
const TAG_LIST_SEPARATOR = ",";

/**
 * Joins a channel's tag list into the one string its attribute carries.
 * @param tags - The tags, in the order the attribute carries them.
 * @returns The joined list, empty for no tags.
 */
export function joinTagList(tags: readonly string[]): string {

  return tags.join(TAG_LIST_SEPARATOR);
}

/**
 * Reads a channel's tag list back from the string its attribute carries. An absent or empty attribute reads as no tags, and an empty part names no tag, since the
 * tag-name rule allows no empty name.
 * @param value - The attribute's value, or null where the element carries none.
 * @returns The tags, in the order the attribute carries them.
 */
export function splitTagList(value: Nullable<string>): string[] {

  return (value ?? "").split(TAG_LIST_SEPARATOR).filter((tag) => tag.length > 0);
}

/**
 * Compares two tags in the one tag order, the order a channel's tags are stored, listed and sent in: the one English collation, so the server's sort and the
 * page's write of the channel editor's tags field order every tag alike whatever locale each runs under, and a host or a browser whose language orders an
 * alphabet of its own lists tags in English order. Tags that differ by case alone, which a channel can carry side by side, order one way, lowercase ahead of
 * capitals.
 * @param a - The first tag.
 * @param b - The second tag.
 * @returns A negative number when a orders first, a positive one when b does, and zero when a and b are the same tag.
 */
export function compareTags(a: string, b: string): number {

  return ENGLISH_COLLATION.compare(a, b);
}

// What the channel form's tags field joins a channel's tags with: the list's separator and a space, as a person writes a list.
const TAG_FIELD_SEPARATOR = TAG_LIST_SEPARATOR + " ";

/**
 * Joins a channel's tags into the string the channel form's tags field holds.
 * @param tags - The tags, in the order the field names them.
 * @returns The joined field, empty for no tags.
 */
export function joinTagField(tags: readonly string[]): string {

  return tags.join(TAG_FIELD_SEPARATOR);
}

/**
 * Reads a channel's tags back from the string the channel form's tags field holds: split at the list's separator, each part trimmed, an empty part naming no tag.
 * The server's editor render reads a field it wrote back with it, and parseTagInput reads the field a channel save posts with it ahead of normalizeTags.
 * @param value - The field's value.
 * @returns The tags, in the order the field names them.
 */
export function splitTagField(value: string): string[] {

  return value.split(TAG_LIST_SEPARATOR).map((tag) => tag.trim()).filter((tag) => tag.length > 0);
}

/**
 * Tag registry state persisted in channels.json alongside channel data. Tracks user-created tags and user-deleted predefined tags. The runtime tag vocabulary
 * is computed as: (PREDEFINED_TAGS - deletedTags) + tags, sorted alphabetically.
 */
export interface TagRegistry {

  // Predefined tags the user has deleted from their vocabulary. These tags still exist on predefined channel definitions but are hidden from the UI,
  // unassignable, and excluded from ?tag= query validation. Restoring a deleted tag removes it from this list.
  deletedTags: string[];

  // User-created tags added via the tag management editor. These extend the predefined vocabulary with custom organizational categories. Tags are stored
  // with their original casing as entered by the user. Comparisons throughout the system are case-insensitive.
  tags: string[];
}
