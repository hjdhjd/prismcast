/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userChannels.shared.ts: The tag registry's shape, which the channels file keeps and a tag management answer carries to the page, and the tag-name rule the
 * server enforces and the page's tag inputs read.
 */

// The longest tag name a channel can carry. The tag endpoint's validateTagName enforces it and each tag input, the Tag Manager's and a tag's rename, reads it as
// its maximum length, so none can drift from the others.
export const TAG_NAME_MAX_LENGTH = 30;

/* The tag-name rule: a name starts and ends with a letter or number, with only letters, numbers, spaces and hyphens between. It is one source string that the
 * tag endpoint anchors into the RegExp validateTagName tests and each tag input, the Tag Manager's and a tag's rename, reads as its pattern, so each field
 * marks exactly the names the server refuses. The class's hyphen is escaped because a browser compiles a pattern under the v flag, where an unescaped hyphen
 * inside a class makes the whole pattern invalid and the field marks nothing.
 */
export const TAG_NAME_PATTERN = "[a-zA-Z0-9]([a-zA-Z0-9 \\-]*[a-zA-Z0-9])?";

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
