/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.shared.ts: The bodies the tag routes read as the page sends them, which the tag routes read untrusted and the page's Tag Manager posts.
 */

/**
 * What a tag's create and a deleted predefined tag's restore post: the tag's name.
 */
export interface TagBody {

  readonly tag: string;
}

/**
 * What a tag's rename posts: the name the tag takes, and the name it has.
 */
export interface TagRenameBody {

  readonly newTag: string;
  readonly oldTag: string;
}
