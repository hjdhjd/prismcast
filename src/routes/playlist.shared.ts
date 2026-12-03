/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playlist.shared.ts: The playlist address's filter syntax, the separator between a filter's values and the mark that makes a filter an exclusion, which the
 * playlist route parses its service and tag filters by and the API Reference writes its filter examples with, and the composer of a tag filter's value, which
 * the page's playlist address hint writes and Help's guide composes its example addresses with.
 */

/**
 * The playlist filter's syntax: the mark a value opens with in a filter that excludes, and the separator between a filter's values. Neither can stand inside a
 * tag, since the tag-name rule admits no comma and no leading hyphen, so the route reads each back as syntax.
 */
export const PLAYLIST_FILTER = {

  excludeMark: "-",
  separator: ","
} as const;

/**
 * Composes a tag filter's value for the playlist address: each tag encoded alone as a query value, with the exclusion mark ahead of each tag of a filter that
 * excludes and the separator between the tags, each kept outside the encoding so the route reads it as syntax. A tag holding a space shows it encoded, and
 * every other character the tag-name rule admits shows as typed.
 * @param options - The filter's tags and whether it excludes them.
 * @param options.exclude - Whether the filter leaves the tags out rather than keeping only them.
 * @param options.tags - The tags, in the order the value names them.
 * @returns The value of the playlist address's tag parameter.
 */
export function composeTagFilter({ exclude, tags }: { readonly exclude: boolean; readonly tags: readonly string[] }): string {

  return tags.map((tag) => (exclude ? PLAYLIST_FILTER.excludeMark : "") + encodeURIComponent(tag)).join(PLAYLIST_FILTER.separator);
}
