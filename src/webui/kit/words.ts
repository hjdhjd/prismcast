/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * words.ts: The page's wording of a count.
 */

/**
 * Words a count of things: "1 domain", "2 domains".
 * @param count - The count.
 * @param word - The thing's word, singular.
 * @returns The count and its word.
 */
export function plural(count: number, word: string): string {

  return String(count) + " " + word + ((count === 1) ? "" : "s");
}
