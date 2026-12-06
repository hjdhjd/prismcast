/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * words.shared.ts: The wording of a count, a duration and a capitalized word, which the server's markup, log and command-line listing and the page's code share.
 */

/**
 * Chooses the words that agree with a count: the singular words for exactly one, the plural words for any other count, as "1 client is" and "2 clients are" read.
 * @param count - The count.
 * @param one - The words that agree with a count of one.
 * @param many - The words that agree with any other count.
 * @returns The words that agree with the count.
 */
export function agreeing(count: number, one: string, many: string): string {

  return (count === 1) ? one : many;
}

/**
 * Words a count of things: "1 domain", "2 domains".
 * @param count - The count.
 * @param word - The thing's word, singular.
 * @returns The count and its word.
 */
export function plural(count: number, word: string): string {

  return String(count) + " " + word + agreeing(count, "", "s");
}

/**
 * Options for formatDuration.
 */
export interface DurationOptions {

  // Whether a zero trailing part still reads, "2m 0s" and "1h 0m", the form the status display gives every duration it shows. Defaults to false, the form the
  // log and the command-line listing give one, "2m" and "1h".
  readonly keepZeroPart?: boolean;
}

/**
 * Formats a duration as a human-readable string. The format varies based on duration length:
 * - Less than 60 seconds: "17s"
 * - Less than 1 hour: "6m 39s"
 * - 1 hour or more: "1h 23m"
 *
 * Zero-value trailing components are omitted (e.g., exactly 2 minutes returns "2m", not "2m 0s") unless the options keep them.
 * @param value - Duration value.
 * @param unit - The unit of the value: "ms" (default) or "s".
 * @param options - Whether a zero trailing part still reads. See DurationOptions.
 * @returns Formatted duration string.
 */
export function formatDuration(value: number, unit: "ms" | "s" = "ms", { keepZeroPart = false }: DurationOptions = {}): string {

  const totalSeconds = unit === "ms" ? Math.round(value / 1000) : value;
  const hours = Math.floor(totalSeconds / 3600);
  const minutes = Math.floor((totalSeconds % 3600) / 60);
  const seconds = totalSeconds % 60;

  if(hours > 0) {

    return ((minutes > 0) || keepZeroPart) ? String(hours) + "h " + String(minutes) + "m" : String(hours) + "h";
  }

  if(minutes > 0) {

    return ((seconds > 0) || keepZeroPart) ? String(minutes) + "m " + String(seconds) + "s" : String(minutes) + "m";
  }

  return String(seconds) + "s";
}

/**
 * Capitalizes the first letter of a string.
 * @param str - The string to capitalize.
 * @returns The string with the first letter capitalized.
 */
export function capitalize(str: string): string {

  return str.charAt(0).toUpperCase() + str.slice(1);
}
