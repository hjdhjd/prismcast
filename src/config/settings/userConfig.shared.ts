/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * userConfig.shared.ts: How a setting's dot-separated path reads and writes a nested value, and when two values of a setting are the same, which the server's
 * configuration merge in userConfig.ts and its write normalization in store/normalize.ts read, as does the page's settings form.
 */

/**
 * Gets a value from a nested object using a dot-separated path.
 * @param obj - The object to read from.
 * @param settingPath - Dot-separated path (e.g., "browser.viewport.width").
 * @returns The value at the path, or undefined if not found.
 */
export function getNestedValue(obj: unknown, settingPath: string): unknown {

  const parts = settingPath.split(".");
  let current: unknown = obj;

  for(const part of parts) {

    if((current === null) || (current === undefined) || (typeof current !== "object")) {

      return undefined;
    }

    current = (current as Record<string, unknown>)[part];
  }

  return current;
}

/**
 * Sets a value in a nested object using a dot-separated path, creating intermediate objects as needed. The store nests a saved setting into the file by it, and
 * the settings form nests the settings a save posts by it, so the body the form sends has the shape the store reads.
 * @param obj - The object to modify.
 * @param settingPath - Dot-separated path (e.g., "browser.viewport.width").
 * @param value - The value to set.
 */
export function setNestedValue(obj: Record<string, unknown>, settingPath: string, value: unknown): void {

  const parts = settingPath.split(".");
  let current = obj;

  for(const part of parts.slice(0, -1)) {

    current[part] ??= {};

    current = current[part] as Record<string, unknown>;
  }

  current[parts.at(-1) ?? ""] = value;
}

/**
 * Answers whether two lists hold the same members in any order. A list setting is a set of choices, so its order carries no meaning: the lists are the same
 * when their sorted members are, member for member.
 * @param left - One list.
 * @param right - The other list.
 * @returns True when the lists hold the same members.
 */
export function sameMembers(left: readonly unknown[], right: readonly unknown[]): boolean {

  const leftMembers = left.toSorted();
  const rightMembers = right.toSorted();

  return (leftMembers.length === rightMembers.length) && leftMembers.every((member, index) => member === rightMembers[index]);
}

/**
 * Answers whether two values of a setting are the same value: two lists when they hold the same members in any order, and any other two values when they read
 * as the same string. The store decides by it whether a value equals its default, and a settings field on the page compares what it holds with its default or
 * its saved value by the same rule, so the modified mark the server renders and the one the page draws agree.
 * @param value - One value.
 * @param other - The other value.
 * @returns True when the values are the same.
 */
export function sameSettingValue(value: unknown, other: unknown): boolean {

  if(Array.isArray(value) && Array.isArray(other)) {

    return sameMembers(value, other);
  }

  return String(value) === String(other);
}
