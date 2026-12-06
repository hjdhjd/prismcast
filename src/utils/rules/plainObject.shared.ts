/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * plainObject.shared.ts: Plain-object helpers for PrismCast, which the server and the page run: the plain-object predicate, isPlainObject, and the own-entry
 * reader, ownEntry.
 */

/**
 * Predicate: is the value a plain object (not array, not null, not a class instance like Date)?
 * @param value - The candidate.
 * @returns True if value is a plain object literal.
 */
export function isPlainObject(value: unknown): value is Record<string, unknown> {

  if((value === null) || (typeof value !== "object") || Array.isArray(value)) {

    return false;
  }

  // Object.getPrototypeOf is typed as returning any in the standard lib. Cast through unknown so the comparisons below are type-safe.
  const proto = Object.getPrototypeOf(value) as unknown;

  return (proto === null) || (proto === Object.prototype);
}

/**
 * Reads a record's entry under a key only when the record holds that key as its own. A key that comes from user data - a channel key, a profile name, an address's
 * hostname, a request field - can name a member every object inherits, such as constructor or toString, which bracket access would answer as though the record
 * held it, so a lookup by such a key reads through here and an inherited name answers no entry.
 * @param record - The record to read.
 * @param key - The key to look up.
 * @returns The record's own entry under the key, or undefined when the record holds none.
 */
export function ownEntry<T>(record: Readonly<Record<string, T>>, key: string): T | undefined {

  if(!Object.hasOwn(record, key)) {

    return undefined;
  }

  return record[key];
}
