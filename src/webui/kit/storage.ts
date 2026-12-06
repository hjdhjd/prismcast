/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * storage.ts: The page's guarded reads and writes of what the browser keeps for it, in local storage or in the tab's session storage: a string, a JSON value of
 * the page's own shape, or an on and off flag.
 */

import type { Nullable } from "../../types/common.shared.ts";

/* Storage can throw on any access, in private browsing, with storage turned off or with its quota used up, and the page treats what it keeps as a preference it can
 * do without, so every read and write goes through here and a failure is ignored. Nothing on the page can act on one: no script can win back a quota or leave
 * private browsing, and a log line on every subtab switch or load would drown the messages that matter. A caller that must react to a failure uses the storage API
 * directly. The area is reached inside each guard, because a browser that refuses storage can throw as the page asks for the area itself.
 *
 * A value the page keeps as JSON is one the page wrote itself through here, so a kept value that does not parse was changed by something other than the page. Its
 * read answers the fallback, as a key never written does, and says so on the console: unlike a refused access it repeats only until the page next writes or
 * removes the key, and nothing else names a kept value the page has stopped honoring.
 */

/**
 * Where the page keeps a value: local storage, which outlives the tab, or session storage, which lasts as long as the tab and its reloads.
 */
export type StorageArea = "local" | "session";

/**
 * Which storage a guarded read or write reaches.
 */
export interface StorageOptions {

  // The storage area, local storage when absent.
  readonly area?: StorageArea;
}

/**
 * The options that reach the tab's session storage, for a value that lasts as long as the tab and its reloads.
 */
export const SESSION_STORAGE: StorageOptions = { area: "session" };

// The value a flag is kept as while it is on. A flag that is off is kept as no value at all.
const FLAG_ON = "true";

// Reaches a storage area, which can throw where the browser refuses storage, so each caller reaches it inside its guard.
function storageOf(area: StorageArea): Storage {

  return (area === "session") ? sessionStorage : localStorage;
}

/**
 * Reads a value the page keeps. A read that throws answers no value, as a key never written does.
 * @param key - The key.
 * @param options - The storage area.
 * @returns The value, or null when none is kept or storage cannot be read.
 */
export function safeStorageGet(key: string, { area = "local" }: StorageOptions = {}): Nullable<string> {

  try {

    return storageOf(area).getItem(key);
  } catch {

    return null;
  }
}

/**
 * Keeps a value, or removes the key when there is no value to keep, so a read answers it as a key never written. A write that throws leaves storage as it was.
 * @param key - The key.
 * @param value - The value, or null to keep none.
 * @param options - The storage area.
 */
export function safeStorageSet(key: string, value: Nullable<string>, { area = "local" }: StorageOptions = {}): void {

  if(value === null) {

    safeStorageRemove(key, { area });

    return;
  }

  try {

    storageOf(area).setItem(key, value);
  } catch {

    // Storage is a preference the page can do without, so a write it refuses changes nothing on the page.
  }
}

/**
 * Removes a value, a removal that throws leaving storage as it was.
 * @param key - The key.
 * @param options - The storage area.
 */
export function safeStorageRemove(key: string, { area = "local" }: StorageOptions = {}): void {

  try {

    storageOf(area).removeItem(key);
  } catch {

    // Storage is a preference the page can do without, so a removal it refuses changes nothing on the page.
  }
}

// Reads a kept JSON value, or the fallback when none is kept or it does not parse, which the console reports.
function parseKept<Value>(key: string, stored: Nullable<string>, fallback: Value): Value {

  if(!stored) {

    return fallback;
  }

  try {

    // The page keeps the value itself, in the shape its reader names, so the parsed value is read as that shape here and nowhere else.
    return JSON.parse(stored) as Value;
  } catch(error) {

    // eslint-disable-next-line no-console -- The page goes on with the fallback, so the console alone says a kept value could not be read.
    console.warn("A value the page kept in storage failed to parse.", { key }, error);

    return fallback;
  }
}

/**
 * Reads a JSON value the page keeps, in the shape the page wrote it in through safeStorageSetJson.
 * @param key - The key.
 * @param fallback - What the read answers when no value is kept, storage cannot be read or the kept value does not parse.
 * @param options - The storage area.
 * @returns The value, or the fallback.
 */
export function safeStorageGetJson<Value>(key: string, fallback: Value, options: StorageOptions = {}): Value {

  return parseKept(key, safeStorageGet(key, options), fallback);
}

/**
 * Reads a JSON value the page keeps, as safeStorageGetJson does, and removes it, so a value left for the page that loads next is read once.
 * @param key - The key.
 * @param fallback - What the read answers when no value is kept, storage cannot be read or the kept value does not parse.
 * @param options - The storage area.
 * @returns The value, or the fallback.
 */
export function safeStorageTakeJson<Value>(key: string, fallback: Value, options: StorageOptions = {}): Value {

  const stored = safeStorageGet(key, options);

  safeStorageRemove(key, options);

  return parseKept(key, stored, fallback);
}

/**
 * Keeps a value as JSON, or removes the key when there is no value to keep, so a read answers its fallback.
 * @param key - The key.
 * @param value - The value, in the shape the page reads it back as, or null to keep none.
 * @param options - The storage area.
 */
export function safeStorageSetJson(key: string, value: Nullable<object>, options: StorageOptions = {}): void {

  safeStorageSet(key, (value === null) ? null : JSON.stringify(value), options);
}

/**
 * Reads an on and off flag the page keeps.
 * @param key - The key.
 * @param options - The storage area.
 * @returns Whether the flag is on, off when storage cannot be read.
 */
export function safeStorageGetFlag(key: string, options: StorageOptions = {}): boolean {

  return safeStorageGet(key, options) === FLAG_ON;
}

/**
 * Keeps an on and off flag: kept while it is on, and its key removed while it is off.
 * @param key - The key.
 * @param on - Whether the flag is on.
 * @param options - The storage area.
 */
export function safeStorageSetFlag(key: string, on: boolean, options: StorageOptions = {}): void {

  safeStorageSet(key, on ? FLAG_ON : null, options);
}
