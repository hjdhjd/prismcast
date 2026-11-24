/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * storage.ts: The page's guarded reads and writes of what the browser keeps for it in local storage.
 */
import type { Nullable } from "../../types/common.shared.ts";

/* Storage can throw on any access, in private browsing, with storage turned off or with its quota used up, and the page treats what it keeps as a preference it can
 * do without, so every read and write goes through here and a failure is ignored. Nothing on the page can act on one: no script can win back a quota or leave
 * private browsing, and a log line on every subtab switch or load would drown the messages that matter. A caller that must react to a failure uses the storage API
 * directly.
 */

/**
 * Reads a value the page keeps in local storage. A read that throws answers no value, as a key never written does.
 * @param key - The key.
 * @returns The value, or null when none is kept or storage cannot be read.
 */
export function safeStorageGet(key: string): Nullable<string> {

  try {

    return localStorage.getItem(key);
  } catch {

    return null;
  }
}

/**
 * Keeps a value in local storage, a write that throws leaving storage as it was.
 * @param key - The key.
 * @param value - The value.
 */
export function safeStorageSet(key: string, value: string): void {

  try {

    localStorage.setItem(key, value);
  } catch {

    // Storage is a preference the page can do without, so a write it refuses changes nothing on the page.
  }
}

/**
 * Removes a value from local storage, a removal that throws leaving storage as it was.
 * @param key - The key.
 */
export function safeStorageRemove(key: string): void {

  try {

    localStorage.removeItem(key);
  } catch {

    // Storage is a preference the page can do without, so a removal it refuses changes nothing on the page.
  }
}
