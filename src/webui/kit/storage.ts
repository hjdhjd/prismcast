/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * storage.ts: The page's guarded reads and writes of what the browser keeps for it, in local storage or in the tab's session storage.
 */
import type { Nullable } from "../../types/common.shared.ts";

/* Storage can throw on any access, in private browsing, with storage turned off or with its quota used up, and the page treats what it keeps as a preference it can
 * do without, so every read and write goes through here and a failure is ignored. Nothing on the page can act on one: no script can win back a quota or leave
 * private browsing, and a log line on every subtab switch or load would drown the messages that matter. A caller that must react to a failure uses the storage API
 * directly. The area is reached inside each guard, because a browser that refuses storage can throw as the page asks for the area itself.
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
 * Keeps a value, a write that throws leaving storage as it was.
 * @param key - The key.
 * @param value - The value.
 * @param options - The storage area.
 */
export function safeStorageSet(key: string, value: string, { area = "local" }: StorageOptions = {}): void {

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
