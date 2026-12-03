/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pendingToast.ts: A toast queued across a reload: the page queues it and reloads, and the page that loads next shows it once.
 */
import { safeStorageGet, safeStorageRemove, safeStorageSet } from "../kit/storage.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ToastType } from "../kit/toast.ts";
import { showToast } from "../kit/toast.ts";

/* The toast waits in the tab's session storage, which the page that loads next reads and removes in one step. A queued toast is a message the page can do without,
 * so it goes through the kit's guarded storage: a write storage refuses leaves the reload with no toast to show, and a read it refuses shows none.
 */

// The session storage key the queued toast waits under.
const PENDING_TOAST_KEY = "pendingToast";

/**
 * A toast queued for the page after a reload.
 */
interface PendingToast {

  // The toast's message.
  readonly message: string;

  // The toast's kind.
  readonly type: ToastType;
}

/**
 * Queues a toast for the page after the next reload and reloads the page, for a change that reaches every part of the page at once.
 * @param message - The toast's message.
 * @param type - The toast's kind, a success when absent.
 */
export function showToastAfterReload(message: string, type: ToastType = "success"): void {

  safeStorageSet(PENDING_TOAST_KEY, JSON.stringify({ message, type } satisfies PendingToast), { area: "session" });
  window.location.reload();
}

// Reads the toast queued before the last reload and removes it, so it shows once, or reads none when none is queued, storage cannot be read or the entry does not
// parse.
function consumePendingToast(): Nullable<PendingToast> {

  const queued = safeStorageGet(PENDING_TOAST_KEY, { area: "session" });

  if(!queued) {

    return null;
  }

  safeStorageRemove(PENDING_TOAST_KEY, { area: "session" });

  try {

    // The page queues the toast itself, in this shape, so what it reads back is read as that shape.
    return JSON.parse(queued) as Nullable<PendingToast>;
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast is a message the page can do without, so the console alone says it could not be read.
    console.warn("Pending toast data failed to parse.", error);

    return null;
  }
}

/**
 * Starts the queued toast: shows the toast queued before the last reload, once.
 */
export function startPendingToast(): void {

  const pending = consumePendingToast();

  if(pending) {

    showToast(pending.message, { type: pending.type });
  }
}
