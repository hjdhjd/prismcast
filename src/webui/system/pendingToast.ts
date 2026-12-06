/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pendingToast.ts: A toast queued across a reload: the page queues it and reloads, and the page that loads next shows it once.
 */

import { SESSION_STORAGE, safeStorageSetJson, safeStorageTakeJson } from "../kit/storage.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ToastType } from "../../routes/kit/components.shared.ts";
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

  safeStorageSetJson(PENDING_TOAST_KEY, { message, type } satisfies PendingToast, SESSION_STORAGE);
  window.location.reload();
}

/**
 * Starts the queued toast: shows the toast queued before the last reload, once, reading it and removing it together, and shows none when none is queued, storage
 * cannot be read or the entry does not parse.
 */
export function startPendingToast(): void {

  const pending = safeStorageTakeJson<Nullable<PendingToast>>(PENDING_TOAST_KEY, null, SESSION_STORAGE);

  if(pending) {

    showToast(pending.message, { type: pending.type });
  }
}
