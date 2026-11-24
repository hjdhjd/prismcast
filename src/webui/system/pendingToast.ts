/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pendingToast.ts: A toast queued across a reload: the page queues it and reloads, and the page that loads next shows it once.
 */
import type { Nullable } from "../../types/common.shared.ts";
import type { ToastType } from "../kit/toast.ts";
import { showToast } from "../kit/toast.ts";

/* The toast waits in session storage, which the page that loads next reads and removes in one step. Storage can throw on any access, in private browsing among
 * other cases, and a queued toast is a message the page can do without, so a write storage refuses leaves the reload with no toast to show, and a read that fails
 * is logged and shows none.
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

  try {

    sessionStorage.setItem(PENDING_TOAST_KEY, JSON.stringify({ message, type } satisfies PendingToast));
  } catch {

    // A queued toast is a message the page can do without, so a write storage refuses only leaves the reload with none to show.
  }

  window.location.reload();
}

// Reads the toast queued before the last reload and removes it, so it shows once, or reads none when none is queued or storage cannot be read.
function consumePendingToast(): Nullable<PendingToast> {

  try {

    const queued = sessionStorage.getItem(PENDING_TOAST_KEY);

    if(!queued) {

      return null;
    }

    sessionStorage.removeItem(PENDING_TOAST_KEY);

    // The page queues the toast itself, in this shape, so what it reads back is read as that shape.
    return JSON.parse(queued) as Nullable<PendingToast>;
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast is a message the page can do without, so the console alone says it could not be read.
    console.warn("Pending toast data failed to read or parse.", error);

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
