/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * toast.ts: The page's toast notifications, shown in the one toast container and dismissed by their own close button, their timer or their caller.
 */
import type { Nullable } from "../../types/common.shared.ts";

/**
 * The kind of a toast, which its class and its dismissal follow.
 */
export type ToastType = "error" | "info" | "success" | "warning";

/**
 * An inline button a toast offers between its message and its close button.
 */
export interface ToastAction {

  // The button's label.
  readonly label: string;

  // What a press runs before the toast dismisses itself.
  readonly onclick?: () => void;
}

/**
 * How a toast shows.
 */
export interface ToastOptions {

  // The inline button the toast offers between its message and its close button, none when absent.
  readonly action?: ToastAction;

  // How long the toast stays, in milliseconds, zero keeping it until it is closed, its kind's duration when absent.
  readonly duration?: number;

  // The toast's kind, which its class, its role and its duration follow, info when absent.
  readonly type?: ToastType;
}

// How long each kind of toast stays before it dismisses itself, in milliseconds, zero keeping an error until it is closed.
const TOAST_DURATION_MS: Readonly<Record<ToastType, number>> = { error: 0, info: 5000, success: 5000, warning: 8000 };

/**
 * Dismisses a toast with its slide-out animation. A toast already leaving, by its close button or its timer, is left as it is, so a caller holding a toast the user
 * has closed can still dismiss it.
 * @param toast - The toast.
 */
export function dismissToast(toast: HTMLElement): void {

  if(toast.classList.contains("toast-exit")) {

    return;
  }

  toast.classList.add("toast-exit");
  toast.addEventListener("animationend", () => {

    toast.remove();
  });
}

/**
 * Shows a toast. An error stays until it is closed, and a warning stays longer than a success or an info, unless the caller names a duration, zero keeping the
 * toast until it is closed. An action appends an inline button between the message and the close button. The toast's buttons are its own properties,
 * which live and end with the toast.
 * @param message - The toast's message.
 * @param options - The toast's kind, its duration and its inline button, each with its default when absent, as with none.
 * @returns The toast, or null when the page holds no toast container, so a caller that holds a toast open dismisses it through dismissToast when it is done with it.
 */
export function showToast(message: string, { action, duration, type = "info" }: ToastOptions = {}): Nullable<HTMLElement> {

  const container = document.getElementById("toast-container");

  if(!container) {

    return null;
  }

  const toast = document.createElement("div");

  toast.className = "toast " + type;
  toast.textContent = message;
  toast.setAttribute("role", ((type === "error") || (type === "warning")) ? "alert" : "status");

  if(action?.label) {

    const actionButton = document.createElement("button");

    actionButton.type = "button";
    actionButton.className = "toast-action";
    actionButton.textContent = action.label;
    actionButton.onclick = (): void => {

      action.onclick?.();
      dismissToast(toast);
    };

    toast.appendChild(actionButton);
  }

  const closeButton = document.createElement("button");

  closeButton.type = "button";
  closeButton.className = "toast-close";
  closeButton.textContent = "×";
  closeButton.setAttribute("aria-label", "Dismiss");
  closeButton.onclick = (): void => {

    dismissToast(toast);
  };

  toast.appendChild(closeButton);
  container.appendChild(toast);

  const ms = duration ?? TOAST_DURATION_MS[type];

  if(ms > 0) {

    window.setTimeout(() => {

      dismissToast(toast);
    }, ms);
  }

  return toast;
}
