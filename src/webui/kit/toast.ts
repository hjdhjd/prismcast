/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * toast.ts: The page's toast notifications, shown in the one toast container and dismissed by their own close button, their timer or their caller, and the
 * container's place above the dialog the page serves.
 */
import type { Nullable } from "../../types/common.shared.ts";

/* The toast container is the toast host: one manual popover, so it stands in the browser's top layer, above the page. A modal dialog shown after it would stand
 * above it and leave its toasts dead to a press, so the dialog stack places the host as the served dialog's own last child and shows it again there, and puts it
 * back on the body as the last dialog closes. The host leaves a dialog before that dialog closes, since it would close with it. A move takes every toast out of the
 * page and back, which would replay a standing toast's entrance and cancel the exit dismissToast waits on, so a standing toast keeps its place with no entrance and
 * a leaving one goes at once.
 */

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

// The host while it stands in a dialog the stack serves, held because that dialog can leave the page with it, and null while it stands on the body, where the
// page renders it and its id finds it.
let hostInDialog: Nullable<HTMLElement> = null;

// The toast host, or null when the page holds none.
function toastHost(): Nullable<HTMLElement> {

  return hostInDialog ?? document.getElementById("toast-container");
}

/**
 * Places the toast host as the last child of the dialog the stack serves, or on the body with none, and shows it there on top of the top layer. A host already
 * standing there and showing is left as it is, so no standing toast moves.
 * @param dialog - The served dialog, or null with none.
 */
export function placeToastHost(dialog: Nullable<HTMLDialogElement>): void {

  const host = toastHost();

  if(!host) {

    return;
  }

  const container = dialog ?? document.body;

  hostInDialog = dialog ? host : null;

  if((host.parentElement === container) && host.matches(":popover-open")) {

    return;
  }

  for(const toast of Array.from(host.children)) {

    if(toast.classList.contains("toast-exit")) {

      toast.remove();
    } else {

      toast.classList.add("toast-shown");
    }
  }

  // The host leaves the top layer before it moves and enters it again on top once it stands in its new place.
  host.hidePopover();
  container.append(host);
  host.showPopover();
}

/**
 * Puts the toast host back on the body when a dialog about to close holds it.
 * @param dialog - The dialog.
 */
export function releaseToastHost(dialog: HTMLDialogElement): void {

  if(hostInDialog && dialog.contains(hostInDialog)) {

    placeToastHost(null);
  }
}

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

  const container = toastHost();

  if(!container) {

    return null;
  }

  // A host off the page, whose dialog left with it, goes back on the body first, so no toast is lost, and a host the page has not shown yet shows.
  if(!container.isConnected || !container.matches(":popover-open")) {

    placeToastHost(null);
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
