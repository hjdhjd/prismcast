/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * toast.ts: The page's toast notifications, shown in the one toast container, announced to a screen reader and dismissed by their own close button, their timer
 * or their caller, and the container's place above the dialog the page serves and the menus opened over it.
 */
import type { Nullable } from "../../types/common.shared.ts";
import { TOAST_BUSY_CLASS } from "../../routes/components.shared.ts";

/* The toast container is the toast host: one manual popover, so it stands in the browser's top layer, above the page. A modal dialog shown after it would stand
 * above it and leave its toasts dead to a press, so the dialog stack places the host as the served dialog's own last child and shows it again there, and puts it
 * back on the body as the last dialog closes. The host leaves a dialog before that dialog closes, since it would close with it. A move takes every toast out of the
 * page and back, which would replay a standing toast's entrance and cancel the exit dismissToast waits on, so a standing toast keeps its place with no entrance and
 * a leaving one goes at once.
 *
 * A menu opened after the host stands above it as well, and would cover a toast that arrives while it is open. The menus mark each open, and a toast arriving
 * with the mark set first raises the host, which leaves the top layer and enters it again on top by the move's rule, so the toast shows and takes a press. A
 * dialog needs no mark, because the stack shows the host again above every dialog it shows. The raise waits while the focus stands inside the host, which leaving
 * the top layer would drop, and the mark stands for the next toast.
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

  // Whether the toast stands for work under way, which draws the spinner in place of its kind's glyph, false when absent.
  readonly busy?: boolean;

  // How long the toast stays, in milliseconds, zero keeping it until it is closed, its kind's duration when absent.
  readonly duration?: number;

  // The toast's kind, which its class, its announcement's priority and its duration follow, info when absent.
  readonly type?: ToastType;
}

/**
 * The announcement ariaNotify makes, which Chrome and Safari carry on every element and the DOM types the page compiles against do not declare.
 */
interface Announcing {

  ariaNotify(announcement: string, options: { readonly priority: "high" | "normal" }): void;
}

// How long each kind of toast stays before it dismisses itself, in milliseconds, zero keeping an error until it is closed.
const TOAST_DURATION_MS: Readonly<Record<ToastType, number>> = { error: 0, info: 5000, success: 5000, warning: 8000 };

// The host while it stands in a dialog the stack serves, held because that dialog can leave the page with it, and null while it stands on the body, where the
// page renders it and its id finds it.
let hostInDialog: Nullable<HTMLElement> = null;

// Whether a menu has opened since the host last entered the top layer, which leaves the host beneath that menu.
let menuOpenedSince = false;

// The toast host, or null when the page holds none.
function toastHost(): Nullable<HTMLElement> {

  return hostInDialog ?? document.getElementById("toast-container");
}

// Show the host on top of the top layer as a container's last child: it leaves the layer, takes its place and enters the layer again, each standing toast keeping
// its place with no second entrance and a leaving one going at once. Nothing opened since stands above it then.
function showHostIn(host: HTMLElement, container: HTMLElement): void {

  for(const toast of Array.from(host.children)) {

    if(toast.classList.contains("toast-exit")) {

      toast.remove();
    } else {

      toast.classList.add("toast-shown");
    }
  }

  host.hidePopover();
  container.append(host);
  host.showPopover();
  menuOpenedSince = false;
}

/**
 * Notes that a menu has opened, above the toast host in the top layer, so the next toast raises the host.
 */
export function noteMenuOpened(): void {

  menuOpenedSince = true;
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

  showHostIn(host, container);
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

/* A toast is heard once, through ariaNotify on the toast as it shows, and is no live region, so nothing else speaks it. The words are its message and, for a toast
 * offering a button, that button's label and "available.", so a person who cannot see the toast hears that an Undo stands ready. An error and a warning speak at
 * high priority, ahead of what a screen reader is already saying, since a person must not miss them.
 */
function announceToast(toast: HTMLElement, { label, message, type }: { readonly label?: string; readonly message: string; readonly type: ToastType }): void {

  // The element is read through the view that declares ariaNotify, which every element of a supported browser carries.
  (toast as HTMLElement & Announcing).ariaNotify(message + (label ? " " + label + " available." : ""),
    { priority: ((type === "error") || (type === "warning")) ? "high" : "normal" });
}

/**
 * Shows a toast and announces it. An error stays until it is closed, and a warning stays longer than a success or an info, unless the caller names a duration,
 * zero keeping the toast until it is closed. An action appends an inline button between the message and the close button. A toast standing for work under way
 * carries the mark that has the stylesheet draw the spinner in place of its kind's glyph. The toast's buttons are its own properties, which live and end with the
 * toast.
 * @param message - The toast's message.
 * @param options - The toast's kind, its duration, its inline button and whether it stands for work under way, each with its default when absent, as with none.
 * @returns The toast, or null when the page holds no toast container, so a caller that holds a toast open dismisses it through dismissToast when it is done with it.
 */
export function showToast(message: string, { action, busy = false, duration, type = "info" }: ToastOptions = {}): Nullable<HTMLElement> {

  const container = toastHost();

  if(!container) {

    return null;
  }

  // A host off the page, whose dialog left with it, goes back on the body first, so no toast is lost, and a host the page has not shown yet shows. A host a menu
  // opened above since it last showed is raised where it stands, unless the focus stands inside it.
  if(!container.isConnected || !container.matches(":popover-open")) {

    placeToastHost(null);
  } else if(menuOpenedSince && !container.contains(document.activeElement)) {

    showHostIn(container, container.parentElement ?? document.body);
  }

  const toast = document.createElement("div");

  toast.className = "toast " + type;
  toast.classList.toggle(TOAST_BUSY_CLASS, busy);
  toast.textContent = message;

  if(action?.label) {

    const actionButton = document.createElement("button");

    actionButton.type = "button";
    actionButton.className = "toast-action btn btn-tinted btn-sm";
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
  announceToast(toast, { label: action?.label, message, type });

  const ms = duration ?? TOAST_DURATION_MS[type];

  if(ms > 0) {

    window.setTimeout(() => {

      dismissToast(toast);
    }, ms);
  }

  return toast;
}
