/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * toast.ts: The page's toast notifications, shown in the one toast container, announced to a screen reader and dismissed by their own close button, their timer
 * or their caller, and the container's place above the dialog the page serves and the menus opened over it.
 */

import { TOAST_ACTION_CLASS, TOAST_BUSY_CLASS, TOAST_EXIT_CLASS, TOAST_HOST_ID, TOAST_SHOWN_CLASS, buttonClass } from "../../routes/kit/components.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { ToastType } from "../../routes/kit/components.shared.ts";
import { announce } from "./announce.ts";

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
 * An inline button a toast offers between its message and its close button.
 */
export interface ToastAction {

  // The button's label.
  readonly label: string;

  // What a press on a toast still standing runs before the toast dismisses itself.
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

  // How long the toast stays, in milliseconds, zero keeping it until it is closed. When absent, a toast standing for work under way stays until it is closed,
  // one offering a button stays for ACTION_TOAST_MS and any other for its kind's duration.
  readonly duration?: number;

  // The toast's kind, which its class, its announcement's priority and its duration follow, info when absent.
  readonly type?: ToastType;
}

/**
 * How long each kind of toast stays before it dismisses itself, in milliseconds, zero keeping an error until it is closed.
 */
export const TOAST_DURATION_MS: Readonly<Record<ToastType, number>> = { error: 0, info: 5000, success: 5000, warning: 8000 };

/**
 * How long a toast offering a button stands, whatever its kind, so a person has the time to press it, in milliseconds.
 */
export const ACTION_TOAST_MS = 10000;

// The host while it stands in a dialog the stack serves, held because that dialog can leave the page with it, and null while it stands on the body, where the
// page renders it and its id finds it.
let hostInDialog: Nullable<HTMLElement> = null;

// Whether a menu has opened since the host last entered the top layer, which leaves the host beneath that menu.
let menuOpenedSince = false;

// The toast host, or null when the page holds none.
function toastHost(): Nullable<HTMLElement> {

  return hostInDialog ?? document.getElementById(TOAST_HOST_ID);
}

// Whether a toast is leaving, its leaving mark set by a dismissal, while its exit keeps it on the page a moment.
function isLeaving(toast: Element): boolean {

  return toast.classList.contains(TOAST_EXIT_CLASS);
}

// Show the host on top of the top layer as a container's last child: it leaves the layer, takes its place and enters the layer again, each standing toast keeping
// its place with no second entrance and a leaving one going at once. Nothing opened since stands above it then.
function showHostIn(host: HTMLElement, container: HTMLElement): void {

  for(const toast of Array.from(host.children)) {

    if(isLeaving(toast)) {

      toast.remove();
    } else {

      toast.classList.add(TOAST_SHOWN_CLASS);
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
 * Removes a leaving toast once every motion it listed as it took its leaving mark has settled. A canceled motion settles as a finished one does, so one motion's
 * rejected finish keeps no toast on the page.
 * @param toast - The toast.
 * @param motion - The toast's own animations.
 */
async function removeOnceSettled(toast: HTMLElement, motion: readonly Animation[]): Promise<void> {

  await Promise.allSettled(motion.map(async (animation) => animation.finished));
  toast.remove();
}

/**
 * Dismisses a toast: it takes the leaving mark, which slides it out, and leaves the page once its own motion settles, finished or canceled, or within the call
 * when it runs none, as under a reduced-motion preference or before it has drawn. The toast's own animations are read once the mark is set, which updates its
 * style first, and the spinner turning on its ::before is no animation of the toast's own, so it holds nothing up. The page waits on no animation event, so a
 * toast whose exit never runs still leaves. A toast already leaving, by its close button or its timer, is left as it is, so a caller holding a toast the user has
 * closed can still dismiss it.
 * @param toast - The toast.
 */
export function dismissToast(toast: HTMLElement): void {

  if(isLeaving(toast)) {

    return;
  }

  toast.classList.add(TOAST_EXIT_CLASS);

  const motion = toast.getAnimations();

  if(motion.length === 0) {

    toast.remove();

    return;
  }

  void removeOnceSettled(toast, motion);
}

/* A toast is heard once, through the page's announcer on the toast as it shows, and is no live region, so nothing else speaks it. The words are its message and, for
 * a toast offering a button, that button's label and "available.", so a person who cannot see the toast hears that an Undo stands ready. An error and a warning speak
 * at high priority, since a person must not miss them.
 */
function announceToast(toast: HTMLElement, { label, message, type }: { readonly label?: string; readonly message: string; readonly type: ToastType }): void {

  announce(toast, { priority: ((type === "error") || (type === "warning")) ? "high" : "normal", words: message + (label ? " " + label + " available." : "") });
}

/**
 * Shows a toast and announces it. A toast standing for work under way stays until its caller dismisses it, one offering an action stays for ACTION_TOAST_MS, an
 * error stays until it is closed, and a warning stays longer than a success or an info. A duration the caller names wins over each of these, zero keeping the
 * toast until it is closed. An action appends an inline button between the message and the close button. A press on the button runs the action once: the toast
 * leaves with the press, and a press on a toast already leaving, which its exit keeps on the page a moment, runs nothing. A toast standing for work under way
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
    actionButton.className = TOAST_ACTION_CLASS + " " + buttonClass("tinted", "sm");
    actionButton.textContent = action.label;
    actionButton.onclick = (): void => {

      if(isLeaving(toast)) {

        return;
      }

      action.onclick?.();
      dismissToast(toast);
    };

    toast.append(actionButton);
  }

  const closeButton = document.createElement("button");

  closeButton.type = "button";
  closeButton.className = "toast-close";
  closeButton.textContent = "×";
  closeButton.setAttribute("aria-label", "Dismiss");
  closeButton.onclick = (): void => {

    dismissToast(toast);
  };

  toast.append(closeButton);
  container.append(toast);
  announceToast(toast, { label: action?.label, message, type });

  const ms = duration ?? (busy ? 0 : (action?.label ? ACTION_TOAST_MS : TOAST_DURATION_MS[type]));

  if(ms > 0) {

    window.setTimeout(() => {

      dismissToast(toast);
    }, ms);
  }

  return toast;
}
