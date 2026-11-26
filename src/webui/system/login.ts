/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * login.ts: The page's login client: a login started for a source or a service, a login alert dismissed, and login mode ended from the login box.
 */
import { attributeOf, pageElement } from "../kit/dom.ts";
import { extractErrorMessage, postJson, readBody, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { LoginModeStatus } from "../../routes/auth.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { modalDialog } from "../kit/modal.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/* The client is one object, as the channel table is, whose methods start a login, dismiss a login alert and end login mode. The status poll's handle and the
 * helpers those methods share are this module's own, so nothing outside the module reaches them. A login it starts shows the login box over whichever tab is
 * showing, and the status poll hides the box when the session ends elsewhere, by a closed login tab or its timeout. The poll's handle is the client's one piece of
 * state. A login start that opens the login box goes through the one start, a channel's Log in and the login alert's alike, so each takes the same answers and opens
 * the same box; Service Setup's login step keeps its own path, showing its wizard's waiting step in place of the box.
 */

// How often the status poll asks whether the login session still runs, in milliseconds.
const STATUS_POLL_MS = 1000;

/**
 * What a login start names: a service, or a source's own address.
 */
type LoginTarget = { readonly service: string } | { readonly url: string };

/**
 * What a login alert's dismissal names: a service, or the domain of a site no provider owns.
 */
type DismissTarget = { readonly domain: string } | { readonly service: string };

/**
 * The page's login client.
 */
export interface LoginClient {

  dismiss(service: string): Promise<void>;
  dismissSite(domain: string): Promise<void>;
  end(): Promise<void>;
  startForService(service: string, opener?: Nullable<HTMLElement>): Promise<void>;
  startForUrl(url: string, opener?: Nullable<HTMLElement>): Promise<void>;
}

// The status poll's interval while a started login's session runs, and null otherwise.
let statusInterval: Nullable<number> = null;

// Dismisses the alert row the target names. The alert updates over the status stream once the server clears the flag, so a dismissal that lands shows nothing of
// its own and only a failure toasts.
async function dismissAlert(target: DismissTarget): Promise<void> {

  try {

    const answer = await postJson("/auth/dismiss", target);

    if(!answer.success) {

      showToast("Could not dismiss the login alert: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the dismissal failed, so the console alone carries what failed.
    console.error("Login alert dismissal request failed.", error);
    showToast("Could not dismiss the login alert: " + thrownMessage(error), { type: "error" });
  }
}

// Hides the login box.
function hideModal(): void {

  modalDialog.close(pageElement("#login-modal", HTMLDialogElement));
}

// Shows the login box on the page's modal stack, so a login started from Browse's card serves the box above Browse and its Done takes the keyboard.
function showModal(opener?: Nullable<HTMLElement>): void {

  modalDialog.open(pageElement("#login-modal", HTMLDialogElement), { opener });
}

// Stops polling the login session's status.
function stopStatusPolling(): void {

  if(statusInterval !== null) {

    window.clearInterval(statusInterval);
    statusInterval = null;
  }
}

// Polls the login session's status once a second, so a session that ends elsewhere, by a closed tab or its timeout, hides the box with no message, as Done does,
// since that end is answered by the same check of the login a Done's is. A failed poll is logged only at the first failure of each run of failures, since a dead
// route would otherwise fill the console once a second, and a poll that answers, or a new start of the polling, logs the next failure again.
function startStatusPolling(): void {

  stopStatusPolling();

  let errorLogged = false;

  const poll = async (): Promise<void> => {

    try {

      const status = await readBody<LoginModeStatus>(await fetch("/auth/status"));

      errorLogged = false;

      if(!status.active) {

        stopStatusPolling();
        hideModal();
      }
    } catch(error) {

      if(!errorLogged) {

        // eslint-disable-next-line no-console -- A poll that fails shows nothing on the page, so the console alone carries what failed.
        console.warn("Login status poll failed; suppressing further logs until next success.", error);
        errorLogged = true;
      }
    }
  };

  statusInterval = window.setInterval(() => {

    void poll();
  }, STATUS_POLL_MS);
}

// Starts login mode for what the target names, then shows the login box and polls the session's status.
async function startLoginMode(target: LoginTarget, opener?: Nullable<HTMLElement>): Promise<void> {

  try {

    const answer = await postJson("/auth/login", target);

    if(answer.success) {

      showToast("Browser window opened. Finish logging in.", { type: "info" });
      showModal(opener);
      startStatusPolling();
    } else {

      showToast(extractErrorMessage(answer, "Could not start login."), { type: "error" });
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the login did not start, so the console alone carries what failed.
    console.error("Login request failed.", error);
    showToast("Could not start login: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * The page's login client.
 */
export const login: LoginClient = {

  // Dismisses a service's login alert row, from the alert's Dismiss.
  async dismiss(service: string): Promise<void> {

    return dismissAlert({ service });
  },

  // Dismisses the login alert row of a site no provider owns, by the domain its Dismiss carries.
  async dismissSite(domain: string): Promise<void> {

    return dismissAlert({ domain });
  },

  // Ends login mode from the login box's Done, which closes the login tab and hides the box. A Done that lands shows no message of its own, because a login with a
  // provider to check is checked once it ends, and every open page shows that check's pop-ups over the status stream: its result, and a Checking before it when the
  // check starts. Only a failure toasts.
  async end(): Promise<void> {

    stopStatusPolling();

    try {

      await fetch("/auth/done", { method: "POST" });
      hideModal();
    } catch(error) {

      // eslint-disable-next-line no-console -- The toast says login mode did not end cleanly, so the console alone carries what failed.
      console.error("Login end request failed.", error);
      showToast("Error ending login: " + thrownMessage(error), { type: "error" });
      hideModal();
    }
  },

  // Starts login mode for a service, from the login alert's Log in or a login panel's.
  async startForService(service: string, opener?: Nullable<HTMLElement>): Promise<void> {

    return startLoginMode({ service }, opener);
  },

  // Starts login mode at a source's own address, from a login panel's Log in.
  async startForUrl(url: string, opener?: Nullable<HTMLElement>): Promise<void> {

    return startLoginMode({ url }, opener);
  }
};

/**
 * Starts the login client: the actions of a login panel's and the login alert's Log in, the alert's Dismiss and the login box's Done.
 */
export function startLogin(): void {

  registerAction(ACTIONS.dismissServiceLogin, (target) => {

    const service = target.getAttribute("data-service");

    void (service ? login.dismiss(service) : login.dismissSite(attributeOf(target, "data-domain")));
  });

  registerAction(ACTIONS.endLogin, () => {

    void login.end();
  });

  registerAction(ACTIONS.startServiceLogin, (target) => {

    void login.startForService(attributeOf(target, "data-service"), dropdowns.openerOf(target));
  });

  registerAction(ACTIONS.startSourceLogin, (target) => {

    void login.startForUrl(attributeOf(target, "data-url"), dropdowns.openerOf(target));
  });
}
