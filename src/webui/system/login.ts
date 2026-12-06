/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * login.ts: The page's login client: a login started for a source or a service, a login alert dismissed, and login mode ended from the login box or from Service
 * Setup's login step.
 */

import type { LoginDismissBody, LoginModeStatus, LoginStartBody } from "../../routes/endpoints/auth.shared.ts";
import { attributeOf, pageElement } from "../kit/dom.ts";
import { postJson, readBody, requestAnswer, sendBodiless } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { LOGIN_DIALOG_ID } from "../../routes/root/dialogs.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { dropdowns } from "../kit/dropdowns.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";
import { startPolling } from "./poll.ts";

/* The client is one object, as the channel table is, whose methods start a login, dismiss a login alert and end login mode. The status poll's handle and the
 * helpers those methods share are this module's own, and endLoginMode is the module's exported end request, which the box's Done sends through the client's
 * end. A login it starts shows the login box over whichever tab is showing, and the status poll hides the box when the session ends elsewhere, by a
 * closed login tab or its timeout. Each status request carries a time limit of its own, so one that never answers fails and the next tick sends another, and
 * every stop of the poll aborts the request still out, so no late answer stops a later poll or hides a later box. The poll's handle, whose stop ends the ticks
 * and the request still out, is the client's one piece of state. A login start that opens the login box goes through the one start, a channel's Log in and the
 * login alert's alike, so each takes the same answers and opens the same box. Service Setup's login step sends the same request through requestLoginMode, so it
 * takes the same answers and words, and keeps its own path after it: its wizard's waiting step shows in place of the box, no status poll starts, since that
 * step's Done and Skip end the session, and it ends login mode through endLoginMode, so every end says why when it does not go through.
 */

// How often the status poll asks whether the login session still runs, in milliseconds.
const STATUS_POLL_MS = 1000;

// How long one status request may stay out before it fails as a failed request does, in milliseconds. A limit that ends a slow but live request costs one check,
// and the next goes out at the next tick.
const STATUS_TIME_LIMIT_MS = 5000;

/**
 * What a login start names: a service, or a source's own address, each a field of the login start's body.
 */
type LoginTarget = Required<Pick<LoginStartBody, "service">> | Required<Pick<LoginStartBody, "url">>;

/**
 * What a login alert's dismissal names: a service, or the domain of a site no provider owns, each a field of the dismissal's body.
 */
type DismissTarget = Required<Pick<LoginDismissBody, "domain">> | Required<Pick<LoginDismissBody, "service">>;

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

// The step that stops the status poll and aborts its request still out while a started login's session runs, and null otherwise.
let stopStatusPoll: Nullable<() => void> = null;

// Dismisses the alert row the target names. The alert updates over the status stream once the server clears the flag, so a dismissal that lands shows nothing of
// its own and only a failure toasts.
async function dismissAlert(target: DismissTarget): Promise<void> {

  await requestAnswer(async () => postJson("/auth/dismiss", target), { failure: "Could not dismiss the login alert" });
}

// Hides the login box.
function hideModal(): void {

  modalDialog.close(pageElement("#" + LOGIN_DIALOG_ID, HTMLDialogElement));
}

// Shows the login box on the page's modal stack, so a login started from Browse's card serves the box above Browse and its Done takes the keyboard.
function showModal(opener?: Nullable<HTMLElement>): void {

  modalDialog.open(pageElement("#" + LOGIN_DIALOG_ID, HTMLDialogElement), { opener });
}

// Stops polling the login session's status and aborts the request still out.
function stopStatusPolling(): void {

  if(stopStatusPoll !== null) {

    stopStatusPoll();
    stopStatusPoll = null;
  }
}

/* Polls the login session's status once a second, so a session that ends elsewhere, by a closed tab or its timeout, hides the box with no message, as Done does,
 * since that end is answered by the same check of the login a Done's is. A failed poll is logged only at the first failure of each run of failures, since a dead
 * route would otherwise fill the console once a second, and a poll that answers, or a new start of the polling, logs the next failure again.
 *
 * The shared poller sends one request at a time, so each request carries a fresh STATUS_TIME_LIMIT_MS limit of its own: a request that never answers fails as a
 * failed request does, a run-out logging as any failure, and the next tick sends another, where without the limit it would hold back every later check while
 * the box stays open. Each request is also joined to the polling's own signal, which every stop aborts, Done, an inactive answer and a new start alike, because
 * a request a stop left running would answer into this closure, and its inactive answer would stop the polling a new start began and hide that start's box.
 * A request the stop aborted is no failure, so the catch reads the polling's signal rather than the request's, which a run-out aborts too, and logs nothing.
 */
function startStatusPolling(): void {

  stopStatusPolling();

  const polling = new AbortController();
  let errorLogged = false;

  const poll = async (): Promise<void> => {

    try {

      const signal = AbortSignal.any([ polling.signal, AbortSignal.timeout(STATUS_TIME_LIMIT_MS) ]);
      const status = await readBody<LoginModeStatus>(await fetch("/auth/status", { signal }));

      errorLogged = false;

      if(!status.active) {

        stopStatusPolling();
        hideModal();
      }
    } catch(error) {

      if(polling.signal.aborted) {

        return;
      }

      if(!errorLogged) {

        // eslint-disable-next-line no-console -- A poll that fails shows nothing on the page, so the console alone carries what failed.
        console.warn("Login status poll failed; suppressing further logs until next success.", error);
        errorLogged = true;
      }
    }
  };

  const stopTicks = startPolling(poll, STATUS_POLL_MS);

  stopStatusPoll = (): void => {

    stopTicks();
    polling.abort();
  };
}

/**
 * Tells the server the login in Chrome is done, which ends login mode there, and says why in a toast when the request does not go through. The login box's Done
 * and Service Setup's login step each end login mode through here.
 */
export async function endLoginMode(): Promise<void> {

  await requestAnswer(async () => sendBodiless("POST", "/auth/done"), { failure: "Error ending login" });
}

/**
 * Asks the server to start login mode for what the target names, and says why in a toast when the request does not go through. Every login start sends its
 * request through here: a channel's Log in and the login alert's through the one start, and Service Setup's login step through its own path.
 * @param target - The service, or the source's own address, the login opens at.
 * @returns Whether login mode started.
 */
export async function requestLoginMode(target: LoginTarget): Promise<boolean> {

  return (await requestAnswer(async () => postJson("/auth/login", target), { failure: "Could not start login" })) !== null;
}

// Starts login mode for what the target names, then shows the login box and polls the session's status.
async function startLoginMode(target: LoginTarget, opener?: Nullable<HTMLElement>): Promise<void> {

  if(!(await requestLoginMode(target))) {

    return;
  }

  showToast("Chrome window opened. Finish logging in.", { type: "info" });
  showModal(opener);
  startStatusPolling();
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
    await endLoginMode();
    hideModal();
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
