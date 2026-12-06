/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * providerCheck.ts: A provider login check's answer: its observers, its lines and the newest-check rule.
 */

import { LOG, assertNever, tellObserver } from "../../../utils/index.ts";
import type { LoginVerdict, Nullable, SignIn } from "../../../types/index.ts";
import { clearLoginAttempt, getSignInState } from "../../../config/services/health/signInHealth.ts";
import type { GuideRead } from "../lineup/guideRead.ts";
import type { LoginCheckState } from "./loginCheck.shared.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";

/* Each sign-in record's newest login check request, by its id: its order, which is that check's identity, its kind, and whether it has answered.
 * queueLoginChecks writes it beside the queued check of a provider it gives the same order, checkRowLogin writes it as a sign-in row's check is requested,
 * answerLoginCheck marks it answered, and stopPrecaching clears it. A check answers only while its identity is the one held here, so once a newer check of a
 * service is requested an older one answers nothing more, its first answer and its re-attempt's alike. The record outlives the queued entry, which leaves the
 * queue as its walk starts, and the re-attempt's entry, so each answer is read against it as the answer would go out rather than any queue or slot write keeping
 * it in step. Orders only grow, so every check whose identity differs from the one held here is older than it.
 *
 * The kind says which observer hears the check: a person's check, which the end of a login session asks for, tells the login check observer, and an automatic
 * check, which an automatic login's submit asks for, tells the automatic login check observer. The answered mark stays set once any answer has gone out, so an
 * automatic request reads it, beside the re-attempt still owed, to tell whether a person's check still owes them an answer.
 */
export const newestChecks = new Map<string, { readonly answered: boolean; readonly automatic: boolean; readonly order: number }>();

/**
 * A login check as the login check observer hears of it: the service whose login is checked, by its sign-in record's id, and where the check stands - started,
 * or its verdict.
 */
export interface LoginCheck {

  // The id of the sign-in record whose login is checked.
  readonly service: string;

  // Checking once the check has started, past its browser, login and answered gates, and then the check's verdict.
  readonly state: LoginCheckState;
}

// The login check observer injected by the composition root (app.ts) through setLoginCheckObserver(), as loginMode.ts takes its login-end observer, so this module
// stays free of the page that shows a check. Null until wired.
let loginCheckObserver: Nullable<(check: LoginCheck) => void> = null;

/**
 * Registers the observer told of each person's login check, which is every check but one of the automatic kind, whose states setAutomaticLoginCheckObserver's
 * observer hears instead: checking, once, when the check starts, and then the check's verdict, or the verdict alone for a check answered before it started, confirmed
 * by a read made since its request, or unconfirmed because its request or its turn found it could not read, no browser or an impaired one among the reasons. A
 * provider's check that could not confirm its login is answered once more, later, by its re-attempt's verdict alone, and a sign-in row's check earns no
 * re-attempt. Only a service's newest check answers: once a newer check of the service is requested, the observer hears nothing more of an older one, neither
 * its verdict nor its re-attempt's, and the newer check's own reports follow any Checking the older one left. The contract is fire-and-forget: a synchronous
 * throw is contained here, so it cannot end a run of the requested reads, a re-attempt's pass or a row's reading.
 * @param observer - Function to call with the check's service and state.
 */
export function setLoginCheckObserver(observer: (check: LoginCheck) => void): void {

  loginCheckObserver = observer;
}

// The automatic login check observer injected by the composition root (app.ts) through setAutomaticLoginCheckObserver(), so this module stays free of what an
// automatic login does with its check's answer. Null until wired.
let automaticLoginCheckObserver: Nullable<(check: LoginCheck) => void> = null;

/**
 * Registers the observer told of each automatic login check, the check an automatic login's submit requests, on the terms the login check observer is told of a
 * person's: checking, once, when the check starts, and then its verdict, with its re-attempt's verdict alone later when a provider's check could not confirm the
 * login. A check of the automatic kind is told here alone, so the page that shows a person's checks hears nothing of a check no person asked for. The contract
 * is fire-and-forget, as the login check observer's is.
 * @param observer - Function to call with the check's service and state.
 */
export function setAutomaticLoginCheckObserver(observer: (check: LoginCheck) => void): void {

  automaticLoginCheckObserver = observer;
}

/**
 * Tells the observer of a sign-in record's newest check where that check stands: the automatic login check observer for a check of the automatic kind, and the
 * login check observer for a person's. Every state told is the newest check's, because a provider's check starts only from the queue, whose entry shares the
 * newest check's order, a row's check tells Checking in the turn it takes its order, and each answers only while it is its service's newest. A throw from the
 * observer is contained with one warning that names it.
 * @param signIn - The sign-in record whose login is checked.
 * @param state - Checking, or the check's verdict.
 */
export function tellLoginCheck({ id }: SignIn, state: LoginCheck["state"]): void {

  const automatic = newestChecks.get(id)?.automatic === true;
  const observer = automatic ? automaticLoginCheckObserver : loginCheckObserver;

  tellObserver(automatic ? "automatic login check" : "login check", observer, { service: id, state });
}

// What answered a login check: a provider's guide, which its guide read walks, or a page's sign-in evidence, a sign-in row's page a page reading reads or the
// page of a guide walk whose channels its provider's validator rejects.
type LoginCheckReader = "guide" | "page";

// The words a person's logged-out line ends on, whatever the check read, and the guide read's warnings of a service it finds needing login end on too, its every
// %s the service's name.
export const LOG_IN_REMEDY = " Log in to %s from the alert at the top of PrismCast's web page, or from any %s channel's login icon in the channel table.";

/* The answer lines that name what a check read, by its reader: an automatic check's confirmed line, a person's confirmed line and a person's logged-out line
 * for a flag carrying no ask, each a format whose every %s is the service's name. The other lines name no reader: an ask's, which the guide read's words state
 * because no page a check reads, a row's or a rejected guide's, sits on a site declaring an ask page, an unconfirmed answer's and an automatic check's lines for
 * any verdict but a confirmed one.
 */
const CHECK_LINES: Readonly<Record<LoginCheckReader, { readonly automaticConfirmed: string; readonly confirmed: string; readonly loggedOut: string }>> = {

  guide: {

    automaticConfirmed: "PrismCast logged in to %s automatically: its guide read found its channels.",
    confirmed: "%s is logged in: its guide read after the login window closed found its channels.",
    loggedOut: "%s still needs you to log in: its guide read after the login window closed reached its login page." + LOG_IN_REMEDY
  },
  page: {

    automaticConfirmed: "PrismCast logged in to %s automatically: its page showed it signed in.",
    confirmed: "%s is logged in: its page, read after the login window closed, showed it signed in.",
    loggedOut: "%s still needs you to log in: its page, read after the login window closed, showed it signed out." + LOG_IN_REMEDY
  }
};

/**
 * What answered a guide read's login check, whose lines its answer goes out in: the guide, or its page for a walk with channels that answers logged out,
 * since recordDiscoveryOutcome answers such a walk logged out by its page's sign-in evidence alone, its login wall answering a walk that found none.
 * @param read - The read's channels and the verdict the recorder gave them.
 * @returns The reader whose lines the answer takes.
 */
export function readerOf({ channels, verdict }: Pick<GuideRead, "channels" | "verdict">): LoginCheckReader {

  return ((verdict === "loggedOut") && (channels.length > 0)) ? "page" : "guide";
}

/**
 * Answers a sign-in record's login check with its verdict: logs the result, in the lines of what the check read, and tells the observer, when the check is its
 * service's newest. Only the newest check answers, so once a newer check of the service is requested an older one answers nothing more, its first answer and its
 * re-attempt's alike, and its withheld answer is logged at debug. Each answer is read against the newest check's record as it would go out, so a request landing
 * while the older check waits or walks silences it whichever path answers. A provider's check's first answer and its re-attempt's each come through here, and
 * only the first answer's call site arms the re-attempt marked with the check's identity, for a login it could not confirm and only when the answer went out, so
 * a login that stays unconfirmed earns one more read and no loop, and a superseded check earns none. A login the check found logged out earns no re-attempt,
 * because another walk would meet the same lapsed login until the user logs in, at the login wall or on a page showing the service signed out, and a sign-in
 * row's check, whose one answer comes through here as well, earns none at all. A confirmed answer is the one proof a login worked, whichever login it follows
 * and whatever it read, so it lifts the record of an automatic login attempt under the record's id, and a withheld answer lifts nothing. An answer that
 * goes out marks the check answered. A check of the automatic kind logs lines of its own, since no person closed a login window for it: an info line when it
 * confirms the login, and a debug line naming any other verdict.
 * @param signIn - The sign-in record whose login was checked.
 * @param check - The identity of the check answered, its request's order.
 * @param verdict - The check's verdict.
 * @param reader - What the check read: the provider's guide, or a page, a sign-in row's or a rejected guide walk's.
 * @returns True when the check was its service's newest and the answer went out.
 */
export function answerLoginCheck(signIn: SignIn, check: number, verdict: LoginVerdict, reader: LoginCheckReader): boolean {

  const { id, name } = signIn;
  const lines = CHECK_LINES[reader];
  const newest = newestChecks.get(id);

  if(newest?.order !== check) {

    LOG.debug("precache", "The earlier %s login check's answer is withheld, because a newer check of the service answers it.", name);

    return false;
  }

  newestChecks.set(id, { ...newest, answered: true });

  switch(verdict) {

    case "confirmed": {

      // A confirmed check is the one proof a login worked, whichever login it follows, so it lifts the record of an automatic login attempt on the sign-in.
      clearLoginAttempt(signIn);

      if(newest.automatic) {

        LOG.info(lines.automaticConfirmed, name);

        break;
      }

      LOG.info(lines.confirmed, name);

      break;
    }

    case "loggedOut": {

      if(newest.automatic) {

        LOG.debug("precache", "The automatic %s login check found the service still logged out.", name);

        break;
      }

      // The flag's entry says whether the read reached a login page or a page asking a person for something else, read as every provider-keyed read of the flag
      // reads it, so the line names what the read reached in the words the check's pop-up uses.
      if(getSignInState({ id, kind: "signIn" })?.ask !== undefined) {

        LOG.info("%s still needs you to finish logging in: its guide read after the login window closed reached a page asking for something PrismCast can't " +
          "complete on its own. Finish logging in to %s from the alert at the top of PrismCast's web page, or from any %s channel's login icon in the channel " +
          "table.", name, name, name);

        break;
      }

      LOG.info(lines.loggedOut, name, name, name);

      break;
    }

    case "unconfirmed": {

      if(newest.automatic) {

        LOG.debug("precache", "The automatic %s login check could not confirm the login.", name);

        break;
      }

      LOG.info("PrismCast could not confirm the %s login after the login window closed.", name);

      break;
    }

    default: {

      assertNever(verdict);
    }
  }

  tellLoginCheck(signIn, verdict);

  return true;
}

/**
 * Reads whether the browser can read a guide for a requested read at this turn: a browser is connected and carries no capture impairment, whose repair relaunch
 * waits for the browser to go idle and which a requested walk would hold off.
 * @param deps - The injected dependencies.
 * @returns True when no browser is connected or the connected one is impaired.
 */
export function browserCannotRead(deps: PrecachingDeps): boolean {

  return !deps.isBrowserConnected() || (deps.getCaptureImpairment() !== null);
}
