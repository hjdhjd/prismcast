/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * automaticLogin.ts: Automatic login for PrismCast, logging a service back in with the password Chrome saved once its login lapses.
 */
import type { Dialog, Page } from "puppeteer-core";
import { LOG, assertNever, evaluateWithAbort, formatError, isPageDeathError, pollUntil, runOutsideStreamContext, timeoutSignal } from "../utils/index.ts";
import type { LoginCheck, ProviderPageDeps } from "./precaching.ts";
import type { Nullable, ProviderModule, SignIn } from "../types/index.ts";
import { askOf, landedPageOf } from "./blockedPage.ts";
import { createDiscoveryPage, emulateLayoutSurface, getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isGracefulShutdown, isLoginOnScreen,
  isSavedLoginApprovalOn, registerManagedPage, syncWindowVisibility, unregisterManagedPage } from "./index.ts";
import { endLoginAttempt, getDomainAuthState, getLoginAttemptEnd, isHealthStateLoaded, recordLoginAttempt, subscribeToHealth } from "../config/health.ts";
import { getProvidersForDomain, isProviderInUse, isProviderStreaming } from "./channelSelection.ts";
import { isProviderPageHeld, requestAutomaticLoginCheck, withProviderPage } from "./precaching.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { LoginAttemptStop } from "../config/health.ts";
import { askChromeForSavedLogin } from "./savedLogin.ts";
import { clickSelectorByCoordinate } from "./pointerClick.ts";
import { getAllStreams } from "../streaming/registry.ts";
import { getSignIn } from "../providers/index.ts";
import { isAutomaticLoginEnabled } from "../config/services.ts";
import { loadDocument } from "./navigation.ts";
import { requestCookieCarry } from "./cookieCarry.ts";
import { startOverlayHandling } from "./consent.ts";

/* A service whose login lapses while its automatic login is on gets one background login attempt, on a page of its own opened through the shared page helper
 * in precaching.ts, after health.json holds the attempt's record. Automatic login is off for every service by default, and only a provider whose sign-in record
 * declares a route offers it. The record is the attempt limit: recordLoginAttempt writes it inside the page before any site loads, a standing record drops every
 * later attempt on the domain, and only a confirmed login check lifts it, so a crash, a relaunch or a restart costs one manual login and never a second submit.
 *
 * Each offering provider has one slot, held under its sign-in record's id and written only through writeSlot: armed with the timer of its attempt, or running.
 * How each lifecycle event moves a slot:
 *
 * - A needs-login mark from the health store, which every login wall a tune, a guide read or a session renewal meets already raises, reaches the trigger, which
 *   asks for an attempt on the mark's domain. Each provider on it whose sign-in record declares a route, has automatic login on and holds no slot is armed a few
 *   seconds out, so the page that raised the mark has closed. A mark from a page that asks a person for something besides a login arms nothing, and a mark on a
 *   provider whose slot stands arms nothing more.
 * - A fire reads its gates in a fixed order, synchronously, with no await before the helper acquires the browser: a shutdown, no browser, the setting off, a
 *   provider not in use, a health store whose load could not read health.json, a domain not needing a login or asking for something else, a standing
 *   record, a route that asks Chrome while the running Chrome lacks its one-time approval, and a login on screen each drop the slot, so no blank tab opens when
 *   no record could land. A capture impairment, a stream on the provider and another page of the provider each re-arm the slot after the re-arm delay.
 * - A running attempt arms its deadline first, then writes the record, ending at once when health.json does not hold it, then loads its sign-in record's start
 *   page and walks the login pages it reaches. A stop it meets is written to the record with its reason, logged with what the page showed and told to the stop
 *   observer, and a submitted login asks for an automatic login check and a cookie carry once its page has closed. The check's confirmed answer lifts the
 *   record, and its logged-out answer ends the record as unrecognized.
 * - A login on screen and the setting turned off are read before every click, and each ends the attempt with no end written, so a person always takes over.
 *   A tune of the same service during an attempt meets the login wall and fails fast, as it would with no attempt running.
 * - A browser relaunch, for any cause, kills the attempt's page, which ends the attempt with no end written; the record stands, so the relaunched browser never
 *   repeats the attempt.
 * - A graceful shutdown is read on every arm and every fire, and the exit sequence's stop disposes every timer and aborts a running attempt through the one stop
 *   controller, which closes its page.
 * - A process restart discards the slots, and the record in health.json drops the next mark's fire.
 *
 * Every timer this module arms runs on the clock its dependencies carry, and every callback it arms runs outside any stream context: a mark is usually raised
 * by a stream's tune, so an arm often happens inside that tune's context, and an attempt is the process's work rather than that stream's.
 */

// How far out a needs-login mark arms an attempt, in milliseconds, so the page that raised the mark has closed before the attempt opens one of its own.
const ARM_DELAY_MS = 5000;

// How far out a fire that found the browser or the provider's site busy arms the attempt again, in milliseconds.
const REARM_DELAY_MS = 60000;

/* The attempt's time budget, from the first statement of its page's work to that page's close, in milliseconds. It sits under heldPageWaitMs, the bound on a
 * wait for another page of a provider to close, so a person's login check and a channel browser read waiting on the attempt's page never lapse on it, however
 * long the start page's load takes.
 */
const ATTEMPT_DEADLINE_MS = 60000;

// How long a login form waits for Chrome's own fill, counted from the read that first found its fields, in milliseconds.
const FILL_WAIT_MS = 5000;

// How long a page has to show a marker, a form or another input, a click has to change the page, and a control has to take a click, each in milliseconds.
const PAGE_WAIT_MS = 20000;

// The cadence of the page reads, in milliseconds.
const READ_CADENCE_MS = 500;

/**
 * The tag selector each click and the ask resolve a control by: the attribute value readLoginPage sets on the agree control, the entry marker, the username
 * field, the password field, the submit control, the terms-agreement box and the keep-signed-in box it chose, which the read writes from literals of its own
 * because a page function references nothing outside itself.
 */
export const LOGIN_TAG_SELECTORS: Readonly<Record<"agree" | "entry" | "password" | "remember" | "submit" | "terms" | "username", string>> = {

  agree: "[data-prismcast-login=\"agree\"]",
  entry: "[data-prismcast-login=\"entry\"]",
  password: "[data-prismcast-login=\"password\"]",
  remember: "[data-prismcast-login=\"remember\"]",
  submit: "[data-prismcast-login=\"submit\"]",
  terms: "[data-prismcast-login=\"terms\"]",
  username: "[data-prismcast-login=\"username\"]"
};

/**
 * What one read of a login page answers, booleans alone, so no field's value ever leaves the page: whether the sign-in record's declared agree control is
 * rendered, whether a declared marker that is not itself an input is rendered, whether any other text, tel, number or password input is visible, and for the username
 * field, the password field, the submit control, the terms-agreement box and the keep-signed-in box the read chose, whether each field holds a value, whether
 * the control is enabled and whether each box is ticked, or null when the read found none.
 */
export interface LoginPageReading {

  readonly agree: boolean;
  readonly entry: boolean;
  readonly other: boolean;
  readonly password: Nullable<{ readonly filled: boolean }>;
  readonly remember: Nullable<{ readonly checked: boolean }>;
  readonly submit: Nullable<{ readonly enabled: boolean }>;
  readonly terms: Nullable<{ readonly checked: boolean }>;
  readonly username: Nullable<{ readonly filled: boolean }>;
}

/* AutomaticLoginDeps is the surface the attempt composes on: the shared page helper's own members, the clock among them, every gate a fire reads before it opens a
 * page, the health store's record verbs and readers, the start page's load, the click, the ask of Chrome for a saved login, the check and the cookie carry a
 * submitted login asks for, and the sign-in record lookup the check's answer reads. It is injected as a default parameter threaded through the module's
 * functions, so a test drives an attempt on a virtual clock with stub gates, a stub page and a double of the ask, while production uses
 * defaultAutomaticLoginDeps, built from the functions this module imports.
 */
export interface AutomaticLoginDeps extends ProviderPageDeps {

  readonly askChromeForSavedLogin: typeof askChromeForSavedLogin;
  readonly clickSelectorByCoordinate: typeof clickSelectorByCoordinate;
  readonly endLoginAttempt: typeof endLoginAttempt;
  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getDomainAuthState: typeof getDomainAuthState;
  readonly getLoginAttemptEnd: typeof getLoginAttemptEnd;
  readonly getProvidersForDomain: typeof getProvidersForDomain;
  readonly getSignIn: typeof getSignIn;
  readonly isAutomaticLoginEnabled: typeof isAutomaticLoginEnabled;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly isHealthStateLoaded: typeof isHealthStateLoaded;
  readonly isLoginOnScreen: typeof isLoginOnScreen;
  readonly isProviderInUse: typeof isProviderInUse;
  readonly isProviderPageHeld: typeof isProviderPageHeld;
  readonly isSavedLoginApprovalOn: typeof isSavedLoginApprovalOn;
  readonly loadDocument: typeof loadDocument;
  readonly recordLoginAttempt: typeof recordLoginAttempt;
  readonly requestAutomaticLoginCheck: typeof requestAutomaticLoginCheck;
  readonly requestCookieCarry: typeof requestCookieCarry;
}

export const defaultAutomaticLoginDeps: AutomaticLoginDeps = {

  askChromeForSavedLogin,
  clickSelectorByCoordinate,
  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  endLoginAttempt,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getDomainAuthState,
  getLoginAttemptEnd,
  getProvidersForDomain,
  getSignIn,
  isAutomaticLoginEnabled,
  isBrowserConnected,
  isGracefulShutdown,
  isHealthStateLoaded,
  isLoginOnScreen,
  isProviderInUse,
  isProviderPageHeld,
  isSavedLoginApprovalOn,
  loadDocument,
  recordLoginAttempt,
  registerManagedPage,
  requestAutomaticLoginCheck,
  requestCookieCarry,
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};

// A slot's state: the timer of its attempt, or the attempt in progress.
type AttemptSlot = { readonly kind: "armed"; readonly timer: Disposable } | { readonly kind: "running" };

// Every offering provider's slot, by its sign-in record's id. writeSlot is its only writer.
const slots = new Map<string, AttemptSlot>();

/* The stop controller every attempt carries, as the page helper's abort signal and its waits' signal. The exit sequence's stop aborts it, which closes a running
 * attempt's page, and puts a fresh one in its place, so the stop leaves the module as a new process finds it.
 */
let stopController = new AbortController();

// The stop observer injected by the composition root (app.ts) through setAutomaticLoginStopObserver(), so this module stays free of the page that shows a
// stop. Null until wired.
let stopObserver: Nullable<() => void> = null;

/**
 * How an attempt ended. Aborted: the stop ended it. Ended: it stopped short of a submitted login, for the reason and on the evidence it carries. Failed: its page
 * or a call on it rejected. Submitted: its login went in. Unrecorded: health.json did not take its record, so it contacted no site. Yielded: a login on screen or
 * the setting turned off ended it before a click.
 */
type AttemptOutcome = { readonly kind: "aborted" } | { readonly evidence: string; readonly kind: "ended"; readonly stop: LoginAttemptStop } |
  { readonly error: unknown; readonly kind: "failed" } | { readonly kind: "submitted" } | { readonly kind: "unrecorded" } |
  { readonly kind: "yielded"; readonly reason: string };

/**
 * One read of the attempt's page: the address it landed on, its host and path for the evidence a stop logs and the email-only rule keys on, and the reading.
 */
interface PageRead {

  readonly address: string;
  readonly landed: string;
  readonly reading: LoginPageReading;
}

// Where a step of the page walk leaves the attempt: on a page to judge, the first changed read after a click or a read that shows the page moved on by itself,
// or at the attempt's end. A page read again because it still showed the step this attempt submitted carries when the walk first read it there.
type WalkStep = AttemptOutcome | { readonly kind: "page"; readonly read: PageRead; readonly stepShownAt?: number };

// Where a login form's preparation for its submit leaves the attempt: ready to submit on a read, or a step of the page walk.
type FormStep = WalkStep | { readonly kind: "ready"; readonly read: PageRead };

/**
 * What an attempt has done so far, which the page walk's rules read and the deadline's answer reads after the walk has ended.
 */
interface AttemptProgress {

  // Whether this attempt clicked its provider's agree control.
  agreed: boolean;

  // The host and path of every email-only page whose submit this attempt clicked.
  readonly emailSubmits: Set<string>;

  // Whether this attempt clicked an entry marker.
  entryClicked: boolean;

  // Whether this attempt clicked the submit of a page holding a password field.
  passwordSubmitted: boolean;
}

/**
 * What the page walk carries: the attempt's page and provider, its declared markers, its progress, the deadline's signal and the stop's, which the ask hears
 * together, and the dependencies.
 */
interface AttemptWalk {

  readonly deadline: AbortSignal;
  readonly deps: AutomaticLoginDeps;
  readonly markers: string[];
  readonly page: Page;
  readonly progress: AttemptProgress;
  readonly provider: ProviderModule;
  readonly signal: AbortSignal;
}

// The controls the page walk clicks, each click followed by a wait for the page to change.
type ClickTarget = "agree" | "entry" | "submit";

// The words each click target takes in a stop's evidence.
const TARGET_WORDS: Readonly<Record<ClickTarget, string>> = { agree: "its terms prompt", entry: "its sign-in marker", submit: "its submit control" };

/**
 * Writes a provider's slot, and is the only code that does. It disposes the timer the current slot holds when the next slot does not hold that same timer,
 * compared by identity, and then stores the next slot, or drops the slot when there is none, so no path can replace an armed slot and leave its timer armed.
 * Disposing a timer that already fired does nothing, so a fire moves its own slot through here as well.
 * @param id - The provider's sign-in record's id.
 * @param next - The slot to store, or null to drop it.
 */
function writeSlot(id: string, next: Nullable<AttemptSlot>): void {

  const timerOf = (slot: Nullable<AttemptSlot> | undefined): Disposable | undefined => (slot?.kind === "armed") ? slot.timer : undefined;
  const current = timerOf(slots.get(id));

  if(current && (current !== timerOf(next))) {

    current[Symbol.dispose]();
  }

  if(next) {

    slots.set(id, next);
  } else {

    slots.delete(id);
  }
}

/**
 * Arms a provider's attempt, replacing whatever timer its slot held.
 * @param provider - The offering provider.
 * @param delayMs - How far out the attempt fires, in milliseconds.
 * @param deps - The injected dependencies; the timer arms on their clock and the attempt runs with them.
 */
function armSlot(provider: ProviderModule, delayMs: number, deps: AutomaticLoginDeps): void {

  // The callback runs outside any stream context, whatever context the arm ran in, so nothing the attempt does or logs is attributed to a stream.
  const timer = deps.clock.schedule(() => runOutsideStreamContext(() => {

    void runAttempt(provider, deps);
  }), delayMs);

  writeSlot(provider.signIn.id, { kind: "armed", timer });
}

/**
 * Installs the trigger: subscribes to the health store and asks for an attempt on the domain of each needs-login mark, and of no other event. The handler runs
 * inside the emit of the tune, the guide read or the renewal that raised the mark, so a throw from the request is contained here with one warning and never
 * fails the work whose mark woke it. Called once by the composition root (app.ts), so no site that raises a mark learns of the automatic login.
 * @param deps - The injected dependencies the requests run with; defaults to defaultAutomaticLoginDeps.
 * @returns The unsubscribe function.
 */
export function installAutomaticLoginTrigger(deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): () => void {

  return subscribeToHealth((event): void => {

    if(event.status !== "needsLogin") {

      return;
    }

    try {

      requestAutomaticLogin(event.domain, deps);
    } catch(error) {

      LOG.warn("The automatic login trigger failed: %s.", formatError(error));
    }
  });
}

/**
 * Asks for an automatic login on an auth domain that needs one: arms, a few seconds out, each provider on the domain whose sign-in record declares a route, has
 * automatic login on and holds no slot, so a repeat mark arms nothing more. A mark raised by a page asking a person for something besides a login arms nothing,
 * since no attempt could finish that page. Returns at once during a graceful shutdown. Everything else is read again when the attempt fires.
 * @param domain - The auth domain the needs-login mark names.
 * @param deps - The injected dependencies; defaults to defaultAutomaticLoginDeps.
 */
export function requestAutomaticLogin(domain: string, deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): void {

  // A mark is usually raised by a stream's tune, so this runs as no stream's work, and the lines it logs carry no stream's ID.
  runOutsideStreamContext(() => {

    if(deps.isGracefulShutdown() || (deps.getDomainAuthState(domain)?.ask !== undefined)) {

      return;
    }

    for(const provider of deps.getProvidersForDomain(domain)) {

      const { id, name, route } = provider.signIn;

      if((route === undefined) || !deps.isAutomaticLoginEnabled(id) || slots.has(id)) {

        continue;
      }

      armSlot(provider, ARM_DELAY_MS, deps);

      LOG.debug("browser:automaticLogin", "Arming an automatic login of %s in %ds after its login lapsed.", name, ARM_DELAY_MS / 1000);
    }
  });
}

/**
 * Registers the observer told of each stop an automatic login writes to its record, from an attempt's page or from its login check, once per stop. The contract
 * is fire-and-forget: a synchronous throw is contained here with one warning.
 * @param observer - Function to call after a stop is written.
 */
export function setAutomaticLoginStopObserver(observer: () => void): void {

  stopObserver = observer;
}

/**
 * Tells the stop observer that a stop was written, containing its throw with one warning.
 */
function tellStopObserver(): void {

  try {

    stopObserver?.();
  } catch(error) {

    LOG.warn("The automatic login stop observer failed: %s.", formatError(error));
  }
}

/**
 * Logs a stop at warn with what the attempt saw, in the words a person reads to know the service needs them. This is the one statement of the stop's line.
 * @param signIn - The sign-in record the attempt was for.
 * @param evidence - What the attempt saw, and where.
 */
function warnStop({ name }: SignIn, evidence: string): void {

  LOG.warn("PrismCast couldn't finish logging in to %s automatically (%s). Log in to %s from the alert at the top of PrismCast's web page, or from any %s " +
    "channel's login icon in the channel table.", name, evidence, name, name);
}

/**
 * Notes an automatic login check's report: a logged-out answer means the submitted login did not take, so it ends the record as unrecognized and, when the end
 * changed, warns and tells the stop observer. Every other state writes nothing: a confirmed answer has already lifted the record, Checking says nothing yet, and
 * an unconfirmed answer is answered again by the check's re-attempt. The composition root (app.ts) wires this as the automatic login check observer.
 * @param check - The check's service, the id of the sign-in record it checked, and its state.
 * @param deps - The injected dependencies; defaults to defaultAutomaticLoginDeps.
 */
export function noteAutomaticLoginCheck(check: LoginCheck, deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): void {

  if(check.state !== "loggedOut") {

    return;
  }

  const signIn = deps.getSignIn(check.service);

  if(!signIn || !deps.endLoginAttempt(signIn.stateKey, "unrecognized")) {

    return;
  }

  warnStop(signIn, "its login check after the submit found it still logged out");
  tellStopObserver();
}

/**
 * Stops every automatic login: disposes every armed timer, aborts a running attempt, which closes its page, and drops every slot. Called by the exit sequence,
 * so nothing scheduled can open a page after the browser has been closed. Safe to call when nothing is armed, and safe to call more than once.
 */
export function stopAutomaticLogin(): void {

  stopController.abort();
  stopController = new AbortController();

  for(const id of Array.from(slots.keys())) {

    writeSlot(id, null);
  }
}

/**
 * Runs the attempt of a provider whose timer fired: reads every gate, opens the provider's page through the shared helper when they all pass, and settles the
 * attempt from how its work ended. Never rejects - it is driven by a timer with nobody to hand a rejection to, so every failure becomes an outcome.
 * @param provider - The offering provider.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the attempt has settled.
 */
async function runAttempt(provider: ProviderModule, deps: AutomaticLoginDeps): Promise<void> {

  const { id, name, route, startPage, stateKey } = provider.signIn;

  // A fire finds its own record in the slot, because every write that replaces an armed record disposes that record's timer first.
  if(slots.get(id)?.kind !== "armed") {

    return;
  }

  const drop = (reason: string): void => {

    LOG.debug("browser:automaticLogin", "Skipping the automatic login of %s: %s.", name, reason);
    writeSlot(id, null);
  };
  const rearm = (reason: string): void => {

    LOG.debug("browser:automaticLogin", "Holding the automatic login of %s: %s. Re-arming in %ds.", name, reason, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, deps);
  };

  /* The gates, in their fixed order. Each is read synchronously, and no await lies between the last of them and the browser acquisition the helper reaches with
   * nothing awaited, so an attempt never acquires a browser the connected check found gone, never opens a page the record could not land on, and never starts
   * beside a login a person has on screen; an await inserted here breaks that. The gates that drop the slot read what a later mark or a restart has to change,
   * and the ones that re-arm read what clears on its own within the re-arm delay.
   */
  if(deps.isGracefulShutdown()) {

    drop("PrismCast is shutting down");

    return;
  }

  if(!deps.isBrowserConnected()) {

    drop("no browser is running");

    return;
  }

  if(!deps.isAutomaticLoginEnabled(id)) {

    drop("its automatic login is off");

    return;
  }

  if(!deps.isProviderInUse(provider)) {

    drop("PrismCast does not count it as in use");

    return;
  }

  // A load that could not read health.json leaves the store's writes shut, so no record could land and the page would open only to close again.
  if(!deps.isHealthStateLoaded()) {

    drop("the health store could not read health.json, so no record of the attempt could land");

    return;
  }

  const entry = deps.getDomainAuthState(stateKey);

  if((entry?.status !== "needsLogin") || (entry.ask !== undefined)) {

    drop("its domain does not read as needing a login a password can finish");

    return;
  }

  if(deps.getLoginAttemptEnd(stateKey) !== null) {

    drop("the record of an earlier attempt stands until a login check confirms a login");

    return;
  }

  // The running Chrome was launched without the one-time approval, so an ask of Chrome on its page would be refused, and the attempt would spend its record for
  // nothing. The next quiet restart seeds the approval while the setting asks for it.
  if((route === "askChrome") && !deps.isSavedLoginApprovalOn()) {

    drop("the running browser was launched without the approval its route needs");

    return;
  }

  if(deps.isLoginOnScreen()) {

    drop("a login is on screen");

    return;
  }

  if(deps.getCaptureImpairment() !== null) {

    rearm("the browser is impaired");

    return;
  }

  // A stream's page is matched to the module by its site rather than to a sign-in slot, so this gate reads the module's slug.
  if(isProviderStreaming(provider.slug, deps)) {

    rearm("a stream on it holds its site open");

    return;
  }

  if(deps.isProviderPageHeld(id)) {

    rearm("another page of its site is open");

    return;
  }

  const { signal } = stopController;
  const running: AttemptSlot = { kind: "running" };

  writeSlot(id, running);

  LOG.debug("browser:automaticLogin", "Opening %s to log in to %s automatically.", startPage, name);

  let outcome: AttemptOutcome;

  try {

    // The record lands inside the page before any document loads, so the helper loads nothing itself, and the overlay poll runs for the whole attempt.
    outcome = await withProviderPage({ discoveryOverlay: true, provider, signal, url: startPage, waitUntil: null,
      work: async ({ page }): Promise<AttemptOutcome> => attemptLogin(page, provider, signal, deps) }, deps);
  } catch(error) {

    outcome = signal.aborted ? { kind: "aborted" } : { error, kind: "failed" };
  }

  // A stop during the attempt has already dropped the slot, and a slot armed since then is another attempt's.
  if(slots.get(id) === running) {

    writeSlot(id, null);
  }

  settleAttempt(provider, outcome, deps);
}

/**
 * Acts on how an attempt ended. A submitted login asks for its automatic login check and a cookie carry, with the page already closed. A stop is written to the
 * record, logged at warn with its evidence and told to the stop observer. A failure is logged at warn, and every other end at debug, each leaving the record as it
 * stands.
 * @param provider - The provider the attempt was on.
 * @param outcome - How the attempt ended.
 * @param deps - The injected dependencies.
 */
function settleAttempt(provider: ProviderModule, outcome: AttemptOutcome, deps: AutomaticLoginDeps): void {

  const { signIn } = provider;

  switch(outcome.kind) {

    case "aborted": {

      LOG.debug("browser:automaticLogin", "The automatic login of %s was stopped.", signIn.name);

      break;
    }

    case "ended": {

      deps.endLoginAttempt(signIn.stateKey, outcome.stop);
      warnStop(signIn, outcome.evidence);
      tellStopObserver();

      break;
    }

    case "failed": {

      LOG.warn("The automatic login of %s failed: %s. Its record stands until a login check confirms a login.", signIn.name, formatError(outcome.error));

      break;
    }

    case "submitted": {

      LOG.debug("browser:automaticLogin", "Submitted the automatic login of %s; its login check follows.", signIn.name);
      deps.requestAutomaticLoginCheck(provider);
      deps.requestCookieCarry();

      break;
    }

    case "unrecorded": {

      LOG.debug("browser:automaticLogin", "Ending the automatic login of %s before its load: health.json did not take its record.", signIn.name);

      break;
    }

    case "yielded": {

      LOG.debug("browser:automaticLogin", "The automatic login of %s gave way: %s.", signIn.name, outcome.reason);

      break;
    }

    default: {

      assertNever(outcome);
    }
  }
}

/**
 * The work of an attempt's page. The deadline arms first, ahead of the record and the load, and closes the page when it runs out, so the page closes the
 * deadline's span after the work began however long its load takes. The record comes next, before any document loads, and an answer that health.json does not
 * hold it ends the work with the blank page having contacted no site. Then the dialog and popup listeners, the start page's load and the window policy, and the
 * page walk. A dialog is dismissed and a popup closed, and each closes the page and stops the attempt as unrecognized. The deadline stops an attempt that had not
 * yet submitted a password as unrecognized, and ends one that had as submitted, save one whose walk was reading again a step it submitted, which stops on
 * that step.
 * @param page - The attempt's page, prepared and blank.
 * @param provider - The provider the attempt is on.
 * @param signal - The stop controller's signal.
 * @param deps - The injected dependencies.
 * @returns How the attempt ended.
 */
async function attemptLogin(page: Page, provider: ProviderModule, signal: AbortSignal, deps: AutomaticLoginDeps): Promise<AttemptOutcome> {

  const deadline = timeoutSignal(ATTEMPT_DEADLINE_MS, { clock: deps.clock });
  const closePage = (): void => {

    void page.close().catch(() => { /* Page may already be closed. */ });
  };

  // The deadline's evidence names the address the page showed when the deadline ran out, read before the close because a closed page answers none.
  let deadlineOn = "";
  const onDeadline = (): void => {

    deadlineOn = landedPageOf(page);
    closePage();
  };

  deadline.signal.addEventListener("abort", onDeadline, { once: true });

  // The first dialog or popup the page raises is what stopped the attempt, named with the address the page showed then, and closing the page ends whatever read
  // or wait the walk was in.
  const interrupted: { by: Nullable<string> } = { by: null };

  const onDialog = (dialog: Dialog): void => {

    interrupted.by ??= "a dialog on " + landedPageOf(page);
    void dialog.dismiss().catch(() => { /* The dialog may already be gone. */ });
    closePage();
  };
  const onPopup = (popup: Nullable<Page>): void => {

    interrupted.by ??= "a popup on " + landedPageOf(page);
    void popup?.close().catch(() => { /* The popup may already be closed. */ });
    closePage();
  };
  const progress: AttemptProgress = { agreed: false, emailSubmits: new Set<string>(), entryClicked: false, passwordSubmitted: false };

  try {

    if(!(await deps.recordLoginAttempt(provider.signIn.stateKey))) {

      return { kind: "unrecorded" };
    }

    page.on("dialog", onDialog);
    page.on("popup", onPopup);

    await deps.loadDocument(page, provider.signIn.startPage, { clock: deps.clock, readiness: "domcontentloaded" });

    // The load restores a minimized window on its way in, so the window policy returns it before the walk begins.
    await deps.syncWindowVisibility();

    return await walkLoginPages({ deadline: deadline.signal, deps, markers: provider.signIn.wall?.selectors ?? [], page, progress, provider, signal });
  } catch(error) {

    if(signal.aborted) {

      return { kind: "aborted" };
    }

    if(interrupted.by !== null) {

      return { evidence: interrupted.by, kind: "ended", stop: "unrecognized" };
    }

    if(deadline.signal.aborted) {

      return progress.passwordSubmitted ? { kind: "submitted" } :
        { evidence: "no password submit within " + String(ATTEMPT_DEADLINE_MS / 1000) + "s, on " + deadlineOn, kind: "ended", stop: "unrecognized" };
    }

    return { error, kind: "failed" };
  } finally {

    page.off("dialog", onDialog);
    page.off("popup", onPopup);
    deadline.signal.removeEventListener("abort", onDeadline);
    deadline.cancel();
  }
}

/**
 * Walks the login pages from the start page's first read to the attempt's end, judging one page at a time.
 * @param walk - The attempt's page walk.
 * @returns How the attempt ended.
 */
async function walkLoginPages(walk: AttemptWalk): Promise<AttemptOutcome> {

  let step: WalkStep = { kind: "page", read: await readPage(walk) };

  while(step.kind === "page") {

    // eslint-disable-next-line no-await-in-loop -- Each page is judged only once the step that reached it has landed.
    step = await judgePage(walk, step.read, step.stepShownAt);
  }

  return step;
}

/**
 * Judges one page from its first read, and answers the next page the attempt reaches or the attempt's end.
 *
 * Before this attempt's password submit, a page is judged on its first read that shows a marker, a form or another input, and a page whose reads show none of
 * them for the page wait stops. A page its sign-in record's wall declares as asking a person for something besides a login stops at its first read as needing
 * a person, whatever it renders. A site swaps in its next step a moment after a submit, so a page still showing the step this attempt submitted is read again
 * until it has shown that step for the page wait, and stops then. After the password submit, a password field is such a step, stopping the attempt as needing
 * a person, and a read with no form and no other input ends it submitted. Before it, a rendered agree control, which a sign-in record's steps declare for the
 * terms prompt its logged-out page can cover its sign-in with, takes one click before anything else on the page is judged, and a second prompt stops; and a
 * rendered declared marker that is not itself an input makes an entry page, which takes one click on the entry marker and has nothing else on it judged, so a
 * guide's search box or email field is never filled or read as a login form, and a second entry page stops. Another input that is no login field stops, since
 * it asks for something a saved login cannot give. An attempt takes one password submit and one submit per email-only page, so an email-only form at an
 * address already submitted is such a step too. Any other login form waits for Chrome's fill, asking Chrome when a field stays empty, ticks its
 * terms-agreement box and then a keep-signed-in box its sign-in record's steps declare, each when the read finds it unticked, and takes one click on its submit.
 * @param walk - The attempt's page walk.
 * @param first - The page's first read.
 * @param stepShownAt - When the walk first read this page still on the step it submitted, or undefined for a page that has not shown it.
 * @returns The next page's first read, or the attempt's end.
 */
async function judgePage(walk: AttemptWalk, first: PageRead, stepShownAt?: number): Promise<WalkStep> {

  const { deps, progress, provider } = walk;
  const asking = (next: PageRead): boolean => askOf(next.landed, provider.signIn.wall?.askPages ?? []) !== null;
  let read = first;

  if(!progress.passwordSubmitted && !recognizes(read.reading)) {

    const poll = await pollUntil({ cadenceMs: READ_CADENCE_MS, ceilingMs: PAGE_WAIT_MS, clock: deps.clock, read: async (): Promise<PageRead> => readPage(walk),
      signal: walk.signal, until: (next): boolean => recognizes(next.reading) || asking(next) });

    if(poll.status === "aborted") {

      return { kind: "aborted" };
    }

    if(poll.status === "lapsed") {

      return endAttempt(walk, "unrecognized", "nothing it recognizes for " + String(PAGE_WAIT_MS / 1000) + "s");
    }

    read = poll.value;
  }

  if(asking(read)) {

    return endAttempt(walk, "needsPerson", "a page its provider declares as needing a person");
  }

  const { agree, entry, other, password, username } = read.reading;
  const form = (password !== null) || (username !== null);

  if(progress.passwordSubmitted) {

    if(password !== null) {

      return readStepAgain(walk, "needsPerson", "a password field after its password submit", stepShownAt);
    }

    if(!form && !other) {

      return { kind: "submitted" };
    }
  } else if(agree) {

    return progress.agreed ? endAttempt(walk, "unrecognized", "a second terms prompt") : clickAndAwaitChange(walk, "agree", read);
  } else if(entry) {

    return progress.entryClicked ? endAttempt(walk, "unrecognized", "a second sign-in marker") : clickAndAwaitChange(walk, "entry", read);
  }

  if(other) {

    return endAttempt(walk, "needsPerson", "an input that is no login field");
  }

  if((password === null) && progress.emailSubmits.has(read.address)) {

    return readStepAgain(walk, "unrecognized", "a second email-only form at the same address", stepShownAt);
  }

  const filled = await awaitFill(walk, read);

  if(filled.kind !== "ready") {

    return filled;
  }

  const ticked = await tickBox(walk, filled.read, "terms");
  const kept = (ticked.kind === "ready") ? await tickBox(walk, ticked.read, "remember") : ticked;

  return (kept.kind === "ready") ? clickAndAwaitChange(walk, "submit", kept.read) : kept;
}

/**
 * Answers whether a read shows anything the attempt judges a page by: a rendered entry marker, a login field or another input.
 * @param reading - The read's answer.
 * @returns True when the read shows a marker, a form or another input.
 */
function recognizes(reading: LoginPageReading): boolean {

  return reading.entry || reading.other || (reading.password !== null) || (reading.username !== null);
}

/**
 * Answers a page still showing the step this attempt submitted. A site swaps in its next step a moment after the submit, so a read taken before the swap shows the
 * step again: the page is read again after the read cadence and judged afresh, until it has shown that step for the page wait, when the attempt stops on it.
 * After the password submit, a deadline that closes the page under that read stops the attempt on the step as well, because the deadline's own answer there
 * is a submitted login, whose login check would end it unrecognized; the stop is built before the read, while the page still answers its address.
 * @param walk - The attempt's page walk.
 * @param stop - Why the attempt stops once the step has shown for the page wait.
 * @param seen - What the attempt saw.
 * @param stepShownAt - When the walk first read the page still on the step, or undefined at that first read.
 * @returns The page read again, or the attempt's end.
 */
async function readStepAgain(walk: AttemptWalk, stop: LoginAttemptStop, seen: string, stepShownAt?: number): Promise<WalkStep> {

  const shownAt = stepShownAt ?? walk.deps.clock.now();
  const stopped = endAttempt(walk, stop, seen);

  if((walk.deps.clock.now() - shownAt) >= PAGE_WAIT_MS) {

    return stopped;
  }

  try {

    return { kind: "page", read: await nextRead(walk), stepShownAt: shownAt };
  } catch(error) {

    if(walk.deadline.aborted && !walk.signal.aborted && walk.progress.passwordSubmitted) {

      return stopped;
    }

    throw error;
  }
}

/**
 * Waits for Chrome's own fill of a login form, for up to the fill wait counted from the read that first found the form's fields, and asks Chrome for the saved
 * login once when a field it found is still empty then. One signal, aborted by the deadline or the stop, is built for the ask: the ask is handed it, and the
 * ask is awaited under it, as walkWithDeadline awaits its walk, so an ask that never settles ends at the deadline or the stop, and the ask hears the same end.
 * A filled answer re-reads the page, so the submit click is made on a read that shows the fill, and a re-read with a field still empty stops the attempt as
 * needing a person: the ask finds its fields before it awaits Chrome and rejects when one is gone, so a form re-rendered while Chrome answers leaves its value
 * in a detached field and the shown one empty.
 * @param walk - The attempt's page walk.
 * @param found - The read that first found the form's fields.
 * @returns The read to submit on, the page the form left for, or the attempt's end.
 */
async function awaitFill(walk: AttemptWalk, found: PageRead): Promise<FormStep> {

  const { deps, page } = walk;
  const settled = ({ reading: { password, username } }: PageRead): boolean => ((password === null) && (username === null)) ||
    [ password, username ].every((field) => (field === null) || field.filled);

  if(settled(found)) {

    return ((found.reading.password === null) && (found.reading.username === null)) ? { kind: "page", read: found } : { kind: "ready", read: found };
  }

  const poll = await pollUntil({ cadenceMs: READ_CADENCE_MS, ceilingMs: FILL_WAIT_MS, clock: deps.clock, read: async (): Promise<PageRead> => readPage(walk),
    signal: walk.signal, until: settled });

  if(poll.status === "aborted") {

    return { kind: "aborted" };
  }

  const { password, username } = poll.value.reading;

  if(poll.status === "satisfied") {

    return ((password === null) && (username === null)) ? { kind: "page", read: poll.value } : { kind: "ready", read: poll.value };
  }

  const askSignal = AbortSignal.any([ walk.deadline, walk.signal ]);
  const answer = await waitWithSignal(deps.askChromeForSavedLogin(page, { password: (password === null) ? null : LOGIN_TAG_SELECTORS.password,
    username: (username === null) ? null : LOGIN_TAG_SELECTORS.username }, askSignal), askSignal);

  if(answer !== "filled") {

    return endAttempt(walk, "needsPerson", "a login field Chrome did not fill, and the ask for its saved login answered \"" + answer + "\"");
  }

  const read = await readPage(walk);

  if(!settled(read)) {

    return endAttempt(walk, "needsPerson", "a login field stayed empty after Chrome filled its saved login");
  }

  LOG.debug("browser:automaticLogin", "PrismCast asked Chrome for the %s login it saved for %s, and Chrome filled it in.", walk.provider.signIn.name,
    landedPageOf(page));

  return { kind: "ready", read };
}

/**
 * Ticks a box of the login form before its submit when the read found it unticked, with the hit-tested pointer click the submit takes and no in-page fallback,
 * once the setting and a person's login are read. The box takes one click, and the read after the read cadence decides. A terms-agreement box still unticked,
 * or one the click could not reach, ends the attempt before a submit the site would refuse, while a keep-signed-in box, which the login does not need, leaves
 * the submit to go on without it. A tick leaves the page's shape as it was, so the submit waits for a change from the read the tick left.
 * @param walk - The attempt's page walk.
 * @param filled - The read the form's fill left.
 * @param box - The box to tick.
 * @returns The read to submit on, or the attempt's end.
 */
async function tickBox(walk: AttemptWalk, filled: PageRead, box: "remember" | "terms"): Promise<FormStep> {

  const { deps, page, provider } = walk;

  if(filled.reading[box]?.checked !== false) {

    return { kind: "ready", read: filled };
  }

  const yielded = giveWayBeforeClick(walk);

  if(yielded !== null) {

    return yielded;
  }

  const clicked = await deps.clickSelectorByCoordinate(page, LOGIN_TAG_SELECTORS[box], { clock: deps.clock, inPageFallback: false, piercing: true,
    signal: walk.signal });
  const read = clicked ? await nextRead(walk) : filled;

  if(read.reading[box]?.checked === false) {

    if(box === "terms") {

      return endAttempt(walk, "unrecognized", "its terms-agreement box did not take a tick");
    }

    LOG.debug("browser:automaticLogin", "The keep-signed-in box on %s did not take a tick for %s, so the login goes on without it.", read.address,
      provider.signIn.name);

    return { kind: "ready", read };
  }

  LOG.debug("browser:automaticLogin", (box === "terms") ? "Ticked its terms-agreement box on %s for %s." : "Ticked its keep-signed-in box on %s for %s.",
    read.address, provider.signIn.name);

  return { kind: "ready", read };
}

/**
 * Reads the setting and a person's login before a click, so no click lands once the setting is off or a login is on screen.
 * @param walk - The attempt's page walk.
 * @returns The attempt's end when it gives way, or null when the click may go out.
 */
function giveWayBeforeClick(walk: AttemptWalk): Nullable<AttemptOutcome> {

  if(!walk.deps.isAutomaticLoginEnabled(walk.provider.signIn.id)) {

    return { kind: "yielded", reason: "its automatic login was turned off" };
  }

  return walk.deps.isLoginOnScreen() ? { kind: "yielded", reason: "a login is on screen" } : null;
}

/**
 * Clicks an agree control, an entry marker or a submit control and waits for the page to change. The control is clicked once it is there and, for a submit,
 * enabled, with a hit-tested pointer click through open shadow roots and no in-page fallback, retried while covered within the page wait; the setting and a
 * login on screen are read before every click. A control that leaves the page before its click, or an entry marker a terms prompt comes to cover, hands the
 * page back to be judged, and one never found, enabled or clickable within the page wait stops the attempt.
 * @param walk - The attempt's page walk.
 * @param target - The control to click.
 * @param start - The read the control was judged on.
 * @returns The first read whose address or shape differs from the one the click was made on, or that finds a login field filled at the click empty, the page
 *   the control left, or the attempt's end.
 */
async function clickAndAwaitChange(walk: AttemptWalk, target: ClickTarget, start: PageRead): Promise<WalkStep> {

  const { deps, page, progress, provider } = walk;
  const startedAt = deps.clock.now();

  let read = start;

  for(;;) {

    const { agree, entry, password, submit, username } = read.reading;

    const shown = (target === "agree") ? agree : ((target === "entry") ? (entry && !agree) : ((password !== null) || (username !== null)));

    if(!shown) {

      return { kind: "page", read };
    }

    const ready = (target !== "submit") || (submit?.enabled === true);

    if(ready) {

      const yielded = giveWayBeforeClick(walk);

      if(yielded !== null) {

        return yielded;
      }

      // eslint-disable-next-line no-await-in-loop -- A covered control is clicked again only once the click before it has answered.
      if(await deps.clickSelectorByCoordinate(page, LOGIN_TAG_SELECTORS[target], { clock: deps.clock, inPageFallback: false, piercing: true,
        signal: walk.signal })) {

        if(target === "agree") {

          progress.agreed = true;
        } else if(target === "entry") {

          progress.entryClicked = true;
        } else if(password !== null) {

          progress.passwordSubmitted = true;
        } else {

          progress.emailSubmits.add(read.address);
        }

        LOG.debug("browser:automaticLogin", "Clicked %s on %s for %s.", TARGET_WORDS[target], read.address, provider.signIn.name);

        return awaitChange(walk, target, read);
      }
    }

    if((deps.clock.now() - startedAt) >= PAGE_WAIT_MS) {

      return endAttempt(walk, "unrecognized", TARGET_WORDS[target] + (ready ? " never took a click" : ((submit === null) ? " was never found" : " was never enabled")));
    }

    // eslint-disable-next-line no-await-in-loop -- The control is read again only once the read cadence has passed.
    read = await nextRead(walk);
  }
}

/**
 * Waits for the page to change after a click: for up to the page wait, until a read's landed address or its shape differs from the read the click was made on,
 * or a login field that read found filled reads empty, so only reads taken after that change are judged. A form that turns its login away and clears it is a
 * change, while a submit greying out or a fill landing is none, so a site that greys out its submit while it works on the submit is waited out rather than
 * judged. A changed address is a navigation, after which the window policy is applied again.
 * @param walk - The attempt's page walk.
 * @param target - The control that was clicked.
 * @param clicked - The read the click was made on.
 * @returns The first changed read, or the attempt's end.
 */
async function awaitChange(walk: AttemptWalk, target: ClickTarget, clicked: PageRead): Promise<WalkStep> {

  const { deps } = walk;
  const poll = await pollUntil({ cadenceMs: READ_CADENCE_MS, ceilingMs: PAGE_WAIT_MS, clock: deps.clock, read: async (): Promise<PageRead> => readPage(walk),
    signal: walk.signal, until: (next): boolean => (next.landed !== clicked.landed) || !sameShape(next.reading, clicked.reading) ||
      emptiedField(clicked.reading, next.reading) });

  switch(poll.status) {

    case "aborted": {

      return { kind: "aborted" };
    }

    case "lapsed": {

      return endAttempt(walk, "unrecognized", "no change within " + String(PAGE_WAIT_MS / 1000) + "s of the click on " + TARGET_WORDS[target]);
    }

    default: {

      if(poll.value.landed !== clicked.landed) {

        await deps.syncWindowVisibility();
      }

      return { kind: "page", read: poll.value };
    }
  }
}

/**
 * Answers whether a read shows a page of the same shape as another: the same agree control, entry marker and other inputs, and the same login fields and submit
 * control present or absent. A submit greying out, a fill landing or clearing, or a terms-agreement box ticking leaves the shape as it was.
 * @param first - One read's answer.
 * @param second - The other read's answer.
 * @returns True when the reads show the same shape.
 */
function sameShape(first: LoginPageReading, second: LoginPageReading): boolean {

  return (first.agree === second.agree) && (first.entry === second.entry) && (first.other === second.other) &&
    ((first.password === null) === (second.password === null)) && ((first.submit === null) === (second.submit === null)) &&
    ((first.username === null) === (second.username === null));
}

/**
 * Answers whether a login field the click's read found filled reads empty in a later read, as a form that turns its login away and clears it shows. A field the
 * later read finds none of is a change of shape, which sameShape answers.
 * @param clicked - The read the click was made on.
 * @param next - A later read.
 * @returns True when a field filled at the click reads empty.
 */
function emptiedField(clicked: LoginPageReading, next: LoginPageReading): boolean {

  return ([ "password", "username" ] as const).some((field) => (clicked[field]?.filled === true) && (next[field]?.filled === false));
}

/**
 * Takes the next read after the read cadence.
 * @param walk - The attempt's page walk.
 * @returns The read.
 */
async function nextRead(walk: AttemptWalk): Promise<PageRead> {

  await walk.deps.clock.delay(READ_CADENCE_MS, { signal: walk.signal });

  return readPage(walk);
}

/**
 * Reads the attempt's page with readLoginPage. A read that rejects while the page is still open had its context destroyed by a navigation, so it is taken again
 * on the document the navigation loaded, after the read cadence; any other rejection, a closed page's among them, ends the walk.
 * @param walk - The attempt's page walk.
 * @returns The read.
 */
async function readPage(walk: AttemptWalk): Promise<PageRead> {

  const { deps, markers, page, provider } = walk;

  try {

    const reading = await evaluateWithAbort(page, readLoginPage, [ markers, provider.signIn.steps?.agree ?? null, provider.signIn.steps?.remember ?? null ],
      { clock: deps.clock });

    return { address: landedPageOf(page), landed: page.url(), reading };
  } catch(error) {

    if(!isPageDeathError(error) || page.isClosed()) {

      throw error;
    }
  }

  return nextRead(walk);
}

/**
 * Ends the attempt with a stop, its evidence naming what the attempt saw and the page it saw it on.
 * @param walk - The attempt's page walk.
 * @param stop - Why the attempt stopped.
 * @param seen - What the attempt saw.
 * @returns The attempt's end.
 */
function endAttempt(walk: AttemptWalk, stop: LoginAttemptStop, seen: string): AttemptOutcome {

  return { evidence: seen + " on " + landedPageOf(walk.page), kind: "ended", stop };
}

/**
 * In-page read of a login page, walking the document and every open shadow root. It first removes every tag an earlier read set, so each tag names what this
 * read chose and a control a later render hid is never clicked by an old tag, and then answers what the page shows and tags what it chose with
 * data-prismcast-login, whose selectors LOGIN_TAG_SELECTORS holds. An element is visible when its rectangle has area and its computed visibility is not hidden.
 *
 * - Agree: the first visible match of the sign-in record's declared agree selector, tagged agree.
 * - Entry: the first rendered declared marker that is not itself an input, tagged entry.
 * - Username: the first visible input of type email, or of type text or tel whose autocomplete holds username or email or whose id or name holds user, email,
 *   login or phone, tagged username.
 * - Password: the first visible password input, tagged password.
 * - Other: whether any other visible text, tel, number or password input stands beside them.
 * - Submit: in the password field's form, or the username field's when there is no password field, or else that field's root, the first visible button whose
 *   type is submit or unset, or submit input, or when there is none, the first visible button whose whole text is Next, Sign In or Log In, so a Back, a
 *   Show or a Continue beside it is never one, tagged submit, with whether it is enabled.
 * - Terms: in that field's form alone, the first visible checkbox whose label text, aria-label, name or id reads as agreeing to terms, a license or consent,
 *   and none of them as remember-me or an opt-in to email, offers, a newsletter or marketing, tagged terms, with whether it is ticked.
 * - Remember: the first visible match of the sign-in record's declared keep-signed-in selector in any root, tagged remember, with whether it is ticked.
 * - Filled: whether a field matches :autofill or holds a value that is not empty, a boolean, so no value leaves the page.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its arguments and the page's document and
 * window globals, with every input a parameter and zero outer-scope references, and it walks the roots itself rather than sharing a walk with the pointer
 * click's twins. Exported so unit tests can run it against a synthetic DOM.
 * @param markers - The sign-in record's declared marker selectors.
 * @param agreeSelector - The sign-in record's declared agree selector, or null when it declares none.
 * @param rememberSelector - The sign-in record's declared keep-signed-in selector, or null when it declares none.
 * @returns What the page shows.
 */
export function readLoginPage(markers: readonly string[], agreeSelector: Nullable<string> = null, rememberSelector: Nullable<string> = null): LoginPageReading {

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  // A selector the page rejects as invalid matches nothing in any root, so one bad marker never voids the others.
  const matching = (selector: string): Element[] => roots.flatMap((root) => {

    try {

      return Array.from(root.querySelectorAll(selector));
    } catch {

      return [];
    }
  });

  for(const tagged of matching("[data-prismcast-login]")) {

    tagged.removeAttribute("data-prismcast-login");
  }

  const visible = (element: Element): boolean => {

    const rect = element.getBoundingClientRect();

    return (rect.width > 0) && (rect.height > 0) && (window.getComputedStyle(element).visibility !== "hidden");
  };

  const inputs = matching("input").filter(visible) as HTMLInputElement[];
  const agree = (agreeSelector === null) ? undefined : matching(agreeSelector).find(visible);
  const entry = markers.flatMap((marker) => matching(marker)).find((element) => (element.tagName !== "INPUT") && visible(element));
  const username = inputs.find((input) => (input.type === "email") || ([ "tel", "text" ].includes(input.type) &&
    (/username|email/i.test(input.getAttribute("autocomplete") ?? "") || /user|email|login|phone/i.test(input.id + " " + input.name)))) ?? null;
  const password = inputs.find((input) => input.type === "password") ?? null;
  const field = password ?? username;
  const scope = field?.form ?? (field?.getRootNode() as Document | ShadowRoot | undefined);
  const controls = Array.from(scope?.querySelectorAll<HTMLButtonElement | HTMLInputElement>("button, input[type=\"submit\"]") ?? []);
  const submittable = (control: HTMLButtonElement | HTMLInputElement): boolean => (control.tagName === "INPUT") ||
    [ "submit", null ].includes(control.getAttribute("type")?.toLowerCase() ?? null);
  const submitWord = (control: HTMLButtonElement | HTMLInputElement): boolean => /^(?:next|sign[\s-]*in|log[\s-]*in)$/i.test(control.textContent.trim());
  const submit = controls.find((control) => submittable(control) && visible(control)) ?? controls.find((control) => submitWord(control) && visible(control));
  const filled = (input: HTMLInputElement): boolean => (input.value !== "") || input.matches(":autofill");
  const agreement = (box: HTMLInputElement): boolean => {

    const words = [ ...Array.from(box.labels ?? [], (label) => label.textContent), box.getAttribute("aria-label"), box.name, box.id ].join(" ");

    return /agree|terms|licen[cs]e|eula|consent/i.test(words) && !/remember|keep me|stay signed|e-?mail|newsletter|offer|marketing|promot/i.test(words);
  };
  const terms = Array.from(field?.form?.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]") ?? []).find((box) => visible(box) && agreement(box));
  const remember = (rememberSelector === null) ? undefined : matching(rememberSelector).find(visible) as HTMLInputElement | undefined;

  agree?.setAttribute("data-prismcast-login", "agree");
  entry?.setAttribute("data-prismcast-login", "entry");
  username?.setAttribute("data-prismcast-login", "username");
  password?.setAttribute("data-prismcast-login", "password");
  remember?.setAttribute("data-prismcast-login", "remember");
  submit?.setAttribute("data-prismcast-login", "submit");
  terms?.setAttribute("data-prismcast-login", "terms");

  return {

    agree: agree !== undefined,
    entry: entry !== undefined,
    other: inputs.some((input) => (input !== username) && (input !== password) && [ "number", "password", "tel", "text" ].includes(input.type)),
    password: (password === null) ? null : { filled: filled(password) },
    remember: (remember === undefined) ? null : { checked: remember.checked },
    submit: (submit === undefined) ? null : { enabled: !submit.disabled },
    terms: (terms === undefined) ? null : { checked: terms.checked },
    username: (username === null) ? null : { filled: filled(username) }
  };
}
