/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * automaticLogin.ts: Automatic login for PrismCast, logging a service back in with the password Chrome saved once its login lapses.
 */

import type { Dialog, Frame, HTTPRequest, HTTPResponse, Page, ResourceType } from "puppeteer-core";
import { LOG, assertNever, evaluateWithAbort, extractDomain, formatError, isGracefulShutdown, isPageDeathError, isPageGone, pollUntil, runOutsideStreamContext,
  tellObserver } from "../../../utils/index.ts";
import type { Nullable, ServiceAsk, SignIn, SignInSteps } from "../../../types/index.ts";
import { askOf, recordSignInVerdict } from "../../signIn/signInState.ts";
import { createDiscoveryPage, syncWindowVisibility } from "../../window/sharedWindow.ts";
import { endLoginAttempt, endLoginAttemptTooSlow, getLoginAttemptSlowTries, getSignInState, isLoginAttemptStanding,
  recordLoginAttempt } from "../../../config/services/health/signInHealth.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isSavedLoginApprovalOn } from "../../chrome/browserAccess.ts";
import { isBackgroundPageHeld, withBackgroundPage } from "../backgroundPage.ts";
import { isDomainStreaming, isSignInInUse } from "../../tuning/channelSelection.ts";
import { registerManagedPage, unregisterManagedPage } from "../../window/managedPages.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { BackgroundPageDeps } from "../backgroundPage.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { LoginAttemptStop } from "../../../config/services/health/healthRecords.ts";
import type { LoginCheck } from "../loginCheck/providerCheck.ts";
import { askChromeForSavedLogin } from "./savedLogin.ts";
import { clickSelectorByCoordinate } from "../../page/pointerClick.ts";
import { createSlotScheduler } from "../slotScheduler.ts";
import { emulateLayoutSurface } from "../../window/surfaceEmulation.ts";
import { getAllStreams } from "../../../streaming/registry.ts";
import { getSignIn } from "../../../providers/registry.ts";
import { isAutomaticLoginInEffect } from "../../../config/services/services.ts";
import { isHealthStateLoaded } from "../../../config/services/health/healthFile.ts";
import { isLoginOnScreen } from "../../window/loginMode.ts";
import { isPageWaitError } from "../../page/pageWait.ts";
import { landedPageOf } from "../../signIn/blockedPage.ts";
import { loadDocument } from "../../page/navigation.ts";
import { requestAutomaticLoginCheck } from "../precaching.ts";
import { requestCookieCarry } from "../../chrome/cookieCarry.ts";
import { resolveLoginPage } from "../../../config/profiles/profiles.ts";
import { startOverlayHandling } from "../../page/consent.ts";
import { subscribeToHealth } from "../../../config/services/health/health.ts";

/* A service whose login lapses while its automatic login is in effect gets one background login attempt, on a page of its own opened through the shared page helper in
 * backgroundPage.ts, after health.json holds the attempt's record. Automatic login is off for every service by default, and only a service whose sign-in record declares
 * a route offers it. Wherever this module reads the setting, the request's arm, the fire's switch gate and the give-way among them, it reads isAutomaticLoginInEffect,
 * the service's switch on and the service list enabling the service, so a service a saved list leaves out reads as one whose switch is off, its saved switch acting again
 * once the service is enabled. The record is the attempt limit: recordLoginAttempt writes it inside the page before any site loads, a standing record drops every later
 * attempt on the sign-in, and only a confirmed login check lifts it, so a crash, a relaunch or a restart costs one manual login and never a second submit, save that a
 * relaunch or a gone browser after the password submit ends the attempt submitted, so its login check follows while the record still bars a second submit.
 *
 * The one end that leaves the way open is too slow: an attempt whose login page was still loading when its time ran out, before any password went in. Its
 * record carries the slow tries in a row and blocks nothing, so the attempt is tried again SLOW_RETRY_DELAY_MS out, and SLOW_ALERT_RETRY_DELAY_MS out from
 * SLOW_TRIES_IN_A_ROW slow tries on, with no stop written and no person flagged. Every other end leaves no count, so a try that ends any other way resets it,
 * and a verified reading of the service lifts a too-slow record with its count. From SLOW_TRIES_IN_A_ROW slow tries on, isAutomaticLoginTooSlow reads true and
 * the login alert says the service's login page is too slow to load, through the try that follows as well: the slow end that reaches the count warns once and
 * tells the stop observer, and a try begun at or past it that ends neither in a stop nor in a slow end its record took tells the observer as the line leaves.
 * The series ends at SLOW_TRIES_CEILING slow tries in a row: the slow end that reaches it writes the stop stayedSlow in place of a too-slow end, which warns
 * and tells the stop observer as every stop does and stands until a confirmed login check, so nothing more is tried until a login is confirmed.
 *
 * Each offering sign-in record has one slot, held under its id and written only through the module's slot scheduler: armed with the timer of its attempt, or
 * running, carrying the slow tries its attempt record held as the attempt began. How each lifecycle event moves a slot:
 *
 * - A needs-login mark from the health store, which every login wall a tune, a guide read or a session renewal meets already raises, reaches the trigger, which asks for
 *   an attempt on the mark's sign-in record. The record, when it declares a route, has automatic login in effect and holds no slot, is armed a few seconds out, so the
 *   page that raised the mark has closed. A mark on a site arms nothing, since only a record has a route, a mark from a page that asks a person for something besides a
 *   login arms nothing, and a mark on a record whose slot stands arms nothing more.
 * - A fire reads its gates in a fixed order, synchronously, with no await before the helper acquires the browser: a shutdown, no browser, the setting off, a
 *   service not in use, a health store whose load could not read health.json, a sign-in not needing a login or asking for something else, a standing
 *   record, a route that asks Chrome while the running Chrome lacks its one-time approval, and a login on screen each drop the slot, so no blank tab opens when
 *   no record could land. A too-slow record is no standing record, so its fire goes on and reads the slow tries the record holds. A capture impairment, a
 *   stream on the service and another page of the service each re-arm the slot after the re-arm delay.
 * - A running attempt arms its limit and its cap first, then writes the record, ending at once when health.json does not hold it, then loads the page a
 *   person's login of its service opens, its sign-in record's start page after the one login page override, and walks the login pages it reaches. The limit
 *   closes the page as it comes due unless the page is still loading then, when the attempt holds on to the cap, which closes the page whatever it is doing;
 *   past the limit a page that has gone quiet stops at its page wait. A stop it meets is written to the record with its reason, logged with what the page
 *   showed and told to the stop observer, and a stop on a page its sign-in record declares as asking a person for something besides a login also hands the
 *   sign-in state writer a logged-out verdict carrying that ask, so the login alert asks the person to finish the login. A submitted login on a record
 *   declaring a settled answer keeps its page open until that answer arrives after its password submit or its time runs out, reading the give-way at every
 *   turn, and the stop, a dialog or a popup end the wait as they end every wait. A submitted login asks for an automatic login check and a cookie carry once
 *   its page has closed. The check's confirmed answer lifts the record, and its logged-out answer ends the record as unrecognized. The cap before a password
 *   submit, or a start page whose load gives up at its ceiling while still loading, ends the attempt too slow, and its settle writes the slow tries in a row
 *   and arms the next try, or at SLOW_TRIES_CEILING writes the stop stayedSlow and arms nothing.
 * - A login on screen and the setting turned off are read before every click, the overlay poll's on the attempt's page among them, again once a pointer
 *   click's settle has passed, before the ask of Chrome and at every turn of every page wait, the fill wait's among them, from the attempt's start, and an
 *   impaired browser there once the attempt has run past its limit, so a person always takes over and a repair relaunch waits at most the limit for an
 *   attempt inside it. A read that would give way holds the overlay poll's clicks, and ends the attempt at the walk's next turn: as a yield before the
 *   password submit, with no end written and the record standing until a confirmed login check, and as a submitted login after it, its login check and
 *   cookie carry following. A dialog or popup on the page stops the attempt before the password submit, and the page closing or its browser going away fails
 *   it there; after the password submit each ends it submitted, its login check following while the record still bars a second submit. A tune of the same
 *   service during an attempt meets the login wall and fails fast, as it would with no attempt running.
 * - A browser relaunch, for any cause, kills the attempt's page, which ends the attempt with no end written, failed before the password submit and submitted
 *   after it, its login check following; the record stands however the attempt ends, so the relaunched browser never repeats the attempt.
 * - A slot armed for the next try after a too-slow end clears through the fire's own gates: a confirmed login check or a verified reading marks the sign-in
 *   verified and lifts the record, and a dismissal clears the flag, so the fire drops at its needs-login gate until the next lapse's mark; the setting turned
 *   off and a login on screen drop it with the record and its count kept; and a try that ends any other way arms nothing. A mark while the slot stands arms
 *   nothing, so from SLOW_TRIES_IN_A_ROW slow tries on the tries stay SLOW_ALERT_RETRY_DELAY_MS apart, until the slow end that reaches SLOW_TRIES_CEILING
 *   arms none. Its stop then drops every later mark's fire at the standing record, a verified reading leaving it, until a confirmed login check lifts it.
 * - A graceful shutdown is read on every arm and every fire, and the exit sequence's stop disposes every timer and aborts a running attempt through the one stop
 *   controller, which closes its page.
 * - A process restart discards the slots. A standing record in health.json drops the next mark's fire, and a too-slow one keeps its count, so the next mark
 *   arms one try that reads it, and SLOW_TRIES_CEILING bounds those tries as it bounds the rest.
 *
 * Every page wait of the walk counts from the page's last loading moment, so a login page whose form's code is still arriving is waited out and a page that has
 * gone quiet stops a page wait after it went quiet. The moment is read from the page's own requests in flight, which the attempt's page tracks from its record
 * on: its main frame's navigation, and every document, script or stylesheet a frame requests on the page's own site, so another site's traffic and a page's
 * beacons never read as loading. One rule, isStillLoading, reads the tracker, and every wait that asks whether the page is still loading asks it. Before the
 * password submit, a login form or another input is acted on from a read taken once the page has settled, or a page wait after it first showed, so a box that
 * draws after its field is ticked, and a declared keep-signed-in box no read found is logged at the password submit.
 *
 * Every timer this module arms runs on the clock its dependencies carry, and every instant it reads to measure a wait is that clock's monotonic reading, so a
 * step of the time of day moves no page wait. Every callback it arms runs outside any stream context: a mark is usually raised by a stream's tune, so an arm
 * often happens inside that tune's context, and an attempt is the process's work rather than that stream's.
 */

// How far out a needs-login mark arms an attempt, in milliseconds, so the page that raised the mark has closed before the attempt opens one of its own. A
// TV Everywhere login in tvEverywhereLogin.ts arms this far out too, on the mark of a channel website or of a sign-in record declaring its TV provider link.
export const ARM_DELAY_MS = 5000;

// How far out a fire that found the browser or the service's site busy arms the attempt again, in milliseconds, and a TV Everywhere login's fire that found the same.
export const REARM_DELAY_MS = 60000;

/* The attempt's limit, from the first statement of its page's work to that page's close, in milliseconds. It sits under heldPageWaitMs, the bound on a wait
 * for another page of a service to close, so a channel browser read waiting on the attempt's page never lapses on it, however long the start page's load
 * takes. A page still loading as the limit comes due holds the attempt to ATTEMPT_CAP_MS, past that bound, so a channel browser read waiting on it can fail
 * busy and an age or approval restart waits for it, while a person's login on screen, the setting turned off and an impaired browser end it at the walk's next turn.
 * A login check of the record waits through the whole attempt instead, since the attempt's page declares ATTEMPT_CAP_MS as its hold and the check waits
 * heldPageWaitMs past that hold's end, so the requested reads queued behind a provider's check wait with it, for up to ATTEMPT_CAP_MS plus heldPageWaitMs. A
 * TV Everywhere login's try, one TV provider's turn at linking a site, is held to this limit as well.
 */
export const ATTEMPT_DEADLINE_MS = 60000;

// The attempt's cap, counted from the same first statement, in milliseconds: the longest a page still loading holds the attempt, which then ends too slow
// before a password submit and submitted after one. A TV Everywhere login's page is held to it as well, every try included.
export const ATTEMPT_CAP_MS = 180000;

// How far out a too-slow end arms the next try, in milliseconds, while its slow tries in a row are fewer than SLOW_TRIES_IN_A_ROW.
const SLOW_RETRY_DELAY_MS = 600000;

// How far out a too-slow end arms the next try, in milliseconds, from SLOW_TRIES_IN_A_ROW slow tries in a row on.
const SLOW_ALERT_RETRY_DELAY_MS = 3600000;

// How many slow tries in a row move the next try out to SLOW_ALERT_RETRY_DELAY_MS.
const SLOW_TRIES_IN_A_ROW = 3;

// The slow tries in a row at which a slow series ends: the slow end that reaches it writes the stop stayedSlow in place of a too-slow end, and that stop
// stands until a confirmed login check as every stop does, so no try follows it.
const SLOW_TRIES_CEILING = 6;

// How long a login form waits for Chrome's own fill, counted from the read that first found its fields, in milliseconds.
const FILL_WAIT_MS = 5000;

/* How long a page has to show a marker, a form or another input, a click has to change the page, and a control has to take a click, each in milliseconds. A
 * page wait counts from the page's last loading moment, read from the page's own requests in flight by isStillLoading, so it lapses only once the page has
 * been quiet for this long, and never sooner than this long after the wait began. A TV Everywhere login waits this long for a site's link control, or for its
 * TV provider picker on a start page that is the picker itself, and for a TV provider's tile.
 */
export const PAGE_WAIT_MS = 20000;

// The cadence of the page reads, in milliseconds.
const READ_CADENCE_MS = 500;

// The kinds of request a frame makes to draw its page, the ones the page's loading counts beside its main frame's navigation.
const LOADING_RESOURCE_TYPES: readonly ResourceType[] = [ "document", "script", "stylesheet" ];

// The hosts of the human checks a login page can raise: a frame served from a listed host or a subdomain of one is a human check. hCaptcha's frame was
// measured on Sling TV's sign-in page on 2026-11-13, and a provider joins once a login page is measured raising it.
const HUMAN_CHECK_HOSTS: readonly string[] = ["hcaptcha.com"];

/**
 * The tag selector each click and the ask resolve a control by: the attribute value readLoginPage sets on the agree control, the sign-in choice, the popup's
 * close control, the entry marker, the username field, the password field, the submit control, the terms-agreement box and the keep-signed-in box it chose,
 * which the read writes from literals of its own because a page function references nothing outside itself.
 */
export const LOGIN_TAG_SELECTORS: Readonly<Record<"agree" | "choice" | "close" | "entry" | "password" | "remember" | "submit" | "terms" | "username", string>> = {

  agree: "[data-prismcast-login=\"agree\"]",
  choice: "[data-prismcast-login=\"choice\"]",
  close: "[data-prismcast-login=\"close\"]",
  entry: "[data-prismcast-login=\"entry\"]",
  password: "[data-prismcast-login=\"password\"]",
  remember: "[data-prismcast-login=\"remember\"]",
  submit: "[data-prismcast-login=\"submit\"]",
  terms: "[data-prismcast-login=\"terms\"]",
  username: "[data-prismcast-login=\"username\"]"
};

/**
 * What one read of a login page answers, booleans alone, so no field's value ever leaves the page: whether the sign-in record's declared agree control is
 * rendered, whether its declared sign-in choice and popup's close control show, whether a declared marker that is not itself an input is rendered, whether
 * a frame served from a human-check host the read is handed shows, whether any other text, tel, number or password input is visible, and for the username
 * field, the password field, the submit control, the terms-agreement box and the keep-signed-in box the read chose, whether each field holds a value, whether
 * the control is enabled and whether each box is ticked, or null when the read found none.
 */
export interface LoginPageReading {

  readonly agree: boolean;
  readonly choice: boolean;
  readonly close: boolean;
  readonly entry: boolean;
  readonly humanCheck: boolean;
  readonly other: boolean;
  readonly password: Nullable<{ readonly filled: boolean }>;
  readonly remember: Nullable<{ readonly checked: boolean }>;
  readonly submit: Nullable<{ readonly enabled: boolean }>;
  readonly terms: Nullable<{ readonly checked: boolean }>;
  readonly username: Nullable<{ readonly filled: boolean }>;
}

/* AutomaticLoginDeps is the surface the attempt composes on: the shared page helper's own members, the clock among them, every gate a fire reads before it opens a
 * page, the health store's record verbs and readers, the sign-in state writer a stop on an ask page records its verdict through, the login page override the
 * start page resolves through, the start page's load, the click, the ask of Chrome for a saved login, the check and the cookie carry a submitted login asks
 * for, and the registry's sign-in record lookup by id, for a mark's record and for the check's answer. It is injected as a default parameter
 * threaded through the module's functions, so a test drives an attempt on a virtual clock with stub gates, a stub page and a double of the ask, while
 * production uses defaultAutomaticLoginDeps, built from the functions this module imports.
 */
export interface AutomaticLoginDeps extends BackgroundPageDeps {

  readonly askChromeForSavedLogin: typeof askChromeForSavedLogin;
  readonly clickSelectorByCoordinate: typeof clickSelectorByCoordinate;
  readonly endLoginAttempt: typeof endLoginAttempt;
  readonly endLoginAttemptTooSlow: typeof endLoginAttemptTooSlow;
  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getLoginAttemptSlowTries: typeof getLoginAttemptSlowTries;
  readonly getSignIn: typeof getSignIn;
  readonly getSignInState: typeof getSignInState;
  readonly isAutomaticLoginInEffect: typeof isAutomaticLoginInEffect;
  readonly isBackgroundPageHeld: typeof isBackgroundPageHeld;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly isHealthStateLoaded: typeof isHealthStateLoaded;
  readonly isLoginAttemptStanding: typeof isLoginAttemptStanding;
  readonly isLoginOnScreen: typeof isLoginOnScreen;
  readonly isSavedLoginApprovalOn: typeof isSavedLoginApprovalOn;
  readonly isSignInInUse: typeof isSignInInUse;
  readonly loadDocument: typeof loadDocument;
  readonly recordLoginAttempt: typeof recordLoginAttempt;
  readonly recordSignInVerdict: typeof recordSignInVerdict;
  readonly requestAutomaticLoginCheck: typeof requestAutomaticLoginCheck;
  readonly requestCookieCarry: typeof requestCookieCarry;
  readonly resolveLoginPage: typeof resolveLoginPage;
}

export const defaultAutomaticLoginDeps: AutomaticLoginDeps = {

  askChromeForSavedLogin,
  clickSelectorByCoordinate,
  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  endLoginAttempt,
  endLoginAttemptTooSlow,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getLoginAttemptSlowTries,
  getSignIn,
  getSignInState,
  isAutomaticLoginInEffect,
  isBackgroundPageHeld,
  isBrowserConnected,
  isGracefulShutdown,
  isHealthStateLoaded,
  isLoginAttemptStanding,
  isLoginOnScreen,
  isSavedLoginApprovalOn,
  isSignInInUse,
  loadDocument,
  recordLoginAttempt,
  recordSignInVerdict,
  registerManagedPage,
  requestAutomaticLoginCheck,
  requestCookieCarry,
  resolveLoginPage,
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};

// A slot's state: the timer of its attempt, or the attempt in progress with the slow tries in a row its record held as the attempt began.
type AttemptSlot = { readonly kind: "armed"; readonly timer: Disposable } | { readonly kind: "running"; readonly slowTries: number };

// Every offering sign-in record's slot, by its id, and the stop controller every attempt carries as the page helper's abort signal and its waits' signal, each
// held by the module's slot scheduler, the slots' only writer.
const scheduler = createSlotScheduler<AttemptSlot>((slot: AttemptSlot): Disposable | undefined => (slot.kind === "armed") ? slot.timer : undefined);

// The stop observer injected by the composition root (app.ts) through setAutomaticLoginStopObserver(), so this module stays free of the page that shows a
// stop. Null until wired.
let stopObserver: Nullable<() => void> = null;

/**
 * How an attempt ended. Aborted: the stop ended it. Ended: it stopped short of a submitted login, for the reason and on the evidence it carries, and on a page
 * its sign-in record declares as asking a person for something besides a login, with what that page asks for; a dialog or popup before its password submit
 * ends it so. Failed: its page or a call on it rejected, before its password submit or, after it, on a page still open on a connected browser. Submitted: its
 * login went in, its login check and cookie carry to follow, with the give-way's reason when a give-way after its password submit ended it, and with what
 * interrupted it when a dialog, a popup, its page closing or its browser going away after its password submit ended it. TooSlow: its login page was still
 * loading when its time ran out before a password submit, on the evidence it carries. Unrecorded: health.json did not take its record, so it contacted no site.
 * Yielded: before its password submit, the setting turned off, a login on screen or, once it had run past its limit, an impaired browser ended it at a read
 * before a click or at a turn of a page wait, its record standing until a confirmed login check.
 */
type AttemptOutcome = { readonly kind: "aborted" } |
  { readonly ask?: ServiceAsk; readonly evidence: string; readonly kind: "ended"; readonly stop: LoginAttemptStop } |
  { readonly error: unknown; readonly kind: "failed" } | { readonly interruption?: string; readonly kind: "submitted"; readonly reason?: string } |
  { readonly evidence: string; readonly kind: "tooSlow" } | { readonly kind: "unrecorded" } | { readonly kind: "yielded"; readonly reason: string };

/**
 * One read of the attempt's page: the address it landed on, its host and path for the evidence a stop logs and the email-only rule keys on, the reading, and
 * whether the page had settled as the read began, with no counted request in flight and none left within the read cadence.
 */
interface PageRead {

  readonly address: string;
  readonly landed: string;
  readonly reading: LoginPageReading;
  readonly settled: boolean;
}

// Where a step of the page walk leaves the attempt: on a page to judge, the first changed read after a click or a read that shows the page moved on by itself,
// or at the attempt's end. A page read again because it still showed the step this attempt submitted carries when the walk first read it there.
type WalkStep = AttemptOutcome | { readonly kind: "page"; readonly read: PageRead; readonly stepShownAt?: number };

// Where a login form's preparation for its submit leaves the attempt: ready to submit on a read, or a step of the page walk.
type FormStep = WalkStep | { readonly kind: "ready"; readonly read: PageRead };

// Where a page wait's reads leave the attempt: on the read the wait was for, at the wait's lapse, or at the attempt's end.
type PagePoll = AttemptOutcome | { readonly kind: "lapsed" } | { readonly kind: "satisfied"; readonly read: PageRead };

/**
 * What an attempt has done so far, which the page walk's rules read, the overlay poll's click gate reads through giveWayReason, and the deadline's answer reads
 * after the walk has ended.
 */
interface AttemptProgress {

  // Whether this attempt clicked the agree control its sign-in record declares.
  agreed: boolean;

  // Whether this attempt clicked the sign-in choice its sign-in record declares.
  chose: boolean;

  // The host and path of every page on which this attempt clicked the popup's close control its sign-in record declares.
  readonly closedOn: Set<string>;

  // The clock's monotonic reading when the attempt's page first received the answer its sign-in record declares as settled after this attempt's password submit,
  // since only a page past its password submit can be the signed-in page, or null until it has, which the wait after a submitted login reads.
  declaredAnswerAt: Nullable<number>;

  // The host and path of every email-only page whose submit this attempt clicked.
  readonly emailSubmits: Set<string>;

  // Whether this attempt clicked an entry marker.
  entryClicked: boolean;

  // Whether a human check's frame shows, the answer of the latest read of this attempt that resolved, which an unrecognized end reads. A read the page's close
  // or a navigation rejects answers nothing, so the answer of the read before it stands.
  humanCheck: boolean;

  // Whether this attempt clicked the submit of a page holding a password field.
  passwordSubmitted: boolean;

  // Whether this attempt has run past its limit, its page still loading as the limit came due, which an impaired browser's give-way waits for.
  pastLimit: boolean;

  // Whether a read of this attempt found the keep-signed-in box its sign-in record declares.
  rememberShown: boolean;

  // How the attempt's time ran out, once it has: whether the cap ended it rather than the limit, and whether isStillLoading read the page as still loading then.
  timeRanOut: Nullable<{ readonly atCap: boolean; readonly stillLoading: boolean }>;
}

/**
 * What an attempt's page has loaded, from the requests tracksLoginPageRequest counts, which isStillLoading reads.
 */
interface PageLoading {

  // The clock's monotonic reading while a counted request is in flight, the instant the last one left once none is, or null while the page has requested none.
  readonly lastLoadingAt: () => Nullable<number>;

  // Removes the tracker's listeners from the page.
  readonly stop: () => void;
}

/**
 * Options for attemptLogin().
 */
interface AttemptLoginOptions {

  // The page the attempt loads: its sign-in record's start page after the one login page override.
  readonly loginPage: string;

  // The attempt's page, prepared and blank.
  readonly page: Page;

  // The attempt's progress, made by runAttempt before the page opened, which the walk, the limit, the cap and the declared answer's listener write and the
  // overlay poll's click gate reads.
  readonly progress: AttemptProgress;

  // The sign-in record the attempt is for.
  readonly signIn: SignIn;

  // The stop controller's signal.
  readonly signal: AbortSignal;
}

/**
 * What the page walk carries: the attempt's page and sign-in record, its declared markers, its progress, the tracker of what its page has loaded, the
 * deadline's signal and the stop's, which the ask hears together, and the dependencies.
 */
interface AttemptWalk {

  readonly deadline: AbortSignal;
  readonly deps: AutomaticLoginDeps;
  readonly loading: PageLoading;
  readonly markers: string[];
  readonly page: Page;
  readonly progress: AttemptProgress;
  readonly signIn: SignIn;
  readonly signal: AbortSignal;
}

// The controls the page walk clicks, each click followed by a wait for the page to change.
type ClickTarget = "agree" | "choice" | "close" | "entry" | "submit";

// The words each click target takes in a stop's evidence.
const TARGET_WORDS: Readonly<Record<ClickTarget, string>> = { agree: "its terms prompt", choice: "its sign-in choice", close: "its popup's close control",
  entry: "its sign-in marker", submit: "its submit control" };

/**
 * Arms a sign-in record's attempt, replacing whatever timer its slot held.
 * @param signIn - The offering sign-in record.
 * @param delayMs - How far out the attempt fires, in milliseconds.
 * @param deps - The injected dependencies; the timer arms on their clock and the attempt runs with them.
 */
function armSlot(signIn: SignIn, delayMs: number, deps: AutomaticLoginDeps): void {

  scheduler.arm(signIn.id, { armed: (timer: Disposable): AttemptSlot => ({ kind: "armed", timer }), clock: deps.clock, delayMs,
    fire: async (): Promise<void> => runAttempt(signIn, deps) });
}

/**
 * Installs the trigger: subscribes to the health store and asks for an attempt on the sign-in record of each needs-login mark on one, and of no other event. The handler
 * runs inside the emit of the tune, the guide read or the renewal that raised the mark, so a throw from the request is contained here with one warning and never fails
 * the work whose mark woke it. Called once by the composition root (app.ts), so no site that raises a mark learns of the automatic login.
 * @param deps - The injected dependencies the requests run with; defaults to defaultAutomaticLoginDeps.
 * @returns The unsubscribe function.
 */
export function installAutomaticLoginTrigger(deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): () => void {

  return subscribeToHealth((event): void => {

    // Only a sign-in record declares a route an attempt could take, so a mark on a site asks for nothing.
    if((event.status !== "needsLogin") || (event.subject?.kind !== "signIn")) {

      return;
    }

    try {

      requestAutomaticLogin(event.subject.id, deps);
    } catch(error) {

      LOG.warn("The automatic login trigger failed: %s.", formatError(error));
    }
  });
}

/**
 * Asks for an automatic login on a sign-in record that needs one: arms it a few seconds out when it declares a route, has automatic login in effect and holds
 * no slot, so a repeat mark arms nothing more. A mark raised by a page asking a person for something besides a login arms nothing, since no attempt could finish that
 * page, and neither does an id no record holds. Returns at once during a graceful shutdown. Everything else is read again when the attempt fires.
 * @param id - The id of the sign-in record the needs-login mark names.
 * @param deps - The injected dependencies; defaults to defaultAutomaticLoginDeps.
 */
export function requestAutomaticLogin(id: string, deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): void {

  // A mark is usually raised by a stream's tune, so this runs as no stream's work, and the lines it logs carry no stream's ID.
  runOutsideStreamContext(() => {

    const signIn = deps.getSignIn(id);

    if(deps.isGracefulShutdown() || !signIn || (deps.getSignInState({ id, kind: "signIn" })?.ask !== undefined)) {

      return;
    }

    if((signIn.route === undefined) || !deps.isAutomaticLoginInEffect(id) || scheduler.has(id)) {

      return;
    }

    armSlot(signIn, ARM_DELAY_MS, deps);

    LOG.debug("browser:automaticLogin", "Arming an automatic login of %s in %ds after its login lapsed.", signIn.name, ARM_DELAY_MS / 1000);
  });
}

/**
 * Registers the observer told of each stop an automatic login writes to its record, from an attempt's page or from its login check, once per stop, and of each
 * start and end of the too-slow line, once each: at the slow end that reaches SLOW_TRIES_IN_A_ROW, and at the end of a try begun at or past it that ends
 * neither in a stop nor in a slow end its record took. The contract is fire-and-forget: a synchronous throw is contained here with one warning.
 * @param observer - Function to call after a stop is written or the too-slow line starts or ends.
 */
export function setAutomaticLoginStopObserver(observer: () => void): void {

  stopObserver = observer;
}

/**
 * Tells the stop observer that a stop was written or the too-slow line started or ended, containing its throw with one warning.
 */
function tellStopObserver(): void {

  tellObserver("automatic login stop", stopObserver);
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
 * changed, warns and tells the stop observer, whether the check read a provider's guide or a sign-in row's page. Every other state writes nothing: a confirmed
 * answer has already lifted the record, Checking says nothing yet, and an unconfirmed answer leaves the record standing: a provider's check answers again at its
 * re-attempt, while a row's check arms none, so its record stands until a confirmed login check lifts it. The composition root (app.ts) wires this as the
 * automatic login check observer.
 * @param check - The check's service, the id of the sign-in record it checked, and its state.
 * @param deps - The injected dependencies; defaults to defaultAutomaticLoginDeps.
 */
export function noteAutomaticLoginCheck(check: LoginCheck, deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): void {

  if(check.state !== "loggedOut") {

    return;
  }

  const signIn = deps.getSignIn(check.service);

  if(!signIn || !deps.endLoginAttempt(signIn, "unrecognized")) {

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

  scheduler.stop();
}

/**
 * Answers whether the login alert says a service's login page is too slow to load: while its record ended too slow at SLOW_TRIES_IN_A_ROW slow tries in a row
 * or more, and while its running attempt began from such a record, whose own record stands plain and unfinished until the attempt ends, so the line holds
 * through each try that follows the count.
 * @param signIn - The service's sign-in record.
 * @param deps - The injected dependencies; defaults to defaultAutomaticLoginDeps.
 * @returns True while the record's slow tries in a row have reached SLOW_TRIES_IN_A_ROW.
 */
export function isAutomaticLoginTooSlow(signIn: SignIn, deps: AutomaticLoginDeps = defaultAutomaticLoginDeps): boolean {

  const slot = scheduler.get(signIn.id);
  const running = (slot?.kind === "running") ? slot.slowTries : 0;

  return Math.max(running, deps.getLoginAttemptSlowTries(signIn)) >= SLOW_TRIES_IN_A_ROW;
}

/**
 * Runs the attempt of a sign-in record whose timer fired: reads every gate, opens a page of its service through the shared helper when they all pass, and
 * settles the attempt from how its work ended. Never rejects - it is driven by a timer with nobody to hand a rejection to, so every failure becomes an outcome.
 * @param signIn - The offering sign-in record.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the attempt has settled.
 */
async function runAttempt(signIn: SignIn, deps: AutomaticLoginDeps): Promise<void> {

  const { id, name, route, startPage } = signIn;

  // A fire finds its own record in the slot, because every write that replaces an armed record disposes that record's timer first.
  if(scheduler.get(id)?.kind !== "armed") {

    return;
  }

  const drop = (reason: string): void => {

    LOG.debug("browser:automaticLogin", "Skipping the automatic login of %s: %s.", name, reason);
    scheduler.write(id, null);
  };
  const rearm = (reason: string): void => {

    LOG.debug("browser:automaticLogin", "Holding the automatic login of %s: %s. Re-arming in %ds.", name, reason, REARM_DELAY_MS / 1000);
    armSlot(signIn, REARM_DELAY_MS, deps);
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

  if(!deps.isAutomaticLoginInEffect(id)) {

    drop("its automatic login is off");

    return;
  }

  if(!deps.isSignInInUse(signIn)) {

    drop("PrismCast does not count it as in use");

    return;
  }

  // A load that could not read health.json leaves the store's writes shut, so no record could land and the page would open only to close again.
  if(!deps.isHealthStateLoaded()) {

    drop("the health store could not read health.json, so no record of the attempt could land");

    return;
  }

  const entry = deps.getSignInState({ id, kind: "signIn" });

  if((entry?.status !== "needsLogin") || (entry.ask !== undefined)) {

    drop("its sign-in does not read as needing a login a password can finish");

    return;
  }

  if(deps.isLoginAttemptStanding(signIn)) {

    drop("the record of an earlier attempt stands until a login check confirms a login");

    return;
  }

  // A record that let the fire through is none or a too-slow one, whose slow tries in a row the attempt carries on its running slot and its settle counts on.
  const slowTries = deps.getLoginAttemptSlowTries(signIn);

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

  // A stream's page is matched to the record by the registrable domain of its address, so this gate reads the record's domain.
  if(isDomainStreaming(signIn.domain, deps)) {

    rearm("a stream on it holds its site open");

    return;
  }

  if(deps.isBackgroundPageHeld(id)) {

    rearm("another page of its site is open");

    return;
  }

  const signal = scheduler.signal();
  const running: AttemptSlot = { kind: "running", slowTries };

  // The attempt opens the page a person's login of its service opens, the record's start page after the one login page override, so a user mapping's loginUrl
  // moves each of them. It is resolved once, with nothing awaited, so the page the helper prepares, the opening line and the load name one address.
  const loginPage = deps.resolveLoginPage(startPage);

  scheduler.write(id, running);

  LOG.debug("browser:automaticLogin", "Opening %s to log in to %s automatically.", loginPage, name);

  // The attempt's progress is made before the helper opens the page, so the overlay poll's click gate, which the helper hands the poll ahead of the start
  // page's load, reads the progress the walk, the limit, the cap and the declared answer's listener write, the limit's hold among it.
  const progress: AttemptProgress = { agreed: false, chose: false, closedOn: new Set<string>(), declaredAnswerAt: null, emailSubmits: new Set<string>(),
    entryClicked: false, humanCheck: false, passwordSubmitted: false, pastLimit: false, rememberShown: false, timeRanOut: null };

  let outcome: AttemptOutcome;

  try {

    /* The record lands inside the page before any document loads, so the helper loads nothing itself. The overlay poll runs from before the start page's load
     * through the discovery phase's window, which consent.ts's phase policy sets and a held attempt can outlast, and each of its clicks first reads the
     * walk's give-way, so no tick clicks once the attempt would give way. The page declares the attempt's cap as its hold, so a login check of the record
     * waits through the attempt rather than lapsing on it.
     */
    outcome = await withBackgroundPage({ holdMs: ATTEMPT_CAP_MS, holder: id, mayClick: (): boolean => giveWayReason(signIn, progress, deps) === null,
      overlay: "discovery", signal, url: loginPage, waitUntil: null,
      work: async ({ page }): Promise<AttemptOutcome> => attemptLogin({ loginPage, page, progress, signIn, signal }, deps) }, deps);
  } catch(error) {

    outcome = signal.aborted ? { kind: "aborted" } : { error, kind: "failed" };
  }

  // A stop during the attempt has already dropped the slot, and a slot armed since then is another attempt's.
  scheduler.release(id, running);

  settleAttempt(signIn, outcome, slowTries, deps);
}

/**
 * Acts on how an attempt ended. A submitted login asks for its automatic login check and a cookie carry, with the page already closed; one a give-way ended
 * after its password submit logs the give-way's reason, and one a dialog, a popup, its page closing or its browser going away interrupted after its password
 * submit logs that interruption on a line of its own, telling no stop observer, since its login check decides. A stop is written to the record, logged at warn
 * with its evidence and told to the stop observer, and a stop on an ask page records a logged-out verdict carrying the page's ask between the record and the
 * warning. A too-slow end writes the slow tries in a row, one more than its run began with, and unless the record could not take the end or a graceful shutdown
 * has begun, arms the next try, SLOW_RETRY_DELAY_MS out below SLOW_TRIES_IN_A_ROW and SLOW_ALERT_RETRY_DELAY_MS out from it, so from the count on the slot
 * always stands and a mark arms nothing between tries; it logs at debug with no verdict, since no person is flagged, and the slow end that reaches the count
 * also warns once and tells the stop observer, as the too-slow line starts. The slow end that reaches SLOW_TRIES_CEILING, or a count past it, writes the stop
 * stayedSlow in the count's place and arms nothing, and when its record took the stop, it warns and tells the stop observer as a stop does. A failure is logged
 * at warn, and every other end at debug, each leaving the record as it stands, and a try begun at or past the count that ends neither in a stop nor in a slow
 * end its record took tells the stop observer once, as the line leaves.
 * @param signIn - The sign-in record the attempt was for.
 * @param outcome - How the attempt ended.
 * @param slowTries - The slow tries in a row the attempt's record held as the attempt began.
 * @param deps - The injected dependencies.
 */
function settleAttempt(signIn: SignIn, outcome: AttemptOutcome, slowTries: number, deps: AutomaticLoginDeps): void {

  // Whether the record took a slow end, a too-slow end or the ceiling's stop, which the end-of-try call below reads.
  let tookSlowEnd = false;

  switch(outcome.kind) {

    case "aborted": {

      LOG.debug("browser:automaticLogin", "The automatic login of %s was stopped.", signIn.name);

      break;
    }

    case "ended": {

      deps.endLoginAttempt(signIn, outcome.stop);

      /* A page asking a person for something besides a login is a reading of the sign-in's state: the login waits on what the page asked for, so the verdict
       * marks the sign-in needing login with that ask, whatever the entry holds at the stop, a verified mark or a dismissal taken during the attempt included.
       * The mark's event reaches the trigger, which arms nothing for an entry carrying an ask, and the login alert, which words the row as a login the person
       * has to finish.
       */
      if(outcome.ask !== undefined) {

        deps.recordSignInVerdict({ id: signIn.id, kind: "signIn" }, { ask: outcome.ask, verdict: "loggedOut" });
      }

      warnStop(signIn, outcome.evidence);
      tellStopObserver();

      break;
    }

    case "failed": {

      LOG.warn("The automatic login of %s failed: %s. Its record stands until a login check confirms a login.", signIn.name, formatError(outcome.error));

      break;
    }

    case "submitted": {

      if(outcome.interruption !== undefined) {

        LOG.debug("browser:automaticLogin", "The automatic login of %s was interrupted after its password submit by %s. Its login check follows.", signIn.name,
          outcome.interruption);
      } else if(outcome.reason !== undefined) {

        LOG.debug("browser:automaticLogin", "The automatic login of %s gave way after its password submit: %s. Its login check follows.", signIn.name, outcome.reason);
      } else {

        LOG.debug("browser:automaticLogin", "Submitted the automatic login of %s; its login check follows.", signIn.name);
      }

      deps.requestAutomaticLoginCheck(signIn);
      deps.requestCookieCarry();

      break;
    }

    case "tooSlow": {

      const count = slowTries + 1;

      // The slow end that reaches the ceiling ends the series in the stop stayedSlow in place of a too-slow end. It reads at or past the ceiling rather than at it
      // alone, so a record carrying a count past it, as health.json can hold, stops at its next slow end.
      const reachedCeiling = count >= SLOW_TRIES_CEILING;
      const written = reachedCeiling ? deps.endLoginAttempt(signIn, "stayedSlow") : deps.endLoginAttemptTooSlow(signIn, count);

      tookSlowEnd = written;

      // The ceiling's stop warns and tells the stop observer as every stop does.
      if(written && reachedCeiling) {

        warnStop(signIn, outcome.evidence);
        tellStopObserver();
      }

      // The slow end that reaches the count starts the too-slow line, so it warns once, in words that agree with the line, and tells the stop observer.
      if(written && (count === SLOW_TRIES_IN_A_ROW)) {

        LOG.warn("PrismCast couldn't finish logging in to %s automatically (%s). PrismCast keeps trying and will try again later.", signIn.name, outcome.evidence);
        tellStopObserver();
      }

      // The ceiling's end arms nothing whether its record took the stop or not, and neither does a too-slow end the record could not take or one during a
      // graceful shutdown.
      if(!written || reachedCeiling || deps.isGracefulShutdown()) {

        LOG.debug("browser:automaticLogin", "The automatic login of %s ended this try: %s. No next try is armed.", signIn.name, outcome.evidence);

        break;
      }

      const retryMs = (count < SLOW_TRIES_IN_A_ROW) ? SLOW_RETRY_DELAY_MS : SLOW_ALERT_RETRY_DELAY_MS;

      armSlot(signIn, retryMs, deps);

      LOG.debug("browser:automaticLogin", "The automatic login of %s ended this try: %s, slow try %d in a row. Trying again in %ds.", signIn.name,
        outcome.evidence, count, retryMs / 1000);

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

  // A try begun at or past the count held the too-slow line through its run, and one that ends neither in a stop nor in a slow end its record took takes the
  // line away, so the stop observer hears of it once. A stop tells the observer in its own case, the ceiling's among them, and a too-slow end its record took
  // keeps the line, while a slow end its record could not take, a record lifted during the try, leaves no line to keep.
  if((slowTries >= SLOW_TRIES_IN_A_ROW) && (outcome.kind !== "ended") && !tookSlowEnd) {

    tellStopObserver();
  }
}

/**
 * The work of an attempt's page. The limit and the cap arm first, ahead of the record and the load, so each comes due its span after the work began however
 * long the load takes. The limit ends the attempt's time as it comes due unless the page is still loading then, when the attempt holds on to the cap, which
 * ends it whatever the page is doing. Whichever of them ends it notes on the attempt's progress whether the cap ended it and whether the page was still
 * loading, then names the page's address and closes the page. The record comes next, before any document loads, and an answer that health.json does not hold
 * it ends the work with the blank page having contacted no site. Then the dialog and popup listeners, the listener that notes the answer its sign-in record
 * declares as settled when the record declares one, and the tracker of the page's loading, the start page's load and the window policy, and the page walk.
 * A dialog is dismissed and a popup closed, and each closes the page: before the password submit it stops the attempt as unrecognized, naming the dialog or
 * the popup whatever the page showed beside it, since that is what ended the attempt, and after it the attempt ends submitted, carrying what interrupted it,
 * because a password that went in is the login check's to judge, so the check and the cookie carry follow. Every listener and one-shot the work installs
 * leaves in its finally.
 *
 * The attempt's time running out ends one that had submitted a password as submitted, its login check deciding, save one whose walk was reading again a step
 * it submitted on a page gone quiet, which stops on that step. Before a password submit, the cap ends the attempt too slow and the limit stops it as
 * unrecognized, or as needing a person beside a human check, through unlessHumanCheck as every unrecognized end of the walk does. A start page whose load
 * gives up at its ceiling while the page is still loading ends too slow as well.
 *
 * After the password submit, a rejection on a page that reads closed or whose browser reads gone ends the attempt submitted, carrying its page closing or its
 * browser going away, for the same reason as a dialog or popup, whether a person closed the page, a relaunch closed it or the browser is gone. The stop, a
 * dialog or popup and the attempt's time are each answered ahead of it, so each keeps its own end. Every other rejection fails the attempt, a rejection after
 * the password submit on a page still open on a connected browser among them, since a hung page or a failed call says nothing of the login.
 * @param options - The attempt's page, the page it loads, its progress, its sign-in record and the stop controller's signal. See AttemptLoginOptions.
 * @param deps - The injected dependencies.
 * @returns How the attempt ended.
 */
async function attemptLogin({ loginPage, page, progress, signIn, signal }: AttemptLoginOptions, deps: AutomaticLoginDeps): Promise<AttemptOutcome> {

  const limit = deps.clock.schedule((): void => { atLimit(); }, ATTEMPT_DEADLINE_MS);
  const cap = deps.clock.schedule((): void => { runOut(true); }, ATTEMPT_CAP_MS);

  // The walk's deadline signal, aborted once the attempt's time runs out, at the limit or at the cap.
  const deadline = new AbortController();
  const closePage = (): void => {

    void page.close().catch(() => { /* Page may already be closed. */ });
  };
  const tooSlowOn = (address: string): AttemptOutcome => ({ evidence: "its login page was too slow to load, on " + address, kind: "tooSlow" });

  // The tracker of the page's loading, installed once the record lands, so the start page's load is the first thing it counts. Until then the page reads as
  // loading nothing.
  let loading: Nullable<PageLoading> = null;
  const stillLoading = (): boolean => (loading !== null) && isStillLoading(loading, deps.clock.monotonic());

  // The deadline's evidence names the address the page showed when the attempt's time ran out, read before the close because a closed page answers none.
  let deadlineOn = "";

  // Ends the attempt's time. How it ran out is noted before the abort reaches the walk, and closing the page ends whatever read or wait the walk was in.
  const runOut = (atCap: boolean): void => {

    progress.timeRanOut = { atCap, stillLoading: stillLoading() };
    deadlineOn = landedPageOf(page);
    deadline.abort();
    closePage();
  };

  const atLimit = (): void => {

    if(!stillLoading()) {

      runOut(false);

      return;
    }

    LOG.debug("browser:automaticLogin", "The automatic login of %s holds on to its %ds cap, because its login page is still loading.", signIn.name,
      ATTEMPT_CAP_MS / 1000);
    progress.pastLimit = true;
  };

  // The first dialog or popup the page raises is what ended the attempt, named with the address the page showed then, and closing the page ends whatever read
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

  // The answer the sign-in record declares as settled is noted only once the walk has noted its password submit, because only a page past its password submit
  // can be the signed-in page, so an answer a signed-out page receives counts for nothing. From then on its first arrival is the one noted, so an answer that
  // arrives before the walk's submitted read is never missed.
  const onResponse = (response: HTTPResponse): void => {

    if(progress.passwordSubmitted && (signIn.settled !== undefined) && isDeclaredAnswer(response, signIn.settled)) {

      progress.declaredAnswerAt ??= deps.clock.monotonic();
    }
  };

  try {

    if(!(await deps.recordLoginAttempt(signIn))) {

      return { kind: "unrecorded" };
    }

    page.on("dialog", onDialog);
    page.on("popup", onPopup);

    // Only a record declaring a settled answer listens to its page's responses, so an attempt on any other record reads none of them.
    if(signIn.settled !== undefined) {

      page.on("response", onResponse);
    }

    loading = trackPageLoading(page, deps.clock);

    await deps.loadDocument(page, loginPage, { clock: deps.clock, readiness: "domcontentloaded" });

    // The load restores a minimized window on its way in, so the window policy returns it before the walk begins.
    await deps.syncWindowVisibility();

    return await walkLoginPages({ deadline: deadline.signal, deps, loading, markers: signIn.wall?.selectors ?? [], page, progress, signIn, signal });
  } catch(error) {

    if(signal.aborted) {

      return { kind: "aborted" };
    }

    // A dialog or popup before the password submit stops the attempt, and one after it leaves the login that went in to the login check, as the deadline does.
    if(interrupted.by !== null) {

      return progress.passwordSubmitted ? { interruption: interrupted.by, kind: "submitted" } : { evidence: interrupted.by, kind: "ended", stop: "unrecognized" };
    }

    // A password that went in is the login check's to judge, whatever the page was doing as the time ran out, so a deadline never opens a second submit.
    if(deadline.signal.aborted) {

      if(progress.passwordSubmitted) {

        return { kind: "submitted" };
      }

      return (progress.timeRanOut?.atCap === true) ? tooSlowOn(deadlineOn) : unlessHumanCheck(progress, deadlineOn,
        { evidence: "no password submit within " + String(ATTEMPT_DEADLINE_MS / 1000) + "s, on " + deadlineOn, kind: "ended", stop: "unrecognized" });
    }

    // A page that reads closed or a browser that reads gone after the password submit leaves the login that went in to the login check, whoever closed the
    // page, as a dialog or popup does. A rejection on a page still open on a connected browser, a hung page's among them, says nothing of the login and fails.
    if(progress.passwordSubmitted && isPageGone(page)) {

      return { interruption: page.isClosed() ? "its page closing" : "its browser going away", kind: "submitted" };
    }

    // A start page whose load gave up at its ceiling while the page was still loading was too slow to load, and a load that gave up on a page gone quiet or
    // stalled fails as every other rejection does.
    if(isPageWaitError(error) && (error.kind === "ceiling") && stillLoading()) {

      return tooSlowOn(landedPageOf(page));
    }

    return { error, kind: "failed" };
  } finally {

    page.off("dialog", onDialog);
    page.off("popup", onPopup);
    page.off("response", onResponse);
    loading?.stop();
    limit[Symbol.dispose]();
    cap[Symbol.dispose]();
  }
}

/**
 * Answers whether a request on an attempt's page counts toward the page still loading: the main frame's navigation request, wherever it goes, and a document,
 * script or stylesheet request a frame started on the registrable domain of the page's address. A request no frame started, a worker's, and every other kind
 * of request or another site's never count, so a page's analytics, beacons and third-party tags, which may never quiet, never read as loading. Exported for its
 * rows.
 * @param request - The request the page raised.
 * @param page - The attempt's page.
 * @returns True when the request counts toward the page still loading.
 */
export function tracksLoginPageRequest(request: HTTPRequest, page: Page): boolean {

  const frame = request.frame();

  if((frame === null) || page.isClosed()) {

    return false;
  }

  // Puppeteer's mainFrame() and url() assert the page's main frame, which a page closing under the read may have lost, so a read that throws counts nothing.
  try {

    return (request.isNavigationRequest() && (frame === page.mainFrame())) ||
      (LOADING_RESOURCE_TYPES.includes(request.resourceType()) && (extractDomain(request.url()) === extractDomain(page.url())));
  } catch {

    return false;
  }
}

/**
 * Answers whether a response on an attempt's page is the answer its sign-in record declares as settled: a 2xx status, to a request whose method is not
 * OPTIONS, at an address whose host and path are exactly the declared ones, whatever its query. The page's own call is the one that counts, and a CORS
 * preflight to the same address also answers 200, so the method is read beside the status.
 * @param response - The response the page received.
 * @param settled - The host and the path the sign-in record declares.
 * @returns True when the response is the declared answer.
 */
function isDeclaredAnswer(response: HTTPResponse, { host, path }: NonNullable<SignIn["settled"]>): boolean {

  const status = response.status();

  if((status < 200) || (status > 299) || (response.request().method() === "OPTIONS")) {

    return false;
  }

  const address = URL.parse(response.url());

  return (address?.host === host) && (address.pathname === path);
}

/**
 * Tracks the requests in flight on an attempt's page that tracksLoginPageRequest counts. A request leaves the set when it finishes or fails, and when the frame
 * that started it detaches, since Puppeteer drops a detached frame's session with no failed event for the requests it had in flight; each leave notes the
 * instant. A redirect finishes its request as it raises the next, so a redirect chain reads as one stretch of loading.
 * @param page - The attempt's page.
 * @param clock - The clock whose monotonic readings the instants are.
 * @returns The tracker, whose stop removes every listener it installed.
 */
function trackPageLoading(page: Page, clock: Clock): PageLoading {

  const inFlight = new Set<HTTPRequest>();

  let leftAt: Nullable<number> = null;

  const leave = (request: HTTPRequest): void => {

    if(inFlight.delete(request)) {

      leftAt = clock.monotonic();
    }
  };

  const onRequest = (request: HTTPRequest): void => {

    if(tracksLoginPageRequest(request, page)) {

      inFlight.add(request);
    }
  };

  const onFrameDetached = (frame: Frame): void => {

    for(const request of Array.from(inFlight).filter((candidate) => candidate.frame() === frame)) {

      leave(request);
    }
  };

  page.on("framedetached", onFrameDetached);
  page.on("request", onRequest);
  page.on("requestfailed", leave);
  page.on("requestfinished", leave);

  return {

    lastLoadingAt: (): Nullable<number> => (inFlight.size > 0) ? clock.monotonic() : leftAt,
    stop: (): void => {

      page.off("framedetached", onFrameDetached);
      page.off("request", onRequest);
      page.off("requestfailed", leave);
      page.off("requestfinished", leave);
    }
  };
}

/**
 * The one rule for an attempt's page still loading: a counted request is in flight, or the last one left less than the page wait before the instant read.
 * @param loading - The page's tracker.
 * @param now - The instant read, the clock's monotonic reading.
 * @returns True while the page is still loading.
 */
function isStillLoading(loading: PageLoading, now: number): boolean {

  const lastLoadingAt = loading.lastLoadingAt();

  return (lastLoadingAt !== null) && ((now - lastLoadingAt) < PAGE_WAIT_MS);
}

/**
 * Walks the login pages from the start page's first read to the attempt's end, judging one page at a time. A judgment that hands back the very read it was
 * given, with nothing read between, passes once, so the next judgment acts on that read, and a second such hand-back in a row stops the attempt: a
 * hand-back with no read between awaits nothing, so a second in a row would never yield, and the walk would hold the event loop, and every stream with it,
 * on a page it can only judge the same way again. A step carrying any other read clears the count.
 * @param walk - The attempt's page walk.
 * @returns How the attempt ended.
 */
async function walkLoginPages(walk: AttemptWalk): Promise<AttemptOutcome> {

  let step: WalkStep = { kind: "page", read: await readPage(walk) };

  // Whether the judgment before this one handed back the very read it was given.
  let handedBack = false;

  while(step.kind === "page") {

    const { read, stepShownAt } = step;

    // eslint-disable-next-line no-await-in-loop -- Each page is judged only once the step that reached it has landed.
    step = await judgePage(walk, read, stepShownAt);

    const sameRead = (step.kind === "page") && (step.read === read);

    if(sameRead && handedBack) {

      return endAttempt(walk, "unrecognized", "a page handed back twice with nothing read between");
    }

    handedBack = sameRead;
  }

  return step;
}

/**
 * Judges one page from its first read, and answers the next page the attempt reaches or the attempt's end.
 *
 * Before this attempt's password submit, a page is judged on its first read that shows a marker, a form or another input, and a page whose reads show none of
 * them for the page wait stops. A page its sign-in record's wall declares as asking a person for something besides a login stops at its first read as needing
 * a person, whatever it renders, its end carrying what the page asks for. A site swaps in its next step a moment after a submit, so a page still showing the
 * step this attempt submitted is read again until it has shown that step for the page wait, and stops then. After the password submit, a password field is
 * such a step, stopping the attempt as needing a person, and a read with no form and no other input ends it submitted, a popup showing over it or not, once
 * awaitDeclaredAnswer has held the page open for the answer its sign-in record declares as settled, when the record declares one.
 *
 * Before the password submit, the steps a sign-in record declares are judged ahead of the page's form, in a fixed order. A shown popup's close control takes
 * one click before anything else on the page is judged, once at each address, so a popup back at an address the attempt closed one on stops. A rendered
 * agree control, for the terms prompt a logged-out page can cover its sign-in with, takes one click next, and a second prompt stops. A shown sign-in choice,
 * which takes the page on to its password field, takes one click once in the attempt, the page judged again only once the choice has left it or the page is
 * a declared ask page, and a choice that shows again stops. A rendered declared marker that is not itself an input makes an entry page, which takes one
 * click on the entry marker and has nothing else on it judged, so a guide's search box or email field is never filled or read as a login form, and a second
 * entry page stops. Another input that is no login field stops, since it asks for something a saved login cannot give. An attempt takes one password submit
 * and one submit per email-only page, so an email-only form at an address already submitted is such a step too. Any other login form waits for Chrome's
 * fill, asking Chrome when a field stays empty, ticks its terms-agreement box and then a keep-signed-in box its sign-in record's steps declare, each when
 * the read finds it unticked, and takes one click on its submit.
 *
 * The order agrees with the hand-backs of a tick and a click: a tick or a click hands the page back while a popup's close shows over the page, and a click on
 * the sign-in choice or the entry marker while a terms prompt covers it, and the control that covers is judged first, so a page handed back is acted on
 * rather than handed back again. A page handed back twice in a row with nothing read between ends the attempt in walkLoginPages, so an order that disagreed
 * with them would end the attempt rather than judge the same read without end.
 *
 * Before the password submit, a read showing a step's control is acted on at once, as a declared ask page is, and a read showing a login field or another
 * input with no step's control beside it is judged once the page has settled, or once the page wait has passed since the first read of this judgment that
 * showed one. A form drawing its pieces is read again rather than filled or stopped half-drawn, so a box that draws after its field is ticked, and a page
 * that never settles still has its form acted on or its stop made.
 *
 * Every page wait here, and in the clicks and the reads again a page leads to, counts from the page's last loading moment, read from the page's own requests in
 * flight by isStillLoading, the one rule, so a page whose code is still arriving is read on, and a page gone quiet stops a page wait after it went quiet.
 * @param walk - The attempt's page walk.
 * @param first - The page's first read.
 * @param stepShownAt - When the walk first read this page still on the step it submitted, or undefined for a page that has not shown it.
 * @returns The next page's first read, or the attempt's end.
 */
async function judgePage(walk: AttemptWalk, first: PageRead, stepShownAt?: number): Promise<WalkStep> {

  const { deps, progress } = walk;

  // When a read of this judgment first showed a login field or another input before the page had settled, which bounds the wait for a settled read.
  let drawingSince: Nullable<number> = null;

  // Whether the judgment acts on a read before the password submit: a declared ask page at once, a read showing nothing it recognizes never, a step's control
  // or a settled page at once, and a login field or another input on a page still drawing once the page wait has passed since it first showed.
  const actsOn = (next: PageRead): boolean => {

    if(declaredAsk(walk, next) !== null) {

      return true;
    }

    if(!recognizes(next.reading)) {

      return false;
    }

    if(next.settled || next.reading.agree || next.reading.choice || next.reading.close || next.reading.entry) {

      return true;
    }

    const now = deps.clock.monotonic();

    drawingSince ??= now;

    return (now - drawingSince) >= PAGE_WAIT_MS;
  };

  let read = first;

  if(!progress.passwordSubmitted && !actsOn(read)) {

    const poll = await pollPage(walk, actsOn);

    if(poll.kind === "lapsed") {

      return endAttempt(walk, "unrecognized", "nothing it recognizes for " + String(PAGE_WAIT_MS / 1000) + "s");
    }

    if(poll.kind !== "satisfied") {

      return poll;
    }

    read = poll.read;
  }

  const ask = declaredAsk(walk, read);

  if(ask !== null) {

    return endAttempt(walk, "needsPerson", "a page its provider declares as needing a person", ask);
  }

  const { agree, choice, close, entry, other, password, username } = read.reading;
  const form = (password !== null) || (username !== null);

  if(progress.passwordSubmitted) {

    if(password !== null) {

      return readStepAgain(walk, "needsPerson", "a password field after its password submit", stepShownAt);
    }

    if(!form && !other) {

      return awaitDeclaredAnswer(walk);
    }
  } else if(close) {

    return progress.closedOn.has(read.address) ? endAttempt(walk, "unrecognized", "a second popup at the same address") : clickAndAwaitChange(walk, "close", read);
  } else if(agree) {

    return progress.agreed ? endAttempt(walk, "unrecognized", "a second terms prompt") : clickAndAwaitChange(walk, "agree", read);
  } else if(choice) {

    return progress.chose ? endAttempt(walk, "unrecognized", "a second sign-in choice") : clickAndAwaitChange(walk, "choice", read);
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
 * Answers what a read's landed page asks a person for when the walk's sign-in record's wall declares that page as asking for something besides a login, the
 * one rule by which judgePage stops such a page at its first read and the wait after the sign-in choice's click ends on it.
 * @param walk - The attempt's page walk.
 * @param read - The read.
 * @returns What the page asks for, or null when the record declares no ask page there.
 */
function declaredAsk(walk: AttemptWalk, read: PageRead): Nullable<ServiceAsk> {

  return askOf(read.landed, walk.signIn.wall?.askPages ?? []);
}

/**
 * Answers whether a read shows anything the attempt judges a page by: a step's control its sign-in record declares, a popup's close, an agree control or a
 * sign-in choice, each read whether or not anything else shows beside it, a rendered entry marker, a login field or another input.
 * @param reading - The read's answer.
 * @returns True when the read shows a step's control, a marker, a form or another input.
 */
function recognizes(reading: LoginPageReading): boolean {

  return reading.agree || reading.choice || reading.close || reading.entry || reading.other || (reading.password !== null) || (reading.username !== null);
}

/**
 * Answers a page still showing the step this attempt submitted. A site swaps in its next step a moment after the submit, so a read taken before the swap shows the
 * step again: the page is read again after the read cadence and judged afresh, until it has shown that step for the page wait, when the attempt stops on it.
 * Whether to give way is read before each read again, as before a click: the setting and a person's login from the attempt's start, and the browser's
 * impairment once the attempt has run past its limit, a give-way ending the attempt as a yield before the password submit and as a submitted login after it.
 * After the password submit, a deadline that closes the page under that read stops the attempt on the step as well when the page read quiet as the deadline
 * came, because the deadline's own answer there is a submitted login, whose login check would end it unrecognized; a page still loading then goes on to that
 * answer, and its login check decides. The stop is built before the read, while the page still answers its address.
 * @param walk - The attempt's page walk.
 * @param stop - Why the attempt stops once the step has shown for the page wait.
 * @param seen - What the attempt saw.
 * @param stepShownAt - When the walk first read the page still on the step, or undefined at that first read.
 * @returns The page read again, or the attempt's end.
 */
async function readStepAgain(walk: AttemptWalk, stop: LoginAttemptStop, seen: string, stepShownAt?: number): Promise<WalkStep> {

  const shownAt = stepShownAt ?? walk.deps.clock.monotonic();
  const stopped = endAttempt(walk, stop, seen);

  if(pageWaitLapsed(walk, shownAt)) {

    return stopped;
  }

  const gaveWay = giveWay(walk);

  if(gaveWay !== null) {

    return gaveWay;
  }

  try {

    return { kind: "page", read: await nextRead(walk), stepShownAt: shownAt };
  } catch(error) {

    if(walk.deadline.aborted && !walk.signal.aborted && walk.progress.passwordSubmitted && (walk.progress.timeRanOut?.stillLoading === false)) {

      return stopped;
    }

    throw error;
  }
}

/**
 * Holds a submitted login's page open until the answer its sign-in record declares as settled has arrived, so a page still setting itself up after its login
 * finishes before the attempt closes it. A record declaring none, and an answer the attempt has already noted, which it notes only from its password submit
 * on, since only a page past its password submit can be the signed-in page, answer the submitted login at once. Otherwise the wait reads nothing of the page:
 * it turns on the walk's clock at the read cadence until the answer is noted, and answers the submitted login then, or once the attempt's time runs out,
 * which closes the page whatever it is doing. A wait that time ends warns that the page never finished setting itself up while its browser reads connected,
 * because an answer the service has moved would otherwise leave a login that may not last with no line above debug, while on a browser gone by then a missing
 * answer says nothing of the service. Whether to give way is read at every turn, as at every turn of every page wait, and a give-way ends the attempt as a
 * submitted login at once. The stop ends the wait as it ends every wait. A page closed under the wait before the attempt's time ran out, by a dialog or popup
 * it raised or by a relaunch that closes it, and a browser gone under it, whose page keeps reading open, end the wait at its next turn and are thrown to
 * attemptLogin, which answers them as it answers a page gone under any other wait: a dialog or popup carries its interruption, and a page closing or a browser
 * going away carries its own.
 * @param walk - The attempt's page walk.
 * @returns The submitted login, or the attempt's end at a give-way or the stop.
 */
async function awaitDeclaredAnswer(walk: AttemptWalk): Promise<AttemptOutcome> {

  const { deadline, deps, page, progress, signIn, signal } = walk;

  // The page's response listener notes the answer while the wait runs, so the one reading of whether it has arrived is taken afresh at the start and at
  // every turn.
  const answered = (): boolean => progress.declaredAnswerAt !== null;

  if((signIn.settled === undefined) || answered()) {

    return { kind: "submitted" };
  }

  const startedAt = deps.clock.monotonic();

  LOG.debug("browser:automaticLogin", "The automatic login of %s keeps its page open until its declared answer arrives.", signIn.name);

  // The wait has no ceiling of its own: the attempt's time running out ends it through the signal, as the stop does.
  const poll = await pollUntil<Nullable<AttemptOutcome>>({ cadenceMs: READ_CADENCE_MS, ceilingMs: Number.POSITIVE_INFINITY, clock: deps.clock,
    read: async (): Promise<Nullable<AttemptOutcome>> => giveWay(walk), signal: AbortSignal.any([ deadline, signal ]),
    until: (gaveWay): boolean => (gaveWay !== null) || isPageGone(page) || answered() });

  if(signal.aborted) {

    return { kind: "aborted" };
  }

  if((poll.status === "satisfied") && (poll.value !== null)) {

    return poll.value;
  }

  if(!deadline.aborted && isPageGone(page)) {

    throw new Error("The automatic login's page closed, or its browser went away, while it waited for its declared answer.");
  }

  const answeredAt = progress.declaredAnswerAt;

  // Past the stop, a give-way and a page closed or a browser gone before the attempt's time ran out, the wait ended on the answer or on that time, so an answer
  // still unnoted is a wait the attempt's time ended.
  if(answeredAt === null) {

    // On a browser gone by the time the wait ended, a missing answer says nothing of the service, so the warning that it may have changed its page logs only
    // beside a connected one.
    if(page.browser().connected) {

      LOG.warn("PrismCast never saw %s's page finish setting itself up after its automatic login, so %s may have changed how its page does that, and the " +
        "login may not last.", signIn.name, signIn.name);
    }

    return { kind: "submitted" };
  }

  LOG.debug("browser:automaticLogin", "The automatic login of %s saw its declared answer after %ds.", signIn.name, Math.round((answeredAt - startedAt) / 1000));

  return { kind: "submitted" };
}

/**
 * Waits for Chrome's own fill of a login form, for up to the fill wait counted from the read that first found the form's fields, and asks Chrome for the saved
 * login once when a field it found is still empty then. Whether to give way is read before each read of the fill wait and again before the ask, as before a
 * click, and a give-way ends the attempt as giveWay answers, with no ask. One signal, aborted by the deadline or the stop, is built for the ask: the ask is
 * handed it, and the ask is awaited under it, as walkWithDeadline awaits its walk, so an ask that never settles ends at the deadline or the stop, and the ask
 * hears the same end. A filled answer re-reads the page, so the submit click is made on a read that shows the fill, and a re-read with a field still empty
 * stops the attempt as needing a person: the ask finds its fields before it awaits Chrome and rejects when one is gone, so a form re-rendered while Chrome
 * answers leaves its value in a detached field and the shown one empty.
 * @param walk - The attempt's page walk.
 * @param found - The read that first found the form's fields.
 * @returns The read to submit on, the page the form left for, or the attempt's end.
 */
async function awaitFill(walk: AttemptWalk, found: PageRead): Promise<FormStep> {

  const { deps, page } = walk;
  const fieldsFilled = ({ reading: { password, username } }: PageRead): boolean => ((password === null) && (username === null)) ||
    [ password, username ].every((field) => (field === null) || field.filled);

  if(fieldsFilled(found)) {

    return ((found.reading.password === null) && (found.reading.username === null)) ? { kind: "page", read: found } : { kind: "ready", read: found };
  }

  // Whether to give way is read before each read of the fill wait, as at every turn of every page wait, and a give-way answers in that read's place, which
  // ends the wait at once.
  const poll = await pollUntil<AttemptOutcome | PageRead>({ cadenceMs: READ_CADENCE_MS, ceilingMs: FILL_WAIT_MS, clock: deps.clock,
    read: async (): Promise<AttemptOutcome | PageRead> => giveWay(walk) ?? readPage(walk), signal: walk.signal,
    until: (next): boolean => ("kind" in next) || fieldsFilled(next) });

  if(poll.status === "aborted") {

    return { kind: "aborted" };
  }

  if("kind" in poll.value) {

    return poll.value;
  }

  const { password, username } = poll.value.reading;

  if(poll.status === "satisfied") {

    return ((password === null) && (username === null)) ? { kind: "page", read: poll.value } : { kind: "ready", read: poll.value };
  }

  // The ask is a step the attempt takes on the page, so whether to give way is read once more before it, and no ask follows a give-way.
  const gaveWay = giveWay(walk);

  if(gaveWay !== null) {

    return gaveWay;
  }

  const askSignal = AbortSignal.any([ walk.deadline, walk.signal ]);
  const answer = await waitWithSignal(deps.askChromeForSavedLogin(page, { password: (password === null) ? null : LOGIN_TAG_SELECTORS.password,
    username: (username === null) ? null : LOGIN_TAG_SELECTORS.username }, askSignal), askSignal);

  if(answer !== "filled") {

    return endAttempt(walk, "needsPerson", "a login field Chrome did not fill, and the ask for its saved login answered \"" + answer + "\"");
  }

  const read = await readPage(walk);

  if(!fieldsFilled(read)) {

    return endAttempt(walk, "needsPerson", "a login field stayed empty after Chrome filled its saved login");
  }

  LOG.debug("browser:automaticLogin", "PrismCast asked Chrome for the %s login it saved for %s, and Chrome filled it in.", walk.signIn.name,
    landedPageOf(page));

  return { kind: "ready", read };
}

/**
 * Ticks a box of the login form before its submit when the read found it unticked, with the hit-tested pointer click the submit takes and no in-page fallback,
 * once the attempt has read whether to give way. A popup's close control showing before the password submit hands the page back to be judged instead, so
 * the popup is closed before any box is ticked. The box takes one click, whose gate reads the give-way again once its settle has passed, a refused tick
 * ending the attempt as that give-way before the box is judged, and the read after the read cadence decides. A terms-agreement box still unticked,
 * or one the click could not reach, ends the attempt before a submit the site would refuse, while a keep-signed-in box, which the login does not need, leaves
 * the submit to go on without it. A tick leaves the page's shape as it was, so the submit waits for a change from the read the tick left.
 * @param walk - The attempt's page walk.
 * @param filled - The read the form's fill left.
 * @param box - The box to tick.
 * @returns The read to submit on, the page handed back to be judged, or the attempt's end.
 */
async function tickBox(walk: AttemptWalk, filled: PageRead, box: "remember" | "terms"): Promise<FormStep> {

  const { signIn } = walk;

  if(filled.reading[box]?.checked !== false) {

    return { kind: "ready", read: filled };
  }

  if(popupShows(walk, filled.reading)) {

    return { kind: "page", read: filled };
  }

  const gaveWay = giveWay(walk);

  if(gaveWay !== null) {

    return gaveWay;
  }

  const clicked = await clickTagged(walk, box);

  if(typeof clicked !== "boolean") {

    return clicked;
  }

  const read = clicked ? await nextRead(walk) : filled;

  if(read.reading[box]?.checked === false) {

    if(box === "terms") {

      return endAttempt(walk, "unrecognized", "its terms-agreement box did not take a tick");
    }

    LOG.debug("browser:automaticLogin", "The keep-signed-in box on %s did not take a tick for %s, so the login goes on without it.", read.address,
      signIn.name);

    return { kind: "ready", read };
  }

  LOG.debug("browser:automaticLogin", (box === "terms") ? "Ticked its terms-agreement box on %s for %s." : "Ticked its keep-signed-in box on %s for %s.",
    read.address, signIn.name);

  return { kind: "ready", read };
}

/**
 * The one reading of whether an attempt gives way, which the walk's give-way reads and the overlay poll's click gate on the attempt's page reads as well, so
 * the poll clicks nothing once the walk would give way: the setting turned off and a login on screen from the attempt's start, and an impaired browser once
 * the attempt has run past its limit, each answered in the words the fire's own gates use.
 * @param signIn - The sign-in record the attempt is for.
 * @param progress - The attempt's progress, whose pastLimit the impaired browser's read waits for.
 * @param deps - The injected dependencies.
 * @returns Why the attempt gives way, or null when it goes on.
 */
function giveWayReason(signIn: SignIn, progress: AttemptProgress, deps: AutomaticLoginDeps): Nullable<string> {

  if(!deps.isAutomaticLoginInEffect(signIn.id)) {

    return "its automatic login was turned off";
  }

  if(deps.isLoginOnScreen()) {

    return "a login is on screen";
  }

  return (progress.pastLimit && (deps.getCaptureImpairment() !== null)) ? "the browser is impaired" : null;
}

/**
 * Reads whether the attempt gives way, through giveWayReason. It is read before every click and again once its settle has passed, before the ask of Chrome,
 * at every turn of every page wait, the fill wait's among them, and at every turn of the declared answer's wait, so no click or ask lands once the setting is
 * off or beside a person's login, a waiting attempt ends at its next turn, a person's login check never waits on the attempt's page, and a repair relaunch
 * waits at most the limit for an attempt inside it. Before the password submit the attempt ends as a yield, its record standing until a confirmed login
 * check, and after it as a submitted login, whose login check and cookie carry follow.
 * @param walk - The attempt's page walk.
 * @returns The attempt's end when it gives way, or null when it goes on.
 */
function giveWay(walk: AttemptWalk): Nullable<AttemptOutcome> {

  const { deps, progress, signIn } = walk;
  const reason = giveWayReason(signIn, progress, deps);

  if(reason === null) {

    return null;
  }

  return progress.passwordSubmitted ? { kind: "submitted", reason } : { kind: "yielded", reason };
}

/**
 * Clicks a control the latest read tagged with the hit-tested pointer click through open shadow roots and no in-page fallback, its gate reading whether the
 * attempt gives way once more after the click's settle and before each page call after it, so a person who opens a login while the click settles meets no
 * click. A click the gate refused answers the end the gate read, which every caller returns before it reads anything of its own, so a refused click reads as
 * the give-way it is and never as a box that took no tick or a control that took no click.
 * @param walk - The attempt's page walk.
 * @param control - The control to click.
 * @returns Whether the click landed, or the attempt's end when its gate refused it.
 */
async function clickTagged(walk: AttemptWalk, control: ClickTarget | "remember" | "terms"): Promise<boolean | AttemptOutcome> {

  const { deps, page, signal } = walk;

  // The end the click's gate read, kept so a refused click answers it.
  const gate: { ended: Nullable<AttemptOutcome> } = { ended: null };

  const clicked = await deps.clickSelectorByCoordinate(page, LOGIN_TAG_SELECTORS[control], { clock: deps.clock, inPageFallback: false, mayClick: (): boolean => {

    gate.ended = giveWay(walk);

    return gate.ended === null;
  }, piercing: true, signal });

  return gate.ended ?? clicked;
}

/**
 * Answers whether a popup's close control its sign-in record declares shows over the page while the walk still judges the page's steps, before the password
 * submit, the one rule by which a tick or a click of any other control hands the page back so the popup is closed first. After the password submit the walk
 * closes no popup, so a close showing then hands nothing back: a page handed back there would reach the same tick or click again with no read between, which
 * walkLoginPages ends as a stop at the second such hand-back in a row.
 * @param walk - The attempt's page walk.
 * @param reading - The read's answer.
 * @returns True when a close shows before the password submit.
 */
function popupShows(walk: AttemptWalk, reading: LoginPageReading): boolean {

  return reading.close && !walk.progress.passwordSubmitted;
}

/**
 * Clicks a popup's close control, an agree control, a sign-in choice, an entry marker or a submit control and waits for the page to change. The control is
 * clicked once it is there and, for a submit, enabled, with a hit-tested pointer click through open shadow roots and no in-page fallback, retried while
 * covered within the page wait; whether to give way is read at every turn, before its click and its read, and again once the click's settle has passed, a
 * refused click ending the attempt as that give-way before the page wait's lapse is read. A control that leaves the page before its click, an entry marker
 * or a sign-in choice a terms prompt comes to cover, any control but the close while a popup's close shows before the password submit, or a submit whose
 * page reads at another address or in another shape than its form was judged on hands the page back to be judged, so a popup is closed before any other
 * click and a new form is filled and asked for before any submit, and one never found, enabled or clickable within the page wait stops the attempt. A
 * hand-back follows a read taken after the read cadence, or hands a popup showing on the read the control was judged on straight to the close's click, so a
 * page that keeps changing is judged at most once a read cadence. A page handed straight back twice in a row with nothing read between ends the attempt in
 * walkLoginPages, since a second such hand-back would never yield.
 * @param walk - The attempt's page walk.
 * @param target - The control to click.
 * @param start - The read the control was judged on.
 * @returns After the sign-in choice's click the first read that does not show the choice or that lands on a declared ask page, and after any other click the
 *   first read whose address or shape differs from the one the click was made on or that finds a login field filled at the click empty, the page the control
 *   left, or the attempt's end.
 */
async function clickAndAwaitChange(walk: AttemptWalk, target: ClickTarget, start: PageRead): Promise<WalkStep> {

  const { deps, progress, signIn } = walk;
  const startedAt = deps.clock.monotonic();

  let read = start;

  for(;;) {

    const gaveWay = giveWay(walk);

    if(gaveWay !== null) {

      return gaveWay;
    }

    const { agree, choice, close, entry, password, submit, username } = read.reading;

    const shown = {

      agree,
      choice: choice && !agree,
      close,
      entry: entry && !agree,
      submit: (password !== null) || (username !== null)
    }[target];

    // While a submit is retried, a read whose address or shape moved from the read its form was judged on shows a form that was never filled or asked for, such
    // as a password field drawn beside a disabled email submit, so the page goes back to be judged afresh before any submit.
    const moved = (target === "submit") && ((read.landed !== start.landed) || !sameShape(read.reading, start.reading));

    if(!shown || moved || ((target !== "close") && popupShows(walk, read.reading))) {

      return { kind: "page", read };
    }

    const ready = (target !== "submit") || (submit?.enabled === true);

    if(ready) {

      // eslint-disable-next-line no-await-in-loop -- A covered control is clicked again only once the click before it has answered.
      const clicked = await clickTagged(walk, target);

      // A click the gate refused ends the attempt as the gate read it, before the page wait's lapse is read, so a give-way during the settle of the last retry
      // is a yield and never a control that took no click.
      if(typeof clicked !== "boolean") {

        return clicked;
      }

      if(clicked) {

        // Each step's click notes its own progress, so a close or a choice over a filled login form never reads as that form's submit.
        switch(target) {

          case "agree": {

            progress.agreed = true;

            break;
          }

          case "choice": {

            progress.chose = true;

            break;
          }

          case "close": {

            progress.closedOn.add(read.address);

            break;
          }

          case "entry": {

            progress.entryClicked = true;

            break;
          }

          case "submit": {

            if(password === null) {

              progress.emailSubmits.add(read.address);

              break;
            }

            progress.passwordSubmitted = true;

            // A keep-signed-in box the sign-in record declares that no read of the attempt found never drew, so the login goes in without it.
            if((signIn.steps?.remember !== undefined) && !progress.rememberShown) {

              LOG.debug("browser:automaticLogin", "The keep-signed-in box %s declares never showed on %s, so the login goes on without it.", signIn.name,
                read.address);
            }

            break;
          }

          default: {

            assertNever(target);
          }
        }

        LOG.debug("browser:automaticLogin", "Clicked %s on %s for %s.", TARGET_WORDS[target], read.address, signIn.name);

        return awaitChange(walk, target, read);
      }
    }

    if(pageWaitLapsed(walk, startedAt)) {

      return endAttempt(walk, "unrecognized", TARGET_WORDS[target] + (ready ? " never took a click" : ((submit === null) ? " was never found" : " was never enabled")));
    }

    // eslint-disable-next-line no-await-in-loop -- The control is read again only once the read cadence has passed.
    read = await nextRead(walk);
  }
}

/**
 * Waits for the page to change after a click, for up to the page wait, so only reads taken after that change are judged. After any click but the sign-in
 * choice's, the change is a read whose landed address or shape differs from the read the click was made on, or on which a login field that read found filled
 * reads empty. A form that turns its login away and clears it is a change, while a submit greying out or a fill landing is none, so a site that greys out its
 * submit while it works on the submit is waited out rather than judged. A popup's close control counts toward the shape in the wait after its own click alone,
 * so a popup drawn between another click and the page that click leads to is waited past rather than judged on the page being left.
 *
 * After the sign-in choice's click, the change is the first read that does not show the choice, and a moved address, another change of shape or an emptied
 * field while the choice still shows is none: a site that changes its route inside one document can keep the choice drawn for a moment after its click, at an
 * address already moved, and the choice takes one click in an attempt, so a read still showing it is the page being left, read past rather than judged as a
 * second choice. A read whose landed page its sign-in record declares as asking a person for something besides a login ends the wait as well, the choice
 * drawn on it or not, because judgePage stops such a page at its first read whatever it renders.
 *
 * A human check's frame drawn after a click is no change, so the wait reads past it and the attempt goes on when the page then changes. A page wait that
 * lapses stops the attempt as unrecognized, with evidence that the choice stayed after its click or that nothing changed within the page wait of the click,
 * or as needing a person, naming the check, while the latest read found a human check showing.
 *
 * A changed address is a navigation, after which the window policy is applied again.
 * @param walk - The attempt's page walk.
 * @param target - The control that was clicked.
 * @param clicked - The read the click was made on.
 * @returns The first changed read, or the attempt's end.
 */
async function awaitChange(walk: AttemptWalk, target: ClickTarget, clicked: PageRead): Promise<WalkStep> {

  const poll = await pollPage(walk, (next): boolean => (target === "choice") ? (!next.reading.choice || (declaredAsk(walk, next) !== null)) :
    ((next.landed !== clicked.landed) || !sameShape(next.reading, clicked.reading, { readsClose: target === "close" }) || emptiedField(clicked.reading, next.reading)));

  switch(poll.kind) {

    case "lapsed": {

      return endAttempt(walk, "unrecognized", (target === "choice") ? TARGET_WORDS[target] + " still showing " + String(PAGE_WAIT_MS / 1000) + "s after its click" :
        "no change within " + String(PAGE_WAIT_MS / 1000) + "s of the click on " + TARGET_WORDS[target]);
    }

    case "satisfied": {

      if(poll.read.landed !== clicked.landed) {

        await walk.deps.syncWindowVisibility();
      }

      return { kind: "page", read: poll.read };
    }

    default: {

      return poll;
    }
  }
}

/**
 * Answers whether a read shows a page of the same shape as another: the same agree control, sign-in choice, entry marker and other inputs, the same login
 * fields and submit control present or absent, and, when asked, the same popup's close control. A submit greying out, a fill landing or clearing, or a
 * terms-agreement box ticking leaves the shape as it was.
 * @param first - One read's answer.
 * @param second - The other read's answer.
 * @param options - How the shape is read.
 * @param options.readsClose - Whether a popup's close control counts toward the shape, which it does in the wait after the close's own click alone.
 * @returns True when the reads show the same shape.
 */
function sameShape(first: LoginPageReading, second: LoginPageReading, { readsClose = false }: { readonly readsClose?: boolean } = {}): boolean {

  return (first.agree === second.agree) && (first.choice === second.choice) && (!readsClose || (first.close === second.close)) &&
    (first.entry === second.entry) && (first.other === second.other) && ((first.password === null) === (second.password === null)) &&
    ((first.submit === null) === (second.submit === null)) && ((first.username === null) === (second.username === null));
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
 * Answers whether a page wait has lapsed: the page wait has passed since the later of the instant it began and the page's last loading moment, which is the
 * page wait run from that instant with isStillLoading reading false.
 * @param walk - The attempt's page walk.
 * @param since - When the page wait began.
 * @returns True once the page wait has lapsed.
 */
function pageWaitLapsed(walk: AttemptWalk, since: number): boolean {

  const now = walk.deps.clock.monotonic();

  return ((now - since) >= PAGE_WAIT_MS) && !isStillLoading(walk.loading, now);
}

/**
 * Reads the attempt's page on the read cadence, from a first read taken at once, until a read is the one the wait is for, the stop ends the reads, the page
 * wait lapses from the poll's start, or the attempt gives way, which is read before each read, so a page still loading is read on, a page gone quiet lapses a
 * page wait after it went quiet, and a person's login or the setting turned off ends the wait within a read cadence, as an impaired browser does once the
 * attempt has run past its limit, the end a yield before the password submit and a submitted login after it.
 * @param walk - The attempt's page walk.
 * @param until - Whether a read is the one the wait is for.
 * @returns That read, the page wait's lapse, or the attempt's end.
 */
async function pollPage(walk: AttemptWalk, until: (read: PageRead) => boolean): Promise<PagePoll> {

  const startedAt = walk.deps.clock.monotonic();

  let read: Nullable<PageRead> = null;

  for(;;) {

    // The stop is read at every turn ahead of the lapse, so a stop that lands during a read ends the walk as stopped, never as lapsed.
    if(walk.signal.aborted) {

      return { kind: "aborted" };
    }

    if((read !== null) && pageWaitLapsed(walk, startedAt)) {

      return { kind: "lapsed" };
    }

    const gaveWay = giveWay(walk);

    if(gaveWay !== null) {

      return gaveWay;
    }

    // eslint-disable-next-line no-await-in-loop -- The page is read again only once the read before it has answered and the read cadence has passed.
    read = (read === null) ? await readPage(walk) : await nextRead(walk);

    if(until(read)) {

      return { kind: "satisfied", read };
    }
  }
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
 * Reads the attempt's page with readLoginPage, handing it the human-check hosts, and notes whether the page had settled as the read began, whether the read
 * found the declared keep-signed-in box, and whether it found a human check showing, an answer each read replaces, so the progress holds the latest read's.
 * A read that rejects as a page's death while the page is still open on a connected browser had its context destroyed by a navigation, so it is taken again
 * on the document the navigation loaded, after the read cadence; any other rejection, a closed page's and a gone browser's among them, ends the walk, since a
 * page whose browser is gone keeps reading open and every read of it rejects.
 * @param walk - The attempt's page walk.
 * @returns The read.
 */
async function readPage(walk: AttemptWalk): Promise<PageRead> {

  const { deps, loading, markers, page, progress, signIn } = walk;

  // A page has settled when no counted request is in flight and none left within the read cadence, so a page whose pieces are still arriving reads unsettled
  // and a page that loads nothing reads settled at once.
  const lastLoadingAt = loading.lastLoadingAt();
  const settled = (lastLoadingAt === null) || ((deps.clock.monotonic() - lastLoadingAt) >= READ_CADENCE_MS);

  try {

    const reading = await evaluateWithAbort(page, readLoginPage, [ markers, signIn.steps ?? null, HUMAN_CHECK_HOSTS ], { clock: deps.clock });

    progress.rememberShown ||= (reading.remember !== null);
    progress.humanCheck = reading.humanCheck;

    return { address: landedPageOf(page), landed: page.url(), reading, settled };
  } catch(error) {

    if(!isPageDeathError(error) || isPageGone(page)) {

      throw error;
    }
  }

  return nextRead(walk);
}

/**
 * Ends the attempt with a stop, its evidence naming what the attempt saw and the page it saw it on, and carrying what that page asks a person for when it is a
 * page its sign-in record declares as asking for something besides a login. An unrecognized stop goes through unlessHumanCheck, so beside a human check it
 * stops the attempt as needing a person instead.
 * @param walk - The attempt's page walk.
 * @param stop - Why the attempt stopped.
 * @param seen - What the attempt saw.
 * @param ask - What the page asks a person for, given only for a declared ask page.
 * @returns The attempt's end.
 */
function endAttempt(walk: AttemptWalk, stop: LoginAttemptStop, seen: string, ask?: ServiceAsk): AttemptOutcome {

  const address = landedPageOf(walk.page);
  const end: AttemptOutcome = { ask, evidence: seen + " on " + address, kind: "ended", stop };

  return (stop === "unrecognized") ? unlessHumanCheck(walk.progress, address, end) : end;
}

/**
 * The one rule for a human check, which every unrecognized end the walk makes through endAttempt and the limit's end before a password submit go through: while
 * the latest read that resolved found a human check showing, the attempt stops as needing a person, its evidence naming the check and the address that end
 * names, with no ask, since a person answers the check and PrismCast never does. Otherwise the end is the one handed in. The check is read only where the
 * attempt already stops, so no wait, click or judgment reads it, and a page that goes on beside a check goes on.
 * @param progress - The attempt's progress, whose humanCheck holds the latest read's answer.
 * @param address - The address the end names.
 * @param unrecognized - The unrecognized end the attempt makes when no human check shows.
 * @returns The attempt's end.
 */
function unlessHumanCheck(progress: AttemptProgress, address: string, unrecognized: AttemptOutcome): AttemptOutcome {

  return progress.humanCheck ? { evidence: "a human check on " + address, kind: "ended", stop: "needsPerson" } : unrecognized;
}

/**
 * In-page read of a login page, walking the document and every open shadow root. It first removes every tag an earlier read set, so each tag names what this
 * read chose and a control a later render hid is never clicked by an old tag, and then answers what the page shows and tags what it chose with
 * data-prismcast-login, whose selectors LOGIN_TAG_SELECTORS holds.
 *
 * The popup's close and the sign-in choice read as shown by the product's test, the one isAnySelectorRendered in consent.ts makes of a marker, a box of its
 * own and checkVisibility's pass, because a page can keep a faded popup, or a choice it hides, in its markup at zero opacity, and a click on such a control
 * would land on whatever lies beneath. A submit with the button role that is neither a button nor an input reads the product's test too, since no working
 * login was proven on one, and so does a human check's frame, since a frame of no size is no check a person sees. The fields, the boxes, the other submits,
 * the agree control and the entry marker read as visible by the walk's own test, a rectangle with area and a computed visibility that is not hidden, the test
 * the working logins, Cox's and Xfinity's checkboxes among them, were proven on.
 *
 * - Close: the first shown match of the sign-in record's declared close selector in any root, tagged close.
 * - Agree: the first visible match of the sign-in record's declared agree selector, tagged agree.
 * - Choice: the first shown match of the sign-in record's declared choice selector in any root, tagged choice.
 * - Entry: the first rendered declared marker that is not itself an input, tagged entry.
 * - Human check: whether any shown frame in any root is served from a human-check host the read is handed, its address's hostname that host or a subdomain
 *   of it, untagged.
 * - Username: the first visible input of type email, or of type text or tel whose autocomplete holds username or email or whose id or name holds user, email,
 *   login or phone, tagged username.
 * - Password: the first visible password input, tagged password.
 * - Other: whether any other visible text, tel, number or password input stands beside them.
 * - Submit: in the password field's form, or the username field's when there is no password field, or else that field's root, among the visible controls
 *   that no declared agree, choice or close selector matches, shown or not, and that are not the entry marker the read chose, so a step's control is never
 *   taken for the submit: the first button whose type is submit or unset, or submit input; when there is none, the first button whose whole text is Next,
 *   Sign In or Log In, so a Back or a Show beside it is never one; and when there is still none and the field sits in a form, the first button of that form
 *   whose whole text, trimmed, is Continue in any case, so a Continue with more words to it is never one, nor a Continue outside the field's own form, such
 *   as a consent banner's; and when there is still none, the first element of that form with the button role that is neither a button nor an input, that
 *   is shown, that no declared step selector matches and that is not the entry marker, whose whole text, trimmed, is Next, Sign In or Log In in any case, as
 *   a link a page styles as its submit is. Tagged submit, with whether it is enabled, which that last pass reads from its aria-disabled.
 * - Terms: in that field's form alone, the first visible checkbox whose label text, aria-label, name or id reads as agreeing to terms, a license or consent,
 *   and none of them as remember-me or an opt-in to email, offers, a newsletter or marketing, tagged terms, with whether it is ticked.
 * - Remember: the first visible match of the sign-in record's declared keep-signed-in selector in any root, tagged remember, with whether it is ticked.
 * - Filled: whether a field matches :autofill or holds a value that is not empty, a boolean, so no value leaves the page.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its arguments and the page's document,
 * window and URL globals, with every input a parameter and zero outer-scope references, and it walks the roots itself rather than sharing a walk with the pointer
 * click's twins. Exported so unit tests can run it against a synthetic DOM.
 * @param markers - The sign-in record's declared marker selectors.
 * @param steps - The sign-in record's declared steps, whole, or null when it declares none.
 * @param humanCheckHosts - The hosts whose shown frames are human checks, or none.
 * @returns What the page shows.
 */
export function readLoginPage(markers: readonly string[], steps: Nullable<SignInSteps> = null, humanCheckHosts: readonly string[] = []): LoginPageReading {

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

  // Whether a viewer sees a popup's close, a sign-in choice, a submit with the button role or a human check's frame: a box of its own and checkVisibility's
  // pass, the test isAnySelectorRendered makes of a marker, so a control inside a fully transparent popup counts as hidden. A page function imports nothing,
  // so each writes the test out, and a row in blockedPage.test.ts holds their texts equal.
  const shown = (element: Element): boolean => {

    const box = element.getBoundingClientRect();

    return (box.width > 0) && (box.height > 0) && element.checkVisibility({ opacityProperty: true, visibilityProperty: true });
  };

  const visible = (element: Element): boolean => {

    const rect = element.getBoundingClientRect();

    return (rect.width > 0) && (rect.height > 0) && (window.getComputedStyle(element).visibility !== "hidden");
  };

  // The first match of a declared step's selector in any root that a test passes, or undefined for a step the sign-in record does not declare.
  const stepOf = (selector: string | undefined, passes: (element: Element) => boolean): Element | undefined => (selector === undefined) ? undefined :
    matching(selector).find(passes);

  const inputs = matching("input").filter(visible) as HTMLInputElement[];
  const close = stepOf(steps?.close, shown);
  const agree = stepOf(steps?.agree, visible);
  const choice = stepOf(steps?.choice, shown);
  const entry = markers.flatMap((marker) => matching(marker)).find((element) => (element.tagName !== "INPUT") && visible(element));
  const username = inputs.find((input) => (input.type === "email") || ([ "tel", "text" ].includes(input.type) &&
    (/username|email/i.test(input.getAttribute("autocomplete") ?? "") || /user|email|login|phone/i.test(input.id + " " + input.name)))) ?? null;
  const password = inputs.find((input) => input.type === "password") ?? null;
  const field = password ?? username;
  const scope = field?.form ?? (field?.getRootNode() as Document | ShadowRoot | undefined);

  // Every element a declared step's selector matches, shown or not, and the entry marker the read chose. No submit pass takes one of them, so a popup's close
  // the read leaves unread at zero opacity is never taken for the submit of a field in no form.
  const stepControls = new Set<Element>([ ...[ steps?.agree, steps?.choice, steps?.close ].flatMap((selector) => (selector === undefined) ? [] : matching(selector)),
    ...((entry === undefined) ? [] : [entry]) ]);
  const controls = Array.from(scope?.querySelectorAll<HTMLButtonElement | HTMLInputElement>("button, input[type=\"submit\"]") ?? [])
    .filter((control) => visible(control) && !stepControls.has(control));
  const submittable = (control: HTMLButtonElement | HTMLInputElement): boolean => (control.tagName === "INPUT") ||
    [ "submit", null ].includes(control.getAttribute("type")?.toLowerCase() ?? null);
  const submitWord = (control: Element): boolean => /^(?:next|sign[\s-]*in|log[\s-]*in)$/i.test(control.textContent.trim());
  const continueWord = (control: HTMLButtonElement | HTMLInputElement): boolean => /^continue$/i.test(control.textContent.trim());

  // The Continue pass reads the field's own form alone, since a consent banner outside it offers the word too.
  const submit = controls.find(submittable) ?? controls.find(submitWord) ?? (field?.form ? controls.find(continueWord) : undefined);

  // The role pass reads the field's own form alone as well, for a page whose submit is an element it gives the button role with no button beneath it, such as
  // a link. It reads the product's test, as the close and the choice do, since no working login was proven on such a control, and the control's aria-disabled
  // stands for a button's disabled.
  const roleSubmit = (submit !== undefined) ? undefined : Array.from(field?.form?.querySelectorAll("[role=\"button\"]") ?? [])
    .find((control) => ![ "BUTTON", "INPUT" ].includes(control.tagName) && shown(control) && !stepControls.has(control) && submitWord(control));
  const filled = (input: HTMLInputElement): boolean => (input.value !== "") || input.matches(":autofill");
  const agreement = (box: HTMLInputElement): boolean => {

    const words = [ ...Array.from(box.labels ?? [], (label) => label.textContent), box.getAttribute("aria-label"), box.name, box.id ].join(" ");

    return /agree|terms|licen[cs]e|eula|consent/i.test(words) && !/remember|keep me|stay signed|e-?mail|newsletter|offer|marketing|promot/i.test(words);
  };
  const terms = Array.from(field?.form?.querySelectorAll<HTMLInputElement>("input[type=\"checkbox\"]") ?? []).find((box) => visible(box) && agreement(box));
  const remember = stepOf(steps?.remember, visible) as HTMLInputElement | undefined;

  // A frame is a human check when it shows and its resolved address's hostname is a listed host or a subdomain of one, the host match hostMatchesPattern in
  // blockedPage.ts makes, written out because a page function imports nothing. A frame whose address does not parse is no check.
  const humanCheck = (matching("iframe") as HTMLIFrameElement[]).some((frame) => {

    const hostname = URL.parse(frame.src)?.hostname ?? "";

    return humanCheckHosts.some((host) => (hostname === host) || hostname.endsWith("." + host)) && shown(frame);
  });

  agree?.setAttribute("data-prismcast-login", "agree");
  choice?.setAttribute("data-prismcast-login", "choice");
  close?.setAttribute("data-prismcast-login", "close");
  entry?.setAttribute("data-prismcast-login", "entry");
  username?.setAttribute("data-prismcast-login", "username");
  password?.setAttribute("data-prismcast-login", "password");
  remember?.setAttribute("data-prismcast-login", "remember");
  (submit ?? roleSubmit)?.setAttribute("data-prismcast-login", "submit");
  terms?.setAttribute("data-prismcast-login", "terms");

  return {

    agree: agree !== undefined,
    choice: choice !== undefined,
    close: close !== undefined,
    entry: entry !== undefined,
    humanCheck,
    other: inputs.some((input) => (input !== username) && (input !== password) && [ "number", "password", "tel", "text" ].includes(input.type)),
    password: (password === null) ? null : { filled: filled(password) },
    remember: (remember === undefined) ? null : { checked: remember.checked },
    submit: (submit !== undefined) ? { enabled: !submit.disabled } :
      ((roleSubmit === undefined) ? null : { enabled: roleSubmit.getAttribute("aria-disabled") !== "true" }),
    terms: (terms === undefined) ? null : { checked: terms.checked },
    username: (username === null) ? null : { filled: filled(username) }
  };
}
