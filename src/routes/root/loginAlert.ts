/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.ts: The login alert and the login check's pop-ups for PrismCast: the enabled services and the listed sites whose login lapsed, and where each check
 * of a login stands, rendered on the server for the status stream and the page.
 */
import type { Nullable, ResolvedChannel, ServiceAsk } from "../../types/index.ts";
import { assertNever, escapeHtml, serializeAttrs } from "../../utils/index.ts";
import { emitLoginAlert, emitLoginCheck } from "../../streaming/statusEmitter.ts";
import { getAllServiceTags, getServiceDisplayName, isAutomaticLoginEnabled, isServiceTagEnabled } from "../../config/services.ts";
import { getDomainAuthState, getDomainsNeedingLogin, getDomainsWithStoppedLoginAttempts, getLoginAttemptEnd, isLoginAttemptStop,
  subscribeToHealth } from "../../config/health.ts";
import { getSignIn, getSignInsForStateKey } from "../../providers/index.ts";
import { ACTIONS } from "../clientActions.ts";
import type { LoginAttemptStop } from "../../config/health.ts";
import type { LoginCheck } from "../../browser/precaching.ts";
import { isAutomaticLoginTooSlow } from "../../browser/automaticLogin.ts";
import { isDeepStrictEqual } from "node:util";
import { isGracefulShutdown } from "../../browser/index.ts";
import { readListedDomainChannels } from "../../config/userChannels.ts";
import { resolveSiteIcon } from "../../config/profiles.ts";
import { serviceDisplaySpan } from "../components.ts";

/* The login alert names each service the user needs to log in to again: a sign-in record, a provider's or a row's, whose state key the health store reads as
 * needing login, among the services the running service list enables, since a service the user has turned off serves no channels, a record among them whose
 * automatic login stopped on a domain no entry stands on, while its automatic login is on, and a site no record holds whose domain reads as needing login, a
 * channel website among them, while a channel lists a source on that domain under a tag the running list enables. One renderer builds the alert's view, the
 * header badge's text, the badge menu's rows and the Overview's lines, and the status stream carries the view whole, in the snapshot a connecting page receives
 * and in the loginAlert event that keeps an open page current, so a client writes the strings in place and composes nothing, as the channel rows take the
 * rows generateChannelRowHtml renders.
 *
 * The view changes when the domains needing login change, which the health store announces with an event for every such change, when the running service
 * list changes, which the service list's observer announces, and when an automatic login writes a stop or its too-slow line starts or ends, which the
 * automatic login's stop observer announces. The bridge refreshes on the first, and the composition root wires refreshLoginAlert to the others. A change to
 * the automatic login setting is announced by none, so it shows at the next refresh. Nothing announces a record's lift, and nothing needs to, because the
 * confirmed login check that lifts it marks the domain verified first, and a verified entry already hides the stop. Every health event refreshes, a tune's
 * success among them, so the refresh sends only a view that differs from the last one it sent.
 *
 * A service's line and its logged-out pop-up say one thing for a needs-login entry with no ask and another for one carrying an ask. For the first they say the
 * service needs you to log in, and for the second, raised by a page asking a person for something besides a login, they say the login is unfinished and its page
 * asks for something PrismCast can't complete on its own. The line reads the ask from the entry of the domain collectLoginAlerts walks, which the alert's entry
 * carries, and the pop-up reads it from the entry under the state key of the service's sign-in record, because the check's own answer carries none; the menu
 * row and the badge read as a login's whatever the entry carries, and the buttons offer Log in alone for an entry carrying a stop.
 *
 * A line says a third thing for a service whose automatic login could not finish, while that service's automatic login is on: it needs you to log in,
 * PrismCast couldn't finish logging in to it automatically, and the reason the attempt stopped. collectLoginAlerts reads the stop from the record of the
 * attempt on the domain it walks, which stands until a confirmed login check lifts it and blocks the next attempt meanwhile, so the alert walks every domain whose
 * record ends in a stop as well as every flagged one. The words show for as long as the record stands, through a restart and through a dismissal of the flag
 * beside it, which clears the flag and leaves the record, so a row the stop alone holds stays on the stop's words; they leave once a confirmed check lifts the
 * record, once a verified entry stands on the domain, or at the next render after the setting is turned off. An ask's words take the line's place first, and
 * no pop-up carries the stop, since no person's login check reported it. A row whose entry carries a stop, an ask's among them, offers Log in alone in its
 * line and its menu row, because a dismissal never lifts the stop, which only a confirmed login check does.
 *
 * A line says the too-slow words for a service whose automatic login has met a login page too slow to load on enough tries in a row that
 * isAutomaticLoginTooSlow reads true, while its domain needs login with no ask and no stop and its automatic login is on: it needs you to log in, PrismCast
 * couldn't finish logging in to it automatically, and TOO_SLOW_REASON, that its login page is too slow to load and PrismCast will try again. The words hold through
 * each try that follows, since a try begun from such a record keeps them while it runs, and they leave when a try ends any other way, when a confirmed check
 * or a verified reading lifts the record, at the next render after the setting is turned off, and at a dismissal, which clears the flag the words stand on, so
 * the row leaves with it and the tries wait for the next lapse. The row keeps a login's Log in and Dismiss. At the automatic login's ceiling of slow tries in a
 * row the words give way to the stop's: the slow end that reaches it writes the stop stayedSlow, and the row reads as any stopped automatic login's.
 *
 * A login check, the guide read the precache scheduler makes when a login window closes or, for a sign-in row's service, which has no guide, its page reading,
 * reaches the page as pop-ups rather than in the alert: Checking when the check starts, and then its result, with one more result alone, later, when a guide
 * read could not confirm the login and its re-attempt reads the guide again.
 * Only a service's newest check answers: once a newer check of the service is requested, an older one reports nothing more, its result and its re-attempt's
 * alike, so a Checking it left stands until the newer check's own reports follow it. The composition root wires the scheduler's login check observer to
 * reportLoginCheck, so the scheduler stays free of the page and this module renders every login text, naming a service in a pop-up through the same lookup the
 * alert reads. A check's view carries the check's state beside its text, so the page holds a Checking pop-up by the state rather than by how the pop-up looks.
 * The same reports keep the checks in progress, so the snapshot a connecting page receives carries a Checking view for each check still running, and the page
 * drops any Checking it holds for a check that ended while it was away.
 */

/**
 * A service as the login alert and the login check's pop-ups show it: its name, with the domain and icon URL the page draws its icon from.
 */
interface ServiceDisplay {

  // The service's own domain, the one the service list carries for it and the Services link draws its icon from, never a provider's login domain the health
  // store keys a needs-login flag by, though a site's own domain is the one its flag is kept under; absent when the service list carries none, and the page
  // then shows the name alone.
  readonly domain?: string;

  // The icon the service or the site declares, which the page tries before the icons its domain derives; absent when it declares none.
  readonly iconUrl?: string;

  // The name the alert shows: the service's Service Setup name, or its sign-in record's name when the service list has none.
  readonly name: string;
}

/**
 * A service the login alert names: a sign-in record's, by its service tag, or a site no record holds, by the domain its needs-login flag is kept under.
 */
export type LoginAlertEntry = ServiceDisplay & {

  // What the page that flagged the entry's domain asks a person for besides a login, present only when the domain's needs-login entry carries one.
  readonly ask?: ServiceAsk;
} & ({

  // Why the service's automatic login could not finish, present only when the record of the attempt on the domain ends in a stop and the service's automatic
  // login is on.
  readonly stop?: LoginAttemptStop;

  // The service tag, the id of the service's sign-in record, which the alert's buttons carry to the login and the dismissal.
  readonly tag: string;

  // Whether the service's automatic login has met a login page too slow to load on enough tries in a row for the line to say so, present only on a domain
  // needing login whose entry carries no ask and whose record no stop, while the service's automatic login is on.
  readonly tooSlow?: true;
} | {

  // The site's domain, the one its needs-login flag is kept under, which names it and draws its icon, and which its Log in opens and its Dismiss carries.
  readonly domain: string;
});

/**
 * The login alert as the page shows it: strings the server renders, each empty while the alert names no service. The badge is text with no surrounding
 * whitespace, so the element holding it is empty exactly when the badge is; the menu and the lines are HTML.
 */
export interface LoginAlertView {

  // The header badge's text: the count of services that need login, in words. The stylesheet draws the badge's dot, so the text carries no sign of its own.
  readonly badge: string;

  // The Overview's lines, one warning per service with its buttons: a Log in, and a Dismiss unless the service's entry carries a stop.
  readonly lines: string;

  // The badge menu's rows, one per service with the same buttons as its line.
  readonly menu: string;
}

/**
 * A login check as the page shows it: one pop-up's text and kind, the server's render, with the service and the check's state the page reads to hold a Checking
 * pop-up until that service's result replaces it.
 */
export interface LoginCheckView {

  // The pop-up's text.
  readonly message: string;

  // The id of the checked service's sign-in record, which the page holds a Checking pop-up by.
  readonly service: string;

  // Checking once the check has started, and then the check's verdict.
  readonly state: LoginCheck["state"];

  // The pop-up's kind, which sets how it looks and how long it shows.
  readonly type: "info" | "success" | "warning";
}

// The words an Overview line adds after the service's name. The space keeps the sentence whole for a screen reader, and the row's flex layout sets what the eye sees.
const LINE_WORDS = " <span class=\"login-alert-words\">needs you to log in.</span>";

// The words a line and a logged-out pop-up say for a service whose needs-login entry carries an ask: the login is unfinished, and its page asks for something
// PrismCast cannot give. The line's words open with the same space and span as a login's.
const ASK_SENTENCE = "Its page is asking for something PrismCast can't complete on its own.";
const ASK_LINE_WORDS = " <span class=\"login-alert-words\">needs you to finish logging in. " + ASK_SENTENCE + "</span>";

// The reason a line gives for each stop of an automatic login, after the words saying PrismCast couldn't finish logging in to the service automatically.
const STOP_REASONS: Readonly<Record<LoginAttemptStop, string>> = {

  needsPerson: "Its login page asked for something PrismCast can't complete on its own.",
  stayedSlow: "Its login page stayed too slow to load.",
  unrecognized: "Its login page showed something PrismCast didn't recognize."
};

// The reason a line gives for a service whose automatic login has met a login page too slow to load on enough tries in a row, after the same words a stop's
// line opens with, saying the automatic login goes on trying.
const TOO_SLOW_REASON = "Its login page is too slow to load right now, and PrismCast will try again later.";

/* The view the open pages hold, which a refresh compares against. Installing the bridge seeds it with the current render, the view a page that connects receives
 * in its snapshot, so the first refresh after boot sends nothing those pages already hold, and each view a refresh emits replaces it. A connecting page's
 * snapshot renders the view fresh rather than reading this, and a restart starts without it, each page that reconnects taking a fresh snapshot as well. The
 * bridge's unsubscribe leaves it for the next install to seed.
 */
let lastView: Nullable<LoginAlertView> = null;

/* The services whose login checks are in progress, in the order their checks started: a checking report adds its service and the check's verdict removes it.
 * The list is kept from the observer's reports rather than read from the scheduler's queue, because a check leaves that queue as its walk starts, so the queue
 * cannot say a walking check is in progress. It is keyed by service, as the page holds one pop-up per service, so a verdict for a check of the service that
 * never started, answered while another check of the service walks, removes the service as that verdict dismisses the page's pop-up. The shutdown's stop ends
 * every check with no verdict, so the list answers none once the graceful shutdown begins, and a restart starts without it, its first snapshot dropping every
 * Checking a reconnecting page still holds.
 */
const checksInProgress = new Set<string>();

/**
 * Reads how the login alert and the login check's pop-ups show services: a service's Service Setup name, or the name of the sign-in record whose id is the tag
 * when the service list has none, and the tag itself for a tag no record holds, with the domain and icon URL the service list carries for the service, the
 * ones the Services link reads. The service list is read once, here, because that read scans every channel, and the lookup this returns answers every
 * service its caller asks for from that one read.
 * @returns The lookup, which takes a service tag, a sign-in record's id, and answers the service as the alert shows it.
 */
function readServiceDisplays(): (tag: string) => ServiceDisplay {

  const byTag = new Map(getAllServiceTags().map(({ displayName, domain, iconUrl, tag }): [ string, ServiceDisplay ] => [ tag, { domain, iconUrl, name: displayName } ]));

  return (tag) => byTag.get(tag) ?? { name: getSignIn(tag)?.name ?? tag };
}

/**
 * Collects the services the login alert names: every sign-in record, a provider's or a row's, whose state key the health store reads as needing login and
 * whose service the running list enables, keyed and named by the record's id and shown as readServiceDisplays shows it, with the domain's ask, and the stop
 * its automatic login attempt's record ends in while the service's automatic login is on, or with neither, the too-slow mark while that login is on and
 * isAutomaticLoginTooSlow reads true; every such record on a domain no entry stands on whose attempt's record ends in a stop, while its automatic login is
 * on, with that stop; and every domain needing login that no record holds and a channel lists a source on under an enabled tag, a site named by the name the
 * service list gives its domain, drawn by the domain and carrying the domain's ask. A record's row shows while the list enables its tag, so with no list saved
 * a flagged record shows whether or not a channel lists its service. A verified entry hides a stop, and a site never carries a stop or the mark, since
 * automatic login runs for a sign-in record's service alone.
 * @returns The services, sorted by name, and empty when no domain needs login and no stop stands on a domain with no entry.
 */
export function collectLoginAlerts(): LoginAlertEntry[] {

  const flagged = getDomainsNeedingLogin();
  const stopped = getDomainsWithStoppedLoginAttempts().filter((domain) => getDomainAuthState(domain) === null);

  // Every health event reaches here, and almost always no domain needs login and no stop stands on a domain with no entry, so the service list is read only when
  // a domain needs login or such a stop stands, and then once for the collect.
  if((flagged.length === 0) && (stopped.length === 0)) {

    return [];
  }

  const serviceOf = readServiceDisplays();
  const entries: LoginAlertEntry[] = [];
  let listed: Nullable<ReadonlyMap<string, Nullable<ResolvedChannel>>> = null;

  for(const domain of [ ...flagged, ...stopped ]) {

    const signIns = getSignInsForStateKey(domain);

    // The domain's entry says whether its page asked for a login or for something else a person has to give, read once for every service on the domain, a
    // site's included, and the record of an automatic login attempt on the domain whether that attempt stopped short of a login, read once for every sign-in
    // record on the domain. A domain with no entry is walked for its stop alone.
    const entry = getDomainAuthState(domain);
    const ask = entry?.ask;
    const asked = (ask === undefined) ? {} : { ask };
    const end = getLoginAttemptEnd(domain);
    const stop = isLoginAttemptStop(end) ? end : undefined;

    // A domain no sign-in record holds is a site's, which the alert names only while it needs login and a channel could tune a source there, so a site whose
    // channels are gone, edited off the domain or on a service the user turned off leaves the alert. The channel listing is read only when such a domain needs
    // login, and then once.
    if(signIns.length === 0) {

      if(entry === null) {

        continue;
      }

      listed ??= readListedDomainChannels();

      if(listed.has(domain)) {

        const page = "https://" + domain + "/";

        entries.push({ ...asked, domain, iconUrl: resolveSiteIcon(page), name: getServiceDisplayName(page) });
      }

      continue;
    }

    for(const signIn of signIns) {

      // A stop shows only while the service's automatic login is on, so turning the setting off takes the words about its last attempt off the line, and takes
      // a row the stop alone holds off the alert.
      const shownStop = ((stop !== undefined) && isAutomaticLoginEnabled(signIn.id)) ? { stop } : null;

      if(!isServiceTagEnabled(signIn.id) || ((entry === null) && (shownStop === null))) {

        continue;
      }

      // A flag with no ask and no stop shown carries the too-slow mark while the service's automatic login is on and has met a login page too slow to load on
      // enough tries in a row. A domain with no entry is walked for its stop alone, so a dismissal takes the too-slow row with its flag.
      const tooSlow = ((ask === undefined) && (shownStop === null) && isAutomaticLoginEnabled(signIn.id) &&
        isAutomaticLoginTooSlow(signIn)) ? { tooSlow: true } as const : null;

      // The entry takes the service's own domain and icon from the lookup by its tag, the record's id, rather than the login domain this loop walks, which can
      // differ from it, so the alert draws the icon the Services link draws for the service, a row's the one its site row declares.
      entries.push({ ...serviceOf(signIn.id), ...asked, ...shownStop, ...tooSlow, tag: signIn.id });
    }
  }

  return entries.sort((left, right) => left.name.localeCompare(right.name));
}

/**
 * Renders a service's buttons: a Log in, and a Dismiss unless the entry carries a stop, which a dismissal never lifts. A sign-in record's carry its service tag,
 * whose page the server chooses for the login and whose state key the dismissal clears; a site's Log in opens the site's home page through the source login
 * action, as a login panel's row for a site's source does, and its Dismiss carries the site's domain.
 * @param options - The buttons' options.
 * @param options.closesDropdown - Whether the Log in closes the dropdown it sits in, as the badge menu's does, so the login box it opens is not left beneath an
 *   open menu. Dismiss never closes it, so the menu stays open for the next service.
 * @param options.entry - The service.
 * @returns The buttons' HTML.
 */
function renderServiceButtons({ closesDropdown, entry }: { closesDropdown: boolean; entry: LoginAlertEntry }): string {

  const login = serializeAttrs({ "class": "btn btn-primary btn-sm", "data-click-action": ("tag" in entry) ? ACTIONS.startServiceLogin : ACTIONS.startSourceLogin,
    "data-click-close-dropdown": closesDropdown, ...(("tag" in entry) ? { "data-service": entry.tag } : { "data-url": "https://" + entry.domain + "/" }),
    type: "button" });

  // A dismissal never lifts a stop, which only a confirmed login check does, so a row showing a stopped automatic login offers Log in alone. The row reads
  // the stop its entry carries, which collectLoginAlerts sets only while the service's automatic login is on, so a stopped record with the setting off keeps
  // its Dismiss.
  const offersDismiss = !("tag" in entry) || (entry.stop === undefined);
  const dismiss = offersDismiss ? "<button" + serializeAttrs({ "class": "btn btn-secondary btn-sm", "data-click-action": ACTIONS.dismissServiceLogin,
    ...(("tag" in entry) ? { "data-service": entry.tag } : { "data-domain": entry.domain }), type: "button" }) + ">Dismiss</button>" : "";

  return "<span class=\"login-alert-actions\"><button" + login + ">Log in</button>" + dismiss + "</span>";
}

/**
 * Renders one service's row. The service enters markup through its small service display span, so the page's service-display pass draws its icon beside its name
 * as it draws the Sources cell's, and the span escapes the name.
 * @param options - The row's options.
 * @param options.closesDropdown - Whether the row's Log in closes the dropdown it sits in.
 * @param options.entry - The service.
 * @param options.words - The markup that follows the service's name.
 * @returns The row's HTML.
 */
function renderServiceRow({ closesDropdown, entry, words }: { closesDropdown: boolean; entry: LoginAlertEntry; words: string }): string {

  const { domain, iconUrl, name } = entry;

  return "<div class=\"login-alert-row\"><span class=\"login-alert-service\">" + serviceDisplaySpan(name, domain, iconUrl, true) + "</span>" + words +
    renderServiceButtons({ closesDropdown, entry }) + "</div>";
}

/**
 * Renders the words an Overview line says for a service whose automatic login could not finish: the service needs you to log in, PrismCast couldn't finish
 * logging in to it automatically, and the reason, a stop's or the too-slow one. They open with the same space and span as a login's, and name the service again
 * inside the sentence, escaped here, since the span that names it ahead of the words escapes only its own copy.
 * @param name - The service's name.
 * @param reason - Why the automatic login could not finish: a stop's reason, or TOO_SLOW_REASON.
 * @returns The line's words.
 */
function stopLineWords(name: string, reason: string): string {

  return " <span class=\"login-alert-words\">needs you to log in. PrismCast couldn't finish logging in to " + escapeHtml(name) + " automatically. " + reason +
    "</span>";
}

/**
 * Reads the words an Overview line says after a service's name: the unfinished login's for an entry with an ask, the stop's for an entry with a stop, the
 * too-slow line's for an entry with the too-slow mark, and a login's otherwise. Only a sign-in record's row can carry a stop or the mark, because automatic
 * login runs for a sign-in record's service alone.
 * @param entry - The service.
 * @returns The line's words.
 */
function lineWordsOf(entry: LoginAlertEntry): string {

  if(entry.ask !== undefined) {

    return ASK_LINE_WORDS;
  }

  if(!("tag" in entry)) {

    return LINE_WORDS;
  }

  if(entry.stop !== undefined) {

    return stopLineWords(entry.name, STOP_REASONS[entry.stop]);
  }

  return (entry.tooSlow === true) ? stopLineWords(entry.name, TOO_SLOW_REASON) : LINE_WORDS;
}

/**
 * Renders the login alert's view for the services it names, each string empty when there are none.
 * @param entries - The services to name, in the order the alert shows them.
 * @returns The view.
 */
export function renderLoginAlert(entries: readonly LoginAlertEntry[]): LoginAlertView {

  if(entries.length === 0) {

    return { badge: "", lines: "", menu: "" };
  }

  const count = entries.length;
  const badge = String(count) + ((count === 1) ? " service needs login" : " services need login");

  // An Overview line and a menu row are the same row. Only the line states the sentence, because the menu opens under a badge that already says it, and a
  // service whose page asks for something besides a login says its login is unfinished, and one whose automatic login stopped or met a login page too slow to
  // load says why.
  const lines = entries.map((entry) => renderServiceRow({ closesDropdown: false, entry, words: lineWordsOf(entry) })).join("");
  const menu = entries.map((entry) => renderServiceRow({ closesDropdown: true, entry, words: "" })).join("");

  return { badge, lines, menu };
}

/**
 * Renders the login alert and emits it on the status stream when it differs from the last view, so the open pages hear only a change.
 */
export function refreshLoginAlert(): void {

  const view = renderLoginAlert(collectLoginAlerts());

  if(lastView && isDeepStrictEqual(view, lastView)) {

    return;
  }

  lastView = view;
  emitLoginAlert(view);
}

/**
 * Installs the login alert's bridge: seeds the last view with the current render and refreshes the alert on every health event, each change to a domain's login
 * state among them. Returns the unsubscribe so callers can tear down the subscription if needed (production never does - the bridge lives for the process
 * lifetime).
 * @returns The unsubscribe function from subscribeToHealth.
 */
export function installLoginAlertBridge(): () => void {

  lastView = renderLoginAlert(collectLoginAlerts());

  return subscribeToHealth(() => { refreshLoginAlert(); });
}

/**
 * Reads what the page that flagged a service's login asks a person for besides a login, from the entry under the state key of the sign-in record whose id is
 * the service, read as every provider-keyed read of the flag reads it. A service no record holds reads as a login.
 * @param service - The service, the id of a sign-in record.
 * @returns The entry's ask, or undefined when the entry carries none or no sign-in record holds the service.
 */
function askOfService(service: string): ServiceAsk | undefined {

  const signIn = getSignIn(service);

  return signIn ? getDomainAuthState(signIn.stateKey)?.ask : undefined;
}

/**
 * Renders a login check's pop-up for where the check stands, naming the service as the login alert names it.
 * @param check - The check's service, the id of its sign-in record, and its state.
 * @param serviceOf - The lookup that names the service; defaults to one read of the service list, and a caller rendering several checks hands each the same
 *   read.
 * @returns The view, its state beside the text and kind that state shows.
 */
export function renderLoginCheck({ service, state }: LoginCheck, serviceOf: (tag: string) => ServiceDisplay = readServiceDisplays()): LoginCheckView {

  const { name } = serviceOf(service);

  switch(state) {

    case "checking": {

      return { message: "Checking your " + name + " login...", service, state, type: "info" };
    }

    case "confirmed": {

      return { message: "You're logged in to " + name + ".", service, state, type: "success" };
    }

    case "loggedOut": {

      // The check's own answer carries no ask, so the pop-up reads it from the entry under the service's sign-in record's state key, as the alert's line does.
      if(askOfService(service) !== undefined) {

        return { message: name + " still needs you to finish logging in. " + ASK_SENTENCE, service, state, type: "warning" };
      }

      return { message: name + " still needs you to log in.", service, state, type: "warning" };
    }

    case "unconfirmed": {

      return { message: "PrismCast couldn't confirm your " + name + " login.", service, state, type: "warning" };
    }

    default: {

      return assertNever(state);
    }
  }
}

/**
 * Reports a login check to every open page: keeps the checks in progress, a checking report adding its service and a verdict removing it, then renders the
 * check's view and emits it on the status stream. The composition root sets this as the precache scheduler's login check observer, which hears each check as it
 * starts and as it answers, so these reports are the whole of what the list is kept from, and collectLoginChecks answers it at every connect, with none once a
 * graceful shutdown begins. Unlike the alert's refresh, every report is emitted, since each is news to the page: a check that starts, or a check's result.
 * @param check - The check's service, the id of its sign-in record, and its state.
 */
export function reportLoginCheck(check: LoginCheck): void {

  if(check.state === "checking") {

    checksInProgress.add(check.service);
  } else {

    checksInProgress.delete(check.service);
  }

  emitLoginCheck(renderLoginCheck(check));
}

/**
 * Collects the login checks in progress as the Checking views a connecting page shows, in the order the checks started, each service named as the login alert
 * names it. The shutdown's stop ends every check without a verdict, so once a graceful shutdown begins the collect answers none, and a page connecting before
 * the server closes takes no Checking that nothing would answer.
 * @returns The views, and none during a graceful shutdown or while no check is in progress.
 */
export function collectLoginChecks(): LoginCheckView[] {

  // Almost every connect finds no check in progress, so the service list is read only when one is, and then once for the collect.
  if(isGracefulShutdown() || (checksInProgress.size === 0)) {

    return [];
  }

  const serviceOf = readServiceDisplays();

  return Array.from(checksInProgress, (service) => renderLoginCheck({ service, state: "checking" }, serviceOf));
}
