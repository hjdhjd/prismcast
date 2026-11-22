/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginAlert.ts: The login alert and the login check's pop-ups for PrismCast: the enabled services and the listed sites whose login lapsed, and where each check
 * of a login stands, rendered on the server for the status stream and the page.
 */
import { CHANNEL_WEBSITE_TAG, getAllServiceTags, getServiceDisplayName, isAutomaticLoginInEffect, isChannelWebsite, isServiceTagEnabled, linksThroughTvProvider,
  offersAutomaticLogin } from "../../config/services.ts";
import { LOGIN_STATE_WORDS, loginStateClass, serviceDisplaySpan } from "../components.ts";
import type { LoginAttemptStop, TvEverywhereLoginStop } from "../../config/health.ts";
import type { Nullable, ServiceAsk, SignInSubject } from "../../types/index.ts";
import { SIGN_INS, TV_PROVIDERS, getSignIn, getSignInName } from "../../providers/index.ts";
import { assertNever, escapeHtml, serializeAttrs } from "../../utils/index.ts";
import { emitLoginAlert, emitLoginCheck } from "../../streaming/statusEmitter.ts";
import { getLinkEntry, getLoginAttemptEnd, getSignInState, getSignInsWithStoppedLoginAttempts, getSubjectsNeedingLogin, getSubjectsWithTvEverywhereLoginStops,
  isLoginAttemptStop, subscribeToHealth } from "../../config/health.ts";
import { ACTIONS } from "../clientActions.ts";
import { ICON_LOGIN } from "../icons.ts";
import type { ListedSubjectChannels } from "../../config/userChannels.ts";
import type { LoginCheck } from "../../browser/precaching.ts";
import { isAutomaticLoginTooSlow } from "../../browser/automaticLogin.ts";
import { isDeepStrictEqual } from "node:util";
import { isGracefulShutdown } from "../../browser/index.ts";
import { needsLink } from "../../browser/tvEverywhereLogin.ts";
import { readListedSubjectChannels } from "../../config/userChannels.ts";
import { resolveSiteIcon } from "../../config/profiles.ts";

/* The login alert names each service the user needs to log in to again: a sign-in record, a provider's or a row's, whose state the health store reads as
 * needing login, among the services the running service list enables, since a service the user has turned off serves no channels, a record among them whose
 * automatic login or TV Everywhere login stopped while it holds no state, while its automatic login is on, and a site no record holds whose state reads as
 * needing login, a channel website among them, while a channel lists a source of that site under a tag the running list enables. One renderer builds the alert's
 * view, the header badge's text, the badge menu's rows, the Overview's lines and each Services tab login button, and the status stream carries the view whole,
 * in the snapshot a connecting page receives and in the loginAlert event that keeps an open page current, so a client writes the strings in place and composes
 * nothing, as the channel rows take the rows generateChannelRowHtml renders.
 *
 * The view changes when the sign-in records and sites needing login change, which the health store announces with an event for every such change, when the running
 * service list changes, which the service list's observer announces, when an automatic login writes a stop or its too-slow line starts or ends, which the automatic
 * login's stop observer announces, and when a TV Everywhere login writes a stop, which its stop observer announces. The bridge refreshes on the first, and the
 * composition root wires refreshLoginAlert to the others. A switch's change to a service's automatic login is announced by the automatic login list's observer, which the
 * composition root wires as well; a settings import that changes the list reloads the page that made it, whose snapshot is itself a refresh, so every other open
 * page shows the change as that page reconnects. Nothing announces a record's lift, and nothing needs to, because the confirmed login check that lifts it marks
 * the record verified first, and a verified entry already hides the stop. Nor does a TV Everywhere login's stop need an announcement at its lift: the verified
 * mark lifts it inside the event that mark emits, and a site's login check lifts it only once it has cleared the flag the site's row stands on, or where no flag
 * stands. Every health event refreshes, a tune's success among them, so the refresh sends only a view that differs from the last one it sent.
 *
 * A service's line and its logged-out pop-up say one thing for a needs-login entry with no ask and another for one carrying an ask. For the first they say the
 * service needs you to log in, and for the second, raised by a page asking a person for something besides a login, they say the login is unfinished and its page
 * asks for something PrismCast can't complete on its own. The line reads the ask from the state of the subject collectLoginAlerts walks, which the alert's
 * entry carries, and the pop-up reads it from the state of the service's sign-in record, because the check's own answer carries none; the menu
 * row and the badge read as a login's whatever the entry carries, and the buttons offer Log in alone for a sign-in record's entry carrying a stop.
 *
 * A line says a third thing for a service whose automatic login could not finish, while that service's automatic login is on: it needs you to log in, PrismCast couldn't
 * finish logging in to it automatically, and the reason the attempt stopped. collectLoginAlerts reads the stop from the record of the attempt on the sign-in record it
 * walks, which stands until a confirmed login check lifts it and blocks the next attempt meanwhile, so the alert walks every sign-in record whose attempt record ends in
 * a stop as well as every flagged subject. The words show for as long as the record stands, through a restart and through a dismissal of the flag beside it, which clears
 * the flag and leaves the record, so a row the stop alone holds stays on the stop's words; they leave once a confirmed check lifts the record, once a verified state
 * stands on the record, or at the next render after the setting is turned off. An ask's words take the line's place first, and no pop-up carries the stop, since no
 * person's login check reported it. A row whose entry carries a stop, an ask's among them, offers Log in alone in its line and its menu row, because a dismissal never
 * lifts the stop, which only a confirmed login check does.
 *
 * A line has words of its own for a subject whose linking through a TV provider could not finish, while the switch the TV Everywhere login reads is on, Channel Website's
 * for a site and the record's own for a sign-in record: it needs you to log in, PrismCast couldn't finish linking it to your TV provider automatically, and the reason
 * the linking stopped. collectLoginAlerts reads the stop from the subject's link entry, which stands until a verified mark of the subject lifts it, or for a site the
 * check the person's own login of it runs, and bars the next TV Everywhere login meanwhile. A sign-in record's row follows its automatic login's pattern: the alert walks
 * every record whose link entry ends in a stop, the row offers Log in alone while the stop shows, and the record's automatic login stop shows ahead of its TV Everywhere
 * login's. A site's row shows only while the site needs login, as every site's row does, and keeps its Dismiss: a dismissal clears the flag and leaves the stop, so the
 * site's next mark at its TV provider link shows the stop's words again and no TV Everywhere login runs until the stop lifts. A site's line carries the stop only while
 * its mark records a TV provider link, as the TV Everywhere login reads the mark, so a site marked at its own account's sign-in over an old stop reads a login's words.
 * An ask's words take the line's place first, as they do ahead of an automatic login's stop.
 *
 * A line whose subject could use an automatic login switch that is off links to that switch's row on the Services tab, after its words and ahead of its buttons: a
 * sign-in record's line where the record has a switch, and a site's line where its mark was raised at a TV provider link, as the TV Everywhere login's own reading of a
 * mark has it, its listed channel is a channel website and a TV provider is among the services the running list enables. The link turns nothing on, because an
 * automatic login or a TV Everywhere login arms only at the subject's next needs-login mark and the note the opt-in needs stands beside the switch, so the person turns
 * it on there. A line carrying an ask carries no link, since nothing arms on such a mark, and neither does a line showing a stop, which shows only while its switch is
 * on. The badge menu's rows never carry it, the line's caller alone handing it to the row they share, and the list's observer re-renders the alert at a switch's
 * change, so a line loses its link the moment its switch turns on and regains it when the switch turns off.
 *
 * A line says the too-slow words for a service whose automatic login has met a login page too slow to load on enough tries in a row that
 * isAutomaticLoginTooSlow reads true, while its sign-in needs login with no ask and no stop and its automatic login is on: it needs you to log in, PrismCast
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

  // The service's own domain, the one the service list carries for it and the Services link draws its icon from, never a provider's login domain, though a
  // site's own domain is the one its flag is kept under; absent when the service list carries none, and the page then shows the name alone.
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

  // What the page that flagged the entry's sign-in or site asks a person for besides a login, present only when its needs-login state carries one.
  readonly ask?: ServiceAsk;

  // The tag of the Services tab row whose automatic login switch the subject could use, present only while that switch is off: direct, Channel Website's, for a
  // site whose mark a TV Everywhere login answers, and the record's own id for a sign-in record that has a switch. An entry carrying an ask never carries it.
  readonly setUpTag?: string;

  // Why the subject's linking through a TV provider could not finish, present only when its link entry ends in a stop and the switch its TV Everywhere login
  // reads is on, Channel Website's for a site and the record's own for a sign-in record, and for a site only while its mark records a TV provider link, as that
  // login reads the mark.
  readonly tvEverywhereLoginStop?: TvEverywhereLoginStop;
} & ({

  // Why the service's automatic login could not finish, present only when the record of the service's attempt ends in a stop and the service's automatic
  // login is on.
  readonly stop?: LoginAttemptStop;

  // The service tag, the id of the service's sign-in record, which the alert's buttons carry to the login and the dismissal.
  readonly tag: string;

  // Whether the service's automatic login has met a login page too slow to load on enough tries in a row for the line to say so, present only on a sign-in
  // needing login whose state carries no ask and whose attempt record no stop, while the service's automatic login is on.
  readonly tooSlow?: true;
} | {

  // The site's domain, the one its needs-login flag is kept under, which names it and draws its icon, and which its Log in opens and its Dismiss carries.
  readonly domain: string;
});

/**
 * The login alert as the page shows it: strings the server renders, the alert's each empty while the alert names no service, and the Services tab's login
 * buttons, which every view carries. The badge is text with no surrounding whitespace, so the element holding it is empty exactly when the badge is; the menu,
 * the lines and the buttons are HTML.
 */
export interface LoginAlertView {

  // The header badge's text: the count of services that need login, in words. The stylesheet draws the badge's dot, so the text carries no sign of its own.
  readonly badge: string;

  // The Overview's lines, one warning per service with its buttons: a Log in, and a Dismiss unless a sign-in record's entry carries a stop.
  readonly lines: string;

  // The badge menu's rows, one per service with the same buttons as its line.
  readonly menu: string;

  // Each service's login button for its Services tab row, keyed by the service's tag, which the page writes into the row's place in place of the one it holds.
  readonly serviceLogins: Readonly<Record<string, string>>;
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

// The reason a line gives for each stop of a TV Everywhere login, after the words saying PrismCast couldn't finish linking the subject to your TV provider automatically.
const TV_EVERYWHERE_LOGIN_STOP_REASONS: Readonly<Record<TvEverywhereLoginStop, string>> = {

  needsPerson: "Its page asked for something PrismCast can't complete on its own.",
  noAnswer: "It ran out of time before the link was confirmed.",
  noService: "None of the services you are logged in to could link it.",
  unrecognized: "Its page showed something PrismCast didn't recognize."
};

// The reason a line gives for a service whose automatic login has met a login page too slow to load on enough tries in a row, after the same words a stop's
// line opens with, saying the automatic login goes on trying.
const TOO_SLOW_REASON = "Its login page is too slow to load right now, and PrismCast will try again later.";

// What a line says PrismCast couldn't finish, around the subject's name, which stopLineWords escapes: an automatic login's login, stopped or too slow, and the
// linking of the subject through its TV provider.
const loginStopSentence = (name: string): string => "PrismCast couldn't finish logging in to " + name + " automatically.";
const linkStopSentence = (name: string): string => "PrismCast couldn't finish linking " + name + " to your TV provider automatically.";

// The words of a line's link to the switch its subject could use, in the form linksThroughTvProvider places for the switch: a service's, and Channel Website's
// and a record's that links through a TV provider.
const SET_UP_LABEL = "Set up automatic login";
const SET_UP_TV_EVERYWHERE_LABEL = "Set up automatic TV Everywhere login";

/* The view the open pages hold, which a refresh compares against. Installing the bridge seeds it with the current render, the view a page that connects receives
 * in its snapshot, so the first refresh after boot sends nothing those pages already hold, and each view a refresh emits replaces it. A connecting page's
 * snapshot is itself a refresh, sending the page the view it leaves here, so the page and this view agree. A verified sign-in lapses as the health store reads
 * it, with no event of its own, so the lapse reaches this view at the next refresh, a health event's or a connecting page's snapshot among them, which sends it
 * to the pages already open, and the view a login's verified mark renders after the lapse then differs from this one and reaches every page. A restart starts
 * without it, each page that reconnects taking a fresh snapshot as well, and the bridge's unsubscribe leaves it for the next install to seed.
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

  return (tag) => byTag.get(tag) ?? { name: getSignInName(tag) };
}

/**
 * Reads the stop a subject's TV Everywhere login ended in, for its entry to carry while the switch that login reads is on, so turning the switch off takes the
 * words about its last linking off the line. An unfinished end is no stop: the TV Everywhere login it records is still running, ended where the shutdown, a failed
 * page or a give-way ended it, or waits on the guide read that answers whether a sign-in record's link took. A site's entry carries it only while the site's mark
 * records a TV provider link, as the TV Everywhere login reads the mark, which collectLoginAlerts reads for it.
 * @param subject - The subject, a site or a sign-in record.
 * @param tag - The tag of the switch the subject's TV Everywhere login reads: direct, Channel Website's, for a site, and the record's own id for a sign-in record.
 * @returns The stop to spread into the entry, or null when none shows.
 */
function tvEverywhereLoginStopOf(subject: SignInSubject, tag: string): Nullable<{ tvEverywhereLoginStop: TvEverywhereLoginStop }> {

  const end = getLinkEntry(subject)?.end;

  return ((end !== undefined) && (end !== "unfinished") && isAutomaticLoginInEffect(tag)) ? { tvEverywhereLoginStop: end } : null;
}

/**
 * Collects the services the login alert names: every sign-in record, a provider's or a row's, whose state the health store reads as needing login and whose
 * service the running list enables, keyed and named by the record's id and shown as readServiceDisplays shows it, with its state's ask, and the stop its
 * automatic login attempt's record ends in while the service's automatic login is on, or with neither, the too-slow mark while that login is on and
 * isAutomaticLoginTooSlow reads true; every such record holding no state whose attempt's record ends in a stop, while its automatic login is on, with that
 * stop; and every site needing login that a channel lists a source of under an enabled tag, a site named by the name the service list gives its domain,
 * drawn by its domain and the icon its site's row declares, and carrying its state's ask. A record's row shows while the list enables its tag, so with no list
 * saved a flagged record shows whether or not a channel lists its service. A verified entry hides a stop, and a site never carries an automatic login's stop or
 * the mark, since automatic login runs for a sign-in record's service alone. Each record's entry and each site's also carries the stop its TV Everywhere login ended
 * in while the switch that login reads is on, a site's only while its mark records a TV provider link, as that login reads the mark, and a record holding no state is
 * walked for that stop as it is for its automatic login's, each record once, while a site holding no state is never named. An entry carrying no ask names the
 * switch its subject could use while that switch is off: a record's own where offersAutomaticLogin answers for it, and Channel Website's for a site whose mark
 * needsLink reads as one a TV Everywhere login answers and whose listed channel is a channel website. A switch that signs in through a TV provider, Channel
 * Website's or a record's such as Fox One's, is named only while a TV provider among the services the running list enables could link the subject, logged in at
 * the moment or not, which the collect reads once.
 * @returns The services, sorted by name, and empty when no subject needs login and no stop stands on a record holding no state.
 */
export function collectLoginAlerts(): LoginAlertEntry[] {

  const flagged = getSubjectsNeedingLogin();
  const stoppedIds = new Set([ ...getSignInsWithStoppedLoginAttempts(), ...getSubjectsWithTvEverywhereLoginStops().flatMap((subject) => (subject.kind === "signIn") ?
    [subject.id] : []) ]);
  const stopped = Array.from(stoppedIds, (id): SignInSubject => ({ id, kind: "signIn" })).filter((subject) => getSignInState(subject) === null);

  // Every health event reaches here, and almost always no subject needs login and no stop stands on a record holding no state, so the service list is read only
  // when a subject needs login or such a stop stands, and then once for the collect.
  if((flagged.length === 0) && (stopped.length === 0)) {

    return [];
  }

  const serviceOf = readServiceDisplays();
  const entries: LoginAlertEntry[] = [];

  // Whether a TV provider is among the services the running list enables, which every line linking to a switch that signs in through a TV provider reads: such a
  // switch's TV Everywhere login finds a candidate once one is logged in, rather than dropping with no stop and leaving the line with neither a link nor a reason.
  const hasEnabledTvProvider = TV_PROVIDERS.some(({ id }) => isServiceTagEnabled(id));

  let listed: Nullable<ListedSubjectChannels> = null;

  for(const subject of [ ...flagged, ...stopped ]) {

    // The subject's state says whether its page asked for a login or for something else a person has to give. A record holding no state is walked for its stop
    // alone.
    const entry = getSignInState(subject);
    const ask = entry?.ask;
    const asked = (ask === undefined) ? {} : { ask };

    // A site, a subject no sign-in record holds, the alert names only while it needs login and a channel could tune a source of it, so a site whose channels are
    // gone, edited off it or on a service the user turned off leaves the alert. The channel listing is read only when such a site needs login, and then once.
    if(subject.kind === "site") {

      listed ??= readListedSubjectChannels();

      const channel = listed.sites.get(subject.domain);

      // A site's TV Everywhere login reads Channel Website's switch, whose tag is direct.
      if(channel !== undefined) {

        const page = "https://" + subject.domain + "/";

        // The site's mark, read once through the TV Everywhere login's own rule: whether it is a mark that login answers, raised at the site's TV provider link.
        // The line shows the stop of the site's last TV Everywhere login only for such a mark, so a site marked since at its own account's sign-in reads a login's
        // words over an old stop.
        const linkMark = needsLink(subject);

        // The line links to Channel Website's switch only where turning it on lets a TV Everywhere login run for this site: its mark is the kind that login
        // answers, its listed channel is a channel website, as the login's fire reads them, and a TV provider is among the enabled services.
        const setUp = (linkMark && (channel !== null) && isChannelWebsite(channel) && hasEnabledTvProvider && !isAutomaticLoginInEffect(CHANNEL_WEBSITE_TAG)) ?
          { setUpTag: CHANNEL_WEBSITE_TAG } : null;

        entries.push({ ...asked, ...(linkMark ? tvEverywhereLoginStopOf(subject, CHANNEL_WEBSITE_TAG) : null), ...setUp, domain: subject.domain,
          iconUrl: resolveSiteIcon(page), name: getServiceDisplayName(page) });
      }

      continue;
    }

    const signIn = getSignIn(subject.id);

    if(!signIn) {

      continue;
    }

    // The record of an automatic login attempt on the sign-in, whether that attempt stopped short of a login. A stop shows only while the service's automatic
    // login is on, so turning the setting off takes the words about its last attempt off the line, and takes a row the stop alone holds off the alert.
    const end = getLoginAttemptEnd(signIn);
    const stop = isLoginAttemptStop(end) ? end : undefined;
    const shownStop = ((stop !== undefined) && isAutomaticLoginInEffect(signIn.id)) ? { stop } : null;

    // A record's TV Everywhere login reads the record's own switch, so its stop shows and leaves with the same setting.
    const shownTvEverywhereLoginStop = tvEverywhereLoginStopOf(subject, signIn.id);

    if(!isServiceTagEnabled(signIn.id) || ((entry === null) && (shownStop === null) && (shownTvEverywhereLoginStop === null))) {

      continue;
    }

    // A flag with no ask and no stop shown carries the too-slow mark while the service's automatic login is on and has met a login page too slow to load on
    // enough tries in a row. A record holding no state is walked for its stop alone, so a dismissal takes the too-slow row with its flag.
    const tooSlow = ((ask === undefined) && (shownStop === null) && isAutomaticLoginInEffect(signIn.id) &&
      isAutomaticLoginTooSlow(signIn)) ? { tooSlow: true } as const : null;

    // The line links to the record's own switch while it is off, a record declaring a route and Fox One's alike, a switch that signs in through a TV provider
    // only while a TV provider is among the enabled services, as a site's link reads it. A mark carrying an ask arms neither an automatic login nor a TV
    // Everywhere login, and a stop shows only while the switch is on, so no such line carries the link.
    const setUp = ((ask === undefined) && offersAutomaticLogin(signIn.id) && !isAutomaticLoginInEffect(signIn.id) &&
      (hasEnabledTvProvider || !linksThroughTvProvider(signIn.id))) ? { setUpTag: signIn.id } : null;

    // The entry takes the service's own domain and icon from the lookup by its tag, the record's id, rather than any login domain of its sign-in, so the alert
    // draws the icon the Services link draws for the service, a row's the one its site row declares.
    entries.push({ ...serviceOf(signIn.id), ...asked, ...shownStop, ...shownTvEverywhereLoginStop, ...tooSlow, ...setUp, tag: signIn.id });
  }

  return entries.sort((left, right) => left.name.localeCompare(right.name));
}

/**
 * Renders a service's buttons: a Log in, and a Dismiss unless a sign-in record's entry carries a stop, which a dismissal never lifts. A sign-in record's carry
 * its service tag, whose page the server chooses for the login and whose state the dismissal clears by the record's id; a site's Log in opens the site's home
 * page through the source login action, as a login panel's row for a site's source does, and its Dismiss carries the site's domain.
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

  // A dismissal never lifts a stop, which only a confirmed login check or a verified mark does, so a record's row showing a stopped automatic login or TV
  // Everywhere login offers Log in alone. The row reads the stops its entry carries, which collectLoginAlerts sets only while the record's automatic login is on, so a
  // stopped record with the setting off keeps its Dismiss. A site's row keeps its Dismiss whatever stop it shows: it stands only while the site needs login, and the
  // dismissal clears that flag and leaves the stop.
  const offersDismiss = !("tag" in entry) || ((entry.stop === undefined) && (entry.tvEverywhereLoginStop === undefined));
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
 * @param options.link - The markup between the words and the buttons: an Overview line's link to the switch its subject could use, and empty for a menu row.
 * @param options.words - The markup that follows the service's name.
 * @returns The row's HTML.
 */
function renderServiceRow({ closesDropdown, entry, link, words }: { closesDropdown: boolean; entry: LoginAlertEntry; link: string; words: string }): string {

  const { domain, iconUrl, name } = entry;

  return "<div class=\"login-alert-row\"><span class=\"login-alert-service\">" + serviceDisplaySpan(name, domain, iconUrl, true) + "</span>" + words + link +
    renderServiceButtons({ closesDropdown, entry }) + "</div>";
}

/**
 * Renders an Overview line's link to the automatic login switch its subject could use: an anchor to the switch's row on the Services tab, its words in the form
 * linksThroughTvProvider places for the switch. The tag is escaped for the attribute and never URI-encoded, because every tag a switch serves, direct or a sign-in
 * record's id, is lowercase letters an address carries as written, so the tab script reads the row as the tag reads.
 * @param entry - The subject.
 * @returns The link's HTML, or an empty string when the entry names no switch.
 */
function setUpLinkOf({ setUpTag }: LoginAlertEntry): string {

  if(setUpTag === undefined) {

    return "";
  }

  return "<a class=\"login-alert-setup\" href=\"#channels/services/" + escapeHtml(setUpTag) + "\">" +
    (linksThroughTvProvider(setUpTag) ? SET_UP_TV_EVERYWHERE_LABEL : SET_UP_LABEL) + "</a>";
}

/**
 * Renders the words an Overview line says for a subject whose automatic login or TV Everywhere login could not finish: the subject needs you to log in, what PrismCast
 * couldn't finish, and the reason, a stop's or the too-slow one. They open with the same space and span as a login's, and name the subject again inside the
 * sentence, escaped here, since the span that names it ahead of the words escapes only its own copy.
 * @param options - The words' options.
 * @param options.name - The subject's name.
 * @param options.reason - Why the automatic login or the TV Everywhere login could not finish: a stop's reason, or TOO_SLOW_REASON.
 * @param options.sentence - What PrismCast couldn't finish, around the name it is handed: loginStopSentence or linkStopSentence.
 * @returns The line's words.
 */
function stopLineWords({ name, reason, sentence }: { name: string; reason: string; sentence: (name: string) => string }): string {

  return " <span class=\"login-alert-words\">needs you to log in. " + sentence(escapeHtml(name)) + " " + reason + "</span>";
}

/**
 * Reads the words an Overview line says after a subject's name: the unfinished login's for an entry with an ask, an automatic login stop's for an entry with
 * one, a TV Everywhere login stop's for an entry with one, the too-slow line's for an entry with the too-slow mark, and a login's otherwise. Only a sign-in record's row
 * can carry an automatic login's stop or the mark, because automatic login runs for a sign-in record's service alone, and a record's automatic login stop shows
 * ahead of its TV Everywhere login's.
 * @param entry - The subject.
 * @returns The line's words.
 */
function lineWordsOf(entry: LoginAlertEntry): string {

  if(entry.ask !== undefined) {

    return ASK_LINE_WORDS;
  }

  if(("tag" in entry) && (entry.stop !== undefined)) {

    return stopLineWords({ name: entry.name, reason: STOP_REASONS[entry.stop], sentence: loginStopSentence });
  }

  if(entry.tvEverywhereLoginStop !== undefined) {

    return stopLineWords({ name: entry.name, reason: TV_EVERYWHERE_LOGIN_STOP_REASONS[entry.tvEverywhereLoginStop], sentence: linkStopSentence });
  }

  return (("tag" in entry) && (entry.tooSlow === true)) ? stopLineWords({ name: entry.name, reason: TOO_SLOW_REASON, sentence: loginStopSentence }) : LINE_WORDS;
}

/**
 * Renders the login alert's view for the services it names, each alert string empty when there are none, with every sign-in record's login button beside them.
 * @param entries - The services to name, in the order the alert shows them.
 * @returns The view.
 */
export function renderLoginAlert(entries: readonly LoginAlertEntry[]): LoginAlertView {

  // Every sign-in record's button, read from the registry rather than the channel listing, so a view rendered on each health event scans no channel. A service
  // with no sign-in record holds a blank that never changes, so the view carries none, and the page leaves that place as the panel drew it.
  const serviceLogins = Object.fromEntries(SIGN_INS.map(({ id }) => [ id, renderServiceLoginButton(id) ]));

  if(entries.length === 0) {

    return { badge: "", lines: "", menu: "", serviceLogins };
  }

  const count = entries.length;
  const badge = String(count) + ((count === 1) ? " service needs login" : " services need login");

  // An Overview line and a menu row are the same row. Only the line states the sentence, because the menu opens under a badge that already says it, and a
  // service whose page asks for something besides a login says its login is unfinished, and one whose automatic login stopped or met a login page too slow to
  // load says why. Only the line carries the link to a switch, which the Services tab opens beside the switch's note.
  const lines = entries.map((entry) => renderServiceRow({ closesDropdown: false, entry, link: setUpLinkOf(entry), words: lineWordsOf(entry) })).join("");
  const menu = entries.map((entry) => renderServiceRow({ closesDropdown: true, entry, link: "", words: "" })).join("");

  return { badge, lines, menu, serviceLogins };
}

/**
 * Renders a service's login button for a Services tab row, inside the place the page writes each new render into: the channel row's login icon, colored by the
 * service's login state, which starts the service's login as the login panel's row for the service does. It travels in the login alert's view because the view
 * is rendered again on every change to a login, so the button's color follows the login while the tab is open. It names the service by its sign-in record's
 * name, as the alert's own rows do, so the panel's render and the stream's are the same string. A service with no sign-in record has no login of its own,
 * Channel Website among them, whose sites log in through a TV provider, so its place holds the blank a channel row holds for an icon it omits, which keeps the
 * row's controls in their columns. The button's control mark lets the panel's placement give it back the focus it held.
 * @param tag - The service's tag.
 * @returns The place's HTML.
 */
export function renderServiceLoginButton(tag: string): string {

  const signIn = getSignIn(tag);
  const place = (content: string): string => "<span class=\"service-login-icon\" data-service-login=\"" + escapeHtml(tag) + "\">" + content + "</span>";

  if(!signIn) {

    return place("<span class=\"btn-icon-placeholder\"></span>");
  }

  const status = getSignInState({ id: signIn.id, kind: "signIn" })?.status ?? "notVerified";

  return place("<button" + serializeAttrs({ "aria-label": "Log in to " + signIn.name, "class": "btn-icon btn-icon-login" + loginStateClass(status),
    "data-click-action": ACTIONS.startServiceLogin, "data-service": tag, "data-service-control": "sign-in",
    title: "Log in to " + signIn.name + ". " + LOGIN_STATE_WORDS[status] + ".", type: "button" }) + ">" + ICON_LOGIN + "</button>");
}

/**
 * Renders the login alert and emits it on the status stream when it differs from the last view, so the open pages hear only a change.
 * @returns The view rendered, which the last view matches once the refresh returns.
 */
export function refreshLoginAlert(): LoginAlertView {

  const view = renderLoginAlert(collectLoginAlerts());

  if(lastView && isDeepStrictEqual(view, lastView)) {

    return view;
  }

  lastView = view;
  emitLoginAlert(view);

  return view;
}

/**
 * Installs the login alert's bridge: seeds the last view with the current render and refreshes the alert on every health event, each change to a sign-in
 * subject's state among them. Returns the unsubscribe so callers can tear down the subscription if needed (production never does - the bridge lives for the process
 * lifetime).
 * @returns The unsubscribe function from subscribeToHealth.
 */
export function installLoginAlertBridge(): () => void {

  lastView = renderLoginAlert(collectLoginAlerts());

  return subscribeToHealth(() => { refreshLoginAlert(); });
}

/**
 * Reads what the page that flagged a service's login asks a person for besides a login, from the state of the sign-in record whose id is the service, read as
 * every provider-keyed read of the flag reads it. A service no record holds reads as a login.
 * @param service - The service, the id of a sign-in record.
 * @returns The entry's ask, or undefined when the entry carries none or no sign-in record holds the service.
 */
function askOfService(service: string): ServiceAsk | undefined {

  const signIn = getSignIn(service);

  return signIn ? getSignInState({ id: signIn.id, kind: "signIn" })?.ask : undefined;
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

      // The check's own answer carries no ask, so the pop-up reads it from the state of the service's sign-in record, as the alert's line does.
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
