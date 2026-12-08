/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tvEverywhereLogin.ts: TV Everywhere login for PrismCast, linking a channel website or a sign-in record declaring its TV provider link through a TV provider
 * the person is logged in to.
 */

import { ARM_DELAY_MS, ATTEMPT_CAP_MS, ATTEMPT_DEADLINE_MS, PAGE_WAIT_MS, REARM_DELAY_MS } from "./automaticLogin/automaticLogin.ts";
import type { BackgroundPageDeps, BackgroundPageSession } from "./backgroundPage.ts";
import { CMP_REGISTRY, startOverlayHandling } from "../page/consent.ts";
import { CONTAINER_SEARCH_DEPTH, LOGIN_WATCH_HOLD_MS, LOGIN_WATCH_INTERVAL_MS, hostMatchesPattern, landedPageOf } from "../signIn/blockedPage.ts";
import type { Dialog, Page } from "puppeteer-core";
import { LOG, assertNever, evaluateWithAbort, extractDomain, formatDuration, formatError, getPackageVersion, isGracefulShutdown, isPageGone, runOutsideStreamContext,
  tellObserver, withEvaluateBound } from "../../utils/index.ts";
import type { Nullable, ServiceAsk, SignInSubject, TvProvider } from "../../types/index.ts";
import { SIGN_IN_PAGE_RULE, askOf, readSignInOnce, recordSignInVerdict } from "../signIn/signInState.ts";
import type { SignInPageRule, SignInWatchAnswer } from "../signIn/signInState.ts";
import { TV_PROVIDERS, getSignIn, getSignInName } from "../../providers/registry.ts";
import { clearTvEverywhereLoginNotes, endTvEverywhereLogin, getLinkEntry, getSignInState, getSubjectsNeedingLogin, getSubjectsWithTvEverywhereLoginEnds,
  liftTvEverywhereLoginEndForRetry, noteTvEverywhereLoginProvider, recordTvEverywhereLoginStart } from "../../config/services/health/signInHealth.ts";
import { createDiscoveryPage, syncWindowVisibility } from "../window/sharedWindow.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected } from "../chrome/browserAccess.ts";
import { getProfilePicker, getServiceDisplayName, getServiceOrder, getSiteAskPages, isAutomaticLoginInEffect, isChannelWebsite,
  resolveSignInSubject } from "../../config/services/services.ts";
import { isBackgroundPageHeld, withBackgroundPage } from "./backgroundPage.ts";
import { isDomainStreaming, isSignInInUse } from "../tuning/channelSelection.ts";
import { registerManagedPage, unregisterManagedPage } from "../window/managedPages.ts";
import { CHANNEL_WEBSITE_TAG } from "../../config/services/services.shared.ts";
import type { EndedLoginSession } from "../window/loginMode.ts";
import type { HealthEvent } from "../../config/services/health/healthFile.ts";
import type { LinkWatch } from "../signIn/linkReading.ts";
import type { TvEverywhereLoginRetry } from "../../config/services/health/signInHealth.ts";
import type { TvEverywhereLoginStop } from "../../config/services/health/healthRecords.ts";
import { clickSelectorByCoordinate } from "../page/pointerClick.ts";
import { createSlotScheduler } from "./slotScheduler.ts";
import { emulateLayoutSurface } from "../window/surfaceEmulation.ts";
import { getAllStreams } from "../../streaming/registry.ts";
import { isHealthStateLoaded } from "../../config/services/health/healthFile.ts";
import { isLoginOnScreen } from "../window/loginMode.ts";
import { loadDocument } from "../page/navigation.ts";
import { readListedSubjectChannels } from "../../config/channels/userChannels.ts";
import { requestServiceReads } from "./precaching.ts";
import { resolveLoginPage } from "../../config/profiles/profiles.ts";
import { sameSignInSubject } from "../../types/index.ts";
import { subscribeToHealth } from "../../config/services/health/health.ts";
import { systemClock } from "homebridge-plugin-utils";
import { watchLinkAnswers } from "../signIn/linkReading.ts";

/* A channel website whose TV provider link lapsed, or was never made, gets an attempt at linking while Channel Website's automatic TV Everywhere
 * login is on, and another each time the walk of the retries below finds the last one's end due: a page of the site opened in the background
 * through the shared page helper, its TV provider link control clicked and one of the person's logged-in TV providers chosen in
 * its picker, so the site links through a provider the person already holds a login to. No password is sent, and the one text is the provider's name: the
 * only acts are the link control's click, one click on a terms prompt the rule below recognizes over the link control and one over the provider's tile, the
 * click on a picker's search box and the provider's name typed into it where the picker shows no tile of the provider, the provider's tile, or the Yes of a
 * site's question over it asking whether the provider tried is the person's TV provider, and that question's No where it names another provider, and on
 * Google's pages the one account its chooser shows and the Continue of its consent page where that page shows nothing to fill in or choose, each at most
 * once per provider tried. A TV Everywhere login stops, and the login alert asks for the person, wherever the page shows anything else, save that anything else over
 * the link control or the provider's tile, a second terms prompt over the link control aside, is first waited out through that control's wait, PAGE_WAIT_MS for the
 * link control, and stops it only where it still stands at the wait's lapse. A sign-in record declaring its start page's TV provider link is linked the same
 * way from that start page while its own switch is on, by the kind it declares: a link control found by the text the record declares and clicked, or
 * a start page that is the picker itself, the picker waited for where a link control is clicked. Since a record's page reads alike linked and unlinked, a try's
 * limit with no confirmed reading asks for the record's guide read to confirm the link, save on a start page that is the picker itself with another provider
 * still to try: there the try ends unanswered, nothing noted of its provider, and the next provider follows, since the tab loads the page again between tries
 * and the next try reads the site's own answer before it looks for a tile. Wherever this module reads a subject's switch, the request's arm, the fire's
 * switch gate and the give-way among them, it reads isAutomaticLoginInEffect for the switch's tag, the switch on and the service list enabling the service:
 * Channel Website's tag is always enabled, and a sign-in record a saved list leaves out reads as one whose switch is off, its saved switch acting again once
 * the service is enabled.
 *
 * Each subject has one slot, held under the holder its page is held under, a site's domain or a sign-in record's id, and written only through the module's slot
 * scheduler: armed with the timer of its TV Everywhere login, or running. How each lifecycle event moves the state this module keeps:
 *
 * - A needs-login mark carrying no ask reaches the trigger, a site's only where its state carries the TV provider link kind and a sign-in record's only where
 *   the record declares its TV provider link, and arms the subject's slot ARM_DELAY_MS out while its switch is on and no slot stands, so a repeat mark arms nothing
 *   more. A TV provider's verified event asks the same for every subject still marked as needing its link, so a subject whose fire found no TV provider logged
 *   in, or whose mark stood across a restart or a relaunch, arms once a provider reads logged in again. A site marked at its own account's sign-in, a plain
 *   YouTube channel's among them, carries no kind and arms nothing. The trigger's handler runs as no stream's work: a link wall's mark is raised inside the
 *   failed tune's stream context, and the slot's timer, its fire and the TV Everywhere login so carry no stream's ID and outlive that stream's end.
 * - A fire reads its gates in a fixed order, synchronously, with no await before the helper acquires the browser: a shutdown, no browser, the switch off, a
 *   site no channel lists as a channel website or a sign-in record PrismCast does not count as in use, a health store that could not read health.json, a
 *   subject not marked as needing its link, its link entry's end standing, until a confirmed reading, the person's login or its retry lifts it, no logged-in TV
 *   provider to try and a login on screen each drop the slot; an impaired browser, a stream on the subject's domain, another page held under its holder and
 *   another TV Everywhere login running each re-arm it REARM_DELAY_MS out, so one runs at a time.
 * - A running TV Everywhere login loads its page, a site's listed channel or a sign-in record's start page, with its network watch and its window handler on, waits
 *   PAGE_WAIT_MS for the page's way in, its link control or, on a start page that is the picker itself, the picker, ends at once on a subject that reads
 *   linked, and otherwise writes its start before the first click, so a crash, a relaunch or a restart never repeats one that clicked until its retry falls
 *   due. The start and every stop are stamped on the dependencies' clock, the one the walk of the retries reads.
 *   Each try is one TV provider's turn, held to ATTEMPT_DEADLINE_MS, and the whole TV Everywhere login to ATTEMPT_CAP_MS. A confirmed reading since a tile's
 *   click holds the page, reading no page and taking no act, until an answer shows the site itself using the link or LINK_HOLD_MS passes, since Adobe's
 *   profiles answer, its classic session answer and the Warner Bros. Discovery platform's user answer say only that the provider's login took and the site
 *   records its link with its own calls after it; the TV Everywhere login then notes the provider the link came through and marks the site verified, which
 *   lifts the start. A provider that does not link is noted refused and the next follows; a provider's login page, a page off the site's own domains showing a
 *   password or email field after the tile's click or a page on the provider's login host standing with no field, ends the try, asks for that provider's guide
 *   read, and the next follows. A password or email field anywhere else, an ask page the site declares, a page dialog, a second terms prompt over the link
 *   control, a link control or a provider's tile that shows and takes no click by its wait's lapse, covered or not, and a picker that has not shown by its
 *   wait's lapse stop the TV Everywhere login, its end written and the stop observer told;
 *   the providers running out stop it too, needing a person where a try reached a provider's login page, and so does its time running out with no reading
 *   confirming the link, at the cap or at a channel website's try's limit, as having no answer. The cap reads the network watch first, so an answer its last
 *   turn brought ends the TV Everywhere login linked.
 *   Between tries the tab loads the page again, and the next try begins only once that load has settled, since until its navigation commits the tab still shows the
 *   document the last try left, a provider's login page that drew its field after its try ended among them. That wait reads no page, only the load's settle and the
 *   network watch, whose confirmed answer ends the TV Everywhere login linked, and a load that fails ends it as a failed page call does, its start standing.
 *   On a start page that is the picker itself, each try opens with the standing link's wait for the picker where a control page's try clicks its link control,
 *   so a returned page that draws no picker, as a linked one does, ends the TV Everywhere login linked through the last tile's provider on the network watch's
 *   confirmed answer, and stops it at the wait's lapse with none. A try there that runs to its limit unanswered while another provider follows notes
 *   nothing of its provider, since that opening read answers for it, and the next provider follows.
 * - The switch turned off, a login on screen and, past the first try's limit, an impaired browser are read before every click, again once its settle has
 *   passed, and at every turn of every wait, and so is the site's own state: a site that reads verified ends the TV Everywhere login there. Each ends it with no
 *   end written and every window closed, the start standing where it was written, as the shutdown's stop and a relaunch killing the page do. During a linked
 *   page's hold, a give-way, the site reading verified, the cap, a page dialog and the page gone, as a relaunch leaves it, each end the hold with the link
 *   standing, and the shutdown's stop ends the TV Everywhere login with nothing noted. A stream starting on the site during a TV Everywhere login leaves it
 *   running beside the stream.
 * - A provider's guide read the TV Everywhere login asked for leaves a pending note in memory: the provider's next verified event naming no source, the mark a guide read
 *   makes, notes the provider as needing a person for the subject, since its login page asked for more while its login stood. Its next needs-login event, the
 *   close of a person's login window of the provider or of the subject, and the subject's next TV Everywhere login starting each drop the note, and a restart loses it.
 * - A sign-in record's guide read a try's limit asked for leaves a pending note on the record in memory: the record's next verified event notes that try's
 *   provider as the one it linked through, its end lifted by the verified mark itself, and its next needs-login event, the mark that arms its next TV
 *   Everywhere login, says the link did not take, writing the stop noAnswer, logged and told as every stop is, before that login can start. The close of a
 *   person's login window of the record drops the note with nothing written, and a restart loses it, its unfinished end standing until a verified mark or its
 *   retry lifts it.
 * - A person's login window of a subject closing clears that subject's refused and needs-person lists, so the next TV Everywhere login tries every
 *   logged-in provider again.
 * - The browser's quiet tick walks the retries: a subject whose link entry holds an end, a stop or an unfinished start, whose slot stands neither armed nor
 *   running and whose arm the request's own predicate allows, falls due at once when the PrismCast version that wrote its end differs from the running one or
 *   its end's instant stands ahead of the clock, as a clock moved back leaves it, and otherwise once the clock reads the end's instant plus the wait
 *   RETRY_DELAYS_MS gives the retries made since its schedule began. A due subject has its end lifted for the retry, its refused and needs-person lists with
 *   it, and its slot armed ARM_DELAY_MS out, and a walk that lifted any end tells the stop observer once, so the login alert drops the stop's words. A
 *   confirmed link and the person's own login reset the schedule, and a version's retry restarts its count. The walk runs only from the quiet tick, so no retry
 *   competes with a stream.
 * - A graceful shutdown is read on every fire and for every subject a walk of the retries reads, and the exit sequence's stop disposes every timer, aborts a
 *   running TV Everywhere login through the one stop controller, which closes its page, and drops every pending note. A restart discards the slots and the
 *   notes; the link entry's end and its retry schedule stand in health.json, so the walk of the retries reads them on its next quiet tick as before the
 *   restart, and after an update retries every end at once.
 *
 * A site mark's TV provider link kind and the link entry live in health.json, written by their own verbs; the page's network watch, its overlay poll in the TV Everywhere
 * login phase and its windows live and die with the page. A window the tab or any window it followed opens while the walk is walking is followed and closed
 * before the next try begins or at the walk's end, so a linked try's windows stand through the page's hold, and one that arrives between tries, a linked page's
 * hold among them, or once the run has ended is closed at once, since nothing else closes a page PrismCast did not open. The overlay poll clicks only while the
 * run does not give way, the walk has not ended and the tab stands on the subject's own domain or the one the standing link found the page's way in on. Every
 * timer runs on the clock the dependencies carry.
 */

// How long the provider's tile is waited for once its name is typed into a picker's search box.
const SEARCH_TILE_WAIT_MS = 10000;

// How long, at most, a TV Everywhere login that linked through a tile it clicked holds its page for an answer showing the site itself using the link, counted
// from the hold's start.
const LINK_HOLD_MS = 10000;

/* The wait before a TV Everywhere login's retry falls due, counted from the instant its end was written and indexed by the retries made since its schedule began,
 * the last entry holding for every retry past the table's end. The waits grow, so a fresh stop is tried again soon while a subject whose links keep stopping is
 * tried less often, and the last entry bounds how often a subject that cannot link clicks through its providers.
 */
const RETRY_DELAYS_MS = [ 60 * 60 * 1000, 6 * 60 * 60 * 1000, 24 * 60 * 60 * 1000 ] as const;

// What a tile wait's lapse names as standing in the way of a tile its last read showed, by what covered the tile: a terms prompt there is one the try could not
// agree to, or one shown again after its agree, and a provider confirmation is one whose Yes or No took no click, or one naming another provider shown again
// after its No, so each reads as anything else does.
const TILE_LAPSE_EVIDENCE: Readonly<Record<TvEverywhereLoginCover, string>> = {

  agree: "something it does not recognize over the TV provider's tile",
  banner: "a cookie banner that stayed over the TV provider's tile",
  clear: "a TV provider's tile that took no click",
  confirm: "something it does not recognize over the TV provider's tile",
  decline: "something it does not recognize over the TV provider's tile",
  other: "something it does not recognize over the TV provider's tile"
};

// The word a path of Google's account chooser holds, and the words a path of its consent page holds, each read on a login host the provider declares.
const GOOGLE_CHOOSER_PATH = "accountchooser";
const GOOGLE_CONSENT_PATH = [ "oauth", "consent" ];

// How many levels above the Continue control of Google's consent page its Cancel control may first stand within, the most every walk read.
const CONSENT_CANCEL_LEVELS = 4;

/**
 * The tag selector each click resolves a control by: the attribute value readTvEverywhereLoginPage sets on the link control, the agree control of a terms prompt covering
 * the link control or the provider's tile, the Yes or the No of a provider confirmation covering the tile, a picker's search box, the chosen TV provider's tile,
 * the one account entry of Google's chooser and the Continue control of Google's consent page, which the read writes from literals of its own because a page
 * function references nothing outside itself.
 */
export const TV_EVERYWHERE_LOGIN_TAG_SELECTORS: Readonly<Record<"account" | "agree" | "confirm" | "continue" | "control" | "decline" | "search" | "tile", string>> = {

  account: "[data-prismcast-tv-everywhere-login=\"account\"]",
  agree: "[data-prismcast-tv-everywhere-login=\"agree\"]",
  confirm: "[data-prismcast-tv-everywhere-login=\"confirm\"]",
  continue: "[data-prismcast-tv-everywhere-login=\"continue\"]",
  control: "[data-prismcast-tv-everywhere-login=\"control\"]",
  decline: "[data-prismcast-tv-everywhere-login=\"decline\"]",
  search: "[data-prismcast-tv-everywhere-login=\"search\"]",
  tile: "[data-prismcast-tv-everywhere-login=\"tile\"]"
};

/**
 * What covers the link control or the provider's tile at its center once it is scrolled into view: nothing, a terms prompt whose one agree control the read
 * tagged, a cookie banner of a vendor the overlay poll rejects, or anything else. Over the tile alone, a provider confirmation, a site's question asking
 * whether the provider it names is the person's TV provider, reads confirm, its Yes tagged, where it names the provider whose tile the read looks for, and
 * decline, its No tagged, where it names another provider.
 */
export type TvEverywhereLoginCover = "agree" | "banner" | "clear" | "confirm" | "decline" | "other";

/**
 * What a read does for a picker's search box. Field: where the picker shows no tile of the provider, the read finds the search box outward from the element every
 * counted tile shares, and tags the box and the level it found the box at as the search's scope. Focus: the read answers whether the page's focus rests on the
 * box the last field read tagged. Scoped: once the provider's name is typed, a label counts as a tile by sitting inside the search's scope the last field read
 * tagged.
 */
export type TvEverywhereLoginSearchRead = "field" | "focus" | "scoped";

/**
 * What a read looks for on one of Google's pages: the one account entry its account chooser shows, or the Continue control of its consent page, beside its
 * Cancel control within the levels given, on a page showing nothing to fill in or choose.
 */
export type TvEverywhereLoginGoogleRead = { readonly act: "account" } | { readonly act: "continue"; readonly levels: number };

/**
 * What readTvEverywhereLoginPage is handed, all plain data, since it crosses the page.evaluate boundary.
 */
export interface TvEverywhereLoginReadOptions {

  // The selector of the agree control a terms prompt shows that the sign-in record being linked declares, or null for a read of a site's page, of a record
  // declaring none, or of a window. A prompt holding exactly one shown match over the link control or the provider's tile has that match tagged agree.
  readonly agree: Nullable<string>;

  // The rule whose provider-out words find the link control, or null for a read that looks for none, as a window's and every read of a start page that is the
  // picker itself, which shows no link control.
  readonly control: Nullable<SignInPageRule>;

  // How many levels above a tile's label the read looks for another provider's label, the classifier's container bound, and how many levels above the element
  // every counted tile shares the read looks for a picker's search box.
  readonly depth: number;

  // What the read looks for on one of Google's pages, or null for a read of any other page. See TvEverywhereLoginGoogleRead.
  readonly google: Nullable<TvEverywhereLoginGoogleRead>;

  // Whether the read answers if the page shows a TV provider picker, a label counted as a tile, which the wait for a start page that is the picker itself asks.
  readonly picker: boolean;

  // Every TV provider's names, one list per provider, by which a label names a provider.
  readonly providers: readonly (readonly string[])[];

  // What the read does for a picker's search box, or null for a read that does nothing for one. See TvEverywhereLoginSearchRead.
  readonly search: Nullable<TvEverywhereLoginSearchRead>;

  // The names of the TV provider whose tile the read looks for, in the order the pick tries them, or null for a read that looks for none.
  readonly tile: Nullable<readonly string[]>;

  // The cookie banner vendors the overlay poll recognizes: a banner one of them detects over the link control or the provider's tile waits for the poll's
  // reject, and the generic terms rule agrees to no prompt one of them matches.
  readonly vendors: readonly { readonly detect: string; readonly reject: string }[];
}

/**
 * What one read of a TV Everywhere login's page answers, booleans and the covers alone, so no text leaves the page.
 */
export interface TvEverywhereLoginPageReading {

  // What covers the link control the read tagged, or null when it found none.
  readonly control: Nullable<TvEverywhereLoginCover>;

  // Whether a password or email field shows.
  readonly field: boolean;

  // Whether the page's focus rests on the search box the last field read tagged, which a focus read alone answers.
  readonly focused: boolean;

  // Whether the read tagged the control of the act it looked for on one of Google's pages.
  readonly google: boolean;

  // Whether a label counts as a tile, which a picker read alone answers.
  readonly picker: boolean;

  // Whether the read tagged a picker's search box, which a field read alone answers.
  readonly searchBox: boolean;

  // What covers the TV provider's tile the read tagged, or null when it found none.
  readonly tile: Nullable<TvEverywhereLoginCover>;
}

/* TvEverywhereLoginDeps is the surface a TV Everywhere login composes on: the shared page helper's own members, the clock among them, every gate a fire reads, the start
 * verb, which a row answers to stand in for a write that did not land, the page's load, the single sign-in read, the click, the guide read a provider's login page
 * asks for, and the running PrismCast version the walk of the retries compares each end's against, which a row stands in to read an end as another version's.
 * The health store's other verbs and readers, the service list and the provider table are read directly, since a row drives them as production does.
 */
export interface TvEverywhereLoginDeps extends BackgroundPageDeps {

  readonly clickSelectorByCoordinate: typeof clickSelectorByCoordinate;
  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getPackageVersion: typeof getPackageVersion;
  readonly isAutomaticLoginInEffect: typeof isAutomaticLoginInEffect;
  readonly isBackgroundPageHeld: typeof isBackgroundPageHeld;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly isHealthStateLoaded: typeof isHealthStateLoaded;
  readonly isLoginOnScreen: typeof isLoginOnScreen;
  readonly loadDocument: typeof loadDocument;
  readonly readListedSubjectChannels: typeof readListedSubjectChannels;
  readonly readSignInOnce: typeof readSignInOnce;
  readonly recordTvEverywhereLoginStart: typeof recordTvEverywhereLoginStart;
  readonly requestServiceReads: (slugs: ReadonlySet<string>) => void;
}

export const defaultTvEverywhereLoginDeps: TvEverywhereLoginDeps = {

  clickSelectorByCoordinate,
  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getPackageVersion,
  isAutomaticLoginInEffect,
  isBackgroundPageHeld,
  isBrowserConnected,
  isGracefulShutdown,
  isHealthStateLoaded,
  isLoginOnScreen,
  loadDocument,
  readListedSubjectChannels,
  readSignInOnce,
  recordTvEverywhereLoginStart,
  registerManagedPage,
  requestServiceReads: (slugs): void => {

    requestServiceReads(slugs);
  },
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};

// A slot's state: the timer of its TV Everywhere login, or the one in progress, which is the one-at-a-time marker the fire's last gate reads.
type TvEverywhereLoginSlot = { readonly kind: "armed"; readonly timer: Disposable } | { readonly kind: "running" };

// Every subject's slot, by the holder its page is held under, a site's domain or a sign-in record's id, and the stop controller every TV Everywhere login carries as
// the page helper's abort signal and its waits' signal, each held by the module's slot scheduler, the slots' only writer.
const scheduler = createSlotScheduler<TvEverywhereLoginSlot>((slot: TvEverywhereLoginSlot): Disposable | undefined => (slot.kind === "armed") ? slot.timer : undefined);

/* A note a TV Everywhere login left waiting on a sign-in record's next event, with the TV provider it names and the subject that login was for. A login page's
 * note waits on the provider whose guide read was asked for at its login page, and the provider's next verified event naming no source notes it as needing a person.
 * A link check's note waits on the sign-in record being linked, whose guide read a try's limit asked for: the record's next verified event notes the try's
 * provider as the one it linked through, and its next needs-login event writes the stop noAnswer for the record.
 */
type PendingNote = { readonly kind: "loginPage"; readonly provider: string; readonly subject: SignInSubject } |
  { readonly kind: "linkCheck"; readonly provider: string; readonly subject: SignInRecordSubject };

// A sign-in record as a subject.
type SignInRecordSubject = Extract<SignInSubject, { kind: "signIn" }>;

// The pending notes, each kind, provider and subject once.
let pendingNotes: readonly PendingNote[] = [];

// The stop observer injected by the composition root (app.ts) through setTvEverywhereLoginStopObserver(), so this module stays free of the page that shows a stop. Null
// until wired.
let stopObserver: Nullable<() => void> = null;

/**
 * How a TV Everywhere login ended. Aborted: the stop ended it. Failed: its page or a call on it rejected, as a relaunch killing the page makes it. GaveWay: the switch
 * turned off, a login on screen or an impaired browser ended it. Linked: the subject reads linked, through the provider it names or with none tried. Stopped: it met a
 * page it cannot finish or ran out of time with no reading confirming the link, on the evidence it carries and with what a declared ask page asks for.
 * Unfinished: a sign-in record's try on a control page, or the last provider's on a page that is the picker itself, ran to its limit with no confirmed
 * reading of the link, naming the provider whose link the record's guide read is asked to confirm.
 * Unstarted: health.json did not take its start, so nothing was clicked. Verified: the subject read verified by another reading while it ran.
 */
type TvEverywhereLoginOutcome = { readonly kind: "aborted" } | { readonly error: unknown; readonly kind: "failed" } |
  { readonly kind: "gaveWay"; readonly reason: string } | { readonly by: Nullable<string>; readonly kind: "linked" } |
  { readonly ask?: ServiceAsk; readonly evidence: string; readonly kind: "stopped"; readonly stop: TvEverywhereLoginStop } |
  { readonly kind: "unfinished"; readonly linkCheck: TvProvider; readonly reason: string } | { readonly kind: "unstarted" } | { readonly kind: "verified" };

// How a try ended short of the TV Everywhere login's end: at a provider's login page, whose guide read was asked for; refused, on the evidence it carries; or
// unanswered at its limit, where the next try reads the site's own answer and nothing is noted of the provider.
type TryEnd = { readonly kind: "loginPage" } | { readonly kind: "refused"; readonly why: string } | { readonly kind: "unanswered" };

// Where the walk stands: walking, from the run's start through each try; between tries, from a try's end until the next try starts once its return load has
// settled, or until the walk ends, a linked page's hold among them; or ended, once the walk is over.
type WalkStage = "betweenTries" | "ended" | "walking";

/**
 * How a TV Everywhere login's page offers its TV provider picker, the way in the walk waits for: a link control, found by the rule the control kind holds and
 * clicked to open the picker, or the picker itself, which the picker kind declares for a start page drawing its providers with no click.
 */
type TvEverywhereLoginLink = { readonly kind: "control"; readonly rule: SignInPageRule } | { readonly kind: "picker" };

/**
 * What a TV Everywhere login opens and how it finds its way into the TV provider picker: the agree control of a terms prompt its sign-in record declares, or
 * null for a site and for a record declaring none, the registrable domain its subject's pages sit on, its link, the link control it clicks or the picker it
 * waits for, and the address it loads.
 */
interface TvEverywhereLoginPage {

  readonly agree: Nullable<string>;
  readonly domain: string;
  readonly link: TvEverywhereLoginLink;
  readonly url: string;
}

/**
 * What a TV Everywhere login carries from its fire to its settle: the subject, its page and its name, the providers it tries in order and the hosts their login
 * pages sit on, the switch it reads, the stop's signal, the dependencies, and what the walk has done so far, which the overlay poll's click gate and the window
 * handler read.
 */
interface TvEverywhereLoginRun extends TvEverywhereLoginPage {

  readonly candidates: readonly TvProvider[];
  readonly deps: TvEverywhereLoginDeps;

  // Every host the candidates' login pages sit on, each provider's own and its record's wall's, read once as the run is made, on which the tab takes no act
  // but Google's.
  readonly loginHosts: readonly string[];

  readonly name: string;
  readonly signal: AbortSignal;
  readonly subject: SignInSubject;

  // The tag of the switch the TV Everywhere login reads, Channel Website's for a site and the record's own for a sign-in record.
  readonly tag: string;

  // The clock's monotonic reading at which the cap ends the TV Everywhere login, set as the page's work begins.
  capAt: number;

  // Whether the page or a window raised a JavaScript dialog, which stops the TV Everywhere login at the next turn.
  dialogShown: boolean;

  // The clock's monotonic reading at which the first try's limit comes due, once the first try has begun, past which an impaired browser gives way.
  firstTryLimitAt: Nullable<number>;

  // Whether a try reached a provider's login page, which names the stop when the providers run out.
  metLoginPage: boolean;

  // Where the walk stands, walking from the run's start: a window arriving while it walks is followed, and one arriving between tries or once it has ended is
  // closed at once, and the overlay poll's click gate refuses once it has ended.
  stage: WalkStage;

  // The registrable domain the tab had committed when the standing wait found the page's way in, its link control or its picker, or null before then, which
  // onSiteDomains reads beside the subject's own domain as the site's own, since a site's listed address can land on another domain.
  wayInDomain: Nullable<string>;

  // The windows the tab and every followed window opened while the walk was walking, in the order they arrived, each closed before the next try begins or at
  // the walk's end.
  readonly windows: Page[];
}

/**
 * What the page's walk carries: the TV Everywhere login, the page, the network watch over the page and its windows, and the latest tile click, its
 * instant as the clock's monotonic reading, which the watch's readings since the click are read against, and its provider.
 */
interface TvEverywhereLoginSession {

  lastTile: Nullable<{ readonly at: number; readonly provider: TvProvider }>;
  readonly page: Page;
  readonly run: TvEverywhereLoginRun;
  readonly watch: LinkWatch;
}

// The act each of Google's pages calls for: the account's click on its chooser, or Continue on its consent page.
type GoogleAct = TvEverywhereLoginGoogleRead["act"];

// An act the walk takes: a click on a control a read tagged, or the provider's name typed into a picker's search box.
type WalkAct = keyof typeof TV_EVERYWHERE_LOGIN_TAG_SELECTORS | "text";

// What one turn of a wait read: the tab's reading, or null when the read failed as a navigation does, the address of a page showing a password or email
// field, the tab's or a window's, or null when none shows one, and the page whose read tagged the control of an act on Google's pages, or null.
interface TurnRead {

  readonly act: Nullable<{ readonly page: Page; readonly target: GoogleAct }>;
  readonly fieldOn: Nullable<{ readonly address: string; readonly url: string }>;
  readonly reading: Nullable<TvEverywhereLoginPageReading>;
}

// What a turn's reads look for: whether the tab's read looks for the link control, whether it answers if the picker shows, the provider whose tile it looks for
// or null, what it does for a picker's search box or null, and, by a page's committed address, what each page's read looks for on Google's pages, absent for a
// turn that looks for neither act.
interface TurnScope {

  readonly control: boolean;
  readonly google?: (url: string) => Nullable<TvEverywhereLoginGoogleRead>;
  readonly picker: boolean;
  readonly search: Nullable<TvEverywhereLoginSearchRead>;
  readonly tile: Nullable<TvProvider>;
}

/* What a wait does at each turn and when it lapses: the scope of the tab's read and its windows', which every turn reads before the wait's own turn, or null for
 * a wait that reads no page; the wait's end at its provider's login page, which the try's watch alone hands, asking for that provider's guide read and answering
 * the value that ends the wait there, so a password or email field on a page off the site's own domains ends that wait rather than the TV Everywhere login; the
 * wait's own turn, handed the turn's read where the wait reads the page and answering a value that ends the wait or null; and the clock's monotonic reading at
 * which it lapses.
 */
type TurnWait<T> = { readonly lapseAt: number; readonly loginPage?: () => T; readonly scope: TurnScope; readonly turn: (read: TurnRead) => Promise<Nullable<T>> } |
  { readonly lapseAt: number; readonly loginPage?: never; readonly scope: null; readonly turn: () => Promise<Nullable<T>> };

// Where a wait leaves the walk: on the value its own turn or its login page answered, at its lapse with the read of the turn it lapsed on, null for a wait that
// reads no page, or at the TV Everywhere login's end.
type TurnPoll<T> = TvEverywhereLoginOutcome | { readonly kind: "lapsed"; readonly read: Nullable<TurnRead> } | { readonly kind: "satisfied"; readonly value: T };

// Where a load of the TV Everywhere login's address stands: still out, loaded, or failed with the rejection it met.
type PageLoad = { readonly kind: "loaded" | "loading" } | { readonly error: unknown; readonly kind: "failed" };

// What a wait for the provider's tile shares with the try and when it lapses: the try's answers over the tile, which each of the try's tile waits reads and
// sets, the clock's monotonic reading at which it lapses, and what each of its reads does for a picker's search box, finding it or counting the labels the
// search left.
interface TileWaitScope {

  readonly answers: TileAnswers;
  readonly lapseAt: number;
  readonly search: Extract<TvEverywhereLoginSearchRead, "field" | "scoped">;
}

// Whether a click has landed in a try on the agree control of a terms prompt over the provider's tile, and on the No of a provider confirmation over it naming
// another provider. One is made for each try and handed to every tile wait of the try, the wait after the text among them, so a try agrees over its tile at
// most once and declines another provider at most once, and each is set only once its click lands.
interface TileAnswers {

  agree: boolean;
  decline: boolean;
}

// Where a wait for the provider's tile leaves the try: the tile clicked, the wait lapsed with no tile shown, with or without a search box its last read tagged,
// or the TV Everywhere login's end, a tile that showed at the lapse among them.
type TileWait = TvEverywhereLoginOutcome | { readonly kind: "clicked" } | { readonly kind: "lapsed"; readonly searchBox: boolean };

/**
 * Arms a subject's TV Everywhere login, replacing whatever timer its slot held. The callback runs outside any stream context, whatever context the arm ran in,
 * so nothing it does or logs is attributed to a stream and no stream's end aborts its page calls.
 * @param subject - The subject.
 * @param delayMs - How far out the TV Everywhere login fires, in milliseconds.
 * @param deps - The injected dependencies; the timer arms on their clock and the TV Everywhere login runs with them.
 */
function armSlot(subject: SignInSubject, delayMs: number, deps: TvEverywhereLoginDeps): void {

  scheduler.arm(holderOf(subject), { armed: (timer: Disposable): TvEverywhereLoginSlot => ({ kind: "armed", timer }), clock: deps.clock, delayMs,
    fire: async (): Promise<void> => runTvEverywhereLogin(subject, deps) });
}

/**
 * The holder a subject's page is held under, which keys its slot: a site's domain, or a sign-in record's id.
 * @param subject - The subject.
 * @returns The holder.
 */
function holderOf(subject: SignInSubject): string {

  return (subject.kind === "site") ? subject.domain : subject.id;
}

/**
 * The tag of the switch a subject's TV Everywhere login reads: Channel Website's for a site, and a sign-in record's own for a record.
 * @param subject - The subject.
 * @returns The tag.
 */
function switchOf(subject: SignInSubject): string {

  return (subject.kind === "site") ? CHANNEL_WEBSITE_TAG : subject.id;
}

/**
 * Whether a subject's state reads as needing the link a TV Everywhere login makes: a needs-login mark carrying no ask, a site's carrying its TV provider link's
 * kind, which a tune's link wall and the background check's reading of the site's own answer each raise, and a sign-in record's by its own wall, which its link's
 * lapse shows. A site marked at its own account's sign-in reads as needing no link. Its trigger and fire read it, and so does the login alert, whose line shows a
 * site's stopped-link words and links the site to Channel Website's switch only for a mark a TV Everywhere login answers, so the rule has this one home.
 * @param subject - The subject.
 * @returns True when the subject reads as needing its link.
 */
export function needsLink(subject: SignInSubject): boolean {

  const state = getSignInState(subject);

  return (state?.status === "needsLogin") && (state.ask === undefined) && ((subject.kind === "signIn") || (state.providerLink === true));
}

/**
 * The name a site is known by in the lines a TV Everywhere login logs, the one the service list gives its domain.
 * @param domain - The site's domain.
 * @returns The site's name.
 */
function nameOf(domain: string): string {

  return getServiceDisplayName("https://" + domain + "/");
}

/**
 * Installs the trigger: one subscription to the health store, whose handler arms a subject's TV Everywhere login on its needs-login mark, and every waiting
 * subject's on a TV provider's verified event, and applies or drops the pending notes waiting on a sign-in record's events. The handler runs inside the emit of
 * the work that raised the mark, a failed tune's among them, so it runs as no stream's work and a throw is contained here with one warning. Called once by the
 * composition root (app.ts).
 * @param deps - The injected dependencies each TV Everywhere login runs with; defaults to defaultTvEverywhereLoginDeps.
 * @returns The unsubscribe function.
 */
export function installTvEverywhereLoginTrigger(deps: TvEverywhereLoginDeps = defaultTvEverywhereLoginDeps): () => void {

  return subscribeToHealth((event): void => {

    try {

      runOutsideStreamContext(() => {

        hearHealthEvent(event, deps);
      });
    } catch(error) {

      LOG.warn("The TV Everywhere login trigger failed: %s.", formatError(error));
    }
  });
}

/**
 * Acts on one health event: a sign-in record's event applies or drops the pending notes waiting on that record, a needs-login mark asks for its subject's
 * TV Everywhere login, and a TV provider's verified event asks for the TV Everywhere login of every subject still marked as needing its link.
 * @param event - The event.
 * @param deps - The injected dependencies.
 */
function hearHealthEvent({ source, status, subject }: HealthEvent, deps: TvEverywhereLoginDeps): void {

  if(subject?.kind === "signIn") {

    hearSignInEvent({ deps, id: subject.id, source, status });
  }

  if((status === "needsLogin") && subject) {

    requestTvEverywhereLogin(subject, deps);
  }

  /* A subject whose fire found no TV provider logged in drops its slot while its mark stands, and so does every slot a restart or a relaunch discards, so a
   * standing mark has nothing to arm it again but this: a TV provider reading logged in, through a guide read, a login check or a play through it, is the
   * change that subject waits on, and each launch's guide reads make it the path a mark standing across a restart takes too. A subject whose last TV Everywhere
   * login clicked holds its end until a verified reading, a person's login or its retry lifts it, so its fire drops at the end gate and a provider's every play
   * clicks nothing twice.
   */
  if((status === "success") && (subject?.kind === "signIn") && TV_PROVIDERS.some(({ id }) => id === subject.id)) {

    for(const waiting of getSubjectsNeedingLogin()) {

      requestTvEverywhereLogin(waiting, deps);
    }
  }
}

/**
 * Applies or drops the pending notes waiting on a sign-in record's event. A login page's note waits on its provider, and the provider's verified event naming no
 * source, the mark a guide read or a sign-in reading makes, says the provider was logged in while its login page asked a TV Everywhere login for more, so it notes the
 * provider as needing a person for the note's subject; a play's verified event names its source and applies nothing. A link check's note waits on the record
 * being linked, and the record's verified event says its link took, so it notes the try's provider as the one the record linked through, while its needs-login
 * event says the link did not take, so it writes the stop noAnswer for the record. A needs-login event drops every note waiting on its record, a login page's
 * with nothing written.
 * @param options - The event's options.
 * @param options.deps - The injected dependencies, whose clock stamps a stop the event writes.
 * @param options.id - The sign-in record's id.
 * @param options.source - The source the event names, absent for a mark no play made.
 * @param options.status - The event's status.
 */
function hearSignInEvent({ deps, id, source, status }: { readonly deps: TvEverywhereLoginDeps; readonly id: string; readonly source?: string;
  readonly status: HealthEvent["status"]; }): void {

  const awaited = pendingNotes.filter((note) => ((note.kind === "loginPage") ? note.provider : note.subject.id) === id);
  const applies = (note: PendingNote): boolean => (status === "success") && ((note.kind === "linkCheck") || (source === undefined));
  const settled = awaited.filter((note) => applies(note) || (status === "needsLogin"));

  if(settled.length === 0) {

    return;
  }

  pendingNotes = pendingNotes.filter((note) => !settled.includes(note));

  for(const note of settled) {

    const provider = getSignInName(note.provider);

    if(status === "needsLogin") {

      if(note.kind === "linkCheck") {

        writeStop({ at: deps.clock.now(), evidence: noLinkAnswer(provider), name: subjectName(note.subject), stop: "noAnswer", subject: note.subject });
      }

      continue;
    }

    if(note.kind === "loginPage") {

      noteTvEverywhereLoginProvider(note.subject, note.provider, "needsPerson");

      LOG.debug("browser:tvEverywhereLogin", "%s reads logged in, so its login page needs a person to link %s.", provider, subjectName(note.subject));

      continue;
    }

    noteTvEverywhereLoginProvider(note.subject, note.provider, "linked");

    LOG.debug("browser:tvEverywhereLogin", "%s reads logged in after its TV Everywhere login, so %s is noted as the provider it linked through.",
      subjectName(note.subject), provider);
  }
}

/**
 * The name a subject is known by in the lines a TV Everywhere login logs: a site's, as the service list names its domain, or a sign-in record's own.
 * @param subject - The subject.
 * @returns The name.
 */
function subjectName(subject: SignInSubject): string {

  return (subject.kind === "site") ? nameOf(subject.domain) : getSignInName(subject.id);
}

/**
 * Asks for a TV Everywhere login of a subject marked as needing its link: a site whose mark carries its TV provider link's kind, raised at a tune's link wall or
 * by the background check's reading of the site's own answer, or a sign-in record declaring its TV provider link. It arms one ARM_DELAY_MS out while mayArm allows
 * the subject and no slot stands, so a repeat mark arms nothing more. Everything else is read again when it fires.
 * @param subject - The subject the mark names.
 * @param deps - The injected dependencies.
 */
function requestTvEverywhereLogin(subject: SignInSubject, deps: TvEverywhereLoginDeps): void {

  if(!mayArm(subject, deps) || scheduler.has(holderOf(subject))) {

    return;
  }

  armSlot(subject, ARM_DELAY_MS, deps);

  LOG.debug("browser:tvEverywhereLogin", "Arming a TV Everywhere login of %s in %ds after %s.", subjectName(subject), ARM_DELAY_MS / 1000,
    (subject.kind === "site") ? "it read as needing its TV provider link" : "its login lapsed");
}

/**
 * Whether a subject's TV Everywhere login may be armed, the one reading the request and the walk of the retries share: no graceful shutdown, a subject that
 * declares a link, a site always and a sign-in record only with its TV provider link, a mark that reads as needing its link, and its switch in effect. A mark
 * carrying an ask, a site's mark carrying no TV provider link kind, its own account's sign-in among them, a dismissed mark, a record declaring no TV provider
 * link and a switch that is off or a service the list disables each refuse it.
 * @param subject - The subject.
 * @param deps - The injected dependencies.
 * @returns True when the subject's TV Everywhere login may be armed.
 */
function mayArm(subject: SignInSubject, deps: TvEverywhereLoginDeps): boolean {

  const declared = (subject.kind === "site") || (getSignIn(subject.id)?.tvProviderLink !== undefined);

  return !deps.isGracefulShutdown() && declared && needsLink(subject) && deps.isAutomaticLoginInEffect(switchOf(subject));
}

/**
 * The wait before a subject's next retry falls due: RETRY_DELAYS_MS's entry at the retries made, or its last entry once they pass the table's end.
 * @param retries - The retries made since the subject's schedule began.
 * @returns The wait, in milliseconds.
 */
function retryDelayOf(retries: number): number {

  // Each entry the retries reach replaces the wait before it, so the reduce ends on the entry at their count or, past the table's end, on its last.
  return RETRY_DELAYS_MS.reduce((wait, delay, index) => (index <= retries) ? delay : wait);
}

/**
 * Walks the retries of the TV Everywhere logins whose end stands, the browser's quiet tick calling it through the composition root (app.ts), so no retry competes
 * with a stream. Each subject whose link entry holds an end, a stop or an unfinished start, is read in turn. One whose slot stands, armed or running, keeps its
 * end, since its fire or its run reads that end itself, and so does one mayArm refuses. Any other is due at once when the PrismCast version that wrote its end
 * differs from the running one, a version's retry restarting its count, or when the end's instant stands ahead of the clock, which counts the retry as a
 * delay's does, and otherwise once the clock reads the end's instant plus the wait its retries give. A due subject has its end lifted for the retry and its
 * slot armed ARM_DELAY_MS out, and a walk that lifted any end tells the stop observer once, so the login alert drops the stop's words. During a graceful
 * shutdown mayArm refuses every subject, so the walk lifts nothing.
 * @param deps - The injected dependencies, whose clock and running version the due test reads; defaults to defaultTvEverywhereLoginDeps.
 */
export function retryTvEverywhereLogins(deps: TvEverywhereLoginDeps = defaultTvEverywhereLoginDeps): void {

  const now = deps.clock.now();
  const version = deps.getPackageVersion();

  let lifted = false;

  for(const subject of getSubjectsWithTvEverywhereLoginEnds()) {

    const entry = getLinkEntry(subject);

    if(!entry || scheduler.has(holderOf(subject)) || !mayArm(subject, deps)) {

      continue;
    }

    const retry: TvEverywhereLoginRetry = (entry.endedBy === version) ? "delay" : "version";
    const waitMs = retryDelayOf(entry.retries ?? 0);

    // An end whose instant the load left out reads as written at the epoch, so it falls due at once rather than standing for good. One stamped ahead of the
    // clock, as a clock moved back leaves it, falls due at once too, as a counted retry, rather than standing until the clock reaches its stamp and its wait.
    const endedAt = entry.endedAt ?? 0;
    const ahead = endedAt > now;

    if((retry === "delay") && !ahead && (now < (endedAt + waitMs))) {

      continue;
    }

    liftTvEverywhereLoginEndForRetry(subject, retry);
    armSlot(subject, ARM_DELAY_MS, deps);
    lifted = true;

    LOG.debug("browser:tvEverywhereLogin", "Retrying the TV Everywhere login of %s in %ds: %s.", subjectName(subject), ARM_DELAY_MS / 1000,
      (retry === "version") ? "its end was written by another version of PrismCast" :
        (ahead ? "its end was stamped ahead of the clock" : "the " + formatDuration(waitMs) + " wait after its end ran out"));
  }

  if(lifted) {

    tellStopObserver();
  }
}

/**
 * Registers the observer told of each stop a TV Everywhere login writes, once per stop, and of each walk of the retries that lifted an end, once per walk. The
 * contract is fire-and-forget: a synchronous throw is contained with one warning.
 * @param observer - Function to call after a stop is written or a walk of the retries lifted an end.
 */
export function setTvEverywhereLoginStopObserver(observer: () => void): void {

  stopObserver = observer;
}

/**
 * Tells the stop observer that a stop was written or a walk of the retries lifted an end, containing its throw with one warning.
 */
function tellStopObserver(): void {

  tellObserver("TV Everywhere login stop", stopObserver);
}

/**
 * Writes a stop to a subject's link entry, logs it at warn and tells the stop observer last, so the observer's refresh reads every write: the one statement of
 * a stop's line, which a TV Everywhere login's stop and a link check's needs-login answer each write through.
 * @param options - The stop's options.
 * @param options.at - The instant the stop is written at, the dependencies' clock's reading, which its retry's wait counts from.
 * @param options.evidence - What was seen, and where.
 * @param options.name - The name the subject is known by in the line.
 * @param options.stop - Why it stopped.
 * @param options.subject - The subject whose TV Everywhere login stopped.
 */
function writeStop({ at, evidence, name, stop, subject }: { readonly at: number; readonly evidence: string; readonly name: string; readonly stop: TvEverywhereLoginStop;
  readonly subject: SignInSubject; }): void {

  endTvEverywhereLogin(subject, stop, at);

  LOG.warn("PrismCast couldn't finish linking %s to your TV provider automatically (%s). Log in to %s from the alert at the top of PrismCast's web page.", name,
    evidence, name);

  tellStopObserver();
}

/**
 * Notes that a person's login window closed: the subject it was for, the sign-in record it named or else the subject its address resolves to, has its refused
 * and needs-person lists cleared, so the next TV Everywhere login tries every logged-in provider again, and the pending notes that login answers in place of drop: every
 * note whose subject it is, and every login page's note whose provider it is. The composition root (app.ts) calls it from the login-end observer.
 * @param session - The ended session: the id of the sign-in record it was opened for, or null, and its URL.
 */
export function noteTvEverywhereLoginWindowEnd({ service, url }: EndedLoginSession): void {

  const named = (service === null) ? undefined : getSignIn(service);
  const subject: SignInSubject = named ? { id: named.id, kind: "signIn" } : resolveSignInSubject(url);

  clearTvEverywhereLoginNotes(subject);

  pendingNotes = pendingNotes.filter((note) => !sameSignInSubject(note.subject, subject) &&
    ((note.kind !== "loginPage") || (subject.kind !== "signIn") || (note.provider !== subject.id)));
}

/**
 * Stops every TV Everywhere login: disposes every armed timer, aborts a running one, which closes its page, drops every slot and every pending note. Called by the exit
 * sequence, so nothing scheduled can open a page after the browser has been closed. Safe to call when nothing is armed, and safe to call more than once.
 */
export function stopTvEverywhereLogin(): void {

  scheduler.stop();

  pendingNotes = [];
}

/**
 * The TV providers a TV Everywhere login of a subject tries, in order: the table's providers whose sign-in reads verified, in the order the running service list ranks
 * them, which holds only the services it enables, or in the table's own order while no list is saved, the provider the subject last linked through first, and every
 * provider the subject's link entry notes as refused or needing a person left out.
 * @param subject - The subject.
 * @returns The providers, empty when none can be tried.
 */
function candidatesOf(subject: SignInSubject): TvProvider[] {

  const order = getServiceOrder();
  const listed = (order.length === 0) ? TV_PROVIDERS : order.flatMap((tag) => TV_PROVIDERS.filter(({ id }) => id === tag));
  const { linkedBy, needsPerson = [], refused = [] } = getLinkEntry(subject) ?? {};
  const loggedIn = listed.filter(({ id }) => (getSignInState({ id, kind: "signIn" })?.status === "verified") && !refused.includes(id) && !needsPerson.includes(id));

  return [ ...loggedIn.filter(({ id }) => id === linkedBy), ...loggedIn.filter(({ id }) => id !== linkedBy) ];
}

/**
 * The page a TV Everywhere login of a subject opens and its link: a site's listed channel, when that channel reads as a channel website, its link control found
 * by the sign-in rule's provider-out words; and a sign-in record's start page after the one login page override, while PrismCast counts the record as in use,
 * its link of the kind the record declares, a link control found by the control text the record declares or the picker the start page itself is. The
 * override is resolved once, with nothing awaited, so the page the helper prepares, the opening line and the load name one address.
 * @param subject - The subject.
 * @param deps - The injected dependencies.
 * @returns The page, or null when the subject has none a TV Everywhere login opens.
 */
function pageOf(subject: SignInSubject, deps: TvEverywhereLoginDeps): Nullable<TvEverywhereLoginPage> {

  if(subject.kind === "site") {

    const channel = deps.readListedSubjectChannels().sites.get(subject.domain) ?? null;

    return ((channel === null) || !isChannelWebsite(channel)) ? null :
      { agree: null, domain: subject.domain, link: { kind: "control", rule: SIGN_IN_PAGE_RULE }, url: channel.url };
  }

  const signIn = getSignIn(subject.id);

  if((signIn?.tvProviderLink === undefined) || !isSignInInUse(signIn)) {

    return null;
  }

  const target = { agree: signIn.steps?.agree ?? null, domain: signIn.domain, url: resolveLoginPage(signIn.startPage) };

  switch(signIn.tvProviderLink.kind) {

    case "control": {

      return { ...target, link: { kind: "control", rule: declaredLinkRule(signIn.tvProviderLink.text) } };
    }

    case "picker": {

      return { ...target, link: { kind: "picker" } };
    }

    default: {

      return assertNever(signIn.tvProviderLink);
    }
  }
}

/**
 * The rule a sign-in record's declared link control is found by: the sign-in rule's controls, read by their whole text without regard to case against the text
 * the record declares, in the place of the provider-out words.
 * @param text - The control's text, as the record declares it.
 * @returns The rule.
 */
function declaredLinkRule(text: string): SignInPageRule {

  return { ...SIGN_IN_PAGE_RULE, words: { ...SIGN_IN_PAGE_RULE.words, providerOut: { text: "^" + text.replace(/[\\^$.*+?()[\]{}|]/g, "\\$&") + "$" } } };
}

/**
 * Runs the TV Everywhere login of a subject whose timer fired: reads every gate, opens the subject's page through the shared helper when they all pass, and
 * settles it from how its walk ended. Never rejects - it is driven by a timer with nobody to hand a rejection to, so every failure becomes an outcome.
 * @param subject - The subject.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the TV Everywhere login has settled.
 */
async function runTvEverywhereLogin(subject: SignInSubject, deps: TvEverywhereLoginDeps): Promise<void> {

  const holder = holderOf(subject);

  // A fire finds its own timer in the slot, because every write that replaces an armed slot disposes that slot's timer first.
  if(scheduler.get(holder)?.kind !== "armed") {

    return;
  }

  const name = subjectName(subject);
  const tag = switchOf(subject);

  const drop = (reason: string): void => {

    LOG.debug("browser:tvEverywhereLogin", "Skipping the TV Everywhere login of %s: %s.", name, reason);
    scheduler.write(holder, null);
  };
  const rearm = (reason: string): void => {

    LOG.debug("browser:tvEverywhereLogin", "Holding the TV Everywhere login of %s: %s. Re-arming in %ds.", name, reason, REARM_DELAY_MS / 1000);
    armSlot(subject, REARM_DELAY_MS, deps);
  };

  /* The gates, in their fixed order, each read synchronously, with no await between the last of them and the browser acquisition the helper reaches, so a TV
   * Everywhere login never acquires a browser the connected check found gone and never opens a page beside a login a person has on screen; an await inserted here breaks
   * that. The gates that drop the slot read what a later mark or a restart has to change, and the ones that re-arm read what clears on its own within the re-arm
   * delay.
   */
  if(deps.isGracefulShutdown()) {

    drop("PrismCast is shutting down");

    return;
  }

  if(!deps.isBrowserConnected()) {

    drop("no browser is running");

    return;
  }

  if(!deps.isAutomaticLoginInEffect(tag)) {

    drop("its automatic TV Everywhere login is off");

    return;
  }

  const target = pageOf(subject, deps);

  if(target === null) {

    drop((subject.kind === "site") ? "no channel lists it as a channel website" : "PrismCast does not count it as in use");

    return;
  }

  // A load that could not read health.json leaves the store's writes shut, so no start could land and the page would open only to close again.
  if(!deps.isHealthStateLoaded()) {

    drop("the health store could not read health.json, so no record of the linking could land");

    return;
  }

  // The state is read afresh, so a slot armed at a link wall drops when the site was marked again at its own sign-in before the fire.
  if(!needsLink(subject)) {

    drop("it does not read as needing its TV provider link");

    return;
  }

  if(getLinkEntry(subject)?.end !== undefined) {

    drop("the end of its last TV Everywhere login stands until a confirmed reading, a login of the " + ((subject.kind === "site") ? "site" : "service") +
      " or its retry lifts it");

    return;
  }

  const candidates = candidatesOf(subject);

  // Nothing was tried, so no stop is written, and the next TV provider reading logged in arms the subject again.
  if(candidates.length === 0) {

    drop("no TV provider it could link through reads logged in");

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

  if(isDomainStreaming(target.domain, deps)) {

    rearm("a stream on it holds its site open");

    return;
  }

  if(deps.isBackgroundPageHeld(holder)) {

    rearm("another page of its site is open");

    return;
  }

  if(Array.from(scheduler.values()).some(({ kind }) => kind === "running")) {

    rearm("another TV Everywhere login is running");

    return;
  }

  const running: TvEverywhereLoginSlot = { kind: "running" };
  const run: TvEverywhereLoginRun = { ...target, candidates, capAt: Number.POSITIVE_INFINITY, deps, dialogShown: false, firstTryLimitAt: null,
    loginHosts: [...new Set(candidates.flatMap(loginHostsOf))], metLoginPage: false, name, signal: scheduler.signal(), stage: "walking", subject, tag, wayInDomain: null,
    windows: [] };

  scheduler.write(holder, running);

  // This TV Everywhere login reads the subject's lists afresh, so a note the last one left pending drops.
  pendingNotes = pendingNotes.filter((note) => !sameSignInSubject(note.subject, subject));

  LOG.debug("browser:tvEverywhereLogin", "Opening %s to link %s through %s.", run.url, name, candidates.map(providerName).join(", "));

  let outcome: TvEverywhereLoginOutcome;

  try {

    /* The TV Everywhere login loads its own page once its network watch and its window handler are on it, so the helper loads nothing. The overlay poll runs in
     * the TV Everywhere login phase from before that load until the page closes, rejecting a recognized cookie banner alone, and each of its clicks first reads
     * the poll's click gate on the page the helper opened. The page declares the cap as its hold.
     */
    outcome = await withBackgroundPage({ holdMs: ATTEMPT_CAP_MS, holder, mayClick: (page: Page): boolean => overlayMayClick(run, page), overlay: "tvEverywhereLogin",
      signal: run.signal, url: run.url, waitUntil: null, work: async ({ page }: BackgroundPageSession): Promise<TvEverywhereLoginOutcome> => linkSite(run, page) }, deps);
  } catch(error) {

    outcome = run.signal.aborted ? { kind: "aborted" } : { error, kind: "failed" };
  }

  // A stop during the TV Everywhere login has already dropped the slot, and a slot armed since then is another one's.
  scheduler.release(holder, running);

  settleTvEverywhereLogin(run, outcome);
}

/**
 * The one reading of whether a TV Everywhere login gives way, which every turn and every click reads and the overlay poll's click gate reads as well: its switch turned
 * off and a login on screen from its start, and an impaired browser once the first try's limit has passed.
 * @param run - The TV Everywhere login.
 * @returns Why it gives way, or null when it goes on.
 */
function giveWayReason({ deps, firstTryLimitAt, tag }: TvEverywhereLoginRun): Nullable<string> {

  if(!deps.isAutomaticLoginInEffect(tag)) {

    return "its automatic TV Everywhere login was turned off";
  }

  if(deps.isLoginOnScreen()) {

    return "a login is on screen";
  }

  return ((firstTryLimitAt !== null) && (deps.clock.monotonic() >= firstTryLimitAt) && (deps.getCaptureImpairment() !== null)) ? "the browser is impaired" : null;
}

/**
 * The overlay poll's click gate on a TV Everywhere login's page, which the page helper hands the poll bound to the page it opened, the walk's tab: the poll may
 * click only while the walk has not ended, the run does not give way, and the tab's committed address sits on the site's own domains, so a cookie banner's
 * reject never lands on a TV provider's login page or any other page off the subject's own. Before the walk's load the tab is blank, on neither domain, so
 * the poll clicks nothing until the page it is for has committed.
 * @param run - The TV Everywhere login.
 * @param page - The page the helper opened.
 * @returns True when the poll may click.
 */
function overlayMayClick(run: TvEverywhereLoginRun, page: Page): boolean {

  if((run.stage === "ended") || (giveWayReason(run) !== null)) {

    return false;
  }

  return onSiteDomains(run, committedUrlOf(page));
}

/**
 * Whether an address sits on the site's own domains: the subject's registrable domain, or the one the tab had committed when the standing wait found the page's
 * way in, its link control or its picker, since a site's listed address can land on another domain. The overlay poll's click gate reads it, and so does the
 * try's watch, for which a password or email field off these domains shows the provider's login page.
 * @param run - The TV Everywhere login.
 * @param url - The address.
 * @returns True when the address's registrable domain is one of the site's own.
 */
function onSiteDomains({ domain, wayInDomain }: TvEverywhereLoginRun, url: string): boolean {

  const at = extractDomain(url);

  return (at === domain) || (at === wayInDomain);
}

/**
 * Walks the TV Everywhere login's page: puts the network watch, the window handler and the dialog handler on the page, sends the page's load, and walks the link and its
 * tries. Every window still open when the walk ends is closed, and one arriving between tries or afterward is closed as it arrives.
 * @param run - The TV Everywhere login.
 * @param page - Its page, prepared and blank.
 * @returns How the walk ended.
 */
async function linkSite(run: TvEverywhereLoginRun, page: Page): Promise<TvEverywhereLoginOutcome> {

  const { deps } = run;

  run.capAt = deps.clock.monotonic() + ATTEMPT_CAP_MS;

  using watch = watchLinkAnswers({ clock: deps.clock, page });

  const session: TvEverywhereLoginSession = { lastTile: null, page, run, watch };

  // A dialog is dismissed as it shows, and the walk stops at its next turn.
  const onDialog = (dialog: Dialog): void => {

    run.dialogShown = true;

    void dialog.dismiss().catch(() => { /* A dialog its page already took down needs no dismissal. */ });
  };

  /* One window handler for the tab and every window it follows, each keeping it until that page closes, so a window any followed page opens is followed too. A window
   * arriving while the walk is walking is pushed, followed by the network watch, given the dialog handler and this one, read at every turn that reads the page and
   * closed before the next try begins or at the walk's end. One arriving between tries or once the walk has ended is closed at once and never followed, so a
   * window the last try's pages open late is never read under the next provider.
   */
  const onPopup = (window: Nullable<Page>): void => {

    if(window === null) {

      return;
    }

    if(run.stage !== "walking") {

      void window.close().catch(() => { /* A window that already closed needs nothing more. */ });

      return;
    }

    run.windows.push(window);
    watch.follow(window);
    window.on("dialog", onDialog);
    window.on("popup", onPopup);
  };

  page.on("popup", onPopup);
  page.on("dialog", onDialog);

  try {

    // The first load's answer is left unread: the page is blank when the load is sent, and the standing wait reads what it brings as it arrives.
    loadPage(run, page);

    return await walkLink(session);
  } finally {

    run.stage = "ended";

    await closeWindows(run);
  }
}

/**
 * Sends the load of the TV Everywhere login's address, a site's listed channel or a sign-in record's start page, and answers where that load stands, its settle
 * captured as it happens, so a load that stalls, fails or is cut short by the page's close never leaves its rejection unhandled. The load resolves only once the
 * main frame has committed this navigation and parsed its document, so a read after it reads the committed document. The page's first load leaves the answer
 * unread, since the page is blank when it is sent and the standing wait reads what the load brings as it arrives; each return to the page between tries reads
 * it, since the tab still shows the document the last try left until the navigation commits.
 * @param run - The TV Everywhere login.
 * @param page - Its page.
 * @returns A reading of where the load stands, at the moment it is called.
 */
function loadPage(run: TvEverywhereLoginRun, page: Page): () => PageLoad {

  let load: PageLoad = { kind: "loading" };

  void run.deps.loadDocument(page, run.url, { clock: run.deps.clock, readiness: "domcontentloaded" }).then(() => {

    load = { kind: "loaded" };
  }, (error: unknown) => {

    load = { error, kind: "failed" };
  });

  return (): PageLoad => load;
}

/**
 * Walks the link to its end. This is the one place every end leaves the walk, so a linked end naming the provider whose tile the walk clicked holds the page
 * here, whichever path it came from, while the tab, every window the walk still holds and the network watch still stand. A linked end naming no provider, a
 * subject that read linked before any tile was clicked, leaves at once, and so does every other end.
 * @param session - The page's walk.
 * @returns How the TV Everywhere login ended.
 */
async function walkLink(session: TvEverywhereLoginSession): Promise<TvEverywhereLoginOutcome> {

  const ended = await walkTries(session);

  return ((ended.kind === "linked") && (ended.by !== null)) ? holdLink(session, ended.by) : ended;
}

/**
 * Holds the page of a TV Everywhere login that linked through a tile it clicked, with every window the walk still holds, so the site records its link before
 * the page closes: a provider's login taking, which Adobe's profiles answer, its classic session answer and the Warner Bros. Discovery platform's user answer
 * show, comes before the site's own calls that use the link, and a provider's window can still be handing its result to the tab. The hold reads no page and
 * takes no act, each turn reading what ends the walk, then whether the tab is gone, a local read that sends nothing to the page, and then the network watch,
 * at the login watch's cadence. It leaves the walk's stage as it stands, so a window arriving during it is closed at once. It ends at the first of an answer
 * since the last tile's click showing the site using the link, the tab gone, as a relaunch leaves it, LINK_HOLD_MS from its start, and anything that ends the
 * walk. The stop controller's abort ends the TV Everywhere login aborted, and every other end, a give-way, the cap, a page dialog and the tab gone among them,
 * keeps the linked end, since without the hold the page would have closed at once.
 * @param session - The page's walk.
 * @param by - The provider the link came through, the last tile's.
 * @returns The TV Everywhere login linked through the provider, or aborted.
 */
async function holdLink(session: TvEverywhereLoginSession, by: string): Promise<TvEverywhereLoginOutcome> {

  const { lastTile, page, run, watch } = session;

  LOG.debug("browser:tvEverywhereLogin", "Holding the page of %s open until the site uses its link through %s, for up to %ds.", run.name, getSignInName(by),
    LINK_HOLD_MS / 1000);

  const held = await pollTurns(session, { lapseAt: run.deps.clock.monotonic() + LINK_HOLD_MS, scope: null,
    turn: async (): Promise<Nullable<true>> => (isPageGone(page) || watch.used(lastTile?.at)) ? true : null });

  return (held.kind === "aborted") ? held : { by, kind: "linked" };
}

/**
 * Walks the link up to its end: the standing link first, then one try per provider, each try after the first beginning once the tab is back on the TV
 * Everywhere login's own page. A subject that reads linked before anything is clicked ends the TV Everywhere login linked with nothing noted, a page with no
 * link control, or with no picker where the start page is the picker itself, ends it unrecognized, and otherwise the start is written before the first click.
 * The providers running out stop it as needing a person where a try reached a provider's login page, and as having no service otherwise.
 * @param session - The page's walk.
 * @returns How the walk ended.
 */
async function walkTries(session: TvEverywhereLoginSession): Promise<TvEverywhereLoginOutcome> {

  const { run } = session;
  const standing = await waitForWayIn(session);

  if(standing !== null) {

    return standing;
  }

  if(!await run.deps.recordTvEverywhereLoginStart(run.subject, run.deps.clock.now())) {

    return { kind: "unstarted" };
  }

  for(const [ index, provider ] of run.candidates.entries()) {

    // Between tries the tab returns to the TV Everywhere login's own page, and the next try begins once that load has settled.
    if(index > 0) {

      // eslint-disable-next-line no-await-in-loop -- The next try reads the page only once the tab is back on it.
      const returned = await returnToPage(session);

      if(returned !== null) {

        return returned;
      }

      run.stage = "walking";
    }

    // eslint-disable-next-line no-await-in-loop -- Each provider is tried once the try before it has ended.
    const ended = await tryProvider(session, provider);

    // The walk stands between tries from the try's end, so a window arriving from here until the next try starts, or through a linked page's hold, is closed
    // as it arrives.
    run.stage = "betweenTries";

    // A try that ends the walk leaves its windows to the walk's end, so a linked try's windows stand through the page's hold.
    if((ended.kind !== "loginPage") && (ended.kind !== "refused") && (ended.kind !== "unanswered")) {

      return ended;
    }

    // eslint-disable-next-line no-await-in-loop -- A try's windows close before the next try begins.
    await closeWindows(run);

    // A try left unanswered at its limit says nothing lasting of its provider, a slow minute among its causes, so nothing is noted: the next try's first read
    // answers for it, and a later TV Everywhere login tries the provider again.
    if(ended.kind === "unanswered") {

      LOG.debug("browser:tvEverywhereLogin", "The try of %s to link %s ran to its limit with nothing confirming the link, so the next provider follows.",
        providerName(provider), run.name);

      continue;
    }

    if(ended.kind === "loginPage") {

      run.metLoginPage = true;

      LOG.debug("browser:tvEverywhereLogin", (index < (run.candidates.length - 1)) ?
        "The try of %s to link %s reached its login page, so its guide read was asked for and the next provider follows." :
        "The try of %s to link %s reached its login page, so its guide read was asked for.", providerName(provider), run.name);

      continue;
    }

    noteTvEverywhereLoginProvider(run.subject, provider.id, "refused");

    LOG.debug("browser:tvEverywhereLogin", "The try of %s to link %s ended refused: %s.", providerName(provider), run.name, ended.why);
  }

  return run.metLoginPage ? stopped("needsPerson", "a TV provider's own login page") : stopped("noService", "none of the TV providers you are logged in to linked it");
}

/**
 * The standing link: the page wait for the page's way in, which a confirmed reading ends early, the subject linked with nothing clicked and no provider named.
 * The domain the tab committed where the wait found the way in is recorded once, at that finding, since a site's listed address can land on another domain,
 * which stays one of the site's own: the overlay poll still rejects its banners, and a password or email field on it still stops the TV Everywhere login. A
 * control page's way in is its link control, and a page that is the picker itself has the picker's wait in the control's place, the one wait every try on
 * that page opens with.
 * @param session - The page's walk.
 * @returns Null once the way in shows and the start may be written, or the TV Everywhere login's end.
 */
async function waitForWayIn(session: TvEverywhereLoginSession): Promise<Nullable<TvEverywhereLoginOutcome>> {

  const { page, run, watch } = session;

  switch(run.link.kind) {

    case "control": {

      const startedAt = run.deps.clock.monotonic();
      const standing = await pollTurns(session, { lapseAt: startedAt + PAGE_WAIT_MS, scope: { control: true, picker: false, search: null, tile: null },
        turn: async (read): Promise<Nullable<true>> => {

          if((read.reading?.control ?? null) !== null) {

            run.wayInDomain = extractDomain(committedUrlOf(page));

            return true;
          }

          return (watch.latest()?.verdict === "confirmed") ? true : null;
        } });

      if((standing.kind !== "satisfied") && (standing.kind !== "lapsed")) {

        return standing;
      }

      if((watch.latest()?.verdict === "confirmed") || await readsLinked(session)) {

        return { by: null, kind: "linked" };
      }

      return (standing.kind === "lapsed") ? stopped("unrecognized", "no TV provider link control on " + landedPageOf(page)) : null;
    }

    case "picker": {

      const shown = await waitForPicker(session);

      if(shown.kind !== "shown") {

        return shown;
      }

      run.wayInDomain = shown.domain;

      return null;
    }

    default: {

      return assertNever(run.link);
    }
  }
}

/**
 * Waits the page wait for the TV provider picker on a page that is the picker itself, the standing link's wait and the one each try opens with where a control
 * page's try clicks its link control. Each turn reads the network watch first, whose confirmed answer since the last tile's click, or since the page's load
 * before any tile was clicked, ends the TV Everywhere login linked through that tile's provider or with none named, since a linked page draws no picker, and
 * then whether a label counts as a tile, the picker showing. A picker that has not shown by the wait's lapse ends the TV Everywhere login unrecognized. The wait
 * clicks nothing and keeps no state of its own.
 * @param session - The page's walk.
 * @returns The picker shown, with the registrable domain the tab had committed at the turn that found it, or the TV Everywhere login's end.
 */
async function waitForPicker(session: TvEverywhereLoginSession): Promise<TvEverywhereLoginOutcome | { readonly domain: string; readonly kind: "shown" }> {

  const { page, run } = session;
  const waited = await pollTurns(session, { lapseAt: run.deps.clock.monotonic() + PAGE_WAIT_MS, scope: { control: false, picker: true, search: null, tile: null },
    turn: async (read): Promise<Nullable<TvEverywhereLoginOutcome | string>> => {

      const linked = watchEnd(session);

      if(linked !== null) {

        return linked;
      }

      return (read.reading?.picker === true) ? extractDomain(committedUrlOf(page)) : null;
    } });

  switch(waited.kind) {

    case "satisfied": {

      return (typeof waited.value === "string") ? { domain: waited.value, kind: "shown" } : waited.value;
    }

    case "lapsed": {

      return stopped("unrecognized", "no TV provider picker on " + landedPageOf(page));
    }

    default: {

      return waited;
    }
  }
}

/**
 * Returns the tab to the TV Everywhere login's own page between tries, and waits for that load to settle while reading no page. Until the navigation commits,
 * the tab still shows the document the last try left, a provider's login page that drew its field after its try ended among them, so a read there would judge,
 * and could act on, a document the next try never sees; the next try's first turn reads the committed document as every turn does. Each turn reads what ends
 * the walk, then the network watch, whose confirmed answer since the last tile's click ends the TV Everywhere login linked through that tile's provider, then
 * the load's settle. The wait has no lapse of its own, since the load's own ceiling or stall window, or the cap, ends it, and a load that fails ends the TV
 * Everywhere login as a rejected page call does, its start standing.
 * @param session - The page's walk.
 * @returns Null once the load has settled and the next try may begin, or the TV Everywhere login's end.
 */
async function returnToPage(session: TvEverywhereLoginSession): Promise<Nullable<TvEverywhereLoginOutcome>> {

  const load = loadPage(session.run, session.page);
  const returned = await pollTurns(session, { lapseAt: Number.POSITIVE_INFINITY, scope: null, turn: async (): Promise<Nullable<TvEverywhereLoginOutcome | true>> => {

    const linked = watchEnd(session);

    if(linked !== null) {

      return linked;
    }

    const settle = load();

    // A load that fails is rethrown as the page call it is, so the TV Everywhere login ends failed.
    if(settle.kind === "failed") {

      throw settle.error;
    }

    return (settle.kind === "loaded") ? true : null;
  } });

  switch(returned.kind) {

    case "satisfied": {

      return (returned.value === true) ? null : returned.value;
    }

    // The wait's lapseAt never comes, so it never lapses.
    case "lapsed": {

      return null;
    }

    default: {

      return returned;
    }
  }
}

/**
 * One try: the picker opened, by the link control's click or, on a page that is the picker itself, by the picker's wait in its place, the provider's tile
 * clicked, and the try watched through its limit.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @returns How the try ended, or the TV Everywhere login's end.
 */
async function tryProvider(session: TvEverywhereLoginSession, provider: TvProvider): Promise<TvEverywhereLoginOutcome | TryEnd> {

  const { run } = session;
  const limitAt = run.deps.clock.monotonic() + ATTEMPT_DEADLINE_MS;

  run.firstTryLimitAt ??= limitAt;

  LOG.debug("browser:tvEverywhereLogin", "Trying %s to link %s.", providerName(provider), run.name);

  const opened = await openPicker(session);

  if(opened !== null) {

    return opened;
  }

  const tile = await clickTile(session, provider);

  if(tile !== null) {

    return tile;
  }

  return watchTry(session, provider, limitAt);
}

/**
 * Opens the TV provider picker for a try: a control page's link control clicked, and on a page that is the picker itself the picker's wait, which reads the
 * network watch before the picker, so a link that took after the last try ended, on a returned page that draws no picker, ends the TV Everywhere login linked
 * before any tile is looked for.
 * @param session - The page's walk.
 * @returns Null once the picker is open, or the TV Everywhere login's end.
 */
async function openPicker(session: TvEverywhereLoginSession): Promise<Nullable<TvEverywhereLoginOutcome>> {

  const { run } = session;

  switch(run.link.kind) {

    case "control": {

      return clickLinkControl(session);
    }

    case "picker": {

      const shown = await waitForPicker(session);

      return (shown.kind === "shown") ? null : shown;
    }

    default: {

      return assertNever(run.link);
    }
  }
}

/**
 * Clicks the link control once, after one click on a terms prompt over it where one shows. Each turn first reads the network watch, so a site whose answer
 * read linked since the page's load, or since the last try's tile click on a later try, is never clicked and ends the TV Everywhere login linked, a linked page
 * that keeps no link control in view among them. A second terms prompt ends the TV Everywhere login unrecognized at once. Anything else over the control is
 * waited out through the page wait, a recognized cookie banner while the overlay poll rejects it and a site's loading screen while the page finishes drawing,
 * as a cover over a provider's tile is, and a cover still standing at the wait's lapse ends it unrecognized, named by what the last turn read.
 * @param session - The page's walk.
 * @returns Null once the control took its click, or the TV Everywhere login's end.
 */
async function clickLinkControl(session: TvEverywhereLoginSession): Promise<Nullable<TvEverywhereLoginOutcome>> {

  const { page, run } = session;

  let agreed = false;

  const waited = await pollTurns(session, { lapseAt: run.deps.clock.monotonic() + PAGE_WAIT_MS, scope: { control: true, picker: false, search: null, tile: null },
    turn: async (read): Promise<Nullable<TvEverywhereLoginOutcome | true>> => {

      const linked = watchEnd(session);

      if(linked !== null) {

        return linked;
      }

      const cover = read.reading?.control ?? null;

      if((cover === "agree") && agreed) {

        return stopped("unrecognized", "a second terms prompt over the TV provider link control on " + landedPageOf(page));
      }

      // A site can draw its loading screen over the whole page for a moment after the control is in place, so a cover is read again at the next turn rather than
      // read as the page's answer, and only a clear control or a first terms prompt takes a click.
      if((cover !== "clear") && (cover !== "agree")) {

        return null;
      }

      const target = (cover === "clear") ? "control" : "agree";
      const clicked = await clickTagged(session, target);

      if(typeof clicked !== "boolean") {

        return clicked;
      }

      if(clicked && (target === "control")) {

        return true;
      }

      agreed ||= clicked;

      return null;
    } });

  switch(waited.kind) {

    case "satisfied": {

      return (waited.value === true) ? null : waited.value;
    }

    // The lapse names what the last turn read over the control.
    case "lapsed": {

      const cover = waited.read?.reading?.control ?? null;
      const over = (cover === "banner") ? "a cookie banner that stayed over" : ((cover === "other") ? "something it does not recognize over" : null);

      return stopped("unrecognized", ((over === null) ? "no TV provider link control it could click" : (over + " the TV provider link control")) + " on " +
        landedPageOf(page));
    }

    default: {

      return waited;
    }
  }
}

/**
 * Clicks the provider's tile once, or the Yes of a provider confirmation over it naming that provider in the tile's place, waiting the page wait for the picker
 * to show it, and where the picker shows with no tile of the provider at the wait's lapse, reaching the tile through the picker's search box. The tile's click
 * is the try's own instant, from which its readings count. The try's answers over its tile, its agree and its decline, are made here, once per try, and
 * handed to the search's wait as well.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @returns Null once the tile or the confirmation's Yes took its click, the try refused when no tile showed, or the TV Everywhere login's end.
 */
async function clickTile(session: TvEverywhereLoginSession, provider: TvProvider): Promise<Nullable<TvEverywhereLoginOutcome | TryEnd>> {

  const answers: TileAnswers = { agree: false, decline: false };
  const waited = await waitForTile(session, provider, { answers, lapseAt: session.run.deps.clock.monotonic() + PAGE_WAIT_MS, search: "field" });

  switch(waited.kind) {

    case "clicked": {

      return null;
    }

    case "lapsed": {

      // The search types the provider's first name from the table.
      const [name] = provider.names;

      return (waited.searchBox && (name !== undefined)) ? searchPicker(session, provider, name, answers) :
        { kind: "refused", why: "its picker showed no " + providerName(provider) + " tile" };
    }

    default: {

      return waited;
    }
  }
}

/**
 * Searches a picker that shows no tile of the provider: clicks its search box once, confirms the page's focus rests on it, types the provider's name once, and
 * waits SEARCH_TILE_WAIT_MS for the provider's tile among the labels the picker then shows. Nothing else is typed, and nothing is typed a second time in the try.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @param name - The provider's first name from the table, the one text the search types.
 * @param answers - The try's answers over its tile, which the wait before the search may already have given.
 * @returns Null once the tile or the confirmation's Yes took its click, the try refused when the box took no click, held no focus or brought no tile, or the TV
 * Everywhere login's end.
 */
async function searchPicker(session: TvEverywhereLoginSession, provider: TvProvider, name: string,
  answers: TileAnswers): Promise<Nullable<TvEverywhereLoginOutcome | TryEnd>> {

  const { page, run } = session;
  const clicked = await clickTagged(session, "search");

  if(typeof clicked !== "boolean") {

    return clicked;
  }

  if(!clicked) {

    return { kind: "refused", why: "its picker's search box took no click" };
  }

  // Once the click lands, the focus is read directly before the text, so a click that left it on another input types nothing.
  const ended = turnEnd(session);

  if(ended !== null) {

    return ended;
  }

  const read = await readTurn(session, { control: false, picker: false, search: "focus", tile: null });
  const field = fieldStop(read);

  if(field !== null) {

    return field;
  }

  if(read.reading?.focused !== true) {

    return { kind: "refused", why: "the page's focus did not rest on its picker's search box" };
  }

  const typed = await typeName(session, name);

  if(typed !== null) {

    return typed;
  }

  LOG.debug("browser:tvEverywhereLogin", "Typed the name of %s into the picker's search box on %s.", providerName(provider), landedPageOf(page));

  const waited = await waitForTile(session, provider, { answers, lapseAt: run.deps.clock.monotonic() + SEARCH_TILE_WAIT_MS, search: "scoped" });

  switch(waited.kind) {

    case "clicked": {

      return null;
    }

    case "lapsed": {

      return { kind: "refused", why: "its picker showed no " + providerName(provider) + " tile once its name was typed" };
    }

    default: {

      return waited;
    }
  }
}

/**
 * Waits for the provider's tile and clicks it once it shows clear, the tab read at the login watch's cadence. A tile's click is the try's own instant. A
 * provider confirmation over the tile naming the provider takes the click of its Yes in the tile's place, since its Yes is the act the tile would take, and
 * that click is the try's tile click. A terms prompt over the tile takes one click of its agree control in the try, and a provider confirmation naming another
 * provider one click of its No, its waits sharing the try's answers, and the wait goes on; once that click has landed, the same cover over the tile reads as
 * anything else does. A cookie banner or anything else over the tile is waited out, since a picker draws and scrolls while it loads. A tile the last read
 * showed at the lapse, covered or clear, ends the TV Everywhere login unrecognized on what stood in its way, and notes no provider refused, since the picker
 * did show the provider.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @param wait - The try's answers over its tile, when the wait lapses, and what each read does for a picker's search box. See TileWaitScope.
 * @returns The tile or the confirmation's Yes clicked, the wait lapsed with no tile shown and whether its last read tagged a search box, or the TV Everywhere
 * login's end.
 */
async function waitForTile(session: TvEverywhereLoginSession, provider: TvProvider, { answers, lapseAt, search }: TileWaitScope): Promise<TileWait> {

  const { page, run } = session;
  const scope: TurnScope = { control: false, picker: false, search, tile: provider };
  const waited = await pollTurns(session, { lapseAt, scope, turn: async (read): Promise<Nullable<TileWait>> => {

    const cover = read.reading?.tile ?? null;

    // The control the cover calls for, or null for a cover the wait waits out: an agree or a No the try has already given reads as anything else does.
    const answerable = (cover === "agree") || (cover === "decline");
    const target = (cover === "clear") ? "tile" : (((cover === "confirm") || (answerable && !answers[cover])) ? cover : null);

    if(target === null) {

      return null;
    }

    const clicked = await clickTagged(session, target);

    if(typeof clicked !== "boolean") {

      return clicked;
    }

    if(!clicked) {

      return null;
    }

    if((target === "agree") || (target === "decline")) {

      answers[target] = true;

      return null;
    }

    session.lastTile = { at: run.deps.clock.monotonic(), provider };

    return { kind: "clicked" };
  } });

  switch(waited.kind) {

    case "satisfied": {

      return waited.value;
    }

    // The lapse answers whether the last turn's read tagged a picker's search box where it showed no tile, and names what stood in the way of a tile it showed.
    case "lapsed": {

      const tile = waited.read?.reading?.tile ?? null;

      if(tile === null) {

        return { kind: "lapsed", searchBox: waited.read?.reading?.searchBox === true };
      }

      return stopped("unrecognized", TILE_LAPSE_EVIDENCE[tile] + " on " + landedPageOf(page));
    }

    default: {

      return waited;
    }
  }
}

/**
 * Watches a try after its tile's click through the try's limit, the tab and every window read at the login watch's cadence, a reading counting only when its
 * answer arrived after that click. A confirmed reading ends the try linked through the provider, and the walk then keeps the page open until the site uses the
 * link, as it does for every linked end naming a provider. A password or email field on a page off the site's own domains, the subject's and the one the
 * standing link found the page's way in on, is the provider's login page: its guide read is asked for, nothing is typed, and the try ends, so the next
 * provider follows. A field on the site's own domains ends the TV Everywhere login as needing a person, and so does a page the site declares as asking for
 * something, with that ask. On Google's pages, on a login host the provider declares, an account chooser showing one account takes that account's click and a
 * consent page meeting its conditions takes Continue, each once in the try, whichever shows. A committed page on a login host the provider declares, standing
 * LOGIN_WATCH_HOLD_MS on every read with no field, is the provider's login page: its guide read is asked for and the try ends. On Google's chooser and consent
 * page the hold counts only once the page wait has passed with the page's act not taken, so a control that draws late still takes its click, and never once
 * the act was taken, the watch then standing through the try's limit. At the limit, the latest reading decides, and with none, one read of the tab: logged out
 * refuses the provider, confirmed ends the try linked through it, and anything else stops the TV Everywhere login as having no answer. A sign-in record's try
 * reads no page there: short of a confirmed reading it ends unanswered on a page that is the picker itself while another provider follows, and otherwise ends
 * the TV Everywhere login unfinished, asking for the record's guide read, as answerTryLimit states.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @param limitAt - The clock's monotonic reading at which the try's limit comes due.
 * @returns How the try ended, or the TV Everywhere login's end.
 */
async function watchTry(session: TvEverywhereLoginSession, provider: TvProvider, limitAt: number): Promise<TvEverywhereLoginOutcome | TryEnd> {

  const { run, watch } = session;
  const tileAt = session.lastTile?.at ?? run.deps.clock.monotonic();
  const loginHosts = loginHostsOf(provider);
  const askPages = getSiteAskPages(run.url);

  // Each act on Google's pages this try took, and when a read first found each act's page, from which its page wait runs.
  const taken = new Set<GoogleAct>();
  const seenAt = new Map<GoogleAct, number>();

  // What a page's read looks for on Google's pages: the act its address calls for while the try has not taken it.
  const google = (url: string): Nullable<TvEverywhereLoginGoogleRead> => {

    const act = googleActOf(url, provider);

    if((act === null) || taken.has(act)) {

      return null;
    }

    return (act === "account") ? { act } : { act, levels: CONSENT_CANCEL_LEVELS };
  };

  // When the current run of reads first found a page on one of the provider's login hosts, or null while the last read found none.
  let heldSince: Nullable<number> = null;

  // The try's end at the provider's login page, a held login host's and a field's off the site's own domains alike: the provider's guide read is asked for.
  const loginPage = (): TryEnd => {

    askForGuideRead(run, provider);

    return { kind: "loginPage" };
  };

  // The try's watch alone hands its wait the end at the provider's login page, so a field off the site's own domains ends the try there.
  const watched = await pollTurns(session, { lapseAt: limitAt, loginPage, scope: { control: false, google, picker: false, search: null, tile: null },
    turn: async (read): Promise<Nullable<TvEverywhereLoginOutcome | TryEnd>> => {

      if(watch.latest(tileAt)?.verdict === "confirmed") {

        return { by: provider.id, kind: "linked" };
      }

      const urls = committedUrlsOf(session);
      const ask = urls.map((url) => askOf(url, askPages)).find((asked) => asked !== null) ?? null;

      if(ask !== null) {

        return stopped("needsPerson", "a page asking for " + ask + " on " + landedPageOf(session.page), ask);
      }

      for(const act of urls.map((url) => googleActOf(url, provider))) {

        if((act !== null) && !seenAt.has(act)) {

          seenAt.set(act, run.deps.clock.monotonic());
        }
      }

      if(read.act !== null) {

        const clicked = await clickTagged(session, read.act.target, read.act.page);

        if(typeof clicked !== "boolean") {

          return clicked;
        }

        if(clicked) {

          taken.add(read.act.target);
        }
      }

      const now = run.deps.clock.monotonic();
      const onLoginHost = urls.some((url) => {

        const hostname = URL.parse(url)?.hostname ?? "";
        const act = googleActOf(url, provider);

        if(!loginHosts.some((pattern) => hostMatchesPattern(hostname, pattern))) {

          return false;
        }

        return (act === null) || (!taken.has(act) && (now >= ((seenAt.get(act) ?? now) + PAGE_WAIT_MS)));
      });

      heldSince = onLoginHost ? (heldSince ?? now) : null;

      if((heldSince !== null) && ((now - heldSince) >= LOGIN_WATCH_HOLD_MS)) {

        return loginPage();
      }

      return null;
    } });

  switch(watched.kind) {

    case "satisfied": {

      return watched.value;
    }

    case "lapsed": {

      return answerTryLimit(session, provider, tileAt);
    }

    default: {

      return watched;
    }
  }
}

/**
 * Answers a try at its limit: the latest reading since its tile's click, and with none, one read of the tab as a channel website's page, a page that cannot tell
 * stopping the TV Everywhere login as having no answer. A sign-in record's page reads alike linked and unlinked, so its try reads no page, and short of a
 * confirmed reading its end turns on the kind of the page's link. On a page that is the picker itself, a try another provider follows ends unanswered and the
 * next provider follows: the tab loads the page again between tries, and the next try reads the site's own answer before it looks for a tile, a confirmed
 * one ending the walk linked through the last tile's provider, and a linked page draws no picker, so a link that took late is not followed by another
 * provider's click. A control page can keep its link control in view once linked, so a next try there could click another provider's tile on a site already
 * linked; its try, and the last provider's on a page that is the picker itself, with no next try to read the site after it, end the TV Everywhere login
 * unfinished, naming the provider whose link the record's guide read is then asked to confirm.
 * @param session - The page's walk.
 * @param provider - The provider the try is for.
 * @param tileAt - The clock's monotonic reading at the try's tile click.
 * @returns The try refused or unanswered, the subject linked through the provider, or the TV Everywhere login stopped with no answer, a sign-in record's ended
 *   unfinished.
 */
async function answerTryLimit(session: TvEverywhereLoginSession, provider: TvProvider, tileAt: number): Promise<TvEverywhereLoginOutcome | TryEnd> {

  const { run, watch } = session;
  const latest = watch.latest(tileAt);

  if(run.subject.kind === "signIn") {

    if(latest?.verdict === "confirmed") {

      return { by: provider.id, kind: "linked" };
    }

    switch(run.link.kind) {

      case "control": {

        break;
      }

      case "picker": {

        if(provider !== run.candidates.at(-1)) {

          return { kind: "unanswered" };
        }

        break;
      }

      default: {

        return assertNever(run.link);
      }
    }

    return { kind: "unfinished", linkCheck: provider,
      reason: "the try of " + providerName(provider) + " ran to its limit with nothing to say whether it linked, so its guide read is asked to confirm the link" };
  }

  const verdict = latest?.verdict ?? (await readSite(session)).reading?.verdict ?? "unconfirmed";

  switch(verdict) {

    case "confirmed": {

      return { by: provider.id, kind: "linked" };
    }

    case "loggedOut": {

      return { kind: "refused", why: (latest === null) ? "its page read unlinked at the try's limit" : "the site's answer read unlinked at the try's limit" };
    }

    default: {

      return stopped("noAnswer", noLinkAnswer(providerName(provider)));
    }
  }
}

/**
 * Asks for a provider's guide read, whose verdict marks the provider through the discovery recorder, and leaves a login page's pending note on the provider for
 * the subject.
 * @param run - The TV Everywhere login.
 * @param provider - The provider.
 */
function askForGuideRead(run: TvEverywhereLoginRun, provider: TvProvider): void {

  pendingNotes = [ ...pendingNotes.filter((note) => (note.kind !== "loginPage") || (note.provider !== provider.id) || !sameSignInSubject(note.subject, run.subject)),
    { kind: "loginPage", provider: provider.id, subject: run.subject } ];

  LOG.debug("browser:tvEverywhereLogin", "Asking for a guide read of %s, whose login page a link of %s reached.", providerName(provider), run.name);

  run.deps.requestServiceReads(new Set([provider.id]));
}

/**
 * Asks for the guide read of a sign-in record whose TV Everywhere login ended at a try's limit with no confirmed reading of its link, once its page has closed,
 * and leaves a link check's pending note on the record for the try's provider, which the record's next verified event notes as the provider it linked through
 * and its next needs-login event answers with the stop noAnswer.
 * @param subject - The sign-in record.
 * @param provider - The try's provider.
 * @param deps - The injected dependencies.
 */
function askForLinkCheck(subject: SignInRecordSubject, provider: TvProvider, deps: TvEverywhereLoginDeps): void {

  pendingNotes = [ ...pendingNotes.filter((note) => (note.kind !== "linkCheck") || !sameSignInSubject(note.subject, subject)),
    { kind: "linkCheck", provider: provider.id, subject } ];

  LOG.debug("browser:tvEverywhereLogin", "Asking for a guide read of %s to confirm its link through %s.", subjectName(subject), providerName(provider));

  deps.requestServiceReads(new Set([subject.id]));
}

/**
 * Reads what ends the walk at any turn, before its read and before every click: the stop, a give-way, the subject read verified by another reading, the cap,
 * and a dialog the page or a window raised. The fire's gate read the subject needing login, so a verified state at any turn is one the subject took after the
 * TV Everywhere login began. The cap reads the network watch first, so a confirmed answer the last turn's interval brought ends the TV Everywhere login
 * linked, and only a cap with no such answer stops it as having no answer, whether or not its start was written, as a page with no link control or no picker
 * stops it.
 * @param session - The page's walk.
 * @returns The TV Everywhere login's end, or null when the walk goes on.
 */
function turnEnd(session: TvEverywhereLoginSession): Nullable<TvEverywhereLoginOutcome> {

  const { page, run } = session;

  if(run.signal.aborted) {

    return { kind: "aborted" };
  }

  const reason = giveWayReason(run);

  if(reason !== null) {

    return { kind: "gaveWay", reason };
  }

  if(getSignInState(run.subject)?.status === "verified") {

    return { kind: "verified" };
  }

  if(run.deps.clock.monotonic() >= run.capAt) {

    return watchEnd(session) ?? stopped("noAnswer", "no answer before its time ran out");
  }

  return run.dialogShown ? stopped("unrecognized", "a JavaScript dialog over " + landedPageOf(page)) : null;
}

/**
 * Reads what ends the walk directly before an act: what ends any turn; the network watch, whose confirmed answer since the page's load, or since the last try's
 * tile click on a later try, ends the TV Everywhere login linked with nothing more done; and, before every act on the tab but Google's, the tab's committed
 * host. A tab standing on a host a candidate's login page sits on shows a TV provider's login page, where the walk takes no act, so the TV Everywhere login
 * stops unrecognized there. Google's account and Continue acts keep the login hosts googleActOf scopes them to, the tab's among them.
 * @param session - The page's walk.
 * @param act - The act about to be taken.
 * @returns The TV Everywhere login's end, or null when the act goes ahead.
 */
function actEnd(session: TvEverywhereLoginSession, act: WalkAct): Nullable<TvEverywhereLoginOutcome> {

  const ended = turnEnd(session) ?? watchEnd(session);

  if((ended !== null) || (act === "account") || (act === "continue")) {

    return ended;
  }

  const { page, run } = session;
  const hostname = URL.parse(committedUrlOf(page))?.hostname ?? "";

  return run.loginHosts.some((pattern) => hostMatchesPattern(hostname, pattern)) ? stopped("unrecognized", "a TV provider's login page at " + landedPageOf(page)) :
    null;
}

/**
 * Reads the network watch for a confirmed answer since the last tile's click, or since the page's load before any tile was clicked, which ends the walk linked
 * through that tile's provider, the page then kept open until the site uses the link, or with none named, which ends the TV Everywhere login at once.
 * @param session - The page's walk.
 * @returns The linked end, or null when the watch read no confirmed answer.
 */
function watchEnd({ lastTile, watch }: TvEverywhereLoginSession): Nullable<TvEverywhereLoginOutcome> {

  return (watch.latest(lastTile?.at)?.verdict === "confirmed") ? { by: lastTile?.provider.id ?? null, kind: "linked" } : null;
}

/**
 * Clicks a control the latest read tagged, once what ends the walk reads nothing ending it directly before the click. The click's gate reads what ends any
 * turn and the network watch again once its settle has passed, so a person's login, the switch turned off, the cap or a confirmed answer that comes during
 * the settle sends nothing. The gate reads no host: the click finds its target by a tag a page read set, which no newly committed document carries, so its
 * hit test already answers false on any navigation. A click the gate refused answers the end the gate read, so every caller reads a give-way, a stop or a
 * confirmed link as the TV Everywhere login's end and never as a control that took no click.
 * @param session - The page's walk.
 * @param target - The control.
 * @param on - The page the control is on, the tab or a window it opened; defaults to the tab.
 * @returns Whether the click landed, or the TV Everywhere login's end.
 */
async function clickTagged(session: TvEverywhereLoginSession, target: keyof typeof TV_EVERYWHERE_LOGIN_TAG_SELECTORS,
  on: Page = session.page): Promise<boolean | TvEverywhereLoginOutcome> {

  const { run } = session;
  const ended = actEnd(session, target);

  if(ended !== null) {

    return ended;
  }

  // The end the click's gate read, kept so a refused click answers it.
  const gate: { ended: Nullable<TvEverywhereLoginOutcome> } = { ended: null };

  const clicked = await run.deps.clickSelectorByCoordinate(on, TV_EVERYWHERE_LOGIN_TAG_SELECTORS[target], { clock: run.deps.clock, inPageFallback: false,
    mayClick: (): boolean => {

      gate.ended = turnEnd(session) ?? watchEnd(session);

      return gate.ended === null;
    }, piercing: true, signal: run.signal });

  if(gate.ended !== null) {

    return gate.ended;
  }

  if(clicked) {

    LOG.debug("browser:tvEverywhereLogin", "Clicked the %s on %s.", { account: "account entry of Google's chooser", agree: "terms prompt's agree control",
      confirm: "Yes of the confirmation naming the TV provider", continue: "Continue control of Google's consent page", control: "TV provider link control",
      decline: "No of a confirmation naming another TV provider", search: "picker's search box", tile: "TV provider's tile" }[target], landedPageOf(on));
  }

  return clicked;
}

/**
 * Types the provider's name into the element holding the page's focus, the one text a TV Everywhere login sends, once what ends the walk reads nothing ending it directly
 * before it. The text goes in as one insertion with no key pressed.
 * @param session - The page's walk.
 * @param name - The provider's name.
 * @returns Null once the text was sent, or the TV Everywhere login's end.
 */
async function typeName(session: TvEverywhereLoginSession, name: string): Promise<Nullable<TvEverywhereLoginOutcome>> {

  const { page, run } = session;
  const ended = actEnd(session, "text");

  if(ended !== null) {

    return ended;
  }

  await withEvaluateBound(async () => page.keyboard.sendCharacter(name), { clock: run.deps.clock });

  return null;
}

/**
 * Reads the tab, and every window still open for a password or email field, each page also for the act its committed address calls for on Google's pages. A
 * tab whose read fails while the page stands, as one navigating does, reads nothing this turn, and a window's failed read reads no field and no act. The tab's
 * read looks for the link control by the rule a control page's link holds, and a page that is the picker itself hands no rule, since it shows no link control.
 * The tab's read carries the agree control the sign-in record declares, and a window's carries none, since a window's read reads no cover.
 * @param session - The page's walk.
 * @param scope - What the turn's reads look for. See TurnScope.
 * @returns The turn's read.
 */
async function readTurn({ page, run }: TvEverywhereLoginSession, { control, google, picker, search, tile }: TurnScope): Promise<TurnRead> {

  const options: TvEverywhereLoginReadOptions = { agree: run.agree, control: control ? linkRuleOf(run.link) : null, depth: CONTAINER_SEARCH_DEPTH, google: null,
    picker, providers: TV_PROVIDERS.map(({ names }) => names), search, tile: tile?.names ?? null, vendors: CMP_REGISTRY };
  const fieldsOnly: TvEverywhereLoginReadOptions = { ...options, agree: null, control: null, picker: false, search: null, tile: null };
  const pages = [ page, ...run.windows.filter((window) => !window.isClosed()) ];

  // Each page's act is read off its address once, so the act a read tagged is the one its read looked for.
  const acts = pages.map((target) => google?.(committedUrlOf(target)) ?? null);

  const readings = await Promise.all(pages.map(async (target, index) => evaluateWithAbort(target, readTvEverywhereLoginPage,
    [{ ...((target === page) ? options : fieldsOnly), google: acts[index] ?? null }], { clock: run.deps.clock }).catch((error: unknown) => {

    if((target === page) && isPageGone(page)) {

      throw error;
    }

    return null;
  })));

  const fieldPage = pages.find((_target, index) => readings[index]?.field === true);

  // The first page whose read tagged its act's control, the tab before any window; an index of -1, no such page, reads no page and no act.
  const actAt = readings.findIndex((reading) => reading?.google === true);
  const actPage = pages[actAt];
  const act = acts[actAt];

  return { act: (actPage && act) ? { page: actPage, target: act.act } : null,
    fieldOn: fieldPage ? { address: landedPageOf(fieldPage), url: committedUrlOf(fieldPage) } : null, reading: readings[0] ?? null };
}

/**
 * The rule a page's link control is found by: the one a control page's link holds, or null for a page that is the picker itself.
 * @param link - The page's link.
 * @returns The rule, or null.
 */
function linkRuleOf(link: TvEverywhereLoginLink): Nullable<SignInPageRule> {

  switch(link.kind) {

    case "control": {

      return link.rule;
    }

    case "picker": {

      return null;
    }

    default: {

      return assertNever(link);
    }
  }
}

/**
 * Runs a wait's turns at the login watch's cadence, the one loop every wait of the walk goes through, so each reads its ends, the page and its fields in one
 * order. A turn reads what ends the walk; then, for a wait whose scope reads the page, the tab and its windows, and their password or email field: in the
 * try's watch a field on a page off the site's own domains ends the wait at the provider's login page, and the field stop ends the TV Everywhere login on
 * every other; then the wait's own turn, which does what one read calls for, an act included, and answers a value that ends the wait or nothing; then the
 * wait's lapse; and then it waits the cadence out under the stop's signal.
 * @param session - The page's walk.
 * @param wait - The wait: its scope, the link control or the picker, the provider whose tile the tab's read looks for, the read a picker's search box takes
 * and, by a page's committed address, what each page's read looks for on Google's pages, or null for a wait that reads no page; its end at the provider's
 * login page, which the try's watch alone hands; its own turn; and when it lapses. See TurnWait and TurnScope.
 * @returns The value the wait's own turn or its login page answered, the wait's lapse with the read of the turn it lapsed on, or the TV Everywhere login's end.
 */
async function pollTurns<T>(session: TvEverywhereLoginSession, wait: TurnWait<T>): Promise<TurnPoll<T>> {

  const { run } = session;

  for(;;) {

    const ended = turnEnd(session);

    if(ended !== null) {

      return ended;
    }

    let read: Nullable<TurnRead> = null;
    let value: Nullable<T>;

    if(wait.scope === null) {

      // eslint-disable-next-line no-await-in-loop -- The wait's turn follows the turn before it.
      value = await wait.turn();
    } else {

      // eslint-disable-next-line no-await-in-loop -- The page is read again only once the read before it has answered.
      read = await readTurn(session, wait.scope);

      // A field on a page off the site's own domains in the try's watch is the provider's login page, read ahead of the watch's own turn and its acts as the
      // field stop is, and nothing is ever typed there.
      if((wait.loginPage !== undefined) && (read.fieldOn !== null) && !onSiteDomains(run, read.fieldOn.url)) {

        return { kind: "satisfied", value: wait.loginPage() };
      }

      const field = fieldStop(read);

      if(field !== null) {

        return field;
      }

      // eslint-disable-next-line no-await-in-loop -- The wait's turn acts on the read that found its target.
      value = await wait.turn(read);
    }

    if(value !== null) {

      return { kind: "satisfied", value };
    }

    if(run.deps.clock.monotonic() >= wait.lapseAt) {

      return { kind: "lapsed", read };
    }

    // eslint-disable-next-line no-await-in-loop -- The next turn follows the login watch's cadence.
    await run.deps.clock.delay(LOGIN_WATCH_INTERVAL_MS, { signal: run.signal });
  }
}

/**
 * The field stop every read of the walk answers through: a password or email field on the tab or a window ends the TV Everywhere login as needing a person,
 * naming the field's page. The one field it never reads is one the try's watch reads first as the provider's login page, on a page off the site's own domains,
 * so in the watch it stops at a field on the site's own domains alone.
 * @param read - The turn's read.
 * @returns The stop, or null when no page shows a field.
 */
function fieldStop({ fieldOn }: TurnRead): Nullable<TvEverywhereLoginOutcome> {

  return (fieldOn === null) ? null : stopped("needsPerson", "a password or email field on " + fieldOn.address);
}

/**
 * One read of the tab as a channel website's page, by the site's declared ask pages and picker.
 * @param session - The page's walk.
 * @returns The read's answer.
 */
async function readSite({ page, run }: TvEverywhereLoginSession): Promise<SignInWatchAnswer> {

  const { url } = run;

  return run.deps.readSignInOnce(page, { askPages: getSiteAskPages(url), channelWebsite: true, clock: run.deps.clock, domain: run.domain,
    markers: { signedIn: [], signedOut: [] }, picker: getProfilePicker(url)?.picker });
}

/**
 * Reads whether the tab reads as linked to a TV provider, by one read of it as a channel website's page. A sign-in record's page reads alike linked and
 * unlinked, so it is never read and answers false.
 * @param session - The page's walk.
 * @returns True when the read answered confirmed.
 */
async function readsLinked(session: TvEverywhereLoginSession): Promise<boolean> {

  return (session.run.subject.kind === "site") && ((await readSite(session)).reading?.verdict === "confirmed");
}

/**
 * Which act a committed address calls for on Google's pages: the account's click on its account chooser, or Continue on its consent page, each read only on a
 * login host the provider declares, and none on any other page.
 * @param url - The committed address.
 * @param provider - The provider the try is for.
 * @returns The act, or null.
 */
function googleActOf(url: string, { loginHosts = [] }: TvProvider): Nullable<GoogleAct> {

  const parsed = URL.parse(url);

  if((parsed === null) || !loginHosts.some((pattern) => hostMatchesPattern(parsed.hostname, pattern))) {

    return null;
  }

  if(parsed.pathname.includes(GOOGLE_CHOOSER_PATH)) {

    return "account";
  }

  return GOOGLE_CONSENT_PATH.every((word) => parsed.pathname.includes(word)) ? "continue" : null;
}

/**
 * The committed main-frame address of the tab and of each window still open, the address a page's login host and a declared ask page are read from.
 * @param session - The page's walk.
 * @returns The addresses.
 */
function committedUrlsOf({ page, run }: TvEverywhereLoginSession): string[] {

  return [ page, ...run.windows.filter((window) => !window.isClosed()) ].map(committedUrlOf);
}

/**
 * A page's committed main-frame address, or empty for a page that cannot say, as one closing does.
 * @param page - The page.
 * @returns The address.
 */
function committedUrlOf(page: Page): string {

  try {

    return page.url();
  } catch {

    return "";
  }
}

/**
 * Closes every window the TV Everywhere login's page opened that is still open, and forgets them.
 * @param run - The TV Everywhere login.
 */
async function closeWindows(run: TvEverywhereLoginRun): Promise<void> {

  const windows = run.windows.splice(0);

  await Promise.all(windows.map(async (window) => window.close().catch(() => { /* A window that already closed needs nothing more. */ })));
}

/**
 * The hosts a provider's login page sits on: those the provider declares and those its sign-in record's wall declares. The try's watch reads a provider's own,
 * and the run the union over its candidates, before every act on the tab but Google's.
 * @param provider - The provider.
 * @returns The host patterns.
 */
function loginHostsOf(provider: TvProvider): string[] {

  return [ ...(provider.loginHosts ?? []), ...(getSignIn(provider.id)?.wall?.hosts ?? []) ];
}

/**
 * A provider's name, as its sign-in record gives it.
 * @param provider - The provider.
 * @returns The name.
 */
function providerName({ id }: TvProvider): string {

  return getSignInName(id);
}

/**
 * The evidence a noAnswer stop carries when a try reached no reading of its link, the one phrase a channel website's try at its limit and a sign-in record's
 * link check answered at its needs-login event each write.
 * @param name - The try's provider's name, as its sign-in record gives it.
 * @returns The evidence.
 */
function noLinkAnswer(name: string): string {

  return "no answer on whether " + name + " linked it";
}

/**
 * Builds a stop.
 * @param stop - Why the TV Everywhere login stopped.
 * @param evidence - What it saw, and where.
 * @param ask - What the page asked for, given only for a page the site declares as asking for something.
 * @returns The stop.
 */
function stopped(stop: TvEverywhereLoginStop, evidence: string, ask?: ServiceAsk): TvEverywhereLoginOutcome {

  return { ...((ask === undefined) ? {} : { ask }), evidence, kind: "stopped", stop };
}

/**
 * Acts on how a TV Everywhere login ended, its page already closed, and for a link through a provider's tile closed only once the page's hold has ended, so
 * nothing is noted or marked before the site has had its time to record the link. A linked subject notes the provider it linked through and is marked verified
 * through the sign-in state writer, which lifts the start. A stop is written to the link entry through writeStop, a declared ask page's logged-out verdict
 * carrying its ask recorded ahead of it, unless the subject read verified meanwhile, over which no end is written. A sign-in record's unfinished end, at a try's
 * limit, asks for the record's guide read to confirm the link, whose answer writes the stop when the link did not take. Every other end writes nothing and logs
 * at debug, the start standing where it was written.
 * @param run - The TV Everywhere login.
 * @param outcome - How it ended.
 */
function settleTvEverywhereLogin({ deps, name, subject }: TvEverywhereLoginRun, outcome: TvEverywhereLoginOutcome): void {

  switch(outcome.kind) {

    case "linked": {

      if(outcome.by !== null) {

        noteTvEverywhereLoginProvider(subject, outcome.by, "linked");
      }

      recordSignInVerdict(subject, { verdict: "confirmed" });

      LOG.debug("browser:tvEverywhereLogin", "Linked %s through %s.", name,
        (outcome.by === null) ? "the TV provider it already held" : getSignInName(outcome.by));

      break;
    }

    case "stopped": {

      if(getSignInState(subject)?.status === "verified") {

        LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s stopped (%s) after it read linked, so no stop is written.", name, outcome.evidence);

        break;
      }

      if(outcome.ask !== undefined) {

        recordSignInVerdict(subject, { ask: outcome.ask, verdict: "loggedOut" });
      }

      writeStop({ at: deps.clock.now(), evidence: outcome.evidence, name, stop: outcome.stop, subject });

      break;
    }

    case "aborted": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s was stopped.", name);

      break;
    }

    case "failed": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s ended when its page failed: %s.", name, formatError(outcome.error));

      break;
    }

    case "gaveWay": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s gave way: %s.", name, outcome.reason);

      break;
    }

    case "unfinished": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s ended unfinished: %s.", name, outcome.reason);

      // The guide read asked for here answers whether the link took, and its answer writes the stop when it did not, so no warning is written beside it.
      if(subject.kind === "signIn") {

        askForLinkCheck(subject, outcome.linkCheck, deps);
      }

      break;
    }

    case "unstarted": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s ended before its first click, since health.json did not take its start.", name);

      break;
    }

    case "verified": {

      LOG.debug("browser:tvEverywhereLogin", "The TV Everywhere login of %s ended when another reading found the site linked.", name);

      break;
    }

    default: {

      assertNever(outcome);
    }
  }
}

/**
 * In-page read of a TV Everywhere login's page, walking the document and every open shadow root. It first reads the page's focus for a focus read, then removes every tag
 * an earlier read set, so each tag names what this read chose, and then answers what the page shows and tags what it chose with data-prismcast-tv-everywhere-login,
 * whose selectors TV_EVERYWHERE_LOGIN_TAG_SELECTORS holds. The search's scope a field read tags with data-prismcast-tv-everywhere-login-scope stands until the next
 * field read. Every element it reads counts only when it shows, by the product's shown test, a box of its own and checkVisibility's pass.
 *
 * - Focus: whether the element holding the page's focus, followed through each open shadow root's own active element, is the search box the last field read
 *   tagged.
 * - Field: whether a shown input is of type password or email, or holds "email" in its autocomplete, name or id, without regard to case.
 * - Control: the first shown control the rule names whose aria-label, link path, data-testid or text carries the rule's provider-out words, tagged control and
 *   scrolled into view at once. It is clear when the element painted at its center, read from its root node and through open shadow roots, is the control or
 *   inside it, so a control inside a dialog of its own takes its click. Otherwise a painted element inside a shown match of a vendor's detect selector is a
 *   cookie banner, and the nearest shown dialog enclosing the painted element, where it does not enclose the control, can be a terms prompt. A read handed
 *   the agree control a sign-in record declares reads it as one when it holds exactly one shown element that selector matches, which is tagged agree,
 *   whatever its words. Otherwise it is one when its rendered text names terms as a whole word and none of cookie, cookies, tracking, personal
 *   information, opt out, sign up or subscribe, it shows no input, select or textarea, no vendor selector matches it, encloses it or sits inside it, and it
 *   shows exactly one button, button role or link whose trimmed text is Agree or Continue, which is tagged agree. Anything else is other.
 * - Tile: a label is a shown a, button, button role, option role, link role or li element, or a shown img with an alt, read as its aria-label, title, rendered
 *   text and every image alt in it, case-folded with whitespace collapsed, and it names a provider when it equals one of the provider's names or opens with
 *   one as whole words. A label counts as a tile only when its element's nearest ancestor within the depth that holds a label naming another provider, or
 *   that ancestor's parent, holds labels naming at least three providers, and, where exactly one shown dialog holds labels naming three providers, only when
 *   it sits inside that dialog, more than one such dialog counting none; a label inside any other shown dialog, dialog role, alertdialog role or aria-modal
 *   element never counts. Once the provider's name is typed, a scoped read counts every label inside the
 *   search's scope instead. The pick tries the provider's names in order, within a name a label equal to it and then one opening with it, the shortest in each.
 *   A picked img that does not paint at its own center gives its place to its nearest a, button, button role, option role, link role or li ancestor within the
 *   depth where that ancestor is or holds the element painted there, as an image the pointer passes through to its control does; any other pick stays the
 *   tile. The read tags the tile, scrolled into view, and reads what covers it by the control's rule, the tile standing in the control's place, so a terms
 *   prompt over the tile has its agree control tagged. Ahead of the terms prompt's test, a tile read reads a provider confirmation: the nearest shown dialog, dialog
 *   role, alertdialog role or aria-modal element enclosing the painted element, else the one shown such element inside it, as an overlay holds its dialog,
 *   when it does not enclose the tile, shows no input, select or textarea, its rendered text holds "is <name> your tv provider", and it shows exactly one
 *   button or button role whose whole text is Yes and exactly one whose whole text is No, without regard to case. It is confirm, its Yes tagged confirm, where
 *   the name, case-folded with whitespace collapsed, equals one of the tile's provider's names, and decline, its No tagged decline, for every other name.
 * - Picker: for a picker read, whether any label counts as a tile by the tile's count above, its cluster and its dialog bounds included, with no tile asked and
 *   nothing tagged, so the wait for a start page that is the picker itself reads the picker as shown once a provider's tile counts. Any other read answers
 *   false.
 * - Search box: where a field read counts tiles and none of them is the provider's, the element every counted tile shares is level 0, and the read looks at it
 *   and each element above it through the depth, stopping at the picker's own element, its dialog or the body. A box is a shown input of type search or text,
 *   or of none, whose placeholder, aria-label or bound label holds provider or providers as a whole word, case-folded. The first level holding exactly one box
 *   tags it search and that level as the search's scope, level 0 standing in where that level is the body, and a level holding more than one ends the read
 *   with none.
 * - Google's pages: on the chooser, exactly one shown account entry, an element carrying data-identifier, enabled, tagged account; on the consent page,
 *   exactly one shown button or button role whose trimmed text is Continue and exactly one shown link, button, button role or link role whose trimmed text is
 *   Cancel, the nearest element above the Continue holding the Cancel within the levels given, and nothing shown anywhere on the page to fill in or choose, no
 *   input but a hidden one, no select, no textarea, no element whose contenteditable is set and not false and no element of checkbox, switch or radio role,
 *   the Continue tagged continue. No account entry's text or identifier is read, and no text leaves the page.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * and window globals. Exported so unit tests can run it against a synthetic DOM.
 * @param options - The declared agree control, the rule, the depth, the act on Google's pages, the picker read, the providers' names, the search read, the
 *   tile's provider and the cookie vendors. See TvEverywhereLoginReadOptions.
 * @returns What the page shows.
 */
export function readTvEverywhereLoginPage(options: TvEverywhereLoginReadOptions): TvEverywhereLoginPageReading {

  const { agree, control: rule, depth, google, picker, providers, search, tile, vendors } = options;

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  // A selector the page rejects as invalid matches nothing.
  const all = (selector: string): Element[] => roots.flatMap((root) => {

    try {

      return Array.from(root.querySelectorAll(selector));
    } catch {

      return [];
    }
  });

  const matches = (element: Element, selector: string): boolean => {

    try {

      return element.matches(selector);
    } catch {

      return false;
    }
  };

  // The focus is read before the tags are removed, since it is read against the search box the last field read tagged. It follows each open shadow root's own
  // active element, because the document's names only the outermost host holding the focus.
  let active: Nullable<Element> = document.activeElement;

  while(active?.shadowRoot?.activeElement) {

    active = active.shadowRoot.activeElement;
  }

  const focused = (search === "focus") && (active?.getAttribute("data-prismcast-tv-everywhere-login") === "search");

  for(const tagged of all("[data-prismcast-tv-everywhere-login]")) {

    tagged.removeAttribute("data-prismcast-tv-everywhere-login");
  }

  // The search's scope a field read tagged stands through the reads after the text, which count the labels inside it, until the next field read.
  if(search === "field") {

    for(const tagged of all("[data-prismcast-tv-everywhere-login-scope]")) {

      tagged.removeAttribute("data-prismcast-tv-everywhere-login-scope");
    }
  }

  // Whether a viewer sees an element: a box of its own and checkVisibility's pass, the test isAnySelectorRendered makes of a marker. A page function imports
  // nothing, so each writes the test out, and a row in blockedPage.test.ts holds their texts equal.
  const shown = (element: Element): boolean => {

    const box = element.getBoundingClientRect();

    return (box.width > 0) && (box.height > 0) && element.checkVisibility({ opacityProperty: true, visibilityProperty: true });
  };

  const tidy = (value: string): string => value.replace(/\s+/g, " ").trim();
  const textOf = (element: Element): string => tidy((element instanceof window.HTMLElement) ? element.innerText : element.textContent);

  // The element above another, the host of its shadow root where it is a root's top element.
  const parentOf = (element: Element): Nullable<Element> => {

    const root = element.getRootNode();

    return element.parentElement ?? ((root instanceof window.ShadowRoot) ? root.host : null);
  };

  const within = (ancestor: Element, element: Element): boolean => {

    for(let at: Nullable<Element> = element; at !== null; at = parentOf(at)) {

      if(at === ancestor) {

        return true;
      }
    }

    return false;
  };

  const field = all("input").some((input) => shown(input) && ([ "email", "password" ].includes((input as HTMLInputElement).type) ||
    /email/i.test([ input.getAttribute("autocomplete") ?? "", input.getAttribute("name") ?? "", input.id ].join(" "))));

  const fold = (value: string): string => tidy(value).toLowerCase();

  // Whether a label opens with a name as whole words: the name, then the label's end or a character that is no letter or digit.
  const opens = (label: string, name: string): boolean => {

    const folded = fold(name);

    return label.startsWith(folded) && ((label.length === folded.length) || /[^a-z0-9]/.test(label.charAt(folded.length)));
  };

  /* A site can ask over its picker whether the provider it names is the person's TV provider, its dialog inside an overlay painted over the whole page, so the
   * dialog is the nearest shown one enclosing the painted element, else the one shown inside it, the overlay's own. It is a provider confirmation when it does
   * not enclose the tile, shows nothing to fill in, asks "is <name> your tv provider", and shows exactly one Yes and exactly one No. Its Yes, tagged confirm,
   * is the act the tile would take, and answers only a name equal to one of the tile's provider's names, since a picker lists a provider's variants as tiles
   * of their own; its No, tagged decline, answers every other name, a provider PrismCast does not list among them. Anything else answers null, and the terms
   * prompt's test then reads only a dialog enclosing the painted element.
   */
  const confirmationOf = (painted: Element, target: Element, names: readonly string[]): Nullable<"confirm" | "decline"> => {

    const selector = "dialog, [role=dialog], [role=alertdialog], [aria-modal=true]";

    let dialog: Nullable<Element> = null;

    for(let at: Nullable<Element> = painted; (at !== null) && (dialog === null); at = parentOf(at)) {

      if(matches(at, selector) && shown(at)) {

        dialog = at;
      }
    }

    if(dialog === null) {

      const inside = all(selector).filter((element) => within(painted, element) && shown(element));

      dialog = (inside.length === 1) ? (inside[0] ?? null) : null;
    }

    if((dialog === null) || within(dialog, target)) {

      return null;
    }

    const question = dialog;
    const asked = /(^|[^a-z0-9])is (.+?) your tv provider/.exec(textOf(question).toLowerCase())?.[2] ?? null;
    const answer = (word: string): Element[] => Array.from(question.querySelectorAll("button, [role=button]")).filter((element) => shown(element) &&
      (textOf(element).toLowerCase() === word));
    const [ yes, ...moreYes ] = answer("yes");
    const [ no, ...moreNo ] = answer("no");
    const entries = Array.from(question.querySelectorAll("input, select, textarea")).some(shown);

    if(entries || (asked === null) || !yes || !no || (moreYes.length > 0) || (moreNo.length > 0)) {

      return null;
    }

    if(names.some((name) => fold(name) === fold(asked))) {

      yes.setAttribute("data-prismcast-tv-everywhere-login", "confirm");

      return "confirm";
    }

    no.setAttribute("data-prismcast-tv-everywhere-login", "decline");

    return "decline";
  };

  // The element painted at an element's center once it is scrolled into view, read from its root node and through open shadow roots, or null where nothing
  // paints there.
  const paintedAt = (target: Element): Nullable<Element> => {

    target.scrollIntoView({ behavior: "instant", block: "center" });

    const box = target.getBoundingClientRect();
    const x = box.x + (box.width / 2);
    const y = box.y + (box.height / 2);

    let painted = (target.getRootNode() as Document | ShadowRoot).elementFromPoint(x, y);

    while(painted?.shadowRoot) {

      const inner: Nullable<Element> = painted.shadowRoot.elementFromPoint(x, y);

      if((inner === null) || (inner === painted)) {

        break;
      }

      painted = inner;
    }

    return painted;
  };

  // What covers the link control or the provider's tile, once the read found it, read by one rule for every target a read finds.
  const coverOf = (target: Element): TvEverywhereLoginCover => {

    const painted = paintedAt(target);

    if(painted === null) {

      return "other";
    }

    if(within(target, painted)) {

      return "clear";
    }

    for(let at: Nullable<Element> = painted; at !== null; at = parentOf(at)) {

      const banner = at;

      if(vendors.some(({ detect }) => matches(banner, detect)) && shown(banner)) {

        return "banner";
      }
    }

    // A provider confirmation is read in a tile read alone, since its answer names the provider whose tile the read looks for.
    const confirmation = (tile === null) ? null : confirmationOf(painted, target, tile);

    if(confirmation !== null) {

      return confirmation;
    }

    let prompt: Nullable<Element> = null;

    for(let at: Nullable<Element> = painted; (at !== null) && (prompt === null); at = parentOf(at)) {

      if(matches(at, "dialog, [role=dialog], [role=alertdialog]") && shown(at)) {

        prompt = at;
      }
    }

    if((prompt === null) || within(prompt, target)) {

      return "other";
    }

    const promptElement = prompt;

    /* A terms prompt whose agree control the sign-in record declares takes that control's click whatever the prompt's words, ahead of the generic test below and
     * apart from its exclusions: a platform's legal prompt can name cookies, which the generic test refuses so a channel website never agrees to a cookie
     * prompt, and the record's declaration is what says this prompt is agreed to. The prompt holds exactly one shown match, read through the catching match,
     * so a selector the page rejects matches nothing and a prompt holding more than one takes no click.
     */
    const declared = (agree === null) ? [] : Array.from(promptElement.querySelectorAll("*")).filter((element) => matches(element, agree) && shown(element));

    if(declared.length === 1) {

      declared[0]?.setAttribute("data-prismcast-tv-everywhere-login", "agree");

      return "agree";
    }

    const words = textOf(promptElement).toLowerCase();
    const vendorSelectors = vendors.flatMap(({ detect, reject }) => [ detect, reject ]);
    const vendorMatched = vendorSelectors.some((selector) => {

      for(let at: Nullable<Element> = promptElement; at !== null; at = parentOf(at)) {

        if(matches(at, selector)) {

          return true;
        }
      }

      try {

        return promptElement.querySelector(selector) !== null;
      } catch {

        return false;
      }
    });
    const agrees = Array.from(promptElement.querySelectorAll("button, [role=button], a")).filter((element) => shown(element) &&
      /^(agree|continue)$/i.test(textOf(element)));
    const entries = Array.from(promptElement.querySelectorAll("input, select, textarea")).some(shown);
    const terms = /(^|[^a-z])terms([^a-z]|$)/.test(words) && !/(^|[^a-z])(cookies?|tracking|personal information|opt out|sign up|subscribe)([^a-z]|$)/.test(words);

    if(!terms || entries || vendorMatched || (agrees.length !== 1)) {

      return "other";
    }

    agrees[0]?.setAttribute("data-prismcast-tv-everywhere-login", "agree");

    return "agree";
  };

  let control: Nullable<TvEverywhereLoginCover> = null;

  if(rule !== null) {

    const patterns = Object.entries(rule.words.providerOut).map(([ key, source ]) => ({ key: key as "label" | "linkPath" | "testId" | "text",
      pattern: new RegExp(source, "i") }));

    const linkPathOf = (element: Element): string => {

      const href = element.getAttribute("href");

      if(href === null) {

        return "";
      }

      try {

        return new URL(href, window.location.href).pathname;
      } catch {

        return "";
      }
    };

    const linkControl = all(rule.controlSelector).filter(shown).find((element) => {

      const read = { label: tidy(element.getAttribute("aria-label") ?? ""), linkPath: linkPathOf(element), testId: tidy(element.getAttribute("data-testid") ?? ""),
        text: textOf(element).slice(0, rule.textLimit) };

      return patterns.some(({ key, pattern }) => (read[key] !== "") && pattern.test(read[key]));
    });

    if(linkControl) {

      linkControl.setAttribute("data-prismcast-tv-everywhere-login", "control");
      control = coverOf(linkControl);
    }
  }

  let pickerShown = false;
  let searchBox = false;
  let tileCover: Nullable<TvEverywhereLoginCover> = null;

  if((tile !== null) || picker) {

    const labels = all("a, button, [role=button], [role=option], [role=link], li, img[alt]").filter(shown).map((element) => {

      const label = fold([ element.getAttribute("aria-label") ?? "", element.getAttribute("title") ?? "", textOf(element),
        ...Array.from(element.querySelectorAll("img[alt]"), (image) => image.getAttribute("alt") ?? ""),
        (element.tagName === "IMG") ? (element.getAttribute("alt") ?? "") : "" ].join(" "));

      return { element, label, named: providers.flatMap((names, index) => names.some((name) => opens(label, name)) ? [index] : []) };
    }).filter(({ named }) => named.length > 0);

    const distinct = (container: Element): number => new Set(labels.filter(({ element }) => within(container, element)).flatMap(({ named }) => named)).size;
    const dialogs = all("dialog, [role=dialog], [role=alertdialog], [aria-modal=true]").filter((element) => shown(element) && (distinct(element) >= 3));

    // The picker's own element, the one dialog holding labels of three providers, or none for a picker drawn on the page; more than one such dialog counts no tile.
    const pickerDialog = (dialogs.length === 1) ? (dialogs[0] ?? null) : null;
    const scattered = dialogs.length > 1;

    // A label's cluster: its element's nearest ancestor within the depth holding a label that names a provider the label does not, or null when none does.
    const clusterOf = (entry: (typeof labels)[number]): Nullable<Element> => {

      let at = parentOf(entry.element);

      for(let level = 1; (at !== null) && (level <= depth); level++) {

        const container = at;

        if(labels.some((other) => (other !== entry) && other.named.some((index) => !entry.named.includes(index)) && within(container, other.element))) {

          return container;
        }

        at = parentOf(container);
      }

      return null;
    };

    // A label inside a shown dialog other than the picker's own is never a tile, so the image a site's question shows of the provider it asks about is never
    // taken for that provider's tile.
    const asides = all("dialog, [role=dialog], [role=alertdialog], [aria-modal=true]").filter((element) => (element !== pickerDialog) && shown(element));

    const counted = labels.filter((entry) => {

      const cluster = clusterOf(entry);
      const above = (cluster === null) ? null : parentOf(cluster);

      if(scattered || (cluster === null) || ((pickerDialog !== null) && !within(pickerDialog, entry.element)) ||
        asides.some((aside) => within(aside, entry.element))) {

        return false;
      }

      return (distinct(cluster) >= 3) || ((above !== null) && (distinct(above) >= 3));
    });

    // A picker read answers whether the page shows the picker by this count alone, whatever the tile, the cluster and the dialog bounds deciding as they do
    // for a tile, so a page holding a lone provider's label, or the picker drawn twice, shows none.
    pickerShown = picker && (counted.length > 0);

    // Once the provider's name is typed, a label counts by sitting inside the search's scope the field read tagged, the level it found the box at, since the
    // results belong to the box they were typed into: the list the search leaves can hold the provider's tile alone, and a page can draw its results beside the
    // tiles rather than in their place.
    const scope = (search === "scoped") ? (all("[data-prismcast-tv-everywhere-login-scope]")[0] ?? null) : null;
    const tiles = (search === "scoped") ? labels.filter(({ element }) => (scope !== null) && within(scope, element)) : counted;

    /* A picker can draw a tile as an image the pointer passes through to the control holding it, so the image, whose label alone equals the provider's name and
     * wins the pick, is not what paints at its own center. Such an image gives the tile's place to its nearest a, button, button role, option role, link role or
     * li ancestor within the depth where that ancestor is or holds what paints there, so the tag and the click land on the control a person's pointer reaches.
     * An image that paints at its own center stays the tile, and so does one whose painted element sits outside that ancestor, its cover read as it stands.
     */
    const tileOf = (element: Element): Element => {

      const painted = (element.tagName === "IMG") ? paintedAt(element) : null;

      if((painted === null) || within(element, painted)) {

        return element;
      }

      let at = parentOf(element);

      for(let level = 1; (at !== null) && (level <= depth); level++) {

        const container = at;

        if(matches(container, "a, button, [role=button], [role=option], [role=link], li")) {

          return within(container, painted) ? container : element;
        }

        at = parentOf(container);
      }

      return element;
    };

    // A read asking no tile picks none.
    for(const name of tile ?? []) {

      const folded = fold(name);
      const tiers = [ tiles.filter(({ label }) => label === folded), tiles.filter(({ label }) => (label !== folded) && opens(label, name)) ];
      const chosen = tiers.map((tier) => tier.toSorted((a, b) => a.label.length - b.label.length)[0]).find((entry) => entry !== undefined);

      if(chosen) {

        const tileElement = tileOf(chosen.element);

        tileElement.setAttribute("data-prismcast-tv-everywhere-login", "tile");
        tileCover = coverOf(tileElement);

        break;
      }
    }

    // A picker showing no tile of the provider offers its search box, read outward from the element every counted tile shares, as level 0, through the depth, and
    // never past the picker's own element, its dialog or the page's body, so a box outside a picker drawn in a dialog is never read.
    if((search === "field") && (tileCover === null) && (counted.length > 0)) {

      const encloses = (container: Element): boolean => counted.every(({ element }) => within(container, element));

      let shared = counted[0]?.element ?? null;

      while((shared !== null) && !encloses(shared)) {

        shared = parentOf(shared);
      }

      // A box is a shown input of type search or text, or of none, whose placeholder, aria-label or bound label names a provider as a whole word, so a site's
      // own search, a ZIP code field or a newsletter field is never one.
      const boxes = all("input").filter((input) => {

        const type = input.getAttribute("type")?.toLowerCase() ?? null;
        const words = [ input.getAttribute("placeholder") ?? "", input.getAttribute("aria-label") ?? "",
          ...Array.from((input as HTMLInputElement).labels ?? [], (label) => textOf(label)) ].join(" ").toLowerCase();

        return shown(input) && ((type === null) || (type === "search") || (type === "text")) && /(^|[^a-z0-9])providers?([^a-z0-9]|$)/.test(words);
      });

      const bound = pickerDialog ?? document.body;

      let at = shared;

      /* The first level holding exactly one box gives it and becomes the search's scope, and a level holding more than one gives none. A box first held at the
       * body leaves level 0 as the scope, since the body holds every label the page shows and a read after the text counting there would count the whole page.
       */
      for(let level = 0; (at !== null) && (level <= depth); level++) {

        const container = at;
        const held = boxes.filter((box) => within(container, box));

        if(held.length > 0) {

          if(held.length === 1) {

            held[0]?.setAttribute("data-prismcast-tv-everywhere-login", "search");
            ((container === document.body) ? shared : container)?.setAttribute("data-prismcast-tv-everywhere-login-scope", "");
            searchBox = true;
          }

          break;
        }

        if(container === bound) {

          break;
        }

        at = parentOf(container);
      }
    }
  }

  let googleAct = false;

  if(google?.act === "account") {

    // Google's chooser: exactly one account entry shown, and that one enabled. Nothing of the entry is read but whether it shows and is enabled.
    const entries = all("[data-identifier]").filter(shown);
    const [entry] = entries;

    if((entries.length === 1) && entry && ((entry as Partial<HTMLButtonElement>).disabled !== true) && (entry.getAttribute("aria-disabled") !== "true")) {

      entry.setAttribute("data-prismcast-tv-everywhere-login", "account");
      googleAct = true;
    }
  }

  if(google?.act === "continue") {

    // Google's consent page: exactly one Continue button and exactly one Cancel control, the nearest element above the Continue holding the Cancel within the
    // levels given. The read takes no word of the site, since the try ties the page to the site being linked by reading it only on a login host the provider
    // declares and only while the try has not taken Continue.
    const exactly = (selector: string, text: string): Element[] => all(selector).filter((element) => shown(element) && (textOf(element) === text));
    const [ next, ...moreNext ] = exactly("button, [role=button]", "Continue");
    const [ cancel, ...moreCancel ] = exactly("a, button, [role=button], [role=link]", "Cancel");

    // Continue is tagged only where the page shows nothing to fill in or choose, read over the whole page: an input but a hidden one, a select, a textarea, an
    // element whose contenteditable is set and not false, or an element of checkbox, switch or radio role. A consent page showing any of them asks for more
    // than Continue, so the try reads it as the provider's login page. A hidden input asks a viewer for nothing, so the read leaves it aside by its type, and an
    // element editable only through an editable ancestor counts through that ancestor, which carries the attribute itself. The read runs last, once every other
    // condition holds, so a page that fails one walks nothing more.
    const asksForMore = (): boolean => all("input").some((input) => ((input as HTMLInputElement).type !== "hidden") && shown(input)) ||
      all("select, textarea, [role=checkbox], [role=radio], [role=switch]").some(shown) ||
      all("[contenteditable]").some((element) => (element.getAttribute("contenteditable")?.toLowerCase() !== "false") && shown(element));

    let beside = false;

    if(next && cancel && (moreNext.length === 0) && (moreCancel.length === 0)) {

      let above = parentOf(next);

      for(let level = 1; !beside && (above !== null) && (level <= google.levels); level++) {

        beside = within(above, cancel);
        above = parentOf(above);
      }
    }

    if(next && beside && !asksForMore()) {

      next.setAttribute("data-prismcast-tv-everywhere-login", "continue");
      googleAct = true;
    }
  }

  return { control, field, focused, google: googleAct, picker: pickerShown, searchBox, tile: tileCover };
}
