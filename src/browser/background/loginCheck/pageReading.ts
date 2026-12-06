/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageReading.ts: A site's and a sign-in row's page readings, and the startup pass over flagged rows.
 */

import { LOG, assertNever, runOutsideStreamContext } from "../../../utils/index.ts";
import { LOG_IN_REMEDY, answerLoginCheck, browserCannotRead, newestChecks, tellLoginCheck } from "./providerCheck.ts";
import type { LinkReading, LinkWatch } from "../../signIn/linkReading.ts";
import type { Nullable, ResolvedChannel, SignIn, SignInReading, SignInSubject } from "../../../types/index.ts";
import { PRECACHE_DELAY, updateSchedule } from "../precacheSchedule.ts";
import type { SignInMarkers, SignInWatchAnswer } from "../../signIn/signInState.ts";
import { awaitBackgroundPageNotice, checkWaitDeadline, heldPageWaitMs, isBackgroundPageHeld, withBackgroundPage } from "../backgroundPage.ts";
import { clearSignInNeedsLogin, getSignInState, getSubjectsNeedingLogin, liftTvEverywhereLoginEnd } from "../../../config/services/health/signInHealth.ts";
import { declaredMarkers, recordSignInVerdict, watchSignInPage } from "../../signIn/signInState.ts";
import { getProfilePicker, getSiteAskPages, isChannelWebsite } from "../../../config/services/services.ts";
import { isDomainStreaming, isSignInInUse } from "../../tuning/channelSelection.ts";
import type { Page } from "puppeteer-core";
import type { PrecachingDeps } from "../precachingDeps.ts";
import type { SignInStateEntry } from "../../../config/services/health/healthRecords.ts";
import { advanceReadOrder } from "../readOrder.ts";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { isDeepStrictEqual } from "node:util";
import { isLoginOnScreen } from "../../window/loginMode.ts";
import { loadDocument } from "../../page/navigation.ts";
import { warnOfUnreadMarkers } from "../lineup/outcome.ts";
import { watchLinkAnswers } from "../../signIn/linkReading.ts";

/* A login no guide answers for queues no check, and its end still starts the run of the picks the session held. The end reads the login's own page instead,
 * once and beside any read holding the guard. A sign-in row's login, of a record no provider's module names, is read whatever its login state, on the page of
 * the first channel listed with a source of the record and held under the record's id, so an automatic login of the record and the reading see each other's page.
 * It tells the check's observer Checking and its verdict as a guide read's check does and answers through the same newest-check rule, a reading that finds the
 * service logged in or logged out records that verdict whatever the entry reads as it lands, as a guide read's check records its walk, and one that cannot tell
 * clears the flag for a person's check while the entry stands as the check found it. It arms no re-attempt. Its reads look for the record's declared markers, signed in
 * and signed out, and a reading that ends unconfirmed on the listed channel's loaded page with no marker and no sign-in control warns that the service may have changed
 * them. A person's check of a site no record holds reads the site whatever its state, held under its domain and telling no observer: a reading that finds the site
 * logged in marks the site verified, one that cannot tell clears any flag as a dismissal would and lifts any end, and one that finds it logged out leaves the
 * state and any end standing, each only on the state it found standing. Only a record's or a site's newest reading answers.
 *
 * Each launch reads once more the page of every sign-in row flagged as needing login, through the startup pass the ready observer arms with
 * armFlaggedRowReading, so a flag that stood across a restart or a relaunch is read again with nothing typed and the automatic login its mark arms can run.
 * The pass fires a settle delay after the launch, reads each flagged row in use in turn on its listed channel's page, held under the record's id beside any read
 * holding the guard, stands aside for another page of the record or a reading of the record in progress, and records what it reads through the sign-in
 * state writer alone, in lines of its own: it tells no observer, lifts no attempt record and clears no flag a reading cannot decide. A launch ends the pass
 * the launch before it left running, its reading in flight with it, and so does the shutdown's stop, so each launch reads a flagged row once, in its own pass.
 */

/* The page readings in progress, each held as the controller that ends the reading: a sign-in row's check or the startup pass's reading of a flagged row under its
 * record's id, and under a site's domain, for a site no record holds, a site's check after its login window closed or the background check's reading of the site's
 * link. A check under a key aborts the reading standing here and takes its place, so only a key's newest reading answers, while the startup pass and the
 * background check stand aside for a reading in progress and take a key only when it is free. A startup pass reading and a background check's reading each hold a
 * controller of their own here, apart from their pass's or check's, so a check under the key ends that one reading while the pass or the background check goes
 * on. A reading drops its controller at its own end while that controller is still its key's, a startup pass reading drops it as well the moment its pass
 * ends, and stopPrecaching aborts and drops every one. The readings live in memory alone, so a restart drops a reading in progress and leaves the flag it would
 * have read standing.
 */
export const siteReadings = new Map<string, AbortController>();

/* The controller of the startup pass in progress, or null while no pass runs. A launch's arm and stopPrecaching end it, which ends the pass's reading in flight
 * and stops its loop at its next turn, and clear it. The pass clears it at its end while it is still the one standing, so a pass a later launch started keeps
 * its own.
 */
let flaggedRowPass: Nullable<AbortController> = null;

/**
 * What a site's login check holds from its request to its answer.
 */
interface SiteLoginCheck {

  // The controller that ends the check's reading, the one siteReadings holds under the domain while the check is the domain's newest.
  readonly controller: AbortController;

  // The injected dependencies the check runs on.
  readonly deps: PrecachingDeps;

  // The domain of the site whose login window closed, which keys its needs-login flag.
  readonly domain: string;

  // The site's state entry as the request found it, the one entry the check answers on, none among it.
  readonly stood: Nullable<SignInStateEntry>;
}

/**
 * Reads whether a page reading of a login cannot open its page: a login is on screen, a stream holds a page on the domain the reading reads, or no
 * browser is connected or the connected one is impaired. A login on screen is a start made after the one that ended, whose tab strip a reading's tab would
 * appear in, a stream's page would contend with the reading's for the session, and the page helper's acquisition would launch a browser that is gone or hold
 * off an impaired one's repair. A reading reads these in the turn it opens its page, so no await lies between them and the acquisition.
 * @param domain - The domain the reading reads: a sign-in row's record's domain, or a site's domain.
 * @param deps - The injected dependencies.
 * @returns True when the reading cannot open its page.
 */
function pageReadingBlocked(domain: string, deps: PrecachingDeps): boolean {

  return isLoginOnScreen() || isDomainStreaming(domain, deps) || browserCannotRead(deps);
}

/**
 * Checks the login of a site no sign-in record holds after its login window closed, by reading the site's own page, whatever the site's state, so a person's login
 * verifies a site no tune has verified, and a TV Everywhere login's end the site's link entry holds is lifted by that login unless the check reads the site still
 * unlinked. The check takes the site's state entry as the one it answers on and aborts any older reading of the site, so only the newest reading answers. Then, in the
 * request's own turn, it answers that it cannot tell, with no page opened, when pageReadingBlocked reads the domain blocked or no channel lists a source on the domain
 * under a tag the running list enables. Otherwise it reads the listed channel's page through readSitePage, held under the domain, and answers what the reading found
 * through answerSiteLoginCheck, telling no login check observer. A channel website's own network answer on its TV provider link answers in place of its page's reading
 * wherever one decided, since a linked page can show its link control and an unlinked one can play a preview.
 *
 * The check takes no part in the requested reads' guard: it answers one person's act, and a background page of its kind already runs beside a walk, as a session
 * renewal's does. Its gates are read once, at the request, so a stream that starts on the domain during the reading leaves it running, as a renewal reads its
 * own gates once at its fire, and a login session started meanwhile leaves it running as it leaves a walk. A sign-in row's check is this check keyed on the
 * record, through checkRowLogin.
 * @param domain - The domain of the site whose login window closed.
 * @param deps - The injected dependencies.
 */
export function checkSiteLogin(domain: string, deps: PrecachingDeps): void {

  const site: SignInSubject = { domain, kind: "site" };
  const stood = getSignInState(site);

  siteReadings.get(domain)?.abort();

  const check: SiteLoginCheck = { controller: new AbortController(), deps, domain, stood };

  siteReadings.set(domain, check.controller);

  const channel = deps.readListedSubjectChannels().sites.get(domain) ?? null;

  if((channel === null) || pageReadingBlocked(domain, deps)) {

    answerSiteLoginCheck(check, { verdict: "unconfirmed" });

    return;
  }

  // The site's own answer on its TV provider link decides where it read one, and the page's reading otherwise. A reading the check's signal ended answers nothing,
  // whatever the site answered before then.
  void readSitePage({ channel, deps, domain, holder: domain, markers: { signedIn: [], signedOut: [] }, signal: check.controller.signal }).then(({ link, reading }) => {

    answerSiteLoginCheck(check, ((reading === null) || (link === null)) ? reading : { verdict: link.verdict });
  });
}

/**
 * Options for readSitePage().
 */
interface ReadSitePageOptions {

  // The listed channel whose page the reading loads, which says whether the site is a channel website.
  readonly channel: ResolvedChannel;

  // The injected dependencies the reading runs on.
  readonly deps: PrecachingDeps;

  // The registrable domain the reading reads, a sign-in row's record's domain or a site's domain, the domain a landing under the site's declared route picker has to
  // be on to read as signed in.
  readonly domain: string;

  // What the reading's page is held under: a sign-in row's record id, or a site's domain.
  readonly holder: string;

  // The markers the reading looks for: a sign-in row's record's declared ones, and none for a site no record holds.
  readonly markers: SignInMarkers;

  // Ends the reading, which closes its page and answers a null reading.
  readonly signal: AbortSignal;
}

/**
 * What readSitePage answers: the page watch's answer, and beside it the site's own network answer on its TV provider link.
 */
interface SitePageAnswer extends SignInWatchAnswer {

  // The latest reading the site's own answers gave of its TV provider link over the page's life, or null for a site that is no channel website, whose answers
  // are never read, and for a page none of whose answers decided.
  readonly link: Nullable<LinkReading>;
}

/**
 * What the work of a page session withSitePage opens is handed.
 */
interface SitePageSession {

  // The watch over the site's own network answers on its TV provider link, reading from before the page's load until the work has answered, or null for a
  // site that is no channel website, whose answers are never read.
  readonly links: Nullable<LinkWatch>;

  // The page, its load sent and not awaited.
  readonly page: Page;
}

/**
 * Options for withSitePage().
 */
interface SitePageOptions<T> {

  // The listed channel whose page the session loads, which says whether the site is a channel website.
  readonly channel: ResolvedChannel;

  // The injected dependencies the session runs on.
  readonly deps: PrecachingDeps;

  // What the session's page is held under: a sign-in row's record id, or a site's domain.
  readonly holder: string;

  // Ends the session, which closes its page.
  readonly signal: AbortSignal;

  // The work the session runs on the page once its load is sent.
  readonly work: (session: SitePageSession) => Promise<T>;
}

/**
 * Opens a page of a listed channel for a reading of its site and answers what the work read there: the one page session a site's login check, a sign-in row's
 * check, the startup pass and the background check of linked channel websites share. The page is held under the holder through withBackgroundPage and opened
 * with no overlay poll, since a reading only reads it. A channel website's page has its network answers watched for the site's own answer on its TV provider
 * link from before its load is sent, so an answer the load brings is never missed. The load is sent and not awaited, so the work's reads follow the page as it
 * draws and a page whose load runs long is still read, and a load that fails, stalled or cut short by the page's close, has its rejection caught here. A session
 * that throws before its work has answered, its browser acquisition or its page's opening among them, answers nothing, and a throw from the session's cleanup
 * after the work has answered leaves the work's answer. Never rejects.
 * @param options - The channel, the holder, the signal, the dependencies and the work. See SitePageOptions.
 * @returns The work's answer, or undefined when the session threw before the work answered.
 */
export async function withSitePage<T>({ channel, deps, holder, signal, work }: SitePageOptions<T>): Promise<T | undefined> {

  const { url } = channel;

  // What the work answered, set as it answers and left undefined when the session throws before then.
  let answer: T | undefined;

  try {

    await withBackgroundPage({ holder, signal, url, waitUntil: null, work: async ({ page }): Promise<void> => {

      // The work is awaited inside the watch's scope, so the watch reads until the work has answered.
      using links = isChannelWebsite(channel) ? watchLinkAnswers({ clock: deps.clock, page }) : null;

      void loadDocument(page, url, { clock: deps.clock, readiness: "domcontentloaded" }).catch(() => { /* The work reads the page however its load ends. */ });

      answer = await work({ links, page });
    } }, deps);
  } catch {

    // A throw before the work answered leaves no answer, and one from the session's cleanup after it leaves the work's.
  }

  return answer;
}

/**
 * Reads the page of a login's listed channel for its login check and answers what the reading found, the one page reading a site's check and a sign-in row's
 * check share, on the page session withSitePage opens. The watch's wait runs from the load's start, so a page whose load runs long is still read within the
 * watch's span. The watch reads the page by the site's declared ask pages and profile picker, each read from the config layer by the channel's address, by
 * whether the listed channel is a channel website, and by the declared markers it is handed. A session that throws before its work has read the page answers
 * that it cannot tell, with no view read, and a throw from the session's cleanup after the work has answered leaves what the work read, so a reading that finds
 * the site logged out stands whatever the cleanup does. Never rejects.
 *
 * A channel website's reading also answers, beside the page's reading, the latest the site's own answers decided on its TV provider link by the time the page
 * watch answers. Which of the two a check takes is the check's to say: a site's check takes the site's own answer, and a sign-in row's check reads its page alone.
 * @param options - The channel, the domain, the holder, the markers, the signal and the dependencies. See ReadSitePageOptions.
 * @returns The watch's answer: its reading, null when the signal ended the watch before it answered, and the view of its final read, null when that read
 *   failed or none was taken; and the site's own answer on its link, null when none decided or the site is no channel website.
 */
async function readSitePage({ channel, deps, domain, holder, markers, signal }: ReadSitePageOptions): Promise<SitePageAnswer> {

  const { url } = channel;
  const answer = await withSitePage({ channel, deps, holder, signal, work: async ({ links, page }): Promise<SitePageAnswer> => {

    const watched = await watchSignInPage(page, { askPages: getSiteAskPages(url), channelWebsite: isChannelWebsite(channel), clock: deps.clock, domain,
      markers, picker: getProfilePicker(url)?.picker, signal });

    return { ...watched, link: links?.latest() ?? null };
  } });

  return answer ?? { last: null, link: null, reading: { verdict: "unconfirmed" } };
}

/**
 * Answers a site's login check with what its reading found. Every answer first drops the check's controller while it is still its site's, and answers nothing
 * when it is not, a newer reading or the shutdown's stop having ended it, when the reading was ended before it answered, or once a graceful shutdown has begun.
 * Then it writes only while the site's state entry still stands as the check found it, so a flag raised again or dismissed during the reading takes no write.
 * A confirmed reading marks the site verified through the sign-in state writer, which lifts any TV Everywhere login's end with it. A reading that cannot tell clears any
 * flag and lifts any TV Everywhere login's end: the person's close acts as a dismissal acts, and no verdict is written, so the next page of the site that shows its wall
 * raises the flag again and a TV Everywhere login may follow it. A logged-out reading writes nothing, so the flag and any end stand. A sign-in row's check answers
 * through answerRowLoginCheck instead, which records a logged-out reading and answers the login check observer.
 * @param check - The site's login check.
 * @param reading - What the reading found, or null when the reading was ended before it answered.
 */
function answerSiteLoginCheck({ controller, deps, domain, stood }: SiteLoginCheck, reading: Nullable<SignInReading>): void {

  const newest = siteReadings.get(domain) === controller;

  if(newest) {

    siteReadings.delete(domain);
  }

  const site: SignInSubject = { domain, kind: "site" };

  if(!newest || (reading === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(site), stood)) {

    return;
  }

  switch(reading.verdict) {

    case "confirmed": {

      recordSignInVerdict(site, reading);

      break;
    }

    case "loggedOut": {

      break;
    }

    case "unconfirmed": {

      clearSignInNeedsLogin(site);
      liftTvEverywhereLoginEnd(site);

      break;
    }

    default: {

      assertNever(reading);
    }
  }
}

/**
 * What a sign-in row's login check holds from its request to its answer.
 */
interface RowLoginCheck {

  // The controller that ends the check's wait and its reading, the one siteReadings holds under the record's id while the check is the record's newest.
  readonly controller: AbortController;

  // The injected dependencies the check runs on.
  readonly deps: PrecachingDeps;

  // The check's identity, its request's order, which newestChecks holds as the record's newest check until a newer check of the record is requested.
  readonly order: number;

  // The sign-in row's record whose login the check reads.
  readonly signIn: SignIn;

  // The record's state as the request found it, the one entry a reading that cannot tell clears.
  readonly stood: Nullable<SignInStateEntry>;
}

/**
 * Checks the login of a sign-in row, a record no provider's module names, by reading the page of the first channel listed with a source of the record: the
 * site's check keyed on the record, run whatever the record's entry reads. The request takes the next order as the record's newest check, as queueLoginChecks
 * does for a provider, so every earlier check of the record answers nothing more, and aborts any older reading under the record's id, taking its place in
 * siteReadings. Then, in the request's own turn, it answers unconfirmed, telling no Checking and opening no page, when pageReadingBlocked reads the record's
 * domain blocked or no channel lists a source of the record under a tag the running list enables. Otherwise it tells the check's observer Checking and reads the
 * page through readRowPage.
 *
 * The check takes no part in the requested reads' guard, as a site's check takes none, and arms no re-attempt, since no read of a guide answers a row.
 * @param options - The check's kind and record.
 * @param options.automatic - Whether the check is of the automatic kind, which an automatic login's submit requests.
 * @param options.signIn - The sign-in row's record.
 * @param deps - The injected dependencies.
 */
export function checkRowLogin({ automatic, signIn }: { automatic: boolean; signIn: SignIn }, deps: PrecachingDeps): void {

  const { domain, id } = signIn;
  const order = advanceReadOrder();

  newestChecks.set(id, { answered: false, automatic, order });
  siteReadings.get(id)?.abort();

  const check: RowLoginCheck = { controller: new AbortController(), deps, order, signIn, stood: getSignInState({ id, kind: "signIn" }) };

  siteReadings.set(id, check.controller);

  const channel = deps.readListedSubjectChannels().signIns.get(id) ?? null;

  if((channel === null) || pageReadingBlocked(domain, deps)) {

    answerRowLoginCheck(check, { verdict: "unconfirmed" });

    return;
  }

  tellLoginCheck(signIn, "checking");
  void readRowPage(check, channel);
}

/**
 * Reads a sign-in row's page for its login check once no other page of the record is open, and answers what the reading found. While a page is held under the
 * record's id, an automatic login's attempt or an older reading among them, the check waits for the record's notice under its own controller, so a newer check
 * or the shutdown's stop ends the wait and the check answers nothing. Its deadline is the later of heldPageWaitMs from its first held finding and
 * heldPageWaitMs past the end a page of the record declared, read at each turn, so it waits through the record's automatic login, which declares its cap,
 * where a channel browser read beside that login can fail busy, and a lapse answers unconfirmed. After each notice it reads its gates again in the turn it
 * would open its page - the shutdown, the browser, a login on screen, a stream on the record's domain and the held state - answering unconfirmed when one fails and
 * waiting again on a page held anew, so no await lies between its last read of the browser and the page helper's acquisition, and a check never launches a
 * browser. The page is held under the record's id, so an automatic login of the record and the reading see each other's page. The reading looks for the
 * record's declared markers, signed in and signed out, and once the check has answered, warnOfUnreadMarkers reads what the reading's last view carried. Never rejects.
 * @param check - The row's login check.
 * @param channel - The first channel listed with a source of the record, whose page the reading loads.
 */
async function readRowPage(check: RowLoginCheck, channel: ResolvedChannel): Promise<void> {

  const { controller: { signal }, deps, signIn } = check;
  const { domain, id } = signIn;

  // The check's own bound, heldPageWaitMs from its first held finding, so the turns each notice runs again spend one bound. Each turn waits to the later of it
  // and heldPageWaitMs past the end the record's open pages declared, read afresh, since that end leaves with the last of those pages.
  let bound: Nullable<number> = null;

  while(isBackgroundPageHeld(id)) {

    bound ??= deps.clock.monotonic() + heldPageWaitMs();

    const deadline = checkWaitDeadline(id, bound);

    // A wait that rejects other than by the check's own abort says nothing of the record's page, so it reads as a lapse.
    // eslint-disable-next-line no-await-in-loop
    const noticed = await awaitBackgroundPageNotice(id, { clock: deps.clock, signal, timeoutMs: Math.max(0, deadline - deps.clock.monotonic()) })
      .catch((): boolean => false);

    // A lapse and an abort can land together, so the check's own signal decides first: a newer check of the record or the shutdown's stop ended the wait.
    if(signal.aborted) {

      answerRowLoginCheck(check, null);

      return;
    }

    if(!noticed || deps.isGracefulShutdown() || pageReadingBlocked(domain, deps)) {

      answerRowLoginCheck(check, { verdict: "unconfirmed" });

      return;
    }
  }

  const answer = await readSitePage({ channel, deps, domain, holder: id, markers: declaredMarkers(signIn), signal });

  answerRowLoginCheck(check, answer.reading);
  warnOfUnreadMarkers(signIn, channel.url, answer);
}

/**
 * Answers a sign-in row's login check with what its reading found. Every answer first drops the check's controller while it is still the record's, and
 * answers nothing when it is not, a newer check of the record or the shutdown's stop having ended it, when the reading was ended before it answered, or once a
 * graceful shutdown has begun. Then the reading goes to the sign-in state writer whatever the entry reads as it lands, as a guide read's check records its walk,
 * so a confirmed reading marks the record verified and a logged-out one marks it needing login. A reading that cannot tell writes no verdict and clears the
 * flag for a person's check alone, the person's close acting as a dismissal acts, and only while the entry stands as the check found it, so a flag raised again
 * during the reading stands. The answer goes out through answerLoginCheck in the page's lines, the one path a provider's check answers through, which lifts the
 * record of an automatic login attempt for a confirmed answer and tells the check's observer, and arms no re-attempt.
 * @param check - The row's login check.
 * @param reading - What the reading found, or null when the reading was ended before it answered.
 */
function answerRowLoginCheck({ controller, deps, order, signIn, stood }: RowLoginCheck, reading: Nullable<SignInReading>): void {

  const { id } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const newest = siteReadings.get(id) === controller;

  if(newest) {

    siteReadings.delete(id);
  }

  if(!newest || (reading === null) || deps.isGracefulShutdown()) {

    return;
  }

  recordSignInVerdict(subject, reading);

  if((reading.verdict === "unconfirmed") && (newestChecks.get(id)?.automatic === false) && isDeepStrictEqual(getSignInState(subject), stood)) {

    clearSignInNeedsLogin(subject);
  }

  answerLoginCheck(signIn, order, reading.verdict, "page");
}

/**
 * Reports whether a sign-in record is a sign-in row, a record no provider's module names, which has no guide to read and whose login a reading of its page
 * alone tells.
 * @param signIn - The sign-in record.
 * @param deps - The injected dependencies, whose lookup of a module by a record's id decides.
 * @returns True when no provider's module names the record.
 */
function isSignInRow(signIn: SignIn, deps: PrecachingDeps): boolean {

  return deps.getProviderForSignIn(signIn.id) === undefined;
}

/**
 * Arms the startup pass, which reads once the page of every sign-in row flagged as needing login, so a flag that stood across a restart or a relaunch is read
 * again with nothing typed and the automatic login its mark arms can run. The ready observer calls it at each launch, after the launch's request, and it returns
 * at once during a graceful shutdown, arming nothing. Otherwise it first ends the pass the launch before it left running, whose reading in flight reads a page
 * that died with the browser before this one and whose loop would go on to its later rows beside this launch's pass. The end frees that reading's key at once,
 * so the ended reading answers nothing, and stops the loop at its next turn, so every row is this launch's to read, once. It then arms the startup pass's slot a
 * settle delay out on the dependencies' clock, which the cycle the launch requested shares, so the pass fires after that cycle's and after the supervisor
 * publishes the browser.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 */
export function armFlaggedRowReading(deps: PrecachingDeps = defaultPrecachingDeps): void {

  if(deps.isGracefulShutdown()) {

    return;
  }

  stopFlaggedRowPass();

  /* The pass is the process's work rather than any stream's: a launch is usually requested by a stream's tune, so this timer is often armed inside that tune's
   * stream context, and its callback runs outside it, as the cycle's does. Writing the slot disposes the pass an earlier launch armed, so one pass fires, and the
   * fire clears its own slot before it reads.
   */
  const timer = deps.clock.schedule(() => runOutsideStreamContext(() => {

    updateSchedule({ flaggedRows: null });
    void readFlaggedRows(deps);
  }), PRECACHE_DELAY);

  updateSchedule({ flaggedRows: { timer } });
}

/**
 * Ends the startup pass in progress, its reading in flight with it, and clears the pass's controller, so its loop stops at its next turn. Safe to call when no
 * pass runs.
 */
export function stopFlaggedRowPass(): void {

  flaggedRowPass?.abort();
  flaggedRowPass = null;
}

/**
 * The startup pass: reads in turn the page of each sign-in row among the sign-in records getSubjectsNeedingLogin answers, the records that isSignInRow holds. The pass
 * stands its controller in flaggedRowPass from its start and clears it at its end while it is still the one standing. Each turn stops the pass once a shutdown has begun
 * or its pass has been ended, and passes silently a record its turn finds unflagged or flagged with an ask, since a reading of its page answers no ask, or one not in
 * use. It passes with a debug line a record the turn finds it cannot read, by flaggedRowChannel, and otherwise takes the record's entry as it stands, holds a fresh
 * controller of the reading's own in siteReadings under the record's id, reads the listed channel's page through readSitePage on that controller's signal joined with the
 * pass's, held under the record's id with its declared markers, and answers through answerFlaggedRowReading. So a check ends the one reading and the pass goes on, while
 * the pass's end ends the reading and the loop together and drops the reading's key at once while it is still the reading's, so the ended reading answers nothing,
 * whatever it read. A turn reads its gates and calls readSitePage with nothing awaited between them, so the pass never launches a browser. The pass takes no part in the
 * guard and reads beside any walk and beside streams on other domains, as a row's check does: its one stream gate is pageReadingBlocked's, on the row's own domain.
 * @param deps - The injected dependencies.
 */
async function readFlaggedRows(deps: PrecachingDeps): Promise<void> {

  const pass = new AbortController();

  flaggedRowPass = pass;

  try {

    const rows = getSubjectsNeedingLogin().flatMap((subject) => ((subject.kind === "signIn") ? (deps.getSignIn(subject.id) ?? []) : []))
      .filter((signIn) => isSignInRow(signIn, deps));

    for(const signIn of rows) {

      if(deps.isGracefulShutdown() || pass.signal.aborted) {

        return;
      }

      const { domain, id, name } = signIn;
      const stood = getSignInState({ id, kind: "signIn" });

      if((stood?.status !== "needsLogin") || (stood.ask !== undefined) || !isSignInInUse(signIn)) {

        continue;
      }

      const turn = flaggedRowChannel(signIn, deps);

      if("skip" in turn) {

        LOG.debug("precache", "The page of %s is left unread as Chrome started, since %s.", name, turn.skip);

        continue;
      }

      const controller = new AbortController();

      // The pass's end drops the reading's key at once, while the key is still the reading's, so the ended reading's answer finds it gone and answers nothing,
      // whether the end reached the reading while its page opened or after its watch answered.
      const dropKey = (): void => {

        if(siteReadings.get(id) === controller) {

          siteReadings.delete(id);
        }
      };

      siteReadings.set(id, controller);
      pass.signal.addEventListener("abort", dropKey, { once: true });

      // eslint-disable-next-line no-await-in-loop -- The pass reads its rows one page at a time, so a launch opens no burst of tabs beside its tune.
      const answer = await readSitePage({ channel: turn.channel, deps, domain, holder: id, markers: declaredMarkers(signIn),
        signal: AbortSignal.any([ controller.signal, pass.signal ]) });

      pass.signal.removeEventListener("abort", dropKey);
      answerFlaggedRowReading({ controller, deps, signIn, stood }, turn.channel, answer);
    }
  } finally {

    // A launch's arm and stopPrecaching clear flaggedRowPass as they end the pass, and a pass a later launch started is never this one's to clear.
    if(flaggedRowPass === pass) {

      flaggedRowPass = null;
    }
  }
}

/**
 * Reads, in the startup pass's turn, whether it can open a flagged row's page, and the listed channel whose page it reads when it can. The pass stands aside
 * for another page of the record held under its id, such as its automatic login's attempt or a check's reading, and for a reading of the record in progress,
 * where a check replaces such a reading; and it leaves the page unread when pageReadingBlocked blocks it or no channel lists a source of the record under a
 * tag the running list enables.
 * @param signIn - The flagged row's record.
 * @param deps - The injected dependencies.
 * @returns The listed channel whose page the pass reads, or why it leaves the page unread, in the words of its skip line.
 */
function flaggedRowChannel({ domain, id }: SignIn, deps: PrecachingDeps): { readonly channel: ResolvedChannel } | { readonly skip: string } {

  if(isBackgroundPageHeld(id) || siteReadings.has(id)) {

    return { skip: "another page of it is open" };
  }

  if(pageReadingBlocked(domain, deps)) {

    return { skip: "a login, a stream on it or the browser holds its page back" };
  }

  const channel = deps.readListedSubjectChannels().signIns.get(id) ?? null;

  return (channel === null) ? { skip: "no listed channel has a source on it" } : { channel };
}

/**
 * What a reading of the startup pass holds from its turn to its answer.
 */
interface FlaggedRowReading {

  // The controller that ends the reading, the one siteReadings holds under the record's id while the reading is the record's newest.
  readonly controller: AbortController;

  // The injected dependencies the reading runs on.
  readonly deps: PrecachingDeps;

  // The sign-in row's record whose page the reading reads.
  readonly signIn: SignIn;

  // The record's needs-login entry as the turn found it, the one entry the answer writes on.
  readonly stood: SignInStateEntry;
}

/**
 * Answers a reading of the startup pass with what it found. Every answer first drops the reading's controller from siteReadings while it is still the
 * record's, and answers nothing when it is not, a check of the record having taken the key or the end of its pass, at a later launch's arm or the shutdown's stop,
 * having dropped it, when the reading was ended before it answered, once a graceful shutdown has begun, or when the entry stands otherwise than the turn found
 * it, so a flag a person dismissed during the reading takes no write. Otherwise it records the reading through the sign-in state writer alone, so a confirmed
 * reading marks the record verified and a logged-out one marks it needing login again, whose mark arms the automatic login the trigger arms on a needs-login
 * mark, and a reading that cannot tell writes nothing and leaves the flag standing. It logs the answer's line and then lets warnOfUnreadMarkers read what the
 * reading's last view carried, so the warning follows every answer that reached its line. It tells no login check observer, reads no record of an automatic
 * login attempt, clears no flag and takes no part in the guard.
 * @param reading - The startup pass's reading.
 * @param channel - The listed channel whose page the reading loaded.
 * @param answer - What the reading answered: its reading, null when it was ended first, and the view of its final read.
 */
function answerFlaggedRowReading({ controller, deps, signIn, stood }: FlaggedRowReading, channel: ResolvedChannel, answer: SignInWatchAnswer): void {

  const { id, name } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const newest = siteReadings.get(id) === controller;

  if(newest) {

    siteReadings.delete(id);
  }

  const { reading } = answer;

  if(!newest || (reading === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(subject), stood)) {

    return;
  }

  recordSignInVerdict(subject, reading);

  switch(reading.verdict) {

    case "confirmed": {

      LOG.info("%s is logged in: its page, read as Chrome started, showed it signed in.", name);

      break;
    }

    case "loggedOut": {

      LOG.info("%s still needs you to log in: its page, read as Chrome started, showed it signed out." + LOG_IN_REMEDY, name, name, name);

      break;
    }

    case "unconfirmed": {

      LOG.debug("precache", "The page of %s, read as Chrome started, could not tell whether it is logged in, so it stays marked as needing login.", name);

      break;
    }

    default: {

      assertNever(reading);
    }
  }

  warnOfUnreadMarkers(signIn, channel.url, answer);
}

/**
 * Tells whether a page reading holds its controller under a key. No production reader needs it, and no public surface shows whether a reading dropped its
 * controller, since one left behind changes no answer, so a suite reads it here.
 * @param key - A sign-in record's id or a site's domain.
 * @returns True while a reading holds the key.
 */
export function hasSiteReading(key: string): boolean {

  return siteReadings.has(key);
}
