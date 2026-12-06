/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * linkedSites.ts: Which linked channel websites are due a reading, and one site's reading.
 */

import { LOG, assertNever, formatProseDuration, pollUntil, startTimer } from "../../../utils/index.ts";
import type { Nullable, ResolvedChannel, SignInSubject } from "../../../types/index.ts";
import { SIGN_IN_WATCH_SPAN_MS, recordSignInVerdict } from "../../signIn/signInState.ts";
import { getServiceDisplayName, isChannelWebsite } from "../../../config/services/services.ts";
import { getSignInState, getSitesVerifiedBy } from "../../../config/services/health/signInHealth.ts";
import { siteReadings, withSitePage } from "./pageReading.ts";
import type { LinkReading } from "../../signIn/linkReading.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import { isDeepStrictEqual } from "node:util";

/* How long the background check of linked channel websites leaves a site before it reads the site again, in milliseconds: a day from the site's last
 * confirmation, the check's own, a tune's or a login's, or from the check's last reading of it that decided nothing. A link a site drops is found at the first
 * quiet moment once the site's last confirmation is a day old, and a reading that runs to its end leaves the site unread for a day after it.
 */
const SITE_LINK_CHECK_INTERVAL_MS = 86400000;

// How often the background check's reading reads its page's watch for the site's own answer, in milliseconds, so a confirming answer ends the reading within
// this of the watch's reading of it.
const SITE_LINK_CHECK_CADENCE_MS = 1000;

/* The check clock's monotonic reading as each site's latest finished reading by the background check of linked channel websites ended, by domain, so a site whose
 * reading decided nothing is due again a day after that reading rather than at the next quiet tick. A reading that a stream, a person's check of the site or the
 * shutdown's stop ended keeps none. The instants live in memory alone and are written nowhere, and the stop drops them, so a restart reads every due site afresh.
 */
export const siteLinkReadAt = new Map<string, number>();

/**
 * A site the background check of linked channel websites is due to read, with the channel a page of it is read as.
 */
export interface LinkedSite {

  // The resolved channel of the first source a channel lists on the site, a channel website, whose page the check's reading loads.
  readonly channel: ResolvedChannel;

  // The site's registrable domain, which keys its state, its link entry and its reading.
  readonly domain: string;
}

/**
 * Reads the sites the background check of linked channel websites is due to read, in the listing's order. A site is due while it holds a verified state at
 * least SITE_LINK_CHECK_INTERVAL_MS old and no TV Everywhere login's end, as getSitesVerifiedBy reads the store, the check has finished no reading of it within
 * that interval, and a channel lists a source on it under a tag the running list enables whose resolved channel is a channel website. The store and the check's
 * instants are read first and the listing only when a site qualifies there, since reading the listing walks every channel's sources and the quiet observer calls
 * the check at every quiet tick. Each age is read on the dependencies' clock and never against another: the verified state's against its time of day, on which
 * production stamps the store's timestamps as well, and the check's own readings' against its monotonic reading, on which the check stamps them.
 * @param deps - The injected dependencies.
 * @returns The due sites, empty when none is due.
 */
export function dueLinkedSites(deps: PrecachingDeps): LinkedSite[] {

  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();
  const due = new Set(getSitesVerifiedBy(now - SITE_LINK_CHECK_INTERVAL_MS).filter((domain) => {

    const readAt = siteLinkReadAt.get(domain);

    return (readAt === undefined) || ((nowMonotonic - readAt) >= SITE_LINK_CHECK_INTERVAL_MS);
  }));

  if(due.size === 0) {

    return [];
  }

  const sites: LinkedSite[] = [];

  for(const [ domain, channel ] of deps.readListedSubjectChannels().sites) {

    if(due.has(domain) && (channel !== null) && isChannelWebsite(channel)) {

      sites.push({ channel, domain });
    }
  }

  return sites;
}

/**
 * Reads one due site's own network answers on its TV provider link for the background check of linked channel websites, and answers what they said. The
 * reading takes the site's state entry as it stands, holds a controller of its own in siteReadings under the domain, so a person's check of the site that
 * starts meanwhile ends it and stopPrecaching aborts it, and runs on that controller's signal joined with the check's, so a stream registering ends it with the
 * check. Its page is a page session withSitePage opens on the site's listed channel, held under the domain, and the reading reads nothing of the page itself:
 * it reads the watch's latest deciding reading every SITE_LINK_CHECK_CADENCE_MS, ending at the first read that is confirmed and otherwise at
 * SIGN_IN_WATCH_SPAN_MS, the whole span a reading of the site's page waits, with the latest deciding reading at that end. A logged-out answer is read on to
 * that end, so a confirmed answer that follows it decides.
 *
 * Once the page has closed, the reading drops its controller while it is still its domain's, and answers only while it is still its domain's newest, no shutdown
 * has begun and the site's state entry stands as the reading found it. A confirmed answer marks the site verified through the sign-in state writer, which lifts
 * any TV Everywhere login's end with it, and a logged-out one marks the site needing login at its TV provider link, the mark a tune's link wall writes, so the
 * trigger arms the TV Everywhere login that links the site again, and warns of the drop, since the mark raises the login alert. An answer that decided nothing
 * writes nothing. A reading that ran to its answer keeps its instant for the due rule, whatever it answered and whether or not it wrote, so a site whose answer
 * decided nothing is due again a day later, while a reading the check's end, a person's check or the stop ended keeps none.
 * @param site - The site and the channel its page is read as.
 * @param check - The check's controller, whose end ends the reading.
 * @param deps - The injected dependencies.
 */
export async function readSiteLink({ channel, domain }: LinkedSite, check: AbortController, deps: PrecachingDeps): Promise<void> {

  const subject: SignInSubject = { domain, kind: "site" };
  const stood = getSignInState(subject);
  const controller = new AbortController();
  const signal = AbortSignal.any([ controller.signal, check.signal ]);
  const elapsed = startTimer(deps.clock);

  siteReadings.set(domain, controller);

  // The work answers the poll's last deciding reading, or null when the reading's signal ended the poll.
  const answer = await withSitePage({ channel, deps, holder: domain, signal, work: async ({ links }): Promise<Nullable<{ readonly link: Nullable<LinkReading> }>> => {

    const outcome = await pollUntil({ cadenceMs: SITE_LINK_CHECK_CADENCE_MS, ceilingMs: SIGN_IN_WATCH_SPAN_MS, clock: deps.clock,
      read: async (): Promise<Nullable<LinkReading>> => links?.latest() ?? null, signal, until: (reading): boolean => reading?.verdict === "confirmed" });

    return (outcome.status === "aborted") ? null : { link: outcome.value };
  } });

  const newest = siteReadings.get(domain) === controller;

  if(newest) {

    siteReadings.delete(domain);
  }

  // A reading its signal ended answers nothing and keeps no instant: its poll answered null, or its session threw before the work answered with the signal
  // aborted. A session that threw with its signal standing, a page that could not open among them, keeps its instant as a reading that decided nothing, so a
  // page that keeps failing is tried again a day later rather than at every quiet tick.
  if((answer === null) || ((answer === undefined) && signal.aborted)) {

    return;
  }

  siteLinkReadAt.set(domain, deps.clock.monotonic());

  const link = answer?.link ?? null;
  const name = getServiceDisplayName(channel.url);

  LOG.debug("precache", "The background check read the TV provider link of %s in %s: %s.", name, formatProseDuration(elapsed()), link?.verdict ?? "undecided");

  if(!newest || (link === null) || deps.isGracefulShutdown() || !isDeepStrictEqual(getSignInState(subject), stood)) {

    return;
  }

  switch(link.verdict) {

    case "confirmed": {

      recordSignInVerdict(subject, { verdict: "confirmed" });

      break;
    }

    case "loggedOut": {

      recordSignInVerdict(subject, { providerLink: true, verdict: "loggedOut" });
      LOG.warn("%s has dropped its TV provider link. PrismCast will try to sign you in again.", name);

      break;
    }

    default: {

      assertNever(link.verdict);
    }
  }
}
