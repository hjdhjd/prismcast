/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * outcome.ts: The discovery-outcome recorder.
 */

import { LOG, assertNever, formatError } from "../../../utils/index.ts";
import type { LoginVerdict, ProviderModule, SignIn, SignInSubject } from "../../../types/index.ts";
import { advanceReadOrder, lastSuccessOrder } from "../readOrder.ts";
import { classifyBlockedPage, landedPageOf } from "../../signIn/blockedPage.ts";
import { declaredMarkers, readSignInOnce, recordSignInVerdict } from "../../signIn/signInState.ts";
import { getProfilePicker, getSiteAskPages } from "../../../config/services/services.ts";
import type { GuideWalk } from "./guideWalk.ts";
import { LOG_IN_REMEDY } from "../loginCheck/providerCheck.ts";
import type { Page } from "puppeteer-core";
import type { PersistedLineupChannel } from "../../../config/services/providerLineups.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import type { SignInWatchAnswer } from "../../signIn/signInState.ts";
import { getSignInState } from "../../../config/services/health/signInHealth.ts";
import { providerNeedsLogin } from "../../tuning/channelSelection.ts";

/* This module owns the discovery-outcome policy (recordDiscoveryOutcome): the single source of truth for how a completed discovery walk translates into the
 * sign-in state of its provider's record and a persisted channel lineup, shared by the precache cycle and the /services/:slug/channels endpoint. The routes
 * layer records no discovery outcome itself - the endpoint hands its walk to the recorder, which hands its verdict to the sign-in state writer and calls the
 * lineup store. A walk whose channels its provider's validator rejects proves no paid access, so the recorder answers its login by one read of its page's sign-in
 * evidence. The page session itself is owned by withBackgroundPage: the one guarded-page primitive every background page of a provider or of a site is opened
 * through, which also records the holders it holds pages for, a sign-in record by its id and a site no record holds by its domain. The guide walks of the
 * precache cycle and of that endpoint run on it through withProviderGuidePage, the one place the incomplete-walk retry policy lives, so no provider carries a
 * retry of its own.
 */

/* The fraction of the saved lineup a walk has to reach before the store is allowed to replace that lineup with it. A non-empty walk returning fewer channels
 * than this fraction of what is already on file is treated as an incomplete read of the guide: a slice is replaced wholesale, so one screenful read off a
 * virtualized guide - twelve rows where the guide carries a hundred and twenty-nine - would otherwise become the whole saved lineup. A quarter sits well below
 * any plausible change a provider makes to its own channel list and well above what that truncation produces, so a count alone tells the two apart. The guard
 * backstops a read that claims the whole lineup: a read short of it by its own mark never reaches the guard.
 *
 * Below the threshold the walk is never accepted automatically, and the reason is what a count can and cannot say: it cannot tell a truncated read from a
 * provider that genuinely shrank, and a second walk agreeing with the first settles nothing either, because a one-screenful truncation reads the same twelve
 * rows every time. So a provider that really did cut its lineup by more than this keeps its extra channel rows until a walk lands at or above the threshold, an
 * on-demand discovery from the channel table refreshes it, or the saved file is corrected by hand. The warn line the guard emits carries both counts and names
 * that outcome.
 */
const SUSPECT_WALK_RATIO = 0.25;

/**
 * Warns, once a reading of a record's page has answered, a sign-in row's check or the page of a guide walk whose channels its provider's validator rejects,
 * when the reading says the record's declared markers may have changed: the reading could not confirm the login, its final read answered and sat at the
 * address the reading loaded, its own host and path, with its document finished loading, the record declares markers of any kind, signed in or signed out,
 * and that read found none of them and no sign-in control of any kind. A service whose page marks its state differently reads that way, so the warning
 * names it the first time, while a page still loading, a final read that failed, reads that all failed among them, a page that moved off the address the
 * reading loaded and a record declaring no markers each stay silent, since none says anything of the markers.
 * @param signIn - The record whose page was read.
 * @param url - The address the reading loaded: a sign-in row's listed channel, or a provider's guide.
 * @param answer - What the reading answered: its reading and the view of its final read, null when that read failed.
 */
export function warnOfUnreadMarkers(signIn: SignIn, url: string, { last, reading }: SignInWatchAnswer): void {

  const { signedIn, signedOut } = declaredMarkers(signIn);

  if((reading?.verdict !== "unconfirmed") || ((signedIn.length + signedOut.length) === 0) || (last === null) || !last.loaded || last.marked || last.markedOut ||
    (last.controls.length > 0)) {

    return;
  }

  const loaded = URL.parse(url);

  if((last.host !== loaded?.host) || (last.path !== loaded.pathname)) {

    return;
  }

  const { name } = signIn;

  LOG.warn("PrismCast found none of %s's sign-in markers and no sign-in control on %s, so %s may have changed the markers that show whether it is signed in.",
    name, last.host + last.path, name);
}

/**
 * Records the consequences of a completed channel discovery: the sign-in state it proves, and the durable lineup it produced. This is the single source of
 * truth for discovery-outcome policy, consumed by the precache cycle (via precacheService) and by the /services/:slug/channels endpoint - the routes layer records
 * no discovery outcome of its own. The sign-in state and the lineup are bundled deliberately: a completed walk is one event, and what it proves about the
 * sign-in and what it found on the guide are that event's transient and durable records.
 *
 * An empty result classifies the still-open page: a confirmed authentication wall marks the provider's sign-in record needs-sign-in; a consent overlay and the unknown
 * classification change no state (an unexplained empty walk is not evidence of anything). A non-empty result that the provider's validatePrecache accepts (or that
 * needs no validation) marks the record verified and persists the lineup, unless it is short of the whole lineup by its own mark or holds too small a fraction of
 * the lineup already on file to be a complete read of the guide, in which case the mark still lands and the saved lineup stands; a non-empty result the validator
 * rejects came back without proof of paid access, so it persists nothing and takes no read order, a rejected walk being no lineup the store can safely replace a
 * slice with, and answerByGuidePage answers its login by one read of its page's sign-in evidence: confirmed by a page showing it signed in, and logged out by
 * one showing it signed out where PrismCast holds login state for the record, a flag otherwise standing until a confirmed login or the user's dismissal.
 *
 * An accepted walk of the whole lineup is the one confirmed read: beside the record's mark it takes the next read order, which is what settles a re-attempt or a
 * request the service is owed, and it takes it whether or not the walk is large enough to keep. An accepted walk short of the whole lineup answers confirmed,
 * because a verdict answers a check about the login and never the lineup, and takes no order, so whatever the service is owed still reads the guide. A walk stopped
 * before its afterWalk runs is never recorded - every caller's afterWalk skips the recorder once the walk's signal has aborted - so its partial read marks nothing
 * and settles nothing. A walk stopped after its afterWalk ran has already been recorded, and a read the recorder accepted keeps its mark and its order.
 * @param provider - The provider whose discovery completed.
 * @param walk - The walk's channels (possibly empty), whether they are the whole lineup, and any classification the caller already performed against the page state
 *   it wants recorded. When it carries none, the still-open page is classified here, which is what every caller that has not already looked does.
 * @param page - The still-open discovery page, classified when the result is empty and read for its sign-in evidence when the validator rejects the result. A
 *   first read that stands after its second walk lapsed hands the page that lapse closed, whose read fails and answers unconfirmed.
 * @param deps - The injected dependencies; the saved-lineup read and the lineup write both run through this port, and the page's classification on its clock.
 * @returns The walk's login verdict once any classification and state recording completes: confirmed for an accepted walk, whole or short, logged out for the login
 *   wall, unconfirmed for a consent overlay or a page that explains nothing, and for a walk the validator rejects what answerByGuidePage reads of its page.
 */
export async function recordDiscoveryOutcome(provider: ProviderModule, walk: GuideWalk, page: Page, deps: PrecachingDeps): Promise<LoginVerdict> {

  const { id, name } = provider.signIn;
  const subject: SignInSubject = { id, kind: "signIn" };

  if(walk.channels.length === 0) {

    const outcome = walk.classification ??
      await classifyBlockedPage(page, { clock: deps.clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

    switch(outcome.kind) {

      case "authWall": {

        // The flag is read before the mark, which lands whatever the flag reads and refreshes its time, so the warning prints when a read first flags the
        // service and a read that finds a flag already standing, a background cycle's among them, logs at debug rather than warning again.
        const flagged = providerNeedsLogin(provider);

        recordSignInVerdict(subject, { ask: outcome.ask, verdict: "loggedOut" });

        if(flagged) {

          LOG.debug("precache", "%s returned no channels because it needs you to log in (%s), and it is already marked as needing login.", name,
            outcome.evidence);
        } else {

          LOG.warn("%s returned no channels because it needs you to log in (%s)." + LOG_IN_REMEDY, name, outcome.evidence, name, name);
        }

        return "loggedOut";
      }

      case "consentOverlay": {

        LOG.warn("%s returned no channels while a consent overlay was present on the page. Open the channel in PrismCast's Chrome from the channel table's " +
          "login icon to dismiss it.", provider.label);

        return "unconfirmed";
      }

      case "unknown": {

        LOG.debug("precache", "%s returned no channels and the page at %s did not classify as a login wall or consent overlay; leaving its sign-in state unchanged.",
          provider.label, landedPageOf(page));

        return "unconfirmed";
      }

      default: {

        return assertNever(outcome);
      }
    }
  }

  /* A successful discovery with results proves the service is accessible and authenticated. Mark it so the UI shows the green indicator immediately rather than
   * waiting for the first manual tune. When a provider module defines validatePrecache, defer to it - some services (e.g., Sling) return guide data even without
   * authentication, so a non-empty result alone does not prove paid access.
   *
   * A walk the validator rejects skips this block: its channels came back without proof of paid access, so the walk persists nothing and takes no read order,
   * and its page's sign-in evidence answers its login below.
   */
  if(!provider.validatePrecache || provider.validatePrecache(walk.channels)) {

    recordSignInVerdict(subject, { verdict: "confirmed" });

    // An incomplete read proves access as any read with channels does, so the mark above stands and the login it answers is confirmed. Its channels are no statement of
    // the whole guide, so the store keeps what it holds. It takes no place in the read order, because that order settles a re-attempt or a request the service is owed,
    // and this read has not delivered the lineup they are owed.
    if(!walk.complete) {

      LOG.warn("%s returned %d channels short of its whole lineup, so the saved lineup is kept.", provider.label, walk.channels.length);

      return "confirmed";
    }

    // The confirmed read takes its place in the read order beside the mark, ahead of the plausibility guard below, so it settles a re-attempt an earlier failure
    // armed, or a request queued before it, whether or not its lineup is kept.
    lastSuccessOrder.set(provider.signIn.id, advanceReadOrder());

    /* A walk far smaller than the lineup already on file reads as an incomplete pass over the guide rather than as a statement that the provider cut its channel
     * list, so the durable write is withheld and what is on file stands. The order here is the contract: the record is marked above regardless, because channels
     * came back and that proves access whatever the count says, and the live cache stands as the walk's own commit left it, so the session still tunes from what
     * the walk did reach. Only the write to the store is given up.
     */
    const saved = deps.getPersistedLineup(provider.slug);

    if((saved !== null) && (walk.channels.length < (saved.length * SUSPECT_WALK_RATIO))) {

      LOG.warn("%s returned %d channels where its saved lineup holds %d, so the walk is treated as incomplete and the saved lineup is kept.", provider.label,
        walk.channels.length, saved.length);

      return "confirmed";
    }

    /* Persist what the walk found so the lineup outlives this browser session. The provider states its own durable shape through exportDurableLineup - which
     * fields survive a session is provider knowledge, not the recorder's - and a provider with nothing durable to add contributes the channel identities the walk
     * returned.
     *
     * Every condition a write has to pass exists because of the store's replace semantics: a slice is replaced wholesale, so anything short of a trustworthy full
     * statement of the lineup could shrink a fuller slice written earlier, dropping channels out of the cold-listing fallback and taking their durable watch URLs
     * with them. The provider's own validator is the first, and a walk it judges untrustworthy never reaches this block at all; the walk's own mark is the second,
     * and a read short of the whole lineup stops above; the plausibility guard is the third, and it withholds a walk that claims the whole lineup and is too small to
     * be a complete read of the guide. Verify-on-use covers staleness, not a lineup the provider has already rejected or a read that plainly did not finish.
     *
     * The write is fire-and-forget by design: it never throws, and making the discovery endpoint's response wait on a file write would charge the user for a
     * durability guarantee they did not ask for.
     */
    const lineup: PersistedLineupChannel[] = provider.exportDurableLineup?.() ??
      walk.channels.map((channel) => ({ channelSelector: channel.channelSelector, name: channel.name }));

    // The real write absorbs its own failures, so the trailing catch is about the port rather than the store: whatever a caller injects here, this call site can
    // never become a rejection source that takes down the walk it belongs to. The health-state flush guards its own fire-and-forget write the same way.
    void deps.persistProviderLineup(provider.slug, lineup).catch((error: unknown) => {

      LOG.debug("precache", "The channel lineup write for %s did not complete: %s.", provider.label, formatError(error));
    });

    return "confirmed";
  }

  return answerByGuidePage(provider, page, deps);
}

/**
 * Answers the login of a guide walk whose channels its provider's validator rejects, by one read of the walk's page through readSignInOnce: the page has
 * settled by the time its walk ends, and a watch would hold the closed page of a stopped walk to its ceiling. The read takes the guide's declared ask pages and
 * profile picker, reads the guide as the account's own page and never a channel website's, and looks for the record's declared markers. A confirmed reading
 * marks the record verified and answers confirmed. A logged-out reading flags the record only where PrismCast holds login state for it, an entry
 * standing verified or needing login, since a service never seen signed in may be watched signed out on purpose, as a free-only Sling TV viewer's is: the
 * flag is read before the mark, so the first flag warns and a standing one logs at debug, as the login wall's does, and the answer is logged out. With no
 * entry standing it writes nothing, logs at debug and answers unconfirmed, and so does a reading that decides neither or a read that failed. Whatever it
 * answers, warnOfUnreadMarkers then reads what the read saw at the guide's address.
 * @param provider - The provider whose walk the validator rejected.
 * @param page - The walk's page.
 * @param deps - The injected dependencies, whose clock bounds the read.
 * @returns The walk's login verdict.
 */
async function answerByGuidePage(provider: ProviderModule, page: Page, deps: PrecachingDeps): Promise<LoginVerdict> {

  const { guideUrl, signIn } = provider;
  const { domain, id, name } = signIn;
  const subject: SignInSubject = { id, kind: "signIn" };
  const answer = await readSignInOnce(page, { askPages: getSiteAskPages(guideUrl), channelWebsite: false, clock: deps.clock, domain,
    markers: declaredMarkers(signIn), picker: getProfilePicker(guideUrl)?.picker });
  const { reading } = answer;

  let verdict: LoginVerdict = "unconfirmed";

  switch(reading?.verdict) {

    case "confirmed": {

      recordSignInVerdict(subject, reading);
      verdict = "confirmed";

      break;
    }

    case "loggedOut": {

      if(getSignInState(subject) === null) {

        LOG.debug("precache", "%s's guide read found it signed out, which marks nothing while PrismCast holds no login state for it.", name);

        break;
      }

      const flagged = providerNeedsLogin(provider);

      recordSignInVerdict(subject, reading);

      if(flagged) {

        LOG.debug("precache", "%s's guide read found it signed out, and it is already marked as needing login.", name);
      } else {

        LOG.warn("%s's guide read found it signed out, so it needs you to log in again." + LOG_IN_REMEDY, name, name, name);
      }

      verdict = "loggedOut";

      break;
    }

    default: {

      // A reading that decides neither writes nothing. The single read never answers without a reading, which the answer's type allows for the watch alone.
      break;
    }
  }

  warnOfUnreadMarkers(signIn, guideUrl, answer);

  return verdict;
}
