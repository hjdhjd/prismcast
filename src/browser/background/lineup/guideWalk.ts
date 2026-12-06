/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * guideWalk.ts: The provider guide walk on the guarded page, with its incomplete-walk retry.
 */

import type { DiscoveredChannel, GuideLineup, ProviderModule, ResolvedSiteProfile } from "../../../types/index.ts";
import { LOG, formatError, formatProseDuration, timeoutSignal } from "../../../utils/index.ts";
import { classifyBlockedPage, watchForLoginPage } from "../../signIn/blockedPage.ts";
import type { BlockedPageClassification } from "../../signIn/blockedPage.ts";
import type { Clock } from "homebridge-plugin-utils";
import { DISCOVERY_WALK_TIMEOUT } from "../../tuning/shared.ts";
import type { Page } from "puppeteer-core";
import type { PrecachingDeps } from "../precachingDeps.ts";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { isLoginModeActive } from "../../window/loginMode.ts";
import { reloadDocument } from "../../page/navigation.ts";
import { waitWithSignal } from "homebridge-plugin-utils";
import { withBackgroundPage } from "../backgroundPage.ts";

/**
 * A discovery walk stopped at its budget. The precache cycle and the deferred re-attempt each report a wedged walk in a line of its own, apart from every other
 * discovery failure, so the lapse carries its own type rather than making either of them read a message.
 */
export class DiscoveryWalkTimeoutError extends Error {

  constructor(label: string, timeoutMs: number) {

    super("The channel discovery walk for " + label + " did not finish within " + formatProseDuration(timeoutMs) + ".");

    this.name = "DiscoveryWalkTimeoutError";
  }
}

/**
 * A guide walk's outcome: the read's channels and whether they are the whole lineup, and a classification that already describes the page when it found none.
 */
export interface GuideWalk extends GuideLineup {

  // The classification describing the page the outcome recorder will act on: the login page the login watch held when it stopped the walk, the retry's walk
  // included, or the first walk's page when the retry was declined. Absent when the recorder must classify the page in front of it, a page a second walk ran on
  // included. The recorder reads it only for a walk that found no channels.
  readonly classification?: BlockedPageClassification;
}

/**
 * Runs a provider's discovery walk under a deadline, and cancels the walk when that deadline lapses rather than merely giving up on waiting for it.
 *
 * The cancellation is the whole point. A lapse closes the page, which throws whatever Puppeteer operation the walk is sitting on and unwinds the walk itself -
 * the same mechanism the guarded session uses for a caller's abort. A bound that only stopped the wait would leave the walk driving a page the session has moved
 * on from. The lapse is held in a local and handed to the timeout as its abort reason, so the rejection carries that exact error object; every other rejection
 * travels through untouched. Each call gets its own budget, which is what lets an incomplete walk's retry be bounded exactly like the first attempt.
 *
 * A provider whose sign-in record declares a login marker selector has its walk raced against the login watch, under the same deadline. A watch that holds the
 * provider's login page cancels the walk the same way the deadline does, by closing its page, and the walk answers no channels with the watch's
 * classification, so a logged-out read ends soon after its login page renders rather than at the provider's guide wait. The watch's own stop comes only after
 * the race has settled, so the null it answers that stop with never decides the race.
 * @param provider - The provider whose walk to run.
 * @param page - The guide page the walk runs against, closed if the deadline lapses or the login watch stops the walk.
 * @param clock - The clock the deadline and the login watch arm on, and the walk's own waits run on.
 * @returns The discovered channels (possibly empty), whether they are the whole lineup, and the login page's classification when the login watch stopped the walk.
 * @throws DiscoveryWalkTimeoutError when the walk outlives its budget, and whatever the walk itself rejected with otherwise.
 */
async function walkWithDeadline(provider: ProviderModule, page: Page, clock: Clock): Promise<GuideWalk> {

  const lapse = new DiscoveryWalkTimeoutError(provider.label, DISCOVERY_WALK_TIMEOUT);
  const deadline = timeoutSignal(DISCOVERY_WALK_TIMEOUT, { clock, reason: lapse });
  const indicators = provider.signIn.wall;
  const watchController = new AbortController();
  const closePage = (): void => {

    void page.close().catch(() => { /* Page may already be closed. */ });
  };

  deadline.signal.addEventListener("abort", closePage, { once: true });

  try {

    const walking: Promise<GuideWalk> = provider.discoverChannels(page, { clock });

    // A provider whose sign-in record declares no marker selector shows the watch no login page it could recognize, so its walk runs unwatched.
    if(!indicators?.selectors?.length) {

      return await waitWithSignal(walking, deadline.signal);
    }

    // A watch that answers null saw no login page, and it defers to the walk, so the watch wins the race only with the login page's classification.
    const watching = watchForLoginPage(page, { clock, indicators, requestedUrl: provider.guideUrl, signal: watchController.signal })
      .then(async (classification): Promise<GuideWalk> => (classification ? { channels: [], classification, complete: false } : walking));
    const walk = await waitWithSignal(Promise.race([ walking, watching ]), deadline.signal);

    // Only the watch's win carries a classification, and the watch reports the login page alone.
    if(walk.classification?.kind === "authWall") {

      closePage();

      LOG.debug("precache", "%s showed its login page during its guide read (%s), so the read stopped there.", provider.signIn.name, walk.classification.evidence);
    }

    return walk;
  } finally {

    watchController.abort();
    deadline.cancel();
  }
}

/**
 * Options for withProviderGuidePage().
 */
interface WithProviderGuidePageOptions {

  /* Runs after the discovery walk completes, with the still-open (and now poll-quiet) page and the walk that stands. Used to record the discovery outcome while
   * the page still holds its evidence. A walk the login watch stopped hands its page as that page closes, with the watch's classification, so nothing reads it.
   * A first read that stands after its second walk lapsed hands the page that lapse closed, so a recorder that reads it, for a walk whose channels the
   * provider's validator rejects, reads nothing there and answers unconfirmed.
   *
   * The walk carries a classification the session already performed and whose page state is the one worth recording. That happens on these paths: a
   * walk the login watch stopped on the provider's login page, the retry's included; an incomplete walk whose page classified as blocked, where no reload is
   * attempted; and an incomplete walk whose page classified as unknown but whose reload before the retry failed, where the first walk's classification still
   * describes the page. Every other path leaves it absent, and the recorder classifies the page in front of it, which is what keeps a retried walk's outcome
   * describing the page the retry actually saw.
   */
  readonly afterWalk?: (page: Page, walk: GuideWalk) => Promise<void>;

  // Aborts the walk. When it fires, the page is closed, which throws any in-progress Puppeteer operation and propagates the cancellation through discoverChannels.
  readonly signal?: AbortSignal;
}

/**
 * Options for retryIncompleteWalk().
 */
interface RetryIncompleteWalkOptions {

  // The injected browser and overlay-poll dependencies.
  readonly deps: PrecachingDeps;

  // The walk short of the whole lineup, which answers when the retry is declined and when the second walk reads fewer channels short of it too.
  readonly first: GuideWalk;

  // The still-open page the incomplete walk ran against.
  readonly page: Page;

  // The resolved site profile for the guide URL, handed to the retry's own overlay poll.
  readonly profile: ResolvedSiteProfile;

  // The provider whose walk came back short of the whole lineup.
  readonly provider: ProviderModule;

  // The session's stop. A second walk that rejects after it fired fails the read whatever the first found.
  readonly signal?: AbortSignal;
}

/**
 * Gives a discovery walk short of the whole lineup one more chance, when the page it left behind says the shortfall is unexplained.
 *
 * The classification comes first and decides everything. A confirmed authentication wall or a standing consent overlay explains the shortfall completely, and
 * neither is something a reload can fix - so those skip the retry and hand the first walk back with their classification, because the evidence that justified it is
 * on the page as it stands and a reload would only put a fresh, undismissed banner in front of the recorder. An unclassifiable page is the case worth retrying: the
 * guide rendered, nothing blocked it, and the lineup simply never finished populating within the walk's budget, which a reload plausibly cures.
 *
 * The reload goes through the shared document reload to the load event, holding while the page makes progress up to the reload's ceiling. It is skipped for a
 * provider that navigates inside its own walk, since the retry re-navigates for itself; a reload that throws or gives up ends the retry rather than risking a
 * second walk against a page in an unknown state, and the first walk, with its classification, is what gets recorded.
 *
 * The second walk stands when it reads the whole lineup, when its login watch found the login page, or when it read at least as many channels as the first, so an
 * empty first read always takes it and a read with channels never trades them for fewer. A second walk that rejects leaves a first read with channels standing, and it
 * fails a read that found nothing, or any read once a stop or the shutdown has ended the session. A smaller second walk's draft can replace the first's in a cold live
 * cache though the first read answers, and that needs no answer of its own: both drafts are unmarked, so the cache claims nothing and no reader serves it.
 * @param options - The first walk, the page, provider, profile, stop and dependencies. See RetryIncompleteWalkOptions.
 * @returns The walk that stands, which is the first with the classification to record when the retry was declined.
 */
async function retryIncompleteWalk(options: RetryIncompleteWalkOptions): Promise<GuideWalk> {

  const { deps, first, page, profile, provider, signal } = options;
  const classification = await classifyBlockedPage(page, { clock: deps.clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

  if(classification.kind !== "unknown") {

    LOG.debug("precache", "%s returned %d channels short of its whole lineup and the page classified as %s; recording that rather than retrying.", provider.label,
      first.channels.length, classification.kind);

    return { ...first, classification };
  }

  if(provider.handlesOwnNavigation) {

    LOG.debug("precache", "Retrying the incomplete discovery walk for %s without a reload: its walk navigates for itself.", provider.label);
  } else {

    LOG.debug("precache", "Reloading the guide and retrying the incomplete discovery walk for %s.", provider.label);

    try {

      await reloadDocument(page, { clock: deps.clock, readiness: "load" });
    } catch(error) {

      LOG.debug("precache", "The reload before retrying %s failed: %s. Recording the first walk's outcome instead.", provider.label, formatError(error));

      return { ...first, classification };
    }
  }

  // A fresh controller for the second walk's poll. The first one is already aborted, and the poll's entry check returns immediately on an aborted signal, so
  // reusing it would silently leave the retry unprotected against a banner that reappears after the reload.
  const retryController = new AbortController();

  try {

    void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase: "discovery", signal: retryController.signal });

    const second = await walkWithDeadline(provider, page, deps.clock);

    return (second.complete || second.classification || (second.channels.length >= first.channels.length)) ? second : first;
  } catch(error) {

    if((first.channels.length === 0) || signal?.aborted || deps.isGracefulShutdown()) {

      throw error;
    }

    LOG.debug("precache", "The second walk of %s failed: %s. The first read stands.", provider.label, formatError(error));

    return first;
  } finally {

    retryController.abort();
  }
}

/**
 * Walks a provider's guide on a page from withBackgroundPage, under the discovery-phase overlay poll, and records nothing itself, its place in the read order
 * included: the afterWalk hook is where each caller records the outcome, through the recorder, which orders the read it accepts. This is the one discovery walk
 * the precache cycle and the /services/:slug/channels endpoint share. The overlay poll is stopped the instant the walk completes, so the page is quiet by
 * construction before the afterWalk hook inspects it - a poll still clicking could dismiss the very overlay a classification is about to report. The login
 * watch beside the walk is the exception, reading the page while the poll still runs, because the poll can only take a login marker off the page, so the worst
 * it costs the watch is a missed stop, never a false one.
 *
 * A walk short of the whole lineup, an empty one among them, gets one reload-and-retry, on the terms retryIncompleteWalk sets out, unless the login watch stopped
 * it, which explains the read already, a login session is on screen, or the walk found channels on a provider that defers a short read's retry. The hook still runs
 * exactly once, against whichever walk stands.
 * @param provider - The provider whose guide to walk.
 * @param options - The optional post-walk hook and abort signal. See WithProviderGuidePageOptions.
 * @param deps - The injected browser and overlay-poll dependencies; defaults to defaultPrecachingDeps.
 * @returns The discovered channels (possibly empty).
 */
export async function withProviderGuidePage(provider: ProviderModule, options: WithProviderGuidePageOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<DiscoveredChannel[]> {

  const { afterWalk, signal } = options;

  return withBackgroundPage({

    holder: provider.signIn.id,
    overlay: "discovery",
    signal,
    url: provider.guideUrl,

    // A provider that handles its own navigation loads its guide inside its walk. Every other guide loads the way that provider's tune loads it, at the load
    // event through the shared document load, and its walk then waits for its own first row and for what it reads, so a guide whose network never goes quiet fails
    // no read its tune would play.
    waitUntil: provider.handlesOwnNavigation ? null : "load",
    work: async ({ page, profile, stopOverlay }): Promise<DiscoveredChannel[]> => {

      let walk = await walkWithDeadline(provider, page, deps.clock);

      // The walk is complete. Stop the overlay poll so the page is quiet by construction before anything classifies it.
      stopOverlay();

      /* A walk short of the whole lineup gets one more attempt, because the failure it most often represents is transient: a rail or grid whose lazy content never
       * finished populating inside the walk's budget, on a page that is otherwise fine. An empty read answers complete false, so one condition covers both. The gates
       * are the ones that make a second walk meaningful at all - a closed or cancelled session has nothing to retry against, and a shutdown must not open new work -
       * and the retry's own classification decides whether a reload could help. A walk the login watch stopped carries its classification and is never retried: its
       * emptiness is explained, and Puppeteer reads the page the watch is closing as open until the close's round trip completes, so the closed-page gate alone could
       * retry it. A provider that defers a short read's retry leaves a read that found channels to the deferred re-attempt, and a login session on screen keeps any read
       * from loading the guide again in the tab strip the user is logging in through.
       */
      const deferred = (provider.deferShortReadRetry === true) && (walk.channels.length > 0);

      if(!walk.complete && !walk.classification && !deferred && !page.isClosed() && !signal?.aborted && !deps.isGracefulShutdown() && !isLoginModeActive()) {

        walk = await retryIncompleteWalk({ deps, first: walk, page, profile, provider, signal });
      }

      // The hook runs once, on whichever walk stands - and receives a classification only when the page it is handed is the one that classification describes:
      // the login page the watch stopped a walk on, or the first walk's page when no second walk ran (the page classified as blocked, or the reload before the
      // retry failed).
      await afterWalk?.(page, walk);

      return walk.channels;
    }
  }, deps);
}
