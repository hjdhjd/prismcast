/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playback.ts: Navigation and reload by the profile's route, playback initialization and the recovery tune, with the tune collaborators they compose on.
 */

import type { DocumentLoadBudget, Nullable, ResolvedSiteProfile, TuneResult } from "../../types/index.ts";
import type { FirstTuneReload, FirstTuneReloadFit } from "./reloadBudget.ts";
import type { Frame, Page } from "puppeteer-core";
import { LOG, extractDomain, formatError, formatProseDuration, getStreamSignal, startTimer, withEvaluateBound } from "../../utils/index.ts";
import { MANIFEST_REFUSAL_GRACE_MS, firstTuneReloadFits, firstTuneSecondPassMs } from "./reloadBudget.ts";
import { ProfilePickerError, passProfilePicker, watchForProfilePicker } from "../page/profilePicker.ts";
import { StreamLimitError, watchForStreamLimit } from "../page/streamLimit.ts";
import { classifyBlockedTune, diagnoseBlockedTune, refusePlan } from "./blockedTune.ts";
import { documentReloadCeilingMs, loadDocument, reloadDocument } from "../page/navigation.ts";
import { getProfilePicker, resolveSignInSubject } from "../../config/services/services.ts";
import { getProviderForDomain, getProviderForSignIn, getStrategyNavigator, getStrategyPreparer, invalidateDirectUrl, resolveDirectUrl,
  selectChannel } from "../tuning/channelSelection.ts";
import { untilSelector, waitOnTunePage } from "../tuning/shared.ts";
import { waitForVideoReady, warnVideoNotReady } from "./video/readiness.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DeclaredProfilePicker } from "../../config/services/services.ts";
import type { DocumentReadiness } from "../page/navigation.ts";
import type { OverlayPhase } from "../page/consent.ts";
import type { ProfilePickerOutcome } from "../page/profilePicker.ts";
import { TuneFailureError } from "./tuneFailure.ts";
import type { VideoReadyLapse } from "./video/readiness.ts";
import { classifyBlockedPage } from "../signIn/blockedPage.ts";
import { ensurePlayback } from "./video/ensurePlayback.ts";
import { findVideoContext } from "./video/selection.ts";
import { getDomainConfig } from "../../config/profiles/profiles.ts";
import { isChannelSelectionProfile } from "../../types/index.ts";
import { isPageGiveUp } from "../page/pageWait.ts";
import { muteExistingVideos } from "./video/element.ts";
import { startOverlayHandling } from "../page/consent.ts";
import { systemClock } from "homebridge-plugin-utils";

/**
 * Answers where a profile's plain loads and reloads end: at the main frame's DOMContentLoaded and a bounded network settle for a profile that waits for network
 * idle, and at the load event for every other.
 * @param profile - The site profile whose wait preference decides.
 * @returns The readiness its loads end at.
 */
function documentReadinessOf(profile: ResolvedSiteProfile): DocumentReadiness {

  return profile.waitForNetworkIdle ? "networkIdle" : "load";
}

/**
 * Puts the page on the given URL the way the profile's strategy enters its site: through the strategy's own navigator when its provider declares one, and
 * otherwise through a plain document load at the readiness the profile's wait preference names. Every navigation on the tune path, the re-establishment path,
 * and the recovery route comes through here, which is what lets a provider that owns its route onto its site take over that route without any caller knowing.
 * The page is prepared for the strategy first, whichever route it then takes, so an install the strategy's pages need is in place before the document loads.
 * A caller's budget reaches whichever route the page takes: the plain load, or the navigator, which hands it to the loads its route issues.
 * @param page - The Puppeteer page object.
 * @param url - The URL to navigate to.
 * @param profile - The site profile whose strategy and wait preference select the route.
 * @param budget - The load's ceiling and clock, which default as loadDocument defaults them.
 */
export async function navigateToPage(page: Page, url: string, profile: ResolvedSiteProfile, budget: DocumentLoadBudget = {}): Promise<void> {

  await getStrategyPreparer(profile)?.(page);

  const navigate = getStrategyNavigator(profile);

  if(navigate) {

    await navigate(page, url, budget);

    return;
  }

  await loadDocument(page, url, { ...budget, readiness: documentReadinessOf(profile) });
}

/**
 * Reloads the current page, mirroring navigateToPage's route. Every reload a tune runs goes through this one mechanism. An accepted embedded-player consent gate
 * only creates the player iframe on a fresh load, so a reload re-renders the page with consent persisted and the video resolves on the second pass. A first
 * tune whose player's own first load failed - its first manifest refused, or its readiness wait lapsed on a page that classifies as unknown - loads the page
 * again carrying the state the failed load set, which is what lets such a player resolve its stream on the second load. A guide that never rendered is cured
 * the same way: the reload is what gives channel selection a fresh surface to read. A strategy that owns its route re-enters at the page's current URL through
 * that route rather than reloading it, so the reload lands wherever the strategy would have put the page. The page is prepared for the strategy first, as a
 * navigation prepares it, so the reloaded document meets the same installs.
 *
 * Whichever route the reload takes, it runs inside documentReloadCeilingMs() on the tune's clock, the ceiling the first tune's reload forecast reads: the plain
 * reload waits under it, and a strategy's navigator is handed it as the budget its route runs inside, a pass over a profile selection screen the route meets
 * aside, whose polls hold ceilings of their own. A reload that gives up, its own wait's give-up or a route's lapse carrying one, warns and the tune goes on with
 * the page as it stands, because the player may already be present on a page that never finished reloading; every other failure propagates.
 * @param page - The Puppeteer page object.
 * @param profile - The site profile, whose strategy and waitForNetworkIdle flag select the reload route and its readiness.
 * @param clock - The tune's clock, which the reload's waits run on.
 */
async function reloadPage(page: Page, profile: ResolvedSiteProfile, clock: Clock): Promise<void> {

  await getStrategyPreparer(profile)?.(page);

  const navigate = getStrategyNavigator(profile);

  try {

    await (navigate ? navigate(page, page.url(), { ceilingMs: documentReloadCeilingMs(), clock }) :
      reloadDocument(page, { clock, readiness: documentReadinessOf(profile) }));
  } catch(error) {

    if(!isPageGiveUp(error)) {

      throw error;
    }

    LOG.warn("Page reload stopped waiting: %s.", formatError(error));
  }
}

/* VideoTuneDeps is the set of cross-module tune collaborators initializePlayback and its failure-path diagnosis compose on: channel selection, the overlay-handling
 * poll and the provider lookup by domain on the main path, plus the sign-in subject resolver, the provider lookup by sign-in record, the domain configuration
 * lookup and the blocked-page classifier on the failure path. It is injected as a default parameter so a test can substitute stubs at the same injection point -
 * no loader mock - while production uses the real defaultVideoTuneDeps. The default is a shared module const, allocated once at load, because initializePlayback
 * is on the streaming hot path (every stream start and every recovery tune) and a per-call deps object would allocate on each tune. It is cycle-safe: none of
 * channelSelection/consent/blockedPage/profiles/services import playback.ts, and every member is a hoisted function declaration but the clock, a const of
 * homebridge-plugin-utils, which imports nothing of this tree and evaluates first, so the const's references resolve at load with no temporal-dead-zone hazard.
 * recordSignInVerdict stays a direct import of blockedTune.ts - it is not a substituted collaborator (the test asserts the real sign-in state). This is the
 * collaborator-injection form of the library's Clock port.
 */
export interface VideoTuneDeps {

  readonly classifyBlockedPage: typeof classifyBlockedPage;

  /* The clock every timer, cadence and bound the tune and its failure-path diagnosis arm runs on. Production wires the system clock; a test wires a virtual clock
   * and drives the whole tune timeline from one advance rather than from a timer mock per module.
   */
  readonly clock: Clock;
  readonly getDomainConfig: typeof getDomainConfig;
  readonly getProviderForDomain: typeof getProviderForDomain;
  readonly getProviderForSignIn: typeof getProviderForSignIn;
  readonly resolveSignInSubject: typeof resolveSignInSubject;
  readonly selectChannel: typeof selectChannel;
  readonly startOverlayHandling: typeof startOverlayHandling;
}

const defaultVideoTuneDeps: VideoTuneDeps = { classifyBlockedPage, clock: systemClock, getDomainConfig, getProviderForDomain, getProviderForSignIn, resolveSignInSubject,
  selectChannel, startOverlayHandling };

// The outcome of the video wait's race: the wait resolved, an embed gate was accepted, a first tune's first manifest was refused and the grace ran out, the
// requested site's profile selection screen showed, carrying the declared screen and the address to load back once it is passed, or the requested site's stream
// limit screen showed, carrying the error that ends the tune.
type VideoWaitOutcome = { readonly kind: "gate" } | { readonly error: StreamLimitError; readonly kind: "limit" } |
  { readonly declared: DeclaredProfilePicker; readonly kind: "picker"; readonly returnTo: string } | { readonly kind: "refused"; readonly status: number } |
  { readonly kind: "video" };

/**
 * Optional behaviors for initializePlayback(). All fields are optional; an empty options object preserves the default tune flow.
 */
export interface InitializePlaybackOptions {

  /**
   * Present on a stream's first tune alone, never on a tab replacement, the native refresh or a recovery re-tune, because those re-establish a page a stream
   * already played. It lets the video wait reload the page once when the player's own first load failed: when the first manifest the tune observed was refused
   * and the video is still not playable MANIFEST_REFUSAL_GRACE_MS later, or when the readiness wait lapses on a page that classifies as unknown, the lapse trigger
   * reading the requested URL for that classification. Honored only by a tune that ran no channel selection (skipChannelSelection, or a profile with no channel
   * selector), because a reload after a guide walk lands on whatever the page then shows.
   */
  firstTune?: FirstTuneReload;

  /**
   * Forwarded to selectChannel() so the resolution layer can persist a resolved category selector (e.g., Fox "FOXD2C" -> "WXXD") back to the user's channel
   * store. The streaming setup layer constructs this closure with the channel key and service tag in scope.
   */
  persistResolution?: (resolvedSelector: string) => Promise<void>;

  /**
   * Set by the native refresh's re-establishment alone, which needs the channel's manifest rather than its picture and whose player can idle with the channel's
   * playlist already loaded. When true, a first readiness wait that lapses on a page the classification does not recognize ends the tune at the channel its
   * selection reached, with playableLapsed set, no reload and no playback step; the player-path check still applies, and a page the classification recognizes
   * still fails the tune.
   */
  playableVideoOptional?: boolean;

  /**
   * Set on a stream's establishment tune of a source on a channel website whose sign-in subject is a site, and on no other tune: a tab replacement, a recovery
   * re-tune and the native refresh carry none. When true, a failed tune's diagnosis also reads the page for the site's TV provider link once nothing else on
   * the page explained the failure, and a link wall it finds marks the site needing login at that link.
   */
  providerLinkWall?: boolean;

  /**
   * The URL this tune navigated to. When present, a failed tune diagnoses the still-open blocked page: a confirmed sign-in wall or consent overlay replaces the
   * generic failure with an actionable error, and an unrecognized page rethrows the original failure unchanged. A profile selection screen its site declares is
   * watched for during the video wait and passed after a failed channel selection. When absent, every failure propagates exactly as it occurred with no
   * classifier pass, and no profile selection screen is watched for or passed.
   */
  requestedUrl?: string;

  /**
   * When true, skip the channel selection phase entirely. Used when navigating directly to a cached watch URL that already targets the correct channel - only
   * video detection, playback, and fullscreen setup are needed.
   */
  skipChannelSelection?: boolean;
}

/**
 * Runs a span of the tune under a phase-scoped overlay-handling poll. Creates the abort controller, launches the poll fire-and-forget for the given phase, hands the
 * body an abort() it calls before diagnosing a blocked page (so the poll cannot keep clicking mid-classification), and always aborts the poll when the body settles.
 * The video wait manages its own poll directly because it composes the poll with the embed-gate race and the paired reload; every other span of the tune uses this
 * helper, which is why the phase is typed to exclude videoWait. The poll is launched through the injected deps, so every phase shares the single startOverlayHandling
 * call the video wait already uses.
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile.
 * @param phase - The overlay phase covering this span (any phase but videoWait, whose choreography is bespoke).
 * @param deps - The injected tune collaborators; the covering poll is launched through deps.startOverlayHandling.
 * @param run - The span to run; receives an abort() that stops the covering poll immediately, for use before a blocked-page diagnosis.
 * @returns The span's result.
 */
async function withOverlayGuard<T>(page: Page, profile: ResolvedSiteProfile, phase: Exclude<OverlayPhase, "videoWait">, deps: VideoTuneDeps,
  run: (abort: () => void) => Promise<T>): Promise<T> {

  const controller = new AbortController();

  void deps.startOverlayHandling(page, profile, { clock: deps.clock, phase, signal: controller.signal });

  try {

    return await run(() => { controller.abort(); });
  } finally {

    controller.abort();
  }
}

/**
 * Performs all post-navigation channel initialization: selects the channel, finds the video context, clicks to play if needed, waits for video readiness, and
 * ensures playback with fullscreen styling. This function is separated from navigateToPage() so that retryOperation() in pageCapture.ts can wrap only navigation with a
 * timeout, while channel selection and video setup run with their own internal time budgets (click retry loops, videoTimeout, etc.) without being killed by the
 * navigation timeout.
 *
 * When channel selection fails because the guide surface itself never rendered, the function reloads the page and retries selection once. That failure class is
 * transient - a rail whose lazy tiles never populated, an SPA shell that did not come up - and a reload is what cures it. A failure on a guide that did render,
 * such as a channel name that is simply not in the lineup, gets no retry: reading the same rendered guide again would fail the same way, more slowly. A selection
 * the guide refused as outside the account's plan takes no retry and answers the plan's refusal naming the provider.
 *
 * A requested site that declares a profile selection screen can show it over its guide or route to it in the guide's place, so a failed selection passes the
 * screen before anything else. A pass that answered the screen selects once more in place of that reload, and a screen the pass could not answer ends the tune
 * on the pass's error, which no reload or diagnosis could change.
 *
 * The video wait runs one second pass at most: after an accepted embed gate, after the requested site's profile selection screen showed during the wait and
 * was passed, or on a first tune that ran no channel selection when its player's own first load failed - the first manifest refused and the video still not
 * playable after a grace, or the readiness wait lapsed on a page that classifies as unknown. The screen enters the second pass through its pass and every
 * other trigger through a reload. Each second pass re-runs context resolution and a second readiness wait, never a third, and a first tune reloads only when
 * that second pass fits what is left of the establishment's bound and its stream is still running.
 *
 * Once the video is ready, a channel's tune whose provider declares its player page fails ahead of the playback step when the page stands on any other path.
 *
 * A tune whose playable video is optional keeps the channel its selection reached when its first wait lapses on a page the classification does not recognize: it
 * takes no reload and no playback step, still meets the player-path check, and answers that its video lapsed.
 *
 * @param page - The Puppeteer page object.
 * @param profile - The site profile containing all behavior flags.
 * @param options - Optional behaviors. See InitializePlaybackOptions.
 * @param deps - Injected tune collaborators for testing; defaults to defaultVideoTuneDeps in production.
 * @returns The video context (frame or page) for subsequent monitoring, a directTune flag when the channel was tuned via API interception, and playableLapsed
 *   when a tune whose playable video is optional ended without a playable video.
 */
export async function initializePlayback(page: Page, profile: ResolvedSiteProfile, options: InitializePlaybackOptions = {},
  deps: VideoTuneDeps = defaultVideoTuneDeps): Promise<TuneResult> {

  const elapsed = startTimer(deps.clock);

  // The tune's stream signal, read once as the tune starts. Termination aborts the signal and then unregisters it, so a check looking it up after the stream
  // ended would find nothing registered and go on as though the stream were live; the signal held from here still reads as aborted for the rest of the tune.
  const streamSignal = getStreamSignal();
  const { firstTune, persistResolution, playableVideoOptional = false, providerLinkWall = false, requestedUrl, skipChannelSelection = false } = options;

  // A tune runs a channel selection unless it skips one or its profile names no channel to select, which selectChannel answers at once.
  const runsSelection = !skipChannelSelection && isChannelSelectionProfile(profile);

  // A first tune may reload only when it ran no channel selection, because a reload after a guide walk lands on whatever the page then shows, a different channel
  // included, while a direct URL or a single-channel page reloads onto the channel it asked for.
  const reloadEligible = (firstTune !== undefined) && !runsSelection;

  // The profile selection screen the requested site declares, with the URL the tune loaded. The video wait watches for it and a failed selection passes it, and
  // a tune with no requested URL, or on a site that declares no screen, runs neither.
  const declaredPicker = (requestedUrl === undefined) ? null : getProfilePicker(requestedUrl);
  const picker = ((requestedUrl === undefined) || (declaredPicker === null)) ? null : { declared: declaredPicker, url: requestedUrl };

  // Passes a declared screen for a return address, loading the page back through the tune's own route, which runs inside a ceiling of the navigation timeout
  // on the tune's clock, a navigator's waits after its load included, so a load that never settles cannot hold the tune.
  const passPicker = async (declared: DeclaredProfilePicker, returnTo: string): Promise<ProfilePickerOutcome> => passProfilePicker(page, {

    clock: deps.clock,
    declared,
    navigate: async (url: string): Promise<void> => navigateToPage(page, url, profile, { ceilingMs: CONFIG.streaming.navigationTimeout, clock: deps.clock }),
    returnTo
  });

  // Mute any existing video elements to suppress wrong-channel audio during tuning. On SPA-based providers (Hulu, Fox, USA Network, etc.), a default livestream
  // auto-plays when the page loads. Since the capture pipeline is already running, this audio bleeds into the stream until channel selection completes and
  // ensurePlayback() unmutes the correct channel. For providers where no video exists yet, this is a harmless no-op.
  await muteExistingVideos(page);

  // The channel-selection walk, video-context resolution, and click-to-play run under a tuneSetup overlay poll, so a cookie banner or per-site modal that appears
  // during those phases is dismissed rather than silently burning their budgets. The guard aborts the poll at the phase boundary (its finally) before the video
  // wait launches its own poll, and each in-span failure aborts it explicitly before the blocked-page diagnosis so the poll cannot keep clicking mid-classification.
  const setup = await withOverlayGuard(page, profile, "tuneSetup", deps, async (abortGuard): Promise<{ context: Frame | Page; directTune: boolean;
    refusalAfter: number | undefined; }> => {

    // For multi-channel players (like usanetwork.com/live with multiple channels), select the desired channel from the UI. The selectChannel function checks the
    // profile's channelSelection strategy and channelSelector to determine if/how to select a channel. Skipped when navigating directly to a cached watch URL,
    // since the URL already targets the correct channel.
    let directTune = false;

    // The instant after which an authorize answer can carry the plan's refusal of the tuned channel, the tune clock's monotonic reading the link watch orders its
    // answers by: the moment a selection reached the channel, since an answer before then authorizes whatever channel the page played first, and none for a tune
    // that runs no selection, whose watch has read since before its navigation.
    let refusalAfter: number | undefined;

    if(!skipChannelSelection) {

      let channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });

      if(!channelResult.success) {

        /* A selection can fail on the requested site's profile selection screen, which a site lays over its guide or routes to in the guide's place, so the
         * screen is passed first, on the page the selection left. A pass that answered it selects once more in place of the guide retry below; a screen the pass
         * could not answer ends the tune on the pass's error, which no reload or diagnosis could change. With no screen showing, the failure takes the guide
         * retry and the diagnosis as it would have. A ProfilePickerError the selection raised itself leaves from the call above and never reaches the pass.
         */
        const pass: ProfilePickerOutcome = (picker === null) ? { kind: "absent" } : await passPicker(picker.declared, picker.url);

        if(pass.kind === "failed") {

          throw pass.error;
        }

        if(pass.kind === "passed") {

          // The pass may have loaded the page back, which auto-plays its default channel again, so the page is muted before the second selection as it is after
          // the guide retry's reload.
          await muteExistingVideos(page);

          channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });
        }

        /* The guide surface never rendered, so there was nothing for the strategy to read. That is the transient class - lazy tiles that never populated, an SPA
         * shell that did not come up, a stale overlay left across the grid - and a reload clears all of it at once, more thoroughly than dismissing anything
         * would. This is the coordinator's whole-selection retry, and a pass that answered a profile selection screen above takes its place: providers own the
         * cheap retries inside a single attempt, the coordinator owns this one.
         *
         * The budget it spends: the retry only fires after a selection has already failed, which for most providers costs up to videoTimeout and for Hulu - whose
         * grid strategy chains a list wait and a rows wait, each holding videoTimeout - twice that. The reload adds up to its ceiling, Hulu's route to its guide
         * included, and a reload whose route stops waiting warns and leaves the second selection the page as it stands. Hulu's worst case therefore runs past the
         * playback-initialization bound and is truncated by it, failing exactly as the un-retried attempt was already going to fail. The bound is deliberately
         * left where it is: the retry can never make a tune worse than the certain failure it replaces.
         * The video wait's first-tune reload never adds to this budget, because a tune that ran selection takes none, and it runs only when its own second pass
         * fits the ceiling.
         */
        if((pass.kind === "absent") && (channelResult.guideUnavailable === true)) {

          // A guide wait the tune's own stream ended answers as a guide that never rendered, but the stream's end says nothing about the page, so a tune whose
          // stream has ended leaves on that stream's reason rather than warning and reloading a page nobody is waiting on.
          streamSignal?.throwIfAborted();

          LOG.warn("Channel selection failed because the guide did not render: %s. Reloading the page and retrying once.",
            formatError(channelResult.reason ?? "Unknown reason"));

          await reloadPage(page, profile, deps.clock);

          // The reloaded page auto-plays its default channel again, and capture is live for the whole tune, so that audio would bleed into the recording until the
          // second selection lands. The re-establishment path mutes after its own reload for the same reason.
          await muteExistingVideos(page);

          channelResult = await deps.selectChannel(page, profile, { clock: deps.clock, persistResolution });
        }

        if(!channelResult.success) {

          /* A guide that lists the channel as outside the account's plan has already said why it will not play, so the tune answers the plan's refusal naming the
           * provider whose page it stands on, the lookup the player-page check makes, ahead of any diagnosis. A page no provider owns leaves the failure as it
           * stands.
           */
          const planProvider = (channelResult.outsidePlan === true) ? deps.getProviderForDomain(extractDomain(page.url())) : undefined;

          if(planProvider) {

            throw refusePlan(planProvider.label);
          }

          const selectionError = new TuneFailureError({ kind: "notFound" }, "Channel selection failed: " + (channelResult.reason ?? "Unknown reason."),
            { cause: channelResult.cause });

          // With the requested URL in hand, diagnose the still-open page before failing - the selection may have failed because a sign-in wall or consent prompt is
          // where the guide should be. An unknown classification rethrows this same error, so the undiagnosed outcome is identical to the plain throw below. No
          // selection has reached the channel, so every authorize answer standing is another channel's and the diagnosis reads no plan's refusal.
          if(requestedUrl !== undefined) {

            // Stop the tuneSetup poll before probing the page, so it cannot keep clicking mid-classification; the guard's finally remains the safety net.
            abortGuard();

            await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, selectionError, deps, null);
          }

          throw selectionError;
        }
      }

      refusalAfter = runsSelection ? deps.clock.monotonic() : undefined;
      directTune = channelResult.directTune ?? false;

      LOG.debug("timing:tune", "Channel selection complete. (+%sms)", elapsed());
    }

    // Find the video context, which may be an iframe for embedded players. Some streaming sites embed their video player in an iframe, requiring us to search
    // through frames to find the one containing the video element. For iframe-handling profiles this can reject with a raw selector timeout when the player iframe
    // never appears, so with the requested URL in hand the failure routes through the blocked-page diagnosis; an unknown classification rethrows the original
    // rejection unchanged.
    let context: Frame | Page;

    try {

      context = await findVideoContext(page, profile, deps.clock);
    } catch(contextError) {

      if(requestedUrl !== undefined) {

        // Stop the tuneSetup poll before probing the page, so it cannot keep clicking mid-classification; the guard's finally remains the safety net.
        abortGuard();

        await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, contextError, deps, refusalAfter);
      }

      throw contextError;
    }

    LOG.debug("timing:tune", "Video context found. (+%sms)", elapsed());

    // For clickToPlay sites, we need to click an element to start playback. These players require user interaction to begin playing, even with autoplay enabled. If
    // clickSelector is set, we click that element (typically a play button overlay); otherwise we click the video element directly.
    if(profile.clickToPlay) {

      const clickTarget = profile.clickSelector ?? "video";

      try {

        // Wait for the click target to appear in the DOM, holding the video timeout on the shared page wait. Play button overlays may be rendered after initial page
        // load.
        await waitOnTunePage({ clock: deps.clock, describe: "the click-to-play target " + clickTarget, page, ready: untilSelector(context, clickTarget),
          windowMs: CONFIG.streaming.videoTimeout });
        await withEvaluateBound(() => context.click(clickTarget));

        LOG.debug("timing:tune", "Click-to-play complete. (+%sms)", elapsed());
      } catch(clickError) {

        LOG.warn("Could not click %s to initiate playback: %s.", clickTarget, formatError(clickError));
      }
    }

    return { context, directTune, refusalAfter };
  });

  let context = setup.context;
  const directTune = setup.directTune;

  // Wait for the video to become playable (readyState >= 3), while a fire-and-forget overlay-handling poll runs concurrently to reject cookie-consent banners,
  // accept embedded-player consent gates, and dismiss the profile's per-site modal. The poll never blocks the wait. If it accepts an embed gate, the in-flight wait
  // is abandoned and the page is reloaded once so the now-permitted player iframe is created and the video resolves on the second pass. A first tune reloads the
  // same way when its player's own first load failed: its first manifest was refused and the video is still not playable a grace later, or the wait lapsed on a
  // page that classifies as unknown. The requested site's profile selection screen, showing during the wait, abandons it the same way, and the screen's pass
  // takes the reload's place before the second pass. If the wait fails with a consent prompt still blocking the page, an actionable detect-and-guide error
  // replaces the cryptic selector timeout.

  // Signals an embed-gate acceptance, so the video wait below can be raced against it.
  const embedGate = Promise.withResolvers<"gate">();

  // Stops the overlay poll once the wait settles, so it does not keep interacting with a page that is already done.
  const overlayController = new AbortController();

  // Abandons the in-flight video wait when a second pass supersedes it, so the superseded wait rejects silently instead of logging a misleading readiness
  // timeout, and cancels a refused manifest's grace and ends the profile selection screen's watch once the race has settled, so no timer outlives the wait.
  const waitController = new AbortController();

  // Holds the tune to one second pass across every trigger: the embed gate, the profile selection screen, the refused first manifest and the lapsed first load.
  let reloaded = false;

  // Set when a tune whose playable video is optional keeps the channel its selection reached after its first wait lapsed, which skips the playback step.
  let playableLapsed = false;

  /* The first wait's lapse, which the wait hands here in place of its readiness warning, so the catch below writes the one line the lapse's answer calls for:
   * the merged line when the reload goes ahead, and the readiness warning on every other exit. The lapse is a field rather than a bare local because a closure
   * sets it, which the compiler's narrowing of a local cannot see.
   */
  const firstLapse: { lapse: Nullable<VideoReadyLapse> } = { lapse: null };

  void deps.startOverlayHandling(page, profile, {

    clock: deps.clock,
    onEmbedGateAccepted: (): void => {

      embedGate.resolve("gate");
    },
    phase: "videoWait",
    signal: overlayController.signal
  });

  /* Whether a first tune's refusal or lapse trigger may reload the page now: the tune is eligible and has not reloaded, its stream still runs, and the reload's
   * second pass fits what is left of the establishment's bound. A tune refused only for its stream or its bound says so at debug, naming what the bound has left
   * and what a reload needs, so a tune that kept waiting or failed with no reload carries its reason.
   */
  const reloadPermitted = (): boolean => {

    if(!reloadEligible || reloaded) {

      return false;
    }

    const fit: FirstTuneReloadFit = {

      boundMs: firstTune.boundMs,
      elapsedMs: elapsed(),
      iframe: profile.needsIframeHandling,
      iframeInitDelayMs: CONFIG.playback.iframeInitDelay,
      iframeWaitMs: CONFIG.streaming.videoTimeout,
      reloadCeilingMs: documentReloadCeilingMs(),
      videoTimeoutMs: profile.videoTimeout ?? CONFIG.streaming.videoTimeout
    };

    if(!firstTune.signal.aborted && firstTuneReloadFits(fit)) {

      return true;
    }

    LOG.debug("browser:video", "The first tune's reload is skipped because %s, with %sms left of the establishment bound and %sms needed for a reload.",
      firstTune.signal.aborted ? "its stream was terminated" : "the reload does not fit", fit.boundMs - fit.elapsedMs, firstTuneSecondPassMs(fit));

    return false;
  };

  /* The video wait's one second pass, the sequence every trigger shares, entered through the step its trigger hands it: the page reloaded, or the requested
   * site's profile selection screen passed. The video wait's own overlay poll is stopped first: it may accept an embed gate, which the page after the entry must
   * never see, and the post-reload poll takes over. The superseded first wait is abandoned, the entry runs, and context resolution and a second wait run under
   * the postReload poll, so a cookie banner or per-site modal that re-renders after the entry is still cleared. That poll's policy forbids the embed-gate accept:
   * a second acceptance would re-detect unrelated consent overlays elsewhere on the page (carousel video tiles on a site like france24), scroll one into view,
   * and click it - yanking the main player offscreen and suppressing its autoplay. The phase makes that misfire structurally impossible while keeping cookie
   * rejection and modal dismissal live. Nothing is muted after the entry, because ensurePlayback follows the second wait. The second wait takes a fresh full
   * deadline of its own.
   */
  const reloadOnce = async (enter: () => Promise<void>): Promise<Frame | Page> => {

    reloaded = true;
    overlayController.abort();
    waitController.abort();

    await enter();

    return withOverlayGuard(page, profile, "postReload", deps, async (): Promise<Frame | Page> => {

      const reloadedContext = await findVideoContext(page, profile, deps.clock);

      await waitForVideoReady(reloadedContext, profile, { clock: deps.clock });

      return reloadedContext;
    });
  };

  // The entry the embed gate, the refused first manifest and the lapsed first load take into the second pass: the page loaded again.
  const reload = async (): Promise<void> => reloadPage(page, profile, deps.clock);

  try {

    // The first wait, held apart from the race so a refusal that cannot reload keeps waiting on it.
    const firstWait = waitForVideoReady(context, profile, { clock: deps.clock, onLapse: (lapse): void => { firstLapse.lapse = lapse; },
      signal: waitController.signal }).then((): VideoWaitOutcome => ({ kind: "video" }));
    const gate = embedGate.promise.then((): VideoWaitOutcome => ({ kind: "gate" }));

    // The watch for the requested site's profile selection screen runs under the wait's controller, so it ends with the race. It answers null only once that
    // controller has ended it, when no race is left to answer, so that answer becomes a promise that never settles rather than an outcome.
    const screen = (picker === null) ? null : watchForProfilePicker(page, { clock: deps.clock, declared: picker.declared, signal: waitController.signal,
      url: picker.url }).then(async (returnTo): Promise<VideoWaitOutcome> => (returnTo === null) ? Promise.withResolvers<never>().promise :
      { declared: picker.declared, kind: "picker", returnTo });

    /* The watch for the stream limit screen the requested site's provider declares runs under the wait's controller as well, and answers the tune's error once
     * the screen shows, so a tune at the service's limit fails within a cadence of the screen rather than at the end of the wait. Its false answer comes only
     * once the controller has ended it, so it too becomes a promise that never settles.
     */
    const limitProvider = (requestedUrl === undefined) ? undefined : deps.getProviderForDomain(extractDomain(requestedUrl));
    const limitScreen = limitProvider?.streamLimit?.screenText;
    const limit = ((limitProvider === undefined) || (limitScreen === undefined)) ? null : watchForStreamLimit(page, { clock: deps.clock, screenText: limitScreen,
      signal: waitController.signal }).then(async (shown): Promise<VideoWaitOutcome> => shown ? { error: new StreamLimitError(limitProvider.label), kind: "limit" } :
      Promise.withResolvers<never>().promise);

    // The entries every race holds: the wait, the gate and, on a site that declares them, the watches for its profile selection screen and its stream limit screen.
    const racers = [ firstWait, gate, screen, limit ].filter((racer): racer is Promise<VideoWaitOutcome> => racer !== null);

    // A first tune whose first manifest the server refused gives its player the grace to recover on its own, then answers "refused" with the status. The grace
    // runs under the wait's controller, so it ends with the race rather than outliving it.
    const refusal = (reloadEligible && (firstTune.manifestRefusal !== null)) ? firstTune.manifestRefusal.then(async (status): Promise<VideoWaitOutcome> => {

      await deps.clock.delay(MANIFEST_REFUSAL_GRACE_MS, { signal: waitController.signal });

      return { kind: "refused", status };
    }) : null;

    /* Race the video wait against an embed-gate acceptance, the requested site's profile selection and stream limit screens and a first tune's refused first
     * manifest. A present gate is accepted within a few seconds, so it reliably wins against the much longer video timeout, and a screen wins as soon as its watch
     * reads it; a plain successful tune resolves "video" with the overlay poll and the watches cheap no-ops, and a video that plays within the refusal's grace
     * wins as well. A rejection of the wait - a lapse, a closed page - rejects the race, and the catch below diagnoses it and, for a first tune's lapse on an
     * unrecognized page, reloads.
     */
    let outcome = await Promise.race(refusal ? [ ...racers, refusal ] : racers);

    // A refusal that may not reload drops out of the race, and the tune waits on as a plain tune would, an accepted embed gate and each screen's watch included.
    if((outcome.kind === "refused") && !reloadPermitted()) {

      outcome = await Promise.race(racers);
    }

    switch(outcome.kind) {

      case "gate": {

        // The site withheld the player iframe behind a consent gate that we accepted; consent now persists, so a single reload re-renders the page with the player
        // present and the video resolves on the second pass. A consent overlay that genuinely persists past the reload falls through to the detect-and-guide path
        // below.
        LOG.debug("browser:consent", "Embedded-player consent gate accepted; reloading to resolve the player.");

        context = await reloadOnce(reload);

        break;
      }

      case "picker": {

        // The site showed its profile selection screen over the wait. The screen's pass enters the second pass in place of a reload, loading back the address the
        // page had before the screen where the screen routed away from it, and a screen the pass could not answer ends the tune on the pass's error.
        const { declared, returnTo } = outcome;

        context = await reloadOnce(async (): Promise<void> => {

          const pass = await passPicker(declared, returnTo);

          if(pass.kind === "failed") {

            throw pass.error;
          }
        });

        break;
      }

      case "limit": {

        // The service shows it plays no more streams for the account, which no reload, diagnosis or second wait changes, so the tune ends on the limit.
        throw outcome.error;
      }

      case "refused": {

        LOG.warn("The service refused this tune's first stream manifest with HTTP %s, and the video is still not playing %s later, so the page is " +
          "reloaded once.", outcome.status, formatProseDuration(MANIFEST_REFUSAL_GRACE_MS));

        context = await reloadOnce(reload);

        break;
      }

      default: {

        break;
      }
    }
  } catch(videoError) {

    // The race is over, so a refused manifest's grace still pending is cancelled and the profile selection screen's watch ended.
    waitController.abort();

    /* The first wait's lapse, when this rejection is the one it handed over. A rejection from anywhere else, a second wait's among them, reads none, and the
     * second wait writes its own readiness warning. Every exit below that does not reload writes the warning the first wait withheld, after whatever line the
     * exit's own reading writes, and the reload writes the merged line in its place.
     */
    const lapse = (firstLapse.lapse?.error === videoError) ? firstLapse.lapse : null;
    const warnLapse = (): void => {

      if(lapse) {

        warnVideoNotReady(lapse);
      }
    };

    // A profile selection screen the pass could not answer, met by the video wait's own pass or by a reload's navigator, is the tune's answer as it stands,
    // because the classifier could read the screen, or a PIN prompt behind it, as a sign-in wall. A stream limit screen the watch read stands the same way,
    // since nothing the classification or a reload could do changes it.
    if((videoError instanceof ProfilePickerError) || (videoError instanceof StreamLimitError)) {

      throw videoError;
    }

    // Playback never became ready. Without the requested URL there is nothing to classify the page against, so the failure propagates exactly as it occurred.
    if(requestedUrl === undefined) {

      warnLapse();

      throw videoError;
    }

    // Stop the overlay poll before probing the page, so it cannot keep clicking mid-classification. The finally below remains the safety net for every exit.
    overlayController.abort();

    // Classify the still-open page first - a provider's playback wall, a sign-in wall or a still-blocking consent prompt found there replaces the cryptic selector
    // timeout with an actionable error, and is never reloaded.
    const blocked = await classifyBlockedTune(page, requestedUrl, providerLinkWall, deps, setup.refusalAfter);

    if(blocked) {

      warnLapse();

      throw blocked;
    }

    // A tune whose playable video is optional answers a first wait that lapsed on an unrecognized page by keeping the channel its selection reached, because its
    // caller reads the channel's manifest rather than its picture. The lapse is written at debug in place of the readiness warning, and the tune leaves the catch
    // for the player-path check without the reload the lapse would otherwise earn. An unrecognized page whose first wait lapsed, rather than closed under it, on a
    // first tune that has not reloaded is the player's own first load failing, which one reload may cure. The lapse the wait handed over is that timeout, so no
    // lapse means no reload. Any other failure on an unrecognized page rethrows this same rejection unchanged.
    if(playableVideoOptional && (lapse !== null)) {

      LOG.debug("browser:video", "The video did not become playable within %s (%s), and the tune keeps the channel its selection reached.",
        formatProseDuration(lapse.timeoutMs), lapse.phrase);

      playableLapsed = true;
    } else if((lapse === null) || !reloadPermitted()) {

      warnLapse();

      throw videoError;
    } else {

      LOG.warn("The video did not become playable within %s on this tune's first load (%s), so the page is reloaded once.", formatProseDuration(lapse.timeoutMs),
        lapse.phrase);

      // The second wait's own failure is diagnosed and thrown, with no third wait; a second wait that resolves falls through to the playback step below, as
      // every other route through the wait does.
      try {

        context = await reloadOnce(reload);
      } catch(reloadError) {

        // The reload re-enters the strategy's navigator, which can meet a profile screen (Hulu's hub). A pass that could not answer it is the tune's answer as it
        // stands, because the classifier could read the screen, or a PIN prompt behind it, as a sign-in wall, and a stream limit screen stands the same way.
        if((reloadError instanceof ProfilePickerError) || (reloadError instanceof StreamLimitError)) {

          throw reloadError;
        }

        await diagnoseBlockedTune(page, requestedUrl, providerLinkWall, reloadError, deps, setup.refusalAfter);

        throw reloadError;
      }
    }
  } finally {

    overlayController.abort();
    waitController.abort();
  }

  if(!playableLapsed) {

    LOG.debug("timing:tune", "Video ready. (+%sms)", elapsed());
  }

  /* A channel's tune has reached its channel only on the page its provider's channels play on, so a ready video read on any other path fails the tune, whichever route
   * it took. The failure counts against a direct URL, which earns the tune its one retry through the guide. A tune with no channel selector asked for the page it is
   * on, so it is left alone.
   */
  if(profile.channelSelector) {

    const provider = deps.getProviderForDomain(extractDomain(page.url()));

    if(provider?.playerPathPattern && !provider.playerPathPattern.test(URL.parse(page.url())?.pathname ?? "")) {

      LOG.warn("The tune failed because %s did not open its player page.", provider.label);

      throw new TuneFailureError({ kind: "playerPage" }, "Tune failed: " + provider.label + " did not open its player page.");
    }
  }

  // A tune that kept its channel without a playable video has no playback to start, so it answers here.
  if(playableLapsed) {

    return { context, directTune, playableLapsed: true };
  }

  // Ensure playback is started, unmuted, and fullscreen. This clicks the profile's fullscreen button when it has one, applies the CSS styling that raises the
  // video above the page, and enforces volume settings.
  await ensurePlayback(page, context, profile, { clock: deps.clock });

  LOG.debug("timing:tune", "Playback ensured. (+%sms)", elapsed());

  return { context, directTune };
}

/**
 * Tunes to a channel by navigating to the URL and initializing video playback. This is the recovery path's tune: the playback monitor calls it to bring a stream
 * back by navigating the page again. Initial stream setup and native re-establishment reach the same phases through establishChannelPlayback in
 * streaming/setup/channelPlayback.ts, which composes navigation and playback initialization with the per-path policy each of those callers carries. Both routes land in
 * initializePlayback, so the channel selection, video detection, and playback steps a recovered stream runs are the steps a fresh one ran.
 *
 * The tuning process:
 * 0. Check cache: If a direct watch URL is cached, navigate to it and skip channel selection. On failure, let the cache coordinator classify the cause to
 *    decide whether the entry survives, and fall through - unless a profile screen the pass could not answer, or a service's stream limit screen, stopped the
 *    attempt, which ends the tune, because the guide route would meet the same screen.
 * 1. Navigate: Load the target URL using site-appropriate wait conditions
 * 2. Select channel: For multi-channel players, click the desired channel in the UI
 * 3. Find video: Locate the video element (which may be in an iframe)
 * 4. Click to play: For Brightcove-style players, click the video to start playback
 * 5. Wait for ready: Ensure the video has buffered enough data to play
 * 6. Ensure playback: Start playback, unmute, and apply fullscreen styling
 *
 * Note: Stream context for logging is automatically retrieved from AsyncLocalStorage. Callers should wrap their stream handling code in runWithStreamContext() to
 * ensure log messages include the stream ID prefix.
 *
 * @param page - The Puppeteer page object.
 * @param url - The URL to navigate to.
 * @param profile - The site profile containing all behavior flags.
 * @param clock - The clock this tune's timing lines and every collaborator it composes run on; defaults to the system clock.
 * @returns The video context (frame or page) for subsequent monitoring, and a directTune flag when the channel was tuned via API interception.
 */
export async function tuneToChannel(page: Page, url: string, profile: ResolvedSiteProfile, clock: Clock = systemClock): Promise<TuneResult> {

  const tuneElapsed = startTimer(clock);

  // Check for a direct watch URL. If available, navigate directly to it and skip channel selection, avoiding guide page navigation entirely. On failure, hand the
  // cause to the cache coordinator - which keeps the entry when the failure says nothing about the URL - and fall through to the normal guide-based flow, unless
  // a profile screen the pass could not answer, or a stream limit screen, stopped the attempt.
  const cachedUrl = await resolveDirectUrl(profile, page);

  if(cachedUrl) {

    try {

      LOG.debug("timing:tune", "Using cached direct URL for %s.", profile.channelSelector ?? "unknown");

      await navigateToPage(page, cachedUrl, profile);

      LOG.debug("timing:tune", "Direct URL navigation complete. (+%sms)", tuneElapsed());

      /* The deps object is composed per tune only here - on a level-3 recovery, or under a test - because this is the one path that can be handed a clock other
       * than the system's. The module default stays the shared const every other tune reads.
       */
      const result = await initializePlayback(page, profile, { skipChannelSelection: true }, { ...defaultVideoTuneDeps, clock });

      LOG.debug("timing:tune", "Tune complete (cached). Total: %sms.", tuneElapsed());

      return result;
    } catch(error) {

      invalidateDirectUrl(profile, error);

      // The guide route enters the site through the same navigator, so a profile screen the pass could not answer here would stop the fallback as well, and a
      // service's stream limit screen stands in front of the guide route as it does in front of the cached URL.
      if((error instanceof ProfilePickerError) || (error instanceof StreamLimitError)) {

        throw error;
      }

      LOG.warn("Cached direct URL failed for %s: %s. Falling back to guide navigation.", profile.channelSelector ?? "unknown", formatError(error));
    }
  }

  // Normal flow: navigate to the guide page URL and perform full channel selection.
  await navigateToPage(page, url, profile);

  LOG.debug("timing:tune", "Navigation complete. (+%sms)", tuneElapsed());

  // Perform all post-navigation initialization: channel selection, video context resolution, click to play, video readiness, and fullscreen. The guide URL is carried
  // along so a failed tune can diagnose the blocked page; the cached-direct attempt above deliberately does not pass it, since every failure there but a profile
  // screen's falls back to this authoritative path.
  const result = await initializePlayback(page, profile, { requestedUrl: url }, { ...defaultVideoTuneDeps, clock });

  LOG.debug("timing:tune", "Tune complete. Total: %sms.", tuneElapsed());

  return result;
}
