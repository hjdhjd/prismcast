/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelPlayback.ts: The channel playback establishment a tune, its verification and the native refresh share.
 */

import type { ManifestInterceptionResult, ManifestInterceptorHandle } from "../../browser/network/manifestInterceptor.ts";
import type { Nullable, ResolvedSiteProfile, TuneResult } from "../../types/index.ts";
import { TimeLimitError, formatProseDuration, waitWithTimeout } from "../../utils/index.ts";
import { FINALIZE_SETTLE_DELAY } from "../../browser/network/manifestInterceptor.ts";
import type { FirstTuneReload } from "../../browser/playback/reloadBudget.ts";
import type { InitializePlaybackOptions } from "../../browser/playback/playback.ts";
import type { Page } from "puppeteer-core";
import { getProviderByStrategy } from "../../browser/tuning/channelSelection.ts";
import { initializePlayback } from "../../browser/playback/playback.ts";
import { isChannelSelectionProfile } from "../../types/index.ts";

// The playback-initialization safety-net timeout. Channel selection plus video setup runs after navigation with no outer timeout racing its internal click
// retries; for guideGrid strategies a selection failure triggers an overlay dismiss and retry, which doubles the channel-selection budget. 45 seconds accommodates
// that retry while still preventing a pathological hang if multiple internal timeouts chain sequentially. Consumed by both the phase-2 race and the interception
// budget below.
const PLAYBACK_INIT_TIMEOUT = 45000;

// Margin folded into the interception budget beyond the phases it explicitly sizes: the small span between phase-2 finishing and finalize firing (the
// capture-surface re-affirmation and the window-visibility sync, setupStream's pre-verification work) plus true slack. The interception window is a leak bound for
// a tune that dies without unwinding, not a latency bound - no healthy path waits on it - so its generosity costs nothing.
const INTERCEPTION_BUDGET_MARGIN_MS = 5000;

/* Decides whether the manifest a tune's interception selected belongs to the channel the profile selects, using the provider's own verifier when one exists. The
 * provider and channelSelector gates run before the interception promise is awaited, so a stream with nothing to verify never waits on the interception
 * here...the promise's settle time belongs only to the paths that consume it. Verification is gated to master-kind selections because a provider verifier like
 * Fox's reads the channel call sign from a fixed segment of the master CDN URL, and a media (chunklist) URL has a different path shape the verifier was never
 * calibrated for - a false tune-failure on a correct stream. Providers without a verifier, profiles without a channelSelector, non-master selections, and a null
 * interception all verify vacuously: the gates upstream are the only identity signal we have there, so the answer the state supports is no objection rather than a guess.
 *
 * @param interceptionPromise - The interception promise from the handle the tune finalized, awaited only once the gates above admit a verifier.
 * @param profile - The resolved site profile whose strategy names the provider and whose channelSelector names the expected channel.
 * @returns A human-readable failure reason when the manifest belongs to a different channel, or null when it verifies (including every vacuous case).
 */
export async function verifyManifestSelection(interceptionPromise: Promise<Nullable<ManifestInterceptionResult>>,
  profile: ResolvedSiteProfile): Promise<Nullable<string>> {

  const provider = getProviderByStrategy(profile.channelSelection.strategy);

  if(!provider?.verifyManifestForChannel || !profile.channelSelector) {

    return null;
  }

  const interception = await interceptionPromise;

  if(interception?.selectedKind !== "master") {

    return null;
  }

  return provider.verifyManifestForChannel(interception.manifestUrl, profile.channelSelector);
}

// Channel Establishment.

/**
 * Sizes the interception observation window for one establishment run. The observer has to outlive every phase that can feed it: the caller's own navigation
 * allowance (retry-aware on the tune path, a single attempt on the refresh path), the bounded playback initialization - a first tune's one reload and its second
 * wait included, since they run inside that bound - the settle the interceptor waits out before it resolves, and a margin covering the small span between those
 * phases. A window that expired mid-establishment would resolve with whatever the page load captured rather than the channel the selection landed on, which is
 * the outcome this budget forecloses. Because no healthy path waits on the timer - it is a leak bound for an establishment that dies without unwinding - its
 * generosity costs nothing.
 * @param navigationAllowanceMs - The caller's worst-case navigation allowance, including any retry backoff its own policy performs.
 * @returns The observation window, in milliseconds.
 */
export function establishmentBudgetMs(navigationAllowanceMs: number): number {

  return navigationAllowanceMs + PLAYBACK_INIT_TIMEOUT + FINALIZE_SETTLE_DELAY + INTERCEPTION_BUDGET_MARGIN_MS;
}

/**
 * Derives the direct-tune kind the interception is finalized against. A tune is direct when the route was a cached direct watch URL, when the strategy itself
 * resolved a direct tune through API interception, or when the profile has no DOM-based channel-selection step to run at all. The refresh path always navigates
 * the configured channel url with full selection, so it never has a cached direct URL to report and omits that term entirely.
 * @param options - The resolved profile plus the tune facts the kind reads: whether a cached direct URL was taken (absent on paths that cannot take one) and
 *   whether the strategy resolved a direct tune of its own.
 * @returns True when the interception should adjudicate as a direct tune.
 */
export function computeDirectTuneKind(options: { profile: ResolvedSiteProfile; strategyDirectTune: boolean; usedDirectUrl?: boolean }): boolean {

  return (options.usedDirectUrl ?? false) || options.strategyDirectTune || !isChannelSelectionProfile(options.profile);
}

/* The browser-boundary collaborator establishChannelPlayback composes on. Playback initialization is the one step that drives a live page, so injecting it lets
 * the composition's choreography be driven without Chrome while production runs the real function this module already imports. This is the
 * collaborator-injection form of the library's Clock port, the same shape CreatePageWithCaptureDeps uses.
 */
export interface EstablishChannelPlaybackDeps {

  readonly initializePlayback: typeof initializePlayback;
}

export const defaultEstablishChannelPlaybackDeps: EstablishChannelPlaybackDeps = { initializePlayback };

/* The per-path policy establishChannelPlayback carries. Everything that legitimately differs between the tune and the refresh arrives through here, so the step
 * order stays the composition's while each caller keeps the decisions that are genuinely its own.
 */
export interface EstablishChannelPlaybackOptions {

  // Options forwarded to playback initialization; each path supplies its own (the tune threads firstTune, persistResolution, providerLinkWall and
  // skipChannelSelection, the refresh supplies requestedUrl and playableVideoOptional). A first tune's option arrives without its bound, which the composition
  // completes, because the function that applies the bound is the one that states it.
  initOptions: Omit<InitializePlaybackOptions, "firstTune"> & { readonly firstTune?: Omit<FirstTuneReload, "boundMs"> };

  // Performs the caller's navigation policy in full - the tune wraps its retry ladder here, the refresh navigates single-attempt. The composition awaits this
  // before stamping the epoch, so the policy stays the caller's while the ordering stays the composition's.
  navigate: () => Promise<void>;

  // Invoked once when playback initialization settles - success, failure, or a late completion after the bounded wait lapsed. The caller closes over whatever
  // context the hook needs; the refresh path uses it to restore its mute. A tune's reading of a channel website's TV provider link takes no hook: the reading
  // stops when the tune's establishment ends, its page's entry keeping the reading it reached.
  onInitSettled?: () => void;
}

/**
 * Establishes a channel on a page: navigate under the caller's own policy, stamp the interception's observation epoch, then run playback initialization under
 * the module's safety-net bound. The tune path and the native refresh capability both run this, so the sequence and its ordering are written exactly once and
 * only per-path policy differs.
 * @param page - The page being established.
 * @param profile - The resolved site profile whose strategy drives navigation and channel selection.
 * @param handle - The interceptor observing this establishment, or null when nothing is observing it (a tab replacement, a skipped interception for a
 * capture-locked or DRM-cached channel, or an install that failed).
 * @param options - The caller's navigation policy, its initialization options, and an optional settlement hook. See EstablishChannelPlaybackOptions.
 * @param deps - Injected browser-boundary collaborator; defaults to the real playback initializer in production.
 * @returns The result playback initialization produced: the video context for subsequent monitoring, and the strategy's direct-tune flag where it resolved one.
 * @throws The caller's navigation failure, the initialization's own failure, or the bound's timeout error when the bound lapses first.
 */
export async function establishChannelPlayback(page: Page, profile: ResolvedSiteProfile, handle: Nullable<ManifestInterceptorHandle>,
  options: EstablishChannelPlaybackOptions, deps: EstablishChannelPlaybackDeps = defaultEstablishChannelPlaybackDeps): Promise<TuneResult> {

  const { initOptions, navigate, onInitSettled } = options;

  await navigate();

  // Channel selection begins here, so the observation epoch is stamped now - manifests seen earlier belong to page load (a guide page's auto-played default
  // channel), and guide-tune selection prefers a master observed after this point. A null handle means nothing is observing, so there is no epoch to stamp.
  handle?.markChannelSelectionStart();

  // A first tune's reload must fit the bound applied below, so the option is completed with that bound here.
  const { firstTune, ...forwarded } = initOptions;
  const initPromise = deps.initializePlayback(page, profile, firstTune ? { ...forwarded, firstTune: { ...firstTune, boundMs: PLAYBACK_INIT_TIMEOUT } } : forwarded);

  /* The settlement hook runs on the initialization's own settlement rather than a fixed step after the wait below, because only the promise knows which of
   * success, failure, or a late completion actually happened - and a late completion is reachable, since the wait abandons rather than cancels: a lapsed
   * initialization is not stopped, it winds down on its own bounded internal phases and can finish afterward. The trailing catch is the whole safety net for
   * the hook itself, absorbing a hook that throws as well as a structurally-permitted async hook that rejects, so this chain can never become a rejection
   * source of its own.
   */
  if(onInitSettled) {

    void initPromise.finally(() => onInitSettled()).catch(() => { /* The bounded wait below owns the initialization's failure. */ });
  }

  return waitWithTimeout(initPromise, PLAYBACK_INIT_TIMEOUT,
    { reason: new TimeLimitError("Playback initialization timed out after " + formatProseDuration(PLAYBACK_INIT_TIMEOUT) + ".") });
}

/**
 * Adjudicates what an establishment's interception selected: finalize it against the accurate direct-tune kind, then confirm the manifest belongs to the channel
 * the profile names. The tune path and the native refresh capability both run this, so finalize-then-verify is written exactly once.
 *
 * The stage hands on the interception promise rather than a resolved result, which is what keeps verifyManifestSelection's latency rule holding - its provider
 * and selector gates run before the promise is awaited, so a stream with nothing to verify never waits on the interception here.
 * @param handle - The interceptor this establishment installed, still observing.
 * @param profile - The resolved site profile whose strategy names the provider and whose channelSelector names the expected channel.
 * @param directTune - The direct-tune kind to finalize against.
 * @returns A human-readable failure reason when the manifest belongs to a different channel, or null when it verifies (including every vacuous case).
 */
export async function adjudicateChannelSelection(handle: ManifestInterceptorHandle, profile: ResolvedSiteProfile,
  directTune: boolean): Promise<Nullable<string>> {

  handle.finalize(directTune);

  return verifyManifestSelection(handle.promise, profile);
}
