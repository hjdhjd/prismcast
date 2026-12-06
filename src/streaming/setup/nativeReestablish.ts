/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * nativeReestablish.ts: The native manifest refresh's re-establishment of a channel on its page.
 */

import { LOG, formatError, getStreamContext, runWithStreamContext } from "../../utils/index.ts";
import type { ManifestInterceptionResult, ManifestInterceptorOptions } from "../../browser/network/manifestInterceptor.ts";
import type { Nullable, ResolvedSiteProfile } from "../../types/index.ts";
import { adjudicateChannelSelection, computeDirectTuneKind, defaultEstablishChannelPlaybackDeps, establishChannelPlayback,
  establishmentBudgetMs } from "./channelPlayback.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CreatePageWithCaptureDeps } from "./pageCapture.ts";
import type { EstablishChannelPlaybackDeps } from "./channelPlayback.ts";
import type { Page } from "puppeteer-core";
import { defaultCreatePageWithCaptureDeps } from "./pageCapture.ts";
import { installManifestInterceptor } from "../../browser/network/manifestInterceptor.ts";
import { muteExistingVideos } from "../../browser/playback/video/element.ts";
import { navigateToPage } from "../../browser/playback/playback.ts";

// Channel Re-establishment.

/**
 * Options for re-establishing a stream's channel on its page.
 */
export interface ReestablishChannelManifestOptions {

  // The channel display name, used only to enrich the log context; null for an ad-hoc URL stream.
  channelName: Nullable<string>;

  // The live browser page to re-establish on. Supplied by the caller rather than captured, so a caller holding a page this stream has moved to drives the
  // re-establishment against the page it actually owns.
  page: Page;

  // The stream's resolved site profile, which decides the navigation wait strategy, the overlay policy, and the channel-selection strategy.
  profile: ResolvedSiteProfile;

  // The stream's string ID, which establishes the log context when the caller supplies none.
  streamIdStr: string;

  // The stream's configured channel URL. The re-establishment always navigates here and always runs channel selection.
  url: string;
}

/* The collaborators the re-establishment composes on, each defaulting to production: the playback initializer the shared establishment runs, the playlist
 * observer its interceptor installs, and the window sync every exit settles through. They are the ports the establishment and the interceptor already take, so a
 * suite drives the refresh's whole choreography without Chrome.
 */
export type ReestablishChannelManifestDeps = Partial<EstablishChannelPlaybackDeps & Pick<CreatePageWithCaptureDeps, "syncWindowVisibility">> &
  Pick<ManifestInterceptorOptions, "observeFactory">;

/* Re-establishes a stream's channel on its page and returns the fresh manifest interception, for the native token-refresh path. It runs the same establishment
 * composition the tune path runs - navigate under this path's own policy, stamp the observation epoch, initialize playback under the shared bound, then adjudicate
 * what the interception selected - so there is exactly one establishment sequence in this system. The deliberate divergences from the tune path are each owned here.
 * Navigation is single-attempt: both callers of the refresh chain bring their own retry ladders (the proactive timer re-arms failures with bounded backoff, and the
 * monitor escalates a persisting stall to capture fallback), so retrying inside would stack ladders and stretch a recovery the project wants fast. The route is
 * always the configured channel url with full channel selection: a cached direct URL and a skipped selection belong to the tune's own optimization, and the
 * re-establishment takes the click-verified route instead, so the kind it finalizes against carries no cached-direct-URL term. And a category selector's
 * re-resolved call sign is not persisted here: persistence belongs to the tune lifecycle, and the recovery paths already re-tune without it. Playback
 * initialization is bounded by the same race the tune uses, with the same abandon-on-timeout semantics; the remnant is bounded and act-limited - its phases expire
 * on their own internal timeouts, its consent poll can only reject cookie banners and dismiss per-site modals within its fixed window, and a later navigation on
 * the page force-settles whatever remains - so a subsequent refresh attempt starting on this page meets at worst a dying consent poll, never a competing channel
 * click. Failures normalize to null with a warning rather than throwing - the caller is a background refresh cycle whose ladder already owns the endgame. The body
 * runs under the stream's log context so the composed primitives' own lines carry the stream prefix: the ambient context is kept when a caller already established
 * one (the monitor's recovery path carries a richer context, show-name resolution included, that a nested run would replace rather than merge), and is supplied
 * only on the proactive timer's path, which has none. The page's audio is re-muted on the initialization's own settlement rather than at any fixed step: playback
 * establishment unmutes by direct property write, so an already-playing element stays audible until re-muted, and attaching the re-mute to the initialization
 * promise covers every outcome - success, failure, and a timed-out attempt whose establishment completes late - while the play-override the native upgrade
 * registered keeps future play() calls muted without re-registration. The navigation loads a page, which restores a minimized shared window, so every exit
 * settles the window afterwards, which covers every caller of the refresh chain: the proactive token refresh and the monitor's native reload.
 *
 * The refresh needs the channel's manifest rather than its picture, so its tune alone runs with its playable video optional: a player that idles after the
 * selection loaded the channel still yields the interception. Without a playing video to confirm the click, a guide tune accepts only a playlist that arrived
 * after its selection began. The epoch is stamped before the selection walk, so a default channel that loads during the walk passes that fence, and a
 * provider's verifier is what guards that case.
 *
 * @param options - The stream facts the re-establishment closes over. See ReestablishChannelManifestOptions.
 * @param deps - The playback initializer, playlist observer and window sync the refresh composes on, each defaulting to production. See
 *   ReestablishChannelManifestDeps.
 * @returns The verified manifest interception, or null when the channel could not be re-established.
 */
export async function reestablishChannelManifest(options: ReestablishChannelManifestOptions,
  deps: ReestablishChannelManifestDeps = {}): Promise<Nullable<ManifestInterceptionResult>> {

  const { channelName, page, profile, streamIdStr, url } = options;
  const { initializePlayback: initialize = defaultEstablishChannelPlaybackDeps.initializePlayback, observeFactory,
    syncWindowVisibility: settleWindow = defaultCreatePageWithCaptureDeps.syncWindowVisibility } = deps;

  const establish = async (): Promise<Nullable<ManifestInterceptionResult>> => {

    try {

      // The navigation allowance is one load's ceiling of the navigation timeout, since this path navigates once by design. The navigate below waits under it
      // and the observer's budget is sized from it, each reading this one value; establishmentBudgetMs owns why the observer has to outlive that allowance and
      // every step after it.
      const navigationAllowanceMs = CONFIG.streaming.navigationTimeout;
      const budgetMs = establishmentBudgetMs(navigationAllowanceMs);

      // Scope-bind the interceptor with "using" so its CDP observer is disposed on every exit from this function, including the early returns below.
      using handle = await installManifestInterceptor(page, budgetMs, { observeFactory });

      if(!handle) {

        LOG.warn("The channel for %s could not be re-established: the manifest interceptor did not install.", channelName ?? url);

        return null;
      }

      // Establish the channel through the shared composition: navigate, stamp the observation epoch - which fences anything the reloaded page auto-played so it
      // cannot win adjudication over the channel the selection lands on - then run playback initialization under the same bound the tune path uses.
      const tuneResult = await establishChannelPlayback(page, profile, handle, {

        initOptions: { playableVideoOptional: true, requestedUrl: url },

        // Navigate through the profile's own route, single-attempt by design, under the allowance above. A navigation failure throws to the catch below and
        // normalizes to null.
        navigate: async (): Promise<void> => {

          await navigateToPage(page, url, profile, { ceilingMs: navigationAllowanceMs });
        },

        // Restore the page's mute when the initialization settles. Playback establishment unmutes by direct property write, so an element that is already
        // playing stays audible until it is re-muted, and attaching the restore to the settlement is what covers every outcome rather than only the happy one.
        onInitSettled: (): void => {

          void muteExistingVideos(page);
        }
      }, { initializePlayback: initialize });

      // Adjudicate against this route's facts: the kind formula gets no cached-direct-URL term here, because the route above never takes one.
      const directTune = computeDirectTuneKind({ profile, strategyDirectTune: tuneResult.directTune ?? false });
      const verifyError = await adjudicateChannelSelection(handle, profile, directTune);

      // On a verifier-bearing master path the adjudication has already awaited this promise; on the vacuous path this await is the one that waits out the
      // finalize settle. Reading it before the verification result is contract rather than preference: an establishment that intercepted nothing has to report
      // exactly that, and the verification gates raise no objection for a null interception anyway, so the check order is what keeps each warning accurate to
      // its own outcome.
      const interception = await handle.promise;

      if(!interception) {

        LOG.warn("The channel for %s could not be re-established: no manifest was intercepted.", channelName ?? url);

        return null;
      }

      // A guide tune whose video never became playable has no picture confirming its click, so only a playlist from after its selection began answers it; one
      // from before is the page's own auto-played default.
      if(tuneResult.playableLapsed && !directTune && !interception.afterSelectionStart) {

        LOG.warn("The channel for %s could not be re-established: no playlist arrived after its selection began, and its video never became playable.",
          channelName ?? url);

        return null;
      }

      if(verifyError) {

        LOG.warn("The re-established channel for %s did not verify: %s", channelName ?? url, verifyError);

        return null;
      }

      return interception;
    } catch(error) {

      LOG.warn("The channel for %s could not be re-established: %s.", channelName ?? url, formatError(error));

      return null;
    } finally {

      // Not awaited, so the refresh's answer is not held behind the minimize's settle; the executor runs the pass outside this stream's context.
      void settleWindow();
    }
  };

  // Keep a caller's own context rather than nesting a thinner one inside it - the monitor's recovery context carries show-name resolution this frame cannot
  // rebuild - and establish one only where none exists, which is the proactive refresh timer's bare callback.
  if(getStreamContext()) {

    return establish();
  }

  return runWithStreamContext({ channelName: channelName ?? undefined, streamId: streamIdStr, url }, establish);
}
