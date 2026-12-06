/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hlsPlaylistObserver.ts: HLS-aware observer layered on top of the tab-wide network observer.
 */

import { LOG, chromeFetch, timeoutSignal } from "../../utils/index.ts";
import type { ObservedResponse, TabNetworkObserver } from "./tabNetworkObserver.ts";
import { classifyHlsPlaylist, extractChildPlaylistUrls, isLiveMediaPlaylist } from "../../native/probe.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import { observeTabResponses } from "./tabNetworkObserver.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This module is the HLS-aware layer on top of tabNetworkObserver. Its job is to deliver every recognized HLS playlist (URL + kind) observed anywhere in the tab
 * to a single callback. It encapsulates:
 *
 *   - URL filter: only `.m3u8` URLs (query string ignored) are eligible
 *   - Refusal report: a playlist response whose server refused it with a 4xx or 5xx status is never fetched, for every consumer, and is reported to the
 *     consumer that asks with its status and its wire-arrival sequence, since the refusal is the player's own load failing
 *   - Body fetch: Node-side fetch via chromeFetch (CDP's Network.getResponseBody is unreliable because Chrome's network cache can evict response bodies)
 *   - Classification: dispatch to classifyHlsPlaylist() to decide master vs media vs unknown
 *   - Per-URL deduplication: the same `.m3u8` URL fired multiple times during the observation window (typical: hls.js re-polling the chunklist every ~2s)
 *     produces exactly one body fetch and exactly one callback delivery
 *
 * It does not know about manifest selection policy - the channel-selection epoch, playlist membership, the liveness override, finalize semantics, or
 * predicate-based verification - those are consumer concerns and live in manifestInterceptor.ts (the long-lived interception path and the short-lived
 * predicate-match path). This module is the single source of truth for "given a tab, observe its HLS playlists"; any future feature that needs the same primitive
 * (debug logging of every observed playlist, playlist content archiving, etc.) consumes this module rather than re-implementing the filter + fetch + classify
 * pipeline.
 *
 * Dedup rationale. During a typical interception window the hls.js player inside an OOPIF re-polls its chunklist multiple times. Without dedup we would fetch
 * and classify the chunklist body once per poll, wasting CPU and network. Dedup is applied at the URL gate (before fetch is initiated) so an in-flight fetch is
 * not duplicated by a near-simultaneous second observation. URLs are kept in the set across both successful and failed fetches: a manifest URL that failed to
 * fetch is unlikely to succeed on an immediate retry, and the interceptor timeout in the consumer is the safety net for genuinely missed manifests. A refused
 * response never enters the set: the server answered with nothing to classify, and the same URL requested again after a page reload is fetched as any other.
 * A consumer that needs different dedup semantics (e.g., refetch every N seconds) constructs its own observer rather than parameterizing this one.
 */

// Timeout for the per-response manifest body fetch. The body is fed to classifyHlsPlaylist() to determine whether it is a master playlist; if Chrome's network
// cache evicts the body or the CDN serves a slow response, we abandon and treat the response as unclassifiable.
const MANIFEST_BODY_FETCH_TIMEOUT = 5000;

/**
 * A recognized HLS playlist observed by the tab, delivered as a discriminated union on kind so master-only and media-only facts each live on the arm that owns
 * them. Every arm carries the URL the player loaded and the wire-arrival sequence; the master arm adds its declared child playlist URLs, the media arm its
 * liveness. Unknown bodies (no `#EXT-X-STREAM-INF` and no `#EXTINF`/`#EXT-X-TARGETDURATION`) are never delivered.
 */
export type ObservedHlsPlaylist = ObservedHlsMasterPlaylist | ObservedHlsMediaPlaylist;

/**
 * The master (multivariant) arm of ObservedHlsPlaylist, delivered for a body carrying `#EXT-X-STREAM-INF`.
 */
export interface ObservedHlsMasterPlaylist {

  // The master's declared child playlist URIs resolved to absolute URLs - both variant streams and media renditions.
  readonly childUrls: readonly string[];

  // Master multivariant playlist marker (`#EXT-X-STREAM-INF` present).
  readonly kind: "master";

  // The wire-arrival ordinal assigned when this playlist was first observed, shared across kinds; see currentSequence for its 0-versus-first-observation meaning.
  readonly sequence: number;

  // Absolute URL of the HLS playlist.
  readonly url: string;
}

/**
 * The media (segment) arm of ObservedHlsPlaylist, delivered for a body carrying `#EXTINF` / `#EXT-X-TARGETDURATION`.
 */
export interface ObservedHlsMediaPlaylist {

  // Media segment playlist marker (`#EXTINF` / `#EXT-X-TARGETDURATION` present).
  readonly kind: "media";

  // True when the playlist carries neither an `#EXT-X-ENDLIST` marker nor a VOD playlist type, so it may still grow.
  readonly live: boolean;

  // The wire-arrival ordinal assigned when this playlist was first observed, shared across kinds; see currentSequence for its 0-versus-first-observation meaning.
  readonly sequence: number;

  // Absolute URL of the HLS playlist.
  readonly url: string;
}

/**
 * A playlist response whose server refused it, reported in place of a body fetch. It carries the wire-arrival sequence it took, so a consumer can tell the
 * first playlist the tab loaded from every later one, the HTTP status the server answered, and the URL the player requested.
 */
export interface ObservedHlsRefusal {

  // The wire-arrival ordinal the refused response took, from the same counter the delivered playlists take theirs from.
  readonly sequence: number;

  // The HTTP status the server answered, 400 or above.
  readonly status: number;

  // Absolute URL of the refused playlist.
  readonly url: string;
}

/**
 * Options accepted by observeHlsPlaylists(). The callback fires once per unique HLS playlist URL observed during the observer's lifetime.
 */
export interface HlsPlaylistObserverOptions {

  // The clock the manifest body fetch's bound arms on. The interceptor passes the tune's clock, so a tune drives that bound on the same timeline as the rest of
  // its work; a caller that holds no clock omits it and takes the system clock.
  readonly clock?: Clock;

  // Debug log category for the observer's lifecycle messages. Pass-through to LOG.debug so consumers can route messages through their own scope; both
  // manifestInterceptor.ts consumers (the long-lived interception and the predicate-verification path) currently pass "native:intercept".
  readonly logCategory: string;

  // Invoked once per unique recognized HLS playlist URL observed. The callback is synchronous; the observer awaits no return value.
  readonly onPlaylist: (playlist: ObservedHlsPlaylist) => void;

  // Invoked once per playlist response whose server refused it with a 4xx or 5xx status, in place of the body fetch; a consumer reads it as the player's own
  // load failing.
  readonly onRefused?: (refusal: ObservedHlsRefusal) => void;
}

/**
 * Handle returned by observeHlsPlaylists(). Implements both the project's dispose() convention and TC39 Symbol.dispose so callers may use either an explicit
 * dispose() call or the "using" keyword. Disposal is safe to call more than once and tears down the underlying tab network observer.
 */
export interface HlsPlaylistObserver extends Disposable {

  // Returns the most recently assigned wire-arrival sequence, or 0 before any playlist has been observed. Consumers fence "everything observed so far" against
  // this value without racing in-flight body-fetch deliveries: the ordinal is assigned synchronously at observation, ahead of the async fetch that delivers it.
  readonly currentSequence: () => number;

  // Releases the underlying tab network observer and stops further classification work. Safe to call multiple times; subsequent calls are no-ops.
  readonly dispose: () => void;

  // TC39 explicit resource management hook. Aliases dispose() so "using observer = ..." produces deterministic teardown at scope exit, including on thrown errors.
  readonly [Symbol.dispose]: () => void;
}

/**
 * Installs an HLS playlist observer on the given page. The callback fires once per unique recognized HLS playlist URL observed across the tab's entire target
 * tree (top frame, iframes including OOPIFs, workers, service workers). The OOPIF-aware transport is provided by tabNetworkObserver underneath; this observer
 * adds the HLS-specific filter, body fetch, classification dispatch, and per-URL dedup.
 *
 * Returns null when the underlying tab network observer could not be installed (page closed, root CDP session creation failed).
 *
 * @param page - The puppeteer page to observe.
 * @param options - Observer options: the playlist callback, the debug log category, and the clock the body fetch's bound arms on.
 * @returns The observer handle, or null if installation failed.
 */
export async function observeHlsPlaylists(page: Page, options: HlsPlaylistObserverOptions): Promise<Nullable<HlsPlaylistObserver>> {

  const { clock = systemClock, logCategory, onPlaylist, onRefused } = options;

  let disposed = false;

  // Wire-arrival sequence counter. Each eligible unique URL is assigned the next ordinal synchronously at the dedup gate - before its body fetch begins - and each
  // refused response one ahead of that gate, so the ordinal reflects the order responses arrived on the wire rather than the order their independent, racing
  // body fetches happen to resolve. Sequences start at 1, so a currentSequence() of 0 means nothing has been observed yet and an epoch fenced at 0 reads every
  // later observation as post-epoch. The bound: the ordinal reflects CDP-event arrival order at the client, and Chrome does not guarantee cross-session event
  // ordering for OOPIF targets, so the fence approximates wire order within event-delivery latency - a residual window of milliseconds, in place of the
  // seconds-wide body-fetch race a delivery-time ordering would carry.
  let sequenceCounter = 0;

  // Per-URL dedup state. We add a URL to seenUrls the moment we decide to fetch it - before the asynchronous chromeFetch resolves - so a second observation of
  // the same URL arriving while the first fetch is in flight does not initiate a duplicate fetch. URLs remain in the set for the observer's lifetime; the
  // consumer's interception window timeout bounds the memory footprint.
  const seenUrls = new Set<string>();

  // Handles a single response delivered by the tab network observer. Filters to .m3u8 URLs, reports a refused response, applies per-URL dedup, fetches the body
  // for classification, and dispatches the kind to the consumer callback. Wrapped in try/catch so a body-fetch failure on one URL does not interfere with
  // subsequent responses arriving on other URLs.
  const handleResponse = async (response: ObservedResponse): Promise<void> => {

    if(disposed) {

      return;
    }

    const { status, url } = response;

    // Strip query parameters before checking the extension. Many CDNs append cache-busting or tokenization query strings to .m3u8 URLs.
    const urlPath = url.split("?")[0] ?? "";

    if(!urlPath.endsWith(".m3u8")) {

      return;
    }

    // Refusal gate, ahead of the dedup gate. A refused playlist carries nothing to classify, so it is reported rather than fetched, and it takes the next
    // wire-arrival ordinal without entering the dedup set, so the same URL served later, after a page reload above all, is fetched as any other.
    if(status >= 400) {

      const sequence = ++sequenceCounter;

      LOG.debug(logCategory, "Observed .m3u8 response (seq %s) refused with HTTP %s: %s.", sequence, status, url.slice(0, 120));
      onRefused?.({ sequence, status, url });

      return;
    }

    // Dedup gate. We use the full URL (with query string) as the dedup key so two different tokenized URLs to the same playlist do not collapse. The chunklist
    // poll case - where hls.js fires the same exact URL repeatedly - is the workload this optimization targets.
    if(seenUrls.has(url)) {

      return;
    }

    seenUrls.add(url);

    // Assign the wire-arrival ordinal synchronously, immediately past the dedup gate and before the first await, so it reflects the order this response arrived
    // rather than the order its body fetch resolves against every other in-flight fetch. The local is carried across the fetch and is delivered on the observation.
    const sequence = ++sequenceCounter;

    LOG.debug(logCategory, "Observed .m3u8 response (seq %s): %s.", sequence, url.slice(0, 120));

    const bound = timeoutSignal(MANIFEST_BODY_FETCH_TIMEOUT, { clock });

    try {

      const response = await chromeFetch(url, { signal: bound.signal });

      if(!response.ok) {

        LOG.debug(logCategory, "Manifest fetch returned HTTP %s for %s.", response.status, url.slice(0, 120));

        return;
      }

      const body = await response.text();

      // Delegate the master/media decision to the canonical classifier. Recognized kinds (master, media) are forwarded to the callback together with the kind
      // label; consumers apply their own filter. Both consumers (installManifestInterceptor and awaitMatchingManifest) maintain their own resolved-flag guards,
      // but we still gate locally on the disposed flag so a callback that arrives after dispose is never invoked even if the consumer guard were absent.
      const kind = classifyHlsPlaylist(body);

      if(kind === "unknown") {

        LOG.debug(logCategory, "Skipping .m3u8 classified as unknown (no recognizable HLS directives).");

        return;
      }

      // The disposed flag may have flipped during the awaits above. Closure-captured mutation across awaits is invisible to ESLint's flow analysis (which is why
      // the next line carries an explicit disable), but it is observable at runtime and matters for race-safety: we never deliver a callback after dispose, full
      // stop. This guard lives here because race safety is the observer's responsibility, not the consumer's - consumers should not have to repeat it.
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
      if(disposed) {

        return;
      }

      // Build the arm the consumer sees. The per-kind facts are computed here, in the single pass over a body already fetched: a master carries its declared
      // children (for membership judgment upstream), a media carries its liveness (whether it may still grow). Both helpers never throw, so a degraded fact never
      // drops the whole observation.
      const playlist: ObservedHlsPlaylist = (kind === "master") ?
        { childUrls: extractChildPlaylistUrls(body, url), kind: "master", sequence, url } :
        { kind: "media", live: isLiveMediaPlaylist(body), sequence, url };

      onPlaylist(playlist);
    } catch(error) {

      LOG.debug(logCategory, "Could not fetch .m3u8 body: %s.", String(error));
    } finally {

      bound.cancel();
    }
  };

  const tabObserver: Nullable<TabNetworkObserver> = await observeTabResponses(page, {

    onResponse: (response): void => { void handleResponse(response); }
  });

  if(!tabObserver) {

    return null;
  }

  LOG.debug(logCategory, "HLS playlist observer installed.");

  // Reports the most recently assigned wire-arrival ordinal (0 before any observation). Consumers stamp an epoch against this so observations that arrive after
  // the stamp read as post-epoch, without racing the in-flight body-fetch deliveries that would arrive out of order under delivery-time ordering.
  const currentSequence = (): number => sequenceCounter;

  const dispose = (): void => {

    if(disposed) {

      return;
    }

    disposed = true;
    tabObserver.dispose();
    seenUrls.clear();
  };

  return { currentSequence, dispose, [Symbol.dispose]: dispose };
}
