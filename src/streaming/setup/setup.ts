/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.ts: The setup of a stream for a new request, with the stream's identifier and its URL validation.
 */

import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError } from "../../browser/chrome/browserSupervisor.ts";
import type { CreatePageWithCaptureDeps, CreatePageWithCaptureOptions, CreatePageWithCaptureResult } from "./pageCapture.ts";
import type { DeliveredSizeEvent, MonitorHandle, RecoveryMetrics, TabReplacementResult } from "../recovery/recovery.ts";
import { DirectUrlEstablishmentError, StreamSetupError, labelTuneSource, withSignInGuidance } from "./setupFailure.ts";
import { LOG, chromeFetch, extractDomain, formatError, hasWebScheme, runWithStreamContext, timeoutSignal } from "../../utils/index.ts";
import { MALFORMED_URL_MESSAGE, URL_REQUIRED_MESSAGE } from "../../config/channels/channelValidation.ts";
import type { MonitorCallbacks, MonitorStreamInfo } from "../recovery/monitor/contract.ts";
import type { Nullable, PixelSize, ResolvedChannel, ResolvedSiteProfile, UrlValidationResult } from "../../types/index.ts";
import { createPageWithCapture, defaultCreatePageWithCaptureDeps, disposePage } from "./pageCapture.ts";
import { getProfileForChannel, getProfileForUrl, resolveProfile } from "../../config/profiles/profiles.ts";
import { getServiceDisplayName, hasPredefinedSuffix } from "../../config/services/services.ts";
import type { CaptureSession } from "./captureSession.ts";
import type { ManifestInterceptorHandle } from "../../browser/network/manifestInterceptor.ts";
import type { Page } from "puppeteer-core";
import type { ProbeCacheIdentity } from "../../native/probe.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import type { VideoBitrateMode } from "../../capture/index.ts";
import { adjudicateChannelSelection } from "./channelPlayback.ts";
import { getCachedEncryption } from "../../native/probe.ts";
import { isCaptureFailure } from "./captureProbe.ts";
import { isHeldChannel } from "../../config/channels/predefinedChannels.ts";
import { isKnownProfile } from "../../config/profiles/userProfiles.ts";
import { monitorPlaybackHealth } from "../recovery/monitor.ts";
import { mutateChannels } from "../../config/channels/store/loadedChannels.ts";

/* setupStream(): Orchestrates stream creation by calling createPageWithCapture(), then starting the health monitor. This is the entry point for new stream requests.
 *
 * setupStream() additionally handles:
 * - Request validation (URL format only)
 * - Health monitor startup
 * - Cleanup function creation
 */

// Types.

/**
 * Factory function type for creating tab replacement handlers. Called by setupStream with the stream's ids once it has resolved the profile, allowing the caller to
 * create a handler with access to all necessary context.
 */
export type TabReplacementHandlerFactory = (
  numericStreamId: number,
  streamId: string,
  profile: ResolvedSiteProfile
) => () => Promise<Nullable<TabReplacementResult>>;

/**
 * Options for setting up a stream.
 */
export interface StreamSetupOptions {

  // The bitrate mode the stream asks its captures for, as its pending registry entry carries it.
  bitrateMode: VideoBitrateMode;

  // The resolved channel definition (with canonical-to-variant identity inheritance applied) if streaming a named channel.
  channel?: ResolvedChannel;

  // The channel name (key) if streaming a named channel.
  channelName?: string;

  // Channel selector for multi-channel sites. Only used for ad-hoc streams (no channel definition). For predefined channels, the selector comes from
  // channel.channelSelector via getProfileForChannel.
  channelSelector?: string;

  // Click selector for play button overlays. Only used for ad-hoc streams. For predefined channels, the selector comes from the profile definition.
  clickSelector?: string;

  // Whether to click an element to start playback. Only used for ad-hoc streams. For predefined channels, this comes from the profile definition.
  clickToPlay?: boolean;

  // The stream's capture codec string, as its pending registry entry carries it.
  codecString: string;

  // The stream's recovery metrics, which the health monitor counts into, for a tune of a source the stream may move to mid-stream. A stream's first tune is given
  // none, and its monitor starts them.
  metrics?: RecoveryMetrics;

  // The pending registry entry's numeric id, so the health monitor and other internal state reference the stream the registry holds.
  numericStreamId: number;

  // The hand-off each establishment tells once the capture lock grants it its capture, which a walk times a slow attempt's head start from, so an attempt that
  // waited for the lock behind other captures is judged by how long it has held one. A tune nothing times is given none.
  onCaptureAcquired?: () => void;

  /* The recorder the stream's health monitor reports its first-minute observation to: the size its channel delivered once the first healthy minute closes, and
   * any larger size after. Only a stream with a channel identity has records to keep, so a stream given none has a monitor that observes nothing.
   */
  onDeliveredSize?: (event: DeliveredSizeEvent) => void;

  // The stream owner's hand-offs the health monitor tells that the source the stream plays struggles or recovered, so the owner can tune the channel's next
  // source in the background while the source's next tab replacement runs. A tune with no owner racing its source is given neither.
  onSourceRecovered?: MonitorCallbacks["onSourceRecovered"];
  onSourceStruggling?: MonitorCallbacks["onSourceStruggling"];

  // The stream owner's answer the health monitor asks whether a limit screen its page navigation met ends the source. A tune with no owner of its sources is
  // given none, and its monitor fails such a navigation as any other.
  onStreamLimit?: MonitorCallbacks["onStreamLimit"];

  // Factory function to create a tab replacement handler. Called with the stream's ids once the profile is resolved, so the handler holds the ids and the
  // profile. If not provided, tab replacement recovery is disabled.
  onTabReplacementFactory?: TabReplacementHandlerFactory;

  // Whether the factory's handler closes the stream's tab before it tunes the replacement, which the stream's health monitor is told through its callbacks.
  replacementClosesFirst?: boolean;

  // The probe-cache identity this stream resolves under, built by completeStreamSetup - the one caller holding both the true per-stream key and the binding it
  // is stamped from on every entry path. Required, because a stream without one could only look the cache up under a partial identity.
  probeIdentity: ProbeCacheIdentity;

  // Override the autodetected profile with a specific profile name.
  profileOverride?: string;

  // Whether the establishment's failed tune reads its page for the site's TV provider link, true only for an attempt whose source is on a channel website whose
  // sign-in subject is a site. It also runs the tune's network reading of the site's answers from before the tune navigates, which the failed tune's
  // classification and the play read. Forwarded to every establishment the setup makes, its guide fallback's included.
  providerLinkWall?: boolean;

  // The stream's settings, which its captures and its health monitor read for the stream's whole life.
  settings: StreamSettings;

  /* The stream's termination signal, from the controller registered under the stream's string id when its pending entry was registered, which terminateStream
   * aborts. Each establishment carries it, and the evaluate calls inside read the same controller through the stream context, so each stops the moment the stream
   * ends, however many establishments the setup has made by then.
   */
  signal: AbortSignal;

  // The key of the source the tune reaches, which a resolved selector is written back to. Undefined for ad-hoc URL streams.
  sourceKey?: string;

  // The stream's monotonic start, the Clock port's monotonic reading as its registry entry was created, which the health monitor's status counts the stream's
  // running time from.
  startMonotonic: number;

  // The stream's start instant, the epoch millisecond instant its registry entry was created, which the health monitor's status reports as the stream's start.
  startTime: number;

  // Whether to treat this as a static page capture (no video element detection or playback monitoring).
  staticCapture?: boolean;

  // The pending registry entry's string id, for log correlation.
  streamId: string;

  // The stream's capture surface, as its pending registry entry carries it.
  surface: PixelSize;

  // The URL to stream. Required.
  url: string;
}

/**
 * Result from setting up a stream.
 */
export interface StreamSetupResult {

  // The capture-pipeline composite owning the capture stream. The caller attaches the fMP4 segmenter via captureSession.attachSegmenter() once it is created,
  // installs the session on the registry entry, and owns its disposal thereafter.
  captureSession: CaptureSession;

  // The channel display name if streaming a named channel.
  channelName: Nullable<string>;

  // Whether the channel was tuned via a direct mechanism (a cached URL, API interception, or a profile with no DOM-based channel-selection step at all)
  // rather than DOM interaction; the last case has nothing for the manifest interceptor to wait through.
  directTune: boolean;

  // Cleanup function to release all resources. Safe to call multiple times.
  cleanup: () => Promise<void>;

  // Manifest interceptor handle from the CDP listener installed before navigation. Contains the interception promise and a finalize() function that the caller
  // invokes after channel selection is complete. Null if the interceptor was not installed: a channel locked to screen capture, a DRM-cached binding, or an
  // install that failed.
  manifestInterception: Nullable<ManifestInterceptorHandle>;

  // Unique numeric ID for this stream.
  numericStreamId: number;

  // The browser page for this stream.
  page: Page;

  // The probe-cache identity this stream resolves under, echoed back so the native chain and the registry entry read the same value the setup path looked the
  // cache up with.
  probeIdentity: ProbeCacheIdentity;

  // The resolved site profile.
  profile: ResolvedSiteProfile;

  // The name of the resolved profile (e.g., "dynamic", "standard", "default").
  profileName: string;

  // Friendly service display name, read from the channel when one is tuned, so a profile mapped to its own service names it, and from the URL domain via DOMAIN_CONFIG
  // otherwise (e.g., "Hulu" for hulu.com). Used for SSE status display.
  serviceName: string;

  // The playback health monitor handle. Exposes the live recovery metrics (read in the termination prologue) and a self-contained dispose that stops the monitor.
  monitor: MonitorHandle;

  // Unique string ID for log correlation (e.g., "nbc-abc123").
  streamId: string;

  // The URL being streamed.
  url: string;
}

// Request ID Generation.

/**
 * Generates a short alphanumeric request ID for log correlation. The ID is 6 characters to keep log messages readable while providing enough uniqueness for
 * practical debugging. With 36 possible characters (a-z, 0-9), there are 2.1 billion possible IDs, making collisions unlikely during any debugging session.
 * @returns A 6-character alphanumeric string.
 */
function generateRequestId(): string {

  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  const bytes = new Uint8Array(6);

  crypto.getRandomValues(bytes);

  let result = "";

  for(const byte of bytes) {

    result += chars.charAt(byte % chars.length);
  }

  return result;
}

/**
 * Generates a concise stream identifier for logging purposes. The identifier combines the channel name or hostname with a unique request ID, making it easy to
 * trace related log messages. We prefer the channel name when available because it's more meaningful than a hostname.
 * @param channelName - The channel name if streaming a named channel.
 * @param url - The URL being streamed.
 * @returns A concise stream identifier.
 */
export function generateStreamId(channelName: string | undefined, url: string | undefined): string {

  const requestId = generateRequestId();

  // If we have a channel name, use it as the prefix. Channel names are short and meaningful (e.g., "nbc", "espn").
  if(channelName) {

    return channelName + "-" + requestId;
  }

  // For direct URL requests, use the concise domain as the prefix.
  if(url) {

    return extractDomain(url) + "-" + requestId;
  }

  // Fallback when neither channel name nor URL is available. This shouldn't happen in normal operation but provides a valid ID for edge cases.
  return "unknown-" + requestId;
}

// URL Validation.

/**
 * Validates a URL before attempting to navigate to it. This function checks for supported protocols, prevents local file access, and ensures the URL is properly
 * formatted. Validating URLs before navigation prevents security issues and provides clear error messages.
 * @param url - The URL to validate.
 * @returns Validation result with optional reason for failure.
 */
export function validateStreamUrl(url: string | undefined): UrlValidationResult {

  // A URL is required. This catches both undefined and empty string.
  if(!url) {

    return { reason: URL_REQUIRED_MESSAGE, valid: false };
  }

  try {

    const parsed = new URL(url);

    // We support the web's own schemes, which hasWebScheme reads, and chrome: as the one addition, which internal pages like chrome://gpu use for diagnostics.
    // Other protocols (javascript:, data:, blob:) are not supported.
    if(!hasWebScheme(parsed.protocol) && (parsed.protocol !== "chrome:")) {

      return { reason: "URL must be a web address.", valid: false };
    }

    return { valid: true };
  } catch(_error) {

    // The URL constructor throws for invalid URLs, which answer with the sentence the channel URL check shares.
    return { reason: MALFORMED_URL_MESSAGE, valid: false };
  }
}

// URL Redirect Resolution.

/**
 * Resolves a URL's final destination by following HTTP redirects. This is used for profile detection when a channel's URL belongs to an indirection service (e.g.,
 * FruitDeepLinks) whose domain has no profile mapping. By following redirects, we discover the actual streaming site's domain and can resolve the correct profile.
 *
 * Uses a HEAD request to avoid downloading response bodies. The 3-second timeout ensures stream startup isn't blocked by slow or unreachable indirection services.
 * This resolver holds no clock of its own, so that bound takes the port's default, the system clock.
 *
 * @param url - The URL to resolve.
 * @returns The final URL after following all redirects, or null on any error.
 */
async function resolveRedirectUrl(url: string): Promise<Nullable<string>> {

  const bound = timeoutSignal(3000);

  try {

    const response = await chromeFetch(url, { method: "HEAD", signal: bound.signal });

    return response.url;
  } catch {

    return null;
  } finally {

    bound.cancel();
  }
}

// Stream Setup.

/**
 * Constructs the persistResolution callback for a tune. When the resolution layer in selectChannel() converts a category selector to a concrete per-user call sign,
 * this callback writes the result to the user's channel store on the source the tune reached - the same delta shape produced by manual edits in the web UI. A source
 * removed while the tune ran gets no entry, because a selector with no URL beside it could tune nothing, and the write decides that inside the store's queue, so a
 * delete that landed first is seen. Returns a Promise that resolves once the write is committed; resolution-layer errors thrown from the underlying file store are
 * surfaced for caller-side logging but do not abort the tune (selectChannel attaches a .catch on the returned promise).
 *
 * Safe to call more than once at the storage layer: writing the same selector twice is a no-op (the file store deduplicates identical deltas via normalization).
 * The closure does not pre-check whether the value differs - the underlying store handles that.
 * @param sourceKey - The key of the source the tune reached (e.g., "fox-foxone").
 * @returns Async callback that persists the resolved selector to the channel store.
 */
function buildPersistResolutionCallback(sourceKey: string): (resolvedSelector: string) => Promise<void> {

  return async (resolvedSelector: string): Promise<void> => {

    await mutateChannels((data) => {

      if(!isHeldChannel(sourceKey, data.channels)) {

        return;
      }

      const existing = data.channels[sourceKey] ?? {};

      data.channels[sourceKey] = { ...existing, channelSelector: resolvedSelector };

      LOG.debug("tuning:selector", "Writing resolved selector \"%s\" to channel store as \"%s\".", resolvedSelector, sourceKey);
    });
  };
}

/**
 * Sets up a stream: validates input, creates browser page, initializes capture, navigates to URL, and starts health monitoring.
 *
 * This function handles all common stream setup logic. The caller is responsible for:
 * - Creating the segmenter and attaching it to the returned capture session (via captureSession.attachSegmenter), or upgrading to native streaming
 * - Registering the stream in the registry
 * - Triggering cleanup when the stream ends
 *
 * @param options - Stream configuration options.
 * @param onSourceFailed - The stream owner's hand-off the monitor invokes when it gives up on the source, with the ending that names why.
 * @param deps - The injected browser-boundary collaborators (see CreatePageWithCaptureDeps), forwarded to every establishment attempt this function makes and
 * read directly by its cleanup closure; defaults to defaultCreatePageWithCaptureDeps. Threaded for the same reason createPageWithCapture takes them: a test drives
 * the establishment sequence - including its guide fallback - without a live Chrome.
 * @returns Setup result with capture session, cleanup function, and metadata.
 * @throws StreamSetupError if setup fails with appropriate status code and message.
 */
export async function setupStream(options: StreamSetupOptions, onSourceFailed: MonitorCallbacks["onSourceFailed"],
  deps: CreatePageWithCaptureDeps = defaultCreatePageWithCaptureDeps): Promise<StreamSetupResult> {

  const { bitrateMode, channel, channelName, channelSelector, clickSelector, clickToPlay, codecString, metrics, numericStreamId, onCaptureAcquired, onDeliveredSize,
    onSourceRecovered, onSourceStruggling, onStreamLimit, onTabReplacementFactory, probeIdentity, profileOverride, providerLinkWall, replacementClosesFirst, settings,
    signal, sourceKey, staticCapture, streamId, surface, url } = options;

  // The stream's starts are its registry entry's, taken at registration, so the health monitor's status and the tune-time line report the one instant the
  // registry holds, and the status counts the stream's running time from the one monotonic reading it holds.
  const { startMonotonic, startTime } = options;

  // Resolve the profile for this stream. If the original URL's domain has no mapping (profileName === "default"), try following HTTP redirects to discover the
  // actual destination domain. This supports indirection services like FruitDeepLinks that use redirect URLs to route to the actual streaming site.
  let profileResult = channel ? getProfileForChannel(channel) : getProfileForUrl(url);

  if(profileResult.profileName === "default") {

    const urlToResolve = channel?.url ?? url;

    if(urlToResolve) {

      const resolvedUrl = await resolveRedirectUrl(urlToResolve);

      if(resolvedUrl && (resolvedUrl !== urlToResolve)) {

        const redirectResult = getProfileForUrl(resolvedUrl);

        if(redirectResult.profileName !== "default") {

          profileResult = redirectResult;

          LOG.debug("streaming:setup", "Resolved redirect for profile detection: %s -> %s (%s).", urlToResolve, resolvedUrl, redirectResult.profileName);
        }
      }
    }
  }

  let profile = profileResult.profile;
  let profileName = profileResult.profileName;

  // Wrap the setup in stream context for log correlation.
  return runWithStreamContext({ channelName: channel?.name, streamId, url }, async () => {

    // Apply profile override if specified.
    if(profileOverride) {

      // An override may name any profile that exists: a builtin from any source through the single lookup, or one of the user's own. The UI profile catalog is
      // not the oracle here - it omits the provider profiles, which a direct override may legitimately ask for.
      if(isKnownProfile(profileOverride)) {

        profile = resolveProfile(profileOverride);
        profileName = profileOverride;

        LOG.debug("streaming:setup", "Profile overridden to '%s' via query parameter.", profileOverride);
      } else {

        LOG.warn("Unknown profile override '%s', using resolved profile.", profileOverride);
      }
    }

    /* A channel that named a profile and did not get it should hear about it once, at the moment it matters. Resolution reports the substitution on its return
     * rather than logging it, because the playlist render and the channel table call the same resolver and would repeat the message on every fetch and every
     * draw. Comparing profileName against the resolver's keeps a query-parameter override quiet: when ?profile= replaces the resolution wholesale, the
     * substitution the resolver reported is not what tunes.
     */
    if(profileResult.overriddenProfile && (profileName === profileResult.profileName)) {

      LOG.warn("Channel %s specifies the %s profile, which requires a channel selector the channel does not define; tuning with the %s profile instead.",
        channel?.name ?? channelName ?? url, profileResult.overriddenProfile, profileName);
    }

    // Apply static capture override if specified.
    if(staticCapture) {

      profile = { ...profile, staticCapture: true };
    }

    // Merge the ad-hoc channel selector into the profile if provided. This must happen after the profile override block above, which replaces the profile object
    // wholesale and would discard an earlier merge. For predefined channels, getProfileForChannel already handles the merge from channel.channelSelector.
    if(channelSelector) {

      profile = { ...profile, channelSelector };
    }

    // Merge the ad-hoc clickToPlay and clickSelector options into the profile. clickSelector implies clickToPlay. For ad-hoc streams, these enable clicking an
    // element to start playback - either the video element (clickToPlay alone) or a play button overlay (clickToPlay + clickSelector).
    if(clickToPlay || clickSelector) {

      profile = { ...profile, clickToPlay: true, ...(clickSelector ? { clickSelector } : {}) };
    }

    // The stream's name for log lines: the friendly channel name, then the channel key, then the URL's domain.
    const streamLabel = channel?.name ?? channelName ?? extractDomain(url);

    // Compute the friendly service display name once for use in the monitor and the setup result: a tuned channel's source by the label every surface names it with,
    // and an ad-hoc URL by its domain's service.
    const serviceName = channel ? labelTuneSource(channel, sourceKey) : getServiceDisplayName(url);

    // Create the tab replacement handler if a factory was provided. This is done after profile resolution so the handler has access to the final profile.
    const onTabReplacement = onTabReplacementFactory ? onTabReplacementFactory(numericStreamId, streamId, profile) : undefined;

    // Validate URL.
    const validation = validateStreamUrl(url);

    if(!validation.valid) {

      LOG.error("Invalid URL requested: %s - %s.", url, validation.reason ?? "Unknown error");

      throw new StreamSetupError(
        "Invalid URL: " + (validation.reason ?? "Unknown error"),
        400,
        validation.reason ?? "Invalid URL."
      );
    }

    // Concurrent-stream capacity is reserved upstream at the registration site (reserveStreamSlot in capacity.ts) before this stream's pending entry is registered, so
    // the new stream is excluded from its own check. We deliberately do NOT re-check here: by the time setupStream runs, getStreamCount() already includes this
    // stream's pending entry, so a count-based check would double-count it against its own slot and reject at the legitimate boundary - after the client has
    // already received a preroll playlist. reserveStreamSlot is the single source of truth for the capacity decision; setupStream runs only inside a tune attempt
    // (launchTuneAttempt in launch.ts), a walk's or a failover's, on a stream that reserved its slot before its registration.

    // Create page and start capture using the shared function. This handles browser page creation, capture initialization, and navigation with retry.
    let captureResult: CreatePageWithCaptureResult;

    try {

      /* Skip CDP manifest interception when the channel is locked to screen capture, or when the probe cache already knows this stream's binding resolves to
       * DRM. The per-channel override short-circuits first, so a forced channel never installs the interceptor: nothing intercepts a manifest, no native
       * attempt runs, no probe fires, and the encryption cache stays untouched by that stream. The cache half avoids creating a CDP observer that can produce
       * nothing a DRM stream could use; every stream carries an identity, ad-hoc URLs included, so that lookup needs no guard. The lookup reads the setup clock's
       * monotonic reading, the timeline the probe ages and stamps its entries on.
       */
      const skipInterception = (channel?.forceCapture === true) || (getCachedEncryption(probeIdentity, deps.clock.monotonic()) === "drm");

      // Build the persistResolution closure for the tuned source. When the resolution layer in selectChannel() converts a category selector to a concrete call sign,
      // this closure writes the result to the user's channel store on that source - the same shape produced when a user manually edits the selector via the web UI.
      // Omitted for ad-hoc URL streams (no channel record to update) and for a channel's original, whose :predefined key names no stored entry.
      const persistResolution = (sourceKey && !hasPredefinedSuffix(sourceKey)) ? buildPersistResolutionCallback(sourceKey) : undefined;

      const attemptOptions: CreatePageWithCaptureOptions = {

        bitrateMode,
        codecString,
        onCaptureAcquired,
        persistResolution,
        profile,
        providerLinkWall,
        settings,
        signal,
        skipManifestInterception: skipInterception,
        surface,
        url
      };

      /* The establishment, with its one guide fallback. A failure the coordinator blamed on a direct watch URL arrives here typed, with the hint already evicted;
       * one more invocation with the resolution skipped is exactly what the next tune would do, and doing it now spares the client a whole failed request. The
       * fallback runs after the first attempt's DisposableStack has unwound, so it gets a fresh page, a fresh manifest-interception handle, and usedDirectUrl
       * naturally false - the direct-tune marker and the manifest finalizer are computed per invocation and need no reset. Only the typed error is caught here;
       * every other failure, the fallback's own included, falls to setupStream's catch below so one classification block serves both attempts identically.
       *
       * The worst case it can produce: a stale hint plus a genuinely broken guide costs two establishments before the classified failure. On the preroll-fed HLS
       * path the client stays fed throughout; on the blocking callers - pretune, MPEG-TS, an ad-hoc play - the alternative is the same second establishment run by
       * the caller's own retry, one request later.
       */
      const establish = async (): Promise<CreatePageWithCaptureResult> => {

        try {

          return await createPageWithCapture(attemptOptions, deps);
        } catch(error) {

          if(!(error instanceof DirectUrlEstablishmentError)) {

            throw error;
          }

          // The first attempt's typed failure can still arrive after the stream was terminated, from a step the stream's signal does not end, so the signal is
          // read here and a terminated stream stops rather than tuning again through the guide.
          signal.throwIfAborted();

          LOG.warn("The direct watch URL for %s did not establish playback. Retrying once through the provider's guide.", streamLabel);

          return await createPageWithCapture({ ...attemptOptions, skipDirectUrl: true }, deps);
        }
      };

      captureResult = await establish();
    } catch(error) {

      // The browser supervisor's acquire() rejects with these while the capture system is recovering: BrowserUnavailableError when the relaunch governor is cooling
      // (degraded) or once shutdown has begun with no browser published, BrowserSupersededError when an in-flight launch was abandoned by a readiness-loss. Both are
      // transient "retry me" conditions, so they map to a 503 back-off (Channels DVR honors the Retry-After the route attaches to a 503). We handle them first and
      // WITHOUT an error log: the supervisor raises the loud degraded alarm once on the transition, so the per-request 503s during the cooldown must stay quiet
      // rather than spam an error on every Channels DVR retry. They carry no capture-infrastructure signature, so without this explicit branch the
      // classifier below would make them a 500 the client never backs off from. This must precede isCaptureFailure.
      if((error instanceof BrowserUnavailableError) || (error instanceof BrowserSupersededError)) {

        throw new StreamSetupError("Chrome temporarily unavailable.", 503, "The capture system is recovering. Please retry shortly.", { cause: error });
      }

      /* The browser is alive and still serving the captures it started, but it can no longer start another, so this tune is refused before a page is even opened.
       * Quiet like its sibling above, because the alarm fired once when the mark was recorded. The message differs because the wait ends differently: the client is
       * waiting on a re-check that captures, or on the relaunch once nothing holds the browser, rather than on a cooldown to elapse. The re-check runs on the
       * restart tick, not from here, so a refused tune starts nothing and answers at once.
       */
      if(error instanceof BrowserCaptureImpairedError) {

        throw new StreamSetupError("Chrome temporarily unavailable.", 503, "Chrome could not start a capture. It is re-checked periodically and will relaunch " +
          "as soon as nothing is using it. Please retry shortly.", { cause: error });
      }

      /* A service's stream limit screen stopped the tune, and the service plays nothing more for the account until one of its streams ends, so the client is
       * backed off with a 503 naming the limit. It is quiet like the refusals above: the screen is no failure of the channel or of its sign-in, so it carries no
       * sign-in guidance and writes no error line, and the one line it takes is the warning its caller writes as the tune's failure is reported.
       */
      if(error instanceof StreamLimitError) {

        throw new StreamSetupError(error.message, 503, serviceName + " is at its stream limit. Try again once a stream on it ends.", { cause: error });
      }

      /* createPageWithCapture disposes everything it acquired on failure (the capture session, the interceptor, and the page), so nothing is left here to clean
       * up. Whether the failure is logged is read from the stream's own state rather than from the failure's wording: a stream stopped while it tuned has nobody
       * waiting on its failure, whatever the failure says, while a failure on a stream still live is logged whatever it says, a swapped frame, a redirect or a
       * crashed session among them.
       */
      if(!signal.aborted) {

        LOG.error("Stream setup failed for %s: %s.", url, formatError(error));
      }

      /* Capture infrastructure errors should return 503 to signal Channels DVR to back off. These include a browser whose capture system failed a launch gate,
       * Chrome capture state issues, capture-lock turn-wait timeouts, and stream initialization failures. Using 503 with Retry-After prevents retry storms when
       * there's a systemic issue. The read here is purely for the client-facing status, through the one judgment the capture verdict's hand-off reads as well,
       * isCaptureFailure. The side effect that judgment also drives - handing the failure to the passive mid-life capture detector - fires in
       * createPageWithCapture's one hand-off as the failure leaves it, where every caller of the establishment reaches it rather than only this one.
       */
      const isCaptureError = isCaptureFailure(error);

      // A failed tune on a service currently marked needs-sign-in most likely failed AT the auth wall, so the user-facing message leads with the remedy.
      throw new StreamSetupError("Stream error.", isCaptureError ? 503 : 500, withSignInGuidance("Failed to start stream.", sourceKey, serviceName), { cause: error });
    }

    const { captureSession, context, directTune, manifestInterception, page } = captureResult;

    // Hold the page, capture session, and interceptor on a scope guard so a tune-verification failure below disposes them structurally rather than repeating the
    // teardown inline. Push order mirrors the capture-setup resource stack (page, capture session, interception): the interception is registered last so it disposes
    // first, but its disposal is a CDP observer detach with no ordering dependency on either peer; the pair that must stay ordered is capture-session-before-page,
    // so the capture stream is destroyed and the recording's stop goes out while the browser is still connected, ahead of the page close. On success we move()
    // the guard and hand ownership to the cleanup closure (and, once the session is installed on the registry entry, to terminateStream).
    using owned = new DisposableStack();

    owned.adopt(page, disposePage);
    owned.use(captureSession);

    if(manifestInterception) {

      owned.use(manifestInterception);
    }

    // Tune verification. The shared adjudication stage finalizes the manifest interceptor and confirms the captured master manifest URL belongs to the channel
    // that was just tuned. This step makes setupStream "verified by construction" - every consumer of StreamSetupResult (HLS preroll, HLS blocking, MPEG-TS,
    // native proxy, capture mode) receives a stream guaranteed to be on the requested channel without having to opt in or coordinate. Streams with no manifest
    // interception at all (a channel locked to screen capture, a DRM-cached binding, or an install that failed) have nothing to adjudicate and skip the step
    // entirely; verifyManifestSelection owns which of the remaining ones it can speak to. A failure reason throws StreamSetupError so the existing failure path
    // marks channel health, terminates the pending registry entry, and surfaces a clear error - never silently delivers the wrong channel. The scope guard disposes
    // the capture session, interceptor, and page as the throw unwinds.
    if(manifestInterception) {

      const verifyError = await adjudicateChannelSelection(manifestInterception, profile, directTune);

      if(verifyError) {

        const failureLabel = channel?.name ?? channelName ?? url;

        throw new StreamSetupError("Tune verification failed: " + verifyError, 502,
          withSignInGuidance("Tune verification failed for " + failureLabel + ". " + verifyError, sourceKey, serviceName));
      }
    }

    // Monitor stream info for status updates.
    const monitorStreamInfo: MonitorStreamInfo = {

      channelName: channel?.name ?? null,
      metrics,
      numericStreamId,
      serviceName,
      settings,
      startMonotonic,
      startTime
    };

    // Start the health monitor for this stream.
    const monitor = monitorPlaybackHealth(page, context, profile, url, streamId, monitorStreamInfo, { onDeliveredSize, onSourceFailed, onSourceRecovered,
      onSourceStruggling, onStreamLimit, onTabReplacement, replacementClosesFirst });

    // Cleanup function. Releases all resources associated with the stream. Safe to call more than once. completeStreamSetup uses it as the fallback teardown
    // when the pending entry is terminated before the capture session is installed on it; once installed, terminateStream disposes the same session (safe to
    // call disposal more than once). Disposes the capture session (destroy -> stop) before closing the page so the recording's stop goes out while the browser
    // is connected.
    let cleanupCompleted = false;

    const cleanup = async (): Promise<void> => {

      if(cleanupCompleted) {

        return;
      }

      cleanupCompleted = true;

      monitor.dispose();
      captureSession.dispose();
      disposePage(page);

      // Settle the window against the policy now that this stream's resources are gone.
      await deps.syncWindowVisibility();
    };

    // Success: transfer ownership out of the scope guard. The cleanup closure and, once the session is installed on the registry entry, terminateStream become
    // responsible for disposing the page and capture session; the interceptor, already finalized and verified above, continues into the native upgrade.
    owned.move();

    // Return the setup result.
    return {

      captureSession,
      channelName: channel?.name ?? null,
      cleanup,
      directTune,
      manifestInterception,
      monitor,
      numericStreamId,
      page,
      probeIdentity,
      profile,
      profileName,
      serviceName,
      streamId,
      url
    };
  });
}
