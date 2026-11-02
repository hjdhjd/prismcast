/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.ts: Service channel discovery route for PrismCast.
 */
import type { DiscoveredChannel, ProviderModule } from "../types/index.ts";
import type { Express, Request, Response } from "express";
import { LOG, formatError } from "../utils/index.ts";
import { armDeferredRetry, defaultPrecachingDeps, recordDiscoveryOutcome, withProviderGuidePage } from "../browser/precaching.ts";
import { getChannelListing, getChannelLogo, isPredefinedChannel } from "../config/userChannels.ts";
import { getChannelServiceLabel, getResolvedChannel, getServiceGroup, getServiceTagForChannel, hasAlternativeService, hasPredefinedSuffix,
  resolveServiceKey } from "../config/services.ts";
import { getProviderBySlug, normalizeChannelName } from "../browser/channelSelection.ts";
import { sendError, sendNotFoundError } from "./config/http/envelope.ts";
import type { PrecachingDeps } from "../browser/precaching.ts";

/* The services endpoint exposes channel discovery for each registered service. A GET request to /services/:slug/channels creates a temporary browser page,
 * navigates to the service's guide, runs the service's discoverChannels implementation, and returns a sorted JSON array of discovered channels. The temporary
 * page is always closed in a finally block to prevent resource leaks. Concurrent requests for the same service are coalesced - only one discovery walk runs at a
 * time, and subsequent requests piggyback on the in-flight result. A refresh=true request aborts any in-flight discovery and starts fresh, and every request on
 * the aborted walk is answered by the walk the refresh started in its place. The service's lineup stays in place until a walk's read replaces it, so a refresh
 * whose read finds nothing or fails answers the held lineup, marked as incomplete.
 */

// The settlement of a discovery a refresh=true request aborted, whether its walk failed or resolved after the abort. It tells an abort apart from a genuine
// discovery failure, so the request loop follows an aborted walk to the walk started in its place and reports every other failure.
class DiscoveryAbortError extends Error {

  constructor() {

    super("Discovery aborted.");
    this.name = "DiscoveryAbortError";
  }
}

// In-flight discovery state. Tracks the running discovery promise and its associated abort controller for each service slug. When a discovery is in flight,
// subsequent requests await the existing promise instead of spawning redundant browser pages. The abort controller's signal closes the walk's page when a
// refresh=true request cancels the discovery in flight, and that request records the entry it starts in its place as the aborted entry's successor, so every
// request awaiting the aborted entry follows it there.
interface InflightEntry {

  controller: AbortController;
  promise: Promise<DiscoveredChannel[]>;

  // The entry the refresh that aborted this one started in its place, written once, in that refresh's own synchronous turn. An entry no refresh aborted has none.
  successor?: InflightEntry;
}

const inflight = new Map<string, InflightEntry>();

// The response header that marks a refresh answered from the held lineup because its own read found nothing or failed, and the value it carries. The API
// reference documents both, so a caller can tell a completed refresh from one that fell back.
const REFRESH_STATUS_HEADER = "X-PrismCast-Refresh";
const REFRESH_INCOMPLETE = "incomplete";

/**
 * Logs a discovery failure, once for each request the route answers as failed, whether that answer is the error or the held lineup a refresh falls back on.
 * @param label - The service's display label for log messages.
 * @param message - The failure's formatted error.
 */
function logDiscoveryFailure(label: string, message: string): void {

  // Channel discovery failures are warnings rather than errors because they typically reflect provider DOM drift, network blips, or transient site outages
  // (recoverable by retry) rather than server-side faults.
  LOG.warn("Channel discovery failed for %s: %s.", label, message);
}

/**
 * Logs a discovery failure and sends a 500 error response.
 * @param res - The Express response object.
 * @param label - The service's display label for log messages.
 * @param error - The error that caused the failure.
 */
function sendDiscoveryError(res: Response, label: string, error: unknown): void {

  const message = formatError(error);

  logDiscoveryFailure(label, message);

  // The envelope helper normalizes the response shape.
  sendError(res, 500, { error: "Channel discovery failed: " + message + "." });
}

/* ServiceDiscoveryDeps is the cross-module collaborator set the discovery route composes on: the provider-registry lookup that resolves a slug to its module, the
 * precaching primitives the discovery walk delegates to - the guarded guide-page session, the discovery-outcome policy and the deferred re-attempt a failed read
 * earns - and the collaborators those primitives compose on. It is injected as a default parameter threaded from setupServicesEndpoint through the route handler
 * into runDiscovery, so a test can substitute stubs at the same injection point - no loader mock - while production uses the real defaultServiceDiscoveryDeps
 * built from the functions this module already imports. getProviderBySlug earns its place here because the provider registry is module-private with no
 * registration hook, so injecting the lookup is the only way a test drives the route with a stub provider. This is the collaborator-injection form of the
 * library's Clock port, matching VideoTuneDeps in browser/video.ts and PrecachingDeps in browser/precaching.ts.
 */
export interface ServiceDiscoveryDeps {

  readonly armDeferredRetry: typeof armDeferredRetry;
  readonly getProviderBySlug: typeof getProviderBySlug;

  // The precaching collaborators the discovery-outcome recorder and the deferred re-attempt compose on. The recorder takes them as a required parameter rather
  // than defaulting them, and the route hands the same set to the re-attempt it arms, so the route holds them like any other injected member: production wires
  // the real set, and a test that drives this route substitutes them here instead of having the recorder or the re-attempt reach for production wiring behind
  // the test's back.
  readonly precachingDeps: PrecachingDeps;
  readonly recordDiscoveryOutcome: typeof recordDiscoveryOutcome;
  readonly withProviderGuidePage: typeof withProviderGuidePage;
}

const defaultServiceDiscoveryDeps: ServiceDiscoveryDeps = { armDeferredRetry, getProviderBySlug, precachingDeps: defaultPrecachingDeps, recordDiscoveryOutcome,
  withProviderGuidePage };

/**
 * Runs service channel discovery through the shared guarded guide-page session, applying this endpoint's discovery-outcome policy. The helper owns the page
 * lifecycle, the consent-overlay poll, and the close-on-abort mechanics; this function contributes only the endpoint's policy: record the discovery outcome unless
 * the walk was aborted, arm the deferred re-attempt for a walk of its own that found nothing or failed, sort the results, and settle every aborted walk as a
 * DiscoveryAbortError, whether the walk failed or resolved, so the request loop follows it to the walk started in its place.
 * @param provider - The provider module to discover channels for.
 * @param signal - Abort signal for cancellation by refresh requests.
 * @param deps - The injected discovery collaborators; the walk, the outcome recording and the re-attempt run through deps.withProviderGuidePage,
 *   deps.recordDiscoveryOutcome and deps.armDeferredRetry.
 * @returns Sorted array of discovered channels.
 */
async function runDiscovery(provider: ProviderModule, signal: AbortSignal, deps: ServiceDiscoveryDeps): Promise<DiscoveredChannel[]> {

  try {

    const channels = await deps.withProviderGuidePage(provider, {

      afterWalk: async (page, discovered, classification): Promise<void> => {

        // Record the outcome of this discovery while the page is still open - an empty result classifies the page it walked, and a non-empty result the provider's
        // validator accepts supplies the success evidence that verifies the domain, and the lineup that is worth persisting. Skipped when the walk was
        // aborted by a refresh=true request, since an aborted walk says nothing about the provider. The recorder's own collaborators come from this route's
        // injection port rather than from a default inside the recorder, so a call site that forgets them is a compile error instead of a silent fall-through.
        if(!signal.aborted) {

          await deps.recordDiscoveryOutcome(provider, discovered, page, deps.precachingDeps, classification);
        }
      },
      signal
    });

    if(!signal.aborted) {

      // A walk of this route's own that found nothing is a failed read like any other, so it earns the service the deferred re-attempt the precache module
      // owns, on the route's own precaching collaborators. An aborted walk said nothing about the provider, so it earns none.
      if(channels.length === 0) {

        deps.armDeferredRetry(provider, "empty", deps.precachingDeps);
      }

      // Sort by name for consistent output. Discovery functions sort at cache time, but fresh (uncached) results from the first call may not be sorted yet. The
      // sorted copy leaves the walk's own array as the walk returned it.
      return channels.toSorted((a, b) => a.name.localeCompare(b.name));
    }
  } catch(error) {

    if(!signal.aborted) {

      deps.armDeferredRetry(provider, "rejected", deps.precachingDeps);

      throw error;
    }
  }

  /* Every path that reaches here is a walk a refresh aborted: one that failed because the abort closed its page, or one that resolved after the abort, as a
   * provider whose poll ends on a closed page does. Whichever way it ended, its settlement is an aborted walk's, so it settles as a DiscoveryAbortError and its
   * requesters follow the walk the refresh started in its place. signal.aborted is the single source of truth for whether an abort occurred.
   */
  throw new DiscoveryAbortError();
}

/**
 * Lineup state for a discovered channel that matches an existing channel in the user's lineup. Attached to each discovered channel by the annotation step
 * so the client can render three-state checkboxes without any matching logic of its own.
 */
interface LineupState {

  // The canonical channel key (e.g., "animal" for Animal Planet). Used by the client to send back to the server for service switch/remove operations.
  canonicalKey: string;

  // Human-readable label for the currently active service (e.g., "Hulu", "Spectrum"). Displayed in the browse modal's state label.
  currentService: string;

  // Service tag for the currently active service (e.g., "hulu", "spectrum"). Compared against the browsed service's slug to determine checked vs
  // indeterminate state.
  currentTag: string;

  // The canonical channel's display name from the predefined or user-defined definition (e.g., "Disney", "Disney (Pacific)", "A&E"). The client renders
  // this instead of the raw discovery name when present, ensuring the browse modal shows the same names users see in the channels table.
  displayName: string;

  // Whether the channel is currently enabled in the lineup.
  enabled: boolean;

  // Whether the channel keeps a service other than the browsed one once the browsed service is removed, as hasAlternativeService answers and the browse
  // remove handler acts on. Used by the client to determine the visual state when unchecking a "current" channel: indeterminate if alternatives exist
  // (channel persists), empty if not (channel will be disabled).
  hasAlternatives: boolean;

  // Channel logo URL from the DVR logo cache. Used by the client to render logos alongside channel names via channelDisplayHtml.
  logoUrl?: string;

  // The stationId (Gracenote ID) for this canonical channel. Used to disambiguate when two canonicals (East and Pacific) share the same channelSelector
  // for a service - the discovery entry's stationId is matched against this value to assign the correct canonical.
  stationId?: string;

  // Whether the channel is predefined or user-defined.
  source: string;
}

/**
 * Annotated discovery result that extends DiscoveredChannel with optional lineup state. When a discovered channel matches an existing channel in the user's
 * lineup (by channelSelector, or by display name as a fallback, as annotateWithLineupState resolves it), the lineup field provides the current service state.
 * When absent, the channel is new (not in the lineup).
 */
interface AnnotatedChannel extends DiscoveredChannel {

  lineup?: LineupState;
}

/**
 * Annotates discovered channels with lineup state by matching each channel's channelSelector against the service variants for the browsed service. This
 * uses the existing service group system to find which canonical channel each discovered channel corresponds to, avoiding fragile name-to-key normalization
 * (predefined keys are hand-crafted and may not match generateChannelKey output).
 *
 * For each canonical in the listing, we check for a variant matching the browsed service (via getServiceGroup) and extract its channelSelector via
 * getResolvedChannel. This builds a channelSelector -> lineup state map that the discovered channels are matched against.
 *
 * @param channels - The raw discovered channels from the service.
 * @param serviceSlug - The slug of the service being browsed (e.g., "spectrum", "hulu").
 * @returns Annotated channels with lineup state where applicable.
 */
function annotateWithLineupState(channels: DiscoveredChannel[], serviceSlug: string): AnnotatedChannel[] {

  // Build a channelSelector -> lineup state mapping for the browsed service. For each canonical entry in the listing, we find the variant that corresponds
  // to this service (if one exists) and index by that variant's channelSelector. This ensures matching works even when predefined keys don't match the
  // normalized channel name (e.g., "axstv" vs generateChannelKey("AXS TV") -> "axs-tv").
  //
  // When two canonicals share the same channelSelector for a service (East/Pacific pairs like "Disney Channel"), the map stores an array of states. The
  // annotation step then uses the discovery entry's stationId to disambiguate which canonical to assign.
  const listing = getChannelListing();
  const bySelector = new Map<string, LineupState[]>();

  // Appends a lineup state to the map under the normalized key. Normalization (lowercase, collapsed whitespace) ensures matching is resilient to casing
  // differences between predefined channelSelectors and service discovery output (e.g., "Cartoon Network (East)" vs "cartoon network (east)").
  function indexState(key: string, state: LineupState): void {

    const normalized = normalizeChannelName(key);
    const existing = bySelector.get(normalized);

    if(existing) {

      existing.push(state);
    } else {

      bySelector.set(normalized, [state]);
    }
  }

  for(const entry of listing) {

    const canonicalKey = entry.key;
    const resolvedKey = resolveServiceKey(canonicalKey);
    const currentTag = getServiceTagForChannel(resolvedKey);
    const currentService = getChannelServiceLabel(entry.channel);
    const displayName = entry.channel.name ?? canonicalKey;
    const source = isPredefinedChannel(canonicalKey) ? "predefined" : "user";

    // Check the service group for variants, which the channelSelector matching below reads.
    const group = getServiceGroup(canonicalKey);

    // Whether the channel keeps a service other than the browsed one once the browsed service is removed, the decision the browse remove handler acts on.
    const hasAlternatives = hasAlternativeService(canonicalKey, serviceSlug);

    const state: LineupState = {

      canonicalKey, currentService, currentTag, displayName, enabled: entry.enabled, hasAlternatives,
      logoUrl: getChannelLogo(canonicalKey),
      source, stationId: entry.channel.stationId
    };

    // Find the variant matching the browsed service and store by its channelSelector.
    if(group) {

      for(const variant of group.variants) {

        // The :predefined entry is the path back to the original service rather than a service the channel offers, so this loop never matches the browsed
        // service through it...a stored :predefined selection that resolveServiceKey keeps matches below instead, through the listing entry getChannelListing
        // resolves to that channel.
        if(hasPredefinedSuffix(variant.key)) {

          continue;
        }

        if(getServiceTagForChannel(variant.key) === serviceSlug) {

          const variantChannel = getResolvedChannel(variant.key);

          if(variantChannel?.channelSelector) {

            indexState(variantChannel.channelSelector, state);
          }

          break;
        }
      }
    }

    // Also match the channel's active entry - the canonical, or the variant its selection or the filter fallback resolves to - when its service tag is the
    // browsed one. This is how a stored :predefined selection, which the variant loop skips, still annotates the predefined service's lineup.
    if((currentTag === serviceSlug) && entry.channel.channelSelector) {

      indexState(entry.channel.channelSelector, state);
    }

    // Index by display name when it differs from the channelSelector, so discovered channels whose names don't match any predefined channelSelector can still
    // be annotated via the name fallback. This connects Pacific timezone variants (e.g., discovered "A&E (Pacific)") to their predefined canonical (aep with
    // displayName "A&E (Pacific)") whose channelSelector ("A&E") wouldn't match the discovered name.
    if(entry.channel.channelSelector && (displayName !== entry.channel.channelSelector)) {

      indexState(displayName, state);
    }
  }

  // Annotate each discovered channel by matching its channelSelector against the service-specific lookup. When the channelSelector doesn't match (e.g.,
  // Xfinity uses callSigns like "ESPND" while predefined variants use display names like "ESPN"), the display name is tried as a fallback. When multiple
  // canonicals share the same key (East/Pacific pairs), the discovery entry's stationId disambiguates which canonical to assign.
  return channels.map((ch) => {

    const states = bySelector.get(normalizeChannelName(ch.channelSelector)) ?? bySelector.get(normalizeChannelName(ch.name));

    if(!states || (states.length === 0)) {

      return ch;
    }

    // Single match - no disambiguation needed.
    if(states.length === 1) {

      return { ...ch, lineup: states[0] };
    }

    // Multiple matches - use stationId to pick the right canonical. Fall back to the first match if stationId doesn't disambiguate.
    const match = states.find((s) => s.stationId === ch.stationId) ?? states[0];

    return { ...ch, lineup: match };
  });
}

/**
 * Creates the service channel discovery endpoint.
 * @param app - The Express application.
 * @param deps - The injected discovery collaborators; defaults to defaultServiceDiscoveryDeps. Threaded into the handler so a test drives the route with a stub
 * provider and a stubbed guide-page session without a loader mock.
 */
export function setupServicesEndpoint(app: Express, deps: ServiceDiscoveryDeps = defaultServiceDiscoveryDeps): void {

  app.get("/services/:slug/channels", async (req: Request, res: Response): Promise<void> => {

    const slug = req.params["slug"] as string;
    const provider = deps.getProviderBySlug(slug);

    if(!provider) {

      sendNotFoundError(res, "Unknown service: " + slug + ".");

      return;
    }

    // A refresh=true request runs a fresh discovery walk whatever the cache holds. Every provider's walk replaces the lineup only when its read succeeds - a
    // provider whose read arrives in pieces reads into a draft of its cache, which commits once the walk returns its read, and a whole-lineup provider writes its
    // one read at once - so the held lineup, and the warm tuning state that comes with it (watch URLs, GUIDs), keeps serving every tune and every non-refresh
    // request while the walk runs.
    const lineup = req.query["lineup"] === "true";
    const refresh = req.query["refresh"] === "true";

    // Answers with a lineup, annotated when the request asked for lineup state.
    const respond = (channels: DiscoveredChannel[]): void => {

      res.json(lineup ? annotateWithLineupState(channels, slug) : channels);
    };

    // Answers a refresh whose read found nothing or failed other than by an abort with the held lineup, status 200 and the incomplete marker, so the caller still
    // gets the lineup every tune is using and knows the refresh did not complete. A failed walk hands over its formatted error, which is logged as every discovery
    // failure is, before the held lineup answers; an empty walk found nothing rather than failed, so it hands over nothing and logs nothing. Returns false when
    // the cache holds no lineup, and the caller answers as it would without one, a failure through the error answer that logs it.
    const respondWithHeldLineup = (failure?: string): boolean => {

      const held = provider.getCachedChannels();

      if(!held) {

        return false;
      }

      if(failure !== undefined) {

        logDiscoveryFailure(provider.label, failure);
      }

      res.setHeader(REFRESH_STATUS_HEADER, REFRESH_INCOMPLETE);
      respond(held);

      return true;
    };

    // The in-flight entry is read once and serves the abort below, the decision to start a replacement, and the successor record that ties the replacement to it.
    // Nothing mutates the map between those uses in this synchronous turn, so one read is the whole truth.
    let entry = inflight.get(slug);

    // A refresh aborts the in-flight walk, which closes its page, and the replacement below starts at once. For the providers that read into a draft, a walk
    // whose page has closed by the time it returns never commits, and one returning before its page has closed commits the read it returned. Entry removal
    // belongs to the walk's own finally, which is the single removal path.
    if(refresh) {

      entry?.controller.abort();
    }

    // Check for cached discovery results before creating a browser page. When a prior tune or discovery call has already enumerated the service's lineup, the
    // cache is warm and we can return immediately without any browser interaction. Skipped when refresh=true, since a refresh asks for a fresh read.
    if(!refresh) {

      const cached = provider.getCachedChannels();

      if(cached) {

        respond(cached);

        return;
      }
    }

    /* Coalesce concurrent requests. If a discovery is already in flight for this service, piggyback on the existing promise instead of spawning a redundant
     * browser page. If that discovery is later aborted by a refresh=true request, its promise settles as a DiscoveryAbortError and the request follows the entry
     * the refresh started in its place.
     *
     * A refresh always creates its own entry - it must never piggyback on the walk it just aborted - and records it as the aborted entry's successor in the same
     * synchronous turn as the abort, so every request awaiting the aborted entry finds the entry to follow, whether that entry is still running or has already
     * settled when the aborted walk does. An entry present here is the one this refresh aborted, and since the map never holds an aborted entry, its successor is
     * written once. The inflight.set below overwrites the aborted entry, whose own finally then sees a different controller in the map and correctly leaves it
     * alone.
     */
    if(refresh || !entry) {

      const controller = new AbortController();

      const promise = runDiscovery(provider, controller.signal, deps).finally(() => {

        // Only remove our own entry. A refresh=true request may have already replaced it with a new one.
        if(inflight.get(slug)?.controller === controller) {

          inflight.delete(slug);
        }
      });

      const replacement: InflightEntry = { controller, promise };

      if(entry) {

        entry.successor = replacement;
      }

      entry = replacement;
      inflight.set(slug, entry);
    }

    // Await the in-flight discovery. A walk a refresh=true request aborted settles as a DiscoveryAbortError once its teardown ends, and the request follows that
    // entry's successor and answers its settlement under the request's own refresh flag. The caller doesn't know or care about the abort; they just want channels.
    // Only DiscoveryAbortError moves the request on; a refresh answers a genuine failure with the held lineup when there is one, and every other genuine failure is
    // reported immediately.
    for(;;) {

      try {

        // eslint-disable-next-line no-await-in-loop -- Intentional: each iteration awaits a different promise (the replacement after an abort).
        const channels = await entry.promise;

        // A refresh whose walk came back empty left the held lineup in place, so it answers that lineup marked as incomplete rather than an empty list.
        if(refresh && (channels.length === 0) && respondWithHeldLineup()) {

          return;
        }

        respond(channels);

        return;
      } catch(error) {

        const aborted = error instanceof DiscoveryAbortError;

        // An aborted walk's requesters follow the entry the refresh that aborted it started in its place.
        if(aborted && entry.successor) {

          entry = entry.successor;

          continue;
        }

        // A refresh whose walk failed left the held lineup in place, so it logs the failure and answers that lineup marked as incomplete. An abort is not a read
        // that failed.
        if(refresh && !aborted && respondWithHeldLineup(formatError(error))) {

          return;
        }

        // A genuine failure with no lineup to fall back on. An abort with no successor answers here as well, though no path reaches one, since every abort
        // records its successor in the same turn.
        sendDiscoveryError(res, provider.label, error);

        return;
      }
    }
  });
}
