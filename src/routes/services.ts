/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * services.ts: Service channel discovery route for PrismCast.
 */
import type { DiscoveredChannel, LoginVerdict, Nullable, ProviderModule } from "../types/index.ts";
import { DiscoveryWalkStoppedError, armDeferredRetry, awaitBackgroundPageNotice, defaultPrecachingDeps, heldPageWaitMs, isBackgroundPageHeld, joinBackgroundRead,
  recordDiscoveryOutcome, withProviderGuidePage } from "../browser/precaching.ts";
import type { Express, Request, Response } from "express";
import type { GuideRead, PrecachingDeps } from "../browser/precaching.ts";
import { LOG, formatError, formatProseDuration } from "../utils/index.ts";
import { findServiceEntries, findServiceEntry, getChannelServiceLabel, getEffectiveOrder, getResolvedChannel, getServiceTagForChannel,
  hasAlternativeService, hasPredefinedSuffix } from "../config/services.ts";
import { getChannelListing, isPredefinedChannel, resolveChannelLogo } from "../config/userChannels.ts";
import { getProviderBySlug, normalizeChannelName, providerNeedsLogin } from "../browser/channelSelection.ts";
import { sendError, sendNotFoundError } from "./config/http/envelope.ts";
import { waitWithSignal } from "homebridge-plugin-utils";

/* The services endpoint exposes channel discovery for each registered service. A GET request to /services/:slug/channels creates a temporary browser page,
 * navigates to the service's guide, runs the service's discoverChannels implementation, and returns a sorted JSON array of discovered channels. The temporary
 * page is always closed in a finally block to prevent resource leaks. Concurrent requests for the same service are coalesced - only one discovery runs at a
 * time, and subsequent requests piggyback on the in-flight result. A request that would walk the guide - a refresh=true request, or one with nothing cached -
 * never opens a second page of the service. While the precache scheduler reads the same service - a background pass, a login check after a login window closes,
 * or a read a list change asked for when it added the service, in Service Setup or from the Channels tab - it answers that read rather than walking the guide
 * a second time, and goes on to a page of its own only when a stream or the shutdown stopped that read. While another page of the service is open or opening, a
 * session renewal's or the route's own aborted walk's, it waits for that page to close, bounded by heldPageWaitMs, joining a background read that starts
 * meanwhile, and a wait that runs out fails the read. During a graceful shutdown, with no background read to join, it opens nothing and fails the read. A
 * refresh aborts any in-flight discovery of the route's own, never a scheduler read, and every request on the aborted entry is answered by the discovery the
 * refresh started in its place. The service's lineup stays in place until a walk's read replaces it, so a refresh whose read finds nothing, reads short of the whole
 * lineup or fails answers the held lineup, marked as incomplete.
 *
 * The login header marks every answer for a service that needs a login. A request without refresh=true for a service marked as needing a login, with no
 * lineup cached and no read of it running, is answered an empty list at once and walks nothing, because its walk would meet only the login again, unless its
 * provider declares a lineup validator: such a guide lists channels while signed out, so that service is walked and answers the channels its read found. And
 * every read whose recorder verdict is logged out - the route's own walk, a joined background read, or a request coalesced onto one of them - carries the
 * header beside the answer it gives. The flag never pre-empts a read already running: a request arriving while a refresh or a login check reads the service
 * coalesces onto that read or joins it, and that read's verdict decides the header, so a login completed moments ago is answered by the read that confirms it.
 */

// The settlement of a discovery a refresh=true request aborted, whether its walk failed or resolved after the abort or its join or its wait for another page
// ended with the abort. It tells an abort apart from a genuine discovery failure, so the request loop follows an aborted discovery to the one started in its
// place and reports every other failure.
class DiscoveryAbortError extends Error {

  constructor() {

    super("Discovery aborted.");
    this.name = "DiscoveryAbortError";
  }
}

// A read that waited for another page of the service to close, past the bound in force when its wait began, and found the page still open. The route answers
// it as a failed read that ran no walk, so it records nothing and arms no re-attempt.
class ProviderPageBusyError extends Error {

  constructor(label: string, waitMs: number) {

    super("Another page of " + label + " stayed open for " + formatProseDuration(waitMs) + ".");
    this.name = "ProviderPageBusyError";
  }
}

// A read the route declined because a graceful shutdown has begun, since a page opened then would land on a browser teardown is closing. The route answers it
// as a failed read that ran no walk, logged at debug because teardown is no fault an operator acts on.
class DiscoveryShutdownError extends Error {

  constructor(label: string) {

    super("PrismCast is shutting down, so the channel list for " + label + " was not read.");
    this.name = "DiscoveryShutdownError";
  }
}

// In-flight discovery state. Tracks the running discovery promise and its associated abort controller for each service slug. When a discovery is in flight,
// subsequent requests await the existing promise instead of spawning redundant browser pages. The abort controller's signal closes the walk's page, or ends the
// join or the wait for another page the discovery is in, when a refresh=true request cancels the discovery in flight, and that request records the entry it
// starts in its place as the aborted entry's successor, so every request awaiting the aborted entry follows it there.
interface InflightEntry {

  controller: AbortController;
  promise: Promise<GuideRead>;

  // The entry the refresh that aborted this one started in its place, written once, in that refresh's own synchronous turn. An entry no refresh aborted has none.
  successor?: InflightEntry;
}

const inflight = new Map<string, InflightEntry>();

// The response header that marks a refresh answered from the held lineup because its own read fell short of the whole lineup or failed, and the value it carries. The
// API reference documents both, so a caller can tell a completed refresh from one that fell back.
const REFRESH_STATUS_HEADER = "X-PrismCast-Refresh";
const REFRESH_INCOMPLETE = "incomplete";

// The response header that marks an answer for a service that needs a login, and the value it carries: the empty list a request without refresh=true is answered at once
// while the service is marked as needing a login with nothing cached and no read of it running, its provider declaring no lineup validator, and every answer whose read
// the recorder judged logged out, a channel list among them for a walk whose channels the validator rejects. The API reference documents the header and its value, and
// the channel browser's page script reads them to offer the login.
export const LOGIN_STATUS_HEADER = "X-PrismCast-Login";
export const LOGIN_NEEDED = "needed";

/**
 * Logs a discovery failure, once for each request the route answers as failed, whether that answer is the error or the held lineup a refresh falls back on.
 * @param label - The service's display label for log messages.
 * @param error - The failure.
 */
function logDiscoveryFailure(label: string, error: unknown): void {

  const message = formatError(error);

  // A read the shutdown declined says nothing about the provider, and teardown ends every read, so it logs at debug.
  if(error instanceof DiscoveryShutdownError) {

    LOG.debug("precache", "Channel discovery failed for %s: %s.", label, message);

    return;
  }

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

  logDiscoveryFailure(label, error);

  // The envelope helper normalizes the response shape.
  sendError(res, 500, { error: "Channel discovery failed: " + formatError(error) + "." });
}

/* ServiceDiscoveryDeps is the cross-module collaborator set the discovery route composes on: the provider-registry lookup that resolves a slug to its module, the
 * precaching primitives the discovery walk delegates to - the guarded guide-page session, the discovery-outcome policy and the deferred re-attempt a failed read
 * earns - the background read of a service a refresh or a read with nothing cached joins, whether a background pass, a requested read or a login check is
 * running it, the held-page check (isBackgroundPageHeld) that reports another page of the service open or opening and the notice (awaitBackgroundPageNotice) a
 * request waiting for that page to close wakes on, the login flag (providerNeedsLogin) that answers a service needing a login with no read of it running, save
 * one whose provider declares a lineup validator, and the collaborators those primitives compose on, whose shutdown flag and clock the wait reads too. It is injected as
 * a default parameter threaded from setupServicesEndpoint through the route handler into joinOrRunDiscovery and runDiscovery, so a test can substitute stubs at the same
 * injection point - no loader mock - while production uses the real defaultServiceDiscoveryDeps built from the functions this module already imports. getProviderBySlug
 * earns its place here because the provider registry is module-private with no registration hook, so injecting the lookup is the only way a test drives the route with a
 * stub provider. This is the collaborator-injection form of the library's Clock port, matching VideoTuneDeps in browser/video.ts and PrecachingDeps in
 * browser/precaching.ts.
 */
export interface ServiceDiscoveryDeps {

  readonly armDeferredRetry: typeof armDeferredRetry;
  readonly awaitBackgroundPageNotice: typeof awaitBackgroundPageNotice;
  readonly getProviderBySlug: typeof getProviderBySlug;
  readonly isBackgroundPageHeld: typeof isBackgroundPageHeld;
  readonly joinBackgroundRead: typeof joinBackgroundRead;

  // The precaching collaborators the discovery-outcome recorder and the deferred re-attempt compose on. The recorder takes them as a required parameter rather
  // than defaulting them, and the route hands the same set to the re-attempt it arms, so the route holds them like any other injected member: production wires
  // the real set, and a test that drives this route substitutes them here instead of having the recorder or the re-attempt reach for production wiring behind
  // the test's back.
  readonly precachingDeps: PrecachingDeps;
  readonly providerNeedsLogin: typeof providerNeedsLogin;
  readonly recordDiscoveryOutcome: typeof recordDiscoveryOutcome;
  readonly withProviderGuidePage: typeof withProviderGuidePage;
}

const defaultServiceDiscoveryDeps: ServiceDiscoveryDeps = { armDeferredRetry, awaitBackgroundPageNotice, getProviderBySlug, isBackgroundPageHeld, joinBackgroundRead,
  precachingDeps: defaultPrecachingDeps, providerNeedsLogin, recordDiscoveryOutcome, withProviderGuidePage };

/**
 * Sorts discovered channels by name for consistent output. Discovery functions sort at cache time, but a fresh read may not be sorted yet. The sorted copy
 * leaves the read's own array as the read returned it, which a background read shares with every request that joins it.
 * @param channels - The channels a read returned.
 * @returns A copy of the channels, sorted by name.
 */
function sortByName(channels: DiscoveredChannel[]): DiscoveredChannel[] {

  return channels.toSorted((a, b) => a.name.localeCompare(b.name));
}

/**
 * Runs service channel discovery through the shared guarded guide-page session, applying this endpoint's discovery-outcome policy. The helper owns the page
 * lifecycle, the consent-overlay poll, and the close-on-abort mechanics; this function contributes only the endpoint's policy: record the discovery outcome unless
 * the walk was aborted, arm the deferred re-attempt for a walk of its own short of the whole lineup or failed, sort the results beside the recorder's verdict, and settle
 * every aborted walk as a DiscoveryAbortError, whether the walk failed or resolved, so the request loop follows it to the discovery started in its place.
 * @param provider - The provider module to discover channels for.
 * @param signal - Abort signal for cancellation by refresh requests.
 * @param deps - The injected discovery collaborators; the walk, the outcome recording and the re-attempt run through deps.withProviderGuidePage,
 *   deps.recordDiscoveryOutcome and deps.armDeferredRetry.
 * @returns The discovered channels sorted by name, whether they are the whole lineup, and the verdict the recorder gave the walk.
 */
async function runDiscovery(provider: ProviderModule, signal: AbortSignal, deps: ServiceDiscoveryDeps): Promise<GuideRead> {

  // Whether the walk read the whole lineup and the recorder's verdict on it, false and unconfirmed until the recorder gives one, as for a walk the recorder never saw.
  let complete = false;
  let verdict: LoginVerdict = "unconfirmed";

  try {

    const channels = await deps.withProviderGuidePage(provider, {

      afterWalk: async (page, walk): Promise<void> => {

        // Record the outcome of this discovery unless a refresh=true request aborted the walk, since an aborted walk says nothing about the provider. An empty
        // result classifies the page it walked, unless the session already classified it (the login watch stopped the walk, the page classified as blocked, or the
        // reload before the retry failed), in which case that classification travels here. A non-empty result the provider's validator accepts supplies the
        // success evidence that verifies the domain, and the lineup that is worth persisting. The recorder's own collaborators come from this route's injection
        // port rather than from a default inside the recorder, so a call site that forgets them is a compile error instead of a silent fall-through.
        if(!signal.aborted) {

          complete = walk.complete;
          verdict = await deps.recordDiscoveryOutcome(provider, walk, page, deps.precachingDeps);
        }
      },
      signal
    });

    if(!signal.aborted) {

      const read: GuideRead = { channels: sortByName(channels), complete, verdict };

      // A walk of this route's own short of the whole lineup is a failed read like any other, so it earns the service the deferred re-attempt the precache module
      // owns, on the route's own precaching collaborators. An aborted walk said nothing about the provider, so it earns none.
      if(!read.complete) {

        deps.armDeferredRetry(provider, "incomplete", deps.precachingDeps);
      }

      return read;
    }
  } catch(error) {

    if(!signal.aborted) {

      deps.armDeferredRetry(provider, "rejected", deps.precachingDeps);

      throw error;
    }
  }

  /* Every path that reaches here is a walk a refresh aborted: one aborted before its page existed, during the browser's acquisition, whose session ended with no page;
   * one that failed because the abort closed its page; one that resolved after the abort, as a provider whose poll ends on a closed page does; or one whose read was
   * recorded before the abort overtook its page's close. Whichever way it ended, its settlement is an aborted walk's, so it settles as a DiscoveryAbortError and its
   * requesters follow the discovery the refresh started in its place. signal.aborted is the single source of truth for whether an abort occurred.
   */
  throw new DiscoveryAbortError();
}

/**
 * Settles a discovery whose entry a refresh=true request aborted as a DiscoveryAbortError, and returns for one still live, so a join or a wait the abort ended
 * settles as runDiscovery settles an aborted walk. signal.aborted is the single source of truth, whatever the join or the wait rejected with.
 * @param signal - The entry's signal.
 */
function throwIfDiscoveryAborted(signal: AbortSignal): void {

  if(signal.aborted) {

    throw new DiscoveryAbortError();
  }
}

/**
 * Reads a service's channels for a request that would walk its guide - a refresh, or a read with nothing cached - without opening a second page of the service,
 * in passes until one answers. Each pass reads the entry's signal first, so an aborted entry settles as a DiscoveryAbortError and its requesters follow the
 * discovery the refresh that aborted it started in its place. It then joins the background read of the service in progress: a joined read answers with its
 * channels, sorted by name, whether they are the whole lineup, and its own verdict; a background read a stream or the shutdown stopped answers no channels, so the
 * request goes round again; and any other rejection is the answer, as a failed walk's is. With no read to join, a graceful shutdown fails the read with a
 * DiscoveryShutdownError, since a page opened then would land on a browser teardown is closing; a service with no page open or opening is walked through runDiscovery
 * in the same turn as the check that found it free, so the walk's hold on the service lands before any other reader can check; and a service with another page open or
 * opening waits for the service's notice, given when that page closes or when a background read of the service starts, so the next pass opens a page or joins that read.
 *
 * The wait is bounded by heldPageWaitMs, read when a pass first finds a page held. The deadline that fixes stands across the waits that follow until a join
 * clears it, so time spent in a join never spends a wait, and a wait that runs out with the page still held fails the read with a ProviderPageBusyError. The
 * held state is read once more before that failure, because the page can close as the bound runs out. Neither failure records anything or arms a re-attempt,
 * because no walk ran, and a joined read records nothing and arms nothing, because the background read applies its own outcome policy. A join or a wait the entry's
 * signal ends settles as a DiscoveryAbortError, as runDiscovery settles an aborted walk.
 * @param provider - The provider module to discover channels for.
 * @param signal - Abort signal for cancellation by refresh requests.
 * @param deps - The injected discovery collaborators; the background read comes from deps.joinBackgroundRead, the held state and the notice from
 *   deps.isBackgroundPageHeld and deps.awaitBackgroundPageNotice, and the shutdown flag and the wait's clock from deps.precachingDeps.
 * @returns The discovered channels sorted by name, whether they are the whole lineup, and the verdict the recorder gave the read that found them.
 * @throws DiscoveryAbortError when the entry's signal aborted, DiscoveryShutdownError during a graceful shutdown, ProviderPageBusyError when another page of the
 *   service stayed open past the wait's bound, and a joined read's or a walk's own rejection otherwise.
 */
async function joinOrRunDiscovery(provider: ProviderModule, signal: AbortSignal, deps: ServiceDiscoveryDeps): Promise<GuideRead> {

  const { clock } = deps.precachingDeps;

  // The wait in force: the moment it runs out and the bound it was fixed with, set at the first held page a pass finds and cleared by a join.
  let wait: Nullable<{ readonly deadline: number; readonly waitMs: number }> = null;

  for(;;) {

    // A notice can wake the wait in the same turn an abort lands, so every pass reads the signal before it joins or opens anything.
    throwIfDiscoveryAborted(signal);

    const background = deps.joinBackgroundRead(provider.signIn.id);

    if(background) {

      wait = null;

      try {

        // eslint-disable-next-line no-await-in-loop -- Each pass waits on what the service holds at that pass.
        const read = await waitWithSignal(background, signal);

        if(!signal.aborted) {

          return { ...read, channels: sortByName(read.channels) };
        }
      } catch(error) {

        // A stopped background read sends the request round again, and an abort to the mapping below.
        if(!signal.aborted && !(error instanceof DiscoveryWalkStoppedError)) {

          throw error;
        }
      }

      // An abort ends the join whether the wait rejected with the abort or the read settled as the abort landed.
      throwIfDiscoveryAborted(signal);

      continue;
    }

    if(deps.precachingDeps.isGracefulShutdown()) {

      throw new DiscoveryShutdownError(provider.label);
    }

    if(!deps.isBackgroundPageHeld(provider.signIn.id)) {

      return runDiscovery(provider, signal, deps);
    }

    if(!wait) {

      const waitMs = heldPageWaitMs();

      wait = { deadline: clock.now() + waitMs, waitMs };
    }

    let noticed: boolean;

    // The wait begins in the turn of the check that found the page held, so a notice given after that check is never missed.
    try {

      // eslint-disable-next-line no-await-in-loop -- Each pass waits on what the service holds at that pass.
      noticed = await deps.awaitBackgroundPageNotice(provider.signIn.id, { clock, signal, timeoutMs: Math.max(wait.deadline - clock.now(), 0) });
    } catch(error) {

      throwIfDiscoveryAborted(signal);

      throw error;
    }

    if(noticed) {

      continue;
    }

    // A lapse can land with an abort, which is an abort, and the page can close as the bound runs out, which sends the request round again.
    throwIfDiscoveryAborted(signal);

    if(deps.isBackgroundPageHeld(provider.signIn.id)) {

      throw new ProviderPageBusyError(provider.label, wait.waitMs);
    }
  }
}

/**
 * Lineup state for a discovered channel that matches an existing channel in the user's lineup. Attached to each discovered channel by the annotation step
 * so the client can render three-state checkboxes without any matching logic of its own.
 */
interface LineupState {

  // The canonical channel key (e.g., "animal" for Animal Planet). Used by the client to send back to the server for service switch/remove operations.
  canonicalKey: string;

  // Human-readable label for the currently active service (e.g., "Hulu", "Spectrum"), or empty when the channel has no eligible source. Displayed in the browse modal's
  // state label, which reads empty as the channel having no available sources.
  currentService: string;

  // The browsed service's slug when an entry the channel holds on it is in the channel's order, else the service tag of the source the channel tunes first, or
  // empty when it has none. Compared against the browsed service's slug to determine checked vs indeterminate state.
  currentTag: string;

  // The canonical channel's display name from the predefined or user-defined definition (e.g., "Disney", "Disney (Pacific)", "A&E"). The client renders
  // this instead of the raw discovery name when present, ensuring the browse modal shows the same names users see in the channels table.
  displayName: string;

  // Whether the channel is currently enabled in the lineup.
  enabled: boolean;

  // Whether the channel stays once the browsed service is removed: a predefined channel always does, because the remove only turns its entries off, and a user channel
  // does while it holds an entry on another service, as the browse remove handler decides. Used by the client to determine the visual state when unchecking a "current"
  // channel: indeterminate if the channel persists, empty if it will be deleted.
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
 * For each canonical in the listing, we find every real entry it holds on the browsed service, and its original only when nothing else is on the service, and extract
 * each one's channelSelector via getResolvedChannel. This builds a channelSelector -> lineup state map that the discovered channels are matched against.
 *
 * @param channels - The raw discovered channels from the service.
 * @param serviceSlug - The slug of the service being browsed (e.g., "spectrum", "hulu").
 * @returns Annotated channels with lineup state where applicable.
 */
function annotateWithLineupState(channels: DiscoveredChannel[], serviceSlug: string): AnnotatedChannel[] {

  // Build a channelSelector -> lineup state mapping for the browsed service. For each canonical entry in the listing, we find the entries it holds on this service
  // (if any) and index by each one's channelSelector. This ensures matching works even when predefined keys don't match the normalized channel name (e.g., "axstv" vs
  // generateChannelKey("AXS TV") -> "axs-tv").
  //
  // When two canonicals share the same channelSelector for a service (East/Pacific pairs like "Disney Channel"), the map stores an array of states. The
  // annotation step then uses the discovery entry's stationId to disambiguate which canonical to assign.
  const listing = getChannelListing();
  const bySelector = new Map<string, LineupState[]>();

  // Appends a lineup state to the map under the normalized key. Normalization ensures matching is resilient to casing, spacing and apostrophe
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
    const order = getEffectiveOrder(canonicalKey);
    const entriesOnService = findServiceEntries(canonicalKey, serviceSlug);
    const onBrowsedService = entriesOnService.some((key) => order.includes(key));
    const currentTag = onBrowsedService ? serviceSlug : (order[0] ? getServiceTagForChannel(order[0]) : "");
    const currentService = (order.length > 0) ? getChannelServiceLabel(entry.channel) : "";
    const displayName = entry.channel.name ?? canonicalKey;
    const source = isPredefinedChannel(canonicalKey) ? "predefined" : "user";

    // Whether the channel stays once the browsed service is removed, the decision the browse remove handler acts on.
    const hasAlternatives = isPredefinedChannel(canonicalKey) || hasAlternativeService(canonicalKey, serviceSlug);

    const state: LineupState = {

      canonicalKey, currentService, currentTag, displayName, enabled: entry.enabled, hasAlternatives,
      logoUrl: resolveChannelLogo(canonicalKey),
      source, stationId: entry.channel.stationId
    };

    // Store by the channelSelector of every real entry the channel holds on the browsed service, so a row finds the channel through any of them and a check never adds a
    // second channel beside it. findServiceEntry answers a channel's original when nothing else is on the service, so the original's own selector annotates its service's
    // lineup, and past a real entry it annotates nothing. Each selector is stored once.
    const serviceEntry = findServiceEntry(canonicalKey, serviceSlug);
    const indexedEntries = [ ...entriesOnService.filter((key) => !hasPredefinedSuffix(key)), ...(serviceEntry ? [serviceEntry] : []) ];

    for(const selector of new Set(indexedEntries.map((key) => getResolvedChannel(key)?.channelSelector))) {

      if(selector) {

        indexState(selector, state);
      }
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

      sendNotFoundError(res, "The service must be one PrismCast can discover channels from.");

      return;
    }

    // A refresh=true request asks for a fresh read of the guide whatever the cache holds, sharing a background read of the service already under way rather than
    // walking beside it. Every provider's walk reads into a draft of its cache, which replaces the lineup only when the walk returns its read on a page still
    // open, so the held lineup, and the warm tuning state that comes with it (watch URLs, GUIDs), keeps serving every tune and every non-refresh request while the
    // read runs.
    const lineup = req.query["lineup"] === "true";
    const refresh = req.query["refresh"] === "true";

    // Answers with a lineup, annotated when the request asked for lineup state.
    const respond = (channels: DiscoveredChannel[]): void => {

      res.json(lineup ? annotateWithLineupState(channels, slug) : channels);
    };

    // Answers a refresh whose read fell short of the whole lineup or failed other than by an abort with the held lineup, status 200 and the incomplete marker, so the
    // caller still gets the lineup every tune is using and knows the refresh did not complete. A failed read - a walk's or a joined read's failure, another page of the
    // service that stayed open, or a shutdown - hands over its error, which is logged as every discovery failure is, before the held lineup answers; a read short of
    // the lineup, an empty one among them, did not fail, so it hands over nothing and logs nothing. Returns false when the cache holds no lineup, and the
    // caller answers as it would without one, a failure through the error answer that logs it.
    const respondWithHeldLineup = (failure?: { readonly error: unknown }): boolean => {

      const held = provider.getCachedChannels();

      if(!held) {

        return false;
      }

      if(failure) {

        logDiscoveryFailure(provider.label, failure.error);
      }

      res.setHeader(REFRESH_STATUS_HEADER, REFRESH_INCOMPLETE);
      respond(held);

      return true;
    };

    // The in-flight entry is read once and serves the abort below, the decision to start a replacement, and the successor record that ties the replacement to it.
    // Nothing mutates the map between those uses in this synchronous turn, so one read is the whole truth.
    let entry = inflight.get(slug);

    // A refresh aborts the in-flight discovery, which closes its walk's page or ends its join or its wait, and the replacement below starts in the same turn,
    // waiting for the aborted walk's page to close before it opens its own. A walk whose page has closed by the time it returns never commits, and one returning
    // before its page has closed commits the read it returned. Entry removal belongs to the discovery's own finally, which is the single removal path.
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

      /* A service marked as needing a login, with nothing cached, is answered at once rather than walked, because its walk would meet only the login again, and
       * the login header tells the caller why the list is empty. A service whose provider declares a lineup validator is walked instead, since its guide lists
       * channels while signed out, as Sling TV's free lineup is, and its walk answers those channels, with the header when it reads the service signed out. The
       * flag answers only while no read of the service runs: a request arriving while a refresh or a login check reads it coalesces or joins below, and that
       * read's verdict decides the header, since that read may be the one that finds the login completed. joinBackgroundRead hands back the read's own promise,
       * so asking it here creates nothing.
       */
      if(!entry && !provider.validatePrecache && !deps.joinBackgroundRead(provider.signIn.id) && deps.providerNeedsLogin(provider)) {

        LOG.debug("precache", "%s needs a login and holds no channel lineup, so the request is answered without reading its guide.", provider.label);

        res.setHeader(LOGIN_STATUS_HEADER, LOGIN_NEEDED);
        respond([]);

        return;
      }
    }

    /* Coalesce concurrent requests. If a discovery is already in flight for this service, piggyback on the existing promise instead of spawning a redundant
     * browser page. If that discovery is later aborted by a refresh=true request, its promise settles as a DiscoveryAbortError and the request follows the entry
     * the refresh started in its place.
     *
     * A refresh always creates its own entry - it must never piggyback on the discovery it just aborted - and records it as the aborted entry's successor in the
     * same synchronous turn as the abort, so every request awaiting the aborted entry finds the entry to follow, whether that entry is still running or has
     * already settled when the aborted discovery does. An entry present here is the one this refresh aborted, and since the map never holds an aborted entry, its
     * successor is written once. The inflight.set below overwrites the aborted entry, whose own finally then sees a different controller in the map and
     * correctly leaves it alone.
     */
    if(refresh || !entry) {

      const controller = new AbortController();

      // A refresh joins a background read of the service in progress as a read with nothing cached does, and waits for the aborted walk's page to close, so no
      // request opens a second page of the service.
      const discovery = joinOrRunDiscovery(provider, controller.signal, deps);

      const promise = discovery.finally(() => {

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

    // Await the in-flight discovery. A discovery a refresh=true request aborted settles as a DiscoveryAbortError once its teardown ends, and the request follows
    // that entry's successor and answers its settlement under the request's own refresh flag. The caller doesn't know or care about the abort; they just want
    // channels. Only DiscoveryAbortError moves the request on; a refresh answers a genuine failure with the held lineup when there is one, and every other genuine
    // failure is reported immediately. A read that waited out another page of the service or met a shutdown is a genuine failure that arms no re-attempt.
    for(;;) {

      try {

        // eslint-disable-next-line no-await-in-loop -- Intentional: each iteration awaits a different promise (the replacement after an abort).
        const { channels, complete, verdict } = await entry.promise;

        // A read the recorder judged logged out, at the login wall or on a rejected walk's page showing the service signed out, carries the login header beside
        // its answer, whichever rule below gives that answer.
        if(verdict === "loggedOut") {

          res.setHeader(LOGIN_STATUS_HEADER, LOGIN_NEEDED);
        }

        // A refresh whose read fell short of the whole lineup, an empty read among them, left a complete lineup in place, so it answers that lineup marked as incomplete
        // rather than the read. With nothing held it answers what it read.
        if(refresh && !complete && respondWithHeldLineup()) {

          return;
        }

        respond(channels);

        return;
      } catch(error) {

        const aborted = error instanceof DiscoveryAbortError;

        // An aborted discovery's requesters follow the entry the refresh that aborted it started in its place.
        if(aborted && entry.successor) {

          entry = entry.successor;

          continue;
        }

        // A refresh whose read failed left the held lineup in place, so it logs the failure and answers that lineup marked as incomplete. An abort is not a read
        // that failed.
        if(refresh && !aborted && respondWithHeldLineup({ error })) {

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
