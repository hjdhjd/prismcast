/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * demotion.ts: The memory of the sources a tune tries last for PrismCast: each source that failed recently for its own reason, and each service at its stream
 * limit, learned from the limit screens tunes meet and read against the streams PrismCast holds there, held in memory only.
 */

import type { Nullable, ResolvedChannel } from "../../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import { EventEmitter } from "node:events";
import { runOutsideStreamContext } from "../../utils/index.ts";
import { systemClock } from "homebridge-plugin-utils";
import { tuningOf } from "../channels/channelIdentity.ts";

/* A source that failed for its own reason is tried after every other source for this long, unless it plays under the binding it failed on or that binding changes
 * first. The memory lives in this process alone: a restart forgets every failure, because what failed may play once PrismCast starts again, while a Chrome
 * relaunch keeps them, because the failure was the source's own and no browser state.
 */
export const RECENT_FAILURE_MS = 15 * 60 * 1000;

/* A service that showed its limit screen while PrismCast held no stream on it is held by another device, which may free its slot in seconds or keep it for an
 * evening, so the service is tried last for this long, unless PrismCast establishes a stream there first, which shows a slot free.
 */
export const HELD_NONE_MS = 3 * 60 * 1000;

/**
 * A change in what the memory holds: one source's recent failure recorded, cleared or forgotten, or one domain's at-limit reading turning on or off, which the
 * channel table's health bridge turns into a patch of that source's channel or of every channel whose row reads that domain.
 */
export type DemotionEvent = { readonly domain: string } | { readonly sourceKey: string };

/**
 * Why a service reads at its stream limit: PrismCast holds as many streams on it as it allows at once, learned from its screen or declared by its provider, or it
 * showed its limit while PrismCast held none.
 */
export type StreamLimitReading = "full" | "heldNone";

/**
 * What the memory reads of the streams PrismCast holds on a service. The composition root registers the stream registry's reader, because this module imports
 * no streaming code.
 */
export interface ServiceStreamReader {

  // The streams the service on a domain declares an account plays at once, or undefined when it declares none.
  readonly declaredLimit: (domain: string) => number | undefined;

  // How many established streams PrismCast holds on a domain, the stream with the given id left out when one is given.
  readonly heldCount: (domain: string, omitStreamId?: number) => number;
}

// The binding inputs a failure is recorded and read under: the source's URL, channel selector and profile, which tuningOf composes into one comparable value.
type SourceBinding = Pick<ResolvedChannel, "channelSelector" | "profile" | "url">;

// One source's recent failure: the binding it failed on, the expiry that forgets it, the phrase its failure reads and the demotion clock's monotonic reading when it
// was recorded, the timeline its expiry runs on too.
interface SourceFailure {

  readonly binding: string;
  readonly expiry: Disposable;
  readonly phrase: string;
  readonly recordedAt: number;
}

// Every source's recent failure, by source key, one each, so a second failure of a source replaces the first.
const failures = new Map<string, SourceFailure>();

// The streams each domain's service was learned to allow at once: how many PrismCast held there when a tune met its limit screen.
const learnedLimits = new Map<string, number>();

// The expiry of each domain's mark that its service showed its limit while PrismCast held no stream there, one each, so a second such hit restarts the window.
const heldNoneMarks = new Map<string, Disposable>();

// The domains whose at-limit reading was last published on, so a change publishes only when a reading turns on or off.
const atLimitDomains = new Set<string>();

// The emitter every change publishes on. Each production subscriber holds one listener for the life of the process, and the cap is lifted from Node's default as
// the health store's is, so the suites' repeated subscriptions within one process raise no MaxListenersExceededWarning.
const demotionEmitter = new EventEmitter();

demotionEmitter.setMaxListeners(100);

// The clock every expiry arms on, whose monotonic reading every record stamps and every read measures, so a failure's lapse and its expiry share one timeline.
// resetSourceDemotion sets it, so a suite puts the memory on its own clock.
let demotionClock: Clock = systemClock;

// The reader of the streams PrismCast holds on each service, which the composition root registers. Until then only a held-none mark reads a service at its limit.
let streamReader: Nullable<ServiceStreamReader> = null;

/**
 * Publishes a change of the memory.
 * @param event - The change.
 */
function publishDemotion(event: DemotionEvent): void {

  demotionEmitter.emit("demotionChanged", event);
}

/**
 * Arms one of the memory's expiries on its clock. Each is armed outside the stream context of the tune that recorded what it forgets, because forgetting is the
 * process's work and no stream's, and none holds the process open.
 * @param callback - What the expiry forgets.
 * @param delayMs - How long until it runs.
 * @returns The expiry, which a replacing record or a reset disposes.
 */
function armExpiry(callback: () => void, delayMs: number): Disposable {

  const clock = demotionClock;

  return runOutsideStreamContext(() => clock.schedule(callback, delayMs, { unref: true }));
}

/**
 * Records that a source failed for its own reason, so its channel's tunes try it last for RECENT_FAILURE_MS. The failure stands only for the binding it failed on,
 * so a read after the user edits the source finds none, and a second failure of the source replaces the first, its expiry with it.
 * @param options - The failure.
 * @param options.channel - The attempt's channel with a request's profile override in place, whose binding the failure is recorded under.
 * @param options.phrase - The phrase its failure reads, as in "did not find the channel", which the editor's detail line names.
 * @param options.sourceKey - The source's key.
 */
export function recordSourceFailure({ channel, phrase, sourceKey }: { readonly channel: SourceBinding; readonly phrase: string; readonly sourceKey: string }): void {

  failures.get(sourceKey)?.expiry[Symbol.dispose]();

  const expiry = armExpiry(() => {

    failures.delete(sourceKey);
    publishDemotion({ sourceKey });
  }, RECENT_FAILURE_MS);

  failures.set(sourceKey, { binding: tuningOf(channel), expiry, phrase, recordedAt: demotionClock.monotonic() });
  publishDemotion({ sourceKey });
}

/**
 * Reads a source's recent failure under the binding a tune of the source reads, composed as the record composed its own, so the binding is read only for a source the
 * memory holds. A failure under another binding is the source as it stood before an edit, and one past RECENT_FAILURE_MS has lapsed whether or not its expiry has
 * run yet, so neither is read.
 * @param sourceKey - The source's key.
 * @param channel - The source's channel as a tune of it resolves it.
 * @returns The phrase its failure reads, or null when it failed recently under no such binding.
 */
export function readSourceFailure(sourceKey: string, channel: SourceBinding): Nullable<string> {

  const failure = failures.get(sourceKey);

  if(!failure || ((demotionClock.monotonic() - failure.recordedAt) >= RECENT_FAILURE_MS) || (failure.binding !== tuningOf(channel))) {

    return null;
  }

  return failure.phrase;
}

/**
 * Clears a source's recent failure, because the source just played under the binding the failure stands for. A failure stands only for the binding it failed on, so
 * a play under another binding, a request's profile override among them, says nothing about it and clears nothing: the failure stays until its window ends, a play
 * under its own binding, or an edit of the source. A clear that finds no failure under the binding publishes nothing.
 * @param options - The play.
 * @param options.channel - The played attempt's channel with a request's profile override in place, whose binding the clear reads under.
 * @param options.sourceKey - The source's key.
 */
export function clearSourceFailure({ channel, sourceKey }: { readonly channel: SourceBinding; readonly sourceKey: string }): void {

  const failure = failures.get(sourceKey);

  if(failure?.binding !== tuningOf(channel)) {

    return;
  }

  failure.expiry[Symbol.dispose]();
  failures.delete(sourceKey);
  publishDemotion({ sourceKey });
}

/**
 * Registers the reader of the streams PrismCast holds on each service: the composition root's registration of the stream registry's reader, as the service list's
 * observer is registered, so this module reads a higher layer with no import of it.
 * @param reader - The reader.
 */
export function setServiceStreamReader(reader: ServiceStreamReader): void {

  streamReader = reader;
}

/**
 * Reads the streams a domain's service declares an account plays at once, through the registered stream reader. A learned limit is left out, because each
 * Chrome launch learns it again from the limit screen, while a declaration is the service's own and stands.
 * @param domain - The service's domain.
 * @returns The declared limit, or undefined when the service declares none or no reader is registered.
 */
export function readDeclaredStreamLimit(domain: string): number | undefined {

  return streamReader?.declaredLimit(domain);
}

/**
 * Reads whether a domain's service is at its stream limit, and why. A held-none mark reads at once. Otherwise the service reads at its limit while PrismCast holds as
 * many streams there as its learned limit, or else its declared one, allows at once, so the reading follows the count up and down while the limit stays learned. The
 * held count is asked only for a domain a limit is known for, so a service with none costs no read of the registry.
 * @param domain - The service's domain.
 * @returns Why the service is at its limit, or null when it is not.
 */
export function readStreamLimit(domain: string): Nullable<StreamLimitReading> {

  if(heldNoneMarks.has(domain)) {

    return "heldNone";
  }

  if(!streamReader) {

    return null;
  }

  const limit = learnedLimits.get(domain) ?? streamReader.declaredLimit(domain);

  return ((limit !== undefined) && (streamReader.heldCount(domain) >= limit)) ? "full" : null;
}

/**
 * Reads a domain's at-limit reading again and publishes it when it has turned on or off since it was last published, so a change that leaves it costs no patch.
 * @param domain - The service's domain.
 */
function refreshStreamLimit(domain: string): void {

  const atLimit = readStreamLimit(domain) !== null;

  if(atLimit === atLimitDomains.has(domain)) {

    return;
  }

  if(atLimit) {

    atLimitDomains.add(domain);
  } else {

    atLimitDomains.delete(domain);
  }

  publishDemotion({ domain });
}

/**
 * Clears a domain's held-none mark, disposing its expiry.
 * @param domain - The service's domain.
 */
function clearHeldNone(domain: string): void {

  heldNoneMarks.get(domain)?.[Symbol.dispose]();
  heldNoneMarks.delete(domain);
}

/**
 * Records that a tune met a service's limit screen while PrismCast held the given number of streams there. A count of one or more is the service's learned limit,
 * which replaces any earlier one and any held-none mark. A count of none is another device's slot, marked for HELD_NONE_MS, a second such hit restarting the window.
 * @param options - The hit.
 * @param options.domain - The service's domain.
 * @param options.held - How many established streams PrismCast held there at the hit, the tune's own left out.
 */
export function recordStreamLimit({ domain, held }: { readonly domain: string; readonly held: number }): void {

  clearHeldNone(domain);

  if(held > 0) {

    learnedLimits.set(domain, held);
  } else {

    heldNoneMarks.set(domain, armExpiry(() => {

      heldNoneMarks.delete(domain);
      refreshStreamLimit(domain);
    }, HELD_NONE_MS));
  }

  refreshStreamLimit(domain);
}

/**
 * Notes that PrismCast established a stream on a service, which holds a slot there from that moment. A count past the service's learned limit shows the limit was
 * wrong, so it is dropped, and a held-none mark clears, since a slot was free after all.
 * @param domain - The service's domain.
 */
export function noteStreamEstablished(domain: string): void {

  const learned = learnedLimits.get(domain);

  if((learned !== undefined) && streamReader && (streamReader.heldCount(domain) > learned)) {

    learnedLimits.delete(domain);
  }

  clearHeldNone(domain);
  refreshStreamLimit(domain);
}

/**
 * Notes that a stream established on a service ended, once the registry has let it go, so a service it held at its limit reads below it. The learned limit
 * stays, so the reading returns when PrismCast holds as many streams there again.
 * @param domain - The service's domain.
 */
export function noteStreamEnded(domain: string): void {

  refreshStreamLimit(domain);
}

/**
 * Forgets every learned limit and held-none mark, disposing each mark's expiry, and publishes each at-limit reading that turns off. A new browser holds no stream on
 * any service, so each launch learns every service's limit again from its screen.
 */
export function clearStreamLimits(): void {

  for(const mark of heldNoneMarks.values()) {

    mark[Symbol.dispose]();
  }

  heldNoneMarks.clear();
  learnedLimits.clear();

  for(const domain of Array.from(atLimitDomains)) {

    refreshStreamLimit(domain);
  }
}

/**
 * Reads what the memory holds, which the channel table's snapshot patch covers: every source it holds a failure for, whatever binding it failed on, and every domain
 * it holds a learned limit, a held-none mark or a reading published on for.
 * @returns The domains and the source keys.
 */
export function readDemotionKeys(): { readonly domains: string[]; readonly sourceKeys: string[] } {

  return { domains: Array.from(new Set([ ...learnedLimits.keys(), ...heldNoneMarks.keys(), ...atLimitDomains ])), sourceKeys: Array.from(failures.keys()) };
}

/**
 * Subscribes to the memory's changes: a failure recorded, cleared by a play or forgotten at its expiry, and a service's at-limit reading turning on or off.
 * @param callback - The function each change is published to.
 * @returns The function that ends the subscription.
 */
export function subscribeToDemotion(callback: (event: DemotionEvent) => void): () => void {

  const handler = (event: DemotionEvent): void => { callback(event); };

  demotionEmitter.on("demotionChanged", handler);

  return (): void => {

    demotionEmitter.off("demotionChanged", handler);
  };
}

/**
 * Empties the memory, disposing every expiry, forgets the registered stream reader, and puts the memory on a clock: a suite's establishment of the memory for each
 * row, and the integration harness's at each boot, which a restart is. It publishes nothing, because no surface outlives the reset to read the change.
 * @param clock - The clock records stamp, reads measure and expiries arm on; defaults to the system clock.
 */
export function resetSourceDemotion(clock: Clock = systemClock): void {

  for(const expiry of [ ...Array.from(failures.values(), (failure) => failure.expiry), ...heldNoneMarks.values() ]) {

    expiry[Symbol.dispose]();
  }

  failures.clear();
  learnedLimits.clear();
  heldNoneMarks.clear();
  atLimitDomains.clear();
  streamReader = null;
  demotionClock = clock;
}
