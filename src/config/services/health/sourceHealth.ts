/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourceHealth.ts: The verbs of source results, deliveries and delivered sizes.
 */

import { BAND_WINDOW_MS, DELIVERED_SIZE_HISTORY, SOURCE_RESULT_HISTORY, buildDelivery, copySize, isCurrentEntry, isDeliveredSize, isDeliveryRate, isHealthExpired,
  largestSize, movedLearnedSize, readBandFailures, sameDelivery } from "./healthRecords.ts";
import type { HealthEvent, HealthStatus } from "./healthFile.ts";
import type { Nullable, PixelSize, ResolvedChannel, SignInSubject } from "../../../types/index.ts";
import type { SourceDelivery, SourceHealthEntry, SourceOutcome, SourceResult } from "./healthRecords.ts";
import { armSourceLapse, deliveredSizes, dropSourceEntry, flushHealthState, healthClock, healthEmitter, publishSourceChange, sourceHealth } from "./healthFile.ts";
import type { SourceBand } from "./health.shared.ts";
import { largerSize } from "../../../types/index.ts";
import { setSignInVerified } from "./signInHealth.ts";
import { tuningOf } from "../../channels/channelIdentity.ts";

/* Source health - how each source's recent attempts ended, kept per source key as a short history of results. A result is played, failed (the attempt failed before a
 * play for the source's own reason), ended (a play ended mid-stream for the source's own reason), or excused: the tune failed on the source in a way the counting rule
 * reads as no fault of the source - a browser refusal, a stream limit, a capture failure among them - which a channel's health icon reads as a failed tune and no count
 * of the source's failures reads. An entry holds one excused result at most, a newer one replacing it, so excused failures never crowd the counted results out. A
 * channel's health is read from its sources: the newest played, failed or excused result among them, the source last tuned.
 *
 * An entry stands for the binding and the domain its results were recorded under, the binding being the source's URL, channel selector and profile as tuningOf composes
 * them, the value the demotion memory composes for a recent failure. A result under another binding or domain replaces the entry, and a read under another reads none and
 * deletes it, so a source the user edits, or whose URL moves to another service, starts afresh.
 *
 * A source's band, which automatic ranking orders a channel's sources by first, is read from its results under that binding and domain: the failed and ended results
 * newer than its newest play and younger than BAND_WINDOW_MS, an excused result passed over. None reads healthy, one shaky, and more than one failing, so a play clears
 * the band at once and a failure lowers it for BAND_WINDOW_MS, across restarts, since the results persist. Each source holds one lapse one-shot, armed on the store's
 * clock at the next moment its band or its results move with no write, a failure leaving the window or a result reaching HEALTH_TTL, which drops the source's aged
 * results and publishes its change, so a row ordered by the band repaints when the band lifts.
 *
 * An entry also remembers how the source's last establishment delivered its picture: relayed natively from the service's own HLS, with the size, frame rate and bandwidth
 * its manifest declares, or captured, with the frame rate its page delivered over the stream's first minute, a capture's size being its learned size. Each establishment
 * replaces the delivery, a capture keeping the rate an earlier capture measured until its own first minute measures one, and a delivery stays when the results beside it
 * age out, because how a source delivers does not age the way a tune's outcome does. A delivery that moves what it records publishes the source's change, because
 * automatic ranking orders the channel table's Sources cell by it.
 *
 * Downgrade note: an older binary reading a v5 health file finds no channel records, reads every channel as never tuned, and writes the file back without the per-source
 * results, so the tunes after an upgrade record them again.
 *
 * Delivered sizes - the width and height each of a source's recent healthy streams delivered, learned on one domain. The largest record is the source's learned size,
 * which the capture-surface resolver fits the capture to. A delivered size is an observation about the source rather than a tune verdict, so the records live in a map of
 * their own: a source's results age out at the TTL, and the records outlive the TTL. No TTL applies, because the size a site delivers does not age the way a sign-in
 * does. Boundedness comes from the keys instead: the load drops the records of a source the defined source keys lack, a stream on a different domain replaces the records
 * it finds, and each entry holds at most DELIVERED_SIZE_HISTORY records. A record or a raise that moves the learned size publishes the source's change, because a
 * capture's learned size is the size automatic ranking reads for it, and one that leaves the learned size standing publishes nothing.
 *
 * Downgrade note: an older binary writing a v3 health file emits only the maps it knows, so the delivered-size records are dropped and the next healthy streams learn
 * them again.
 */

/**
 * What a source's band reads under the binding and domain a tune of it reads: the band, the failures that set it, each failed or ended result written after the
 * source's newest play inside BAND_WINDOW_MS, and how long the newest of them holds the source below healthy.
 */
export interface SourceBandReading {

  // The band the failures set.
  readonly band: SourceBand;

  // The failures the band counts.
  readonly failures: number;

  // How long the newest failure the band counts holds the source below healthy, in milliseconds, zero when the band reads healthy.
  readonly heldMs: number;
}

// The binding inputs a result is recorded and read under: the source's URL, channel selector and profile, which tuningOf composes into one comparable value.
type SourceBinding = Pick<ResolvedChannel, "channelSelector" | "profile" | "url">;

/**
 * What a source's entry is read and written under: the source's channel, whose binding tuningOf composes, and the registrable domain of its URL.
 */
export interface SourceRead {

  // The source's channel as a tune of it resolves it, a request's profile override in place for a write the override's tune makes.
  readonly channel: SourceBinding;

  // The registrable domain of the source's URL.
  readonly domain: string;
}

/**
 * What an establishment records of its delivery: a capture's mode alone, its size and frame rate learned once its first minute closes, or a relay's mode with
 * the facts its manifest declares.
 */
export type EstablishedDelivery = { readonly mode: "capture" } | (Omit<SourceDelivery, "at" | "mode"> & { readonly mode: "native" });

/**
 * What a result names: the channel the attempt tuned the source as, the registrable domain of its URL, and the source.
 */
export interface MarkedTune {

  // The source's channel as the attempt tuned it, a request's profile override in place, whose binding the result is recorded under.
  channel: SourceBinding;

  // The registrable domain of the source's URL, which the entry is kept under.
  domain: string;

  // The key of the source tuned, which the result describes.
  source: string;
}

/* The order results were written in this process, which the newest result's read takes where results carry one instant: a time limit's cut settles every
 * attempt it cut at one instant, and the attempt it cut last is the one its channel last tuned. The order lives in memory alone, so a result the load reads holds
 * none and orders by its instant, ahead of any result written since at that instant.
 */
const writeOrder = new WeakMap<SourceResult, number>();

// How many results this process has written, the next result's place in the write order.
let resultWrites = 0;

// Returns true when a result is newer than another: the later instant, and at one instant the later write.
const isNewerResult = (result: SourceResult, than: SourceResult): boolean => (result.at > than.at) ||
  ((result.at === than.at) && ((writeOrder.get(result) ?? 0) > (writeOrder.get(than) ?? 0)));

// Writes a source's entry and arms its lapse one-shot again, the one write every result and delivery takes, so the lapse reads the entry as written.
function writeSourceEntry(sourceKey: string, entry: SourceHealthEntry): void {

  sourceHealth.set(sourceKey, entry);
  armSourceLapse(sourceKey);
}

/* Reads the entry a write of a source finds standing for the binding and domain it writes under: the source's entry when it was recorded under them or names no
 * binding, the schema 5 step's conversion, and null when it was recorded under others, whose results and delivery describe the source as it stood before, so the
 * write replaces the entry rather than adding to it.
 */
function currentEntryFor(sourceKey: string, binding: string, domain: string): Nullable<SourceHealthEntry> {

  const entry = sourceHealth.get(sourceKey);

  return (entry && isCurrentEntry(entry, binding, domain)) ? entry : null;
}

/* Appends one result to a source's entry, the one write every result takes. The entry keeps its newest SOURCE_RESULT_HISTORY results, and an excused result first
 * removes the entry's earlier one, so excused failures never crowd the counted results out. The delivery standing beside the results stays, and an entry the
 * schema 5 step converted takes the binding the write reads.
 */
function appendSourceResult({ channel, domain, source }: MarkedTune, outcome: SourceOutcome, at: number): void {

  const binding = tuningOf(channel);
  const current = currentEntryFor(source, binding, domain);
  const kept = (current?.results ?? []).filter((result) => (outcome !== "excused") || (result.outcome !== "excused"));
  const result: SourceResult = { at, outcome };

  resultWrites++;
  writeOrder.set(result, resultWrites);
  writeSourceEntry(source, { binding, ...(current?.delivery ? { delivery: current.delivery } : {}), domain, results: [ ...kept, result ].slice(-SOURCE_RESULT_HISTORY) });
}

/**
 * Records that an attempt of a source played: a played result in the source's entry under the binding the attempt tuned, and the sign-in subject the play
 * verifies marked verified when it verifies one. Triggers a debounced flush and emits one event naming the source, its subject set when the play verified one.
 * The caller states whether a play verifies, because a successful tune does not always prove paid access: a channel website plays previews to a viewer who is
 * not signed in, and Sling Freestream channels play without a subscription.
 * @param channelKey - The channel key (canonical key, e.g., "nbc") whose tune the play belongs to.
 * @param tune - The channel the attempt tuned the source as, the registrable domain of the source's URL, and the source's key.
 * @param verifies - The sign-in subject the play proves signed in, or null for a play that proves none. The parameter takes no default, so a caller that leaves
 *   it out is a type error.
 */
export function markSourcePlayed(channelKey: string, { channel, domain, source }: MarkedTune, verifies: Nullable<SignInSubject>): void {

  const now = healthClock.now();

  appendSourceResult({ channel, domain, source }, "played", now);

  // The verified write chokepoint emits the event on our behalf, naming the source and the subject it verified, so both paths produce exactly one event per call.
  if(verifies) {

    setSignInVerified({ channelKey, source, subject: verifies, timestamp: now });

    return;
  }

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey, source, status: "success", subject: null, timestamp: now } satisfies HealthEvent);
}

/**
 * Records that an attempt of a source failed: a failed result for a tune's failure that is the source's own, an ended result for a play the source's own failure
 * ended mid-stream, or an excused result for a tune's failure the counting rule excuses, in the source's entry under the binding the attempt tuned. Does not
 * affect sign-in state - a single failure doesn't prove a sign-in is lost. Triggers a debounced flush and emits one event naming the source.
 * @param channelKey - The channel key (canonical key, e.g., "nbc") whose tune or stream the failure belongs to.
 * @param tune - The channel the attempt tuned the source as, the registrable domain of the source's URL, and the source's key.
 * @param outcome - How the attempt ended.
 */
export function markSourceFailed(channelKey: string, { channel, domain, source }: MarkedTune, outcome: Exclude<SourceOutcome, "played">): void {

  const now = healthClock.now();

  appendSourceResult({ channel, domain, source }, outcome, now);

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey, source, status: "failed", subject: null, timestamp: now } satisfies HealthEvent);
}

/**
 * Reads a source's entry under the binding and domain a read of the source reads, composed as a write composes its own, so the binding is composed only for a
 * source the store holds. An entry kept under another binding or domain describes the source as it stood before an edit, so the read deletes it and answers
 * none, as getLearnedSize deletes, the deletion reaching disk with the next write rather than arming one. An entry the schema 5 step converted reads as current.
 * @param sourceKey - The source's key.
 * @param read - The source's channel as a tune of it resolves it, and the registrable domain of its URL.
 * @param read.channel - The source's channel, whose binding the read composes.
 * @param read.domain - The registrable domain of the source's URL.
 * @returns The entry, or null when the source holds none under the binding and domain.
 */
function readCurrentEntry(sourceKey: string, { channel, domain }: SourceRead): Nullable<SourceHealthEntry> {

  const entry = sourceHealth.get(sourceKey);

  if(!entry) {

    return null;
  }

  if(!isCurrentEntry(entry, tuningOf(channel), domain)) {

    dropSourceEntry(sourceKey);

    return null;
  }

  return entry;
}

/**
 * Reads what a channel's last tune did: the newest played, failed or excused result among its sources, the source last tuned, an excused result reading as a
 * failed tune, since the tune failed though the failure counts against no source. An ended result is a play's mid-stream end rather than a tune's, so the read
 * passes over it, and over a result past HEALTH_TTL, which the next write or snapshot prunes. Each source is read under its own binding and domain, and an entry
 * kept under another is deleted as the read finds it.
 * @param sources - Each of the channel's sources: its channel as a tune of it resolves it, the registrable domain of its URL, and its key.
 * @returns The source the newest result describes, the tune's status, and when it ended, or null when no source holds such a result.
 */
export function readChannelTune(sources: readonly { readonly channel: SourceBinding; readonly domain: string; readonly sourceKey: string }[]):
Nullable<{ source: string; status: HealthStatus; timestamp: number }> {

  const now = healthClock.now();

  let newest: Nullable<{ result: SourceResult; source: string }> = null;

  for(const { channel, domain, sourceKey } of sources) {

    const result = readCurrentEntry(sourceKey, { channel, domain })?.results.findLast(({ at, outcome }) => (outcome !== "ended") && !isHealthExpired(at, now));

    if(result && (!newest || isNewerResult(result, newest.result))) {

      newest = { result, source: sourceKey };
    }
  }

  return newest ? { source: newest.source, status: (newest.result.outcome === "played") ? "success" : "failed", timestamp: newest.result.at } : null;
}

/**
 * Reads whether any tune was made and whether any played, from every source's results: a result of any outcome is a tune made, and a played result a tune that
 * played. A result past HEALTH_TTL counts for neither, so each answer lapses as the results it read do. Emits no health event.
 * @returns Whether any tune was made, and whether any played.
 */
export function readTuneHistory(): { readonly made: boolean; readonly played: boolean } {

  const now = healthClock.now();

  let made = false;

  for(const { results } of sourceHealth.values()) {

    for(const { at, outcome } of results) {

      if(isHealthExpired(at, now)) {

        continue;
      }

      // A played result answers that a tune was made and that one played, so the walk ends at the first one.
      if(outcome === "played") {

        return { made: true, played: true };
      }

      made = true;
    }
  }

  return { made, played: false };
}

/**
 * Opens a delivered-size record for a new healthy stream on a source: the size is appended to the source's records, the oldest record beyond
 * DELIVERED_SIZE_HISTORY is dropped, and a flush is armed. Records learned on another domain are replaced rather than appended to, because a source whose URL
 * moved to another domain delivers from another service. A size that is not a positive whole number of pixels in each dimension records nothing, so the verb
 * accepts only what the next load keeps. The source's results stay untouched.
 *
 * The verb reports the source's learned size on this domain when the record changed it in width or height, and null when the learned size stands as it was or
 * the size is refused, and a record that changed it publishes the source's change, since a capture's learned size is the size automatic ranking reads for it.
 * The report follows the learned size because the capture surface reads it, so a stream that repeats a size below it, or alternates between sizes below it,
 * changes nothing PrismCast does and reports nothing. A record lowers the learned size when it drops the older record that held it.
 * @param sourceKey - The key of the source the stream tuned.
 * @param domain - The registrable domain of the source's URL the stream was delivered from.
 * @param size - The size the stream delivered.
 * @returns The source's learned size on this domain when the record changed it, or null when it stands as it was or the size is refused.
 */
export function recordDeliveredSize(sourceKey: string, domain: string, size: PixelSize): Nullable<PixelSize> {

  if(!isDeliveredSize(size)) {

    return null;
  }

  const entry = deliveredSizes.get(sourceKey);
  const kept = (entry?.domain === domain) ? entry.sizes : [];
  const sizes = [ ...kept, copySize(size) ].slice(-DELIVERED_SIZE_HISTORY);

  deliveredSizes.set(sourceKey, { domain, sizes });

  flushHealthState();

  // With no record on this domain the source has no learned size there, so the first record on a domain moves the learned size to that record.
  const learned = movedLearnedSize(kept, sizes);

  if(learned) {

    publishSourceChange(sourceKey);
  }

  return learned;
}

/**
 * Raises the newest delivered-size record of a source to the larger of itself and the size by pixel area, so a stream whose source steps up after its first
 * frames is remembered at its best. A raise never lowers a record. With no record on the domain - no entry, or one learned on another domain - the size opens a
 * record as recordDeliveredSize does. A flush is armed only when the record changes, so a raise at a size the record already covers re-arms nothing and cannot hold
 * back the debounced write the results around it armed. The source's results stay untouched.
 *
 * The verb reports and publishes as recordDeliveredSize does, for the same reasons: the source's learned size on this domain when the raise changed it in width
 * or height, and null when the learned size stands as it was or the size is refused. A raise that lifts the newest record past the learned size moves it, while
 * one that stays at or below an older record's size leaves it where it stood.
 * @param sourceKey - The key of the source the stream tuned.
 * @param domain - The registrable domain of the source's URL the stream is delivered from.
 * @param size - The size the stream delivers.
 * @returns The source's learned size on this domain when the raise changed it, or null when it stands as it was or the size is refused.
 */
export function raiseDeliveredSize(sourceKey: string, domain: string, size: PixelSize): Nullable<PixelSize> {

  const entry = deliveredSizes.get(sourceKey);
  const newest = (entry?.domain === domain) ? entry.sizes.at(-1) : undefined;

  // With no record open on this domain there is nothing to raise, so the size opens one and the raise reports what that record reports.
  if(!entry || !newest) {

    return recordDeliveredSize(sourceKey, domain, size);
  }

  if(!isDeliveredSize(size) || !largerSize(size, newest)) {

    return null;
  }

  const sizes = [ ...entry.sizes.slice(0, -1), copySize(size) ];

  deliveredSizes.set(sourceKey, { domain, sizes });

  flushHealthState();

  const learned = movedLearnedSize(entry.sizes, sizes);

  if(learned) {

    publishSourceChange(sourceKey);
  }

  return learned;
}

/**
 * Returns a source's learned size: the largest of its delivered-size records by pixel area, across streams rather than the newest, so one degraded stream cannot
 * shrink the capture the source's better streams earned. Records learned on another domain describe the service the source's URL named before, so the read deletes
 * them and returns null, dropping the stale entry at the first read rather than at the next record; the deletion reaches disk with the next write rather than
 * arming one. Emits no health event.
 * @param sourceKey - The source's key.
 * @param domain - The registrable domain of the source's URL as it currently reads.
 * @returns The learned size, or null when the source has no records on this domain.
 */
export function getLearnedSize(sourceKey: string, domain: string): Nullable<PixelSize> {

  const entry = deliveredSizes.get(sourceKey);

  if(!entry) {

    return null;
  }

  if(entry.domain !== domain) {

    deliveredSizes.delete(sourceKey);

    return null;
  }

  // Every entry holds at least one record: the load drops an empty one, and the verbs above only append or replace.
  return copySize(largestSize(entry.sizes));
}

/**
 * Returns the key of every source holding delivered-size records. Every such source may capture at a fitted surface, which wants a preroll variant at that
 * surface, so a caller asking for the fitted variants ahead of the streams that will serve them walks this list. The list carries no domains: a caller reads a
 * source's learned size through getLearnedSize under the domain the source resolves to at that read, which drops records learned on another domain. Emits no
 * health event.
 * @returns The source keys, in the order their entries were first recorded.
 */
export function listDeliveredSizeSources(): readonly string[] {

  return Array.from(deliveredSizes.keys());
}

/**
 * Records how an establishment of a source delivers its picture, in the source's entry under the binding and domain the establishment tuned: a relay's mode with
 * the size, frame rate and bandwidth its manifest declares, or a capture's mode, which keeps the frame rate an earlier capture of the entry measured until this
 * stream's first minute measures one, because a capture's rate, like its learned size, is a fact of the source that a new stream has yet to measure. The
 * delivery replaces an entry recorded under another binding or domain, as a result does, and the results beside a current entry's delivery stay. A rate or a
 * bandwidth that is not above zero records as unknown. Arms a flush, and publishes the source's change when the delivery moved what it records.
 * @param sourceKey - The key of the source the establishment tuned.
 * @param read - The channel the establishment tuned the source as, the request's profile override in place, and the registrable domain of the source's URL.
 * @param delivery - How the establishment delivers.
 */
export function recordSourceDelivery(sourceKey: string, { channel, domain }: SourceRead, delivery: EstablishedDelivery): void {

  const binding = tuningOf(channel);
  const current = currentEntryFor(sourceKey, binding, domain);
  const at = healthClock.now();
  const measured = (current?.delivery?.mode === "capture") ? current.delivery.frameRate : null;
  const recorded = (delivery.mode === "native") ? buildDelivery({ ...delivery, at }) :
    buildDelivery({ at, bandwidth: null, frameRate: measured, mode: "capture", size: null });

  writeSourceEntry(sourceKey, { binding, delivery: recorded, domain, results: current?.results ?? [] });

  flushHealthState();

  if(!sameDelivery(current?.delivery, recorded)) {

    publishSourceChange(sourceKey);
  }
}

/**
 * Records the frame rate a capture of a source delivered, which the stream's first minute measures, into the capture delivery the source's establishment
 * recorded under the binding and domain the stream tuned. A source whose delivery there is a relay's keeps the rate its manifest declares, so a relay that falls
 * back to capture mid-stream leaves the delivery its establishment recorded, and a source with no delivery there, a stream a switch moved to it among them,
 * records none, since only an establishment records a delivery. A rate that is not above zero, or the rate the delivery already holds, changes nothing and arms
 * no flush. A rate that moves the delivery arms a flush and publishes the source's change.
 * @param sourceKey - The key of the source the stream tuned.
 * @param read - The channel the stream tuned the source as, the request's profile override in place, and the registrable domain of the source's URL.
 * @param frameRate - The frame rate the page delivered.
 */
export function recordDeliveredFrameRate(sourceKey: string, { channel, domain }: SourceRead, frameRate: number): void {

  const current = currentEntryFor(sourceKey, tuningOf(channel), domain);

  if((current?.delivery?.mode !== "capture") || !isDeliveryRate(frameRate) || (current.delivery.frameRate === frameRate)) {

    return;
  }

  writeSourceEntry(sourceKey, { ...current, delivery: { ...current.delivery, frameRate } });

  flushHealthState();
  publishSourceChange(sourceKey);
}

/**
 * Reads how a source's last establishment under the binding and domain a tune of it reads delivered its picture, a capture's size answered as the source's learned
 * size on the domain, null until its first minute has learned one. An entry kept under another binding or domain is deleted as readChannelTune deletes it, so a
 * source the user edited reads as never established until it establishes again.
 * @param sourceKey - The source's key.
 * @param read - The source's channel as a tune of it resolves it, and the registrable domain of its URL.
 * @returns The delivery, or null when the source has not established under the binding and domain.
 */
export function readSourceDelivery(sourceKey: string, read: SourceRead): Nullable<SourceDelivery> {

  const delivery = readCurrentEntry(sourceKey, read)?.delivery;

  if(!delivery) {

    return null;
  }

  return (delivery.mode === "capture") ? { ...delivery, size: getLearnedSize(sourceKey, read.domain) } : delivery;
}

/**
 * Reads a source's band under the binding and domain a tune of it reads, on the store's clock, with the failures that set it and how long the newest of them
 * holds it: healthy with no failed or ended result written after its newest play inside BAND_WINDOW_MS, shaky with one, and failing with more, an excused
 * result passed over. A result past HEALTH_TTL is past the window too, so the band reads none. An entry kept under another binding or domain is deleted as
 * readChannelTune deletes it, so a source the user edited reads healthy.
 * @param sourceKey - The source's key.
 * @param read - The source's channel as a tune of it resolves it, and the registrable domain of its URL.
 * @returns The band, its failures and its hold.
 */
export function readSourceBand(sourceKey: string, read: SourceRead): SourceBandReading {

  const now = healthClock.now();
  const failures = readBandFailures(readCurrentEntry(sourceKey, read)?.results ?? [], now);
  const newest = failures.at(-1);

  return { band: (failures.length === 0) ? "healthy" : ((failures.length === 1) ? "shaky" : "failing"), failures: failures.length,
    heldMs: newest ? (newest.at + BAND_WINDOW_MS - now) : 0 };
}
