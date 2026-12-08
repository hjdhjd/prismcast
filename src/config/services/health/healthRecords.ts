/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthRecords.ts: The record rules of health.json, every subject's: the entry shapes, the constants a rule reads, and the predicates and adopters.
 */

import type { Nullable, PixelSize, ServiceAsk } from "../../../types/index.ts";
import { SERVICE_ASKS, pixelArea, sameSize } from "../../../types/index.ts";
import type { ChromeVersionRecord } from "./health.shared.ts";
import { isPlainObject } from "../../../utils/index.ts";

/**
 * How one attempt of a source ended, as the source's results keep it: it played, it failed before a play for the source's own reason, it ended a play
 * mid-stream for the source's own reason, or it failed in a way the counting rule excuses.
 */
export type SourceOutcome = "ended" | "excused" | "failed" | "played";

/**
 * How a source's last establishment delivered its picture: relayed natively from the service's own HLS, or captured from the page.
 */
export interface SourceDelivery {

  // Unix millisecond timestamp of the establishment that recorded it.
  readonly at: number;

  // A relay's declared bandwidth in bits per second, or null for a relay that declares none and for a capture, whose bitrate is PrismCast's own encoder setting.
  readonly bandwidth: Nullable<number>;

  // The frame rate: a relay's declared rate, or the rate a capture's page delivered over a stream's first minute, null until known.
  readonly frameRate: Nullable<number>;

  // How the establishment delivered.
  readonly mode: "capture" | "native";

  // A relay's declared size, or null for a relay that declares none. A capture keeps none here, because its size is the source's learned size, which
  // readSourceDelivery answers in its place.
  readonly size: Nullable<PixelSize>;
}

/**
 * A sign-in subject's state entry. status is "verified" when success evidence exists within the TTL window, or "needsLogin" when a confirmed provider auth wall
 * was observed and a person must sign in; the unknown state is represented by the absence of an entry. timestamp is the Unix millisecond instant the success
 * evidence was recorded (verified) or the wall was detected (needsLogin). ask names what the page that raised a needsLogin entry asks a person for besides a login;
 * it is absent on an entry raised by a login page, and a verified entry never carries one, so an entry with no ask is a login. providerLink records that a
 * site's needsLogin entry was raised at its TV provider link, by a channel website's failed tune showing that link or by the background check reading the
 * site's own answer as unlinked, rather than at the site's own sign-in or a page asking for something else; it is written only with such a mark, a later mark
 * of the subject writing the entry whole, and a verified entry never carries it. A binary of schema 8 that predates the field drops it at its load, so after
 * a downgrade such a site reads as marked at its own sign-in until its next link wall.
 */
export type SignInStateEntry = { ask?: ServiceAsk; providerLink?: true; status: "needsLogin"; timestamp: number } |
  { ask?: never; providerLink?: never; status: "verified"; timestamp: number };

// One result of a source.
export interface SourceResult {

  // Unix millisecond timestamp of when the attempt ended, for TTL expiry and for the newest result's read.
  at: number;

  // How the attempt ended.
  outcome: SourceOutcome;
}

// A source's entry: the binding and domain its results and its delivery were recorded under, the results, and the delivery.
export interface SourceHealthEntry {

  // The binding the entry was recorded under, as tuningOf composes it. An entry the schema 5 step converted names none until its next write, and reads as
  // current under any binding.
  binding?: string;

  // How the source's last establishment under the binding and domain delivered, absent until one has.
  delivery?: SourceDelivery;

  // The registrable domain of the source's URL the entry was recorded under.
  domain: string;

  // The source's recent results, oldest first, at most SOURCE_RESULT_HISTORY of them and at most one excused, empty for an entry holding a delivery alone.
  results: SourceResult[];
}

export interface DeliveredSizeEntry {

  // The registrable domain of the source's URL the sizes were learned on. A source whose URL moves to another domain delivers from another service, so its
  // records are replaced rather than carried across.
  domain: string;

  // One record per recent healthy stream, oldest first.
  sizes: PixelSize[];
}

/**
 * Every stop an automatic login attempt can be recorded as ending in, the one definition the LoginAttemptStop type and isLoginAttemptStop derive from: needsPerson
 * when the login page asked for something only a person can give, stayedSlow when a slow series reached the automatic login's ceiling of slow tries in a row,
 * and unrecognized when the page showed something the automatic login does not recognize. A stopped record stands as an unfinished one does, until a confirmed
 * login check lifts it, so a stop never opens the way to another attempt.
 */
export const LOGIN_ATTEMPT_STOPS = [ "needsPerson", "stayedSlow", "unrecognized" ] as const;

/**
 * Every way an automatic login attempt is recorded as ending, the one definition the LoginAttemptEnd type and the load's test of a persisted record derive from.
 * Unfinished is the end recordLoginAttempt writes, and the record keeps it, through a crash or a restart, until clearLoginAttempt lifts it. A stop, one of
 * LOGIN_ATTEMPT_STOPS, is written through endLoginAttempt in unfinished's place when the attempt could not finish the login, and waits for a confirmed login
 * check as unfinished does. TooSlow is written through endLoginAttemptTooSlow when the attempt's login page was too slow to load: it carries the slow tries in a
 * row and leaves the way open, so the next attempt records over it.
 */
export const LOGIN_ATTEMPT_ENDS = [ "unfinished", ...LOGIN_ATTEMPT_STOPS, "tooSlow" ] as const;

/**
 * How an automatic login attempt is recorded as ending, one of LOGIN_ATTEMPT_ENDS.
 */
export type LoginAttemptEnd = typeof LOGIN_ATTEMPT_ENDS[number];

/**
 * Why an automatic login attempt stopped short of a submitted login, one of LOGIN_ATTEMPT_STOPS.
 */
export type LoginAttemptStop = typeof LOGIN_ATTEMPT_STOPS[number];

export interface LoginAttemptEntry {

  // How the attempt is recorded as ending. The record reads no time, so it carries no timestamp.
  end: LoginAttemptEnd;

  // The slow tries in a row a too-slow end carries, a positive whole number, written with that end alone.
  slowTries?: number;
}

/**
 * Every stop a TV Everywhere login, the linking of a channel website or a sign-in record declaring its TV provider link through a TV provider the person is
 * logged in to, can be recorded as ending in, the one
 * definition the TvEverywhereLoginStop type derives from: needsPerson when a page asked for something only a person can complete, noAnswer when the login's time ran
 * out before any reading confirmed the link, noService when no service the person is logged in to could link the subject, and unrecognized when a page showed
 * something it does not recognize. A stop bars the next one as an unfinished end does, until a confirmed reading of the subject, the person's own login of it or
 * its retry lifts the end, the retry falling due once the end's delay has run out, or at once under another PrismCast version or where the end's instant stands
 * ahead of the clock.
 */
export const TV_EVERYWHERE_LOGIN_STOPS = [ "needsPerson", "noAnswer", "noService", "unrecognized" ] as const;

/**
 * Every way a TV Everywhere login is recorded as ending, the one definition the TvEverywhereLoginEnd type and the load's test of a persisted link entry derive from:
 * unfinished, which the start writes before its first click, and each stop of TV_EVERYWHERE_LOGIN_STOPS, which the end writes in its place or with no start standing.
 */
export const TV_EVERYWHERE_LOGIN_ENDS = [ "unfinished", ...TV_EVERYWHERE_LOGIN_STOPS ] as const;

/**
 * How a TV Everywhere login is recorded as ending, one of TV_EVERYWHERE_LOGIN_ENDS.
 */
export type TvEverywhereLoginEnd = typeof TV_EVERYWHERE_LOGIN_ENDS[number];

/**
 * Why a TV Everywhere login stopped short of a link, one of TV_EVERYWHERE_LOGIN_STOPS.
 */
export type TvEverywhereLoginStop = typeof TV_EVERYWHERE_LOGIN_STOPS[number];

/**
 * A subject's TV provider link entry, a site's or a sign-in record's, each field absent while the entry holds none of it, retries absent at zero, and the entry
 * absent while it holds no field. The end's instant, its version and the retries are the retry schedule's facts: they stand beside the end in the entry, so a
 * restart keeps the schedule, and the TV Everywhere login reads its retry's due time from them.
 */
export interface LinkEntry {

  // How the subject's latest TV Everywhere login is recorded as ending, which bars the next one while it stands.
  readonly end?: TvEverywhereLoginEnd;

  // The instant the end was written, in Unix milliseconds on the TV Everywhere login's clock, which the retry's delay counts from.
  readonly endedAt?: number;

  // The PrismCast version that wrote the end, whose difference from the running version makes the retry due at once.
  readonly endedBy?: string;

  // The id of the TV provider whose link last confirmed for the subject, which the next TV Everywhere login tries first.
  readonly linkedBy?: string;

  // The ids of the TV providers whose login page asked for something only a person can complete, each once, which the next TV Everywhere login skips.
  readonly needsPerson?: readonly string[];

  // The ids of the TV providers that refused the subject's link, each once, which the next TV Everywhere login skips.
  readonly refused?: readonly string[];

  // The retries made since the schedule began, a positive whole number, which picks the delay before the next one.
  readonly retries?: number;
}

// Entries older than 7 days are pruned at load time.
export const HEALTH_TTL = 7 * 24 * 60 * 60 * 1000;

/* How long a failure holds its source in a lower band. A source still broken fails the one try it gets once its failures leave the window and is held for
 * another window, so it is retried at this pace with no retry interval or doubling of its own, and a source that failed once in a passing outage takes its place
 * again within the window. The window is shorter than HEALTH_TTL, so every result a band reads is one no prune has shed.
 */
export const BAND_WINDOW_MS = 2 * 60 * 60 * 1000;

/* How many recent healthy streams a source keeps a delivered-size record for. The learned size is the largest of the kept records, so one degraded night cannot
 * lower it, and a site that moves to a lower tier lowers it once that many consecutive streams have delivered the smaller size.
 */
export const DELIVERED_SIZE_HISTORY = 3;

// How many recent results a source keeps: enough history for its health to read a pattern of failures rather than a single one, and few enough that a source which
// starts playing again sheds its old failures within a handful of tunes.
export const SOURCE_RESULT_HISTORY = 5;

// Every outcome a result can hold, which the load reads a hand-edited result against.
const SOURCE_OUTCOMES: readonly SourceOutcome[] = [ "ended", "excused", "failed", "played" ];

// Returns true if the given timestamp is older than HEALTH_TTL. The instant is the caller's, read once per operation, so a prune or a load compares every entry
// against one reading rather than against a clock that moves underneath the loop.
export const isHealthExpired = (timestamp: number, now: number): boolean => (now - timestamp) >= HEALTH_TTL;

/* Returns true when a sign-in state has aged out. Only verified entries expire - verification is aging evidence with a shelf life. Needs-sign-in entries are
 * exempt: they describe a standing account condition that only new evidence (a login followed by success) or the user's dismissal resolves. This predicate
 * is the single expression of that status-aware TTL rule, shared by the load filter, the bulk prune, and the single-key read path. The instant is the caller's,
 * on the same terms as isHealthExpired.
 */
export const isSignInStateExpired = (entry: SignInStateEntry, now: number): boolean => (entry.status === "verified") && isHealthExpired(entry.timestamp, now);

/* Copies a sign-in state for a reader, so no caller holds the store's own object. The single-key read and the snapshot share it, and it carries the ask and the
 * TV provider link kind by each key's presence rather than its value, so every reader sees an entry's keys exactly as the store holds them.
 */
export const copySignInState = (entry: SignInStateEntry): SignInStateEntry => (("ask" in entry) || ("providerLink" in entry)) ? { ...entry } :
  { status: entry.status, timestamp: entry.timestamp };

// Returns true when a value is a finite number, the only timestamp a sign-in state can carry.
const isTimestamp = (value: unknown): value is number => Number.isFinite(value);

// Returns true when a value is an ask SERVICE_ASKS holds, the only ask a needs-sign-in entry can carry.
const isServiceAsk = (value: unknown): value is ServiceAsk => (SERVICE_ASKS as readonly unknown[]).includes(value);

/* Adopts a persisted sign-in state at the load boundary, returning it in exactly the shape the store writes, or null when it is malformed. Bare numbers are the
 * legacy timestamp form, whose presence meant verified. An object whose status is needsLogin or verified and whose timestamp is a finite number is copied to exactly
 * those fields, and a needsLogin entry's ask with them when SERVICE_ASKS holds it and its TV provider link kind when it reads true; anything else - a null, or a
 * status the store never writes - is null. The v1 to v2 schema migration converts whole files through this function, leaving out a value it answers null for,
 * and the load path applies it per-value as well, skipping such a value: an older binary performing a forward-compatible read of a v2 file writes bare numbers
 * back into it without downgrading the schema version, so the migration never re-runs for that file and tolerance has to live at the load boundary too, the
 * schema 8 step passing each value through as read for it. One converter for the migration and the load, one definition of the legacy form.
 */
export const adoptSignInState = (value: unknown): Nullable<SignInStateEntry> => {

  if(typeof value === "number") {

    return { status: "verified", timestamp: value };
  }

  if(!isPlainObject(value)) {

    return null;
  }

  const ask = value["ask"];
  const status = value["status"];
  const timestamp = value["timestamp"];

  if(((status !== "needsLogin") && (status !== "verified")) || !isTimestamp(timestamp)) {

    return null;
  }

  if(status === "verified") {

    return { status, timestamp };
  }

  // A needs-sign-in entry keeps an ask SERVICE_ASKS holds and a TV provider link kind reading true, and any other value of each is left out, so the entry
  // reads as the plain login mark it then is.
  return { ...(isServiceAsk(ask) ? { ask } : {}), ...((value["providerLink"] === true) ? { providerLink: true as const } : {}), status, timestamp };
};

// Returns true when a value is a whole number of pixels above zero, the only dimension a delivered size can have.
const isPixelDimension = (value: unknown): value is number => Number.isInteger(value) && ((value as number) > 0);

/* Returns true when a value is a delivered size the store keeps. The record verbs and the load share this one test, so a record the verbs accept is a record the
 * next load keeps, and a size the load would drop - a zero read before the video has a frame, say - is never recorded in the first place.
 */
export const isDeliveredSize = (value: unknown): value is PixelSize => isPlainObject(value) && isPixelDimension(value["height"]) && isPixelDimension(value["width"]);

// Copies exactly the width and height of a size, so a wider object a caller hands in - a capture surface carrying its reason - never reaches health.json.
export const copySize = ({ height, width }: PixelSize): PixelSize => ({ height, width });

// The largest of a source's records by pixel area, the learned size getLearnedSize returns and the record verbs report. Ties go to the newer record.
export const largestSize = (sizes: readonly PixelSize[]): PixelSize => sizes.reduce((largest, size) => (pixelArea(size) >= pixelArea(largest)) ? size : largest);

/* The learned size a write of a source's records on one domain moved the source to: the largest record after the write when no record stood before it or when
 * it differs from the largest before it in width or height, and null when the learned size stands as it was. The record verbs report through this one comparison.
 */
export const movedLearnedSize = (before: readonly PixelSize[], after: readonly PixelSize[]): Nullable<PixelSize> => {

  const learned = largestSize(after);

  return ((before.length === 0) || !sameSize(largestSize(before), learned)) ? copySize(learned) : null;
};

/* Adopts a persisted delivered-size entry at the load boundary, returning it in exactly the shape the store writes, or null when it is malformed: a domain that is
 * not a string, or sizes that are not one to DELIVERED_SIZE_HISTORY delivered sizes. health.json is hand-editable, so the load keeps an entry it can trust and
 * drops one it cannot whole, the way it adopts sign-in states rather than passing them through.
 */
export const adoptDeliveredSizeEntry = (value: unknown): Nullable<DeliveredSizeEntry> => {

  if(!isPlainObject(value)) {

    return null;
  }

  const domain = value["domain"];
  const sizes = value["sizes"];

  if((typeof domain !== "string") || !Array.isArray(sizes) || (sizes.length === 0) || (sizes.length > DELIVERED_SIZE_HISTORY) || !sizes.every(isDeliveredSize)) {

    return null;
  }

  return { domain, sizes: sizes.map(copySize) };
};

// Returns true when a value is an end LOGIN_ATTEMPT_ENDS holds.
const isLoginAttemptEnd = (value: unknown): value is LoginAttemptEnd => (LOGIN_ATTEMPT_ENDS as readonly unknown[]).includes(value);

/* Adopts a persisted login attempt record at the load boundary. A standing record's presence is what stops another attempt on its sign-in, so the load keeps
 * every record: one whose end LOGIN_ATTEMPT_ENDS does not hold, or a value that is no record at all, adopts as unfinished rather than being dropped, which is
 * why the load hands it only a value a sign-in's entry holds and never an absent one. A too-slow record keeps its slow tries when they are a positive whole
 * number and otherwise adopts the least a too-slow end carries, a single slow try, since it ended slow at least once, and every other end adopts with no count.
 */
export const adoptLoginAttemptEntry = (value: unknown): LoginAttemptEntry => {

  const record: Record<string, unknown> = isPlainObject(value) ? value : {};
  const { end, slowTries } = record;

  if(end !== "tooSlow") {

    return { end: isLoginAttemptEnd(end) ? end : "unfinished" };
  }

  return { end, slowTries: (Number.isInteger(slowTries) && ((slowTries as number) >= 1)) ? (slowTries as number) : 1 };
};

// Returns true when a value is an end TV_EVERYWHERE_LOGIN_ENDS holds.
const isTvEverywhereLoginEnd = (value: unknown): value is TvEverywhereLoginEnd => (TV_EVERYWHERE_LOGIN_ENDS as readonly unknown[]).includes(value);

// Returns true when a value is text a link entry keeps, a TV provider's id or a PrismCast version: a string that is not empty.
const isEntryText = (value: unknown): value is string => (typeof value === "string") && (value.length > 0);

/* Builds a link entry in exactly the shape the store keeps: a field present only with a value, the retries only above zero, a list holding each id once and
 * present only while it holds one, and no entry at all once no field is left. The verbs and the load build through this one rule, so an entry the verbs write is
 * one the next load keeps, no empty entry or list reaches health.json, and every list it answers is a copy.
 */
export const buildLinkEntry = ({ end, endedAt, endedBy, linkedBy, needsPerson = [], refused = [], retries = 0 }: LinkEntry): Nullable<LinkEntry> => {

  const entry: LinkEntry = { ...((end === undefined) ? {} : { end }), ...((endedAt === undefined) ? {} : { endedAt }), ...((endedBy === undefined) ? {} : { endedBy }),
    ...((linkedBy === undefined) ? {} : { linkedBy }), ...((needsPerson.length === 0) ? {} : { needsPerson: [...new Set(needsPerson)] }),
    ...((refused.length === 0) ? {} : { refused: [...new Set(refused)] }), ...((retries === 0) ? {} : { retries }) };

  return (Object.keys(entry).length === 0) ? null : entry;
};

/* Adopts a persisted link entry at the load boundary, or null when the file holds no plain object there or no field of it reads valid. Each field is kept when it
 * reads valid, an end TV_EVERYWHERE_LOGIN_ENDS holds, a finite instant at or after the epoch, a version or a provider's id that is not empty, a list holding
 * provider ids alone, or a whole number of retries at or above zero, and left out otherwise while the rest stand.
 */
export const adoptLinkEntry = (value: unknown): Nullable<LinkEntry> => {

  if(!isPlainObject(value)) {

    return null;
  }

  const { end, endedAt, endedBy, linkedBy, needsPerson, refused, retries } = value;
  const idsOf = (list: unknown): string[] => (Array.isArray(list) && list.every(isEntryText)) ? list : [];

  return buildLinkEntry({ ...(isTvEverywhereLoginEnd(end) ? { end } : {}), ...((isTimestamp(endedAt) && (endedAt >= 0)) ? { endedAt } : {}),
    ...(isEntryText(endedBy) ? { endedBy } : {}), ...(isEntryText(linkedBy) ? { linkedBy } : {}), needsPerson: idsOf(needsPerson), refused: idsOf(refused),
    ...((Number.isInteger(retries) && ((retries as number) >= 0)) ? { retries: retries as number } : {}) });
};

// Returns true when a value is a result the store keeps: an instant and one of the outcomes.
const isSourceResult = (value: unknown): value is SourceResult => isPlainObject(value) && Number.isFinite(value["at"]) &&
  SOURCE_OUTCOMES.includes(value["outcome"] as SourceOutcome);

// Returns true when a value is a frame rate or a bandwidth a delivery can hold: a finite number above zero.
export const isDeliveryRate = (value: unknown): value is number => Number.isFinite(value) && ((value as number) > 0);

/* Builds a delivery in exactly the shape the store keeps: a rate or a bandwidth above zero, or null, a size the delivered-size test accepts, or null, and no size
 * for a capture, whose size is its learned size. The record verbs and the load build through this one rule, so a delivery the verbs write is one the next
 * load keeps, and a relay that declares a zero bandwidth, as a manifest with no BANDWIDTH attribute reads, records that bandwidth as unknown.
 */
export const buildDelivery = ({ at, bandwidth, frameRate, mode, size }: { readonly at: number; readonly bandwidth: unknown; readonly frameRate: unknown;
  readonly mode: SourceDelivery["mode"]; readonly size: unknown; }): SourceDelivery => ({

  at,
  bandwidth: isDeliveryRate(bandwidth) ? bandwidth : null,
  frameRate: isDeliveryRate(frameRate) ? frameRate : null,
  mode,
  size: ((mode === "native") && isDeliveredSize(size)) ? copySize(size) : null
});

// Adopts a persisted delivery at the load boundary, or null when it names no instant or no mode, which leaves the entry's results standing without it.
const adoptSourceDelivery = (value: unknown): Nullable<SourceDelivery> => {

  if(!isPlainObject(value) || !Number.isFinite(value["at"]) || ((value["mode"] !== "capture") && (value["mode"] !== "native"))) {

    return null;
  }

  return buildDelivery({ at: value["at"] as number, bandwidth: value["bandwidth"], frameRate: value["frameRate"], mode: value["mode"], size: value["size"] });
};

/* Adopts a persisted source entry at the load boundary, in exactly the shape the store writes, or null when nothing of it can stand: a domain that is not a string,
 * a binding that is neither absent nor a string, or neither a result that is well formed and inside the TTL nor a well-formed delivery. health.json is
 * hand-editable, so each result is adopted on its own, a malformed or expired one dropped and the rest kept in their written order, the newest
 * SOURCE_RESULT_HISTORY of them, and a malformed delivery is dropped while the results stand.
 */
export const adoptSourceHealthEntry = (value: unknown, now: number): Nullable<SourceHealthEntry> => {

  if(!isPlainObject(value)) {

    return null;
  }

  const binding = value["binding"];
  const domain = value["domain"];
  const results = value["results"];

  if((typeof domain !== "string") || ((binding !== undefined) && (typeof binding !== "string")) || !Array.isArray(results)) {

    return null;
  }

  const kept = results.filter(isSourceResult).filter(({ at }) => !isHealthExpired(at, now)).map(({ at, outcome }) => ({ at, outcome }))
    .slice(-SOURCE_RESULT_HISTORY);
  const delivery = adoptSourceDelivery(value["delivery"]);

  if((kept.length === 0) && !delivery) {

    return null;
  }

  return { ...((typeof binding === "string") ? { binding } : {}), ...(delivery ? { delivery } : {}), domain, results: kept };
};

// Returns true when an entry stands for a binding and a domain: its own domain, and its own binding or none, the converted entry's case.
export const isCurrentEntry = (entry: SourceHealthEntry, binding: string, domain: string): boolean => (entry.domain === domain) &&
  ((entry.binding === undefined) || (entry.binding === binding));

/* The failures a source's band counts, oldest first: each failed or ended result written after the newest play and younger than BAND_WINDOW_MS. A play clears
 * every failure before it, and an excused result counts against no source, so the band passes it over.
 */
export function readBandFailures(results: readonly SourceResult[], now: number): SourceResult[] {

  return results.slice(results.findLastIndex(({ outcome }) => (outcome === "played")) + 1)
    .filter(({ at, outcome }) => ((outcome === "ended") || (outcome === "failed")) && ((now - at) < BAND_WINDOW_MS));
}

// Returns true when a delivery holds the same facts as another, their instants aside, so a delivery that repeats what it records publishes nothing.
export const sameDelivery = (a: SourceDelivery | undefined, b: SourceDelivery): boolean => (a?.mode === b.mode) && (a.bandwidth === b.bandwidth) &&
  (a.frameRate === b.frameRate) && ((a.size && b.size) ? sameSize(a.size, b.size) : (a.size === b.size));

/* Reads the Chrome version record of a parsed health.json: its version where it is a non-empty string, and its upgrade where the upgrade names a version and a
 * finite instant. Any other value reads as no record, and a malformed upgrade as none beside a readable version, so a hand edit never stops a launch's note.
 */
export const adoptChromeVersion = (value: unknown): Nullable<ChromeVersionRecord> => {

  if(!isPlainObject(value) || !isEntryText(value["version"])) {

    return null;
  }

  const version = value["version"];
  const upgrade = value["upgrade"];

  return (isPlainObject(upgrade) && isEntryText(upgrade["from"]) && isTimestamp(upgrade["at"])) ?
    { upgrade: { at: upgrade["at"], from: upgrade["from"] }, version } : { version };
};
