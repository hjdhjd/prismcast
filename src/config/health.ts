/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.ts: Source health, sign-in state, delivered-size state and Chrome's version persistence for PrismCast.
 */
import type { ChromeVersionRecord, SourceBand } from "./health.shared.ts";
import { DELTA_ELIGIBLE_BINDING_KEYS, SERVICE_ASKS, largerSize, pixelArea, sameSize } from "../types/index.ts";
import { LOG, assertNever, getPackageVersion, isPlainObject, ownEntry, runOutsideStreamContext } from "../utils/index.ts";
import type { Nullable, PixelSize, ResolvedChannel, ServiceAsk, SignIn, SignInSubject } from "../types/index.ts";
import { TimerRegistry, systemClock } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import { EventEmitter } from "node:events";
import type { Migration } from "./persistence.ts";
import { createFileStore } from "./persistence.ts";
import { getHealthFilePath } from "./paths.ts";
import { getSignInForDomain } from "../providers/index.ts";
import { migrateStoredProfileName } from "./sites.ts";
import { tuningOf } from "./channelIdentity.ts";

/* This module tracks these kinds of observed state, each with a lifetime rule of its own:
 *
 * 1. Source health - how each source's recent attempts ended, kept per source key as a short history of results. A result is played, failed (the attempt failed
 *    before a play for the source's own reason), ended (a play ended mid-stream for the source's own reason), or excused: the tune failed on the source in a way
 *    the counting rule reads as no fault of the source - a browser refusal, a stream limit, a capture failure among them - which a channel's health icon reads as
 *    a failed tune and no count of the source's failures reads. An entry holds one excused result at most, a newer one replacing it, so excused failures never
 *    crowd the counted results out. A channel's health is read from its sources: the newest played, failed or excused result among them, the source last tuned.
 *
 *    An entry stands for the binding and the domain its results were recorded under, the binding being the source's URL, channel selector and profile as tuningOf
 *    composes them, the value the demotion memory composes for a recent failure. A result under another binding or domain replaces the entry, and a read under
 *    another reads none and deletes it, so a source the user edits, or whose URL moves to another service, starts afresh.
 *
 *    A source's band, which automatic ranking orders a channel's sources by first, is read from its results under that binding and domain: the failed and ended
 *    results newer than its newest play and younger than BAND_WINDOW_MS, an excused result passed over. None reads healthy, one shaky, and more than one
 *    failing, so a play clears the band at once and a failure lowers it for BAND_WINDOW_MS, across restarts, since the results persist. Each source holds one
 *    lapse one-shot, armed on the store's clock at the next moment its band or its results move with no write, a failure leaving the window or a result reaching
 *    HEALTH_TTL, which drops the source's aged results and publishes its change, so a row ordered by the band repaints when the band lifts.
 *
 *    An entry also remembers how the source's last establishment delivered its picture: relayed natively from the service's own HLS, with the size, frame rate
 *    and bandwidth its manifest declares, or captured, with the frame rate its page delivered over the stream's first minute, a capture's size being its learned
 *    size (3). Each establishment replaces the delivery, a capture keeping the rate an earlier capture measured until its own first minute measures one, and a
 *    delivery stays when the results beside it age out, because how a source delivers does not age the way a tune's outcome does. A delivery that moves what
 *    it records publishes the source's change, because automatic ranking orders the channel table's Sources cell by it.
 *
 *    Downgrade note: an older binary reading a v5 health file finds no channel records, reads every channel as never tuned, and writes the file back without the
 *    per-source results, so the tunes after an upgrade record them again.
 *
 * 2. Sign-in state - a tri-state per sign-in subject: verified (green), needs-sign-in (red), or unknown (no entry). A subject is a sign-in record, whose state is
 *    kept under its id, or a site no record holds, whose state is kept under its registrable domain, and services.ts resolves which one an address belongs to.
 *    Verified is proven by success: one successful tune of a source that is not on a channel website, which plays previews to a viewer who is not signed in, a
 *    validated channel discovery for the record's service, a session renewal that finds the login live, or a reading of a site's own page, or of the page of a
 *    discovery whose channels the provider's validator rejects, that finds it signed in turns the whole subject green. Needs-sign-in is proven by inspection: a
 *    tune that fails, a discovery that returns zero channels, a discovery whose channels the validator rejects, a session renewal that finds no session and an
 *    automatic login that stops on a page asking a person for something besides a login each read the page they landed on while it is still open, and only a
 *    confirmed reading of the provider's login page, of the provider's own site holding no session, or of a rejected discovery's page showing it signed out
 *    where an entry already stands, sets the state - a page-shape reading of what is actually on screen, not the redirect-URL or login-page guessing that a
 *    heuristic-first design would need. A needs-sign-in entry clears on a confirmed login, whose fresh verification overwrites it to verified, or on a person's
 *    own act, the user's dismissal of the service's login alert or the close of a site's login window when the reading of the site's page cannot tell, which
 *    removes it back to unknown, and on nothing else: a non-empty discovery that cannot prove paid access clears it only when its page reads signed in, because
 *    channels coming back without that proof say nothing about the login the entry reports. A needs-sign-in entry raised by a page that asks a person for
 *    something besides a login carries that ask, and one raised by a login page carries no ask key at all, so an entry without one is a login: every reader of
 *    the flag reads an entry as a login whatever it carries, and the login alert's words read the ask. A site's needs-sign-in entry raised at its TV provider
 *    link, by a channel website's failed tune showing that link or by the background check reading a linked site's own answer as unlinked, carries the link's
 *    kind beside it, so a reader tells that wall from the site's own sign-in. The kind has no lifetime of its own: every later mark writes the entry whole,
 *    taking it off or putting it back, and it clears with the flag.
 *
 *    TTL semantics: verified entries expire after HEALTH_TTL because verification is aging evidence - a week-old success no longer proves the session is still valid.
 *    Needs-sign-in entries are exempt from the TTL: the entry describes a standing account condition that only new evidence resolves, so letting it lapse silently
 *    would just hide the problem it exists to surface. Boundedness survives the exemption because entries are keyed by the finite set of sign-in records and sites,
 *    and every needs-sign-in entry is removed on the verified overwrite or the user's dismissal. The TTL reaches a record's state and a site's alike.
 *
 *    Downgrade note: an older binary performing a forward-compatible read of a v2 health file treats every domain entry (including needs-sign-in) as a truthy verified
 *    value and renders it green. The state is advisory and self-heals on the next mark or load, so this is accepted rather than defended against.
 *
 * 3. Delivered sizes - the width and height each of a source's recent healthy streams delivered, learned on one domain. The largest record is the source's
 *    learned size, which the capture-surface resolver fits the capture to. A delivered size is an observation about the source rather than a tune verdict, so the
 *    records live in a map of their own: a source's results age out at the TTL, and the records outlive the TTL. No TTL applies, because the size a site delivers
 *    does not age the way a sign-in does. Boundedness comes from the keys instead: the load drops the records of a source the defined source keys lack, a stream
 *    on a different domain replaces the records it finds, and each entry holds at most DELIVERED_SIZE_HISTORY records. A record or a raise that moves the
 *    learned size publishes the source's change, because a capture's learned size is the size automatic ranking reads for it, and one that leaves the learned
 *    size standing publishes nothing.
 *
 *    Downgrade note: an older binary writing a v3 health file emits only the maps it knows, so the delivered-size records are dropped and the next healthy
 *    streams learn them again.
 *
 * 4. Automatic login attempts - one record per sign-in record, written by recordLoginAttempt so a password is never submitted without a durable trace of the
 *    attempt. A record stands until a confirmed login check lifts it, because only that check proves a login worked, and nothing else reaches it:
 *    the marks replace a sign-in's state whole, the dismissal of a login alert and the prune delete it and the TTL expires it, so the records live in a map of
 *    their own, which none of those touch. The map is keyed by the id of the sign-in record whose account the password goes to, the key that record's state is
 *    kept under, since only a record has an attempt, carries no timestamp, and emits no health event. A record is written at once on the store's queue rather
 *    than at the debounce, so a crash cannot outrun it. Its end says how the attempt ended: unfinished as the record is written, or the stop that took its place
 *    when the attempt could not finish the login, which reaches health.json with the debounce, since the record it ends is already there. Every stop waits for a
 *    confirmed login check as unfinished does.
 *
 *    A too-slow end, written in unfinished's place when the attempt's login page was too slow to load before any password went in, is the one end that leaves
 *    the way open: the next attempt records a plain unfinished record over it, and it carries the slow tries in a row, which no other end holds, so any other
 *    end resets the count. A verified mark lifts a too-slow record with its count, and only a too-slow one, inside the flush and the event the mark already
 *    makes, while a confirmed login check stays the one remover of a record that blocks the next attempt.
 *
 *    Downgrade note: an older binary writing a v6 health file emits only the maps it knows, so its next write drops the map and lifts every record. One that
 *    knows the map but not a stop loads a stopped record as unfinished, so the record still stands, and one that knows the map but not a too-slow end loads such
 *    a record as unfinished, so it stands until a confirmed login check.
 *
 *    Downgrade note, for this section and section 2: an older binary reading a v8 health file finds neither the signIns map nor the sites map, so it loads no sign-in
 *    state and no attempt record, each service reading unknown and no record standing. Its write drops the signIns and sites maps under stamp 8, and the next upgrade,
 *    reading a file stamped 8, runs no schema step and reads neither the domains map nor the loginAttempts map that binary wrote.
 *
 * 5. TV provider link entries - one entry per subject a TV Everywhere login has linked or tried to link through a TV provider the person is logged in to, a channel
 *    website's site or Fox One's sign-in record: the end of its latest TV Everywhere login with the instant it was written and the PrismCast version that wrote it,
 *    the retries made since its retry schedule began, the provider its link last confirmed through, and the providers that refused it or asked for a person. The
 *    entries live in maps of their own beside the state maps, so a mark, a dismissal, the prune and the TTL leave them standing, and no verb on them emits a health
 *    event. A start is written at once on the store's queue, as an attempt record is, and every other change at the debounce. An end stands until a verified mark
 *    of the subject, which lifts it inside its own flush and event, the person's lift, or a retry's lift, which the TV Everywhere login makes once the end's delay
 *    has run out, at once where the end's instant stands ahead of the clock, or when the running version differs from the one that wrote it. The verified mark
 *    and the person's lift reset the schedule, and a retry's lift counts the retry, or restarts the count for a version's retry, and clears the provider notes so
 *    the retry tries every provider again; otherwise a provider note stands until a later note of that provider or a clear takes it. A site's entry stays after
 *    the last channel listing its site is gone, so the map is bounded by the sites ever linked through a TV provider rather than by the sites a channel lists.
 *
 *    Downgrade note: a binary of schema 8 that predates the entry drops it at its next write, so one more TV Everywhere login runs at the next lapse. One that
 *    predates the end's instant, version and retries drops those at its next write, so the next upgrade reads each end it kept as another version's and retries
 *    it at once.
 *
 * 6. Chrome's version - the version the last launch reported, with the last upgrade a launch saw: the version kept before it and when. Chrome upgrades
 *    itself and can change whenever PrismCast starts it, so each launch notes its version here and the record outlives a restart, which is what lets a later
 *    launch know an upgrade happened. No TTL applies, since a version stands until a launch reports another, and a launch reporting the kept version changes
 *    nothing.
 *
 *    Downgrade note: an older binary writing a v9 health file emits only the maps it knows, so it drops the record, and the next upgrade's first launch keeps its
 *    version with no upgrade, as a first launch does.
 *
 * State is persisted to health.json in the data directory with a 2-second debounce to avoid excessive writes during rapid tune attempts. In the file a sign-in
 * record holds one entry under its id in the signIns map, its state, its attempt record and its link entry, and a site one entry under its domain in the sites
 * map, its state and its link entry:
 * the write composes each entry from the maps in memory, which keep each lifetime apart, with only the fields it holds, and the load splits it again. Expired
 * and malformed results and sign-in states are filtered out at load time, and those maps are kept bounded for the life of the process by pruning expired
 * entries at the write chokepoint (writeHealthState) and on snapshot (getHealthSnapshot); the read paths additionally skip or drop the stale state of the single
 * key they touch. Nothing is written after a load that could not read health.json, so a file the process could not read is never replaced by the defaults that
 * load answered.
 */

// Types.

type HealthStatus = "failed" | "success";

/**
 * How one attempt of a source ended, as the source's results keep it: it played, it failed before a play for the source's own reason, it ended a play
 * mid-stream for the source's own reason, or it failed in a way the counting rule excuses.
 */
export type SourceOutcome = "ended" | "excused" | "failed" | "played";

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
 * What an establishment records of its delivery: a capture's mode alone, its size and frame rate learned once its first minute closes, or a relay's mode with
 * the facts its manifest declares.
 */
export type EstablishedDelivery = { readonly mode: "capture" } | (Omit<SourceDelivery, "at" | "mode"> & { readonly mode: "native" });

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

// One result of a source.
interface SourceResult {

  // Unix millisecond timestamp of when the attempt ended, for TTL expiry and for the newest result's read.
  at: number;

  // How the attempt ended.
  outcome: SourceOutcome;
}

// A source's entry: the binding and domain its results and its delivery were recorded under, the results, and the delivery.
interface SourceHealthEntry {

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

interface DeliveredSizeEntry {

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

interface LoginAttemptEntry {

  // How the attempt is recorded as ending. The record reads no time, so it carries no timestamp.
  end: LoginAttemptEnd;

  // The slow tries in a row a too-slow end carries, a positive whole number, written with that end alone.
  slowTries?: number;
}

/**
 * Every stop a TV Everywhere login, the linking of a channel website or Fox One through a TV provider the person is logged in to, can be recorded as ending in, the one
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
 * What a TV Everywhere login notes of a TV provider it tried for a subject: that its link confirmed, that its login page asked for something only a person can complete,
 * or that it refused the link.
 */
export type TvEverywhereLoginNote = "linked" | "needsPerson" | "refused";

/**
 * Why a subject's TV Everywhere login end is lifted for a retry: its delay ran out since the end, or the end's instant stands ahead of the clock, each of which
 * counts the retry, or the PrismCast version that wrote the end differs from the running one, which restarts the count.
 */
export type TvEverywhereLoginRetry = "delay" | "version";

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

// A sign-in record's entry in health.json: its state, its automatic login attempt record and its TV provider link entry, each absent while the record holds none.
interface SignInContainer {

  attempt?: LoginAttemptEntry;
  link?: LinkEntry;
  state?: SignInStateEntry;
}

// A site's entry in health.json: its state and its TV provider link entry, each absent while the site holds none.
interface SiteContainer {

  link?: LinkEntry;
  state?: SignInStateEntry;
}

interface HealthState {

  // The version of Chrome the last launch reported, with the last upgrade a launch saw, or null until a launch has reported one. A version stands until a launch
  // reports another, so no TTL reaches it.
  chrome: Nullable<ChromeVersionRecord>;

  // The delivered-size records, keyed by source key. They carry no timestamp, so no TTL reaches them.
  deliveredSizes: Record<string, DeliveredSizeEntry>;

  // Audit trail of schema migrations applied to this file. Managed by the file store framework's migration runner.
  migrationsApplied: string[];

  // Schema version. Managed by the file store framework's migration runner. Files predating this field are treated as version 1.
  schemaVersion: number;

  // Each sign-in record's entry, keyed by its id. A state carries a status and a timestamp, and a needs-sign-in state the ask of the page that raised it when that
  // page asked for something besides a login; the attempt record carries no timestamp, so no TTL reaches it.
  signIns: Record<string, SignInContainer>;

  // Each site's entry, keyed by its registrable domain, its state on the terms a sign-in record's takes.
  sites: Record<string, SiteContainer>;

  // Each source's entry, keyed by source key.
  sources: Record<string, SourceHealthEntry>;
}

/* The maps a file older than schema 8 holds, which the parser hands through for the schema steps to read: the per-channel record map a file older than schema 5
 * holds, which the schema 5 step converts, and the domain-keyed sign-in states and attempt records, which the schema 8 step files under each subject's entry.
 */
type LegacyHealthState = HealthState & { channels?: Record<string, unknown>; domains?: Record<string, unknown>; loginAttempts?: Record<string, unknown> };

/**
 * Event payload emitted when a source's results or a sign-in subject's state change.
 */
export interface HealthEvent {

  // The channel whose tune the result belongs to, or empty for a change no channel's tune made.
  channelKey: string;

  // The source whose state the change moved: the result it records, its band or results at a lapse, or its delivery or learned size. Absent for a change
  // only a sign-in subject's state took.
  source?: string;

  // What the change recorded: a tune's status for a result, a subject's for a sign-in state change, and absent for a change of a source that records neither, a
  // lapse, a delivery or a learned size.
  status?: HealthStatus | "needsLogin";

  // The sign-in subject whose state the change moved, or null when it moved none.
  subject: Nullable<SignInSubject>;
  timestamp: number;
}

/**
 * Snapshot of current health state for SSE initial payload.
 */
export interface HealthSnapshot {

  // Each sign-in record's state, keyed by its id.
  signIns: Record<string, SignInStateEntry>;

  // Each site's state, keyed by its registrable domain.
  sites: Record<string, SignInStateEntry>;

  // Each source's newest result.
  sources: Record<string, { at: number; outcome: SourceOutcome }>;
}

// Health event emitter. Fires on every sign-in state or source result mutation so SSE clients receive real-time indicator updates.
const healthEmitter = new EventEmitter();

// Each production subscriber holds one listener for the life of the process. We still lift the cap from Node's default of 10 to 100 as headroom for the test
// suite's repeated subscribe/unsubscribe cycles within a shared process, avoiding a spurious MaxListenersExceededWarning.
healthEmitter.setMaxListeners(100);

// Constants.

// Entries older than 7 days are pruned at load time.
const HEALTH_TTL = 7 * 24 * 60 * 60 * 1000;

/* How long a failure holds its source in a lower band. A source still broken fails the one try it gets once its failures leave the window and is held for
 * another window, so it is retried at this pace with no retry interval or doubling of its own, and a source that failed once in a passing outage takes its place
 * again within the window. The window is shorter than HEALTH_TTL, so every result a band reads is one no prune has shed.
 */
const BAND_WINDOW_MS = 2 * 60 * 60 * 1000;

// Debounce interval for writes to health.json.
const FLUSH_DELAY = 2000;

// The registry key the flush debounce is armed under. One key means a second arm inside the window replaces the first rather than adding to it.
const FLUSH_TIMER_KEY = "flush";

/* How many recent healthy streams a source keeps a delivered-size record for. The learned size is the largest of the kept records, so one degraded night cannot
 * lower it, and a site that moves to a lower tier lowers it once that many consecutive streams have delivered the smaller size.
 */
const DELIVERED_SIZE_HISTORY = 3;

// How many recent results a source keeps: enough history for its health to read a pattern of failures rather than a single one, and few enough that a source which
// starts playing again sheds its old failures within a handful of tunes.
const SOURCE_RESULT_HISTORY = 5;

// Every outcome a result can hold, which the load reads a hand-edited result against.
const SOURCE_OUTCOMES: readonly SourceOutcome[] = [ "ended", "excused", "failed", "played" ];

// Returns true if the given timestamp is older than HEALTH_TTL. The instant is the caller's, read once per operation, so a prune or a load compares every entry
// against one reading rather than against a clock that moves underneath the loop.
const isHealthExpired = (timestamp: number, now: number): boolean => (now - timestamp) >= HEALTH_TTL;

/* Returns true when a sign-in state has aged out. Only verified entries expire - verification is aging evidence with a shelf life. Needs-sign-in entries are
 * exempt: they describe a standing account condition that only new evidence (a login followed by success) or the user's dismissal resolves. This predicate
 * is the single expression of that status-aware TTL rule, shared by the load filter, the bulk prune, and the single-key read path. The instant is the caller's,
 * on the same terms as isHealthExpired.
 */
const isSignInStateExpired = (entry: SignInStateEntry, now: number): boolean => (entry.status === "verified") && isHealthExpired(entry.timestamp, now);

/* Copies a sign-in state for a reader, so no caller holds the store's own object. The single-key read and the snapshot share it, and it carries the ask and the
 * TV provider link kind by each key's presence rather than its value, so every reader sees an entry's keys exactly as the store holds them.
 */
const copySignInState = (entry: SignInStateEntry): SignInStateEntry => (("ask" in entry) || ("providerLink" in entry)) ? { ...entry } :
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
const adoptSignInState = (value: unknown): Nullable<SignInStateEntry> => {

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
const isDeliveredSize = (value: unknown): value is PixelSize => isPlainObject(value) && isPixelDimension(value["height"]) && isPixelDimension(value["width"]);

// Copies exactly the width and height of a size, so a wider object a caller hands in - a capture surface carrying its reason - never reaches health.json.
const copySize = ({ height, width }: PixelSize): PixelSize => ({ height, width });

// The largest of a source's records by pixel area, the learned size getLearnedSize returns and the record verbs report. Ties go to the newer record.
const largestSize = (sizes: readonly PixelSize[]): PixelSize => sizes.reduce((largest, size) => (pixelArea(size) >= pixelArea(largest)) ? size : largest);

/* The learned size a write of a source's records on one domain moved the source to: the largest record after the write when no record stood before it or when
 * it differs from the largest before it in width or height, and null when the learned size stands as it was. The record verbs report through this one comparison.
 */
const movedLearnedSize = (before: readonly PixelSize[], after: readonly PixelSize[]): Nullable<PixelSize> => {

  const learned = largestSize(after);

  return ((before.length === 0) || !sameSize(largestSize(before), learned)) ? copySize(learned) : null;
};

/* Adopts a persisted delivered-size entry at the load boundary, returning it in exactly the shape the store writes, or null when it is malformed: a domain that is
 * not a string, or sizes that are not one to DELIVERED_SIZE_HISTORY delivered sizes. health.json is hand-editable, so the load keeps an entry it can trust and
 * drops one it cannot whole, the way it adopts sign-in states rather than passing them through.
 */
const adoptDeliveredSizeEntry = (value: unknown): Nullable<DeliveredSizeEntry> => {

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
const adoptLoginAttemptEntry = (value: unknown): LoginAttemptEntry => {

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
const buildLinkEntry = ({ end, endedAt, endedBy, linkedBy, needsPerson = [], refused = [], retries = 0 }: LinkEntry): Nullable<LinkEntry> => {

  const entry: LinkEntry = { ...((end === undefined) ? {} : { end }), ...((endedAt === undefined) ? {} : { endedAt }), ...((endedBy === undefined) ? {} : { endedBy }),
    ...((linkedBy === undefined) ? {} : { linkedBy }), ...((needsPerson.length === 0) ? {} : { needsPerson: [...new Set(needsPerson)] }),
    ...((refused.length === 0) ? {} : { refused: [...new Set(refused)] }), ...((retries === 0) ? {} : { retries }) };

  return (Object.keys(entry).length === 0) ? null : entry;
};

/* Adopts a persisted link entry at the load boundary, or null when the file holds no plain object there or no field of it reads valid. Each field is kept when it
 * reads valid, an end TV_EVERYWHERE_LOGIN_ENDS holds, a finite instant at or after the epoch, a version or a provider's id that is not empty, a list holding
 * provider ids alone, or a whole number of retries at or above zero, and left out otherwise while the rest stand.
 */
const adoptLinkEntry = (value: unknown): Nullable<LinkEntry> => {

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
const isDeliveryRate = (value: unknown): value is number => Number.isFinite(value) && ((value as number) > 0);

/* Builds a delivery in exactly the shape the store keeps: a rate or a bandwidth above zero, or null, a size the delivered-size test accepts, or null, and no size
 * for a capture, whose size is its learned size. The record verbs and the load build through this one rule, so a delivery the verbs write is one the next
 * load keeps, and a relay that declares a zero bandwidth, as a manifest with no BANDWIDTH attribute reads, records that bandwidth as unknown.
 */
const buildDelivery = ({ at, bandwidth, frameRate, mode, size }: { readonly at: number; readonly bandwidth: unknown; readonly frameRate: unknown;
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
const adoptSourceHealthEntry = (value: unknown, now: number): Nullable<SourceHealthEntry> => {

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
const isCurrentEntry = (entry: SourceHealthEntry, binding: string, domain: string): boolean => (entry.domain === domain) &&
  ((entry.binding === undefined) || (entry.binding === binding));

/* The failures a source's band counts, oldest first: each failed or ended result written after the newest play and younger than BAND_WINDOW_MS. A play clears
 * every failure before it, and an excused result counts against no source, so the band passes it over.
 */
function readBandFailures(results: readonly SourceResult[], now: number): SourceResult[] {

  return results.slice(results.findLastIndex(({ outcome }) => (outcome === "played")) + 1)
    .filter(({ at, outcome }) => ((outcome === "ended") || (outcome === "failed")) && ((now - at) < BAND_WINDOW_MS));
}

// Returns true when a delivery holds the same facts as another, their instants aside, so a delivery that repeats what it records publishes nothing.
const sameDelivery = (a: SourceDelivery | undefined, b: SourceDelivery): boolean => (a?.mode === b.mode) && (a.bandwidth === b.bandwidth) &&
  (a.frameRate === b.frameRate) && ((a.size && b.size) ? sameSize(a.size, b.size) : (a.size === b.size));

// In-memory state.

/* The maps below are the store, and loadHealthState is what establishes it: the maps are hydrated there, and the clock and the registry under them are set
 * there too, so one call decides where every stamp, every expiry test, and the flush debounce take their time from.
 *
 * Each source's entry, keyed by source key. Every write replaces an entry with a new object rather than changing the one it finds, so a write already copying the
 * map never reads an entry in the middle of a change.
 */
const sourceHealth = new Map<string, SourceHealthEntry>();

// Each sign-in record's state, keyed by its id. The unknown state is the absence of an entry; verified and needs-sign-in are entry-valued per SignInStateEntry.
const signInStates = new Map<string, SignInStateEntry>();

// Each site's state, keyed by its registrable domain, on the terms a sign-in record's state takes.
const siteStates = new Map<string, SignInStateEntry>();

/* The delivered-size records, keyed by source key, so each source of a channel keeps its own: a fallback that plays records under its own key and leaves every
 * other source's records standing. A record made on another domain replaces the source's entry, and a read on another domain deletes it, so only the source's
 * own reads move its records.
 */
const deliveredSizes = new Map<string, DeliveredSizeEntry>();

// The automatic login attempt records, keyed by sign-in record id. A record stands until a confirmed login check lifts it, whatever happens to the record's state.
const loginAttempts = new Map<string, LoginAttemptEntry>();

// The state map a subject's state is kept in, and its key there: a sign-in record's by its id, a site's by its domain.
const statesOf = (subject: SignInSubject): readonly [Map<string, SignInStateEntry>, string] => (subject.kind === "signIn") ? [ signInStates, subject.id ] :
  [ siteStates, subject.domain ];

/* The TV provider link entries, each sign-in record's keyed by its id and each site's by its registrable domain, beside the state maps and apart from them, so
 * a mark, a dismissal, the prune and the TTL, which replace or remove a state, leave an entry standing. An entry holds at least one field.
 */
const signInLinks = new Map<string, LinkEntry>();
const siteLinks = new Map<string, LinkEntry>();

// The link map a subject's entry is kept in, and its key there, on the terms statesOf reads a subject's state.
const linksOf = (subject: SignInSubject): readonly [Map<string, LinkEntry>, string] => (subject.kind === "signIn") ? [ signInLinks, subject.id ] :
  [ siteLinks, subject.domain ];

// The version of Chrome the last launch reported, with the last upgrade a launch saw, or null until a launch has reported one. A launch's note replaces it whole.
let chromeVersion: Nullable<ChromeVersionRecord> = null;

/* Each source's lapse one-shot, keyed by source key, armed at the next moment the source's band or results move with no write. A write arms its source's again,
 * the removal of a source's entry disposes it, and a load disposes every one before it reads.
 */
const sourceLapses = new Map<string, Disposable>();

/* The order results were written in this process, which the newest result's read takes where results carry one instant: a time limit's cut settles every
 * attempt it cut at one instant, and the attempt it cut last is the one its channel last tuned. The order lives in memory alone, so a result the load reads holds
 * none and orders by its instant, ahead of any result written since at that instant.
 */
const writeOrder = new WeakMap<SourceResult, number>();

// How many results this process has written, the next result's place in the write order.
let resultWrites = 0;

// The clock every stamp and every expiry test in this module reads. loadHealthState sets it, so a test's load puts the whole store on its own clock.
let healthClock: Clock = systemClock;

// The registry the flush debounce lives on. The library's default clock is the system clock, so the registry that exists before any load arms platform timers,
// which is what a mark made before the load needs; loadHealthState replaces it with one built on the caller's clock.
let healthTimers = new TimerRegistry();

/* Whether the latest load read health.json cleanly. The maps describe health.json only once a load has read it cleanly: every map starts empty, and after a read that
 * failed or found no usable copy of the file they hold defaults, so the first write once the file came back would replace it with them. writeHealthState consults
 * this, so neither a shutdown signal arriving before the load completes nor any write after a load that could not read the file puts those maps over health.json.
 */
let healthStateLoaded = false;

/* The change version and the persisted version, which let an immediate write skip when nothing changed since the last write landed, and tell recordLoginAttempt
 * whether a landed write copied the maps at or after its record. The change version counts the changes the maps have taken: every arm of the debounce bumps it,
 * every result, delivery, sign-in state change, delivered-size record, lift or end of an attempt record, and change of Chrome's version arms one, an attempt
 * record, written at once rather than armed, bumps it as an arm does, and the load bumps it too, because the load re-derives the file in memory. The prune and
 * the read-path deletions arm nothing, so they reach disk with the next write, each deleting an entry the next load or read deletes again. The persisted
 * version is the change version the last landed write read as it copied the maps, and null until a write has landed, so an immediate write made before any has
 * landed reaches the load gate rather than skipping on a comparison. A failed write never advances it, so the versions stay apart and the next immediate write
 * retries the write.
 */
let healthVersion = 0;
let persistedVersion: Nullable<number> = null;

/* The latest write, debounced or immediate, settled to whether it wrote. Every write replaces it, and the store's serialization queue runs writes in the order
 * they were made, so awaiting the latest write awaits every earlier one. It never rejects, because each write path logs its own failure and settles to false.
 */
let pendingWrite: Promise<boolean> = Promise.resolve(false);

// Returns true when a result is newer than another: the later instant, and at one instant the later write.
const isNewerResult = (result: SourceResult, than: SourceResult): boolean => (result.at > than.at) ||
  ((result.at === than.at) && ((writeOrder.get(result) ?? 0) > (writeOrder.get(than) ?? 0)));

/* Drops every expired result and sign-in state so the maps stay bounded for the life of the process. Without this they would only ever grow - read paths only
 * skip or delete the stale state of the single key they touch, never the untouched remainder, so a source tuned once and never revisited would linger forever. We
 * run this at the single write chokepoint (writeHealthState) so the on-disk record never carries stale entries, and again from getHealthSnapshot so a long-lived
 * process that stops mutating still sheds its expired state. A source left with no result and no delivery drops whole, and one holding a delivery keeps it. The
 * delivered-size map and the login attempt map carry no timestamp, and a link entry's instant times its end's retry rather than its age, so the prune leaves
 * them and the link maps alone: the delivered sizes are bounded by their keys instead, a login attempt record stands until a confirmed login check lifts it, and
 * a link entry stands until its own verbs or a verified mark change it. A record's state and a site's age alike, so the prune walks each state map.
 */
const pruneExpiredEntries = (): void => {

  const now = healthClock.now();

  for(const [ key, entry ] of sourceHealth) {

    shedAgedResults(key, entry, now);
  }

  for(const states of [ signInStates, siteStates ]) {

    for(const [ key, entry ] of states) {

      if(isSignInStateExpired(entry, now)) {

        states.delete(key);
      }
    }
  }
};

// Persistence.

/* Current schema version for health.json.
 *
 * Version history:
 *   1 - Original. The domains map's sign-in states are bare Unix millisecond timestamps; the presence of a non-expired value means verified.
 *   2 - Status-bearing sign-in states. Each value of the domains map becomes { status, timestamp } so a domain can carry the needs-sign-in state alongside
 *       verified.
 *   3 - Delivered-size records. A top-level deliveredSizes map holds the sizes each source's recent healthy streams delivered, beside channels and domains.
 *   4 - Source-naming channel records. Each channel record names the source its tune reached and the channel's first source when that tune began.
 *   5 - Per-source results. A top-level sources map holds each source's recent results under the binding and domain they were recorded under, in place of the
 *       per-channel records, each of which becomes a result of the source it names.
 *   6 - Automatic login attempt records. A top-level loginAttempts map holds a record per domain for each automatic login attempt a confirmed login check has
 *       not yet followed.
 *   7 - Current builtin profile names. The profile each source's binding names takes the name migrateStoredProfileName gives it, so the source keeps its results
 *       and delivery under the binding its channel composes under the current names.
 *   8 - Sign-in state by subject. A top-level signIns map holds one entry per sign-in record, by its id, with its state and its attempt record, and a top-level
 *       sites map one entry per site, by its domain, with its state, in place of the domains and loginAttempts maps.
 *   9 - Chrome's version. A top-level chrome record holds the version the last launch reported and the last upgrade a launch saw.
 */
const CURRENT_HEALTH_SCHEMA_VERSION = 9;

/**
 * Reads a v4 channel record as the result it becomes on the source it names, or null when the record cannot say where or when its tune ended: a source, domain or
 * status that is not a string, or a timestamp that is not a number.
 * @param record - The persisted channel record.
 * @returns The source, its domain, and the result, or null.
 */
function readLegacyRecord(record: unknown): Nullable<{ domain: string; result: SourceResult; source: string }> {

  if(!isPlainObject(record)) {

    return null;
  }

  const { domain, source, status, timestamp } = record;

  if((typeof domain !== "string") || (typeof source !== "string") || (typeof status !== "string") || !Number.isFinite(timestamp)) {

    return null;
  }

  return { domain, result: { at: timestamp as number, outcome: (status === "success") ? "played" : "failed" }, source };
}

/**
 * Files one value of a v7 map into a subject's entry in signIns or sites, for the schema 8 step: the value as read, under the field's name, unless the entry already
 * holds that field, which wins. A value standing where an entry belongs that is no entry is read as an empty one, as the load reads it.
 * @param entries - The persisted map the subject's entry is kept in.
 * @param key - The subject's key there, a sign-in record's id or a site's domain.
 * @param field - The entry's field the value fills.
 * @param value - The value as the v7 map holds it.
 */
function fileLegacyField(entries: Record<string, unknown>, key: string, field: "attempt" | "state", value: unknown): void {

  const held = ownEntry(entries, key);
  const entry = isPlainObject(held) ? held : {};

  if(entry[field] === undefined) {

    entry[field] = value;

    // A plain assignment to the key __proto__ would set the map's prototype rather than file an entry, so the entry is defined as an own property, as a parse holds one.
    Object.defineProperty(entries, key, { configurable: true, enumerable: true, value: entry, writable: true });
  }
}

/* Declarative schema migrations. The file store framework runs these in order from the file's stored schemaVersion up to CURRENT_HEALTH_SCHEMA_VERSION, stamping the
 * new version and recording the description in migrationsApplied after each application. Apply functions mutate the data in place.
 */
const healthMigrations: Record<number, Migration<HealthState>> = {

  2: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: v1 files store bare-number timestamps that the parser passes through unmodified so this migration can transform them,
       * and the converter reads every value as unknown. The converted map is built afresh: values already in the entry shape pass through the converter as
       * copies, so the migration is safe to run more than once over partially-converted content, and a value the converter cannot adopt is left out of it.
       */
      const legacy = data as LegacyHealthState;
      const domains: Record<string, SignInStateEntry> = {};

      for(const [ domain, value ] of Object.entries(legacy.domains ?? {})) {

        const entry = adoptSignInState(value);

        if(entry) {

          domains[domain] = entry;
        }
      }

      legacy.domains = domains;
    },
    description: "Convert bare-number sign-in state timestamps to status-bearing entries"
  },

  3: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v2 file predates the map. The parser defaults it too, so over a parsed file this step's lasting effect is the version
       * stamp and the audit-trail entry, and the assignment states the shape the step adds beside the step that adds it.
       */
      (data as Partial<HealthState>).deliveredSizes ??= {};
    },
    description: "Add the delivered-size records map"
  },

  4: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v3 record names only its domain. A record that names no source cannot say where its tune played, so the step drops it
       * and the channel reads as never tuned until its next tune records one.
       */
      const legacy = data as LegacyHealthState;
      const named = Object.entries(legacy.channels ?? {}).filter(([ , entry ]) => isPlainObject(entry) && (typeof entry["source"] === "string"));

      legacy.channels = Object.fromEntries(named);
    },
    description: "Drop channel records that name no source"
  },

  5: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v4 file keys a record by channel, each naming the source its tune reached. Each record becomes one result on the source it
       * names, played for a success and failed otherwise, at its timestamp. Records naming one source merge in time order under the newest record's domain, cut to
       * the newest SOURCE_RESULT_HISTORY, so no evidence is lost on upgrade. A converted entry names no binding until its next write, which stamps the one it
       * tunes under.
       */
      const legacy = data as LegacyHealthState;
      const records = Object.values(legacy.channels ?? {}).flatMap((record) => readLegacyRecord(record) ?? []);
      const sources: Record<string, SourceHealthEntry> = {};

      for(const { domain, result, source } of records.toSorted((left, right) => left.result.at - right.result.at)) {

        sources[source] = { domain, results: [ ...(sources[source]?.results ?? []), result ].slice(-SOURCE_RESULT_HISTORY) };
      }

      delete legacy.channels;
      data.sources = sources;
    },
    description: "Keep each channel record as a result of the source it names"
  },

  6: {

    apply: (data: HealthState): void => {

      // Cast to the pre-migration shape: a v5 file predates the map, and the schema 8 step files what the map holds under each sign-in's entry and removes it,
      // so over any file this step's lasting effect is the version stamp and the audit-trail entry.
      (data as LegacyHealthState).loginAttempts ??= {};
    },
    description: "Add the automatic login attempt map"
  },

  7: {

    apply: (data: HealthState): void => {

      /* A binding is tuningOf's JSON array of the binding fields in DELTA_ELIGIBLE_BINDING_KEYS order, so the profile is found at that field's place in an array of
       * that length, and the array is written back with JSON.stringify, which composes the bytes tuningOf composes. The values are read as unknown, because the load
       * adopts each entry after the steps run, and a binding that does not parse as that array stays as it is.
       */
      const profileIndex = DELTA_ELIGIBLE_BINDING_KEYS.indexOf("profile");

      for(const entry of Object.values(data.sources) as unknown[]) {

        if(!isPlainObject(entry) || (typeof entry["binding"] !== "string")) {

          continue;
        }

        let fields: unknown = null;

        try {

          fields = JSON.parse(entry["binding"]);
        } catch {

          // A binding that does not parse stays as it is, and the check below passes over it.
        }

        if(!Array.isArray(fields) || (fields.length !== DELTA_ELIGIBLE_BINDING_KEYS.length)) {

          continue;
        }

        const profile: unknown = fields[profileIndex];

        if(typeof profile === "string") {

          fields[profileIndex] = migrateStoredProfileName(profile);
          entry["binding"] = JSON.stringify(fields);
        }
      }
    },
    description: "Rename the profile each source binding names to the current builtin name"
  },

  8: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v7 file keeps each sign-in state under the domain its mark was filed on, and each attempt record under its sign-in
       * record's domain. A domain a sign-in record holds files its state and its attempt record under that record's id, and any other domain files its state
       * under the site of the domain as stored and drops its attempt record, since only a record has one. The values pass through as read, for the load to adopt
       * each as it adopts every stored value, and only a field the legacy maps hold is written. A field a subject's entry already holds wins, field by field, and
       * the legacy maps go, so the step is the one reader of them and a second run over its own output changes nothing.
       */
      const legacy = data as LegacyHealthState;

      for(const [ domain, state ] of Object.entries(legacy.domains ?? {})) {

        const signIn = getSignInForDomain(domain);

        fileLegacyField(signIn ? data.signIns : data.sites, signIn?.id ?? domain, "state", state);
      }

      for(const [ domain, attempt ] of Object.entries(legacy.loginAttempts ?? {})) {

        const signIn = getSignInForDomain(domain);

        if(signIn) {

          fileLegacyField(data.signIns, signIn.id, "attempt", attempt);
        }
      }

      delete legacy.domains;
      delete legacy.loginAttempts;
    },
    description: "File sign-in state by sign-in record and site, and automatic login attempt records by sign-in record"
  },

  9: {

    apply: (data: HealthState): void => {

      /* Cast to the pre-migration shape: a v8 file predates the record. The parser defaults it too, so over a parsed file this step's lasting effect is the
       * version stamp and the audit-trail entry, and the assignment states the shape the step adds beside the step that adds it.
       */
      (data as Partial<HealthState>).chrome ??= null;
    },
    description: "Add the Chrome version record"
  }
};

/* Reads one top-level map of a parsed health.json, answering an empty map when the file holds anything but a plain object there, so the migrations and the load
 * walk a map whatever a hand edit or a damaged file left in its place. The values pass through as read, because the migrations and the load adopt each one.
 */
const mapOrEmpty = <T>(value: Record<string, T> | undefined): Record<string, T> => isPlainObject(value) ? value : {};

/* Reads the Chrome version record of a parsed health.json: its version where it is a non-empty string, and its upgrade where the upgrade names a version and a
 * finite instant. Any other value reads as no record, and a malformed upgrade as none beside a readable version, so a hand edit never stops a launch's note.
 */
const adoptChromeVersion = (value: unknown): Nullable<ChromeVersionRecord> => {

  if(!isPlainObject(value) || !isEntryText(value["version"])) {

    return null;
  }

  const version = value["version"];
  const upgrade = value["upgrade"];

  return (isPlainObject(upgrade) && isEntryText(upgrade["from"]) && isTimestamp(upgrade["at"])) ?
    { upgrade: { at: upgrade["at"], from: upgrade["from"] }, version } : { version };
};

/* Transactional store for health.json. The parser tolerates the absence of any top-level data field so older files (and partial writes from prior versions
 * predating those keys) load cleanly, and reads a map that is not a plain object as an empty one and a Chrome version record it cannot read as none, so no
 * migration or load step throws on it. Legacy bare-number sign-in states pass through the parser unmodified - the framework runs migrations after parse, so the
 * v1 to v2 migration is what transforms them - and so do a file's legacy maps, which the schema steps read. The beforeWrite hook emits framework metadata
 * alongside the data; data fields are emitted unconditionally since the runtime always populates them on every flush, and a legacy map is never emitted.
 */
const healthStore = createFileStore<HealthState>({

  beforeWrite: (data: HealthState): unknown => {

    const output: Record<string, unknown> = { chrome: data.chrome, deliveredSizes: data.deliveredSizes, schemaVersion: data.schemaVersion, signIns: data.signIns,
      sites: data.sites, sources: data.sources };

    if(data.migrationsApplied.length > 0) {

      output["migrationsApplied"] = data.migrationsApplied;
    }

    return output;
  },
  currentSchemaVersion: CURRENT_HEALTH_SCHEMA_VERSION,
  defaultValue: (): HealthState => ({ chrome: null, deliveredSizes: {}, migrationsApplied: [], schemaVersion: CURRENT_HEALTH_SCHEMA_VERSION, signIns: {},
    sites: {}, sources: {} }),
  getSchemaVersion: (data: HealthState): number => data.schemaVersion,
  label: "health state",
  migrations: healthMigrations,
  parse: (raw: string): HealthState => {

    const parsed = JSON.parse(raw) as Partial<LegacyHealthState>;

    let schemaVersion = 1;

    if((typeof parsed.schemaVersion === "number") && Number.isFinite(parsed.schemaVersion) && (parsed.schemaVersion >= 1)) {

      schemaVersion = Math.floor(parsed.schemaVersion);
    }

    const migrationsApplied: string[] = [];

    if(Array.isArray(parsed.migrationsApplied)) {

      for(const entry of parsed.migrationsApplied) {

        if(typeof entry === "string") {

          migrationsApplied.push(entry);
        }
      }
    }

    const state: LegacyHealthState = {

      chrome: adoptChromeVersion(parsed.chrome),
      deliveredSizes: mapOrEmpty(parsed.deliveredSizes),
      migrationsApplied,
      schemaVersion,
      signIns: mapOrEmpty(parsed.signIns),
      sites: mapOrEmpty(parsed.sites),
      sources: mapOrEmpty(parsed.sources)
    };

    /* A file older than schema 5 keys its records by channel, and one older than schema 8 keys its sign-in states and attempt records by domain, v1's states as
     * bare numbers. The schema steps read those maps and convert them, so each is handed through as read for them alone.
     */
    for(const legacyMap of [ "channels", "domains", "loginAttempts" ] as const) {

      const value = parsed[legacyMap];

      if(isPlainObject(value)) {

        state[legacyMap] = value;
      }
    }

    return state;
  },
  path: getHealthFilePath,
  recordMigration: (data: HealthState, description: string): void => {

    data.migrationsApplied.push(description);
  },
  setSchemaVersion: (data: HealthState, version: number): void => { data.schemaVersion = version; }
});

/**
 * Loads the health state from health.json into memory. Expired and malformed results and sign-in states are dropped during loading, and so are the entries
 * and the delivered-size records of every source the defined source keys lack. Called once at startup from app.ts. Loading is also what arms persistence -
 * writeHealthState serializes the in-memory maps only once this function has read health.json cleanly. A load whose read failed or found no usable copy of the
 * file leaves the maps empty and persistence off until a load reads the file cleanly, which in production is the next start, and warns of that once.
 * @param definedSourceKeys - A caller passes every source key the defined channels list, disabled channels and their service variants included, to evict the
 *   entries and the delivered-size records of removed channels and sources at load, and an explicit null to keep every entry. The parameter takes no default, so
 *   a caller that omits the sweep is a type error.
 * @param clock - The clock every stamp and expiry test reads and the flush debounce arms on; defaults to the system clock.
 */
export async function loadHealthState(definedSourceKeys: Nullable<ReadonlySet<string>>, clock: Clock = systemClock): Promise<void> {

  /* A load is the store's one establishment, so it retires whatever debounce the previous registry held and every lapse one-shot, and puts the store on the
   * caller's clock. A flush armed before the load would otherwise fire afterwards and rewrite the state the load just read, and a lapse would fire on the clock
   * the store left.
   */
  healthTimers.dispose();
  disposeSourceLapses();
  healthClock = clock;
  healthTimers = new TimerRegistry({ clock });

  const result = await healthStore.read();
  const now = clock.now();

  // A source the defined keys lack takes its entry and its records with it, which is the eviction its deletion, or its channel's, earns.
  const isDefined = (key: string): boolean => (definedSourceKeys === null) || definedSourceKeys.has(key);

  // A stored state is adopted at the load boundary, a value the adopter cannot read and a verified state past the TTL left out.
  const adoptState = (states: Map<string, SignInStateEntry>, key: string, value: unknown): void => {

    const state = adoptSignInState(value);

    if(state && !isSignInStateExpired(state, now)) {

      states.set(key, state);
    }
  };

  // A stored link entry is adopted where the file holds one, a value the adopter cannot read left out.
  const adoptLink = (links: Map<string, LinkEntry>, key: string, value: unknown): void => {

    const link = adoptLinkEntry(value);

    if(link) {

      links.set(key, link);
    }
  };

  // A write made while the file was read armed a lapse for the entry it wrote, so the lapses go with the entries the load replaces.
  disposeSourceLapses();
  sourceHealth.clear();
  deliveredSizes.clear();
  signInStates.clear();
  siteStates.clear();
  loginAttempts.clear();
  signInLinks.clear();
  siteLinks.clear();
  chromeVersion = null;

  /* A read that failed, or found no usable copy of the file, leaves the maps empty and the write chokepoint shut, for the reason healthStateLoaded states. A mark
   * made from here on lives in memory alone, and the file is left as it is for a person, after the store's own line about the read. A later load that reads the
   * file cleanly opens the chokepoint again.
   */
  healthStateLoaded = !result.parseError && !result.readError;

  if(!healthStateLoaded) {

    LOG.warn("The health state could not be read, so changes to it stay in memory until PrismCast restarts and health.json is left as it is.");

    return;
  }

  chromeVersion = result.data.chrome;

  for(const [ key, value ] of Object.entries(result.data.sources)) {

    const entry = isDefined(key) ? adoptSourceHealthEntry(value, now) : null;

    if(entry) {

      sourceHealth.set(key, entry);
    }
  }

  /* Each sign-in record's entry splits into its state, its attempt record and its link entry, and each site's into its state and its link entry. The attempt
   * record is adopted only where the entry holds one, because the adopter reads any value, an absent one included, as a standing record, and a sign-in holding a
   * state alone would otherwise load a record that holds back every automatic login on it until a login check lifts it. Every record an entry holds is kept,
   * whatever it holds, because a standing record's presence is what stops another attempt on its sign-in, and a too-slow one carries its count.
   */
  for(const [ id, value ] of Object.entries(result.data.signIns)) {

    const entry: SignInContainer = isPlainObject(value) ? value : {};

    adoptState(signInStates, id, entry.state);
    adoptLink(signInLinks, id, entry.link);

    if(entry.attempt !== undefined) {

      loginAttempts.set(id, adoptLoginAttemptEntry(entry.attempt));
    }
  }

  for(const [ domain, value ] of Object.entries(result.data.sites)) {

    const entry: SiteContainer = isPlainObject(value) ? value : {};

    adoptState(siteStates, domain, entry.state);
    adoptLink(siteLinks, domain, entry.link);
  }

  for(const [ key, value ] of Object.entries(result.data.deliveredSizes)) {

    const entry = isDefined(key) ? adoptDeliveredSizeEntry(value) : null;

    if(entry) {

      deliveredSizes.set(key, entry);
    }
  }

  // Each source the load kept holds its lapse from here, on the caller's clock, so a band read from the persisted results lifts on time across a restart.
  for(const key of sourceHealth.keys()) {

    armSourceLapse(key);
  }

  /* The maps hold what health.json describes from here on, in the form the load derives, with expired, malformed and removed-channel entries dropped and any
   * migration applied, so the load counts as a change and the first flush after it writes that form.
   */
  healthVersion++;

  const sourceCount = sourceHealth.size;
  const stateCount = signInStates.size + siteStates.size;

  if((sourceCount > 0) || (stateCount > 0)) {

    LOG.info("Loaded health state for %d sources and %d sign-in states.", sourceCount, stateCount);
  }
}

/* Composes health.json's signIns map from the state map, the attempt map and the link map: each sign-in record holding a state, an attempt record or a link entry
 * takes one entry with the fields it holds, so no entry stands empty and no field is written without a value.
 */
function composeSignInEntries(): Record<string, SignInContainer> {

  const entries = new Map<string, SignInContainer>(Array.from(signInStates, ([ id, state ]) => [ id, { state } ]));

  for(const [ id, attempt ] of loginAttempts) {

    entries.set(id, { ...entries.get(id), attempt });
  }

  for(const [ id, link ] of signInLinks) {

    entries.set(id, { ...entries.get(id), link });
  }

  return Object.fromEntries(entries);
}

/* Composes health.json's sites map from the state map and the link map on the terms composeSignInEntries takes: each site holding a state or a link entry takes
 * one entry with the fields it holds, so a site holding a link entry and no state is written as its link alone.
 */
function composeSiteEntries(): Record<string, SiteContainer> {

  const entries = new Map<string, SiteContainer>(Array.from(siteStates, ([ domain, state ]) => [ domain, { state } ]));

  for(const [ domain, link ] of siteLinks) {

    entries.set(domain, { ...entries.get(domain), link });
  }

  return Object.fromEntries(entries);
}

/**
 * Writes the current in-memory health maps to health.json via the transactional file store. Health writes always emit the full state - there is no per-key delta
 * semantic. Shared by the debounced flushHealthState (on the timer) and writeHealthStateNow, the immediate write that flushHealthStateNow (on shutdown) and
 * recordLoginAttempt go through, so every write has one definition. The write is gated on a clean load, so neither path can persist the empty startup
 * state, or the defaults a load that could not read the file left, over the file. A landed write records the change version its mutate callback read as the
 * persisted version, which writeHealthStateNow compares to tell whether anything changed since, and which recordLoginAttempt reads for its answer.
 * @returns A promise that resolves to true once the store has committed the write, and to false when the load gate skipped it, before a load or after one that
 *   could not read the file.
 */
async function writeHealthState(): Promise<boolean> {

  /* Until a load has read health.json cleanly, the in-memory maps are empty or defaults rather than authoritative, and serializing them would replace the file with
   * nothing. A shutdown signal arriving between the signal handlers being installed and the load completing takes exactly that path, and so does every write
   * after a load whose read failed or found no usable copy of the file. The skip is silent: before the load there is genuinely nothing to persist yet, and after a
   * failed read the load has already warned once. The gate governs this function's serialization of the in-memory maps and nothing else - the file store
   * framework's schema-migration persist is a separate, disk-derived write that must proceed regardless of whether this module has loaded.
   */
  if(!healthStateLoaded) {

    return false;
  }

  // Shed expired entries before serializing so the on-disk record never carries stale state and the in-memory maps stay bounded across the process lifetime. This is
  // the periodic chokepoint - every write of a result or a sign-in state schedules a flush through here, so pruning at this point keeps both memory and disk free
  // of expired entries.
  pruneExpiredEntries();

  /* The callback reads the change version in the same synchronous stretch that copies the maps, so the version this write records is exactly the state it
   * wrote. A change made after the copy bumps the change version past it, which leaves that change to a later write.
   */
  let writtenVersion = healthVersion;

  await healthStore.mutate((state) => {

    writtenVersion = healthVersion;
    state.chrome = chromeVersion;
    state.deliveredSizes = Object.fromEntries(deliveredSizes);
    state.signIns = composeSignInEntries();
    state.sites = composeSiteEntries();
    state.sources = Object.fromEntries(sourceHealth);
  });

  persistedVersion = writtenVersion;

  return true;
}

/**
 * Arms the debounced write of the in-memory health state to health.json. Debounced - multiple calls within FLUSH_DELAY are coalesced into a single write, and the
 * registry's replace-on-register rule under one key is the debounce itself: a second arm inside the window retires the first. Every result, delivery, sign-in
 * state change, delivered-size record, lift or end of an attempt record, and change of Chrome's version arms through here, so the arm is where each of them
 * bumps the change version; the prune and the read-path deletions arm nothing and reach disk with the next write. The write the timer starts becomes the
 * module's pending write, which every immediate write awaits, and the store's serialization queue runs it behind any write still in flight.
 */
function flushHealthState(): void {

  healthVersion++;

  healthTimers.setTimeout(FLUSH_TIMER_KEY, () => {

    pendingWrite = writeHealthState().catch((error: unknown): boolean => {

      LOG.warn("Failed to write health state: %s.", (error instanceof Error) ? error.message : String(error));

      return false;
    });
  }, FLUSH_DELAY);
}

/**
 * Writes the health state at once rather than at the debounce, and answers whether it wrote. It retires the armed debounce first, since this write carries whatever
 * that one would have, then awaits the module's pending write, so a write already under way lands before the comparison, and then writes only when the change
 * version is newer than the version the last landed write recorded. The write becomes the module's pending write, which never rejects: a store failure is handed
 * to the caller's report, so each caller logs it in its own line, and settles to false, so the next write that awaits this one carries on.
 * @param reportFailure - Logs the write's failure in the caller's own words, given the failure's message.
 * @returns A promise that resolves to true when this call wrote the state, and to false when nothing changed since the last landed write, when the load gate
 *   skipped the write, before a load or after one that could not read the file, or when the write failed.
 */
async function writeHealthStateNow(reportFailure: (message: string) => void): Promise<boolean> {

  healthTimers.clear(FLUSH_TIMER_KEY);

  await pendingWrite;

  if(persistedVersion === healthVersion) {

    return false;
  }

  pendingWrite = writeHealthState().catch((error: unknown): boolean => {

    reportFailure((error instanceof Error) ? error.message : String(error));

    return false;
  });

  return pendingWrite;
}

/**
 * Flushes the health state to disk on shutdown, cancelling any pending debounced write, and answers whether it wrote. It writes through writeHealthStateNow, so a
 * debounced write already under way lands before the comparison, and only a change newer than the last landed write is written. An exit that follows a debounced
 * write by moments rewrites nothing, while a change made inside the FLUSH_DELAY window, or one a failed write left unpersisted, is written before the process
 * exits.
 * @returns A promise that resolves to true when this flush wrote the state, and to false when nothing changed since the last landed write, when the load gate
 * skipped the write, before a load or after one that could not read the file, or when the write failed.
 */
export async function flushHealthStateNow(): Promise<boolean> {

  // Best-effort write: a store failure during shutdown is logged and settles to false rather than rejecting, so the exit carries on, and so does the next flush,
  // which awaits this write as the pending one. This mirrors the debounced path's catch above - each write path logs and continues on error rather than throwing.
  return writeHealthStateNow((message) => {

    LOG.warn("Failed to write health state during shutdown: %s.", message);
  });
}

// Write chokepoints. Every result flows through appendSourceResult, every write of a source's entry through writeSourceEntry and every removal through
// dropSourceEntry, and every sign-in state transition through one of the private mutators below (verified, removal) or the inline needs-sign-in write in
// markSignInNeedsLogin, so the entry shape and the flush-plus-emit sequence for each transition are written once.

/* Publishes a change of a source that records no result and moves no sign-in state - a lapse, a delivery or a learned size - which the health bridge turns into
 * a patch of the source's channel, because each moves what automatic ranking reads of the source.
 */
function publishSourceChange(sourceKey: string): void {

  healthEmitter.emit("healthChanged", { channelKey: "", source: sourceKey, subject: null, timestamp: healthClock.now() } satisfies HealthEvent);
}

// Disposes every source's lapse one-shot, as a load does when it replaces the entries they watch.
function disposeSourceLapses(): void {

  for(const lapse of sourceLapses.values()) {

    lapse[Symbol.dispose]();
  }

  sourceLapses.clear();
}

// Removes a source's entry and disposes its lapse one-shot, the one removal every path that drops an entry takes, so no lapse outlives the entry it watches.
function dropSourceEntry(sourceKey: string): void {

  sourceHealth.delete(sourceKey);
  sourceLapses.get(sourceKey)?.[Symbol.dispose]();
  sourceLapses.delete(sourceKey);
}

/* Drops a source's results past HEALTH_TTL, and its entry when neither a result nor a delivery is left. The prune and a lapse share it, and neither arms a flush,
 * so the drop reaches disk with the next write.
 */
function shedAgedResults(sourceKey: string, entry: SourceHealthEntry, now: number): void {

  const kept = entry.results.filter(({ at }) => !isHealthExpired(at, now));

  if((kept.length === 0) && !entry.delivery) {

    dropSourceEntry(sourceKey);
  } else if(kept.length < entry.results.length) {

    sourceHealth.set(sourceKey, { ...entry, results: kept });
  }
}

/**
 * Arms a source's lapse one-shot at the next moment its band or its results move with no write: the oldest failure its band counts turning BAND_WINDOW_MS old,
 * or its oldest result turning HEALTH_TTL old, whichever comes first, disposing the one it replaces. A source with neither holds none. The one-shot is armed on
 * the store's clock outside the stream context of the write that arms it, as the demotion memory arms its expiries, because publishing a lapse is the process's
 * work and no stream's, and none holds the process open.
 * @param sourceKey - The source's key.
 */
function armSourceLapse(sourceKey: string): void {

  sourceLapses.get(sourceKey)?.[Symbol.dispose]();
  sourceLapses.delete(sourceKey);

  const results = sourceHealth.get(sourceKey)?.results ?? [];
  const clock = healthClock;
  const now = clock.now();
  const [failure] = readBandFailures(results, now);
  const [oldest] = results;
  const moments = [ ...(failure ? [failure.at + BAND_WINDOW_MS] : []), ...(oldest ? [oldest.at + HEALTH_TTL] : []) ];

  if(moments.length === 0) {

    return;
  }

  sourceLapses.set(sourceKey, runOutsideStreamContext(() => clock.schedule(() => { lapseSource(sourceKey); }, Math.max(Math.min(...moments) - now, 0),
    { unref: true })));
}

/**
 * Fires a source's lapse: drops the source's aged results, publishes its change and arms its next lapse. The fire reads the store alone, so a source no channel
 * lists any more, its channel or the source removed while PrismCast runs, drops and publishes as any other, and its event patches no row.
 * @param sourceKey - The source's key.
 */
function lapseSource(sourceKey: string): void {

  sourceLapses.delete(sourceKey);

  const entry = sourceHealth.get(sourceKey);

  if(entry) {

    shedAgedResults(sourceKey, entry, healthClock.now());
  }

  publishSourceChange(sourceKey);
  armSourceLapse(sourceKey);
}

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

/* Sets a subject's state to verified, schedules a flush, and emits the change event. The single write chokepoint for the verified transition - both
 * markSourcePlayed's verifying path (an event naming the source and its channel) and markSignInVerified (a subject-scoped event with an empty channelKey) flow
 * through here, so each caller produces exactly one event and the entry it describes is constructed in exactly one place. A verified reading of a sign-in record
 * proves the service's login works whatever slowed its login page, so it also lifts a too-slow record of that sign-in with its count, inside the same flush and
 * event, and only a too-slow one: a record that blocks the next attempt waits for a confirmed login check, which alone proves the login that attempt went for. A
 * site holds no attempt record. A verified reading of any subject proves its link to a TV provider, or its login, live, so it also lifts any TV Everywhere login's
 * end the subject's link entry holds and resets its retry schedule, inside the same flush and event, leaving the rest of the entry standing.
 */
function setSignInVerified(event: Omit<HealthEvent, "status" | "subject"> & { readonly subject: SignInSubject }): void {

  const [ states, key ] = statesOf(event.subject);

  states.set(key, { status: "verified", timestamp: event.timestamp });

  if((event.subject.kind === "signIn") && (loginAttempts.get(event.subject.id)?.end === "tooSlow")) {

    loginAttempts.delete(event.subject.id);
  }

  resetTvEverywhereLoginSchedule(event.subject);
  flushHealthState();
  healthEmitter.emit("healthChanged", { ...event, status: "success" } satisfies HealthEvent);
}

/* Removes a subject's state, returning the subject to the unknown state, then schedules a flush and emits the change event. The single deletion chokepoint. The
 * emitted status is "failed": the event union has no member for unknown because no consumer branches on status (the health bridge re-renders affected rows from
 * current truth), and "failed" is the one value that collides with neither the verified transition ("success") nor the needs-sign-in transition ("needsLogin"),
 * keeping each subject-scoped transition distinguishable to subscribers.
 */
function removeSignInState(subject: SignInSubject): void {

  const [ states, key ] = statesOf(subject);

  states.delete(key);

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey: "", status: "failed", subject, timestamp: healthClock.now() } satisfies HealthEvent);
}

/**
 * Reads the link entry the store holds for a subject, the store's own object, for the verbs below and the verified chokepoint alone.
 * @param subject - The subject whose entry to read.
 * @returns The entry, or undefined when the subject holds none.
 */
function linkEntryOf(subject: SignInSubject): LinkEntry | undefined {

  const [ links, key ] = linksOf(subject);

  return links.get(key);
}

/**
 * Sets a subject's link entry to the fields given, built as the store keeps an entry, and removes it once no field is left. The single write chokepoint for a
 * link entry: it arms nothing and emits nothing, so each caller writes through its own flush, and a call that leaves the entry as it stood changes nothing.
 * @param subject - The subject whose entry to set.
 * @param fields - The entry's fields after the change.
 * @returns True when the entry changed.
 */
function setLinkEntry(subject: SignInSubject, fields: LinkEntry): boolean {

  const [ links, key ] = linksOf(subject);
  const entry = buildLinkEntry(fields);

  if(JSON.stringify(entry) === JSON.stringify(links.get(key) ?? null)) {

    return false;
  }

  if(entry) {

    links.set(key, entry);
  } else {

    links.delete(key);
  }

  return true;
}

/**
 * Lifts a subject's TV Everywhere login end and resets its retry schedule, the end's instant, its version and the retries, leaving the linked provider and the
 * provider notes standing: the one statement of the reset a confirmed link and the person's own login each make. It arms nothing and emits nothing, so each
 * caller writes through its own flush, and a subject holding no end and no schedule changes nothing.
 * @param subject - The subject whose end to lift.
 * @returns True when the entry changed.
 */
function resetTvEverywhereLoginSchedule(subject: SignInSubject): boolean {

  return setLinkEntry(subject, { ...linkEntryOf(subject), end: undefined, endedAt: undefined, endedBy: undefined, retries: undefined });
}

/**
 * Lists every subject whose link entry passes a test, the sign-in records first and then the sites, the one walk of the link maps by subject each reader below
 * lists through.
 * @param test - Answers whether an entry's subject is listed.
 * @returns The subjects, empty when no entry passes.
 */
function subjectsWithLinkEntries(test: (entry: LinkEntry) => boolean): SignInSubject[] {

  return [ ...Array.from(signInLinks).filter(([ , entry ]) => test(entry)).map(([id]): SignInSubject => ({ id, kind: "signIn" })),
    ...Array.from(siteLinks).filter(([ , entry ]) => test(entry)).map(([domain]): SignInSubject => ({ domain, kind: "site" })) ];
}

/**
 * Writes the health state at once for a durable record a caller just set, the automatic login's attempt record or a TV Everywhere login's start, and answers whether
 * health.json holds it, so a password or a click never runs ahead of its trace. The record's change takes a version of its own, which a landed write has to
 * reach, and the record must still stand at the answer, as the caller's test reads it.
 * @param stands - Answers whether the record the caller set still stands.
 * @returns True once a landed write copied the maps at or after the record's change while the record still stands, and false otherwise.
 */
async function writeRecordNow(stands: () => boolean): Promise<boolean> {

  // The record is a change as a mark's arm is, and the version it takes is the one a landed write has to reach for the answer to be true.
  const recordedVersion = ++healthVersion;

  await writeHealthStateNow((message) => {

    LOG.warn("Failed to write health state: %s.", message);
  });

  /* A landed write at or after the record's version lacks the record when a lift came before the write copied the maps, so the answer also asks that the record
   * still stands, and a lift, a load or a record set in its place before the answer reads false.
   */
  return (persistedVersion !== null) && (persistedVersion >= recordedVersion) && stands();
}

// Public API.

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
 * Records a sign-in subject as signed in without a specific channel context. Used when a sign-in action (precaching, or a session renewal that finds the login
 * live) proves the subject is accessible and logged in, even though no channel was tuned. Triggers a debounced flush and emits a health event with an empty
 * channelKey.
 * @param subject - The subject to mark as signed in.
 */
export function markSignInVerified(subject: SignInSubject): void {

  setSignInVerified({ channelKey: "", subject, timestamp: healthClock.now() });
}

/**
 * Records that a sign-in subject needs sign-in. Used when a confirmed provider authentication wall is observed. Overwrites any state the subject holds,
 * triggers a debounced flush, and emits a health event with an empty channelKey and the "needsLogin" status. The entry carries an ask and the TV provider link
 * kind only when each is given, so a mark raised by a login page writes neither key, and a later mark of the subject takes off whatever the earlier one carried.
 * @param subject - The subject that needs sign-in.
 * @param mark - What raised the mark: the ask of a page asking a person for something besides a login, and whether a channel website's TV provider link raised
 *   it. Nothing for a login page.
 */
export function markSignInNeedsLogin(subject: SignInSubject, { ask, providerLink }: { readonly ask?: ServiceAsk; readonly providerLink?: true } = {}): void {

  const now = healthClock.now();
  const [ states, key ] = statesOf(subject);

  states.set(key, { ...((ask === undefined) ? {} : { ask }), ...(providerLink ? { providerLink } : {}), status: "needsLogin", timestamp: now });

  flushHealthState();
  healthEmitter.emit("healthChanged", { channelKey: "", status: "needsLogin", subject, timestamp: now } satisfies HealthEvent);
}

/**
 * Clears a sign-in subject's needs-sign-in state, returning the subject to the unknown state. Used when the user dismisses a service's or a site's login alert
 * (POST /auth/dismiss): the entry has no expiry and otherwise clears only on a confirmed login, so the dismissal is the way out for a service flagged by a
 * channel the user does not subscribe to. A later tune, discovery or renewal that finds the login page flags the subject again. A no-op unless the subject's
 * current state is needs-sign-in: a dismissal never deletes a verified entry.
 * @param subject - The subject whose needs-sign-in state should be cleared.
 */
export function clearSignInNeedsLogin(subject: SignInSubject): void {

  const [ states, key ] = statesOf(subject);

  if(states.get(key)?.status !== "needsLogin") {

    return;
  }

  removeSignInState(subject);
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
 * Returns a sign-in subject's state, or null when the subject is unknown (no entry, or a verified entry older than the TTL). Needs-sign-in entries are exempt
 * from the TTL per the module's status-aware expiry rule.
 * @param subject - The subject to check.
 * @returns The subject's state, or null if unknown.
 */
export function getSignInState(subject: SignInSubject): Nullable<SignInStateEntry> {

  const [ states, key ] = statesOf(subject);
  const entry = states.get(key);

  if(!entry) {

    return null;
  }

  // Stale entry - only verified entries age out. We delete it here as well as returning null so that a subject that is read but never re-marked does not linger
  // in memory; this read path touches exactly one key, so we prune just that key rather than paying for a full-map scan.
  if(isSignInStateExpired(entry, healthClock.now())) {

    states.delete(key);

    return null;
  }

  return copySignInState(entry);
}

/**
 * Returns every sign-in subject whose state reads needs-sign-in, the sign-in records and the sites the user needs to log in to again, the records first.
 * Needs-sign-in entries are exempt from the TTL, so the read has nothing to prune. Emits no health event.
 * @returns The subjects that need sign-in, empty when none does.
 */
export function getSubjectsNeedingLogin(): SignInSubject[] {

  const needing = (states: ReadonlyMap<string, SignInStateEntry>): string[] => Array.from(states).filter(([ , entry ]) => (entry.status === "needsLogin"))
    .map(([key]) => key);

  return [ ...needing(signInStates).map((id): SignInSubject => ({ id, kind: "signIn" })),
    ...needing(siteStates).map((domain): SignInSubject => ({ domain, kind: "site" })) ];
}

/**
 * Answers whether any sign-in subject's state reads needs-sign-in, a record's or a site's, without resolving any address. Almost no subject needs a login, so a
 * per-source reader asks this first and resolves a source's subject only when the answer is true. Emits no health event.
 * @returns True when a sign-in record or a site needs sign-in.
 */
export function anySignInNeedsLogin(): boolean {

  for(const states of [ signInStates, siteStates ]) {

    for(const entry of states.values()) {

      if(entry.status === "needsLogin") {

        return true;
      }
    }
  }

  return false;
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

/**
 * Records an automatic login attempt on a sign-in record and answers whether health.json holds the record, so a password is submitted only once a durable trace
 * of the attempt stands. The test that no record stands and the record's set run in one synchronous stretch, so of the calls made in one turn with no lift
 * between them at most the first answers true, and the record is written at once on the store's queue rather than at the debounce, so a crash after a true answer
 * leaves it in health.json. The answer is true only once a landed write copied the maps at or after the record's change while the record this call set still
 * stands, and false when a record already stands, when the latest load could not read health.json, when the write did not land, or when a lift, a load or a
 * record set in its place took the record before the answer. A record whose write failed stays in memory, so this process makes no further attempt on the
 * sign-in, and a later write carries it. A too-slow record leaves the way open, so the record this call writes replaces it whole, plain and unfinished, and its
 * count goes with it. Emits no health event.
 * @param signIn - The sign-in record whose account the password goes to, its attempt record filed under its id.
 * @returns True once health.json holds the record, and false otherwise.
 */
export async function recordLoginAttempt(signIn: SignIn): Promise<boolean> {

  /* After a load that could not read health.json the write chokepoint is shut, so the write below could not land and the answer would be false all the same. The
   * test answers here, sparing the record and the write.
   */
  if(!healthStateLoaded || isLoginAttemptStanding(signIn)) {

    return false;
  }

  const record: LoginAttemptEntry = { end: "unfinished" };

  loginAttempts.set(signIn.id, record);

  // The record this call set stands only while the map still holds that very object, so a record set in its place reads as a lift.
  return writeRecordNow(() => loginAttempts.get(signIn.id) === record);
}

/**
 * Lifts the record of an automatic login attempt on a sign-in record, a too-slow record's count with it. A confirmed login check is the one proof a login worked,
 * whichever login it follows, so it is the one remover of a record that blocks the next attempt, while a verified mark lifts a too-slow record alone. The removal
 * reaches health.json with the debounced write, armed only when a record stood, so a call with none is a no-op. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to lift.
 */
export function clearLoginAttempt(signIn: SignIn): void {

  if(!loginAttempts.delete(signIn.id)) {

    return;
  }

  flushHealthState();
}

/**
 * Ends the record of an automatic login attempt on a sign-in record with the stop that ended the attempt, in the place of the end the record held, and answers
 * whether the end changed. Only a standing record takes an end, so a call with no record writes nothing, a too-slow record reading as none, and a call naming
 * the end the record already holds changes nothing. The record stands whatever its stop, so the next attempt still waits for a confirmed login check to lift
 * it. The end replaces the record whole, as every map's verbs replace an entry, so a recordLoginAttempt still awaiting its write reads it as a record set in
 * its place and answers false. The end reaches health.json with the debounced write, armed only when the end changed. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to end.
 * @param stop - Why the attempt stopped.
 * @returns True when the record's end changed.
 */
export function endLoginAttempt(signIn: SignIn, stop: LoginAttemptStop): boolean {

  if(!isLoginAttemptStanding(signIn) || (loginAttempts.get(signIn.id)?.end === stop)) {

    return false;
  }

  loginAttempts.set(signIn.id, { end: stop });

  flushHealthState();

  return true;
}

/**
 * Ends the standing unfinished record of an automatic login attempt on a sign-in record as too slow, carrying the slow tries in a row it ends with, so the next
 * attempt may record over it and read the count. The end replaces the record whole, as endLoginAttempt's does, and reaches health.json with the debounced
 * write. A call with no record, or on a record that already ended in a stop or too slow, writes nothing. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to end.
 * @param slowTries - The slow tries in a row this end makes, a positive whole number.
 * @returns True when the record took the end.
 */
export function endLoginAttemptTooSlow(signIn: SignIn, slowTries: number): boolean {

  if(loginAttempts.get(signIn.id)?.end !== "unfinished") {

    return false;
  }

  loginAttempts.set(signIn.id, { end: "tooSlow", slowTries });

  flushHealthState();

  return true;
}

/**
 * Returns how the record of an automatic login attempt on a sign-in record is recorded as ending. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to read.
 * @returns The record's end, or null when no record stands.
 */
export function getLoginAttemptEnd(signIn: SignIn): Nullable<LoginAttemptEnd> {

  return loginAttempts.get(signIn.id)?.end ?? null;
}

/**
 * Answers whether an end an automatic login attempt record holds is a stop, one of LOGIN_ATTEMPT_STOPS, so a reader of the end takes a stop through one test.
 * @param end - The record's end, or null for no record.
 * @returns True when the end is a stop.
 */
export function isLoginAttemptStop(end: Nullable<LoginAttemptEnd>): end is LoginAttemptStop {

  return (LOGIN_ATTEMPT_STOPS as readonly Nullable<LoginAttemptEnd>[]).includes(end);
}

/**
 * Answers whether the record of an automatic login attempt on a sign-in record stands, so it blocks the next attempt until a confirmed login check lifts it: a
 * record stands unless it ended too slow, and no record stands where none was written. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to read.
 * @returns True when a record stands on the sign-in.
 */
export function isLoginAttemptStanding(signIn: SignIn): boolean {

  const end = getLoginAttemptEnd(signIn);

  return (end !== null) && (end !== "tooSlow");
}

/**
 * Returns the slow tries in a row the record of an automatic login attempt on a sign-in record holds: the count a too-slow record carries, and 0 for any other
 * record and for none, since every other end resets the count. Emits no health event.
 * @param signIn - The sign-in record whose attempt record to read.
 * @returns The slow tries in a row.
 */
export function getLoginAttemptSlowTries(signIn: SignIn): number {

  return loginAttempts.get(signIn.id)?.slowTries ?? 0;
}

/**
 * Returns the id of every sign-in record whose automatic login attempt record ends in a stop: the records whose last attempt could not finish its login and
 * whose attempt record still blocks the next one. A record stands whatever the sign-in's state holds, through a dismissal and a mark alike, until a confirmed
 * login check lifts it. A too-slow record is no stop, so its sign-in is never among them. Emits no health event.
 * @returns The ids whose attempt record ends in a stop, empty when none does.
 */
export function getSignInsWithStoppedLoginAttempts(): string[] {

  return Array.from(loginAttempts.entries()).filter(([ , { end } ]) => isLoginAttemptStop(end)).map(([id]) => id);
}

/**
 * Records the start of a TV Everywhere login on a subject, an unfinished end written into its link entry before its first click, and answers whether health.json
 * holds it, so one cut short by a crash or a restart leaves its start barring the next one rather than clicking again, until its retry falls due. The start is
 * stamped with its instant and the running PrismCast version, the retries standing, and refuses while any end stands. It is written at once on the store's
 * queue, through the write recordLoginAttempt takes. The answer is true only once a landed write copied the maps at or after the start while the start still
 * stands, and false when an end already stands, when the latest load could not read health.json, when the write did not land, or when a verified mark, a lift or
 * an end took the start before the answer. Emits no health event.
 * @param subject - The subject the TV Everywhere login links, a site or a sign-in record.
 * @param at - The instant the start is written at, in Unix milliseconds. The TV Everywhere login passes its own clock's reading, so the stamp and its retry's due
 *   time read one clock; defaults to the store's clock.
 * @returns True once health.json holds the start, and false otherwise.
 */
export async function recordTvEverywhereLoginStart(subject: SignInSubject, at: number = healthClock.now()): Promise<boolean> {

  if(!healthStateLoaded || (linkEntryOf(subject)?.end !== undefined)) {

    return false;
  }

  setLinkEntry(subject, { ...linkEntryOf(subject), end: "unfinished", endedAt: at, endedBy: getPackageVersion() });

  // Only a start writes an unfinished end, and none is written while an end stands, so an unfinished end at the answer is this call's.
  return writeRecordNow(() => linkEntryOf(subject)?.end === "unfinished");
}

/**
 * Ends a subject's TV Everywhere login with the stop that ended it, whatever the entry holds, a start standing or none, so one that stops before its first click still
 * bars the next one, and answers whether the entry changed. The stop is stamped with its instant and the running PrismCast version, the retries standing, so
 * its retry falls due counting from it. A stop stands until a verified mark of the subject, a lift or its retry takes it. The end reaches health.json with the
 * debounced write, armed only when the entry changed. Emits no health event.
 * @param subject - The subject whose TV Everywhere login stopped.
 * @param stop - Why the TV Everywhere login stopped.
 * @param at - The instant the stop is written at, in Unix milliseconds. The TV Everywhere login passes its own clock's reading, so the stamp and its retry's due
 *   time read one clock; defaults to the store's clock.
 * @returns True when the entry changed.
 */
export function endTvEverywhereLogin(subject: SignInSubject, stop: TvEverywhereLoginStop, at: number = healthClock.now()): boolean {

  const changed = setLinkEntry(subject, { ...linkEntryOf(subject), end: stop, endedAt: at, endedBy: getPackageVersion() });

  if(changed) {

    flushHealthState();
  }

  return changed;
}

/**
 * Lifts any TV Everywhere login's end a subject's link entry holds, an unfinished start or a stop, and resets its retry schedule, leaving the linked provider and the
 * provider notes standing, as the person's own login of the subject does when its check cannot tell it still unlinked. The removal reaches health.json with the
 * debounced write, armed only when an end or a schedule stood. Emits no health event.
 * @param subject - The subject whose TV Everywhere login's end to lift.
 */
export function liftTvEverywhereLoginEnd(subject: SignInSubject): void {

  if(resetTvEverywhereLoginSchedule(subject)) {

    flushHealthState();
  }
}

/**
 * Lifts a subject's TV Everywhere login end for a retry, an unfinished start or a stop, once the TV Everywhere login's walk of the retries finds it due. The end, its
 * instant and its version are cleared, and so are the refused and needs-person lists, so the retry tries every provider the person is logged in to again; the
 * linked provider stands, and the retries count one more, or restart at zero for a version's retry. The change reaches health.json with the debounced write,
 * armed only when an end stood. Emits no health event.
 * @param subject - The subject whose end to lift.
 * @param retry - Why the retry falls due: its delay ran out or the end's instant stands ahead of the clock, or another PrismCast version wrote the end.
 */
export function liftTvEverywhereLoginEndForRetry(subject: SignInSubject, retry: TvEverywhereLoginRetry): void {

  const entry = linkEntryOf(subject);

  if(entry?.end === undefined) {

    return;
  }

  setLinkEntry(subject, { ...entry, end: undefined, endedAt: undefined, endedBy: undefined, needsPerson: undefined, refused: undefined,
    retries: (retry === "version") ? 0 : ((entry.retries ?? 0) + 1) });
  flushHealthState();
}

/**
 * Notes what a TV Everywhere login found of a TV provider for a subject. A linked note makes the provider the one the subject's link was last confirmed through, tried
 * first next time, and takes its id off the refused and needs-person lists, so a provider whose link confirmed only after its try had refused it is tried rather than
 * skipped. A refused note and a needs-person note each add the id to its own list once and take it off the other. Every note leaves the end and its retry
 * schedule standing. The change reaches health.json with the debounced write, armed only when the entry changed. Emits no health event.
 * @param subject - The subject the TV Everywhere login links.
 * @param id - The TV provider's id, its sign-in record's.
 * @param note - What the TV Everywhere login found of the provider.
 */
export function noteTvEverywhereLoginProvider(subject: SignInSubject, id: string, note: TvEverywhereLoginNote): void {

  const entry = linkEntryOf(subject) ?? {};
  const { needsPerson = [], refused = [] } = entry;
  // The entry's builder keeps each id once, so an id joining a list it is already on leaves the list as it stood.
  const without = (list: readonly string[]): string[] => list.filter((listed) => listed !== id);
  const joined = (list: readonly string[]): string[] => [ ...list, id ];

  let fields: LinkEntry;

  switch(note) {

    case "linked": {

      fields = { ...entry, linkedBy: id, needsPerson: without(needsPerson), refused: without(refused) };

      break;
    }

    case "needsPerson": {

      fields = { ...entry, needsPerson: joined(needsPerson), refused: without(refused) };

      break;
    }

    case "refused": {

      fields = { ...entry, needsPerson: without(needsPerson), refused: joined(refused) };

      break;
    }

    default: {

      assertNever(note);
    }
  }

  if(setLinkEntry(subject, fields)) {

    flushHealthState();
  }
}

/**
 * Clears the refused and needs-person lists of a subject's link entry, the providers that refused its link and those that needed a person, so the next TV Everywhere
 * login tries every provider the person is logged in to again, leaving the end, its retry schedule and the linked provider standing. The person's own login of the
 * subject asks for it. The change reaches health.json with the debounced write, armed only when a list stood. Emits no health event.
 * @param subject - The subject whose lists to clear.
 */
export function clearTvEverywhereLoginNotes(subject: SignInSubject): void {

  if(setLinkEntry(subject, { ...linkEntryOf(subject), needsPerson: undefined, refused: undefined })) {

    flushHealthState();
  }
}

/**
 * Returns a copy of a subject's link entry, its lists copied, so no caller holds the store's own object. Emits no health event.
 * @param subject - The subject whose entry to read.
 * @returns The entry, or null when the subject holds none.
 */
export function getLinkEntry(subject: SignInSubject): Nullable<LinkEntry> {

  const entry = linkEntryOf(subject);

  return entry ? buildLinkEntry(entry) : null;
}

/**
 * Returns the domain of every site whose state reads verified at or before an instant and whose link entry holds no TV Everywhere login's end: the sites the
 * background check of linked channel websites has reason to hold as linked once their confirmation is that old. Each state is read as getSignInState reads it,
 * so a verified entry past the TTL reads as none and is pruned as that read prunes it. Emits no health event.
 * @param verifiedBy - The latest instant a site's verification may carry, in Unix milliseconds on the clock the store's timestamps are written on.
 * @returns The domains, in the order the store holds them, empty when none qualifies.
 */
export function getSitesVerifiedBy(verifiedBy: number): string[] {

  return Array.from(siteStates.keys()).filter((domain) => {

    const site: SignInSubject = { domain, kind: "site" };
    const state = getSignInState(site);

    return (state?.status === "verified") && (state.timestamp <= verifiedBy) && (linkEntryOf(site)?.end === undefined);
  });
}

/**
 * Returns every subject whose link entry ends in a stop, one of TV_EVERYWHERE_LOGIN_STOPS, the sign-in records first and then the sites: the subjects whose last TV
 * Everywhere login could not finish its link and whose end still bars the next one. An unfinished end is no stop. Emits no health event.
 * @returns The subjects whose TV Everywhere login ends in a stop, empty when none does.
 */
export function getSubjectsWithTvEverywhereLoginStops(): SignInSubject[] {

  return subjectsWithLinkEntries(({ end }) => (end !== undefined) && (end !== "unfinished"));
}

/**
 * Returns every subject whose link entry holds a TV Everywhere login's end, an unfinished start among them, the sign-in records first and then the sites: the
 * subjects the TV Everywhere login's walk of the retries reads. Emits no health event.
 * @returns The subjects whose link entry holds an end, empty when none does.
 */
export function getSubjectsWithTvEverywhereLoginEnds(): SignInSubject[] {

  return subjectsWithLinkEntries(({ end }) => end !== undefined);
}

/**
 * Reports whether the latest load read health.json cleanly. A record can land only once one has, because until then the write chokepoint stays shut, before any
 * load and after one that could not read the file, so recordLoginAttempt answers false whatever it is asked.
 * @returns True when the latest load read health.json cleanly.
 */
export function isHealthStateLoaded(): boolean {

  return healthStateLoaded;
}

/**
 * Notes the version of the Chrome a launch brought up against the one health.json keeps. The kept version changes nothing and writes nothing. With none kept,
 * as at the first launch after an install, the launch keeps its version with no upgrade and logs nothing, having nothing to compare. Any other version
 * replaces the kept one with the upgrade from it, stamped on the store's clock, and one line logs the kept version and the new one. The record reaches
 * health.json with the debounce, and emits no health event.
 * @param version - The version the launch reported.
 */
export function noteChromeLaunchVersion(version: string): void {

  const kept = chromeVersion;

  if(kept?.version === version) {

    return;
  }

  if(kept === null) {

    chromeVersion = { version };
  } else {

    chromeVersion = { upgrade: { at: healthClock.now(), from: kept.version }, version };

    LOG.info("Chrome was upgraded from %s to %s.", kept.version, version);
  }

  flushHealthState();
}

/**
 * Returns the version of Chrome the last launch reported, with the last upgrade a launch saw, as health.json keeps them.
 * @returns The record, or null until a launch has reported a version.
 */
export function getChromeVersionRecord(): Nullable<ChromeVersionRecord> {

  return chromeVersion;
}

/**
 * Returns a snapshot of current health state for SSE initial payloads: each source's newest result, every sign-in record's state and every site's. Stale entries
 * (older than HEALTH_TTL) are excluded.
 * @returns Snapshot with the source map and each state map.
 */
export function getHealthSnapshot(): HealthSnapshot {

  // Snapshots iterate the entire map, so this is the natural read-side chokepoint to shed expired entries. A long-lived process that stops mutating still drops its
  // stale state on the next SSE client connection, which is when snapshots are taken.
  pruneExpiredEntries();

  const copyStates = (states: ReadonlyMap<string, SignInStateEntry>): Record<string, SignInStateEntry> => Object.fromEntries(Array.from(states,
    ([ key, entry ]) => [ key, copySignInState(entry) ]));
  const sources: HealthSnapshot["sources"] = {};

  // An entry's results are in written order, so the last is its newest, and an entry holding a delivery alone has no result to name.
  for(const [ key, { results } ] of sourceHealth) {

    const newest = results.at(-1);

    if(newest) {

      sources[key] = { at: newest.at, outcome: newest.outcome };
    }
  }

  return { signIns: copyStates(signInStates), sites: copyStates(siteStates), sources };
}

/**
 * Subscribes a callback to receive health change events. Returns an unsubscribe function. Follows the same pattern as subscribeToStatus in statusEmitter.ts.
 * @param callback - Function to call when a source's results or a sign-in subject's state change.
 * @returns A function to unsubscribe the callback.
 */
export function subscribeToHealth(callback: (event: HealthEvent) => void): () => void {

  const handler = (event: HealthEvent): void => { callback(event); };

  healthEmitter.on("healthChanged", handler);

  return (): void => {

    healthEmitter.off("healthChanged", handler);
  };
}
