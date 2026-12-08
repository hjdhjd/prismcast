/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInHealth.ts: The verbs of sign-in state, automatic login attempt records and TV provider link entries.
 */

import { LOGIN_ATTEMPT_STOPS, buildLinkEntry, copySignInState, isSignInStateExpired } from "./healthRecords.ts";
import type { LinkEntry, LoginAttemptEnd, LoginAttemptEntry, LoginAttemptStop, SignInStateEntry, TvEverywhereLoginStop } from "./healthRecords.ts";
import type { Nullable, ServiceAsk, SignIn, SignInSubject } from "../../../types/index.ts";
import { assertNever, getPackageVersion } from "../../../utils/index.ts";
import { flushHealthState, healthClock, healthEmitter, isHealthStateLoaded, loginAttempts, signInLinks, signInStates, siteLinks, siteStates,
  writeRecordNow } from "./healthFile.ts";
import type { HealthEvent } from "./healthFile.ts";

/* Sign-in state - a tri-state per sign-in subject: verified (green), needs-sign-in (red), or unknown (no entry). A subject is a sign-in record, whose state is kept under
 * its id, or a site no record holds, whose state is kept under its registrable domain, and services.ts resolves which one an address belongs to. Verified is proven by
 * success: one successful tune of a source that is not on a channel website, which plays previews to a viewer who is not signed in, a validated channel discovery for the
 * record's service, a session renewal that finds the login live, or a reading of a site's own page, or of the page of a discovery whose channels the provider's validator
 * rejects, that finds it signed in turns the whole subject green. Needs-sign-in is proven by inspection: a tune that fails, a discovery that returns zero channels, a
 * discovery whose channels the validator rejects, a session renewal that finds no session and an automatic login that stops on a page asking a person for something
 * besides a login each read the page they landed on while it is still open, and only a confirmed reading of the provider's login page, of the provider's own site holding
 * no session, or of a rejected discovery's page showing it signed out where an entry already stands, sets the state - a page-shape reading of what is actually on screen,
 * not the redirect-URL or login-page guessing that a heuristic-first design would need. A needs-sign-in entry clears on a confirmed login, whose fresh verification
 * overwrites it to verified, or on a person's own act, the user's dismissal of the service's login alert or the close of a site's login window when the reading of the
 * site's page cannot tell, which removes it back to unknown, and on nothing else: a non-empty discovery that cannot prove paid access clears it only when its page reads
 * signed in, because channels coming back without that proof say nothing about the login the entry reports. A needs-sign-in entry raised by a page that asks a person for
 * something besides a login carries that ask, and one raised by a login page carries no ask key at all, so an entry without one is a login: every reader of the flag
 * reads an entry as a login whatever it carries, and the login alert's words read the ask. A site's needs-sign-in entry raised at its TV provider link, by a channel
 * website's failed tune showing that link or by the background check reading a linked site's own answer as unlinked, carries the link's kind beside it, so a reader tells
 * that wall from the site's own sign-in. The kind has no lifetime of its own: every later mark writes the entry whole, taking it off or putting it back, and it clears
 * with the flag.
 *
 * TTL semantics: verified entries expire after HEALTH_TTL because verification is aging evidence - a week-old success no longer proves the session is still valid.
 * Needs-sign-in entries are exempt from the TTL: the entry describes a standing account condition that only new evidence resolves, so letting it lapse silently would
 * just hide the problem it exists to surface. Boundedness survives the exemption because entries are keyed by the finite set of sign-in records and sites, and every
 * needs-sign-in entry is removed on the verified overwrite or the user's dismissal. The TTL reaches a record's state and a site's alike.
 *
 * Downgrade note: an older binary performing a forward-compatible read of a v2 health file treats every domain entry (including needs-sign-in) as a truthy verified value
 * and renders it green. The state is advisory and self-heals on the next mark or load, so this is accepted rather than defended against.
 *
 * Automatic login attempts - one record per sign-in record, written by recordLoginAttempt so a password is never submitted without a durable trace of the attempt. A
 * record stands until a confirmed login check lifts it, because only that check proves a login worked, and nothing else reaches it: the marks replace a sign-in's state
 * whole, the dismissal of a login alert and the prune delete it and the TTL expires it, so the records live in a map of their own, which none of those touch. The map is
 * keyed by the id of the sign-in record whose account the password goes to, the key that record's state is kept under, since only a record has an attempt, carries no
 * timestamp, and emits no health event. A record is written at once on the store's queue rather than at the debounce, so a crash cannot outrun it. Its end says how the
 * attempt ended: unfinished as the record is written, or the stop that took its place when the attempt could not finish the login, which reaches health.json with the
 * debounce, since the record it ends is already there. Every stop waits for a confirmed login check as unfinished does.
 *
 * A too-slow end, written in unfinished's place when the attempt's login page was too slow to load before any password went in, is the one end that leaves the way open:
 * the next attempt records a plain unfinished record over it, and it carries the slow tries in a row, which no other end holds, so any other end resets the count. A
 * verified mark lifts a too-slow record with its count, and only a too-slow one, inside the flush and the event the mark already makes, while a confirmed login check
 * stays the one remover of a record that blocks the next attempt.
 *
 * Downgrade note: an older binary writing a v6 health file emits only the maps it knows, so its next write drops the map and lifts every record. One that knows the map
 * but not a stop loads a stopped record as unfinished, so the record still stands, and one that knows the map but not a too-slow end loads such a record as unfinished,
 * so it stands until a confirmed login check.
 *
 * Downgrade note, for the attempt records and the sign-in state: an older binary reading a v8 health file finds neither the signIns map nor the sites map, so it loads no
 * sign-in state and no attempt record, each service reading unknown and no record standing. Its write drops the signIns and sites maps under stamp 8, and the next
 * upgrade, reading a file stamped 8, runs no schema step and reads neither the domains map nor the loginAttempts map that binary wrote.
 *
 * TV provider link entries - one entry per subject a TV Everywhere login has linked or tried to link through a TV provider the person is logged in to, a channel
 * website's site or a sign-in record declaring its TV provider link: the end of its latest TV Everywhere login with the instant it was written and the PrismCast version
 * that wrote it, the retries made since its retry schedule began, the provider its link last confirmed through, and the providers that refused it or asked for a person.
 * The entries live in maps of their own beside the state maps, so a mark, a dismissal, the prune and the TTL leave them standing, and no verb on them emits a health
 * event. A start is written at once on the store's queue, as an attempt record is, and every other change at the debounce. An end stands until a verified mark of the
 * subject, which lifts it inside its own flush and event, the person's lift, or a retry's lift, which the TV Everywhere login makes once the end's delay has run out, at
 * once where the end's instant stands ahead of the clock, or when the running version differs from the one that wrote it. The verified mark and the person's lift reset
 * the schedule, and a retry's lift counts the retry, or restarts the count for a version's retry, and clears the provider notes so the retry tries every provider again;
 * otherwise a provider note stands until a later note of that provider or a clear takes it. A site's entry stays after the last channel listing its site is gone, so the
 * map is bounded by the sites ever linked through a TV provider rather than by the sites a channel lists.
 *
 * Downgrade note: a binary of schema 8 that predates the entry drops it at its next write, so one more TV Everywhere login runs at the next lapse. One that predates the
 * end's instant, version and retries drops those at its next write, so the next upgrade reads each end it kept as another version's and retries it at once.
 */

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

// The state map a subject's state is kept in, and its key there: a sign-in record's by its id, a site's by its domain.
const statesOf = (subject: SignInSubject): readonly [Map<string, SignInStateEntry>, string] => (subject.kind === "signIn") ? [ signInStates, subject.id ] :
  [ siteStates, subject.domain ];

// The link map a subject's entry is kept in, and its key there, on the terms statesOf reads a subject's state.
const linksOf = (subject: SignInSubject): readonly [Map<string, LinkEntry>, string] => (subject.kind === "signIn") ? [ signInLinks, subject.id ] :
  [ siteLinks, subject.domain ];

/* Sets a subject's state to verified, schedules a flush, and emits the change event. The single write chokepoint for the verified transition - both
 * markSourcePlayed's verifying path (an event naming the source and its channel) and markSignInVerified (a subject-scoped event with an empty channelKey) flow
 * through here, so each caller produces exactly one event and the entry it describes is constructed in exactly one place. A verified reading of a sign-in record
 * proves the service's login works whatever slowed its login page, so it also lifts a too-slow record of that sign-in with its count, inside the same flush and
 * event, and only a too-slow one: a record that blocks the next attempt waits for a confirmed login check, which alone proves the login that attempt went for. A
 * site holds no attempt record. A verified reading of any subject proves its link to a TV provider, or its login, live, so it also lifts any TV Everywhere login's
 * end the subject's link entry holds and resets its retry schedule, inside the same flush and event, leaving the rest of the entry standing.
 */
export function setSignInVerified(event: Omit<HealthEvent, "status" | "subject"> & { readonly subject: SignInSubject }): void {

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
 * Records a sign-in subject as signed in without a specific channel context. Used when a sign-in action (precaching, or a session renewal that finds the login
 * live) proves the subject is accessible and logged in, even though no channel was tuned. Triggers a debounced flush and emits a health event with an empty
 * channelKey.
 * @param subject - The subject to mark as signed in.
 */
export function markSignInVerified(subject: SignInSubject): void {

  setSignInVerified({ channelKey: "", subject, timestamp: healthClock.now() });
}

/**
 * Records that a sign-in subject needs sign-in. The single write chokepoint for the needs-sign-in transition. Used when a confirmed provider authentication wall is
 * observed. Overwrites any state the subject holds, triggers a debounced flush, and emits a health event with an empty channelKey and the "needsLogin" status. The entry
 * carries an ask and the TV provider link kind only when each is given, so a mark raised by a login page writes neither key, and a later mark of the subject takes off
 * whatever the earlier one carried.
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
 * Returns a sign-in subject's state, or null when the subject is unknown (no entry, or a verified entry older than the TTL). Needs-sign-in entries are exempt
 * from the TTL per the store's status-aware expiry rule.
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
  if(!isHealthStateLoaded() || isLoginAttemptStanding(signIn)) {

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

  if(!isHealthStateLoaded() || (linkEntryOf(subject)?.end !== undefined)) {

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
