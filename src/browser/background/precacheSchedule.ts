/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precacheSchedule.ts: The precache scheduler's pending work, its slots and their one writer.
 */

import type { Nullable } from "../../types/index.ts";

// The settle delay in milliseconds before a requested cycle walks its first guide. It gives a browser that just launched time to settle, and every request that
// arrives inside it joins the pending cycle rather than starting another.
export const PRECACHE_DELAY = 5000;

/* What a precache request asks a cycle to walk: every service in use, or the services in use among a set of slugs. A launch and the periodic tick ask for
 * every service, because a launched browser starts with every provider cache empty and a running one's lineups age, and a paused cycle hands on the services it
 * had not finished as a set of slugs, so the pass that follows reads only those. A cycle walks only the services in use its scope admits.
 */
export type PrecacheScope = { readonly kind: "all" } | { readonly kind: "services"; readonly slugs: ReadonlySet<string> };

/**
 * Merges a new scope into the scope already waiting, giving the one scope that answers each, so a request that reaches a pending cycle, or a cycle that fires
 * while a read holds the guard, joins what is already waiting rather than queueing behind it. A scope over every service absorbs any other, and slug scopes union
 * their slugs.
 * @param current - The scope already requested.
 * @param added - The scope a new request carries.
 * @returns The scope that answers each request.
 */
export function mergeScopes(current: PrecacheScope, added: PrecacheScope): PrecacheScope {

  if(current.kind === "all") {

    return current;
  }

  if(added.kind === "all") {

    return added;
  }

  return { kind: "services", slugs: current.slugs.union(added.slugs) };
}

/* The scheduler's pending work, one value with a slot for each kind: the cycle armed and not yet fired, with the scope it will walk; the periodic tick that
 * requests the next full pass; the startup pass that reads each flagged sign-in row's page once a launch settles; and the deferred re-attempt, with the services it still
 * owes a read and the order each one's failure took, and its timer, or none while it holds the login checks' entries a pass that met no browser kept for the next full
 * request. The slots are independent because each can be pending beside the others - a cycle waiting out a busy browser beside a re-attempt on its own delay, and the
 * tick beside them - and updateSchedule, the one writer, ties every timer to the state that holds it.
 *
 * How each lifecycle event moves the slots:
 *
 * - A launch, made once its browser is ready, requests every service. It arms the cycle slot, or merges into a pending cycle and re-arms it for a full settle
 *   delay, and clears the re-attempt slot of every service but those whose entry still owes its login check an answer, because that cycle reads every service
 *   in use the re-attempt owes, while such an entry reads its service whether or not it is in use, and those the slot holds with no timer it arms on a fresh
 *   delay. It also re-arms the periodic slot, so the tick runs from the latest launch. The cycle's fire, a settle delay later and so after the supervisor has
 *   published the launched browser, resumes the requested reads a login session, a lost or impaired browser, or a crash during a login left queued. A launch
 *   during a shutdown does none of these.
 * - The periodic tick fires outside any stream context and makes the launch's request again through the same function, which re-arms the tick, and its
 *   cycle's fire resumes the requested reads as the launch's does. A tick that fires with no browser running arms the login checks' entries the re-attempt
 *   slot holds with no timer as a launch does, and their pass, finding no browser, holds them again: one empty pass for each tick, which wakes no browser.
 * - A requested read is queued in requestedReads rather than a slot: a pick - a service a list change adds, in Service Setup or from the Channels tab - while a
 *   browser is connected, and a login check whenever a login session ends or an automatic login submits, outside a shutdown. Its run starts at once when no read
 *   holds the guard and no login session is on screen, outside a shutdown. The run holds the guard and walks the queue whatever is streaming, every check ahead of
 *   the picks. It ends with the rest queued when it finds a login session, ends with the picks queued and every check answered unconfirmed when it finds no browser
 *   or an impaired one, and clears the queue at a shutdown. A pick it fails, or one whose site has another page open, arms the re-attempt slot as a cycle's does; a
 *   check whose site has another page open waits for that page to close, bounded by heldPageWaitMs from its first held finding or heldPageWaitMs past the end a
 *   page of its own record declared, whichever is later, so it waits through its record's automatic login while a channel browser read beside that login can
 *   fail busy. The run reorders nothing around a waiting check, so every check and pick queued behind it waits with it, for up to the attempt's cap plus
 *   heldPageWaitMs. A check that cannot confirm its login arms the re-attempt marked with the check's identity, unless a newer check of its service has been
 *   requested. Its release hands requestedScope on and never runs the queue, so a run that cannot walk ends rather than starting itself again.
 * - A background read's release - a cycle's or a re-attempt's - runs a queue that holds a service, outside a shutdown and with no login session on screen,
 *   ahead of its hand-off, and requestedScope waits for the run's release. A cycle or a re-attempt with a requested read waiting yields at its
 *   next turn after the login stand-aside, pausing as a stream pauses it, so the queue runs at its release; during a login session its turns stand aside for the
 *   session instead, because the queue could not run at the release.
 * - A cycle that fires reads its gates in a fixed order: a shutdown ends it; a run of the requested reads starts when one can, taking the guard; a read
 *   holding the guard, that run among them, takes its scope into requestedScope for that read's release to hand on; no browser ends it; a registered stream or
 *   an impaired browser re-arms its slot with the same scope after the busy re-check, clearing no re-attempt; and a scope that admits no service in use ends
 *   it. The cycle takes the guard itself only once it walks, so a cycle waiting for quiet holds nothing back.
 * - A stream registering while a cycle or a re-attempt walks stops the walk in flight through the walk's own controller, and the stopped walk owes nothing,
 *   recording nothing unless the stop came after its afterWalk had recorded the read. A paused cycle hands the services it had not finished, the stopped one
 *   included, to requestedScope before its release, so the cycle that follows waits for quiet in the cycle slot; a paused re-attempt re-arms what it still owes
 *   with their failure orders.
 * - A failed read on any path arms the re-attempt slot through armDeferredRetry at once, merging into the record the slot holds, a pending pass or the login
 *   checks' entries held with no timer, and arming it for a full delay. A re-attempt that fires while a read holds the guard or a cycle is pending, or that
 *   finds the browser busy, re-arms on its own delay. A login check's re-attempt is marked with the check's identity: the mark stays through every merge, the
 *   newer mark kept, and every re-arm, and while the check is its service's newest a launch or a periodic tick leaves the service in the slot on its timer, or
 *   arms it on a fresh delay when a pass that met no browser kept it with none, and the pass reads the service whether or not it is in use and answers the check
 *   with what it finds. Once a newer check of the service is requested, the entry counts as a plain one and its pass answers nothing.
 * - The restart check's tick that reads the system quiet runs the background check of linked channel websites through checkLinkedSites, which holds no slot and
 *   takes the guard as a background read only when no read holds it, so a cycle that fires during the check takes its scope into requestedScope for the
 *   check's release to hand on, and a requested read queued during the check ends it at its next turn and runs at that release. A stream registering ends the
 *   check and its reading in flight.
 * - A shutdown runs stopPrecaching, which stops a walk in flight, clears every slot through updateSchedule, disposing their timers, drops requestedScope, the
 *   requested reads and the record of each service's newest check, ends every site reading, the startup pass and the background check in progress, drops the
 *   instants that check kept, and frees the guard without honoring it. Every request and arm returns during a shutdown, so nothing arms a slot again, and a
 *   pass whose walk the stop ended ends there without a line. A release in the window between the shutdown's start and its stop runs no requested read.
 * - A browser disconnect changes no slot. A cycle that fires without a browser stops at its entry check, and one whose browser goes during its loop breaks at the
 *   next service's check, the services it had not reached waiting for the next launch. A re-attempt that fires without a browser, or whose browser goes during
 *   its loop, stops and re-arms nothing: the services in use it had not read wait for that same launch's cycle, and the login checks' entries among them, whose
 *   services that cycle may not read, stay in the slot with no timer for the next full request, that launch's or a periodic tick's, to arm. A requested run
 *   ends with the rest queued for the first cycle's fire after that launch to resume. An impairment the supervisor clears in place, which no launch follows,
 *   resumes the requested reads at the clear.
 * - A login session sends each service a cycle stands aside from to armDeferredRetry at once, a re-attempt that meets a session re-arms what remains, and the
 *   requested reads wait in their queue. The end of a login session queues its login check ahead of every pick and starts the run, which reads the check first
 *   and then the picks the session held. A read holding the guard as the login ends goes first: the check is read in that read's run when it is a requested
 *   run, and in the run its release starts otherwise.
 * - A launch's ready observer arms the startup pass through armFlaggedRowReading after the launch's request, a settle delay out on the same clock, so its fire
 *   follows the cycle's and the supervisor's publication of the browser. The arm ends the pass the launch before it left running, its reading in flight with
 *   it, and writes the slot, disposing a timer an earlier launch armed, so one pass fires and reads each row once; the fire clears the slot and reads each
 *   flagged sign-in row's page in turn, outside any stream context, beside the cycle's walk and taking no part in the guard. A launch during a shutdown arms
 *   nothing, and a shutdown clears the slot and ends the pass in progress.
 * - A process restart discards module state, the requested reads among it, and the next launch requests every service and arms the tick again.
 */
interface PrecacheSchedule {

  readonly cycle: Nullable<{ readonly scope: PrecacheScope; readonly timer: Disposable }>;
  readonly flaggedRows: Nullable<{ readonly timer: Disposable }>;
  readonly periodic: Nullable<{ readonly timer: Disposable }>;
  readonly retry: Nullable<{ readonly owed: ReadonlyMap<string, OwedRead>; readonly timer: Nullable<Disposable> }>;
}

/**
 * What the deferred re-attempt owes a service.
 */
export interface OwedRead {

  // The identity of the login check that could not confirm its login and earned the re-attempt, its request's order, or null when no check earned it. Only a
  // service's newest check answers, so while this one is the newest the pass reads the service whether or not it is in use and answers it, and once a newer check
  // of the service is requested this one answers nothing and the entry counts as a plain re-attempt.
  readonly check: Nullable<number>;

  // The order the service's failure took from the read counter.
  readonly order: number;
}

// The scheduler's pending work. updateSchedule is its only writer.
export let schedule: PrecacheSchedule = { cycle: null, flaggedRows: null, periodic: null, retry: null };

/**
 * Writes the scheduler state, and is the only code that does. It builds the next value from the current one and the change, disposes each timer the current
 * value holds and the next value does not, compared by identity, and assigns the next value. A record replaced by one carrying the same timer keeps that
 * timer armed, as a slug scope merged into a pending cycle does; a record cleared, or replaced by one carrying a new timer, has its timer disposed. So no path
 * can drop a record and leave its timer armed, and none can cancel a timer the state still holds. Disposing a timer that already fired does nothing, so a fire
 * clears its own slot through here as well.
 * @param change - The slots to write; a slot the change leaves out keeps its record.
 */
export function updateSchedule(change: Partial<PrecacheSchedule>): void {

  const next: PrecacheSchedule = { ...schedule, ...change };

  // The timers a schedule value holds, one per slot and none for an empty slot or a re-attempt held with no timer, so the current value's timers are compared
  // against the next value's by identity.
  const timersOf = (value: PrecacheSchedule): Nullable<Disposable | undefined>[] => [ value.cycle?.timer, value.flaggedRows?.timer, value.periodic?.timer,
    value.retry?.timer ];
  const kept = new Set(timersOf(next));

  for(const timer of timersOf(schedule)) {

    if(timer && !kept.has(timer)) {

      timer[Symbol.dispose]();
    }
  }

  schedule = next;
}
