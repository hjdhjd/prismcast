/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cookieCarry.ts: The session-cookie carry, run by Chrome's close and on a schedule while Chrome runs.
 *
 * The carry exists because Chrome deletes every cookie it did not store as persistent at each start after an exit it recorded as normal or as a session end (a
 * Browser.close, or a SIGTERM on macOS and Linux) that does not restore the last session, and a PrismCast launch never asks for that restore, which would reopen
 * the last session's tabs as well. Only a start after an exit Chrome recorded as a crash (a SIGKILL, or a SIGTERM on Windows) keeps such cookies without that
 * restore. A sign-in a site keeps in a session cookie would otherwise not survive a planned restart, or a quit PrismCast never sees, such as a reboot's or a
 * logout's. So the carry reads the default context's cookies and sets each session cookie again, under its own key, as a persistent cookie expiring on the mark
 * named below, which Chrome's store commits and its next start keeps. Nothing is restored after launch: Chrome's own store carries the cookies across.
 *
 * The close runs the carry ahead of Browser.close, whose shutdown commits what it set, and the schedule runs it while Chrome runs, because a quit PrismCast never
 * sees gives the close no turn, and Chrome commits those sets on its own periodic commit. The carry keeps no record of what it carried: a carried cookie's expiry
 * says so itself, so a lapse, a lost commit or a refused set leaves a cookie the next carry still reads and moves. A carried cookie lasts seven to eight days from
 * the latest carry, so it stays for as long as PrismCast runs and its site keeps it, whatever it holds, analytics session cookies included.
 *
 * Each cookie goes in its own call, because a single cookie Chrome cannot parse fails a whole batch. A cookie that exports partitionKeyOpaque, true or false, holds
 * a partition key Chromium cannot serialize, and set again without that key it would lose its partition and widen its scope, so it is left as Chrome holds it. A
 * set that succeeds proves nothing about the store, because Chrome reports success for a cookie its store then declines. A cookie set again with the value it
 * already holds keeps its creation date, and takes a new last-update date and the source type Chromium gives a cookie the protocol sets. A cookie already at the
 * current target takes no set, which holds each carried cookie to one set a day.
 *
 * On a live browser a set that reverts a page's rotation stays live and is sent on the page's next request, so the carry reads the jar a second time before it sets
 * anything, and a cookie whose value moved between the reads is left for the next carry. A rotation is then reverted to the value read only when it lands in the
 * one round trip between the re-read and the set, and a cookie a page sets after the re-read stays as the page set it until the next carry.
 */
import type { Browser, CDPSession, Protocol } from "puppeteer-core";
import { LOG, formatError, formatProseDuration, timeoutSignal } from "../utils/index.ts";
import { TimerRegistry, waitWithSignal } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import type { StreamRegistryEntry } from "../streaming/registry.ts";
import { listStreamPages } from "../streaming/registry.ts";

/* The least lifetime a carried cookie is given: seven days, Chrome's own limit on the session cookies it restores, which it deletes once they have gone that long
 * unused. A carried cookie is persistent from then on, and its expiry falls on the first second on the mark at least this far out, so it lasts seven to eight days
 * from the latest carry, however often it is used, where Chrome's own restore counts the same span from the cookie's last use. One the site sets again as a session
 * cookie is carried afresh at the next carry.
 */
const SESSION_COOKIE_LIFETIME_MS = 7 * 24 * 60 * 60 * 1000;

const SECONDS_PER_DAY = 86400;

/* The mark: 09:41:37 UTC, the one second of the day every carried cookie's expiry falls on. The cookie itself says it was carried, so no second store can fall out of
 * step with Chrome's. The cost is a site's own expiry landing on this second, 1 in 86400, which is renewed too. It is on no whole minute, so an expiry a site picks by
 * hand does not land on it.
 */
const CARRIED_EXPIRY_SECOND = 34897;

/* How often the schedule asks for a carry. A sign-in cookie a page sets again as a session cookie is exposed to a normal quit about this long, and a carry costs a
 * jar read, with the re-read and the sets only when a cookie needs one.
 */
const COOKIE_CARRY_INTERVAL_MS = 10 * 60 * 1000;

/* The one deadline a request's carry runs under, across its session's open and the carry over it. Chrome answers each call in milliseconds when it is healthy, and
 * a carry the deadline cuts short costs nothing the next one cannot make up.
 */
const COOKIE_CARRY_BOUND_MS = 2000;

// The key the schedule's interval is armed under in its registry.
const CARRY_KEY = "carry";

// The carry.

/**
 * Options for carrySessionCookies().
 */
export interface CookieCarryOptions {

  // The time port the carried cookies' target is read from.
  readonly clock: Clock;

  // The browser-level session the cookies are read and set on, in Chrome's default context.
  readonly session: CDPSession;

  // The caller's deadline, which ends the reads and the sets alike.
  readonly signal: AbortSignal;
}

/**
 * Builds the key that matches a cookie from the carry's read to its re-read: the domain, name, path and partition that make it one cookie in Chrome's store. The
 * parts go through JSON so no value can run into the next, and a cookie in no partition keys apart from one in any partition.
 * @param cookie - The cookie Chrome exported.
 * @returns The key.
 */
function cookieKey(cookie: Protocol.Network.Cookie): string {

  return JSON.stringify([ cookie.domain, cookie.name, cookie.path, cookie.partitionKey?.topLevelSite ?? null, cookie.partitionKey?.hasCrossSiteAncestor ?? null ]);
}

/**
 * Reads whether a cookie is carried: it exports no partitionKeyOpaque, and it is still a session cookie or its expiry falls on the mark. The expiry is rounded
 * because Chrome reports it as a floating-point count of seconds, which need not read exactly the whole second the carry gave it.
 * @param cookie - The cookie Chrome exported.
 * @returns True when the cookie is carried.
 */
function isCarried(cookie: Protocol.Network.Cookie): boolean {

  return (cookie.partitionKeyOpaque === undefined) && (cookie.session || ((Math.round(cookie.expires) % SECONDS_PER_DAY) === CARRIED_EXPIRY_SECOND));
}

/**
 * Computes the target: the first second on the mark at least the carried lifetime past the given instant. The target moves forward a day each time the clock
 * passes 09:41:37 UTC, the small hours across the US, so each carried cookie's one set a day goes at the first carry after that, when its pages are likely quiet.
 * @param now - The instant to count from, in milliseconds since the epoch.
 * @returns The target, in seconds since the epoch.
 */
function carriedExpiry(now: number): number {

  const earliest = Math.ceil((now + SESSION_COOKIE_LIFETIME_MS) / 1000);

  return earliest + ((CARRIED_EXPIRY_SECOND - (earliest % SECONDS_PER_DAY) + SECONDS_PER_DAY) % SECONDS_PER_DAY);
}

/**
 * Builds the parameters that set a carried cookie again as a persistent one: each field Chrome exported that identifies the cookie or shapes how it is sent, as
 * Chrome wrote it, with the expiry added. The domain goes back verbatim, because its leading dot is what makes a domain cookie and its absence a host-only one. An
 * optional field Chrome left out stays out, so a cookie with no SameSite stays unspecified rather than taking a default. The source scheme and port go back so
 * Chrome does not infer them, and no url is sent, because a url would recompute the host, scheme and port the cookie already carries.
 * @param cookie - The cookie Chrome exported.
 * @param expires - The expiry to give it, in seconds since the epoch.
 * @returns The parameters for the cookie's own Storage.setCookies call.
 */
function toPersistentCookie(cookie: Protocol.Network.Cookie, expires: number): Protocol.Network.CookieParam {

  return {

    domain: cookie.domain,
    expires,
    httpOnly: cookie.httpOnly,
    name: cookie.name,
    ...(cookie.partitionKey ? { partitionKey: cookie.partitionKey } : {}),
    path: cookie.path,
    priority: cookie.priority,
    ...(cookie.sameSite ? { sameSite: cookie.sameSite } : {}),
    secure: cookie.secure,
    sourcePort: cookie.sourcePort,
    sourceScheme: cookie.sourceScheme,
    value: cookie.value
  };
}

/**
 * Moves every carried cookie below the target to the target, each in its own call and every call sent at once. A cookie past the target stays as it is, so a site's
 * own expiry that lands on the mark is never cut short, and is renewed once the target reaches it. The line it logs counts the sets Chrome accepted, the sets sent,
 * the carried cookies read, those at the target or past it among them, and the cookies left for the next carry because they changed during the carry, and it holds no
 * cookie's name or value.
 * @param options - The session to read and set on, the clock the target is read from, and the deadline that ends the carry.
 * @returns Once the sets have all answered, or a read failed, or the deadline lapsed. It never rejects, so a caller goes on after it whatever came of it.
 */
export async function carrySessionCookies(options: CookieCarryOptions): Promise<void> {

  const { clock, session, signal } = options;

  try {

    const expires = carriedExpiry(clock.now());
    const needsSet = (cookie: Protocol.Network.Cookie): boolean => isCarried(cookie) && (Math.round(cookie.expires) < expires);
    const { cookies: read } = await waitWithSignal(session.send("Storage.getCookies"), signal);
    const readValues = new Map(read.filter(needsSet).map((cookie) => [ cookieKey(cookie), cookie.value ]));

    // A jar with nothing to set ends on the one read, which is what most carries cost. Otherwise each set carries the value the re-read read, the latest the carry holds.
    const { cookies: reread } = readValues.size ? await waitWithSignal(session.send("Storage.getCookies"), signal) : { cookies: [] };
    const steady = reread.filter((cookie) => needsSet(cookie) && (readValues.get(cookieKey(cookie)) === cookie.value));
    const outcomes = await waitWithSignal(Promise.allSettled(steady.map(async (cookie) => session.send("Storage.setCookies",
      { cookies: [toPersistentCookie(cookie, expires)] }))), signal);
    const accepted = outcomes.filter((outcome) => (outcome.status === "fulfilled")).length;

    LOG.debug("browser:lifecycle", "Chrome accepted %d of %d sets over the %d carried cookies, and %d that changed during the carry were left as they were.",
      accepted, steady.length, read.filter(isCarried).length, readValues.size - steady.length);
  } catch(error) {

    LOG.debug("browser:lifecycle", "Chrome's session cookies were not carried: %s.", formatError(error));
  }
}

// The schedule.

/**
 * What the schedule reads, handed in by the composition root. The carry is a leaf because src/browser/index.ts value-imports gracefulClose.ts, which imports this
 * module, so reading the browser and its guards from that module directly would close a cycle.
 */
export interface CookieCarryDeps {

  // The time port the interval, each carry's deadline and each carry's target run on.
  readonly clock: Clock;

  // Every registered stream, read for a page one still holds tuning.
  readonly getAllStreams: () => StreamRegistryEntry[];

  // The browser, or null when none is ready, which is how a close or a relaunch reads from the moment it relinquishes readiness.
  readonly getBrowserInstance: () => Nullable<Pick<Browser, "connected" | "target">>;

  // Whether the exit sequence has begun.
  readonly isGracefulShutdown: () => boolean;

  // Whether a login is on screen, from a start's claim until its end has closed the tab.
  readonly isLoginOnScreen: () => boolean;
}

// The running schedule, what it reads and the timers it holds, set together by the start and cleared together by the stop.
interface CookieCarrySchedule {

  readonly deps: CookieCarryDeps;
  readonly timers: TimerRegistry;
}

let schedule: Nullable<CookieCarrySchedule> = null;

// Whether a carry a request started is still running. A stop leaves it standing, because that carry runs on to its own deadline either way.
let carrying = false;

/**
 * Runs one carry on a browser-level session of its own, under one deadline held across the session's open and the carry. The session is detached however the carry
 * ended, because this Chrome runs on, where the close's session ends with Chrome. A session that opens after the deadline has passed is detached as it arrives, for
 * the same reason.
 * @param browser - The browser to carry on, reached through its target alone.
 * @param clock - The time port the deadline and the carry's target run on.
 * @returns Once the carry has ended and the session has been asked to detach. It never rejects.
 */
async function carryOnOwnSession(browser: Pick<Browser, "target">, clock: Clock): Promise<void> {

  const bound = timeoutSignal(COOKIE_CARRY_BOUND_MS, { clock, reason: new Error("The cookie carry ran past " + formatProseDuration(COOKIE_CARRY_BOUND_MS) + ".") });
  let opening: Promise<CDPSession> | undefined;

  try {

    // The open starts inside the try, so a missing browser target, or an open that throws before it returns a promise, is logged as a rejection is.
    opening = browser.target().createCDPSession();

    const session = await waitWithSignal(opening, bound.signal);

    try {

      await carrySessionCookies({ clock, session, signal: bound.signal });
    } finally {

      void session.detach().catch((): void => { /* A session Chrome already dropped needs no detach. */ });
    }
  } catch(error) {

    void opening?.then(async (late) => late.detach()).catch((): void => { /* Nothing to detach. */ });

    LOG.debug("browser:lifecycle", "Chrome could not open a session for the cookie carry: %s.", formatError(error));
  } finally {

    bound.cancel();
  }
}

/**
 * Asks for a carry at once, for the schedule's tick and for a moment a sign-in was just read or made. It returns without one when no schedule stands, when a carry it
 * started is still running, which the request joins, during a graceful shutdown or a login on screen, while a stream holds a page still tuning, as the registry's
 * page reader names its pages, and with no connected browser. A skipped request waits for the next tick. A login or a tune is when a page is most likely to
 * rotate a sign-in cookie, and an exit runs its own carry at the close. A page a stream plays does not hold a carry back, because a stream can run for hours and
 * holding back would leave every sign-in exposed to a quit all that time, while a tuning page holds it back only as long as its tune, which the setup ceiling
 * bounds, so no carry waits on a stream's life.
 *
 * A carry a close runs does not pass this join, so one in flight here runs beside it on its own session. That needs no handling: every set from either lands on the
 * mark with the value its own re-read read, and the next carry moves what a lost set leaves behind. No carry starts during a close, because a close and a relaunch
 * each relinquish readiness first, so the browser reads null.
 */
export function requestCookieCarry(): void {

  const running = schedule;

  if(!running || carrying) {

    return;
  }

  const { deps } = running;

  if(deps.isGracefulShutdown() || deps.isLoginOnScreen() || deps.getAllStreams().some((entry) => listStreamPages(entry).some(({ tuning }) => tuning))) {

    return;
  }

  const browser = deps.getBrowserInstance();

  if(!browser?.connected) {

    return;
  }

  carrying = true;
  void carryOnOwnSession(browser, deps.clock).finally(() => { carrying = false; });
}

/**
 * Starts the schedule, called once during server startup, which runs until stopCookieCarrying(). A second start while one is running changes nothing, and a tick
 * reads the guards as any request does, so one with no browser ready skips to the next.
 * @param deps - The clock and the guards the schedule reads.
 */
export function startCookieCarrying(deps: CookieCarryDeps): void {

  if(schedule) {

    return;
  }

  const timers = new TimerRegistry({ clock: deps.clock });

  schedule = { deps, timers };
  timers.setInterval(CARRY_KEY, () => { requestCookieCarry(); }, COOKIE_CARRY_INTERVAL_MS);
}

/**
 * Stops the schedule, and a request after it carries nothing. Disposing the registry drains the interval, and a stop with nothing running is a no-op.
 */
export function stopCookieCarrying(): void {

  schedule?.timers.dispose();
  schedule = null;
}
