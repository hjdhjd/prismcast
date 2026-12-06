/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * gracefulClose.ts: Chrome's own close, the first rung of every teardown of a Chrome whose DevTools connection is live.
 *
 * Asked to close over the DevTools protocol, Chrome runs its whole shutdown: it commits its cookie store and its other profile databases, records its session as
 * ended normally, and removes its profile lock files before it exits. A signal gets less. On macOS and Linux, SIGTERM lets Chrome commit its preferences and
 * record its session as ended, and then ends the process at once, without the cookie store's final commit, and on Windows it is as abrupt as SIGKILL. That is
 * why the close is the first rung, and the teardown's SIGTERM and SIGKILL ladder runs only when this stage answers false.
 *
 * The stage opens one browser-level session, carries Chrome's session cookies across the close over it, sends Browser.close on it and waits for the process
 * exit the teardown already listens for. The close's reply is never awaited: Chrome can close the pipe before it answers, which rejects the send, and a Chrome
 * that neither answers nor exits would hold an awaited reply until Puppeteer's protocol timeout, far past this stage's bound. The exit is the answer that counts.
 *
 * The carry is cookieCarry.ts's, whose header states why it exists, and Chrome's own close commits what it sets. The close's carry waits on no scheduled carry, and
 * it never keeps the close from going out: a read that fails, or a deadline that lapses during the reads or the sets, is logged, and the close goes out over the
 * session regardless.
 *
 * Every wait here is a plain time bound rather than the stream-aware evaluate bound. A teardown belongs to no stream, and it can run inside a terminated stream's
 * context when that stream's end restarts an impaired browser, where a stream-aware bound would end at once. The preparation runs under one deadline held across
 * its waits, so the whole of it costs at most its bound, and the exit wait has its own. A session that opens after that deadline has passed is left to die with
 * Chrome: the false answer hands the teardown to the ladder, which ends Chrome and every session on it.
 *
 * The stage never rejects. A browser target that is missing, or a session that throws, rejects or does not open in time, answers false and sends nothing, so the
 * teardown always goes on to end Chrome and release the profile lock.
 */

import type { Browser, CDPSession } from "puppeteer-core";
import { LOG, boundedWait, formatError, formatProseDuration, startTimer, timeoutSignal } from "../../utils/index.ts";
import { systemClock, waitWithSignal } from "homebridge-plugin-utils";
import type { Clock } from "homebridge-plugin-utils";
import { carrySessionCookies } from "./cookieCarry.ts";

/* How long the preparation may take before the stage gives up on it: the browser-level session's open, and then the carry over it, a cookie read and, when a
 * cookie needs a set, a re-read and one set per such cookie. Chrome answers each in milliseconds when it is healthy, so a session that does not open within this
 * bound belongs to a Chrome too busy or too broken to close on its own, and the ladder is the faster way to end it, while a carry the bound cuts short still lets
 * the close go out.
 */
const PREPARATION_BOUND_MS = 2000;

/* How long Chrome is given to exit once it has been asked to close. A healthy Chrome closes in well under a second, and the wait leaves room for a slow one, on a
 * shared CPU with software rendering, to finish its own shutdown, because a lapse hands Chrome to the ladder, which ends it without the cookie store's final
 * commit.
 */
const EXIT_WAIT_MS = 5000;

/**
 * The longest the stage can take: the preparation's bound and then the exit wait. The teardown's drain bound adds it to the ladder's waits, so that bound
 * cannot drift from what the stage allows.
 */
export const GRACEFUL_CLOSE_BOUND_MS = PREPARATION_BOUND_MS + EXIT_WAIT_MS;

/**
 * Options for closeChromeGracefully().
 */
export interface GracefulCloseOptions {

  // The Chrome to close. The stage reaches it through its browser target alone, where it opens the session the close goes out on.
  readonly browser: Pick<Browser, "target">;

  // The time port the stage's bounds run on and its interval is measured on. Defaults to the system clock; a test passes a virtual clock and advances it.
  readonly clock?: Clock;

  // Resolves once Chrome's process has exited: the teardown's own exit listener, attached before the stage begins, which only ever resolves.
  readonly exited: Promise<true>;
}

/**
 * Asks Chrome to close through its own shutdown, carrying its session cookies across first, and waits a bounded time for its process to exit. The answer is what
 * the teardown branches on: true once Chrome has exited, and false when the session did not open within the preparation's bound or Chrome did not exit within
 * the exit wait, so the ladder runs.
 * @param options - The Chrome to close, the clock the stage's bounds run on, and the exit the teardown listens for.
 * @returns True when Chrome exited after it was asked to close, false otherwise. It never rejects.
 */
export async function closeChromeGracefully(options: GracefulCloseOptions): Promise<boolean> {

  const { browser, clock = systemClock, exited } = options;
  const lapse = new Error("The preparation for Chrome's close ran past " + formatProseDuration(PREPARATION_BOUND_MS) + ".");
  const preparation = timeoutSignal(PREPARATION_BOUND_MS, { clock, reason: lapse });

  let session: CDPSession;

  // The one deadline covers the session's open and the carry over it, and is cancelled once the preparation is over, however it ended.
  try {

    try {

      // The open starts inside the try, so a missing browser target, or an open that throws before it returns a promise, answers false as a rejection does.
      session = await waitWithSignal(browser.target().createCDPSession(), preparation.signal);
    } catch(error) {

      LOG.debug("browser:lifecycle", "Chrome could not be asked to close: %s.", formatError(error));

      return false;
    }

    await carrySessionCookies({ clock, session, signal: preparation.signal });
  } finally {

    preparation.cancel();
  }

  const elapsed = startTimer(clock);

  // The close goes out without its reply awaited, and its rejection is absorbed, because Chrome can close the pipe before it answers and the exit below is the
  // answer that counts.
  void session.send("Browser.close").catch((): void => { /* The exit wait below decides the outcome. */ });

  if((await boundedWait(exited, EXIT_WAIT_MS, { clock })) === null) {

    LOG.debug("browser:lifecycle", "Chrome did not close within %dms of being asked to.", EXIT_WAIT_MS);

    return false;
  }

  LOG.debug("browser:lifecycle", "Chrome closed %dms after it was asked to.", elapsed());

  return true;
}
