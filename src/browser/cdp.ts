/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cdp.ts: Chrome DevTools Protocol helpers for PrismCast.
 */
import type { CDPSession, Page } from "puppeteer-core";
import { EvaluateAbortError, LOG, formatError, formatProseDuration, isCategoryEnabled, pollUntil, withDisposingBound, withEvaluateBound } from "../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import { systemClock } from "homebridge-plugin-utils";

/* The Chrome DevTools Protocol (CDP) provides low-level access to Chrome's internal state and capabilities. While Puppeteer abstracts most common operations, some
 * features require direct CDP access:
 *
 * - Window presentation: moving the shared browser window between its normal and minimized states, and reading the state Chrome reports for it. That state is the
 *   only window property this application drives. Which state the window should be in is decided in one place, by decideWindowVisibility in windowSync.ts; these
 *   primitives only carry it out and report back what Chrome says came of it.
 *
 * - Browser-level operations: Operations that affect the browser rather than a specific page, like getting the window ID for a page's target.
 *
 * CDP sessions are created per-page and must be managed carefully:
 * - Sessions can fail if the page or target is closed while we're using it
 * - The "No target with given id" error is common and expected when pages close during operations
 * - We wrap CDP operations in try/catch to handle these transient errors gracefully
 *
 * The withCDPSession helper encapsulates the common pattern of creating a session, getting the window ID, performing an operation, releasing the session, and
 * handling errors.
 */

// The wait between one read of the window's state and the next while a restore is in flight. This is a cadence rather than a settle - nothing is being given time
// to happen, Chrome is simply being asked again - and the measured macOS restore completes in roughly a quarter second, so a genuine restore costs about ten reads
// and a window already on screen costs exactly one.
export const WINDOW_STATE_POLL_MS = 25;

// The bound on how long a restore may take to report itself complete. Eight times the measured restore, so a lapse is a genuine fault worth a warning rather than
// a slow-but-healthy transition. Lapsing never blocks the caller: capture proceeds against whatever state Chrome reports.
export const WINDOW_RESTORE_CEILING_MS = 2000;

/**
 * Executes a CDP (Chrome DevTools Protocol) operation against the window holding a page. This helper handles the common pattern of:
 * 1. Creating a CDP session attached to the page's target
 * 2. Getting the browser window ID for the page
 * 3. Calling the provided operation with the session and window ID
 * 4. Detaching the session once the window lookup and the operation have settled
 * 5. Gracefully handling errors when the page is closed during the operation
 *
 * Each call attaches a fresh session and detaches it once the window lookup and the operation have settled, on the result path and the error path alike...no
 * session outlives the call that opened it. A fresh session per call keeps callers stateless, so no caller holds a session that a page close would leave
 * dangling. The price is an attach and a window lookup for every call, which is why the window lookup in index.ts caches its answer per page rather than
 * calling again on every tune.
 *
 * The attach, the window lookup and the operation each wait under the evaluate bound, and a session that attaches after its bound gave up is detached as it
 * arrives. The bound carries the stream's abort when a stream's own work calls this, so the stream's end, like a page that closed under the call, is an
 * expected ending and is logged at debug rather than warned about.
 * @param page - The Puppeteer page object to create a CDP session for.
 * @param operation - An async function that receives the CDP session and window ID. The operation can use any CDP commands via session.send().
 * @returns The result of the operation, or undefined if the page was closed or an error occurred.
 */
export async function withCDPSession<T>(
  page: Page,
  operation: (session: CDPSession, windowId: number) => Promise<T>
): Promise<T | undefined> {

  // Early exit if the page is already closed. This prevents errors when trying to create a session for a closed page.
  if(page.isClosed()) {

    return undefined;
  }

  try {

    // Create a CDP session attached to the page's target. The session provides access to all CDP domains (Browser, Page, Network, etc.) for this specific
    // target. Each page has its own target in Chrome's DevTools architecture.
    const session = await withDisposingBound(() => page.createCDPSession(), async (late) => late?.detach());

    try {

      // Get the browser window ID for this page. Chrome organizes pages into windows, and we need the window ID to perform window-level operations like resizing
      // or minimizing. The Browser.getWindowForTarget command returns the window ID for the current target.
      const windowResult = await withEvaluateBound(() => session.send("Browser.getWindowForTarget")) as { windowId?: number };
      const windowId = windowResult.windowId;

      // If we couldn't get a window ID, the target may be in an invalid state. Return undefined to indicate the operation couldn't be performed.
      if(!windowId) {

        return undefined;
      }

      // Execute the caller's operation with the session and window ID.
      return await withEvaluateBound(() => operation(session, windowId));
    } finally {

      // Release the session on every path out of the lookup and the operation. The detach is fired rather than awaited, so the caller never waits on its round
      // trip, and a detach that rejects - a target that has already gone takes its session with it - is absorbed here and changes nothing the caller sees.
      void session.detach().catch(() => { /* Session may already be detached. */ });
    }
  } catch(error) {

    const message = formatError(error);

    /* "No target with given id" is a common error that occurs when the page closes during our operation. This is expected during stream termination and
     * shouldn't be logged as a warning since it's not actionable. We also check if the page is closed, as errors during page closure are expected, and whether
     * the stream whose work made the call ended under it, which aborts the bound and is the same ordinary ending.
     */
    if(message.includes("No target with given id") || page.isClosed() || (error instanceof EvaluateAbortError)) {

      LOG.debug("browser:lifecycle", "CDP operation ended with its page or its stream: %s.", message);

      return undefined;
    }

    LOG.warn("CDP operation failed: %s.", message);

    return undefined;
  }
}

/* The part of Browser.getWindowBounds's answer this module reads: the window's state. The field is optional because the response carries whatever the window
 * manager has for the window, and the read below answers null when it carries no state.
 */
interface WindowBoundsReport {

  windowState?: string;
}

/**
 * Reads the window state Chrome reports for a window, through a session that is already open. Private to this module and the one place the bounds are
 * requested: the minimize's read-back, the restore confirmation and the page-level readWindowState all ask Chrome through this read, so no other site composes it. A
 * response carrying no bounds, or bounds carrying no state, reads as null rather than throwing, because an absent report is an answer its callers already
 * branch on.
 * @param session - An open CDP session attached to the page's target.
 * @param windowId - The browser window ID that session resolved.
 * @returns The window state Chrome reports, or null when the response carries none.
 */
async function readWindowStateWith(session: CDPSession, windowId: number): Promise<Nullable<string>> {

  const response = await session.send("Browser.getWindowBounds", { windowId }) as { bounds?: WindowBoundsReport } | undefined;

  return response?.bounds?.windowState ?? null;
}

/**
 * Reads the window state Chrome reports for the window a page belongs to. Resolves null whenever the state cannot be read at all - a closed page, a target that
 * yields no window ID, or a CDP failure withCDPSession absorbs - so a caller logging this as a diagnostic never has to tell a missing session apart from a
 * missing report.
 * @param page - The Puppeteer page whose window is read.
 * @returns The window state Chrome reports, or null when it cannot be read.
 */
export async function readWindowState(page: Page): Promise<Nullable<string>> {

  return (await withCDPSession(page, readWindowStateWith)) ?? null;
}

/**
 * Minimizes the browser window, which keeps the desktop clear and the GPU idle. Only the window-visibility executor should call this: the window has to stay on
 * screen for as long as a login session needs it, and that decision belongs to decideWindowVisibility in windowSync.ts.
 *
 * With lifecycle debugging on, the minimize also reads the window's state back until Chrome reports it minimized or WINDOW_RESTORE_CEILING_MS lapses, and logs
 * what it read and when, which is how a minimize Chrome dropped shows in the log. The read-back runs only then, because its line is its only reader: a tune
 * awaits the pass that closes its establishment, and a window that never reports minimized - a fullscreen one, or one on a display with no window manager to
 * minimize it - would hold every such pass for the whole ceiling.
 * @param page - The Puppeteer page object.
 * @param clock - Clock driving the settle, the read-back's cadence and its elapsed measurement. Defaults to the system clock; tests inject a virtual clock.
 */
export async function minimizeWindow(page: Page, clock: Clock = systemClock): Promise<void> {

  await withCDPSession(page, async (session, windowId) => {

    /* Let the window manager settle before asking for the state change. On macOS, NSWindow state transitions run asynchronously relative to Chrome's
     * acknowledgement of a CDP command, and the page this call arrives on has usually just been created or navigated, which activates the window. A minimize
     * issued into that unfinished transition can be dropped, leaving the window on screen.
     */
    await clock.delay(100);

    await session.send("Browser.setWindowBounds", {

      bounds: { windowState: "minimized" },
      windowId
    });

    if(!isCategoryEnabled("browser:lifecycle")) {

      return;
    }

    const startedAt = clock.now();
    const outcome = await pollUntil({ cadenceMs: WINDOW_STATE_POLL_MS, ceilingMs: WINDOW_RESTORE_CEILING_MS, clock,
      read: (): Promise<Nullable<string>> => readWindowStateWith(session, windowId), until: (state: Nullable<string>): boolean => state === "minimized" });

    LOG.debug("browser:lifecycle", "The window reported %s %dms after the minimize was sent (%d reads).", outcome.value ?? "no state", clock.now() - startedAt,
      outcome.reads);
  });
}

/**
 * Un-minimizes the browser window, restoring it to normal state. The window belongs on screen while a user is completing TV provider authentication in it. The
 * GPU capability probe (detectBrowserCapabilities in browser/index.ts) calls this directly to make its environment representative of the one capture runs in;
 * every other caller goes through the window-visibility executor, which owns the policy.
 *
 * The contract is a confirmed state, not a fired command: this resolves once Chrome reports the window restored, or once the ceiling lapses with a warning and the
 * window left in whatever state it does report. On macOS a restore runs asynchronously against the acknowledgement of the command that asked for it, and a capture
 * requested against a window still mid-restore is the shape of the 2026-08-26 through 08-28 capture-start failures. A window already on screen confirms on its
 * first read, so the confirmation costs one round trip on the common path.
 * @param page - The Puppeteer page object.
 * @param clock - Clock driving the confirmation cadence and its elapsed measurement. Defaults to the system clock; tests inject a virtual clock.
 */
export async function unminimizeWindow(page: Page, clock: Clock = systemClock): Promise<void> {

  await withCDPSession(page, async (session, windowId) => {

    // Restore the window to normal (visible) state.
    await session.send("Browser.setWindowBounds", {

      bounds: { windowState: "normal" },
      windowId
    });

    // Confirm the restore against Chrome's own report rather than against the acknowledgement above, which arrives while the window manager is still working.
    const startedAt = clock.now();
    const outcome = await pollUntil({ cadenceMs: WINDOW_STATE_POLL_MS, ceilingMs: WINDOW_RESTORE_CEILING_MS, clock,
      read: (): Promise<Nullable<string>> => readWindowStateWith(session, windowId), until: (state: Nullable<string>): boolean => state === "normal" });

    if(outcome.status === "lapsed") {

      /* A lapse is reported and then stepped past. The window's presentation is the caller's precondition, not its permission: blocking capture on a window that
       * will not report itself restored would convert a presentation fault into a stream failure, which is strictly worse than capturing against a window whose
       * state we have named in the log.
       */
      LOG.warn("The browser window did not report a completed restore within %s, so capture continues with the window in its reported state of %s.",
        formatProseDuration(WINDOW_RESTORE_CEILING_MS), outcome.value ?? "unknown");
    } else {

      LOG.debug("browser:lifecycle", "The window reported its restore complete after %dms (%d reads).", clock.now() - startedAt, outcome.reads);
    }
  });
}
