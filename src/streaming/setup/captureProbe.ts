/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureProbe.ts: The capture probe the launch gate runs and the mid-life capture verdict.
 */

import type { Browser, Page } from "puppeteer-core";
import { CAPTURE_PROBE_TIMEOUT_MESSAGE, STOP_RECORDING_CEILING_MS, captureLock, retireRawStream } from "./captureTurn.ts";
import { LOG, formatError, runOutsideStreamContext, timeoutSignal, withEvaluateBound } from "../../utils/index.ts";
import type { Nullable, PixelSize } from "../../types/index.ts";
import { getBrowserInstance, getCaptureImpairment, noteBrowserCaptureImpaired, noteBrowserCaptureRestored } from "../../browser/chrome/browserAccess.ts";
import { getCaptureCodecString, shedBoundFramesFor } from "../codec.ts";
import { registerManagedPage, unregisterManagedPage } from "../../browser/window/managedPages.ts";
import { CAPTURE_BASELINE_CODEC } from "../../types/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import { CaptureLaunchError } from "../../browser/chrome/browserAdapter.ts";
import type { CaptureStream } from "../../capture/index.ts";
import type { CaptureStreamOptions } from "../../browser/window/tabCapture.ts";
import { CaptureTurnTimeoutError } from "./captureLock.ts";
import type { Clock } from "homebridge-plugin-utils";
import { DirectUrlEstablishmentError } from "./setupFailure.ts";
import { SHARED_WINDOW_TOPOLOGY } from "../../browser/window/sharedWindow.ts";
import { acquireCaptureStream } from "../../browser/window/tabCapture.ts";
import { emulateLayoutSurface } from "../../browser/window/surfaceEmulation.ts";
import { isCaptureInfrastructureError } from "../recovery/recovery.ts";
import { openSharedWindowTab } from "../../browser/window/tabs.ts";
import { systemClock } from "homebridge-plugin-utils";

// The slack the probe's teardown gets beyond the stop confirmation itself: the managed-page unregister and the page close that follow it.
const PAGE_CLOSE_MARGIN_MS = 2000;

// The teardown allowance the mid-life probe's outer lock deadline adds over its acquisition criterion bound. The pass/fail criterion times the acquisition alone;
// this allowance lets the destroy-and-confirm teardown complete inside the turn without counting against that criterion. It is derived from the stop ceiling it
// has to outlast rather than written as a second number beside it, so the two cannot drift apart. A teardown that hangs past the allowance trips the outer
// deadline and is reported as a capture-infrastructure failure.
const PROBE_TEARDOWN_ALLOWANCE_MS = STOP_RECORDING_CEILING_MS + PAGE_CLOSE_MARGIN_MS;

// Maximum time in milliseconds to wait for a single capture probe's acquisition to respond. Shared by the launch-gate verification (verifyCaptureSystem) and the
// mid-life re-verification, so both tiers exercise the capture path with the same bound.
const CAPTURE_PROBE_TIMEOUT_MS = 5000;

// The capture probe's own encoding: a fixed frame rate and fixed bitrates, because a probe encodes a layout surface for a few seconds and no stream's
// settings apply to it.
const PROBE_AUDIO_BITS_PER_SECOND = 128000;
const PROBE_FRAME_RATE = 30;
const PROBE_VIDEO_BITS_PER_SECOND = 3000000;

// Microseconds in a second, the unit a capture's keyframe interval is carried in.
export const MICROSECONDS_PER_SECOND = 1000000;

// Capture Readiness Verification.

/**
 * Verifies that a freshly-launched Chrome instance can actually capture, by running a real capture acquisition against a throwaway page on it. This is the
 * capability tier of the browser launch gate: the composition root hands it to the browser adapter as its capture probe, which runs it inside launchReadyBrowser,
 * so a browser is published as ready only after its capture capability is verified - at boot AND at every relaunch, not just startup. It exercises the exact
 * acquisition path that fails when the capture extension is unregistered, so a dead extension is detected immediately rather than causing every subsequent
 * stream request to fail.
 *
 * Each attempt creates a temporary page, attempts a short capture, and tears down both cleanly. The teardown waits for the extension to confirm the recording
 * stopped, bounded by a ceiling, before closing the page, so Chrome's tabCapture state is released rather than lingering into the first real request.
 *
 * After a system reboot or a fresh relaunch, Chrome's display stack or capture extension may not be ready immediately. The probe retries up to PROBE_MAX_ATTEMPTS
 * times with a delay between attempts, giving the system time to settle before giving up. At boot this prevents a rapid restart storm where the service manager
 * relaunches PrismCast repeatedly, each attempt orphaning a Chrome process; at relaunch it provides in-launch settling before the supervisor counts a launch failure.
 * @param browser - The Chrome instance to verify (the local instance being launched, passed in rather than re-acquired to avoid re-entering the launch in flight).
 * @param clock - The clock the wait between attempts and each attempt's own timing run on. Defaults to the system clock.
 * @param open - The open each attempt's page goes through. Defaults to the tabs.ts module's own; a test injects a recording one.
 * @throws CaptureLaunchError when every attempt failed.
 */
export async function verifyCaptureSystem(browser: Browser, clock: Clock = systemClock, open: typeof openSharedWindowTab = openSharedWindowTab): Promise<void> {

  const PROBE_MAX_ATTEMPTS = 3;
  const PROBE_RETRY_DELAY = 5000;

  for(let attempt = 1; attempt <= PROBE_MAX_ATTEMPTS; attempt++) {

    // The launch gate runs its capture probe OFF the capture lock, deliberately: it fires before the supervisor publishes the browser, while the adapter has no
    // current browser, so a wedged gate task would have no recovery target and would jam the shared lock. GATE mode keeps the acquisition bounded internally instead.
    // eslint-disable-next-line no-await-in-loop -- Sequential retries are intentional; each probe must complete before deciding whether to retry.
    const result = await attemptCaptureProbe(browser, { boundMs: CAPTURE_PROBE_TIMEOUT_MS, kind: "gate" }, clock, open);

    // Probe succeeded.
    if(result === null) {

      return;
    }

    // If we have retries remaining, log a warning and wait before the next attempt.
    if(attempt < PROBE_MAX_ATTEMPTS) {

      LOG.warn("Capture probe attempt %d of %d failed: %s. Retrying in %ds.", attempt, PROBE_MAX_ATTEMPTS, formatError(result), PROBE_RETRY_DELAY / 1000);

      // eslint-disable-next-line no-await-in-loop -- Deliberate delay between sequential retry attempts.
      await clock.delay(PROBE_RETRY_DELAY);
    } else {

      /* On Windows the probe's own error rarely names the cause, and two conditions account for nearly every failure there: a virtualization layer sitting between
       * Chrome and the display, and a profile that will not load an unpacked extension. Naming both in the thrown message saves the user a support round trip.
       * The message is unchanged on every other platform, and the hint follows the probe's own text so the cause the probe named still leads. The failure's
       * status comes from its type rather than from any wording here, so the hint is free to read as plain advice.
       */
      const windowsHint = (process.platform === "win32") ? " On Windows, Hyper-V or WSL can interfere with Chrome's capture pipeline, and Chrome refuses to " +
        "load the capture extension unless the profile has extension developer mode enabled." : "";

      // The probe's message is a diagnostic fragment that may or may not end in a period, so we terminate it before appending a sentence of our own.
      const detail = ((windowsHint.length > 0) && !result.endsWith(".")) ? (result + ".") : result;

      throw new CaptureLaunchError("Capture system verification failed after " + String(PROBE_MAX_ATTEMPTS) + " attempts: " + detail + windowsHint);
    }
  }
}

/**
 * The capture probe's operating mode. The launch gate bounds the acquisition with a signal of its own (a pre-publish bypass off the capture lock); the mid-life
 * path runs on the capture lock, which owns the outer bounds, so its acquisition runs under the lock's signal and is SELF-TIMED against the criterion: the
 * pass/fail judgment counts the acquisition's own latency alone, never the teardown that follows it. That span covers the acquisition whole, every wait inside it
 * included: what is judged is how long this browser took to hand over a capture, not how promptly one step of the protocol answered. boundMs is the criterion in
 * each arm; the mid-life arm also carries the lock's AbortSignal, which ends an acquisition the outer deadline abandoned and is how a probe the deadline
 * abandoned after its acquisition settled reports itself as a failure rather than as a pass.
 */
type CaptureProbeMode = { boundMs: number; kind: "gate" } | { boundMs: number; kind: "midlife"; signal: AbortSignal };

/**
 * Returns the options the capture probe acquires with. The probe encodes at the baseline codec's string, whatever the codec allowlist says, because the probe is
 * no stream with a codec decision of its own, and its start resolves only once the encoder has produced a keyframe, so a probe that passes has proved encoding
 * rather than acceptance. It runs at its own fixed frame rate, a keyframe a second and fixed bitrates of its own, because it encodes a layout surface for a
 * few seconds and no stream's settings apply to it. The constraints are held to the dimensions the probe page's layout declaration returned, so the probe holds
 * its track to the surface the page actually carries rather than to a second read of the preset.
 *
 * Exported for unit-test coverage of the options, which attemptCaptureProbe() acquires with only behind a real browser.
 * @param surface - The surface the probe page's layout declaration returned.
 * @returns The capture stream options.
 */
export function probeCaptureOptions(surface: PixelSize): CaptureStreamOptions {

  return {

    audioBitsPerSecond: PROBE_AUDIO_BITS_PER_SECOND,

    // The probe holds the variable mode as it holds its own fixed bitrates, so its verdict at the launch gate and at a re-verification never depends on the mode
    // an operator chose for streams.
    bitrateMode: "variable",
    codec: getCaptureCodecString(CAPTURE_BASELINE_CODEC, { bitrate: PROBE_VIDEO_BITS_PER_SECOND, frameRate: PROBE_FRAME_RATE, height: surface.height,
      width: surface.width }),
    frameRate: PROBE_FRAME_RATE,
    keyFrameIntervalUs: MICROSECONDS_PER_SECOND,

    // The floor at the probe's own rate retunes nothing, so a probe encodes its few seconds at the one rate it asked for.
    minFrameRate: PROBE_FRAME_RATE,
    shedBoundFrames: shedBoundFramesFor(PROBE_FRAME_RATE),
    videoBitsPerSecond: PROBE_VIDEO_BITS_PER_SECOND,
    videoConstraints: {

      mandatory: {

        maxFrameRate: PROBE_FRAME_RATE,
        maxHeight: surface.height,
        maxWidth: surface.width,
        minFrameRate: PROBE_FRAME_RATE,
        minHeight: surface.height,
        minWidth: surface.width
      }
    }
  };
}

/**
 * Executes a single capture probe attempt. Creates a temporary page on the given browser, tries to start a capture stream, and tears everything down cleanly. A
 * failed attempt never throws in any mode: it returns null on success or an error-message string on failure, so callers branch on the string. Opening the page
 * and emulating its layout surface run inside the same try as the acquisition, so a rejection from either is reported the same way, releasing the page when one
 * was opened, and the gate's retry loop goes on to its next attempt. The modes differ only in how the acquisition is bounded - see CaptureProbeMode.
 * @param browser - The Chrome instance to probe.
 * @param mode - The operating mode: gate (an acquisition bounded by a signal of its own) or midlife (self-timed acquisition on the lock).
 * @param clock - Clock used for the open, the mid-life self-timing and the teardown confirmation, the self-timing a difference of its monotonic readings.
 *   Defaults to the system clock.
 * @param open - The open the attempt's page goes through. Defaults to the tabs.ts module's own.
 * @returns Null on success, or an error message string on a failed attempt.
 */
async function attemptCaptureProbe(browser: Browser, mode: CaptureProbeMode, clock: Clock = systemClock,
  open: typeof openSharedWindowTab = openSharedWindowTab): Promise<Nullable<string>> {

  // The page the attempt opened, held outside the try so the catch can release it. It stays null until the open resolves, so an open that rejects leaves the catch
  // no page to close.
  let openedPage: Nullable<Page> = null;

  try {

    /* The probe's page opens as a tab of the shared window in every mode, for the reason a stream's page does. A page created the plain way lands wherever
     * Chrome's own rule sends it, and at the launch gate the shared window has just been opened minimized, which the open leaves as it is. Mid-life the browser
     * is serving streams, and a probe tab Chrome placed in any other window would hold that window open for as long as the probe took.
     */
    const page = await open(browser, { clock, deps: SHARED_WINDOW_TOPOLOGY });

    openedPage = page;
    registerManagedPage(page);

    // The probe page carries the preset-sized layout at the display's density, the layout every layout page declares, while a capture page declares its own
    // capture surface. The probe's acquisition keeps the shape the field validated.
    const surface = await withEvaluateBound(() => emulateLayoutSurface(page), { clock });

    // Tears the probe page down cleanly: retire the raw capture stream (destroy plus the stop confirmation) while the browser is still connected, unregister the
    // managed page, then close it. The launch gate, whose acquisition is bounded by a signal of its own, calls it on success; the mid-life probe, the only one
    // that self-times its acquisition, calls it before judging that latency, so the page is torn down whether the acquisition lands inside the bound or past it.
    const teardown = async (stream: CaptureStream): Promise<void> => {

      await retireRawStream(stream, clock);
      unregisterManagedPage(page);

      if(!page.isClosed()) {

        await withEvaluateBound(() => page.close(), { clock });
      }
    };

    const streamOptions = probeCaptureOptions(surface);

    /* GATE mode: bound the acquisition with a signal of its own, created here and handed through the acquisition's context. A lapse ends the start inside the
     * recording, which withdraws its route, closes an arrived socket and destroys its stream before it rejects with the probe's timeout, so nothing of a lapsed
     * start arrives late to be retired and successive gate attempts never run against one another.
     */
    if(mode.kind === "gate") {

      const timeoutError = new Error(CAPTURE_PROBE_TIMEOUT_MESSAGE);
      const bound = timeoutSignal(mode.boundMs, { clock, reason: timeoutError });

      let stream: CaptureStream;

      try {

        stream = await acquireCaptureStream(page, streamOptions, { signal: bound.signal });
      } finally {

        bound.cancel();
      }

      await teardown(stream);

      LOG.info("Capture system verified successfully.");

      // A launch whose Chrome encodes no AAC sends every capture's audio to FFmpeg, so each launch gate that finds it so says it once.
      if(stream.encoder.audio.encoder === "host") {

        LOG.info("Capture audio is encoded by FFmpeg on this system.");
      }

      return null;
    }

    // MID-LIFE mode: await the acquisition under the lock's signal and self-time it. The turn (owned by the lock) spans the whole task, but the pass/fail
    // CRITERION is the acquisition's own latency against boundMs, measured without racing or abandoning anything, so the teardown that follows never counts
    // against it.
    const startedAt = clock.monotonic();
    const stream = await acquireCaptureStream(page, streamOptions, { signal: mode.signal });
    const elapsed = clock.monotonic() - startedAt;

    await teardown(stream);

    // Report failure when the caller abandoned this probe at the lock's outer deadline (unobservable in practice - the lock already rejected the caller - but it
    // reports the abandonment as a returned string, the way every failed capture here is reported, and prevents stranding a capture), or when the acquisition's
    // own latency exceeded the criterion bound.
    if(mode.signal.aborted || (elapsed > mode.boundMs)) {

      return CAPTURE_PROBE_TIMEOUT_MESSAGE;
    }

    LOG.info("Capture system verified successfully.");

    return null;
  } catch(error) {

    const errorMessage = formatError(error);

    // Clean up the test page, when the attempt got as far as opening one.
    if(openedPage) {

      unregisterManagedPage(openedPage);

      if(!openedPage.isClosed()) {

        openedPage.close().catch(() => { /* Fire-and-forget during error cleanup. */ });
      }
    }

    return errorMessage;
  }
}

// Passive Mid-Life Capture-Death Detection.

/* A browser can be capture-ready at launch and lose its capture capability later - the extension wedges, tabCapture stalls, a display reconfiguration leaves the
 * process unable to start another capture while the captures already running continue - without ever firing a "disconnected" event, so neither the launch gate nor
 * the disconnect handler would catch it. This detector uses a signal that is already happening: a stream-setup failure carrying a capture-infrastructure
 * signature. The probe is the arbiter, serialized through the capture lock so it can never race a real stream's capture acquisition. A probe that never obtained a
 * turn is no verdict at all, because a busy lock is evidence about load rather than about the browser. On a confirmed failure the one recovery action runs: mark
 * the browser, which leaves its running captures alone, refuses new capture starts at acquire(), and leaves the adapter to decide when the relaunch is safe.
 *
 * The verdict is a shared promise rather than a task nobody holds, and that is what lets a single caller wait on it. A tune Chrome refused the capture start for
 * is that caller: it has nothing to serve until the browser's fate is settled, and a relaunched browser is exactly what would serve it. Every other failure hands
 * its error over and walks on, so no healthy response is ever delayed by a probe. One slot holds the verdict for as long as it is unsettled, which is what makes
 * a burst cheap: a dozen tunes refused in the same second share one probe, one verdict, and one relaunch.
 *
 * The same slot is the mark's other end. While a marked browser's streams hold its relaunch off, the restart tick asks the slot to re-check it, and a probe that
 * captures clears the mark it was for on the instance it probed, so new tunes and tab replacements are served again with no relaunch at all. The re-check and a
 * setup failure's verdict share the one slot, so a re-check that outlasts a tick, or that arrives while a verdict is being reached, joins that verdict rather
 * than spending the capture lock twice, and the mark a verdict reads as it begins is the only one its captured answer can clear.
 */

// The verdict being reached right now, or null when none is. Every caller that arrives while one is unsettled is handed this same promise.
let captureVerdictInFlight: Nullable<Promise<Nullable<CaptureProbeOutcome>>> = null;

/**
 * What one mid-life capture probe established about the browser. A `captured` outcome is the browser proving it can still start a capture; `failed` is the verdict
 * the mark rests on; `inconclusive` is the probe never having run, which is evidence of neither.
 */
export type CaptureProbeOutcome =
  { readonly kind: "captured" } |
  { readonly kind: "failed"; readonly reason: string } |
  { readonly kind: "inconclusive"; readonly reason: string };

/**
 * Classifies a throw from the probe's run on the capture lock into a verdict or the absence of one. A turn-wait timeout means the probe never got to run: with
 * other streams tuning at the same moment it queued behind their legitimate acquisitions, and a lock that is busy says something about load, not about the browser
 * - a holder that is genuinely hung marks the browser through its own wedge. Every other value, the outer deadline above all, means the probe held its turn and its
 * own acquisition did not settle, which is exactly the failure the mark exists for. Pure and total, so a test can assert the distinction the detector rests on
 * without a browser.
 * @param error - The value the lock run threw.
 * @returns The outcome the detector acts on.
 */
export function classifyCaptureProbeFailure(error: unknown): CaptureProbeOutcome {

  if(error instanceof CaptureTurnTimeoutError) {

    return { kind: "inconclusive", reason: formatError(error) };
  }

  return { kind: "failed", reason: formatError(error) };
}

/**
 * What one mid-life capture probe runs under: the bound its acquisition is judged against, and the clock it runs on.
 */
interface MidlifeProbeOptions {

  // The criterion the probe's acquisition is self-timed against, in milliseconds: the longest the acquisition may take to respond.
  readonly boundMs: number;

  // The clock the probe's open, its self-timing and its teardown confirmation run on, the self-timing a difference of its monotonic readings. Defaults to the
  // system clock.
  readonly clock?: Clock;
}

/**
 * Runs one capture probe as a task on the capture lock, so it cannot race a concurrent capture acquisition (which would draw a spurious "Cannot capture a tab
 * with an active stream"). The lock holds the turn across the probe's full task - the acquisition plus the stop confirmation inside attemptCaptureProbe - so the
 * next initialization does not start until the probe's capture is fully released. The mid-life probe self-times its acquisition against its bound; the lock's
 * outer deadline adds a teardown allowance over it as a safety net.
 * @param browser - The Chrome instance to probe.
 * @param options - The self-timed criterion and the clock the probe runs on. See MidlifeProbeOptions.
 * @returns Captured when the browser started a capture, failed when it could not, inconclusive when the probe never obtained its turn.
 */
async function probeCaptureSerialized(browser: Browser, { boundMs, clock = systemClock }: MidlifeProbeOptions): Promise<CaptureProbeOutcome> {

  try {

    const failure = await captureLock.run((signal: AbortSignal): Promise<Nullable<string>> => attemptCaptureProbe(browser, { boundMs, kind: "midlife", signal },
      clock), {

      deadlineMessage: CAPTURE_PROBE_TIMEOUT_MESSAGE,
      deadlineMs: boundMs + PROBE_TEARDOWN_ALLOWANCE_MS,

      // The probe's wedge is a loud warning only, never a second verdict: by wedge time the detector has already marked this browser from the returned failure
      // (the outer deadline always fires first, because the lock derives the wedge bound to land strictly after the deadline), so a mark raised here would land
      // on an instance that already carries one.
      onWedge: (): void => {

        LOG.warn("A mid-life capture probe has wedged past the recovery bound; Chrome was already marked when the probe's deadline fired, so this wedge " +
          "is informational.");
      },
      turnWaitMs: CONFIG.streaming.navigationTimeout
    });

    return (failure === null) ? { kind: "captured" } : { kind: "failed", reason: failure };
  } catch(error) {

    return classifyCaptureProbeFailure(error);
  }
}

/**
 * Answers whether a failure is the capture system's: a browser whose capture system failed a launch gate, read by its type, a CaptureLaunchError, so the gate's
 * messages are free to state what happened, and every other failure as isCaptureInfrastructureError (recovery.ts) reads it. Every reader of the judgment,
 * setupStream's client-facing status and the capture verdict's hand-off among them, reads it here, so the readers never disagree about a failure.
 * @param error - The establishment's failure.
 * @returns True when the failure is the capture system's.
 */
export function isCaptureFailure(error: unknown): boolean {

  return (error instanceof CaptureLaunchError) || isCaptureInfrastructureError(error);
}

/**
 * Classifies an establishment failure and, when it is the capture system's, hands it to the passive mid-life detector.
 *
 * This sits at the acquisition chokepoint rather than in one caller's catch, so every path that establishes a capture gets the detection: a fresh stream's setup,
 * a tab replacement, and anything added later. createPageWithCapture hands it every failure its establishment raises, at any step, which is what extends the
 * coverage across phases - a page-setup call that ran past its bound, a refused capture start, and the playback-initialization timeout, a TimeLimitError the
 * classifier reads by its type.
 *
 * Classification is skipped for the typed direct-URL failure: a failure blamed on a direct watch URL leaves createPageWithCapture wrapped for a retry and
 * classifies nothing, and the standing attempt that follows it classifies for both. The refusal retry is the deliberate exception - the acquisition catch classifies the
 * first refusal and waits on its verdict, because waiting on that verdict is the retry policy. A retry that is refused again, or whose navigation then fails,
 * classifies a second time: the shared in-flight slot or the impairment already recorded against the browser absorbs that call when the first verdict is still
 * pending or marked the browser, and otherwise it is a fresh question about a browser that has failed again since its last verdict.
 *
 * DirectUrlEstablishmentError is excluded here as well, as the backstop that keeps the skip true of a call site added later rather than as a filter the existing
 * call site depends on: createPageWithCapture's hand-off never offers one, because the establishment records the one it throws as a failure it answered itself.
 * @param error - The failure the establishment is about to rethrow.
 * @returns The verdict the detector reached, or null when this failure called for none.
 */
export async function noteClassifiedCaptureFailure(error: unknown): Promise<Nullable<CaptureProbeOutcome>> {

  if((error instanceof DirectUrlEstablishmentError) || !isCaptureFailure(error)) {

    return null;
  }

  return await noteCaptureInfrastructureFailure();
}

/**
 * The collaborators the verdict is reached through, whichever entry started it, a setup failure or the restart tick's re-check: the published-browser read, the
 * mark already recorded against it, the mark this verdict may record, the clear a captured re-check makes, and the probe that decides. Injected as a default
 * parameter in the shape CreatePageWithCaptureDeps uses, so a test drives the one shared slot, the awaited mark and the clear without a capture lock, a browser,
 * or a Chrome behind them.
 */
export interface CaptureVerdictDeps {

  // The clock the verdict's probe runs on, handed to the probe each verdict starts. Production hands the system clock through defaultCaptureVerdictDeps; a test
  // hands its own, so the probe's self-timing runs on the timeline it drives.
  readonly clock: Clock;

  readonly getBrowserInstance: typeof getBrowserInstance;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly noteBrowserCaptureImpaired: typeof noteBrowserCaptureImpaired;
  readonly noteBrowserCaptureRestored: typeof noteBrowserCaptureRestored;
  readonly probe: (browser: Browser, options: Pick<MidlifeProbeOptions, "clock">) => Promise<CaptureProbeOutcome>;
}

/**
 * The production collaborators, with the probe bound to the criterion every mid-life verdict is judged against. Exported for unit-test coverage of that bound,
 * which the probe reaches only through a verdict, so a test hands these with a browser double and a clock of its own and reads the bound the probe judges by.
 */
export const defaultCaptureVerdictDeps: CaptureVerdictDeps = { clock: systemClock, getBrowserInstance, getCaptureImpairment, noteBrowserCaptureImpaired,
  noteBrowserCaptureRestored, probe: (browser: Browser, { clock }: Pick<MidlifeProbeOptions, "clock">): Promise<CaptureProbeOutcome> => probeCaptureSerialized(browser,
    { boundMs: CAPTURE_PROBE_TIMEOUT_MS, clock }) };

/**
 * Passive mid-life capture-death detection, called from the stream-setup failure path when the failure carries a capture-infrastructure signature. It re-verifies
 * the browser's capture capability with a lock-serialized probe and, on a confirmed failure, marks the browser: its running captures continue, new capture starts
 * are refused at acquire(), and the adapter relaunches it once nothing depends on it. Any refused start is worth a probe - a browser that is demonstrably
 * capturing for someone else can still be unable to start another - while a browser that already carries a mark needs no second verdict, so the reason on record
 * is handed back instead.
 *
 * The returned promise settles only once everything the verdict set in motion has settled, the relaunch a `failed` outcome triggers included. That is the whole
 * reason a caller can act on it: a tune that re-acquired the browser the instant the mark landed would meet the retiring instance's drain, where acquire() rejects
 * rather than joins, while one that waits for this promise meets the fresh browser or a refusal that means what it says. The promise never rejects; the absence of
 * a verdict is a null rather than a throw.
 *
 * It is deliberately not async, and neither is startCaptureVerdict, which reaches the verdict for it: every caller in a burst has to hand back the SAME promise
 * object, because what they are waiting on is the browser's one verdict rather than their own call's. An async wrapper would give each caller a distinct promise
 * that merely adopts it, and the shared identity the single-flight slot exists to provide would stop being observable at this boundary.
 * @param deps - The injected collaborators; defaults to the production ones.
 * @returns The verdict, or null when no browser is published to reach one about.
 */
export function noteCaptureInfrastructureFailure(deps: CaptureVerdictDeps = defaultCaptureVerdictDeps): Promise<Nullable<CaptureProbeOutcome>> {

  // A verdict already being reached is the verdict every later caller gets. Read first so a burst short-circuits before the browser lookup below is even
  // performed, and so no second probe can ever spend the capture lock on a question that is already being answered.
  if(captureVerdictInFlight) {

    return captureVerdictInFlight;
  }

  // A readiness probe needs a connected browser to exercise. If none is published, a disconnect already handled the readiness loss and there is nothing to judge.
  const browser = deps.getBrowserInstance();

  if(!browser) {

    return Promise.resolve(null);
  }

  /* A refused start against a browser that is already marked belongs to a tune that acquired it an instant before the mark landed. The verdict is recorded and
   * the relaunch is scheduled, so a probe here would spend the capture lock re-establishing what is already known. The recorded reason answers instead, and what
   * happens next is the caller's own re-acquire to discover from the supervisor.
   */
  const impairment = deps.getCaptureImpairment();

  if(impairment) {

    return Promise.resolve({ kind: "failed", reason: impairment.reason });
  }

  return startCaptureVerdict(browser, deps);
}

/**
 * The restart tick's re-check of a marked browser, which the composition root hands the browser adapter as its recheckCapture port. It runs one probe through the
 * verdict slot, and the mark it reads at its start is the one a captured answer clears, on the instance it probed. A verdict already being reached is joined
 * rather than doubled, a re-check that outlasts a tick included. With no browser published or no mark standing it resolves at once, because a re-check that
 * captured during the tick's own await can have cleared the mark before this call, and the port's contract is the re-check of a marked browser. A refused tune
 * never reaches it: the refusal answers its 503 at once and starts nothing.
 * @param deps - The injected collaborators; defaults to the production ones.
 * @returns A promise settling once the re-check, or the verdict it joined, has settled.
 */
export async function recheckCaptureCapability(deps: CaptureVerdictDeps = defaultCaptureVerdictDeps): Promise<void> {

  if(captureVerdictInFlight) {

    await captureVerdictInFlight;

    return;
  }

  const browser = deps.getBrowserInstance();

  if(!browser || (deps.getCaptureImpairment() === null)) {

    return;
  }

  await startCaptureVerdict(browser, deps);
}

/**
 * Reaches one verdict on the browser in the single-flight slot, the body every entry shares: it fills the slot, probes, acts on the outcome and empties the slot
 * as the verdict settles. The mark standing as the probe starts is read before the probe, so a captured answer clears that mark alone - a mark that lands
 * mid-probe, after a verdict started with none, is never erased by it. Deliberately not async, for the identity reason noteCaptureInfrastructureFailure states.
 *
 * The body runs as no stream's work, from every entry. Every failure in a burst and every re-check that arrives while it is unsettled joins it, so the stream
 * whose failure started it is only the first of them: in that stream's context, its end would abort the probe's bounded calls and decide the verdict for every
 * caller joined to it. runOutsideStreamContext returns the body's promise as it starts it, so the slot holds that one promise.
 * @param browser - The published instance the verdict is about.
 * @param deps - The injected collaborators.
 * @returns The slot's promise, which settles with the outcome once everything it set in motion has settled.
 */
function startCaptureVerdict(browser: Browser, deps: CaptureVerdictDeps): Promise<Nullable<CaptureProbeOutcome>> {

  const standing = deps.getCaptureImpairment();

  captureVerdictInFlight = runOutsideStreamContext(async (): Promise<Nullable<CaptureProbeOutcome>> => {

    try {

      const outcome = await deps.probe(browser, { clock: deps.clock });

      switch(outcome.kind) {

        case "failed": {

          /* The probe confirmed the browser cannot start a capture though it is still connected. We pass the exact instance we probed, so a disconnect and
           * relaunch during the probe leaves the fresh browser unmarked. The mark is awaited rather than fired off, because the relaunch it can start is the thing a
           * waiting tune is waiting for: settling this promise ahead of that relaunch would hand the tune a browser mid-teardown. A re-check that fails meets the
           * mark it was for: the supervisor declines the second mark, the first winning, and the adapter returns before its idle check, so the mark, its reason
           * and its alarm stand as they were.
           */
          await deps.noteBrowserCaptureImpaired(browser, outcome.reason);

          break;
        }

        case "inconclusive": {

          LOG.debug("streaming:setup", "Mid-life capture re-verification could not obtain a turn on the capture lock (%s); no verdict.", outcome.reason);

          break;
        }

        case "captured": {

          /* The browser started a capture, so it is healthy. For a setup failure's verdict, the failure that brought us here belonged to the stream rather than to
           * the browser; for a re-check, the mark it was for is cleared on the instance probed. The supervisor declines a clear whose mark is gone - replaced, or
           * ended by a relaunch while the probe ran - and that is the one case worth a line.
           */
          if(standing && !deps.noteBrowserCaptureRestored(browser, standing)) {

            LOG.debug("streaming:setup", "The re-check captured, but the mark it was for is gone, so nothing is cleared.");
          }

          break;
        }
      }

      return outcome;
    } finally {

      // The slot empties as this verdict settles, so the next capture-infrastructure failure asks the browser afresh rather than reading an answer about a
      // moment that has passed.
      captureVerdictInFlight = null;
    }
  });

  return captureVerdictInFlight;
}
