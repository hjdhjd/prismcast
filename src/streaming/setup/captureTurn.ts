/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureTurn.ts: The capture turn: the one production capture lock and its wedge policy, and the retirement of a raw capture stream with its stop ceiling.
 */

import { LOG, formatProseDuration, waitWithTimeout } from "../../utils/index.ts";
import type { CaptureStream } from "../../capture/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import { createCaptureLock } from "./captureLock.ts";
import { systemClock } from "homebridge-plugin-utils";

// Capture initialization is serialized through a task-scoped lock. Chrome's tabCapture extension can only initialize one capture at a time - a second start while
// one is in flight fails with "Cannot capture a tab with an active stream" - so every acquisition runs as a task on this one process-wide lock, which holds the
// turn until the task's promise settles. Once a capture is established it runs concurrently with other captures without issue.

// The wedge-derivation policy for the capture lock. A task held past max(CAPTURE_WEDGE_FLOOR_MS, deadline + CAPTURE_WEDGE_MARGIN_MS) without settling invokes its
// onWedge callback so the call site can route it into browser recovery. The floor is the wedge bound at the normal navigation timeout; the margin keeps the wedge
// strictly later than any larger caller deadline.
const CAPTURE_WEDGE_FLOOR_MS = 30000;
const CAPTURE_WEDGE_MARGIN_MS = 5000;

// The one production capture lock. It takes no config-derived values: captureTurn.ts's module body runs before initializeConfiguration(), and streaming.* saves mutate
// the live CONFIG binding mid-process, so every timing bound is read per call at the call sites instead.
export const captureLock = createCaptureLock({ clock: systemClock, wedgeFloorMs: CAPTURE_WEDGE_FLOOR_MS, wedgeMarginMs: CAPTURE_WEDGE_MARGIN_MS });

/**
 * Counts the capture starts waiting for the production capture lock: the calls linked into its chain and neither granted their turn nor given up. A tune's walk
 * reads it before it tunes a second source beside a slow attempt, so a head start spends no second capture while other captures queue for the lock.
 * @returns How many capture starts wait for their turn.
 */
export function countCaptureWaiters(): number {

  return captureLock.waiting();
}

// The bound on how long the capture extension may take to confirm a recording stopped, after a raw capture stream is destroyed and before the owning page is
// closed. Destroying the stream sends the stop request; the extension answers by closing its socket once its encoders have closed without a flush, its tracks
// have stopped and its pending sends have drained, and that answer is what CaptureStream.stopped carries. The destroy also kills the FFmpeg child of a host
// audio encoder, so a capture whose audio the host encodes adds nothing to the wait. The stop has to land while the browser is still connected, or Chrome's
// tabCapture state lingers and the next acquisition draws "Cannot capture a tab with an active stream". The ceiling bounds the case where the answer can never
// arrive - a browser that is already gone - so a page close is never held hostage to it.
export const STOP_RECORDING_CEILING_MS = 3000;
const STOP_RECORDING_CEILING_MESSAGE = "The capture extension did not confirm the recording stopped in time.";

// The caller-visible capture-timeout messages, each defined once so the lock's deadline errors and any assertion test read the exact text. A deadline error
// carrying one is a TimeLimitError, which isCaptureInfrastructureError reads by its type, so the wording states what ran out and decides no classification.
export const STREAM_INIT_TIMEOUT_MESSAGE = "Stream initialization timed out.";
export const CAPTURE_PROBE_TIMEOUT_MESSAGE = "Capture probe timed out.";

/**
 * Retires a raw capture stream: destroys it so the stop request goes out while the browser is still connected, then waits for the extension to confirm the
 * recording stopped before the caller closes the page. This is the destroy-and-confirm core shared by the mid-life probe's success teardown and every path that
 * must retire a capture stream produced after its caller had already abandoned the turn. It is the async sibling of captureSession.ts's disposer, which tears the
 * composed capture pipeline down synchronously: this helper awaits the confirmation because a page close follows it directly, and unlike the composed disposer it
 * is used on abandoned paths where the page may already be closed, so the stop side is then best-effort.
 *
 * It never throws. A confirmation that does not arrive inside the ceiling is warned about and then stepped past, because holding a page open for a browser that
 * has stopped answering helps nobody.
 * @param stream - The raw capture stream to retire.
 * @param clock - Clock bounding the stop confirmation. Defaults to the system clock; tests inject a virtual clock.
 */
export async function retireRawStream(stream: CaptureStream, clock: Clock = systemClock): Promise<void> {

  stream.destroy();

  try {

    await waitWithTimeout(stream.stopped, STOP_RECORDING_CEILING_MS, { clock, reason: new Error(STOP_RECORDING_CEILING_MESSAGE) });
  } catch {

    LOG.warn("The capture extension did not confirm the recording stopped within %s; closing the page regardless.", formatProseDuration(STOP_RECORDING_CEILING_MS));
  }
}
