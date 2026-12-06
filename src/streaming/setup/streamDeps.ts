/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamDeps.ts: The dependency set a stream's setup runs on, and its production default.
 */

import type { Clock } from "homebridge-plugin-utils";
import type { TabReplacementDeps } from "./replacementCapture.ts";
import { attemptNativeStreaming } from "../../native/coordinator.ts";
import { countCaptureWaiters } from "./captureTurn.ts";
import { defaultTabReplacementDeps } from "./replacementCapture.ts";
import { getCaptureImpairment } from "../../browser/chrome/browserAccess.ts";
import { setupStream } from "./setup.ts";
import { systemClock } from "homebridge-plugin-utils";

/* The collaborators a stream's setup reaches the browser boundary, the native relay and time through, injected as a default parameter, with the collaborators each
 * attempt's tab replacement handler is built with. Substituting them is what lets a test drive the real registration, the walk over a channel's sources, its time
 * limit and head start, the native attempt, the segmenter's attachment, the success mark and a switch to another source mid-stream without a Chrome to set up
 * against or minutes to wait, and read the URL each attempt hands its replacement and its native relay.
 */
export interface InitializeStreamDeps {

  // The native coordinator the attempt that played tries its intercepted manifest with.
  readonly attemptNativeStreaming: typeof attemptNativeStreaming;

  // The clock the walk reads its instants from and arms its time limit and head start on, and a failover walk its ceiling.
  readonly clock: Clock;

  // The capture starts waiting for the capture lock, which the walk reads as a slow attempt's head start falls due, so it starts no second capture while others
  // queue for the lock.
  readonly countCaptureWaiters: typeof countCaptureWaiters;

  // The browser's capture impairment, which a stream's failover reads before it tunes another source, since a browser that can start no capture would refuse it.
  readonly getCaptureImpairment: typeof getCaptureImpairment;

  readonly setupStream: typeof setupStream;

  // The collaborators each attempt's tab replacement handler establishes and releases through.
  readonly tabReplacement: TabReplacementDeps;
}

export const defaultInitializeStreamDeps: InitializeStreamDeps = { attemptNativeStreaming, clock: systemClock, countCaptureWaiters, getCaptureImpairment, setupStream,
  tabReplacement: defaultTabReplacementDeps };
