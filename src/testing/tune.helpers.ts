/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tune.helpers.ts: The doubles a tune suite composes over initializeStream's port: the collaborators a tune reaches after its setup returns, and the result a
 * played attempt's setup answers with.
 */

import type { StreamSetupOptions, StreamSetupResult } from "../streaming/setup/setup.ts";
import type { CaptureStreamDouble } from "./capture.helpers.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { InitializeStreamDeps } from "../streaming/setup/streamDeps.ts";
import type { Page } from "puppeteer-core";
import { createCaptureSession } from "../streaming/setup/captureSession.ts";
import { createRecoveryMetrics } from "../streaming/recovery/recovery.ts";
import { makeCaptureStreamDouble } from "./capture.helpers.ts";
import { makeProfile } from "../config/profiles/profiles.helpers.ts";
import { unregisterAbortController } from "../utils/index.ts";
import { unregisterStream } from "../streaming/registry.ts";

/**
 * Builds the collaborators a tune reaches after its setup returns, which a row reads only by substituting its own: a native coordinator that finds no manifest
 * viable, as a setup with no interception never asks it, no capture waiting for the lock, which a slow attempt's head start reads before it tunes a second
 * source, a browser that can start captures, which a failover reads before it tunes another source, and a tab replacement whose establishment fails, so a
 * replacement a row drives changes nothing it reads.
 * @param clock - The clock a close-first replacement's bounded close arms on.
 * @returns The native coordinator, the capture lock's waiter count, the browser's impairment read and the tab replacement's collaborators.
 */
export function makeAfterSetupDeps(clock: Clock): Pick<InitializeStreamDeps, "attemptNativeStreaming" | "countCaptureWaiters" | "getCaptureImpairment" |
  "tabReplacement"> {

  return {

    attemptNativeStreaming: async (): Promise<null> => null,
    countCaptureWaiters: (): number => 0,
    getCaptureImpairment: (): null => null,
    tabReplacement: {

      clock,
      createPageWithCapture: async (): Promise<never> => {

        throw new Error("The after-setup double establishes no replacement.");
      },
      unregisterManagedPage: (): void => { /* No replacement releases a page. */ }
    }
  };
}

/**
 * What a row reads of a played attempt's result: the counter its cleanup counts on, and the clock its capture stream's sound arrives on or that stream itself, the
 * type refusing a row that states the clock beside the stream.
 */
type PlayedSetupReads = {

  readonly cleanups?: { count: number };
} & ({

  readonly clock?: Clock;
  readonly stream?: never;
} | {

  readonly clock?: never;
  readonly stream: CaptureStreamDouble;
});

/**
 * Builds the result a played attempt's setup answers with, a real capture session over a stream double, and the unwinding the result owes. The result reads the
 * attempt's own options back. Its page closes and reads closed once it has, and its monitor answers fresh recovery metrics beside its dispose, a delivery window
 * that is never open and a hold that arms nothing, so a stream the attempt played ends through terminateStream as a real one does and a candidate beside it
 * switches at once. The unwinding disposes the session and unregisters the stream's termination controller and its registry entry, each a map deletion, so it
 * is safe beside a suite's own teardown of the same stream and on a repeat.
 * @param options - What the attempt's setup was handed.
 * @param reads - What a row reads of the result, when it reads anything.
 * @param reads.cleanups - Counts each call of the result's cleanup, the setup's own release.
 * @param reads.clock - The clock the default capture stream's sound arrives on, at every read as a healthy capture's does, with no picture frame read.
 *                      Defaults to the system clock a real capture stamps its arrivals on, and a row whose own monitor reads the session on a test clock names
 *                      that clock.
 * @param reads.stream - The capture stream double the session wraps, for a row that writes to it, fails it or reads it. Defaults to a healthy capture's on the
 *                       clock.
 * @returns The result and its unwinding.
 */
export function makePlayedSetupResult(options: StreamSetupOptions, { cleanups, clock, stream = makeCaptureStreamDouble({ clock }) }: PlayedSetupReads = {}): {
  readonly result: StreamSetupResult; readonly unwind: () => void; } {

  const captureSession = createCaptureSession({ rawCaptureStream: stream });
  const dispose = (): void => { /* No monitor runs. */ };

  let closed = false;

  return {

    result: {

      captureSession,
      channelName: options.channelName ?? null,
      cleanup: async (): Promise<void> => {

        if(cleanups) {

          cleanups.count++;
        }
      },
      directTune: false,
      manifestInterception: null,
      monitor: { deliveryWindowOpen: (): boolean => false, dispose, getMetrics: createRecoveryMetrics, holdReadyTab: (): Disposable => ({ [Symbol.dispose]: dispose }),
        [Symbol.dispose]: dispose },
      numericStreamId: options.numericStreamId,
      page: { close: async (): Promise<void> => { closed = true; }, isClosed: (): boolean => closed } as unknown as Page,
      probeIdentity: options.probeIdentity,
      profile: makeProfile(),
      profileName: "stub",
      serviceName: "Stub",
      streamId: options.streamId,
      url: options.url
    },
    unwind: (): void => {

      captureSession.dispose();
      unregisterAbortController(options.streamId);
      unregisterStream(options.numericStreamId);
    }
  };
}
