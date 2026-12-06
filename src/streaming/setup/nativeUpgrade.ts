/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * nativeUpgrade.ts: The native upgrade that moves a stream onto the HLS proxy, and the quality its Streaming line names.
 */

import { LOG, formatError, formatVariantQuality } from "../../utils/index.ts";
import { applyNativeQualityRefresh, cancelPrerollTimer, getStream } from "../registry.ts";
import type { InitializeStreamDeps } from "./streamDeps.ts";
import type { ManifestInterceptionResult } from "../../browser/network/manifestInterceptor.ts";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamSetupResult } from "./setup.ts";
import { clearProbeCache } from "../../native/probe.ts";
import { deleteResumeData } from "../packaging/hlsResume.ts";
import { drainPrerollEncodes } from "../packaging/preroll.ts";
import { isTerminationInitiated } from "../lifecycle.ts";
import { reestablishChannelManifest } from "./nativeReestablish.ts";
import { suppressPageAudio } from "../../browser/playback/video/element.ts";

/**
 * Formats the native HLS quality string for the "Streaming..." log line: the codec, then the variant's bandwidth and resolution label as formatVariantQuality
 * words them for the log and the stream detail alike, into a compact suffix. Returns an empty string when no values are available, or a comma-prefixed string
 * like ", H264 12.1 Mbps 1080p" for inclusion in the log.
 *
 * Exported for unit-test coverage of the suffix, which startNativeProxy() composes for a native stream only behind a real browser.
 * @param bandwidth - Declared bandwidth in bits per second from the manifest. Zero when absent.
 * @param codec - Video codec label (e.g., "H264", "HEVC"), or null when absent.
 * @param resolution - Resolution string from the manifest (e.g., "1920x1080"), or null when absent.
 * @returns Formatted quality string for log output.
 */
export function formatNativeQuality(bandwidth: number, codec: Nullable<string>, resolution: Nullable<string>): string {

  const parts = [ codec ?? "", formatVariantQuality({ bandwidth, resolution }) ].filter((part) => part.length > 0);

  if(parts.length === 0) {

    return "";
  }

  return ", " + parts.join(" ");
}

/**
 * Result from attempting native streaming. Contains the fields needed by the caller to log quality info and emit status.
 */
interface NativeStreamingResult {

  codec: Nullable<string>;
  quality: string;
}

/**
 * Options for attempting the native upgrade.
 */
interface NativeProxyOptions {

  // The stream's registry entry, read for its key, its id, and its preroll state.
  readonly entry: StreamRegistryEntry;

  // Whether the client is an MPEG-TS consumer.
  readonly mpegTsClient?: boolean;

  // The stream setup result from setupStream().
  readonly setup: StreamSetupResult;

  // The URL the attempt that played tuned, which the native proxy and the manifest re-establishment use.
  readonly url: string;
}

/**
 * Attempts to upgrade the stream from capture to native HLS. Consumes the manifest interception already finalized by setupStream(), probes the manifest, creates a
 * native proxy, stops the capture pipeline, suppresses page audio, and updates the registry entry. Returns the codec and formatted quality string on success, or
 * null if native is not viable.
 * @param options - The stream's entry, its setup result, the requested URL, and whether the client is an MPEG-TS consumer.
 * @param deps - The setup collaborators, whose native coordinator the attempt runs.
 * @returns The native codec and quality info, or null if native streaming was not viable.
 */
export async function startNativeProxy(options: NativeProxyOptions, deps: InitializeStreamDeps): Promise<Nullable<NativeStreamingResult>> {

  const { entry, mpegTsClient, setup, url } = options;
  const { id: numericStreamId, info: { storeKey: channelName } } = entry;

  if(!setup.manifestInterception) {

    return null;
  }

  // The manifest interception was finalized and verified during setupStream(). By the time we get here, setup.manifestInterception.promise has already resolved
  // (or is about to) with the URL setupStream verified. We just consume it.

  // The re-establishment capability closes over the stream's own tune facts here, in the layer that owns them: a token-refresh reload re-acquires its
  // manifest through the stream's real tune rather than a bare navigation. The page stays a parameter rather than a captured value because the callers
  // own the page reference - the monitor hands its own current page to every recovery action it drives.
  const reestablishManifest = (page: Page): Promise<Nullable<ManifestInterceptionResult>> => {

    return reestablishChannelManifest({ channelName: setup.channelName, page, profile: setup.profile, streamIdStr: setup.streamId, url });
  };

  const nativeResult = await deps.attemptNativeStreaming({

    channelName,
    interceptionPromise: setup.manifestInterception.promise,
    mpegTsClient,
    onError: (error) => {

      if(isTerminationInitiated(numericStreamId)) {

        return;
      }

      // Log the error and clear the probe cache. The proxy has already stopped itself (set errorThresholdReached + stopped). The monitor detects
      // hasErrored() on the next 2-second tick and triggers L3 fallback to capture mode, preserving the stream for the DVR client.
      LOG.warn("Native proxy error for %s: %s. Falling back to capture.", channelName, formatError(error));

      clearProbeCache(channelName);
    },
    onFeedApplied: (metadata) => {

      // The registry write stays in the streaming layer, exactly as the error report above does: native reports upward and the layer that owns the entry is the
      // layer that writes it. A refresh can land on a different rung of the service's ladder, so the status display reads the quality the stream is actually
      // serving rather than the one it tuned to. An entry that is already gone means the stream is terminating, which is nothing to record.
      const refreshed = getStream(numericStreamId);

      if(!refreshed) {

        return;
      }

      applyNativeQualityRefresh(refreshed, metadata);
    },
    page: setup.page,
    prerollVariant: entry.hls.prerollVariant,
    probeIdentity: setup.probeIdentity,
    reestablishManifest,
    streamId: numericStreamId,
    streamIdStr: setup.streamId,
    url
  });

  if(!nativeResult) {

    return null;
  }

  const currentStream = getStream(numericStreamId);

  if(!currentStream) {

    nativeResult.proxy.stop();

    return null;
  }

  // Dispose the capture pipeline - native streaming replaces it entirely. No segmenter has been attached yet (native is attempted before createCaptureSegmenter), so
  // disposal destroys the capture stream, which sends the recording's stop.
  setup.captureSession.dispose();

  // Consume the persisted capture-mode resume data for this channel. Resume data seeds an fMP4 segmenter's starting sequence and init segment for capture continuity
  // across restarts; createCaptureSegmenter consumes it on the capture path. On this native-upgrade path that segmenter is never created, so without this delete the
  // resume entry would linger until TTL and could be mis-applied to a later capture-mode stream for the same channel. Native streaming carries its own segment
  // sequencing (MPEG-TS or fMP4, per the source), so the capture resume state is obsolete the moment we commit to native.
  deleteResumeData(channelName);

  /* Update the registry entry to reflect native mode. A relay with muxed audio switches from the placeholder itself, at its first stored segment. A relay with
   * separate audio follows no placeholder, because the placeholder is muxed video and audio and cannot be split into separate renditions, so its master playlist
   * replaces the placeholder outright: a placeholder already seeded keeps looping until that playlist, whose arrival ends the loop. A relay of MPEG-TS segments
   * follows no placeholder seeded after it starts, because its segments cannot follow the placeholder's fMP4 initialization in one window. A relay that follows no
   * placeholder this way disarms the deferred seed, so a stream not yet seeded is never seeded and its waiting requests take the relay's first playlist.
   */
  currentStream.hls.hasAudio = nativeResult.hasAudio;

  if(nativeResult.hasAudio || (nativeResult.container === "ts")) {

    cancelPrerollTimer(currentStream.hls);
  }

  // The mode flip is one whole-identity replacement written as a pure literal, so the capture pipeline this stream no longer has cannot survive the transition.
  currentStream.identity = {

    captureCodec: nativeResult.codec,
    mode: "native",
    nativeBandwidth: nativeResult.bandwidth,
    nativeContainer: nativeResult.container,
    nativeFrameRate: nativeResult.frameRate,
    nativeProxy: nativeResult.proxy,
    nativeResolution: nativeResult.resolution,
    reestablishManifest
  };

  // The stream is native from here, and the preroll scheduler's settle gate waits only on capture streams, so an encode it held back for this one may start at once.
  drainPrerollEncodes();

  // Start the native proxy. Init readiness is conditional on the container. An MPEG-TS source carries its own PAT/PMT codec configuration in every segment and
  // has no separate init to wait for, so readiness is signaled here and MPEG-TS clients are released immediately rather than blocking on waitForInitSegment()
  // until it times out. An fMP4 source does have an init, and the store signals readiness when the video track's first one lands - video because the consumer
  // waiting on this signal is the remux path, which resolves the video init. The coordinator never returns a successful result without a container, so the
  // immediate signal here covers only an MPEG-TS source.
  nativeResult.proxy.start();

  if(nativeResult.container !== "fmp4") {

    currentStream.hls.signalInitSegmentReady();
  }

  // Suppress audio on the browser page. The page stays alive for token refresh but the video element's audio is not part of the native stream - without
  // suppression, it plays audibly on the local machine.
  await suppressPageAudio(setup.page);

  LOG.debug("native:coordinator", "Capture pipeline stopped for %s. Native proxy active.", channelName);

  return { codec: nativeResult.codec, quality: formatNativeQuality(nativeResult.bandwidth, nativeResult.codec, nativeResult.resolution) };
}
