/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * nativeRelay.ts: The release of a native relay's state once a capture takes its stream over.
 */

import type { StreamRegistryEntry } from "../../registry.ts";
import { captureCodecName } from "../../codec.ts";
import { clearNativeInitState } from "../../hlsSegments.ts";
import { clearProbeCache } from "../../../native/probe.ts";
import { isCaptureIdentity } from "../../registry.ts";

/**
 * Releases what a native relay left on a stream's entry once a capture has taken the stream over, a native fallback's replacement or a switch to another source
 * spliced in where the relay stood, so every capture that takes a relay's place answers its end with the one release.
 *
 * The relay's separate audio state clears, so the HLS handler serves the capture segmenter's variant playlist rather than a master playlist whose audio and video
 * variants point at segments nothing updates. Its initialization segments are released, because they belong to a source the stream has left and the
 * memory report reads their byte counter with no mode gate. The probe cache for the channel clears, so the channel's next tune does not attempt native streaming
 * again. The nativeContainer label needs no reset, since it lives on the native identity the entry has left.
 *
 * The identity is then labeled with the codec the entry carries, the decision the capture was established in, and with the acceleration of the encoder that
 * capture resolved. The splice carried forward the label the outgoing identity held, which here is the pending shape a fallback's pre-flip installed, and before
 * that the label read off the service's manifest, a feed the stream has left. This is the one sanctioned within-variant spread: the capture session
 * and the page the splice installed are left exactly as they are.
 * @param entry - The stream's registry entry, holding the capture that took the stream over.
 */
export function releaseRelayState(entry: StreamRegistryEntry): void {

  entry.hls.hasAudio = false;
  entry.hls.audioPlaylist = "";
  entry.hls.audioSegments.clear();
  entry.hls.audioSegmentBytes = 0;
  entry.hls.videoPlaylist = "";

  clearNativeInitState(entry.id);
  clearProbeCache(entry.info.storeKey);

  if(isCaptureIdentity(entry)) {

    entry.identity = { ...entry.identity, captureCodec: captureCodecName(entry.codec), hardwareAccelerated: entry.identity.captureSession?.encoder.hardware ?? false };
  }
}
