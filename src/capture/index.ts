/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: The capture module's entry, and the only file under src/capture/ the rest of PrismCast imports.
 *
 * The module records a browser tab through a Chrome extension of PrismCast's own: launch/ starts Chrome with the extension installed and the per-launch server its
 * recordings arrive on and asks the extension what it can encode, recording.ts runs one recording of one tab, hostAudio.ts encodes a recording's uncompressed
 * audio through the FFmpeg child its caller's spawn function starts where Chrome has no AAC encoder, mux/ turns a recording's encoded samples into the
 * fragmented MP4 its stream yields, protocol.ts states the messages host and extension exchange, and extension/ is the extension itself, compiled for Chrome by a
 * program of its own. The module imports nothing of PrismCast's and PrismCast reaches it through this entry alone, and lint holds each side to its rule, so the
 * directory can stand on its own with changes to its imports and nothing else.
 */

export { getCaptureExtension, launchWithCaptureExtension } from "./launch/launcher.ts";
export type { CaptureBrowser, CaptureExtension, LaunchPort } from "./launch/launcher.ts";
export type { CaptureControl, CaptureServer } from "./launch/server.ts";
export type { HostAudioChild, HostAudioSpawn, HostAudioSpawnOptions } from "./hostAudio.ts";
export type { CaptureStream, StartTabCaptureOptions } from "./recording.ts";
export type { CaptureHost, CaptureWorker, DocumentReply, DocumentRequest, HardwareSupport, HardwareSupportQuery, Hello, HostAddress, HostClockReading,
  RecordingSettings, ResolvedEncoder, SampleFrameLayout, StartReply, SupportReply, VideoBitrateMode, VideoClockMethod, VideoConstraints } from "./protocol.ts";
export { AUDIO_GAP_EVENT, SAMPLE_REPEAT_EVENT, VIDEO_GAP_EVENT, VIDEO_RATE_EVENT } from "./mux/muxer.ts";
export type { AudioGap, RepeatBytes, SampleRepeat, VideoClock, VideoGap, VideoRate } from "./mux/muxer.ts";
export { readHardwareSupport } from "./launch/support.ts";
export { startTabCapture } from "./recording.ts";
