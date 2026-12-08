/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * protocol.ts: The messages PrismCast's capture extension and its host exchange, stated once as types that the host's program and the extension's programs each
 * compile - the host running in Node and the extension running in Chrome.
 *
 * The conversation runs over separate channels. The host calls the extension's service worker through Puppeteer's evaluate, reaching the functions CaptureWorker
 * names. The worker relays a recording's start and stop, and the capability question, to the offscreen document as a DocumentRequest and answers with the reply
 * that comes back. The extension talks to the host's WebSocket server itself: the offscreen document holds a control connection to ws://<host>:<port>/ whose
 * first message is the Hello carrying the launch's token, and each recording's recording worker opens one recording socket at
 * ws://<host>:<port>/?index=<index>&token=<token>, on which every binary message is one sample frame of that recording, laid out as SampleFrameLayout states.
 *
 * Nothing here has a runtime form, because the host and the extension share no runtime code: the extension's programs compile against Chrome's libraries and the host
 * against Node, and each carries the values it needs. The loopback address and the sample frame's layout are the values each side spells, so each is typed here as
 * literals and each side's constant is held to it by its own compiler.
 */

// The address the host's server binds and the capture extension dials. Loopback alone, so nothing beyond this machine can reach a recording.
export type CaptureHost = "127.0.0.1";

/**
 * Where the offscreen document finds its host: the port the launch's server was given, and the token every connection to that server carries.
 */
export interface HostAddress {

  readonly port: number;
  readonly token: string;
}

/**
 * The bounds a capture track is held to, in the mandatory form Chrome reads for a tab source. Holding each minimum and maximum to one value is what keeps the
 * encoder at the surface the page was emulated at rather than at whatever the window happens to be showing.
 */
export interface VideoConstraints {

  readonly mandatory: {

    readonly maxFrameRate: number;
    readonly maxHeight: number;
    readonly maxWidth: number;
    readonly minFrameRate: number;
    readonly minHeight: number;
    readonly minWidth: number;
  };
}

/**
 * The WebCodecs bitrate modes PrismCast offers for a capture's video encoder. The union is spelled here because the capture module imports nothing of
 * PrismCast's; the configuration keeps its own list of the modes, and the compiler holds that list assignable to this type where a stream's capture options are
 * built.
 */
export type VideoBitrateMode = "constant" | "variable";

/**
 * The host's clock reading at a recording's start, read back to back. monotonicUs is the host's boot-relative monotonic clock in microseconds, the clock
 * Chrome stamps a tab capture's video frames with, and wallMs is the host's wall clock in milliseconds since the epoch, the instant the recording worker maps
 * onto its own clock through a pairing of its own wall and monotonic clocks, so the recording worker can carry the video's timestamps onto its clock.
 */
export interface HostClockReading {

  readonly monotonicUs: number;
  readonly wallMs: number;
}

/**
 * How the recording worker placed a recording's video timestamps on its own clock. "bridge" is the host's clock reading, used when the first video frame's
 * delivery latency it implies is plausible, and "arrival" is the tracks' arrival skew, the fallback when that latency is not. The union is spelled here
 * because the recording worker sends the method and the host reads it.
 */
export type VideoClockMethod = "arrival" | "bridge";

/**
 * One recording's settings. The index names the recording on the host's server and in the capture extension, the tab id names the tab Chrome captures, and the rest
 * configure the encoders. The codec is the WebCodecs codec string the video encoder is configured with, an avc1. or an hvc1. string naming its profile and level, and
 * audioBitsPerSecond is the rate asked of the AAC-LC the audio is encoded as, by Chrome at that rate or the nearest it accepts, and by the host at that rate where Chrome
 * accepts none. frameRate is the rate the host asks for, the video encoder's starting rate and the ceiling of every retune: the recording worker measures the rate the
 * tab delivers and holds the encoder to it, no lower than minFrameRate. minFrameRate is the lowest rate the recording worker may retune the video encoder to, the host's
 * floor: half the rate asked for where the host allows a retune, and frameRate itself where it wants none. keyFrameIntervalUs is the media time between keyframes in
 * microseconds rather than a frame count, because a frame count would scale with the rate the tab delivers, which can sit well under the frame rate asked for.
 * shedBoundFrames is the video encoder's queue depth past which an arriving frame is dropped unencoded, so an encoder that falls behind the tab sheds frames rather than
 * holding the capture back. videoConstraints is required because it is the only thing tying the encoder to the emulated surface, and a recording made without it would
 * compose whatever the window was presenting. bitrateMode is the rate control the video encoder is asked for first: the recording worker falls back to variable where the
 * platform refuses it, and answers the mode it configured on the start's reply. hostClock is the host's clock reading at the recording's start, which the recording
 * worker places the video's timestamps on its own clock by.
 */
export interface RecordingSettings {

  readonly audioBitsPerSecond: number;
  readonly bitrateMode: VideoBitrateMode;
  readonly codec: string;
  readonly frameRate: number;
  readonly hostClock: HostClockReading;
  readonly index: number;
  readonly keyFrameIntervalUs: number;
  readonly minFrameRate: number;
  readonly shedBoundFrames: number;
  readonly tabId: number;
  readonly videoBitsPerSecond: number;
  readonly videoConstraints: VideoConstraints;
}

/**
 * The encoders the recording worker resolved for a recording. For its video: the bitrate mode it configured, and whether the configuration it accepted preferred
 * a hardware encoder, which VideoEncoder.isConfigSupported accepts only where one exists, as HardwareSupport.hardware reads. For its audio: the bits per second
 * the AAC is encoded at, the rate asked for or the nearest Chrome accepts, and whether Chrome encodes it, or the host does at the rate asked for because
 * Chrome's AudioEncoder refused AAC at every rate it was asked, in which case the recording worker sends the audio uncompressed.
 */
export interface ResolvedEncoder {

  readonly audio: { readonly bitsPerSecond: number; readonly encoder: "chrome" | "host" };
  readonly bitrateMode: VideoBitrateMode;
  readonly hardware: boolean;
}

/**
 * The framing of one binary message on a recording socket, stated as the literal offsets each program spells for itself: the recording worker writes it in
 * extension/recordingWorker/encoder/frames.ts and the host reads it in mux/frames.ts, each constant held to this type with satisfies, so the two cannot drift
 * apart. Every sample timestamp that crosses the socket is on the recording worker's clock: an audio chunk's as the tab capture stamped its buffer, and a video
 * chunk's shifted by the offset the recording worker decided for the recording, so the host compares and rebases the tracks without any clock arithmetic of its
 * own. A message is a fixed header followed by its payload:
 *
 * - byte kindOffset: the kind, one of the values kinds names. A video or audio sample carries one encoded chunk, a description carries the decoder configuration
 *   the encoder reported with its first chunk (an avcC or hvcC record for video, the AudioSpecificConfig for audio), the start skew is sent once with an empty
 *   payload, a video clock frame is sent once per recording when the recording worker decides the video's clock, ahead of every video chunk, its kind naming
 *   the method that placed it and its payload empty, an audio gap frame is sent once per gap the audio pump met in its buffers' capture timestamps, a video gap
 *   frame is sent once per pause the video pump met in its frames' capture timestamps, each gap frame's payload empty too, a video rate frame is sent at the
 *   first settlement of the measured rate and on each retune of the video encoder's frame rate, its payload empty too, and an uncompressed audio frame carries
 *   one buffer of the tab's audio, or one slice of the silence filling a gap, in place of the audio samples of a recording whose audio the host encodes, its
 *   payload the buffer's samples interleaved as little-endian 32-bit floats, the order FFmpeg's f32le reads, unlike the header's big-endian integers.
 * - byte keyOffset: 1 for a video key chunk, the channel count for an uncompressed audio frame, 0 otherwise.
 * - bytes timestampOffset to timestampOffset + 7: the chunk's timestamp in microseconds as a signed 64-bit big-endian integer. For the start skew it is the
 *   signed difference, in microseconds on the recording worker's own clock, between its first read of the audio stream and its first read of the video stream,
 *   which the recording worker receives together, so media queued ahead of them is read at once and the skew reads compressed toward zero by that hop.
 *   For a video clock frame, whichever its kind, it is the first video frame's delivery latency the host's clock reading implied, in signed microseconds: the
 *   frame's arrival less its capture time as the reading places it, the figure the recording worker's plausibility window judged. For an audio gap it is the signed gap
 *   in microseconds, the arriving buffer's capture timestamp less the one expected from its predecessor. For a video gap it is the pause in microseconds, the
 *   arriving frame's capture timestamp less its predecessor's. For a video rate frame it is the frames a second the encoder runs at, the rate it settled on or
 *   was reconfigured to. For an uncompressed audio frame it is the buffer's capture timestamp.
 * - bytes durationOffset to durationOffset + 3: the chunk's duration in microseconds as an unsigned 32-bit big-endian integer, 0 when the encoder gave none. For
 *   an audio description it is the bits per second its encoder encodes at, for an uncompressed audio frame the buffer's sample rate in hertz, for an audio gap
 *   the microseconds of silence the pump inserted ahead of that buffer, 0 when it inserted none, for a video rate frame the frames a second the tab delivered
 *   over the window that decided the report, and for a video description, a video gap or a video clock frame it is 0.
 * - bytes payloadLengthOffset to payloadLengthOffset + 3: the payload's length as an unsigned 32-bit big-endian integer.
 * - bytes headerLength onward: the payload. The bytes between the key flag and the timestamp are zero.
 */
export interface SampleFrameLayout {

  readonly durationOffset: 12;
  readonly headerLength: 20;
  readonly keyOffset: 1;
  readonly kindOffset: 0;
  readonly kinds: {

    readonly audioDescription: 4;
    readonly audioGap: 6;
    readonly audioPcm: 11;
    readonly audioSample: 2;
    readonly startSkew: 5;
    readonly videoClockArrival: 9;
    readonly videoClockBridge: 8;
    readonly videoDescription: 3;
    readonly videoGap: 7;
    readonly videoRate: 10;
    readonly videoSample: 1;
  };
  readonly payloadLengthOffset: 16;
  readonly timestampOffset: 4;
}

/**
 * The capability question the host asks the capture extension, whose recording worker answers it where WebCodecs runs: a video codec string and the capture it
 * would encode.
 */
export interface HardwareSupportQuery {

  readonly bitrate: number;
  readonly codec: string;
  readonly frameRate: number;
  readonly height: number;
  readonly width: number;
}

/**
 * The recording worker's answer to the capability question. hardware is whether VideoEncoder.isConfigSupported accepts the configuration with a hardware encoder
 * preferred, which reads true only where a hardware encoder exists, and supported whether it accepts the configuration with no preference, software included.
 */
export interface HardwareSupport {

  readonly hardware: boolean;
  readonly supported: boolean;
}

/**
 * The first message on the control connection. It carries the launch's token, so it proves the document reached this launch's server rather than merely some
 * server listening on the port.
 */
export interface Hello {

  readonly token: string;
  readonly type: "hello";
}

/**
 * A request the worker relays to the offscreen document. The target field is what the document's listener answers to, so no other extension context takes the
 * request for its own.
 */
export type DocumentRequest = { readonly index: number; readonly target: "offscreen"; readonly type: "stop" } |
  { readonly settings: RecordingSettings; readonly streamId: string; readonly target: "offscreen"; readonly type: "start" } |
  (HardwareSupportQuery & { readonly target: "offscreen"; readonly type: "hardwareSupport" });

/**
 * The document's answer to a stop: success, or the text of the failure exactly as Chrome raised it.
 */
export type DocumentReply = { readonly error: string; readonly ok: false } | { readonly ok: true };

/**
 * The document's answer to a start, which the worker turns into the start's outcome: the encoders the recording worker resolved for the recording, or the text
 * of the failure exactly as Chrome raised it. It is a type of its own for the reason SupportReply is, so each reply's ok tag tells exactly two outcomes apart.
 */
export type StartReply = { readonly error: string; readonly ok: false } | { readonly encoder: ResolvedEncoder; readonly ok: true };

/**
 * The answer to the capability question, which the document relays from its recording worker and the worker hands back to the host unchanged: the answer, or the text of
 * the failure exactly as Chrome raised it. It is a type of its own rather than a third member of DocumentReply, so each reply's ok tag tells exactly two outcomes apart.
 */
export type SupportReply = { readonly error: string; readonly ok: false } | { readonly ok: true; readonly support: HardwareSupport };

/**
 * The functions the service worker publishes on its global scope, which the host reaches through Puppeteer's evaluate on the worker.
 */
export interface CaptureWorker {

  // Creates the offscreen document, once, pointed at the host's server.
  connectHost(host: HostAddress): Promise<void>;

  // Asks the capture extension whether WebCodecs can encode a capture, and with what kind of encoder, answering with the extension's reply.
  hardwareSupport(query: HardwareSupportQuery): Promise<SupportReply>;

  // Starts a recording: asks Chrome for the tab's stream id, and has the capture extension record that stream, answering with the encoder its recording worker
  // resolved.
  startCapture(settings: RecordingSettings): Promise<ResolvedEncoder>;

  // Stops the recording an index names. A recording the document no longer holds has already stopped, so its stop succeeds.
  stopCapture(index: number): Promise<void>;
}
