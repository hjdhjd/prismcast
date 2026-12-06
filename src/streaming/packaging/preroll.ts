/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.ts: Preroll generation and compositor for immediate HLS response during stream startup.
 */

import { CAPTURE_BASELINE_CODEC, RECOGNIZED_CODECS, pixelArea, sameSize } from "../../types/index.ts";
import type { ChangeRejection, ConfigChange, ConfigChangeHandler } from "../../config/settings/reactivity.ts";
import type { Config, Nullable, PixelSize } from "../../types/index.ts";
import type { Express, Request, Response } from "express";
import type { HLSState, StreamRegistryEntry } from "../registry.ts";
import { LOG, formatProseDuration, formatResolution, isGracefulShutdown, resolvePrerollFFmpegPath, runOutsideStreamContext, sendTextError,
  timeoutSignal } from "../../utils/index.ts";
import { createMP4BoxParser, offsetMoofTimestamps, parseMoovTrackInfo } from "./mp4Parser.ts";
import { deriveCodecLevel, getCaptureProfileArguments, getEffectiveCaptureCodec, keyFrameIntervalSecondsFor } from "../codec.ts";
import { getAllStreams, isCaptureIdentity } from "../registry.ts";
import { getPresetViewport, getPresetViewportFor } from "../../config/settings/presets.ts";
import { getStreamClock, getStreamTimers } from "../streamClock.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureCodec } from "../codec.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { PlaylistSegmentEntry } from "./playlistBuilder.ts";
import type { ResumePosition } from "./hlsResume.ts";
import type { StreamSettings } from "../../config/settings/streamSettings.ts";
import { buildPlaylist } from "./playlistBuilder.ts";
import { getResumePosition } from "./hlsResume.ts";
import { getStreamStatus } from "../statusEmitter.ts";
import { listDeliveredSizeSources } from "../../config/services/health/sourceHealth.ts";
import { registerConfigChangeHandler } from "../../config/settings/reactivity.ts";
import { resolveChannelCaptureSurface } from "../../config/captureSurface.ts";
import { snapshotStreamSettings } from "../../config/settings/streamSettings.ts";
import { spawn } from "node:child_process";
import { buffer as streamToBuffer } from "node:stream/consumers";
import { systemClock } from "homebridge-plugin-utils";

/* When a client requests an HLS playlist for a channel that is still starting up, PrismCast returns a startup playlist immediately to prevent HTTP timeouts. Channels
 * DVR requires at least one segment in the playlist - an empty playlist is rejected with "Playlist had no segments." This module generates one pass of
 * black+silence fMP4, PREROLL_PASS_SEGMENTS segments at the stream's segment duration, splits it into individual segments with naturally monotonic PTS, and
 * serves them via global routes so the startup playlist can reference valid media content.
 *
 * Each preroll variant is identified by a PrerollVariantKey: the capture codec it is encoded in, the surface's width and height, its keyframe cadence and the
 * level it declares. Matching the key to what capture produces keeps the preroll-to-live boundary free of a cross-codec discontinuity, which would force a decoder
 * reinitialization, of a resolution step, and of a change in the profile, the level or the group of pictures: the cadence is the stream's segment duration, as
 * the capture's keyframe interval is, and the profile and level are the ones codec.ts states for the capture, so the preroll and the live capture agree by
 * construction.
 * prerollVariantId() is the key's one spelling with the pass's segment count: the variant cache's key and, under /preroll/, the variant's URL path, so each URL
 * names exactly one variant and a client's day-long cache of one surface's init segment, or of a segment a pass of another length encoded, is never reused for
 * another.
 *
 * Every variant is generated through one scheduler, ensurePrerollVariant(). An ask for a variant already queued or encoding joins that encode, and queued variants
 * start in priority order, the preset's surface first. An encode starts only once every capture stream has settled - been live for PREROLL_SETTLE_MS and reported
 * healthy - because a tune is a capture's heavy phase; beside settled captures encodes start one at a time, and with no capture stream registered
 * PREROLL_ENCODE_CONCURRENCY encodes run at once. Before the server comes up, boot asks for the preset's variants - the baseline codec's, and the effective capture
 * codec's as well when it is not the baseline (the user allows it AND the GPU supports its hardware encoding) - and waits for exactly those, so restart time never
 * grows with the set of variants. Once the server is up, boot asks through ensureLearnedPrerollVariants(), without waiting on them, for the variants of every
 * source with a learned size whose surface is not the preset's own - a fit beneath the preset, the smallest preset's floor beneath a larger preset among them -
 * so a stream tuning such a source finds its own variant. A save that changes the preset, the codec allowlist or the capture-at-preset setting asks for the
 * candidate's preset variants and those learned sources' variants the same way, through the settings handler this module registers, and so does a save that
 * changes the segment duration, the frame rate or the video bitrate, which move the cadence or the level a new stream's variant carries. A stream whose exact
 * variant is not ready takes the nearest ready one through choosePrerollVariant(). Reads never generate: the accessors, the chooser and the routes start no encode.
 *
 * Preroll encodes with the bundled ffmpeg-for-homebridge binary when it is usable, because its encoder set is known to include libx265, and with an ffmpeg from
 * the system PATH otherwise. It never uses the Channels DVR FFmpeg, whose minimal encoder set may lack HEVC support.
 *
 * The preroll playlist is served progressively - segments are revealed over time based on the time elapsed on the stream clock's monotonic reading, simulating a
 * live stream, so a step of the time of day neither jumps the reveal nor sends its media sequence back. The client polls for updates, sees new segments appear,
 * and keeps playing without stalling for the full duration of the tune and the wait for live content's first segment. A tune that outlasts one pass through the
 * variant's segments loops it: an index past the last segment names that segment's pass-relative copy, served with each track's timestamps moved past every pass
 * before it, so the client sees one timeline however many passes the tune takes. When real content arrives, the fMP4 segmenter's composite playlist takes over,
 * including preroll entries in its sliding window during the transition. As real segments accumulate, preroll entries fall off the window and the playlist
 * becomes purely live content.
 */

// The segments one pass of preroll content holds: the one value the encode's length and every segment URL's pass component are spelled from, so a cached
// segment of a pass of another length is never served beside this one. It is one by design rather than a tunable. The switch to live falls on the reveal's next
// segment without a skip only where the placeholder's audio and video end together, which a pass of one segment gives at every segment and every cadence, and
// inside a longer pass the tracks end together only at some segments, so the switch would round past segments a client was already shown.
const PREROLL_PASS_SEGMENTS = 1;

// The segments the placeholder playlist lists: revealed at once on the first request, and the reveal's last this many on every request after, whichever passes
// they come from. The HLS spec (RFC 8216 Section 6.3.3) says a client should start playback 3 target durations from the end of a live playlist, so 4 segments gives
// the client 3 playable segments plus one buffer.
const PREROLL_INITIAL_WINDOW = 4;

// Deadline for a single preroll variant's encode, so a wedged FFmpeg can neither hold its scheduler slot indefinitely nor hold the boot, which waits on the preset's
// variants before the HTTP listener comes up. The slowest legitimate encode (libx265's slow preset at the largest surfaces on weak hardware) plausibly takes tens of
// seconds, so the deadline sits well above that: firing early costs only that variant on a machine that was going to struggle anyway, and firing late still bounds a
// hung encode at a minute. The boot's variants encode side by side under PREROLL_ENCODE_CONCURRENCY, so the worst pathological boot delay is one deadline before the
// server continues preroll-free.
const PREROLL_GENERATION_TIMEOUT_MS = 60000;

// The most preroll encodes that run at once while no capture stream is registered, across every ask. Each FFmpeg encode is itself multithreaded, so a small cap
// keeps a burst of new variants from saturating the machine while still admitting the boot's baseline and effective-codec variants together. While any capture
// stream is registered the scheduler starts one encode at a time instead, and only once every capture has settled, so a settled capture shares the machine with a
// single new encode.
const PREROLL_ENCODE_CONCURRENCY = 2;

// How long a capture stream has been live before the scheduler counts it settled. A tune and the minutes after it are a capture's heavy phase - the page loads,
// the player buffers and adapts, the encoder ramps - and an FFmpeg encode competing with that phase for CPU is what turns a slow tune into a failed one, so an
// encode waits until every capture stream has been live this long and reports healthy, and a settled recording then shares the machine with one encode at a time.
const PREROLL_SETTLE_MS = 120000;

// The key the scheduler's one settle timer is armed under, so a later deferral replaces the armed timer rather than adding a second.
const PREROLL_SETTLE_TIMER = "settle";

// The surfaces whose variants are generated directly after the preset's, in this order, ahead of every other surface by ascending area. They are the standard HD
// sizes, the ones a stream fitted to its source is likeliest to ask for, so ranking them early shortens the wait for the most fitted tunes.
const PREROLL_PRIORITY_SURFACES: readonly PixelSize[] = [ { height: 720, width: 1280 }, { height: 1080, width: 1920 } ];

// The preroll's source frame rate. The lavfi source runs at this constant rate, so a variant's group of pictures in frames is its cadence times this rate.
const PREROLL_FRAME_RATE = 30;

/* The video encoder arguments for each capture codec's preroll variant, less the profile and the level, which getCaptureProfileArguments() declares from the
 * capture's own profile and the variant's level. The table is keyed by the codec union, so the compiler holds every recognized codec to its own encoder arguments:
 * a codec added to the recognized list does not compile until its preroll variant can be encoded.
 */
const PREROLL_VIDEO_ARGUMENTS: Readonly<Record<CaptureCodec, readonly string[]>> = {

  // Slow preset and CRF 18 produce higher quality - acceptable for a short duration of simple content generated once per variant and cached for the process's life.
  h264: [ "-c:v", "libx264", "-preset", "slow", "-tune", "stillimage", "-pix_fmt", "yuv420p", "-crf", "18" ],

  // The libx265 encoder does not support the -tune stillimage option (libx264-specific), so we omit it. The -tag:v hvc1 flag ensures the output uses the hvc1 box
  // type, the sample entry the capture's muxer writes, rather than libx265's default hev1.
  hevc: [ "-c:v", "libx265", "-preset", "slow", "-pix_fmt", "yuv420p", "-crf", "18", "-tag:v", "hvc1" ]
};

// The libx265 parameters an HEVC variant's encode joins after the level and tier its profile declares. A black placeholder has no real scene cut, so its keyframes
// are its cadence alone, and a keyframe libx265 cuts of its own would split a segment off the cadence. libx264 cuts no keyframe of its own on the black source, so
// these are HEVC's alone.
const PREROLL_X265_PARAMETERS: readonly string[] = ["scenecut=0"];

/**
 * Identifies one preroll variant: the capture codec it is encoded in, the surface it is encoded at, its keyframe cadence and the level it declares. The surface
 * is held as numbers, so the chooser and the priority order compare areas directly, prerollKeyFor() is the key's one constructor, and prerollVariantId() is the
 * key's one spelling as a string.
 */
export interface PrerollVariantKey extends PixelSize {

  // The variant's keyframe cadence in whole seconds, the keyframe interval keyFrameIntervalSecondsFor() answers for the stream's segment duration.
  readonly cadence: number;

  // The capture codec the variant is encoded in.
  readonly codec: CaptureCodec;

  // The level the variant declares, in the derivation's decimal form ("4.2"): the level the capture derives for the surface at the stream's frame rate and bitrate.
  readonly level: string;
}

/**
 * One generated preroll variant: the key it was encoded for, its complete set of buffers (init segment + media segments), each media segment's duration, its pass
 * span and each track's timescale. The pass span is the longest track's span across every media segment, in seconds, and a later pass's copy of a segment moves
 * every track by it, in the track's own timescale, once for each pass before it.
 */
interface PrerollVariant {

  durations: number[];
  initSegment: Buffer;
  readonly key: PrerollVariantKey;
  mediaSegments: Buffer[];
  readonly passSpanSec: number;
  readonly trackTimescales: ReadonlyMap<number, number>;
}

// Ready preroll variants keyed by prerollVariantId(). A variant is stored only once its encode completes, and is never evicted: clients cache preroll for a day, so a
// URL must serve the same bytes for the process's life. The set stays bounded at one variant per recognized codec for each distinct surface, cadence and level
// streams are captured at, and each variant holds one pass of black and silence.
const prerollVariants = new Map<string, PrerollVariant>();

// The file extension of every preroll media segment. The entries build their URLs with it and the segment route accepts exactly it, so a URL a playlist names is
// always one the route serves.
const PREROLL_SEGMENT_EXTENSION = ".m4s";

/**
 * How preroll generation reaches FFmpeg: resolving the binary to encode with, and running one encode to completion. ensurePrerollVariant and generatePreroll take it
 * as a defaulted parameter wired to the real resolver and spawnAndCollect, the way the FFmpeg context is injected, so a test drives the resolve, split and store
 * path with a synthetic encoder in place of a real FFmpeg.
 */
export interface PrerollEncoder {

  // Resolves the FFmpeg binary to encode with, or undefined when none is usable.
  readonly resolve: () => Promise<string | undefined>;

  // Runs one encode with the given binary and arguments, resolving with its complete output.
  readonly run: (ffmpegBin: string, args: string[]) => Promise<Buffer>;
}

// The production encoder. Each encode resolves the binary through the memoized resolver, so only the first encode of the process probes for it.
const DEFAULT_PREROLL_ENCODER: PrerollEncoder = { resolve: resolvePrerollFFmpegPath, run: spawnAndCollect };

// Variant Keys.

/**
 * Returns a variant key's one spelling as a string, "codec/WxH/cadence/level/pass", the pass being the segments one pass holds: the variant cache's key and,
 * under /preroll/, the variant's URL path. Spelling the cache key and the path from here keeps the cache, the routes and the playlist entries from ever
 * disagreeing about which variant a URL names, and the pass in the path changes every URL when a pass's length does.
 * @param key - The variant key.
 * @returns The variant's id.
 */
export function prerollVariantId(key: PrerollVariantKey): string {

  return key.codec + "/" + formatResolution(key.width, key.height) + "/" + String(key.cadence) + "/" + key.level + "/" + String(PREROLL_PASS_SEGMENTS);
}

/**
 * Returns the key of a codec's variant at a surface under a stream's settings, the key's one constructor. The cadence is the keyframe interval the settings'
 * segment duration derives and the level the one the capture derives for the surface at the settings' frame rate and video bitrate, so the variant a stream asks
 * for is the one that agrees with its capture. The key takes the surface's width and height and nothing else, so a capture surface carrying the reason it has
 * its size never carries that reason into a key.
 * @param options - The codec, the settings and the surface the variant is for.
 * @param options.codec - The capture codec the variant is encoded in.
 * @param options.settings - The stream settings whose segment duration, frame rate and video bitrate decide the cadence and the level.
 * @param options.surface - The surface the variant is encoded at.
 * @returns The variant's key.
 */
export function prerollKeyFor({ codec, settings, surface }: { codec: CaptureCodec; settings: StreamSettings; surface: PixelSize }): PrerollVariantKey {

  const level = deriveCodecLevel(codec, { bitrate: settings.videoBitsPerSecond, frameRate: settings.frameRate, height: surface.height, width: surface.width });

  return { cadence: keyFrameIntervalSecondsFor(settings.segmentDuration), codec, height: surface.height, level: level.decimal, width: surface.width };
}

/**
 * Returns the keys of the variants a surface wants under a stream's settings: the baseline codec's variant, so a preroll stays available even when another codec's
 * variant fails to encode, and the effective capture codec's as well when it is not the baseline (the settings' allowlist allows it AND the GPU supports its
 * hardware encoding), so the preroll matches the capture codec at the preroll-to-live boundary. The preset's variants and each fitted surface's are spelled here
 * alone, so every ask names the same set for a surface.
 * @param options - The settings whose allowlist names the codecs, and the surface the variants are encoded at.
 * @param options.settings - The stream settings whose capture codec allowlist decides the effective codec.
 * @param options.surface - The surface the variants are encoded at.
 * @returns The baseline codec's key, followed by the effective codec's when it differs.
 */
export function prerollKeysForSurface({ settings, surface }: { settings: StreamSettings; surface: PixelSize }): PrerollVariantKey[] {

  const keys = [prerollKeyFor({ codec: CAPTURE_BASELINE_CODEC, settings, surface })];
  const effectiveCodec = getEffectiveCaptureCodec(settings.captureCodecs);

  if(effectiveCodec !== CAPTURE_BASELINE_CODEC) {

    keys.push(prerollKeyFor({ codec: effectiveCodec, settings, surface }));
  }

  return keys;
}

// Public Accessors.

/**
 * Returns true when the specified preroll variant has been generated and is ready to serve.
 * @param key - The preroll variant to check.
 */
export function isPrerollReady(key: PrerollVariantKey): boolean {

  const variant = prerollVariants.get(prerollVariantId(key));

  return (variant !== undefined) && (variant.mediaSegments.length > 0);
}

/**
 * Returns true when any preroll variant is ready, whatever its codec and surface. A variant is stored only once its encode produced media and is never evicted, and
 * the chooser falls back to any ready variant, so a stream registration this answer admits always finds a variant to serve.
 * @returns True when at least one variant is ready.
 */
export function hasAnyPrerollVariant(): boolean {

  return prerollVariants.size > 0;
}

/**
 * Returns the number of preroll segments one pass of the specified variant holds: the count the reveal and the loop read every index modulo, and the one the
 * switch to live rounds its boundary up to a whole pass of.
 * @param key - The preroll variant.
 * @returns The count of preroll media segments.
 */
export function getPrerollSegmentCount(key: PrerollVariantKey): number {

  return prerollVariants.get(prerollVariantId(key))?.mediaSegments.length ?? 0;
}

/**
 * Returns the duration of a specific preroll segment in seconds. Used by the segmenter's generatePlaylist() for EXTINF values when preroll entries are in the sliding
 * window. An index past the variant's last segment names that segment in a later pass of the loop, so the index is read modulo the variant's segment count.
 * @param key - The preroll variant.
 * @param index - The zero-based segment index, any pass's.
 * @returns The segment duration in seconds.
 */
export function getPrerollSegmentDuration(key: PrerollVariantKey, index: number): number {

  const variant = prerollVariants.get(prerollVariantId(key));

  return variant?.durations[index % variant.mediaSegments.length] ?? 2;
}

/**
 * Returns the total duration in seconds of a run of preroll segments from the first: the whole passes of the loop the run holds times the variant's pass span, its
 * longest track's span. The total is the media timeline's, which the playlist's rounded segment durations need not sum to. Used by the fmp4Segmenter to compute PTS
 * offsets that make the capture's real content timestamps continue from where the preroll ended, eliminating the PTS discontinuity at the preroll-to-live boundary, which
 * falls after the passes the stream's placeholder played.
 * @param key - The preroll variant.
 * @param segmentCount - How many segments the run holds, whole passes as the boundary always is. Defaults to one pass, the variant's own segment count.
 * @returns The passes' span in seconds.
 */
export function getPrerollTotalDurationSec(key: PrerollVariantKey, segmentCount?: number): number {

  const variant = prerollVariants.get(prerollVariantId(key));

  if(!variant) {

    return 0;
  }

  return variant.passSpanSec * ((segmentCount ?? variant.mediaSegments.length) / variant.mediaSegments.length);
}

/**
 * Returns the maximum duration across all preroll segments for the specified variant, rounded to the nearest second: the standalone preroll playlist's
 * TARGETDURATION, built by generatePrerollPlaylist. RFC 8216 bounds each segment's duration rounded to the nearest second by the target duration, so a segment a
 * real encode runs a fraction past its cadence declares the cadence itself, the target duration the capture's own playlist declares, and the playlist's
 * PREROLL_INITIAL_WINDOW entries never span less than the three target durations RFC 8216 holds a live playlist to, at any cadence.
 * @param key - The preroll variant.
 * @returns The maximum preroll segment duration, rounded to the nearest second.
 */
export function getPrerollMaxDuration(key: PrerollVariantKey): number {

  const variant = prerollVariants.get(prerollVariantId(key));

  if(!variant || (variant.durations.length === 0)) {

    return 2;
  }

  let max = 0;

  for(const duration of variant.durations) {

    if(duration > max) {

      max = duration;
    }
  }

  return Math.round(max);
}

/**
 * Chooses the ready variant a new stream takes, preferring the given key. The preferred variant itself when it is ready; otherwise the nearest ready variant of
 * the same codec, one of the stream's own cadence and level ahead of any other, because a codec change at the preroll-to-live boundary forces a decoder
 * reinitialization; otherwise another codec's ready variant, in the recognized codecs' order, at the preferred surface first and the nearest surface after,
 * whatever its cadence and level, a level being specific to its codec. A preroll's segments are self-contained and the playlist's target duration covers either
 * cadence, so any ready variant is better than none, and null means nothing is ready at all - the case hasAnyPrerollVariant() rules out before a stream takes the
 * preroll path.
 * @param preferred - The variant the stream would ideally take.
 * @returns The variant to serve, or null when no variant is ready.
 */
export function choosePrerollVariant(preferred: PrerollVariantKey): Nullable<PrerollVariantKey> {

  if(isPrerollReady(preferred)) {

    return preferred;
  }

  const sameCodec = findNearestReadyVariant(preferred, (key) => key.codec === preferred.codec);

  if(sameCodec) {

    return sameCodec;
  }

  const otherCodecs = RECOGNIZED_CODECS.filter((codec) => codec !== preferred.codec);

  for(const codec of otherCodecs) {

    const atSurface = findNearestReadyVariant(preferred, (key) => (key.codec === codec) && sameSize(key, preferred));

    if(atSurface) {

      return atSurface;
    }
  }

  for(const codec of otherCodecs) {

    const nearest = findNearestReadyVariant(preferred, (key) => key.codec === codec);

    if(nearest) {

      return nearest;
    }
  }

  return null;
}

/**
 * Returns the ready variant among those a filter admits that is nearest the target, or null when the filter admits none. A variant of the target's own codec,
 * cadence and level ranks ahead of every other, and within a tier the nearer surface in pixel area ranks first. Every remaining tie is broken by the variant's own
 * values - the larger surface, the wider one, the nearer cadence and then the higher level - so the answer never depends on the order the variants finished
 * encoding.
 * @param target - The variant the answer should be nearest.
 * @param admits - Whether a ready variant is a candidate.
 * @returns The nearest admitted ready variant, or null.
 */
function findNearestReadyVariant(target: PrerollVariantKey, admits: (key: PrerollVariantKey) => boolean): Nullable<PrerollVariantKey> {

  const targetArea = pixelArea(target);
  const isOwn = (key: PrerollVariantKey): boolean => (key.codec === target.codec) && (key.cadence === target.cadence) && (key.level === target.level);

  // Negative when the first key is the better answer.
  const compare = (a: PrerollVariantKey, b: PrerollVariantKey): number => (Number(isOwn(b)) - Number(isOwn(a))) ||
    (Math.abs(pixelArea(a) - targetArea) - Math.abs(pixelArea(b) - targetArea)) || (pixelArea(b) - pixelArea(a)) || (b.width - a.width) ||
    (Math.abs(a.cadence - target.cadence) - Math.abs(b.cadence - target.cadence)) || (b.cadence - a.cadence) || (Number(b.level) - Number(a.level));

  let nearest: Nullable<PrerollVariantKey> = null;

  for(const { key } of prerollVariants.values()) {

    if(admits(key) && (!nearest || (compare(key, nearest) < 0))) {

      nearest = key;
    }
  }

  return nearest;
}

// Preroll Scheduler.

/**
 * One ask waiting for an encode slot: the variant to generate, the encoder to generate it with, and the settle of the promise every asker of the variant shares.
 */
interface PrerollAsk {

  readonly encoder: PrerollEncoder;
  readonly key: PrerollVariantKey;
  readonly settle: (ready: boolean) => void;
}

// Every ask not yet settled, queued or encoding, keyed by prerollVariantId(), so a second ask for a variant joins the first one's promise rather than encoding again.
const prerollAsksInFlight = new Map<string, Promise<boolean>>();

// The asks waiting for an encode slot. Each drain ranks them before it starts any, so their arrival order carries no meaning.
const queuedPrerollAsks: PrerollAsk[] = [];

// How many encodes are running, across every ask.
let runningPrerollEncodes = 0;

/**
 * Ensures a preroll variant is generated, resolving true once it is ready and false when no FFmpeg is available, its encode fails, or its output carries no media.
 * An ask for a ready variant resolves true at once and an ask for a variant already queued or encoding joins that ask, so concurrent callers share one encode. Any
 * other ask joins the queue, which starts it once a slot is free and no queued variant ranks above it. A failed ask stores nothing and leaves nothing behind, so a
 * later ask for the same variant encodes again.
 * @param key - The variant to generate.
 * @param encoder - How the binary is resolved and the encode is run. Defaults to the memoized resolver and spawnAndCollect. An ask that joins another encodes with the
 *   first asker's encoder.
 * @returns Whether the variant is ready.
 */
export async function ensurePrerollVariant(key: PrerollVariantKey, encoder: PrerollEncoder = DEFAULT_PREROLL_ENCODER): Promise<boolean> {

  if(isPrerollReady(key)) {

    return true;
  }

  const id = prerollVariantId(key);
  const inFlight = prerollAsksInFlight.get(id);

  if(inFlight) {

    return inFlight;
  }

  const { promise, resolve } = Promise.withResolvers<boolean>();

  prerollAsksInFlight.set(id, promise);
  queuedPrerollAsks.push({ encoder, key, settle: resolve });
  drainPrerollQueue();

  return promise;
}

/**
 * Starts queued asks, best-ranked first, once every capture stream has settled: one encode at a time while any capture stream is registered, and up to
 * PREROLL_ENCODE_CONCURRENCY with none. A capture stream has settled once it has been live for PREROLL_SETTLE_MS and its status reads healthy; one with no status
 * yet, a pending entry whose setup has not completed, has not. While any has not, the drain starts nothing and arms the one settle timer to look again: at the
 * earliest instant a capture stream younger than the settle period reaches it, or one settle period on when every capture stream is past that age and one is not
 * healthy, so a stream's recovery is noticed without the scheduler watching its status. A native stream is not a capture and never holds the scheduler back.
 *
 * The drain runs whenever an ask arrives, an encode settles, the settle timer fires, or drainPrerollEncodes() reports a capture stream leaving the registry or
 * turning native, so a deferred ask starts the moment the gate opens and a slot that frees goes to the best-ranked waiting ask rather than the oldest. A running
 * encode is never cancelled: a capture stream registering mid-encode holds back only the asks still queued. Nothing starts once graceful shutdown has begun, since
 * the process is about to exit and an encode would only carry its FFmpeg child into the exit. The ranking reads the preset at each drain, so it follows the preset in
 * force when a slot frees rather than the one in force when an ask was queued.
 *
 * That read is the one deliberate read of the running configuration a stream module keeps outside the snapshot's builder. The scheduler ranks the queue by the
 * preset a stream registering at that instant would get, which is the running configuration's, and the scheduler is no stream, so the next-stream promise - a save
 * never reaches a running stream - is not what the read touches. A configuration handler runs before its save commits, so a drain inside the preroll settings
 * handler's own call ranks by the preset still in force; that is harmless, because the asks it queues are ranked again at the drain each freed slot runs.
 */
function drainPrerollQueue(): void {

  if(isGracefulShutdown()) {

    return;
  }

  // With nothing queued there is nothing to start, and no reason to look again.
  if(queuedPrerollAsks.length === 0) {

    getStreamTimers().clear(PREROLL_SETTLE_TIMER);

    return;
  }

  // The stream clock's monotonic reading, the timeline every capture stream's start is read on, so a step of the time of day moves no stream's settle.
  const now = getStreamClock().monotonic();
  const captures = getAllStreams().filter((entry) => isCaptureIdentity(entry));
  const recheckAt = nextSettleCheck({ captures, now });

  if(recheckAt !== null) {

    getStreamTimers().setTimeout(PREROLL_SETTLE_TIMER, (): void => { drainPrerollQueue(); }, recheckAt - now);

    return;
  }

  getStreamTimers().clear(PREROLL_SETTLE_TIMER);

  const limit = (captures.length > 0) ? 1 : PREROLL_ENCODE_CONCURRENCY;
  const preset = getPresetViewport(CONFIG);

  queuedPrerollAsks.sort((a, b) => comparePrerollPriority(a.key, b.key, preset));

  /* An encode is the process's work rather than any stream's, so each one starts outside any stream context. The drain runs in whichever caller's context asked
   * for an encode or re-armed the drain - a stream's delivered-size recorder, the tune whose browser launch the ready observer follows, a stream's termination, or the
   * settle timer, which carries the context of the drain that armed it - and an encode started there would log under that stream. The asks themselves stay the
   * asker's, so only the encode leaves the context.
   */
  while(runningPrerollEncodes < limit) {

    const ask = queuedPrerollAsks.shift();

    if(!ask) {

      return;
    }

    runningPrerollEncodes++;
    void runOutsideStreamContext(async () => runPrerollAsk(ask));
  }
}

/**
 * Returns the instant the settle gate should look again, or null when every capture stream has settled. A capture stream younger than PREROLL_SETTLE_MS is
 * unsettled until it reaches that age, so the earliest such instant is when the gate can next open. When every capture stream is past that age, one whose status
 * is missing or not healthy holds the gate until its health changes, which no event reports to the scheduler, so the gate looks again one settle period on.
 * @param options - The capture streams the gate reads and the reading it reads them at.
 * @param options.captures - The capture streams in the registry.
 * @param options.now - The stream clock's monotonic reading, which each capture stream's monotonic start is read against.
 * @returns The monotonic reading to look again at, or null when the gate is open.
 */
function nextSettleCheck({ captures, now }: { captures: readonly StreamRegistryEntry[]; now: number }): Nullable<number> {

  let earliestSettle: Nullable<number> = null;
  let unhealthy = false;

  for(const entry of captures) {

    const settlesAt = entry.startMonotonic + PREROLL_SETTLE_MS;

    if(now < settlesAt) {

      earliestSettle = Math.min(earliestSettle ?? settlesAt, settlesAt);

      continue;
    }

    if(getStreamStatus(entry.id)?.health !== "healthy") {

      unhealthy = true;
    }
  }

  if(earliestSettle !== null) {

    return earliestSettle;
  }

  return unhealthy ? (now + PREROLL_SETTLE_MS) : null;
}

/**
 * Runs the scheduler's drain for an event outside it that can open the settle gate: a capture stream leaving the registry, or turning native. Each can leave
 * every remaining capture stream settled, or none registered at all, so an ask the gate deferred starts at that moment rather than when the settle timer next
 * fires. Safe to call at any time: with nothing queued it starts nothing.
 */
export function drainPrerollEncodes(): void {

  drainPrerollQueue();
}

/**
 * Runs one dequeued ask's encode, then frees its slot and its in-flight entry, settles the promise every asker of the variant shares, and drains the queue so the
 * freed slot goes to the best-ranked waiting ask. A failed encode leaves no in-flight entry behind, which is what lets a later ask for the variant encode again.
 * @param ask - The ask to run.
 */
async function runPrerollAsk(ask: PrerollAsk): Promise<void> {

  const ready = await generateVariant(ask.key, ask.encoder);

  runningPrerollEncodes--;
  prerollAsksInFlight.delete(prerollVariantId(ask.key));
  ask.settle(ready);
  drainPrerollQueue();
}

/**
 * Orders variant keys for generation, negative when the first should start before the second. The preset's surface leads, then each of PREROLL_PRIORITY_SURFACES in turn,
 * then every other surface by ascending area, the smaller surfaces being the faster encodes. Within one surface the baseline codec's variant precedes any other
 * codec's, since the baseline is the codec every capture can fall back to.
 * @param a - The first key.
 * @param b - The second key.
 * @param preset - The configured quality preset's surface.
 * @returns A negative number, zero, or a positive number, as Array.prototype.sort reads it.
 */
function comparePrerollPriority(a: PrerollVariantKey, b: PrerollVariantKey, preset: PixelSize): number {

  // The preset's surface is the first tier, each priority surface the next in turn, and every other surface shares the last.
  const tier = (key: PrerollVariantKey): number => {

    if(sameSize(key, preset)) {

      return 0;
    }

    const index = PREROLL_PRIORITY_SURFACES.findIndex((surface) => sameSize(surface, key));

    return (index === -1) ? (PREROLL_PRIORITY_SURFACES.length + 1) : (index + 1);
  };

  // Within one surface the baseline ranks first, and any other codec follows in the recognized codecs' order.
  const codecRank = (codec: CaptureCodec): number => (codec === CAPTURE_BASELINE_CODEC) ? -1 : RECOGNIZED_CODECS.indexOf(codec);

  // The width tells apart distinct surfaces of equal area, so the baseline-first rule only ever compares codecs at one surface.
  return (tier(a) - tier(b)) || (pixelArea(a) - pixelArea(b)) || (a.width - b.width) || (codecRank(a.codec) - codecRank(b.codec));
}

// Preroll Generation.

/**
 * Generates the preset's preroll variants and waits for exactly those, the preset and the allowlist read from the settings it is handed: the running
 * configuration's at boot, and a save's candidate when the preroll settings handler asks. The keys are prerollKeysForSurface()'s at the preset's surface: the
 * baseline codec's variant, so a preroll stays available even when another codec's variant fails to encode, and the effective capture codec's as well when it is
 * not the baseline, so the preroll matches the capture codec at the preroll-to-live boundary. The asks reach the scheduler together and encode side by side when no
 * capture stream is registered, as at boot; a variant at a fitted surface is asked for through ensureLearnedPrerollVariants(), and boot never waits for it.
 *
 * Prefers the bundled ffmpeg-for-homebridge binary, whose encoder set is known to carry libx264 and libx265, and falls back to an ffmpeg on the system PATH when
 * the bundled binary is missing or will not run - the postinstall download that fetches it can fail, and a working system FFmpeg is a better answer than no preroll
 * at all. If no FFmpeg is available or a variant fails, the system degrades gracefully - the blocking stream setup path is used instead. That per-variant degradation
 * is also the safety net for a PATH build that turns out to be missing an encoder, which the bundled binary would have had.
 *
 * The generation runs outside any stream context, because it is the process's work rather than any stream's. The browser's ready observer asks for it after each
 * launch, and a launch is usually requested by a stream's tune, so the call often arrives inside that tune's context...the body leaves it, so neither the
 * missing-FFmpeg warning nor any ask the generation makes is attributed to that tune.
 * @param settings - The settings whose preset and capture codec allowlist name the variants.
 * @param encoder - How the binary is resolved and each encode is run. Defaults to the memoized resolver and spawnAndCollect.
 */
export async function generatePreroll(settings: StreamSettings, encoder: PrerollEncoder = DEFAULT_PREROLL_ENCODER): Promise<void> {

  return runOutsideStreamContext(async () => {

    // A missing FFmpeg is reported once, here, rather than once for each variant the boot would have asked for.
    if(!(await encoder.resolve())) {

      LOG.warn("No FFmpeg is available for preroll generation: neither the bundled binary nor an ffmpeg on the system PATH could be run. Preroll generation is " +
        "skipped, so startup playlists will have no segments.");

      return;
    }

    const keys = prerollKeysForSurface({ settings, surface: getPresetViewportFor(settings.qualityPreset) });

    await Promise.all(keys.map(async (key) => ensurePrerollVariant(key, encoder)));
  });
}

/**
 * Asks the scheduler for the fitted variants of every source with a learned size, so a stream whose capture is fitted beneath the preset finds its own variant
 * ready rather than the nearest one and a resolution step at the preroll-to-live boundary. Each source's surface is the capture-surface decision over the
 * settings it is handed, through resolveChannelCaptureSurface(), the same composition a stream's registration takes, so the variant asked for is the one the next
 * stream tuning that source will want. A source whose surface is the preset's own, because its learned size fills the preset or the capture-at-preset setting
 * forces it, needs no variant of its own, so a variant is asked for wherever a learned source's surface is not the preset's own, the smallest preset's floor
 * beneath a larger preset among them. That is a question of dimensions, so the ask compares the surface with the preset's and never reads its reason.
 * Surfaces shared by several sources are asked for once, and every ask is awaited together, which resolves once each has encoded or failed; callers that do not
 * want to wait void the call. The encoder's binary is resolved before any ask, as generatePreroll() resolves it, so when the settings handler calls
 * generatePreroll() and then this, the candidate preset's asks reach the scheduler first and its preset-first ranking decides who takes a free slot; with no FFmpeg
 * available nothing is asked, the boot's preset generation having already reported it.
 * @param options - Which sources, which settings and which encoder the asks use.
 * @param options.sourceKeys - The keys of the sources whose fitted variants to ask for. Defaults to every source holding delivered-size records.
 * @param options.encoder - How the binary is resolved and each encode is run. Defaults to the memoized resolver and spawnAndCollect.
 * @param options.settings - The settings whose preset, capture-at-preset setting and allowlist decide each surface and its codecs. Defaults to a copy of the
 *   running configuration's, the settings the next stream would register with.
 */
export async function ensureLearnedPrerollVariants({ encoder = DEFAULT_PREROLL_ENCODER, settings = snapshotStreamSettings(CONFIG),
  sourceKeys = listDeliveredSizeSources() }: { encoder?: PrerollEncoder; settings?: StreamSettings; sourceKeys?: Iterable<string> } = {}): Promise<void> {

  if(!(await encoder.resolve())) {

    return;
  }

  const keys = new Map<string, PrerollVariantKey>();
  const preset = getPresetViewportFor(settings.qualityPreset);

  for(const sourceKey of sourceKeys) {

    const surface = resolveChannelCaptureSurface({ settings, sourceKey });

    if(sameSize(surface, preset)) {

      continue;
    }

    for(const key of prerollKeysForSurface({ settings, surface })) {

      keys.set(prerollVariantId(key), key);
    }
  }

  await Promise.all(Array.from(keys.values()).map(async (key) => ensurePrerollVariant(key, encoder)));
}

/* The settings whose save changes the variants a new stream prefers: the preset names their surface and the ceiling of every fitted one, the allowlist their codec,
 * the capture-at-preset setting switches every learned source between its fitted surface and the forced preset, so turning it off makes each learned source's
 * fitted variant wanted again, the segment duration names their cadence, and the frame rate and the video bitrate move the level the capture derives.
 */
const PREROLL_SETTING_PATHS: readonly string[] = [ "hls.segmentDuration", "streaming.captureAtPreset", "streaming.captureCodecs", "streaming.frameRate",
  "streaming.qualityPreset", "streaming.videoBitsPerSecond" ];

/**
 * Builds the configuration handler that asks the scheduler for the variants the streams registering after a save will want, when the save changes one of the settings
 * PREROLL_SETTING_PATHS names: the candidate preset's variants through generatePreroll() and every learned source's fitted variants through
 * ensureLearnedPrerollVariants(), so those streams find their variants ready or encoding. The candidate's settings are copied once and handed to each ask, so the preset
 * and the fitted surfaces are read from one snapshot of the save. Neither ask is awaited, so the save answers without waiting on an encode. A save that touches none of
 * those settings returns at once. Nothing here can fail, so the handler refuses nothing.
 *
 * The module builds the registered handler over the production encoder, and a test builds one over an encoder of its own.
 * @param encoder - How the binary is resolved and each encode is run. Defaults to the memoized resolver and spawnAndCollect.
 * @returns The handler, which takes the changes of the gap routed to it and the candidate, and returns no rejections.
 */
export function createPrerollSettingsHandler(encoder: PrerollEncoder = DEFAULT_PREROLL_ENCODER): ConfigChangeHandler {

  return async (changes: readonly ConfigChange[], next: Readonly<Config>): Promise<readonly ChangeRejection[]> => {

    if(changes.some((change) => PREROLL_SETTING_PATHS.includes(change.path))) {

      const candidate = snapshotStreamSettings(next);

      void generatePreroll(candidate, encoder);
      void ensureLearnedPrerollVariants({ encoder, settings: candidate });
    }

    return [];
  };
}

/**
 * Encodes one preroll variant and stores it in the variant cache, resolving true once it is stored and false when no FFmpeg is available, the encode fails, or its output
 * carries no media segment. It never rejects, so the scheduler always gets its slot back. FFmpeg creates one pass of black frame + silence at the key's surface,
 * PREROLL_PASS_SEGMENTS groups of pictures at its cadence, as fragmented MP4, from shared parameters (input sources, duration, no B-frames, audio codec, fMP4 output
 * flags) combined with the key's codec-specific video encoder arguments, the profile and level the key declares and the group of pictures its cadence names, and the
 * output is split into an init segment (ftyp + moov) and individual media segments (moof + mdat pairs) using the MP4 box parser. Each segment has naturally monotonic PTS
 * because it comes from a continuous FFmpeg encode, and the encode is bounded by the generation deadline.
 * @param key - The variant to encode.
 * @param encoder - How the binary is resolved and the encode is run.
 * @returns Whether the variant was stored.
 */
async function generateVariant(key: PrerollVariantKey, encoder: PrerollEncoder): Promise<boolean> {

  const id = prerollVariantId(key);
  const passSec = String(PREROLL_PASS_SEGMENTS * key.cadence);

  // The group of pictures is the key's cadence in frames at the source's constant rate, so with frag_keyframe each preroll segment is one group at the stream's
  // segment duration, as each of the capture's segments is. No variant encodes B-frames, because the capture's frames present at their decode times: a reorder
  // delay would open the video's decode times ahead of its presentation, which the muxer covers by stretching the audio's first packet, so the audio would run
  // past the video by that delay every pass.
  const args = [
    "-hide_banner", "-nostats", "-loglevel", "warning",
    "-f", "lavfi", "-i", "color=black:size=" + formatResolution(key.width, key.height) + ":rate=" + String(PREROLL_FRAME_RATE) + ":duration=" + passSec,
    "-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
    "-t", passSec,
    ...PREROLL_VIDEO_ARGUMENTS[key.codec],
    ...getCaptureProfileArguments(key.codec, key.level, PREROLL_X265_PARAMETERS),
    "-g", String(Math.round(PREROLL_FRAME_RATE * key.cadence)),
    "-bf", "0",
    "-c:a", "aac", "-b:a", "128000",
    "-f", "mp4",
    "-movflags", "frag_keyframe+empty_moov+default_base_moof+skip_sidx+skip_trailer",
    "-flush_packets", "1",
    "pipe:1"
  ];

  try {

    const ffmpegBin = await encoder.resolve();

    if(!ffmpegBin) {

      LOG.debug("streaming:preroll", "Preroll %s skipped: no FFmpeg is available.", id);

      return false;
    }

    const variant = splitPrerollBuffers(await encoder.run(ffmpegBin, args));

    if(!variant || (variant.mediaSegments.length === 0)) {

      LOG.warn("Preroll %s generation produced incomplete output.", id);

      return false;
    }

    prerollVariants.set(id, { ...variant, key });

    const totalSize = variant.mediaSegments.reduce((sum, seg) => sum + seg.length, 0);

    LOG.debug("streaming:preroll", "Preroll %s ready: %d segments, init=%d bytes, media=%d bytes total.",
      id, variant.mediaSegments.length, variant.initSegment.length, totalSize);

    return true;
  } catch(error) {

    LOG.warn("Preroll %s generation failed: %s.", id, error instanceof Error ? error.message : String(error));

    return false;
  }
}

// Internal Helpers.

/**
 * What a one-shot FFmpeg collection needs beyond the executable and its arguments: how long the child is allowed, and where that deadline's time comes from.
 */
export interface SpawnCollectOptions {

  // The clock the deadline arms on. Defaults to the system clock, so the production caller omits it and a test drives the kill by advancing its own.
  readonly clock?: Clock;

  // Milliseconds the child is allowed before it is killed. Defaults to PREROLL_GENERATION_TIMEOUT_MS.
  readonly timeoutMs?: number;
}

/**
 * Spawns FFmpeg with the given arguments and collects all stdout output into a single Buffer. Used for one-shot operations like preroll generation where the entire
 * output fits in memory. Exported so the deadline and collection semantics can be exercised directly against a Node child process; the production caller omits the
 * options and takes the defaults.
 * @param ffmpegBin - Path to the FFmpeg executable.
 * @param args - FFmpeg command-line arguments.
 * @param options - How long the child is allowed, and the clock that deadline arms on.
 * @returns Promise resolving to the complete stdout output as a Buffer. Rejects when the deadline passes, when the spawn itself fails, when the child exits with a
 *   nonzero code, or when an external signal terminates it.
 */
export async function spawnAndCollect(ffmpegBin: string, args: string[], options: SpawnCollectOptions = {}): Promise<Buffer> {

  const { clock, timeoutMs = PREROLL_GENERATION_TIMEOUT_MS } = options;

  /* The deadline arms on the Clock port and reaches the child through spawn's own signal option, so there is no separate timer to keep correct and no path where
   * the promise settles while the process lives on. SIGKILL rather than SIGTERM because a wedged encoder can ignore SIGTERM, the output is discarded on a timeout
   * anyway, and the encode holds no temp files or child processes needing a graceful teardown.
   */
  const bound = timeoutSignal(timeoutMs, { clock });
  const timeoutMessage = "FFmpeg timed out after " + formatProseDuration(timeoutMs) + " and was killed.";

  const ffmpeg = spawn(ffmpegBin, args, { killSignal: "SIGKILL", signal: bound.signal, stdio: [ "ignore", "pipe", "pipe" ] });

  ffmpeg.stderr.on("data", (data: Buffer) => {

    const message = data.toString().trim();

    if(message.length > 0) {

      LOG.debug("streaming:preroll", "FFmpeg: %s", message);
    }
  });

  // Join stdout collection with the process exit: streamToBuffer resolves when stdout closes, the exit listener decides whether the spawn succeeded, and the abort
  // deadline rejects the pair when FFmpeg hangs.
  // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
  const { promise: exitPromise, resolve: signalExit, reject: signalExitFailure } = Promise.withResolvers<void>();

  // A deadline kill reaches us as an AbortError on the "error" event, and the ordering of that event against "exit" is not contractual, so both listeners consult
  // the signal and translate an aborted spawn into the same timeout failure rather than the platform's abort text or a bare signal name.
  ffmpeg.on("error", (error: Error) => {

    signalExitFailure(bound.signal.aborted ? new Error(timeoutMessage) : error);
  });

  ffmpeg.on("exit", (code, signal) => {

    if(code === 0) {

      signalExit();

      return;
    }

    if(bound.signal.aborted) {

      signalExitFailure(new Error(timeoutMessage));

      return;
    }

    // A signal-killed process reports a null code, so name the signal rather than logging the uninformative "exited with code null". Preroll kills its own FFmpeg
    // in exactly one case, the generation deadline handled above, so any signal reaching this line is an external interruption to a variant's encode and stays a
    // failure named by its signal rather than a graceful stop.
    signalExitFailure(new Error(signal ? ("FFmpeg killed by signal " + signal + ".") : ("FFmpeg exited with code " + String(code) + ".")));
  });

  try {

    const [output] = await Promise.all([ streamToBuffer(ffmpeg.stdout), exitPromise ]);

    return output;
  } finally {

    bound.cancel();
  }
}

/**
 * Splits an fMP4 buffer into an init segment (ftyp + moov) and individual media segments (moof + mdat pairs) using the MP4 box parser. The init segment contains codec
 * configuration needed by the HLS client to initialize its decoder. Each moof+mdat pair becomes a distinct segment buffer with naturally monotonic PTS timestamps.
 *
 * Duration extraction: the moov box is parsed with parseMoovTrackInfo() to get per-track timescales, which the variant keeps. Each moof is then parsed with
 * offsetMoofTimestamps() (with an empty offset map for pure pass-through) to extract per-track trun durations. The maximum duration across tracks (converted to
 * seconds via timescale) becomes the segment's EXTINF duration. Each track's durations summed across the segments are that track's span, and the longest track's
 * span, in seconds, is the pass span, the distance the loop moves every track per pass.
 *
 * @param data - The complete fMP4 output from FFmpeg.
 * @returns The parsed buffers, the segment durations, the pass span (the longest of the tracks' summed durations, in seconds) and each track's timescale, or null
 *   if the output was incomplete.
 */
function splitPrerollBuffers(data: Buffer): Nullable<Omit<PrerollVariant, "key">> {

  const initBoxes: Buffer[] = [];
  const mediaSegments: Buffer[] = [];
  const durations: number[] = [];
  const trackSpans = new Map<number, bigint>();
  const trackTimescales = new Map<number, number>();
  let moovBox: Nullable<Buffer> = null;

  // Accumulator for the current moof+mdat pair. A segment is finalized when the mdat following a moof arrives.
  let pendingMoof: Nullable<Buffer> = null;

  const parser = createMP4BoxParser((box) => {

    if((box.type === "ftyp") || (box.type === "moov")) {

      initBoxes.push(box.data);

      if(box.type === "moov") {

        moovBox = box.data;
      }
    } else if(box.type === "moof") {

      // Start a new segment. If there's an orphaned moof without a following mdat (shouldn't happen with well-formed fMP4), it gets overwritten.
      pendingMoof = box.data;
    } else if(box.type === "mdat") {

      // Finalize the current segment by combining the pending moof with this mdat.
      if(pendingMoof) {

        mediaSegments.push(Buffer.concat([ pendingMoof, box.data ]));
        pendingMoof = null;
      }
    }
  });

  parser.push(data);
  parser.flush();

  if(initBoxes.length === 0) {

    return null;
  }

  const initSegment = Buffer.concat(initBoxes);

  // Extract per-segment durations from the moov timescales and moof trun sample durations. The moov provides the timescale for converting raw sample durations to
  // seconds. Each moof's traf/trun boxes contain the accumulated sample durations for that fragment.
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- moovBox is set inside the parser callback; TS can't track closure mutations.
  if(moovBox && (mediaSegments.length > 0)) {

    const trackInfoMap = parseMoovTrackInfo(moovBox);

    // Build a timescale lookup from trackId to timescale.
    for(const [ trackId, info ] of trackInfoMap) {

      trackTimescales.set(trackId, info.timescale);
    }

    // Extract duration from each segment's moof box. The offsetMoofTimestamps function with an empty offset map acts as a pure reader - it returns per-track
    // durations without modifying the buffer (it writes back the same tfdt values it read since the offset is 0).
    for(const segment of mediaSegments) {

      // The segment buffer is moof+mdat concatenated. The moof is the first box - parse it to find its size.
      if(segment.length < 8) {

        durations.push(2);

        continue;
      }

      const moofSize = segment.readUInt32BE(0);
      const moofData = segment.subarray(0, moofSize);

      // Extract per-track durations from the moof. Take the maximum across tracks and convert to seconds. Each track's durations also sum to its span across the
      // variant, in its own timescale, and the longest of those spans is the pass span.
      const trackResults = offsetMoofTimestamps(moofData, new Map<number, bigint>());

      let maxDurationSec = 0;

      for(const [ trackId, result ] of trackResults) {

        trackSpans.set(trackId, (trackSpans.get(trackId) ?? 0n) + result.duration);

        const timescale = trackTimescales.get(trackId);

        if(timescale && (result.duration > 0n)) {

          const seconds = Number(result.duration) / timescale;

          if(seconds > maxDurationSec) {

            maxDurationSec = seconds;
          }
        }
      }

      // Fall back to 2 seconds if duration extraction failed (shouldn't happen with well-formed FFmpeg output).
      durations.push(maxDurationSec > 0 ? maxDurationSec : 2);
    }
  }

  // One pass's span is its longest track's, so a later pass that moves every track by it opens each track at or after that track's own end in the pass before.
  const passSpanSec = Math.max(0, ...Array.from(trackTimescales, ([ trackId, timescale ]) => Number(trackSpans.get(trackId) ?? 0n) / timescale));

  return { durations, initSegment, mediaSegments, passSpanSec, trackTimescales };
}

// Preroll Compositor.

// Maximum number of preroll entries allowed in a composite playlist window. When the composite playlist first appears, the client may be mid-stream in the progressive
// preroll playlist at a low segment index. Limiting preroll entries forces MEDIA-SEQUENCE past the client's current position, causing it to seek forward to near the
// live edge rather than playing through many seconds of remaining preroll before reaching real content.
const MAX_PREROLL_IN_WINDOW = 3;

/**
 * Options for computing the composite playlist sliding window when preroll is active.
 */
export interface PrerollWindowOptions {

  // The next segment index to be written by the segmenter. The playlist window covers indices [startIndex, currentSegmentIndex).
  currentSegmentIndex: number;

  // Maximum number of segments allowed in the playlist window (CONFIG.hls.maxSegments).
  maxSegments: number;

  // Number of preroll segments preceding real content.
  prerollSegmentCount: number;

  // The index of the first preroll segment: zero for a fresh stream and the resume index for a resumed one, so the window's preroll range is the preroll count's
  // indices from there.
  readonly prerollStartIndex: number;

  // Number of real segments currently stored in the segment Map.
  realSegmentCount: number;
}

/**
 * Computes the sliding window start index for a composite playlist containing both preroll and real segments. The start index is the largest of these
 * constraints: (1) never before the preroll's first index, (2) the standard sliding window rule (current index minus window size), and (3) the preroll cap that
 * limits how many preroll entries appear in the window. The third constraint is the key addition - it prevents clients from playing through many seconds of
 * remaining preroll before reaching live content.
 *
 * @param options - Window computation parameters.
 * @returns The start index for the composite playlist window.
 */
export function computePrerollWindow(options: PrerollWindowOptions): number {

  const totalAvailable = options.prerollSegmentCount + options.realSegmentCount;
  const windowSize = Math.min(totalAvailable, options.maxSegments);

  return Math.max(options.prerollStartIndex, options.currentSegmentIndex - windowSize, options.prerollStartIndex + options.prerollSegmentCount - MAX_PREROLL_IN_WINDOW);
}

/**
 * Options for building preroll segment entries.
 */
export interface PrerollEntryOptions {

  // Base URL for constructing absolute preroll segment URIs (e.g., "http://192.168.1.100:5589").
  baseUrl: string;

  // Total number of preroll segments, every pass of the loop they reach included. Entries are produced for indices in [startIndex, prerollSegmentCount).
  prerollSegmentCount: number;

  // The zero-based preroll index to start from: the composite window's start minus the preroll's first index, so a resumed stream's window maps onto the preroll's
  // own segment numbering.
  startIndex: number;

  // The preroll variant. Its id is the URL path under /preroll/ (e.g., "/preroll/h264/1280x720/2/3.2/1/segment0.m4s"), and its cached durations are the entries'
  // durations.
  variant: PrerollVariantKey;
}

/**
 * Builds an array of playlist segment entries for preroll segments within the given index range. Each entry has an absolute URL pointing to the global /preroll/ route
 * and the duration extracted from the preroll segment cache. The builder sets only the URL and duration, and the caller adds any marker its timeline needs (for
 * example, a resumed stream's opening discontinuity). PROGRAM-DATE-TIME is deliberately left out, because preroll is synthetic placeholder content. An index past
 * the variant's last segment keeps its own number in the URL, which the segment route reads as the pass it belongs to, and takes that segment's duration.
 *
 * @param options - Entry construction parameters.
 * @returns Ordered array of preroll segment entries for the builder.
 */
export function buildPrerollEntries(options: PrerollEntryOptions): PlaylistSegmentEntry[] {

  const entries: PlaylistSegmentEntry[] = [];

  for(let i = options.startIndex; i < options.prerollSegmentCount; i++) {

    entries.push({

      duration: getPrerollSegmentDuration(options.variant, i),
      url: options.baseUrl + "/preroll/" + prerollVariantId(options.variant) + "/segment" + String(i) + PREROLL_SEGMENT_EXTENSION
    });
  }

  return entries;
}

// The route parameters a variant's URL path is matched with, in prerollVariantId()'s order.
const PREROLL_ROUTE_PARAMETERS = ":codec/:surface/:cadence/:level/:pass";

/**
 * Builds the URI of a preroll variant's init segment. This is the one spelling of that path: the startup playlist's map entry, the composite playlists the capture
 * segmenter and the native proxy build while preroll entries are in their window, and the init route itself all take it from here.
 * @param baseUrl - The server's external URL (e.g., "http://192.168.1.100:5589"), or the empty string for the route's own path.
 * @param variant - The preroll variant, or the route's parameters.
 * @returns The init segment's URI.
 */
export function buildPrerollInitUri(baseUrl: string, variant: PrerollVariantKey | typeof PREROLL_ROUTE_PARAMETERS): string {

  return baseUrl + "/preroll/" + ((typeof variant === "string") ? variant : prerollVariantId(variant)) + "/init.mp4";
}

/**
 * Computes how many segments should be revealed given the elapsed time and a variant's segment durations. This is the pure reveal math, isolated from the
 * prerollVariants cache and from the clock so it can be exercised directly with plain arguments - no seeded variant, no timer mocking required. The initial window
 * (initialWindow segments) is revealed immediately so the client has enough content to begin playback per the HLS 3-from-end rule. Additional segments are revealed
 * one at a time as time passes - a segment beyond the initial window appears once elapsed time reaches the summed duration of the segments past the
 * initial window up to and including itself.
 *
 * The reveal loops past the variant's last segment up to its limit, each index past the last naming a segment of a later pass, so its duration is read modulo the
 * segment count. A looping stream reveals without a limit, Number.POSITIVE_INFINITY, until its switch to live sets a boundary, and every duration the split
 * stores is positive, so an unlimited reveal still ends at the elapsed time.
 *
 * @param totalSegments - The number of segments one pass holds (from variant.mediaSegments.length), the count every index is read modulo. Distinct from
 *   durations.length - the durations array is tracked separately and may differ in length.
 * @param durations - Per-segment duration in seconds (from variant.durations). A missing entry at a given index falls back to 2 seconds.
 * @param elapsedSec - Elapsed time in seconds since the preroll began, a difference of monotonic readings. May be negative if the start is in the future.
 * @param limit - The most segments ever revealed, any number of passes, Number.POSITIVE_INFINITY for no limit. Defaults to one pass.
 * @param initialWindow - Number of segments revealed immediately, regardless of elapsed time. Defaults to PREROLL_INITIAL_WINDOW.
 * @returns The number of segments to reveal.
 */
export function computeReveal(totalSegments: number, durations: readonly number[], elapsedSec: number, limit = totalSegments,
  initialWindow = PREROLL_INITIAL_WINDOW): number {

  // A variant with no segments has nothing to reveal, and every index below is read modulo the count.
  if(totalSegments === 0) {

    return 0;
  }

  // The initial window counts segments across passes, as the rest of the reveal does, so a pass shorter than the window takes nothing from it.
  const firstReveal = Math.min(initialWindow, limit);
  let revealCount = firstReveal;

  // Compute the total duration of the initial window. Segments beyond the initial window are revealed progressively - each one becomes visible once elapsed time
  // reaches the summed duration of the segments past the initial window up to and including itself. The initial window's own duration is excluded from that sum
  // because those segments were available from the start.
  let initialWindowDuration = 0;

  for(let i = 0; i < firstReveal; i++) {

    initialWindowDuration += durations[i] ?? 2;
  }

  let cumulativeDuration = initialWindowDuration;

  for(let i = firstReveal; i < limit; i++) {

    cumulativeDuration += durations[i % totalSegments] ?? 2;

    if(elapsedSec < (cumulativeDuration - initialWindowDuration)) {

      break;
    }

    revealCount = i + 1;
  }

  return revealCount;
}

/**
 * The inputs the progressive reveal is computed from. Named members rather than positional arguments because two of them are adjacent monotonic readings, which
 * a positional call could transpose without the compiler noticing.
 */
export interface ProgressiveRevealOptions {

  // The most segments the reveal reaches, any number of passes: Number.POSITIVE_INFINITY while the stream's placeholder loops, and the boundary its switch to
  // live set after. Absent, the reveal stops at the end of one pass.
  readonly limit?: number;

  // The stream clock's monotonic reading, in milliseconds, at the poll the reveal is being computed for.
  readonly now: number;

  // The stream clock's monotonic reading, in milliseconds, at the instant the preroll began.
  readonly prerollStartTime: number;

  // The preroll variant.
  readonly variant: PrerollVariantKey;
}

/**
 * Computes how many preroll segments should be visible based on the time elapsed since the preroll started. Thin adapter over computeReveal: looks up the cached
 * variant, converts the poll's and the start's monotonic readings into elapsed seconds, and delegates the reveal math.
 *
 * @param options - See ProgressiveRevealOptions.
 * @returns The number of preroll segments to reveal.
 */
export function computeProgressiveReveal(options: ProgressiveRevealOptions): number {

  const { now, prerollStartTime } = options;
  const variant = prerollVariants.get(prerollVariantId(options.variant));

  if(!variant) {

    return 0;
  }

  const elapsedSec = (now - prerollStartTime) / 1000;

  return computeReveal(variant.mediaSegments.length, variant.durations, elapsedSec, options.limit);
}

/**
 * Returns how far a stream's standalone preroll playlist reveals: without limit while the placeholder loops, and up to the boundary once the switch to live is
 * decided.
 * @param hls - The stream's HLS state.
 * @returns The reveal's limit in segments.
 */
export function prerollRevealLimit(hls: HLSState): number {

  return hls.prerollLooping ? Number.POSITIVE_INFINITY : hls.prerollSegmentCount;
}

/**
 * Decides a looping preroll's boundary, the switch to live, at the instant live content's first segment is ready: the passes the placeholder has begun times the
 * variant's segment count, one pass when the playlist was never seeded, and ends the loop, in one synchronous step. Real content then follows whole passes, where
 * the placeholder's tracks end together, so its first index is the next pass's first, the capture segmenter's timestamps continue from the looped total, and the
 * native proxy numbers past it. Every pass is PREROLL_PASS_SEGMENTS long, so a seeded stream's boundary is the reveal itself, and an unseeded one's is one pass.
 * A request served after this reads the boundary as the reveal's limit. A stream that armed no preroll, or whose boundary is already decided, is left as it is,
 * and the boundary it holds is returned.
 * @param hls - The stream's HLS state.
 * @param now - The monotonic reading at the instant live content's first segment is ready, on the clock the reveal reads.
 * @returns The boundary: how many preroll segments real content follows.
 */
export function commitPrerollBoundary(hls: HLSState, now: number): number {

  if(!hls.prerollLooping || !hls.prerollVariant) {

    return hls.prerollSegmentCount;
  }

  const count = getPrerollSegmentCount(hls.prerollVariant);
  const revealed = (hls.prerollStartTime === null) ? 0 :
    computeProgressiveReveal({ limit: Number.POSITIVE_INFINITY, now, prerollStartTime: hls.prerollStartTime, variant: hls.prerollVariant });

  hls.prerollSegmentCount = Math.max(1, Math.ceil(revealed / count)) * count;
  hls.prerollLooping = false;

  return hls.prerollSegmentCount;
}

// Playlist Generation.

/**
 * The inputs a progressive preroll playlist is built from. Extends the reveal options so the playlist builder hands one object to the reveal math and the two
 * monotonic readings travel under their own names all the way down.
 */
export interface PrerollPlaylistOptions extends ProgressiveRevealOptions {

  // The server's external URL (e.g., "http://192.168.1.100:5589").
  readonly baseUrl: string;

  // The position a resumed stream continues from, its media sequence and its discontinuity sequence, or null for a fresh start.
  readonly resumePosition: Nullable<ResumePosition>;
}

/**
 * Generates a progressive HLS playlist referencing the global preroll segments of the specified variant. The playlist simulates a live stream by revealing segments
 * based on the time elapsed since the preroll started, read on the monotonic clock. On each client poll, more segments become visible - the client sees new content
 * appear and keeps playing without stalling.
 *
 * The playlist uses absolute URLs because preroll segments are served at global routes (/preroll/:codec/:surface/*) while the playlist itself is served under
 * /hls/:name/. Without absolute URLs, the client would request /hls/:name/preroll/... which does not exist. The playlist omits #EXT-X-ENDLIST so it behaves as a
 * live playlist - the client polls for updates and receives the real content playlist when ready.
 *
 * PROGRAM-DATE-TIME is intentionally omitted from the preroll playlist. Preroll is synthetic placeholder content - assigning it wall-clock timestamps would be
 * misleading and would create a backward time jump at the preroll-to-live boundary (preroll PDT would overshoot real content PDT because the initial window is
 * revealed at once, putting the preroll's timeline ahead of the wall clock real content is dated by). PDT is emitted only on real segments once the segmenter
 * produces them.
 *
 * A resumed stream's playlist continues the media sequence and the discontinuity sequence from its resume position, and marks its first entry with a
 * discontinuity, because its preroll opens a new timeline. A fresh stream's playlist starts its media sequence at 0 and carries neither the discontinuity
 * sequence nor the marker.
 *
 * The playlist lists the reveal's last PREROLL_INITIAL_WINDOW entries, the window its first request opens with, whichever passes they come from, and its media
 * sequence advances past the entries that left. A later pass continues the first one's timeline, so it carries no marker of its own, and once a resumed stream's
 * first entry leaves, the discontinuity sequence counts the marker it carried.
 *
 * @param options - See PrerollPlaylistOptions.
 * @returns The complete HLS playlist string, or an empty string if the preroll is not ready.
 */
export function generatePrerollPlaylist(options: PrerollPlaylistOptions): string {

  const { baseUrl, resumePosition, variant } = options;

  if(!isPrerollReady(variant)) {

    return "";
  }

  // The wider object satisfies the narrower reveal options, so the two instants and the limit reach the reveal math under their own names.
  const revealCount = computeProgressiveReveal(options);
  const startIndex = Math.max(0, revealCount - PREROLL_INITIAL_WINDOW);
  const entries = buildPrerollEntries({ baseUrl, prerollSegmentCount: revealCount, startIndex, variant });

  // A resumed stream's preroll opens a new timeline, its own init segment and its timestamps restarting, so its first entry carries the discontinuity marker and the
  // playlist reports the persisted count as its discontinuity sequence, a count of 0 included because the playlist then holds a marker. Once that entry has left
  // the window the sequence counts its marker. A fresh stream's playlist carries neither.
  const [first] = entries;

  if(resumePosition && first && (startIndex === 0)) {

    first.discontinuity = true;
  }

  return buildPlaylist({

    discontinuitySequence: resumePosition ? (resumePosition.discontinuityCount + ((startIndex > 0) ? 1 : 0)) : undefined,
    initialMapUri: buildPrerollInitUri(baseUrl, variant),
    mediaSequence: (resumePosition?.segmentIndex ?? 0) + startIndex,
    targetDuration: getPrerollMaxDuration(variant),
    version: 7
  }, entries);
}

// Route Setup.

/**
 * Returns the cached variant a preroll route's parameters name. The codec must be a recognized capture codec, the surface must read as WIDTHxHEIGHT, the cadence
 * as a whole number of seconds, the level as one digit, a point and one digit, and the pass as the segments every pass holds, so the cache is read only through
 * prerollVariantId() of a typed key, and the variant map, which holds exactly the variants generated, decides which variants a route serves. Any other parameter
 * finds no variant, as does a key the map never held, and the route answers 404.
 * @param req - The route's request.
 * @returns The variant the parameters name, or undefined.
 */
function findRouteVariant(req: Request): PrerollVariant | undefined {

  const codec = RECOGNIZED_CODECS.find((recognized) => recognized === req.params["codec"]);
  const read = (name: string, pattern: RegExp): Nullable<RegExpExecArray> => {

    const param = req.params[name];

    return (typeof param === "string") ? pattern.exec(param) : null;
  };

  const surface = read("surface", /^(\d+)x(\d+)$/);
  const cadence = read("cadence", /^\d+$/);
  const level = read("level", /^\d\.\d$/);

  if(!codec || !surface || !cadence || !level || (req.params["pass"] !== String(PREROLL_PASS_SEGMENTS))) {

    return undefined;
  }

  return prerollVariants.get(prerollVariantId({ cadence: Number(cadence[0]), codec, height: Number(surface[2]), level: level[0], width: Number(surface[1]) }));
}

/**
 * Registers the preroll segment routes on the Express application. Each variant is served under its own codec, surface, cadence, level and pass
 * (/preroll/:codec/:surface/:cadence/:level/:pass/init.mp4 and /preroll/:codec/:surface/:cadence/:level/:pass/segmentN.m4s), so each URL names exactly one variant. The
 * cached preroll buffers are served with immutable cache headers since a variant's content never changes after generation.
 * @param app - The Express application.
 */
export function setupPrerollRoutes(app: Express): void {

  app.get(buildPrerollInitUri("", PREROLL_ROUTE_PARAMETERS), (req: Request, res: Response) => {

    const variant = findRouteVariant(req);

    if(!variant) {

      sendTextError(res, 404, "Preroll not available.");

      return;
    }

    res.setHeader("Cache-Control", "public, max-age=86400");
    res.setHeader("Content-Type", "video/mp4");
    res.send(variant.initSegment);
  });

  // Parameterized route serves individual preroll segment buffers. Each segment contains a distinct moof+mdat pair with unique PTS values from the continuous FFmpeg
  // output. The init.mp4 exact route above takes priority over this catch-all for init segment requests.
  app.get("/preroll/" + PREROLL_ROUTE_PARAMETERS + "/:segment", (req: Request, res: Response) => {

    const variant = findRouteVariant(req);

    if(!variant) {

      sendTextError(res, 404, "Preroll not available.");

      return;
    }

    // Extract the segment index from the filename (e.g., "segment5.m4s" -> 5). The extension is tested against the constant the entries are built with, so the
    // pattern reads only the index.
    const segmentParam = req.params["segment"];
    const match = ((typeof segmentParam === "string") && segmentParam.endsWith(PREROLL_SEGMENT_EXTENSION)) ?
      /^segment(\d+)$/.exec(segmentParam.slice(0, -PREROLL_SEGMENT_EXTENSION.length)) : null;

    if(!match) {

      sendTextError(res, 404, "Preroll not available.");

      return;
    }

    const index = parseInt(match[1] ?? "", 10);

    if(!Number.isSafeInteger(index) || (index < 0)) {

      sendTextError(res, 404, "Preroll segment not found.");

      return;
    }

    // A URL names the same bytes for the process's life whichever pass its index falls in, so a later pass's copy takes the first pass's cache headers too.
    res.setHeader("Cache-Control", "public, max-age=86400");
    res.setHeader("Content-Type", "video/mp4");
    res.send(loopedSegmentBytes(variant, index));
  });
}

/**
 * Returns the bytes a preroll segment index names in the loop. An index in the first pass is served from the cached bytes as they are. A later pass's index is a copy
 * of the same segment with every track's decode times moved forward by the pass span times the passes before it, in the track's own timescale, so the tracks keep
 * advancing together across every pass, as one continuous preroll would, and the cached bytes are never written. The move converts in the order the segmenter's
 * anchor does, span times passes times timescale, so a live track anchored at the end of the passes opens where the loop's next pass would open its placeholder
 * track: on the same tick where the live track shares its placeholder track's timescale, and within half a tick of the live track's timescale where it does not.
 * @param variant - The cached variant the route's parameters name.
 * @param index - The segment index, any pass's, non-negative.
 * @returns The segment's bytes.
 */
function loopedSegmentBytes(variant: PrerollVariant, index: number): Buffer {

  const count = variant.mediaSegments.length;
  const passesBefore = Math.floor(index / count);
  const cached = variant.mediaSegments[index % count] ?? Buffer.alloc(0);

  if(passesBefore === 0) {

    return cached;
  }

  const copy = Buffer.from(cached);
  const offsets = new Map(Array.from(variant.trackTimescales, ([ trackId, timescale ]): [ number, bigint ] => [ trackId,
    BigInt(Math.round(variant.passSpanSec * passesBefore * timescale)) ]));

  // The segment opens with its moof, whose first four bytes are its size, and offsetMoofTimestamps writes the moved decode times in place, through the subarray, into
  // the copy's own memory.
  offsetMoofTimestamps(copy.subarray(0, copy.readUInt32BE(0)), offsets);

  return copy;
}

// Preroll Arming.

// Delay before seeding the preroll playlist in milliseconds. A stream whose first real playlist arrives before this timer fires never lists the placeholder, and a
// stream still waiting at the delay lists it then, so a client's request is answered before it times out, unless a relay that follows no placeholder disarmed the
// seed when it started.
const PREROLL_DELAY_MS = 9000;

/**
 * Derives the server's external URL from a request, the base every absolute preroll segment URL is built on: the forwarded host when a proxy names one, the
 * request's own host otherwise, and the configured listener as the last resort.
 * @param req - The request a client made.
 * @returns The base URL (e.g., "http://192.168.1.100:5589").
 */
function requestBaseUrl(req: Request): string {

  const forwardedHost = req.get("x-forwarded-host");
  const host = forwardedHost ? (forwardedHost.split(",")[0] ?? "").trim() : req.get("host");

  return req.protocol + "://" + (host ?? (CONFIG.server.host + ":" + String(CONFIG.server.port)));
}

/**
 * Options for arming a stream's preroll.
 */
interface ArmPrerollOptions {

  // The stream's registry entry, whose surface, codec and settings choose the variant and whose HLS state is armed.
  readonly entry: StreamRegistryEntry;

  // The request whose host the preroll's absolute URLs are built on.
  readonly req: Request;

  // When the standalone preroll playlist is first seeded: after PREROLL_DELAY_MS for a stream registered by its first request, and at once for a pretuned stream a
  // request joins while it is still tuning, a tune that is slow already.
  readonly seed: "deferred" | "immediate";
}

/**
 * Arms a stream's preroll in one step: the resume position its playlists continue from, the base URL, the variant chosen from the entry's surface and codec, the
 * loop, and the seeding of the standalone playlist. A stream with no ready variant arms nothing and blocks its requests until setup completes.
 *
 * The base URL and the variant are set at once so the segmenter and native proxy can read them whether or not the seed has happened. They are structural
 * properties of the preroll system - they determine segment index offsets, the variant's URL paths, and composite playlist behavior - while the seed controls only
 * the client-facing timing. Decoupling these ensures correct behavior when setup completes before the timer fires: the segmenter or the native proxy is created
 * then, while the seed can still come before live content's first segment does. The resume position is read once, here, and the seed, the playlist regeneration
 * and the segmenter's creation all take it, so an entry whose TTL expires mid-tune cannot leave them disagreeing, and a resumed stream's preroll continues the prior
 * session's sequences.
 *
 * The loop runs from here until live content's first segment is ready, so the placeholder covers a tune and the wait after it however long they take. A deferred seed is
 * a one-shot on the stream clock's timer registry whose handle the single disarm point disposes, so cancelPrerollTimer() stops it once real content arrives or preroll
 * state is otherwise invalidated. The seed's start is the stream clock's monotonic reading, which every poll's reveal and the switch to live read against, while the
 * resume position is read against the resume file's time of day.
 * @param options - The entry, the request, and when to seed.
 */
export function armPreroll({ entry, req, seed }: ArmPrerollOptions): void {

  const { hls } = entry;
  const variant = choosePrerollVariant(prerollKeyFor({ codec: entry.codec, settings: entry.settings, surface: entry.surface }));

  if(!variant) {

    return;
  }

  const baseUrl = requestBaseUrl(req);

  hls.resumePosition = getResumePosition(entry.info.storeKey, systemClock.now());
  hls.prerollBaseUrl = baseUrl;
  hls.prerollVariant = variant;
  hls.prerollLooping = true;

  // Record the preroll start time and seed the initial progressive playlist, waking every request parked on the entry. On subsequent polls, sendPlaylistResponse()
  // regenerates the playlist with an advancing window based on elapsed time from this start time, simulating a live stream. The reveal at the seed instant is the
  // initial window, and its limit is read then, because a deferred seed can fire after the switch to live was decided.
  const seedPlaylist = (): void => {

    const seededAt = getStreamClock().monotonic();

    hls.prerollStartTime = seededAt;
    hls.playlist = generatePrerollPlaylist({ baseUrl, limit: prerollRevealLimit(hls), now: seededAt, prerollStartTime: seededAt, resumePosition: hls.resumePosition,
      variant });
    hls.signalPlaylistReady();
  };

  if(seed === "immediate") {

    seedPlaylist();

    return;
  }

  hls.prerollTimer = getStreamTimers().schedule(seedPlaylist, PREROLL_DELAY_MS);
}

/* Module-load side effect: register the handler once per process, as every config-change handler registers, so it is in place before the first save can reach
 * the reconcile. The group prefix routes every streaming setting's save here, as the channelsDvr. and hdhr. registrations do, and the segment duration's own leaf
 * routes that one hls setting, because the registry routes a change by its longest registered prefix and an hls. prefix would take every hls save. The one
 * handler serves both registrations and acts on the settings PREROLL_SETTING_PATHS names alone.
 */
const prerollSettingsHandler = createPrerollSettingsHandler();

registerConfigChangeHandler("hls.segmentDuration", prerollSettingsHandler);
registerConfigChangeHandler("streaming.", prerollSettingsHandler);
