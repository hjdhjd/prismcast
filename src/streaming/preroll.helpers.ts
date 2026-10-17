/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * preroll.helpers.ts: The preroll encoders the preroll suites share, and the establishment that puts the preroll scheduler on a test clock. Each encoder stands in
 * for FFmpeg at the scheduler's encoder port and answers an encode with a small fragmented MP4 built here box by box - an init segment (ftyp and a moov declaring
 * one video track) followed by one moof and mdat pair per fragment - so a suite drives the real resolve, split and store path, and every populated read behind it,
 * with no FFmpeg binary. The synthetic encoder answers each encode at once; the gated encoder holds each one until the row releases it, so a row can read what the
 * scheduler starts, joins and queues while encodes are running.
 */
import type { PrerollEncoder, PrerollVariantKey } from "./preroll.ts";
import { prerollKeyFor, usePrerollSchedulerClock } from "./preroll.ts";
import { CONFIG } from "../config/index.ts";
import type { CaptureCodec } from "./codec.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import type { StreamSettings } from "../config/streamSettings.ts";
import { getPresetViewportFor } from "../config/presets.ts";
import { makeBox } from "../testing.helpers.ts";
import { snapshotStreamSettings } from "../config/streamSettings.ts";
import { systemClock } from "homebridge-plugin-utils";

// The path the synthetic encoder's resolver answers, standing in for a resolved FFmpeg binary that nothing ever executes.
export const SYNTHETIC_FFMPEG_PATH = "/synthetic/ffmpeg";

/**
 * Returns the key of a codec's variant at a settings' preset surface, at the cadence and level those settings derive: by default the running configuration's,
 * the variant a boot over the running configuration generates. The suites that expect a preset-sized variant read the preset through this one helper rather
 * than each spelling the read.
 * @param codec - The capture codec.
 * @param settings - The settings whose preset, segment duration, frame rate and video bitrate the key is for. Defaults to a copy of the running configuration's.
 * @returns The key of the codec's preset-sized variant.
 */
export function presetVariantKey(codec: CaptureCodec, settings: StreamSettings = snapshotStreamSettings(CONFIG)): PrerollVariantKey {

  return prerollKeyFor({ codec, settings, surface: getPresetViewportFor(settings.qualityPreset) });
}

// The capture codec each video encoder argument encodes, so the gated encoder reads the codec an encode was asked for back from its arguments.
const ENCODER_CODECS: Readonly<Record<string, CaptureCodec>> = { libx264: "h264", libx265: "hevc" };

// The synthetic track's identity and timing. A sample lasts one thirtieth of a second at this timescale, so a fragment's duration is any multiple of that.
const TRACK_ID = 1;
const TIMESCALE = 90000;
const SAMPLE_DURATION = 3000;

/**
 * Builds the init segment the box parser reads a track's timescale from: an ftyp, then a moov holding one trak whose tkhd names the track and whose mdia carries
 * the timescale in its mdhd and the video handler in its hdlr. Each header is version 0 and carries only the fields the parser reads.
 * @returns The init segment.
 */
function makeInitSegment(): Buffer {

  const tkhd = Buffer.alloc(16);
  const mdhd = Buffer.alloc(16);
  const hdlr = Buffer.alloc(12);

  tkhd.writeUInt32BE(TRACK_ID, 12);
  mdhd.writeUInt32BE(TIMESCALE, 12);
  hdlr.write("vide", 8, 4, "ascii");

  const mdia = makeBox("mdia", Buffer.concat([ makeBox("mdhd", mdhd), makeBox("hdlr", hdlr) ]));

  return Buffer.concat([ makeBox("ftyp", Buffer.from("isom0000", "ascii")), makeBox("moov", makeBox("trak", Buffer.concat([ makeBox("tkhd", tkhd), mdia ]))) ]);
}

/**
 * Builds one media fragment: a moof whose traf declares a default sample duration in its tfhd, a decode time in its tfdt and a sample count in its trun, followed
 * by an mdat. The fragment lasts the sample count times the default duration, the reading the preroll split takes as the segment's duration.
 * @param durationSec - How long the fragment lasts, in seconds.
 * @param decodeTime - The fragment's base media decode time, in timescale units.
 * @returns The moof and mdat pair.
 */
function makeFragment(durationSec: number, decodeTime: number): Buffer {

  const tfhd = Buffer.alloc(12);
  const tfdt = Buffer.alloc(8);
  const trun = Buffer.alloc(8);

  // Flag 0x000008 marks the default sample duration as present, the field the trun's total falls back to when its samples carry no durations of their own.
  tfhd.writeUInt32BE(0x000008, 0);
  tfhd.writeUInt32BE(TRACK_ID, 4);
  tfhd.writeUInt32BE(SAMPLE_DURATION, 8);
  tfdt.writeUInt32BE(decodeTime, 4);
  trun.writeUInt32BE(Math.round((durationSec * TIMESCALE) / SAMPLE_DURATION), 4);

  const traf = makeBox("traf", Buffer.concat([ makeBox("tfhd", tfhd), makeBox("tfdt", tfdt), makeBox("trun", trun) ]));

  return Buffer.concat([ makeBox("moof", traf), makeBox("mdat", Buffer.from("synthetic media", "ascii")) ]);
}

/**
 * Builds a fragmented MP4 in the shape a preroll encode produces: the init segment followed by one fragment per duration, each fragment's decode time continuing
 * from the one before it. An empty duration list yields the init segment alone, the incomplete output an encode can leave.
 * @param fragmentDurations - Each fragment's duration in seconds, a multiple of one thirtieth of a second.
 * @returns The fragmented MP4.
 */
export function makeSyntheticFmp4(fragmentDurations: readonly number[]): Buffer {

  const fragments: Buffer[] = [];
  let decodeTime = 0;

  for(const durationSec of fragmentDurations) {

    fragments.push(makeFragment(durationSec, decodeTime));
    decodeTime += Math.round(durationSec * TIMESCALE);
  }

  return Buffer.concat([ makeInitSegment(), ...fragments ]);
}

/**
 * Returns the init segment every synthetic fragmented MP4 opens with, so a row can compare what a route serves against the bytes the split should have kept.
 * @returns The init segment.
 */
export function syntheticInitSegment(): Buffer {

  return makeInitSegment();
}

/**
 * The synthetic encoder: the port generatePreroll takes, and the record of every encode it was asked to run.
 */
export interface SyntheticPrerollEncoder extends PrerollEncoder {

  // Each encode in call order, with the binary and the arguments it was handed.
  readonly runs: { readonly args: readonly string[]; readonly ffmpegBin: string }[];
}

/**
 * Builds a synthetic encoder whose resolver answers the given binary and whose every encode answers the given output.
 * @param options - What the resolver and each encode answer.
 * @param options.binary - The binary the resolver answers, or null for no usable FFmpeg. Defaults to SYNTHETIC_FFMPEG_PATH.
 * @param options.output - The fragmented MP4 each encode resolves with, or the error it rejects with.
 * @returns The encoder.
 */
export function makeSyntheticPrerollEncoder({ binary = SYNTHETIC_FFMPEG_PATH, output }: { binary?: Nullable<string>; output: Buffer | Error }): SyntheticPrerollEncoder {

  const runs: { args: readonly string[]; ffmpegBin: string }[] = [];

  return {

    resolve: async (): Promise<string | undefined> => binary ?? undefined,
    run: async (ffmpegBin: string, args: string[]): Promise<Buffer> => {

      runs.push({ args, ffmpegBin });

      if(output instanceof Error) {

        throw output;
      }

      return output;
    },
    runs
  };
}

/**
 * One encode the gated encoder was asked to run: the variant it encodes, read back from its arguments, and the release that settles it.
 */
export interface GatedPrerollRun {

  // The variant the encode was asked for: the codec its video encoder argument names and the surface its lavfi size names.
  readonly key: PrerollVariantKey;

  // Settles the encode, resolving with the encoder's output or, given a failure, rejecting with it. Releasing a settled encode does nothing.
  readonly release: (failure?: Error) => void;
}

/**
 * The gated encoder: the port the scheduler takes, holding every encode until the row releases it, and the record of what it is holding.
 */
export interface GatedPrerollEncoder extends PrerollEncoder {

  // How many encodes are running and not yet released.
  readonly inFlight: number;

  // The most encodes it has held at once.
  readonly peakInFlight: number;

  // Releases every held encode and lets every later one settle as soon as it starts, so a row ends holding no scheduler slot whatever its assertions did.
  readonly releaseAll: () => void;

  // Each encode in call order.
  readonly runs: readonly GatedPrerollRun[];
}

/**
 * Reads the variant an encode was asked for back from its arguments: the surface and the source rate from the lavfi color source, the codec from the video encoder
 * argument, the cadence from the group of pictures over that rate, and the level as the profile arguments declare it - -level for H.264, the level-idc of
 * -x265-params for HEVC.
 * @param args - The encode's FFmpeg arguments.
 * @returns The variant's key.
 */
function readEncodeKey(args: readonly string[]): PrerollVariantKey {

  const source = args.map((arg) => /^color=black:size=(\d+)x(\d+):rate=(\d+):/.exec(arg)).find((match) => match !== null);
  const codec = ENCODER_CODECS[args[args.indexOf("-c:v") + 1] ?? ""];
  const gop = Number(args[args.indexOf("-g") + 1]);
  const level = (codec === "hevc") ? /^level-idc=(\d\.\d):high-tier=0$/.exec(args[args.indexOf("-x265-params") + 1] ?? "")?.[1] : args[args.indexOf("-level") + 1];

  if(!source || !codec || !Number.isInteger(gop) || !level) {

    throw new Error("The encode's arguments name no lavfi source, no recognized video encoder, no group of pictures or no level.");
  }

  return { cadence: gop / Number(source[3]), codec, height: Number(source[2]), level, width: Number(source[1]) };
}

/**
 * Builds a gated encoder whose resolver answers SYNTHETIC_FFMPEG_PATH and whose every encode waits for the row to release it.
 * @param output - The fragmented MP4 a released encode resolves with.
 * @returns The encoder.
 */
export function makeGatedPrerollEncoder(output: Buffer): GatedPrerollEncoder {

  const runs: GatedPrerollRun[] = [];
  let inFlight = 0;
  let open = false;
  let peakInFlight = 0;

  const run = async (_ffmpegBin: string, args: string[]): Promise<Buffer> => {

    const key = readEncodeKey(args);
    const { promise, reject, resolve } = Promise.withResolvers<Buffer>();
    let settled = false;

    const release = (failure?: Error): void => {

      if(settled) {

        return;
      }

      settled = true;
      inFlight--;

      if(failure) {

        reject(failure);

        return;
      }

      resolve(output);
    };

    inFlight++;
    peakInFlight = Math.max(peakInFlight, inFlight);
    runs.push({ key, release });

    if(open) {

      release();
    }

    return promise;
  };

  return {

    get inFlight(): number {

      return inFlight;
    },
    get peakInFlight(): number {

      return peakInFlight;
    },
    releaseAll: (): void => {

      open = true;

      for(const held of runs) {

        held.release();
      }
    },
    resolve: async (): Promise<string | undefined> => SYNTHETIC_FFMPEG_PATH,
    run,
    runs
  };
}

/**
 * Puts the preroll scheduler's settle gate on the supplied clock through the production setter, usePrerollSchedulerClock(), and answers the restore that puts it
 * back on the system clock. The gate compares the clock's time against each capture stream's start, so a row that registers its entries with start instants on the
 * same clock drives the settle period and the settle timer with that clock's advance alone, and nothing the row arms outlives the restore, which retires the
 * timer the row's clock held.
 * @param clock - The clock the gate reads and the settle timer arms on until the restore.
 * @returns The restore, which puts the scheduler back on the system clock.
 */
export function usePrerollSchedulerOnClock(clock: Clock): () => void {

  usePrerollSchedulerClock(clock);

  return (): void => {

    usePrerollSchedulerClock(systemClock);
  };
}
