/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * init.ts: The capture muxer's initialization segment: the ftyp and the moov of a fragmented MP4 holding one video track and one audio track, with empty sample
 * tables and an mvex, every sample left to the fragments.
 *
 * The init is a pure function of its inputs - the decoder descriptions the video and audio encoders reported, the capture's surface and the audio bitrate - so
 * captures over the same codec configuration and surface write the same bytes. That is what the segmenter's byte comparison of a tab replacement's init, and of
 * a resumed stream's stored one, reads as no change: no creation or modification time, no comment and no edit list is written, the track ids and timescales are
 * fixed, and every field this muxer does not choose follows the plainest value ISO 14496-12 and 14496-14 admit. The video track is track 1 at a 90 kHz
 * timescale and the audio track is track 2 at 48 kHz, the AAC sample rate, and each stays so across every capture and every restart, because the resume and the
 * tab replacement convert a stored decode time by the track id and timescale of the live init.
 */

import { ascii, box, descriptor, fullBox, u16, u32, u8, zeros } from "./boxes.ts";

// The video track's id and timescale, fixed for every capture.
export const VIDEO_TRACK = { id: 1, timescale: 90000 } as const;

// The audio track's id and timescale, fixed for every capture. The timescale is the AAC encoder's sample rate, so a sample's duration is a whole count.
export const AUDIO_TRACK = { id: 2, timescale: 48000 } as const;

// The video sample entry each codec family takes, keyed by the codec string's four-character prefix, and the configuration box it carries the description in.
const VIDEO_SAMPLE_ENTRIES = { avc1: "avcC", hvc1: "hvcC" } as const;

/**
 * The video sample entry an init carries: avc1 with an avcC for H.264, hvc1 with an hvcC for HEVC.
 */
export type VideoSampleEntry = keyof typeof VIDEO_SAMPLE_ENTRIES;

// The movie timescale of the mvhd, which no reader of these files takes a time from, and the next track id it declares after the video and audio tracks.
const MOVIE_TIMESCALE = 1000;
const NEXT_TRACK_ID = 3;

// The unity transformation matrix of the mvhd and every tkhd.
const MATRIX = [ 0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000 ];

// The packed ISO 639-2 language code "und" of every mdhd.
const LANGUAGE_UND = 0x55c4;

// The tkhd flags: the track is enabled and part of the presentation.
const TRACK_ENABLED_IN_MOVIE = 0x000003;

// The fixed-point 1.0 of the rate and volume fields, in their 16.16 and 8.8 forms.
const RATE_ONE = 0x00010000;
const VOLUME_ONE = 0x0100;

// The visual sample entry's resolution fields, 72 dpi in 16.16, its frame count, its depth and its predefined field.
const VISUAL_RESOLUTION = 0x00480000;
const VISUAL_DEPTH = 0x0018;
const VISUAL_PREDEFINED = 0xffff;

// The audio sample entry's fields: stereo 16-bit samples at the track's rate.
const AUDIO_CHANNELS = 2;
const AUDIO_SAMPLE_SIZE = 16;

// The esds descriptors' tags and fixed fields: an ES_Descriptor, its DecoderConfigDescriptor naming MPEG-4 audio in an audio stream, the DecoderSpecificInfo
// holding the encoder's AudioSpecificConfig, and an SLConfigDescriptor of the predefined MP4 form.
const ES_DESCRIPTOR_TAG = 0x03;
const DECODER_CONFIG_TAG = 0x04;
const DECODER_SPECIFIC_INFO_TAG = 0x05;
const SL_CONFIG_TAG = 0x06;
const OBJECT_TYPE_MPEG4_AUDIO = 0x40;
const STREAM_TYPE_AUDIO = 0x05;
const SL_CONFIG_PREDEFINED_MP4 = 0x02;

/**
 * What an init is written from.
 */
export interface InitOptions {

  // The audio bitrate the AAC encoder runs at, which the esds declares as its maximum and its average alike.
  readonly audioBitsPerSecond: number;

  // The AudioSpecificConfig the audio encoder reported, written verbatim as the esds's decoder specific info.
  readonly audioDescription: Buffer;

  // The capture's height, which the video tkhd and the sample entry carry.
  readonly height: number;

  // The video sample entry the codec family takes.
  readonly sampleEntry: VideoSampleEntry;

  // The avcC or hvcC record the video encoder reported, written verbatim as the sample entry's configuration box.
  readonly videoDescription: Buffer;

  // The capture's width, which the video tkhd and the sample entry carry.
  readonly width: number;
}

/**
 * Reports whether a codec family is one this muxer writes a video sample entry for.
 * @param family - The codec string's four-character prefix.
 * @returns True when the family has a sample entry.
 */
function isVideoSampleEntry(family: string): family is VideoSampleEntry {

  return Object.hasOwn(VIDEO_SAMPLE_ENTRIES, family);
}

/**
 * Answers the video sample entry a WebCodecs codec string takes.
 * @param codec - The codec string, an avc1. or an hvc1. string.
 * @returns The sample entry.
 * @throws When the codec string names a family this muxer writes no sample entry for.
 */
export function videoSampleEntryOf(codec: string): VideoSampleEntry {

  const family = codec.split(".")[0] ?? "";

  if(!isVideoSampleEntry(family)) {

    throw new Error("The capture muxer has no video sample entry for the codec " + codec + ".");
  }

  return family;
}

/**
 * Writes the unity matrix.
 * @returns Its bytes.
 */
function matrix(): Buffer {

  return Buffer.concat(MATRIX.map(u32));
}

/**
 * The parts one trak is written from.
 */
interface TrackParts {

  // The hdlr's handler type, vide or soun.
  readonly handler: string;

  // The tkhd's height, zero for audio.
  readonly height: number;

  // The media header, a vmhd or an smhd.
  readonly media: Buffer;

  // The hdlr's name.
  readonly name: string;

  // The stsd's one sample entry.
  readonly sampleEntry: Buffer;

  // The mdhd's timescale.
  readonly timescale: number;

  // The track's id.
  readonly trackId: number;

  // The tkhd's volume, 1.0 for audio and zero for video.
  readonly volume: number;

  // The tkhd's width, zero for audio.
  readonly width: number;
}

/**
 * Writes one track's trak: the tkhd, then an mdia holding the mdhd, the hdlr and a minf whose stbl holds the one sample entry and empty sample tables.
 * @param track - The track's parts.
 * @returns The trak.
 */
function trak(track: TrackParts): Buffer {

  return box("trak",
    fullBox("tkhd", 0, TRACK_ENABLED_IN_MOVIE, u32(0), u32(0), u32(track.trackId), zeros(4), u32(0), zeros(8), u16(0), u16(0), u16(track.volume), zeros(2), matrix(),
      u32(track.width * 65536), u32(track.height * 65536)),
    box("mdia",
      fullBox("mdhd", 0, 0, u32(0), u32(0), u32(track.timescale), u32(0), u16(LANGUAGE_UND), u16(0)),
      fullBox("hdlr", 0, 0, u32(0), ascii(track.handler), zeros(12), ascii(track.name + "\u0000")),
      box("minf",
        track.media,
        box("dinf", fullBox("dref", 0, 0, u32(1), fullBox("url ", 0, 0x000001))),
        box("stbl",
          fullBox("stsd", 0, 0, u32(1), track.sampleEntry),
          fullBox("stts", 0, 0, u32(0)),
          fullBox("stsc", 0, 0, u32(0)),
          fullBox("stsz", 0, 0, u32(0), u32(0)),
          fullBox("stco", 0, 0, u32(0))))));
}

/**
 * Writes the video sample entry: the visual fields, then the configuration box holding the encoder's description verbatim.
 * @param options - The init's options.
 * @returns The sample entry.
 */
function videoEntry(options: InitOptions): Buffer {

  return box(options.sampleEntry, zeros(6), u16(1), zeros(16), u16(options.width), u16(options.height), u32(VISUAL_RESOLUTION), u32(VISUAL_RESOLUTION), zeros(4),
    u16(1), zeros(32), u16(VISUAL_DEPTH), u16(VISUAL_PREDEFINED), box(VIDEO_SAMPLE_ENTRIES[options.sampleEntry], options.videoDescription));
}

/**
 * Writes the audio sample entry: an mp4a of version 0 at the track's rate, with an esds whose decoder specific info is the encoder's AudioSpecificConfig and
 * whose bitrate fields are the configured rate, its buffer size zero.
 * @param options - The init's options.
 * @returns The sample entry.
 */
function audioEntry(options: InitOptions): Buffer {

  return box("mp4a", zeros(6), u16(1), zeros(8), u16(AUDIO_CHANNELS), u16(AUDIO_SAMPLE_SIZE), u16(0), u16(0), u32(AUDIO_TRACK.timescale * 65536),
    fullBox("esds", 0, 0, descriptor(ES_DESCRIPTOR_TAG, u16(AUDIO_TRACK.id), u8(0),
      descriptor(DECODER_CONFIG_TAG, u8(OBJECT_TYPE_MPEG4_AUDIO), u8((STREAM_TYPE_AUDIO << 2) | 0x01), zeros(3), u32(options.audioBitsPerSecond),
        u32(options.audioBitsPerSecond), descriptor(DECODER_SPECIFIC_INFO_TAG, options.audioDescription)),
      descriptor(SL_CONFIG_TAG, u8(SL_CONFIG_PREDEFINED_MP4)))));
}

/**
 * Writes the initialization segment.
 * @param options - The descriptions, the surface, the audio bitrate and the video sample entry.
 * @returns The ftyp followed by the moov.
 * @throws When the audio description is too long for the esds's one-byte descriptor sizes.
 */
export function writeInit(options: InitOptions): Buffer {

  const ftyp = box("ftyp", ascii("isom"), u32(0), ascii("isom"), ascii("iso6"), ascii("mp41"));

  const moov = box("moov",
    fullBox("mvhd", 0, 0, u32(0), u32(0), u32(MOVIE_TIMESCALE), u32(0), u32(RATE_ONE), u16(VOLUME_ONE), zeros(10), matrix(), zeros(24), u32(NEXT_TRACK_ID)),
    trak({ handler: "vide", height: options.height, media: fullBox("vmhd", 0, 0x000001, zeros(8)), name: "VideoHandler", sampleEntry: videoEntry(options),
      timescale: VIDEO_TRACK.timescale, trackId: VIDEO_TRACK.id, volume: 0, width: options.width }),
    trak({ handler: "soun", height: 0, media: fullBox("smhd", 0, 0, zeros(4)), name: "SoundHandler", sampleEntry: audioEntry(options),
      timescale: AUDIO_TRACK.timescale, trackId: AUDIO_TRACK.id, volume: VOLUME_ONE, width: 0 }),
    box("mvex",
      fullBox("trex", 0, 0, u32(VIDEO_TRACK.id), u32(1), u32(0), u32(0), u32(0)),
      fullBox("trex", 0, 0, u32(AUDIO_TRACK.id), u32(1), u32(0), u32(0), u32(0))));

  return Buffer.concat([ ftyp, moov ]);
}
