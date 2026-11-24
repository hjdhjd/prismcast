/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSurface.shared.ts: Why a capture surface has the size it has, and the words each reason is shown in, which the server and the page read.
 */

/**
 * Why a capture surface has the size it has. "fitted" is a surface sized to the source's recorded size, beneath the preset. "filled" is the preset's surface
 * because the source's recorded size fits to the preset's own dimensions. "floored" is a surface the fit raised to the floor, the smallest preset's dimensions,
 * because the source's recorded size sits below them in its width or its height, and it is answered under the smallest preset as under any larger one, so a
 * source delivering less than the floor never reads as filling a preset. "preset" is the preset's surface because nothing is recorded for the stream: an ad-hoc
 * stream, or a source with no recorded size on its domain. "forced" is the preset's surface because Always Capture at Preset keeps every capture there.
 */
export type CaptureSurfaceReason = "filled" | "fitted" | "floored" | "forced" | "preset";

/**
 * The words each capture-surface reason is shown to an operator in. This is the one place the reasons are put into words: the status page's codec line and the
 * "Streaming..." log label read it, so the page and the log name a reason alike, and the type requires a phrase for every reason. The forced phrase names
 * the Always Capture at Preset setting, so the operator sees the setting that keeps the capture there. The fitted phrase names the channel rather than the source
 * reading beside it on the status page, because the surface comes from the channel's recorded size and the source reading can sit below it during an ad break.
 * The floored phrase names the floor rather than the channel, because the floor, not the channel's recorded size, sets the surface where the channel falls short.
 */
export const CAPTURE_SURFACE_REASON_LABELS: Record<CaptureSurfaceReason, string> = {

  filled: "the channel fills the preset",
  fitted: "matched to the channel",
  floored: "below the smallest preset",
  forced: "Always Capture at Preset is on",
  preset: "at the preset, no recorded size"
};
