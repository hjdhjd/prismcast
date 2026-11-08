/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSurface.ts: The capture-surface decision for PrismCast.
 *
 * A capture renders at the quality preset's dimensions unless the source it tunes has shown what it actually delivers. A source that tops out below the preset
 * gains nothing from a larger surface: the encoder spends its bitrate on upscaled pixels, and a 720p channel encoded at 4K reads no sharper than one encoded at
 * 720p. This module is the one place that decides the surface. The decision reads the stream's settings and the health store, derives the source's domain
 * from the source's own URL, and reads no running configuration, so a surface is decided from the settings the stream carries, and the next-stream census stays
 * truthful whatever class the preset carries.
 *
 * A fitted surface never drops beneath the smallest preset's dimensions. Every channel-selection strategy and overlay heuristic was written against layouts at or
 * above the smallest preset, so a surface beneath it is a layout no guide walk has run on, and a channel that delivers less is captured at that floor instead.
 * The floor is read from the preset table rather than restated here, so it follows the table.
 */
import type { Nullable, PixelSize } from "../types/index.ts";
import { getPresetViewportFor, getSmallestPresetViewport } from "./presets.ts";
import type { StreamSettings } from "./streamSettings.ts";
import { getAuthDomainForChannel } from "./services.ts";
import { getLearnedSize } from "./health.ts";
import { sameSize } from "../types/index.ts";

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

/**
 * The surface a capture renders at, with the reason it has that size.
 */
export interface CaptureSurface extends PixelSize {

  readonly reason: CaptureSurfaceReason;
}

/**
 * The inputs a capture-surface decision reads. The source, its domain, the preset and the capture-at-preset setting arrive from the caller, and the learned size
 * is read from the health store, so the decision reads no configuration of its own.
 */
export interface CaptureSurfaceOptions {

  // Whether every capture stays at the preset's dimensions, whatever the source delivers.
  readonly captureAtPreset: boolean;

  // The auth domain the source resolves to, or null when there is none. A learned size is held to the domain it was learned on.
  readonly domain: Nullable<string>;

  // The quality preset's dimensions, the largest surface a capture renders at.
  readonly preset: PixelSize;

  // The key of the source being captured, or null for an ad-hoc stream, which has no learned size.
  readonly sourceKey: Nullable<string>;
}

// Rounds a dimension up to the next even number. The encoder's chroma subsampling halves each dimension, so an odd surface is one the encoder cannot take whole.
const roundUpToEven = (dimension: number): number => dimension + (dimension % 2);

// The smallest surface a fit answers, the smallest preset's dimensions. The preset table is fixed at load, so the floor is read once.
const FIT_FLOOR = getSmallestPresetViewport();

/**
 * Fits a capture surface to a delivered size beneath a preset: each dimension is rounded up to even, so the surface never cuts a delivered pixel, raised to the
 * smallest preset's, so the surface is never a layout no guide walk has run on, and capped at the preset's, so the surface never exceeds the quality the user
 * chose.
 * @param delivered - The size the channel delivers.
 * @param preset - The quality preset's dimensions.
 * @returns The fitted surface.
 */
export function fitDeliveredSize(delivered: PixelSize, preset: PixelSize): PixelSize {

  const fit = (dimension: number, floor: number, cap: number): number => Math.min(Math.max(roundUpToEven(dimension), floor), cap);

  return { height: fit(delivered.height, FIT_FLOOR.height, preset.height), width: fit(delivered.width, FIT_FLOOR.width, preset.width) };
}

/**
 * Answers whether a delivered size sits below the smallest preset's dimensions in its width or its height, each dimension rounded up to even first, as the fit
 * rounds it. This is the one reading of that fact. Rounding as the fit rounds keeps a size one odd pixel short of the floor, which the fit rounds up to the
 * floor rather than raises to it, at the floor and not below it.
 * @param delivered - The size the channel delivers.
 * @returns Whether the rounded size sits below the floor in its width or its height.
 */
export function deliversBelowFloor(delivered: PixelSize): boolean {

  return (roundUpToEven(delivered.width) < FIT_FLOOR.width) || (roundUpToEven(delivered.height) < FIT_FLOOR.height);
}

/**
 * Decides the surface a capture renders at. The capture-at-preset setting answers the preset, forced. An ad-hoc stream, or a source with no learned size on its
 * domain, has nothing to fit and answers the preset under the reason of the same name. Otherwise the source's learned size is fitted beneath the preset: a
 * learned size below the smallest preset's dimensions answers the fit, floored, under every preset, the smallest included; a fit that fills the preset answers
 * the preset, filled; and a fit smaller than the preset answers the fit, fitted.
 * @param options - The decision's inputs.
 * @returns The capture surface and the reason it has that size.
 */
export function resolveCaptureSurface({ captureAtPreset, domain, preset, sourceKey }: CaptureSurfaceOptions): CaptureSurface {

  if(captureAtPreset) {

    return { height: preset.height, reason: "forced", width: preset.width };
  }

  const learned = ((sourceKey !== null) && (domain !== null)) ? getLearnedSize(sourceKey, domain) : null;

  if(!learned) {

    return { height: preset.height, reason: "preset", width: preset.width };
  }

  const fitted = fitDeliveredSize(learned, preset);

  if(deliversBelowFloor(learned)) {

    return { height: fitted.height, reason: "floored", width: fitted.width };
  }

  if(sameSize(fitted, preset)) {

    return { height: preset.height, reason: "filled", width: preset.width };
  }

  return { height: fitted.height, reason: "fitted", width: fitted.width };
}

/**
 * Decides the surface a stream's capture renders at from the stream's settings and the source it tunes: the capture-surface decision over the settings' preset
 * and capture-at-preset setting, the source, and the auth domain getAuthDomainForChannel derives from the source's own URL, so the learned size is read under the
 * domain the source resolves to at this call, whatever position the source holds in its channel's order. Every caller deciding a surface from a stream's settings
 * takes this composition rather than assembling the inputs itself, so the surface a stream captures at and any preroll variant sized for its source come from one
 * decision. An ad-hoc stream has no source key and so no domain, and captures at the preset.
 * @param options - The composition's inputs.
 * @param options.settings - The stream settings whose preset and capture-at-preset setting the decision reads.
 * @param options.sourceKey - The key of the source being captured, or null for an ad-hoc stream.
 * @returns The capture surface and the reason it has that size.
 */
export function resolveChannelCaptureSurface({ settings, sourceKey }: { settings: StreamSettings; sourceKey: Nullable<string> }): CaptureSurface {

  return resolveCaptureSurface({

    captureAtPreset: settings.captureAtPreset,
    domain: (sourceKey !== null) ? getAuthDomainForChannel(sourceKey) : null,
    preset: getPresetViewportFor(settings.qualityPreset),
    sourceKey
  });
}
