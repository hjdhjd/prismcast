/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * captureSurface.ts: The capture-surface decision for PrismCast.
 *
 * A capture renders at the quality preset's dimensions unless the channel has shown what it actually delivers. A channel whose source tops out below the preset
 * gains nothing from a larger surface: the encoder spends its bitrate on upscaled pixels, and a 720p channel encoded at 4K reads no sharper than one encoded at
 * 720p. This module is the one place that decides the surface. The decision reads the stream's settings and the health store, derives the channel's domain
 * from its service selection, and reads no running configuration, so a surface is decided from the settings the stream carries, and the next-stream census stays
 * truthful whatever class the preset carries.
 *
 * A fitted surface never drops beneath the smallest preset's dimensions. Every channel-selection strategy and overlay heuristic was written against layouts at or
 * above the smallest preset, so a surface beneath it is a layout no guide walk has run on, and a channel that delivers less is captured at that floor instead.
 * The floor is read from the preset table rather than restated here, so it follows the table.
 */
import type { Nullable, PixelSize } from "../types/index.ts";
import { getPresetViewportFor, getSmallestPresetViewport } from "./presets.ts";
import type { StreamSettings } from "./streamSettings.ts";
import { getLearnedSize } from "./health.ts";
import { resolveChannelAuthDomain } from "./services.ts";

/**
 * Why a capture surface has the size it has. "fitted" is a surface sized to what the channel delivers, beneath the preset. "preset" is the preset's surface
 * because nothing learned fits beneath it: an ad-hoc stream, a channel with no learned size, or one whose learned size fills the preset. "forced" is the preset's
 * surface because the capture-at-preset setting keeps every capture there.
 */
export type CaptureSurfaceReason = "fitted" | "forced" | "preset";

/**
 * The surface a capture renders at, with the reason it has that size.
 */
export interface CaptureSurface extends PixelSize {

  readonly reason: CaptureSurfaceReason;
}

/**
 * The inputs a capture-surface decision reads. The channel, its domain, the preset and the capture-at-preset setting arrive from the caller, and the learned size
 * is read from the health store, so the decision reads no configuration of its own.
 */
export interface CaptureSurfaceOptions {

  // Whether every capture stays at the preset's dimensions, whatever the channel delivers.
  readonly captureAtPreset: boolean;

  // The canonical key of the channel being captured, or null for an ad-hoc stream, which has no learned size.
  readonly channelKey: Nullable<string>;

  // The auth domain the channel resolves to, or null when there is none. A learned size is held to the domain it was learned on.
  readonly domain: Nullable<string>;

  // The quality preset's dimensions, the largest surface a capture renders at.
  readonly preset: PixelSize;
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
 * Decides the surface a capture renders at. The capture-at-preset setting answers the preset, forced. Otherwise a channel's learned size, fitted beneath the
 * preset, answers fitted when the fit is smaller than the preset, and every other case - an ad-hoc stream, no learned size, or a fit that fills the preset -
 * answers the preset.
 * @param options - The decision's inputs.
 * @returns The capture surface and the reason it has that size.
 */
export function resolveCaptureSurface({ captureAtPreset, channelKey, domain, preset }: CaptureSurfaceOptions): CaptureSurface {

  if(captureAtPreset) {

    return { height: preset.height, reason: "forced", width: preset.width };
  }

  const learned = ((channelKey !== null) && (domain !== null)) ? getLearnedSize(channelKey, domain) : null;
  const fitted = learned ? fitDeliveredSize(learned, preset) : null;

  if(!fitted || ((fitted.width === preset.width) && (fitted.height === preset.height))) {

    return { height: preset.height, reason: "preset", width: preset.width };
  }

  return { height: fitted.height, reason: "fitted", width: fitted.width };
}

/**
 * Decides the surface a stream's capture renders at from the stream's settings and its channel: the capture-surface decision over the settings' preset and
 * capture-at-preset setting, the channel, and the auth domain resolveChannelAuthDomain derives for it, so the learned size is read under the domain the channel's
 * service selection resolves to at this call. Every caller deciding a surface from a stream's settings takes this composition rather than assembling the
 * inputs itself, so the surface a stream captures at and any preroll variant sized for its channel come from one decision. An ad-hoc stream has no channel key
 * and so no domain, and captures at the preset.
 * @param options - The composition's inputs.
 * @param options.channelKey - The canonical key of the channel being captured, or null for an ad-hoc stream.
 * @param options.settings - The stream settings whose preset and capture-at-preset setting the decision reads.
 * @returns The capture surface and the reason it has that size.
 */
export function resolveChannelCaptureSurface({ channelKey, settings }: { channelKey: Nullable<string>; settings: StreamSettings }): CaptureSurface {

  return resolveCaptureSurface({

    captureAtPreset: settings.captureAtPreset,
    channelKey,
    domain: (channelKey !== null) ? resolveChannelAuthDomain(channelKey) : null,
    preset: getPresetViewportFor(settings.qualityPreset)
  });
}
