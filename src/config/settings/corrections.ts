/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * corrections.ts: The corrections a configuration layer's values take, whichever layer holds them: capture values corrected to ones the server can capture with, and page
 * waits held to their limit.
 */

import { CAPTURE_BASELINE_CODEC, PAGE_WAIT_LIMIT_MS, RECOGNIZED_CODECS } from "../../types/index.ts";

// Capture corrections.

/**
 * The capture values one configuration layer holds, the running configuration's or the configuration file's own, each present only where that layer defines it.
 */
export interface CaptureValues {

  readonly captureCodecs?: readonly string[];
}

/**
 * One correction a capture value needs before the server can capture with it, tagged by the correction it makes. Each carries the value as configured and the
 * value in effect, and the codec list's correction for unrecognized identifiers also carries the identifiers it ignores.
 *
 * - baseline: a codec list without the H.264 baseline gains it first, because every capture can fall back to it without GPU encoding.
 * - unrecognizedCodecs: a codec list drops every identifier outside RECOGNIZED_CODECS, the one definition of the codecs the server can capture.
 */
export type CaptureCorrection =
  { readonly configured: readonly string[]; readonly kind: "baseline"; readonly using: readonly string[] } |
  { readonly configured: readonly string[]; readonly ignored: readonly string[]; readonly kind: "unrecognizedCodecs"; readonly using: readonly string[] };

/**
 * The answer correctCaptureValues() gives: the corrected values and the corrections made to reach them.
 */
export interface CorrectedCapture {

  // The corrections made, in a fixed order: the codec list's unrecognized identifiers, then its baseline. Empty when the values needed none.
  readonly corrections: CaptureCorrection[];

  // The corrected values, holding exactly the keys the input held, so a caller spreads them over the layer they came from.
  readonly values: { readonly captureCodecs?: string[] };
}

/**
 * Corrects capture values to ones the server can capture with. It reads nothing but its argument and changes nothing, so the candidate every boot and every
 * save builds and the configuration file the store writes ask it the same question and get the same answer. A codec list in effect is never empty, because the
 * baseline is restored to any list that lacks it.
 * @param values - The capture values a configuration layer holds. A codec list is passed only when it is an array.
 * @returns The corrected values and the corrections made.
 */
export function correctCaptureValues(values: CaptureValues): CorrectedCapture {

  const corrections: CaptureCorrection[] = [];
  const corrected: { captureCodecs?: string[] } = {};

  if(values.captureCodecs !== undefined) {

    // Each codec correction names the list in effect once every correction is made, so that list is computed before any codec correction is recorded.
    const configured = values.captureCodecs;
    const recognized = new Set<string>(RECOGNIZED_CODECS);
    const ignored = configured.filter((codec) => !recognized.has(codec));
    const using = configured.filter((codec) => recognized.has(codec));
    const restoresBaseline = !using.includes(CAPTURE_BASELINE_CODEC);

    if(restoresBaseline) {

      using.unshift(CAPTURE_BASELINE_CODEC);
    }

    if(ignored.length > 0) {

      corrections.push({ configured, ignored, kind: "unrecognizedCodecs", using });
    }

    if(restoresBaseline) {

      corrections.push({ configured, kind: "baseline", using });
    }

    corrected.captureCodecs = using;
  }

  return { corrections, values: corrected };
}

// Page wait corrections.

/**
 * The page waits one configuration layer holds, the running configuration's or the configuration file's own, each as that layer holds it, so a value of the
 * wrong type reaches the correction as it is and leaves it untouched.
 */
export interface PageWaitValues {

  readonly navigationTimeout?: unknown;
  readonly videoTimeout?: unknown;
}

/**
 * One page wait lowered to PAGE_WAIT_LIMIT_MS: the setting's path, the value as configured, and the value in effect.
 */
export interface PageWaitCorrection {

  readonly applied: number;
  readonly configured: number;
  readonly kind: "pageWait";
  readonly path: string;
}

/**
 * The answer correctPageWaits() gives: the lowered values and the corrections made to reach them.
 */
export interface CorrectedPageWaits {

  // The corrections made, the navigation wait's before the video wait's. Empty when no wait was over the limit.
  readonly corrections: PageWaitCorrection[];

  // The lowered values, holding only the waits a correction lowered, so a caller spreads them over the layer they came from and leaves every other value as it is.
  readonly values: { readonly navigationTimeout?: number; readonly videoTimeout?: number };
}

// The page waits a configuration holds, each the key of a streaming setting.
const PAGE_WAIT_KEYS = [ "navigationTimeout", "videoTimeout" ] as const;

/**
 * Answers whether a page wait is over PAGE_WAIT_LIMIT_MS, the one test every lowering of a wait applies. Only a whole number qualifies, so a quoted value or a
 * fraction is left as it is and the validation that refuses a wait of the wrong type still refuses it, where a numeric comparison would coerce it into a lowered
 * number the server then accepts.
 * @param value - The wait as its configuration layer holds it.
 * @returns True when the wait is a whole number above the limit.
 */
export function exceedsPageWaitLimit(value: unknown): value is number {

  return (typeof value === "number") && Number.isInteger(value) && (value > PAGE_WAIT_LIMIT_MS);
}

/**
 * Lowers each page wait over PAGE_WAIT_LIMIT_MS to that limit, the longest wait the protocol limit lets run its course. It reads nothing but its argument and
 * changes nothing, so the candidate every boot and every save builds and the configuration file the store writes ask it the same question and get the same
 * answer.
 * @param values - The page waits a configuration layer holds.
 * @returns The lowered values and the corrections made.
 */
export function correctPageWaits(values: PageWaitValues): CorrectedPageWaits {

  const corrections: PageWaitCorrection[] = [];
  const corrected: { navigationTimeout?: number; videoTimeout?: number } = {};

  for(const key of PAGE_WAIT_KEYS) {

    const configured = values[key];

    if(exceedsPageWaitLimit(configured)) {

      corrections.push({ applied: PAGE_WAIT_LIMIT_MS, configured, kind: "pageWait", path: "streaming." + key });
      corrected[key] = PAGE_WAIT_LIMIT_MS;
    }
  }

  return { corrections, values: corrected };
}
