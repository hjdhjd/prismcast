/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.shared.ts: The health band a source reads in, which the server's ranking and the page's channel editor read, and the record of Chrome's version, which
 * health.json keeps and the Overview's facts carry.
 */

/**
 * A source's health band, read from its failures since its newest play inside BAND_WINDOW_MS: healthy with none, shaky with one, failing with more.
 */
export type SourceBand = "failing" | "healthy" | "shaky";

/**
 * The version of Chrome the last launch reported, with the last upgrade a launch saw, which health.json keeps so an upgrade is known across PrismCast's own
 * restarts.
 */
export interface ChromeVersionRecord {

  // The last upgrade a launch saw: the version kept before it and the Unix millisecond instant the launch reported the new one. Absent until a launch reports a
  // version other than the kept one, so a first launch, which has no version to compare, reads no upgrade.
  readonly upgrade?: { readonly at: number; readonly from: string };

  // The version the last launch reported, as Chrome names it.
  readonly version: string;
}
