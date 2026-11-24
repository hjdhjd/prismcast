/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * health.shared.ts: The health band a source reads in, which the server's ranking and the page's channel editor read.
 */

/**
 * A source's health band, read from its failures since its newest play inside BAND_WINDOW_MS: healthy with none, shaky with one, failing with more.
 */
export type SourceBand = "failing" | "healthy" | "shaky";
