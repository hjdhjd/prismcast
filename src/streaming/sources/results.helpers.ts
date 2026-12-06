/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * results.helpers.ts: Test-only fixtures the delivered-size recorder's suite and the registration suite share: the predefined channel their rows name, the size they
 * record as delivered, and the domain a source's learned size is held to.
 */

import type { PixelSize } from "../../types/index.ts";
import assert from "node:assert/strict";
import { getSourceDomain } from "../../config/services/services.ts";

// The predefined channel the registration rows register and the recorder rows file their records under.
export const CHANNEL_KEY = "abc";

// The size the rows record as delivered: beneath every preset above the smallest, and no preset's own size, so a fitted surface reads apart from a preset.
export const DELIVERED: PixelSize = { height: 576, width: 1024 };

/**
 * Returns the domain a source's own URL names, the domain its learned size is held to.
 * @param sourceKey - The source's key. Defaults to the channel's own entry, the source a tune of the channel reaches first while no selection moves it.
 * @returns The domain.
 */
export function sourceDomain(sourceKey = CHANNEL_KEY): string {

  const domain = getSourceDomain(sourceKey);

  assert.ok(domain, "precondition: the source resolves to a domain");

  return domain;
}
