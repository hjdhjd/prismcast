/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sourceHealth.helpers.ts: Test-only helpers naming the sources a row's tune reaches, and the channel's tune read back through readChannelTune.
 */

import type { MarkedTune } from "./sourceHealth.ts";
import { readChannelTune } from "./sourceHealth.ts";

// The source a row's tune reaches, unless the row names its own.
export const SOURCE = "first-source";

// The channel a row's tune reaches its source as, whose binding the source's results are recorded under, unless the row names its own.
export const CHANNEL: MarkedTune["channel"] = { url: "https://www.stub-health.test/live" };

// The same source under another binding, as a profile edit or a request's profile override leaves it.
export const OTHER_BINDING: MarkedTune["channel"] = { ...CHANNEL, profile: "stub-profile" };

/**
 * Builds what a result names: a source on a domain, tuned as a channel whose binding the result is recorded under.
 * @param domain - The registrable domain of the source's URL.
 * @param source - The source the tune reached.
 * @param channel - The channel the source was tuned as.
 * @returns The marked tune.
 */
export function tuneOn(domain: string, source = SOURCE, channel = CHANNEL): MarkedTune {

  return { channel, domain, source };
}

/**
 * Reads a channel's tune over the sources the given tunes name, each under the binding and domain its tune names.
 * @param tunes - The channel's sources, as the rows' tunes name them.
 * @returns The channel's tune, or null when none stands.
 */
export function tuneOf(...tunes: MarkedTune[]): ReturnType<typeof readChannelTune> {

  return readChannelTune(tunes.map(({ channel, domain, source }) => ({ channel, domain, sourceKey: source })));
}
