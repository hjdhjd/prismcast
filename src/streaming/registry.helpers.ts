/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * registry.helpers.ts: Test-only helper for constructing StreamRegistryEntry fixtures. Co-located with the registry module. Consumed across the streaming/ and
 * hdhr/ test suites to build entries with sensible defaults that any single test can override.
 *
 * This factory is the single source of test-data defaults, so every dependent suite reasons about the same StreamRegistryEntry defaults. Every test that
 * needs an entry imports the same factory and overrides only the fields its scenario cares about, rather than maintaining a per-file variant whose defaults
 * could drift subtly out of agreement. The identity is overridden as a whole object, mirroring the whole-identity replacement production performs.
 *
 * The streamIdStr default uses the production formatter (generateStreamId in setup.ts) so the fixture shape stays in lockstep with what production actually
 * writes. If production changes the format - e.g., a different request-id length or prefix shape - tests pick up the change automatically rather than asserting
 * against a stale "test-stream-NN" placeholder that no real stream ever carries.
 *
 * Beside the entry, a stream's termination controller is registered here for the suites that drive setupStream, which takes the stream's signal from its
 * registration rather than registering one of its own, and the suites that read the idle sweep take the page an established entry holds, the sweep's cadence
 * and the last sweep a window leaves short of its span from here.
 */

import type { NativeProxy, NativeProxyStats } from "../native/proxy.ts";
import type { NativeStreamIdentity, SourceAttempt, StreamRegistryEntry } from "./registry.ts";
import { createHLSState, getNextStreamId, makePendingCaptureIdentity } from "./registry.ts";
import { registerAbortController, unregisterAbortController } from "../utils/index.ts";
import { CAPTURE_BASELINE_CODEC } from "../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import { DEFAULTS } from "../config/settings/userConfig.ts";
import type { ManifestInterceptionResult } from "../browser/network/manifestInterceptor.ts";
import type { Nullable } from "../types/index.ts";
import type { Page } from "puppeteer-core";
import { declareKeysOf } from "../testing.helpers.ts";
import { generateStreamId } from "./setup/setup.ts";
import { getCaptureCodecString } from "./codec.ts";
import { getPresetViewport } from "../config/settings/presets.ts";
import { getStreamClock } from "./streamClock.ts";
import { makeStreamSettings } from "../config/settings/streamSettings.helpers.ts";

/**
 * Compile-time-complete enumeration of every key in StreamRegistryEntry. Pair with assertSameShape in registry.helpers.test.ts to catch drift in either
 * direction:
 *
 * - If StreamRegistryEntry gains a key, declareKeysOf's completeness check fails to compile - the array must be updated.
 * - Once the array is updated, the assertSameShape test fails - the factory must populate the new key.
 *
 * Drift can never silently land. The exported list is consumed only by the parity test (the runtime cost is a single sorted-array comparison once per test
 * run); production code paths use the type directly.
 */
export const STREAM_REGISTRY_ENTRY_KEYS = declareKeysOf<StreamRegistryEntry>()([

  "bitrateMode",
  "channelName",
  "clientAddress",
  "codec",
  "codecString",
  "failover",
  "fallbackOff",
  "hls",
  "id",
  "identity",
  "info",
  "monitor",
  "mpegTsClientCount",
  "page",
  "preTuned",
  "probeIdentity",
  "settings",
  "sourceAttempts",
  "startMonotonic",
  "startTime",
  "streamIdStr",
  "surface",
  "url"
] as const);

/**
 * Constructs a NativeStreamIdentity with neutral defaults for tests, to be handed to makeRegistryEntry as a whole-identity override exactly as production writes
 * one. The proxy is the single member with no neutral value the type admits - the type says a native stream always has one - so the factory widens a stand-in into the
 * handle here, once, rather than every suite repeating the same widening around its own partial.
 *
 * The stand-in answers the calls termination makes of any registered stream's proxy (stop and getStats), so a native fixture is safe to tear down without every
 * suite building a proxy it never meant to exercise. A scenario that drives the proxy supplies its own through the override.
 * @param overrides - Partial identity members to override the defaults, most often a stand-in proxy the scenario drives.
 * @returns A fully-populated NativeStreamIdentity.
 */
export function makeNativeIdentity(overrides: Partial<NativeStreamIdentity> = {}): NativeStreamIdentity {

  const inertProxy = {

    getStats: (): NativeProxyStats => ({ fetchErrors: 0, segmentsFetched: 0, tokenRefreshes: 0 }),
    stop: (): void => { /* inert */ }
  } as NativeProxy;

  return {

    captureCodec: null,
    mode: "native",
    nativeBandwidth: 0,
    nativeContainer: null,
    nativeFrameRate: null,
    nativeProxy: inertProxy,
    nativeResolution: null,
    reestablishManifest: async (): Promise<Nullable<ManifestInterceptionResult>> => null,
    ...overrides
  };
}

/**
 * Constructs a StreamRegistryEntry with sensible defaults for tests. Defaults are deliberately neutral - empty/null/zero for every nullable field, a fresh HLSState, a
 * fresh id from getNextStreamId, a stable test URL, the pending capture identity a real stream is born with, the snapshot of the default settings, the default preset's
 * surface with reason preset, the variable bitrate mode, and the baseline codec with the codec string those settings and that surface derive. A test that wants
 * native mode overrides the identity whole, exactly as production does. Tests override the subset of fields their scenario cares about via the overrides
 * parameter.
 *
 * The id default comes from getNextStreamId() so registry-keyed assertions stay deterministic relative to the order of registry usage in a test file: every
 * call returns a unique id. Tests that need a specific id should set it explicitly via overrides.id.
 *
 * The streamIdStr default is computed from the resolved channelName/url via the production generateStreamId formatter, so the fixture shape matches what
 * production writes (e.g., "channelName-abc123" or "domain-abc123"). Tests that need a deterministic stream-id-string for log-prefix assertions should set it
 * explicitly via overrides.streamIdStr.
 *
 * The two starts are read back to back from one clock, as a registration reads them: the stream clock, which a suite sets through useStreamsOnClock(), unless the
 * caller hands another. A suite whose clock stamps the entry needs to override neither start, and the access stamp's default of 0 reads as long ago on the test
 * clock, and on the system clock once the host has been up longer than the window a reader measures it against.
 *
 * @param overrides - Partial fields to override the defaults. Spread into the returned entry.
 * @param options - How the entry's starts are read.
 * @param options.clock - The clock both starts are read from. Defaults to the stream clock.
 * @returns A fully-populated StreamRegistryEntry suitable for use in registry/lifecycle/clients tests.
 */
export function makeRegistryEntry(overrides: Partial<StreamRegistryEntry> = {}, { clock = getStreamClock() }: { clock?: Clock } = {}): StreamRegistryEntry {

  const id = overrides.id ?? getNextStreamId();
  const channelName = overrides.channelName ?? null;
  const url = overrides.url ?? "https://example.test/stream";
  const streamIdStr = overrides.streamIdStr ?? generateStreamId(channelName ?? undefined, url);
  const settings = makeStreamSettings();
  const viewport = getPresetViewport(DEFAULTS);

  return {

    bitrateMode: "variable",
    channelName,
    clientAddress: null,
    codec: CAPTURE_BASELINE_CODEC,
    codecString: getCaptureCodecString(CAPTURE_BASELINE_CODEC, { bitrate: settings.videoBitsPerSecond, frameRate: settings.frameRate, ...viewport }),
    failover: null,
    fallbackOff: false,
    hls: createHLSState(),
    id,
    identity: makePendingCaptureIdentity(),
    info: { lastPlaylistRequest: 0, storeKey: "test-channel" },
    monitor: null,
    mpegTsClientCount: 0,
    page: null,
    preTuned: false,
    probeIdentity: null,
    settings,
    sourceAttempts: [],
    startMonotonic: clock.monotonic(),
    startTime: clock.now(),
    streamIdStr,
    surface: { ...viewport, reason: "preset" },
    url,
    ...overrides
  };
}

/**
 * Constructs a stream's record of one source attempt with neutral defaults for tests: a tune's attempt still running, labeled by its key, begun at a monotonic
 * start of zero with no duration yet, and tuning a URL its key names. A row sets the outcome, the settle instant and the duration for a record that settled, as
 * the walk writes them.
 * @param overrides - The record's members to set, its key among them.
 * @returns The record.
 */
export function makeSourceAttempt(overrides: Partial<SourceAttempt> & Pick<SourceAttempt, "key">): SourceAttempt {

  return { durationMs: null, failover: false, icon: { domain: overrides.key + ".test" }, label: overrides.key, outcome: null, settledAt: null, startMonotonic: 0,
    url: "https://" + overrides.key + ".test/watch", ...overrides };
}

/**
 * A stream's termination controller, registered under the stream's string id until the handle is disposed.
 */
export interface RegisteredStreamController extends Disposable {

  // The controller registered for the stream. A row aborts it to stand in for terminateStream, and hands its signal to the setup it drives.
  readonly controller: AbortController;
}

/**
 * Registers a stream's termination controller under its string id, as a stream's registration registers it, until the handle is disposed, which releases it as
 * terminateStream does. A row that drives setupStream hands it the controller's signal, while the evaluate calls inside read the registered controller through
 * the stream context, so the one controller reaches the setup and those calls alike, and a row holds the handle with a using declaration so no later row meets
 * the controller registered.
 * @param streamIdStr - The stream's string id, the one the row's setup runs under.
 * @returns The handle carrying the registered controller.
 */
export function registerStreamController(streamIdStr: string): RegisteredStreamController {

  const controller = new AbortController();

  registerAbortController(streamIdStr, controller);

  return { controller, [Symbol.dispose]: (): void => { unregisterAbortController(streamIdStr); } };
}

// The page an established stream's entry holds, which marks its setup complete. It reports itself closed, so the teardown has no close to send to it.
export const ESTABLISHED_PAGE = { isClosed: (): boolean => true } as unknown as Page;

// The idle sweep's cadence, a copy of the interval app.ts's startIdleCleanup runs it on.
export const SWEEP_INTERVAL_MS = 10000;

/**
 * Returns the last sweep a window leaves short of its span, a whole number of sweep intervals from the window's start, so the sweep after it is at the span.
 * @param spanMs - The window's span.
 * @returns How long after the window's start that sweep runs.
 */
export function lastSweepShortOf(spanMs: number): number {

  return (Math.ceil(spanMs / SWEEP_INTERVAL_MS) - 1) * SWEEP_INTERVAL_MS;
}
