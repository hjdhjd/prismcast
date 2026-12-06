/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * walk.helpers.ts: Test-only scaffolding the walk suite and the failover suite share: the channel and the list their rows tune under, the scripted setup that
 * records what each attempt was handed and answers as a row scripts it, the hooks that set up and unwind a walking row's world on the row's clock, and the
 * helpers their rows call to fail, rank, read and reclaim. Excluded from the build emit by the *.helpers.ts pattern in tsconfig.build.json.
 */

import type { Browser, Page } from "puppeteer-core";
import type { StreamSetupOptions, StreamSetupResult } from "../setup/setup.ts";
import { clearLoginState, setLoginDeps, startLoginMode } from "../../browser/window/loginMode.ts";
import { extractDomain, setGracefulShutdown, unregisterAbortController } from "../../utils/index.ts";
import { flushHealthStateNow, loadHealthState } from "../../config/services/health/healthFile.ts";
import { getResolvedChannel, getSourceDomain, readTuneWalk, setChannelSources, setServiceOrder } from "../../config/services/services.ts";
import { getStream, registerStream, unregisterStream } from "../registry.ts";
import { initializeUserChannels, mutateChannels } from "../../config/channels/store/loadedChannels.ts";
import { makeAfterSetupDeps, makePlayedSetupResult } from "../../testing.helpers.ts";
import { markSourceFailed, readSourceDelivery } from "../../config/services/health/sourceHealth.ts";
import { mkdtemp, rm } from "node:fs/promises";
import { resetSourceDemotion, setServiceStreamReader } from "../../config/services/demotion.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import type { Nullable } from "../../types/index.ts";
import type { SourceDelivery } from "../../config/services/health/healthRecords.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import { StreamSetupError } from "../setup/setupFailure.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { deleteChannelStreamId } from "../lifecycle.ts";
import { initializeDataDir } from "../../config/paths.ts";
import { makeRegistryEntry } from "../registry.helpers.ts";
import os from "node:os";
import path from "node:path";
import { serviceStreamReader } from "../capacity.ts";
import { useStreamsOnClock } from "../streamClock.helpers.ts";
import { validateChannel } from "../requests/hls.ts";

// The channel the scripted rows tune. With the row's list saved its walk is its own website, then Hulu, then YouTube TV.
export const CHANNEL = "abc";

// The list every walking row saves, under which the channel's walk names its website, then Hulu, then YouTube TV.
export const LIST = [ "hulu", "yttv" ];

// A page that answers what a stream's termination asks of its page, whether it is open and its close, for a row that ends a stream holding one.
const OPEN_PAGE = { close: async (): Promise<void> => undefined, isClosed: (): boolean => false } as unknown as Page;

// What each attempt's setup was handed, in order, and the unwinding each played attempt and each other stream the row registered owes.
export let handed: StreamSetupOptions[] = [];
export let unwinds: (() => void)[] = [];

/**
 * How a scripted attempt answers: it plays, it fails with the given error, or it runs the row's moment first and then answers.
 */
export type Answer = Error | "play" | { readonly answer: Error | "play"; readonly during: (options: StreamSetupOptions) => Promise<void> | void };

/**
 * Builds the result a played attempt answers with through the shared double, and registers its unwinding with the row's.
 * @param options - What the attempt's setup was handed.
 * @param clock - The row's clock, on which the result's capture delivers its sound.
 * @param cleanups - Counts the result's cleanup calls, when a row reads them.
 * @returns The setup result.
 */
export function playedResult(options: StreamSetupOptions, clock: TestClock, cleanups?: { count: number }): StreamSetupResult {

  const { result, unwind } = makePlayedSetupResult(options, { cleanups, clock });

  unwinds.push(unwind);

  return result;
}

/**
 * Builds the collaborators a row's tune reaches: a setup that records its options and answers each attempt as the row scripts it, the attempt past the script's end
 * playing, the row's clock, and the collaborators after setup.
 * @param answers - How each attempt answers, in order.
 * @param clock - The clock the walk reads and arms its time limit on.
 * @returns The substituted collaborators.
 */
export function makeDeps(answers: readonly Answer[], clock: TestClock): InitializeStreamDeps {

  return {

    ...makeAfterSetupDeps(clock),
    clock,
    setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

      const step = answers[handed.length] ?? "play";

      handed.push(options);

      const answer = (typeof step === "object") && !(step instanceof Error) ? step : { answer: step, during: (): void => { /* Nothing happens during it. */ } };

      await answer.during(options);

      if(answer.answer instanceof Error) {

        throw answer.answer;
      }

      return playedResult(options, clock);
    }
  };
}

/**
 * Builds a setup failure the walk tries the next source on, a tune that did not start playing.
 * @returns The failure.
 */
export function unplayed(): StreamSetupError {

  return new StreamSetupError("Stream error.", 500, "Failed to start stream.", { cause: new Error("navigation refused") });
}

/**
 * Builds a setup failure whose cause the walk reads, as setupStream shapes each.
 * @param cause - The failure's cause.
 * @param statusCode - The failure's status.
 * @returns The failure.
 */
export function failedWith(cause: Error, statusCode = 500): StreamSetupError {

  return new StreamSetupError("Stream error.", statusCode, "Failed to start stream.", { cause });
}

/**
 * Reads the fallback warnings a row's log mock recorded.
 * @param warn - The warn mock.
 * @returns Each fallback warning's arguments.
 */
export function fallbackLines(warn: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] {

  return warn.mock.calls.filter((call) => call.arguments[0] === "Falling back to %s for %s: %s %s.").map((call) => call.arguments);
}

/**
 * Reads how a source's last establishment delivered, under the binding and the source's domain a tune of it reads.
 * @param sourceKey - The source's key.
 * @returns The delivery, or null when the source has not established.
 */
export function deliveryOf(sourceKey: string): Nullable<SourceDelivery> {

  const channel = getResolvedChannel(sourceKey);

  assert.ok(channel, "precondition: the source resolves to a channel");

  return readSourceDelivery(sourceKey, { channel, domain: getSourceDomain(sourceKey) });
}

/**
 * Drives the real login-mode flag true through the production login override, as the login suite does.
 */
export async function beginLoginMode(): Promise<void> {

  const page = { close: async (): Promise<void> => undefined, goto: async (): Promise<void> => undefined, isClosed: (): boolean => false, off: (): void => undefined,
    on: (): void => undefined } as unknown as Page;

  setLoginDeps({

    getBrowserInstance: (): Browser => ({ connected: true, newPage: async (): Promise<Page> => page }) as unknown as Browser,
    openLoginPage: async (target: Browser): Promise<Page> => target.newPage(),
    prepareLoginPage: async (): Promise<void> => { /* No site on the stub login page needs preparing. */ },
    restartBrowserIfImpairedAndIdle: async (): Promise<void> => { /* No marked browser to relaunch here. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Not exercised here. */ }
  });

  await startLoginMode("https://www.stub-login.test/login");
}

// The row's clock, which its walk, stream delivery and the demotion memory read, then the temporary directory the row's stores keep their data in and the call
// that puts stream delivery back on the system clock, each set by beginWalkRow.
export let clock: TestClock;
let dir: string;
let restoreStreams: () => void;

/**
 * Starts a walking row, registered as a beforeEach by each top-level describe whose rows tune on this file's clock: a fresh record of what each attempt's setup is handed
 * and of the unwinding the row owes, a new clock that stream delivery and the demotion memory read, a temporary data directory holding the user channels and
 * the health store, the row's list saved, and the production stream reader registered with the demotion memory.
 */
export async function beginWalkRow(): Promise<void> {

  handed = [];
  unwinds = [];
  clock = new TestClock(Date.now());

  // Stream delivery reads the walk's clock, so a request a row sends stamps the stream on the timeline the walk's client terms read.
  restoreStreams = useStreamsOnClock(clock);
  dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-walk-test-"));
  initializeDataDir(dir);
  await initializeUserChannels();
  await loadHealthState(null, new TestClock(1700000000000));
  setServiceOrder(LIST);

  // The memory reads the walk's clock, so a row that advances the walk's time moves a recent failure's window with it, and it reads the streams PrismCast holds
  // on each service through the production reader the composition root registers, so a service at its limit is tried last as it is in production.
  resetSourceDemotion(clock);
  setServiceStreamReader(serviceStreamReader);
}

/**
 * Unwinds a walking row, registered as an afterEach beside beginWalkRow: stream delivery back on the system clock, each played attempt's unwinding and each other stream
 * the row registered, each stream an attempt left registered with its stop signal, the channel's stream id, login mode, the shutdown flag, the saved sources and list,
 * and the row's data directory once the health store has flushed.
 */
export async function endWalkRow(): Promise<void> {

  restoreStreams();

  for(const unwind of unwinds) {

    unwind();
  }

  for(const options of handed) {

    if(getStream(options.numericStreamId)) {

      unregisterAbortController(options.streamId);
      unregisterStream(options.numericStreamId);
    }
  }

  deleteChannelStreamId(CHANNEL);
  clearLoginState();
  setGracefulShutdown(false);
  setChannelSources({});
  setServiceOrder([]);
  await flushHealthStateNow();
  initializeDataDir(os.tmpdir());
  await rm(dir, { force: true, recursive: true });
}

/**
 * Starts a fresh record of what each attempt's setup is handed, for a row that reads one tune's attempts apart from an earlier tune's and for a describe whose own
 * hook starts the record, since a suite cannot assign a binding it imports.
 */
export function clearHanded(): void {

  handed = [];
}

/**
 * Turns automatic ranking on for the row and fails the website twice under its own binding and domain, which lowers its band to failing and writes nothing
 * to the demotion memory, so the ranking alone walks Hulu first while the head of the rank stays the website.
 * @param t - The row's context, which restores the switch.
 */
export function rankPastTheWebsite(t: TestContext): void {

  const automaticRanking = CONFIG.channels.automaticRanking;
  const channel = getResolvedChannel(CHANNEL);

  assert.ok(channel, "precondition: the website resolves");
  CONFIG.channels.automaticRanking = true;
  t.after(() => { CONFIG.channels.automaticRanking = automaticRanking; });

  const failed = { channel, domain: getSourceDomain(CHANNEL), source: CHANNEL };

  markSourceFailed(CHANNEL, failed, "failed");
  markSourceFailed(CHANNEL, failed, "failed");

  const { first, ranked, walk } = readTuneWalk(CHANNEL);

  assert.deepEqual({ first, head: walk[0], ranked }, { first: CHANNEL, head: "abc-hulu", ranked: true },
    "precondition: the ranking walks Hulu first, the head of the rank still the website");
}

/**
 * Reads the sources the channel's next tune walks, as a route's validation reads them.
 * @returns The source keys in the order the tune tries them.
 */
export function nextWalk(): string[] {

  const validation = validateChannel(CHANNEL);

  assert.ok(validation.valid, "precondition: the channel validates");

  return validation.sources.map(({ key }) => key);
}

// DirecTV's URL. DirecTV declares that an account holds one stream, so one stream registered on its domain puts the service at its limit.
export const DIRECTV_URL = "https://stream.directv.com";

// DirecTV's domain, which the memory keys the service's limit by.
export const DIRECTV_DOMAIN = extractDomain(DIRECTV_URL);

/**
 * Saves the order a reclaim row ranks: DirecTV first, then Hulu.
 */
export function rankDirecTVFirst(): void {

  setChannelSources({ [CHANNEL]: { first: [ "abc-directv", "abc-hulu" ] } });
  setServiceOrder([ "directv", "hulu" ]);
}

/**
 * Registers another stream for the walk to find at the limit, unregistered when the row unwinds.
 * @param ageMs - How long before the row's instant the stream's last request was.
 * @param overrides - What the row changes on the stream.
 * @returns The registered stream.
 */
export function registerPeer(ageMs: number, overrides: Partial<StreamRegistryEntry> = {}): StreamRegistryEntry {

  const peer = makeRegistryEntry({ page: OPEN_PAGE, url: DIRECTV_URL, ...overrides });

  peer.info.lastPlaylistRequest = clock.monotonic() - ageMs;
  registerStream(peer);
  unwinds.push(() => { unregisterStream(peer.id); });

  return peer;
}

/**
 * Writes a second DirecTV source for the channel, a user variant on another DirecTV URL, which the groups keep as a source of its own because its binding differs
 * from the catalog variant's, and ranks the channel's sources in the given order.
 * @param first - The sources the channel names first.
 */
export async function addSecondDirecTV(first: readonly string[]): Promise<void> {

  await mutateChannels((data) => {

    data.channels["abc-mine"] = { canonicalKey: CHANNEL, url: DIRECTV_URL + "/watch/abc" };
  });
  setChannelSources({ [CHANNEL]: { first: [...first] } });
  setServiceOrder([ "directv", "hulu" ]);
}
