/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * attempt.ts: What a tune attempt is: the types and the helpers a channel's walk, its failover, its results and its setup share.
 */

import { LOG, extractDomain, formatError } from "../../utils/index.ts";
import type { Nullable, ResolvedChannel, SignInSubject } from "../../types/index.ts";
import type { SourceAttempt, SourceAttemptOutcome, StreamRegistryEntry } from "../registry.ts";
import type { StreamSetupResult, TabReplacementHandlerFactory } from "../setup/setup.ts";
import type { TuneSource, TuneSources } from "../requests/hls.ts";
import type { CompleteStreamSetupOptions } from "../setup/completion.ts";
import type { DeliveredSizeEvent } from "../recovery/recovery.ts";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import type { MonitorCallbacks } from "../recovery/monitor/contract.ts";
import type { ProbeCacheIdentity } from "../../native/probe.ts";
import type { ReplacementNote } from "../setup/replacementCapture.ts";
import type { TuneFailureReading } from "../setup/setupFailure.ts";

/**
 * What a stream tunes: a channel's sources, in the order validateChannel read them, which the tune walks until one plays, or an ad-hoc URL, which has no channel
 * identity and so no sources, no health results and one attempt.
 */
export type StreamTarget =
  { sources: TuneSources; url?: undefined } |
  { sources?: undefined; url: string };

/**
 * Returns the URL a target's tune reaches first: its first source's, or the ad-hoc URL.
 * @param target - What the stream tunes.
 * @returns The URL.
 */
export function firstTuneUrl(target: StreamTarget): string {

  return target.sources ? target.sources[0].channel.url : target.url;
}

/**
 * One attempt of a tune's walk: the source it tries and everything read off that source for the attempt, so the attempt that plays carries its own source's facts
 * into every step after its setup and none of an earlier attempt's.
 */
export interface TuneAttempt {

  // The channel as the attempt's source resolves it, or undefined for an ad-hoc stream.
  readonly channel: ResolvedChannel | undefined;

  // The attempt's own controller, which the stream's owner aborts once the stream leaves the attempt's source or stops awaiting the attempt, and a tune's walk
  // once it lets the attempt go, so its setup and every replacement its handler builds stop and discard.
  readonly controller: AbortController;

  // Whether the service the attempt tunes declares that an account holds one stream, which closes the attempt's tab replacement first and lets the walk end
  // PrismCast's own idle stream there at its limit.
  readonly holdsOneStream: boolean;

  // The note the attempt's replacement handler writes at every answer, which the owner holding the playing attempt reads at a switch.
  readonly note: ReplacementNote;

  // The recorder the attempt's health monitor reports delivered sizes to, or undefined for an ad-hoc stream, which has no records to keep.
  readonly onDeliveredSize: ((event: DeliveredSizeEvent) => void) | undefined;

  // The owner's answer to a limit screen the attempt's page navigation meets, read over the service the attempt tunes.
  readonly onStreamLimit: NonNullable<MonitorCallbacks["onStreamLimit"]>;

  // The probe-cache identity the attempt resolves under.
  readonly probeIdentity: ProbeCacheIdentity;

  // The stream's record of the attempt, or null for an ad-hoc stream, which records none.
  readonly record: Nullable<SourceAttempt>;

  // The attempt's signal, its walk's and its own controller's composed, which its setup reads, so the walk's end and the attempt's own abort each end its tune.
  readonly signal: AbortSignal;

  // The key of the source the attempt tries, or undefined for an ad-hoc stream.
  readonly sourceKey: string | undefined;

  // The factory the attempt's setup builds its tab replacement handler with.
  readonly tabReplacementFactory: TabReplacementHandlerFactory;

  // The domain of the source's URL and the source, which the attempt's result and delivered sizes are filed under, the sign-in subject its play verifies, its
  // service tag, and whether the source is on a channel website, whose play verifies its subject only on the site's own confirmed answer and whose failed tune
  // reads a site's TV provider link, or null for an ad-hoc stream.
  readonly tuned: Nullable<{ readonly channelWebsite: boolean; readonly domain: string; readonly serviceTag: string; readonly sourceKey: string;
    readonly subject: SignInSubject; }>;

  // The URL the attempt tunes.
  readonly url: string;
}

/**
 * How a walk begins an attempt: what begins it, and the walk's signal, which the attempt composes its own controller with.
 */
export interface AttemptLaunch {

  /* What begins the attempt: a tune's walk trying its next source, which writes the attempt's URL to the entry as it begins; the head start a tune's walk begins
   * beside a slow attempt, which writes none, so only the attempt that plays reaches the entry; or a failover walk tuning a source in the background for a stream
   * that already plays another, which writes none before its switch and marks the attempt's record.
   */
  readonly kind: "failover" | "headStart" | "tune";

  // The walk's signal: the stream's for its tune's walk, and the stream's composed with the failover walk's controller for a failover candidate.
  readonly signal: AbortSignal;
}

/**
 * Composes the binding an attempt tunes a source under: the source's channel with the request's profile override in place. The attempt's probe-cache stamp is
 * built from it, and a recent failure is recorded and cleared under it, so the failure an override meets and the play an override gets each stand for the override
 * alone and leave the stored binding's recent failure as it was. A result is recorded under it as well, so a result an override gets replaces the source's
 * results, and the stored binding reads none until a tune of its own.
 * @param channel - The channel the attempt's source resolves to.
 * @param profileOverride - The request's profile override, when it set one.
 * @returns The channel the attempt tunes.
 */
export function tunedBinding(channel: ResolvedChannel, profileOverride?: string): ResolvedChannel {

  return { ...channel, profile: profileOverride ?? channel.profile };
}

/**
 * What a walk's boundary stops it for before another attempt: the stream ended or its stop signal fired, login mode began, PrismCast began shutting down, or the
 * stream has no client left to tune for.
 */
export type WalkStop = "ended" | "loginMode" | "noClient" | "shutdown";

/**
 * Releases what a setup produced that no stream will take: the setup of a stream terminated while it ran, and of an attempt a walk stopped waiting on before it
 * returned, an attempt the walk's time limit cut and one the walk let go of among them.
 * @param setup - The orphaned setup.
 */
export function releaseOrphanedSetup(setup: StreamSetupResult): void {

  setup.cleanup().catch((error: unknown) => {

    LOG.debug("streaming:setup", "Cleanup error for terminated pending stream: %s.", formatError(error));
  });
}

/**
 * Keeps a settle handler on the setup of an attempt a walk let go of before reading how it ended, since nobody waits on it: a late return is released as a
 * terminated stream's setup is, and a late failure is noted at debug.
 * @param options - The attempt's setup and the stream's name for the line.
 * @param options.displayName - The stream's name for the line.
 * @param options.running - The attempt's setup, settled or not.
 */
export function releaseLetGoSetup({ displayName, running }: { readonly displayName: string; readonly running: Promise<StreamSetupResult> }): void {

  void running.then(releaseOrphanedSetup, (error: unknown) => {

    LOG.debug("streaming:setup", "The tune the walk let go of for %s failed later: %s.", displayName, formatError(error));
  });
}

/**
 * Settles one attempt's record, the one rule every settle writes by: how the attempt settled, the time of day it settled at, which the stream's status shows its
 * row at, and how long it took, the settle's monotonic reading less the record's monotonic start, so a step of the time of day while the attempt ran moves the
 * time its row shows and never its duration. Each caller hands both readings of one instant, read back to back from the walk's clock.
 * @param record - The attempt's record.
 * @param options - How the attempt settled and the two readings of its settle.
 * @param options.now - The time of day the attempt settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant.
 * @param options.outcome - How the attempt settled.
 */
export function settleAttemptRecord(record: SourceAttempt, { now, nowMonotonic, outcome }: { readonly now: number; readonly nowMonotonic: number;
  readonly outcome: SourceAttemptOutcome; }): void {

  record.durationMs = nowMonotonic - record.startMonotonic;
  record.outcome = outcome;
  record.settledAt = now;
}

/**
 * The attempt of a walk that played, with what its setup produced, beside the walk's order as it played and every source an attempt of it settled, so the stream's
 * failover takes the sources the walk never tried, in the walk's order.
 */
export interface PlayedAttempt {

  // The attempt, whose source every step after setup reads.
  readonly attempt: TuneAttempt;

  // The walk's order as it played, a limit or a sign-in wall having moved a service's later sources behind the rest.
  readonly order: readonly Nullable<TuneSource>[];

  // What the attempt's setup produced.
  readonly setup: StreamSetupResult;

  // The source the attempt tried, or null for an ad-hoc stream's one attempt.
  readonly source: Nullable<TuneSource>;

  // Every source an attempt of the walk settled, failed or played.
  readonly tried: ReadonlySet<TuneSource>;
}

/**
 * The owner of a stream's sources, built once by the stream's tune walk and shared by every attempt any walk of the stream begins: the stream's setup options with
 * its pending entry, its name for the owner's lines, its stop signal, the setup collaborators, and the hand-offs every monitor of the stream reports its source
 * through.
 */
export interface SourceOwner {

  // The setup collaborators and the clock.
  readonly deps: InitializeStreamDeps;

  // The stream's name for the owner's lines: the channel's name, or the URL of an ad-hoc stream.
  readonly displayName: string;

  // The hand-off every monitor of the stream gives up on its source through.
  readonly onSourceFailed: MonitorCallbacks["onSourceFailed"];

  // The hand-offs every monitor of the stream tells that the source it plays recovered, or that it struggles.
  readonly onSourceRecovered: NonNullable<MonitorCallbacks["onSourceRecovered"]>;
  readonly onSourceStruggling: NonNullable<MonitorCallbacks["onSourceStruggling"]>;

  // The stream's setup options, its pending entry among them.
  readonly options: CompleteStreamSetupOptions;

  // The stream's stop signal.
  readonly signal: AbortSignal;
}

/**
 * The limit a walk's attempts are raced against: whether it has fired, read live after each race, and the promise it settles.
 */
export interface WalkLimit {

  readonly fired: boolean;
  readonly promise: Promise<null>;
}

/**
 * How one attempt of a walk ended: the walk's limit fired with its setup still running, the attempt's own signal was aborted and it settled nothing, its setup
 * failed and was settled with the walk's reading, or its setup returned. A failed attempt carries both readings of its settle, back to back from the walk's clock:
 * the time of day its record settles at, and the monotonic reading the walk's next boundary and a one-stream service's reclaim read the stream's clients against.
 */
export type AttemptEnd =
  { readonly failure: unknown; readonly kind: "aborted" } |
  { readonly failure: unknown; readonly kind: "failed"; readonly reading: TuneFailureReading; readonly settledAt: number; readonly settledMonotonic: number } |
  { readonly kind: "limit"; readonly running: Promise<StreamSetupResult> } |
  { readonly kind: "played"; readonly setup: StreamSetupResult };

/**
 * How an attempt's setup answered its race against the walk's limit, before the walk reads it: what the setup produced, or the failure it rejected with, the
 * limit's own answer producing neither.
 */
export interface AttemptAnswer {

  readonly failure: unknown;
  readonly setup: Nullable<StreamSetupResult>;
}

/**
 * An attempt a walk launched: the attempt and the source it tries, its setup, and that setup's answer to the walk's limit race, which only the walk reads, through
 * readAttemptEnd, so an attempt the walk stops attending before it reads the answer settles nothing however its setup answered.
 */
export interface LaunchedAttempt {

  // The setup's answer to the race against the walk's limit. It never rejects.
  readonly answered: Promise<AttemptAnswer>;

  // The attempt.
  readonly attempt: TuneAttempt;

  // The attempt's setup, settled or not, through which a cut or abandoned attempt's late return is released.
  readonly running: Promise<StreamSetupResult>;

  // The source the attempt tries, or null for an ad-hoc stream's one attempt.
  readonly source: Nullable<TuneSource>;
}

/**
 * What wakes a tune's walk: an attempt it attends answered, or the head start of its own attempt lapsed.
 */
export type WalkWake = { readonly answer: AttemptAnswer; readonly kind: "answered"; readonly launched: LaunchedAttempt } |
  { readonly kind: "lapsed"; readonly launched: LaunchedAttempt };

/**
 * Drops an attempt's record from the stream, for an attempt that lists no row: one the walk tries again at once, or one the owner or a tune's walk aborted or
 * released before it settled, whose source stays untried. A record already dropped, and the attempt of an ad-hoc stream, which records none, drop nothing.
 * @param entry - The stream's registry entry.
 * @param attempt - The attempt whose record drops.
 */
export function dropAttemptRecord(entry: StreamRegistryEntry, attempt: TuneAttempt): void {

  const index = attempt.record ? entry.sourceAttempts.indexOf(attempt.record) : -1;

  if(index !== -1) {

    entry.sourceAttempts.splice(index, 1);
  }
}

/**
 * Moves the sources on a service behind the rest, each group in its own order. A limit and a sign-in wall are the service's, which every later source on that
 * service would meet as well, so a walk moves those sources behind the rest, where they are still tried when nothing else plays.
 * @param sources - The sources to order.
 * @param domain - The service's domain.
 * @returns The sources, those on the service last.
 */
export function moveServiceBehind<T extends Nullable<TuneSource>>(sources: readonly T[], domain: string): T[] {

  const onDomain = (source: T): boolean => (source !== null) && (extractDomain(source.channel.url) === domain);

  return [ ...sources.filter((source) => !onDomain(source)), ...sources.filter(onDomain) ];
}
