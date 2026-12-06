/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * launch.ts: The functions that begin, launch and end a tune attempt.
 */

import type { AttemptAnswer, AttemptEnd, AttemptLaunch, LaunchedAttempt, SourceOwner, TuneAttempt, WalkLimit, WalkStop } from "./attempt.ts";
import { LOG, extractDomain, formatError, isGracefulShutdown } from "../../utils/index.ts";
import { SETUP_CEILING_MS, answerNavigationLimit, hasNoClient, readProviderStreamLimit } from "../capacity.ts";
import type { SourceAttempt, StreamRegistryEntry } from "../registry.ts";
import { StreamSetupError, TIME_LIMIT_READING, labelTuneSource } from "../setup/setupFailure.ts";
import { createDeliveredSizeRecorder, recordFailureAgainstSource, settleFailedAttempt } from "./results.ts";
import { dropAttemptRecord, firstTuneUrl, releaseLetGoSetup, releaseOrphanedSetup, settleAttemptRecord, tunedBinding } from "./attempt.ts";
import { getCaptureVideoRate, getStream } from "../registry.ts";
import { getServiceMeta, getServiceTagForChannel, isChannelWebsite, resolveServiceTag, resolveSignInSubject, resolveSourceIcon } from "../../config/services/services.ts";
import type { CompleteStreamSetupOptions } from "../setup/completion.ts";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import type { Nullable } from "../../types/index.ts";
import type { ProbeCacheIdentity } from "../../native/probe.ts";
import type { RecoveryMetrics } from "../recovery/recovery.ts";
import type { ReplacementNote } from "../setup/replacementCapture.ts";
import type { TabReplacementHandlerFactory } from "../setup/setup.ts";
import type { TuneSource } from "../requests/hls.ts";
import { buildProbeCacheStamp } from "../../native/probe.ts";
import { createTabReplacementHandler } from "../setup/replacementCapture.ts";
import { ensureLearnedPrerollVariants } from "../packaging/preroll.ts";
import { isLoginModeActive } from "../../browser/window/loginMode.ts";

/**
 * Begins one attempt of a tune's walk: reads everything the attempt needs off the source it tries, and records the attempt on the stream. Each fact is read
 * here, once per attempt, so a reorder or a removed source while the attempt runs moves none of them, and a later attempt reads its own source afresh.
 * @param options - The stream's setup options, its pending entry among them.
 * @param source - The source the attempt tries, or null for an ad-hoc stream's one attempt.
 * @param startMonotonic - The walk clock's monotonic reading as the attempt begins, which the attempt's duration is measured from.
 * @param deps - The setup collaborators, whose tab replacement collaborators the attempt's factory builds its handler with.
 * @param launch - How the walk begins the attempt.
 * @returns The attempt.
 */
function beginTuneAttempt(options: CompleteStreamSetupOptions, source: Nullable<TuneSource>, startMonotonic: number, deps: InitializeStreamDeps,
  launch: AttemptLaunch): TuneAttempt {

  const { channelName, channelSelector, entry, profileOverride } = options;
  const channel = source?.channel;
  const url = source ? source.channel.url : firstTuneUrl(options);

  // The attempt's own controller, composed with its walk's signal for its setup, and handed alone to its replacement handler, which composes it with the stream
  // signal it reads at each replacement. The note starts empty, as no handler has answered yet.
  const controller = new AbortController();
  const note: ReplacementNote = { ownSlotLimit: false };

  /* The probe-cache identity, built here and handed onward as a value. This is the only frame that holds both halves of it on every entry path: the true
   * per-stream key (channelName is the route key for a predefined tune, the binding hash for an ad-hoc /play, the channel id for a pretune) and the binding
   * inputs the stamp is derived from, the attempt's own. Nothing downstream may build one - setupStream's own channelName is deliberately undefined for ad-hoc
   * streams, and a stamp assembled from a frame holding only part of the binding would silently describe a different stream than the one the attempt reaches.
   *
   * A channel's stamp reads the binding tunedBinding composes, the query override in place of the stored profile when one was supplied: an overridden tune reaches
   * a different stream than the stored profile would, so the stamp differs and an entry cached under the stored profile re-probes once under the override rather
   * than answering for a page it never described.
   */
  const binding = channel ? tunedBinding(channel, profileOverride) : { channelSelector, profile: profileOverride, url };
  const probeIdentity: ProbeCacheIdentity = {

    key: channelName,
    stamp: buildProbeCacheStamp({ channelSelector: binding.channelSelector, profile: binding.profile, url })
  };

  /* A service declaring that it holds one stream shows a fresh tab its limit screen while the stream's own tab is open, so the stream's tab replacement closes that
   * tab before it tunes, and the stream's monitor is told so, because such a replacement ends what a playing stream shows. A limit this attempt meets there is
   * often PrismCast's own stream, which the walk may end once to try the source again. The provider is the one the URL this attempt tunes names, read once here
   * for the stream's whole life should the attempt play.
   */
  const holdsOneStream = readProviderStreamLimit(extractDomain(url)) === 1;

  // Factory to create the tab replacement handler. Called by setupStream after resolving the profile, allowing the handler to be created with access to all context.
  const tabReplacementFactory: TabReplacementHandlerFactory = (_, streamId, profile) => {

    return createTabReplacementHandler(entry.id, streamId, url, profile, { closeFirst: holdsOneStream, deps: deps.tabReplacement, note,
      signal: controller.signal });
  };

  // The attempt's monitor hands a limit screen its page navigation meets to the owner, which reads it over the service of the URL the navigation tunes.
  const onStreamLimit = (): boolean => answerNavigationLimit({ domain: extractDomain(url), streamId: entry.id });

  /* A channel stream's domain, sign-in subject, service tag and source, and whether isChannelWebsite reads the source as a channel website, read together here off the
   * source the attempt tries, for the stream's whole life should the attempt play. The play's result is filed under the source and its domain and verifies the subject,
   * every delivered size the stream's monitor records is filed under the source and its domain, the play of a source on a channel website verifies the subject only on
   * the site's own confirmed answer, and its tune check asks the tag's provider, so nothing written during setup moves them. The recorder asks for the source's
   * fitted variants under the running configuration, the settings the next stream tuning it will register with, and reads the frame rate off the capture session the
   * stream's entry holds when its first minute closes, the session of the attempt whose page the entry holds, since the monitor reports only then. An ad-hoc stream
   * has no channel identity to file anything under, so it reads none and its monitor is given no recorder.
   */
  const tuned = source ? { channelWebsite: isChannelWebsite(source.channel), domain: extractDomain(source.channel.url), serviceTag: resolveServiceTag(source.channel),
    sourceKey: source.key, subject: resolveSignInSubject(source.channel.url) } : null;
  const onDeliveredSize = (source && tuned) ? createDeliveredSizeRecorder({

    ask: async (key) => ensureLearnedPrerollVariants({ sourceKeys: [key] }),
    channel: tunedBinding(source.channel, profileOverride),
    domain: tuned.domain,
    readFrameRate: () => getCaptureVideoRate(entry)?.deliveredFps ?? null,
    sourceKey: tuned.sourceKey
  }) : undefined;

  /* The stream records the attempt as it begins, with the source's label, the URL it tunes, whether a failover walk began it and its icon, the domain and icon
   * the source's service display draws from, which the stream's status draws beside the label, and the entry's URL is a tune's attempt's from then on. A head
   * start writes no URL, because the attempt it races still tunes, and the setup that plays fills the entry with its own. Nor does a failover candidate, because
   * the stream still plays its source until the switch, which writes the candidate's. The registry's page reader, which the session renewal's provider gate and
   * the cookie carry's hold read, names a running attempt's page through its record, so each sees the source the attempt is on, and the stream's status lists the
   * attempt by the label once it settles. An ad-hoc stream has no source to record, and the reader names its page through the entry's URL.
   */
  const record: Nullable<SourceAttempt> = source ? { durationMs: null, failover: launch.kind === "failover",
    icon: resolveSourceIcon(source.key, getServiceMeta().get(getServiceTagForChannel(source.key))), key: source.key, label: labelTuneSource(source.channel, source.key),
    outcome: null, settledAt: null, startMonotonic, url } : null;

  if(record) {

    entry.sourceAttempts.push(record);
  }

  if(launch.kind === "tune") {

    entry.url = url;
  }

  return { channel, controller, holdsOneStream, note, onDeliveredSize, onStreamLimit, probeIdentity, record,
    signal: AbortSignal.any([ launch.signal, controller.signal ]), sourceKey: source?.key, tabReplacementFactory, tuned, url };
}

/**
 * Reads the boundaries a walk meets between attempts, in the order they are read. A stream that ended, whether its own termination or the walk's time limit
 * fired its stop signal, has nothing to tune for. Login mode and a shutdown each stop the walk at once, because a fresh tab would disturb the login or outlive the
 * process. And a stream with no client stops, by the client terms the idle sweep reads, with a starter that still blocks on the setup counted as a client: the
 * starter's own request is read live, so one that left during the attempt is heard here, while a hang-up never cuts the attempt that is running.
 * @param options - The stream's pending entry, its stop signal, the starter's predicate when a starter blocks on the setup, and the reading the read is made at.
 * @param options.clientWaiting - Whether the request that started the stream still waits on its setup, when one does.
 * @param options.entry - The stream's pending entry.
 * @param options.now - The clock's monotonic reading the client terms are read at, on the timeline the stream's access stamps are written on.
 * @param options.signal - The stream's stop signal.
 * @returns What stops the walk, or null when it goes on to its next attempt.
 */
export function readWalkBoundary({ clientWaiting, entry, now, signal }: { readonly clientWaiting: (() => boolean) | undefined; readonly entry: StreamRegistryEntry;
  readonly now: number; readonly signal: AbortSignal; }): Nullable<WalkStop> {

  if(signal.aborted || !getStream(entry.id)) {

    return "ended";
  }

  if(isLoginModeActive()) {

    return "loginMode";
  }

  if(isGracefulShutdown()) {

    return "shutdown";
  }

  if(hasNoClient(entry, now) && !(clientWaiting?.() ?? false)) {

    return "noClient";
  }

  return null;
}

/**
 * Ends a walk its time limit cut: each cut attempt, a slow attempt and its head start alike, settles as a tune that did not start playing, and each keeps a settle
 * handler, because the walk stops waiting on it while it unwinds on its own. A late failure is the limit's consequence and is noted at debug, and a late return's
 * setup is released as a terminated stream's is, since no step after setup ever runs for it. The cut is the walk's rather than any source's, so each cut attempt
 * of a channel's tune records an excused result and none counts against its source. The limit's one line names a stream the limit ended, however many attempts
 * it cut. A stream another caller ended first has the end line its ending wrote, so it takes no limit line and records nothing, and its starter hears the limit's
 * failure all the same.
 * @param options - The cut attempts with their pending setups and sources, the stream's name for the line, the two readings of the instant the limit was read
 *   at, the stream's owner, and whether the limit ended the stream.
 * @param options.cut - Each attempt the limit cut, with its setup, settled or not, and its source.
 * @param options.displayName - The stream's name for the line.
 * @param options.now - The time of day the cut attempts settle at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which each cut attempt's duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.reached - Whether the limit found the stream registered and ended it.
 * @returns The walk's own failure, which ends the stream as a failed walk ends, or answers the starter of a stream already gone.
 */
export function abandonAtTimeLimit({ cut, displayName, now, nowMonotonic, owner, reached }: {
  readonly cut: readonly Pick<LaunchedAttempt, "attempt" | "running" | "source">[]; readonly displayName: string; readonly now: number; readonly nowMonotonic: number;
  readonly owner: SourceOwner; readonly reached: boolean; }): StreamSetupError {

  const failure = new StreamSetupError("Stream setup time limit reached.", 500, "Failed to start stream.");

  for(const { attempt, running, source } of cut) {

    if(attempt.record) {

      settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: TIME_LIMIT_READING });
    }

    if(source) {

      recordFailureAgainstSource({ attempt, midStream: false, owner, reading: TIME_LIMIT_READING, source });
    }

    void running.then(releaseOrphanedSetup, (error: unknown) => {

      LOG.debug("streaming:setup", "The tune the time limit cut for %s failed after the limit: %s.", displayName, formatError(error));
    });
  }

  if(reached) {

    LOG.error("Stream setup time limit reached for %s (%s minutes) - terminating stream.", displayName, Math.round(SETUP_CEILING_MS / 60000));
  }

  return failure;
}

/**
 * Launches one attempt of a walk, the attempt a tune's walk and a failover walk share rather than each keeping a copy: begins it, starts its setup with the
 * stream's owner hand-off, and races the setup against the walk's limit, returning at once so the walk holds the attempt while its setup runs. The walk reads how
 * the attempt ended through readAttemptEnd, which settles the attempt, so the attempt settles in the walk's frame and in the order the walk reads its attempts.
 * @param options - The attempt's options.
 * @param options.launch - How the walk begins the attempt.
 * @param options.limit - The walk's limit the setup is raced against.
 * @param options.metrics - The stream's recovery metrics, for a failover candidate's monitor to count into.
 * @param options.onCaptureAcquired - The hand-off the attempt's setup tells at each capture acquisition, which a tune's walk times the attempt's head start from.
 * @param options.owner - The stream's owner.
 * @param options.source - The source the attempt tries, or null for an ad-hoc stream's one attempt.
 * @returns The launched attempt.
 */
export function launchTuneAttempt({ launch, limit, metrics, onCaptureAcquired, owner, source }: { readonly launch: AttemptLaunch; readonly limit: WalkLimit;
  readonly metrics?: RecoveryMetrics; readonly onCaptureAcquired?: () => void; readonly owner: SourceOwner;
  readonly source: Nullable<TuneSource>; }): LaunchedAttempt {

  const { deps, onSourceFailed, onSourceRecovered, onSourceStruggling, options } = owner;
  const { channelName, channelSelector, clickSelector, clickToPlay, entry, profileOverride } = options;
  const { bitrateMode, codecString, id: numericStreamId, settings, startMonotonic, startTime, streamIdStr, surface } = entry;
  const attempt = beginTuneAttempt(options, source, deps.clock.monotonic(), deps, launch);
  const { channel } = attempt;

  // A failed tune of a source on a channel website whose sign-in subject is a site reads its page for the site's TV provider link, each read off the attempt's
  // own source. A provider's source, a channel website on a provider's domain, whose subject is the provider's record, and an ad-hoc stream read none.
  const providerLinkWall = (attempt.tuned?.channelWebsite === true) && (attempt.tuned.subject.kind === "site");

  // Setup takes the entry's ids, so the health monitor and tab replacement handler reference the stream the registry holds, the attempt's signal, and the entry's
  // settings, surface, codec and starts, so the stream's captures and monitor read the values the stream registered with whichever attempt plays. Pass
  // channelName and the source's key only for a channel: setup writes a resolved selector back to that source's stored record, and an ad-hoc stream has none.
  const running = deps.setupStream(
    {

      bitrateMode,
      channel,
      channelName: channel ? channelName : undefined,
      channelSelector: channel ? undefined : channelSelector,
      clickSelector: channel ? undefined : clickSelector,
      clickToPlay: channel ? undefined : clickToPlay,
      codecString,
      metrics,
      numericStreamId,
      onCaptureAcquired,
      onDeliveredSize: attempt.onDeliveredSize,
      onSourceRecovered,
      onSourceStruggling,
      onStreamLimit: attempt.onStreamLimit,
      onTabReplacementFactory: attempt.tabReplacementFactory,
      probeIdentity: attempt.probeIdentity,
      profileOverride,
      providerLinkWall,
      replacementClosesFirst: attempt.holdsOneStream,
      settings,
      signal: attempt.signal,
      sourceKey: attempt.sourceKey,
      startMonotonic,
      startTime,
      streamId: streamIdStr,
      surface,
      url: attempt.url
    },
    onSourceFailed
  );

  const answered = Promise.race([ running, limit.promise ]).then((setup): AttemptAnswer => ({ failure: undefined, setup }),
    (failure: unknown): AttemptAnswer => ({ failure, setup: null }));

  return { answered, attempt, running, source };
}

/**
 * Reads how a launched attempt ended, from its setup's answer, and settles an attempt that failed. The limit is read first, because once it has fired the walk
 * ends on it however the attempt settled. The attempt's own signal is read next, before any reading of a failure, because an aborted tune rejects as a failure
 * classifyTuneFailure reads as a marking next: an attempt its walk or the stream's end aborted settles nothing, recording no recent failure, limit or result, and
 * leaves its source untried. Only then is a failure settled.
 * @param options - The reading's options.
 * @param options.answer - The setup's answer to the limit race.
 * @param options.launched - The launched attempt.
 * @param options.limit - The walk's limit.
 * @param options.owner - The stream's owner.
 * @returns How the attempt ended.
 */
export function readAttemptEnd({ answer: { failure, setup }, launched: { attempt, running, source }, limit, owner }: { readonly answer: AttemptAnswer;
  readonly launched: LaunchedAttempt; readonly limit: WalkLimit; readonly owner: SourceOwner; }): AttemptEnd {

  if(limit.fired) {

    return { kind: "limit", running };
  }

  if(setup) {

    return { kind: "played", setup };
  }

  if(attempt.signal.aborted) {

    return { failure, kind: "aborted" };
  }

  const settledAt = owner.deps.clock.now();
  const settledMonotonic = owner.deps.clock.monotonic();

  return { failure, kind: "failed", reading: settleFailedAttempt({ attempt, failure, now: settledAt, nowMonotonic: settledMonotonic, owner, source }), settledAt,
    settledMonotonic };
}

/**
 * Lets go of an attempt a tune's walk stops attending before it reads how the attempt ended: the attempt of a head start's race the other outran, or one still
 * tuning beside an attempt whose failure or the stream's end stopped the walk. Its own controller aborts its tune, and its answer is never read, so it settles
 * nothing, recording no recent failure, limit or result. Its record drops, so its source stays untried and lists no row. It keeps a settle handler, because the walk
 * does not wait on it: a late return is released as a terminated stream's setup is, and a late failure is noted at debug.
 * @param options - The attempt, the stream and its name.
 * @param options.displayName - The stream's name for a late failure's debug line.
 * @param options.entry - The stream's registry entry.
 * @param options.launched - The attempt the walk lets go of.
 */
export function abandonTuneAttempt({ displayName, entry, launched: { attempt, running } }: { readonly displayName: string; readonly entry: StreamRegistryEntry;
  readonly launched: LaunchedAttempt; }): void {

  attempt.controller.abort();
  dropAttemptRecord(entry, attempt);
  releaseLetGoSetup({ displayName, running });
}
