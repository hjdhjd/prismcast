/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * failover.ts: The mid-stream failover of a stream to its channel's next source.
 */

import type { AttemptEnd, SourceOwner, TuneAttempt, WalkStop } from "./attempt.ts";
import type { FixableEnding, StreamEndKind } from "../recovery/monitor/endings.ts";
import { LOG, extractDomain } from "../../utils/index.ts";
import { SETUP_CEILING_MS, learnStreamLimit } from "../capacity.ts";
import { SOURCE_FAILURE_PHRASES, STREAM_END_REASONS, isFixableEnding } from "../recovery/monitor/endings.ts";
import { StreamSetupError, TUNE_FAILURE_PHRASES, labelTuneSource } from "../setup/setupFailure.ts";
import { abandonAtTimeLimit, launchTuneAttempt, readAttemptEnd, readWalkBoundary } from "./launch.ts";
import { dropAttemptRecord, moveServiceBehind, releaseLetGoSetup, releaseOrphanedSetup, settleAttemptRecord } from "./attempt.ts";
import { emitStreamHealthChanged, getStreamStatus, projectSiteIcon, projectSourceAttempts, streamDurationAt } from "../statusEmitter.ts";
import { findPlayedAttempt, getStream, isCaptureIdentity } from "../registry.ts";
import { noteStreamEnded, noteStreamEstablished } from "../../config/services/demotion.ts";
import { readEndingFailure, recordFailureAgainstSource, recordSourcePlay, settleFailedAttempt } from "./results.ts";
import type { Nullable } from "../../types/index.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { StreamSetupResult } from "../setup/setup.ts";
import type { TuneFailureReading } from "../setup/setupFailure.ts";
import type { TuneSource } from "../requests/hls.ts";
import { clearPendingRecovery } from "../recovery/recovery.ts";
import { emitCurrentSystemStatus } from "../systemStatus.ts";
import { readTuneLink } from "../../browser/signIn/linkReading.ts";
import { releaseRelayState } from "../recovery/monitor/nativeRelay.ts";
import { spliceReplacementCapture } from "../setup/replacementCapture.ts";
import { terminateStream } from "../lifecycle.ts";

/**
 * A stream's failover while its walk runs: the walk's controller, which the stream's owner, its termination and the walk's ceiling abort, and the ending the stream
 * holds, its source given up, which an ending a monitor hands while the walk runs replaces, or null while the source the stream plays still runs and the walk tunes
 * the channel's next source ahead of it. Disposing the phase ends the walk unswitched, its candidate's tune aborted.
 */
interface TuningPhase extends Disposable {

  readonly controller: AbortController;
  ending: Nullable<FixableEnding>;
  readonly kind: "tuning";
}

/**
 * A stream's failover while it holds a ready tab of the channel's next source beside the source it plays, whose delivery window was open when the tab became ready:
 * the held candidate's attempt, source and setup, and the hold the playing monitor arms for it. Disposing the phase releases the held tab unswitched: the hold
 * disarms, the candidate's record drops, so its source stays in the order untried, and its setup's page, capture and monitor are released.
 */
interface HoldingPhase extends Disposable {

  // The held candidate's attempt, which a switch to the held tab makes the attempt the stream plays.
  readonly attempt: TuneAttempt;

  // The playing monitor's hold, armed for the held tab, which a frozen picture or a stopped sound answers.
  readonly hold: Disposable;

  readonly kind: "holding";

  // What the held candidate's setup produced, the held tab with its capture and monitor.
  readonly setup: StreamSetupResult;

  // The held candidate's source.
  readonly source: TuneSource;
}

// Where a stream's failover stands: idle while the stream plays its source, tuning while a failover walk runs, or holding a ready tab of the channel's next source.
type FailoverPhase = { readonly kind: "idle" } | HoldingPhase | TuningPhase;

/**
 * The source a stream plays, with the attempt that tuned it, whose controller a switch aborts and whose note it reads, and whether the source's profile captures
 * a static page.
 */
interface PlayingSource {

  // The attempt that tuned the source.
  readonly attempt: TuneAttempt;

  // The source the stream plays.
  readonly source: TuneSource;

  // Whether the source's profile captures a static page, whose monitor never judges its segments stale.
  readonly staticCapture: boolean;
}

/**
 * A stream's failover state: the sources it may move to, the source it plays, and where its failover stands. The order is frozen as the stream's setup completes,
 * the untried remainder of its tune's walk in that walk's order, so a list edited mid-stream never decides where a running stream moves, and a source leaves it once
 * an attempt of it settles, so no source is tried twice.
 */
export interface StreamFailover {

  // The sources the stream may still move to.
  order: readonly TuneSource[];

  // Where the stream's failover stands.
  phase: FailoverPhase;

  // The source the stream plays.
  playing: PlayingSource;
}

/**
 * What stops a stream's failover: its fallback turned off, by its own request or a fallback-off request that took its pretune, a browser that can start no
 * capture, and every boundary a walk meets.
 */
type FailoverStop = WalkStop | "fallbackOff" | "impaired";

/**
 * Reads whether a stream may move to another source, the terms read at each failover decision and again in the switch's frame: fallback is on, the browser can
 * start a capture, and the boundaries a walk meets pass, the stream's clients read through its stamps alone, since no request blocks on a running stream.
 * @param owner - The stream's owner.
 * @param now - The clock's monotonic reading the client terms are read at, on the timeline the stream's access stamps are written on.
 * @returns What stops the failover, or null when the stream may move.
 */
function readFailoverStop({ deps, options: { entry }, signal }: SourceOwner, now: number): Nullable<FailoverStop> {

  if(entry.fallbackOff) {

    return "fallbackOff";
  }

  if(deps.getCaptureImpairment()) {

    return "impaired";
  }

  return readWalkBoundary({ clientWaiting: undefined, entry, now, signal });
}

/**
 * Finds the source a stream's failover tries next: the first of its order on a service other than the one the stream plays, which the failing service's limit, login
 * or outage would fail as well. A source passed over on that service stays in the order, so a later failover from another service may still try it.
 * @param failover - The stream's failover state.
 * @returns The next candidate, or undefined when none is left.
 */
function nextFailoverCandidate(failover: StreamFailover): TuneSource | undefined {

  const playingDomain = extractDomain(failover.playing.source.channel.url);

  return failover.order.find((source) => extractDomain(source.channel.url) !== playingDomain);
}

/**
 * Ends a stream no other source can take over, under the owner's line and the reason of the ending the stream holds, with the system status that follows. A stream
 * already gone has had its ending, so a late call writes nothing: terminateStream's own guard covers only a termination underway, and a second summary or a
 * second stream-removed event would describe a stream long gone.
 *
 * Before the stream ends, a fixable ending is recorded against the source the stream plays, as a switch records the source it leaves: the source stopped playing
 * of its own accord, so an ended result and a recent failure count against it. A limit screen is the service's, which the limit's own record answers, and a
 * browser that can start no capture ended the stream rather than the source, so neither counts. recordFailureAgainstSource's own terms answer a stream given up
 * because login mode or a shutdown stopped its failover, each recording nothing, and a stream that tunes no channel's source records nothing.
 * @param owner - The stream's owner.
 * @param ending - The ending the stream ends on.
 */
function endGivenUpStream(owner: SourceOwner, ending: StreamEndKind): void {

  const { deps, displayName, options: { channelName, entry, sources } } = owner;

  if(!getStream(entry.id)) {

    return;
  }

  if(isFixableEnding(ending) && (ending !== "streamLimit") && !deps.getCaptureImpairment()) {

    const record = findPlayedAttempt(entry);
    const source = entry.failover?.playing.source ?? sources?.find(({ key }) => key === record?.key);

    if(source) {

      recordFailureAgainstSource({ attempt: { record: record ?? null }, midStream: true, owner, reading: readEndingFailure(SOURCE_FAILURE_PHRASES[ending]), source });
    }
  }

  LOG.error("No other source can take over %s - terminating stream.", displayName);

  terminateStream(entry.id, channelName, STREAM_END_REASONS[ending]);
  void emitCurrentSystemStatus();
}

/**
 * Starts a stream's failover walk, the phase tuning, holding the ending the stream gave its source up on, or none while the source it plays still runs. The walk
 * runs detached, its promise voided with no catch: every await inside it is an attempt whose failure the shared attempt reads, so only a throw from its own
 * bookkeeping would reject, which the process's unhandled-rejection handler logs.
 * @param owner - The stream's owner.
 * @param failover - The stream's failover state.
 * @param ending - The ending the stream holds, or null when it holds none.
 */
function startFailoverWalk(owner: SourceOwner, failover: StreamFailover, ending: Nullable<FixableEnding>): void {

  const controller = new AbortController();
  const phase: TuningPhase = { controller, ending, kind: "tuning", [Symbol.dispose]: (): void => { controller.abort(); } };

  failover.phase = phase;
  void runFailoverWalk(owner, failover, phase);
}

/**
 * Ends what a stream's failover is doing short of a switch, returning it to idle: a running walk's tune is aborted and a held tab released, each candidate
 * settling nothing. The phase reads idle before its disposal runs, so nothing the disposal reaches finds the phase it ends.
 * @param failover - The stream's failover state.
 */
export function endFailoverPhase(failover: StreamFailover): void {

  const { phase } = failover;

  if(phase.kind === "idle") {

    return;
  }

  failover.phase = { kind: "idle" };
  phase[Symbol.dispose]();
}

/**
 * Answers a monitor's word that the source the stream plays struggles, a stuck round having failed short of the round that gives the source up. A stream that may
 * move, with a candidate and no failover running, starts its failover walk holding no ending, so the channel's next source tunes in the background while the
 * source's next tab replacement runs, and whichever brings video first keeps the stream. A stream already gone, or one whose failover already runs, is left as it
 * is.
 * @param owner - The stream's owner.
 */
export function answerSourceStruggling(owner: SourceOwner): void {

  const { entry } = owner.options;
  const { failover } = entry;

  if(!getStream(entry.id) || (failover?.phase.kind !== "idle") || readFailoverStop(owner, owner.deps.clock.monotonic()) || !nextFailoverCandidate(failover)) {

    return;
  }

  startFailoverWalk(owner, failover, null);
}

/**
 * Answers a monitor's word that the source the stream plays recovered, a delivery window having cleared its stuck-round tally: the source brought video back
 * first, so a walk tuning ahead of it is aborted and a tab held beside it released, each candidate settling nothing and staying in the order untried for a later
 * struggle. A walk holding an ending has given the source up, so no recovery of that source moves it.
 * @param owner - The stream's owner.
 */
export function answerSourceRecovered({ options: { entry } }: SourceOwner): void {

  const { failover } = entry;

  if(!getStream(entry.id) || !failover || ((failover.phase.kind === "tuning") && (failover.phase.ending !== null))) {

    return;
  }

  endFailoverPhase(failover);
}

/**
 * Answers the ending a monitor of the stream handed, as the stream's owner. A fixable ending moves a stream holding a ready tab of the next source to that tab at
 * once, and joins a walk already running, whose ending it becomes, while on an idle stream that may move it holds the stream on that ending and starts the
 * failover walk. Every other ending, a fixable one on a stream with no source left or one that may not move among them, ends the stream under the owner's line,
 * its termination ending a running walk and releasing a held tab. A stream already gone has had its ending, so a late or repeated call does nothing.
 * @param owner - The stream's owner.
 * @param ending - The ending the monitor handed.
 */
export function answerSourceFailure(owner: SourceOwner, ending: StreamEndKind): void {

  const { entry } = owner.options;
  const stream = getStream(entry.id);

  if(!stream) {

    return;
  }

  const { failover } = entry;

  if(failover && isFixableEnding(ending)) {

    switch(failover.phase.kind) {

      case "holding": {

        takeHeldTab({ ending, failover, held: failover.phase, owner, stream });

        return;
      }

      case "tuning": {

        failover.phase.ending = ending;

        return;
      }

      case "idle": {

        if(!readFailoverStop(owner, owner.deps.clock.monotonic()) && nextFailoverCandidate(failover)) {

          startFailoverWalk(owner, failover, ending);

          return;
        }

        break;
      }
    }
  }

  endGivenUpStream(owner, ending);
}

/**
 * Settles a candidate whose capture ended before the stream could take it: its setup is released, its record settles as a tune that did not start playing
 * through the one failure path every walk's attempt takes, and its source leaves the order as tried. The failure is the capture's ending rather than the
 * source's, so it is recorded against no source: no recent failure and no result.
 * @param options - The settle's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.failover - The stream's failover state.
 * @param options.now - The time of day the candidate settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which the candidate's duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.setup - What the candidate's setup produced.
 * @param options.source - The candidate's source.
 * @returns The walk's reading of the failure.
 */
function settleEndedCandidate({ attempt, failover, now, nowMonotonic, owner, setup, source }: { readonly attempt: TuneAttempt; readonly failover: StreamFailover;
  readonly now: number; readonly nowMonotonic: number; readonly owner: SourceOwner; readonly setup: StreamSetupResult;
  readonly source: TuneSource; }): TuneFailureReading {

  releaseOrphanedSetup(setup);

  failover.order = failover.order.filter((entry) => entry !== source);

  return settleFailedAttempt({ attempt, failure: new StreamSetupError("Stream error.", 500, "Failed to start stream."), now, nowMonotonic, owner, source: null });
}

/**
 * Closes the attempt of a failover walk that ended before its candidate could be switched to: the stream's end or its owner aborted the walk while the candidate
 * tuned. Every end it is handed is an attempt the stream's end or its owner reached, which settles nothing: its record drops and its source stays in the order
 * untried. A setup that returned anyway is released unswitched, and one the ceiling lapsed on after the owner ended the walk keeps a settle handler, since the
 * owner's end came first and nobody waits on its answer. The only path that settles a candidate at the ceiling is the walk's own limit arm. A failed end, which
 * would leave the order as tried, cannot reach here, because the stream's end and its owner's each abort the attempt's signal before the walk reads it.
 * @param options - The close's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.displayName - The stream's name for a late failure's debug line.
 * @param options.end - How the attempt ended.
 * @param options.entry - The stream's registry entry.
 * @param options.failover - The stream's failover state.
 * @param options.source - The candidate's source.
 */
function closeEndedWalkAttempt({ attempt, displayName, end, entry, failover, source }: { readonly attempt: TuneAttempt; readonly displayName: string;
  readonly end: AttemptEnd; readonly entry: StreamRegistryEntry; readonly failover: StreamFailover; readonly source: TuneSource; }): void {

  switch(end.kind) {

    case "aborted":
    case "limit":
    case "played": {

      dropAttemptRecord(entry, attempt);

      if(end.kind === "played") {

        releaseOrphanedSetup(end.setup);
      } else if(end.kind === "limit") {

        releaseLetGoSetup({ displayName, running: end.running });
      }

      break;
    }

    case "failed": {

      failover.order = failover.order.filter((candidate) => candidate !== source);

      break;
    }
  }
}

/**
 * Decides the race a candidate whose setup returned runs against the source the stream plays, whichever brings video first keeping the stream. A stream holding an
 * ending switches at once under that ending's phrase. With none held, the source's playing monitor having no delivery window open says the source's own capture
 * and its replacement have brought no video back, so the candidate came first and the stream switches under the race's phrase, its switch aborting a replacement
 * still in flight. A source capturing a static page switches alike whatever its window reads, because its ticks never read a window to its close. Otherwise the
 * source's video came first and the candidate is held beside the stream, its setup owned by the failover state and the playing monitor's hold armed for it, until
 * the window holds and the source recovers, the source gives up, its window freezes or its capture's sound stops, or the stream ends.
 * @param options - The race's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.candidate - The candidate's source.
 * @param options.failover - The stream's failover state.
 * @param options.owner - The stream's owner.
 * @param options.phase - The walk's phase.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The stream's registry entry.
 */
function raceCandidate({ attempt, candidate, failover, owner, phase, setup, stream }: { readonly attempt: TuneAttempt; readonly candidate: TuneSource;
  readonly failover: StreamFailover; readonly owner: SourceOwner; readonly phase: TuningPhase; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const { monitor } = stream;

  if((phase.ending !== null) || failover.playing.staticCapture || (monitor?.deliveryWindowOpen() !== true)) {

    switchStreamSource({ attempt, candidate, ending: phase.ending, failover, owner, setup, stream });

    return;
  }

  // The hold's answer to a frozen picture or a stopped sound reads the phase as it stands when it fires, the hold it was armed for, since every path that ends
  // the hold disarms it first.
  const hold = monitor.holdReadyTab((): void => {

    if(failover.phase.kind === "holding") {

      takeHeldTab({ ending: null, failover, held: failover.phase, owner, stream });
    }
  });

  failover.phase = { attempt, hold, kind: "holding", setup, source: candidate, [Symbol.dispose]: (): void => {

    hold[Symbol.dispose]();
    dropAttemptRecord(stream, attempt);
    releaseOrphanedSetup(setup);
  } };
}

/**
 * Takes a stream to the ready tab its failover holds, at the playing source's fixable ending or at the hold's answer to a frozen picture or a stopped sound, the
 * race the held tab won, re-reading the stream's terms in the switch frame as a candidate's return reads them. A term failing there releases the tab, and a stream
 * holding an ending then ends under it while one holding none plays on. A held tab whose capture ended is released and settles as a tune that did not start
 * playing, and the walk resumes at the next candidate of the order, holding the ending when one came. Otherwise the stream switches to the held tab under the
 * ending's phrase, or the race's at the hold's answer.
 * @param options - The take's options.
 * @param options.ending - The ending the playing source gave up on, or null at the hold's answer.
 * @param options.failover - The stream's failover state.
 * @param options.held - The failover's holding phase.
 * @param options.owner - The stream's owner.
 * @param options.stream - The stream's registry entry.
 */
function takeHeldTab({ ending, failover, held, owner, stream }: { readonly ending: Nullable<FixableEnding>; readonly failover: StreamFailover;
  readonly held: HoldingPhase; readonly owner: SourceOwner; readonly stream: StreamRegistryEntry; }): void {

  // The take's two readings, back to back from the walk's clock: the time of day a held tab whose capture ended settles at, and the monotonic reading the stream's
  // clients are read against and that tab's duration is measured to.
  const now = owner.deps.clock.now();
  const nowMonotonic = owner.deps.clock.monotonic();

  // The playing monitor's hold is done with the held tab whichever way the take goes.
  held.hold[Symbol.dispose]();

  if(readFailoverStop(owner, nowMonotonic)) {

    endFailoverPhase(failover);

    if(ending !== null) {

      endGivenUpStream(owner, ending);
    }

    return;
  }

  failover.phase = { kind: "idle" };

  if(held.setup.captureSession.ended) {

    settleEndedCandidate({ attempt: held.attempt, failover, now, nowMonotonic, owner, setup: held.setup, source: held.source });
    startFailoverWalk(owner, failover, ending);

    return;
  }

  switchStreamSource({ attempt: held.attempt, candidate: held.source, ending, failover, owner, setup: held.setup, stream });
}

/**
 * Runs a stream's failover walk: tries the candidates of its failover order through the attempt every walk shares, each in the background beside the source the
 * stream plays, and races the first whose setup returns while the stream may still move against that source, which switches the stream or holds the candidate
 * beside it. A walk holding an ending switches at once, and one holding none tunes ahead of a source still running. A candidate tries its source as a tune's
 * attempt does, with the stream's recovery metrics for its monitor to count into, writing no URL to the entry, starting no relay and taking no head start, since
 * it already tunes beside the source the stream plays, and leaves the order once its attempt settles. A limit is learned and a limit or a sign-in wall moves the
 * order's later sources on that service behind the rest, as in a tune's walk, a failure the reading stops on ends the walk, and the stream's terms are read again
 * before each next candidate.
 *
 * The walk is held to SETUP_CEILING_MS from its start by a one-shot on the clock, unreferenced as the tune walk's limit is and disposed on every exit, on the walk's
 * own controller: its lapse aborts the running candidate, settles that candidate's record as the limit settles a cut attempt, under no line of its own and
 * recording no recent failure, releases its late return, and reads as no source found. A walk that finds no source ends the stream under the ending it holds, and
 * returns a stream holding none to idle, playing on. The stream's termination, a recovery of its source and a fallback-off takeover each end the walk, whose
 * aborted candidate settles nothing and lists no row, a candidate returning after it released, and a walk its owner ended leaves the phase to the owner. The
 * owner's end is read before the ceiling's, so a ceiling that lapses after the owner ended the walk, its candidate still unwinding, settles nothing for it.
 * @param owner - The stream's owner.
 * @param failover - The stream's failover state.
 * @param phase - The walk's phase, which the failover state holds while the walk runs.
 */
async function runFailoverWalk(owner: SourceOwner, failover: StreamFailover, phase: TuningPhase): Promise<void> {

  const { deps, displayName, options } = owner;
  const { entry } = options;
  const signal = AbortSignal.any([ owner.signal, phase.controller.signal ]);
  const ceiling = { fired: false, ...Promise.withResolvers<null>() };

  using ceilingTimer = deps.clock.schedule(() => {

    ceiling.fired = true;
    phase.controller.abort();
    ceiling.resolve(null);
  }, SETUP_CEILING_MS, { unref: true });

  for(;;) {

    const candidate = nextFailoverCandidate(failover);

    if(!candidate) {

      break;
    }

    const launched = launchTuneAttempt({ launch: { kind: "failover", signal }, limit: ceiling, metrics: entry.monitor?.getMetrics(), owner, source: candidate });
    const { attempt } = launched;

    // eslint-disable-next-line no-await-in-loop -- each candidate starts only once the one before it failed, so the walk runs its candidates in order.
    const end = readAttemptEnd({ answer: await launched.answered, launched, limit: ceiling, owner });

    // Short of the ceiling, the stream's end aborts a running walk, and so does its owner, at a recovery of its source or a fallback-off takeover, which leaves the
    // phase to that owner. The owner's end is read here, ahead of the ceiling's arm below, so a ceiling that lapsed after the owner ended the walk closes the
    // candidate as the owner's abort. In each case the walk goes no further, and the termination has had its ending.
    if((end.kind === "aborted") || (failover.phase !== phase)) {

      closeEndedWalkAttempt({ attempt, displayName, end, entry, failover, source: candidate });

      return;
    }

    if(end.kind === "limit") {

      failover.order = failover.order.filter((source) => source !== candidate);
      abandonAtTimeLimit({ cut: [launched], displayName, now: deps.clock.now(), nowMonotonic: deps.clock.monotonic(), owner, reached: false });

      break;
    }

    let reading: TuneFailureReading;
    let settledMonotonic: number;

    if(end.kind === "played") {

      const { setup } = end;
      const stream = getStream(entry.id);

      // A candidate that returns for a stream already gone is released.
      if(!stream) {

        releaseOrphanedSetup(setup);

        return;
      }

      // A candidate the stream may not move to is released unswitched, its source untried, and ends the walk: a stream holding an ending ends under it, and one
      // holding none plays on.
      if(readFailoverStop(owner, deps.clock.monotonic())) {

        dropAttemptRecord(entry, attempt);
        releaseOrphanedSetup(setup);

        break;
      }

      if(!setup.captureSession.ended) {

        raceCandidate({ attempt, candidate, failover, owner, phase, setup, stream });

        return;
      }

      // A candidate whose capture ended before the race is released and settles as a tune that did not start playing, and the walk goes on to the next. Its record
      // settles at the time of day and measures its duration to the monotonic reading taken beside it, which the stream's clients are read against, as a failed
      // attempt's end carries both.
      const settledAt = deps.clock.now();

      settledMonotonic = deps.clock.monotonic();
      reading = settleEndedCandidate({ attempt, failover, now: settledAt, nowMonotonic: settledMonotonic, owner, setup, source: candidate });
    } else {

      failover.order = failover.order.filter((source) => source !== candidate);
      ({ reading, settledMonotonic } = end);
    }

    const domain = extractDomain(attempt.url);

    if(reading.reason === "limit") {

      learnStreamLimit({ domain, reclaimedDomain: null, streamId: entry.id });
    }

    if((reading.reason === "limit") || (reading.reason === "signIn")) {

      failover.order = moveServiceBehind(failover.order, domain);
    }

    if(reading.kind === "stop") {

      break;
    }

    const stop = readFailoverStop(owner, settledMonotonic);

    if(stop === "ended") {

      return;
    }

    if(stop) {

      break;
    }
  }

  // The walk found no source, so the stream ends under the ending it holds, the latest a monitor handed while the walk ran, and one holding none plays on.
  failover.phase = { kind: "idle" };

  if(phase.ending !== null) {

    endGivenUpStream(owner, phase.ending);
  }
}

/**
 * Emits a switched stream's status at once: the status its last monitor reported, with its running time counted at the switch and every fact the switch moved
 * read afresh off the entry and the candidate's setup, so the stream's row shows the source it plays before the candidate's monitor first reports.
 * @param options - The switch's facts.
 * @param options.nowMonotonic - The switch's monotonic reading, from the clock the switch is handed, which the running time counts to.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The switched stream's registry entry.
 */
function emitSwitchedStatus({ nowMonotonic, setup, stream }: { readonly nowMonotonic: number; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const status = getStreamStatus(stream.id);

  if(!status) {

    return;
  }

  const encoder = isCaptureIdentity(stream) ? (stream.identity.captureSession?.encoder ?? null) : null;

  emitStreamHealthChanged({ ...status, captureBitrate: stream.settings.videoBitsPerSecond, captureBitrateMode: encoder?.bitrateMode ?? null,
    captureCodec: stream.identity.captureCodec, duration: streamDurationAt(stream.startMonotonic, nowMonotonic), hardwareAccelerated: encoder?.hardware ?? false,
    nativeBandwidth: 0, nativeResolution: null, serviceName: setup.serviceName, siteIcon: projectSiteIcon(setup.url),
    sourceAttempts: projectSourceAttempts(stream.sourceAttempts), streamingMode: "capture", url: setup.url });
}

// The phrase that follows the label of a source the stream moves off when a tab of the channel's next source brought video first while the source's tab
// replacement ran, a held tab whose source froze or lost its sound among them: the source gave nothing up of its own, so no ending names how it stopped playing.
const RACE_WON_PHRASE = "stayed stuck after a tab replacement";

/**
 * Switches a stream to a candidate whose setup returned, in one synchronous frame, so no tick, request, replacement or termination interleaves: the outgoing
 * attempt's controller is aborted, so a replacement it has in flight stops and discards, the outgoing monitor is disposed, and the candidate's capture is spliced
 * in where the outgoing one stood, as a tab replacement splices, its numbering continuing from the outgoing segmenter, a close-first round's disposed session's
 * included, and its discontinuity tag written only on a changed init. An outgoing relay, whose capture fallback round gave the source up with no capture
 * session, takes the native fallback's whole release, which labels the candidate's capture with the entry's codec. The candidate's manifest interception is
 * disposed, since the switch starts no relay and is the setup result's last owner, and the candidate's monitor, page, URL and probe identity become the
 * stream's, its monitor starting its breaker, stuck tally, undelivered record, page-reload budget and sustained clock afresh while the recovery metrics carry
 * with any pending recovery cleared.
 *
 * The outgoing source's record settles as failed mid-stream with the ending's phrase, or the race's when the candidate brought video first with no ending held,
 * and the candidate's as played, its source leaving the order. The service the stream leaves reads one stream fewer and the candidate's one more, the source it
 * leaves is tried last by the channel's tunes for a while and counts an ended result unless it left at a limit screen, which the limit's own record answers, or
 * its round's last replacement answer was the own-slot limit, the closed tab's own slot perhaps all it met, and the candidate records its play, its recent
 * failure cleared, through the helper a tune's attempt that plays records through. The stream's owner records each result, never the monitor, and the switch
 * writes the one warning and emits the stream's and the system status once each.
 * @param options - The switch's options.
 * @param options.attempt - The candidate's attempt.
 * @param options.candidate - The candidate's source.
 * @param options.ending - The ending the stream gave its source up on, or null when the candidate won the race against a source that gave nothing up.
 * @param options.failover - The stream's failover state.
 * @param options.owner - The stream's owner.
 * @param options.setup - What the candidate's setup produced.
 * @param options.stream - The stream's registry entry.
 */
function switchStreamSource({ attempt, candidate, ending, failover, owner, setup, stream }: { readonly attempt: TuneAttempt; readonly candidate: TuneSource;
  readonly ending: Nullable<FixableEnding>; readonly failover: StreamFailover; readonly owner: SourceOwner; readonly setup: StreamSetupResult;
  readonly stream: StreamRegistryEntry; }): void {

  const { deps, displayName } = owner;
  const { playing } = failover;

  // The switch's two readings, back to back from the walk's clock: the time of day both records settle at, and the monotonic reading their durations and the
  // switched status's running time are measured to.
  const now = deps.clock.now();
  const nowMonotonic = deps.clock.monotonic();
  const oldDomain = extractDomain(stream.url);

  // A limit screen takes the phrase a tune names a limit by, from the tune's phrase table, and every other ending the phrase the monitor names it by.
  const phrase = (ending === null) ? RACE_WON_PHRASE : ((ending === "streamLimit") ? TUNE_FAILURE_PHRASES.limit : SOURCE_FAILURE_PHRASES[ending]);

  // An outgoing identity holding no capture session is a relay whose capture fallback round gave the source up.
  const relayOrigin = !isCaptureIdentity(stream) || (stream.identity.captureSession === null);

  playing.attempt.controller.abort();
  stream.monitor?.dispose();

  spliceReplacementCapture({ captureResult: setup, deps: deps.tabReplacement, entry: stream, oldCaptureCodec: isCaptureIdentity(stream) ?
    stream.identity.captureCodec : null, oldPage: stream.page, released: null });

  if(relayOrigin) {

    releaseRelayState(stream);
  }

  setup.manifestInterception?.dispose();

  stream.monitor = setup.monitor;
  stream.probeIdentity = setup.probeIdentity;
  stream.url = setup.url;
  failover.order = failover.order.filter((source) => source !== candidate);
  failover.phase = { kind: "idle" };
  failover.playing = { attempt, source: candidate, staticCapture: setup.profile.staticCapture };

  clearPendingRecovery(setup.monitor.getMetrics());

  if(playing.attempt.record) {

    settleAttemptRecord(playing.attempt.record, { now, nowMonotonic, outcome: { kind: "failedMidStream", phrase } });
  }

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: { kind: "played" } });
  }

  noteStreamEnded(oldDomain);
  noteStreamEstablished(extractDomain(stream.url));

  // A limit is the service's, which the limit's own record answers, so a source left at one, like one whose round met only its own slot, records no recent
  // failure and no ended result.
  if(!playing.attempt.note.ownSlotLimit && (ending !== "streamLimit")) {

    recordFailureAgainstSource({ attempt: playing.attempt, midStream: true, owner, reading: readEndingFailure(phrase), source: playing.source });
  }

  recordSourcePlay({ attempt, link: readTuneLink(setup.page), options: owner.options });

  LOG.warn("Switching to %s for %s mid-stream: %s %s.", labelTuneSource(candidate.channel, candidate.key), displayName,
    labelTuneSource(playing.source.channel, playing.source.key), phrase);

  emitSwitchedStatus({ nowMonotonic, setup, stream });
  void emitCurrentSystemStatus();
}
