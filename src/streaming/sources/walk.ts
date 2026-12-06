/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * walk.ts: The tune-time walk over a channel's sources.
 */

import { LOG, extractDomain, getAbortController } from "../../utils/index.ts";
import type { LaunchedAttempt, PlayedAttempt, SourceOwner, TuneAttempt, WalkWake } from "./attempt.ts";
import { SETUP_CEILING_MS, findIdleServiceStream, learnStreamLimit, readProviderStreamLimit, reclaimStream } from "../capacity.ts";
import { StreamSetupError, labelTuneSource } from "../setup/setupFailure.ts";
import { abandonAtTimeLimit, abandonTuneAttempt, launchTuneAttempt, readAttemptEnd, readWalkBoundary } from "./launch.ts";
import { answerSourceFailure, answerSourceRecovered, answerSourceStruggling } from "./failover.ts";
import { dropAttemptRecord, firstTuneUrl, moveServiceBehind } from "./attempt.ts";
import type { CompleteStreamSetupOptions } from "../setup/completion.ts";
import type { InitializeStreamDeps } from "../setup/streamDeps.ts";
import { LOGIN_MODE_BODY } from "../requests/refusals.ts";
import type { Nullable } from "../../types/index.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { TuneSource } from "../requests/hls.ts";
import { getStream } from "../registry.ts";

/**
 * Walks a stream's sources until one plays: each attempt is a fresh first tune through setupStream with its own page, interceptor and verification, run through the
 * attempt every walk shares, so every step after setup returns is the winner's. An ad-hoc stream has one attempt.
 *
 * A failure is read through classifyTuneFailure, its attempt settled on the stream's record, and the boundaries read before the fallback warning and the next
 * attempt, so a walk a boundary stops writes no fallback line. The walk ends on a failure the reading stops on, the browser's or the capture system's, which the
 * next source would meet as well, on its last source, and at a boundary, an attempt the stream's end aborted among them. It throws its last failure, so a
 * waiting client hears that failure's status, and one login mode stopped throws the answer a request hears while login mode is active. A limit or a sign-in wall
 * moves the walk's later sources on that service behind the rest, since each would meet it too.
 *
 * A one-stream service's limit screen is often PrismCast's own stream there, one a viewer who changed channels left and the idle sweep has not yet reached. So once
 * in a walk, an attempt that meets such a limit ends another stream on that service whose client has left, by the client terms over a window of the stream's own
 * target durations (NO_CLIENT_TARGET_DURATIONS), and the walk tries the same source again before falling back. The retry is no fallback, so it writes no
 * fallback line and lists no failed row, and the stream it ends is chosen before the boundaries are read and ended after them, so a walk a boundary stops ends
 * no other stream. A walk tries a source again only between attempts, so a limit an idle stream explains while another attempt still tunes beside the one that
 * met it holds the reclaim, learning nothing, until neither runs: the walk then reads the stream it held again, ending the service's idle stream and trying the
 * source again when one is still there, trying the source again with no stream to end when the held stream has ended, and learning the limit when the held
 * stream has its client back, while an attempt beside it that plays drops the reclaim with the walk and ends no stream. Every other limit the walk meets is
 * recorded with the streams PrismCast held on that service, so the next tunes try the service last while PrismCast holds as many there.
 *
 * An attempt that shows no video HEAD_START_DELAY_MS past its first capture acquisition gets a head start, timed by a one-shot its acquisition arms on the clock,
 * so a tune that waited for the capture lock is judged by how long it has held a capture. With no other capture waiting for the lock and the boundaries passing,
 * the walk tunes beside it the first source of its order no attempt has tried, on another service that declares more than one stream, since a second source on
 * the same service, or on a service holding one stream, would meet the slot the first holds. Whichever plays first wins, and the walk lets go of the other
 * unsettled: aborted through its own controller, its record dropped and a late return released, so its source stays untried and the stream's failover holds it.
 * A failure of one settles as any failure does, its fallback line naming the attempt still tuning, which the walk goes on with and which takes no head start of
 * its own. Once neither runs, the walk takes the reclaim held for a limit met beside the other, or resumes at the first source of its order no attempt has
 * tried, so the sources a head start passed over are still tried in order. A head start writes no URL to the entry, so only the attempt that plays reaches it.
 *
 * The walk is held to SETUP_CEILING_MS from the stream's start by a one-shot on the clock, armed as the walk begins, in the synchronous frame of the entry's
 * registration on every path. Each attempt's setup is raced against it, and its callback settles that race whether or not the stream is still registered, so a
 * step that takes no signal, a browser launch among them, cannot hold a client past it. For a stream still registered the callback first fires the stream's one
 * stop signal with no reason of its own, as a termination does, so the attempt in progress stops as at a stream's end rather than reading as a lapsed bound.
 * Once it has fired, the walk stops waiting on its attempts and throws the limit's failure whatever they answered, a head start and the attempt it races each
 * settling as that failure: a stream the limit ended ends as failed under the limit's one line, and a stream another caller ended first takes no line and no
 * mark, its starter hearing the limit's failure at the limit. The one-shot is disposed when setup returns, before any step after it, and on every other exit, and
 * a head start's one-shot at its attempt's settle and on every exit alike, so no timer outlives its walk.
 *
 * Every attempt is handed the stream's owner, built once here, whose hand-off each monitor of the stream gives up on its source through. The walk returns its
 * order and the sources it tried beside the attempt that played, so the stream's failover takes the rest.
 * @param options - The stream's setup options, its pending entry among them.
 * @param signal - The stream's stop signal.
 * @param deps - The setup collaborators and the clock.
 * @returns The attempt that played, with what its setup produced, the walk's order and the sources it tried.
 * @throws The walk's last failure, a StreamSetupError for every failure setupStream shapes.
 */
export async function walkTuneSources(options: CompleteStreamSetupOptions, signal: AbortSignal, deps: InitializeStreamDeps): Promise<PlayedAttempt> {

  const { clientWaiting, entry } = options;
  const { id: numericStreamId, streamIdStr } = entry;
  let tries: readonly Nullable<TuneSource>[] = options.sources ?? [null];
  const displayName = options.sources?.[0].channel.name ?? firstTuneUrl(options);
  const tried = new Set<TuneSource>();

  // Whether the time limit has fired, which the walk reads before anything an attempt answered, whether it found the stream registered and ended it, which the
  // limit's line reads, and the promise each attempt's setup is raced against.
  const limit = { fired: false, reached: false, ...Promise.withResolvers<null>() };

  // The one-shot holds no process open, because a process on its way out has no client left to answer. It settles the race whether or not the stream is still
  // registered, so no starter waits past the limit on a step that takes no signal, and it fires the stop signal only for a stream still registered: a stream
  // that already ended has had its ending, so the limit marks nothing and writes no line for it.
  using limitTimer = deps.clock.schedule(() => {

    limit.fired = true;

    if(getStream(numericStreamId)) {

      limit.reached = true;
      getAbortController(streamIdStr)?.abort();
    }

    limit.resolve(null);
  }, SETUP_CEILING_MS, { unref: true });

  /* The stream's owner, whose hand-offs every monitor of this stream reports its source through, the stream named by the id the owner was built for. Resolving
   * the id through the channel index at fire time could reach a different stream: a channel re-tuned while a hand-off was in flight is registered under the same
   * name with a newer id, and the monitor's verdict belongs to the stream whose monitor reached it. One owner serves the stream whichever attempt plays and
   * whichever source it later moves to.
   */
  const owner: SourceOwner = { deps, displayName, onSourceFailed: (ending): void => { answerSourceFailure(owner, ending); },
    onSourceRecovered: (): void => { answerSourceRecovered(owner); }, onSourceStruggling: (): void => { answerSourceStruggling(owner); }, options, signal };

  // Capacity was reserved once at the registration site (reserveStreamSlot in ensureChannelStream for the preroll path, and in initializeStream for the blocking
  // path) before this stream's pending entry was registered, so every attempt runs on that one reservation. We deliberately do NOT re-check capacity or reclaim a
  // slot for it here: the pending entry is counted by then, so a count-based check would double-count this stream against its own slot and could evict a healthy
  // peer at the legitimate boundary. The same-service reclaim below answers a service's own limit, never PrismCast's capacity.

  // The failure the walk ends on, and the domain of the one-stream service whose source the walk tried again once PrismCast's idle stream there was ended, by the
  // walk's reclaim or on its own, which it does once, or null before it has.
  let failure: unknown;
  let reclaimedDomain: Nullable<string> = null;

  /* The reclaim a limit calls for while another attempt still tunes beside the one that met it, held until neither runs: the attempt that met the limit, its
   * source, the service's domain and the id of the idle stream found there, or null while none is held. The walk takes it where it picks its next attempt, and
   * every other exit drops it with the walk.
   */
  let heldReclaim: Nullable<{ readonly attempt: TuneAttempt; readonly domain: string; readonly source: TuneSource; readonly streamId: number }> = null;

  // The attempts the walk attends, each until it reads how the attempt ended or lets the attempt go: its own attempt, and beside it the head start it may begin.
  const attending: LaunchedAttempt[] = [];

  /* The head start of the walk's own attempt: the attempt, the lapse the walk's wait reads, made as the attempt launches so the wait holds it before anything is
   * armed, and the one-shot the attempt's first capture acquisition arms, unreferenced as the limit is. It ends at the lapse, at the attempt's settle, or at the
   * walk's exit, whichever comes first, its one-shot disposed each time, so a tune that plays before the delay and an acquisition told after its attempt settled
   * leave none armed. A head start the lapse begins takes none of its own, and neither does the attempt left running when the other fails. The declaration is
   * widened past its null because the compiler cannot see the assignment made inside the launch's closure, and would otherwise read the wait's lapse as unreachable.
   */
  let headStart = null as Nullable<{ readonly lapse: PromiseWithResolvers<WalkWake>; readonly launched: LaunchedAttempt; timer: Nullable<Disposable> }>;

  const endHeadStart = (): void => {

    headStart?.timer?.[Symbol.dispose]();
    headStart = null;
  };

  // On every exit the head start ends and each attempt the walk still attends is let go: the attempt that played has left the attended list by then, so what is
  // left is the attempt it outran, or one tuning beside the attempt whose failure or the stream's end stopped the walk.
  using exit = new DisposableStack();

  exit.defer(() => {

    endHeadStart();

    for(const launched of attending.splice(0)) {

      abandonTuneAttempt({ displayName, entry, launched });
    }
  });

  // Launches the walk's own attempt of a source, attended with a head start of its own until its first capture acquisition arms the one-shot.
  const launchWalkAttempt = (source: Nullable<TuneSource>): void => {

    const launched = launchTuneAttempt({ launch: { kind: "tune", signal }, limit, onCaptureAcquired: (): void => {

      // Only the attempt's first acquisition arms the one-shot, and only while the head start is still this attempt's.
      if((headStart?.launched !== launched) || (headStart.timer !== null)) {

        return;
      }

      const { lapse } = headStart;

      headStart.timer = deps.clock.schedule(() => { lapse.resolve({ kind: "lapsed", launched }); }, HEAD_START_DELAY_MS, { unref: true });
    }, owner, source });

    attending.push(launched);
    headStart = { lapse: Promise.withResolvers<WalkWake>(), launched, timer: null };
  };

  launchWalkAttempt(tries[0] ?? null);

  for(;;) {

    // eslint-disable-next-line no-await-in-loop -- the walk wakes at each answer or lapse in turn, so it reads its attempts in the order they answer.
    const woke = await Promise.race([ ...attending.map(async (launched): Promise<WalkWake> => ({ answer: await launched.answered, kind: "answered", launched })),
      ...(headStart ? [headStart.lapse.promise] : []) ]);

    /* The head start's lapse, read once. The attempt, still running alone, takes the head start while no other capture waits for the lock and the walk's boundaries
     * pass, which they do not once the limit has stopped the stream: the first source of the order no attempt has tried, on a service other than the attempt's
     * that declares more than one stream, tunes beside it. With no such source, or with captures waiting, it takes none.
     */
    if(woke.kind === "lapsed") {

      endHeadStart();

      const runningDomain = extractDomain(woke.launched.attempt.url);
      const beside = tries.find((entry): entry is TuneSource => (entry !== null) && !tried.has(entry) && (extractDomain(entry.channel.url) !== runningDomain) &&
        (readProviderStreamLimit(extractDomain(entry.channel.url)) !== 1));

      if(beside && (deps.countCaptureWaiters() === 0) && !readWalkBoundary({ clientWaiting, entry, now: deps.clock.monotonic(), signal })) {

        attending.push(launchTuneAttempt({ launch: { kind: "headStart", signal }, limit, owner, source: beside }));
      }

      continue;
    }

    const { launched } = woke;
    const { attempt, source } = launched;
    const end = readAttemptEnd({ answer: woke.answer, launched, limit, owner });

    // The walk reads each attempt once, so the attempt leaves the attended list, and its head start ends with its settle.
    attending.splice(attending.indexOf(launched), 1);

    if(headStart?.launched === launched) {

      endHeadStart();
    }

    // Once the limit has fired the walk ends on the limit's failure, every attempt it cut settling as that failure however each answered, so a stream already gone
    // never falls through to a reading of a failure from an attempt the walk stopped waiting on.
    if(end.kind === "limit") {

      throw abandonAtTimeLimit({ cut: [ launched, ...attending.splice(0) ], displayName, now: deps.clock.now(), nowMonotonic: deps.clock.monotonic(), owner,
        reached: limit.reached });
    }

    // The first attempt to play wins, and the exit lets go of an attempt still tuning beside it.
    if(end.kind === "played") {

      if(source) {

        tried.add(source);
      }

      return { attempt, order: tries, setup: end.setup, source, tried };
    }

    failure = end.failure;

    // An attempt the stream's end aborted settled nothing, and the walk ends there as its boundary ends a walk whose stream ended, throwing the attempt's failure.
    if(end.kind === "aborted") {

      LOG.debug("streaming:setup", "The tune for %s stops before its next attempt: %s.", displayName, "ended");

      break;
    }

    const { reading, settledMonotonic } = end;

    if(source) {

      tried.add(source);
    }

    // The attempt still tuning beside the one that failed, which the walk goes on with.
    const [survivor] = attending;

    /* The stream a limit on a one-stream service may end, read at the settle and before the boundaries so the source it frees is the attempt that follows. A walk
     * tries a source again only between attempts, so a limit met while another attempt still tunes beside it holds the reclaim until neither runs, learning
     * nothing yet.
     */
    const limitDomain = (reading.reason === "limit") ? extractDomain(attempt.url) : null;
    const idle = (source && (limitDomain !== null) && (reclaimedDomain === null) && attempt.holdsOneStream) ?
      findIdleServiceStream({ domain: limitDomain, now: settledMonotonic }) : undefined;

    // A limit an idle stream there explains teaches nothing yet, the retry being its reading, and every other limit is learned at once.
    if((limitDomain !== null) && !idle) {

      learnStreamLimit({ domain: limitDomain, reclaimedDomain, streamId: numericStreamId });
    }

    if(!source) {

      break;
    }

    // The move takes only the tries after this one, so a reclaim's retry of this source still comes next, and it runs before the next source is read, so the
    // fallback line names the source the walk tries.
    if((limitDomain !== null) || (reading.reason === "signIn")) {

      const at = tries.indexOf(source);

      tries = [ ...tries.slice(0, at + 1), ...moveServiceBehind(tries.slice(at + 1), extractDomain(attempt.url)) ];
    }

    const label = labelTuneSource(source.channel, source.key);

    /* An attempt still tuning beside the one that failed is already the walk's next, so the walk goes on with it, naming it in the fallback line, and reads no
     * boundary, which stops only an attempt yet to begin. A failure the reading stops on ends a walk before its next attempt, which would meet it as well, and an
     * attempt already tuning is no attempt yet to begin, so the walk goes on with it there too: a head start the browser refuses leaves the slow attempt it races
     * to play on.
     */
    if(survivor?.source) {

      // A limit an idle stream explains holds its reclaim while the attempt beside it tunes, so the retry never races that attempt as a second capture and an
      // attempt beside it that plays ends no stream.
      if(idle) {

        heldReclaim = { attempt, domain: extractDomain(idle.url), source, streamId: idle.id };
      }

      LOG.warn("Falling back to %s for %s: %s %s.", labelTuneSource(survivor.source.channel, survivor.source.key), displayName, label, reading.phrase);

      continue;
    }

    if(reading.kind === "stop") {

      break;
    }

    /* With no attempt left running, the walk takes the reclaim this attempt's limit calls for, or the one held for a limit met beside it. A held one reads the
     * stream it held again by its id first, since that stream's client may have returned or the stream ended while the attempt beside it tuned. Registered or not,
     * with an idle stream on the service, itself or another, the walk ends that idle stream and tries the source again. Still registered with its client back,
     * the limit is learned as any other, that stream counted among those PrismCast holds there. Ended and gone from the registry, it has freed the slot the limit
     * met, so the walk tries the source again with no stream to end and learns nothing. With no reclaim to take, the walk resumes at the first source of its order
     * no attempt has tried, so the sources a head start passed over come in order.
     */
    let reclaim: Nullable<{ readonly attempt: TuneAttempt; readonly source: TuneSource; readonly stream: Nullable<StreamRegistryEntry> }> =
      idle ? { attempt, source, stream: idle } : null;

    if(heldReclaim) {

      const ended = !getStream(heldReclaim.streamId);
      const stream = findIdleServiceStream({ domain: heldReclaim.domain, now: settledMonotonic });

      if(ended || stream) {

        reclaim = { attempt: heldReclaim.attempt, source: heldReclaim.source, stream: stream ?? null };
      } else {

        learnStreamLimit({ domain: heldReclaim.domain, reclaimedDomain, streamId: numericStreamId });
      }

      heldReclaim = null;
    }

    const next = reclaim?.source ?? tries.find((entry): entry is TuneSource => (entry !== null) && !tried.has(entry));

    if(!next) {

      break;
    }

    const stop = readWalkBoundary({ clientWaiting, entry, now: settledMonotonic, signal });

    if(stop) {

      LOG.debug("streaming:setup", "The tune for %s stops before its next attempt: %s.", displayName, stop);

      // A walk login mode stopped answers what a request hears while login mode is active.
      if(stop === "loginMode") {

        failure = new StreamSetupError("Login mode is active.", 503, LOGIN_MODE_BODY.message);
      }

      break;
    }

    if(reclaim) {

      const { stream } = reclaim;
      const retried = labelTuneSource(reclaim.source.channel, reclaim.source.key);

      // The retry tries the reclaim's source again, so the stream's record drops the attempt it retries, and no failed row names a source the stream then plays.
      dropAttemptRecord(entry, reclaim.attempt);

      reclaimedDomain = extractDomain(reclaim.attempt.url);

      // A held stream that ended while the attempt beside it tuned has already freed its slot, so the retry ends a stream only when the reclaim holds one.
      if(stream) {

        LOG.debug("streaming:setup", "The tune for %s ends idle stream %s to try %s again.", displayName, stream.id, retried);
        reclaimStream(stream);
      } else {

        LOG.debug("streaming:setup", "The tune for %s tries %s again, PrismCast's idle stream there having ended.", displayName, retried);
      }

      launchWalkAttempt(reclaim.source);

      continue;
    }

    LOG.warn("Falling back to %s for %s: %s %s.", labelTuneSource(next.channel, next.key), displayName, label, reading.phrase);

    launchWalkAttempt(next);
  }

  throw failure;
}

// How long a tune attempt may show no video past its capture's acquisition before the walk tunes the channel's next source beside it. A tune that will fail is
// judged at its video wait, so the head start begins past that verdict and races only an attempt still undecided, and almost every tune that plays has played by
// then, so it seldom spends a second capture on a tune about to play.
const HEAD_START_DELAY_MS = 17000;
