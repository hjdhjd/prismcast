/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * replacementCapture.ts: The tab replacement that rebuilds a stream's capture in a fresh tab and splices it in where the outgoing one stood.
 */

import { LOG, extractDomain, formatError, getAbortSignal, startTimer, withEvaluateBound } from "../../utils/index.ts";
import type { Nullable, ResolvedSiteProfile } from "../../types/index.ts";
import { buildSegmenterEndHandlers, decideCaptureSwitch } from "./captureSegmenter.ts";
import { getStream, isCaptureIdentity } from "../registry.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { CreatePageWithCaptureResult } from "./pageCapture.ts";
import type { Page } from "puppeteer-core";
import type { SegmenterContinuity } from "../packaging/fmp4Segmenter.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { TabReplacementResult } from "../recovery/recovery.ts";
import { countHeldStreams } from "../capacity.ts";
import { createFMP4Segmenter } from "../packaging/fmp4Segmenter.ts";
import { createPageWithCapture } from "./pageCapture.ts";
import { recordStreamLimit } from "../../config/services/demotion.ts";
import { systemClock } from "homebridge-plugin-utils";
import { unregisterManagedPage } from "../../browser/window/managedPages.ts";

/* The collaborators the tab replacement reaches the establishment boundary through, in the same shape createPageWithCapture and the health monitor take theirs,
 * and carried to every handler a stream's setup builds by the setup's own collaborators. Substituting them is what lets a test drive the real handler - the
 * pre-swap discard of a replacement whose recording ended, the swap's own ordering, a close-first release's bounded close, the URL a walk's attempt hands it -
 * without a Chrome to establish against.
 */
export interface TabReplacementDeps {

  // The clock a close-first release's bounded close arms on, so a close that never settles lapses its bound on the same timeline a test drives.
  readonly clock: Clock;
  readonly createPageWithCapture: typeof createPageWithCapture;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

export const defaultTabReplacementDeps: TabReplacementDeps = { clock: systemClock, createPageWithCapture, unregisterManagedPage };

/**
 * The note a tab replacement handler writes at every answer it gives, for the owner holding the attempt the handler serves. Each answer overwrites it, so it
 * describes the handler's last answer alone, and it lives as long as its attempt.
 */
export interface ReplacementNote {

  // Whether the handler's last answer was the own-slot limit: a close-first round's limit screen with no other stream held on the service, which the closed
  // tab's own slot may still explain.
  ownSlotLimit: boolean;
}

/**
 * Options for spliceReplacementCapture. Every member the swap touches is passed in, pre-narrowed by the caller, so the function needs no registry lookup, no
 * mode test, and no cast of its own.
 */
interface SpliceReplacementCaptureOptions {

  // The freshly established page and capture pipeline that is about to become the stream: a replacement's establishment, or the setup of a source the stream
  // moves to.
  readonly captureResult: Pick<CreatePageWithCaptureResult, "captureSession" | "page">;

  // The injected establishment collaborators, so the page release here goes through the same substitutable boundary the establishment went through.
  readonly deps: TabReplacementDeps;

  // The registry entry being re-pointed at the new pipeline. The new segmenter stores under its id, its end handlers close over its key, and it cuts at its
  // segment duration.
  readonly entry: StreamRegistryEntry;

  // The codec label read off the pre-swap capture identity. A replacement changes the page, never the codec decision, so this carries across unchanged.
  readonly oldCaptureCodec: Nullable<string>;

  // The page the stream has been running on, or null for a pending entry that never produced one.
  readonly oldPage: Nullable<Page>;

  // What a close-first replacement released before its tune, or null when the outgoing pipeline has kept running until this swap.
  readonly released: Nullable<ReleasedCapture>;
}

/**
 * What a close-first replacement released before its tune: the continuity it read off the outgoing segmenter just before disposing it, which the swap seeds the
 * new segmenter with, undefined when the stream had no capture session to read.
 */
interface ReleasedCapture {

  readonly continuity: SegmenterContinuity | undefined;
}

/**
 * Releases the pipeline and the page a stream is running on ahead of its replacement's tune, for a service that holds one stream: while the stream's tab is open
 * the service shows the fresh tab its limit screen, so that tab has to be gone first. It reads the outgoing segmenter's continuity, disposes the outgoing session so
 * chrome.tabCapture releases, unregisters the outgoing page and, while that page is open, awaits its close under the page-call bound on the deps' clock, in that
 * order. Nothing produces after the dispose, so the continuity read here is the stream's last.
 *
 * A page's close is awaited once. The dispose and the unregister are safe to repeat, a disposed session disposing as a no-op and an unregistered page
 * unregistering as one, and the handler keeps the pages whose close a release awaited, so the monitor's second attempt after a failed one repeats only the
 * dispose and the unregister and goes straight to its tune, whether the first close landed, lapsed its bound or rejected. A close that lapses its bound or
 * rejects is left to Chrome, still pending, so a close that lands late lands while the second attempt tunes, and the tune goes ahead, because a tab still holding
 * the service's stream fails that tune at its limit screen within a second rather than holding it. A failed attempt leaves the capture released and its page
 * closed or left to Chrome, so a round whose attempts each fail leaves the stream nothing to continue on, and the monitor's failed-replacement net ends it.
 * @param options - The release's options.
 * @param options.closesAwaited - The pages whose close a release of this stream's handler awaited, which this release adds its own close to.
 * @param options.deps - The injected establishment collaborators, whose page release and clock this goes through.
 * @param options.entry - The registry entry whose pipeline and page are released.
 * @returns The continuity read before the dispose.
 */
async function releaseOutgoingCapture({ closesAwaited, deps, entry }: { readonly closesAwaited: WeakSet<Page>; readonly deps: TabReplacementDeps;
  readonly entry: StreamRegistryEntry; }): Promise<ReleasedCapture> {

  const oldSession = (entry.identity.mode === "capture") ? entry.identity.captureSession : null;
  const continuity = oldSession?.segmenter?.getContinuitySnapshot();

  oldSession?.dispose();

  const oldPage = entry.page;

  if(oldPage) {

    deps.unregisterManagedPage(oldPage);

    if(!oldPage.isClosed() && !closesAwaited.has(oldPage)) {

      closesAwaited.add(oldPage);

      LOG.debug("recovery:tab", "Closing the outgoing page for stream %s ahead of its replacement.", entry.streamIdStr);

      try {

        await withEvaluateBound(async () => oldPage.close(), { clock: deps.clock });
      } catch(error) {

        LOG.debug("recovery:tab", "The outgoing page's close did not settle ahead of its replacement: %s.", formatError(error));
      }
    }
  }

  return { continuity };
}

/**
 * Swaps a freshly established capture pipeline in for the one a stream is running on. This is deliberately a plain, non-async function: everything below runs in
 * a single synchronous frame, so no tick, client request, monitor pass, or termination can interleave between the old pipeline's disposal and the new one's
 * installation. Two segmenters therefore never write one HLS state, the registry never holds two pipelines, and the monitor's post-replacement state reset -
 * which reads the registry's segmenter immediately after this returns - is reading the new pipeline by construction rather than by timing.
 *
 * Keeping it a separate function rather than a block inside the handler is what protects that: an await added here is a syntax error rather than a review catch.
 *
 * The continuity read lives here, at the swap, and not at the top of the replacement. On a page still open, the old segmenter keeps producing throughout the
 * seconds the replacement page spends navigating and tuning, so its segment index, track timestamps, session statistics, and segment history all advance across
 * that window - a read taken before the tune would seed the new segmenter with a stale sequence and rewind the playlist.
 * @param options - The entry, the fresh pipeline, the outgoing page, and the codec label carried forward.
 */
export function spliceReplacementCapture(options: SpliceReplacementCaptureOptions): void {

  const { captureResult, deps, entry, oldCaptureCodec, oldPage, released } = options;

  /* Read the outgoing segmenter's continuity at the last possible instant, then tear its pipeline down. The CaptureSession destroys the capture stream first, then
   * stops the segmenter. On a page still open the stream must go before this swap's close below, so chrome.tabCapture releases and a later acquisition does not fail
   * with "Cannot capture a tab with an active stream". A renderer crash's close may already have taken the page, ahead of this dispose, and Chrome refuses no later
   * acquisition after one, so the order binds this swap's own close alone. The session is null on the capture-pending identity a native fallback arrives with, which is
   * why the read is guarded. A close-first replacement made this release before its tune, so the swap takes the continuity that release read and releases nothing.
   */
  const oldSession = (!released && (entry.identity.mode === "capture")) ? entry.identity.captureSession : null;
  const continuity = released ? released.continuity : oldSession?.segmenter?.getContinuitySnapshot();

  if(oldSession) {

    LOG.debug("recovery:tab", "Disposing the outgoing capture pipeline at the swap.");
    oldSession.dispose();
  }

  // Release the outgoing page. A page still open has been serving the stream up to this instant, so the close is what ends it.
  if(oldPage && !released) {

    deps.unregisterManagedPage(oldPage);

    if(!oldPage.isClosed()) {

      LOG.debug("recovery:tab", "Closing the outgoing page for stream %s.", entry.streamIdStr);

      oldPage.close().catch((error: unknown) => {

        LOG.debug("recovery:tab", "Page close error during tab replacement: %s.", formatError(error));
      });
    }
  }

  /* Build the new segmenter on the continuity just read, and mark its first segment with a discontinuity tag so clients flush decoder state. The tag is
   * suppressed automatically when the new init segment turns out byte-identical to the old one. The segmenter cuts at the stream's own segment duration, so the
   * playlist's target duration holds across the replacement. A native fallback whose relay stored no segment arrives with no outgoing segmenter and its
   * placeholder still looping, so its capture switches from the placeholder as the setup's capture would, numbering past the reveal, its resume data already
   * consumed by the native upgrade.
   */
  const newSegmenter = createFMP4Segmenter({

    ...buildSegmenterEndHandlers(entry.id, entry.info.storeKey, captureResult.captureSession, { logSuffix: "after tab replacement" }),
    pendingDiscontinuity: true,
    ...(entry.hls.prerollLooping ? decideCaptureSwitch(entry, null) : { ...(continuity ? { continuity } : {}), prerollVariant: null }),
    segmentDuration: entry.settings.segmentDuration,
    streamId: entry.id
  });

  // Wire the new segmenter into the new capture session (attachSegmenter pipes the session's capture output into it), then re-point the entry at the new
  // pipeline and page. The identity is a pure literal because this is a within-mode replacement of the whole value, not a refresh of part of one, and its
  // acceleration mark is the new capture's own resolved encoder.
  captureResult.captureSession.attachSegmenter(newSegmenter);

  entry.identity = { captureCodec: oldCaptureCodec, captureSession: captureResult.captureSession,
    hardwareAccelerated: captureResult.captureSession.encoder.hardware, mode: "capture" };
  entry.page = captureResult.page;
}

/**
 * Creates a tab replacement handler for recovery from unresponsive browser tabs. The replacement builds before it tears down:
 *
 * 1. Create a fresh page and acquire its capture, and tune it, while the existing pipeline keeps producing segments for the client
 * 2. If anything fails before the swap, discard the fresh page and capture and leave the existing pipeline untouched - a logged recovery miss, not a lost recording
 * 3. Otherwise swap in one synchronous frame: read the old segmenter's continuity, dispose the old pipeline, close the old page, splice the new one in
 * 4. Return the new page and context for the monitor to continue on
 *
 * Because nothing is disposed until the swap, the monitor's single retry re-reads continuity from the outgoing segmenter on its second attempt, and on a page still
 * open a stream whose replacement keeps failing keeps serving its recording while the circuit breaker counts. A page that already died, taken by a renderer crash's close
 * or a user's closed tab, has no recording left to serve: these steps run the same, with nothing producing through them, and a failure there loses the recording, so
 * the monitor's failed-replacement net ends the stream.
 *
 * The handler preserves existing HLS segments and marks a discontinuity so clients know the stream parameters may have changed. The cost of the overlap is a
 * second capture and encoder running for the length of the tune, which the CPU and GPU carry.
 *
 * A service that holds one stream cannot overlap: it shows the fresh tab its limit screen while the stream's tab is open. Its handler closes first instead,
 * releasing the outgoing pipeline and page through releaseOutgoingCapture before the fresh tab tunes, so the stream pays a gap for the length of the tune. A
 * failed attempt leaves the capture released and its page closed or left to Chrome, so the monitor's retry tunes at once, awaiting no second close, and a round
 * whose attempts each fail ends the stream through the monitor's failed-replacement net.
 *
 * Note: This handler is only invoked for capture-mode streams, plus the native fallback that has already declared a pending capture identity. Native-mode
 * streams bypass video element monitoring entirely, so evaluate timeouts that trigger tab replacement cannot occur on one.
 *
 * The handler serves one attempt of the stream's tune, the attempt that played its source, and stops with that attempt: a stream that moves to another source
 * aborts the attempt's signal, so a replacement in flight then discards what it built rather than splicing a source the stream left. Every answer it gives
 * overwrites the attempt's note, which says whether that answer was the own-slot limit, so the stream's owner can tell that answer from every other failure.
 *
 * A stream limit screen the fresh tab meets is learned and thrown, so the monitor ends its round on the limit with no retry, except a close-first round's limit
 * with no other stream held on the service, which answers null for the round's retry, the closed tab's own slot perhaps still held.
 *
 * @param numericStreamId - The stream's numeric ID for registry lookups.
 * @param streamId - The stream's string ID for logging.
 * @param url - The URL to navigate to.
 * @param profile - The site profile for video handling.
 * @param options - How the handler replaces.
 * @param options.closeFirst - Whether the handler closes the stream's tab before the fresh one tunes, for a service that holds one stream.
 * @param options.deps - The injected establishment collaborators, which the stream's setup carries from its own. Threaded so a test drives the real handler - its
 *                       discard of a replacement whose recording ended, and the swap itself - against a substituted establishment rather than a live Chrome.
 * @param options.note - The note of the attempt the handler serves, which each answer overwrites.
 * @param options.signal - The signal of the attempt the handler serves, aborted once the stream leaves the attempt's source.
 * @returns A handler that performs the replacement and resolves to the new page and context, or to null when the stream is gone, its attempt was aborted, or the
 *          attempt was abandoned before the swap, and rejects with a stream limit it learned.
 */
export function createTabReplacementHandler(
  numericStreamId: number,
  streamId: string,
  url: string,
  profile: ResolvedSiteProfile,
  { closeFirst, deps, note, signal: attemptSignal }: { readonly closeFirst: boolean; readonly deps: TabReplacementDeps; readonly note: ReplacementNote;
    readonly signal: AbortSignal; }
): () => Promise<Nullable<TabReplacementResult>> {

  // The pages whose close a close-first release awaited, kept for the handler's life, so the monitor's second attempt on a page whose first close lapsed its bound
  // or rejected waits on no second close. A page leaves the set when nothing else holds it.
  const closesAwaited = new WeakSet<Page>();

  // Each answer the handler gives, with the note written beside it: the own-slot limit's null writes it true and every other answer false, the learned limit the
  // handler throws among them.
  const answer = <T extends Nullable<StreamLimitError | TabReplacementResult>>(result: T, ownSlotLimit = false): T => {

    note.ownSlotLimit = ownSlotLimit;

    return result;
  };

  return async (): Promise<Nullable<TabReplacementResult>> => {

    const tabElapsed = startTimer();

    /* Get the current stream entry and its termination signal, composed with the attempt's, which the establishment carries so a stream terminated
     * mid-replacement, or one that moved off this attempt's source, stops at its tune, its verdict wait and its re-entries rather than tuning a page nobody will
     * hold. The stream signal's controller is registered for the life of the stream and released by its termination, so a stream without one has ended just as
     * surely as a stream whose entry is gone. The composed signal always exists, so the guard reads its aborted state, at entry and after every await below.
     */
    const stream = getStream(numericStreamId);
    const streamSignal = stream ? getAbortSignal(stream.streamIdStr) : undefined;

    if(!stream || !streamSignal || attemptSignal.aborted) {

      LOG.debug("recovery:tab", "Tab replacement requested but stream %s no longer exists.", streamId);

      return answer(null);
    }

    const signal = AbortSignal.any([ streamSignal, attemptSignal ]);

    /* The codec label the replacement carries forward, read now off the identity that is still serving the stream. The label names the entry's codec decision,
     * and the replacement captures in that same codec at the same surface, so the label stays true across the swap: the fresh capture result carries no codec of
     * its own. The acceleration is not carried, because the fresh capture resolves an encoder of its own, which the swap reads.
     */
    const oldCaptureCodec = isCaptureIdentity(stream) ? stream.identity.captureCodec : null;

    // A close-first replacement releases the stream's pipeline and page before its tune. A stream terminated while the close was awaited has left the registry, and
    // one that moved off this attempt's source meanwhile aborted it, so neither has anything to replace.
    const released = closeFirst ? await releaseOutgoingCapture({ closesAwaited, deps, entry: stream }) : null;

    if(released && (!getStream(numericStreamId) || signal.aborted)) {

      LOG.debug("recovery:tab", "The stream ended while its tab closed ahead of its replacement.");

      return answer(null);
    }

    // Create the replacement page and acquire its capture, with the existing pipeline still producing throughout unless it was released above.
    let captureResult;

    try {

      captureResult = await deps.createPageWithCapture({

        bitrateMode: stream.bitrateMode,
        codecString: stream.codecString,
        profile,
        settings: stream.settings,
        signal,
        surface: stream.surface,
        tabReplacement: true,
        url
      });
    } catch(error) {

      // A stream terminated during its replacement, or one that moved off this attempt's source, ends the establishment through its signal, and the termination
      // or the switch logs what happened itself, so the failure is noted at debug rather than warned about as a failed replacement.
      if(signal.aborted) {

        LOG.debug("recovery:tab", "The stream ended during its tab replacement: %s.", formatError(error));

        return answer(null);
      }

      LOG.warn("Could not establish a replacement capture for this stream: %s.", formatError(error));

      /* A limit screen the fresh tab meets is learned as the walk learns one. PrismCast holds the service's other established streams there, and the stream's own
       * stuck tab while it is still open, a slot the fresh tab could not take. The learned limit is thrown, so the monitor's round makes no retry against a screen
       * that stands until one of the account's streams ends. A close-first round has closed that tab, and one that finds no other stream there records no
       * held-none mark, as the walk's own reclaim records none, because the slot the closed tab held may not have freed yet, and answers null, so the round's
       * retry tries the slot again. That answer is the own-slot limit the attempt's note records.
       */
      if(error instanceof StreamLimitError) {

        const domain = extractDomain(url);
        const held = countHeldStreams(domain, numericStreamId) + ((!closeFirst && (stream.page?.isClosed() === false)) ? 1 : 0);

        if((held > 0) || !closeFirst) {

          recordStreamLimit({ domain, held });

          throw answer(error);
        }

        return answer(null, true);
      }

      return answer(null);
    }

    LOG.debug("timing:tab", "New page with capture created. (+%sms)", tabElapsed());

    /* Re-check before committing. The awaited establishment above yields the event loop for the length of a tune, so two things can have happened meanwhile: the
     * stream can have terminated - in which case termination found exactly one pipeline in the registry, the old one, and disposed it - or the fresh recording
     * can have died, which its session reads as ended from the recording's own completion or the stream's error, neither of which waits on anything reading the
     * stream. Until the swap the fresh capture is not the stream yet, so its death must not reach the circuit breaker - the source the breaker would give up on
     * is the one still playing on the old page. Either way the fresh page and capture are discarded in the teardown order every other site uses (dispose the
     * session first so chrome.tabCapture releases cleanly, then unregister the managed page, then close it). A build-before-swap stream is left exactly as it
     * was, while a close-first one's capture was released before its tune, so a round with no attempt that swaps ends it through the monitor's
     * failed-replacement net. Once the swap has committed, the fresh capture IS the stream, and a death after the swap reaches the stream through the monitor's
     * next tick, which reads the session the entry now holds. A stream that moved off this attempt's source meanwhile aborted it, and its fresh capture is
     * discarded the same way, because the stream plays another source.
     */
    const entry = getStream(numericStreamId);

    if(!entry || signal.aborted || captureResult.captureSession.ended) {

      if(entry && !signal.aborted) {

        LOG.warn("The replacement capture ended before it took over.");
      }

      captureResult.captureSession.dispose();
      deps.unregisterManagedPage(captureResult.page);

      if(!captureResult.page.isClosed()) {

        captureResult.page.close().catch((error: unknown) => {

          LOG.debug("recovery:tab", "Page close error during aborted tab replacement: %s.", formatError(error));
        });
      }

      LOG.debug("recovery:tab", "Abandoned the tab replacement for stream %s - discarded the fresh page and capture session.", streamId);

      return answer(null);
    }

    spliceReplacementCapture({ captureResult, deps, entry, oldCaptureCodec, oldPage: entry.page, released });

    LOG.info("Tab replacement complete. New capture started with segment continuity.");

    LOG.debug("timing:tab", "Tab replacement complete. Total: %sms.", tabElapsed());

    return answer({

      context: captureResult.context,
      page: captureResult.page
    });
  };
}
