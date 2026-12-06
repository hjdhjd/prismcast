/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * guideRead.ts: The background guide read of a provider and the join a channel browser request makes to it.
 */

import type { DiscoveredChannel, LoginVerdict, Nullable, ProviderModule } from "../../../types/index.ts";
import { LOG, startTimer } from "../../../utils/index.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { noticeBackgroundPage } from "../backgroundPage.ts";
import { recordDiscoveryOutcome } from "./outcome.ts";
import { withProviderGuidePage } from "./guideWalk.ts";

/* A channel browser request that would walk a service's guide - a refresh, or a read with nothing cached - answers the scheduler's read of that service already
 * in progress, through joinBackgroundRead, rather than walking the guide a second time beside it, and meets that read's channels and its verdict: the read's own
 * settlement, which precacheService awaits on every path. While another page of the service is open or opening the request waits for that page to close through
 * awaitBackgroundPageNotice, bounded by heldPageWaitMs, so the channel browser never opens a second page of a service.
 */

/**
 * A precache walk its stop signal ended, a stream starting or the shutdown's stop. A caller counts a stopped walk as neither a success nor a failure, and it
 * owes nothing: one stopped before its afterWalk runs records nothing, and one stopped after has already logged and recorded its read. So it carries its own
 * type rather than reading as whatever the closed page happened to throw.
 */
export class DiscoveryWalkStoppedError extends Error {

  constructor(label: string) {

    super("The channel discovery walk for " + label + " was stopped.");

    this.name = "DiscoveryWalkStoppedError";
  }
}

/* The background read in progress - the provider precacheService is walking and the walk's own settlement, its channels and its verdict - or null when none runs,
 * so a channel browser request that would walk that provider's guide, a refresh or a read with nothing cached, answers this read rather than opening a second
 * page of the same guide beside it. Recording a read gives the provider's notice, so a request waiting for another page of the provider to close joins the read
 * instead. joinBackgroundRead hands a joiner this same settlement, the read's channels and its verdict, and precacheService awaits it on every path, so a walk no
 * request joins leaves no rejection unhandled. The read is held under the id of its provider's sign-in record, the key a joiner asks by.
 */
let backgroundRead: Nullable<{ readonly id: string; readonly promise: Promise<GuideRead> }> = null;

/**
 * Options for precacheService().
 */
interface PrecacheServiceOptions {

  // Stops the walk. When it fires, the page closes and precacheService rejects with DiscoveryWalkStoppedError: a walk it stops before the walk's afterWalk runs
  // logs and records nothing, and one it stops after has already logged and recorded its read.
  readonly signal?: AbortSignal;
}

/**
 * What a guide read settles as: the walk's own discovered channels, possibly none, whether they are the whole lineup, and the login verdict the recorder gave the walk.
 */
export interface GuideRead {

  // The walk's own discovered channels, never the held lineup.
  readonly channels: DiscoveredChannel[];

  // Whether the walk that stood read the whole lineup, which is false for a read that found nothing.
  readonly complete: boolean;

  // The login verdict the recorder gave the walk.
  readonly verdict: LoginVerdict;
}

/**
 * Precaches a single service: walks its guide through the shared guarded page session, logging the timing and recording the discovery outcome once the walk
 * completes. The per-service primitive behind the precache cycle, the deferred re-attempt and the requested reads, the login checks among them. The provider's
 * discovery reads its guide on every call and replaces the lineup its cache holds only when the read succeeds, so the held lineup serves tunes while the walk
 * runs and stays when the walk fails or finds nothing. A walk its signal stopped rejects with DiscoveryWalkStoppedError whatever it returned, so a caller reads
 * a stopped walk as neither a success nor a failure: one stopped before its afterWalk runs logs and records nothing, and one the stop overtook after its
 * afterWalk ran has already logged and recorded its read. Every other error propagates, and no in-use check happens here - each caller owns which services it
 * reads and its own per-service error containment.
 *
 * The walk is the background read joinBackgroundRead answers for its whole run, recorded with its own settlement, so a channel browser request that joins it -
 * a refresh, or a read with nothing cached - meets exactly what this function's caller meets, the walk's channels and its verdict or a stopped walk's
 * DiscoveryWalkStoppedError among them, and this function awaits that settlement on every path. Recording the read gives the provider's notice, so a request
 * waiting for another page of the provider to close joins the read rather than opening beside it. Nothing awaits before the walk starts, so the walk's hold on
 * its provider, its record and the browser acquisition, its first await, all run inside the caller's turn, which the browser check a cycle, a deferred
 * re-attempt and a requested read each make just before this call relies on.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies; defaults to defaultPrecachingDeps.
 * @returns The walk's own discovered channels (possibly empty), never the held lineup, whether they are the whole lineup, so a caller counts a walk short of it as
 *   a failed read, and the login verdict the recorder gave the walk, which a login check answers with.
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
export async function precacheService(provider: ProviderModule, options: PrecacheServiceOptions = {},
  deps: PrecachingDeps = defaultPrecachingDeps): Promise<GuideRead> {

  const read = { id: provider.signIn.id, promise: readServiceGuide(provider, options, deps) };

  backgroundRead = read;
  noticeBackgroundPage(read.id);

  try {

    return await read.promise;
  } finally {

    // A read begun after this one is never this one's to clear.
    if(backgroundRead === read) {

      backgroundRead = null;
    }
  }
}

/**
 * Answers the background read of a provider's guide in progress, any walk precacheService is running, so a channel browser request that would walk the
 * provider's guide - a refresh, or a read with nothing cached - answers that read rather than walking the guide a second time beside it. The record gives the
 * provider's notice when it is set, so a request waiting for another page of the provider to close comes here again. The promise is the record's own, the read's
 * settlement: its channels, possibly none, and the verdict the recorder gave them; the DiscoveryWalkStoppedError of a walk a stream or the shutdown stopped, which
 * answers a joiner no channels even when the stop overtook a read the walk had already recorded; or the walk's own rejection. precacheService awaits that same
 * promise on every path, so a join creates nothing a read no request joins could leave unhandled, and asking costs nothing.
 * @param id - The id of the provider's sign-in record.
 * @returns The read's channels and its verdict as the read settles, or null when no background read of the provider is in progress.
 */
export function joinBackgroundRead(id: string): Nullable<Promise<GuideRead>> {

  return (backgroundRead?.id === id) ? backgroundRead.promise : null;
}

/**
 * Walks a service's guide for precacheService, which records the walk while it runs: logs the timing and records the discovery outcome once a walk nobody stopped
 * completes, and settles a stopped walk as DiscoveryWalkStoppedError whatever it returned.
 * @param provider - The provider to precache.
 * @param options - The optional stop signal. See PrecacheServiceOptions.
 * @param deps - The injected dependencies.
 * @returns The walk's own discovered channels (possibly empty), whether they are the whole lineup, and the verdict the recorder gave them.
 * @throws DiscoveryWalkStoppedError when the signal stopped the walk, and whatever the walk rejected with otherwise.
 */
async function readServiceGuide(provider: ProviderModule, { signal }: PrecacheServiceOptions, deps: PrecachingDeps): Promise<GuideRead> {

  const serviceElapsed = startTimer(deps.clock);

  // Whether the walk read the whole lineup and the recorder's verdict on it. A walk that returns with its signal unstopped ran its afterWalk unstopped, so both stand
  // by then.
  let complete = false;
  let verdict: LoginVerdict = "unconfirmed";

  try {

    const channels = await withProviderGuidePage(provider, {

      afterWalk: async (page, walk): Promise<void> => {

        // A stop can close the page mid-load and hand an empty result here, so a stopped walk's timing and outcome are left out rather than read as an empty guide.
        if(signal?.aborted) {

          return;
        }

        LOG.info("Precached %s: %d channels (%ss).", provider.label, walk.channels.length, (serviceElapsed() / 1000).toFixed(1).replace(/\.0$/, ""));

        complete = walk.complete;

        // Record the outcome - an empty result classifies the page it walked, unless the session already classified it (the login watch stopped the walk, the
        // page classified as blocked, or the reload before the retry failed), in which case that classification travels here rather than being re-derived.
        verdict = await recordDiscoveryOutcome(provider, walk, page, deps);
      },
      signal
    }, deps);

    if(!signal?.aborted) {

      return { channels, complete, verdict };
    }
  } catch(error) {

    if(!signal?.aborted) {

      throw error;
    }
  }

  /* Every path that reaches here is a walk its signal stopped: one that failed because the stop closed its page, one that returned after the stop, partial or
   * empty, as a provider whose poll ends on a closed page does, or one whose read was recorded before the stop overtook its page's close. Whichever way it ended,
   * a caller counts it as neither a success nor a failure, so it settles as DiscoveryWalkStoppedError, and a completed read the stop overtook costs one more read
   * once the stream ends.
   */
  throw new DiscoveryWalkStoppedError(provider.label);
}
