/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * results.ts: The recording of a source's results, and the delivered-size recorder a stream's health monitor reports to.
 */

import { LOG, extractDomain, formatResolution, formatResolutionLabel, isGracefulShutdown } from "../../utils/index.ts";
import type { Nullable, PixelSize } from "../../types/index.ts";
import type { SourceOwner, TuneAttempt } from "./attempt.ts";
import { clearSourceFailure, recordSourceFailure } from "../../config/services/demotion.ts";
import { markSourceFailed, markSourcePlayed, raiseDeliveredSize, recordDeliveredFrameRate, recordDeliveredSize,
  recordSourceDelivery } from "../../config/services/health/sourceHealth.ts";
import { settleAttemptRecord, tunedBinding } from "./attempt.ts";
import type { CompleteStreamSetupOptions } from "../setup/completion.ts";
import type { DeliveredSizeEvent } from "../recovery/recovery.ts";
import type { LinkReading } from "../../browser/signIn/linkReading.ts";
import type { SourceRead } from "../../config/services/health/sourceHealth.ts";
import type { StreamRegistryEntry } from "../registry.ts";
import type { TuneFailureReading } from "../setup/setupFailure.ts";
import type { TuneSource } from "../requests/hls.ts";
import { classifyTuneFailure } from "../setup/setupFailure.ts";
import { getProviderBySlug } from "../../browser/tuning/channelSelection.ts";
import { getStream } from "../registry.ts";
import { isLoginModeActive } from "../../browser/window/loginMode.ts";
import { sourceNeedsLogin } from "../../config/services/services.ts";

/**
 * The options a delivered-size recorder is built with.
 */
interface DeliveredSizeRecorderOptions {

  // Asks for a source's fitted preroll variants. Production passes the learned-size ask under the running configuration.
  readonly ask: (sourceKey: string) => Promise<void>;

  // The channel the stream tuned the source as, the request's profile override in place, whose binding the frame rate is recorded under.
  readonly channel: SourceRead["channel"];

  // The source's domain as the stream read it.
  readonly domain: string;

  // Reads the frame rate the stream's capture reports its page delivering, or null before the capture has reported one.
  readonly readFrameRate: () => Nullable<number>;

  // The key of the source the stream tuned, which the records are kept under.
  readonly sourceKey: string;
}

/**
 * Creates the delivered-size recorder a channel stream's health monitor reports its first-minute observation to. A learned size opens a record for the source the
 * stream tuned and a raised one lifts that source's newest record, each under the source and its domain the caller read once for the stream, so a source
 * order changed mid-stream cannot file this source's size under another source, and a fallback that plays leaves the other sources' records standing. A learned
 * size also records the frame rate the capture reports its page delivering into the source's capture delivery, the moment the first minute has measured what the
 * source delivers, under the binding the stream tuned; the health store keeps it only beside a capture's establishment, so a relay's declared rate stands. Each event
 * then asks for the source's fitted preroll variants, because the record can move the surface the next stream tuning it captures at and that stream should find
 * its variant ready. The ask is not awaited, since an encode never holds up the monitor's tick.
 *
 * A record or a raise is logged at info only when the store reports that it changed the source's learned size, naming the learned size it changed to. The line
 * follows the learned size because the capture surface reads it, so a stream that repeats or alternates below it changes nothing PrismCast does: its learned
 * event goes to the recovery:resolution debug category, and its raised event writes only its own debug line. Each line names a size by its standard label where
 * it has one, as the dashboard and the Streaming line do.
 *
 * Exported for beginTuneAttempt() in launch.ts, which builds each attempt's recorder, and so the recording and the ask are unit-tested through an injected ask, as
 * createTabReplacementHandler is through its injected establishment; the production ask is the scheduler's.
 * @param options - The stream's source, the channel it tuned the source as, its domain, the reader of its capture's frame rate, and the ask.
 * @returns The recorder the monitor calls with each observation event.
 */
export function createDeliveredSizeRecorder({ ask, channel, domain, readFrameRate, sourceKey }: DeliveredSizeRecorderOptions): (event: DeliveredSizeEvent) => void {

  const labelOf = (size: PixelSize): string => formatResolutionLabel(formatResolution(size.width, size.height));

  // The line a record or a raise that changed the source's learned size writes, naming the learned size it changed to.
  const noteLearned = (learned: PixelSize): void => {

    LOG.info("Learned that this channel delivers %s.", labelOf(learned));
  };

  return (event: DeliveredSizeEvent): void => {

    const label = labelOf(event.size);

    switch(event.kind) {

      case "learned": {

        const learned = recordDeliveredSize(sourceKey, domain, event.size);
        const frameRate = readFrameRate();

        if(frameRate !== null) {

          recordDeliveredFrameRate(sourceKey, { channel, domain }, frameRate);
        }

        if(learned) {

          noteLearned(learned);
        } else {

          LOG.debug("recovery:resolution", "The channel still delivers %s.", label);
        }

        break;
      }

      case "raised": {

        const learned = raiseDeliveredSize(sourceKey, domain, event.size);

        LOG.debug("recovery:resolution", "Raised the size %s delivers to %s.", sourceKey, label);

        if(learned) {

          noteLearned(learned);
        }

        break;
      }
    }

    void ask(sourceKey);
  };
}

/**
 * Records a failure against the source an attempt tried, the one writer of the stores a failure reaches: the demotion memory's recent failure, which has the
 * channel's tunes try the source last for a while, and the source's results in the health store. A failure counts against the source when its reading marks,
 * the failure being the source's own, outside the sign-in exception and login mode: it records a recent failure and a failed result, or an ended result for a
 * play it ended mid-stream. A sign-in wall on a tracked source whose domain the classification marked needs-login is already tried last for that reason, which
 * clears at the login rather than in minutes, and a failure under login mode may be the login the source was showing, so neither counts. Any other failure of
 * a channel's tune before a play records an excused result alone, so the channel's health shows the tune failed on that source while no count of the source's
 * failures reads it, and a failover candidate's or a mid-stream ending's records nothing. A stream that ended met the failure as its ending, and a shutdown ends
 * every stream, so neither records anything. Each record stands under the binding the attempt tuned, the request's profile override in place.
 * @param options - The failure's options.
 * @param options.attempt - The attempt that failed, whose record tells a tune's attempt from a failover candidate's.
 * @param options.midStream - Whether the failure ended a play mid-stream rather than an attempt before its play.
 * @param options.owner - The stream's owner.
 * @param options.reading - The walk's reading of the failure.
 * @param options.source - The source the attempt tried.
 */
export function recordFailureAgainstSource({ attempt, midStream, owner, reading, source }: { readonly attempt: Pick<TuneAttempt, "record">; readonly midStream: boolean;
  readonly owner: SourceOwner; readonly reading: TuneFailureReading; readonly source: TuneSource; }): void {

  const { channelName, entry, profileOverride } = owner.options;

  if(!getStream(entry.id) || isGracefulShutdown()) {

    return;
  }

  const tune = { channel: tunedBinding(source.channel, profileOverride), domain: extractDomain(source.channel.url), source: source.key };

  if(reading.marks && !isLoginModeActive() && !((reading.reason === "signIn") && sourceNeedsLogin(source.key))) {

    recordSourceFailure({ channel: tune.channel, phrase: reading.phrase, sourceKey: source.key });
    markSourceFailed(channelName, tune, midStream ? "ended" : "failed");

    return;
  }

  if(!midStream && (attempt.record?.failover === false) && (reading.marks || reading.excused)) {

    markSourceFailed(channelName, tune, "excused");
  }
}

/**
 * The reading of a fixable ending of the source a stream plays, which the stream's owner records against that source: the source stopped playing of its own
 * accord, so the failure counts against it, named by the ending's phrase under the key of a failure the phrase table does not name. Nothing walks on a mid-stream
 * ending, so its kind is the one a counted failure reads.
 * @param phrase - The phrase the ending is named by.
 * @returns The reading.
 */
export function readEndingFailure(phrase: string): TuneFailureReading {

  return { excused: false, kind: "next", marks: true, phrase, reason: "unplayed" };
}

/**
 * Records a play against the source an attempt tuned, the one writer of a source's play, the attempt that played a tune's walk and the candidate a stream switches to
 * alike: a played result under the domain of the source's URL read for the attempt and the binding it played on, the request's profile override in place, so a play under
 * an override stands for the override alone, and the source's recent failure cleared under the same binding, because the play just proved that binding can play and a
 * failure stands only for the binding it failed on. The sign-in subject read for the attempt is verified unless the provider module of the service tag read for the
 * attempt defines validateTune and the tuned channel does not prove paid access (e.g., Sling Freestream), and for a source on a channel website only when the site's
 * own network answer during the tune confirmed its TV provider link. A play that verifies nothing still files its played result under the domain, writes no sign-in
 * state, and emits its event with no subject. An ad-hoc stream's attempt tunes no source and records nothing.
 * @param options - The play's options.
 * @param options.attempt - The attempt that played.
 * @param options.link - The latest reading of the site's own answers on its TV provider link that the attempt's tune read, read from the entry of the page the tune
 *   established, or null when that tune read none or no answer decided.
 * @param options.options - The stream's setup options, whose channel key and profile override the play is recorded under.
 */
export function recordSourcePlay({ attempt: { channel, tuned }, link, options: { channelName, profileOverride } }: { readonly attempt: TuneAttempt;
  readonly link: Nullable<LinkReading>; readonly options: CompleteStreamSetupOptions; }): void {

  if(!channel || !tuned) {

    return;
  }

  const binding = tunedBinding(channel, profileOverride);
  const provider = getProviderBySlug(tuned.serviceTag);

  // A channel website plays previews to a viewer who is not signed in, so its play proves no login by itself, and verifies its subject only when the site's own
  // answer during the tune confirmed its TV provider link.
  const verifies = tuned.channelWebsite ? (link?.verdict === "confirmed") : (!provider?.validateTune || provider.validateTune(channel.channelSelector ?? channelName));

  markSourcePlayed(channelName, { channel: binding, domain: tuned.domain, source: tuned.sourceKey }, verifies ? tuned.subject : null);
  clearSourceFailure({ channel: binding, sourceKey: tuned.sourceKey });
}

/**
 * Reads a "WIDTHxHEIGHT" resolution, the form a manifest's RESOLUTION attribute and formatResolution share, as a pixel size.
 * @param resolution - The resolution, or null when none was declared.
 * @returns The size, or null when the resolution is absent or not of that form.
 */
function readResolutionSize(resolution: Nullable<string>): Nullable<PixelSize> {

  const match = /^(\d+)x(\d+)$/.exec(resolution ?? "");

  return match ? { height: Number(match[2]), width: Number(match[1]) } : null;
}

/**
 * Records how a tune's establishment delivers the source that played, in the source's health under its domain read for the attempt and the binding it
 * played on, the request's profile override in place: the mode the stream settled in, and for a relay the size, frame rate and bandwidth its manifest declares,
 * read off the native identity the relay wrote. A capture records its mode alone, because its size is the source's learned size and its frame rate the one its
 * first minute measures. Only a tune's establishment records a delivery: a switch always captures, so it records none, and a relay that falls back to capture
 * mid-stream leaves the mode its establishment recorded. An ad-hoc stream's attempt tunes no source and records nothing.
 * @param options - The establishment's options.
 * @param options.attempt - The attempt that played.
 * @param options.identity - The identity the settled mode left on the stream's entry.
 * @param options.options - The stream's setup options, whose profile override the delivery is recorded under.
 */
export function recordEstablishedDelivery({ attempt: { channel, tuned }, identity, options: { profileOverride } }: { readonly attempt: TuneAttempt;
  readonly identity: StreamRegistryEntry["identity"]; readonly options: CompleteStreamSetupOptions; }): void {

  if(!channel || !tuned) {

    return;
  }

  recordSourceDelivery(tuned.sourceKey, { channel: tunedBinding(channel, profileOverride), domain: tuned.domain }, (identity.mode === "native") ?
    { bandwidth: identity.nativeBandwidth, frameRate: identity.nativeFrameRate, mode: "native", size: readResolutionSize(identity.nativeResolution) } :
    { mode: "capture" });
}

/**
 * Settles an attempt that did not play, the one failure path every walk's attempt takes: its failure is read through classifyTuneFailure, the attempt settled on
 * the stream's record, and the failure recorded against the source it tried as the counting rule reads it.
 * @param options - The settle's options.
 * @param options.attempt - The attempt that did not play.
 * @param options.failure - Its failure.
 * @param options.now - The time of day it settles at.
 * @param options.nowMonotonic - The walk clock's monotonic reading at the same instant, which its duration is measured to.
 * @param options.owner - The stream's owner.
 * @param options.source - The source the failure is recorded against: the source the attempt tried, or null for a failure that counts against no source, an
 *   ad-hoc stream's one attempt and a failover candidate whose capture ended before the stream could take it.
 * @returns The walk's reading of the failure.
 */
export function settleFailedAttempt({ attempt, failure, now, nowMonotonic, owner, source }: { readonly attempt: TuneAttempt; readonly failure: unknown;
  readonly now: number; readonly nowMonotonic: number; readonly owner: SourceOwner; readonly source: Nullable<TuneSource>; }): TuneFailureReading {

  const reading = classifyTuneFailure(failure);

  if(attempt.record) {

    settleAttemptRecord(attempt.record, { now, nowMonotonic, outcome: reading });
  }

  if(source) {

    recordFailureAgainstSource({ attempt, midStream: false, owner, reading, source });
  }

  return reading;
}
