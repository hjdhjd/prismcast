/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setupFailure.ts: The stream setup's typed failures and the reading of a failed tune.
 */

import { BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError } from "../../browser/chrome/browserSupervisor.ts";
import { CaptureDeadlineError, CaptureTurnTimeoutError } from "./captureLock.ts";
import type { Nullable, ResolvedChannel } from "../../types/index.ts";
import { formatError, isProtocolTimeoutError, isSessionClosedError, someInErrorChain } from "../../utils/index.ts";
import { getChannelServiceLabel, getSourceLabel, getSourceSignInSubject } from "../../config/services/services.ts";
import { CAPTURE_SOURCE_UNAVAILABLE_MESSAGE } from "../../types/index.ts";
import { CaptureLaunchError } from "../../browser/chrome/browserAdapter.ts";
import { ProfilePickerError } from "../../browser/page/profilePicker.ts";
import { StreamLimitError } from "../../browser/page/streamLimit.ts";
import { TuneFailureError } from "../../browser/playback/tuneFailure.ts";
import type { TuneFailureReason } from "../../browser/playback/tuneFailure.ts";
import { getSignInState } from "../../config/services/health/signInHealth.ts";

/**
 * Thrown by createPageWithCapture when the page was found closed at its capture turn more times than MAX_PAGE_CLOSED_RETRIES allows. The turn is granted before
 * any navigation, so every page that closed had loaded no site, and the failure is the browser's instability rather than anything about the tune's source.
 */
export class PageClosedRetriesExhaustedError extends Error {

  public constructor() {

    super("Chrome crashed too many times during capture initialization.");
    this.name = "PageClosedRetriesExhaustedError";
  }
}

/**
 * Thrown by createPageWithCapture when an establishment that navigated to a resolved direct watch URL failed on evidence against that URL - the coordinator's own
 * verdict, read from invalidateDirectUrl, never re-derived here. It says one thing to the caller: the hint has already been evicted, and a fresh attempt down the
 * guide path is worth making. setupStream is the one caller that acts on it; every other caller sees an ordinary establishment failure carrying the original
 * rejection as its cause.
 */
export class DirectUrlEstablishmentError extends Error {

  public constructor(cause: unknown) {

    // The underlying failure travels in the message as well as in cause, because the callers that do not act on the type - tab replacement above all - log the
    // message alone, and a wrapper that swallowed the reason would make this path harder to diagnose than an untyped throw.
    super("Direct watch URL establishment failed: " + formatError(cause) + ".", { cause });
    this.name = "DirectUrlEstablishmentError";
  }
}

/**
 * Error thrown when stream setup fails. Includes HTTP status code and user-friendly message for the response.
 */
export class StreamSetupError extends Error {

  public readonly statusCode: number;
  public readonly userMessage: string;

  constructor(message: string, statusCode: number, userMessage: string, options?: ErrorOptions) {

    super(message, options);

    this.name = "StreamSetupError";
    this.statusCode = statusCode;
    this.userMessage = userMessage;
  }
}

/**
 * Answers whether a setup failure is the browser refusing the tune: a StreamSetupError whose cause is one of the refusals setupStream's catch builds ahead of
 * its classifier - the browser unavailable while its governor cools or shutdown begins, a launch superseded by a readiness loss, or a browser marked unable to
 * start captures. Such a refusal is the browser's state and no evidence about the channel, which did nothing. The predicate reads the refusal classes this
 * module already imports, so a caller judging a failure needs none of them.
 * @param error - The setup failure.
 * @returns True when the failure is a browser refusal.
 */
export function isBrowserRefusal(error: unknown): boolean {

  if(!(error instanceof StreamSetupError)) {

    return false;
  }

  return [ BrowserCaptureImpairedError, BrowserSupersededError, BrowserUnavailableError ].some((refusal) => error.cause instanceof refusal);
}

// The failures a tune's phrase names: the reasons a tune's page shows, a refusal apart because it carries its own phrase, a service's stream limit, a profile
// selection screen, the local network being down, and the failures setupStream raises with no page to read.
type TuneFailurePhraseKey = Exclude<TuneFailureReason["kind"], "refused"> | "invalidUrl" | "limit" | "network" | "profilePicker" | "unplayed" | "verification";

/**
 * What a failed tune's phrase was read from: a failure the phrase table names, or "refused" for a refusal stated for the channel, whose phrase it carries: a
 * playback wall's own declared reason, or a TV provider's plan that does not include the channel.
 */
export type TuneFailureKey = TuneFailurePhraseKey | "refused";

/**
 * How a walk over a channel's sources reads one source's failed tune: whether the walk ends on it or tries the next source, whether it counts against the source
 * or is excused, the phrase that follows the source's label wherever the failure is named, and the failure the phrase was read from.
 */
export interface TuneFailureReading {

  // Whether the failure is the tune's but no fault of the source tried: the browser's, the capture system's or the local network's, which the next source would
  // meet as well, a service's stream limit, which says the service is busy, or a failed name lookup or a browser that stopped answering, which say nothing about
  // the source. The channel's health shows such a failure as a failed tune, and no count of the source's failures reads it.
  readonly excused: boolean;

  // "stop" ends the walk on this failure, and "next" tries the channel's next source.
  readonly kind: "next" | "stop";

  // Whether the failure counts against the source tried, the one rule every count of a source's failures reads: the failure is the source's own, so the walk
  // moves on from it. A failure the walk stops on, a stream limit, a failed name lookup and a browser that stopped answering count against no source.
  readonly marks: boolean;

  // The phrase that follows the source's label, as in "Hulu did not find the channel".
  readonly phrase: string;

  // The failure the phrase was read from, as in "notFound", which tells a sign-in wall from the rest whatever its phrase reads.
  readonly reason: TuneFailureKey;
}

// The phrase that follows a source's label for each failure a tune can name, and "did not start playing" for a failure none of them names. The stream's owner
// reads the limit's phrase here for a stream that moves off a source at a limit screen mid-stream, so a limit reads alike at a tune and mid-stream.
export const TUNE_FAILURE_PHRASES: Readonly<Record<TuneFailurePhraseKey, string>> = {

  consent: "showed a consent prompt",
  invalidUrl: "has an invalid URL",
  limit: "is at its stream limit",
  network: "could not load because the network is down",
  notFound: "did not find the channel",
  playerPage: "did not open its player page",
  profilePicker: "stayed on its profile selection screen",
  signIn: "needs login",
  unplayed: "did not start playing",
  verification: "failed tune verification"
};

/* The Chrome network errors that mean this machine's own network is down or changing. Every source would meet one while it stands, so a navigation that fails
 * with one ends the walk, as a browser refusal does, and counts against no source.
 */
const LOCAL_NETWORK_ERRORS = [ "net::ERR_INTERNET_DISCONNECTED", "net::ERR_NETWORK_CHANGED", "net::ERR_NETWORK_IO_SUSPENDED" ];

/* The Chrome network error that means a name lookup failed, which can fail for one service's site while the rest of the internet works, so the walk tries the
 * next source, and which says nothing about the source, so it counts against none. A host name that does not exist, net::ERR_NAME_NOT_RESOLVED, is the
 * source's own failure and counts against it.
 */
const NAME_LOOKUP_ERRORS = ["net::ERR_NAME_RESOLUTION_FAILED"];

/**
 * Names a failure the phrase table holds, with the key it was read from.
 * @param reason - The failure's key in the phrase table.
 * @returns The phrase and its key.
 */
function namedTuneFailure(reason: TuneFailurePhraseKey): Pick<TuneFailureReading, "phrase" | "reason"> {

  return { phrase: TUNE_FAILURE_PHRASES[reason], reason };
}

/**
 * Names a failed tune by the phrase that follows its source's label, with the failure the phrase was read from: what the source's page showed where the failure
 * carries it, a refusal by the phrase it carries, a playback wall's declared reason or the plan's refusal, and the tune check and an invalid URL by the status
 * setupStream raises each with, which carry no cause and which no other failure it raises answers with.
 * @param error - The setup failure.
 * @returns The phrase and its key.
 */
function tuneFailurePhrase(error: StreamSetupError): Pick<TuneFailureReading, "phrase" | "reason"> {

  const { cause } = error;

  if(cause instanceof TuneFailureError) {

    return (cause.reason.kind === "refused") ? { phrase: cause.reason.phrase, reason: "refused" } : namedTuneFailure(cause.reason.kind);
  }

  if(cause instanceof StreamLimitError) {

    return namedTuneFailure("limit");
  }

  if(cause instanceof ProfilePickerError) {

    return namedTuneFailure("profilePicker");
  }

  switch(error.statusCode) {

    case 400: {

      return namedTuneFailure("invalidUrl");
    }

    case 502: {

      return namedTuneFailure("verification");
    }

    default: {

      return namedTuneFailure("unplayed");
    }
  }
}

/**
 * Reads a failed tune as a walk over a channel's sources does, the one reading of a failure the walk takes. A failure that is the browser's, the capture
 * system's or the local network's, which the next source would meet as well, ends the walk: a failure setupStream did not shape, which stands as an unexpected
 * error, a browser refusal, a capture turn or capture deadline that lapsed, a launch gate that failed, a page found closed at every capture turn, a capture start
 * Chrome refused again, which no type carries and its text names, and a navigation that failed because this machine's network is down or changing, named as
 * such. Every other failure tries the next source.
 *
 * A failure counts against the source tried when it is the source's own, which is when the walk moves on from it rather than stopping: a failure the walk stops
 * on would meet the next source as well, and a service's stream limit says the service is busy rather than that the source failed, so each of those is excused,
 * a failed tune that counts against no source. A failed name lookup, and a browser that stopped answering, read as a protocol command Chrome never answered or
 * a target or session that closed anywhere in the failure's cause chain, try the next source as any other failure does and are excused as well, since neither
 * says anything about the source.
 *
 * A navigation's network error is read from the text of the establishment's failure, which setupStream's catch carries as the cause: Puppeteer rejects a
 * failed navigation with the error Chrome named followed by the address, and a route that restates the failure keeps that text in its own message.
 * @param error - The failure the tune raised.
 * @returns How the walk reads the failure.
 */
export function classifyTuneFailure(error: unknown): TuneFailureReading {

  if(!(error instanceof StreamSetupError)) {

    return { excused: true, kind: "stop", marks: false, ...namedTuneFailure("unplayed") };
  }

  const { cause } = error;
  const causeText = formatError(cause);
  const captureFailed = [ CaptureDeadlineError, CaptureLaunchError, CaptureTurnTimeoutError, PageClosedRetriesExhaustedError ].some((type) => cause instanceof type) ||
    causeText.includes(CAPTURE_SOURCE_UNAVAILABLE_MESSAGE);

  if(isBrowserRefusal(error) || captureFailed) {

    return { excused: true, kind: "stop", marks: false, ...tuneFailurePhrase(error) };
  }

  if(LOCAL_NETWORK_ERRORS.some((code) => causeText.includes(code))) {

    return { excused: true, kind: "stop", marks: false, ...namedTuneFailure("network") };
  }

  const unanswered = someInErrorChain(cause, (link) => isProtocolTimeoutError(link) || isSessionClosedError(link));

  if(unanswered || NAME_LOOKUP_ERRORS.some((code) => causeText.includes(code)) || (cause instanceof StreamLimitError)) {

    return { excused: true, kind: "next", marks: false, ...tuneFailurePhrase(error) };
  }

  return { excused: false, kind: "next", marks: true, ...tuneFailurePhrase(error) };
}

/**
 * The reading of a walk's own time limit, which cuts each attempt still tuning: the attempt did not start playing, as Active streams' failed row names it, and the
 * cut is the walk's rather than the source's, so it counts against no source. The walk ends at its limit whatever the reading's kind, so the kind is the one an
 * unplayed tune reads.
 */
export const TIME_LIMIT_READING: TuneFailureReading = { excused: true, kind: "next", marks: false, ...namedTuneFailure("unplayed") };

/**
 * Names the source a channel's tune tries, as every surface names it: the label its channel's list gives the source's key, as the Sources cell shows it, and the
 * channel's own label for a key the list does not hold, which its profile sets and the URL alone cannot name. setupStream's service name and the walk's fallback
 * line read this, so a source reads alike wherever a tune names it.
 * @param channel - The channel as the source resolves it.
 * @param sourceKey - The source's key, when the tune has one.
 * @returns The source's label.
 */
export function labelTuneSource(channel: Pick<ResolvedChannel, "profile" | "service" | "url">, sourceKey: string | undefined): string {

  return (sourceKey ? getSourceLabel(sourceKey) : null) ?? getChannelServiceLabel(channel);
}

/**
 * Prepends sign-in guidance to a user-facing failure message when the sign-in subject of the source the failing attempt tuned is currently marked needs-sign-in. A
 * confirmed login wall on the service is the most likely cause of a failed tune there, and the message gives the remedy, the login alert at the top of PrismCast's
 * web page first and the channel's login icon in the channel table beside it - the underlying error stays in the message so the original failure remains
 * identifiable. The subject is the attempt's own source's, the service the message names, so an attempt that falls back from a source marked needs-sign-in is
 * never told that another one needs it. Returns the message unchanged for ad-hoc URL streams, which tune no source, for sources whose subject cannot be
 * resolved, and for subjects not marked needs-sign-in.
 *
 * Exported for unit-test coverage of the guidance composition. Production callers reach this only through setupStream's failure paths, never directly.
 * @param userMessage - The user-facing failure message being composed.
 * @param sourceKey - The key of the source the failing attempt tuned, or null/undefined for ad-hoc URL streams.
 * @param serviceName - The service's display name, used to name who needs the sign-in.
 * @returns The user message, led by sign-in guidance when the source's sign-in subject is marked needs-sign-in.
 */
export function withSignInGuidance(userMessage: string, sourceKey: Nullable<string> | undefined, serviceName: string): string {

  if(!sourceKey) {

    return userMessage;
  }

  const subject = getSourceSignInSubject(sourceKey);

  if(!subject || (getSignInState(subject)?.status !== "needsLogin")) {

    return userMessage;
  }

  return serviceName + " needs login. Log in from the alert at the top of PrismCast's web page, or from this channel's login icon in the channel table. " +
    userMessage;
}
