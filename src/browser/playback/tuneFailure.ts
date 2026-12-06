/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuneFailure.ts: The typed failure a tune answers when its page shows why the tune failed.
 */

/**
 * Why a tune failed, as its page showed it: a consent prompt blocking the player ("consent"), a channel selection that did not reach the channel ("notFound"), a
 * ready video standing off the provider's player page ("playerPage"), a refusal stated for the channel ("refused"), or a sign-in wall ("signIn"). A refusal is a
 * playback wall the provider declares or a TV provider's plan that does not include the channel, and carries the phrase that follows the service's name: the
 * wall's own reason, or the plan's refusal.
 */
export type TuneFailureReason = { readonly kind: "consent" | "notFound" | "playerPage" | "signIn" } | { readonly kind: "refused"; readonly phrase: string };

/**
 * Raised by a tune whose page explains its failure. The message is the sentence the tune answers its client and its log with, and the reason is what a caller
 * judging the failure reads, so no caller reads the message's words to learn why the tune failed.
 */
export class TuneFailureError extends Error {

  public readonly reason: TuneFailureReason;

  public constructor(reason: TuneFailureReason, message: string, options?: ErrorOptions) {

    super(message, options);
    this.name = "TuneFailureError";
    this.reason = reason;
  }
}
