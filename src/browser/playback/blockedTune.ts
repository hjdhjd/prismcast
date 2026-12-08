/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * blockedTune.ts: The blocked-tune diagnosis, which reads a failed tune's still-open page for why it failed.
 */

import { LOG, extractDomain } from "../../utils/index.ts";
import type { Nullable, PlaybackWall } from "../../types/index.ts";
import { StreamLimitError, streamLimitShows } from "../page/streamLimit.ts";
import { readTuneLink, readTuneRefusal } from "../signIn/linkReading.ts";
import type { Page } from "puppeteer-core";
import { TuneFailureError } from "./tuneFailure.ts";
import type { VideoTuneDeps } from "./playback.ts";
import { getServiceDisplayName } from "../../config/services/services.ts";
import { isDeclaredMarkerRendered } from "../signIn/blockedPage.ts";
import { recordSignInVerdict } from "../signIn/signInState.ts";

// The phrase that follows a service's name when the TV provider's plan refuses the tuned channel: the service is linked, and the TV provider's plan does not
// include the channel. A channel website states it in its TV provider's own denial, and a provider's guide by listing the channel as outside the plan.
const PLAN_REFUSAL_PHRASE = "is linked, but your TV provider's plan doesn't include this channel";

/**
 * Answers a refusal stated for a tune's channel, a playback wall's or the TV provider plan's: one warning, and the error that carries the phrase, each naming the
 * service the phrase follows.
 * @param name - The service's name, as the phrase follows it.
 * @param phrase - The phrase that states the refusal.
 * @returns The refused tune's error.
 */
function refuseTune(name: string, phrase: string): TuneFailureError {

  LOG.warn("The tune failed because %s %s.", name, phrase);

  return new TuneFailureError({ kind: "refused", phrase }, "Tune failed: " + name + " " + phrase + ".");
}

/**
 * Answers the TV provider plan's refusal of a tune's channel: one warning, and the error that carries the plan's phrase, each naming the service the phrase
 * follows.
 * @param name - The service's name, as the phrase follows it.
 * @returns The refused tune's error.
 */
export function refusePlan(name: string): TuneFailureError {

  return refuseTune(name, PLAN_REFUSAL_PHRASE);
}

/**
 * Classifies the still-open page of a failed tune, which holds the evidence of why the tune failed, into the error that should replace the failure. A confirmed
 * authentication wall on an address PrismCast knows - a provider's, or a site no provider owns whose domain a domain configuration carries, such as a channel website -
 * marks the address's sign-in subject needs-sign-in and answers an actionable error naming the provider or the site, which the login alert then lists; a wall on an
 * ad-hoc or unknown domain answers its error naming the domain and marks nothing, since no login alert row or login icon would read the mark and nothing would clear it;
 * a consent overlay answers the standing detect-and-guide text; anything unrecognized - including a classification that outruns its own time budget - answers null, which
 * leaves the failure as it stands. The classification is apart from the throw because a first tune's lapsed wait reads it before deciding whether an unrecognized page
 * earns a reload.
 *
 * A playback wall the provider declares is read first, ahead of the blocked-page classification. The wall is the provider's own statement of why a signed-in
 * viewer's channel does not play, so a shown wall answers its reason and marks nothing, while the rest of such a page can carry what the classifier reads as a
 * sign-in form, as a shown PIN prompt is. A wall shows only once a tune has switched to its channel, so it is read here rather than by the
 * classifier, which the discovery walks and the session renewal read as well.
 *
 * A channel website's TV provider refusing the tuned channel is read next, as a playback wall is, ahead of the link read and the classification: the site's own
 * answer says it is linked and that its TV provider's plan does not include the channel, so the answer is the plan's refusal, which marks nothing, records no
 * verdict and writes no link entry, and the link control such a page can still show is never read as the site needing its link. It is read only where the tune
 * reads the site's link, on a page still open, from the latest authorize answer that arrived after the instant the tune hands, the end of its channel
 * selection, since an answer before then authorizes whatever channel the page played first. Only the TV provider's own denial counts, since no other refusal
 * says the plan is why.
 *
 * Each answer is a TuneFailureError whose reason names what the page showed, so a caller judging the failure reads the reason and the message stays the sentence
 * the client and the log read.
 *
 * A stream limit screen the provider declares is read ahead of everything else and answers a StreamLimitError, marking nothing and warning nothing: the screen
 * says the account plays as many streams as the service allows, which no sign-in or wall describes, and the setup that reads the error writes the one line the
 * failure takes.
 *
 * A failed tune of a channel website's site source asks the classification to read the page for the site's TV provider link, and a link wall it finds marks the
 * site carrying the link's kind, which the classification hands on beside the ask. A tune whose own network reading of the site's answers confirmed the link
 * asks for no link read, and a link wall the page read finds after the reading came to confirm the link answers nothing, since the site has said it is linked
 * whatever its page still shows. The link is read only where the requested address resolves to a site, so no sign-in record is marked carrying its kind.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its sign-in subject selects the provider and receives any needs-sign-in mark, the URL itself selects a
 *   site's domain configuration and names the site, and its registrable domain names a site PrismCast does not know.
 * @param providerLinkWall - Whether the classification reads the page for a TV provider link, true for a stream's establishment tune of a source on a channel
 *   website whose sign-in subject is a site and false for every other tune.
 * @param deps - The injected tune collaborators that resolve the sign-in subject, the provider and the domain configuration and classify the blocked page.
 * @param refusalAfter - The tune clock's monotonic reading after which an authorize answer can carry the plan's refusal: its reading as the tune's channel
 *   selection reached the channel; absent for a tune that ran no selection, whose watch has read every answer since before its navigation; and null where no refusal is
 *   read, as for the failure of a selection itself, which comes before any selection ended.
 * @returns The actionable error for a stream limit screen, a playback wall, the plan's refusal of a channel, a sign-in wall or a consent overlay, or null for an
 *   unrecognized page and for a link wall on a site whose own answer confirmed its link.
 */
export async function classifyBlockedTune(page: Page, requestedUrl: string, providerLinkWall: boolean,
  deps: VideoTuneDeps, refusalAfter?: Nullable<number>): Promise<Nullable<StreamLimitError | TuneFailureError>> {

  const domain = extractDomain(requestedUrl);

  /* The URL's sign-in subject is resolved once, and the provider is the one whose module names the subject's record, when one is registered, so the limit
   * screen and the walls read, the name logged and the mark filed all agree. The wall the provider's sign-in record declares (when defined) sharpens the
   * classification, and a provider match, or else a site's domain configuration, authorizes the needs-sign-in mark below.
   */
  const subject = deps.resolveSignInSubject(requestedUrl);
  const provider = (subject.kind === "signIn") ? deps.getProviderForSignIn(subject.id) : undefined;
  const limitScreen = provider?.streamLimit?.screenText;

  if(provider && (limitScreen !== undefined) && (await streamLimitShows(page, limitScreen, deps.clock))) {

    return new StreamLimitError(provider.label);
  }

  /* The provider's playback walls, read in declared order with one declared-marker read each, the first wall shown answering. A read that fails ends the wall
   * reads, since a page that could not answer one read is no likelier to answer the next, and the classification goes on as it would have, so a hung renderer
   * costs the wall reads one bound however many walls the provider declares.
   */
  const readWalls = async (): Promise<Nullable<PlaybackWall>> => {

    for(const wall of provider?.playbackWalls ?? []) {

      // eslint-disable-next-line no-await-in-loop
      if(await isDeclaredMarkerRendered(page, [wall.selector], deps.clock)) {

        return wall;
      }
    }

    return null;
  };

  const wall = await readWalls().catch((): null => null);

  if(wall && provider) {

    return refuseTune(provider.label, wall.reason);
  }

  // The plan's refusal answers only on a page still open, because a tune whose page closed under it failed for that close, whatever the site answered before it.
  if(providerLinkWall && (subject.kind === "site") && (refusalAfter !== null) && readTuneRefusal(page, refusalAfter) && !page.isClosed()) {

    return refusePlan(getServiceDisplayName(requestedUrl));
  }

  /* A linked page can keep its TV provider link control in view, so a tune whose own network reading of the site's answers confirmed the link reads the page for
   * no link wall. The reading is read twice, each time as it stands at that moment, since the classification runs inside the playback initialization while the
   * tune's watch still reads: here, so a confirmed tune reads no link at all, and again once the page read has found a link wall, because the classifier's
   * reads can take its whole bound and a confirming answer whose body the watch finishes reading meanwhile is one the first read could not see. The link is
   * read only where the address the tune requested resolves to a site, the one subject a mark carrying the link's kind belongs to. classifyBlockedPage is
   * never-throwing and self-bounded, so the call needs no timeout wrapper and no fallback catch: a timed-out or unreadable page classifies unknown internally,
   * and the original failure stands.
   */
  const linkWall = providerLinkWall && (subject.kind === "site") && (readTuneLink(page)?.verdict !== "confirmed");
  const classification = await deps.classifyBlockedPage(page, { clock: deps.clock, indicators: provider?.signIn.wall, providerLinkWall: linkWall, requestedUrl });

  switch(classification.kind) {

    case "authWall": {

      // A link wall on a site whose own answer has confirmed the link since the first read answers nothing, on a domain PrismCast knows and on one it does not
      // alike, so the original failure stands with no mark, no warning and no needs-login error.
      if(classification.providerLink && (readTuneLink(page)?.verdict === "confirmed")) {

        return null;
      }

      /* A wall on a domain PrismCast knows is marked before the error is answered, so the stream setup layer reads the needs-sign-in state while composing the
       * client-visible message for this very failure. A provider is named by its sign-in record's name; a site no provider owns, whose domain a domain
       * configuration carries, by the name the service list gives it, and the login alert lists that site by the mark.
       */
      const known = provider?.signIn.name ?? ((deps.getDomainConfig(requestedUrl) === undefined) ? null : getServiceDisplayName(requestedUrl));

      if(known !== null) {

        recordSignInVerdict(subject, { ask: classification.ask, providerLink: classification.providerLink, verdict: "loggedOut" });

        LOG.warn("The tune failed because %s needs you to log in (%s). Log in from the alert at the top of PrismCast's web page, or from this channel's login " +
          "icon in the channel table.", known, classification.evidence);

        return new TuneFailureError({ kind: "signIn" }, "Tune failed: " + known + " needs you to log in (" + classification.evidence + "). Log in from " +
          "the alert at the top of PrismCast's web page, or from this channel's login icon in the channel table.");
      }

      return new TuneFailureError({ kind: "signIn" }, "Tune failed: " + domain + " needs you to log in (" + classification.evidence + ").");
    }

    case "consentOverlay": {

      // A consent or cookie prompt is blocking the page. Surface actionable guidance in place of the cryptic underlying failure - the viewer dismisses it once in
      // setup or login mode and the choice persists.
      return new TuneFailureError({ kind: "consent" }, "This site is displaying a consent or cookie prompt that is blocking playback. Open it once in setup or " +
        "login mode and dismiss the prompt - your choice is remembered.");
    }

    default: {

      // Nothing recognizable on the page - the original failure stands, the most truthful report we have.
      return null;
    }
  }
}

/**
 * Diagnoses a failed tune by classifying the still-open page: the actionable error classifyBlockedTune answers for a stream limit screen, a playback wall, the
 * plan's refusal of a channel, a sign-in wall or a consent overlay replaces the failure, and an unrecognized page rethrows the original failure unchanged.
 * @param page - The Puppeteer page object, still open at the point of failure.
 * @param requestedUrl - The URL this tune navigated to; its registrable domain selects the provider and receives any needs-sign-in mark.
 * @param providerLinkWall - Whether the classification reads the page for a TV provider link, as classifyBlockedTune takes it.
 * @param originalError - The failure that triggered the diagnosis, rethrown as-is when the page classifies as unknown.
 * @param deps - The injected tune collaborators used to resolve the provider and classify the blocked page.
 * @param refusalAfter - The instant after which an authorize answer can carry the plan's refusal, as classifyBlockedTune takes it.
 * @returns Never resolves - every classification outcome throws.
 */
export async function diagnoseBlockedTune(page: Page, requestedUrl: string, providerLinkWall: boolean, originalError: unknown, deps: VideoTuneDeps,
  refusalAfter: Nullable<number> | undefined): Promise<never> {

  throw (await classifyBlockedTune(page, requestedUrl, providerLinkWall, deps, refusalAfter)) ?? originalError;
}
