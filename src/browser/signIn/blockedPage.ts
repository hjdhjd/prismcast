/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * blockedPage.ts: Blocked-page classification for empty channel discoveries in PrismCast.
 */

import type { AuthWallIndicators, Nullable, ServiceAsk } from "../../types/index.ts";
import { SIGN_IN_PAGE_RULE, askOf, readSignInPage } from "./signInState.ts";
import type { SignInMarkers, SignInWordKind } from "./signInState.ts";
import { consentOverlayPresent, isAnySelectorRendered } from "../page/consent.ts";
import { displayUrlOf, evaluateWithAbort, pollUntil, waitWithTimeout } from "../../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { getSiteAskPages } from "../../config/services/services.ts";

/* When a channel discovery walk answers short of the whole lineup, the page it walked is still open - and what is on that page is evidence. This module classifies that
 * still-open page as a provider authentication wall, a consent overlay, or unknown, so the discovery-outcome policy in lineup/outcome.ts can persist the needs-sign-in
 * domain state on positive evidence rather than guessing from redirects or URL shapes.
 *
 * The module follows the pure-decision-core / thin-impure-adapter split (the browserSupervisor / launchGovernor precedent): decideBlockedPage is a pure function
 * over collected signals, and classifyBlockedPage is the thin adapter that gathers those signals from the live page. The signal gathering itself composes
 * consentOverlayPresent and the shared shown-marker check isAnySelectorRendered, each from consent.ts, the check answering whether a provider's declared wall marker
 * is shown, with this module's own in-page collector, collectSignInContainers, which reports candidate sign-in containers. A page function imports nothing, so the
 * collector writes the check's shown test out as its own shown closure, and the row "writes out the same shown test the shown-marker check makes" in
 * blockedPage.test.ts holds its text equal to the check's.
 *
 * Decision order: (a) declared indicators - the pages that ask a person for something besides a login first, the sign-in wall's and the requested site's own,
 * read from the landed URL alone, then the login hosts and the marker selectors - (b) consent overlay, (c) the generic container-scoped sign-in shape, (d) a TV
 * provider link, (e) unknown. The link arm reads a channel website's sign-in, which is its link to a TV provider: a shown control signInState.ts's rule reads
 * as the link while no shown control reads as its unlink, gathered by one evaluate of that module's page function. One caller reaches it, a stream's
 * establishment tune of a source on a channel website whose sign-in subject is a site, which alone sets the option asking for it. A guide read, a walk's retry,
 * a session renewal, the login watch and every other tune classify with no link arm, so a sign-in record's needs-sign-in mark is raised where it would be
 * without the arm, and the arm's mark is always a site's.
 * An ask page classifies as the provider's wall carrying what the page asks for, so the needs-sign-in mark it raises says so. Consent is checked before the
 * generic shape because a CMP banner can mask a wall behind it - we cannot see through the mask, so consent is the more actionable signal. The discovery walk
 * runs its own consent-overlay poll (see consent.ts), which dismisses the banner proactively, so a consentOverlay classification here means that poll could not
 * clear it - the banner is the standing obstacle, and dismissing it manually is the actionable next step.
 *
 * classifyBlockedPage never throws: classification is best-effort advisory evidence, so any internal failure (the page closed or navigated mid-probe, an evaluate
 * error) degrades to the unknown classification rather than propagating into the discovery path.
 *
 * The module also watches a guide walk for the provider's login page while the walk runs (watchForLoginPage), so a read of a logged-out service stops soon after
 * its login page renders rather than waiting out the provider's guide wait. The watch reads the provider's declared marker selectors alone, because a declared
 * marker is an element only the provider's signed-out page shows. A declared host can show on a signed-in read passing through a redirect, and the generic shape
 * counts the shown PIN and profile screens a signed-in walk can meet, so a watch reading them could stop a read that would have found channels. They stay evidence
 * for the classification of a walk that comes back empty.
 */

// Ancestor depth bound for the container search in collectSignInContainers. Mirrors consent.ts's embed-gate ancestor bound - deep enough to find the form-like
// wrapper around an input on a real page, shallow enough that the search can never escalate to a page-level container. A TV Everywhere login in tvEverywhereLogin.ts
// bounds a TV provider tile's search for the other tiles of its picker by it as well.
export const CONTAINER_SEARCH_DEPTH = 6;

// Cap on the container text carried back across the evaluate boundary. Sign-in phrasing sits next to the inputs it describes, so a bounded snippet is enough; the
// cap keeps a pathological container from shipping an entire page of text into Node.
const CONTAINER_TEXT_LIMIT = 500;

// Source for the sign-in phrasing that qualifies a candidate container as an authentication wall. Kept narrow and account-flavored so newsletter, search, and other
// benign text-entry forms never match. The gerund arm ("entering your email") covers walls whose form copy phrases the instruction inside a terms-of-use sentence
// ("By entering your email and clicking Continue..."), the shape the Fox One wall uses. Held as a source string (rather than a RegExp) to match the consent.ts
// convention for patterns whose natural home is the page.evaluate boundary, although the decision core applies it Node-side.
const SIGN_IN_PHRASING_SOURCE = "\\b(sign[ -]?in|log[ -]?in|sign[ -]?on|enter(ing)? your e-?mail|create an? (free )?account)\\b";

// The compiled sign-in phrasing matcher used by the pure decision core.
const SIGN_IN_PHRASING_RE = new RegExp(SIGN_IN_PHRASING_SOURCE, "i");

// Upper bound in milliseconds on a blocked-page classification, and on each declared-marker read. classifyBlockedPage bounds its own signal gathering with this
// budget, so it is never-throwing AND never-hanging: a hung renderer cannot stall a caller's failure path, and no caller needs a timeout wrapper of its own. Four
// seconds accommodates the DOM probes on a responsive page while keeping the added window negligible inside the time budget of whatever reads the page.
const BLOCKED_PAGE_CLASSIFY_TIMEOUT = 4000;

// How often in milliseconds the login watch reads the page for a declared marker. Half a second finds a login page moments after it renders, and costs the walk
// beside it one cheap page read each time. A TV Everywhere login in tvEverywhereLogin.ts reads its page and that page's windows at the same cadence.
export const LOGIN_WATCH_INTERVAL_MS = 500;

// How long in milliseconds a declared marker has to stay rendered, on every read, before the login watch stops the walk. A login page keeps its form until someone
// signs in, so the hold costs a logged-out read a moment against the guide wait it ends, while a marker a signed-in page renders briefly as it boots, before it
// has read its session, is gone before the hold ends and stops nothing. A TV Everywhere login holds a TV provider's login host this long, on every read, before it reads
// the provider's login page there.
export const LOGIN_WATCH_HOLD_MS = 2000;

/**
 * The classification of a page whose discovery walk answered short of the whole lineup.
 *
 * - "authWall": the provider is presenting an authentication wall; evidence is a short human-readable summary naming the landed page's host and path, and the
 *   requested page's when the page landed on another host. ask names what a declared ask page requests of a person besides a login, and is absent for a login.
 *   providerLink is set by the TV provider link arm alone, so a mark the classification raises records that a channel website's link raised it.
 * - "consentOverlay": a consent or cookie prompt is present and may be masking the guide (or a wall behind it).
 * - "unknown": nothing recognizable - the shortfall is unexplained and no state should change on its account.
 */
export type BlockedPageClassification = { ask?: ServiceAsk; evidence: string; kind: "authWall"; providerLink?: true } | { kind: "consentOverlay" } |
  { kind: "unknown" };

/**
 * Options for classifyBlockedPage().
 */
export interface ClassifyBlockedPageOptions {

  // The clock every timer the classification arms runs on: the bound on the whole gathering and each page read's own bound.
  clock: Clock;

  // The wall of the sign-in the page belongs to, when its record declares one. Checked, with the requested site's own ask pages, ahead of the generic shape probe.
  indicators?: AuthWallIndicators;

  // Whether the classification reads the page for a TV provider link once nothing earlier has decided. A channel website's tune alone sets it: a stream's
  // establishment tune of a source on a channel website whose sign-in subject is a site.
  providerLinkWall?: boolean;

  // The URL the discovery originally requested. Compared against the landed URL to strengthen evidence - a URL change alone never classifies.
  requestedUrl: string;
}

/**
 * Options for watchForLoginPage().
 */
export interface WatchForLoginPageOptions {

  // The clock the watch's cadence, its hold and each read's bound run on.
  readonly clock: Clock;

  // The provider's declared indicators, of which the watch reads the marker selectors alone.
  readonly indicators: AuthWallIndicators;

  // The URL the walk requested, which the classification's evidence names when the page landed on another host.
  readonly requestedUrl: string;

  // Ends the watch, which then resolves with null.
  readonly signal: AbortSignal;
}

/**
 * A candidate sign-in container reported by the in-page collector: one record per shown password, email, or text input whose surrounding container could plausibly be a
 * sign-in form. The decision core applies the qualification rules; the collector only reports structure.
 */
export interface SignInContainerRecord {

  // Whether the container holds a password input a viewer sees.
  hasPasswordInput: boolean;

  // Whether the container holds a submit affordance (a button, a submit input, or a button-role element).
  hasSubmitAffordance: boolean;

  // Whether the seeding input is an email or text entry field.
  hasTextEntry: boolean;

  // The container's own text, whitespace-normalized and capped at CONTAINER_TEXT_LIMIT characters.
  text: string;
}

/**
 * The signals decideBlockedPage decides over, gathered from the live page by classifyBlockedPage. Exposed so the decision core can be exercised directly against
 * fixture-derived signals.
 */
export interface BlockedPageSignals {

  // Whether a known CMP banner or embedded-player consent gate is present (consent.ts's consentOverlayPresent).
  readonly consentOverlayPresent: boolean;

  // The candidate sign-in containers collected from the page.
  readonly containers: readonly SignInContainerRecord[];

  // What the provider-declared ask page the landed URL matched asks for, or null when it matched none.
  readonly indicatorAsk: Nullable<ServiceAsk>;

  // Whether the landed URL's hostname matched a provider-declared auth wall host pattern.
  readonly indicatorHostMatched: boolean;

  // Whether a provider-declared auth wall DOM selector matched an element the page renders.
  readonly indicatorSelectorMatched: boolean;

  // The URL the page actually landed on.
  readonly landedUrl: string;

  // Whether the page shows a control carrying a TV provider link's words while no control it shows carries the link's unlink words, gathered only when the
  // caller asks for the link and nothing earlier decided, and false otherwise.
  readonly providerLinkShown: boolean;

  // The URL the discovery originally requested.
  readonly requestedUrl: string;
}

/**
 * In-page collector for candidate sign-in containers. For every password, email, or text input the page shows, it resolves the input's candidate container - the
 * enclosing form when one exists, otherwise the nearest ancestor within a bounded depth that carries a submit affordance - and reports the container's structure.
 * The body and document element are never candidates, which (together with the depth bound) is what makes the shape rule container-scoped: a newsletter form in the
 * footer and a "Sign In" link in the nav can never merge into one record.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global. Exported so unit tests can run it against a synthetic DOM.
 * @param args - The depth bound for the ancestor search and the text cap per record.
 * @returns One record per qualifying input's container. Containers are reported per seeding input, without deduplication - the decision core only asks whether any
 * record qualifies.
 */
export function collectSignInContainers(args: { maxDepth: number; textLimit: number }): SignInContainerRecord[] {

  // Whether a viewer sees an element: a box of its own and checkVisibility's pass, the test isAnySelectorRendered makes of a marker. A page function imports nothing, so
  // each writes the test out, and a row in blockedPage.test.ts holds their texts equal.
  const shown = (element: Element): boolean => {

    const box = element.getBoundingClientRect();

    return (box.width > 0) && (box.height > 0) && element.checkVisibility({ opacityProperty: true, visibilityProperty: true });
  };

  const records: SignInContainerRecord[] = [];

  for(const input of Array.from(document.querySelectorAll("input"))) {

    // Only password, email, and text inputs can seed a sign-in shape. A type-less input defaults to text per the HTML spec.
    const type = (input.getAttribute("type") ?? "text").toLowerCase();

    if(![ "email", "password", "text" ].includes(type)) {

      continue;
    }

    // Only an input a viewer sees can seed one. A signed-in page keeps inputs it does not show, such as a purchase PIN form and a consent tool's search box, and an
    // autofill honeypot is another, so none of them is a wall.
    if(!shown(input)) {

      continue;
    }

    // Resolve the candidate container: the enclosing form wins; otherwise walk up a bounded number of ancestors looking for one that carries a submit affordance.
    let container: Element | null = input.closest("form");

    if(!container) {

      let node: Element | null = input.parentElement;

      for(let depth = 0; node && (depth < args.maxDepth); depth++) {

        if((node === document.body) || (node === document.documentElement)) {

          break;
        }

        if(node.querySelector("button, input[type=\"submit\"], [role=\"button\"]") !== null) {

          container = node;

          break;
        }

        node = node.parentElement;
      }
    }

    if(!container || (container === document.body) || (container === document.documentElement)) {

      continue;
    }

    /* Compose the container's text from its descendant text nodes joined with single spaces. Raw textContent concatenates adjacent elements without separators (a
     * heading followed by a button reads "Enter Your EmailContinue"), which would defeat the decision core's word-boundary phrasing match. The numeric whatToShow
     * value is NodeFilter.SHOW_TEXT, named locally so the collector stays self-contained across the evaluate boundary without relying on the NodeFilter global.
     */
    const SHOW_TEXT = 4;
    const parts: string[] = [];
    const walker = document.createTreeWalker(container, SHOW_TEXT);

    while(walker.nextNode()) {

      parts.push(walker.currentNode.textContent ?? "");
    }

    const text = parts.join(" ").replace(/\s+/g, " ").trim().slice(0, args.textLimit);

    records.push({

      hasPasswordInput: Array.from(container.querySelectorAll("input[type=\"password\"]")).some(shown),
      hasSubmitAffordance: container.querySelector("button, input[type=\"submit\"], [role=\"button\"]") !== null,
      hasTextEntry: (type === "email") || (type === "text"),
      text
    });
  }

  return records;
}

/**
 * Extracts the hostname from a URL, or null when the URL does not parse. Pure helper for the host-indicator match and the evidence composition.
 */
function hostnameOf(url: string): Nullable<string> {

  try {

    return new URL(url).hostname;
  } catch {

    return null;
  }
}

/**
 * Reads where a page landed as its host and path, the form a classification's evidence names it in, for a line reporting a page the classifier could not explain.
 * Puppeteer's url() asserts the page's main frame, which a closed page may have lost, so a page that cannot say where it is answers "an unknown address" rather than
 * throwing into the line that names it.
 * @param page - The page to read.
 * @returns The landed page's host and path, or "an unknown address".
 */
export function landedPageOf(page: Page): string {

  try {

    return displayUrlOf(page.url());
  } catch {

    return "an unknown address";
  }
}

/**
 * Matches a hostname against a provider-declared host pattern using cookie-domain semantics: an exact match, or any subdomain of the pattern. The classification's
 * login host indicator and a TV Everywhere login's read of a TV provider's login host each match through it.
 */
export const hostMatchesPattern = (hostname: string, pattern: string): boolean => (hostname === pattern) || hostname.endsWith("." + pattern);

/**
 * The generic shape rule, container-scoped: a password input qualifies its container outright, and an email or text entry qualifies only alongside a submit
 * affordance and sign-in phrasing in that container's own text. The decision core and the gathering share it, so the link read runs only where no container
 * qualified.
 */
const isQualifyingContainer = (container: SignInContainerRecord): boolean => container.hasPasswordInput ||
  (container.hasTextEntry && container.hasSubmitAffordance && SIGN_IN_PHRASING_RE.test(container.text));

/**
 * The pure decision core: classifies a blocked page from its collected signals. Decision order is (a) provider indicators, an ask page ahead of the login host and
 * the marker, (b) consent overlay, (c) the generic container-scoped sign-in shape, (d) a TV provider link, (e) unknown - see the module comment for the
 * (b)-before-(c) rationale and the one caller whose signals can carry the link. The landed-URL-differs signal strengthens authWall evidence but never suffices
 * alone: with no indicator, no consent overlay, no qualifying container and no link, a redirect classifies as unknown. Whichever arm reports a login page, its
 * evidence names the requested page whenever the page landed on another host.
 * @param signals - The collected page signals.
 * @returns The classification.
 */
export function decideBlockedPage(signals: BlockedPageSignals): BlockedPageClassification {

  // A login page reached by a redirect names the page that was asked for, so a log line a user shares says where the read went as well as where it landed. Every
  // arm that reports a login page carries the same note, so it is built once.
  const landedHost = hostnameOf(signals.landedUrl);
  const requestedHost = hostnameOf(signals.requestedUrl);
  const redirectNote = (landedHost !== null) && (requestedHost !== null) && (landedHost !== requestedHost) ?
    " instead of the requested " + displayUrlOf(signals.requestedUrl) : "";

  // (a) Provider-declared indicators are authoritative: the provider named its own wall, so no shape inference is needed. A page asking a person for something
  // besides a login answers first, and only its answer carries an ask, so a login's classification holds no ask key at all.
  if(signals.indicatorAsk !== null) {

    const evidence = "the landed URL matches a provider page that needs a person at " + displayUrlOf(signals.landedUrl) + redirectNote;

    return { ask: signals.indicatorAsk, evidence, kind: "authWall" };
  }

  if(signals.indicatorHostMatched || signals.indicatorSelectorMatched) {

    const detail = signals.indicatorHostMatched ? "the landed URL matches the provider's login page host" : "a provider login page selector matched";

    return { evidence: detail + " at " + displayUrlOf(signals.landedUrl) + redirectNote, kind: "authWall" };
  }

  // (b) A consent overlay is present. It may be masking a wall behind it, but we cannot see through the mask - report the actionable signal we can see.
  if(signals.consentOverlayPresent) {

    return { kind: "consentOverlay" };
  }

  // (c) The generic shape rule, container-scoped.
  if(signals.containers.some(isQualifyingContainer)) {

    return { evidence: "a login form is present at " + displayUrlOf(signals.landedUrl) + redirectNote, kind: "authWall" };
  }

  // (d) A channel website's TV provider link, read only for the caller that asks for it and only where nothing above explained the page. The site's sign-in is
  // its link, so the page is the site's wall, and the classification carries the link's kind for the mark it raises.
  if(signals.providerLinkShown) {

    return { evidence: "a TV provider link is showing at " + displayUrlOf(signals.landedUrl) + redirectNote, kind: "authWall", providerLink: true };
  }

  // (e) Nothing recognizable - including the URL-change-only case, which never suffices on its own.
  return { kind: "unknown" };
}

/**
 * Reads whether the page shows any of a provider's declared marker selectors, in one evaluate of the shared shown-marker check bounded by
 * BLOCKED_PAGE_CLASSIFY_TIMEOUT. A marker counts only when the page shows it: a page can carry a marker it does not show, such as a sign-in button a signed-in
 * page keeps hidden, and counting mere presence would read that signed-in page as a wall. This is the one marker read the classification, the login watch and
 * a failed tune's playback-wall read in blockedTune.ts share, exported for that read, and a provider declaring no selectors costs it no page read.
 * @param page - The page to read.
 * @param selectors - The provider's declared marker selectors.
 * @param clock - The clock the read's bound arms on.
 * @returns True when the page shows a declared marker.
 * @throws Whatever the evaluate rejects with, a lapse of its bound included.
 */
export async function isDeclaredMarkerRendered(page: Page, selectors: readonly string[], clock: Clock): Promise<boolean> {

  return (selectors.length > 0) && await evaluateWithAbort(page, isAnySelectorRendered, [selectors], { clock, timeoutMs: BLOCKED_PAGE_CLASSIFY_TIMEOUT });
}

// The markers the link read looks for: none, since a declared marker is the account side's evidence and a channel website's sign-in is its link.
const NO_MARKERS: SignInMarkers = { signedIn: [], signedOut: [] };

/**
 * Reads whether a page shows a TV provider link with no unlink beside it, in one evaluate of the sign-in reading's page function with its rule and no declared
 * markers, inside the classification's bound: a shown control carrying the link's words counts only while no shown control carries the unlink's.
 * @param page - The page to read.
 * @param clock - The clock the read's bound arms on.
 * @returns True when the page shows the link and no unlink.
 * @throws Whatever the evaluate rejects with, a lapse of its bound included.
 */
async function readsProviderLink(page: Page, clock: Clock): Promise<boolean> {

  const { controls } = await evaluateWithAbort(page, readSignInPage, [ SIGN_IN_PAGE_RULE, NO_MARKERS ], { clock });
  const carries = (kind: SignInWordKind): boolean => controls.some((kinds) => kinds.includes(kind));

  return carries("providerOut") && !carries("providerIn");
}

/**
 * Classifies a still-open page whose discovery walk answered short of the whole lineup. Gathers signals lazily in decision order - each probe is skipped once an
 * earlier signal already decides the outcome - and hands them to the pure decision core. The gathering is bounded by BLOCKED_PAGE_CLASSIFY_TIMEOUT internally,
 * so the classifier is both never-throwing AND never-hanging: every caller gets an advisory result within the budget with no wrapper of its own.
 * @param page - The still-open discovery page.
 * @param options - The clock, the sign-in's optional wall, whether the page is read for a TV provider link, and the originally requested URL, whose site's own
 *   ask pages are read beside the wall's.
 * @returns The page's classification.
 */
export async function classifyBlockedPage(page: Page, options: ClassifyBlockedPageOptions): Promise<BlockedPageClassification> {

  /* The signal gathering, in its own never-throwing chain: any internal failure (the page closed or navigated mid-probe, an evaluate error) degrades to the unknown
   * classification. Because this chain never rejects, a probe that outruns the budget below and settles late - against a page that has since closed - resolves
   * harmlessly to unknown rather than surfacing an unhandled rejection after the race has already been decided by the timeout.
   */
  const gather = async (): Promise<BlockedPageClassification> => {

    try {

      const landedUrl = page.url();

      // An ask page, the wall's or one the requested site's own row declares, is read from the landed URL alone, ahead of every other signal, and its match is an
      // indicator match: it skips the host test and the marker read as a host match does, and the consent and container reads as any indicator match does.
      const indicatorAsk = askOf(landedUrl, [ ...(options.indicators?.askPages ?? []), ...getSiteAskPages(options.requestedUrl) ]);
      const landedHost = hostnameOf(landedUrl);
      const indicatorHostMatched = (indicatorAsk === null) && (landedHost !== null) &&
        (options.indicators?.hosts ?? []).some((pattern) => hostMatchesPattern(landedHost, pattern));

      // The marker read runs only when neither an ask page nor the host indicator has already decided.
      const indicatorSelectorMatched = (indicatorAsk === null) && !indicatorHostMatched &&
        await isDeclaredMarkerRendered(page, options.indicators?.selectors ?? [], options.clock);
      const indicatorMatched = (indicatorAsk !== null) || indicatorHostMatched || indicatorSelectorMatched;
      const consentPresent = indicatorMatched ? false : await consentOverlayPresent(page, options.clock);
      const containers = (indicatorMatched || consentPresent) ? [] :
        await evaluateWithAbort(page, collectSignInContainers, [{ maxDepth: CONTAINER_SEARCH_DEPTH, textLimit: CONTAINER_TEXT_LIMIT }], { clock: options.clock });

      // The link read runs only for a caller that asks for it, and only when no indicator, consent overlay or qualifying container has decided, so every other
      // classification makes the page reads it made with no link arm.
      const linkRead = (options.providerLinkWall === true) && !indicatorMatched && !consentPresent && !containers.some(isQualifyingContainer);
      const providerLinkShown = linkRead && await readsProviderLink(page, options.clock);

      return decideBlockedPage({ consentOverlayPresent: consentPresent, containers, indicatorAsk, indicatorHostMatched, indicatorSelectorMatched, landedUrl,
        providerLinkShown, requestedUrl: options.requestedUrl });
    } catch {

      // The page closed or navigated mid-probe, or an evaluate failed. Classification is advisory evidence - an unreadable page is simply unknown.
      return { kind: "unknown" };
    }
  };

  // Bound the gathering so a hung renderer cannot stall the caller: on a lapse the rejection lands here and becomes unknown, the same outcome a slow-but-empty
  // page would produce.
  try {

    return await waitWithTimeout(gather(), BLOCKED_PAGE_CLASSIFY_TIMEOUT, { clock: options.clock });
  } catch {

    return { kind: "unknown" };
  }
}

/**
 * Watches the page a guide walk runs on for the provider's login page: a declared marker selector the page shows on every read across LOGIN_WATCH_HOLD_MS. Each
 * read is one declared-marker read, a read that fails counts as no marker, and a read finding none restarts the hold. A declared host is never read here, because
 * a signed-in read can pass through the provider's sign-in host on a redirect. The watch has no ceiling of its own: the walk it runs beside ends it, through the
 * signal.
 *
 * The watch reads the page while the discovery overlay poll still acts on it, and that is safe: the poll clicks a consent banner's reject or a site's dismiss
 * control, which can only take a marker off the page and never draws one, so a click restarts the hold. The worst a click can cost is a missed stop, never a
 * false one.
 * @param page - The page the walk runs on.
 * @param options - The clock, the provider's indicators, the requested URL and the signal. See WatchForLoginPageOptions.
 * @returns The authWall classification decideBlockedPage gives a selector match once a marker has held, or null when the signal ended the watch first.
 */
export async function watchForLoginPage(page: Page, options: WatchForLoginPageOptions): Promise<Nullable<BlockedPageClassification>> {

  const { clock, indicators, requestedUrl, signal } = options;
  const selectors = indicators.selectors ?? [];

  // When the current run of reads first found a marker shown, as the clock's monotonic reading, or null while the last read found none.
  let heldSince: Nullable<number> = null;

  const read = async (): Promise<boolean> => {

    // A read that fails, as one on a page navigating mid-read does, says nothing about a login page, so it counts as no marker.
    const rendered = await isDeclaredMarkerRendered(page, selectors, clock).catch((): boolean => false);

    if(!rendered) {

      heldSince = null;

      return false;
    }

    heldSince ??= clock.monotonic();

    return (clock.monotonic() - heldSince) >= LOGIN_WATCH_HOLD_MS;
  };

  const watch = await pollUntil({ cadenceMs: LOGIN_WATCH_INTERVAL_MS, ceilingMs: Number.POSITIVE_INFINITY, clock, read, signal,
    until: (held: boolean): boolean => held });

  if(watch.status !== "satisfied") {

    return null;
  }

  return decideBlockedPage({ consentOverlayPresent: false, containers: [], indicatorAsk: null, indicatorHostMatched: false, indicatorSelectorMatched: true,
    landedUrl: page.url(), providerLinkShown: false, requestedUrl });
}
