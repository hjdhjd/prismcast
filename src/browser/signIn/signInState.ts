/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signInState.ts: Sign-in state reading for PrismCast, and the one writer every source's verdict goes through.
 */

import type { AskPage, LoginVerdict, Nullable, ProfilePicker, ServiceAsk, SignIn, SignInReading, SignInSubject } from "../../types/index.ts";
import { LOG, assertNever, displayUrlOf, evaluateWithAbort, extractDomain, formatProseDuration, pollUntil } from "../../utils/index.ts";
import { markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { underAny } from "../page/profilePicker.ts";

/* Reading a sign-in's state is one job with several sources, the ones LoginVerdict names, each reading a page at a moment of its own. Every source hands what it
 * read to recordSignInVerdict, the one writer that marks a sign-in's entry in the health store from a verdict, so what a verdict writes is decided in one place and
 * no source marks the entry around it. A confirmed verdict marks the entry verified, a logged-out one marks it needing login with the ask of the page that raised
 * it and whether a channel website's TV provider link raised it, and an unconfirmed one writes nothing, so whatever stands stays. The entry is the sign-in
 * subject's: a sign-in record's, kept under its id, or that of a site no record holds, kept under its registrable domain.
 *
 * What reaches the entry otherwise is no verdict. A person's own acts clear a flag as acts: the dismissal of a login alert row, and the close of the login window
 * of a site no record holds. A play keeps its verified mark through the store's play verb, which records the played result beside it in one event.
 *
 * A site's own page is read here too, by the rule SIGN_IN_PAGE_RULE holds, in blockedPage.ts's split: readSignInPage is the self-contained page function that
 * walks the page and answers its address and the kinds of sign-in word each control it shows carries, never a control's text, decideSignInPage is the pure
 * decision over that answer, watchSignInPage reads the page on a cadence until one verdict holds at one address, and readSignInOnce reads a page its caller
 * has already let settle, once. The blocked-page classifier reads a failed channel website tune's page through the same page function and rule for its TV
 * provider link, and askOf, the match of a landed address against a site's declared ask pages, lives here for this reading, that classifier and the automatic
 * login alike, so the classifier imports this module and this module imports nothing from the classifier. The address decides first: a page the site
 * declares as asking for something besides a login answers logged out with its ask, a login host or path answers logged out, and a landing on the site's own
 * registrable domain under its declared route picker's path or one of that picker's lock paths answers confirmed, since only a signed-in account is asked to
 * pick a profile or to unlock a locked one. An overlay picker leaves the address as it was and is never read here. The shown controls decide next, read by one
 * side's words alone. A channel website's sign-in is its link to a TV provider, so it reads by its provider words and its own account controls decide nothing,
 * while any other site reads by its account words, so its offer to connect a provider decides nothing. Signed-in words alone answer confirmed and signed-out
 * words alone answer logged out, while a page showing signed-in and signed-out words together, or neither, answers unconfirmed.
 *
 * Only shown controls count as words, because a page keeps hidden copies of its signed-in and signed-out controls alike. A sign-in record can declare markers
 * beside that rule: elements its pages carry only while signed in, which count shown or not, since the record declares only an element its signed-out pages
 * never carry, and elements its pages show only while signed out, which count only when shown, as the words do. A marker is the account side's evidence, read
 * after the address and the picker, so a login page holding a signed-in one still reads logged out, a marker beside evidence of the other side answers
 * unconfirmed, and a channel website's markers count for nothing. The watch answers the view of its final read beside its reading when that read answered,
 * so a caller left unconfirmed can tell where the page stood at the end, whether it had finished loading and what it carried, and no view when its final read
 * failed, since a view an earlier read saw says nothing of a page whose later reads failed.
 */

// How long the watch waits from its start before its first read, in milliseconds. A page draws its sign-in controls within a few seconds of its load, and a read
// sooner meets a page still drawing them.
const SIGN_IN_WATCH_DELAY_MS = 3000;

// How often the watch reads the page after its first read, in milliseconds.
const SIGN_IN_WATCH_CADENCE_MS = 1000;

// How long after its first read the watch keeps reading before it answers unconfirmed, in milliseconds. The watch's whole span leaves twice the time the slowest
// page read live took from its load to hold its verdict.
const SIGN_IN_WATCH_CEILING_MS = 12000;

// The watch's whole span, from its start to its ceiling, in milliseconds: the longest a reading of a site's page waits on that page, and the longest the
// background check of linked channel websites waits on a page of its own for the site's own answer on its TV provider link.
export const SIGN_IN_WATCH_SPAN_MS = SIGN_IN_WATCH_DELAY_MS + SIGN_IN_WATCH_CEILING_MS;

// The bound on each read, in milliseconds. A read is one walk of the page's controls, and a page that cannot answer one in this time counts as a failed read, so
// the poll moves on at its cadence rather than waiting out the evaluate's default bound.
const SIGN_IN_READ_TIMEOUT_MS = 2000;

// How many reads in a row at one address have to decide one verdict before the watch answers it. A page can show a control for a moment as it boots, before it
// has read its session, and a verdict that holds across reads is the page's settled state.
const SIGN_IN_AGREEING_READS = 3;

// The words that read as a sign-in's controls: an account's own sign-in and sign-out, and a channel website's link to a TV provider and its unlink. A link to a
// provider is offered under several phrasings, read by one pattern for a control's text and its aria-label alike. The provider words also take a channel
// website's way to its provider picker past a provider it remembers, which the site shows while it is signed out.
const ACCOUNT_OUT_WORDS = "^(sign in|sign-in|log in|login|signin)$";
const PROVIDER_OUT_WORDS = "^(link (to )?(your )?tv provider|connect (with )?(your |a )?(tv )?provider|more providers|view all tv providers|" +
  "sign in (with (your )?tv provider|to watch)|not my tv provider)$";

/**
 * A kind of sign-in evidence a shown control can carry: an account's or a TV provider link's, signed in or signed out.
 */
export type SignInWordKind = "accountIn" | "accountOut" | "providerIn" | "providerOut";

/**
 * What the page reading reads of a shown control: its aria-label, its link's path, its data-testid and its text.
 */
export type SignInControlField = "label" | "linkPath" | "testId" | "text";

/**
 * The patterns that mark a control as carrying one kind of sign-in evidence, each a regular expression source matched against one field of the control without
 * regard to case. A control carries the kind when any of them matches its field. A field the control lacks reads as empty and matches nothing.
 */
export type SignInWordPatterns = Readonly<Partial<Record<SignInControlField, string>>>;

/**
 * The rule a sign-in page reading applies: which addresses are login pages, which elements are controls, how much of a control's text is read, and the words of
 * each kind of evidence. It crosses the page.evaluate boundary to readSignInPage, so every member is plain data and every pattern is held as its source.
 */
export interface SignInPageRule {

  // The elements a page reading reads as controls.
  readonly controlSelector: string;

  // The first labels of a host that serves a login page.
  readonly loginHostLabels: readonly string[];

  // The path segments of a login page, matched without regard to case.
  readonly loginPathSegments: readonly string[];

  // How many characters of a control's text are read, after its whitespace is collapsed and trimmed.
  readonly textLimit: number;

  // The patterns of each kind of evidence.
  readonly words: Readonly<Record<SignInWordKind, SignInWordPatterns>>;
}

/**
 * What readSignInPage answers of a page: where it is, whether it has finished loading, the kinds of evidence its shown controls carry, whether it carries a
 * declared signed-in marker and whether it shows a declared signed-out marker. A control's own text never leaves the page.
 */
export interface SignInPageView {

  // The kinds each shown control carrying any reads as, one list per control. A control carrying none is left out.
  readonly controls: readonly (readonly SignInWordKind[])[];

  // The page's host, with its port when the address names one.
  readonly host: string;

  // Whether the document had finished loading, its readyState reading complete.
  readonly loaded: boolean;

  // Whether a signed-in marker the sign-in record declares matches an element anywhere in the page, shown or not.
  readonly marked: boolean;

  // Whether a signed-out marker the sign-in record declares matches an element the page shows.
  readonly markedOut: boolean;

  // The page's path.
  readonly path: string;
}

/**
 * What a sign-in page reading knows of the site whose page it reads. Its caller reads the site's declarations from the config layer by the page's address and
 * hands them here, so the config layer imports no browser code and the reading no tuning code.
 */
export interface SignInPageSite {

  // The pages the site declares as asking a person for something besides a login.
  readonly askPages: readonly AskPage[];

  // Whether the site is a channel website, whose sign-in is a link to a TV provider.
  readonly channelWebsite: boolean;

  // The site's registrable domain, which a landing under its declared route picker has to be on to read as signed in. It answers a page question, so it stays the
  // domain whichever subject the reading's state is kept under.
  readonly domain: string;

  // The profile selection screen the site declares, or undefined for a site that declares none. Only a route picker is read, by the landed address.
  readonly picker?: ProfilePicker;
}

/**
 * The markers a sign-in record declares, which a reading of its page looks for: elements its pages carry only while signed in, counted shown or not, and
 * elements they show only while signed out, counted only when shown.
 */
export interface SignInMarkers {

  // The selectors of elements the service's pages carry only while signed in.
  readonly signedIn: readonly string[];

  // The selectors of elements the service's pages show only while signed out.
  readonly signedOut: readonly string[];
}

/**
 * The markers a sign-in record declares, none of a kind it declares none of.
 * @param signIn - The sign-in record.
 * @returns Its signed-in and signed-out markers.
 */
export function declaredMarkers({ signedInMarkers = [], signedOutMarkers = [] }: SignIn): SignInMarkers {

  return { signedIn: signedInMarkers, signedOut: signedOutMarkers };
}

/**
 * Options for a reading of a sign-in's page: the site's declarations, the clock its reads run on, and the markers the sign-in record declares.
 */
export interface SignInReadOptions extends SignInPageSite {

  // The clock each read's bound runs on, and the watch's wait, cadence and ceiling.
  readonly clock: Clock;

  // The markers the sign-in record declares, which each read looks for. None for a site no record holds or a record declaring none.
  readonly markers: SignInMarkers;
}

/**
 * Options for watchSignInPage().
 */
export interface WatchSignInPageOptions extends SignInReadOptions {

  // Ends the watch, which then answers a null reading.
  readonly signal: AbortSignal;
}

/**
 * What watchSignInPage and readSignInOnce answer: the reading, and the view the final read saw when that read answered.
 */
export interface SignInWatchAnswer {

  // The view of the final read when that read answered, the single read's own, or null when it failed, as when every read failed, or when the watch took no
  // read.
  readonly last: Nullable<SignInPageView>;

  // The reading, or null when the watch's signal ended it first, which the single read never answers.
  readonly reading: Nullable<SignInReading>;
}

/**
 * The rule a sign-in page reading applies, the words read from live sign-in pages. A login host's first label or a login path segment answers logged out. A
 * control reads as signed out by an account's sign-in words, or by a provider link's words or a link to a provider picker's path, and as signed in by an account's
 * sign-out words, an account or profile menu's aria-label or test id, or a provider link's unlink or options control. An aria-label naming an avatar counts for
 * nothing, since a catalog card can carry one, and neither does a text naming an account alone, since a help entry can.
 */
export const SIGN_IN_PAGE_RULE: SignInPageRule = {

  controlSelector: "a, button, [role=button], [role=link], [role=menuitem]",
  loginHostLabels: [ "login", "id", "identity", "auth", "accounts", "signin" ],
  loginPathSegments: [ "login", "signin", "sign-in", "signup", "welcome" ],
  textLimit: 40,
  words: {

    accountIn: {

      label: "^(sign out|log out|logout|account menu|profile menu)$|profile\\. select",
      testId: "account[ _-]?menu|profiles?[ _-]?(button|menu|label)|active[ _-]?profile|avatar",
      text: "^(sign out|log out|logout)$"
    },
    accountOut: { label: ACCOUNT_OUT_WORDS, text: ACCOUNT_OUT_WORDS },
    providerIn: { label: "^provider options$", text: "^(unlink (your )?tv provider|remove provider)$" },
    providerOut: { label: PROVIDER_OUT_WORDS, linkPath: "/mvpd|login-affiliates", text: PROVIDER_OUT_WORDS }
  }
};

/**
 * Records what a source read of a sign-in subject's state. A confirmed verdict marks the subject's entry verified, a logged-out one marks it needing login,
 * carrying the ask of the page that raised it when that page asked for something besides a login and the TV provider link kind when a channel website's link
 * raised it, and an unconfirmed one writes nothing. Each mark replaces the entry whole and emits its one health event, as the store's marks do.
 * @param subject - The subject the reading's state belongs to: a sign-in record by its id, or a site no record holds by its registrable domain.
 * @param reading - What the source read: its verdict, and for a logged-out verdict the ask of the page that raised it and whether a TV provider link raised it.
 */
export function recordSignInVerdict(subject: SignInSubject, reading: SignInReading): void {

  switch(reading.verdict) {

    case "confirmed": {

      markSignInVerified(subject);

      break;
    }

    case "loggedOut": {

      markSignInNeedsLogin(subject, { ask: reading.ask, providerLink: reading.providerLink });

      break;
    }

    case "unconfirmed": {

      break;
    }

    default: {

      assertNever(reading);
    }
  }
}

/**
 * In-page read of a page's sign-in evidence, walking the document and every open shadow root. It answers the page's host and path, and for each control the
 * rule names that the page shows, the kinds of evidence its aria-label, link path, data-testid and text carry by the rule's words. A control's text is its
 * rendered text with its whitespace collapsed, trimmed and cut at the rule's text limit, and its link path is the path its href resolves to. Only shown
 * controls count, because a page keeps hidden copies of its signed-in and signed-out controls alike, as templates, duplicates and closed menus, so a hidden
 * control is evidence of nothing.
 *
 * Beside that rule it answers whether a signed-in marker the sign-in record declares matches an element in any root, shown or not, since such a marker is an
 * element the record's pages carry only while signed in, whether a signed-out marker it declares matches an element in any root that is shown, since such a
 * marker is an element its pages show only while signed out and may keep hidden while signed in, and whether the document's readyState reads complete. One
 * selector reader serves each list, each selector queried on its own so one the page rejects as invalid matches nothing without voiding the others.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its arguments and the page's document
 * and window globals. Exported so unit tests can run it against a synthetic DOM.
 * @param rule - The rule to read by, SIGN_IN_PAGE_RULE in production.
 * @param markers - The markers the sign-in record declares, none for a site no record holds or a record declaring none.
 * @returns The page's address, whether it has finished loading, the evidence its shown controls carry and which declared markers it carries.
 */
export function readSignInPage(rule: SignInPageRule, markers: SignInMarkers): SignInPageView {

  // The walk visits each root it appends, so every open shadow root at any depth joins the list after the root that hosts it.
  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  // Whether a viewer sees a control: a box of its own and checkVisibility's pass, the test isAnySelectorRendered makes of a marker, so a control inside a fully
  // transparent container counts as hidden. A page function imports nothing, so each writes the test out, and a row in blockedPage.test.ts holds their texts equal.
  const shown = (element: Element): boolean => {

    const box = element.getBoundingClientRect();

    return (box.width > 0) && (box.height > 0) && element.checkVisibility({ opacityProperty: true, visibilityProperty: true });
  };

  const tidy = (value: string): string => value.replace(/\s+/g, " ").trim();

  // A control's link path, or empty for a control with no href or one that does not resolve.
  const linkPathOf = (element: Element): string => {

    const href = element.getAttribute("href");

    if(href === null) {

      return "";
    }

    try {

      return new URL(href, window.location.href).pathname;
    } catch {

      return "";
    }
  };

  // Each kind's patterns, compiled once for the page and matched without regard to case.
  const kinds = Object.entries(rule.words).map(([ kind, patterns ]) => ({ kind: kind as SignInWordKind,
    tests: Object.entries(patterns).map(([ field, source ]) => ({ field: field as SignInControlField, pattern: new RegExp(source, "i") })) }));

  const controls: SignInWordKind[][] = [];

  for(const element of roots.flatMap((root) => Array.from(root.querySelectorAll(rule.controlSelector))).filter(shown)) {

    const read: Readonly<Record<SignInControlField, string>> = {

      label: tidy(element.getAttribute("aria-label") ?? ""),
      linkPath: linkPathOf(element),
      testId: tidy(element.getAttribute("data-testid") ?? ""),
      text: tidy((element instanceof window.HTMLElement) ? element.innerText : element.textContent).slice(0, rule.textLimit)
    };

    const carried = kinds.filter(({ tests }) => tests.some(({ field, pattern }) => (read[field] !== "") && pattern.test(read[field]))).map(({ kind }) => kind);

    if(carried.length > 0) {

      controls.push(carried);
    }
  }

  // Whether a declared marker's selector matches an element in any root that a test passes.
  const carries = (selectors: readonly string[], passes: (element: Element) => boolean): boolean => selectors.some((selector) => {

    try {

      return roots.some((root) => Array.from(root.querySelectorAll(selector)).some(passes));
    } catch {

      // A selector the page rejects as invalid matches nothing.
      return false;
    }
  });

  return { controls, host: window.location.host, loaded: document.readyState === "complete", marked: carries(markers.signedIn, () => true),
    markedOut: carries(markers.signedOut, shown), path: window.location.pathname };
}

/**
 * Answers what a provider-declared ask page requests when a landed URL is that page, or null when it is none of them. The landed URL is read in the form the pages
 * are declared in, its host and path with no query, and one trailing slash on its path is ignored, so the page matches its declaration with or without the
 * slash while any other path on the same host matches nothing. The sign-in page reading, the blocked-page classifier and the automatic login each read a landed
 * page's ask through this one match.
 * @param landedUrl - The URL the page landed on.
 * @param askPages - The provider's declared ask pages.
 * @returns What the page asks for, or null when the landed URL is none of them.
 */
export function askOf(landedUrl: string, askPages: readonly AskPage[]): Nullable<ServiceAsk> {

  const landed = displayUrlOf(landedUrl).replace(/\/$/, "");

  return askPages.find(({ page }) => page === landed)?.ask ?? null;
}

/**
 * The pure decision over a page reading: what the page says of the site's sign-in. A declared ask page answers logged out with its ask, ahead of the address
 * rule, since an ask page can sit on a login host or path. A login host or path answers logged out. A landing on the site's own registrable domain under its
 * declared route picker's path or one of that picker's lock paths answers confirmed, read by underAny as the profile picker pass reads the same paths, while an
 * overlay picker and a picker's path on another domain decide nothing. Otherwise the shown controls answer by the site's side alone, its provider words for a
 * channel website and its account words for any other site, and on any site but a channel website a declared signed-in marker counts with the signed-in
 * words and a shown declared signed-out marker with the signed-out words: signed-in evidence alone answers confirmed, signed-out evidence alone answers
 * logged out, and signed-in evidence beside signed-out evidence, or neither, answers unconfirmed.
 * @param view - What readSignInPage answered of the page.
 * @param site - The site's declared ask pages and picker, its domain and whether it is a channel website.
 * @returns The reading.
 */
export function decideSignInPage(view: SignInPageView, site: SignInPageSite): SignInReading {

  // askOf reads an address as a URL and compares its host and path alone, so the page's host and path are handed to it as one.
  const address = "https://" + view.host + view.path;
  const ask = askOf(address, site.askPages);

  if(ask !== null) {

    return { ask, verdict: "loggedOut" };
  }

  const [firstLabel = ""] = view.host.split(".");

  if(SIGN_IN_PAGE_RULE.loginHostLabels.includes(firstLabel) ||
    view.path.split("/").some((segment) => SIGN_IN_PAGE_RULE.loginPathSegments.includes(segment.toLowerCase()))) {

    return { verdict: "loggedOut" };
  }

  const { picker } = site;

  if((picker?.kind === "route") && (extractDomain(address) === site.domain) && underAny(view.path, [ picker.path, ...(picker.lock ?? []) ])) {

    return { verdict: "confirmed" };
  }

  const [ signedIn, signedOut ]: readonly [SignInWordKind, SignInWordKind] = site.channelWebsite ? [ "providerIn", "providerOut" ] : [ "accountIn", "accountOut" ];
  const reads = (kind: SignInWordKind): boolean => view.controls.some((kinds) => kinds.includes(kind));

  // A declared marker is the account side's evidence, so a channel website, whose sign-in is its provider link, counts none.
  const inRead = reads(signedIn) || (!site.channelWebsite && view.marked);
  const outRead = reads(signedOut) || (!site.channelWebsite && view.markedOut);

  if(inRead === outRead) {

    return { verdict: "unconfirmed" };
  }

  return { verdict: inRead ? "confirmed" : "loggedOut" };
}

/**
 * One read of a page's sign-in evidence, the read the watch and the single read share: one evaluate of readSignInPage with the record's declared markers,
 * bounded by SIGN_IN_READ_TIMEOUT_MS on the reading's clock.
 * @param page - The page to read.
 * @param options - The clock and the record's declared markers. See SignInReadOptions.
 * @returns What the page function answered, or null when the read failed, as one on a page navigating, closing or never answering does.
 */
async function readView(page: Page, { clock, markers }: SignInReadOptions): Promise<Nullable<SignInPageView>> {

  return evaluateWithAbort(page, readSignInPage, [ SIGN_IN_PAGE_RULE, markers ], { clock, timeoutMs: SIGN_IN_READ_TIMEOUT_MS }).catch((): null => null);
}

/**
 * Reads a site's page for its sign-in state once, for a page its caller has already let settle, so no wait or cadence of the watch's serves it: one read,
 * decided by decideSignInPage. A read that fails answers unconfirmed with no view, since a page that could not be read says nothing of the sign-in. The read
 * logs one debug line.
 * @param page - The page to read.
 * @param options - The clock, the record's declared markers, and the site's ask pages, picker, domain and class. See SignInReadOptions.
 * @returns The reading, and the view the read saw, null when the read failed.
 */
export async function readSignInOnce(page: Page, options: SignInReadOptions): Promise<SignInWatchAnswer> {

  const view = await readView(page, options);
  const reading: SignInReading = (view === null) ? { verdict: "unconfirmed" } : decideSignInPage(view, options);

  LOG.debug("browser:signInState", "The single sign-in read of %s answered %s.", (view === null) ? "an unread page" : view.host + view.path,
    reading.verdict);

  return { last: view, reading };
}

/**
 * Reads a site's page for its sign-in state: a wait of SIGN_IN_WATCH_DELAY_MS for the page to draw, then a read every SIGN_IN_WATCH_CADENCE_MS under a ceiling
 * of SIGN_IN_WATCH_CEILING_MS, each read one evaluate of readSignInPage with the record's declared markers, signed in and signed out, bounded by
 * SIGN_IN_READ_TIMEOUT_MS and decided by decideSignInPage. It answers the verdict SIGN_IN_AGREEING_READS reads in a row decide at one address. A read that
 * fails or decides nothing ends the run of agreeing reads, and a read at an address other than the last read's counts none, since a page that just moved may
 * still be drawing, the next read there counting one. Nothing restarts the wait or the ceiling, and the ceiling answers unconfirmed. Beside its reading it
 * answers the view of its final read when that read answered, so a caller left unconfirmed reads where the page stood at the end and what it carried, and
 * no view when its final read failed, since a view an earlier read saw says nothing of a page whose later reads failed. Every end logs one debug line.
 * @param page - The page to read, loaded or loading at the site's address.
 * @param options - The clock, the signal, the record's declared markers, signed in and signed out, and the site's ask pages, picker, domain and class. See
 *   WatchSignInPageOptions.
 * @returns The reading, null when the signal ended the watch first, and the view of its final read, null when that read failed or the watch took none.
 */
export async function watchSignInPage(page: Page, options: WatchSignInPageOptions): Promise<SignInWatchAnswer> {

  const { clock, signal } = options;
  const startedAt = clock.monotonic();
  const addressOf = ({ host, path }: SignInPageView): string => host + path;

  // The run of reads: the view of the latest read that answered, the verdict of the latest read that counted, and how many reads in a row have decided it at
  // the latest view's address.
  const run: { agreeing: number; held: LoginVerdict; last: Nullable<SignInPageView> } = { agreeing: 0, held: "unconfirmed", last: null };

  // The view of the latest read, null once that read fails, which is the view the watch answers.
  let final: Nullable<SignInPageView> = null;

  const read = async (): Promise<{ agreeing: number; reading: SignInReading }> => {

    const view = await readView(page, options);

    final = view;

    // A read that fails, as one on a page navigating or closing mid-read does, says nothing of the sign-in.
    if(view === null) {

      run.agreeing = 0;

      return { agreeing: run.agreeing, reading: { verdict: "unconfirmed" } };
    }

    const reading = decideSignInPage(view, options);
    const moved = (run.last !== null) && (addressOf(run.last) !== addressOf(view));

    run.last = view;

    if(moved || (reading.verdict === "unconfirmed")) {

      run.agreeing = 0;

      return { agreeing: run.agreeing, reading };
    }

    run.agreeing = (reading.verdict === run.held) ? (run.agreeing + 1) : 1;
    run.held = reading.verdict;

    return { agreeing: run.agreeing, reading };
  };

  // An abort during the wait ends it, and the poll then answers aborted before its first read.
  try {

    await clock.delay(SIGN_IN_WATCH_DELAY_MS, { signal });
  } catch(error) {

    if(!signal.aborted) {

      throw error;
    }
  }

  const outcome = await pollUntil({ cadenceMs: SIGN_IN_WATCH_CADENCE_MS, ceilingMs: SIGN_IN_WATCH_CEILING_MS, clock, read, signal,
    until: ({ agreeing: count }): boolean => count >= SIGN_IN_AGREEING_READS });

  // The reading the watch answers, and what its debug line says of it.
  let answer: Nullable<SignInReading> = null;
  let said: string;

  switch(outcome.status) {

    case "aborted": {

      said = "nothing, its caller having ended it,";

      break;
    }

    case "lapsed": {

      answer = { verdict: "unconfirmed" };
      said = "unconfirmed at its ceiling";

      break;
    }

    case "satisfied": {

      answer = outcome.value.reading;
      said = ((answer.verdict === "loggedOut") && (answer.ask !== undefined)) ? "loggedOut, asking for " + answer.ask + "," : answer.verdict;

      break;
    }

    default: {

      assertNever(outcome);
    }
  }

  LOG.debug("browser:signInState", "The sign-in reading of %s answered %s after %d reads in %s.", (run.last === null) ? "an unread page" : addressOf(run.last),
    said, outcome.reads, formatProseDuration(clock.monotonic() - startedAt));

  return { last: final, reading: answer };
}
