/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Sign-in record type definitions for PrismCast: the record, the wall, route, steps and renewal it declares, the subject a sign-in state belongs to, and
 * the verdict a reading of its state gives.
 */
import type { Nullable } from "./shared.ts";

/**
 * The thing a person signs into once, whose state PrismCast reads, keeps and restores. Its id names the provider folder or the sign-in row that declares it, its
 * entry in the automatic login setting, the slots its automatic login and its session renewal hold, and the entry the health store keeps its sign-in state and
 * its automatic login attempt record in, and its domain is the registrable domain its own pages sit on. The rest says how the sign-in is reached and kept: the
 * page an automatic login starts on, the wall a logged-out page shows, the markers a signed-in page carries and those a signed-out page shows, how Chrome
 * supplies the saved login, the answer an automatic login waits for before it closes its page, the controls a login page offers beyond its form, and the
 * renewal a short-lived session needs.
 */
export interface SignIn {

  // The registrable domain the sign-in's own pages sit on, which no other record declares. It answers page questions and never says where state is kept: an
  // address on it that no builtin site row decides belongs to this record, a stream holding a page on it holds back the record's own background pages, and a
  // reading of the record's page takes a landing under its declared route picker as signed in only on it.
  readonly domain: string;

  // The record's identity in the registry, the key its sign-in state and its automatic login attempt record are kept under. A service's tuning module that names
  // this record carries the same string as its slug.
  readonly id: string;

  // The name a person knows the sign-in by, in the log lines and the login alert.
  readonly name: string;

  // Session renewal, for a sign-in kept in a short-lived token its site renews only from an open page of its own. Omitted for every sign-in whose session outlives
  // an idle browser.
  readonly renewal?: SessionRenewalConfig;

  // How Chrome supplies the saved login to an automatic login. Its presence is the offer: a sign-in that declares a route can have its automatic login turned on, and
  // one that omits it is never signed in automatically.
  readonly route?: AutomaticLoginRoute;

  // The answer that shows the signed-in page has set itself up, which an automatic login waits for after a submitted login before it closes its page: a 2xx
  // response, once the password has been submitted, to a request whose method is not OPTIONS, as a CORS preflight's is, at an address whose host and path are
  // exactly these, whatever its query. An automatic login on a sign-in declaring none closes its page at once.
  readonly settled?: { readonly host: string; readonly path: string };

  // The selectors of elements the service's pages carry only while it is signed in. A reading of the sign-in's own page counts one present as signed in, shown
  // or not, once the page's address has decided nothing, and a reading of its listed channel that finishes loading with none of them and no sign-in control
  // logs a warning, so a changed marker is seen the first time. Omitted for a sign-in whose pages show their state in their controls alone.
  readonly signedInMarkers?: readonly string[];

  // The selectors of elements the service's pages show only while it is signed out. A reading of the sign-in's own page counts one only when it is shown, once
  // the page's address and its profile picker have decided nothing: alone it reads signed out, beside signed-in evidence it decides nothing, and on a channel
  // website it counts for nothing. The record's wall is no such marker: the guide read's login watch and the walk's entry marker read it. Omitted for a
  // sign-in whose signed-out pages show their state in their controls alone.
  readonly signedOutMarkers?: readonly string[];

  // The page a person's login by service and an automatic login's attempt each open, through the one login page override, resolveLoginPage in
  // config/profiles.ts, so a domain configuration declaring a loginUrl for this page, a user mapping's among them, opens that page in its place.
  readonly startPage: string;

  // The controls a login page offers beyond its form. Omitted for a sign-in whose login page offers none.
  readonly steps?: SignInSteps;

  // The whole text, read without regard to case, of the control on the start page that opens a TV provider picker, which a TV Everywhere login of the sign-in
  // clicks where a channel website's is found by the sign-in rule's provider-out words. Its presence is the offer: a sign-in that declares it can be linked
  // through a TV provider the person is logged in to, and one that omits it never is.
  readonly tvProviderLink?: string;

  // What the logged-out page shows, read by the blocked-page classifier, the guide read's login watch, the session renewal and the automatic login. Omitted for a
  // sign-in whose logged-out page shows no login page.
  readonly wall?: AuthWallIndicators;
}

/**
 * A TV provider a channel website, or a sign-in record declaring its TV provider link, Fox One's, can be linked through: a sign-in record whose login a provider
 * picker accepts, named as the pickers name it.
 */
export interface TvProvider {

  // The id of the provider's sign-in record, whose state says whether the person is logged in to the provider.
  readonly id: string;

  // The hosts the provider's login page sits on, declared only for a provider whose login page sits off its record's domain.
  readonly loginHosts?: readonly string[];

  // The names a provider picker shows the provider under, in the order a pick tries them.
  readonly names: readonly string[];
}

/**
 * Whose sign-in state an address belongs to: a sign-in record, named by its id, or a site no record holds, named by its registrable domain. The kind tells the two
 * apart, never the shape of a string, so a record's id and a site's domain can never stand for each other, a dotless host such as localhost included.
 */
export type SignInSubject = { readonly id: string; readonly kind: "signIn" } | { readonly domain: string; readonly kind: "site" };

/**
 * Answers whether two sign-in subjects are the same: the same record by its id, or the same site by its domain. A record and a site are never the same subject.
 */
export function sameSignInSubject(a: SignInSubject, b: SignInSubject): boolean {

  return (a.kind === "signIn") ? ((b.kind === "signIn") && (a.id === b.id)) : ((b.kind === "site") && (a.domain === b.domain));
}

/**
 * The controls a login page offers beyond its form, which an automatic login operates.
 */
export interface SignInSteps {

  // The selector of the control a terms prompt over the logged-out page offers for agreeing, which an automatic login clicks before its entry marker.
  readonly agree?: string;

  // The selector of the control a sign-in page offers for signing in with the password, beside other ways in such as an emailed link, which takes the page on
  // to the password field. An automatic login clicks it once in an attempt, once no popup and no terms prompt shows, before an entry marker or a login form.
  readonly choice?: string;

  // The selector of the control that closes a popup a login page can raise over its sign-in, such as an advertisement. An automatic login clicks it before
  // anything else on the page, once at each address, and leaves it alone after the password submit, whose login check decides.
  readonly close?: string;

  // The selector of the login form's keep-signed-in box, which an automatic login ticks before the submit when the read finds it unticked.
  readonly remember?: string;
}

/**
 * What a provider's page can ask a person for besides a login, in its guide's or player's place or partway through its login, the one definition the ServiceAsk
 * type and the health store's load test derive from. A needs-sign-in mark carries the ask of the page that raised it, and a mark carrying none asks for a login.
 */
export const SERVICE_ASKS = [ "oneTimeCode", "zipCode" ] as const;

/**
 * What a provider's page asks a person for besides a login, one of SERVICE_ASKS.
 */
export type ServiceAsk = typeof SERVICE_ASKS[number];

/**
 * A provider page that asks a person for something besides a login, declared by its address because its markup is never read.
 */
export interface AskPage {

  // What the page asks for.
  readonly ask: ServiceAsk;

  // The page, written as its host and path with no scheme, such as "www.example.com/onboarding/zipcode". A landed URL matches it when its host and path are exactly
  // these, whatever its query, with one trailing slash on the landed path ignored.
  readonly page: string;
}

/**
 * What a reading of a sign-in's state says of its login: confirmed when the login reads live, logged out when the page reads as the login page, as a page asking
 * a person for something besides a login or as signed out by the controls it shows, and unconfirmed when what was read says neither, which leaves the state as it
 * stands. Each source of sign-in state gives one, at the moment it reads its page: the guide read, confirmed for a walk with channels its provider's validator,
 * when it has one, accepts, logged out at the login wall, unconfirmed for a consent overlay or a page that explains nothing, and for a walk the validator
 * rejects what one read of its page decides by a site's page reading's rule, save that a page showing it signed out answers unconfirmed for a sign-in whose
 * state holds no entry; a tune's wall, logged out; the session renewal, confirmed for a renewal or a current session and logged out for a session its own site reads as
 * signed out; an automatic login, logged out where it stops on a page its sign-in record declares as asking a person for something besides a login; and a
 * reading of a site's own page, logged out at a login or declared ask address or by its signed-out controls or its record's declared signed-out markers alone,
 * confirmed by its signed-in controls or its record's declared signed-in markers alone, and unconfirmed otherwise. The source gives the verdict, so a flag that
 * stands reads apart from one the reading marked again, and a login check answers unconfirmed as well for a walk that failed, its re-attempt's included, a wait
 * for another page of its service that ran out, or no browser to read with.
 */
export type LoginVerdict = "confirmed" | "loggedOut" | "unconfirmed";

/**
 * A verdict as a source hands it to the sign-in state writer, with the ask of the page that raised it and whether a channel website's TV provider link raised
 * it, which only a logged-out verdict carries: a logged-out reading of a login page carries neither, the link's kind is set by a failed channel website tune's
 * link wall and by the background check reading a linked site's own answer as unlinked, neither of which raises an ask, and no other verdict carries an ask or
 * the link's kind.
 */
export type SignInReading = { readonly verdict: Exclude<LoginVerdict, "loggedOut"> } |
  { readonly ask?: ServiceAsk; readonly providerLink?: true; readonly verdict: "loggedOut" };

/**
 * The identifiers a sign-in declares for its authentication wall, consumed by the blocked-page classifier when a discovery walk answers short of the whole lineup
 * and when a tune fails, the selectors by the guide read's login watch while a walk runs, and the selectors and the ask pages by the automatic login. Ask pages
 * match the landed URL's host and path exactly; host patterns match the landed URL's hostname (exact, or any subdomain of the pattern); selectors match an element
 * the page renders. Any match classifies the page as an auth wall ahead of the generic sign-in shape probe, an ask page's carrying what the page asks for.
 */
export interface AuthWallIndicators {

  // Pages that ask a person for something besides a login in the guide's or the player's place, or partway through the login, read from the landed URL alone,
  // ahead of the hosts and the selectors. A landed page among them classifies as the sign-in's wall carrying the page's ask, so the needs-sign-in mark it raises
  // says what the page asked for, and an automatic login reaching one stops there as needing a person.
  askPages?: readonly AskPage[];

  // Hostname patterns that identify the sign-in's authentication wall (e.g., "auth.example.com", or "example.com" to match any of its subdomains).
  hosts?: string[];

  // CSS selectors that identify the sign-in's authentication wall DOM. A selector counts only when an element it matches is rendered, so a marker a page
  // carries hidden, as a signed-in page may, never reads as a wall.
  selectors?: string[];
}

/**
 * How Chrome supplies a sign-in's saved login to an automatic login. With "chromeFill", Chrome fills the sign-in's login page with the login it saved for the
 * site on its own. With "askChrome", PrismCast asks Chrome for the saved login through the page's credential request, which Chrome answers without a prompt only
 * once its one-time approval of saved-login requests is in the profile, so a sign-in declaring it needs that approval seeded.
 */
export type AutomaticLoginRoute = "askChrome" | "chromeFill";

/**
 * Cohesive configuration for a sign-in its site keeps in a short-lived token and renews only while one of its own pages is open, inside a window before the stored
 * expiry. Session renewal opens the sign-in's renewal page shortly before that expiry, holds it until the stored expiry moves forward, and closes it, so a session
 * nobody is watching stays signed in. Grouping the fields into one sub-object makes the contract atomic: a renewal page cannot be declared without the timings that
 * place its open inside the site's window, or without the reader that tells a renewal from a lapse.
 */
export interface SessionRenewalConfig {

  // The longest the renewal page stays open after its load, in milliseconds. It covers the site's own renewal round trip after the page loads, and a page that
  // has not renewed by then is closed.
  readonly holdMs: number;

  // How long before the stored expiry the renewal page opens, in milliseconds. It sits inside the window in which the site renews its token from an open page, so
  // a page opened at that moment renews at once.
  readonly leadMs: number;

  // Reads the stored expiry off the renewal page, in epoch milliseconds: null when the page holds no session, which is the site's own signed-out verdict, and a
  // throw when a session is held but its expiry cannot be read, so a format the reader does not know never reads as signed out. It crosses the page.evaluate
  // boundary by source serialization, so it is self-contained, referencing only the page's own globals.
  readonly readExpiry: () => Nullable<number>;

  // The page the renewal opens, on the origin that holds the session's storage.
  readonly url: string;
}
