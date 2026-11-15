/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signIn.ts: Sign-in record type definitions for PrismCast: the record, the wall, route, steps and renewal it declares, and the verdict a reading of its state gives.
 */
import type { Nullable } from "./shared.ts";

/**
 * The thing a person signs into once, whose state PrismCast reads, keeps and restores. Its id names the folder that declares it, its entry in the automatic login
 * setting and the slots its automatic login and its session renewal hold, and its state key is the key the health store files its sign-in state under. The rest
 * says how the sign-in is reached and kept: the page an automatic login starts on, the wall a logged-out page shows, how Chrome supplies the saved login, the
 * controls a login page offers beyond its form, and the renewal a short-lived session needs.
 */
export interface SignIn {

  // The record's identity in the registry. A service's tuning module that names this record carries the same string as its slug.
  readonly id: string;

  // The name a person knows the sign-in by, in the log lines and the login alert.
  readonly name: string;

  // Session renewal, for a sign-in kept in a short-lived token its site renews only from an open page of its own. Omitted for every sign-in whose session outlives
  // an idle browser.
  readonly renewal?: SessionRenewalConfig;

  // How Chrome supplies the saved login to an automatic login. Its presence is the offer: a sign-in that declares a route can have its automatic login turned on, and
  // one that omits it is never signed in automatically.
  readonly route?: AutomaticLoginRoute;

  // The page an automatic login loads first, and the page a login by service opens before the site row's login page override applies.
  readonly startPage: string;

  // The key the health store files the sign-in's state under: the needs-login and verified entries a guide read, a renewal and an automatic login write for it, the
  // ask a page raised and the record of an automatic login attempt. A tune's wall and a play mark the registrable domain of the address they loaded, which for the
  // service's own channels is this key.
  readonly stateKey: string;

  // The controls a login page offers beyond its form. Omitted for a sign-in whose login page offers none.
  readonly steps?: SignInSteps;

  // What the logged-out page shows, read by the blocked-page classifier, the guide read's login watch, the session renewal and the automatic login. Omitted for a
  // sign-in whose logged-out page shows no login page.
  readonly wall?: AuthWallIndicators;
}

/**
 * The controls a login page offers beyond its form, which an automatic login operates.
 */
export interface SignInSteps {

  // The selector of the control a terms prompt over the logged-out page offers for agreeing, which an automatic login clicks before its entry marker.
  readonly agree?: string;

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
 * What a reading of a sign-in's state says of its login: confirmed when the login reads live, logged out when the page reads as the login page or as a page asking
 * a person for something besides a login, and unconfirmed when what was read says neither, which leaves the state as it stands. Each source of sign-in state gives
 * one, at the moment it reads its page: the guide read, confirmed for a walk with channels its provider's validator, when it has one, accepts, logged out at the
 * login wall, and unconfirmed for a consent overlay, a page that explains nothing or a walk the validator rejects; a tune's wall, logged out; and the session
 * renewal, confirmed for a renewal or a current session and logged out for a session its own site reads as signed out. The source gives the verdict, so a flag
 * that stands reads apart from one the reading marked again, and a login check answers unconfirmed as well for a walk that failed, its re-attempt's included, a
 * wait for another page of its service that ran out, or no browser to read with.
 */
export type LoginVerdict = "confirmed" | "loggedOut" | "unconfirmed";

/**
 * A verdict as a source hands it to the sign-in state writer, with the ask of the page that raised it, which only a logged-out verdict carries: a logged-out
 * reading of a login page carries none, and no other verdict can carry one.
 */
export type SignInReading = { readonly verdict: Exclude<LoginVerdict, "loggedOut"> } | { readonly ask?: ServiceAsk; readonly verdict: "loggedOut" };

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
 * expiry. The session renewal scheduler opens the sign-in's renewal page shortly before that expiry, holds it until the stored expiry moves forward, and closes it,
 * so a session nobody is watching stays signed in. Grouping the fields into one sub-object makes the contract atomic: a renewal page cannot be declared without
 * the timings that place its open inside the site's window, or without the reader that tells a renewal from a lapse.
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
