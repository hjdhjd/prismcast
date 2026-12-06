/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profilePicker.ts: The profile picker pass, which answers a site's "who's watching" screen with the account's first profile so a tune or a guide read continues.
 */

import { LOG, evaluateWithAbort, getStreamSignal, pollUntil } from "../../utils/index.ts";
import type { Nullable, ProfilePicker } from "../../types/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { DeclaredProfilePicker } from "../../config/services/services.ts";
import type { Page } from "puppeteer-core";
import type { PollSettled } from "../../utils/index.ts";
import { clickSelectorByCoordinate } from "./pointerClick.ts";
import { format } from "node:util";
import { getProfilePicker } from "../../config/services/services.ts";
import { logAutoDismiss } from "./consent.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Several streaming sites ask which profile is watching before they show anything else, and a tune or a guide read that meets the screen waits out its own
 * timeout behind it. A site routes to the screen after its load or lays it over the page it loaded, and the builtin domain table declares which for each site,
 * with the selectors the pass reads (the site's row under providers/, read through getProfilePicker).
 *
 * The screen arrives at no fixed moment, so no single probe at the load event can catch it and no fixed wait should tax every tune for it. Instead a consumer's
 * own first wait after a load is raced against a watch for the screen (waitPastProfilePicker): a page with no screen pays nothing beyond the watch's cheap reads,
 * and a page that shows one has the wait abandoned, the screen passed, and the wait run again. A pass chooses the first profile - the typical deployment has one
 * primary profile, and a user who wants another makes it the first in the account - and presses a site's own "Don't Ask Again" where the site declares one, so
 * the screen stops asking at all.
 *
 * A pass that cannot finish has met a fact no retry can change: a locked profile, a screen that never drew a profile, a screen that would not clear. It warns once,
 * in a sentence naming the service and the remedy, and its consumers raise that same sentence as a ProfilePickerError, which every layer above passes through
 * untouched, so the tune or the walk ends at once rather than repeating the screen through each retry it would otherwise take.
 *
 * Every read the pass makes counts a failure as "not showing", because a page that navigates or closes mid-read is a page the screen has left, and a pass
 * on a page that closed answers "absent" without a word, leaving the consumer's own next step to meet the closed page as it would have anyway.
 *
 * A pass decides a screen only from a wait that ran its whole ceiling, so no time limit turns a slow site into a false remedy, and every wait holds its own
 * ceiling whatever the video timeout setting. A pass ends with its stream, answering "absent" without a word in place of the next wait, verdict or load back it
 * would have taken, so the stopped tune's own failure answers for it.
 */

// How often a screen watch a consumer's wait races reads the page: the profile selection screen watch here and the stream limit screen watch in streamLimit.ts,
// which reads this one. Each reads for as long as the wait it races runs, so each reads at the slower cadence.
export const WATCH_CADENCE_MS = 250;

// How often a pass reads the screen while it answers it: for its first profile, for the site's "Don't Ask Again" control and its confirmation, and for the clear.
const PASS_CADENCE_MS = 100;

// The longest a pass waits for the screen to draw its first profile, and, after a press that did not register, for one that does or for the screen to leave.
const TILE_CEILING_MS = 5000;

// The longest a pass waits for each step of a site's "Don't Ask Again": its control to render, its confirmation to open, and the confirmation to close.
const CONFIRM_CEILING_MS = 5000;

// The longest a pass waits for the screen to clear once a profile was chosen.
const CLEAR_CEILING_MS = 5000;

// The passes one wait runs before it waits alone. A screen that returns after every pass is one the pass cannot clear, and the wait's own timeout decides.
const MAX_PASSES = 2;

// The warning a pass logs and raises when the screen never drew a profile to choose. Every placeholder is the service's display name.
const NO_PROFILE_WARNING = "%s's profile selection screen showed no profile to choose, so the page may not load. To choose a profile, click any %s channel's " +
  "login icon in the channel table.";

// The warning a pass logs and raises when the screen stayed open after the first profile was chosen, or cleared onto a locked profile's route. Every placeholder
// is the service's display name.
const STAYED_OPEN_WARNING = "%s's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked profile " +
  "the first one in your %s account, or click any %s channel's login icon in the channel table and choose another profile.";

/**
 * Raised by a pass that met a profile selection screen it could not answer. Its message is the pass's own warning, so the sentence a consumer's failure carries is
 * the one the log already holds. A retry would meet the same screen, so every layer between the pass and the tune or walk it ended passes this through untouched.
 */
export class ProfilePickerError extends Error {

  public constructor(message: string) {

    super(message);
    this.name = "ProfilePickerError";
  }
}

/**
 * What a pass answers: no screen was showing, the page closed under the pass, or its stream stopped before it was done ("absent"); the screen was answered
 * ("passed"); or the screen could not be answered ("failed"), carrying the error that names the service and the remedy.
 */
export type ProfilePickerOutcome = { readonly error: ProfilePickerError; readonly kind: "failed" } | { readonly kind: "absent" | "passed" };

/**
 * Options for passProfilePicker().
 */
export interface PassProfilePickerOptions {

  // The clock the pass's polls and its clicks' settles run on. Defaults to the system clock.
  readonly clock?: Clock;

  // The screen the site declares, with the service name its lines call the site by.
  readonly declared: DeclaredProfilePicker;

  // Loads a URL back onto the page, for a screen the site routed to: the consumer's own route onto its site.
  readonly navigate: (url: string) => Promise<unknown>;

  // Where the page was before the site routed to its screen, loaded back once the screen clears when the page did not land there.
  readonly returnTo: string;
}

/**
 * Options for watchForProfilePicker().
 */
export interface WatchForProfilePickerOptions {

  // The clock the watch's cadence runs on. Defaults to the system clock.
  readonly clock?: Clock;

  // The screen the site declares.
  readonly declared: DeclaredProfilePicker;

  // Ends the watch, which otherwise reads until the screen shows.
  readonly signal: AbortSignal;

  // The URL the consumer loaded, answered as the return address when the screen shows at the watch's first read.
  readonly url: string;
}

/**
 * Options for waitPastProfilePicker().
 */
export interface WaitPastProfilePickerOptions<T> {

  // The clock the watch and any pass run on. Defaults to the system clock.
  readonly clock?: Clock;

  // Loads a URL back onto the page after a routed screen clears: the consumer's own route onto its site, under its own bound.
  readonly navigate: (url: string) => Promise<unknown>;

  // The URL the consumer loaded, whose site's declaration decides whether there is a screen to watch for at all.
  readonly url: string;

  // The consumer's own wait, which must end when the signal it is handed aborts.
  readonly wait: (signal: AbortSignal) => Promise<T>;
}

// The first settled entry of a wait-and-watch race: the consumer's wait answered, or the screen showed with the address to load back.
type RaceOutcome<T> = { readonly kind: "picker"; readonly returnTo: string } | { readonly kind: "wait"; readonly value: T };

// The answer that ends a pass's pick: the profile a press registered on, or a screen that has gone.
type PickRead = { readonly kind: "gone" } | { readonly kind: "pressed"; readonly name: string };

/**
 * In-page read of an overlay profile selection screen: whether an element matches the screen's selector. The answer is an object rather than a bare boolean,
 * because that is the shape the page doubles answer an evaluate they do not recognize with, so a double that does not know this read reports no screen.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global. Exported so unit tests can run it against a synthetic DOM and page doubles can answer it by name.
 * @param selector - The CSS selector for the screen.
 * @returns Whether the screen is in the document.
 */
export function readProfilePickerOverlay(selector: string): { present: boolean } {

  return { present: document.querySelector(selector) !== null };
}

/**
 * In-page read of a profile tile, or of a control the pass presses: the first element matching the selector, named by its aria-label when it has one and by its
 * trimmed text otherwise, capped in length. An element that is absent or has no layout to click answers null, so a read of a screen still drawing finds
 * nothing to press.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global. Exported so unit tests can run it against a synthetic DOM and page doubles can answer it by name.
 * @param selector - The CSS selector whose first match is read.
 * @returns The element's name, or null when it is absent or has zero layout size.
 */
export function readProfilePickerTile(selector: string): Nullable<string> {

  const el = document.querySelector(selector);

  if(!el) {

    return null;
  }

  const rect = el.getBoundingClientRect();

  if((rect.width === 0) || (rect.height === 0)) {

    return null;
  }

  return (el.getAttribute("aria-label") ?? el.textContent.trim()).slice(0, 80);
}

/**
 * Reads the page's address, or null when it cannot be read.
 * @param page - The Puppeteer page object.
 * @returns The address.
 */
function readAddress(page: Page): Nullable<string> {

  try {

    return page.url();
  } catch {

    return null;
  }
}

/**
 * Reads an address's path, or null for an address that is absent or cannot be parsed.
 * @param address - The address.
 * @returns The path.
 */
function pathOf(address: Nullable<string>): Nullable<string> {

  if(address === null) {

    return null;
  }

  try {

    return new URL(address).pathname;
  } catch {

    return null;
  }
}

/**
 * Reads whether a path sits under any of the prefixes given. This is the one rule for a path under a routed screen's path or its lock paths, which the profile
 * picker pass and the sign-in page reading in signInState.ts each read a page's path by.
 * @param path - The path, or null for a page whose path could not be read.
 * @param prefixes - The prefixes.
 * @returns True when the path starts with one of them.
 */
export function underAny(path: Nullable<string>, prefixes: readonly string[]): boolean {

  return (path !== null) && prefixes.some((prefix) => path.startsWith(prefix));
}

/**
 * Reads whether a profile selection screen shows on the page. An overlay shows while its selector matches, read in the page and never from the page's address,
 * and only an answer whose present field is exactly true counts. A routed screen shows while the page's path is under the screen's path. A read that fails counts
 * as not showing.
 * @param page - The Puppeteer page object.
 * @param picker - The declared screen.
 * @param clock - The clock the read's own bound runs on.
 * @returns True when the screen shows.
 */
async function profilePickerShows(page: Page, picker: ProfilePicker, clock: Clock): Promise<boolean> {

  if(picker.kind === "route") {

    return underAny(pathOf(readAddress(page)), [picker.path]);
  }

  try {

    const read: unknown = await evaluateWithAbort(page, readProfilePickerOverlay, [picker.selector], { clock });

    return (typeof read === "object") && (read !== null) && ((read as { present?: unknown }).present === true);
  } catch {

    return false;
  }
}

/**
 * Reads the name of the first element matching a selector through readProfilePickerTile. Only a string answer counts, and a read that fails reads as nothing.
 * @param page - The Puppeteer page object.
 * @param selector - The CSS selector.
 * @param clock - The clock the read's own bound runs on.
 * @returns The element's name, or null.
 */
async function readTile(page: Page, selector: string, clock: Clock): Promise<Nullable<string>> {

  try {

    const read: unknown = await evaluateWithAbort(page, readProfilePickerTile, [selector], { clock });

    return (typeof read === "string") ? read : null;
  } catch {

    return null;
  }
}

/**
 * Answers whether a page on one address needs the return address loaded back: its origin, path or query differ from the return address's, and any address that
 * cannot be parsed differs.
 * @param current - The page's address.
 * @param returnTo - The return address.
 * @returns True when the page must be loaded back.
 */
function differsFrom(current: string, returnTo: string): boolean {

  try {

    const here = new URL(current);
    const there = new URL(returnTo);

    return (here.origin !== there.origin) || (here.pathname !== there.pathname) || (here.search !== there.search);
  } catch {

    return true;
  }
}

/**
 * Passes a site's profile selection screen: chooses the first profile, pressing the site's own "Don't Ask Again" first where the site declares one, waits for the
 * screen to clear, and loads the page back where a routed screen left it elsewhere. The sequence is linear, every poll runs at one cadence on the pass's clock, and
 * every click goes through the pointer-click module's coordinate click on that clock.
 *
 * 1. No screen showing, a page closed at any step, or a stream that stopped answers "absent" with nothing logged. Every poll runs under the stream's signal,
 *    and a walk's pass, with no stream, runs its polls unsignalled. A routed screen whose stream stopped as it cleared answers "absent" before its route is
 *    read, so neither the locked route's warning nor the load back acts for a tune nobody is waiting on.
 * 2. The screen has drawn once its first profile renders, polled under the tile ceiling.
 * 3. A site's "Don't Ask Again" control is pressed only while its label reads the declared one, because pressing it again turns the setting back off. A press
 *    that registers opens a confirmation, which is pressed and then waited out; a confirmation that never opens carries on to the profile. The confirmation sits
 *    on a route the site also uses for a locked profile, so its route is never read as the screen clearing.
 * 4. A screen that still shows has its first profile pressed until a press registers, and the pass waits for the screen to clear. A screen that leaves before
 *    a press registers ends the pick with nothing logged and nothing left to clear.
 * 5. A screen that never drew a profile, one that never cleared, and a route that cleared onto a locked profile's route each warn and answer "failed".
 * 6. A routed screen that cleared somewhere other than the return address has the return address loaded back. A load that fails still answers "passed", because
 *    the consumer's own wait, which runs next, decides whether the page loaded.
 * @param page - The Puppeteer page object.
 * @param options - The declared screen, the return address, the consumer's route back, and the clock. See PassProfilePickerOptions.
 * @returns The outcome. Never rejects.
 */
export async function passProfilePicker(page: Page, options: PassProfilePickerOptions): Promise<ProfilePickerOutcome> {

  const { clock = systemClock, declared, navigate, returnTo } = options;
  const { label, picker } = declared;
  const absent = { kind: "absent" } as const;
  const signal = getStreamSignal();

  // Every poll in a pass runs at the pass's cadence on its clock under the stream's signal: each ends at its ceiling, at the first read its predicate accepts,
  // or at once when the stream stops, which the poll answers as null so its site answers absent before it reads anything else. The page-closed check that
  // follows each poll answers absent for a page that closed under it.
  const poll = async <T>(read: () => Promise<T>, until: (value: T) => boolean, ceilingMs: number): Promise<Nullable<PollSettled<T>>> => {

    const outcome = await pollUntil({ cadenceMs: PASS_CADENCE_MS, ceilingMs, clock, read, signal, until });

    return (outcome.status === "aborted") ? null : outcome;
  };

  // A press that fails reads as a press that did not register, so the poll around it presses again.
  const press = async (selector: string): Promise<boolean> => {

    try {

      return await clickSelectorByCoordinate(page, selector, { clock });
    } catch {

      return false;
    }
  };

  // The pass warns once, and the error it answers carries the warning's own sentence.
  const failed = (warning: string): ProfilePickerOutcome => {

    const error = new ProfilePickerError(warning);

    LOG.warn(error.message);

    return { error, kind: "failed" };
  };

  const shows = async (): Promise<boolean> => profilePickerShows(page, picker, clock);

  if(page.isClosed() || !await shows()) {

    return absent;
  }

  const drawn = await poll(async () => readTile(page, picker.tile, clock), (name) => name !== null, TILE_CEILING_MS);

  if((drawn === null) || page.isClosed()) {

    return absent;
  }

  if(drawn.status === "lapsed") {

    return failed(format(NO_PROFILE_WARNING, label, label));
  }

  if((picker.kind === "route") && picker.dontAsk) {

    const { confirm, control, label: offer } = picker.dontAsk;
    const offered = await poll(async () => readTile(page, control, clock), (name) => name === offer, CONFIRM_CEILING_MS);

    if(offered === null) {

      return absent;
    }

    if((offered.status === "satisfied") && await press(control)) {

      const opened = await poll(async () => readTile(page, confirm, clock), (name) => name !== null, CONFIRM_CEILING_MS);

      if(opened === null) {

        return absent;
      }

      if(opened.status === "satisfied") {

        if(await press(confirm)) {

          logAutoDismiss("profile-dont-ask", { label: offer, selector: control, service: label });
        }

        // The confirmation is waited out until it is gone and the page has left its route, so the read of the screen below never takes the confirmation's
        // route for the screen clearing. How the wait ends is not read, unless the stream's stop ended it.
        const closed = await poll(async () => ((await readTile(page, confirm, clock)) === null) && !underAny(pathOf(readAddress(page)), picker.lock ?? []),
          (gone) => gone, CONFIRM_CEILING_MS);

        if(closed === null) {

          return absent;
        }
      }
    }

    if(page.isClosed()) {

      return absent;
    }
  }

  if(await shows()) {

    // The profile is read again before each press, and a press that did not register is made again on the next read, until one registers. A read that presses nothing
    // reads the screen once more, and a screen that has gone ends the poll, because a screen that left on its own is passed rather than failed. The read answers the
    // pressed profile's name, which the log's detail carries.
    const pick = await poll(async (): Promise<Nullable<PickRead>> => {

      const name = await readTile(page, picker.tile, clock);

      if((name !== null) && await press(picker.tile)) {

        return { kind: "pressed", name };
      }

      return (await shows()) ? null : { kind: "gone" };
    }, (read) => read !== null, TILE_CEILING_MS);

    if((pick === null) || page.isClosed()) {

      return absent;
    }

    if(pick.status === "lapsed") {

      return failed(format(NO_PROFILE_WARNING, label, label));
    }

    // A screen that left before a press registered has no choice to log and nothing left to clear.
    if(pick.value?.kind === "pressed") {

      logAutoDismiss("profile-picker", { label: pick.value.name, selector: picker.tile, service: label });

      const cleared = await poll(async () => !await shows(), (gone) => gone, CLEAR_CEILING_MS);

      if((cleared === null) || page.isClosed()) {

        return absent;
      }

      if(cleared.status === "lapsed") {

        return failed(format(STAYED_OPEN_WARNING, label, label, label));
      }
    }
  }

  if(picker.kind === "overlay") {

    return { kind: "passed" };
  }

  // The route's read decides a verdict and a load back, so a pass whose stream stopped as the screen cleared answers absent before it, as a poll the stop ended
  // does, and neither warns nor loads the page back for a tune nobody is waiting on.
  if(signal?.aborted === true) {

    return absent;
  }

  const landed = readAddress(page);

  if(underAny(pathOf(landed), picker.lock ?? [])) {

    return failed(format(STAYED_OPEN_WARNING, label, label, label));
  }

  if((landed === null) || differsFrom(landed, returnTo)) {

    try {

      await navigate(returnTo);
    } catch {

      // The consumer's own wait, which runs next, decides whether the page loaded.
    }
  }

  return { kind: "passed" };
}

/**
 * Watches the page for a site's profile selection screen until it shows or the signal ends the watch. It answers the address the pass loads back: the page's
 * address at the watch's last read before the screen showed, or the consumer's URL when the screen showed at the first read. An overlay leaves the address
 * unchanged and a pass never loads it back, so its watch reads no address and answers the consumer's URL.
 * @param page - The Puppeteer page object.
 * @param options - The declared screen, the consumer's URL, the signal and the clock. See WatchForProfilePickerOptions.
 * @returns The return address once the screen shows, or null when the signal ended the watch first.
 */
export async function watchForProfilePicker(page: Page, options: WatchForProfilePickerOptions): Promise<Nullable<string>> {

  const { clock = systemClock, declared: { picker }, signal, url } = options;

  let returnTo = url;

  // The watch has no ceiling of its own: the consumer's wait it races is what ends it, through the signal.
  const watch = await pollUntil({ cadenceMs: WATCH_CADENCE_MS, ceilingMs: Number.POSITIVE_INFINITY, clock, read: async (): Promise<boolean> => {

    if(picker.kind === "overlay") {

      return profilePickerShows(page, picker, clock);
    }

    // One address read decides whether the screen shows and, when it does not, becomes the return address.
    const current = readAddress(page);

    if(underAny(pathOf(current), [picker.path])) {

      return true;
    }

    returnTo = current ?? returnTo;

    return false;
  }, signal, until: (showing: boolean): boolean => showing });

  return (watch.status === "satisfied") ? returnTo : null;
}

/**
 * Runs a consumer's wait so that a site's profile selection screen showing during it is passed rather than waited out. A URL whose site declares no screen runs
 * the wait alone. Otherwise the wait races a watch for the screen:
 *
 * - The wait answering first stops the watch, and one read of the screen follows, because a wait can answer on an element the screen covers or just before a site
 *   routes to it. A screen showing there is passed and the wait runs again; otherwise the wait's answer is the answer.
 * - The screen showing first aborts the wait, whose rejection is discarded, passes the screen, and runs the wait again.
 * - The wait rejecting stops the watch and the rejection propagates.
 *
 * A pass that fails rejects with its ProfilePickerError. Once MAX_PASSES passes have run, the wait runs alone.
 * @param page - The Puppeteer page object.
 * @param options - The consumer's wait, its URL, its route back and the clock. See WaitPastProfilePickerOptions.
 * @returns The wait's answer.
 */
export async function waitPastProfilePicker<T>(page: Page, options: WaitPastProfilePickerOptions<T>): Promise<T> {

  const { clock = systemClock, navigate, url, wait } = options;
  const declared = getProfilePicker(url);

  if(!declared) {

    return wait(new AbortController().signal);
  }

  for(let passes = 0; passes < MAX_PASSES; passes++) {

    const waitController = new AbortController();
    const watchController = new AbortController();
    const waiting = wait(waitController.signal).then((value): RaceOutcome<T> => ({ kind: "wait", value }));
    const watching = watchForProfilePicker(page, { clock, declared, signal: watchController.signal, url })
      .then((returnTo): RaceOutcome<T> => ({ kind: "picker", returnTo: returnTo ?? url }));

    let outcome: RaceOutcome<T>;

    try {

      // eslint-disable-next-line no-await-in-loop -- Each race runs only once the pass before it has finished, and the next wait starts after it.
      outcome = await Promise.race([ waiting, watching ]);
    } finally {

      watchController.abort();
    }

    let returnTo = url;

    if(outcome.kind === "wait") {

      // eslint-disable-next-line no-await-in-loop -- The read follows the wait it checks.
      if(!await profilePickerShows(page, declared.picker, clock)) {

        return outcome.value;
      }
    } else {

      // The superseded wait rejects on its abort, which says nothing about the page.
      waitController.abort();
      void waiting.catch((): void => { /* Discarded. */ });

      returnTo = outcome.returnTo;
    }

    // eslint-disable-next-line no-await-in-loop -- A pass must finish before the wait runs again.
    const pass = await passProfilePicker(page, { clock, declared, navigate, returnTo });

    if(pass.kind === "failed") {

      throw pass.error;
    }
  }

  return wait(new AbortController().signal);
}
