/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamLimit.ts: The stream limit screen watch, which ends a tune at once on a service showing that the account plays no more streams.
 */

import { evaluateWithAbort, pollUntil } from "../../utils/index.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Page } from "puppeteer-core";
import { WATCH_CADENCE_MS } from "./profilePicker.ts";
import { systemClock } from "homebridge-plugin-utils";

/* A service that limits how many streams an account plays at once shows a screen in the player's place when a tune passes that limit, and nothing a tune waits
 * for or retries on that service plays until one of the account's streams ends. A provider that knows a sentence its screen renders declares it (a
 * ProviderModule's streamLimit), and a tune on its site watches for that sentence beside its video wait and reads it once more when the tune fails, so a tune at
 * the limit fails within a read of the screen showing rather than at the end of its video wait.
 *
 * The read is the page's shown text, document.body.innerText, because a sentence a page carries hidden, in a template or a screen it has not shown, would fail a
 * tune that is not at its limit. Reading the shown text makes the browser lay out the page on every read, a cost only the tunes of a provider that declares a
 * screen pay, at the watch's cadence for as long as the video wait runs.
 *
 * A tune the screen stopped raises a StreamLimitError, which every layer between the tune and its stream passes through untouched: the cached watch URL is kept,
 * because the screen stands in front of every URL on the service, and no guide retry runs, because the guide route would meet the same screen.
 */

/**
 * Raised by a tune a service's stream limit screen stopped. Its message names the service. A retry on that service meets the same screen until one of the
 * account's streams ends, so every layer between the tune and its stream passes this through untouched.
 */
export class StreamLimitError extends Error {

  public constructor(label: string) {

    super("Tune failed: " + label + " is at its stream limit.");
    this.name = "StreamLimitError";
  }
}

/**
 * Options for watchForStreamLimit().
 */
export interface WatchForStreamLimitOptions {

  // The clock the watch's cadence and each read's bound run on. Defaults to the system clock.
  readonly clock?: Clock;

  // The sentence the service's limit screen renders.
  readonly screenText: string;

  // Ends the watch, which otherwise reads until the screen shows.
  readonly signal: AbortSignal;
}

/**
 * In-page read of whether the page's shown text holds a sentence. The answer is an object rather than a bare boolean, because a page double answers an evaluate
 * it does not recognize with a bare value, so a double that does not know this read reports no screen.
 *
 * This function crosses the page.evaluate boundary by source serialization, so it is self-contained: it references only its argument and the page's document
 * global. Exported so unit tests can run it against a synthetic DOM and page doubles can answer it by name.
 * @param screenText - The sentence the limit screen renders.
 * @returns Whether the page shows the sentence.
 */
export function readStreamLimitScreen(screenText: string): { present: boolean } {

  return { present: document.body.innerText.includes(screenText) };
}

/**
 * Reads once whether the page shows a service's stream limit screen, under the bound every page call takes. Only an answer whose present field is exactly true
 * counts, and a read that fails, on a page that navigated or closed mid-read, counts as no screen, leaving the tune's own next step to meet that page.
 * @param page - The Puppeteer page object.
 * @param screenText - The sentence the limit screen renders.
 * @param clock - The clock the read's bound runs on. Defaults to the system clock.
 * @returns True when the screen shows.
 */
export async function streamLimitShows(page: Page, screenText: string, clock: Clock = systemClock): Promise<boolean> {

  try {

    const read: unknown = await evaluateWithAbort(page, readStreamLimitScreen, [screenText], { clock });

    return (typeof read === "object") && (read !== null) && ((read as { present?: unknown }).present === true);
  } catch {

    return false;
  }
}

/**
 * Watches the page for a service's stream limit screen until it shows or the signal ends the watch, one read per cadence.
 * @param page - The Puppeteer page object.
 * @param options - The screen's sentence, the signal and the clock. See WatchForStreamLimitOptions.
 * @returns True once the screen shows, or false when the signal ended the watch first.
 */
export async function watchForStreamLimit(page: Page, options: WatchForStreamLimitOptions): Promise<boolean> {

  const { clock = systemClock, screenText, signal } = options;

  // The watch has no ceiling of its own: the video wait it races is what ends it, through the signal.
  const watch = await pollUntil({ cadenceMs: WATCH_CADENCE_MS, ceilingMs: Number.POSITIVE_INFINITY, clock,
    read: async (): Promise<boolean> => streamLimitShows(page, screenText, clock), signal, until: (showing: boolean): boolean => showing });

  return watch.status === "satisfied";
}
