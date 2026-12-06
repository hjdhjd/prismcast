/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.ts: The Overview's live cards on the page, with the bar's chips the facts raise: each written again, through the builders the server renders it with,
 * as the facts, the login alert and the system status move, the figures written into their places by their text, the running time counted on each second from
 * the uptime the status stream last carried, and Get started's Hide, which the browser keeps.
 */

import { OVERVIEW_FIGURES, OVERVIEW_PLACES, formatRunningFor, readOverviewFigures, renderAttentionRows, renderBarChips, renderGetStarted, renderOverviewStatus,
  renderPlexPlayer, renderStreamsCount, renderSystemFacts } from "../../routes/root/overview/overview.shared.ts";
import type { OverviewFigure, OverviewView } from "../../routes/root/overview/overview.shared.ts";
import { safeStorageGetFlag, safeStorageSetFlag } from "../kit/storage.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import { findCounterpart } from "../kit/focus.ts";
import { html } from "../../utils/rules/markup.shared.ts";
import { placeMarkup } from "../kit/dom.ts";

/* The server renders every card into the page it serves, and the page writes a card again only once its status stream has carried the facts and the system status,
 * which the snapshot it opens on carries together. Connect a player's Plex entry is written from the facts too, for the host the page was reached at, so a
 * change to HDHomeRun's settings reaches every open page. A card whose markup matches what its place last took is left as it stands, so an event that moves
 * nothing it shows moves no focus, and a card written again over the control that held the focus hands the focus to that control's counterpart by the kit's
 * rule a dialog's close reads too, the action alone counting here where no control carries every data- attribute the focused one carried. The figures
 * the status stream moves, how long PrismCast has run and its memory, stand in places of their own that the cards' markup leaves empty, so their moves write
 * no card again: each render writes every figure into its places by its text once it has placed the cards, a card written again for a change of its own
 * showing them at once, and the tick counts the running time on each second between events.
 */

// The key the browser keeps Get started's Hide under, which rule 4 of the saving model gives the browser: it says how the page looks, not what PrismCast does.
const GET_STARTED_HIDDEN_KEY = "prismcast-get-started-hidden";

// Milliseconds in a second, the unit the uptime arrives in.
const MILLISECONDS_PER_SECOND = 1000;

/**
 * How long PrismCast had run as the page last heard it: the seconds the status stream carried and the page's own instant of hearing them.
 */
export interface UptimeReading {

  // The page's instant of hearing it.
  readonly at: number;

  // How long PrismCast had run, in seconds.
  readonly seconds: number;
}

/**
 * What the page renders the Overview's live cards from: the view the server renders them from, its facts and system status each null until the status stream
 * first carries it, the login count as it stands, and in place of the uptime's seconds how long PrismCast had run as the page last heard it. The page's render
 * never carries the figures in its markup, so that member is left out.
 */
export type OverviewReadings = { readonly [Key in "facts" | "system"]: Nullable<OverviewView[Key]> } & Pick<OverviewView, "logins"> & {

  readonly uptime: Nullable<UptimeReading>;
};

// The markup each place last took from the page, so a render that would write it again leaves the place as it stands.
const placed = new WeakMap<Element, Markup>();

/**
 * Counts a figure of seconds the server sent on to an instant: the seconds the page heard plus the page's own time between hearing them and the instant, so the
 * count follows the page's clock from the moment it heard the figure and never compares that clock with a time the server sent. How long PrismCast has run and
 * how long each stream has run are each counted by this rule.
 * @param reading - The reading.
 * @param reading.at - The page's instant of hearing the figure, in milliseconds.
 * @param reading.now - The instant counted to, in milliseconds.
 * @param reading.seconds - The figure the page heard, in seconds.
 * @returns The figure counted on to the instant, in seconds.
 */
export function countHeardSeconds({ at, now, seconds }: { readonly at: number; readonly now: number; readonly seconds: number }): number {

  return seconds + ((now - at) / MILLISECONDS_PER_SECOND);
}

// Reads how long PrismCast has run, counted on from the uptime the page last heard through countHeardSeconds.
function readUptime({ at, seconds }: UptimeReading): number {

  return countHeardSeconds({ at, now: Date.now(), seconds });
}

// Writes a card into its place unless the place already holds that markup, handing the focus a control inside the place held to its counterpart in the new card,
// found by the kit's rule with the action alone counting, so the focus Get started's Log in held moves to the Log in the card writes for another service.
function place(document: Document, id: string, markup: Markup): void {

  const element = document.getElementById(id);

  if(!element || (placed.get(element) === markup)) {

    return;
  }

  const active = document.activeElement;
  const held = (active && element.contains(active)) ? active : null;

  placeMarkup(element, markup);
  placed.set(element, markup);

  if(held) {

    findCounterpart(held, { actionAlone: true, within: [element] })?.focus({ preventScroll: true });
  }
}

// Writes a figure's words into every place that shows it, by its text, where the words have moved.
function writeFigure(document: Document, figure: OverviewFigure, words: string): void {

  for(const element of document.querySelectorAll("." + OVERVIEW_FIGURES[figure])) {

    if(element.textContent !== words) {

      element.textContent = words;
    }
  }
}

// Whether this browser hid Get started.
function isGetStartedHidden(): boolean {

  return safeStorageGetFlag(GET_STARTED_HIDDEN_KEY);
}

/**
 * Writes the Overview's live cards from what the status stream has carried: the status line, Get started unless this browser hid it, the rows of Needs attention
 * beside the login alert's lines, the Streams count, the System card and Connect a player's Plex entry, and the bar's chips the facts raise, which every tab
 * shows, and then the figures into their places by their text. Nothing is written until the stream has carried the facts and the system status.
 * @param document - The page.
 * @param readings - What the cards read.
 */
export function renderOverview(document: Document, { facts, logins, system, uptime }: OverviewReadings): void {

  if(!facts || !system) {

    return;
  }

  const view = { facts, figuresInMarkup: false, logins, system, uptime: uptime ? readUptime(uptime) : 0 };
  const figures = readOverviewFigures(view);

  place(document, OVERVIEW_PLACES.status, renderOverviewStatus(view));
  place(document, OVERVIEW_PLACES.getStarted, isGetStartedHidden() ? html() : renderGetStarted(facts));
  place(document, OVERVIEW_PLACES.attention, renderAttentionRows(view));
  place(document, OVERVIEW_PLACES.streamsCount, renderStreamsCount(system));
  place(document, OVERVIEW_PLACES.system, renderSystemFacts(view));
  place(document, OVERVIEW_PLACES.plex, renderPlexPlayer({ host: document.location.hostname, port: facts.hdhrPort }));
  place(document, OVERVIEW_PLACES.barChips, renderBarChips(facts));
  writeFigure(document, "memory", figures.memory);
  writeFigure(document, "uptime", figures.uptime);
}

/**
 * Writes how long PrismCast has run into every place that shows it, counted on from the uptime the page last heard, where the words have moved.
 * @param document - The page.
 * @param uptime - How long PrismCast had run as the page last heard it, or null before the status stream has carried it.
 */
export function tickOverview(document: Document, uptime: Nullable<UptimeReading>): void {

  if(!uptime) {

    return;
  }

  writeFigure(document, "uptime", formatRunningFor(readUptime(uptime)));
}

/**
 * Hides Get started in this browser for good, the press's answer being the card gone, and hands the focus the Hide held to the status line above it.
 * @param document - The page.
 */
export function hideGetStarted(document: Document): void {

  safeStorageSetFlag(GET_STARTED_HIDDEN_KEY, true);
  place(document, OVERVIEW_PLACES.getStarted, html());
  document.getElementById(OVERVIEW_PLACES.status)?.focus({ preventScroll: true });
}

/**
 * Removes Get started as the page starts, before its first paint, when this browser hid it, since the server renders it for every browser.
 * @param document - The page.
 */
export function applyGetStartedHidden(document: Document): void {

  if(isGetStartedHidden()) {

    place(document, OVERVIEW_PLACES.getStarted, html());
  }
}
