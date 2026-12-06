/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * piece.ts: A piece of Help as its section's module writes it, the inputs a piece reads as Help renders, and the builders of the steps, lists and tables
 * the pieces hold.
 */

import { escapeHtml, html, joinMarkup } from "../../../utils/index.ts";
import type { HelpPieceId } from "./outline.shared.ts";
import type { Markup } from "../../../utils/index.ts";
import { foxSignIn } from "../../../providers/foxone/signIn.ts";
import { getProviderModuleInfo } from "../../../browser/tuning/channelSelection.ts";

/* A piece is one task or one fact. Its text is markup built from static text, a bold label as the page's label and a term a reader types as code, and its links
 * name pieces by id, so a link to a piece that does not exist fails the compile. A field the list and the search read as plain text, the title, is a string
 * that Help escapes where it renders it.
 */

/**
 * A piece of Help.
 */
export interface HelpPiece {

  // What the piece says under its title: its paragraphs, steps, tables and lists, as markup.
  readonly body: Markup;

  // The piece its Next names, which names this piece as its Previous in turn.
  readonly next?: HelpPieceId;

  // The words of the piece's good-to-know note, which follow "Good to know.", absent for a piece without one.
  readonly note?: Markup;

  // The pieces its Related line names, in its order.
  readonly related: readonly HelpPieceId[];

  // The piece's title, which its heading, Help's list and every link to it show.
  readonly title: string;
}

/**
 * What a piece reads as Help renders.
 */
export interface HelpContext {

  // The address the page was reached at, which the playlist's address in a piece starts with.
  readonly baseUrl: string;
}

/**
 * The services a piece names by how their tunes go, each list sorted by name.
 */
export interface TuneServices {

  // The services with a guide whose later tunes go straight to the channel, less Fox One, which goes through its guide on every tune and has a row of its own.
  readonly guide: readonly string[];

  // The services whose every tune loads their whole player.
  readonly slow: readonly string[];
}

// The lists of names in a piece's sentences, with no comma before the last, as the pieces write them.
export const NAME_LISTS = { and: new Intl.ListFormat("en-GB", { type: "conjunction" }), or: new Intl.ListFormat("en-GB", { type: "disjunction" }) };

/**
 * Reads the services a piece names by how their tunes go, from the providers PrismCast tunes through, so a piece's list follows the providers.
 * @returns The services.
 */
export function readTuneServices(): TuneServices {

  const providers = getProviderModuleInfo();

  return {

    guide: providers.filter((provider) => !provider.noDirectTuneOptimization && (provider.slug !== foxSignIn.id)).map((provider) => provider.label).sort(),
    slow: providers.filter((provider) => provider.noDirectTuneOptimization).map((provider) => provider.label).sort()
  };
}

/**
 * Builds numbered steps.
 * @param items - Each step's words.
 * @returns The steps.
 */
export function steps(...items: readonly Markup[]): Markup {

  return html("<ol class=\"help-steps\">", joinMarkup(items.map((item) => html("<li>", item, "</li>"))), "</ol>");
}

/**
 * Builds a list.
 * @param items - Each item's words.
 * @returns The list.
 */
export function bullets(...items: readonly Markup[]): Markup {

  return html("<ul>", joinMarkup(items.map((item) => html("<li>", item, "</li>"))), "</ul>");
}

/**
 * Builds a table in the shared scroll box, which scrolls it sideways where it runs past the piece rather than widening the page.
 * @param head - The heading of each column.
 * @param rows - Each row's cells.
 * @returns The table.
 */
export function table(head: readonly string[], rows: readonly (readonly Markup[])[]): Markup {

  return html("<div class=\"table-scroll\"><table><tr>", joinMarkup(head.map((cell) => html("<th>", escapeHtml(cell), "</th>"))), "</tr>",
    joinMarkup(rows.map((row) => html("<tr>", joinMarkup(row.map((cell) => html("<td>", cell, "</td>"))), "</tr>"))), "</table></div>");
}
