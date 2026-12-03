/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.shared.ts: The words the channel editor's Sources tab derives from its rows, and the markup of the lines beneath a source's name, which the server renders
 * and the page rewrites as the rows change.
 */
import { escapeHtml, html, joinMarkup } from "../../../utils/markup.shared.ts";
import type { Markup } from "../../../utils/markup.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import type { SourceBand } from "../../../config/health.shared.ts";

/**
 * The mark of a line beneath a source's name, the meaning its sentence carries: up for a line saying the ranking placed the source above another, down for one
 * saying a tune tries the source last, after the others or that it failed its tries, and held for one saying it is anchored.
 */
export type SourceLineMark = "down" | "held" | "up";

/**
 * A line beneath a source's name: one sentence, or sentences that carry one meaning, with the mark of that meaning, which a fact of the source itself carries none
 * of.
 */
export interface SourceLine {

  // The line's mark, null for a fact of the source itself.
  readonly mark: Nullable<SourceLineMark>;

  // The line's words.
  readonly text: string;
}

/**
 * The attribute a line names its mark by, which the stylesheet draws the mark from.
 */
export const SOURCE_LINE_MARK_ATTRIBUTE = "data-mark";

/**
 * Renders the lines beneath a source's name, each an element of its own carrying its mark, in the order given. The server renders a row's lines with this function
 * and the page renders a row's lines of its band and its anchor again with it as its toggle moves, so a line's markup has this one home.
 * @param lines - The lines.
 * @returns The lines' HTML, empty for no line.
 */
export function generateSourceLines(lines: readonly SourceLine[]): Markup {

  return joinMarkup(lines.map(({ mark, text }) => html("<div class=\"source-line\"", (mark === null) ? "" : html(" ", SOURCE_LINE_MARK_ATTRIBUTE, "=\"",
    escapeHtml(mark), "\""), ">", escapeHtml(text), "</div>")));
}

/**
 * Words what a source's row says of its band and its anchor under automatic ranking, a line for each meaning: a shaky source's one failure, a failing source's
 * count with how long the ranking tries it after the others, each a line marked down, and an anchored source's place, which the ranking leaves it in, a line
 * marked held, so an anchored failing source states its failures on one line and its anchor on the next. The anchor's line names the Services tab while the
 * row's anchor is its service's. The server words each row with this function and the page words a row again with it as its toggle moves, so each sentence and
 * its mark are stated here alone.
 * @param options - What the words derive from.
 * @param options.anchored - Whether the row's source is anchored.
 * @param options.band - The source's band, healthy for a channel the ranking does not order.
 * @param options.failures - The failures that set the band.
 * @param options.hours - The whole hours left of a failing band's hold on the source.
 * @param options.service - Whether the source's service is anchored on the Services tab.
 * @returns The lines, none for a healthy source no anchor holds.
 */
export function rankingDetail({ anchored, band, failures, hours, service }: { readonly anchored: boolean; readonly band: SourceBand; readonly failures: number;
  readonly hours: number; readonly service: boolean; }): SourceLine[] {

  const anchor: SourceLine[] = anchored ?
    [{ mark: "held", text: (service ? "Anchored on the Services tab." : "Anchored.") + " Automatic ranking leaves it in this place." }] : [];

  switch(band) {

    case "failing": {

      const failed = "Failed its last " + String(failures) + " tries.";

      return anchored ? [ { mark: "down", text: failed }, ...anchor ] : [{ mark: "down", text: failed + " Automatic ranking tries it after the others for up to " +
        ((hours === 1) ? "1 more hour" : String(hours) + " more hours") + "." }];
    }

    case "healthy": {

      return anchor;
    }

    case "shaky": {

      return [ { mark: "down", text: "Failed its last try." }, ...anchor ];
    }
  }
}

/**
 * Words what the Sources tab derives from its rows. The server renders them with the form and the page rewrites them as the rows change, so both read this one function.
 * @param options - What the words derive from.
 * @param options.following - Whether the channel follows the service list.
 * @param options.labels - The names of the sources a tune walks, in order.
 * @param options.ranked - Whether automatic ranking orders the channel's sources, which then tie on the order the mode line names.
 * @param options.rowCount - How many sources the tab lists.
 * @returns The words.
 */
export function sourcesViewWords({ following, labels, ranked, rowCount }: { readonly following: boolean; readonly labels: readonly string[]; readonly ranked: boolean;
  readonly rowCount: number; }): { mode: string; nextTune: string; summary: string; tab: string } {

  const words = {

    mode: following ? (ranked ? "PrismCast ranks this channel's sources automatically and uses your service order where they tie." :
      "This channel follows your service order.") : (ranked ? "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie." :
      "This channel has its own order."),
    tab: "Sources (" + String(rowCount) + ")"
  };

  if(labels.length > 0) {

    return { ...words, nextTune: labels.join(" → "), summary: labels.join(", then ") };
  }

  // With no row at all every source sits on a service the list leaves out, and the switches cannot be why nothing is left.
  const nextTune = (rowCount > 0) ? "Nothing. Every source is off, so this channel has no available sources and leaves your playlist." :
    "None of this channel's services is on your list, so it has no available sources.";

  return { ...words, nextTune, summary: "No available sources" };
}
