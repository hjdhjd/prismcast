/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.shared.ts: The channel editor's tabs, the words its Sources tab derives from its rows, the markup of the lines beneath a source's name, and the marks the
 * Sources tab's view carries, which the server renders and the page reads and rewrites as the rows change, and the words a channel with no available sources
 * shows, which the server's channel table and the page's Browse read too and Help's guide to a channel's sources quotes.
 */

import type { TabBarNames, TabGroup } from "../../root/tabGroups.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../../utils/rules/markup.shared.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../../types/common.shared.ts";
import type { SourceBand } from "../../../config/services/health/health.shared.ts";
import { plural } from "../../../utils/rules/words.shared.ts";

/**
 * The channel editor's tabs: their ids in the order the bar shows them and the names its tab bar's markup carries, which the server's editor writes and the
 * stylesheet and the page's editor read, the attribute the form records the tab it shows in, by which the stylesheet shows that tab's panel and the page reads
 * the tab back, and the prefix that opens each tab's id, which the server's editor hands its tab bar and the page's Sources rows read the Sources tab's id by.
 */
export const EDITOR_TABS = {

  attribute: "data-editor-tab",
  buttonAttribute: "data-editor-tab",
  buttonClass: "channel-editor-tab",
  ids: [ "details", "sources" ],
  panelClass: "channel-editor-panel",
  panelPrefix: "edit-panel-",
  tabPrefix: "edit-tab-"
} as const satisfies Pick<TabGroup, "attribute" | "ids"> & TabBarNames & { readonly tabPrefix: string };

/**
 * A tab of the channel editor.
 */
export type EditorTab = (typeof EDITOR_TABS.ids)[number];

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
 * The marks the Sources tab's view carries: the class a row takes while its switch is off, and the attribute the list takes while automatic ranking is off for a
 * channel with a list saved, by which the stylesheet dims the anchor toggles, since an anchor then moves nothing. The server's render writes each, and the page's
 * refresh toggles each by the same rule as the rows change.
 */
export const SOURCES_VIEW_MARKS = {

  rankingOff: "data-ranking-off",
  rowOff: "source-row-off"
} as const;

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
        plural(hours, "more hour") + "." }];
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
 * The label a channel with no source a tune could try shows in the Sources tab's Details summary, the channel table's Sources cell and Browse's switch state.
 * The Services panel's example line keeps words of its own, because it names another state, no visible channel to show.
 */
export const NO_SOURCES_LABEL = "No available sources";

/**
 * The sentence that says why a channel has no source a tune could try when none of its services is on the list, which its Sources tab's Next Tune Tries and its
 * health icon show.
 */
export const NO_SOURCES_SENTENCE = "None of this channel's services is on your list, so it has no available sources.";

/**
 * The sentence the Sources tab's Next Tune Tries shows when the channel's every source is switched off, which Help's guide to a channel's sources quotes.
 */
export const SOURCES_OFF_SENTENCE = "Nothing. Every source is off, so this channel has no available sources and leaves your playlist.";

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
  const nextTune = (rowCount > 0) ? SOURCES_OFF_SENTENCE : NO_SOURCES_SENTENCE;

  return { ...words, nextTune, summary: NO_SOURCES_LABEL };
}
