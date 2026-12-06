/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * help.ts: Help, the one home of PrismCast's documentation: the list of its sections with the search over its pieces, its home, and each piece under the title,
 * the crumb and the note, Related line and Previous and Next every piece shares.
 */

import { ACTIONS, actionAttribute } from "../../kit/clientActions.shared.ts";
import { HELP_HOME, HELP_PIECE_IDS, HELP_SECTIONS } from "./outline.shared.ts";
import { HELP_PIECE_GROUP, helpAddress, panelIdOf } from "../tabGroups.shared.ts";
import type { HelpContext, HelpPiece } from "./piece.ts";
import type { HelpPieceId, HelpSectionId } from "./outline.shared.ts";
import { ICON_HEALTH, ICON_TAB_API, ICON_TAB_CHANNELS, ICON_TAB_LOGS, ICON_TAB_OVERVIEW } from "../../kit/icons.ts";
import { escapeHtml, html, joinMarkup } from "../../../utils/index.ts";
import type { Markup } from "../../../utils/index.ts";
import { generateApiReferenceBlocks } from "./apiReference.ts";
import { getStartedPieces } from "./getStarted.ts";
import { guidePieces } from "./guides.ts";
import { referencePieces } from "./reference.ts";
import { troubleshootingPieces } from "./troubleshooting.ts";

/* Help is one list on the left and one view on the right: its home, or a piece. Each entry of the list, each line of the home and each link a piece makes is a link
 * to its piece's address, which the page's link handler opens as it opens any view, so Help writes no address of its own and a piece's address opens it from a
 * bookmark, Back or a link anywhere in the interface alike. Every piece's heading carries the piece's id, so an address naming the id alone, an API Reference
 * section's address among them, opens it as the address of an element does. The stylesheet shows the view the root element selects, and at a phone's width it
 * shows the list on the home and the piece alone with a way back to it everywhere else.
 */

// Each section's glyph in Help's list.
const SECTION_ICONS: Readonly<Record<HelpSectionId, Markup>> = {

  api: ICON_TAB_API,
  "get-started": ICON_TAB_CHANNELS,
  guides: ICON_TAB_OVERVIEW,
  reference: ICON_TAB_LOGS,
  troubleshooting: ICON_HEALTH
};

// The pieces Help's home lists: the path from a fresh install to a first channel, then the troubles met most often.
const HOME_PATH: readonly HelpPieceId[] = [ "what-you-need", "choose-services", "add-to-channels-dvr", "add-to-plex" ];
const HOME_TROUBLES: readonly HelpPieceId[] = [ "keeps-asking-to-log-in", "first-tune-slow", "channel-not-found" ];

/**
 * Renders a link to a piece, which names it by its title.
 * @param id - The piece's id.
 * @param piece - The piece.
 * @param className - The link's class.
 * @returns The link.
 */
function renderLink(id: HelpPieceId, piece: HelpPiece, className: string): Markup {

  return html("<a class=\"", escapeHtml(className), "\" href=\"", escapeHtml(helpAddress(id)), "\">", escapeHtml(piece.title), "</a>");
}

/**
 * Renders Help's list: the search over the pieces, then each section a disclosure holding its groups, each group its pieces, and the line that says the search
 * found nothing. The list takes the focus a switch to Help's home hands on, since it shows on the home at every width.
 * @param pieceOf - Reads a piece by its id.
 * @returns The list.
 */
function renderList(pieceOf: (id: HelpPieceId) => HelpPiece): Markup {

  const sections = HELP_SECTIONS.map((section) => html("<details class=\"help-section\" data-help-section=\"", section.id, "\"><summary>",
    "<span class=\"help-section-icon\" aria-hidden=\"true\">", SECTION_ICONS[section.id], "</span>", escapeHtml(section.title), "</summary>",
    joinMarkup(section.groups.map((group) => html("<div class=\"help-group\">",
      (group.title === null) ? "" : html("<h3 class=\"help-group-title\">", escapeHtml(group.title), "</h3>"),
      joinMarkup(group.pieces.map((id) => html("<a class=\"help-topic\" href=\"", escapeHtml(helpAddress(id)), "\" data-help-piece=\"", id, "\">",
        escapeHtml(pieceOf(id).title), "</a>"))), "</div>"))), "</details>"));

  return html("<nav class=\"help-list\" aria-label=\"Help\" tabindex=\"-1\">",
    "<input type=\"search\" id=\"help-search\" class=\"form-input help-search\" placeholder=\"Search Help\" aria-label=\"Search Help\" autocomplete=\"off\">",
    joinMarkup(sections), "<p class=\"help-no-match\" hidden>Nothing in Help matches your search.</p></nav>");
}

/**
 * Renders Help's home: the path through Get Started, numbered, and the troubles met most often, which end with a way to every troubleshooting piece.
 * @param pieceOf - Reads a piece by its id.
 * @returns The home.
 */
function renderHome(pieceOf: (id: HelpPieceId) => HelpPiece): Markup {

  const path = HOME_PATH.map((id, index) => html("<li><a href=\"", escapeHtml(helpAddress(id)), "\"><span class=\"help-path-step\" aria-hidden=\"true\">",
    index + 1, "</span>", escapeHtml(pieceOf(id).title), "</a></li>"));
  const troubles = HOME_TROUBLES.map((id) => html("<li>", renderLink(id, pieceOf(id), "help-home-link"), "</li>"));

  return html("<article id=\"", escapeHtml(panelIdOf(HELP_PIECE_GROUP, HELP_HOME)), "\" class=\"help-piece help-home\">",
    "<p class=\"help-lead\">Short answers, a few steps each.</p><div class=\"help-home-cols\">",
    "<section aria-labelledby=\"help-home-start\"><h2 id=\"help-home-start\" class=\"help-home-title\">Start here</h2><ol class=\"card help-path\">",
    joinMarkup(path), "</ol></section>",
    "<section aria-labelledby=\"help-home-trouble\"><h2 id=\"help-home-trouble\" class=\"help-home-title\">Having trouble?</h2><ul class=\"card help-troubles\">",
    joinMarkup(troubles), "<li><button type=\"button\" class=\"help-home-link\" ", actionAttribute("click", ACTIONS.showHelpSection),
    " data-help-section=\"troubleshooting\">All troubleshooting</button></li></ul></section></div></article>");
}

/**
 * Renders a piece under the title, the crumb and the note, Related line and Previous and Next every piece shares: the way back to Help's home, the crumb
 * naming its section and group, its title, what it says, its note, the pieces it relates to, and the pieces before and after it in its sequence.
 * @param options - The piece.
 * @param options.crumb - The section, and the group where its section has several.
 * @param options.id - The piece's id.
 * @param options.piece - The piece.
 * @param options.pieceOf - Reads a piece by its id.
 * @param options.previous - The piece whose Next names this one, if any.
 * @returns The piece.
 */
function renderPiece({ crumb, id, piece, pieceOf, previous }: { crumb: string; id: HelpPieceId; piece: HelpPiece; pieceOf: (id: HelpPieceId) => HelpPiece;
  previous: HelpPieceId | undefined; }): Markup {

  const note = piece.note ? html("<div class=\"card help-note\"><p><strong>Good to know.</strong> ", piece.note, "</p></div>") : "";
  const related = (piece.related.length > 0) ? html("<p class=\"help-related\"><span class=\"help-related-label\">Related</span>",
    joinMarkup(piece.related.map((each) => renderLink(each, pieceOf(each), "help-related-link"))), "</p>") : "";
  const pager = (previous ?? piece.next) ? html("<nav class=\"help-pager\" aria-label=\"", escapeHtml(crumb), "\">",
    previous ? html("<a class=\"help-previous\" href=\"", escapeHtml(helpAddress(previous)), "\"><span class=\"help-pager-label\">Previous</span>",
      escapeHtml(pieceOf(previous).title), "</a>") : "",
    piece.next ? html("<a class=\"help-next\" href=\"", escapeHtml(helpAddress(piece.next)), "\"><span class=\"help-pager-label\">Next</span>",
      escapeHtml(pieceOf(piece.next).title), "</a>") : "", "</nav>") : "";

  return html("<article id=\"", escapeHtml(panelIdOf(HELP_PIECE_GROUP, id)), "\" class=\"help-piece\" aria-labelledby=\"", id, "\">",
    "<a class=\"help-back\" href=\"", escapeHtml(helpAddress(HELP_HOME)), "\">Help</a>", "<p class=\"help-crumb\">", escapeHtml(crumb), "</p>",
    "<h2 id=\"", id, "\" class=\"help-title\" tabindex=\"-1\">", escapeHtml(piece.title), "</h2>", "<div class=\"help-body\">", piece.body, "</div>", note,
    related, pager, "</article>");
}

/**
 * Generates the Help tab's content: its list, its home and every piece, in the order its list shows them.
 * @param context - What the pieces read as Help renders.
 * @returns HTML content for the Help tab.
 * @throws An Error naming a piece the outline lists and no section's module writes.
 */
export function generateHelpContent(context: HelpContext): Markup {

  const pieces = new Map<string, HelpPiece>([ ...Object.entries(getStartedPieces(context)), ...Object.entries(guidePieces()),
    ...Object.entries(troubleshootingPieces()), ...Object.entries(referencePieces()),
    ...generateApiReferenceBlocks().map(({ body, id, title }): [ string, HelpPiece ] => [ id, { body, related: [], title } ]) ]);

  const pieceOf = (id: HelpPieceId): HelpPiece => {

    const piece = pieces.get(id);

    if(!piece) {

      throw new Error("Help's outline lists the piece " + id + ", which no section writes.");
    }

    return piece;
  };

  // A piece's Previous is the piece whose Next names it, so each sequence is written once, by its Next.
  const previousOf = new Map(HELP_PIECE_IDS.flatMap((id) => {

    const { next } = pieceOf(id);

    return next ? [[ next, id ] as const] : [];
  }));

  const views = HELP_SECTIONS.flatMap((section) => section.groups.flatMap((group) => group.pieces.map((id) => renderPiece({

    crumb: (group.title === null) ? section.title : (section.title + " · " + group.title),
    id,
    piece: pieceOf(id),
    pieceOf,
    previous: previousOf.get(id)
  }))));

  return html("<div class=\"help\">", renderList(pieceOf), "<div class=\"help-pane\">", renderHome(pieceOf), joinMarkup(views), "</div></div>");
}
