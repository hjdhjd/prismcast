/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * overview.ts: The Overview tab for PrismCast: a dashboard of what is running, what needs attention and where to go next, its live cards built by the builders
 * the page renders them again with, around them the Streams card the status display fills, Connect a player and Shortcuts.
 */

import { CHANNELS_SUBTAB_GROUP, CONFIG_SUBTAB_GROUP, addressOf, helpAddress, subtabAddressOf } from "../tabGroups.shared.ts";
import { ICON_ADD, ICON_LOGIN, ICON_TAB_CONFIG, ICON_TAB_LOGS } from "../../kit/icons.ts";
import { OVERVIEW_PLACES, STREAMS_EMPTY_ROW, renderAttentionRows, renderGetStarted, renderOverviewStatus, renderPlayer, renderPlexPlayer, renderStreamsCount,
  renderSystemFacts } from "./overview.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../../utils/index.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { LoginAlertView } from "../loginAlert.shared.ts";
import type { MainTabId } from "../tabGroups.shared.ts";
import type { Markup } from "../../../utils/index.ts";
import type { OverviewFacts } from "./overviewFacts.shared.ts";
import type { OverviewView } from "./overview.shared.ts";
import type { SystemStatus } from "../../../streaming/statusEmitter.shared.ts";

/* The Overview reads top to bottom as questions in order: is anything wrong, what is playing, and where to go next. The status line and Get started lead,
 * then Needs attention, whose card holds the login alert's lines, which the login alert renders and the status display writes in place, above the rows the facts
 * and the system status raise, and shows while it holds any. Beneath them Streams and Shortcuts stand beside System and Connect a player, and a narrow window
 * stacks them in that order. The cards that follow the status stream are written into the places the shared builders name, Connect a player's Plex entry among
 * them, since HDHomeRun's settings apply while the page is open, and Shortcuts and Connect a player's Channels DVR entry are the server's alone, since nothing
 * they show changes while the page is open.
 */

/**
 * The Overview's render inputs: the address the page was reached at, the facts, the login alert's view and the system status a connecting page receives.
 */
export interface OverviewContentOptions {

  // The address the page was reached at, which Connect a player builds its addresses from.
  readonly baseUrl: string;

  // The Overview's facts.
  readonly facts: OverviewFacts;

  // The login alert's view, whose lines open Needs attention.
  readonly loginAlert: LoginAlertView;

  // The system status, with its uptime and memory read fresh.
  readonly system: SystemStatus;
}

// The Overview's shortcuts: the few destinations a person reaches for most, each with its glyph, its words and the line beneath them.
const SHORTCUTS: readonly { readonly href: string; readonly icon: Markup; readonly sub: string; readonly title: string }[] = [

  { href: addressOf("channels" satisfies MainTabId), icon: ICON_ADD, sub: "Browse what your services carry", title: "Add channels" },
  { href: subtabAddressOf(CHANNELS_SUBTAB_GROUP, "services"), icon: ICON_LOGIN, sub: "Rank them and log in", title: "Services and logins" },
  { href: subtabAddressOf(CONFIG_SUBTAB_GROUP, "settings"), icon: ICON_TAB_CONFIG, sub: "Preset, bitrate, frame rate", title: "Video quality" },
  { href: addressOf("logs" satisfies MainTabId), icon: ICON_TAB_LOGS, sub: "See what PrismCast is doing", title: "Logs" }
];

/**
 * Renders a section of the Overview: its heading, with what stands at the heading's end, and what it holds.
 * @param options - The section.
 * @param options.aside - What stands at the heading's end, empty for none.
 * @param options.body - What the section holds.
 * @param options.id - The id the heading carries, which names the section.
 * @param options.title - The heading's words.
 * @returns The section.
 */
function renderSection({ aside, body, id, title }: { aside: Markup; body: Markup; id: string; title: string }): Markup {

  return html("<section class=\"overview-section\" aria-labelledby=\"", escapeHtml(id), "\"><div class=\"overview-head\"><h2 id=\"", escapeHtml(id), "\">",
    escapeHtml(title), "</h2>", aside, "</div>", body, "</section>");
}

/**
 * Renders Connect a player: the playlist Channels DVR adds, and Plex's entry, in the place the page writes it into again as HDHomeRun's settings move.
 * @param options - The render's inputs.
 * @param options.baseUrl - The address the page was reached at.
 * @param options.facts - The Overview's facts, which carry HDHomeRun's port.
 * @returns Connect a player.
 */
function renderConnect({ baseUrl, facts }: { baseUrl: string; facts: OverviewFacts }): Markup {

  // Plex reaches PrismCast at the host the page was reached at, and a forwarded host the address cannot parse falls back on the configured one, as the base
  // address does for a host it lacks.
  const host = URL.parse(baseUrl)?.hostname ?? CONFIG.server.host;
  const playlist = { name: "playlist", value: baseUrl + "/playlist" } as const;
  const channelsDvr = renderPlayer({ address: playlist, how: html("Add as an M3U playlist, HLS format. <a href=\"", escapeHtml(helpAddress("add-to-channels-dvr")),
    "\">Show me how</a>"), name: "Channels DVR" });

  // The Plex entry's place is the entry's own box, so the hairline between adjacent entries divides them whether HDHomeRun is on or off.
  return html("<div class=\"card\"><div class=\"overview-connect\">", channelsDvr, "</div><div id=\"", OVERVIEW_PLACES.plex, "\" class=\"overview-connect\">",
    renderPlexPlayer({ host, port: facts.hdhrPort }), "</div></div>");
}

/**
 * Renders the Overview's shortcuts, side by side, each a card holding its glyph beside its words.
 * @returns The shortcuts.
 */
function renderShortcuts(): Markup {

  const shortcuts = SHORTCUTS.map(({ href, icon, sub, title }) => html("<a class=\"card overview-shortcut\" href=\"", escapeHtml(href), "\">",
    "<span class=\"overview-glyph overview-glyph-accent\" aria-hidden=\"true\">", icon, "</span><span><span class=\"overview-shortcut-title\">",
    escapeHtml(title), "</span><span class=\"overview-shortcut-sub\">", escapeHtml(sub), "</span></span></a>"));

  return html("<nav class=\"overview-shortcuts\" aria-label=\"Shortcuts\">", joinMarkup(shortcuts), "</nav>");
}

/**
 * Generates the Overview tab's content: the status line, Get started, Needs attention, Streams, Shortcuts, System and Connect a player.
 * @param options - The render's inputs. See OverviewContentOptions.
 * @returns HTML content for the Overview tab.
 */
export function generateOverviewContent({ baseUrl, facts, loginAlert, system }: OverviewContentOptions): Markup {

  const view: OverviewView = { facts, figuresInMarkup: true, logins: loginAlert.count, system, uptime: system.uptime };

  // The streams table the status display fills, which says no stream plays until the first one starts.
  const streams = html("<div id=\"streams-container\" class=\"card\"><table id=\"streams-table\" class=\"streams-table\"><tbody id=\"streams-tbody\">",
    STREAMS_EMPTY_ROW, "</tbody></table></div>");

  return joinMarkup([
    html("<div id=\"", OVERVIEW_PLACES.status, "\" tabindex=\"-1\">", renderOverviewStatus(view), "</div>"),
    html("<div id=\"", OVERVIEW_PLACES.getStarted, "\">", renderGetStarted(facts), "</div>"),
    html("<div id=\"overview-attention\" class=\"card overview-attention\"><div id=\"login-alert-lines\">", loginAlert.lines, "</div><div id=\"",
      OVERVIEW_PLACES.attention, "\">", renderAttentionRows(view), "</div></div>"),
    "<div class=\"overview-grid\">",
    html("<div class=\"overview-column\">", renderSection({ aside: html("<span id=\"", OVERVIEW_PLACES.streamsCount, "\">", renderStreamsCount(system), "</span>"),
      body: streams, id: "overview-streams-title", title: "Streams" }), renderSection({ aside: html(), body: renderShortcuts(), id: "overview-shortcuts-title",
      title: "Shortcuts" }), "</div>"),
    html("<div class=\"overview-column\">", renderSection({ aside: html(), body: html("<dl id=\"", OVERVIEW_PLACES.system, "\" class=\"card overview-system\">",
      renderSystemFacts(view), "</dl>"), id: "overview-system-title", title: "System" }), renderSection({ aside: html(), body: renderConnect({ baseUrl, facts }),
      id: "overview-connect-title", title: "Connect a player" }), "</div>"),
    "</div>"
  ], "\n");
}
