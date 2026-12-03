/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ui.ts: The page wrapper every server-rendered page of PrismCast shares, and the landing page's main tab buttons and panels.
 */
import { ICON_TAB_CHANNELS, ICON_TAB_CONFIG, ICON_TAB_HELP, ICON_TAB_LOGS, ICON_TAB_OVERVIEW } from "./icons.ts";
import type { MainTabId, TabEntry } from "./root/tabGroups.shared.ts";
import { escapeHtml, html, joinMarkup } from "../utils/index.ts";
import { ACTIONS } from "./clientActions.shared.ts";
import { APPLE_TOUCH_SIZES } from "./assets.ts";
import { MAIN_TAB_GROUP } from "./root/tabGroups.shared.ts";
import type { Markup } from "../utils/index.ts";

// Each main tab's icon by the tab's id, which its button holds ahead of its label and the phone's tab bar alone shows. The table names every main tab.
const TAB_ICONS: ReadonlyMap<string, Markup> = new Map(Object.entries({

  channels: ICON_TAB_CHANNELS,
  config: ICON_TAB_CONFIG,
  help: ICON_TAB_HELP,
  logs: ICON_TAB_LOGS,
  overview: ICON_TAB_OVERVIEW
} satisfies Readonly<Record<MainTabId, Markup>>));

/**
 * Generates a main tab button HTML element. The category is escaped into the button's attributes, and the label is markup the caller builds, which the button
 * holds as it stands. The button renders unselected, because the selection lives on the root element: the stylesheet marks the selected button from there, and the
 * page's tabs set its aria-selected and tabindex. Its press runs the main tab switch through the page's action dispatcher. A main tab's button holds its icon ahead
 * of its label, found by the tab's id and hidden from a screen reader, which names the button by its label.
 * @param category - The category identifier for the tab.
 * @param label - The display label for the tab, as markup.
 * @param hasError - Whether to show an error indicator on the tab.
 * @returns HTML string for the tab button.
 */
export function generateTabButton(category: string, label: Markup, hasError = false): Markup {

  const errorClass = hasError ? " has-error" : "";
  const escapedCategory = escapeHtml(category);
  const icon = TAB_ICONS.get(category);

  return html("<button type=\"button\" class=\"tab-btn", errorClass, "\" data-category=\"", escapedCategory,
    "\" role=\"tab\" aria-selected=\"false\" aria-controls=\"", escapeHtml(MAIN_TAB_GROUP.panelPrefix + category), "\" tabindex=\"-1\" data-click-action=\"",
    ACTIONS.switchMainTab, "\">",
    (icon === undefined) ? "" : html("<span class=\"tab-icon\" aria-hidden=\"true\">", icon, "</span>"), label, "</button>");
}

/**
 * Generates a tab panel container HTML element, which opens with its tab's title, the tab's own label, escaped. The stylesheet shows the panel while the root
 * element selects its tab.
 * @param tab - The tab: its id, which names the panel, and its label, which titles it.
 * @param content - The HTML content of the panel.
 * @returns HTML for the tab panel.
 */
export function generateTabPanel({ id, label }: TabEntry, content: Markup): Markup {

  return html("<div id=\"", escapeHtml(MAIN_TAB_GROUP.panelPrefix + id), "\" class=\"tab-panel\" role=\"tabpanel\"><h1 class=\"tab-title\">", escapeHtml(label),
    "</h1>", content, "</div>");
}

/**
 * Generates the common page wrapper HTML structure with head and body, the head linking the page's stylesheet. The title and the stylesheet's address are
 * escaped.
 * @param title - The page title.
 * @param stylesheet - The address of the page's stylesheet, which carries the theme's declarations ahead of the page's rules.
 * @param bodyContent - HTML content for the body.
 * @param headTags - Optional markup for the head, the tags that run the page's entry: its preload links and its module tag, which apply the browser's theme
 *   choice and the page's other load-time state before the first paint.
 * @returns Complete HTML document.
 */
export function generatePageWrapper(title: string, stylesheet: string, bodyContent: Markup, headTags: Markup = html()): Markup {

  return joinMarkup([
    "<!DOCTYPE html>",
    "<html lang=\"en\">",
    "<head>",
    "<meta charset=\"UTF-8\">",
    "<meta name=\"viewport\" content=\"width=device-width, initial-scale=1.0\">",
    "<meta name=\"color-scheme\" content=\"light dark\">",
    html("<title>", escapeHtml(title), "</title>"),

    // The brand's icons: the multi-size favicon and the scalable one, an Apple touch icon at each size a device asks for, and the web manifest that lists the
    // installable app's icons.
    "<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"16x16 32x32 48x48 64x64 128x128 256x256\">",
    "<link rel=\"icon\" href=\"/favicon.svg\" type=\"image/svg+xml\" sizes=\"any\">",
    ...APPLE_TOUCH_SIZES.map((size) => html("<link rel=\"apple-touch-icon\" sizes=\"", escapeHtml(size), "\" href=\"/apple-touch-icon-", escapeHtml(size),
      ".png\">")),
    "<link rel=\"manifest\" href=\"/manifest.webmanifest\">",

    // The page's entry and its stylesheet each hold the first paint, the entry until it has run, so the first frame already draws the stored theme and the page's
    // other load-time state in the page's own look.
    ...(headTags ? [headTags] : []),
    html("<link rel=\"stylesheet\" href=\"", escapeHtml(stylesheet), "\">"),
    "</head>",
    "<body>",
    bodyContent,
    "</body>",
    "</html>"
  ], "\n");
}
