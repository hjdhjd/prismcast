/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageWrapper.ts: The page wrapper every server-rendered page of PrismCast shares, and the markup of every tab bar of the landing page: the one description a bar and its
 * panels render from, and the main tab bar's.
 */

import { ACTIONS, actionAttribute } from "./clientActions.shared.ts";
import { ICON_TAB_CHANNELS, ICON_TAB_CONFIG, ICON_TAB_HELP, ICON_TAB_LOGS, ICON_TAB_OVERVIEW } from "./icons.ts";
import { MAIN_TABS, MAIN_TAB_GROUP, panelIdOf } from "../root/tabGroups.shared.ts";
import type { MainTabId, TabBarNames, TabEntry } from "../root/tabGroups.shared.ts";
import { PAGE_BACKGROUND_TOKEN, themeColorHex } from "./theme.ts";
import { THEME_CHOICE, THEME_COLOR_MODE_ATTRIBUTE, themeModeQuery } from "./theme.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/index.ts";
import { APPLE_TOUCH_SIZES } from "../endpoints/assets.ts";
import type { ActionName } from "./clientActions.shared.ts";
import type { Markup } from "../../utils/index.ts";
import type { Nullable } from "../../types/index.ts";

/**
 * A tab as its bar renders it: the id its bar's attribute, its own id and its panel's carry, its label, markup the caller builds, which the tab holds as it
 * stands, and a class its panel carries beside the bar's panel class, for a stylesheet that tells the bar's panels apart.
 */
export interface TabMarkup {

  readonly id: string;
  readonly label: Markup;
  readonly panelClass?: string;
}

/**
 * A tab bar as the server renders it and its panels. The bar and each panel render from this one description, so a tab's id, the panel it controls and the tab
 * that panel names stay in step. A tab's id and its panel's are the bar's own prefixes ahead of the tab's id, so a tab whose id another bar's tab shares
 * still takes ids of its own. The names the bar's markup carries are declared where the stylesheet and the page's switch read them too.
 */
export interface TabBarDescription {

  // The bar's class.
  readonly className: string;

  // The action a press of a tab runs.
  readonly clickAction: ActionName;

  // Each tab's icon by the tab's id, which its button holds ahead of its label, hidden from a screen reader, which names the button by its label. A bar without
  // them holds each label alone.
  readonly icons?: ReadonlyMap<string, Markup>;

  // The action a key on the bar runs, which steps its tabs.
  readonly keydownAction: ActionName;

  // The bar's name, which a screen reader reads as it enters the bar.
  readonly name: string;

  // The names the bar's markup carries: each tab's button attribute and class, and its panel's class and id prefix.
  readonly names: TabBarNames;

  // The tab the bar renders selected, or null for a bar whose selection the root element holds, the stylesheet marking the selected tab from there and the page's
  // switch marking it for assistive technology and the keyboard.
  readonly selected: Nullable<string>;

  // What opens the id of each tab.
  readonly tabPrefix: string;

  // The tabs, in the bar's order.
  readonly tabs: readonly TabMarkup[];

  // Whether each panel opens with its tab's label as its title.
  readonly titled?: boolean;
}

/**
 * Reads a group's tabs as their bar renders them, each label its text, escaped.
 * @param tabs - The group's tabs.
 * @returns The tabs.
 */
export function tabsOf(tabs: readonly TabEntry[]): TabMarkup[] {

  return tabs.map(({ id, label }) => ({ id, label: escapeHtml(label) }));
}

// Each main tab's icon by the tab's id, which its button holds ahead of its label and the phone's tab bar alone shows. The table names every main tab.
const TAB_ICONS: ReadonlyMap<string, Markup> = new Map(Object.entries({

  channels: ICON_TAB_CHANNELS,
  config: ICON_TAB_CONFIG,
  help: ICON_TAB_HELP,
  logs: ICON_TAB_LOGS,
  overview: ICON_TAB_OVERVIEW
} satisfies Readonly<Record<MainTabId, Markup>>));

/**
 * The main tab bar, named by the brand beside it. Its buttons render unselected, because the selection lives on the root element, and each panel opens with its
 * tab's title.
 */
export const MAIN_TAB_BAR: TabBarDescription = {

  className: "tab-bar",
  clickAction: ACTIONS.switchMainTab,
  icons: TAB_ICONS,
  keydownAction: ACTIONS.moveMainTab,
  name: "PrismCast",
  names: MAIN_TAB_GROUP,
  selected: null,
  tabPrefix: "main-tab-",
  tabs: tabsOf(MAIN_TABS),
  titled: true
};

/**
 * Reads a tab a bar lists, by its id.
 * @param bar - The bar.
 * @param id - The tab's id.
 * @returns The tab.
 * @throws An Error naming the tab when the bar lists no tab of that id, because a panel for it would name a tab the page does not hold.
 */
function tabOf(bar: TabBarDescription, id: string): TabMarkup {

  const tab = bar.tabs.find((each) => each.id === id);

  if(!tab) {

    throw new Error("The " + bar.name + " tab bar lists no " + id + " tab.");
  }

  return tab;
}

/**
 * Generates a tab bar: a tablist carrying the bar's name and the action its keys run, holding a button for each tab with its role, its id, the panel it controls,
 * its selection, the bar's class, the bar's attribute naming the tab and the action its press runs. The selected tab alone is a Tab stop, at tabindex 0, and every
 * other tab is reached by the bar's keys, at tabindex -1, so a bar whose selection the root element holds renders every tab unselected and outside the Tab order
 * until the page's switch marks the one it selects.
 * @param bar - The bar.
 * @returns HTML for the bar.
 */
export function generateTabBar(bar: TabBarDescription): Markup {

  return joinMarkup([
    html("<div class=\"", escapeHtml(bar.className), "\" role=\"tablist\" aria-label=\"", escapeHtml(bar.name), "\" ", actionAttribute("keydown", bar.keydownAction),
      ">"),
    ...bar.tabs.map(({ id, label }) => {

      const selected = id === bar.selected;
      const icon = bar.icons?.get(id);

      return html("<button type=\"button\" class=\"", escapeHtml(bar.names.buttonClass), "\" ", escapeHtml(bar.names.buttonAttribute), "=\"", escapeHtml(id),
        "\" role=\"tab\" id=\"", escapeHtml(bar.tabPrefix + id), "\" aria-selected=\"", selected ? "true" : "false", "\" aria-controls=\"",
        escapeHtml(panelIdOf(bar.names, id)), "\" tabindex=\"", selected ? "0" : "-1", "\" ", actionAttribute("click", bar.clickAction), ">",
        (icon === undefined) ? "" : html("<span class=\"tab-icon\" aria-hidden=\"true\">", icon, "</span>"), label, "</button>");
    }),
    "</div>"
  ], "\n");
}

/**
 * Generates a tab's panel, with its role, its id and the tab that names it, opening with the tab's title where the bar's panels carry one. The stylesheet shows the
 * panel while its tab is selected. The caller places each panel, so a bar and its panels may stand apart, with other markup between them.
 * @param bar - The bar the tab stands in.
 * @param id - The tab's id.
 * @param content - The HTML content of the panel.
 * @returns HTML for the tab panel.
 * @throws An Error naming the tab when the bar lists no tab of that id.
 */
export function generateTabPanel(bar: TabBarDescription, id: string, content: Markup): Markup {

  const { label, panelClass } = tabOf(bar, id);
  const className = (panelClass === undefined) ? bar.names.panelClass : (bar.names.panelClass + " " + panelClass);

  return html("<div id=\"", escapeHtml(panelIdOf(bar.names, id)), "\" class=\"", escapeHtml(className), "\" role=\"tabpanel\" aria-labelledby=\"",
    escapeHtml(bar.tabPrefix + id), "\">", bar.titled ? html("<h1 class=\"tab-title\">", label, "</h1>") : "", content, "</div>");
}

// The head's theme-color tags, one for each mode the theme forces, each the page background's color in that mode, composed once as the module loads. Each names
// its mode for the page's theme, which sets where it applies, and applies under its own mode's media query until the page's entry runs.
const THEME_COLOR_TAGS: readonly Markup[] = THEME_CHOICE.modes.map((mode) => html("<meta name=\"theme-color\" content=\"",
  escapeHtml(themeColorHex(PAGE_BACKGROUND_TOKEN, mode)), "\" media=\"", escapeHtml(themeModeQuery(mode)), "\" ", THEME_COLOR_MODE_ATTRIBUTE, "=\"", mode, "\">"));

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

    /* The brand's icons: the multi-size favicon and the scalable one, an Apple touch icon at each size a device asks for, and the web manifest that lists the
     * installable app's icons. The theme-color tags follow them, which an installed app's window takes its color from: the page's own background in the mode
     * the page shows, the page's theme keeping the tags in step with the theme choice, so the window matches the page in each mode.
     */
    "<link rel=\"icon\" href=\"/favicon.ico\" sizes=\"16x16 32x32 48x48 64x64 128x128 256x256\">",
    "<link rel=\"icon\" href=\"/favicon.svg\" type=\"image/svg+xml\" sizes=\"any\">",
    ...APPLE_TOUCH_SIZES.map((size) => html("<link rel=\"apple-touch-icon\" sizes=\"", escapeHtml(size), "\" href=\"/apple-touch-icon-", escapeHtml(size),
      ".png\">")),
    "<link rel=\"manifest\" href=\"/manifest.webmanifest\">",
    ...THEME_COLOR_TAGS,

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
