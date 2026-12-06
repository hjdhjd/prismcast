/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * landing.ts: The landing page route for PrismCast, and the version check and changelog routes the page calls.
 */

import { ACTIONS, actionAttribute } from "../kit/clientActions.shared.ts";
import { BITS_PER_MEGABIT, checkForUpdates, escapeHtml, getChangelogItems, getPackageVersion, getVersionInfo, html, joinMarkup } from "../../utils/index.ts";
import { CHANGELOG_DIALOG_IDS, LOGIN_DIALOG_ID } from "./dialogs.shared.ts";
import type { Changelog, VersionCheck } from "./version.shared.ts";
import type { Express, Request, Response } from "express";
import { ICON_THEME_AUTO, ICON_THEME_DARK, ICON_THEME_LIGHT } from "../kit/icons.ts";
import { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } from "./loadNotice.shared.ts";
import { MAIN_TABS, MAIN_TAB_GROUP } from "./tabGroups.shared.ts";
import { MAIN_TAB_BAR, generatePageWrapper, generateTabBar, generateTabPanel } from "../kit/pageWrapper.ts";
import { OVERVIEW_PLACES, PAGE_STATES, renderBarChips, renderHealthLine } from "./overview/overview.shared.ts";
import { PAGE_ENTRIES, entryTags, moduleTag } from "../endpoints/static.ts";
import { TOAST_HOST_ID, generateStatusDot } from "../kit/components.shared.ts";
import { collectLoginAlerts, renderLoginAlert } from "./loginAlert.ts";
import { generateChannelsTabContent, generateConfigContent, generateLogsContent } from "./content.ts";
import { generateDataBlock, generateWizardModal, menuAttributes } from "../kit/components.ts";
import { readOwedUpgrade, readUpdateOnOffer, refreshOverviewFacts } from "./overview/overviewFacts.ts";
import { LOGIN_ALERT_MENU } from "./loginAlert.shared.ts";
import type { LoginAlertView } from "./loginAlert.shared.ts";
import { MINIMUM_BROWSERS } from "./minimumBrowsers.ts";
import type { MainTabId } from "./tabGroups.shared.ts";
import type { Markup } from "../../utils/index.ts";
import type { OverviewFacts } from "./overview/overviewFacts.shared.ts";
import { QUESTION_IDS } from "./question.shared.ts";
import { RESTART_DIALOG_IDS } from "./restartDialog.shared.ts";
import { RESTART_OPENINGS } from "../config/vocabulary.shared.ts";
import { RESTART_SETTINGS_SENTENCE } from "../config/vocabulary.ts";
import { SETTINGS_DATA } from "./settingsData.shared.ts";
import { STREAM_MENU } from "./streamMenu.shared.ts";
import type { SettingsData } from "./settingsData.shared.ts";
import { THEME_CHOICE } from "../kit/theme.shared.ts";
import type { ThemeMode } from "../kit/theme.shared.ts";
import { VIDEO_QUALITY_PRESETS } from "../../config/settings/presets.ts";
import { formatNewStreamsWarning } from "./loginVocabulary.shared.ts";
import { generateHelpContent } from "./help/help.ts";
import { generateOverviewContent } from "./overview/overview.ts";
import { generateUpgradePromptModal } from "../config/channels/servicesPanel.ts";
import { readSystemStatus } from "../endpoints/streams.ts";
import { resolveBaseUrl } from "../endpoints/playlist.ts";
import { sendSuccess } from "../config/http/envelope.ts";
import { stylesheetAddress } from "../endpoints/stylesheet.ts";

/* The landing page provides operators with all the information they need to integrate with Channels DVR. It features a tabbed interface covering:
 *
 * 1. Overview - a dashboard of what is running, what needs attention and where to go next, with the version, What's new and the check for updates
 * 2. Channels - Channel management (enable/disable, edit, sources) plus the Services and Custom Profiles subtabs
 * 3. Logs - Real-time log viewer for troubleshooting
 * 4. Settings - Server settings and advanced tuning options, with a Backup subtab
 * 5. Help - the one home of the documentation, in short pieces with search, the API Reference its last section
 */

// The theme control's choices, Auto and each mode the theme choice forces, each with the icon it shows while the page is on that choice and the label that names it.
const THEME_CONTROL_CHOICES: Readonly<Record<"auto" | ThemeMode, { readonly icon: Markup; readonly label: string }>> = {

  auto: { icon: ICON_THEME_AUTO, label: "Theme: Auto" },
  dark: { icon: ICON_THEME_DARK, label: "Theme: Dark" },
  light: { icon: ICON_THEME_LIGHT, label: "Theme: Light" }
};

// The order the theme control steps through its choices, Auto first and then each mode in the theme choice's own order, as the page's step reads it.
const THEME_CONTROL_ORDER = [ "auto", ...THEME_CHOICE.modes ] as const;

/**
 * Generates the theme control that ends the bar's status group: one button that steps through Auto, Light and Dark, holding an icon for each choice. The
 * stylesheet shows the icon of the choice the page is on, and each icon's label and title name the button by that choice.
 * @returns HTML content for the theme control.
 */
function generateThemeControlHtml(): Markup {

  return html("<button type=\"button\" id=\"theme-toggle\" class=\"theme-toggle\" ", actionAttribute("click", ACTIONS.cycleTheme), ">",
    joinMarkup(THEME_CONTROL_ORDER.map((choice) => {

      const { icon, label } = THEME_CONTROL_CHOICES[choice];

      return html("<span class=\"theme-choice theme-choice-", escapeHtml(choice), "\" role=\"img\" aria-label=\"", escapeHtml(label), "\" title=\"",
        escapeHtml(label), "\">", icon, "</span>");
    })), "</button>");
}

/**
 * Generates the bar's status group: the login alert's badge with its menu, the chips the facts raise, the browser's health with the panel that explains it, then
 * the stream count with its popover and the theme control, which end the group together.
 * @param view - The login alert's view, whose badge and menu rows the bar renders.
 * @param facts - The Overview's facts, whose chips the bar renders.
 * @returns HTML content for the status group.
 */
function generateHeaderStatusHtml(view: LoginAlertView, facts: OverviewFacts): Markup {

  // The indicator shows the page's own Connecting state until the status display writes the browser's, a state the stylesheet draws in the dot's muted color.
  const connecting = PAGE_STATES.connecting;

  return joinMarkup([
    "<div id=\"system-status\" class=\"header-status\">",

    // The login alert leads the group. The badge holds the server's text with nothing around it, so the stylesheet hides the alert while the badge is empty and
    // no script toggles its visibility, and it names its menu only while it names a service, as the page keeps it. The badge is named by its words, so a screen
    // reader hears how many services need a login, and its menu is named by the badge.
    "<div id=\"login-alert\" class=\"dropdown login-alert\">",
    html("<button type=\"button\" id=\"login-alert-badge\"", view.badge ? html(" popovertarget=\"", LOGIN_ALERT_MENU, "\"") : "", ">", escapeHtml(view.badge),
      "</button>"),
    html("<div class=\"dropdown-menu\" id=\"", LOGIN_ALERT_MENU, "\" ", menuAttributes("login-alert-badge"), ">", view.menu, "</div>"),
    "</div>",

    // The chips the facts raise follow it, in a place the status display writes again as the facts move, which stands aside from the layout so each chip wraps
    // with the alerts.
    html("<div id=\"", OVERVIEW_PLACES.barChips, "\" class=\"header-fact-chips\">", renderBarChips(facts), "</div>"),

    // The browser's health follows them, its indicator a button whose panel says in one line the state the indicator shows, which the status display writes each
    // time it writes the indicator. The button is described by the state's name in that line, so a screen reader hears the state with the button's name, and the
    // panel is named by the button. The server renders the Connecting state in the indicator and the line, and the panel opens on a tap or a click, since a
    // touch screen shows no hover text.
    "<div class=\"dropdown health-popover\">",
    html("<button type=\"button\" id=\"health-popover-toggle\" aria-label=\"PrismCast Chrome browser health\" aria-describedby=\"health-popover-state\" ",
      "popovertarget=\"health-popover-menu\"><span id=\"system-health\">", generateStatusDot(connecting.health), " ", escapeHtml(connecting.name), "...</span></button>"),
    html("<div class=\"dropdown-menu\" id=\"health-popover-menu\" ", menuAttributes("health-popover-toggle"), ">"),
    "<div class=\"health-popover-row health-popover-title\">Chrome browser</div>",
    html("<div class=\"health-popover-row\" id=\"health-popover-line\">", renderHealthLine(connecting), "</div>"),
    "</div>",
    "</div>",

    /* The stream count and the theme control end the group in one box, so they hold the bar's first line together: where the group runs out of room, the
     * stylesheet wraps the alerts ahead of them onto a line beneath, a place the drawing lets what shows differ from the keyboard's order. The
     * count's popover lists the active streams, which the page names on the count while a stream runs. The count is named by the words it shows, so a screen
     * reader hears the count, and its popover is named by the count.
     */
    "<div class=\"header-status-end\">",
    "<div class=\"dropdown stream-popover\">",
    "<button type=\"button\" id=\"stream-count\">-</button>",
    html("<div class=\"dropdown-menu\" id=\"", STREAM_MENU, "\" ", menuAttributes("stream-count"), "></div>"),
    "</div>",
    generateThemeControlHtml(),
    "</div>",
    "</div>"
  ], "\n");
}

/**
 * Generates the footer each tab's panel closes with: the version PrismCast runs, then the project's GitHub page and the author's other work, each a quiet link
 * that opens in a new tab.
 * @param version - The version PrismCast runs.
 * @returns HTML content for the footer.
 */
function generateFooterHtml(version: string): Markup {

  return html("<footer class=\"page-footer\">", escapeHtml("PrismCast v" + version), " &middot; ",
    "<a href=\"https://github.com/hjdhjd/prismcast\" target=\"_blank\" rel=\"noopener\">GitHub</a> &middot; ",
    "<a href=\"https://github.com/hjdhjd\" target=\"_blank\" rel=\"noopener\">More by HJD</a></footer>");
}

/**
 * Generates the changelog dialog HTML with placeholder content, whose X and Close each close it and whose Escape is its X. The actual changelog is fetched
 * dynamically when the dialog opens, and its title is read by its class. View on GitHub leads its foot, and Upgrade, which shows when an update is available,
 * follows Close.
 * @returns HTML content for the changelog dialog.
 */
function generateChangelogModal(): Markup {

  return generateWizardModal({

    body: joinMarkup([ html("<div class=\"changelog-loading\">Loading...</div>"), html("<div class=\"changelog-content\" hidden></div>"),
      html("<p class=\"changelog-error\" hidden>Unable to load changelog.</p>") ], "\n"),
    buttons: [
      { href: "https://github.com/hjdhjd/prismcast/releases", label: "View on GitHub", position: "left", variant: "quiet" },
      { action: ACTIONS.closeChangelogModal, label: "Close", position: "right" },
      { action: ACTIONS.startUpgrade, id: CHANGELOG_DIALOG_IDS.upgrade, label: "Upgrade", position: "right", variant: "success", visible: false }
    ],
    closeAction: ACTIONS.closeChangelogModal,
    id: CHANGELOG_DIALOG_IDS.dialog,
    title: "What's new",
    titleClass: "changelog-title"
  });
}

/**
 * Generates the settings data block the settings features read as they start: each quality preset's frame rate and video bitrate, the bitrate in the megabits
 * the form shows, and the sentence that says the settings marked Restart wait for the next restart.
 * @returns The data block.
 */
function generateSettingsData(): Markup {

  const presets = Object.fromEntries(VIDEO_QUALITY_PRESETS.map((preset) => [ preset.id, { frameRate: preset.values["streaming.frameRate"],
    megabits: preset.values["streaming.videoBitsPerSecond"] / BITS_PER_MEGABIT } ]));
  const data: SettingsData = { presets, restartSentence: RESTART_SETTINGS_SENTENCE };

  return generateDataBlock(SETTINGS_DATA, data);
}

/**
 * Configures the root endpoint that serves as a landing page with a tabbed interface containing a dashboard, channel management, a log viewer, settings and Help.
 * @param app - The Express application.
 */
export function setupRootEndpoint(app: Express): void {

  // Manual version check endpoint. It answers the update on offer, as the facts read it, and whether an upgrade's restart is owed, which the page's Check says
  // in place of up to date, since no update is on offer while the installed release waits on that restart.
  app.post("/version/check", async (_req: Request, res: Response): Promise<void> => {

    const currentVersion = getPackageVersion();

    await checkForUpdates(currentVersion, true);

    const versionInfo = getVersionInfo(currentVersion);

    sendSuccess(res, { data: { currentVersion, latestVersion: versionInfo.latestVersion, updateAvailable: readUpdateOnOffer() !== null,
      upgradeRestartOwed: readOwedUpgrade() !== null } satisfies VersionCheck });
  });

  // Changelog fetch endpoint. Returns changelog items for the appropriate version (the release an upgrade installed while its restart is owed, the update's
  // while one is on offer, as the facts read each, otherwise the running one's). Falls back to current version's changelog if that version's changelog isn't
  // available.
  app.get("/version/changelog", async (_req: Request, res: Response): Promise<void> => {

    const currentVersion = getPackageVersion();
    const owed = readOwedUpgrade();
    const update = readUpdateOnOffer();

    // Prefer the installed release's changelog while its restart is owed and the update's while one is on offer, otherwise use current version. No update is on
    // offer while a restart is owed, so the answer offers no Upgrade then.
    let displayVersion = (owed ? owed.release : update) ?? currentVersion;
    let items = await getChangelogItems(displayVersion);

    // Fallback: if that version's changelog not found, try current version instead. Update displayVersion immediately so it reflects what we're actually
    // attempting to show, even if the fallback also fails.
    if((items === null) && (displayVersion !== currentVersion)) {

      displayVersion = currentVersion;
      items = await getChangelogItems(currentVersion);
    }

    res.json({

      displayVersion,
      items,
      updateAvailable: update !== null
    } satisfies Changelog);
  });

  app.get("/", async (req: Request, res: Response): Promise<void> => {

    const baseUrl = resolveBaseUrl(req);

    // The login alert's view and the Overview's facts, each read once for every place that shows it: the bar and the Overview.
    const loginAlert = renderLoginAlert(collectLoginAlerts());
    const facts = refreshOverviewFacts();

    // Generate content for each tab.
    const tabContent: Record<MainTabId, Markup> = {

      channels: generateChannelsTabContent(),
      config: generateConfigContent(),
      help: generateHelpContent({ baseUrl }),
      logs: generateLogsContent(),
      overview: generateOverviewContent({ baseUrl, facts, loginAlert, system: readSystemStatus() })
    };

    // Build the tab bar and the tab panels from the main bar's description, each panel opening with its tab's title and closing with the footer.
    const tabBar = generateTabBar(MAIN_TAB_BAR);
    const footer = generateFooterHtml(facts.version);
    const tabPanels = joinMarkup(MAIN_TABS.map((tab) => generateTabPanel(MAIN_TAB_BAR, tab.id, joinMarkup([ tabContent[tab.id], footer ], "\n"))), "\n");

    /* The one bar: the brand, then the tab bar, then the status group. On a phone the stylesheet floats the tab bar over the window's foot, a place the drawing
     * lets what shows differ from the keyboard's order, so the tab bar keeps its place here in the markup.
     */
    const header = joinMarkup([
      "<header class=\"header\">",
      "<div class=\"brand\"><img src=\"/logo.svg\" alt=\"PrismCast\" class=\"logo\"><span class=\"brand-name\">PrismCast</span></div>",
      tabBar,
      generateHeaderStatusHtml(loginAlert, facts),
      "</header>"
    ], "\n");

    // Restart dialog HTML. The dialog is closed until the page shows it when a restart waits for active streams, its opening sentence written by the opener that
    // shows it, a save's or the Overview's Restart. It has no X, and its Escape is its Cancel.
    const restartModal = generateWizardModal({

      body: joinMarkup([
        html("<p><span id=\"", RESTART_DIALOG_IDS.opening, "\">", escapeHtml(RESTART_OPENINGS.saved), "</span> <span id=\"", RESTART_DIALOG_IDS.count, "\">0</span> ",
          "active stream(s) will be interrupted if you restart now.</p>"),
        html("<div class=\"restart-modal-status\">Waiting for streams to end...</div>") ], "\n"),
      buttons: [
        { action: ACTIONS.cancelPendingRestart, escape: true, label: "Cancel", position: "right" },
        { action: ACTIONS.forceRestart, label: "Restart Now", position: "right", variant: "danger" }
      ],
      closable: false,
      id: RESTART_DIALOG_IDS.dialog,
      size: "small",
      title: "Restart Required"
    });

    // Login dialog for channel authentication. It is rendered at page level rather than inside a tab panel, because a channel's login icon opens it from the
    // Channels tab and the login alert's Log in opens it from whichever tab is showing, and a hidden tab panel would hide the dialog with it. It has no X, so it
    // keeps Escape to itself and closes through Done alone.
    const loginModal = generateWizardModal({

      body: joinMarkup([
        html("<p id=\"login-modal-message\">Finish logging in through the Chrome window on the PrismCast server, then click Done.</p>"),
        html("<p>A Chrome window has been opened on the machine running PrismCast. ",
          "If PrismCast is running on a remote server or headless system, you'll need screen sharing ",
          "(VNC, Screen Sharing, etc.) to access it. Log in with your TV provider credentials in that window. ",
          "This login session will automatically close after 15 minutes.</p>"),
        html("<p>", escapeHtml(formatNewStreamsWarning(["Done"])), "</p>")
      ], "\n"),
      buttons: [{ action: ACTIONS.endLogin, label: "Done", position: "right", variant: "primary" }],
      closable: false,
      id: LOGIN_DIALOG_ID,
      title: "Service Login"
    });

    // The page's one question dialog, asked before an act that cannot be undone, into which each question writes its title, its sentence and the words of its way out and
    // its act's button as it opens. It stands at page level, so a question shows whichever tab asks it. It has no X, and its Escape is its way out.
    const questionModal = generateWizardModal({

      body: html("<p id=\"", QUESTION_IDS.sentence, "\" class=\"services-intro\"></p>"),
      buttons: [
        { action: ACTIONS.declineQuestion, escape: true, id: QUESTION_IDS.wayOut, label: "Cancel", position: "right" },
        { action: ACTIONS.acceptQuestion, id: QUESTION_IDS.act, label: "OK", position: "right", variant: "danger" }
      ],
      closable: false,
      describedBy: QUESTION_IDS.sentence,
      id: QUESTION_IDS.dialog,
      size: "small",
      title: "",
      titleId: QUESTION_IDS.title
    });

    /* The notice the page shows when its module files fail to load, which would otherwise leave the bar with nothing under it. It follows the bar, ahead of the
     * first panel, and the stylesheet shows it while the root element carries neither the main tab selection nor the load guard's pending attribute, so no script
     * shows it: the tab selection removes it once it has recorded the main tab, and a healthy load never paints it, because the entry holds the first paint until
     * it has run.
     */
    const loadNotice = html("<p class=\"", LOAD_NOTICE_CLASS, "\" hidden>The PrismCast webUI didn't finish loading. Reload the page to try again. If that doesn't ",
      "help, check your browser...the webUI needs ", MINIMUM_BROWSERS, ".</p>");

    // The settings data block ends the body. The toast container is a manual popover, which the page shows in the top layer above the dialog it serves.
    const bodyContent = joinMarkup([ header, loadNotice, tabPanels, restartModal, loginModal, questionModal, generateUpgradePromptModal(),
      generateChangelogModal(), html("<div id=\"", TOAST_HOST_ID, "\" class=\"toast-container\" popover=\"manual\"></div>"), generateSettingsData() ], "\n");

    /* The head names the load guard ahead of the entry. The guard reloads the page once when the entry fails to run, and its tag names the attributes it reads and
     * writes on the root element, the main tab selection and its pending attribute, each from the one declaration the stylesheet's rule reads too.
     */
    const headTags = joinMarkup([ await moduleTag(PAGE_ENTRIES.loadGuard, { "data-pending-attribute": LOAD_PENDING_ATTRIBUTE,
      "data-ready-attribute": MAIN_TAB_GROUP.attribute }), await entryTags(PAGE_ENTRIES.landing) ], "\n");

    // Build and send the complete page. The page revalidates on every load, so a browser never holds a copy naming page module addresses the server has stopped
    // serving.
    const markup = generatePageWrapper("PrismCast", stylesheetAddress("landing"), bodyContent, headTags);

    res.setHeader("Cache-Control", "no-cache");
    res.send(markup);
  });
}
