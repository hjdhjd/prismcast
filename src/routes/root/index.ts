/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.ts: Landing page route for PrismCast.
 */
import { BITS_PER_MEGABIT, checkForUpdates, escapeHtml, getChangelogItems, getPackageVersion, getVersionInfo, html, joinMarkup } from "../../utils/index.ts";
import type { Changelog, VersionCheck } from "./version.shared.ts";
import type { Express, Request, Response } from "express";
import { ICON_THEME_AUTO, ICON_THEME_DARK, ICON_THEME_LIGHT } from "../icons.ts";
import { LOAD_NOTICE_CLASS, LOAD_PENDING_ATTRIBUTE } from "./loadNotice.shared.ts";
import { MAIN_TABS, MAIN_TAB_GROUP } from "./tabGroups.shared.ts";
import type { Markup, VersionInfo } from "../../utils/index.ts";
import { collectLoginAlerts, renderLoginAlert } from "./loginAlert.ts";
import { entryTags, moduleTag } from "../static.ts";
import { generateApiReferenceContent, generateChannelsTabContent, generateConfigContent, generateHelpContent, generateLogsContent,
  generateOverviewContent } from "./content.ts";
import { generateDataBlock, generateWizardModal } from "../components.ts";
import { generatePageWrapper, generateTabButton, generateTabPanel } from "../ui.ts";
import { ACTIONS } from "../clientActions.shared.ts";
import { LOGIN_ALERT_MENU } from "./loginAlert.shared.ts";
import type { LoginAlertView } from "./loginAlert.shared.ts";
import type { MainTabId } from "./tabGroups.shared.ts";
import { QUESTION_IDS } from "./question.shared.ts";
import { RESTART_SETTINGS_SENTENCE } from "../config/vocabulary.ts";
import { STREAM_MENU } from "./streamMenu.shared.ts";
import type { SettingsData } from "./settingsData.shared.ts";
import type { THEME_CHOICE } from "../theme.shared.ts";
import { VIDEO_QUALITY_PRESETS } from "../../config/presets.ts";
import { formatNewStreamsWarning } from "./loginVocabulary.shared.ts";
import { generateStatusDot } from "../components.shared.ts";
import { generateUpgradePromptModal } from "../config/channels/servicesPanel.ts";
import { resolveBaseUrl } from "../playlist.ts";
import { sendSuccess } from "../config/http/envelope.ts";
import { stylesheetAddress } from "../stylesheet.ts";

/* The landing page provides operators with all the information they need to integrate with Channels DVR. It features a tabbed interface covering:
 *
 * 1. Overview - what PrismCast is, video quality expectations, quick start instructions, Plex integration, tuning speed, channel authentication,
 *    working with channels, and system requirements
 * 2. Channels - Channel management (enable/disable, edit, sources) plus the Services and Custom Profiles subtabs
 * 3. Logs - Real-time log viewer for troubleshooting
 * 4. Configuration - Server settings and advanced tuning options, with a Backup subtab
 * 5. API Reference - Documentation for all HTTP endpoints
 * 6. Help - updating instructions, backup and migration guidance, display and resolution requirements, platform notes, troubleshooting, and known
 *    limitations
 */

// The theme control's choices in the order it steps through them, each with the icon it shows while the page is on that choice and the label that names it. A
// choice is Auto or one of the modes the theme choice forces.
const THEME_CONTROL_CHOICES: readonly { readonly choice: "auto" | (typeof THEME_CHOICE.modes)[number]; readonly icon: Markup; readonly label: string }[] = [

  { choice: "auto", icon: ICON_THEME_AUTO, label: "Theme: Auto" },
  { choice: "light", icon: ICON_THEME_LIGHT, label: "Theme: Light" },
  { choice: "dark", icon: ICON_THEME_DARK, label: "Theme: Dark" }
];

/**
 * Generates the theme control that ends the bar's status group: one button that steps through Auto, Light and Dark, holding an icon for each choice. The
 * stylesheet shows the icon of the choice the page is on, and each icon's label and title name the button by that choice.
 * @returns HTML content for the theme control.
 */
function generateThemeControlHtml(): Markup {

  return html("<button type=\"button\" id=\"theme-toggle\" class=\"theme-toggle\" data-click-action=\"", ACTIONS.cycleTheme, "\">",
    joinMarkup(THEME_CONTROL_CHOICES.map(({ choice, icon, label }) => html("<span class=\"theme-choice theme-choice-", escapeHtml(choice),
      "\" role=\"img\" aria-label=\"", escapeHtml(label), "\" title=\"", escapeHtml(label), "\">", icon, "</span>"))), "</button>");
}

/**
 * Generates the bar's status group: the login alert's badge with its menu, the browser's health with the panel that explains it, then the stream count with its
 * popover and the theme control, which end the group together.
 * @param view - The login alert's view, whose badge and menu rows the bar renders.
 * @returns HTML content for the status group.
 */
function generateHeaderStatusHtml(view: LoginAlertView): Markup {

  // The indicator shows the page's own Connecting state until the status display writes the browser's, a state the stylesheet draws in the dot's muted color.
  const connecting = generateStatusDot("connecting");

  return joinMarkup([
    "<div id=\"system-status\" class=\"header-status\">",

    // The login alert leads the group. The badge holds the server's text with nothing around it, so the stylesheet hides the alert while the badge is empty and
    // no script toggles its visibility, and it names its menu only while it names a service, as the page keeps it.
    "<div id=\"login-alert\" class=\"dropdown login-alert\">",
    html("<button type=\"button\" id=\"login-alert-badge\" aria-label=\"Services that need login\"", view.badge ? html(" popovertarget=\"", LOGIN_ALERT_MENU, "\"") : "",
      ">", escapeHtml(view.badge), "</button>"),
    html("<div class=\"dropdown-menu\" id=\"", LOGIN_ALERT_MENU, "\" popover>", view.menu, "</div>"),
    "</div>",

    // The browser's health follows it, its indicator a button whose panel explains it: the state the indicator shows, which the status display writes into the
    // state line each time it writes the indicator, and what each of the indicator's colors means, each legend dot naming the state the indicator names when it
    // draws that color. The server renders the Connecting state in the indicator and in the state line, and the panel opens on a tap or a click, since a touch
    // screen shows no hover text.
    "<div class=\"dropdown health-popover\">",
    html("<button type=\"button\" id=\"health-popover-toggle\" aria-label=\"PrismCast Chrome browser health\" popovertarget=\"health-popover-menu\">",
      "<span id=\"system-health\">", connecting, " Connecting...</span></button>"),
    "<div class=\"dropdown-menu\" id=\"health-popover-menu\" popover>",
    "<div class=\"health-popover-row health-popover-title\">PrismCast Chrome browser health</div>",
    "<div class=\"health-popover-row\">Current status: <span id=\"health-popover-state\">Connecting</span></div>",
    html("<div class=\"health-popover-row\">", generateStatusDot("healthy"), "Chrome is connected and ready to capture.</div>"),
    html("<div class=\"health-popover-row\">", generateStatusDot("recovering"), "Chrome could not start a capture, and new tunes are refused until it relaunches.</div>"),
    html("<div class=\"health-popover-row\">", generateStatusDot("error"), "Chrome is offline, or this page's live updates have paused.</div>"),
    html("<div class=\"health-popover-row\">", connecting, "This page is connecting to PrismCast.</div>"),
    "</div>",
    "</div>",

    /* The stream count and the theme control end the group in one box, so they hold the bar's first line together: where the group runs out of room, the
     * stylesheet wraps the alerts ahead of them onto a line beneath, a place the drawing lets what shows differ from the keyboard's order. The
     * count's popover lists the active streams, which the page names on the count while a stream runs.
     */
    "<div class=\"header-status-end\">",
    "<div class=\"dropdown stream-popover\">",
    "<button type=\"button\" id=\"stream-count\" aria-label=\"Active streams\">-</button>",
    html("<div class=\"dropdown-menu\" id=\"", STREAM_MENU, "\" popover></div>"),
    "</div>",
    generateThemeControlHtml(),
    "</div>",
    "</div>"
  ], "\n");
}

/**
 * Renders the version display markup for a supplied version pair. Both version strings reach the page through escapeHtml, since the latest version arrives from
 * the npm registry over the network and is untrusted at every consumer. The renderer is pure - it reads nothing from the environment - so a test can hand it a
 * crafted latest-version string that the network path would never have to produce and assert the escaping directly.
 * @param currentVersion - The running version.
 * @param versionInfo - The recorded update state to render against.
 * @returns HTML content for the version display.
 */
export function renderVersionHtml(currentVersion: string, versionInfo: VersionInfo): Markup {

  // Refresh icon for manual update check (using Unicode refresh symbol).
  const refreshIcon = html("<button type=\"button\" class=\"version-check\" data-click-action=\"", ACTIONS.checkForUpdates, "\"",
    " title=\"Check for updates\" aria-label=\"Check for updates\">&#8635;</button>");

  if(versionInfo.updateAvailable && versionInfo.latestVersion) {

    // Update available - make version area clickable to open changelog modal, with refresh icon. data-click-prevent-default on the <a> tells the dispatcher to call
    // event.preventDefault() before the handler runs, so the href="#" anchor target does not get navigated to.
    return html("<span class=\"version-container\">",
      "<a href=\"#\" class=\"version version-update\" data-click-action=\"", ACTIONS.openChangelogModal, "\" data-click-prevent-default>",
      "v", escapeHtml(currentVersion), " &rarr; v", escapeHtml(versionInfo.latestVersion),
      "</a>",
      refreshIcon,
      "</span>");
  }

  // No update - show current version (clickable to view changelog) with refresh icon.
  return html("<span class=\"version-container\" id=\"version-display\">",
    "<a href=\"#\" class=\"version\" data-click-action=\"", ACTIONS.openChangelogModal, "\" data-click-prevent-default>v", escapeHtml(currentVersion), "</a>",
    refreshIcon,
    "</span>");
}

/**
 * Generates the version display HTML with update indicator if available.
 * @returns HTML content for the version display.
 */
function generateVersionHtml(): Markup {

  const currentVersion = getPackageVersion();

  return renderVersionHtml(currentVersion, getVersionInfo(currentVersion));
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
      { action: ACTIONS.startUpgrade, id: "changelog-upgrade-btn", label: "Upgrade", position: "right", variant: "success", visible: false }
    ],
    closeAction: ACTIONS.closeChangelogModal,
    id: "changelog-modal",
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

  return generateDataBlock("settings-data", data);
}

/**
 * Configures the root endpoint that serves as a landing page with a tabbed interface containing usage documentation, channel management, API reference, and a log viewer.
 * @param app - The Express application.
 */
export function setupRootEndpoint(app: Express): void {

  // Manual version check endpoint.
  app.post("/version/check", async (_req: Request, res: Response): Promise<void> => {

    const currentVersion = getPackageVersion();

    await checkForUpdates(currentVersion, true);

    const versionInfo = getVersionInfo(currentVersion);

    sendSuccess(res, { data: { currentVersion, latestVersion: versionInfo.latestVersion, updateAvailable: versionInfo.updateAvailable } satisfies VersionCheck });
  });

  // Changelog fetch endpoint. Returns changelog items for the appropriate version (latest if update available, otherwise current). Falls back to current version's
  // changelog if the latest version's changelog isn't available.
  app.get("/version/changelog", async (_req: Request, res: Response): Promise<void> => {

    const currentVersion = getPackageVersion();
    const versionInfo = getVersionInfo(currentVersion);

    // Prefer latest version's changelog if update available, otherwise use current version.
    let displayVersion = (versionInfo.updateAvailable && versionInfo.latestVersion) ? versionInfo.latestVersion : currentVersion;
    let items = await getChangelogItems(displayVersion);

    // Fallback: if latest version's changelog not found, try current version instead. Update displayVersion immediately so it reflects what we're actually
    // attempting to show, even if the fallback also fails.
    if((items === null) && (displayVersion !== currentVersion)) {

      displayVersion = currentVersion;
      items = await getChangelogItems(currentVersion);
    }

    res.json({

      displayVersion,
      items,
      updateAvailable: versionInfo.updateAvailable
    } satisfies Changelog);
  });

  app.get("/", async (req: Request, res: Response): Promise<void> => {

    const baseUrl = resolveBaseUrl(req);

    // The login alert's view, rendered once for every place that shows it: the header strip and the Overview.
    const loginAlert = renderLoginAlert(collectLoginAlerts());

    // Generate content for each tab.
    const tabContent: Record<MainTabId, string> = {

      api: generateApiReferenceContent(),
      channels: generateChannelsTabContent(),
      config: generateConfigContent(),
      help: generateHelpContent(),
      logs: generateLogsContent(),
      overview: generateOverviewContent(baseUrl, loginAlert)
    };

    // Build the tab bar and the tab panels, each panel opening with its tab's title. The bar names the action its arrow keys run, and each button the action its
    // press runs.
    const tabBar = joinMarkup([ html("<div class=\"tab-bar\" role=\"tablist\" data-keydown-action=\"", ACTIONS.moveMainTab, "\">"),
      ...MAIN_TABS.map((tab) => generateTabButton(tab.id, escapeHtml(tab.label))), "</div>" ], "\n");
    const tabPanels = MAIN_TABS.map((tab) => generateTabPanel(tab, tabContent[tab.id])).join("\n");

    /* The one bar: the brand, then the version with What's new, the check for updates and the links as one quiet group, then the tab bar, then the status
     * group. On a phone the stylesheet stands the tab bar at the window's foot, another place the drawing lets what shows differ from the keyboard's order, so
     * the tab bar keeps its place here in the markup.
     */
    const header = joinMarkup([
      "<header class=\"header\">",
      "<div class=\"brand\"><img src=\"/logo.svg\" alt=\"PrismCast\" class=\"logo\"><span class=\"brand-name\">PrismCast</span></div>",
      "<div class=\"header-links\">",
      generateVersionHtml(),
      "<a href=\"https://github.com/hjdhjd/prismcast\" target=\"_blank\" rel=\"noopener\">GitHub</a>",
      "<span class=\"header-links-sep\">&middot;</span>",
      "<a href=\"https://github.com/hjdhjd\" target=\"_blank\" rel=\"noopener\">More by HJD</a>",
      "</div>",
      tabBar,
      generateHeaderStatusHtml(loginAlert),
      "</header>"
    ], "\n");

    // Restart dialog HTML. The dialog is closed until the page shows it when a restart is deferred due to active streams. It has no X, and its Escape is its
    // Cancel.
    const restartModal = generateWizardModal({

      body: joinMarkup([ html("<p>Configuration saved. <span id=\"restart-stream-count\">0</span> active stream(s) will be interrupted if you restart now.</p>"),
        html("<div class=\"restart-modal-status\">Waiting for streams to end...</div>") ], "\n"),
      buttons: [
        { action: ACTIONS.cancelPendingRestart, escape: true, label: "Cancel", position: "right" },
        { action: ACTIONS.forceRestart, label: "Restart Now", position: "right", variant: "danger" }
      ],
      closable: false,
      id: "restart-dialog",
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
      id: "login-modal",
      title: "Channel Login"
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
    const loadNotice = html("<p class=\"", LOAD_NOTICE_CLASS, "\" hidden>The PrismCast webUI didn't finish loading. Reload the page to try again.</p>");

    // The settings data block ends the body. The toast container is a manual popover, which the page shows in the top layer above the dialog it serves.
    const bodyContent = [ header, loadNotice, tabPanels, restartModal, loginModal, questionModal, generateUpgradePromptModal(),
      generateChangelogModal(), "<div id=\"toast-container\" class=\"toast-container\" popover=\"manual\"></div>", generateSettingsData() ].join("\n");

    /* The head names the load guard ahead of the entry. The guard reloads the page once when the entry fails to run, and its tag names the attributes it reads and
     * writes on the root element, the main tab selection and its pending attribute, each from the one declaration the stylesheet's rule reads too.
     */
    const headTags = [ await moduleTag("webui/loadGuard.js", { "data-pending-attribute": LOAD_PENDING_ATTRIBUTE, "data-ready-attribute": MAIN_TAB_GROUP.attribute }),
      await entryTags("webui/landing.js") ].join("\n");

    // Build and send the complete page. The page revalidates on every load, so a browser never holds a copy naming page module addresses the server has stopped
    // serving.
    const markup = generatePageWrapper("PrismCast", stylesheetAddress("landing"), bodyContent, headTags);

    res.setHeader("Cache-Control", "no-cache");
    res.send(markup);
  });
}
