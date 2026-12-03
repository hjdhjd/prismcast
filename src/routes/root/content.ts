/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * content.ts: Tab content HTML generators for the PrismCast landing page.
 */
import { CHANNELS_SUBTABS, CHANNELS_SUBTAB_GROUP, CONFIG_SUBTABS, CONFIG_SUBTAB_GROUP, helpAddress } from "./tabGroups.shared.ts";
import { REACTIVITY_BADGES, RESTART_TIMING } from "../config/vocabulary.ts";
import { collectPendingSettings, generateAdvancedTabContent, generateChannelSummary, generateChannelToolbar, generateChannelsPanel, generateCustomProfilesPanel,
  generateProfileToolbar, generateProfileWizardModal, generateServicesPanel, generateSettingsFormFooter, generateSettingsTabContent } from "../config/index.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/index.ts";
import { ACTIONS } from "../clientActions.shared.ts";
import { LOG_LEVEL_FILTERS } from "../logs.shared.ts";
import type { Markup } from "../../utils/index.ts";
import { SAVE_SETTINGS_LABEL } from "../config/vocabulary.shared.ts";
import { generateWizardModal } from "../components.ts";
import { getEnvOverrides } from "../../config/userConfig.ts";

/**
 * Generates the Backup subtab content with download and import functionality for both settings and channels.
 * @returns HTML content for the Backup subtab panel.
 */
function generateBackupPanel(): Markup {

  // The import note reads the same in every mode: an import applies each setting as a save would, so it names the settings that wait for a restart by the
  // restart badge's label and timing phrase, the words every other restart promise on the page composes from.
  const importNote = "Imported settings apply when the import completes, except those marked " + REACTIVITY_BADGES.restart.label + ", which take effect " +
    RESTART_TIMING + ".";

  /* A card for each backup, Settings Backup and Channels Backup, each holding its download and its import under their headings and their paragraphs, then its
   * acts on one line, the download tinted and the import plain. Each import's file input stays hidden, its button pressing it on the person's behalf.
   */
  return joinMarkup([

    // Panel description, whose links open the Help pieces on what a backup holds and on moving to a new machine.
    html("<p class=\"settings-panel-description\">Export and import settings and channel data. Help says <a href=\"", escapeHtml(helpAddress("backup-contents")),
      "\">what a backup holds</a> and <a href=\"", escapeHtml(helpAddress("back-up-or-move")), "\">how to move PrismCast to a new machine</a>.</p>"),
    "<div class=\"backup-cards\">",

    // Settings backup card.
    "<div class=\"backup-card card\">",
    "<h2>Settings Backup</h2>",
    "<h3>Download Settings</h3>",
    "<p>Download your current settings as a JSON file. This includes all settings, your service order with its anchors and automatic logins, the channels you ",
    "disabled, and the table's columns and sort, but does not include channel definitions.</p>",
    "<h3>Import Settings</h3>",
    html("<p>Import a previously saved settings file. ", escapeHtml(importNote), "</p>"),
    "<div class=\"backup-acts\">",
    html("<button type=\"button\" class=\"btn btn-tinted\" data-click-action=\"", ACTIONS.exportConfig, "\">Download Settings</button>"),
    html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.triggerSettingsImport, "\">Import Settings</button>"),
    html("<input type=\"file\" id=\"import-settings-file\" accept=\".json\" data-change-action=\"", ACTIONS.importConfig, "\" hidden>"),
    "</div>",
    "</div>",

    // Channels backup card.
    "<div class=\"backup-card card\">",
    "<h2>Channels Backup</h2>",
    "<h3>Download Channels</h3>",
    "<p>Download your channel definitions as a JSON file. This includes the channels you added, your changes to predefined channels, and each channel's source order, ",
    "switches and anchors.</p>",
    "<h3>Import Channels</h3>",
    "<p>Import channel definitions from a previously saved file. This will <strong>replace all existing user channels</strong>, and their source orders when the file ",
    "holds them.</p>",
    "<div class=\"backup-acts\">",
    html("<button type=\"button\" class=\"btn btn-tinted\" data-click-action=\"", ACTIONS.exportChannels, "\">Download Channels</button>"),
    html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.triggerChannelsImport, "\">Import Channels</button>"),
    html("<input type=\"file\" id=\"import-channels-file\" accept=\".json\" data-change-action=\"", ACTIONS.importChannels, "\" hidden>"),
    "</div>",
    "</div>",
    "</div>"
  ], "\n");
}

/**
 * Generates the Channels tab content. This wraps the channel summary, the toolbar and the channels panel from routes/config/channels/table.ts, the Services
 * panel from routes/config/channels/servicesPanel.ts, the Custom Profiles panel and profile wizard modal from routes/config/services.ts, and includes the
 * profile-test dialog. The summary follows the tab's title, and the subtab bar heads a row that holds the Channels subtab's toolbar and Custom Profiles' beside
 * the tab list, outside its element, the stylesheet showing the summary and each toolbar on its own subtab alone.
 * @returns HTML content for the Channels tab.
 */
export function generateChannelsTabContent(): Markup {

  return joinMarkup([

    generateChannelSummary(),

    // Channels subtab bar. Uses scoped CSS classes to avoid collision with Settings tab subtabs. Each button renders unselected, because the root element
    // carries the selection, the stylesheet marks the selected button from it, and the subtab switcher sets aria-selected. A press and the bar's Left and Right
    // arrows reach the bar's switch through the action dispatcher.
    "<div class=\"channels-subtab-row\">",
    html("<div class=\"channels-subtab-bar\" role=\"tablist\" data-keydown-action=\"", ACTIONS.moveChannelsSubtab, "\">"),
    ...CHANNELS_SUBTABS.map((tab) => html("<button type=\"button\" class=\"channels-subtab-btn\" data-channels-subtab=\"", escapeHtml(tab.id),
      "\" role=\"tab\" aria-selected=\"false\" data-click-action=\"", ACTIONS.switchChannelsSubtab, "\">", escapeHtml(tab.label), "</button>")),
    "</div>",
    generateChannelToolbar(),
    generateProfileToolbar(),
    "</div>",

    // Channels subtab panel. Each subtab panel's id is its group's prefix and its subtab's id, as every show rule reads it.
    html("<div id=\"", escapeHtml(CHANNELS_SUBTAB_GROUP.panelPrefix + "channels"), "\" class=\"channels-subtab-panel\">"),
    "<div class=\"section\">",
    generateChannelsPanel(),
    "</div>",
    "</div>",

    // Services subtab panel. The section outlives each panel the server answers a write with, because the list control's listeners are delegated on it.
    html("<div id=\"", escapeHtml(CHANNELS_SUBTAB_GROUP.panelPrefix + "services"), "\" class=\"channels-subtab-panel\">"),
    "<div class=\"section\">",
    generateServicesPanel(),
    "</div>",
    "</div>",

    // Custom Profiles subtab panel.
    html("<div id=\"", escapeHtml(CHANNELS_SUBTAB_GROUP.panelPrefix + "custom-profiles"), "\" class=\"channels-subtab-panel\">"),
    "<div class=\"section\">",
    generateCustomProfilesPanel(),
    "</div>",
    "</div>",

    // Profile builder wizard modal.
    generateProfileWizardModal(),

    // Test flow dialog. Shown when the user starts a profile test to check selectors against a live page. Check Selectors stands under the sentence, with the
    // check's counts beneath it, and Done alone in the foot closes the test. It has no X, so it keeps Escape to itself.
    generateWizardModal({

      body: joinMarkup([
        html("<p id=\"test-modal-status\">A Chrome window has been opened on the PrismCast server. Navigate to the site and verify that your profile works.</p>"),
        html("<button type=\"button\" class=\"btn btn-tinted\" id=\"test-check-btn\" data-click-action=\"", ACTIONS.checkSelectors, "\">Check Selectors</button>"),
        html("<div id=\"test-selector-results\" hidden></div>") ], "\n"),
      buttons: [{ action: ACTIONS.endProfileTest, label: "Done", position: "right", variant: "primary" }],
      closable: false,
      id: "test-modal",
      title: "Profile Test"
    })
  ], "\n");
}

/**
 * Generates the Logs tab content: the level filter, the reload control, the log stream's state, and the area the page's log viewer draws the log in, which it
 * streams while the tab shows. The level filter is a radio group drawn as the segmented control, offering All and every level the logs route filters on, with All
 * chosen as the page is served, and each radio's change runs the one action that loads the history at the level chosen.
 * @returns HTML content for the Logs tab.
 */
export function generateLogsContent(): Markup {

  // All asks for no level, so its value is empty.
  const choices = [ { label: "All", level: "" }, ...LOG_LEVEL_FILTERS ];

  return joinMarkup([
    "<div class=\"log-controls\">",
    "<div class=\"log-level\">",
    "<span id=\"log-level-label\" class=\"log-level-label\">Level:</span>",
    "<div id=\"log-level\" class=\"log-level-choices\" role=\"radiogroup\" aria-labelledby=\"log-level-label\">",
    ...choices.map(({ label, level }) => html("<label class=\"log-level-choice\"><input type=\"radio\" class=\"log-level-radio\" name=\"log-level\" value=\"",
      escapeHtml(level), "\"", (level === "") ? " checked" : "", " data-change-action=\"", ACTIONS.logLevelChange, "\">", escapeHtml(label), "</label>")),
    "</div>",
    "</div>",
    html("<button class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.reloadLogs, "\">Reload History</button>"),
    "<span id=\"sse-status\" class=\"log-stream-state\"></span>",
    "</div>",
    "<div id=\"log-container\" class=\"log-viewer\">",
    "<div class=\"log-connecting\">Connecting...</div>",
    "</div>"
  ], "\n");
}

/**
 * Generates the Settings tab content with subtabs for general, advanced, and backup.
 * @returns HTML content for the Settings tab.
 */
export function generateConfigContent(): Markup {

  /* The environment overrides and the pending view are each resolved once here and handed to every generator below in one context. The generators render a
   * disabled field and a badge for each setting the environment owns, and a marker for each saved setting the running process has not taken, so resolving
   * either per generator - or per advanced section, as the pass-through would do - would walk CONFIG_METADATA, process.env and the configuration gap once per
   * section for answers that cannot change inside one render.
   */
  const context = { envOverrides: getEnvOverrides(), pending: collectPendingSettings() };
  const lines: Markup[] = [];

  /* The subtab row: the subtab bar, settings tabs plus Backup, then beside the tab list and outside its element the one Reset to Defaults, which resets the
   * subtab that shows and steps aside on Backup, where it resets nothing, as the settings buttons do. Each subtab button renders unselected, because the root
   * element carries the selection, the stylesheet marks the selected button from it, and the subtab switcher sets aria-selected. A press and the bar's Left and
   * Right arrows reach the bar's switch through the action dispatcher.
   */
  lines.push(html("<div class=\"subtab-row\">"));
  lines.push(html("<div class=\"subtab-bar\" role=\"tablist\" data-keydown-action=\"", ACTIONS.moveConfigSubtab, "\">"));

  for(const tab of CONFIG_SUBTABS) {

    lines.push(html("<button type=\"button\" class=\"subtab-btn\" data-subtab=\"", escapeHtml(tab.id), "\" role=\"tab\" aria-selected=\"false\" data-click-action=\"",
      ACTIONS.switchConfigSubtab, "\">", escapeHtml(tab.label), "</button>"));
  }

  lines.push(html("</div>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary subtab-reset\" data-click-action=\"", ACTIONS.resetTabToDefaults, "\">Reset to Defaults</button>"));
  lines.push(html("</div>"));

  // Environment variable warning if applicable, under the subtab row on every subtab.
  if(context.envOverrides.size > 0) {

    lines.push(html("<div class=\"warning\">"));
    lines.push(html("<div class=\"warning-title\">Environment Variable Overrides</div>"));
    lines.push(html("Some settings are overridden by environment variables and cannot be changed through this interface. "));
    lines.push(html("To modify these settings, update your environment variables and restart the server."));
    lines.push(html("</div>"));
  }

  // Start the settings form (wraps the settings and advanced subtabs, not backup).
  lines.push(html("<form id=\"settings-form\" class=\"settings-form\" data-submit-action=\"", ACTIONS.submitSettingsForm, "\" data-submit-prevent-default>"));

  // General subtab panel with non-collapsible section headers. Each subtab panel's id is its group's prefix and its subtab's id, as every show rule reads it.
  lines.push(html("<div id=\"", escapeHtml(CONFIG_SUBTAB_GROUP.panelPrefix + "settings"), "\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateSettingsTabContent(context));
  lines.push(html("</div>"));

  // Advanced subtab panel with collapsible sections.
  lines.push(html("<div id=\"", escapeHtml(CONFIG_SUBTAB_GROUP.panelPrefix + "advanced"), "\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateAdvancedTabContent(context));
  lines.push(html("</div>"));

  /* The settings buttons, the bar that floats at the window's foot over the form's subtabs: the count of settings that differ from what is saved and Discard
   * Changes, which the page shows while any does, then Reset All to Defaults and Save last. The bar stands inside the form, so Save submits it, and the
   * stylesheet hides it on the Backup subtab. The Save label is the same in every mode, because each field's badge carries when a save of it takes effect.
   */
  lines.push(html("<div id=\"settings-buttons\" class=\"save-bar\">"));
  lines.push(html("<span id=\"unsaved-count\" class=\"save-bar-count\" hidden></span>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-quiet\" id=\"discard-btn\" data-click-action=\"", ACTIONS.discardSettingsChanges,
    "\" hidden>Discard Changes</button>"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"", ACTIONS.resetAllToDefaults, "\">Reset All to Defaults</button>"));
  lines.push(html("<button type=\"submit\" class=\"btn btn-primary\" id=\"save-btn\">", escapeHtml(SAVE_SETTINGS_LABEL), "</button>"));
  lines.push(html("</div>"));

  lines.push(html("</form>"));

  // Backup subtab panel (outside form since it doesn't contain settings inputs).
  lines.push(html("<div id=\"", escapeHtml(CONFIG_SUBTAB_GROUP.panelPrefix + "backup"), "\" class=\"subtab-panel\" role=\"tabpanel\">"));
  lines.push(generateBackupPanel());
  lines.push(html("</div>"));

  // Config path display.
  lines.push(generateSettingsFormFooter());

  return joinMarkup(lines, "\n");
}
