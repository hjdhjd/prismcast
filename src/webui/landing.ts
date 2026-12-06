/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * landing.ts: The landing page's entry, which starts every feature of the page in order before the first paint.
 */

import { showAddressedRow, startTabs } from "./tabs/tabs.ts";
import { KIT_START_UPS } from "./kit/startUps/start.ts";
import type { StartUp } from "./kit/startUps/startUps.ts";
import { runStartUps } from "./kit/startUps/startUps.ts";
import { startAddForm } from "./channels/addForm.ts";
import { startBackup } from "./settings/backup.ts";
import { startBrowse } from "./channels/browse.ts";
import { startCellEditing } from "./channels/inlineEdit.ts";
import { startChangelog } from "./system/changelog.ts";
import { startChannelActions } from "./channels/actions.ts";
import { startChannelEditor } from "./channels/editor.ts";
import { startChannelsSubtab } from "./channels/subtab.ts";
import { startColumns } from "./channels/columns.ts";
import { startConfigSubtab } from "./settings/subtab.ts";
import { startHelp } from "./help/help.ts";
import { startIcons } from "./channels/icons.ts";
import { startImmediateSaves } from "./services/saves.ts";
import { startLogViewer } from "./logs/logs.ts";
import { startLogin } from "./system/login.ts";
import { startPendingToast } from "./system/pendingToast.ts";
import { startProfilePanel } from "./profiles/panel.ts";
import { startProfileTesting } from "./profiles/test.ts";
import { startProfileWizard } from "./profiles/wizard.ts";
import { startQualityPresets } from "./settings/presets.ts";
import { startRestartDialog } from "./system/restart.ts";
import { startRowLocator } from "./services/locate.ts";
import { startServicePacks } from "./profiles/packs.ts";
import { startServicesPrompt } from "./services/prompt.ts";
import { startServicesTab } from "./services/saveQueue.ts";
import { startSettingsFields } from "./settings/fields.ts";
import { startSettingsForm } from "./settings/form.ts";
import { startSettingsSections } from "./settings/sections.ts";
import { startSetupWizard } from "./channels/setup.ts";
import { startSourceOrderReset } from "./services/reset.ts";
import { startSourcePanels } from "./channels/sourcePanels.ts";
import { startSourceRows } from "./channels/sourceRows.ts";
import { startStatusDisplay } from "./status/stream.ts";
import { startSuggestions } from "./channels/suggestions.ts";
import { startTabSelection } from "./tabs/selection.ts";
import { startTagDropdown } from "./channels/tagDropdown.ts";
import { startTags } from "./channels/tags.ts";
import { startTheme } from "./kit/theme/theme.ts";
import { startUpgradeButton } from "./system/upgrade.ts";

/* The page names this entry in its head with a tag that holds the first paint until it has run, so every load-time effect is in the first frame: the stored
 * theme, then each tab group's selection, which removes the load notice, then the kit, whose listeners stand ahead of every feature's. The log viewer starts before
 * the tabs, so its tabactivated listener hears the tabs' first switch. The Channels tab's features start after the tabs: its subtab bar, Custom Profiles, Browse,
 * the Setup Wizard, which a first visit opens as its start-up ends, and the tags, then the drawing of every service icon, ahead of the Services tab's
 * copy of its panel. The channel table's features follow, in the order their listeners run, since each runs in the order it was added: the channel editor and
 * its Sources tab, the edits in a row's own cells, the inline tag menu and the source panels, then the Services tab, its reset, its controls that save as they
 * change and its row locator, then the channel actions, the columns, the add form and the selector suggestions it and the editor offer, and the upgrade prompt,
 * which opens as its start-up ends. The Settings tab's features and the page's own flows follow in the same way: the Advanced subtab's sections kept open, the subtab
 * bar, the toast queued before a reload, the login client, the settings fields and the quality presets, whose listeners stand in that order, the save, the backup, Help
 * with its list and search, the restart dialog, the version display and the upgrade. The status display starts after them, above the restart dialog and the Browse window
 * it reaches. The row step runs last, once every feature has started and the Services tab's rows stand.
 *
 * The kit's runner runs each start-up so that one that throws leaves every start-up after it running. The entry evaluates in one turn, with no top-level await,
 * because the browser waits for nothing more before it dispatches DOMContentLoaded.
 *
 * The page's one AbortController owns every listener a start-up adds on a target that lives as long as the page. Nothing aborts it in a user's page, because a
 * page the browser restores from its back-forward cache must come back with every listener it had, and the DOM tier aborts it as it closes a page.
 */

/**
 * The page's controller, whose signal every start-up's listeners take.
 */
export const pageController = new AbortController();

// The start-ups, in the order they run.
const startUps: readonly StartUp[] = [

  startTheme,
  startTabSelection,
  ...KIT_START_UPS,
  startLogViewer,
  startTabs,
  startChannelsSubtab,
  startProfilePanel,
  startServicePacks,
  startProfileWizard,
  startProfileTesting,
  startBrowse,
  startSetupWizard,
  startTags,
  startIcons,
  startChannelEditor,
  startSourceRows,
  startCellEditing,
  startTagDropdown,
  startSourcePanels,
  startServicesTab,
  startSourceOrderReset,
  startImmediateSaves,
  startRowLocator,
  startChannelActions,
  startColumns,
  startAddForm,
  startSuggestions,
  startServicesPrompt,
  startSettingsSections,
  startConfigSubtab,
  startPendingToast,
  startLogin,
  startSettingsFields,
  startQualityPresets,
  startSettingsForm,
  startBackup,
  startHelp,
  startRestartDialog,
  startChangelog,
  startUpgradeButton,
  startStatusDisplay,
  showAddressedRow
];

runStartUps(startUps, pageController.signal);
