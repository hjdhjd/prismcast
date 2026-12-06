/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clientActions.shared.ts: Typed identifiers for the project-wide client-side action dispatcher, and the attributes that carry them for each event it routes
 * with the writer of an action's attribute, which the server's markup and the page's code read.
 */

import type { Markup } from "../../utils/rules/markup.shared.ts";
import { html } from "../../utils/rules/markup.shared.ts";

/* This module is the single source of truth for client-side action names. The values are the kebab-case identifiers the dispatcher in webui/kit/actions/actions.ts
 * routes events against (data-<event>-action="name", registerAction(ACTIONS.<key>, handler)); the keys are camelCase identifiers callers use to reference them
 * from TypeScript. Server-side renderers (the routes/* tree) and the page modules' registrations both flow through ACTIONS.<name>, and registerAction takes an
 * ActionName alone, so:
 *
 *   - A typo at any callsite is a compile error - the property access on ACTIONS fails type-check.
 *   - Renaming an action is one edit in this file; both the HTML emission and the registration update through their shared reference.
 *   - Deleting an action breaks every callsite that consumes it - removing the key cascades through the type system to every dangling reference.
 *
 * Coverage of the action surface is enforced by the runtime collision check (registerAction throws on duplicates), the runtime typo warning (the dispatcher
 * console.warns on unregistered names), and the page-wide rows of test/integration/dom-runtime/landing-page.test.ts (every action id has a handler once the page's entry
 * has run, and every action the page and its modules write names an id). This file's role is the fourth layer: compile-time linkage so identifiers cannot drift
 * in either direction during normal development.
 *
 * Conventions for adding a new action:
 *   1. Choose a kebab-case identifier that names the action's intent (verb-object), not the function it calls. Examples: "save-profile", "open-tag-manager".
 *   2. Add a camelCase key here whose string value is that identifier. Keep the list alphabetical by key.
 *   3. Reference ACTIONS.<key> in the markup's actionAttribute(<event>, ACTIONS.<key>) AND in the registerAction call of the start-up of the feature that owns
 *      the action. Never re-type the string.
 */
export const ACTIONS = {

  acceptQuestion: "accept-question",
  addCustomSource: "add-custom-source",
  addWizardDomain: "add-wizard-domain",
  applyTagColumnFilter: "apply-tag-column-filter",
  authDone: "auth-done",
  authSkip: "auth-skip",
  authStart: "auth-start",
  autoNumberChannels: "auto-number-channels",
  bulkToggleHdhr: "bulk-toggle-hdhr",
  bulkTogglePredefined: "bulk-toggle-predefined",
  bulkToggleTag: "bulk-toggle-tag",
  cancelPendingRestart: "cancel-pending-restart",
  channelTableSort: "channel-table-sort",
  checkBrowseAgain: "check-browse-again",
  checkForUpdates: "check-for-updates",
  checkSelectors: "check-selectors",
  chooseBaseProfile: "choose-base-profile",
  chooseProfileStrategy: "choose-profile-strategy",
  closeChangelogModal: "close-changelog-modal",
  closeChannelEditor: "close-channel-editor",
  closeChannelFormOnEscape: "close-channel-form-on-escape",
  closeExportModal: "close-export-modal",
  closeImportModal: "close-import-modal",
  closeTagManager: "close-tag-manager",
  copyOverviewAddress: "copy-overview-address",
  copyPlaylistHintUrl: "copy-playlist-hint-url",
  copyStreamUrl: "copy-stream-url",
  createTag: "create-tag",
  createTagOnEnter: "create-tag-on-enter",
  cycleTheme: "cycle-theme",
  declineQuestion: "decline-question",
  deleteChannel: "delete-channel",
  deleteTag: "delete-tag",
  deleteUserProfile: "delete-user-profile",
  discardSettingsChanges: "discard-settings-changes",
  dismissServiceLogin: "dismiss-service-login",
  editUserProfile: "edit-user-profile",
  endLogin: "end-login",
  endProfileTest: "end-profile-test",
  executeExport: "execute-export",
  executeImport: "execute-import",
  exportChannels: "export-channels",
  exportConfig: "export-config",
  finishSetup: "finish-setup",
  forceRestart: "force-restart",
  hideAddChannelForm: "hide-add-channel-form",
  hideEditForm: "hide-edit-form",
  hideGetStarted: "hide-get-started",
  importChannels: "import-channels",
  importConfig: "import-config",
  importM3u: "import-m3u",
  keepCurrentSetup: "keep-current-setup",
  logLevelChange: "log-level-change",
  moveChannelsSubtab: "move-channels-subtab",
  moveConfigSubtab: "move-config-subtab",
  moveEditorTab: "move-editor-tab",
  moveMainTab: "move-main-tab",
  openBrowseModal: "open-browse-modal",
  openChangelogModal: "open-changelog-modal",
  openChannelSources: "open-channel-sources",
  openSetupWizard: "open-setup-wizard",
  openTagManager: "open-tag-manager",
  openWizard: "open-wizard",
  pickBrowseService: "pick-browse-service",
  previewServicePack: "preview-service-pack",
  reloadLogs: "reload-logs",
  removeSourceRow: "remove-source-row",
  resetAllToDefaults: "reset-all-to-defaults",
  resetChannelField: "reset-channel-field",
  resetSetting: "reset-setting",
  resetSourceOrders: "reset-source-orders",
  resetSourceRows: "reset-source-rows",
  resetTabToDefaults: "reset-tab-to-defaults",
  restartFromOverview: "restart-from-overview",
  restoreTag: "restore-tag",
  revertChannel: "revert-channel",
  saveAutomaticLogin: "save-automatic-login",
  saveAutomaticRanking: "save-automatic-ranking",
  saveProfile: "save-profile",
  saveServiceAnchor: "save-service-anchor",
  saveServiceOrder: "save-service-order",
  saveServicesPrompt: "save-services-prompt",
  selectServicePill: "select-service-pill",
  showAddChannelForm: "show-add-channel-form",
  showEditForm: "show-edit-form",
  showHelpSection: "show-help-section",
  skipSetup: "skip-setup",
  startInlineEdit: "start-inline-edit",
  startServiceExport: "start-service-export",
  startServiceImport: "start-service-import",
  startServiceLogin: "start-service-login",
  startSourceLogin: "start-source-login",
  startTagRename: "start-tag-rename",
  startUpgrade: "start-upgrade",
  stopStream: "stop-stream",
  submitBrowseChannels: "submit-browse-channels",
  submitChannelFormAdd: "submit-channel-form-add",
  submitChannelFormEdit: "submit-channel-form-edit",
  submitSettingsForm: "submit-settings-form",
  switchChannelsSubtab: "switch-channels-subtab",
  switchConfigSubtab: "switch-config-subtab",
  switchEditorTab: "switch-editor-tab",
  switchMainTab: "switch-main-tab",
  toggleBrowseChannel: "toggle-browse-channel",
  toggleBrowseSelectAll: "toggle-browse-select-all",
  toggleChannelHealthPanel: "toggle-channel-health-panel",
  toggleChannelLoginPanel: "toggle-channel-login-panel",
  toggleColumn: "toggle-column",
  toggleDisabledVisibility: "toggle-disabled-visibility",
  toggleExportAll: "toggle-export-all",
  toggleHdhr: "toggle-hdhr",
  toggleInlineTagDropdown: "toggle-inline-tag-dropdown",
  toggleMoreMenu: "toggle-more-menu",
  togglePredefinedChannel: "toggle-predefined-channel",
  toggleProfileFlag: "toggle-profile-flag",
  toggleProfileReference: "toggle-profile-reference",
  toggleServiceLoginNote: "toggle-service-login-note",
  toggleServiceRow: "toggle-service-row",
  toggleSource: "toggle-source",
  toggleSourceSettings: "toggle-source-settings",
  toggleStrategyField: "toggle-strategy-field",
  toggleStreamDetails: "toggle-stream-details",
  toggleTagColumnFilter: "toggle-tag-column-filter",
  triggerChannelsImport: "trigger-channels-import",
  triggerM3uImport: "trigger-m3u-import",
  triggerSettingsImport: "trigger-settings-import",
  updateCheckboxList: "update-checkbox-list",
  updateTagsHidden: "update-tags-hidden",
  useSuggestedUrl: "use-suggested-url"
} as const;

/**
 * Compile-time union of every valid action name, derived from ACTIONS so it cannot drift. Action-accepting fields such as WizardModalButton.action accept a
 * plain string rather than this union; adopting ActionName on those fields is a tightening this type makes available, not a guarantee those fields enforce.
 */
export type ActionName = (typeof ACTIONS)[keyof typeof ACTIONS];

/**
 * The events the dispatcher routes, in the order it starts listening for them.
 */
export const DISPATCHED_EVENTS = [ "click", "change", "keydown", "submit" ] as const;

/**
 * An event the dispatcher routes.
 */
export type DispatchedEvent = (typeof DISPATCHED_EVENTS)[number];

/**
 * The attribute that names a trigger's action for each event the dispatcher routes, data-<event>-action, which the server's markup and the page's code write and
 * the dispatcher reads to find the trigger an event reaches.
 */
export const ACTION_ATTRIBUTES = {

  change: "data-change-action",
  click: "data-click-action",
  keydown: "data-keydown-action",
  submit: "data-submit-action"
} as const satisfies Record<DispatchedEvent, string>;

/**
 * The attribute that prevents the default of each event the dispatcher routes, data-<event>-prevent-default, for that event alone, which the markup writes on the
 * element or an ancestor of it and the dispatcher reads before any element-level listener hears the event.
 */
export const PREVENT_DEFAULT_ATTRIBUTES = {

  change: "data-change-prevent-default",
  click: "data-click-prevent-default",
  keydown: "data-keydown-prevent-default",
  submit: "data-submit-prevent-default"
} as const satisfies Record<DispatchedEvent, string>;

/**
 * Writes the attribute that names a trigger's action for an event, with its quoted value, for an opening tag the markup spells out. Every action id is a
 * kebab-case word the source spells out, so the value needs no escape.
 * @param event - The event the trigger answers.
 * @param action - The action the event runs.
 * @returns The attribute, data-<event>-action="<action>".
 */
export function actionAttribute(event: DispatchedEvent, action: ActionName): Markup {

  return html(ACTION_ATTRIBUTES[event], "=\"", action, "\"");
}
