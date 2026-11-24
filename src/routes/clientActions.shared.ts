/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * clientActions.shared.ts: Typed identifiers for the project-wide client-side action dispatcher, which the server's markup and the page's code read.
 */

/* This module is the single source of truth for client-side action names. The values are the kebab-case identifiers the dispatcher in webui/kit/actions.ts
 * routes events against (data-<event>-action="name", registerAction(ACTIONS.<key>, handler)); the keys are camelCase identifiers callers use to reference them
 * from TypeScript. Server-side renderers (the routes/* tree) and the page modules' registrations both flow through ACTIONS.<name>, and registerAction takes an
 * ActionName alone, so:
 *
 *   - A typo at any callsite is a compile error - the property access on ACTIONS fails type-check.
 *   - Renaming an action is one edit in this file; both the HTML emission and the registration update through their shared reference.
 *   - Deleting an action breaks every callsite that consumes it - removing the key cascades through the type system to every dangling reference.
 *
 * Coverage of the action surface is enforced by the runtime collision check (registerAction throws on duplicates), the runtime typo warning (the dispatcher
 * console.warns on unregistered names), and the page-wide rows of test/e2e/dom-runtime/landing-page.test.ts (every action id has a handler once the page's entry
 * has run, and every action the page and its modules write names an id). This file's role is the fourth layer: compile-time linkage so identifiers cannot drift
 * in either direction during normal development.
 *
 * Conventions for adding a new action:
 *   1. Choose a kebab-case identifier that names the action's intent (verb-object), not the function it calls. Examples: "save-profile", "open-tag-manager".
 *   2. Add a camelCase key here whose string value is that identifier. Keep the list alphabetical by key.
 *   3. Reference ACTIONS.<key> in the renderer's data-<event>-action emission AND in the registerAction call of the start-up of the feature that owns the
 *      action. Never re-type the string.
 */
export const ACTIONS = {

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
  copyOverviewPlaylistUrl: "copy-overview-playlist-url",
  copyPlaylistHintUrl: "copy-playlist-hint-url",
  copyStreamUrl: "copy-stream-url",
  createTag: "create-tag",
  createTagOnEnter: "create-tag-on-enter",
  cycleTheme: "cycle-theme",
  deleteChannel: "delete-channel",
  deleteTag: "delete-tag",
  deleteUserProfile: "delete-user-profile",
  discardChannelEdits: "discard-channel-edits",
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
  importChannels: "import-channels",
  importConfig: "import-config",
  importM3u: "import-m3u",
  keepCurrentSetup: "keep-current-setup",
  keepEditingChannel: "keep-editing-channel",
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
  reloadLogs: "reload-logs",
  removeSourceRow: "remove-source-row",
  resetAllToDefaults: "reset-all-to-defaults",
  resetChannelField: "reset-channel-field",
  resetSetting: "reset-setting",
  resetSourceOrders: "reset-source-orders",
  resetSourceRows: "reset-source-rows",
  resetTabToDefaults: "reset-tab-to-defaults",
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
  showPlaylistHint: "show-playlist-hint",
  skipSetup: "skip-setup",
  startInlineEdit: "start-inline-edit",
  startServiceExport: "start-service-export",
  startServiceImport: "start-service-import",
  startServiceLogin: "start-service-login",
  startSourceLogin: "start-source-login",
  startTagRename: "start-tag-rename",
  startUpgrade: "start-upgrade",
  submitBrowseChannels: "submit-browse-channels",
  submitChannelFormAdd: "submit-channel-form-add",
  submitChannelFormEdit: "submit-channel-form-edit",
  submitSettingsForm: "submit-settings-form",
  switchChannelsSubtab: "switch-channels-subtab",
  switchConfigSubtab: "switch-config-subtab",
  switchEditorTab: "switch-editor-tab",
  switchMainTab: "switch-main-tab",
  toggleAdvancedFields: "toggle-advanced-fields",
  toggleBrowseChannel: "toggle-browse-channel",
  toggleBrowseSelectAll: "toggle-browse-select-all",
  toggleChannelHealthPanel: "toggle-channel-health-panel",
  toggleChannelLoginPanel: "toggle-channel-login-panel",
  toggleColumn: "toggle-column",
  toggleCopyMenu: "toggle-copy-menu",
  toggleDisabledVisibility: "toggle-disabled-visibility",
  toggleDropdown: "toggle-dropdown",
  toggleExportAll: "toggle-export-all",
  toggleHdhr: "toggle-hdhr",
  toggleHealthPopover: "toggle-health-popover",
  toggleInlineTagDropdown: "toggle-inline-tag-dropdown",
  toggleLoginAlert: "toggle-login-alert",
  togglePredefinedChannel: "toggle-predefined-channel",
  toggleProfileFlag: "toggle-profile-flag",
  toggleProfileReference: "toggle-profile-reference",
  toggleSection: "toggle-section",
  toggleServiceLoginNote: "toggle-service-login-note",
  toggleServiceRow: "toggle-service-row",
  toggleSource: "toggle-source",
  toggleSourceSettings: "toggle-source-settings",
  toggleStrategyField: "toggle-strategy-field",
  toggleStreamDetails: "toggle-stream-details",
  toggleStreamPopover: "toggle-stream-popover",
  toggleTagColumnFilter: "toggle-tag-column-filter",
  triggerChannelsImport: "trigger-channels-import",
  triggerM3uImport: "trigger-m3u-import",
  triggerSettingsImport: "trigger-settings-import",
  updateCheckboxList: "update-checkbox-list",
  updateTagsHidden: "update-tags-hidden",
  useSuggestedUrl: "use-suggested-url"
} as const;

/**
 * Compile-time union of every valid action name, derived from ACTIONS so it cannot drift. Action-accepting fields such as WizardModalButton.action and
 * ButtonOptions.action currently accept a plain string rather than this union; adopting ActionName on those fields is a future tightening this type makes
 * available, not a guarantee those fields already enforce.
 */
export type ActionName = (typeof ACTIONS)[keyof typeof ACTIONS];
