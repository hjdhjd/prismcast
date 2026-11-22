/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config.ts: Client-side JavaScript generator for the PrismCast configuration subtab.
 */
import { PENDING_PATH_ATTRIBUTE, RESTART_SETTINGS_SENTENCE, SAVE_SETTINGS_LABEL } from "../../config/vocabulary.ts";
import { generatePlaceAnchoredDeclaration, generateRankingDetailDeclaration, generateSourcesViewWordsDeclaration } from "../../config/channels/editor.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CONFIG_SUBTAB_GROUP } from "../tabGroups.ts";
import { VIDEO_QUALITY_PRESETS } from "../../../config/presets.ts";
import { generateLeaveNoticeLabelDeclaration } from "../../config/channels/servicesPanel.ts";

/**
 * Generates the configuration subtab script block containing the form handling, preset auto-fill, and import/export client-side logic. Functions are exposed on
 * window so the action dispatcher's registerAction handlers and the other tab scripts (status.ts, channels.ts) can call them.
 * @returns HTML script block with configuration subtab functions.
 */
export function generateConfigSubtabScript(): string {

  // Build preset data for auto-filling bitrate and frame rate when preset changes. Viewport is derived server-side and not included here.
  const presetBlocks: string[] = [];

  for(const preset of VIDEO_QUALITY_PRESETS) {

    // Only include bitrate and frame rate, not viewport (viewport is derived from preset server-side).
    const bitrateValue = preset.values["streaming.videoBitsPerSecond"];
    const frameRateValue = preset.values["streaming.frameRate"];

    // Convert bitrate from bps to Mbps for display.
    const block = [
      "    '" + preset.id + "': {",
      "      'streaming-videoBitsPerSecond': " + String(bitrateValue / 1000000) + ",",
      "      'streaming-frameRate': " + String(frameRateValue),
      "    }"
    ].join("\n");

    presetBlocks.push(block);
  }

  return [
    "<script>",
    "(function() {",

    // The words this script shares with the page, each emitted once through JSON.stringify so no constant carries a quoting rule of its own.
    "  const PENDING_PATH_ATTRIBUTE = " + JSON.stringify(PENDING_PATH_ATTRIBUTE) + ";",
    "  const RESTART_SETTINGS_SENTENCE = " + JSON.stringify(RESTART_SETTINGS_SENTENCE) + ";",
    "  const SAVE_SETTINGS_LABEL = " + JSON.stringify(SAVE_SETTINGS_LABEL) + ";",

    // Preset values for auto-filling bitrate and frame rate.
    "  const presetValues = {",
    presetBlocks.join(",\n"),
    "  };",

    // When quality preset changes, auto-fill bitrate and frame rate with preset values. This is attached as a change listener on the preset select.
    "  function onPresetChange(presetId) {",
    "    const values = presetValues[presetId];",
    "    if(!values) return;",
    "    for(const [ inputId, value ] of Object.entries(values)) {",
    "      const input = document.getElementById(inputId);",
    "      if(input) {",
    "        input.value = value;",
    "        input.dispatchEvent(new Event('input', { bubbles: true }));",
    "      }",
    "    }",
    "  }",

    // Hint appended to success toasts when a channel operation changes M3U playlist content that Channels DVR consumes.
    "  const PLAYLIST_HINT = ' Reload the playlist in Channels DVR to see this change.';",

    // Pending-toast helpers. sessionStorage access is wrapped here so private browsing mode does not crash showToastAfterReload or the page-load consumer.
    // The producer serializes the toast, the consumer reads and removes it in one call.
    "  function setPendingToast(message, type) {",
    "    try { sessionStorage.setItem('pendingToast', JSON.stringify({ message: message, type: type || 'success' })); }",
    "    catch(e) {}",
    "  }",
    "  function consumePendingToast() {",
    "    try {",
    "      const raw = sessionStorage.getItem('pendingToast');",
    "      if(!raw) return null;",
    "      sessionStorage.removeItem('pendingToast');",
    "      return JSON.parse(raw);",
    "    } catch(e) { console.warn('Pending toast data failed to read or parse.', e); return null; }",
    "  }",

    // Queue a toast to appear after the next page reload.
    "  function showToastAfterReload(message, type) {",
    "    setPendingToast(message, type);",
    "    location.reload();",
    "  }",

    // Interval handle for restart polling.
    "  let restartPollInterval = null;",

    /* The restart dialog's one piece of state: null while no dialog is open, otherwise the settle step of the save or import that opened it. The dialog's
     * cancel, its forced restart and the automatic restart at zero streams each read the step and clear the state before acting, so every way the dialog ends
     * settles as its opener would: a save's in place, an import's by a reload.
     */
    "  let pendingRestart = null;",

    // Show the pending restart dialog when streams are active, holding the opener's settle step for whichever way the dialog ends.
    "  function showPendingRestartDialog(streamCount, settle) {",
    "    pendingRestart = { settle: settle };",
    "    document.getElementById('restart-stream-count').textContent = streamCount;",
    "    document.getElementById('restart-dialog').style.display = 'flex';",
    "    updateRestartDialogStatus();",
    "  }",

    /* Update the restart dialog when stream count changes. Exposed on window so the status script's streamRemoved handler can trigger it across script blocks.
     *
     * The count comes from window.activeStreamCount, the channel the status script publishes over its own live stream state. When that channel is absent -
     * on a page where the status script never ran, or before it has - we return without acting, leaving #restart-stream-count showing whatever the server-
     * supplied value last wrote and leaving the dialog open for the operator to answer. Treating an unknown count as zero would fire the restart, and an
     * unknown count must never authorize a disruptive action; waiting for a manual decision is the safe direction.
     */
    "  function updateRestartDialogStatus() {",
    "    if(typeof activeStreamCount === 'undefined') { return; }",
    "    const count = activeStreamCount;",
    "    document.getElementById('restart-stream-count').textContent = count;",
    "    if((count === 0) && pendingRestart) {",
    "      const settle = pendingRestart.settle;",
    "      pendingRestart = null;",
    "      document.getElementById('restart-dialog').style.display = 'none';",
    "      triggerRestart(settle);",
    "    }",
    "  }",
    "  window.updateRestartDialogStatus = updateRestartDialogStatus;",

    // Cancel the pending restart. The settings marked Restart wait for the next restart, and the opener's settle step carries the sentence that says so.
    "  window.cancelPendingRestart = () => {",
    "    if(!pendingRestart) return;",
    "    const settle = pendingRestart.settle;",
    "    pendingRestart = null;",
    "    document.getElementById('restart-dialog').style.display = 'none';",
    "    settle('Restart cancelled. ' + RESTART_SETTINGS_SENTENCE, 'info');",
    "  };",

    // Force immediate restart despite active streams.
    "  window.forceRestart = async () => {",
    "    if(!pendingRestart) return;",
    "    const settle = pendingRestart.settle;",
    "    pendingRestart = null;",
    "    document.getElementById('restart-dialog').style.display = 'none';",
    "    try {",
    "      const res = await fetch('/config/restart-now', { method: 'POST' });",
    "      if(res.ok) {",
    "        waitForServerRestart(settle);",
    "      } else {",
    "        const data = await res.json();",
    "        throw new Error(data.message || 'Restart failed');",
    "      }",
    "    } catch(err) {",
    "      console.error('Forced restart request failed.', err);",
    "      settle('Failed to restart: ' + err.message, 'error');",
    "    }",
    "  };",

    // Trigger restart (called when streams reach 0). A refused request settles as a failed one does, so the user learns the restart did not happen.
    "  async function triggerRestart(settle) {",
    "    try {",
    "      const res = await fetch('/config/restart-now', { method: 'POST' });",
    "      if(!res.ok) {",
    "        throw new Error('The restart request was refused.');",
    "      }",
    "      waitForServerRestart(settle);",
    "    } catch(err) {",
    "      console.error('Restart request failed.', err);",
    "      settle('Failed to trigger restart. Please restart manually.', 'error');",
    "    }",
    "  }",

    // Wait for server restart by polling /health, then reload. A wait that times out settles through its caller's step, and a wait started while another polls
    // replaces the earlier interval and its step.
    "  function waitForServerRestart(settle) {",
    "    let attempts = 0;",
    "    const maxAttempts = 30;",
    "    showToast('Restarting server...', 'info', 0);",
    "    if(restartPollInterval) { clearInterval(restartPollInterval); }",
    "    restartPollInterval = setInterval(async () => {",
    "      attempts++;",
    "      try {",
    "        const res = await fetch('/health');",
    "        if(res.ok) {",
    "          clearInterval(restartPollInterval);",
    "          restartPollInterval = null;",
    "          showToastAfterReload('Server restarted.', 'success');",
    "        }",
    "      } catch(err) {",
    "        if(attempts >= maxAttempts) {",
    "          clearInterval(restartPollInterval);",
    "          restartPollInterval = null;",
    "          settle('Server did not restart within 30 seconds. Please check the server manually.', 'error');",
    "        }",
    "      }",
    "    }, 1000);",
    "  }",

    /* The server composes every pending-marker sentence and the client only places it. A response carries the whole pending view after the save, so every slot
     * is rewritten from it: a marker the save cleared is emptied and hidden, and nothing the page showed before survives. A save settles in place, because the
     * form already holds what it posted; an import settles by a reload carrying its toast, because it can change every field, the grey-outs and the channel
     * table at once, and a form left showing the pre-import values would post them back on the next save. Green is kept for a save that refused nothing and
     * left nothing waiting, so a blue toast tells the user to look at the markers.
     */
    "  function renderPendingSettings(pending) {",
    "    const texts = new Map(pending.map((entry) => [ entry.path, entry.text ]));",
    "    for(const slot of document.querySelectorAll('[' + PENDING_PATH_ATTRIBUTE + ']')) {",
    "      const text = texts.get(slot.getAttribute(PENDING_PATH_ATTRIBUTE)) ?? '';",
    "      slot.textContent = text;",
    "      slot.hidden = (text === '');",
    "    }",
    "  }",
    "  function applyConfigurationOutcome(data, options) {",
    "    if(data.willRestart) {",
    "      if(data.deferred) {",
    "        showPendingRestartDialog(data.activeStreams, options.settle);",
    "      } else {",
    "        waitForServerRestart(options.settle);",
    "      }",
    "      return;",
    "    }",
    "    const type = ((data.changes.rejected.length === 0) && (data.pending.length === 0)) ? 'success' : 'info';",
    "    options.settle(data.message || options.fallbackMessage, type);",
    "  }",

    // Open the changelog modal and fetch content dynamically. Also checks whether an upgrade button should be shown. Changelog items are escaped through the shared
    // window.escapeHtml SSOT installed by the shared utilities script, which loads before this one.
    "  window.openChangelogModal = async () => {",
    "    const modal = document.getElementById('changelog-modal');",
    "    if(!modal) return;",
    "    const title = modal.querySelector('.changelog-title');",
    "    const loading = modal.querySelector('.changelog-loading');",
    "    const content = modal.querySelector('.changelog-content');",
    "    const error = modal.querySelector('.changelog-error');",
    "    const upgradeBtn = document.getElementById('changelog-upgrade-btn');",
    "    modal.style.display = 'flex';",
    "    loading.style.display = 'block';",
    "    content.style.display = 'none';",
    "    error.style.display = 'none';",
    "    if(upgradeBtn) upgradeBtn.style.display = 'none';",
    "    try {",
    "      const res = await fetch('/version/changelog');",
    "      const data = await res.json();",
    "      loading.style.display = 'none';",
    "      title.textContent = \"What's new in v\" + data.displayVersion;",
    "      if(data.items && (data.items.length > 0)) {",
    "        let html = '<ul class=\"changelog-list\">';",
    "        for(const item of data.items) {",
    "          html += '<li>' + escapeHtml(item) + '</li>';",
    "        }",
    "        html += '</ul>';",
    "        content.innerHTML = html;",
    "        content.style.display = 'block';",
    "      } else {",
    "        error.style.display = 'block';",
    "      }",
    "      if(data.updateAvailable && upgradeBtn) { upgradeBtn.style.display = ''; }",
    "    } catch(err) {",
    "      console.error('Changelog request failed.', err);",
    "      loading.style.display = 'none';",
    "      error.style.display = 'block';",
    "    }",
    "  };",

    // Close the changelog modal.
    "  window.closeChangelogModal = () => {",
    "    const modal = document.getElementById('changelog-modal');",
    "    if(modal) { modal.style.display = 'none'; }",
    "  };",

    // Start the upgrade process from the changelog modal. Fetches upgrade info, confirms with the user if there are active streams, then executes the upgrade.
    "  window.startUpgrade = async () => {",
    "    try {",
    "      const infoRes = await fetch('/upgrade/info');",
    "      const info = await infoRes.json();",
    "      if(!info.upgradeable) {",
    "        closeChangelogModal();",
    "        const msg = info.method === 'docker'",
    "          ? 'Docker containers cannot be upgraded in-place. Pull the latest image and recreate the container.'",
    "          : 'Manual upgrade required: ' + info.upgradeCommand;",
    "        showToast(msg, 'info', 8000);",
    "        return;",
    "      }",
    // The stream count arrives over window.activeStreamCount, the channel the status script publishes. When it is absent we still ask, with a warning that
    // names no number, rather than skipping the prompt: an unknown count must never authorize a disruptive action, and this confirmation is the only thing
    // standing between the click and an interrupted recording.
    "      const streamCount = (typeof activeStreamCount !== 'undefined') ? activeStreamCount : null;",
    "      if(streamCount === null) {",
    "        if(!confirm('The active stream count is unavailable. Upgrading will interrupt any streams that are running. Continue?')) return;",
    "      } else if(streamCount > 0) {",
    "        if(!confirm('There are ' + streamCount + ' active stream(s). Upgrading will interrupt them. Continue?')) return;",
    "      }",
    "      closeChangelogModal();",
    "      showToast('Upgrading PrismCast...', 'info', 0);",
    "      const upgradeRes = await fetch('/upgrade', { method: 'POST' });",
    "      const result = await upgradeRes.json();",
    "      if(result.success && result.willRestart) {",
    "        waitForServerRestart(showToast);",
    // A success that did not ask us to poll can still mean the upgrade is unfinished, and the server's message is what tells those outcomes apart. An upgrade
    // handed to a detached helper is still running when the response lands, and it names the helper's log file so the user can follow it; an upgrade that ran
    // here is done. We render whatever the server said, keep a fallback sentence for a response that carries no message, and show the still-running case as an
    // advisory that lingers longer.
    "      } else if(result.success) {",
    "        let msg = result.message || 'Upgrade complete. Please restart PrismCast manually.';",
    "        if(result.logPath) { msg += ' Helper log: ' + result.logPath; }",
    "        showToast(msg, result.logPath ? 'info' : 'success', result.logPath ? 12000 : 8000);",
    "      } else {",
    "        showToast('Upgrade failed: ' + result.error, 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Upgrade request failed.', err);",
    "      showToast('Upgrade failed: ' + err.message, 'error');",
    "    }",
    "  };",

    // Check for updates manually. Updates the version link in-place when a new version is found.
    "  window.checkForUpdates = async () => {",
    "    const btn = document.querySelector('.version-check');",
    "    if(!btn || btn.classList.contains('checking')) return;",
    "    btn.classList.add('checking');",
    "    try {",
    "      const res = await fetch('/version/check', { method: 'POST' });",
    "      const data = await res.json();",
    "      btn.classList.remove('checking');",
    "      if(data.updateAvailable && data.latestVersion) {",
    "        const link = document.querySelector('.version-container .version');",
    "        if(link && !link.classList.contains('version-update')) {",
    "          link.textContent = 'v' + data.currentVersion + ' \\u2192 v' + data.latestVersion;",
    "          link.classList.add('version-update');",
    "        }",
    "      } else {",
    "        btn.classList.add('up-to-date');",
    "        setTimeout(() => { btn.classList.remove('up-to-date'); }, 2000);",
    "      }",
    "    } catch(err) {",
    "      console.error('Update check failed.', err);",
    "      btn.classList.remove('checking');",
    "      btn.classList.add('check-error');",
    "      setTimeout(() => { btn.classList.remove('check-error'); }, 2000);",
    "    }",
    "  };",

    // Clear all field error indicators.
    "  function clearFieldErrors() {",
    "    const errorInputs = document.querySelectorAll('.form-input.error, .form-select.error');",
    "    for(const errorInput of errorInputs) {",
    "      errorInput.classList.remove('error');",
    "    }",
    "    const errorMsgs = document.querySelectorAll('.form-error.dynamic');",
    "    for(const errorMsg of errorMsgs) {",
    "      errorMsg.remove();",
    "    }",
    "  }",

    // Display field-level errors from server response.
    "  function displayFieldErrors(errors) {",
    "    for(const [ path, message ] of Object.entries(errors)) {",
    "      const inputId = path.replaceAll('.', '-');",
    "      const input = document.getElementById(inputId);",
    "      if(input) {",
    "        input.classList.add('error');",
    "        const errorDiv = document.createElement('div');",
    "        errorDiv.className = 'form-error dynamic';",
    "        errorDiv.textContent = message;",
    "        input.closest('.form-group').appendChild(errorDiv);",
    "      }",
    "    }",
    "  }",

    // Set a form input's value, handling checkbox and standard input types uniformly.
    "  function setInputValue(input, value) {",
    "    if(input.type === 'checkbox') {",
    "      input.checked = value === 'true';",
    "    } else {",
    "      input.value = value;",
    "    }",
    "    if(input.hasAttribute('data-checkbox-list')) {",
    "      const values = JSON.parse(value || '[]');",
    "      const grid = input.closest('.form-group').querySelector('.checkbox-list-grid');",
    "      if(grid) {",
    "        const cbs = grid.querySelectorAll('input[type=\"checkbox\"]');",
    "        for(const cb of cbs) {",
    "          cb.checked = values.includes(cb.value);",
    "        }",
    "      }",
    "    }",
    "  }",

    // Get a form input's current value as a string, handling checkbox and standard input types uniformly.
    "  function getInputValue(input) {",
    "    return input.type === 'checkbox' ? String(input.checked) : input.value;",
    "  }",

    // Toggle dependent fields when a boolean checkbox changes. Fields with data-depends-on are visually greyed out and removed from the tab order when the
    // referenced checkbox is unchecked. This function is defined at the top level so that both event handlers and reset functions can call it.
    "  function updateDependentFields(checkboxId) {",
    "    const checkbox = document.getElementById(checkboxId);",
    "    if(!checkbox) return;",
    "    const dependents = document.querySelectorAll('[data-depends-on=\"' + checkboxId + '\"]');",
    "    for(const dependent of dependents) {",
    "      if(checkbox.checked) {",
    "        dependent.classList.remove('depends-disabled');",
    "      } else {",
    "        dependent.classList.add('depends-disabled');",
    "      }",
    "      const depInputs = dependent.querySelectorAll('input:not([type=\"hidden\"]), select');",
    "      for(const depInput of depInputs) {",
    "        depInput.tabIndex = checkbox.checked ? 0 : -1;",
    "      }",
    "    }",
    "  }",

    // A checkbox list's hidden input lists its members in grid order once a checkbox changes and in the stored order before, so order carries no meaning: lists
    // are equal when their sorted members are, the reading the server gives a list setting.
    "  function listMembersEqual(a, b) {",
    "    const left = JSON.parse(a || '[]').toSorted();",
    "    const right = JSON.parse(b || '[]').toSorted();",
    "    return (left.length === right.length) && left.every((member, index) => member === right[index]);",
    "  }",

    // Update modified indicators for a single input. A checkbox list compares its members with its default's in any order, and every other input compares its
    // value with its default as a string.
    "  function updateModifiedIndicator(input) {",
    "    const defaultVal = input.getAttribute('data-default');",
    "    const currentVal = getInputValue(input);",
    "    const formGroup = input.closest('.form-group');",
    "    if(!formGroup) return;",
    "    const isModified = input.hasAttribute('data-checkbox-list') ? !listMembersEqual(currentVal, defaultVal) : (currentVal !== defaultVal);",
    "    const dot = formGroup.querySelector('.modified-dot');",
    "    const resetBtn = formGroup.querySelector('.btn-reset');",
    "    if(isModified) {",
    "      formGroup.classList.add('modified');",
    "      if(!dot) {",
    "        const label = formGroup.querySelector('.form-label');",
    "        if(label) {",
    "          const newDot = document.createElement('span');",
    "          newDot.className = 'modified-dot';",
    "          newDot.title = 'Modified from default';",
    "          label.insertBefore(newDot, label.firstChild);",
    "        }",
    "      }",
    "      if(!resetBtn) {",
    "        const row = formGroup.querySelector('.form-row');",
    "        if(row) {",
    "          const path = input.getAttribute('name');",
    "          const btn = document.createElement('button');",
    "          btn.type = 'button';",
    "          btn.className = 'btn-reset';",
    "          btn.title = 'Reset to default';",
    "          btn.setAttribute('aria-label', 'Reset to default');",
    "          btn.innerHTML = '&#8635;';",

    // Mirror the server-rendered reset button (settings.ts): the project-wide action dispatcher routes the click via the registerAction handler installed below.
    "          btn.setAttribute('data-click-action', '" + ACTIONS.resetSetting + "');",
    "          btn.setAttribute('data-setting-path', path);",
    "          row.appendChild(btn);",
    "        }",
    "      }",
    "    } else {",
    "      formGroup.classList.remove('modified');",
    "      if(dot) dot.remove();",
    "      if(resetBtn) resetBtn.remove();",
    "    }",
    "  }",

    // Reset a single setting to its default value (client-side only). Dispatches both input and change events to match browser behavior: input for validation and
    // modified indicator updates, change for cascade handlers (e.g., preset dropdown updating bitrate and frame rate fields).
    "  window.resetSetting = (path) => {",
    "    const inputId = path.replaceAll('.', '-');",
    "    const input = document.getElementById(inputId);",
    "    if(!input) return;",
    "    const defaultVal = input.getAttribute('data-default');",
    "    if(defaultVal !== null) {",
    "      setInputValue(input, defaultVal);",
    "      input.dispatchEvent(new Event('input', { bubbles: true }));",
    "      input.dispatchEvent(new Event('change', { bubbles: true }));",
    "    }",
    "  };",

    // Reset all settings in a tab to defaults (client-side only). Works for both settings and advanced tabs.
    "  window.resetTabToDefaults = (tabId) => {",
    "    if(!confirm('Reset all settings in this tab to defaults?')) return;",
    "    const panel = document.getElementById('subtab-' + tabId);",
    "    if(!panel) return;",
    "    const inputs = panel.querySelectorAll('input[data-default], select[data-default]');",
    "    for(const input of inputs) {",
    "      if(!input.disabled) {",
    "        setInputValue(input, input.getAttribute('data-default'));",
    "        updateModifiedIndicator(input);",
    "      }",
    "    }",
    "    const cbInputs = panel.querySelectorAll('input[type=\"checkbox\"][data-default]');",
    "    for(const cbInput of cbInputs) {",
    "      if(!cbInput.disabled) {",
    "        updateDependentFields(cbInput.id);",
    "      }",
    "    }",
    "    showToast('Settings reset to defaults. Click ' + SAVE_SETTINGS_LABEL + ' to apply changes.', 'info');",
    "  };",

    // Read the advanced section expansion state from localStorage. Returns the parsed object or {} if missing or corrupted. Single source of truth for
    // reading this key - used by both toggleSection (read-modify-write) and initSections (read-only).
    "  function readAdvancedSectionState() {",
    "    const stored = safeStorageGet('prismcast-advanced-sections');",
    "    if(!stored) return {};",
    "    try { return JSON.parse(stored); }",
    "    catch(e) { console.warn('Advanced section state failed to parse.', e); return {}; }",
    "  }",

    "  window.toggleSection = (sectionId) => {",
    "    const section = document.querySelector('.advanced-section[data-section=\"' + sectionId + '\"]');",
    "    if(!section) return;",
    "    const header = section.querySelector('.section-header');",
    "    const content = section.querySelector('.section-content');",
    "    if(!header || !content) return;",
    "    const open = !content.classList.contains('expanded');",
    "    setDisclosure(content, 'expanded', header, open);",
    "    const expanded = readAdvancedSectionState();",
    "    expanded[sectionId] = open;",
    "    safeStorageSet('prismcast-advanced-sections', JSON.stringify(expanded));",
    "  };",

    // Open each section the stored state holds open on page load. A section stored closed is passed over rather than closed, so one the server opened for a pending
    // setting stays open.
    "  function initSections() {",
    "    for(const [ sectionId, isExpanded ] of Object.entries(readAdvancedSectionState())) {",
    "      if(!isExpanded) continue;",
    "      const section = document.querySelector('.advanced-section[data-section=\"' + sectionId + '\"]');",
    "      if(!section) continue;",
    "      const header = section.querySelector('.section-header');",
    "      const content = section.querySelector('.section-content');",
    "      if(header && content) {",
    "        setDisclosure(content, 'expanded', header, true);",
    "      }",
    "    }",
    "  }",
    "  initSections();",

    // Reset all settings to defaults (client-side only).
    "  window.resetAllToDefaults = () => {",
    "    if(!confirm('Reset ALL settings to defaults? Click ' + SAVE_SETTINGS_LABEL + ' after to apply.')) return;",
    "    const form = document.getElementById('settings-form');",
    "    if(!form) return;",
    "    const inputs = form.querySelectorAll('input[data-default], select[data-default]');",
    "    for(const input of inputs) {",
    "      if(!input.disabled) {",
    "        setInputValue(input, input.getAttribute('data-default'));",
    "        updateModifiedIndicator(input);",
    "      }",
    "    }",
    "    const cbInputs = form.querySelectorAll('input[type=\"checkbox\"][data-default]');",
    "    for(const cbInput of cbInputs) {",
    "      if(!cbInput.disabled) {",
    "        updateDependentFields(cbInput.id);",
    "      }",
    "    }",
    "    showToast('All settings reset to defaults. Click ' + SAVE_SETTINGS_LABEL + ' to apply changes.', 'info');",
    "  };",

    // Submit settings form via AJAX.
    "  window.submitSettingsForm = async (event) => {",
    "    event.preventDefault();",
    "    clearFieldErrors();",
    "    const form = document.getElementById('settings-form');",
    "    const saveBtn = document.getElementById('save-btn');",
    "    if(!form) return false;",
    "    const formData = new FormData(form);",
    "    const config = {};",
    "    for(const pair of formData.entries()) {",
    "      const path = pair[0];",
    "      const value = pair[1];",
    "      const parts = path.split('.');",
    "      let obj = config;",
    "      for(let i = 0; i < (parts.length - 1); i++) {",
    "        if(!obj[parts[i]]) obj[parts[i]] = {};",
    "        obj = obj[parts[i]];",
    "      }",
    "      obj[parts.at(-1)] = value;",
    "    }",
    "    if(saveBtn) saveBtn.classList.add('loading');",
    "    try {",
    "      const res = await fetch('/config', {",
    "        body: JSON.stringify(config),",
    "        headers: { 'Accept': 'application/json', 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      if(saveBtn) saveBtn.classList.remove('loading');",
    "      if(res.ok && data.success) {",
    "        renderPendingSettings(data.pending);",
    "        applyConfigurationOutcome(data, { fallbackMessage: 'Configuration saved.', settle: showToast });",
    "      } else if(data.errors) {",
    "        displayFieldErrors(data.errors);",
    "        showToast('Please correct the errors below.', 'error');",
    "      } else {",
    "        showToast(extractErrorMessage(data, 'Failed to save configuration.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Settings save request failed.', err);",
    "      if(saveBtn) saveBtn.classList.remove('loading');",
    "      showToast('Failed to save configuration: ' + err.message, 'error');",
    "    }",
    "    return false;",
    "  };",

    // Export configuration as JSON download.
    "  window.exportConfig = async () => {",
    "    try {",
    "      const res = await fetch('/config/export');",
    "      const blob = await res.blob();",
    "      const url = window.URL.createObjectURL(blob);",
    "      const a = document.createElement('a');",
    "      a.href = url;",
    "      a.download = 'prismcast-config.json';",
    "      document.body.appendChild(a);",
    "      a.click();",
    "      document.body.removeChild(a);",
    "      window.URL.revokeObjectURL(url);",
    "    } catch(err) {",
    "      console.error('Configuration export failed.', err);",
    "      showToast('Failed to export configuration: ' + err.message, 'error');",
    "    }",
    "  };",

    // Import configuration from file.
    "  window.importConfig = (fileInput) => {",
    "    const file = fileInput.files[0];",
    "    if(!file) return;",
    "    const reader = new FileReader();",
    "    reader.onload = async (e) => {",
    "      try {",
    "        const config = JSON.parse(e.target.result);",
    "        if(confirm('Import this configuration? ' + RESTART_SETTINGS_SENTENCE)) {",
    "          const res = await fetch('/config/import', {",
    "            body: JSON.stringify(config),",
    "            headers: { 'Content-Type': 'application/json' },",
    "            method: 'POST'",
    "          });",
    "          const data = await res.json();",
    "          if(res.ok && data.success) {",
    "            applyConfigurationOutcome(data, { fallbackMessage: 'Configuration imported.', settle: showToastAfterReload });",
    "          } else {",
    "            throw new Error(extractErrorMessage(data, 'Import failed'));",
    "          }",
    "        }",
    "      } catch(err) {",
    "        console.error('Configuration import failed.', err);",
    "        showToast('Failed to import configuration: ' + err.message, 'error');",
    "      }",
    "      fileInput.value = '';",
    "    };",
    "    reader.readAsText(file);",
    "  };",

    // Export channels as JSON download.
    "  window.exportChannels = async () => {",
    "    try {",
    "      const res = await fetch('/config/channels/export');",
    "      const blob = await res.blob();",
    "      const url = window.URL.createObjectURL(blob);",
    "      const a = document.createElement('a');",
    "      a.href = url;",
    "      a.download = 'prismcast-channels.json';",
    "      document.body.appendChild(a);",
    "      a.click();",
    "      document.body.removeChild(a);",
    "      window.URL.revokeObjectURL(url);",
    "    } catch(err) {",
    "      console.error('Channel export failed.', err);",
    "      showToast('Failed to export channels: ' + err.message, 'error');",
    "    }",
    "  };",

    // Import channels from file.
    "  window.importChannels = (fileInput) => {",
    "    const file = fileInput.files[0];",
    "    if(!file) return;",
    "    const reader = new FileReader();",
    "    reader.onload = async (e) => {",
    "      try {",
    "        const channels = JSON.parse(e.target.result);",
    "        if(confirm('Import these channels? This will replace all existing user channels.')) {",
    "          const res = await fetch('/config/channels/import', {",
    "            body: JSON.stringify(channels),",
    "            headers: { 'Content-Type': 'application/json' },",
    "            method: 'POST'",
    "          });",
    "          const data = await res.json();",
    "          if(data.success) {",
    "            showToast((data.message || 'Channels imported successfully.') + PLAYLIST_HINT, 'success');",
    "            if(data.patch) { channelTable.applyPatch(data.patch); }",
    "          } else {",
    "            showToast('Failed to import channels: ' + extractErrorMessage(data, 'Unknown error.'), 'error');",
    "          }",
    "        }",
    "      } catch(err) {",
    "        console.error('Channel import failed.', err);",
    "        showToast('Failed to import channels: ' + err.message, 'error');",
    "      }",
    "      fileInput.value = '';",
    "    };",
    "    reader.readAsText(file);",
    "  };",

    // Import channels from M3U playlist file.
    "  window.importM3U = (fileInput) => {",
    "    const file = fileInput.files[0];",
    "    if(!file) return;",
    "    const replaceCheckbox = document.getElementById('m3u-replace-duplicates');",
    "    const conflictMode = (replaceCheckbox && replaceCheckbox.checked) ? 'replace' : 'skip';",
    "    const reader = new FileReader();",
    "    reader.onload = async (e) => {",
    "      try {",
    "        const res = await fetch('/config/channels/import-m3u', {",
    "          body: JSON.stringify({ content: e.target.result, conflictMode: conflictMode }),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const data = await res.json();",
    "        if(data.success) {",
    "          let msg = 'M3U Import Complete\\n\\n';",
    "          msg += '\\u2713 ' + data.imported + ' channel(s) imported\\n';",
    "          if(data.replaced > 0) msg += '\\u21BB ' + data.replaced + ' channel(s) replaced\\n';",
    "          if(data.skipped > 0) msg += '\\u25CB ' + data.skipped + ' duplicate(s) skipped\\n';",
    "          if(data.errors && (data.errors.length > 0)) {",
    "            msg += '\\n! ' + data.errors.length + ' error(s):\\n';",
    "            const limit = Math.min(data.errors.length, 5);",
    "            for(let i = 0; i < limit; i++) {",
    "              msg += '  - ' + data.errors[i] + '\\n';",
    "            }",
    "            if(data.errors.length > 5) msg += '  ... and ' + (data.errors.length - 5) + ' more\\n';",
    "          }",
    "          if(data.patch) { channelTable.applyPatch(data.patch); }",
    "          showToast(msg + (((data.imported > 0) || (data.replaced > 0)) ? PLAYLIST_HINT : ''), 'success');",
    "        } else {",
    "          showToast('M3U import failed: ' + extractErrorMessage(data, 'Unknown error'), 'error');",
    "        }",
    "      } catch(err) {",
    "        console.error('M3U channel import failed.', err);",
    "        showToast('Failed to import M3U: ' + err.message, 'error');",
    "      }",
    "      fileInput.value = '';",
    "    };",
    "    reader.readAsText(file);",
    "  };",

    // Client-side validation for numeric inputs.
    "  function validateInput(input) {",
    "    const min = input.min !== '' ? Number(input.min) : null;",
    "    const max = input.max !== '' ? Number(input.max) : null;",
    "    const value = Number(input.value);",
    "    let isValid = true;",
    "    if(input.type === 'number') {",
    "      if(isNaN(value)) { isValid = false; }",
    "      else if((min !== null) && (value < min)) { isValid = false; }",
    "      else if((max !== null) && (value > max)) { isValid = false; }",
    "    }",
    "    if(isValid) {",
    "      input.classList.remove('error');",
    "    } else {",
    "      input.classList.add('error');",
    "    }",
    "    return isValid;",
    "  }",

    // Subtab switching via the shared factory. The stylesheet hides the settings buttons on the backup subtab from the same root attribute.
    "  const switchSubtab = createSubtabSwitcher({",
    "    attribute: '" + CONFIG_SUBTAB_GROUP.attribute + "',",
    "    btnSelector: '.subtab-btn',",
    "    dataAttr: 'data-subtab',",
    "    hashFn: (s) => '#config/' + s,",
    "    storageKey: '" + CONFIG_SUBTAB_GROUP.storageKey + "'",
    "  });",
    "  window.switchConfigSubtab = switchSubtab;",

    /* The saves in flight per channel key, the cell editor's and the inline tag dropdown's. Each is tracked as the promise of its request together with what
     * follows it, the patch it applies and the cell editor's close. showEditForm awaits its row's saves before it opens, so the editor opens on the rows they
     * render rather than over their patch, which the open form would hold and a save from it would write back.
     */
    "  const rowSaves = new Map();",
    "  async function trackRowSave(key, save) {",
    "    const pending = save();",
    "    const saves = rowSaves.get(key) ?? new Set();",
    "    saves.add(pending);",
    "    rowSaves.set(key, saves);",
    "    try {",
    "      await pending;",
    "    } finally {",
    "      saves.delete(pending);",
    "      if(saves.size === 0) rowSaves.delete(key);",
    "    }",
    "  }",

    /* The edit form loads in flight per channel key. showEditForm registers its load here before its waits, so a second Edit on the row joins the first rather
     * than fetching again, an edit save waits on the row's entry before it reads the form, and hideEditForm marks the entry closed and drops it, which tells a
     * load still waiting on the server to drop its answer and a save waiting on the load to send nothing.
     */
    "  const editFormLoads = new Map();",

    // The selector, inside its row, of the control that opened the editor, which finds that control as the editor closes. A selector stands in for the element because
    // an update can rebuild the row while the dialog is open. The tab a first open asks for names it: Sources opens from the row's Sources cell, whichever control asked,
    // because the health panel's own Open Sources is hidden by then.
    "  const editButton = '[data-click-action=\"" + ACTIONS.showEditForm + "\"]';",
    "  const editorOpeners = { details: editButton, sources: '.sources-cell' };",
    "  let editorOpener = editButton;",

    /* Open a channel's edit form, or load an open untouched form again on its row's new render. The server builds the form, so the open fetches it, and the dialog
     * opens when the form lands, the display row staying on screen. The open first lets its row's saves land, starting the inline tag dropdown's when the dropdown is
     * open on the row, so the form is the render those saves produce rather than one their patch would land on, which the open form would hold and a save from it
     * would write back. The display row the fetch was made against is kept, and when the answer lands the open checks the row again, in order: a row gone drops
     * the answer; a save of the row started meanwhile loads again once it lands, ahead of the next check because that save's own render closes the cell editor
     * it was started from; a cell editor open on the row or an open form the user has since changed drops the answer, marking that form as one that missed an
     * update; and an open tag dropdown or a display row an update rebuilt meanwhile loads again on the newer render. A save can start during the wait only on a
     * first open, because the dialog covers its display row's cells and tag dropdown, so the save check never loads again over a form the user changed. Placing
     * the form records its values, the baseline that tells an untouched editor from one holding the user's changes, and restores the view the open form had, its tab,
     * its open Settings, its scroll and then its focus, read as the new form replaces it, so a tab change or a focus move during the wait is kept. A first open has no
     * view to restore, so it shows the tab asked for and gives the focus to that tab's first field. A failed answer shows the reason. A failed first open leaves the
     * row as it was. A failed reload closes an untouched editor, because its form is older than the channel it edits, and leaves a form the user changed during the
     * wait open with the typing, marked as a reload that lands marks it.
     *
     * One shell serves every channel. A new open marks any other channel's load closed, and an open form that loses its reload this way is marked as having missed
     * that update. An answer that lands while the shell holds another channel's form is dropped when the user has changed that form, and otherwise closes that editor
     * first, which applies whatever its row held.
     */
    "  window.showEditForm = async (key, tab = 'details') => {",
    "    const joined = editFormLoads.get(key);",
    "    if(joined) return joined.done;",
    "    if(channelTable.editorKey() !== key) {",
    "      for(const [ other, otherLoad ] of editFormLoads) {",
    "        otherLoad.closed = true;",
    "        editFormLoads.delete(other);",
    "        markMissedUpdate(other);",
    "      }",
    "    }",
    "    const load = { tab };",
    "    editFormLoads.set(key, load);",
    "    load.done = loadEditForm(key, load).finally(() => { if(editFormLoads.get(key) === load) editFormLoads.delete(key); });",
    "    return load.done;",
    "  };",

    "  async function loadEditForm(key, load) {",
    "    for(;;) {",
    "      if(activeTagDropdown?.key === key) {",
    "        await saveTagDropdownIfChanged();",
    "        dropdowns.close();",
    "      }",
    "      if(rowSaves.has(key)) await Promise.all(rowSaves.get(key));",
    "      const displayRow = document.getElementById('display-row-' + key);",
    "      if((editFormLoads.get(key) !== load) || !displayRow) return;",
    "      let answer;",
    "      try {",
    "        const res = await fetch('/config/channels/' + encodeURIComponent(key) + '/edit-form', { headers: { 'Accept': 'application/json' } });",
    "        const d = await res.json();",
    "        answer = (res.ok && d.success && d.editor) ? { editor: d.editor } : { error: extractErrorMessage(d, 'Failed to load the channel editor.') };",
    "      } catch(err) {",
    "        console.error('Channel edit form request failed.', err);",
    "        answer = { error: 'Failed to load the channel editor: ' + err.message };",
    "      }",
    "      if(editFormLoads.get(key) !== load) return;",
    "      const current = document.getElementById('display-row-' + key);",
    "      if(!current) return;",
    "      if(answer.error) {",
    "        showToast(answer.error, 'error');",
    "        const state = channelTable.editorState(key);",
    "        if(state === 'changed') markMissedUpdate(key);",
    "        else if(state === 'untouched') hideEditForm(key);",
    "        return;",
    "      }",
    "      if(rowSaves.has(key)) continue;",
    "      if(channelTable.editorState(key) === 'changed') { markMissedUpdate(key); return; }",
    "      if((activeTagDropdown?.key === key) || (current !== displayRow)) continue;",
    "      const other = channelTable.editorKey();",
    "      if((other !== null) && (other !== key)) {",
    "        if(channelTable.editorState(other) === 'changed') return;",
    "        hideEditForm(other);",
    "      }",
    "      const view = readEditFormView(key);",
    "      const isFirstOpen = channelTable.editorKey() !== key;",
    "      if(isFirstOpen) editorOpener = editorOpeners[load.tab];",
    "      channelTable.placeEditForm(key, answer.editor);",
    "      channelTable.recordEditForm(key);",
    "      settleEditForm(document.getElementById('edit-channel-form-' + key), isFirstOpen ? { ...view, tab: load.tab } : view, isFirstOpen);",
    "      return;",
    "    }",
    "  }",

    /* Set what a form just placed needs and its markup does not hold: the view, its icons, and the listener that keeps a row's suggestions on its URL and Next Tune
     * Tries on the Automatic Ranking select, which goes with the form node. The page's dispatcher carries no input event, so the form listens for it, and a select
     * fires one as its value changes. A row's suggestions run as it expands, so a form with its rows closed asks the discovery route for nothing.
     */
    "  function settleEditForm(form, view, isFirstOpen) {",
    "    setEditorTab(form, view.tab);",
    "    for(const row of sourceRowsOf(form)) {",
    "      if(view.expanded.includes(row.dataset.sourceKey)) setSourceSettings(row, true);",
    "    }",
    "    document.getElementById('channel-editor-content').scrollTop = view.scroll;",
    "    processServiceDisplays();",
    "    form.addEventListener('input', (event) => {",
    "      if(event.target.name?.startsWith('url:')) suggestForSourceRow(event.target.closest('.source-row'));",
    "      else if(event.target.name === 'automaticRanking') refreshSourcesView(form);",
    "    });",
    "    if(view.focusedId) document.getElementById(view.focusedId)?.focus();",
    "    else if(isFirstOpen) form.querySelector('#edit-panel-' + view.tab + ' input:not([type=\"hidden\"]), #edit-panel-' + view.tab + ' select')?.focus();",
    "  }",

    // Show one of the editor's tabs. The form's one attribute decides which panel and footer buttons the stylesheet shows. Each tab stays a Tab stop, because a tab is a
    // button a keyboard reaches and presses without having to know the arrow keys.
    "  function setEditorTab(form, tab) {",
    "    form.dataset.editorTab = tab;",
    "    for(const control of form.querySelectorAll('[role=\"tab\"]')) {",
    "      control.setAttribute('aria-selected', String(control.dataset.editorTab === tab));",
    "    }",
    "  }",

    // A tab or the Sources summary shows its tab and leaves the focus on that tab, because the summary it may have pressed goes out of sight.
    "  function switchEditorTab(control) {",
    "    const form = control.closest('form');",
    "    setEditorTab(form, control.dataset.editorTab);",
    "    form.querySelector('[role=\"tab\"][aria-selected=\"true\"]').focus();",
    "  }",

    // The arrow keys, Home and End move between the tabs, the selection following the focus, and every other key is left to the page.
    "  function moveEditorTab(control, event) {",
    "    const tabs = Array.from(control.parentElement.querySelectorAll('[role=\"tab\"]'));",
    "    const index = tabs.indexOf(control);",
    "    const next = { ArrowLeft: index - 1, ArrowRight: index + 1, End: tabs.length - 1, Home: 0 }[event.key];",
    "    if(next === undefined) return;",
    "    event.preventDefault();",
    "    switchEditorTab(tabs.at(next % tabs.length));",
    "  }",

    // The rows of an open form that a save would keep, in their order.
    "  function sourceRowsOf(form) {",
    "    return Array.from(form.querySelectorAll('.source-row:not(.source-row-removed)'));",
    "  }",

    // Add Custom Source places the row the server composed for it at the top, its Settings open and its URL focused, and goes out of reach, since a channel holds one.
    "  function addCustomSource(button) {",
    "    const form = button.closest('form');",
    "    const row = form.querySelector('.source-custom-template').content.firstElementChild.cloneNode(true);",
    "    form.querySelector('.source-rows').prepend(row);",
    "    setSourceSettings(row, true);",
    "    button.hidden = true;",
    "    refreshSourcesView(form);",
    "    row.querySelector('input[name^=\"url:\"]').focus();",
    "  }",

    /* Remove Source takes the row out of the save without removing the source yet: the row hides with its inputs disabled until Save, so what the form posts holds the
     * removal and nothing else of the row, and Cancel brings it all back. A custom source not yet saved has no removal to post, so its row goes and Add Custom Source
     * comes back to take the focus. The profile reference goes home first either way...a saved row's disabled buttons would take its close with them, and a row that goes
     * would take the panel.
     */
    "  function removeSourceRow(button) {",
    "    const row = button.closest('.source-row');",
    "    const form = row.closest('form');",
    "    const removal = row.querySelector('[name=\"remove\"]');",
    "    const add = form.querySelector('.source-add-custom');",
    "    channelTable.releaseProfileReference(row);",
    "    if(removal) {",
    "      for(const control of row.querySelectorAll('input, select, button')) control.disabled = control !== removal;",
    "      row.classList.add('source-row-removed');",
    "    } else {",
    "      row.remove();",
    "      add.hidden = false;",
    "    }",
    "    refreshSourcesView(form);",
    "    (removal ? (sourceRowsOf(form)[0]?.querySelector('[name=\"on\"]') ?? form.querySelector('#edit-tab-sources')) : add).focus();",
    "  }",

    // Fill a row's selector suggestions from its URL.
    "  function suggestForSourceRow(row) {",
    "    const { sourceKey } = row.dataset;",
    "    updateSelectorSuggestions('edit-url-' + sourceKey, 'edit-' + sourceKey + '-selectorList');",
    "  }",

    // Open or close a disclosure: its container takes the class that marks it open, and the button that opens it says whether it is. Each disclosure keeps a class
    // of its own, because the stylesheet and the page's readers know each one by it.
    "  function setDisclosure(container, openClass, button, open) {",
    "    container.classList.toggle(openClass, open);",
    "    button.setAttribute('aria-expanded', String(open));",
    "  }",

    // Open or close a row's Settings. Its suggestions run the first time it opens and then follow its URL.
    "  function setSourceSettings(row, open) {",
    "    setDisclosure(row, 'source-row-expanded', row.querySelector('.source-settings-toggle'), open);",
    "    if(open && !row.dataset.suggested) {",
    "      row.dataset.suggested = 'true';",
    "      suggestForSourceRow(row);",
    "    }",
    "  }",

    /* Derive everything the Sources tab shows from its rows: each row's number, the words on the tab, the Details summary and Next Tune Tries, and whether the channel
     * still follows the list, which also decides Reset's state. A tune walks only its head with no list saved, because no list means no fallback. With a list saved,
     * the ranking orders the walk by the walk's own rule: more than one row on, the sources it has to order, and the Automatic Ranking select read against the form's
     * copy of the Services tab's switch reading on, and while it reads off the anchor toggles dim, since an anchor then moves nothing. When the ranking orders the
     * walk, each row whose toggle is checked keeps its place, and the rest are ordered by the tier the server stamped on each and then by their own order and placed
     * around them through the walk's own placeAnchored, as the walk ranks them, a custom source just added among them at the tier of a source that has never
     * established. A row the server marked data-demoted, a source that probably cannot play, is then named after the rest, each part in that order, as the walk
     * tries them, so a move, a switch, a toggle or the select keeps the walk the server worded. Rows at the places they take by default, each toggle reading its
     * service's anchor, read as following unless the channel holds a choice they cannot show, which only Reset clears. Each row's words of its band and its anchor
     * follow its toggle through the server's own rankingDetail, from the band the server read for the row.
     */
    "  function refreshSourcesView(form) {",
    "    const rows = sourceRowsOf(form);",
    "    const anchorOf = (row) => row.querySelector('[name=\"anchor\"]');",
    "    for(const [ index, row ] of rows.entries()) {",
    "      row.querySelector('.service-rank').textContent = String(index + 1);",
    "      row.classList.toggle('source-row-off', !row.querySelector('[name=\"on\"]').checked);",
    "      const words = row.querySelector('.source-row-ranking');",
    "      if(words) {",
    "        const anchor = anchorOf(row);",
    "        words.textContent = rankingDetail({ anchored: anchor.checked, band: words.dataset.band, failures: Number(words.dataset.failures),",
    "          hours: Number(words.dataset.hours), service: anchor.dataset.serviceAnchored === 'true' });",
    "      }",
    "    }",
    "    const onRows = rows.filter((row) => row.querySelector('[name=\"on\"]').checked);",
    "    const ranks = rows.map((row) => Number(row.dataset.defaultRank));",
    "    const inDefaultPlace = (onRows.length === rows.length) && ranks.every((rank, index) => (index === 0) || (ranks[index - 1] < rank));",
    "    const anchorsFollow = rows.every((row) => !anchorOf(row) || (anchorOf(row).checked === (anchorOf(row).dataset.serviceAnchored === 'true')));",
    "    const resetAsked = form.querySelector('[name=\"reset\"]').value === 'true';",
    "    const following = inDefaultPlace && anchorsFollow && (resetAsked || (form.dataset.holdsHiddenChoice !== 'true'));",
    "    const choice = form.querySelector('[name=\"automaticRanking\"]')?.value;",
    "    const rankingOn = (choice !== undefined) && ((choice === '') ? (form.dataset.globalRanking === 'true') : (choice === 'true'));",
    "    const ranked = (onRows.length > 1) && rankingOn;",
    "    const isAnchored = (row) => anchorOf(row)?.checked === true;",
    "    const tierOf = (row) => Number(row.dataset.rankedTier);",
    "    const walked = ranked ? placeAnchored(onRows, onRows.filter((row) => !isAnchored(row)).toSorted((a, b) => tierOf(a) - tierOf(b)), isAnchored) : onRows;",
    "    form.querySelector('.source-rows').toggleAttribute('data-ranking-off', !rankingOn);",
    "    const ahead = walked.filter((row) => !row.hasAttribute('data-demoted'));",
    "    const labels = [ ...ahead, ...walked.filter((row) => row.hasAttribute('data-demoted')) ].map((row) => row.dataset.label);",
    "    const words = sourcesViewWords({ following, labels: (form.dataset.hasList === 'true') ? labels : labels.slice(0, 1), ranked, rowCount: rows.length });",
    "    form.querySelector('#edit-tab-sources').textContent = words.tab;",
    "    form.querySelector('.sources-summary-walk').textContent = words.summary;",
    "    form.querySelector('.source-next-tune-walk').textContent = words.nextTune;",
    "    form.querySelector('.source-mode').textContent = words.mode;",
    "    form.querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').disabled = following;",
    "  }",

    // The Sources tab's rows move through the shared reorder control, on the shell that outlives each form placed in it, and what a landed move does here is hold the new
    // order in the form and refresh what the tab derives from it.
    "  const channelEditorContent = document.getElementById('channel-editor-content');",
    "  if(channelEditorContent) {",
    "    window.createRowReorder(channelEditorContent, {",
    "      onMove: (row) => {",
    "        const form = row.closest('form');",
    "        refreshSourcesView(form);",
    "        window.announceRowMove(form.querySelector('.source-rows-status'), row.dataset.label, sourceRowsOf(form), row);",
    "      },",
    "      rowsOf: (row) => sourceRowsOf(row.closest('form'))",
    "    });",
    "  }",

    // Reset puts every row back at the place it takes by default with its box on and its toggle at its service's anchor, its tooltip following, and asks the save to
    // clear what the channel holds, the names rows cannot show among it. The button goes disabled as it reads following, so the focus goes to the first row.
    "  function resetSourceRows(button) {",
    "    const form = button.closest('form');",
    "    const rows = sourceRowsOf(form).toSorted((a, b) => Number(a.dataset.defaultRank) - Number(b.dataset.defaultRank));",
    "    for(const row of rows) {",
    "      const anchor = row.querySelector('[name=\"anchor\"]');",
    "      row.querySelector('[name=\"on\"]').checked = true;",
    "      if(anchor) {",
    "        anchor.checked = anchor.dataset.serviceAnchored === 'true';",
    "        window.writeAnchorTooltip(anchor);",
    "      }",
    "      row.parentElement.append(row);",
    "    }",
    "    form.querySelector('[name=\"reset\"]').value = 'true';",
    "    refreshSourcesView(form);",
    "    rows[0]?.querySelector('[name=\"on\"]').focus();",
    "  }",

    // Show a control the form needs the user at: its tab, its row's Settings and then the control itself.
    "  function revealEditorControl(form, control) {",
    "    setEditorTab(form, control.closest('#edit-panel-sources') ? 'sources' : 'details');",
    "    const row = control.closest('.source-row');",
    "    if(row) setSourceSettings(row, true);",
    "    control.focus();",
    "  }",

    // Reveal the control of the first error a save's answer names, each keyed by the field or by <sourceKey>.<field>, which is the name:key the control posts under.
    "  function revealFirstError(form, errors) {",
    "    const names = new Set(Object.keys(errors).map((field) => {",
    "      const dot = field.lastIndexOf('.');",
    "      return (dot === -1) ? field : field.slice(dot + 1) + ':' + field.slice(0, dot);",
    "    }));",
    "    const control = Array.from(form.elements).find((element) => names.has(element.name));",
    "    if(control) revealEditorControl(form, control);",
    "  }",

    /* Read the body of a save from its form: identity at the top, as the form's text, and one row per source whose fields are live, the original beside a custom source
     * having none. An order, switches, anchors and the automatic-ranking choice go only when they differ from what the form opened with, so a save from a form whose
     * list moved since it opened names no order the user never set. The form's own opening serialization is what they compare against. The anchors are each live
     * row whose toggle differs from its service's anchor, read the same way at the form's opening, so a save names no anchor the user never set and one returning
     * every toggle to its service's posts none. The choice posts as null for following the Services tab, which clears what the channel holds, and as true or false
     * for the channel's own.
     */
    "  function readEditorBody(form) {",
    "    const formData = new FormData(form);",
    "    const opened = new URLSearchParams(form._formAtOpen);",
    "    const data = {};",
    "    for(const [ name, value ] of formData.entries()) {",
    "      if(!name.includes(':') && ![ 'anchor', 'automaticRanking', 'on', 'order', 'remove', 'reset' ].includes(name)) data[name] = value;",
    "    }",
    "    const order = formData.getAll('order');",
    "    const offOf = (keys, on) => keys.filter((sourceKey) => !on.includes(sourceKey)).toSorted();",
    "    const off = offOf(order, formData.getAll('on'));",
    "    data.sources = order.filter((sourceKey) => formData.has('url:' + sourceKey)).map((sourceKey) => ({",
    "      channelSelector: formData.get('channelSelector:' + sourceKey), key: sourceKey, profile: formData.get('profile:' + sourceKey),",
    "      url: formData.get('url:' + sourceKey)",
    "    }));",
    "    if(order.join() !== opened.getAll('order').join()) data.order = order;",
    "    if(off.join() !== offOf(opened.getAll('order'), opened.getAll('on')).join()) data.off = off;",
    "    const toggles = Array.from(form.querySelectorAll('[name=\"anchor\"]:not(:disabled)'));",
    "    const anchorsOf = (anchored) => Object.fromEntries(toggles.filter((toggle) => anchored.includes(toggle.value) !== (toggle.dataset.serviceAnchored === 'true'))",
    "      .map((toggle) => [ toggle.value, anchored.includes(toggle.value) ]));",
    "    const anchors = anchorsOf(formData.getAll('anchor'));",
    "    if(JSON.stringify(anchors) !== JSON.stringify(anchorsOf(opened.getAll('anchor')))) data.anchors = anchors;",
    "    const ranking = formData.get('automaticRanking');",
    "    if((ranking !== null) && (ranking !== opened.get('automaticRanking'))) data.automaticRanking = (ranking === '') ? null : (ranking === 'true');",
    "    if(formData.get('reset') === 'true') data.reset = true;",
    "    if(formData.has('remove')) data.remove = formData.getAll('remove');",
    "    return data;",
    "  }",

    /* Mark an open edit form as one that missed an update: its reload was dropped or failed while it held the user's changes, so it stays the render from before
     * the update. A save reads the mark and loads the form again when the user has since undone those changes. The mark lives on the form node, so a reload that
     * places a new form, a close and a removal each take it with the node, and only a form a reload left in place carries it, never the next channel's form in the
     * one shell.
     */
    "  function markMissedUpdate(key) {",
    "    const form = document.getElementById('edit-channel-form-' + key);",
    "    if(form) form._missedUpdate = true;",
    "  }",

    /* Close a channel's editor: the form leaves the shell, the dialog closes, and the update the row held while the editor was open applies, followed by the patch of
     * the save or revert that closed it. A load in flight for the row is dropped, so its answer places no form, and marked closed first, so a save waiting on it sends
     * nothing, even once a new Edit has opened the form again under a load of its own. A dialog holding the focus gives it to the control that opened the editor
     * through channelTable.focusRowControl, last because the held update and the patch each rebuild the display row, so the page follows the control and a
     * rebuilt row the stylesheet hides hands it to its nearest shown neighbor's. A focus on the page's body counts as the dialog's, because a click on a button focuses
     * nothing in some browsers, as does one on the discard question above it, which closes with it, and a focus on a control outside the dialog stays there.
     */
    "  window.hideEditForm = (key, patch) => {",
    "    const active = document.activeElement;",
    "    const focused = (channelTable.editorKey() === key) && ((active === document.body) || active.closest('#channel-editor, #channel-discard'));",
    "    channelTable.removeEditForm(key);",
    "    const load = editFormLoads.get(key);",
    "    if(load) load.closed = true;",
    "    editFormLoads.delete(key);",
    "    channelTable.releaseRow(key);",
    "    if(patch) channelTable.applyPatch(patch);",
    "    if(focused) channelTable.focusRowControl(key, editorOpener);",
    "  };",

    /* The dialog's X, which its Escape clicks. A stray press of a key or a corner should lose no typing, so a changed editor asks first, and Cancel, which says what it
     * does, discards at once. The question is a modal of the page's own rather than a native confirm, because Safari drops a confirm opened from an Escape keydown as
     * soon as it shows. It stacks over the editor and starts on Keep Editing, so a second stray key still loses nothing, and the focus goes back to what held it in the
     * editor, or with nothing there, as a Safari click on the X leaves it, to the X.
     */
    "  window.closeChannelEditor = () => {",
    "    const key = channelTable.editorKey();",
    "    if(key === null) return;",
    "    if(channelTable.editorState(key) !== 'changed') {",
    "      hideEditForm(key);",
    "      return;",
    "    }",
    "    const editor = document.getElementById('channel-editor');",
    "    const active = document.activeElement;",
    "    const name = document.getElementById('edit-channel-form-' + key).dataset.channelName;",
    "    document.getElementById('channel-discard-message').textContent = 'Your changes to ' + name + ' have not been saved.';",
    "    window.modalDialog.open(document.getElementById('channel-discard'), editor.contains(active) ? active : editor.querySelector('.wizard-close'));",
    "    document.getElementById('channel-discard-keep').focus();",
    "  };",

    // Read the part of a channel's open edit form that its values do not carry: its tab, its open Settings, its scroll, and the id of the control inside it holding the
    // focus, '' when the focus sits elsewhere or on a control with no id. showEditForm reads it as a reloaded form replaces the open one, and restores it on the new
    // render.
    "  window.readEditFormView = (key) => {",
    "    const form = document.getElementById('edit-channel-form-' + key);",
    "    const focused = document.activeElement;",
    "    return { expanded: form ? sourceRowsOf(form).filter((row) => row.classList.contains('source-row-expanded')).map((row) => row.dataset.sourceKey) : [],",
    "      focusedId: form?.contains(focused) ? focused.id : '', scroll: form ? document.getElementById('channel-editor-content').scrollTop : 0,",
    "      tab: form?.dataset.editorTab ?? 'details' };",
    "  };",

    // Reset a single channel edit form field to its predefined default. Reads the data-default attribute, sets the value, removes the modified treatment
    // (border accent, dot, reset button), and dispatches events so dependent handlers (e.g., tag checkbox sync) update. Same pattern as the settings form's
    // resetSetting() but for channel fields within the edit form.
    "  window.resetChannelField = (inputId) => {",
    "    const input = document.getElementById(inputId);",
    "    if(!input) return;",
    "    const defaultVal = input.getAttribute('data-default');",
    "    if(defaultVal === null) return;",
    "    setInputValue(input, defaultVal);",
    "    const row = input.closest('.form-row');",
    "    if(row) {",
    "      row.classList.remove('modified');",
    "      const dot = row.querySelector('.modified-dot');",
    "      if(dot) dot.remove();",
    "      const btn = row.querySelector('.btn-reset');",
    "      if(btn) btn.remove();",
    "    }",
    "    input.dispatchEvent(new Event('input', { bubbles: true }));",
    "    input.dispatchEvent(new Event('change', { bubbles: true }));",
    "  };",

    // Select a service pill in the add form. Clicking an inactive pill highlights it, fills the URL field, sets profile to autodetect (disabled), and expands
    // the advanced section (channel selector is essential for service channels). Clicking the active pill deselects it, clears the URL, and re-enables the
    // profile dropdown for manual entry mode.
    "  window.selectServicePill = (btn) => {",
    "    const wasActive = btn.classList.contains('active');",
    "    const pills = btn.parentElement.querySelectorAll('.provider-pill');",
    "    for(const pill of pills) pill.classList.remove('active');",
    "    if(!wasActive) btn.classList.add('active');",
    "    const urlInput = document.getElementById('add-url');",
    "    if(urlInput) {",
    "      urlInput.value = wasActive ? '' : (btn.getAttribute('data-url') || '');",
    "      urlInput.dispatchEvent(new Event('input', { bubbles: true }));",
    "    }",
    "    const profileSelect = document.getElementById('add-profile');",
    "    if(profileSelect) {",
    "      if(!wasActive) { profileSelect.value = ''; profileSelect.disabled = true; }",
    "      else { profileSelect.disabled = false; }",
    "    }",
    "    const advancedToggle = document.querySelector('.advanced-toggle[data-advanced-id=\"add-advanced\"]');",
    "    if(!wasActive && advancedToggle) setAdvancedFields(advancedToggle, true);",
    "  };",

    // Show the add form as the Manage Channels menu's Add Channel does. A key's choice, a click whose detail reads 0, gives the form's first control that is neither
    // hidden nor disabled the focus, scrolling the form into view, and lands after the item's close has given the focus to the Manage Channels button. A mouse's
    // choice moves no focus.
    "  function showAddChannelForm(event) {",
    "    const addForm = document.getElementById('add-channel-form');",
    "    addForm.style.display = 'block';",
    "    if(event.detail !== 0) return;",
    "    Array.from(addForm.querySelector('form').elements).find((control) => (control.type !== 'hidden') && !control.disabled)?.focus({ preventScroll: false });",
    "  }",

    // Hide the add form as its Cancel and its Escape do, leaving what it holds for its next open. A form that held the focus gives it to the Manage Channels
    // button, whose menu opens the form, as the channel editor gives it to the control that opened it.
    "  function hideAddChannelForm() {",
    "    const addForm = document.getElementById('add-channel-form');",
    "    const focused = addForm.contains(document.activeElement);",
    "    addForm.style.display = 'none';",
    "    if(focused) document.getElementById('manage-channels-btn')?.focus();",
    "  }",

    // Close the add form as its Cancel does, then reset all fields and service pill selection.
    "  window.hideAddForm = () => {",
    "    const addForm = document.getElementById('add-channel-form');",
    "    if(addForm) hideAddChannelForm();",
    "    if(addForm) {",
    "      addForm.querySelector('form').reset();",
    "      const pills = addForm.querySelectorAll('.provider-pill');",
    "      for(const pill of pills) pill.classList.remove('active');",
    "      const profileSelect = addForm.querySelector('#add-profile');",
    "      if(profileSelect) profileSelect.disabled = false;",
    "    }",
    "  };",

    // Open or close the add form's advanced fields section, its toggle's label and aria-expanded following. The toggle's click flips the section through this, and a
    // service pill opens it through this.
    "  function setAdvancedFields(toggle, open) {",
    "    setDisclosure(document.getElementById(toggle.dataset.advancedId), 'show', toggle, open);",
    "    toggle.textContent = open ? 'Hide Advanced Options' : 'Show Advanced Options';",
    "  }",

    // Profile reference toggle. A link in the channel editor shows the one panel beside itself, because the page behind the dialog is out of reach, and a press on the
    // link it already sits beside closes it, as the panel's own close button and the add form's link do wherever it stands.
    "  window.toggleProfileReference = (control) => {",
    "    const ref = document.getElementById('profile-reference');",
    "    if(!ref) return;",
    "    const hint = control.closest('#channel-editor .hint');",
    "    const isOpen = ref.style.display !== 'none';",
    "    if(hint && !(isOpen && (hint.nextElementSibling === ref))) {",
    "      channelTable.showProfileReferenceAt(hint);",
    "      return;",
    "    }",
    "    ref.style.display = isOpen ? 'none' : 'block';",
    "  };",

    /* Inline cell editing for channel number and station ID. Clicking an editable cell, or pressing its button, replaces its content with an input, a number input
     * for the channel number and a text input for the station ID. Enter or blur PATCHes the channel record at /config/channels/:key with a typed partial update.
     * Escape cancels and restores the original value, and marks the editor saving first, so a blur the input's removal fires saves nothing. The cell's data
     * attributes carry the field name, channel key, and current value so one handler serves the channel number and station ID cells alike. Every way the input
     * closes - Escape, an unchanged value, a failed save and a saved one after its patch applies - goes through closeCell, which restores the cell and releases the
     * update its row held while the input was open, so a saved value lands in the release's one rebuild. An input holding the focus as it closes, as Enter and
     * Escape leave it, hands the focus to the cell's button in the row the release leaves, and a blur, which moved the focus on purpose, leaves it where it went.
     */
    "  window.startInlineEdit = (td) => {",
    "    if(td.querySelector('input.inline-edit')) return;",
    "    const field = td.getAttribute('data-field');",
    "    const key = td.getAttribute('data-key');",
    "    const value = td.getAttribute('data-value') || '';",
    "    const original = td.innerHTML;",
    "    const input = document.createElement('input');",
    "    input.type = (field === 'channelNumber') ? 'number' : 'text';",
    "    input.className = 'inline-edit';",
    "    input.value = value;",
    "    td.innerHTML = '';",
    "    td.appendChild(input);",
    "    input.focus();",
    "    input.select();",
    "    let saving = false;",
    "    function closeCell() {",
    "      const focused = td.contains(document.activeElement);",
    "      td.innerHTML = original;",
    "      channelTable.releaseRow(key);",
    "      if(focused) channelTable.focusRowControl(key, '[data-field=\"' + field + '\"] .editable-cell-button');",
    "    }",
    "    async function save() {",
    "      if(saving) return;",
    "      saving = true;",
    "      const newValue = input.value.trim();",
    "      if(newValue === value) { closeCell(); return; }",
    // Build a typed partial-update body. channelNumber is parsed as an integer, and an empty stationId or channelNumber is sent as null to clear the field.
    "      const body = {};",
    "      if(field === 'channelNumber') body.channelNumber = newValue ? parseInt(newValue, 10) : null;",
    "      else if(field === 'stationId') body.stationId = newValue || null;",
    "      else body[field] = newValue;",
    "      await trackRowSave(key, async () => {",
    "        try {",
    "          const res = await fetch('/config/channels/' + encodeURIComponent(key), {",
    "            body: JSON.stringify(body),",
    "            headers: { 'Accept': 'application/json', 'Content-Type': 'application/json' },",
    "            method: 'PATCH'",
    "          });",
    "          const d = await res.json();",
    "          if(res.ok && d.success) {",
    "            if(d.patch) { channelTable.applyPatch(d.patch); }",
    "          } else {",
    "            showToast(extractErrorMessage(d, 'Failed to save.'), 'error');",
    "          }",
    "        } catch(err) {",
    "          console.error('Channel inline edit failed.', err);",
    "          showToast('Failed to save: ' + err.message, 'error');",
    "        }",
    "        closeCell();",
    "      });",
    "    }",
    "    input.addEventListener('keydown', (e) => {",
    "      if(e.key === 'Enter') { e.preventDefault(); save(); }",
    "      else if(e.key === 'Escape') { saving = true; closeCell(); }",
    "    });",
    "    input.addEventListener('blur', () => { if(!saving) save(); });",
    "  };",

    /* Toggle HDHR lineup inclusion for a channel via inline checkbox. Uses the inline-edit endpoint with hdhrEnabled field. A save that lands renders the row
     * again from the server's answer, a box holding the focus handing it to the rebuilt row's box. A save the server refuses, or one whose request fails, shows
     * why and sets the box, while it is still the row's, to the state the row was last rendered with, the one the server last accepted, so overlapping saves end
     * in step with the server. A box a newer render has taken out of the page is left alone, because that render already shows the server's state.
     */
    "  window.toggleHdhr = async (checkbox) => {",
    "    const key = checkbox.getAttribute('data-key');",
    "    try {",
    "      const res = await fetch('/config/channels/' + encodeURIComponent(key), {",
    "        body: JSON.stringify({ hdhrEnabled: checkbox.checked }),",
    "        headers: { 'Accept': 'application/json', 'Content-Type': 'application/json' },",
    "        method: 'PATCH'",
    "      });",
    "      const d = await res.json();",
    "      if(res.ok && d.success) {",
    "        if(d.patch) { channelTable.applyPatch(d.patch); }",
    "        return;",
    "      }",
    "      showToast(extractErrorMessage(d, 'Failed to update HDHR setting.'), 'error');",
    "    } catch(err) {",
    "      console.error('HDHR setting update failed.', err);",
    "      showToast('Failed to update HDHR setting: ' + err.message, 'error');",
    "    }",
    "    if(checkbox.isConnected) checkbox.checked = checkbox.defaultChecked;",
    "  };",

    /* Submit channel form via AJAX (add or edit). An edit made while its row's form loads again on a new render waits for that load, whatever it settles to, and
     * then submits the form the page holds for the row, because until the new form lands the open one is the render from before the update, and a save from it
     * would undo the update. A Cancel or a failed reload that closes the editor during the wait marks the load closed, so the edit sends nothing even when a new
     * Edit has opened the form again, and a removal takes the form with its row, so the edit finds none to send. A form that missed an update while it held the
     * user's changes, and that matches the values it opened with again by the time of the save, loads again first through the same open, and the edit waits for
     * that load as it waits for any, so it sends the channel's newest values rather than the render from before the update. A marked form that still holds the
     * user's changes saves them as they stand. Controls the browser would refuse are shown to the user on their own tab, because the form opts out of the browser's own
     * check, whose bubble cannot point at a control on a tab out of sight. An edit closes its editor through hideEditForm, which applies the save's patch once the form
     * has left the shell, so the patch finds the row with no editor open and applies at once, rather than loading the form of an editor the save is closing again.
     */
    "  window.submitChannelForm = async (event, action) => {",
    "    event.preventDefault();",
    "    let form = event.target;",
    "    if(action !== 'add') {",
    "      const key = new FormData(form).get('key');",
    "      if(document.getElementById('edit-channel-form-' + key)?._missedUpdate && (channelTable.editorState(key) === 'untouched')) void showEditForm(key);",
    "      const load = editFormLoads.get(key);",
    "      if(load) {",
    "        await Promise.allSettled([load.done]);",
    "        if(load.closed) return false;",
    "        form = document.getElementById('edit-channel-form-' + key);",
    "        if(!form) return false;",
    "      }",
    "    }",
    "    const data = {};",
    "    if(action === 'add') {",
    "      for(const pair of new FormData(form).entries()) { data[pair[0]] = pair[1]; }",
    "    } else {",
    "      const invalid = Array.from(form.elements).find((control) => control.willValidate && !control.checkValidity());",
    "      if(invalid) {",
    "        revealEditorControl(form, invalid);",
    "        invalid.reportValidity();",
    "        return false;",
    "      }",
    "      Object.assign(data, readEditorBody(form));",
    "    }",
    // RESTful split: new channels go to POST /config/channels; edits go to PUT /config/channels/:key.
    "    const url = (action === 'add') ? '/config/channels' : ('/config/channels/' + encodeURIComponent(data.key));",
    "    const method = (action === 'add') ? 'POST' : 'PUT';",
    "    try {",
    "      const res = await fetch(url, {",
    "        body: JSON.stringify(data),",
    "        headers: { 'Accept': 'application/json', 'Content-Type': 'application/json' },",
    "        method: method",
    "      });",
    "      const d = await res.json();",
    "      if(res.ok && d.success) {",
    "        showToast(d.message, 'success');",
    "        if(action !== 'add') {",
    "          hideEditForm(d.key, d.patch);",
    "        } else {",
    "          if(d.patch) { channelTable.applyPatch(d.patch); }",
    "          hideAddForm();",
    "        }",
    "        if(d.serviceWarning) { showServiceOrderWarning(d.serviceWarning); }",
    "      } else {",
    "        showToast(extractErrorMessage(d, 'Failed to save channel.'), 'error');",
    "        if((action !== 'add') && d.errors && form.isConnected) {",

    // A save refused while the discard question stands closes the question first, so the focus the error takes is never beneath an overlay.
    "          window.modalDialog.close(document.getElementById('channel-discard'));",
    "          revealFirstError(form, d.errors);",
    "        }",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel save request failed.', err);",
    "      showToast('Failed to save channel: ' + err.message, 'error');",
    "    }",
    "    return false;",
    "  };",

    // Delete channel via AJAX.
    "  window.deleteChannel = async (key) => {",
    "    if(!confirm('Delete channel ' + key + '?')) return;",
    "    try {",
    "      const res = await fetch('/config/channels/' + encodeURIComponent(key), {",
    "        headers: { 'Accept': 'application/json' },",
    "        method: 'DELETE'",
    "      });",
    "      const d = await res.json();",
    "      if(res.ok && d.success) {",
    "        showToast(d.message, 'success');",
    "        if(d.patch) { channelTable.applyPatch(d.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(d, 'Failed to delete channel.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel delete request failed.', err);",
    "      showToast('Failed to delete channel: ' + err.message, 'error');",
    "    }",
    "  };",

    /* Toggle a single predefined channel's enabled/disabled state. The answer's patch rebuilds the row with the other button in the toggle's place, so a toggle
     * holding the focus as a success lands hands it to the rebuilt row's toggle, Enable for Disable or the reverse. A Disable whose row Show disabled then hides
     * hands it to the toggle of the nearest shown row after it that holds one, else of the nearest before it, passing over a user channel's row, which holds
     * none, and with neither, nothing moves. A refused or failed toggle moves no focus.
     */
    "  window.togglePredefinedChannel = async (key, enable) => {",
    "    try {",
    "      const res = await fetch('/config/channels/toggle-predefined', {",
    "        body: JSON.stringify({ key: key, enabled: enable }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        showToast('Channel ' + key + ' ' + (enable ? 'enabled' : 'disabled') + '.' + PLAYLIST_HINT, 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "        if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to toggle channel.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel toggle request failed.', err);",
    "      showToast('Failed to toggle channel: ' + err.message, 'error');",
    "    }",
    "  };",

    // Bulk toggle predefined channels by the configured scope.
    "  window.bulkTogglePredefined = async (enable, scope) => {",
    "    try {",
    "      const res = await fetch('/config/channels/bulk-toggle-predefined', {",
    "        body: JSON.stringify({ enabled: enable, scope: scope }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        const labels = { all: 'All predefined', pacific: 'Pacific predefined', east: 'East predefined' };",
    "        showToast((labels[scope] || 'Predefined') + ' channels ' + (enable ? 'enabled' : 'disabled') + '.' + PLAYLIST_HINT, 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "        if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to toggle channels.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Bulk channel toggle failed.', err);",
    "      showToast('Failed to toggle channels: ' + err.message, 'error');",
    "    }",
    "  };",

    // Auto-number visible channels sequentially based on the current sort order. Reads the starting number from the input in the Quick Actions dropdown. When
    // the input is empty, clears all channel numbers from visible channels instead of assigning them. "Visible" here and in the HDHR and tag bulk actions below
    // means the server's set - channels that are enabled and available under the service list - because these requests send no row list. The client-side tag
    // column filter does not narrow that set, so rows it hides are still numbered, toggled or tagged.
    "  window.autoNumberChannels = async () => {",
    "    const startInput = document.getElementById('auto-number-start');",
    "    const raw = startInput ? startInput.value.trim() : '1';",
    "    const clear = (raw === '');",
    "    let start = clear ? 0 : parseInt(raw, 10);",
    "    if(!clear && (isNaN(start) || (start < 1))) start = 1;",
    "    const table = document.querySelector('.channel-table');",
    "    const sortField = table ? (table.getAttribute('data-sort-field') || 'name') : 'name';",
    "    const sortDir = table ? (table.getAttribute('data-sort-dir') || 'asc') : 'asc';",
    "    const msg = clear ? 'Clear channel numbers from all visible channels?' " +
    ": 'Assign channel numbers starting from ' + start + ' to all visible channels in the current sort order? This will overwrite existing numbers.';",
    "    if(!confirm(msg)) return;",
    "    try {",
    "      const res = await fetch('/config/channels/auto-number', {",
    "        body: JSON.stringify({ start: start, sortField: sortField, sortDirection: sortDir }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        showToast(result.message || 'Channels numbered.', 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to auto-number channels.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel auto-numbering failed.', err);",
    "      showToast('Failed to auto-number channels: ' + err.message, 'error');",
    "    }",
    "  };",

    // Bulk toggle HDHR lineup inclusion for all visible channels once the user confirms: enable true includes all, false excludes all. The tri-state checkbox in
    // Quick Actions passes the state its box shows after the press, so a press from checked excludes all and one from unchecked or partial includes all.
    "  window.bulkToggleHdhr = async (enable) => {",
    "    const msg = enable ? 'Include all visible channels in the HDHomeRun/Plex lineup?' : 'Exclude all visible channels from the HDHomeRun/Plex lineup?';",
    "    if(!confirm(msg)) return;",
    "    try {",
    "      const res = await fetch('/config/channels/hdhr-bulk', {",
    "        body: JSON.stringify({ enable: enable }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        showToast(result.message || 'HDHR settings updated.', 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to update HDHR settings.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('HDHR bulk toggle failed.', err);",
    "      showToast('Failed to update HDHR settings: ' + err.message, 'error');",
    "    }",
    "  };",

    // Bulk add or remove a tag on all visible channels. The add parameter controls the direction: true adds the tag, false removes it. The tristate checkbox in
    // Quick Actions passes the state its box shows after the press - from checked (all have tag) it removes; from unchecked or indeterminate it adds. Uses
    // applyTagResponse (defined in channels.ts, exposed on window) to update the tag manager modal, filter dropdown, and channel table in one call.
    "  window.bulkToggleTag = async (tag, add) => {",
    "    try {",
    "      const res = await fetch('/config/channels/bulk-tags', {",
    "        body: JSON.stringify({ action: add ? 'add' : 'remove', tag: tag }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        if(window.applyTagResponse) { window.applyTagResponse(result, result.message || 'Tags updated.'); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to update tags.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Bulk tag update failed.', err);",
    "      showToast('Failed to update tags: ' + err.message, 'error');",
    "    }",
    "  };",

    /* Run a Quick Actions toggle's action toward the direction its box shows, holding each toggle to one request at a time. The direction a press asks for is
     * recorded against its box while the request runs, and a press on a box with a record sets the box back to that direction and sends nothing, so a second press
     * during the wait never sends the opposite. The record goes as the request settles, whatever the outcome, and the box is then drawn from its count. The box is
     * never disabled for the wait, because disabling a focused box can drop the keyboard's focus.
     */
    "  const bulkToggleRequests = new Map();",
    "  async function runBulkToggle(box, action) {",
    "    if(bulkToggleRequests.has(box)) {",
    "      box.checked = bulkToggleRequests.get(box);",
    "      box.indeterminate = false;",
    "      return;",
    "    }",
    "    const on = box.checked;",
    "    bulkToggleRequests.set(box, on);",
    "    try {",
    "      await action(on);",
    "    } finally {",
    "      bulkToggleRequests.delete(box);",
    "      channelTable.drawBulkToggle(box);",
    "    }",
    "  }",

    // Inline tag edit portal - a single shared dropdown element repositioned per cell. Checkbox state is populated from the cell's data-tags attribute
    // before toggleDropdown is invoked (see window.toggleInlineTagDropdown below), and the before-close hook, which runs on every close, saves pending changes.
    "  let activeTagDropdown = null;",
    "  let tagPortal = null;",

    "  function getTagPortal() {",
    "    if(!tagPortal) { tagPortal = document.getElementById('inline-tag-portal'); }",
    "    return tagPortal;",
    "  }",

    /* We save the inline tag dropdown's edits in this before-close hook. Every checkbox toggle is batched into a single PATCH when the dropdown closes,
     * and comparing the sorted tag list against the sorted list captured at open skips the request when the toggles net out to no change. The request is
     * tracked as its row's save in flight, so an Edit on the row opens on the rows its patch renders. The patch rebuilds the row, so the focus the cell's button
     * holds as the answer lands, where the close hands back a focus the dropdown held, goes to the rebuilt row's button, or a neighbor row's when the tag filter
     * hides the rebuilt row. It is read when the answer lands rather than as the hook starts, because the close hands the focus back only after its hooks run.
     */
    "  const tagsButton = '.col-tags .editable-cell-button';",
    "  async function saveTagDropdownIfChanged() {",
    "    if(!activeTagDropdown) return;",
    "    const portal = getTagPortal();",
    "    if(!portal) return;",
    "    const original = activeTagDropdown.original;",
    "    const key = activeTagDropdown.key;",
    "    const checkboxes = portal.querySelectorAll('.inline-tag-checkbox');",
    "    const tags = [];",
    "    for(const checkbox of checkboxes) {",
    "      if(checkbox.checked) tags.push(checkbox.getAttribute('data-tag'));",
    "    }",
    "    const newValue = tags.toSorted().join(',');",
    // Clear the active-dropdown reference before the request so a second open of this or another cell's tag dropdown is not blocked by the in-flight save.
    "    activeTagDropdown = null;",
    "    if(newValue === original) return;",
    "    await trackRowSave(key, async () => {",
    "      try {",
    "        const res = await fetch('/config/channels/' + encodeURIComponent(key), {",
    "          body: JSON.stringify({ tags: tags }),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'PATCH'",
    "        });",
    "        const d = await res.json();",
    "        if(d.success && d.patch) { channelTable.applyPatch(d.patch); }",
    "        else if(!d.success) { showToast(extractErrorMessage(d, 'Failed to update tags.'), 'error'); }",
    "      } catch(err) {",
    "        console.error('Tag edit failed to persist.', err);",
    "        showToast('Failed to update tags: ' + err.message, 'error');",
    "      }",
    "    });",
    "  }",

    // Register the batch-save hook, which runs on every close, so whatever closes the dropdown saves its changes.
    "  dropdowns.addHook(saveTagDropdownIfChanged);",

    "  window.toggleInlineTagDropdown = (td, event) => {",
    "    const portal = getTagPortal();",
    "    if(!portal) return;",
    "    const isOpen = activeTagDropdown && (activeTagDropdown.td === td);",
    "    dropdowns.close();",
    "    if(isOpen) return;",
    // Populate checkbox state from the cell's data-tags attribute, then toggle the dropdown with the shared portal positioning. The press is handed on, so a key's
    // open gives the dropdown's first box the focus, and the dropdown's close hands the focus back to the cell's button the row holds as it closes.
    "    const key = td.getAttribute('data-key');",
    "    const currentTags = (td.getAttribute('data-tags') || '').split(',').filter((t) => t.length > 0);",
    "    const tagSet = {};",
    "    for(const currentTag of currentTags) tagSet[currentTag] = true;",
    "    const checkboxes = portal.querySelectorAll('.inline-tag-checkbox');",
    "    for(const checkbox of checkboxes) {",
    "      checkbox.checked = !!tagSet[checkbox.getAttribute('data-tag')];",
    "    }",
    "    toggleDropdown(td, { event, menu: portal, opener: () => channelTable.rowControl(key, tagsButton) });",
    "    activeTagDropdown = { key, original: currentTags.toSorted().join(','), td };",
    "  };",

    /* The Log in and Channel health panels, one shared dropdown a row's icon opens. It sits on the body rather than in the row, so a patch rebuilding the row while it is
     * open leaves it open with what it holds. The record of what it shows names the channel and the view rather than resting on the icon, which that rebuild replaces,
     * and a landing compares the record it opened under, so every close path, through the before-close hook, drops an answer still out, and so does the next open.
     */
    "  let shownSourcePanel = null;",
    "  dropdowns.addHook(() => { shownSourcePanel = null; });",

    "  function toggleSourcePanel(btn, view, fill) {",
    "    const panel = document.getElementById('channel-source-panel');",
    "    if(!panel) return;",
    "    const key = btn.dataset.channelKey;",
    "    const isOpen = shownSourcePanel && (shownSourcePanel.key === key) && (shownSourcePanel.view === view);",
    "    dropdowns.close();",
    "    if(isOpen) return;",

    // The panel takes no event, because each view places its own focus on every open, and its opener finds the row's icon anew, because a rebuild can put a new
    // icon in the place of the one that opened it.
    "    toggleDropdown(btn, { menu: panel, onOpen: () => {",
    "      shownSourcePanel = { box: btn.getBoundingClientRect(), key, view };",
    "      panel.setAttribute('aria-label', btn.getAttribute('aria-label'));",
    "      fill(panel, shownSourcePanel);",
    "    }, opener: () => channelTable.rowControl(key, '.btn-icon-' + view) });",
    "  }",

    // The health view is the row's own sentence and the way to the channel's sources.
    "  window.toggleChannelHealthPanel = (btn) => {",
    "    toggleSourcePanel(btn, 'health', (panel) => {",
    "      const health = panel.querySelector('.source-panel-health');",
    "      const open = health.querySelector('button');",
    "      panel.querySelector('.source-panel-login').innerHTML = '';",
    "      health.hidden = false;",
    "      panel.querySelector('.source-panel-sentence').textContent = btn.getAttribute('title');",
    "      open.dataset.channelKey = btn.dataset.channelKey;",
    "      open.focus({ preventScroll: true });",
    "    });",
    "  };",

    // The login view asks the server each time it opens, so it shows each source's login as it stands.
    "  window.toggleChannelLoginPanel = (btn) => {",
    "    toggleSourcePanel(btn, 'login', (panel, shown) => {",
    "      panel.querySelector('.source-panel-health').hidden = true;",
    "      panel.querySelector('.source-panel-login').innerHTML = '';",
    "      void loadLoginPanel(panel, shown);",
    "    });",
    "  };",

    // The panel was positioned while empty, so every landing positions it again against the box its icon had as the panel opened, which the record keeps, and the
    // panel grows where it was drawn whatever a rebuild has done to the row or its icon while the answer was out. A scroll of the page or a resize closes the panel,
    // so while it is open that box still marks the place in the window it was drawn against. positionPortal reads its anchor only through getBoundingClientRect, so
    // an object answering the kept box stands in for the icon. The focus goes into the panel so a keyboard reaches its buttons, which sit at the end of the body
    // rather than beside the icon.
    "  async function loadLoginPanel(panel, shown) {",
    "    try {",
    "      const res = await fetch('/config/channels/' + encodeURIComponent(shown.key) + '/login-panel');",
    "      const result = await res.json();",
    "      if(shownSourcePanel !== shown) return;",
    "      if(!result.success) {",
    "        dropdowns.close();",
    "        showToast('Failed to load the login panel: ' + extractErrorMessage(result, 'Unknown error.'), 'error');",
    "        return;",
    "      }",
    "      panel.querySelector('.source-panel-login').innerHTML = result.panelHtml;",
    "      processServiceDisplays();",
    "      positionPortal(panel, { getBoundingClientRect: () => shown.box });",
    "      panel.querySelector('.source-panel-login button')?.focus({ preventScroll: true });",
    "    } catch(err) {",
    "      console.error('The login panel failed to load.', err);",
    "      if(shownSourcePanel !== shown) return;",
    "      dropdowns.close();",
    "      showToast('Failed to load the login panel: ' + err.message, 'error');",
    "    }",
    "  }",

    // Collect checked tag checkboxes into the hidden tags input for form submission. Called when any tag checkbox changes in the channel edit form.
    "  window.updateTagsHidden = (formRow) => {",
    "    const checkboxes = formRow.querySelectorAll('.tag-checkbox:checked');",
    "    const tags = [];",
    "    for(const checkbox of checkboxes) tags.push(checkbox.getAttribute('data-tag'));",
    "    const hidden = formRow.querySelector('input[type=\"hidden\"][name=\"tags\"]');",
    "    if(hidden) hidden.value = tags.toSorted().join(', ');",
    "  };",

    // Revert a channel override back to predefined defaults. The editor closes before the revert's patch applies, so the patch finds the row with no editor open
    // and applies at once, rather than loading the form of an editor the revert is closing again.
    "  window.revertChannel = async (key) => {",
    "    if(!confirm('Revert channel ' + key + ' to predefined defaults?')) return;",
    "    try {",
    "      const res = await fetch('/config/channels/' + encodeURIComponent(key) + '/revert', {",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const d = await res.json();",
    "      if(res.ok && d.success) {",
    "        showToast(d.message, 'success');",
    "        hideEditForm(key, d.patch);",
    "      } else {",
    "        showToast(extractErrorMessage(d, 'Failed to revert channel.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel revert request failed.', err);",
    "      showToast('Failed to revert channel: ' + err.message, 'error');",
    "    }",
    "  };",

    /* The service list the server last accepted: the one the served panel carries as the page loads, and then the one each save that lands answers with. A record
     * that reads not chosen also takes the list of a placed panel that carries one, because an answer about channels' own orders names no list and its panel can
     * still show one another page saved, or one the server took after this page's save ran out of time, and a record left empty under those rows would have the
     * next change save nothing. A record holding a list stands until a save that lands names another, whatever panel is placed, a panel put back after a refused
     * save among them. Every read of the accepted list goes through this record, here or through window.readSavedServiceOrder. The rows and boxes are read to
     * compose the list a change saves and to carry an arrangement no save has carried over a placed panel. An empty record is the list a user has not chosen.
     */
    "  const servicesSection = document.querySelector('#channels-subtab-services .section');",
    "  const readPanelOrder = () => JSON.parse(servicesSection.querySelector('[data-service-order]').getAttribute('data-service-order'));",
    "  let savedServiceOrder = readPanelOrder();",

    // The panel the server last answered, which a save that does not land puts back once a list is saved, whether the rows are standing in its place until it
    // can be placed, and whether the rows hold ticks or an order the user made while no list is saved, which no save has carried.
    "  let acceptedServicesPanel = servicesSection.innerHTML;",
    "  let isPanelHeld = false;",
    "  let hasUnsavedArrangement = false;",

    // A service's row among a panel's rows, found by comparing each row's tag with the service rather than by a selector built from it, so a tag can match its own
    // row or none.
    "  const serviceRowOf = (root, tag) => Array.from(root.querySelectorAll('.service-row')).find((row) => row.getAttribute('data-tag') === tag);",

    // A service row's icon element and what it was drawn from, the row's service and name with the element's domain and icon address, so a placed panel can tell a
    // row that would draw the same icon again. An image that gave up on every address reads apart from one a new row would draw, so that row draws its own and
    // tries the addresses again.
    "  function iconOf(row) {",
    "    const icon = row.querySelector('.provider-display');",
    "    const gaveUp = icon.querySelector('img')?.style.display === 'none';",
    "    const drawnFrom = [ row.getAttribute('data-tag'), row.getAttribute('data-name'), icon.getAttribute('data-domain'), icon.getAttribute('data-icon-url') ];",
    "    return { icon, key: JSON.stringify([ ...drawnFrom, gaveUp ]) };",
    "  }",

    /* Place a panel the server rendered and keep the focus on the control it was on: the same control of the same service, with a grip whose row has left the
     * ranked list its box, or the control of the same id, which the automatic-ranking switch is. A focus on a control the new panel does not hold, Save My Order or
     * Reset among them, goes to the list's first enabled control rather than falling to the page. Each row glides from where the row of its tag stood on screen, so
     * a save landing inside a glide carries it on from there, and a row standing where it stood draws nothing. The caller runs the icon pass, once it has placed
     * everything its answer carries.
     *
     * New rows would end a hold the user has begun or undo a change the server has not seen, so while a row is held, a list is settling, or a save is out or
     * waiting, the html only becomes the accepted panel and the rows stand. With a landing to come that landing places its own panel, and with none the save
     * queue places the accepted one as it drains, or the hold's end does.
     *
     * While no list is saved, a panel that itself carries none lands around the ticks and the order the user has made: the new rows take the arrangement the
     * rows held before the focus and the glide read them, and the notice recounts for it. A reset, an Undo or a profile write therefore brings what it changed
     * and leaves an arrangement only Save My Order can save, however its panel comes to be placed, at its landing, at a hold's end or after a save that failed.
     * Rows the user has not touched take the panel's own arrangement, which follows the logins the server has recorded since, and a panel carrying a list ends
     * the unsaved arrangement, because the server then holds the list to show.
     *
     * A panel carries the own-order count of its own render, which a panel a hold kept, or one put back after a failed save, can carry behind a count the page has
     * applied since, so the channel table writes the newest count over it as it lands.
     *
     * A new row takes the icon its service's row already drew wherever the panel would draw the same one, because every save's answer brings a whole panel and an
     * image built again loads again, which shows as a flicker down the list with each change. A row whose name, domain or icon address moved draws its own.
     *
     * A note the user opened under a service's automatic login switch stays open on the new row of its tag, because the switch's own save brings a whole panel and
     * a person reads the note before turning the switch on. The notes open before the icons, the focus and the glide read the rows, so a row below an open note
     * glides from where it stood to where it stands. A row the new panel holds no switch for carries nothing.
     *
     * A new row takes the login button its service's row already held, because the panel placed, one a hold kept above all, can be older than the last login
     * change the status stream wrote into the buttons, and the stream sends each change once. A change newer than the buttons the panel carries reaches them on
     * the stream's own event for it, and a verified login's lapse, which raises no event of its own, reaches them at the next refresh of the view the server
     * keeps, a health event's or a connecting page's snapshot among them. The button carries its control mark, so a focused one takes the focus back as every
     * control does.
     */
    "  function placeServicesPanel(html) {",
    "    acceptedServicesPanel = html;",
    "    isPanelHeld = isRowHeld || Boolean(settlingOrder) || isSavePending();",
    "    if(isPanelHeld) return;",
    "    const kept = hasUnsavedArrangement ? servicesList.order() : null;",
    "    const active = servicesSection.contains(document.activeElement) ? document.activeElement : null;",
    "    const tag = active?.closest('.service-row')?.getAttribute('data-tag');",
    "    const control = active?.getAttribute('data-service-control');",
    "    const id = active?.id;",
    "    const tops = new Map(Array.from(servicesSection.querySelectorAll('.service-row'), (old) => [ old.getAttribute('data-tag'), old.getBoundingClientRect().top ]));",
    "    const icons = new Map(Array.from(servicesSection.querySelectorAll('.service-row'), iconOf).map(({ icon, key }) => [ key, icon ]));",
    "    const logins = new Map(Array.from(servicesSection.querySelectorAll('[data-service-login]'), (place) => [ place.getAttribute('data-service-login'), place ]));",
    "    const openNotes = Array.from(servicesSection.querySelectorAll('.service-login-expanded'), (login) => login.closest('.service-row').getAttribute('data-tag'));",
    "    servicesSection.innerHTML = html;",
    "    const placed = readPanelOrder();",
    "    if(savedServiceOrder.length === 0) savedServiceOrder = placed;",
    "    hasUnsavedArrangement &&= (placed.length === 0);",
    "    if(hasUnsavedArrangement) { servicesList.show(kept); recountLeaveNotice(servicesSection, servicesList.order()); }",
    "    for(const open of openNotes) {",
    "      const login = serviceRowOf(servicesSection, open)?.querySelector('.service-login');",
    "      if(login) setDisclosure(login, 'service-login-expanded', login.querySelector('[aria-controls]'), true);",
    "    }",
    "    channelTable.drawOwnOrders();",
    "    const rows = Array.from(servicesSection.querySelectorAll('.service-row'));",
    "    for(const { icon, key } of rows.map(iconOf)) { if(icons.has(key)) icon.replaceWith(icons.get(key)); }",
    "    for(const place of Array.from(servicesSection.querySelectorAll('[data-service-login]'))) {",
    "      const held = logins.get(place.getAttribute('data-service-login'));",
    "      if(held) place.replaceWith(held);",
    "    }",
    "    const row = rows.find((next) => next.getAttribute('data-tag') === tag);",
    "    if(active) {",
    "      const controls = [ ...[ control, 'box' ].map((name) => row?.querySelector('[data-service-control=\"' + name + '\"]')), id && document.getElementById(id) ];",
    "      const first = servicesSection.querySelector('.service-row button:not(:disabled), .service-row input:not(:disabled)');",
    "      (controls.find((next) => next && !next.disabled) ?? first)?.focus();",
    "    }",
    "    window.glideRows({ moved: row, rows, topOf: (next) => tops.get(next.getAttribute('data-tag')) });",
    "  }",

    // Place the accepted panel a hold kept waiting, and draw its icons. Whatever still holds it keeps it waiting, for that hold's end or that save's landing to place.
    "  function releaseServicesPanel() {",
    "    if(!isPanelHeld) return;",
    "    placeServicesPanel(acceptedServicesPanel);",
    "    processServiceDisplays();",
    "  }",

    /* Show an answer a list write landed with: the list it wrote becomes the record, its panel and link take their places, and the rows follow from the patch, which
     * holds every row whose walk the write moved, so the page holds no pass of its own over them. The icon pass runs last, over whatever the answer placed. This is the
     * one function a landed list write goes through: this script's save calls it, and so does the Setup Wizard's service step, which saves the list itself. An answer
     * about channels' own orders carries no list, and a record reading not chosen then takes the list its panel carries. The link carries the count of its render,
     * which can be older than a count the page has applied from another save, so the channel table writes the newest count over it, as it does over a placed panel.
     */
    "  window.applySavedServiceOrder = (answer) => {",
    "    if(answer.services) { savedServiceOrder = answer.services; }",
    "    if(answer.panelHtml) { placeServicesPanel(answer.panelHtml); }",
    "    if(answer.linkHtml) { document.getElementById('services-link-row').innerHTML = answer.linkHtml; channelTable.drawOwnOrders(); }",
    "    if(answer.patch) { channelTable.applyPatch(answer.patch); }",
    "    processServiceDisplays();",
    "  };",

    // Read the service list last accepted. Exposed on window so the channels script reads the same list: the Setup Wizard checks the services it names as it opens, and
    // Browse Channels offers them. The answer is a copy, so a caller's change to it never reaches the record.
    "  window.readSavedServiceOrder = () => [ ...savedServiceOrder ];",

    // What each kind of change says once its save lands, strongest first, so a run of saves says what its strongest change asks of the user.
    "  const ORDER_SAVE_TOASTS = new Map([",
    "    [ 'first', 'Your order is saved.' ],",
    "    [ 'check', 'Your services are saved.' + PLAYLIST_HINT ],",
    "    [ 'move', 'Your order is saved. New tunes follow it, and running streams stay as they are.' ]",
    "  ]);",

    // How long the Services tab's list stands unchanged before it saves.
    "  const ORDER_SETTLE_MS = 750;",

    // How long a save of the queue below may stay out before it fails as a failed request does, so one hung save cannot hold every later write of the tab. A
    // control's save whose request fails, past its limit among them, reads the Services panel afresh, so the control shows what the server holds whether or not
    // the server took the save.
    "  const SAVE_TIME_LIMIT_MS = 10000;",

    /* Every write whose answer places the Services panel goes through this one queue, one request at a time. Each route draws its panel and its patch right after
     * its own write, so requests out together could land in any order and leave the page on whichever answer landed last, a panel or a row drawn before a write
     * the page had already sent. One at a time, each answer is drawn after every write ahead of it, so each landing applies its record and its patch as it lands,
     * and the queue places a panel drawn after them all once nothing is out or waiting.
     *
     * The queue alone reads whether a save went through: an answer whose success is true lands, any other answer is a refusal, and a request that fails, one its
     * time limit ended among them, is a failure. An entry carries the request it makes, given the options of its turn, what its landing does, what its refusal
     * says and what its failed request says, and a control's entry also carries the restore that puts its boxes back while no list is saved and a mark that its
     * failed request reads the panel afresh. Its promise resolves once that has run, once the queue has discarded it, or once the page going has sent it. A
     * kind that merges finds its own waiting entry and changes it in place, so a newer value keeps the place of the one it replaces. An entry saving the list
     * itself sends a settling list first, so no list the tab still holds goes out after the one it saves. The queue moves on however applying an outcome ends,
     * and a throw while applying one is reported as itself, because the save it answers has settled.
     *
     * A save that does not go through ends everything behind it, because the changes waiting were made on a tab showing that save as done, and which of them
     * still stands on what the server holds is not the page's to tell: nothing waiting is sent and a settling list is dropped with its timer. Once a list is
     * saved, where the tab showed a change ahead of the server it goes back to the panel last accepted, which holds every control as the server last answered
     * it, and with none saved each control's restore puts its boxes back. A control's save whose request fails puts nothing back, because the server may have
     * taken it before the request failed: the queue sends one read of the Services panel in its place, ahead of any change made after it, however many saves the
     * failure discarded, and that read's landing places the panel the server holds. While the read is out the queue holds any panel, so no control goes back
     * before it lands, and a read that does not go through puts back what the failure would have. The save says why, and then each kind it discarded says
     * once, through its own failed-request words, that an earlier save failed, while the read says nothing of its own. An entry that merges with nothing always
     * says so itself, because its caller's surface waits on it.
     */
    "  let waitingSaves = [];",
    "  let outSave = null;",
    "  const isSavePending = () => Boolean(outSave) || (waitingSaves.length > 0);",
    "  const isListSavePending = () => [ outSave, ...waitingSaves ].some((entry) => entry?.kind === 'list');",
    "  const waitingSaveOf = (kind, key) => waitingSaves.find((entry) => (entry.kind === kind) && ((key === undefined) || (entry.key === key)));",
    "  const dropWaitingSave = (dropped) => { waitingSaves = waitingSaves.filter((entry) => entry !== dropped); };",

    "  async function queueSave(entry) {",
    "    if(entry.savesList) sendSettlingOrder();",
    "    const landing = Promise.withResolvers();",
    "    waitingSaves.push(Object.assign(entry, { resolveLanding: landing.resolve }));",
    "    void sendNextSave();",
    "    return landing.promise;",
    "  }",
    "  window.queueServicesSave = queueSave;",

    "  async function sendNextSave() {",
    "    if(outSave || (waitingSaves.length === 0)) return;",
    "    const entry = waitingSaves.shift();",
    "    outSave = entry;",
    "    let outcome;",
    "    try { outcome = { answer: await entry.post({ signal: AbortSignal.timeout(SAVE_TIME_LIMIT_MS) }) }; }",
    "    catch(error) { outcome = { error }; }",
    "    outSave = null;",
    "    if(outcome.answer?.success === true) {",
    "      applyOutcome(() => entry.land(outcome.answer));",
    "      entry.resolveLanding();",
    "      if(!isSavePending()) releaseServicesPanel();",
    "    } else {",
    "      endSavesBehind(entry, outcome);",
    "    }",
    "    void sendNextSave();",
    "  }",

    "  function applyOutcome(apply) {",
    "    try { apply(); }",
    "    catch(err) { console.error('The outcome of a save failed to apply.', err); }",
    "  }",

    // End the queue behind a save that did not go through, as the comment above the queue states. Every entry behind it leaves the queue before any failure
    // runs, so the put-back that ends this finds nothing waiting to hold the panel for. A control's failed request sends the read of the panel in the put-back's
    // place, handing it every restore the put-back would run. With a list saved the put-back runs only when the save, or something it discarded, was a change
    // the tab shows ahead of the server: a list, a control, a settling list, or the read, which stands for the failed control's change. Every other failure only
    // releases a panel a hold kept, because the panel last accepted then holds nothing the rows should go back to: a failure carrying no change leaves them on
    // the list the server holds. While no list is saved the server holds none, so a put-back of the panel could only discard an arrangement no save has carried,
    // the one a failed first save sent among them, and the put-back is each restore the ended saves carry, then the release. A panel an earlier landing left
    // waiting for the failed save still lands at that release, around an arrangement the user has made, as any panel placed while no list is saved does.
    "  function endSavesBehind(entry, outcome) {",
    "    const discarded = waitingSaves;",
    "    const isListSettling = Boolean(settlingOrder);",
    "    waitingSaves = [];",
    "    dropSettlingOrder();",
    "    applyOutcome(() => ('error' in outcome) ? entry.fail(outcome.error) : entry.refuse(outcome.answer));",
    "    entry.resolveLanding();",
    "    const reason = new Error('An earlier save failed.');",
    "    const spoken = new Set([entry.kind]);",
    "    for(const behind of discarded) {",
    "      if(!behind.kind || !spoken.has(behind.kind)) applyOutcome(() => behind.fail(reason));",
    "      spoken.add(behind.kind);",
    "      behind.resolveLanding();",
    "    }",
    "    if(isListSettling && !spoken.has('list')) applyOutcome(() => failServiceOrder(reason));",
    "    const restores = new Set([ entry, ...discarded ].flatMap(({ restore }) => restore ? [restore] : []));",
    "    if(('error' in outcome) && entry.readsPanelOnFailure) {",
    "      void queueSave(panelRead(restores));",
    "      return;",
    "    }",
    "    if(savedServiceOrder.length === 0) {",
    "      for(const restore of restores) applyOutcome(restore);",
    "      return releaseServicesPanel();",
    "    }",
    "    if(!entry.kind && !isListSettling && !discarded.some((behind) => behind.kind)) return releaseServicesPanel();",
    "    placeServicesPanel(acceptedServicesPanel);",
    "    processServiceDisplays();",
    "  }",

    // The read of the Services panel the queue sends after a control's failed request: an entry posting nothing, whose landing places the panel and its patch as
    // every answer carrying the panel lands. It says nothing of its own, since the failure has said why, and it takes a kind of its own, so a read that does not
    // go through puts back what the failure would have, its restore running each restore the failure handed it.
    "  function panelRead(restores) {",
    "    return {",
    "      fail: () => {},",
    "      kind: 'panel',",
    "      land: (result) => applySavedServiceOrder(result),",
    "      post: (options) => fetch('/config/services-panel', options).then((r) => r.json()),",
    "      refuse: () => {},",
    "      restore: () => { for(const restore of restores) applyOutcome(restore); }",
    "    };",
    "  }",

    // The list a change on the Services tab made, until it settles: the newest list, the kinds of change it covers and its timer. A held row holds that timer off.
    "  let settlingOrder = null;",
    "  let isRowHeld = false;",

    /* A change on the Services tab waits for the list to stand still before it saves, so a burst of moves and ticks sends one request and shows one toast. Each change
     * restarts the one timer, a press stops it, and the hold's end starts it again, so a drag that outlasts the delay sends nothing until the row lands.
     */
    "  function settleServiceOrder(services, change) {",
    "    settlingOrder ??= { changes: new Set(), services, timer: null };",
    "    settlingOrder.changes.add(change);",
    "    settlingOrder.services = services;",
    "    runSettleTimer();",
    "  }",

    "  function runSettleTimer() {",
    "    clearTimeout(settlingOrder.timer);",
    "    settlingOrder.timer = isRowHeld ? null : setTimeout(sendSettlingOrder, ORDER_SETTLE_MS);",
    "  }",

    "  function dropSettlingOrder() {",
    "    clearTimeout(settlingOrder?.timer);",
    "    settlingOrder = null;",
    "  }",

    // Send the settling list, if one stands: when its timer ends, and ahead of any save that does not wait, so the list that save follows reaches the server first.
    "  function sendSettlingOrder() {",
    "    if(!settlingOrder) return;",
    "    const { changes, services } = settlingOrder;",
    "    dropSettlingOrder();",
    "    saveServiceOrder(services, changes);",
    "  }",

    /* Save the service list through the save queue, because a press outrunning an answer could otherwise end the list, or the panel, on whichever request landed
     * last. A list sent while one waits replaces the waiting list in its place, so only the newest list goes next, however many saves are out ahead of it, and the
     * kinds of change it covers gather on it. A landing applies its record and its patch, and while a list waits behind it or one is settling, its changes go on
     * to that list and its toast waits, so the last landing of the run says what its strongest change asks of the user. The panel is the queue's to place, and so
     * is a save that does not go through: the list says why, and once a list is saved the queue puts back the panel last accepted, so the next change starts from
     * that list rather than carrying the one that failed, while with none saved the rows keep their arrangement for Save My Order to send again. During a hold
     * that panel waits for the hold's end, and a drop in that hold is a new change, composed from what the rows show.
     */
    "  function saveServiceOrder(services, changes) {",
    "    const waiting = waitingSaveOf('list');",
    "    if(waiting) {",
    "      for(const change of changes) waiting.changes.add(change);",
    "      waiting.services = services;",
    "      return;",
    "    }",
    "    const entry = {",
    "      changes: new Set(changes),",
    "      fail: failServiceOrder,",
    "      kind: 'list',",
    "      land: (result) => landServiceOrder(entry.changes, result),",
    "      post: (options) => postServiceOrder(entry.services, options),",
    "      refuse: (result) => { showToast(extractErrorMessage(result, 'Failed to save your services.'), 'error'); },",
    "      services",
    "    };",
    "    void queueSave(entry);",
    "  }",

    "  function postServiceOrder(services, options) {",
    "    return fetch('/config/service-order', {",
    "      body: JSON.stringify({ services }),",
    "      headers: { 'Content-Type': 'application/json' },",
    "      method: 'POST',",
    "      ...options",
    "    }).then((r) => r.json());",
    "  }",

    "  function landServiceOrder(changes, result) {",
    "    applySavedServiceOrder(result);",
    "    const carrier = waitingSaveOf('list') ?? settlingOrder;",
    "    if(carrier) {",
    "      for(const change of changes) carrier.changes.add(change);",
    "      return;",
    "    }",
    "    showToast(ORDER_SAVE_TOASTS.get(Array.from(ORDER_SAVE_TOASTS.keys()).find((change) => changes.has(change))), 'success');",
    "    if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "  }",

    // What a list save whose request fails says: its own failure, or the failure of a list the queue discarded behind an earlier one, a settling list among them.
    "  function failServiceOrder(err) {",
    "    console.error('The service list failed to save.', err);",
    "    showToast('Failed to save your services: ' + err.message, 'error');",
    "  }",

    /* A reload or a closed tab takes the timer and the queue with the page, so each waiting save goes out once on a request that outlives the page, in the queue's
     * order, and leaves the queue as it goes, so a page the browser keeps to restore sends none of them again. A request the browser refuses, as one past its budget
     * for such requests, is let go, since no page is left to say so. The newest list not yet sent, a settling one ahead of a waiting one, goes in the waiting list's
     * place, or last with none waiting. A reload serves the next page before those requests leave, so that page can show the old order, and a change made there
     * would overwrite this one. The list is also left in session storage for it, which saves the list if it is recent and differs from what it shows, so its own
     * landing places the rows. A page the browser keeps to restore still holds its settling list, and a closed tab has no next page, so neither reads the entry.
     * Each entry sent here resolves its landing with no answer run, so a caller waiting on one answers again on a page the browser restores, the Setup Wizard by
     * moving to its next step.
     */
    "  window.addEventListener('pagehide', (event) => {",
    "    const waitingList = waitingSaveOf('list');",
    "    const services = settlingOrder?.services ?? waitingList?.services;",
    "    const sendList = (options) => postServiceOrder(services, options);",
    "    const sent = waitingSaves;",
    "    const posts = sent.map((entry) => (entry === waitingList) ? sendList : entry.post);",
    "    waitingSaves = [];",
    "    if(services && !waitingList) posts.push(sendList);",
    "    for(const post of posts) post({ keepalive: true }).catch(() => {});",
    "    for(const entry of sent) entry.resolveLanding();",
    "    if(!services || event.persisted) return;",
    "    const listSaves = [ outSave, waitingList ].filter((entry) => entry?.kind === 'list');",
    "    const changes = [ ...(settlingOrder?.changes ?? []), ...listSaves.flatMap((entry) => Array.from(entry.changes)) ];",
    "    try { sessionStorage.setItem('unsentServiceOrder', JSON.stringify({ at: Date.now(), changes, services })); }",
    "    catch(e) {}",
    "  });",
    "  try {",
    "    const left = JSON.parse(sessionStorage.getItem('unsentServiceOrder'));",
    "    sessionStorage.removeItem('unsentServiceOrder');",
    "    const isRecent = left && ((Date.now() - left.at) <= 5000);",
    "    if(isRecent && (JSON.stringify(left.services) !== JSON.stringify(savedServiceOrder))) saveServiceOrder(left.services, left.changes);",
    "  } catch(e) {}",

    // The notice's sentence, the function the server renders it through, and the recount a list's change runs from the channels the notice carries.
    generateLeaveNoticeLabelDeclaration(),
    generateSourcesViewWordsDeclaration(),
    generatePlaceAnchoredDeclaration(),
    generateRankingDetailDeclaration(),
    "  function recountLeaveNotice(root, services) {",
    "    const notice = root.querySelector('.service-leave-notice');",
    "    const label = leaveNoticeLabel({ chosen: savedServiceOrder.length > 0, services, sets: JSON.parse(notice.getAttribute('data-channel-tag-sets')) });",
    "    notice.hidden = (label === '');",
    "    notice.querySelector('.service-leave-text').textContent = label;",
    "  }",

    // The Services tab's list. With no list saved a change saves nothing and recounts the notice, until Save My Order is pressed. Once that save is out or waiting the
    // answer's panel is coming, and it would discard a change made meanwhile, so such a change settles behind it as any other does, while any other save out, a reset
    // among them, leaves the list unsaved. A change settling behind that first save still recounts the notice, because a save that fails leaves the rows, that
    // change among them, under the notice. A press stops a settling list's timer and the hold's end starts it again, and with nothing settling and no save out or
    // waiting, that end places the panel the hold kept waiting.
    "  const servicesList = createServiceList(servicesSection, {",
    "    onChange: (change, services) => {",
    "      if(savedServiceOrder.length === 0) {",
    "        hasUnsavedArrangement = true;",
    "        recountLeaveNotice(servicesSection, services);",
    "        if(!isListSavePending()) return;",
    "      }",
    "      settleServiceOrder(services, change);",
    "    },",
    "    onHold: (isHeld) => {",
    "      isRowHeld = isHeld;",
    "      if(settlingOrder) {",
    "        runSettleTimer();",
    "        return;",
    "      }",
    "      if(!isHeld && !isSavePending()) releaseServicesPanel();",
    "    }",
    "  });",

    /* The upgrade prompt, on the page only while it is owed. Its list saves nothing until Save My Order, so a change only recounts its notice. Save lands as any list
     * save does and closes the prompt, and a refusal or a failed request stays and says why, for the user to answer again. Keep closes it either way, as skipping the
     * setup wizard does, because a close the server never took only means the next visit asks again. One answer goes out at a time, so a second press never lands a
     * second toast, and the prompt is answerable again once its save's landing resolves: a save that does not go through has said why by then, and a save the
     * page going sent shows nothing. Save goes through the save queue as the list it saves, behind any list the tab still holds.
     */
    "  const servicesPrompt = document.getElementById('services-prompt');",
    "  const promptList = servicesPrompt ? createServiceList(servicesPrompt, { onChange: (change, services) => recountLeaveNotice(servicesPrompt, services) }) : null;",
    "  let promptAnswering = false;",

    "  async function saveServicesPrompt() {",
    "    if(promptAnswering) return;",
    "    promptAnswering = true;",
    "    const error = document.getElementById('services-prompt-error');",
    "    error.style.display = 'none';",
    "    const services = promptList.order();",
    "    const showError = (message) => {",
    "      error.textContent = message;",
    "      error.style.display = 'block';",
    "    };",
    "    await queueSave({",
    "      fail: (err) => {",
    "        console.error('The service list failed to save.', err);",
    "        showError('Failed to save your services: ' + err.message);",
    "      },",
    "      land: (result) => {",
    "        window.modalDialog.close(servicesPrompt);",
    "        applySavedServiceOrder(result);",
    "        showToast(ORDER_SAVE_TOASTS.get('first'), 'success');",
    "        if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "      },",
    "      post: (options) => postServiceOrder(services, options),",
    "      refuse: (result) => { showError(extractErrorMessage(result, 'Failed to save your services.')); },",
    "      savesList: true",
    "    });",
    "    promptAnswering = false;",
    "  }",

    "  async function keepCurrentSetup() {",
    "    if(promptAnswering) return;",
    "    promptAnswering = true;",
    "    let result = null;",
    "    try { result = await (await fetch('/config/channels/services-prompt-closed', { method: 'POST' })).json(); }",
    "    catch(err) { console.warn('The prompt close failed to persist.', err); }",
    "    window.modalDialog.close(servicesPrompt);",
    "    if(result?.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "  }",

    // Put the channels a reset cleared back as they were, through the save queue. The list is untouched, and the answer's panel and patch are what moved.
    "  function restoreSourceOrders(channelSources) {",
    "    void queueSave({",
    "      fail: (err) => {",
    "        console.error('The channel orders failed to restore.', err);",
    "        showToast('Failed to restore the channel orders: ' + err.message, 'error');",
    "      },",
    "      land: (result) => {",
    "        applySavedServiceOrder(result);",
    "        showToast(result.message, 'success');",
    "      },",
    "      post: (options) => fetch('/config/channels/restore-sources', {",
    "        body: JSON.stringify({ channelSources }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST',",
    "        ...options",
    "      }).then((r) => r.json()),",
    "      refuse: (result) => { showToast(extractErrorMessage(result, 'Failed to restore the channel orders.'), 'error'); }",
    "    });",
    "  }",

    /* Clear every channel's own order through the save queue, offering to put them back for as long as the toast shows. The page is the only place that knows an
     * Undo was asked, so what each channel held lives in this closure and dies with the toast. The Undo takes the focus, since the button that started this goes
     * with its card, but only while the focus still stands on that button or on nothing: a reset waiting behind another save lands later, and by then the user may
     * be on another control. The focus is read before the answer's panel is placed, because placing it moves a focus off the button to the list.
     */
    "  function resetSourceOrders() {",
    "    void queueSave({",
    "      fail: (err) => {",
    "        console.error('The channel orders failed to reset.', err);",
    "        showToast('Failed to reset the channel orders: ' + err.message, 'error');",
    "      },",
    "      land: (result) => {",
    "        const focus = document.activeElement;",
    "        const isFocusFree = !focus || (focus === document.body) || focus.matches('[data-click-action=\"" + ACTIONS.resetSourceOrders + "\"]');",
    "        applySavedServiceOrder(result);",
    "        const undo = (result.count > 0) ? { label: 'Undo', onclick: () => { restoreSourceOrders(result.previous); } } : undefined;",
    "        const toast = showToast(result.message, 'success', 10000, undo);",
    "        if(isFocusFree) toast?.querySelector('.toast-action')?.focus();",
    "      },",
    "      post: (options) => fetch('/config/channels/reset-sources', { method: 'POST', ...options }).then((r) => r.json()),",
    "      refuse: (result) => { showToast(extractErrorMessage(result, 'Failed to reset the channel orders.'), 'error'); }",
    "    });",
    "  }",

    /* A control of the tab that saves as it changes: the automatic-ranking switch, each service's anchor and each service's automatic login switch. Its saves go
     * through the save queue, as the list's do, because answers landing out of order would leave a control, or the panel, on whichever landed last. A change made
     * while any save is out or waiting waits in the queue, the newest per key replacing its waiting one in its place, and a waiting change the server already holds
     * once a save of its key lands is dropped. A landing with a change of its own key still waiting behind it applies its record and its patch and says nothing,
     * so each key's last landing says what it saved, another key's change waiting behind it among them, and the queue places the panel once nothing is out or
     * waiting. A refusal or a failed request says why, and the queue's rule for a save that does not go through does the rest: nothing waiting behind it goes,
     * and after a refusal, with a list saved the panel last accepted goes back, which puts the control back to what the server last answered, while with none
     * saved the queue releases the panel and runs the control's restore. A failed request reads the Services panel afresh in place of that put-back, so the
     * control shows what the server holds, the server having taken the save or not, and the put-back runs only where that read does not go through. Entries of
     * one control are told apart from every other kind by the route it posts to.
     *
     * Each control gives the route it posts to, the body a change posts, what a landing says, and the words a failure of a key opens with, read as its entry is
     * made. A control whose boxes stand while no list is saved also gives its restore, which the queue runs once the toasts are shown to put those boxes back to
     * what the server last answered.
     */
    "  function createImmediateSave({ body, failure, landed, restore, url }) {",
    "    const post = (key, value, options) => fetch(url, {",
    "      body: JSON.stringify(body(key, value)),",
    "      headers: { 'Content-Type': 'application/json' },",
    "      method: 'POST',",
    "      ...options",
    "    }).then((r) => r.json());",

    "    function landSave(key, value, result) {",
    "      const waiting = waitingSaveOf(url, key);",
    "      if(waiting?.value === value) dropWaitingSave(waiting);",
    "      applySavedServiceOrder(result);",
    "      if(waitingSaveOf(url, key)) return;",
    "      showToast(landed(key, result), 'success');",
    "      if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "    }",

    "    return {",
    "      save: (key, value) => {",
    "        const waiting = waitingSaveOf(url, key);",
    "        if(waiting) {",
    "          waiting.value = value;",
    "          return;",
    "        }",
    "        const words = failure(key);",
    "        const entry = {",
    "          fail: (err) => {",
    "            console.error(words + '.', err);",
    "            showToast(words + ': ' + err.message, 'error');",
    "          },",
    "          key,",
    "          kind: url,",
    "          land: (result) => landSave(key, entry.value, result),",
    "          post: (options) => post(key, entry.value, options),",
    "          readsPanelOnFailure: true,",
    "          refuse: (result) => { showToast(extractErrorMessage(result, words + '.'), 'error'); },",
    "          restore,",
    "          value",
    "        };",
    "        void queueSave(entry);",
    "      }",
    "    };",
    "  }",

    // The automatic-ranking switch. A refusal leaves the box to the panel the queue puts back, which holds the choice the server last answered with, whatever the
    // change refused asked for, and a failed request to the panel the queue reads afresh, which holds the choice the server holds.
    "  const rankingSave = createImmediateSave({",
    "    body: (key, enabled) => ({ enabled }),",
    "    failure: () => 'Failed to save automatic ranking',",
    "    landed: (key, result) => result.enabled ? 'Automatic ranking is on.' : 'Automatic ranking is off.',",
    "    url: '/config/automatic-ranking'",
    "  });",

    // Each service's anchor, keyed by its tag. A refusal leaves every anchor to the panel the queue puts back, which reads each as the server last answered it,
    // and a failed request to the panel the queue reads afresh, which reads each as the server holds it. A landing names the service by its row.
    "  const anchorSave = createImmediateSave({",
    "    body: (service, anchored) => ({ anchored, service }),",
    "    failure: () => 'Failed to save the service anchor',",
    "    landed: (service, result) => (serviceRowOf(servicesSection, service)?.getAttribute('data-name') ?? service) +",
    "      (result.anchored ? ' is anchored.' : ' is released.'),",
    "    url: '/config/service-anchors'",
    "  });",

    /* Each service's automatic login switch, keyed by its tag. Its landing and its failure words name the switch by the label its row's switch carries and the
     * service by the row's name, so each reads in the form the server rendered for that service. A refusal puts the switches back: with a list saved the queue
     * puts back the panel last accepted, and with none saved the queue puts back no panel and runs the switch's restore, which sets every switch box to the state
     * the panel last accepted holds for it. A failed request reads the panel afresh, whose landing sets every switch box to the state the server holds, and the
     * same put-back runs only where that read does not go through. The queue runs the restore once however many switch saves the failure ended, and every save
     * it discarded has left the queue by then, so the one pass reaches the box of each of them, another service's among them.
     */
    "  function loginWords(service) {",
    "    const row = serviceRowOf(servicesSection, service);",
    "    return { label: row.querySelector('[data-service-control=\"login\"]').getAttribute('data-label'), name: row.getAttribute('data-name') };",
    "  }",

    "  function restoreLoginSwitches() {",
    "    const accepted = document.createElement('template');",
    "    accepted.innerHTML = acceptedServicesPanel;",
    "    for(const box of servicesSection.querySelectorAll('[data-service-control=\"login\"]')) {",
    "      const held = serviceRowOf(accepted.content, box.closest('.service-row').getAttribute('data-tag'))?.querySelector('[data-service-control=\"login\"]');",
    "      if(held) box.checked = held.hasAttribute('checked');",
    "    }",
    "  }",

    "  const loginSave = createImmediateSave({",
    "    body: (service, enabled) => ({ enabled, service }),",
    "    failure: (service) => 'Failed to save the ' + loginWords(service).label + ' switch',",
    "    landed: (service, result) => {",
    "      const { label, name } = loginWords(service);",
    "      return label + ' is ' + (result.enabled ? 'on' : 'off') + ' for ' + name + '.';",
    "    },",
    "    restore: restoreLoginSwitches,",
    "    url: '/config/automatic-login'",
    "  });",

    /* Locate a service's row for the login alert's link to its automatic login switch, which the tab script calls once it has opened the Services tab and its
     * subtab for an address naming the row, so nothing here opens a tab. The row is found by its tag as every row here is, so an address can name its own row or
     * none, and a tag with no row or no switch locates nothing. The row scrolls to the middle of the view, smoothly unless the reader prefers reduced motion, and
     * takes its highlight afresh, the class taken off and a reflow forced before it goes back on, so a second link to the same row restarts it. The switch takes
     * the focus with the scroll left standing, as the page's other scripted focuses do, but never while the modal stack serves a modal, which keeps the focus.
     */
    "  window.showServiceRow = (tag) => {",
    "    const row = serviceRowOf(servicesSection, tag);",
    "    const control = row?.querySelector('[data-service-control=\"login\"]');",
    "    if(!control) return;",
    "    row.scrollIntoView({ behavior: window.matchMedia('(prefers-reduced-motion: reduce)').matches ? 'auto' : 'smooth', block: 'center' });",
    "    row.classList.remove('service-row-located');",
    "    void row.offsetWidth;",
    "    row.classList.add('service-row-located');",
    "    if(!window.modalDialog.isServing()) control.focus({ preventScroll: true });",
    "  };",

    // A located row's highlight is its class's one animation, so the class leaves the row when that animation ends, whatever the motion preference, or is
    // cancelled, as a tab or subtab switch that hides the panel cancels it, so in a browser that fires animationcancel the highlight never replays on the panel's
    // return. One listener on the section hears each event for every row, so a row the panel replaces leaves nothing behind.
    "  const endRowLocated = (event) => {",
    "    if(event.target.classList?.contains('service-row-located')) event.target.classList.remove('service-row-located');",
    "  };",
    "  servicesSection.addEventListener('animationend', endRowLocated);",
    "  servicesSection.addEventListener('animationcancel', endRowLocated);",

    // Show a toast warning when a save leaves a channel on a service off the list. Offers a one-click action to add it. Exposed on window so Browse Channels, which the
    // channels script runs, warns through the same toast as the add form.
    "  window.showServiceOrderWarning = (warning) => {",
    "    showToast(warning.serviceLabel + ' is not on your list, so PrismCast does not use it for this channel until you add it.', 'warning', 10000,",
    "      { label: 'Add ' + warning.serviceLabel, onclick: () => { addServiceToOrder(warning.serviceTag); } });",
    "  };",

    // Add a service to the end of the list the rows show and save it, as checking its box does, so a move still settling is not lost. Called by the warning toast's
    // action button. The list keeps every other service in its place, Channel Website among them.
    "  function addServiceToOrder(tag) {",
    "    const shown = servicesList.order();",
    "    sendSettlingOrder();",
    "    if(!shown.includes(tag)) { saveServiceOrder([ ...shown, tag ], ['check']); }",
    "  }",

    // Close dropdowns when clicking outside. After portaling, menus live on <body> outside .dropdown containers, so we also check .dropdown-menu to prevent
    // clicks on menu items (like column picker checkboxes) from triggering close.
    "  document.addEventListener('click', (e) => {",
    "    if(!e.target.closest('.dropdown') && !e.target.closest('.dropdown-menu')) dropdowns.close();",
    "  });",

    // Copy a stream URL to the clipboard. The type parameter selects HLS or MPEG-TS format. Delegates to the shared copyToClipboard utility.
    "  window.copyStreamUrl = (type, key) => {",
    "    dropdowns.close();",
    "    const url = (type === 'hls') ? (location.origin + '/hls/' + key + '/stream.m3u8') : (location.origin + '/stream/' + key);",
    "    copyToClipboard(url, 'Stream URL copied to clipboard.');",
    "  };",

    // Toggle visibility of disabled predefined channels and persist preference.
    "  window.toggleDisabledVisibility = () => {",
    "    const table = document.querySelector('.channel-table');",
    "    const checkbox = document.getElementById('show-disabled-toggle');",
    "    if(!table || !checkbox) return;",
    "    if(checkbox.checked) {",
    "      table.classList.remove('hide-disabled');",
    "      safeStorageSet('prismcast-show-disabled-channels', 'true');",
    "    } else {",
    "      table.classList.add('hide-disabled');",
    "      safeStorageRemove('prismcast-show-disabled-channels');",
    "    }",
    "  };",

    // The column picker's checkboxes, none when the page has no picker.
    "  function columnBoxes() {",
    "    return document.querySelector('.column-picker-menu')?.querySelectorAll('input[type=\"checkbox\"][data-col-field]') ?? [];",
    "  }",

    // The optional columns the picker checks.
    "  function checkedColumns() {",
    "    const cols = [];",
    "    for(const cb of columnBoxes()) {",
    "      if(cb.checked) cols.push(cb.getAttribute('data-col-field'));",
    "    }",
    "    return cols;",
    "  }",

    // The optional columns the server last accepted: the ones the served picker checks as the page loads, and then the ones each save that lands sent.
    "  let savedColumns = checkedColumns();",

    /* Toggle visibility of an optional column and persist via background POST. Each answer sets every picker checkbox to the columns the server last accepted,
     * a save that lands recording the columns it sent, and every column and the Quick Action sections they gate follow their checkboxes, so overlapping saves
     * end on the columns of the answer that lands last rather than on a refused change. A save whose request fails keeps the change, unless an earlier save's
     * answer has already set its box back: a column clicked while another column's save is still out has its box reset by that save's answer, and its own
     * failed request then leaves it reset with no toast saying so.
     */
    "  window.toggleColumn = async (checkbox) => {",
    "    const table = document.querySelector('.channel-table');",
    "    if(!table || !checkbox) return;",
    "    showColumn(table, checkbox);",
    "    const cols = checkedColumns();",
    "    const outcome = await persistDisplayPrefs({ visibleColumns: cols });",
    "    if(outcome === 'failed') return;",
    "    if(outcome === 'saved') savedColumns = cols;",
    "    for(const cb of columnBoxes()) {",
    "      cb.checked = savedColumns.includes(cb.getAttribute('data-col-field'));",
    "      showColumn(table, cb);",
    "    }",
    "  };",

    // Show or hide an optional column as its picker checkbox reads, with the Quick Action sections gated on that column's visibility.
    "  function showColumn(table, checkbox) {",
    "    const colClass = checkbox.getAttribute('data-col-class');",
    "    const hideClass = 'hide-' + colClass;",
    "    if(checkbox.checked) { table.classList.remove(hideClass); }",
    "    else { table.classList.add(hideClass); }",
    "    const colField = checkbox.getAttribute('data-col-field');",
    "    const qaMap = { channelNumber: 'quick-action-autonumber', hdhrEnabled: 'quick-action-hdhr' };",
    "    const qaId = qaMap[colField];",
    "    if(qaId) {",
    "      const qaEl = document.getElementById(qaId);",
    "      if(qaEl) qaEl.style.display = checkbox.checked ? '' : 'none';",
    "      const divider = document.getElementById('quick-action-divider');",
    "      const anyVisible = (document.getElementById('quick-action-autonumber')?.style.display !== 'none') ||",
    "        (document.getElementById('quick-action-hdhr')?.style.display !== 'none');",
    "      if(divider) divider.style.display = anyVisible ? '' : 'none';",
    "    }",
    "  }",

    // Populate channel selector datalist based on the URL field value. First populates from server-rendered data (predefined channels and cached provider
    // discovery), then asynchronously fetches from the provider discovery endpoint to pick up any channels not yet in the static data.
    "  function updateSelectorSuggestions(urlInputId, datalistId) {",
    "    const urlInput = document.getElementById(urlInputId);",
    "    const datalist = document.getElementById(datalistId);",
    "    if(!urlInput || !datalist) return;",
    "    datalist.innerHTML = '';",

    // Find or create the URL hint element. Placed after the URL input's parent form-row so it sits below the field.
    "    const hintId = urlInputId + '-url-hint';",
    "    let hintEl = document.getElementById(hintId);",
    "    if(!hintEl) {",
    "      hintEl = document.createElement('div');",
    "      hintEl.id = hintId;",
    "      hintEl.className = 'hint';",
    "      hintEl.style.marginBottom = '0';",
    "      const formRow = urlInput.closest('.form-row');",
    "      if(formRow) { formRow.parentNode.insertBefore(hintEl, formRow.nextSibling); }",
    "    }",
    "    hintEl.innerHTML = '';",
    "    hintEl.style.display = 'none';",

    "    let raw = urlInput.value;",
    "    if(raw && !raw.startsWith('http://') && !raw.startsWith('https://')) { raw = 'https://' + raw; }",
    "    const parsed = URL.parse(raw);",
    "    if(!parsed) return;",
    "    const hostname = parsed.hostname;",
    "    const alt = hostname.startsWith('www.') ? hostname.substring(4) : 'www.' + hostname;",
    // Resolve the provider hostname. Try exact match first, then www-variant, then base domain match (e.g., sling.com matches watch.sling.com).
    "    const exactMatch = (typeof channelSelectorsByDomain !== 'undefined') && channelSelectorsByDomain[hostname];",
    "    let resolvedHostname = null;",
    "    if((typeof serviceByDomain !== 'undefined') && serviceByDomain[hostname]) { resolvedHostname = hostname; }",
    "    else if((typeof serviceByDomain !== 'undefined') && serviceByDomain[alt]) { resolvedHostname = alt; }",
    "    else if(typeof serviceByDomain !== 'undefined') {",
    "      const suffix = '.' + hostname;",
    "      const domainKeys = Object.keys(serviceByDomain);",
    "      for(const domainKey of domainKeys) {",
    "        if(domainKey.endsWith(suffix)) { resolvedHostname = domainKey; break; }",
    "      }",
    "    }",
    "    const slug = resolvedHostname ? serviceByDomain[resolvedHostname] : null;",
    "    const entries = exactMatch || ((typeof channelSelectorsByDomain !== 'undefined')",
    "      ? (channelSelectorsByDomain[alt] || (resolvedHostname ? channelSelectorsByDomain[resolvedHostname] : null)) : null);",
    "    if(entries) {",
    "      for(const entry of entries) {",
    "        const opt = document.createElement('option');",
    "        opt.value = entry.value;",
    "        opt.label = entry.label;",
    "        datalist.appendChild(opt);",
    "      }",
    "    }",

    // Show a URL hint when the hostname didn't match exactly and we found a provider via fallback.
    "    if(!exactMatch && slug && (typeof serviceGuideUrl !== 'undefined') && serviceGuideUrl[slug]) {",
    "      const suggestedUrl = serviceGuideUrl[slug];",
    "      const link = document.createElement('a');",
    "      link.href = '#';",
    "      link.textContent = suggestedUrl;",
    "      link.addEventListener('click', (e) => {",
    "        e.preventDefault();",
    "        urlInput.value = suggestedUrl;",
    "        hintEl.innerHTML = '';",
    "        hintEl.style.display = 'none';",
    "        updateSelectorSuggestions(urlInputId, datalistId);",
    "      });",
    "      hintEl.appendChild(document.createTextNode('Did you mean '));",
    "      hintEl.appendChild(link);",
    "      hintEl.appendChild(document.createTextNode('?'));",
    "      hintEl.style.display = '';",
    "    }",

    "    if(!slug) return;",
    "    const snapshotUrl = urlInput.value;",
    "    (async () => {",
    "      try {",
    "        const r = await fetch('/services/' + slug + '/channels');",
    "        const channels = r.ok ? await r.json() : null;",
    "        if(!channels || (urlInput.value !== snapshotUrl)) return;",
    "        const existing = {};",
    "        const opts = datalist.querySelectorAll('option');",
    "        for(const opt of opts) { existing[opt.value] = true; }",
    "        for(const channel of channels) {",
    "          if(!existing[channel.channelSelector]) {",
    "            const o = document.createElement('option');",
    "            o.value = channel.channelSelector;",
    "            o.label = channel.name;",
    "            datalist.appendChild(o);",
    "          }",
    "        }",
    "      } catch(err) { console.warn('Channel selector suggestions failed to load.', err); }",
    "    })();",
    "  };",

    // Initialize disabled channel toggle, URL input listeners, and pending toast on page load.
    "  (() => {",

    // Show any toast queued by showToastAfterReload() before the last page reload.
    "    const pt = consumePendingToast();",
    "    if(pt) showToast(pt.message, pt.type);",
    "    if(safeStorageGet('prismcast-show-disabled-channels') === 'true') {",
    "      const table = document.querySelector('.channel-table');",
    "      const checkbox = document.getElementById('show-disabled-toggle');",
    "      if(table) table.classList.remove('hide-disabled');",
    "      if(checkbox) checkbox.checked = true;",
    "    }",

    // Draw every Quick Actions toggle's box from its count. HTML has no attribute for a partial box, so the page draws each box once it loads, by the rule every
    // other writer of a box draws by, and reads the numbers the count carries rather than its text.
    "    for(const box of document.querySelectorAll('.scope-toggle, #hdhr-bulk-toggle, .tag-bulk-toggle')) channelTable.drawBulkToggle(box);",

    "    const addUrlInput = document.getElementById('add-url');",
    "    if(addUrlInput) {",
    "      addUrlInput.addEventListener('input', () => {",
    "        updateSelectorSuggestions('add-url', 'add-selectorList');",

    // Deselect the active service pill if the user manually edits the URL. Check whether the current URL still matches the active pill's URL - if not, the
    // user has overridden the auto-fill and the pill should unhighlight. Also re-enable the profile dropdown since manual URL entry may need a custom profile.
    "        const activePill = document.querySelector('.provider-pill.active');",
    "        if(activePill && (activePill.getAttribute('data-url') !== addUrlInput.value)) {",
    "          activePill.classList.remove('active');",
    "          const profileSelect = document.getElementById('add-profile');",
    "          if(profileSelect) profileSelect.disabled = false;",
    "        }",

    // Check the entered URL against predefined channel domains. If the domain matches, show an inline hint suggesting the predefined channel. This extends the
    // form's existing URL-based intelligence (channelSelector suggestions, stationId auto-fill) with predefined channel awareness.
    "        const predefinedHint = document.getElementById('add-predefined-hint');",
    "        if(predefinedHint && (typeof predefinedByDomain !== 'undefined')) {",
    "          const parsedUrl = URL.parse(addUrlInput.value);",
    "          if(!parsedUrl) {",
    "            predefinedHint.style.display = 'none';",
    "          } else {",
    "            const urlHostname = parsedUrl.hostname;",
    "            const parts = urlHostname.split('.');",
    "            const conciseDomain = (parts.length > 2) ? parts.slice(-2).join('.') : urlHostname;",
    "            const matches = predefinedByDomain[conciseDomain];",
    "            if(matches && (matches.length > 0)) {",
    "              const names = matches.map((m) => '<strong>' + escapeHtml(m.name) + '</strong> (' + m.serviceCount + ' source' +",
    "                ((m.serviceCount === 1) ? '' : 's') + ')');",
    "              predefinedHint.innerHTML = names.join(', ') + ' available as ' + ((matches.length === 1) ? 'a predefined channel' : 'predefined channels') +",
    "                '. <a href=\"#\" data-click-action=\"" + ACTIONS.openBrowseModal + "\" data-click-prevent-default>Browse predefined channels</a>';",
    "              predefinedHint.style.display = '';",
    "            } else {",
    "              predefinedHint.style.display = 'none';",
    "            }",
    "          }",
    "        }",
    "      });",
    "      updateSelectorSuggestions('add-url', 'add-selectorList');",
    "    }",

    // Auto-fill station ID when the channelSelector matches a known entry with a stationId. Reads from the same channelSelectorsByDomain data used by the
    // datalist. The data-auto attribute tracks whether the current value was auto-filled - user edits clear it, preventing overwrites of intentional input.
    "    const addSelectorInput = document.getElementById('add-channelSelector');",
    "    const addStationInput = document.getElementById('add-stationId');",
    "    if(addSelectorInput && addStationInput) {",
    "      addStationInput.addEventListener('input', () => { addStationInput.removeAttribute('data-auto'); });",
    "      addSelectorInput.addEventListener('input', () => {",
    "        if(addStationInput.value && !addStationInput.hasAttribute('data-auto')) return;",
    "        const urlInput = document.getElementById('add-url');",
    "        if(!urlInput || !urlInput.value) return;",
    "        const parsed = URL.parse(urlInput.value);",
    "        if(!parsed) return;",
    "        const entries = (typeof channelSelectorsByDomain !== 'undefined') ? channelSelectorsByDomain[parsed.hostname] : null;",
    "        if(!entries) return;",
    "        const match = entries.find((e) => e.value === addSelectorInput.value);",
    "        if(match && match.stationId) { addStationInput.value = match.stationId; addStationInput.setAttribute('data-auto', '1'); }",
    "        else if(addStationInput.hasAttribute('data-auto')) { addStationInput.value = ''; addStationInput.removeAttribute('data-auto'); }",
    "      });",
    "    }",
    "  })();",

    /* The page's login client, one namespace as the channel table's is: a login started for a channel or for a service, a service's login alert dismissed,
     * and login mode ended from the login box's Done, with the box a started login shows and the status poll that hides it when the session ends elsewhere.
     * Every method is called as a method of window.login, so each reaches its siblings and the poll's interval through this, and the poll's callback is an
     * arrow so it keeps the namespace as its this.
     */
    "  window.login = {",

    // The status poll's interval while a started login's session runs, and null otherwise.
    "    _statusInterval: null,",

    // Start login mode for what the body names, a channel or a service, then open the browser window and show the modal over whichever tab is showing. Each
    // login start that opens the login box goes through here, a channel row's login icon and the login alert's Log in alike, so each takes the same answers and
    // opens the same modal; Service Setup's login step keeps its own path, showing its wizard's waiting step in place of the box.
    "    async _start(body, opener) {",
    "      try {",
    "        const res = await fetch('/auth/login', {",
    "          body: JSON.stringify(body),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const result = await res.json();",
    "        if(result.success) {",
    "          showToast('Browser window opened. Finish logging in.', 'info');",
    "          this._showModal(opener);",
    "          this._startStatusPolling();",
    "        } else {",
    "          showToast(extractErrorMessage(result, 'Could not start login.'), 'error');",
    "        }",
    "      } catch(err) {",
    "        console.error('Login request failed.', err);",
    "        showToast('Could not start login: ' + err.message, 'error');",
    "      }",
    "    },",

    // Start login mode for a service, from the login alert's Log in or a login panel's.
    "    startForService(service, opener) {",
    "      return this._start({ service }, opener);",
    "    },",

    // Start login mode at a source's own URL, from a login panel's Log in.
    "    startForUrl(url, opener) {",
    "      return this._start({ url }, opener);",
    "    },",

    // Dismiss a service's login alert row, from the alert's Dismiss.
    "    async dismiss(service) {",
    "      return this._dismiss({ service });",
    "    },",

    // Dismiss the login alert row of a site no provider owns, by the domain its Dismiss carries.
    "    async dismissSite(domain) {",
    "      return this._dismiss({ domain });",
    "    },",

    // Dismiss the alert row the body names, a service or a site. The alert itself updates over the status stream once the server clears the flag, so a dismissal
    // that lands shows nothing of its own and only a failure toasts.
    "    async _dismiss(body) {",
    "      try {",
    "        const res = await fetch('/auth/dismiss', {",
    "          body: JSON.stringify(body),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const result = await res.json();",
    "        if(!result.success) {",
    "          showToast('Could not dismiss the login alert: ' + extractErrorMessage(result, 'Unknown error.'), 'error');",
    "        }",
    "      } catch(err) {",
    "        console.error('Login alert dismissal request failed.', err);",
    "        showToast('Could not dismiss the login alert: ' + err.message, 'error');",
    "      }",
    "    },",

    // End login mode, from the login box's Done: closes the login tab and hides the box. A Done that lands shows no message of its own, because a login with a
    // provider to check is checked once it ends, and every open page shows that check's pop-ups over the status stream: its result, and a Checking before it
    // when the check starts; only a failure toasts.
    "    async end() {",
    "      this._stopStatusPolling();",
    "      try {",
    "        await fetch('/auth/done', { method: 'POST' });",
    "        this._hideModal();",
    "      } catch(err) {",
    "        console.error('Login end request failed.', err);",
    "        showToast('Error ending login: ' + err.message, 'error');",
    "        this._hideModal();",
    "      }",
    "    },",

    // Show the login modal on the page's modal stack, so a login started from Browse's card serves the box above Browse and its Done takes the keyboard.
    "    _showModal(opener) {",
    "      const modal = document.getElementById('login-modal');",
    "      if(modal) window.modalDialog.open(modal, opener);",
    "    },",

    // Hide the login modal.
    "    _hideModal() {",
    "      const modal = document.getElementById('login-modal');",
    "      if(modal) window.modalDialog.close(modal);",
    "    },",

    // Start polling login status to detect when tab is closed externally. Errors are logged only on the first failure of each run of consecutive failures - a
    // dead endpoint would otherwise spam the console at 1Hz. Both a successful poll and a new _startStatusPolling() call reset the flag, so the next failure
    // after either is logged again.
    //
    // A session the poll finds ended, by a closed tab or the timeout, hides the box with no message, as Done does, since that end is answered by the same check
    // of the login a Done's is.
    "    _startStatusPolling() {",
    "      this._stopStatusPolling();",
    "      let errorLogged = false;",
    "      this._statusInterval = setInterval(async () => {",
    "        try {",
    "          const res = await fetch('/auth/status');",
    "          const status = await res.json();",
    "          errorLogged = false;",
    "          if(!status.active) {",
    "            this._stopStatusPolling();",
    "            this._hideModal();",
    "          }",
    "        } catch(err) {",
    "          if(!errorLogged) { console.warn('Login status poll failed; suppressing further logs until next success.', err); errorLogged = true; }",
    "        }",
    "      }, 1000);",
    "    },",

    // Stop polling login status.
    "    _stopStatusPolling() {",
    "      if(this._statusInterval) {",
    "        clearInterval(this._statusInterval);",
    "        this._statusInterval = null;",
    "      }",
    "    }",
    "  };",

    // Attach validation and modified indicator handlers to form inputs.
    "  const form = document.getElementById('settings-form');",
    "  if(form) {",
    "    const inputs = form.querySelectorAll('input, select');",
    "    for(const input of inputs) {",
    "      const eventType = input.type === 'checkbox' ? 'change' : 'input';",
    "      input.addEventListener(eventType, function() {",
    "        validateInput(this);",
    "        updateModifiedIndicator(this);",
    "      });",
    "    }",

    // Wire up all checkboxes that have dependent fields. The updateDependentFields function is defined at the top level alongside the other helpers.
    "    const checkboxes = form.querySelectorAll('input[type=\"checkbox\"]');",
    "    for(const cb of checkboxes) {",
    "      cb.addEventListener('change', () => { updateDependentFields(cb.id); });",
    "    }",

    // Attach preset change handler to auto-fill bitrate and frame rate.
    "    const presetSelect = document.getElementById('streaming-qualityPreset');",
    "    if(presetSelect) {",
    "      presetSelect.addEventListener('change', function() { onPresetChange(this.value); });",
    "    }",
    "  }",

    // Checkbox list: collect checked values into the hidden input and update the modified indicator. Called through the data-change-action dispatcher for each
    // checkbox within a checkbox-list-grid. The hidden input holds the JSON-encoded array and participates in the standard form submission.
    "  window.updateCheckboxList = (checkbox) => {",
    "    const group = checkbox.closest('.form-group');",
    "    if(!group) return;",
    "    const hidden = group.querySelector('[data-checkbox-list]');",
    "    if(!hidden) return;",
    "    const grid = group.querySelector('.checkbox-list-grid');",
    "    if(!grid) return;",
    "    const cbs = grid.querySelectorAll('input[type=\"checkbox\"]');",
    "    const values = [];",
    "    for(const cb of cbs) {",
    "      if(cb.checked) values.push(cb.value);",
    "    }",
    "    hidden.value = JSON.stringify(values);",
    "    updateModifiedIndicator(hidden);",
    "  };",

    /* Action registrations. Each binds an ACTIONS name to a window-exposed handler defined above; the project-wide dispatcher in shared.ts looks up the handler
     * by name when a click / change / keydown / submit event lands on a matching [data-<event>-action] element. The event mechanics a trigger always needs
     * (default prevention and dropdown close) live declaratively on the trigger element via the event-type-scoped data-<event>-prevent-default and
     * data-<event>-close-dropdown attributes that the dispatcher processes before the handler runs. A mechanic that depends on the event stays in its handler...the
     * service picker closes the dropdown only once a service is chosen. The form submit functions also call preventDefault themselves, repeating what their
     * forms' data-submit-prevent-default already does.
     */
    "  window.registerAction('" + ACTIONS.addCustomSource + "', (target) => addCustomSource(target));",
    "  window.registerAction('" + ACTIONS.autoNumberChannels + "', () => autoNumberChannels());",

    // A Quick Actions toggle answers its box's change, which a press on the box, on its row and Space each give with the box already flipped, so runBulkToggle runs
    // its action toward the state the box shows, one request at a time. Once the request settles, whatever the outcome, the box is drawn from its count, which
    // stands as the last applied patch left it: a success that changed a channel carries a patch, and a success with nothing to change, a refusal, a failed request
    // and a declined question carry none.
    "  window.registerAction('" + ACTIONS.bulkToggleHdhr + "', (target) => runBulkToggle(target, (on) => bulkToggleHdhr(on)));",
    "  window.registerAction('" + ACTIONS.bulkTogglePredefined + "', (target) => runBulkToggle(target, (on) => bulkTogglePredefined(on, target.dataset.scope)));",
    "  window.registerAction('" + ACTIONS.bulkToggleTag + "', (target) => runBulkToggle(target, (on) => bulkToggleTag(target.dataset.tag, on)));",
    "  window.registerAction('" + ACTIONS.cancelPendingRestart + "', () => cancelPendingRestart());",
    "  window.registerAction('" + ACTIONS.checkForUpdates + "', () => checkForUpdates());",
    "  window.registerAction('" + ACTIONS.closeChangelogModal + "', () => closeChangelogModal());",
    "  window.registerAction('" + ACTIONS.closeChannelEditor + "', () => closeChannelEditor());",

    // The discard question's Keep Editing, its X and its Escape close it alone. Its Discard closes the editor, whose close closes the question with it.
    "  window.registerAction('" + ACTIONS.discardChannelEdits + "', () => hideEditForm(channelTable.editorKey()));",
    "  window.registerAction('" + ACTIONS.keepEditingChannel + "', () => window.modalDialog.close(document.getElementById('channel-discard')));",

    // Escape closes the add form as its Cancel does. A keydown a control inside the form has already handled, or one an input method is still composing, is left to
    // that control, so a control that takes its own Escape keeps it.
    "  window.registerAction('" + ACTIONS.closeChannelFormOnEscape + "', (target, event) => {",
    "    if((event.key !== 'Escape') || event.isComposing || event.defaultPrevented) return;",
    "    hideAddChannelForm();",
    "  });",
    "  window.registerAction('" + ACTIONS.copyStreamUrl + "', (target) => copyStreamUrl(target.dataset.protocol, target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.deleteChannel + "', (target) => deleteChannel(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.dismissServiceLogin + "', (target) => (target.dataset.service ? login.dismiss(target.dataset.service) : " +
      "login.dismissSite(target.dataset.domain)));",
    "  window.registerAction('" + ACTIONS.endLogin + "', () => login.end());",
    "  window.registerAction('" + ACTIONS.exportChannels + "', () => exportChannels());",
    "  window.registerAction('" + ACTIONS.exportConfig + "', () => exportConfig());",
    "  window.registerAction('" + ACTIONS.forceRestart + "', () => forceRestart());",
    "  window.registerAction('" + ACTIONS.hideAddChannelForm + "', () => hideAddChannelForm());",
    "  window.registerAction('" + ACTIONS.hideEditForm + "', (target) => hideEditForm(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.importChannels + "', (target) => importChannels(target));",
    "  window.registerAction('" + ACTIONS.importConfig + "', (target) => importConfig(target));",
    "  window.registerAction('" + ACTIONS.importM3u + "', (target) => importM3U(target));",
    "  window.registerAction('" + ACTIONS.keepCurrentSetup + "', () => { void keepCurrentSetup(); });",
    "  window.registerAction('" + ACTIONS.moveEditorTab + "', (target, event) => moveEditorTab(target, event));",
    "  window.registerAction('" + ACTIONS.openChangelogModal + "', () => openChangelogModal());",

    // A row's Sources cell and the health panel's Open Sources open the channel's editor on its Sources tab.
    "  window.registerAction('" + ACTIONS.openChannelSources + "', (target) => showEditForm(target.dataset.channelKey, 'sources'));",
    "  window.registerAction('" + ACTIONS.removeSourceRow + "', (target) => removeSourceRow(target));",
    "  window.registerAction('" + ACTIONS.resetAllToDefaults + "', () => resetAllToDefaults());",
    "  window.registerAction('" + ACTIONS.resetChannelField + "', (target) => resetChannelField(target.dataset.fieldId));",
    "  window.registerAction('" + ACTIONS.resetSetting + "', (target) => resetSetting(target.dataset.settingPath));",
    "  window.registerAction('" + ACTIONS.resetSourceOrders + "', () => resetSourceOrders());",
    "  window.registerAction('" + ACTIONS.resetSourceRows + "', (target) => resetSourceRows(target));",
    "  window.registerAction('" + ACTIONS.resetTabToDefaults + "', (target) => resetTabToDefaults(target.dataset.tab));",
    "  window.registerAction('" + ACTIONS.revertChannel + "', (target) => revertChannel(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.saveAutomaticLogin + "', (target) => loginSave.save(target.closest('.service-row').getAttribute('data-tag'), target.checked));",
    "  window.registerAction('" + ACTIONS.saveAutomaticRanking + "', (target) => rankingSave.save('enabled', target.checked));",
    "  window.registerAction('" + ACTIONS.saveServiceAnchor + "', (target) => anchorSave.save(target.closest('.service-row').getAttribute('data-tag'), target.checked));",
    "  window.registerAction('" + ACTIONS.saveServiceOrder + "', () => {",
    "    sendSettlingOrder();",
    "    saveServiceOrder(servicesList.order(), ['first']);",
    "  });",
    "  window.registerAction('" + ACTIONS.saveServicesPrompt + "', () => saveServicesPrompt());",
    "  window.registerAction('" + ACTIONS.selectServicePill + "', (target) => selectServicePill(target));",
    "  window.registerAction('" + ACTIONS.showAddChannelForm + "', (target, event) => showAddChannelForm(event));",
    "  window.registerAction('" + ACTIONS.showEditForm + "', (target) => showEditForm(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.startInlineEdit + "', (target) => startInlineEdit(target));",
    "  window.registerAction('" + ACTIONS.startServiceLogin + "', (target) => login.startForService(target.dataset.service, dropdowns.openerOf(target)));",
    "  window.registerAction('" + ACTIONS.startSourceLogin + "', (target) => login.startForUrl(target.dataset.url, dropdowns.openerOf(target)));",
    "  window.registerAction('" + ACTIONS.startUpgrade + "', () => startUpgrade());",
    "  window.registerAction('" + ACTIONS.submitChannelFormAdd + "', (target, event) => submitChannelForm(event, 'add'));",
    "  window.registerAction('" + ACTIONS.submitChannelFormEdit + "', (target, event) => submitChannelForm(event, 'edit'));",
    "  window.registerAction('" + ACTIONS.submitSettingsForm + "', (target, event) => submitSettingsForm(event));",
    "  window.registerAction('" + ACTIONS.switchEditorTab + "', (target) => switchEditorTab(target));",
    "  window.registerAction('" + ACTIONS.toggleAdvancedFields + "', (target) => {",
    "    setAdvancedFields(target, !document.getElementById(target.dataset.advancedId)?.classList.contains('show'));",
    "  });",
    "  window.registerAction('" + ACTIONS.toggleChannelHealthPanel + "', (target) => toggleChannelHealthPanel(target));",
    "  window.registerAction('" + ACTIONS.toggleChannelLoginPanel + "', (target) => toggleChannelLoginPanel(target));",
    "  window.registerAction('" + ACTIONS.toggleColumn + "', (target) => toggleColumn(target));",
    "  window.registerAction('" + ACTIONS.toggleCopyMenu + "', (target, event) => toggleDropdown(target, { event, " +
    "opener: () => channelTable.rowControl(target.dataset.channelKey, '.btn-icon-copy') }));",
    "  window.registerAction('" + ACTIONS.toggleDisabledVisibility + "', () => toggleDisabledVisibility());",
    "  window.registerAction('" + ACTIONS.toggleHdhr + "', (target) => toggleHdhr(target));",
    "  window.registerAction('" + ACTIONS.toggleInlineTagDropdown + "', (target, event) => toggleInlineTagDropdown(target, event));",
    "  window.registerAction('" + ACTIONS.togglePredefinedChannel + "', (target) => " +
    "togglePredefinedChannel(target.dataset.channelKey, target.dataset.enabled === 'true'));",
    "  window.registerAction('" + ACTIONS.toggleProfileReference + "', (target) => toggleProfileReference(target));",
    "  window.registerAction('" + ACTIONS.toggleSection + "', (target) => toggleSection(target.dataset.sectionId));",
    "  window.registerAction('" + ACTIONS.toggleServiceLoginNote + "', (target) => {",
    "    const login = target.closest('.service-login');",
    "    setDisclosure(login, 'service-login-expanded', target, !login.classList.contains('service-login-expanded'));",
    "  });",
    "  window.registerAction('" + ACTIONS.toggleSource + "', (target) => refreshSourcesView(target.closest('form')));",
    "  window.registerAction('" + ACTIONS.toggleSourceSettings + "', (target) => {",
    "    const row = target.closest('.source-row');",
    "    setSourceSettings(row, !row.classList.contains('source-row-expanded'));",
    "  });",
    "  window.registerAction('" + ACTIONS.triggerChannelsImport + "', () => document.getElementById('import-channels-file').click());",
    "  window.registerAction('" + ACTIONS.triggerM3uImport + "', () => document.getElementById('import-m3u-file').click());",
    "  window.registerAction('" + ACTIONS.triggerSettingsImport + "', () => document.getElementById('import-settings-file').click());",
    "  window.registerAction('" + ACTIONS.updateCheckboxList + "', (target) => updateCheckboxList(target));",
    "  window.registerAction('" + ACTIONS.updateTagsHidden + "', (target) => updateTagsHidden(target.closest('.form-row')));",

    // The prompt opens with every action it offers registered, and never over a first visit's setup wizard, which goes first and whose first step's save closes the
    // prompt.
    "  if(servicesPrompt && (document.getElementById('setup-modal')?.getAttribute('data-setup-completed') !== 'false')) window.modalDialog.open(servicesPrompt);",

    "})();",
    "</script>"
  ].join("\n");
}
