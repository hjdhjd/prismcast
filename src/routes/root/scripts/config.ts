/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * config.ts: Client-side JavaScript generator for the PrismCast configuration subtab.
 */
import { PENDING_PATH_ATTRIBUTE, RESTART_SETTINGS_SENTENCE, SAVE_SETTINGS_LABEL } from "../../config/vocabulary.ts";
import { ACTIONS } from "../../clientActions.ts";
import { ICON_FILTER } from "../../icons.ts";
import { VIDEO_QUALITY_PRESETS } from "../../../config/presets.ts";
import { generateServiceFilterLabelDeclaration } from "./serviceFilterLabel.ts";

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
    "    const isExpanded = content.classList.contains('expanded');",
    "    if(isExpanded) {",
    "      content.classList.remove('expanded');",
    "      header.classList.remove('expanded');",
    "    } else {",
    "      content.classList.add('expanded');",
    "      header.classList.add('expanded');",
    "    }",
    "    const expanded = readAdvancedSectionState();",
    "    expanded[sectionId] = !isExpanded;",
    "    safeStorageSet('prismcast-advanced-sections', JSON.stringify(expanded));",
    "  };",

    // Initialize section expansion state from localStorage on page load.
    "  function initSections() {",
    "    for(const [ sectionId, isExpanded ] of Object.entries(readAdvancedSectionState())) {",
    "      if(!isExpanded) continue;",
    "      const section = document.querySelector('.advanced-section[data-section=\"' + sectionId + '\"]');",
    "      if(!section) continue;",
    "      const header = section.querySelector('.section-header');",
    "      const content = section.querySelector('.section-content');",
    "      if(header && content) {",
    "        header.classList.add('expanded');",
    "        content.classList.add('expanded');",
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

    // Subtab switching via the shared factory. The onSwitch callback handles the config-specific behavior of hiding settings buttons on the backup subtab.
    "  const switchSubtab = createSubtabSwitcher({",
    "    btnSelector: '.subtab-btn',",
    "    dataAttr: 'data-subtab',",
    "    hashFn: (s) => '#config/' + s,",
    "    onSwitch: (subtab) => {",
    "      const settingsButtons = document.getElementById('settings-buttons');",
    "      if(settingsButtons) settingsButtons.style.display = (subtab === 'backup') ? 'none' : 'flex';",
    "    },",
    "    panelPrefix: 'subtab-',",
    "    panelSelector: '.subtab-panel',",
    "    storageKey: 'prismcast-config-subtab'",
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

    /* Open a channel's edit form, or load an open untouched form again on its row's new render. The server builds the form, so the open fetches it, and the
     * display row stays on screen until the form lands. The open first lets its row's saves land, starting the inline tag dropdown's when the dropdown is open on
     * the row, so the form is the render those saves produce rather than one their patch would land on, which the open form would hold and a save from it
     * would write back. The display row the fetch was made against is kept, and when the answer lands the open checks the row again, in order: a row gone drops
     * the answer; a save of the row started meanwhile loads again once it lands, ahead of the next check because that save's own render closes the cell editor
     * it was started from; a cell editor open on the row or an open form the user has since changed drops the answer, marking that form as one that missed an
     * update; and an open tag dropdown or a display row an update rebuilt meanwhile loads again on the newer render. A save can start during the wait only on a
     * first open, because an open form hides its display row's cells and tag dropdown, so the save check never loads again over a form the user changed. Placing
     * the form records its values, the baseline that tells an untouched editor from one holding the user's changes, and restores the view the open form had, its
     * advanced section and then its focus, read as the new form replaces it, so a toggle or a focus move during the wait is kept. A first open has no view to
     * restore, so it gives the focus to the form's first field, where the keyboard and the form's Escape reach it at once. A failed answer shows the reason. A
     * failed first open leaves the row as it was. A failed reload closes an untouched editor, because its form is older than the channel it edits, and leaves a
     * form the user changed during the wait open with the typing, marked as a reload that lands marks it, the update's display row hidden behind it until the
     * editor closes.
     */
    "  window.showEditForm = async (key) => {",
    "    const joined = editFormLoads.get(key);",
    "    if(joined) return joined.done;",
    "    const load = {};",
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
    "        answer = (res.ok && d.success && d.editRow) ? { editRow: d.editRow } : { error: extractErrorMessage(d, 'Failed to load the channel editor.') };",
    "      } catch(err) {",
    "        console.error('Channel edit form request failed.', err);",
    "        answer = { error: 'Failed to load the channel editor: ' + err.message };",
    "      }",
    "      if(editFormLoads.get(key) !== load) return;",
    "      const current = document.getElementById('display-row-' + key);",
    "      if(!current) return;",
    "      if(answer.error) {",
    "        showToast(answer.error, 'error');",
    "        if(channelTable.editorState(key) === 'changed') markMissedUpdate(key);",
    "        else if(document.getElementById('edit-row-' + key)) hideEditForm(key);",
    "        return;",
    "      }",
    "      if(rowSaves.has(key)) continue;",
    "      if(channelTable.editorState(key) === 'changed') { markMissedUpdate(key); return; }",
    "      if((activeTagDropdown?.key === key) || (current !== displayRow)) continue;",
    "      const view = readEditFormView(key);",
    "      const opening = !document.getElementById('edit-row-' + key);",
    "      channelTable.placeEditRow(key, answer.editRow);",
    "      current.style.display = 'none';",
    "      channelTable.recordEditForm(key);",
    "      updateSelectorSuggestions('edit-url-' + key, 'edit-' + key + '-selectorList');",
    "      const urlInput = document.getElementById('edit-url-' + key);",
    "      urlInput?.addEventListener('input', () => { updateSelectorSuggestions('edit-url-' + key, 'edit-' + key + '-selectorList'); });",
    "      if(view.advancedOpen) setAdvancedFields(document.querySelector('#edit-row-' + key + ' .advanced-toggle'), true);",
    "      if(view.focusedId) document.getElementById(view.focusedId)?.focus();",
    "      if(opening) document.getElementById('edit-channel-form-' + key)?.querySelector('input:not([type=hidden]), select, textarea')?.focus();",
    "      return;",
    "    }",
    "  }",

    /* Mark an open edit form as one that missed an update: its reload was dropped or failed while it held the user's changes, so it stays the render from before
     * the update. A save reads the mark and loads the form again when the user has since undone those changes. The mark lives on the edit row element, so a
     * reload that places a new form, a close and a removal each take it with the element, and only a form a reload left in place carries it.
     */
    "  function markMissedUpdate(key) {",
    "    const editRow = document.getElementById('edit-row-' + key);",
    "    if(editRow) editRow._missedUpdate = true;",
    "  }",

    /* Close a channel's edit form: the display row shows again, the form leaves the table, and the update the row held while the editor was open applies. A load
     * in flight for the row is dropped, so its answer places no form, and marked closed first, so a save waiting on it sends nothing, even once a new Edit has
     * opened the form again under a load of its own. A form that held the focus gives it to its row's Edit button, found once the held update has applied,
     * because that update rebuilds the display row.
     */
    "  window.hideEditForm = (key) => {",
    "    const displayRow = document.getElementById('display-row-' + key);",
    "    const focused = !!document.getElementById('edit-row-' + key)?.contains(document.activeElement);",
    "    if(displayRow) displayRow.style.display = '';",
    "    channelTable.removeEditRow(key);",
    "    const load = editFormLoads.get(key);",
    "    if(load) load.closed = true;",
    "    editFormLoads.delete(key);",
    "    channelTable.releaseRow(key);",
    "    if(focused) document.getElementById('display-row-' + key)?.querySelector('[data-click-action=\"" + ACTIONS.showEditForm + "\"]')?.focus();",
    "  };",

    // Read the part of a channel's open edit form that its values do not carry: whether its Show Advanced Options section is open, and the id of the control
    // inside it holding the focus, '' when the focus sits elsewhere or on a control with no id. showEditForm reads it as a reloaded form replaces the open one,
    // and restores it on the new render.
    "  window.readEditFormView = (key) => {",
    "    const editRow = document.getElementById('edit-row-' + key);",
    "    const focused = document.activeElement;",
    "    return { advancedOpen: !!editRow?.querySelector('.advanced-fields.show'), focusedId: editRow?.contains(focused) ? focused.id : '' };",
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

    // Hide the add form as its Cancel and its Escape do, leaving what it holds for its next open. A form that held the focus gives it to the Manage Channels
    // button, whose menu opens the form, as an edit form gives it to its row's Edit button.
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

    // Open or close a channel form's advanced fields section, its toggle's label following. The toggle's click flips the section through this, a service pill
    // opens the add form's through this, and showEditForm opens an edit form's again when an untouched editor reopens on a new render with the section open.
    "  function setAdvancedFields(toggle, open) {",
    "    document.getElementById(toggle.dataset.advancedId)?.classList.toggle('show', open);",
    "    toggle.textContent = open ? 'Hide Advanced Options' : 'Show Advanced Options';",
    "  }",

    // Profile reference toggle.
    "  window.toggleProfileReference = () => {",
    "    const ref = document.getElementById('profile-reference');",
    "    if(ref) {",
    "      ref.style.display = ref.style.display === 'none' ? 'block' : 'none';",
    "    }",
    "  };",

    // Inline cell editing for channel number and station ID. Clicking an editable cell replaces its content with an input, a number input for the channel number
    // and a text input for the station ID. Enter or blur PATCHes the channel record at /config/channels/:key with a typed partial update. Escape cancels and
    // restores the original value. The cell's data attributes carry the field name, channel key, and current value so one handler serves the channel number and
    // station ID cells alike. Every way the input closes - Escape, an unchanged value, a failed save and a saved one after its patch applies - goes through
    // closeCell, which restores the cell and releases the update its row held while the input was open, so a saved value lands in the release's one rebuild.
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
    "      td.innerHTML = original;",
    "      channelTable.releaseRow(key);",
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
    "      else if(e.key === 'Escape') { closeCell(); }",
    "    });",
    "    input.addEventListener('blur', () => { if(!saving) save(); });",
    "  };",

    /* Toggle HDHR lineup inclusion for a channel via inline checkbox. Uses the inline-edit endpoint with hdhrEnabled field. A save that lands renders the row
     * again from the server's answer. A save the server refuses, or one whose request fails, shows why and sets the box, while it is still the row's, to the
     * state the row was last rendered with, the one the server last accepted, so overlapping saves end in step with the server. A box a newer render has taken
     * out of the page is left alone, because that render already shows the server's state.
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
     * user's changes saves them as they stand. An edit closes its editor before the save's patch applies, so the patch finds the row with no editor open and
     * applies at once, rather than loading the form of an editor the save is closing again.
     */
    "  window.submitChannelForm = async (event, action) => {",
    "    event.preventDefault();",
    "    let form = event.target;",
    "    if(action !== 'add') {",
    "      const key = new FormData(form).get('key');",
    "      if(document.getElementById('edit-row-' + key)?._missedUpdate && (channelTable.editorState(key) === 'untouched')) void showEditForm(key);",
    "      const load = editFormLoads.get(key);",
    "      if(load) {",
    "        await Promise.allSettled([load.done]);",
    "        if(load.closed) return false;",
    "        form = document.getElementById('edit-channel-form-' + key);",
    "        if(!form) return false;",
    "      }",
    "    }",
    "    const formData = new FormData(form);",
    "    const data = {};",
    "    for(const pair of formData.entries()) { data[pair[0]] = pair[1]; }",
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
    "        if(action !== 'add') hideEditForm(d.key);",
    "        if(d.patch) { channelTable.applyPatch(d.patch); }",
    "        if(action === 'add') {",
    "          hideAddForm();",
    "          if(d.serviceWarning) { showServiceFilterWarning(d.serviceWarning); }",
    "        }",
    "      } else {",
    "        showToast(extractErrorMessage(d, 'Failed to save channel.'), 'error');",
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

    // Toggle a single predefined channel's enabled/disabled state.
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

    // Update service selection for a multi-service channel.
    "  window.updateServiceSelection = async (selectElement) => {",
    "    const channelKey = selectElement.getAttribute('data-channel');",
    "    const serviceKey = selectElement.value;",
    "    try {",
    "      const res = await fetch('/config/channels/' + encodeURIComponent(channelKey) + '/service', {",
    "        body: JSON.stringify({ service: serviceKey }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'PUT'",
    "      });",
    "      const result = await res.json();",
    "      if(result.success) {",
    "        showToast('Service updated. New streams will use the selected service.', 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to update service.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Service selection update failed.', err);",
    "      showToast('Failed to update service: ' + err.message, 'error');",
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
    // means the server's set - channels that are enabled and available under the service filter - because these requests send no row list. The client-side tag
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

    // Bulk toggle HDHR lineup inclusion for all visible channels. The tri-state checkbox calls this on click: from checked (all enabled) it disables all; from
    // unchecked or indeterminate it enables all.
    "  window.bulkToggleHdhr = async () => {",
    "    const toggle = document.getElementById('hdhr-bulk-toggle');",
    "    if(!toggle) return;",
    "    const enable = !toggle.checked;",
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
    // Quick Actions calls this on click - from checked (all have tag) it removes; from unchecked or indeterminate it adds. Uses applyTagResponse (defined in
    // channels.ts, exposed on window) to update the tag manager modal, filter dropdown, and channel table in one call.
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

    // Inline tag edit portal - a single shared dropdown element repositioned per cell. Checkbox state is populated from the cell's data-tags attribute
    // before toggleDropdown is invoked (see window.toggleInlineTagDropdown below), and the before-close hook saves pending changes whenever the
    // dropdown closes (click-outside, scroll, resize, or next toggle).
    "  let activeTagDropdown = null;",
    "  let tagPortal = null;",

    "  function getTagPortal() {",
    "    if(!tagPortal) { tagPortal = document.getElementById('inline-tag-portal'); }",
    "    return tagPortal;",
    "  }",

    // We save the inline tag dropdown's edits in this before-close hook. Every checkbox toggle is batched into a single PATCH when the dropdown closes,
    // and comparing the sorted tag list against the sorted list captured at open skips the request when the toggles net out to no change. The request is
    // tracked as its row's save in flight, so an Edit on the row opens on the rows its patch renders.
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

    // Register the batch-save hook so all close paths (click-outside, scroll, resize, next toggle) trigger save.
    "  dropdowns.addHook(saveTagDropdownIfChanged);",

    "  window.toggleInlineTagDropdown = (td) => {",
    "    const portal = getTagPortal();",
    "    if(!portal) return;",
    "    const isOpen = activeTagDropdown && (activeTagDropdown.td === td);",
    "    dropdowns.close();",
    "    if(isOpen) return;",
    // Populate checkbox state from the cell's data-tags attribute, then toggle the dropdown with the shared portal positioning.
    "    const currentTags = (td.getAttribute('data-tags') || '').split(',').filter((t) => t.length > 0);",
    "    const tagSet = {};",
    "    for(const currentTag of currentTags) tagSet[currentTag] = true;",
    "    const checkboxes = portal.querySelectorAll('.inline-tag-checkbox');",
    "    for(const checkbox of checkboxes) {",
    "      checkbox.checked = !!tagSet[checkbox.getAttribute('data-tag')];",
    "    }",
    "    toggleDropdown(td, { menu: portal });",
    "    activeTagDropdown = { key: td.getAttribute('data-key'), original: currentTags.toSorted().join(','), td };",
    "  };",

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
    "        hideEditForm(key);",
    "        if(d.patch) { channelTable.applyPatch(d.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(d, 'Failed to revert channel.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Channel revert request failed.', err);",
    "      showToast('Failed to revert channel: ' + err.message, 'error');",
    "    }",
    "  };",

    /* The service filter the server last accepted: the one the served menu describes as the page loads, and then the one each save that lands sent. As the page
     * loads, the chips name the services of any filter that names one, and the boxes are read only when no chip shows, to tell the empty filter from the channel
     * websites alone. A filter naming every service checks every box, as the empty filter does, so the boxes alone would record it as the empty filter. This
     * seed is the page's one read of the chips and its one read of the accepted filter from the boxes: after it, every read of the accepted filter goes through
     * this record, here or through window.readSavedServiceFilter, the page-load pass and channelTable.refilter among them, and the boxes are read only to compose
     * the filter a click saves.
     */
    "  const servedChipTags = Array.from(document.querySelectorAll('#provider-chips .provider-chip[data-tag]'), (chip) => chip.getAttribute('data-tag'));",
    "  let savedServiceFilter = (servedChipTags.length > 0) ? servedChipTags : channelTable.getEnabledFilterTags();",

    // The services the filter last accepted names, the channel websites aside, which are the services its chips show. The answer is a new array, so a caller
    // can extend it into the filter it saves without changing the record.
    "  function savedFilterServices() {",
    "    return savedServiceFilter.filter((tag) => tag !== 'direct');",
    "  }",

    /* Show a service filter the server has saved, record it as the filter last accepted, and apply the patch its save answered with. Every box in the menu is
     * set to the filter first, so a save made from outside the menu checks the boxes of the services it names, and then the chips, the rows, the bulk select and
     * the button follow. The patch applies last, once the record holds the filter, so a refilter it runs reads the saved filter rather than the one before it.
     * This is the one function a landed filter save goes through: the menu's own save calls it once its save lands, and so does the Setup Wizard's service step,
     * which saves the filter itself.
     */
    "  window.applySavedServiceFilter = (enabledTags, patch) => {",
    "    savedServiceFilter = enabledTags;",
    "    channelTable.setEnabledFilterTags(enabledTags);",
    "    updateServiceChips(enabledTags);",
    "    channelTable.filter(enabledTags);",
    "    updateBulkAssignOptions(enabledTags);",
    "    updateServiceFilterButton(enabledTags);",
    "    if(patch) { channelTable.applyPatch(patch); }",
    "  };",

    // Read the service filter last accepted. Exposed on window so the channels script reads the same filter: the Setup Wizard checks the services it names as it
    // opens, and Browse Channels offers them. The answer is a copy, so a caller's change to it never reaches the record.
    "  window.readSavedServiceFilter = () => [ ...savedServiceFilter ];",

    /* Save the service filter. A save that lands shows the filter it saved, so a save made from outside the menu, the filter warning's Enable action among them,
     * checks its service's box. A save the server refuses, or one whose request fails, shows why and sets every box back to the filter last accepted, the one the
     * chips and the button still show, so the next save starts from that filter rather than carrying the change that failed.
     */
    "  async function saveServiceFilter(enabledTags) {",
    "    try {",
    "      const r = await fetch('/config/service-filter', {",
    "        body: JSON.stringify({ enabledServices: enabledTags }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await r.json();",
    "      if(result.success) {",
    "        applySavedServiceFilter(enabledTags, result.patch);",
    "        showToast('Service filter updated.' + PLAYLIST_HINT, 'success');",
    "        if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "        return;",
    "      }",
    "      showToast(extractErrorMessage(result, 'Failed to update the service filter.'), 'error');",
    "    } catch(err) {",
    "      console.error('Service filter update failed.', err);",
    "      showToast('Failed to update the service filter: ' + err.message, 'error');",
    "    }",
    "    channelTable.setEnabledFilterTags(savedServiceFilter);",
    "  };",

    // Show a toast warning when a newly added channel's service isn't in the active filter. Offers a one-click action to enable the service tag. Exposed on
    // window so Browse Channels, which the channels script runs, warns through the same toast as the add form.
    "  window.showServiceFilterWarning = (warning) => {",
    "    showToast(warning.serviceLabel + ' is not in your active service filter. Channels won\\'t appear in the playlist until enabled.', 'warning', 10000,",
    "      { label: 'Enable ' + warning.serviceLabel, onclick: () => { enableServiceInFilter(warning.serviceTag); } });",
    "  };",

    // Enable a service tag in the filter by adding it to the services the filter last accepted names and saving. Called by the service filter warning toast
    // action button.
    "  async function enableServiceInFilter(tag) {",
    "    const enabledTags = savedFilterServices();",
    "    if(!enabledTags.includes(tag)) { enabledTags.push(tag); }",
    "    await saveServiceFilter(enabledTags);",
    "  }",

    // Service filter: toggle a service tag on/off. The checkbox change has already been applied to the DOM, so getEnabledFilterTags() reads the new state directly.
    "  window.toggleServiceTag = (checkbox) => {",
    "    saveServiceFilter(channelTable.getEnabledFilterTags());",
    "  };",

    // Remove a service chip (uncheck the tag and update). Orphaned tags (no checkbox in the dropdown) are removed by rebuilding the list from the services the
    // filter last accepted names.
    "  window.removeServiceChip = (tag) => {",
    "    const menu = document.querySelector('.provider-dropdown-menu');",
    "    if(!menu) return;",
    "    const cb = menu.querySelector('input[data-tag=\"' + tag + '\"]');",
    "    if(cb) { cb.checked = false; toggleServiceTag(cb); return; }",

    // No checkbox exists for this tag - it is an orphaned entry with no corresponding service. Build the enabled list from the services the filter last accepted
    // names, less this one, and POST directly. While a filter is active each service it names that has a box has that box checked, so with no service left every
    // service box is unchecked, the state the dropdown saves as ['direct'], the channel websites alone, rather than the empty filter, which enables every service.
    "    const enabledTags = savedFilterServices().filter((service) => service !== tag);",
    "    saveServiceFilter((enabledTags.length > 0) ? enabledTags : ['direct']);",
    "  };",

    // Update the service filter button text, led by the server's own filter icon and named by the label function the server's toolbar calls, installed here
    // from its source text so the page's label and the server's never read apart.
    "  const filterIcon = " + JSON.stringify(ICON_FILTER) + ";",
    generateServiceFilterLabelDeclaration(),
    "  function updateServiceFilterButton(enabledTags) {",
    "    const btn = document.getElementById('provider-filter-btn');",
    "    if(!btn) return;",
    "    btn.innerHTML = filterIcon + ' ' + serviceFilterLabel(enabledTags) + ' &#9662;';",
    "  };",

    // Rebuild the service chips from the enabled tags.
    "  function updateServiceChips(enabledTags) {",
    "    const container = document.getElementById('provider-chips');",
    "    if(!container) return;",
    "    container.innerHTML = '';",
    "    if(enabledTags.length === 0) return;",
    "    const menu = document.querySelector('.provider-dropdown-menu');",
    "    for(const tag of enabledTags) {",
    "      if(tag === 'direct') continue;",
    "      let label = tag;",
    "      let chipDomain = '';",
    "      let chipIconUrl = '';",
    "      if(menu) {",
    "        const cb = menu.querySelector('input[data-tag=\"' + tag + '\"]');",
    "        if(cb && cb.parentElement) {",
    "          label = cb.parentElement.textContent.trim();",
    "          const pd = cb.parentElement.querySelector('.provider-display');",
    "          if(pd) {",
    "            chipDomain = pd.getAttribute('data-domain') || '';",
    "            chipIconUrl = pd.getAttribute('data-icon-url') || '';",
    "          }",
    "        }",
    "      }",
    "      const chip = document.createElement('span');",
    "      chip.className = 'provider-chip';",
    "      chip.setAttribute('data-tag', tag);",
    "      const domainAttr = chipDomain ? ' data-domain=\"' + escapeHtml(chipDomain) + '\"' : '';",
    "      const iconAttr = chipIconUrl ? ' data-icon-url=\"' + escapeHtml(chipIconUrl) + '\"' : '';",
    "      const safeLabel = escapeHtml(label);",
    "      chip.innerHTML = '<span class=\"provider-display\"' + domainAttr + iconAttr + ' data-sm>' + safeLabel + '</span>' +",
    "        '<button type=\"button\" class=\"chip-close\" aria-label=\"Remove ' + safeLabel +",
    "        '\" data-click-action=\"" + ACTIONS.removeServiceChip + "\" data-tag-name=\"' + escapeHtml(tag) + '\">\\u00d7</button>';",
    "      container.appendChild(chip);",
    "    }",
    "    processServiceDisplays();",
    "  };",

    // Update bulk assign options in the Quick Actions select to only show enabled services, through the option filter the row selects share.
    "  function updateBulkAssignOptions(enabledTags) {",
    "    const select = document.getElementById('bulk-assign-select');",
    "    if(select) channelTable.filterSelectOptions(select, enabledTags);",
    "  };",

    // Bulk assign all channels to a specific service. The response carries the channel-table patch that re-renders every reassigned row, along with the snapshot
    // of prior selections that backs the undo action on the toast.
    "  window.bulkAssignService = async (serviceTag) => {",
    "    if(!serviceTag) return;",
    "    try {",
    "      const r = await fetch('/config/service-bulk-assign', {",
    "        body: JSON.stringify({ service: serviceTag }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await r.json();",
    "      if(result.success) {",
    "        const msg = result.affected + ' of ' + result.total + ' channel(s) updated.';",
    "        let undoAction = null;",
    "        if((result.affected > 0) && result.previousSelections) {",
    "          const prevSelections = result.previousSelections;",
    "          undoAction = { label: 'Undo', onclick: () => { restoreBulkServices(prevSelections); } };",
    "        }",
    "        showToast(msg, 'success', undoAction ? 10000 : undefined, undoAction);",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to assign.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Bulk service assignment failed.', err);",
    "      showToast('Failed to assign: ' + err.message, 'error');",
    "    }",
    "  };",

    // Restore previous service selections (undo bulk assign). Sends the previousSelections map to the server and applies the channel-table patch that comes back.
    "  async function restoreBulkServices(prevSelections) {",
    "    try {",
    "      const r = await fetch('/config/service-bulk-restore', {",
    "        body: JSON.stringify({ selections: prevSelections }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const result = await r.json();",
    "      if(result.success) {",
    "        showToast('Bulk assign reverted.', 'success');",
    "        if(result.patch) { channelTable.applyPatch(result.patch); }",
    "      } else {",
    "        showToast(extractErrorMessage(result, 'Failed to revert.'), 'error');",
    "      }",
    "    } catch(err) {",
    "      console.error('Bulk service restore failed.', err);",
    "      showToast('Failed to revert: ' + err.message, 'error');",
    "    }",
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

    // Initialize disabled channel toggle, service filter, URL input listeners, and pending toast on page load.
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

    // Set indeterminate state on scope toggle checkboxes. HTML has no indeterminate attribute - it must be set via JS on page load. The enabled and total values
    // are read from data attributes on the quick-action-count span, not from the display text - this decouples checkbox state from the text format.
    "    const scopeSpans = document.querySelectorAll('.quick-action-count[data-enabled][data-total]');",
    "    for(const span of scopeSpans) {",
    "      const enabled = parseInt(span.getAttribute('data-enabled'), 10);",
    "      const total = parseInt(span.getAttribute('data-total'), 10);",
    "      if((total > 0) && (enabled > 0) && (enabled < total)) {",
    "        const cb = document.querySelector('.scope-toggle[data-scope=\"' + span.getAttribute('data-scope') + '\"]');",
    "        if(cb) cb.indeterminate = true;",
    "      }",
    "    }",

    // Set indeterminate state on the HDHR bulk toggle if data-indeterminate is present.
    "    const hdhrToggle = document.getElementById('hdhr-bulk-toggle');",
    "    if(hdhrToggle && (hdhrToggle.getAttribute('data-indeterminate') === 'true')) hdhrToggle.indeterminate = true;",

    // Set indeterminate state on tag bulk toggle checkboxes. Same pattern as HDHR - HTML has no indeterminate attribute, so JS must set it on page load.
    "    const tagToggles = document.querySelectorAll('.tag-bulk-toggle[data-indeterminate=\"true\"]');",
    "    for(const tagToggle of tagToggles) tagToggle.indeterminate = true;",

    // Run channelTable.filter() on page load when a service filter is active. The server renders filtered options with the hidden attribute, but Safari ignores it on
    // option elements. This initial pass removes those options from the channel rows' selects and from the bulk assign select to enforce the filter the record
    // holds.
    "    if(savedServiceFilter.length > 0) { channelTable.filter(savedServiceFilter); updateBulkAssignOptions(savedServiceFilter); }",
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
    "              const names = matches.map((m) => '<strong>' + escapeHtml(m.name) + '</strong> (' + m.serviceCount + ' service' +",
    "                ((m.serviceCount === 1) ? '' : 's') + ')');",
    "              predefinedHint.innerHTML = names.join(', ') + ' available as predefined ' + ((matches.length === 1) ? 'channel' : 'channels') +",
    "                ' with multi-service support. <a href=\"#\" data-click-action=\"" + ACTIONS.openBrowseModal + "\">Browse predefined channels</a>';",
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
    "    async _start(body) {",
    "      try {",
    "        const res = await fetch('/auth/login', {",
    "          body: JSON.stringify(body),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const result = await res.json();",
    "        if(result.success) {",
    "          showToast('Browser window opened. Finish logging in.', 'info');",
    "          this._showModal();",
    "          this._startStatusPolling();",
    "        } else {",
    "          showToast(extractErrorMessage(result, 'Could not start login.'), 'error');",
    "        }",
    "      } catch(err) {",
    "        console.error('Login request failed.', err);",
    "        showToast('Could not start login: ' + err.message, 'error');",
    "      }",
    "    },",

    // Start login mode for a channel, from its row's login icon.
    "    startForChannel(channel) {",
    "      return this._start({ channel });",
    "    },",

    // Start login mode for a service, from the login alert's Log in.
    "    startForService(service) {",
    "      return this._start({ service });",
    "    },",

    // Dismiss a service's login alert, from the alert's Dismiss. The alert itself updates over the status stream once the server clears the service's flag, so
    // a dismissal that lands shows nothing of its own and only a failure toasts.
    "    async dismiss(service) {",
    "      try {",
    "        const res = await fetch('/auth/dismiss', {",
    "          body: JSON.stringify({ service }),",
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

    // Show the login modal.
    "    _showModal() {",
    "      const modal = document.getElementById('login-modal');",
    "      if(modal) modal.style.display = 'flex';",
    "    },",

    // Hide the login modal.
    "    _hideModal() {",
    "      const modal = document.getElementById('login-modal');",
    "      if(modal) modal.style.display = 'none';",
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

    // Initialize subtab on load: hash > localStorage > default.
    "  initSubtab({",
    "    btnSelector: '.subtab-btn',",
    "    dataAttr: 'data-subtab',",
    "    hashVar: window.initialHashSubtab,",
    "    storageKey: 'prismcast-config-subtab',",
    "    switchFn: switchSubtab",
    "  });",

    /* Action registrations. Each binds an ACTIONS name to a window-exposed handler defined above; the project-wide dispatcher in shared.ts looks up the handler
     * by name when a click / change / keydown / submit event lands on a matching [data-<event>-action] element. The event mechanics a trigger always needs
     * (default prevention and dropdown close) live declaratively on the trigger element via the event-type-scoped data-<event>-prevent-default and
     * data-<event>-close-dropdown attributes that the dispatcher processes before the handler runs. A mechanic that depends on the event stays in its handler...the
     * service picker closes the dropdown only once a service is chosen. The form submit functions also call preventDefault themselves, repeating what their
     * forms' data-submit-prevent-default already does.
     */
    "  window.registerAction('" + ACTIONS.autoNumberChannels + "', () => autoNumberChannels());",
    "  window.registerAction('" + ACTIONS.bulkAssignService + "', (target) => {",
    "    if(target.value) { window.dropdowns.close(); bulkAssignService(target.value); target.value = ''; }",
    "  });",
    "  window.registerAction('" + ACTIONS.bulkToggleHdhr + "', () => bulkToggleHdhr());",
    "  window.registerAction('" + ACTIONS.bulkTogglePredefined + "', (target) => {",
    "    bulkTogglePredefined(!target.querySelector('input').checked, target.dataset.scope);",
    "  });",
    "  window.registerAction('" + ACTIONS.bulkToggleTag + "', (target) => {",
    "    bulkToggleTag(target.dataset.tagName, !target.querySelector('input').checked);",
    "  });",
    "  window.registerAction('" + ACTIONS.cancelPendingRestart + "', () => cancelPendingRestart());",
    "  window.registerAction('" + ACTIONS.checkForUpdates + "', () => checkForUpdates());",
    "  window.registerAction('" + ACTIONS.closeChangelogModal + "', () => closeChangelogModal());",
    // Escape closes a channel form as its Cancel does. A keydown a control inside the form has already handled, or one an input method is still composing, is
    // left to that control, so a control that takes its own Escape keeps it.
    "  window.registerAction('" + ACTIONS.closeChannelFormOnEscape + "', (target, event) => {",
    "    if((event.key !== 'Escape') || event.isComposing || event.defaultPrevented) return;",
    "    if(target.dataset.channelKey) hideEditForm(target.dataset.channelKey);",
    "    else hideAddChannelForm();",
    "  });",
    "  window.registerAction('" + ACTIONS.copyStreamUrl + "', (target) => copyStreamUrl(target.dataset.protocol, target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.deleteChannel + "', (target) => deleteChannel(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.dismissServiceLogin + "', (target) => login.dismiss(target.dataset.service));",
    "  window.registerAction('" + ACTIONS.endLogin + "', () => login.end());",
    "  window.registerAction('" + ACTIONS.exportChannels + "', () => exportChannels());",
    "  window.registerAction('" + ACTIONS.exportConfig + "', () => exportConfig());",
    "  window.registerAction('" + ACTIONS.forceRestart + "', () => forceRestart());",
    "  window.registerAction('" + ACTIONS.hideAddChannelForm + "', () => hideAddChannelForm());",
    "  window.registerAction('" + ACTIONS.hideEditForm + "', (target) => hideEditForm(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.importChannels + "', (target) => importChannels(target));",
    "  window.registerAction('" + ACTIONS.importConfig + "', (target) => importConfig(target));",
    "  window.registerAction('" + ACTIONS.importM3u + "', (target) => importM3U(target));",
    "  window.registerAction('" + ACTIONS.openChangelogModal + "', () => openChangelogModal());",
    "  window.registerAction('" + ACTIONS.resetAllToDefaults + "', () => resetAllToDefaults());",
    "  window.registerAction('" + ACTIONS.resetChannelField + "', (target) => resetChannelField(target.dataset.fieldId));",
    "  window.registerAction('" + ACTIONS.resetSetting + "', (target) => resetSetting(target.dataset.settingPath));",
    "  window.registerAction('" + ACTIONS.resetTabToDefaults + "', (target) => resetTabToDefaults(target.dataset.tab));",
    "  window.registerAction('" + ACTIONS.revertChannel + "', (target) => revertChannel(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.selectServicePill + "', (target) => selectServicePill(target));",
    "  window.registerAction('" + ACTIONS.showAddChannelForm + "', () => { document.getElementById('add-channel-form').style.display = 'block'; });",
    "  window.registerAction('" + ACTIONS.showEditForm + "', (target) => showEditForm(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.startChannelLogin + "', (target) => login.startForChannel(target.dataset.channelKey));",
    "  window.registerAction('" + ACTIONS.startInlineEdit + "', (target) => startInlineEdit(target));",
    "  window.registerAction('" + ACTIONS.startServiceLogin + "', (target) => login.startForService(target.dataset.service));",
    "  window.registerAction('" + ACTIONS.startUpgrade + "', () => startUpgrade());",
    "  window.registerAction('" + ACTIONS.submitChannelFormAdd + "', (target, event) => submitChannelForm(event, 'add'));",
    "  window.registerAction('" + ACTIONS.submitChannelFormEdit + "', (target, event) => submitChannelForm(event, 'edit'));",
    "  window.registerAction('" + ACTIONS.submitSettingsForm + "', (target, event) => submitSettingsForm(event));",
    "  window.registerAction('" + ACTIONS.toggleAdvancedFields + "', (target) => {",
    "    setAdvancedFields(target, !document.getElementById(target.dataset.advancedId)?.classList.contains('show'));",
    "  });",
    "  window.registerAction('" + ACTIONS.toggleColumn + "', (target) => toggleColumn(target));",
    "  window.registerAction('" + ACTIONS.toggleDisabledVisibility + "', () => toggleDisabledVisibility());",
    "  window.registerAction('" + ACTIONS.toggleHdhr + "', (target) => toggleHdhr(target));",
    "  window.registerAction('" + ACTIONS.toggleInlineTagDropdown + "', (target) => toggleInlineTagDropdown(target));",
    "  window.registerAction('" + ACTIONS.togglePredefinedChannel + "', (target) => " +
    "togglePredefinedChannel(target.dataset.channelKey, target.dataset.enabled === 'true'));",
    "  window.registerAction('" + ACTIONS.toggleProfileReference + "', () => toggleProfileReference());",
    "  window.registerAction('" + ACTIONS.toggleSection + "', (target) => toggleSection(target.dataset.sectionId));",
    "  window.registerAction('" + ACTIONS.toggleServiceTag + "', (target) => toggleServiceTag(target));",
    "  window.registerAction('" + ACTIONS.removeServiceChip + "', (target) => removeServiceChip(target.dataset.tagName));",
    "  window.registerAction('" + ACTIONS.triggerChannelsImport + "', () => document.getElementById('import-channels-file').click());",
    "  window.registerAction('" + ACTIONS.triggerM3uImport + "', () => document.getElementById('import-m3u-file').click());",
    "  window.registerAction('" + ACTIONS.triggerSettingsImport + "', () => document.getElementById('import-settings-file').click());",
    "  window.registerAction('" + ACTIONS.updateCheckboxList + "', (target) => updateCheckboxList(target));",
    "  window.registerAction('" + ACTIONS.updateServiceSelection + "', (target) => updateServiceSelection(target));",
    "  window.registerAction('" + ACTIONS.updateTagsHidden + "', (target) => updateTagsHidden(target.closest('.form-row')));",

    "})();",
    "</script>"
  ].join("\n");
}
