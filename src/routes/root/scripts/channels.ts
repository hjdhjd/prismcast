/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channels.ts: Client-side JavaScript generator for the PrismCast channels subtab.
 */
import { LOGIN_NEEDED, LOGIN_STATUS_HEADER } from "../../services.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CHANNELS_SUBTAB_GROUP } from "../tabGroups.ts";
import { CHANNEL_WEBSITE_TAG } from "../../../config/services.ts";
import { formatNewStreamsWarning } from "../loginVocabulary.ts";
import { generateBadge } from "../../components.ts";
import { normalizeChannelName } from "../../../utils/channelName.ts";

/**
 * Generates the channels subtab script block containing the service profile wizard, the browse channels wizard, the tag manager, and the setup wizard, plus the
 * data-click-action registrations that wire server-rendered buttons to these handlers.
 * @returns HTML script block with channels subtab functions.
 */
export function generateChannelsSubtabScript(): string {

  return [
    "<script>",
    "(function() {",

    // The free-tier badge the browse view draws, rendered by the server's own badge builder and carried here as markup, so it is the same badge every other
    // surface draws.
    "  const FREE_TIER_BADGE = " + JSON.stringify(generateBadge("Free", { variant: "flag" })) + ";",

    // The warning Service Setup's login step shows while it waits, the login box's sentence composed for this step's buttons that end login mode, carried here
    // as text so this step and the login box state the same rule in the same words.
    "  const LOGIN_STEP_WARNING = " + JSON.stringify(formatNewStreamsWarning([ "Done", "Skip" ])) + ";",

    // The response header the services route marks an answer with when the service needs a login, and the value it carries, taken from the route's own
    // constants so the browse view reads the marker the server writes.
    "  const LOGIN_STATUS_HEADER = " + JSON.stringify(LOGIN_STATUS_HEADER) + ";",
    "  const LOGIN_NEEDED = " + JSON.stringify(LOGIN_NEEDED) + ";",

    // Channels subtab switching via the shared factory.
    "  const switchChannelsSubtab = createSubtabSwitcher({",
    "    attribute: '" + CHANNELS_SUBTAB_GROUP.attribute + "',",
    "    btnSelector: '.channels-subtab-btn',",
    "    dataAttr: 'data-channels-subtab',",
    "    hashFn: (s) => (s === 'channels') ? '#channels' : '#channels/' + s,",
    "    storageKey: '" + CHANNELS_SUBTAB_GROUP.storageKey + "'",
    "  });",
    "  window.switchChannelsSubtab = switchChannelsSubtab;",

    /* Show the answer a profile write landed with, without a page reload: the Custom Profiles panel, the Services panel, its link and the channel rows, whose service
     * tags and labels read the profiles and domain mappings the write changed. Re-runs processServiceDisplays() so dynamically swapped service icon elements render
     * correctly.
     * The panel replaced here holds the import and export modals, and replacing one that is open would leave the stack serving a detached element, holding the scroll
     * lock and the keys, so every caller closes its modal first.
     */
    "  function applyProfilePanel(answer) {",
    "    const panel = document.querySelector('#channels-subtab-custom-profiles .section');",
    "    if(panel && answer.panelHtml) {",
    "      panel.innerHTML = answer.panelHtml;",
    "      if(window.processServiceDisplays) { processServiceDisplays(); }",
    "    }",
    "    if(window.applySavedServiceOrder) { window.applySavedServiceOrder({ linkHtml: answer.linkHtml, panelHtml: answer.servicesPanelHtml, patch: answer.patch }); }",
    "  }",

    /* Send a write whose answer places the Services panel, a profile write or the Setup Wizard's list save, through the configuration script's save queue, which
     * serializes such requests, so no answer lands out of step with another, places the panel once nothing is out or waiting, and answers a save that does not
     * go through by its own rule. The queue is that script's, reached through window because each page script keeps its own scope, and a page without that
     * script keeps no Services panel in step, so there the write goes at once, its answer read as the queue reads one. The entry names the request, given the
     * options of its turn, what its landing does, what its refusal says and what its failed request says, and the promise resolves once that has run, or once
     * the page going has sent it.
     */
    "  async function saveThroughServicesQueue(entry) {",
    "    if(window.queueServicesSave) return window.queueServicesSave(entry);",
    "    let answer;",
    "    try { answer = await entry.post({}); }",
    "    catch(err) {",
    "      entry.fail(err);",
    "      return;",
    "    }",
    "    if(answer?.success === true) entry.land(answer);",
    "    else entry.refuse(answer);",
    "  }",

    // Delete a user profile with confirmation.
    "  window.deleteUserProfile = async (key) => {",
    "    if(!confirm('Delete profile \"' + key + '\" and all its domain mappings?')) return;",
    "    await saveThroughServicesQueue({",
    "      fail: (err) => {",
    "        console.error('Profile delete request failed.', err);",
    "        showToast('Failed to delete profile.', 'error');",
    "      },",
    "      land: (data) => {",
    "        showToast(data.message || 'Profile deleted.', 'success');",
    "        applyProfilePanel(data);",
    "      },",
    "      post: (options) => fetch('/config/profiles/' + encodeURIComponent(key), { method: 'DELETE', ...options }).then((res) => res.json()),",
    "      refuse: (data) => { showToast('Failed to delete profile: ' + extractErrorMessage(data, 'Unknown error.'), 'error'); }",
    "    });",
    "  };",

    // Edit an existing user profile by pre-populating the wizard.
    "  window.editUserProfile = async (key, opener) => {",
    "    try {",
    "      const res = await fetch('/config/profiles');",
    "      const data = await res.json();",
    "      if(!data.success) { showToast('Failed to load profiles.', 'error'); return; }",
    "      const profiles = data.profiles || [];",
    "      const match = profiles.find((p) => p.key === key);",
    "      if(!match || !match.profile) { showToast('Profile not found.', 'error'); return; }",
    "      const p = match.profile;",
    "      const editCs = p.channelSelection || {};",
    "      const strat = editCs.strategy || 'none';",
    "      const strategyFields = {};",
    "      const editStrat = window.__wizardStrategies.find((st) => st.id === strat);",
    "      if(editStrat) {",
    "        for(const ef of editStrat.fields) {",
    "          if(ef.type === 'text' && editCs[ef.id]) { strategyFields[ef.id] = editCs[ef.id]; }",
    "          else if(ef.type === 'boolean' && editCs[ef.id]) { strategyFields[ef.id] = true; }",
    "        }",
    "      }",
    // Rehydrate the rendered profile fields from the registry: boolean flags into flags, text selectors into fieldValues. This is truthy-only capture, so an
    // explicit false or null in a RENDERED field is not represented; every field the wizard does not render survives via baseProfileFields below.
    "      const flags = {};",
    "      const fieldValues = {};",
    "      for(const wf of window.__wizardFields) {",
    "        if(wf.type === 'boolean') { if(p[wf.id]) flags[wf.id] = true; }",
    "        else if(p[wf.id]) { fieldValues[wf.id] = p[wf.id]; }",
    "      }",
    // Each domain row keeps its full raw config so every domain-level field the wizard does not render survives a resave; iconUrl, service and serviceTag drive
    // the rendered inputs.
    "      const domains = (match.domains && match.domains.length > 0) ?",
    "        match.domains.map((d) => ({ config: d.config || {}, domain: d.domain, iconUrl: d.iconUrl || '', service: d.service || '',",
    "          serviceTag: d.serviceTag || '' })) :",
    "        [{ config: {}, domain: '', iconUrl: '', service: '', serviceTag: '' }];",
    // Keep the full fetched profile as baseProfileFields. saveProfile starts from a copy of it and deletes only the rendered vocabulary, so unrendered profile-level
    // fields (channelSelector, clickSelector, fullscreenSelector, staticCapture) survive an edit-resave unchanged.
    "      profileWizard.state = {",
    "        baseProfile: p.extends || '', baseProfileFields: p, description: p.description || '',",
    "        domains: domains, editKey: key, editMode: true, fieldValues: fieldValues, flags: flags,",
    "        profileName: key, strategy: strat, strategyFields: strategyFields",
    "      };",
    "      profileWizard.open({ highestStep: 5, opener, title: 'Edit Service Profile' });",
    "    } catch(e) { console.error('Profile data failed to load.', e); showToast('Failed to load profile data.', 'error'); }",
    "  };",

    // Pending import data stored while the import preview modal is open.
    "  let pendingImportData = null;",

    // Import a service pack via file picker - shows a preview modal before importing.
    "  window.startServiceImport = (opener) => {",
    "    const input = document.createElement('input');",
    "    input.type = 'file';",
    "    input.accept = '.json,application/json';",
    "    input.onchange = () => {",
    "      if(!input.files || !input.files[0]) return;",
    "      const reader = new FileReader();",
    "      reader.onload = () => {",
    "        try {",
    "          const data = JSON.parse(reader.result);",
    "          pendingImportData = data;",
    "          const profileCount = data.profiles ? Object.keys(data.profiles).length : 0;",
    "          const domainCount = data.domains ? Object.keys(data.domains).length : 0;",
    "          const channelCount = data.channels ? Object.keys(data.channels).length : 0;",
    "          let html = '<table class=\"import-summary-table\">';",
    "          html += '<tr><td class=\"import-summary-label\">Pack name</td>';",
    "          html += '<td>' + escapeHtml(data.name || 'Unnamed') + '</td></tr>';",
    "          html += '<tr><td class=\"import-summary-label\">Profiles</td>';",
    "          html += '<td>' + plural(profileCount, 'profile') + '</td></tr>';",
    "          html += '<tr><td class=\"import-summary-label\">Domains</td>';",
    "          html += '<td>' + plural(domainCount, 'domain') + '</td></tr>';",
    "          html += '<tr><td class=\"import-summary-label\">Channels</td>';",
    "          html += '<td>' + plural(channelCount, 'channel') + '</td></tr>';",
    "          html += '</table>';",
    "          if(channelCount > 0) {",
    "            html += '<div class=\"export-divider\"></div>';",
    "            html += '<label class=\"export-option-label\">';",
    "            html += '<input type=\"checkbox\" id=\"import-include-channels\" checked> Include ' + plural(channelCount, 'channel') + '</label>';",
    "            html += '<div class=\"export-hint\">Import the channel definitions from this pack. Uncheck to import only the service profiles and domains.</div>';",
    "          }",
    "          document.getElementById('import-modal-body').innerHTML = html;",
    "          window.modalDialog.open(document.getElementById('import-modal'), opener);",
    "        } catch(e) {",
    "          console.error('Service pack JSON failed to parse.', e);",
    "          showToast('Invalid JSON file.', 'error');",
    "        }",
    "      };",
    "      reader.readAsText(input.files[0]);",
    "    };",
    "    input.click();",
    "  };",

    // Close the import preview modal.
    "  window.closeImportModal = () => {",
    "    window.modalDialog.close(document.getElementById('import-modal'));",
    "    pendingImportData = null;",
    "  };",

    // Execute the import after the user confirms in the preview modal.
    "  window.executeImport = async () => {",
    "    if(!pendingImportData) return;",
    "    let skipChannels = false;",
    "    const cb = document.getElementById('import-include-channels');",
    "    if(cb && !cb.checked) skipChannels = true;",
    "    const body = { ...pendingImportData };",
    "    if(skipChannels) body.skipChannels = true;",
    "    await saveThroughServicesQueue({",
    "      fail: (err) => {",
    "        console.error('Service pack import request failed.', err);",
    "        closeImportModal();",
    "        showToast('Import request failed.', 'error');",
    "      },",
    "      land: (result) => {",
    "        closeImportModal();",
    "        let msg = 'Imported ' + plural(result.summary.profilesAdded, 'profile') + ', ' +",
    "          plural(result.summary.domainsAdded, 'domain') + ', ' + plural(result.summary.channelsAdded, 'channel') + '.';",
    "        if(result.warnings && result.warnings.length > 0) msg += ' Warnings: ' + result.warnings.join('; ');",
    "        showToast(msg, 'success');",
    "        applyProfilePanel(result);",
    "      },",
    "      post: (options) => fetch('/config/profiles/import', {",
    "        body: JSON.stringify(body),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST',",
    "        ...options",
    "      }).then((res) => res.json()),",
    "      refuse: (result) => {",
    "        closeImportModal();",
    "        showToast('Import failed: ' + extractErrorMessage(result, 'Unknown error.'), 'error');",
    "      }",
    "    });",
    "  };",

    // Export a service pack. Opens a modal with profile checklist and options. Shows service name prominently for each profile with domain and channel counts.
    // The select-all row is hidden when there is only one profile since the single checkbox makes it redundant.
    "  window.startServiceExport = async (opener) => {",
    "    try {",
    "      const res = await fetch('/config/profiles');",
    "      const data = await res.json();",
    "      const profiles = data.profiles || [];",
    "      if(profiles.length === 0) { showToast('No user profiles to export.', 'error'); return; }",
    "      const listDiv = document.getElementById('export-profile-list');",
    "      let html = '';",
    "      for(const p of profiles) {",
    "        const domainCount = p.domains ? p.domains.length : 0;",
    "        const channelCount = p.channelCount || 0;",
    "        let serviceName = '';",
    "        for(const dom of (p.domains || [])) {",
    "          if(dom.service) { serviceName = dom.service; break; }",
    "        }",
    "        const meta = [];",
    "        if(serviceName) meta.push(escapeHtml(serviceName));",
    "        meta.push(plural(domainCount, 'domain'));",
    "        meta.push(plural(channelCount, 'channel'));",
    "        html += '<label class=\"export-profile-item\">';",
    "        html += '<input type=\"checkbox\" class=\"export-profile-cb\" value=\"' + escapeHtml(p.key) + '\" checked>';",
    "        html += '<div class=\"export-profile-info\">';",
    "        html += '<div class=\"export-profile-name\">' + escapeHtml(p.key) + '</div>';",
    "        html += '<div class=\"export-profile-meta\">' + meta.join(' &middot; ') + '</div>';",
    "        html += '</div></label>';",
    "      }",
    "      listDiv.innerHTML = html;",
    "      document.getElementById('export-select-all').checked = true;",
    "      document.getElementById('export-select-all-row').style.display = (profiles.length > 1) ? '' : 'none';",
    "      document.getElementById('export-include-channels').checked = false;",
    "      window.modalDialog.open(document.getElementById('export-modal'), opener);",
    "    } catch(e) { console.error('Profiles failed to load for export.', e); showToast('Failed to load profiles.', 'error'); }",
    "  };",

    // Toggle all export profile checkboxes.
    "  window.toggleExportAll = (master) => {",
    "    const cbs = document.querySelectorAll('.export-profile-cb');",
    "    for(const cb of cbs) cb.checked = master.checked;",
    "  };",

    // Close the export modal.
    "  window.closeExportModal = () => {",
    "    window.modalDialog.close(document.getElementById('export-modal'));",
    "  };",

    // Execute the export by building the download URL from the selected profiles.
    "  window.executeExport = () => {",
    "    const cbs = document.querySelectorAll('.export-profile-cb:checked');",
    "    if(cbs.length === 0) { showToast('Select at least one profile.', 'error'); return; }",
    "    const keys = [];",
    "    for(const cb of cbs) keys.push(cb.value);",
    "    let url = '/config/profiles/export?profile=' + encodeURIComponent(keys.join(',')) + '&domains=1';",
    "    if(document.getElementById('export-include-channels').checked) url += '&channels=1';",
    "    closeExportModal();",
    "    window.location.href = url;",
    "  };",

    // Auto-generate a service tag from a service name: lowercase, strip non-alphanumeric.
    "  function autoServiceTag(name) {",
    "    return name.toLowerCase().replace(/[^a-z0-9]/g, '');",
    "  }",

    // The escapeHtml used throughout this script is the shared client-escape SSOT installed on window by the shared utilities script, which the page emits before
    // this one; there is no local copy here.

    // Pluralization helper for UI text: returns "1 domain", "2 domains", etc.
    "  function plural(n, word) {",
    "    return n + ' ' + word + (n === 1 ? '' : 's');",
    "  }",

    // Profile builder wizard. Uses the shared wizard controller for step navigation, indicator updates, and error display. The state object holds wizard-specific
    // form data (profile name, base profile, strategy, flags, domains, description).
    "  const profileWizard = createWizardController({",
    "    contentId: 'wizard-content',",
    "    errorId: 'wizard-error',",
    "    modalId: 'wizard-modal',",
    "    onRender: renderProfileStep,",
    "    onValidate: validateProfileStep,",
    "    titleId: 'wizard-title'",
    "  });",

    // Render the current profile wizard step into the content area. Manages button visibility and delegates to the step-specific content renderer.
    "  function renderProfileStep(step) {",
    "    const content = document.getElementById('wizard-content');",
    "    if(!content) return;",

    // Show/hide navigation buttons based on the current step.
    "    if(step > 1) { profileWizard.show('wizard-back'); } else { profileWizard.hide('wizard-back'); }",
    "    if(step < 5) { profileWizard.show('wizard-next'); } else { profileWizard.hide('wizard-next'); }",
    "    if(step === 5) { profileWizard.show('wizard-save'); profileWizard.show('wizard-save-test'); }",
    "    else { profileWizard.hide('wizard-save'); profileWizard.hide('wizard-save-test'); }",

    "    let html = '';",
    "    const s = profileWizard.state;",

    // Step 1: Base Profile.
    "    if(step === 1) {",
    "      html += '<div class=\"field-group\">';",
    "      html += '<label class=\"wizard-label\" for=\"wizard-profile-name\">Profile Name</label>';",
    "      const nameReadonly = s.editMode ? ' readonly style=\"opacity: 0.6; cursor: not-allowed;\"' : '';",
    "      html += '<input type=\"text\" id=\"wizard-profile-name\" value=\"' + escapeHtml(s.profileName) + '\" placeholder=\"e.g., myService\"' + nameReadonly + '>';",
    "      html += '<div class=\"field-hint\">' + (s.editMode ? 'Profile name cannot be changed.' :",
    "        'Unique identifier. Letters, numbers, and hyphens only.') + '</div>';",
    "      html += '</div>';",
    "      html += '<label class=\"wizard-label\">Base Profile</label>';",
    "      const profiles = window.__wizardProfiles || {};",
    "      const cats = window.__wizardCategories || [];",
    "      for(const cat of cats) {",
    "        const items = (profiles[cat.key] || []).filter((p) => !s.editMode || p.name !== s.editKey);",
    "        if(items.length === 0) continue;",
    "        html += '<div class=\"wizard-profile-category\">';",
    "        html += '<h4>' + cat.title + '</h4>';",
    "        if(cat.description) html += '<div class=\"wizard-category-desc\">' + escapeHtml(cat.description) + '</div>';",
    "        for(const p of items) {",
    "          const checked = (s.baseProfile === p.name) ? ' checked' : '';",
    "          html += '<label class=\"wizard-profile-option\">';",
    "          html += '<input type=\"radio\" name=\"baseProfile\" value=\"' + p.name + '\"' + checked + '>';",
    "          const sumTag = p.summary ? ' <span class=\"profile-option-summary\">(' + escapeHtml(p.summary) + ')</span>' : '';",
    "          html += '<div><div class=\"profile-option-name\">' + escapeHtml(p.name) + sumTag + '</div>';",
    "          html += '<div class=\"profile-option-desc\">' + escapeHtml(p.description) + '</div></div>';",
    "          html += '</label>';",
    "        }",
    "        html += '</div>';",
    "      }",
    "    }",

    // Step 2: Channel Selection Strategy. Strategies and their fields are rendered from the server-side registry (window.__wizardStrategies), the chosen
    // strategy's fields in a container of their own, which a strategy change draws again alone.
    "    if(step === 2) {",
    "      html += '<label class=\"wizard-label\">Channel Selection Strategy</label>';",
    "      const strategies = window.__wizardStrategies;",
    "      for(const st of strategies) {",
    "        const checked = (s.strategy === st.id) ? ' checked' : '';",
    "        html += '<label class=\"wizard-strategy-option\">';",
    "        html += '<input type=\"radio\" name=\"strategy\" value=\"' + st.id + '\"' + checked + '>';",
    "        html += '<div><div class=\"wizard-strategy-label\">' + st.name + '</div>';",
    "        html += '<div class=\"wizard-strategy-desc\">' + st.description + '</div></div>';",
    "        html += '</label>';",
    "      }",
    "      html += '<div id=\"wizard-strategy-fields\">' + strategyFieldsHtml(s) + '</div>';",
    "    }",

    // Step 3: Profile Fields. Both the boolean flags and the text selectors are rendered from the server-side registry (window.__wizardFields), branching on type:
    // booleans are checkboxes described by their description, text fields are inputs described by their hint.
    "    if(step === 3) {",
    "      html += '<label class=\"wizard-label\">Profile Flags</label>';",
    "      html += '<div class=\"field-hint\" style=\"margin-bottom: 12px;\">These override the base profile. ' +",
    "        'Only change what differs from ' + s.baseProfile + '.</div>';",
    "      const wizFields = window.__wizardFields;",
    "      for(const f of wizFields) {",
    "        if(f.type !== 'boolean') continue;",
    "        const checked = s.flags[f.id] ? ' checked' : '';",
    "        html += '<label class=\"wizard-flag\">';",
    "        html += '<input type=\"checkbox\" name=\"flag-' + f.id + '\"' + checked + '>';",
    "        html += '<div><div class=\"wizard-flag-label\">' + f.label + '</div>';",
    "        html += '<div class=\"wizard-flag-desc\">' + f.description + '</div></div>';",
    "        html += '</label>';",
    "      }",
    "      for(const f of wizFields) {",
    "        if(f.type !== 'text') continue;",
    "        const fieldVal = escapeHtml(s.fieldValues[f.id] || '');",
    "        html += '<div class=\"field-group\" style=\"margin-top: 12px;\">';",
    "        html += '<label class=\"wizard-label\" for=\"wizard-field-' + f.id + '\">' + f.label +",
    "          ' <span style=\"color: var(--text-muted);\">(optional)</span></label>';",
    "        html += '<input type=\"text\" class=\"wizard-field-input\" data-field-id=\"' + f.id + '\" id=\"wizard-field-' + f.id + '\" value=\"' + fieldVal +",
    "          '\" placeholder=\"' + escapeHtml(f.placeholder || '') + '\">';",
    "        html += '<div class=\"field-hint\">' + (f.hint || '') + '</div>';",
    "        html += '</div>';",
    "      }",
    "    }",

    // Step 4: Domain Mapping.
    "    if(step === 4) {",
    "      html += '<label class=\"wizard-label\">Domain Mapping</label>';",
    "      html += '<div class=\"field-hint\" style=\"margin-bottom: 12px;\">Map a streaming site domain to this profile.</div>';",
    "      for(const [ di, d ] of s.domains.entries()) html += domainRowHtml(d, di);",
    "      html += '<button type=\"button\" class=\"btn-link wizard-add-domain\" id=\"wizard-add-domain-btn\">+ Add another domain</button>';",
    "    }",

    // Step 5: Review and Save.
    "    if(step === 5) {",
    "      html += '<label class=\"wizard-label\">Review</label>';",
    "      html += '<table class=\"wizard-review-table\">';",
    "      html += '<tr><td>Profile</td><td>' + escapeHtml(s.profileName) + '</td></tr>';",
    "      html += '<tr><td>Extends</td><td>' + escapeHtml(s.baseProfile) + '</td></tr>';",
    "      html += '<tr><td>Strategy</td><td>' + escapeHtml(s.strategy) + '</td></tr>';",
    "      const domainList = s.domains.filter((d) => d.domain).map((d) => escapeHtml(d.domain)).join(', ');",
    "      html += '<tr><td>Domain(s)</td><td>' + (domainList || 'none') + '</td></tr>';",
    "      const serviceList = s.domains.filter((d) => d.service).map((d) => escapeHtml(d.service)).join(', ');",
    "      html += '<tr><td>Service</td><td>' + (serviceList || 'none') + '</td></tr>';",
    "      if(s.strategy !== 'none') {",
    "        const reviewStrat = window.__wizardStrategies.find((st) => st.id === s.strategy);",
    "        if(reviewStrat) {",
    "          for(const rf of reviewStrat.fields) {",
    "            const rv = s.strategyFields[rf.id];",
    "            if(rf.type === 'text' && rv) {",
    "              html += '<tr><td>' + escapeHtml(rf.label.replace(/ \\(CSS\\)/, '')) + '</td><td><code>' + escapeHtml(rv) + '</code></td></tr>';",
    "            } else if(rf.type === 'boolean' && rv) {",
    "              html += '<tr><td>' + escapeHtml(rf.label) + '</td><td>Yes</td></tr>';",
    "            }",
    "          }",
    "        }",
    "      }",
    "      const flagNames = Object.keys(s.flags).filter((k) => s.flags[k]);",
    "      if(flagNames.length > 0) {",
    "        html += '<tr><td>Flags</td><td>' + escapeHtml(flagNames.join(', ')) + '</td></tr>';",
    "      }",
    "      for(const rtf of window.__wizardFields) {",
    "        if(rtf.type !== 'text') continue;",
    "        const rtv = s.fieldValues[rtf.id];",
    "        if(rtv) html += '<tr><td>' + escapeHtml(rtf.label.replace(/ \\(CSS\\)/, '')) + '</td><td><code>' + escapeHtml(rtv) + '</code></td></tr>';",
    "      }",
    "      html += '</table>';",
    "      html += '<div class=\"field-group\" style=\"margin-top: 16px;\">';",
    "      html += '<label class=\"wizard-label\" for=\"wizard-description\">Description <span style=\"color: var(--text-muted);\">(optional)</span></label>';",
    "      html += '<textarea id=\"wizard-description\" placeholder=\"Optional description for documentation.\">' + escapeHtml(s.description) + '</textarea>';",
    "      html += '</div>';",
    "    }",

    "    content.innerHTML = html;",

    // Attach live event handlers after rendering.
    "    attachProfileHandlers();",
    "  }",

    // Attach event handlers to dynamically rendered profile wizard inputs.
    "  function attachProfileHandlers() {",
    "    const s = profileWizard.state;",

    // Step 1: profile name and base profile radio.
    "    const nameInput = document.getElementById('wizard-profile-name');",
    "    if(nameInput) nameInput.addEventListener('input', function() { s.profileName = this.value; });",
    "    const radios = document.querySelectorAll('input[name=\"baseProfile\"]');",
    "    for(const radio of radios) {",
    "      radio.addEventListener('change', function() { s.baseProfile = this.value; });",
    "    }",

    // Step 2: strategy radio and the chosen strategy's fields. A radio's change draws the fields of the strategy it chooses in their container from the wizard's
    // state and binds them, the radios standing as they are, so the radio a key or a click chose keeps the focus.
    "    const stratRadios = document.querySelectorAll('input[name=\"strategy\"]');",
    "    for(const stratRadio of stratRadios) {",
    "      stratRadio.addEventListener('change', function() {",
    "        s.strategy = this.value;",
    "        const fields = document.getElementById('wizard-strategy-fields');",
    "        fields.innerHTML = strategyFieldsHtml(s);",
    "        bindStrategyFields(fields);",
    "      });",
    "    }",
    "    const strategyFields = document.getElementById('wizard-strategy-fields');",
    "    if(strategyFields) bindStrategyFields(strategyFields);",

    // Step 3: flag checkboxes and text selector inputs. Text fields bind by their data-field-id into fieldValues.
    "    const flagCbs = document.querySelectorAll('input[name^=\"flag-\"]');",
    "    for(const flagCb of flagCbs) {",
    "      flagCb.addEventListener('change', function() {",
    "        const flagName = this.name.replace('flag-', '');",
    "        if(this.checked) { s.flags[flagName] = true; } else { delete s.flags[flagName]; }",
    "      });",
    "    }",
    "    const fieldInputs = document.querySelectorAll('.wizard-field-input[data-field-id]');",
    "    for(const fieldInput of fieldInputs) {",
    "      fieldInput.addEventListener('input', function() { s.fieldValues[this.getAttribute('data-field-id')] = this.value; });",
    "    }",

    // Step 4: add-domain button and each domain row, bound through bindDomainRow, which addWizardDomain calls for the row it adds.
    "    const addDomainBtn = document.getElementById('wizard-add-domain-btn');",
    "    if(addDomainBtn) addDomainBtn.addEventListener('click', addWizardDomain);",
    "    for(const [ idx, row ] of document.querySelectorAll('.wizard-domain-row').entries()) bindDomainRow(row, idx);",

    // Step 5: description textarea.
    "    const descInput = document.getElementById('wizard-description');",
    "    if(descInput) descInput.addEventListener('input', function() { s.description = this.value; });",
    "  }",

    // The chosen strategy's fields as step 2 draws them in their container, read from the wizard's state, so a strategy switched away and back shows the values
    // typed before. A strategy with no fields draws nothing.
    "  function strategyFieldsHtml(s) {",
    "    const currentStrat = window.__wizardStrategies.find((st) => st.id === s.strategy);",
    "    if(!currentStrat || (currentStrat.fields.length === 0)) return '';",
    "    let html = '<hr style=\"border: none; border-top: 1px solid var(--border-default); margin: 16px 0;\">';",
    "    for(const f of currentStrat.fields) {",
    "      if(f.type === 'text') {",
    "        const val = escapeHtml(s.strategyFields[f.id] || '');",
    "        const optLabel = f.required ? '' : ' <span style=\"color: var(--text-muted);\">(optional)</span>';",
    "        html += '<div class=\"field-group\">';",
    "        html += '<label class=\"wizard-label\" for=\"wizard-sf-' + f.id + '\">' + f.label + optLabel + '</label>';",
    "        html += '<input type=\"text\" id=\"wizard-sf-' + f.id + '\" data-field=\"' + f.id + '\" value=\"' + val + '\"';",
    "        if(f.placeholder) html += ' placeholder=\"' + escapeHtml(f.placeholder) + '\"';",
    "        html += '>';",
    "        if(f.hint) html += '<div class=\"field-hint\">' + f.hint + '</div>';",
    "        html += '</div>';",
    "      } else if(f.type === 'boolean') {",
    "        const boolChecked = s.strategyFields[f.id] ? ' checked' : '';",
    "        html += '<label class=\"wizard-flag\">';",
    "        html += '<input type=\"checkbox\" data-field=\"' + f.id + '\"' + boolChecked + '>';",
    "        html += '<div><div class=\"wizard-flag-label\">' + f.label + '</div>';",
    "        if(f.hint) html += '<div class=\"wizard-flag-desc\">' + f.hint + '</div>';",
    "        html += '</div></label>';",
    "      }",
    "    }",
    "    return html;",
    "  }",

    // Bind the strategy fields a container holds, text and boolean alike by their data-field attribute, to the wizard's strategy field values.
    "  function bindStrategyFields(container) {",
    "    const s = profileWizard.state;",
    "    for(const sfTextInput of container.querySelectorAll('input[type=\"text\"][data-field]')) {",
    "      sfTextInput.addEventListener('input', function() { s.strategyFields[this.getAttribute('data-field')] = this.value; });",
    "    }",
    "    for(const sfCheckInput of container.querySelectorAll('input[type=\"checkbox\"][data-field]')) {",
    "      sfCheckInput.addEventListener('change', function() {",
    "        if(this.checked) { s.strategyFields[this.getAttribute('data-field')] = true; }",
    "        else { delete s.strategyFields[this.getAttribute('data-field')]; }",
    "      });",
    "    }",
    "  }",

    // One domain row of step 4, its inputs holding the domain's values.
    "  function domainRowHtml(d, di) {",
    "    let html = '<div class=\"wizard-domain-row\" data-domain-idx=\"' + di + '\">';",
    "    html += '<div class=\"field-group\">';",
    "    html += '<label class=\"wizard-label\">Domain</label>';",
    "    html += '<input type=\"text\" class=\"domain-input\" value=\"' + escapeHtml(d.domain) + '\" placeholder=\"e.g., watch.sling.com\">';",
    "    html += '</div>';",
    "    html += '<div class=\"field-group\">';",
    "    html += '<label class=\"wizard-label\">Service Name</label>';",
    "    html += '<input type=\"text\" class=\"provider-input\" value=\"' + escapeHtml(d.service) + '\" placeholder=\"e.g., Sling TV\">';",
    "    html += '</div>';",
    "    html += '<div class=\"field-group\">';",
    "    html += '<label class=\"wizard-label\">Service Tag <span style=\"color: var(--text-muted);\">(auto-filled)</span></label>';",
    "    html += '<input type=\"text\" class=\"provider-tag-input\" value=\"' + escapeHtml(d.serviceTag) + '\" placeholder=\"auto-generated\">';",
    "    html += '<div class=\"field-hint\">Identifier for the service on your list. Auto-generated from the service name.</div>';",
    "    html += '</div>';",
    "    html += '<div class=\"field-group\">';",
    "    html += '<label class=\"wizard-label\">Icon Address <span style=\"color: var(--text-muted);\">(optional)</span></label>';",
    "    html += '<input type=\"text\" class=\"icon-url-input\" value=\"' + escapeHtml(d.iconUrl) + '\" placeholder=\"e.g., https://example.com/icon.png\">';",
    "    html += '<div class=\"field-hint\">The address of an icon for the service, which PrismCast shows in place of guessing one from the domain.</div>';",
    "    html += '</div>';",
    "    return html + '</div>';",
    "  }",

    // Bind a domain row's inputs to the domain at its index in the wizard's state, the service name filling in the service tag as it is typed.
    "  function bindDomainRow(row, idx) {",
    "    const s = profileWizard.state;",
    "    const tagInput = row.querySelector('.provider-tag-input');",
    "    row.querySelector('.domain-input').addEventListener('input', function() { s.domains[idx].domain = this.value; });",
    "    row.querySelector('.provider-input').addEventListener('input', function() {",
    "      s.domains[idx].service = this.value;",
    "      const tag = autoServiceTag(this.value);",
    "      s.domains[idx].serviceTag = tag;",
    "      tagInput.value = tag;",
    "    });",
    "    tagInput.addEventListener('input', function() { s.domains[idx].serviceTag = this.value; });",
    "    row.querySelector('.icon-url-input').addEventListener('input', function() { s.domains[idx].iconUrl = this.value; });",
    "  }",

    // Validate the current profile wizard step. Returns an error message or empty string if valid.
    "  function validateProfileStep(step) {",
    "    const s = profileWizard.state;",
    "    if(step === 1) {",
    "      if(!s.editMode) {",
    "        if(!s.profileName.trim()) return 'Profile name is required.';",
    "        if(!/^[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$/.test(s.profileName))",
    "          return 'Must start with a letter, contain only letters, numbers, and hyphens, and not end with a hyphen.';",
    "        if(s.profileName.length > 50) return 'Profile name must be 50 characters or less.';",
    "      }",
    "      if(!s.baseProfile) return 'Select a base profile.';",
    "    }",
    "    if(step === 2) {",
    "      const valStrat = window.__wizardStrategies.find((st) => st.id === s.strategy);",
    "      if(valStrat) {",
    "        for(const vf of valStrat.fields) {",
    "          if(vf.required && (vf.type === 'text') && !(s.strategyFields[vf.id] || '').trim()) {",
    "            return vf.label.replace(/ \\(CSS\\)/, '') + ' is required for the ' + valStrat.name + ' strategy.';",
    "          }",
    "        }",
    "      }",
    "    }",
    "    if(step === 4) {",
    "      const hasDomain = s.domains.some((d) => d.domain.trim());",
    "      if(!hasDomain) return 'At least one domain is required.';",
    "    }",
    "    return '';",
    "  }",

    // Open the profile builder wizard and reset state for a new profile.
    "  window.openWizard = (opener) => {",
    "    profileWizard.state = {",
    "      baseProfile: '', baseProfileFields: {}, description: '',",
    "      domains: [{ config: {}, domain: '', iconUrl: '', service: '', serviceTag: '' }], editKey: null, editMode: false,",
    "      fieldValues: {}, flags: {}, profileName: '', strategy: 'none', strategyFields: {}",
    "    };",
    "    profileWizard.open({ opener, title: 'New Service Profile' });",
    "  };",

    // Add another domain row to step 4: the new domain's row goes in ahead of the add button and binds its own inputs, so the button and the rows before it stand
    // as they are, and the button keeps the focus its press left on it.
    "  function addWizardDomain() {",
    "    const domains = profileWizard.state.domains;",
    "    domains.push({ config: {}, domain: '', iconUrl: '', service: '', serviceTag: '' });",
    "    const addDomainBtn = document.getElementById('wizard-add-domain-btn');",
    "    addDomainBtn.insertAdjacentHTML('beforebegin', domainRowHtml(domains.at(-1), domains.length - 1));",
    "    bindDomainRow(addDomainBtn.previousElementSibling, domains.length - 1);",
    "  }",

    // Save the profile to the server. Concurrent edits of the same profile resolve last-save-wins: the rebuild starts from the snapshot fetched when the wizard opened,
    // matching the server's whole-replace semantics. The profile is a copy of the full fetched profile (empty for a new one) with only the wizard's rendered vocabulary
    // deleted and re-applied, so every field the wizard does not render round-trips unchanged while a cleared rendered field is a real deletion. The server
    // replaces the whole profile and drops a retired flag that passes through here, and any other field outside the SiteProfile allowlist surfaces as an explicit
    // validation error rather than a silent one.
    "  window.saveProfile = async (andTest) => {",
    "    const s = profileWizard.state;",
    // The wizard's rendered vocabulary: every field id it renders plus the structural keys it owns. Deleting these from the base copy is what makes a cleared field a
    // deletion; everything else in the copy is preserved verbatim.
    "    const vocabulary = window.__wizardFields.map((f) => f.id).concat(['extends', 'description', 'channelSelection']);",
    "    const profile = Object.assign({}, s.baseProfileFields || {});",
    "    for(const vk of vocabulary) { delete profile[vk]; }",
    "    profile.extends = s.baseProfile;",
    // Rebuild channelSelection rather than dropping it: preserve the base's unrendered sub-fields (listSelector, scrollSelector, scrollTarget) by starting from a copy
    // and removing only the CHOSEN strategy's rendered field ids. A strategy switch leaves no stale rendered value behind only because every wizard strategy renders
    // the same field ids (WIZARD_STRATEGIES in routes/config/services.ts)...a strategy with a field id the others lack would carry that value across a switch. When
    // the strategy is 'none' no channelSelection key is written at all - the sub-fields configure a strategy the user just removed.
    "    if(s.strategy !== 'none') {",
    "      const saveStrat = window.__wizardStrategies.find((st) => st.id === s.strategy);",
    "      const cs = Object.assign({}, (s.baseProfileFields && s.baseProfileFields.channelSelection) || {});",
    "      if(saveStrat) { for(const rf of saveStrat.fields) { delete cs[rf.id]; } }",
    "      cs.strategy = s.strategy;",
    "      if(saveStrat) {",
    "        for(const sf of saveStrat.fields) {",
    "          const sfVal = s.strategyFields[sf.id];",
    "          if(sf.type === 'text' && sfVal) { cs[sf.id] = sfVal; }",
    "          else if(sf.type === 'boolean' && sfVal) { cs[sf.id] = true; }",
    "        }",
    "      }",
    "      profile.channelSelection = cs;",
    "    }",
    // Re-apply the rendered profile fields: boolean flags that are set, text selectors that are non-empty. A cleared text field or an unchecked flag simply is not
    // re-added, which - because the vocabulary was deleted above - deletes it from the round-tripped profile.
    "    for(const f of window.__wizardFields) {",
    "      if(f.type === 'boolean') { if(s.flags[f.id]) profile[f.id] = true; }",
    "      else { const tv = (s.fieldValues[f.id] || '').trim(); if(tv) profile[f.id] = tv; }",
    "    }",
    "    if(s.description) profile.description = s.description;",
    // Each domain entry preserves its full raw config (unrendered fields survive), then re-applies the profile key and the rendered iconUrl/service/serviceTag - deleting
    // them when the inputs are cleared. A row whose domain string was edited carries its config to the new domain key (rename semantics).
    "    const domains = {};",
    "    for(const d of s.domains) {",
    "      if(d.domain.trim()) {",
    "        const entry = Object.assign({}, d.config || {});",
    "        entry.profile = s.profileName;",
    "        if(d.service.trim()) entry.service = d.service.trim(); else delete entry.service;",
    "        if(d.serviceTag.trim()) entry.serviceTag = d.serviceTag.trim(); else delete entry.serviceTag;",
    "        if(d.iconUrl.trim()) entry.iconUrl = d.iconUrl.trim(); else delete entry.iconUrl;",
    "        domains[d.domain.trim()] = entry;",
    "      }",
    "    }",
    "    const body = { domains: domains, key: s.profileName, profile: profile };",
    "    await saveThroughServicesQueue({",
    "      fail: (err) => {",
    "        console.error('Profile save request failed.', err);",
    "        profileWizard.setError('Request failed.');",
    "      },",
    "      land: (data) => {",
    "        profileWizard.close();",
    "        applyProfilePanel(data);",
    "        if(andTest && s.domains[0] && s.domains[0].domain) {",
    "          startProfileTest(s.domains[0].domain);",
    "        }",
    "      },",
    "      post: (options) => fetch('/config/profiles', {",
    "        body: JSON.stringify(body),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST',",
    "        ...options",
    "      }).then((res) => res.json()),",
    "      refuse: (data) => { profileWizard.setError(extractErrorMessage(data, 'Failed to save profile.')); }",
    "    });",
    "  };",

    // Test flow: open a browser to a URL with the profile applied and allow selector checking.
    "  let testSelectors = {};",

    // Start a profile test by opening the browser to a URL.
    "  window.startProfileTest = async (url) => {",
    "    const s = profileWizard.state;",
    "    testSelectors = {};",
    "    if(s.strategy !== 'none' && s.strategyFields.matchSelector) testSelectors.matchSelector = s.strategyFields.matchSelector;",
    "    if(s.strategyFields.playSelector) testSelectors.playSelector = s.strategyFields.playSelector;",
    "    if(s.fieldValues.hideSelector) testSelectors.hideSelector = s.fieldValues.hideSelector;",
    "    if(s.fieldValues.dismissSelector) testSelectors.dismissSelector = s.fieldValues.dismissSelector;",
    "    const testUrl = url.includes('://') ? url : 'https://' + url;",
    "    try {",
    "      const res = await fetch('/config/profiles/test', {",
    "        body: JSON.stringify({ url: testUrl }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      if(data.success) {",
    "        window.modalDialog.open(document.getElementById('test-modal'));",
    "        document.getElementById('test-selector-results').style.display = 'none';",
    "        document.getElementById('test-check-btn').style.display = ",
    "          Object.keys(testSelectors).length > 0 ? '' : 'none';",
    "      } else {",
    "        showToast('Failed to start test: ' + extractErrorMessage(data, 'Unknown error.'), 'error');",
    "      }",
    "    } catch(e) { console.error('Profile test failed to start.', e); showToast('Failed to start test.', 'error'); }",
    "  };",

    // Check CSS selectors against the live page.
    "  window.checkSelectors = async () => {",
    "    if(Object.keys(testSelectors).length === 0) return;",
    "    try {",
    "      const res = await fetch('/config/profiles/test/check', {",
    "        body: JSON.stringify({ selectors: testSelectors }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      const resultsDiv = document.getElementById('test-selector-results');",
    "      if(!data.success || !data.results) {",
    "        resultsDiv.innerHTML = '<p style=\"color: var(--status-error-text);\">Check failed.</p>';",
    "        resultsDiv.style.display = 'block';",
    "        return;",
    "      }",
    "      let html = '<table style=\"width: 100%; font-size: 13px; margin: 12px 0;\">';",
    "      const names = Object.keys(data.results);",
    "      for(const name of names) {",
    "        const r = data.results[name];",
    "        const color = r.valid && r.count > 0 ? 'var(--status-success-text)' : 'var(--status-error-text)';",
    "        const text = !r.valid ? 'Invalid selector' : r.count + ' element(s)';",
    "        html += '<tr><td style=\"padding: 4px 8px;\">' + escapeHtml(name) + '</td>';",
    "        html += '<td style=\"padding: 4px 8px; color: ' + color + ';\">' + text + '</td></tr>';",
    "      }",
    "      html += '</table>';",
    "      resultsDiv.innerHTML = html;",
    "      resultsDiv.style.display = 'block';",
    "    } catch(e) {",
    "      console.error('Selector check request failed.', e);",
    "      const resultsDiv = document.getElementById('test-selector-results');",
    "      resultsDiv.innerHTML = '<p style=\"color: var(--status-error-text);\">Check request failed.</p>';",
    "      resultsDiv.style.display = 'block';",
    "    }",
    "  };",

    // End the test flow and close the test dialog.
    "  window.endProfileTest = async () => {",
    "    try {",
    "      const res = await fetch('/config/profiles/test/done', { method: 'POST' });",
    "      const data = await res.json();",
    "      window.modalDialog.close(document.getElementById('test-modal'));",
    "      applyProfilePanel(data);",
    "    } catch(err) {",
    "      console.error('Profile test end request failed.', err);",
    "      window.modalDialog.close(document.getElementById('test-modal'));",
    "    }",
    "  };",

    // Read embedded JSON data for the browse modal. Service list and guide URLs are embedded server-side. Channel state (lineup matching) is provided by
    // the annotated discovery response, not by embedded data.
    "  let browseServices = [];",
    "  let browseGuideUrls = {};",
    "  try {",
    "    const pEl = document.getElementById('browse-services-data');",
    "    if(pEl) browseServices = JSON.parse(pEl.textContent || '[]');",
    "    const gEl = document.getElementById('browse-guide-urls-data');",
    "    if(gEl) browseGuideUrls = JSON.parse(gEl.textContent || '{}');",
    "  } catch(e) { console.warn('Embedded browse services data failed to parse.', e); }",

    // Browse Channels wizard. Steps: Service (picker grid) and Channels (discovery + channel list). Uses the shared wizard controller for step navigation
    // and indicator updates. The state object tracks the selected service slug and label, and the filtered service list for the current session. The channel
    // list belongs to the service picked on the first step, which going back clears, so the wizard forgets its second step on the way back and its marker waits
    // for the next pick.
    "  const browseWizard = createWizardController({",
    "    contentId: 'browse-content',",
    "    forgetsOnBack: true,",
    "    modalId: 'browse-modal',",
    "    onRender: renderBrowseStep,",
    "    onValidate: (step) => (step === 1 && !browseWizard.state.slug) ? 'Select a service.' : '',",
    "    titleId: 'browse-title'",
    "  });",

    // Open the browse modal. If only one service is available (or on the list), skip step 1 and open directly on step 2 with the service pre-selected.
    "  window.openBrowseModal = (opener) => {",

    // Determine which services to show: the ones the service list last accepted names, read from the configuration script's record, as the Setup Wizard reads it. The
    // reader is the configuration script's, reached through window because each page script keeps its own scope, and a page without that script reads as no list.
    "    const savedOrder = window.readSavedServiceOrder ? window.readSavedServiceOrder() : [];",
    "    let available = browseServices.filter((p) => savedOrder.includes(p.slug));",

    // If no discoverable services match the list, show all services.
    "    if(available.length === 0) available = browseServices;",

    // If exactly one service is available, skip the picker and go straight to channel discovery on step 2.
    "    if(available.length === 1) {",
    "      browseWizard.state = { available: available, label: available[0].label, slug: available[0].slug };",
    "      browseWizard.open({ highestStep: 2, opener, step: 2 });",
    "      return;",
    "    }",

    "    browseWizard.state = { available: available, label: null, slug: null };",
    "    browseWizard.open({ opener });",
    "  };",

    // Select a service from the picker grid and advance to step 2.
    "  function selectBrowseService(slug, label) {",
    "    browseWizard.state.slug = slug;",
    "    browseWizard.state.label = label;",
    "    browseWizard.next();",
    "  }",

    // Render the current browse step. Step 1: service picker grid. Step 2: channel discovery and list.
    "  function renderBrowseStep(step) {",
    "    const content = document.getElementById('browse-content');",

    // Show/hide navigation buttons. Back is only available on step 2 when there are multiple services.
    "    if(step > 1 && browseWizard.state.available.length > 1) { browseWizard.show('browse-back'); }",
    "    else { browseWizard.hide('browse-back'); }",

    // Reset title and apply button on each render.
    "    browseWizard.setTitle('Browse Channels');",
    "    browseWizard.hide('browse-add-btn');",

    // Step 1: Service picker grid. Clear the service selection so the user must pick again (prevents the step indicator from jumping to step 2 with a stale
    // service after navigating back), and the login card's service with it, since the picker replaces the card and a login check must not draw over the grid.
    "    if(step === 1) {",
    "      browseWizard.state.slug = null;",
    "      browseWizard.state.label = null;",
    "      browseWizard.state.loginCardSlug = null;",
    "      const available = browseWizard.state.available;",
    "      let html = '<p class=\"wizard-hint\">Select a service to see its available channels.</p>';",
    "      html += '<div class=\"wizard-provider-grid\">';",
    "      for(const p of available) {",
    "        html += '<button type=\"button\" class=\"wizard-provider-card\" data-slug=\"' + escapeHtml(p.slug) + '\" data-label=\"' + escapeHtml(p.label) + '\">';",
    // serviceIconHtml escapes its name argument internally through the shared escapeHtml SSOT, so the label is passed raw here; escaping it again would double-encode.
    "        html += serviceIconHtml(p.domain, p.label, 'provider-icon', 'provider-icon-text', 'both', p.iconUrl || '');",
    "        html += '</button>';",
    "      }",
    "      html += '</div>';",
    "      content.innerHTML = html;",

    // Attach click handlers to service cards programmatically. The handler reads slug and label from data attributes, avoiding inline onclick and global scope.
    // Each card is a button, so a key picks it as a click does, and a dialog opening on this step gives its first card the focus.
    "      const cards = content.querySelectorAll('.wizard-provider-card');",
    "      for(const card of cards) {",
    "        card.addEventListener('click', function() {",
    "          selectBrowseService(this.getAttribute('data-slug'), this.getAttribute('data-label'));",
    "        });",
    "      }",
    "      return;",
    "    }",

    // Step 2: Fetch discovered channels and render the channel list.
    "    loadBrowseChannels(browseWizard.state.slug, browseWizard.state.label, false);",
    "  }",

    // Read a service's channels from the service endpoint into step 2, under a spinner. A refresh reads the guide whatever the server holds, which is how Check
    // again reads a service the server answered as needing a login. An answer that lands after the user picked another service is dropped, an empty answer
    // carrying the login header renders the login card, and every other answer renders the channel list. The spinner and the error each replace any login card,
    // so each clears the card's service, and a login check that answers while the read runs leaves the view to the read.
    "  function loadBrowseChannels(slug, label, refresh) {",
    "    browseWizard.state.loginCardSlug = null;",
    "    const content = document.getElementById('browse-content');",
    "    content.innerHTML = '<div class=\"wizard-spinner\">Discovering channels from ' + escapeHtml(label) + '...</div>';",
    "    (async () => {",
    "      try {",
    "        const r = await fetch('/services/' + encodeURIComponent(slug) + '/channels?lineup=true' + (refresh ? '&refresh=true' : ''));",
    "        if(!r.ok) { const d = await r.json(); throw new Error(extractErrorMessage(d, 'Discovery failed.')); }",
    "        const channels = await r.json();",
    "        if(browseWizard.state.slug !== slug) return;",
    "        if((r.headers.get(LOGIN_STATUS_HEADER) === LOGIN_NEEDED) && (channels.length === 0)) {",
    "          renderBrowseLoginNeeded(slug, label);",
    "          return;",
    "        }",
    "        renderBrowseChannelList(channels, slug, label);",
    "      } catch(err) {",
    "        console.error('Channel discovery request failed.', err);",
    "        if(browseWizard.state.slug !== slug) return;",
    "        browseWizard.state.loginCardSlug = null;",
    "        content.innerHTML = '<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">Could not discover channels.</div>' +",
    "          escapeHtml(err.message || 'Check that the browser is running and you are logged in to ' + label + '.') + '</div>';",
    "      }",
    "    })();",
    "  }",

    // Render the login card for a service the server answered as needing a login. Log in carries the login alert's own action and the service's slug, so the
    // project-wide dispatcher opens the same login window the alert does, and Check again reads the guide anyway through a refresh. The card's service is
    // recorded on the wizard's state, which the controller resets on close, and every render of the window's content other than the card and the check's
    // Checking, which stands in the card's place, clears it. So the service's login check reaches the card only while the window shows the card or its
    // Checking, and a read answering after another read drew the card leaves no record under its own answer. The card draws outside the controller's render,
    // so it places a lost focus itself, which leaves alone a login box served above the window.
    "  function renderBrowseLoginNeeded(slug, label) {",
    "    browseWizard.state.loginCardSlug = slug;",
    "    document.getElementById('browse-content').innerHTML =",
    "      '<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">' + escapeHtml(label) + ' needs a login.</div>' +",
    "      '<div class=\"wizard-step-centered-compact\">' +",
    "      '<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"" + ACTIONS.startServiceLogin + "\" data-service=\"' + escapeHtml(slug) + '\">' +",
    "      'Log in</button> ' +",
    "      '<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"" + ACTIONS.checkBrowseAgain + "\">Check again</button></div></div>';",
    "    window.modalDialog.focusContent(document.getElementById('browse-modal'));",
    "  }",

    // Follow the login check of the service whose login card the window shows, rather than the login box closing: every way a login ends runs that check,
    // and its verdict is the one answer to whether the login worked. The status script hands each of the check's views here, and also word that a check whose
    // Checking the page held ended while the page was away. An update for another service, or one that lands while the window shows neither the card nor its
    // Checking, changes nothing. Checking replaces the card with the check's own text, a verdict other than confirmed puts the card back, and a confirmed login
    // or an ended check reads the channels, so the server's answer, the list or the card, decides what the window shows. The read asks without a refresh: the
    // server normally answers from the read the check just made, and reads the guide again only when the provider did not keep that read as a complete lineup,
    // or the browser relaunched between the check and the read.
    "  function updateBrowseLoginCard(update) {",
    "    if(update.service !== browseWizard.state.loginCardSlug) return;",
    "    switch(update.state) {",
    "      case 'checking':",
    "        document.getElementById('browse-content').innerHTML = '<div class=\"wizard-spinner\">' + escapeHtml(update.message) + '</div>';",
    "        break;",
    "      case 'confirmed':",
    "      case 'ended':",
    "        loadBrowseChannels(update.service, browseWizard.state.label, false);",
    "        break;",
    "      default:",
    "        renderBrowseLoginNeeded(update.service, browseWizard.state.label);",
    "    }",
    "  }",
    "  window.updateBrowseLoginCard = updateBrowseLoginCard;",

    // The browse search compares in the form every layer compares channel names in, shipped through toString() so the two cannot drift apart.
    "  const normalizeChannelName = " + normalizeChannelName.toString() + ";",

    // Render the channel list with three-state checkboxes. Each discovered channel carries an optional lineup field from the server's annotation layer.
    // When lineup is present but the entry is disabled, the channel is "disabled" regardless of currentTag. Otherwise, when lineup.currentTag matches the
    // browsed service slug, the channel is "current" (checked); when it differs, the channel is "switch" (indeterminate). When lineup is absent, the
    // channel is "new" (empty). The list and the empty answer each take any login card's place, so the card's service is cleared first. Each draws once the
    // read answers, outside the controller's render, so each places the focus the picked card or Check again took with it.
    "  function renderBrowseChannelList(channels, slug, label) {",
    "    browseWizard.state.loginCardSlug = null;",
    "    if(!channels || channels.length === 0) {",
    "      document.getElementById('browse-content').innerHTML =",
    "        '<div class=\"wizard-empty\"><div class=\"wizard-empty-title\">No channels found.</div>' +",
    "        'Make sure you are logged in to ' + escapeHtml(label) + ' in the browser.</div>';",
    "      window.modalDialog.focusContent(document.getElementById('browse-modal'));",
    "      return;",
    "    }",

    // Build the channel list HTML with hint, legend, search filter, and three-state checkboxes.
    "    let html = '';",
    "    html += '<p class=\"wizard-hint\">Check to add this service as a source. Uncheck to turn that source off. Changes take effect when you click Apply.</p>';",
    "    html += '<div class=\"browse-toolbar\">';",
    "    html += '<label class=\"browse-select-all\">';",
    "    html += '<input type=\"checkbox\" id=\"browse-select-all-cb\">';",
    "    html += 'Select All</label>';",
    "    html += '<input type=\"text\" class=\"browse-search\" id=\"browse-search\" placeholder=\"Filter channels...\">';",
    "    html += '</div>';",
    "    html += '<div class=\"browse-legend\">';",
    "    html += '<span class=\"browse-legend-item\"><input type=\"checkbox\" disabled> New channel</span>';",
    "    html += '<span class=\"browse-legend-item\"><input type=\"checkbox\" class=\"browse-legend-indeterminate\" disabled> On another service</span>';",
    "    html += '<span class=\"browse-legend-item\"><input type=\"checkbox\" checked disabled> Uses this service</span>';",
    "    html += '</div>';",
    "    html += '<div class=\"browse-channel-list\" id=\"browse-channel-list\">';",

    // Render each discovered channel. The lineup field from the server annotation determines the checkbox state.
    "    for(const ch of channels) {",
    "      const lu = ch.lineup;",

    // Determine the channel's state from the server-provided lineup annotation: new (no lineup data), disabled (predefined but disabled), switch (exists on a different
    // service, or on none it can tune while every source is off), or current (already using this service). An empty currentService is the server saying nothing is
    // eligible.
    "      let state = 'new';",
    "      let stateLabel = '';",
    "      if(lu) {",
    "        if(!lu.enabled) {",
    "          state = 'disabled';",
    "          stateLabel = 'Disabled';",
    "        } else if(lu.currentTag === slug) {",
    "          state = 'current';",
    "          stateLabel = lu.source === 'predefined' ? 'Predefined' : 'User channel';",
    "        } else {",
    "          state = 'switch';",
    "          stateLabel = lu.currentService ? 'via ' + lu.currentService : 'No available sources';",
    "        }",
    "      }",

    "      const itemClass = 'browse-channel-item browse-state-' + state;",
    "      const searchName = normalizeChannelName((lu && lu.displayName) ? lu.displayName : ch.name);",
    "      html += '<label class=\"' + itemClass + '\" data-name=\"' + escapeHtml(searchName) + '\">';",

    // Checkbox with data attributes for state tracking and submission.
    "      html += '<input type=\"checkbox\" class=\"browse-channel-cb\"';",
    "      html += ' data-name=\"' + escapeHtml(ch.name) + '\"';",
    "      html += ' data-selector=\"' + escapeHtml(ch.channelSelector) + '\"';",
    "      html += ' data-original=\"' + state + '\"';",
    "      if(lu) html += ' data-canonical=\"' + escapeHtml(lu.canonicalKey) + '\" data-has-alternatives=\"' + (lu.hasAlternatives ? 'true' : 'false') + '\"';",
    "      if(ch.stationId) html += ' data-station-id=\"' + escapeHtml(ch.stationId) + '\"';",
    "      if(state === 'current') html += ' checked';",
    "      html += '>';",

    // Channel name with optional logo and affiliate. When the channel matches a lineup entry, use the predefined display name so the browse modal shows the
    // same names as the channels table. For new channels (no lineup match), use the raw discovery name.
    "      const channelName = (lu && lu.displayName) ? lu.displayName : ch.name;",
    "      html += '<span class=\"browse-channel-name\">';",
    // channelDisplayHtml escapes its name argument internally, so channelName is passed raw; escaping it here too would double-encode.
    "      html += channelDisplayHtml(lu ? lu.logoUrl || '' : '', channelName, 'browse-channel-logo', 'browse-channel-text', 'both');",
    "      if(ch.affiliate) html += ' <span class=\"browse-affiliate\">(' + escapeHtml(ch.affiliate) + ')</span>';",
    "      html += '</span>';",

    // Right side: state label and tier badge.
    "      html += '<span class=\"browse-channel-meta\">';",
    "      if(stateLabel) html += '<span class=\"browse-state-label\">' + escapeHtml(stateLabel) + '</span>';",
    "      if(ch.tier === 'free') html += FREE_TIER_BADGE;",
    "      html += '</span>';",

    "      html += '</label>';",
    "    }",

    "    html += '</div>';",
    "    document.getElementById('browse-content').innerHTML = html;",
    "    browseWizard.setTitle('Browse Channels <span class=\"browse-header-count\">(' + escapeHtml(label) + ' \\u2014 ' + channels.length + ' channels)</span>');",

    // Set indeterminate state on checkboxes for channels that exist via a different service. The indeterminate property cannot be set via HTML attributes -
    // it must be set via JavaScript after the elements are in the DOM.
    "    const switchCbs = document.querySelectorAll('.browse-channel-cb[data-original=\"switch\"]');",
    "    for(const sc of switchCbs) sc.indeterminate = true;",

    // Set the legend's indeterminate checkbox visual.
    "    const legendInd = document.querySelector('.browse-legend-indeterminate');",
    "    if(legendInd) legendInd.indeterminate = true;",

    // Attach event handlers programmatically to keep them scoped to the IIFE closure.
    "    const selectAllCb = document.getElementById('browse-select-all-cb');",
    "    if(selectAllCb) selectAllCb.addEventListener('change', function() { toggleBrowseSelectAll(this.checked); });",
    "    const searchInput = document.getElementById('browse-search');",
    "    if(searchInput) searchInput.addEventListener('input', filterBrowseChannels);",
    "    const channelCbs = document.querySelectorAll('.browse-channel-cb');",
    "    for(const cb of channelCbs) {",
    "      cb.addEventListener('change', function() { onBrowseCheckboxChange(this); });",
    "    }",

    // Show the apply button and update counts.
    "    browseWizard.show('browse-add-btn');",
    "    updateBrowseCount();",
    "    window.modalDialog.focusContent(document.getElementById('browse-modal'));",
    "  }",

    /* Set one box and every box of its channel. A channel with several selectors on the service shows a row for each, and the server applies a service's change to the
     * whole channel, so the rows move together rather than one reading off while another reads on until the modal reopens. On uncheck, the visual depends on the
     * channel's state: switch channels restore to indeterminate (they arrived that way). Current channels show indeterminate if alternatives exist (channel persists
     * elsewhere) or empty if not (channel will be deleted). New and disabled channels stay empty on uncheck.
     */
    "  function setBrowseChannel(cb, checked) {",
    "    const canonical = cb.getAttribute('data-canonical');",
    "    const boxes = canonical ? Array.from(document.querySelectorAll('.browse-channel-cb')).filter((box) => box.getAttribute('data-canonical') === canonical) : [cb];",
    "    for(const box of boxes) {",
    "      const original = box.getAttribute('data-original');",
    "      const hasAlt = box.getAttribute('data-has-alternatives') === 'true';",
    "      box.checked = checked;",
    "      box.indeterminate = !checked && ((original === 'switch') || ((original === 'current') && hasAlt));",
    "    }",
    "  }",

    // Read one box per channel among the rows a filter leaves showing, because what a press counts and sends is a channel's change, which its rows share.
    "  function shownBrowseChannels() {",
    "    const seen = new Set();",
    "    return Array.from(document.querySelectorAll('.browse-channel-cb')).filter((cb) => {",
    "      if(cb.closest('.browse-channel-item')?.style.display === 'none') return false;",
    "      const canonical = cb.getAttribute('data-canonical');",
    "      if(!canonical) return true;",
    "      if(seen.has(canonical)) return false;",
    "      seen.add(canonical);",
    "      return true;",
    "    });",
    "  }",

    // Handle a box's change.
    "  function onBrowseCheckboxChange(cb) {",
    "    setBrowseChannel(cb, cb.checked);",
    "    updateBrowseCount();",
    "  }",

    // Set every channel showing. An uncheck that would turn this service off for a channel asks first, since one click reaches every row and a list scrolled past shows
    // no sign of it. Declining leaves the rows alone, and the count's pass puts Select All back as they read it.
    "  function toggleBrowseSelectAll(checked) {",
    "    const shown = shownBrowseChannels();",
    "    if(!checked) {",
    "      const turningOff = shown.filter((cb) => (cb.getAttribute('data-original') === 'current') && cb.checked).length;",
    "      if((turningOff > 0) && !confirm('Turn this service off for ' + plural(turningOff, 'channel') + '?')) {",
    "        updateBrowseCount();",
    "        return;",
    "      }",
    "    }",
    "    for(const cb of shown) setBrowseChannel(cb, checked);",
    "    updateBrowseCount();",
    "  }",

    // Filter the channel list by search text. Hides rows whose channel name does not contain the search term, and the count follows, because a hidden row is not sent.
    "  function filterBrowseChannels() {",
    "    const query = normalizeChannelName(document.getElementById('browse-search').value || '');",
    "    const rows = document.querySelectorAll('.browse-channel-item');",
    "    for(const row of rows) {",
    "      const name = row.getAttribute('data-name') || '';",
    "      row.style.display = (!query || name.includes(query)) ? '' : 'none';",
    "    }",
    "    updateBrowseCount();",
    "  }",

    // Update the apply button text with categorized action counts. Computes add, turn-on and turn-off counts based on checkbox state vs data-original. An apply that is
    // out holds the button, because a box or a filter refreshing the count would otherwise wake it and let the same changes go twice.
    "  function updateBrowseCount() {",
    "    if(browseWizard.state.applying) return;",
    "    const shown = shownBrowseChannels();",
    "    let addCount = 0;",
    "    let turnOnCount = 0;",
    "    let turnOffCount = 0;",
    "    for(const cb of shown) {",
    "      const original = cb.getAttribute('data-original');",
    "      if((original === 'new' || original === 'disabled') && cb.checked) addCount++;",
    "      if(original === 'switch' && cb.checked && !cb.indeterminate) turnOnCount++;",
    "      if(original === 'current' && !cb.checked) turnOffCount++;",
    "    }",
    "    const btn = document.getElementById('browse-add-btn');",
    "    const total = addCount + turnOnCount + turnOffCount;",
    "    const parts = [];",
    "    if(addCount > 0) parts.push('add ' + addCount);",
    "    if(turnOnCount > 0) parts.push('turn on ' + turnOnCount);",
    "    if(turnOffCount > 0) parts.push('turn off ' + turnOffCount);",
    "    btn.textContent = total > 0 ? 'Apply (' + parts.join(', ') + ')' : 'Apply';",
    "    btn.disabled = total === 0;",

    // Update select-all checkbox state.
    "    const selectAll = document.getElementById('browse-select-all-cb');",
    "    if(selectAll) selectAll.checked = (shown.length > 0) && shown.every((cb) => cb.checked);",
    "  }",

    // Submit channel changes via the modify endpoint. Collects the applicable action for each channel showing by comparing its checked/indeterminate state to
    // data-original: add (new channels checked), enable (disabled channels checked), switch (channels on another service checked), or remove (current channels
    // unchecked). Each entry includes an action field so the server can handle them appropriately.
    "  window.submitBrowseChannels = () => {",
    "    const guideUrl = browseGuideUrls[browseWizard.state.slug] || '';",
    "    const entries = [];",
    "    for(const cb of shownBrowseChannels()) {",
    "      const original = cb.getAttribute('data-original');",
    "      let action = null;",
    "      if(original === 'new' && cb.checked) action = 'add';",
    "      if(original === 'disabled' && cb.checked) action = 'enable';",
    "      if(original === 'switch' && cb.checked && !cb.indeterminate) action = 'switch';",
    "      if(original === 'current' && !cb.checked) action = 'remove';",
    "      if(!action) continue;",
    "      const entry = {",
    "        action: action,",
    "        canonicalKey: cb.getAttribute('data-canonical') || '',",
    "        channelSelector: cb.getAttribute('data-selector'),",
    "        name: cb.getAttribute('data-name'),",
    "        serviceSlug: browseWizard.state.slug,",
    "        url: guideUrl",
    "      };",
    "      const sid = cb.getAttribute('data-station-id');",
    "      if(sid) entry.stationId = sid;",
    "      entries.push(entry);",
    "    }",
    "    if(entries.length === 0) return;",

    // Disable the button to prevent double submission.
    "    const btn = document.getElementById('browse-add-btn');",
    "    btn.disabled = true;",
    "    btn.textContent = 'Applying...';",
    "    browseWizard.state.applying = true;",

    "    (async () => {",
    "      try {",
    "        const res = await fetch('/config/channels/modify', {",
    "          body: JSON.stringify({ channels: entries }),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const data = await res.json();",
    "        if(data.success) {",
    "          browseWizard.close();",
    "          showToast(data.message || 'Channels updated.', 'success');",
    "          if(data.patch) { channelTable.applyPatch(data.patch); }",
    // The service list warning is the configuration script's, reached through window because each page script keeps its own scope.
    "          if(data.serviceWarning && window.showServiceOrderWarning) { window.showServiceOrderWarning(data.serviceWarning); }",
    "          if(data.persistenceWarning) { showToast(data.persistenceWarning, 'warning'); }",
    "        } else {",
    "          browseWizard.state.applying = false;",
    "          updateBrowseCount();",
    // The envelope composes a server exception's whole sentence, so a 500's answer shows as it stands and only a refusal takes the prefix.
    "          const reason = extractErrorMessage(data, 'Unknown error.');",
    "          showToast((res.status === 500) ? reason : ('Failed to apply the changes: ' + reason), 'error');",
    "        }",
    "      } catch(err) {",
    "        console.error('Browse channels request failed.', err);",
    "        browseWizard.state.applying = false;",
    "        updateBrowseCount();",
    "        showToast('Failed to apply the changes.', 'error');",
    "      }",
    "    })();",
    "  };",

    // Read embedded service data for the setup wizard. Each entry includes domain, iconUrl, displayName and tag from the server.
    "  let setupServices = [];",
    "  try {",
    "    const spEl = document.getElementById('setup-services-data');",
    "    if(spEl) setupServices = JSON.parse(spEl.textContent || '[]');",
    "  } catch(e) { console.warn('Embedded setup services data failed to parse.', e); }",

    // The wizard's list, which saves nothing until Next, and the rows as the server offered them, which an open with no saved list goes back to.
    "  const setupListRoot = document.getElementById('setup-service-list');",
    "  const setupList = setupListRoot ? createServiceList(setupListRoot, { onChange: () => {} }) : null;",
    "  const setupOffered = setupList ? setupList.order() : [];",

    // Validate the current setup step. Step 1 requires a service besides Channel Website, which is always on the list, and saves the whole list to the server
    // through the save queue, behind any list the Services tab still holds, so that list never lands after this one. The login steps walk the list less Channel
    // Website, which has no login, so their count is of the services the user has. A save that does not go through, refused, failed or discarded behind an
    // earlier failure, resolves to its reason, so the wizard stays on the step and shows it. A save the page going sent resolves to none, so the step shows no
    // reason and the wizard moves on, the list having gone on the page's last request. Returns a Promise that resolves to an error string or empty string. Step
    // 2+ always passes (no validation needed).
    "  async function validateSetupStep(step) {",
    "    if(step === 1) {",
    "      const services = setupList.order();",
    "      const selected = services.filter((tag) => tag !== '" + CHANNEL_WEBSITE_TAG + "');",
    "      if(selected.length === 0) return 'Select at least one service.';",
    "      setupWizard.state.selectedServices = selected;",
    "      setupWizard.state.authIndex = 0;",
    "      let reason = '';",
    "      await saveThroughServicesQueue({",
    "        fail: (e) => {",
    "          console.error('Service list save failed.', e);",
    "          reason = 'Failed to save your services.';",
    "        },",
    "        land: (result) => {",
    "          if(result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    // The step's save is the service list's save, so one that lands shows its list in the link, the rows and the Services tab, and applies the counts
    // it answers with, through the configuration script's own function, as that script's save does, whichever way the wizard is left afterward.
    "          if(window.applySavedServiceOrder) { window.applySavedServiceOrder(result); }",
    "        },",
    "        post: (options) => fetch('/config/service-order', {",
    "          body: JSON.stringify({ services }),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST',",
    "          ...options",
    "        }).then((res) => res.json()),",
    "        refuse: (result) => { reason = extractErrorMessage(result, 'Failed to save your services.'); },",
    "        savesList: true",
    "      });",
    "      return reason;",
    "    }",
    "    return '';",
    "  }",

    // Service Setup wizard. Uses the shared wizard controller for step navigation and indicator updates. The state object tracks selected services and
    // the current auth index for the sequential sign-in flow.
    "  const setupWizard = createWizardController({",
    "    contentId: 'setup-body',",
    "    errorId: 'setup-error',",
    "    modalId: 'setup-modal',",
    "    onClose: () => {",
    "      if(setupWizard.getStep() === 2) { fetch('/auth/done', { method: 'POST' }).catch((err) => { console.warn('Auth done notification failed.', err); }); }",
    "    },",
    "    onRender: renderSetupStep,",
    "    onValidate: validateSetupStep,",
    "    stepsId: 'setup-steps',",
    "    titleId: 'setup-title'",
    "  });",

    // Open the setup wizard on its first step, its list reading the service list as it stands, so re-running the wizard shows that list in its order and a close that
    // saved nothing leaves no trace on the next open. The list is the configuration script's record of the one the server last accepted, which a save in this page
    // updates. Before that script runs, as when a first visit opens the wizard, or with no list saved, the rows the server offered stand in.
    "  window.openSetupWizard = (opener) => {",
    "    const saved = window.readSavedServiceOrder ? window.readSavedServiceOrder() : [];",
    "    setupList.show((saved.length > 0) ? saved : setupOffered);",
    "    setupWizard.state = { selectedServices: [], authIndex: 0 };",
    "    setupWizard.open({ opener });",
    "  };",

    // Skip the entire setup flow and mark as completed. The response is read for the unsaved-change warning, shown once the wizard has closed.
    "  window.skipSetup = async () => {",
    "    let result = null;",
    "    try { result = await (await fetch('/config/channels/setup-completed', { headers: { 'Content-Type': 'application/json' }, method: 'POST' })).json(); }",
    "    catch(e) { console.warn('Setup completion failed to persist on skip.', e); }",
    "    setupWizard.close();",
    "    if(result && result.persistenceWarning) { showToast(result.persistenceWarning, 'warning'); }",
    "  };",

    // Authenticate the current service in step 2. Opens the browser and shows a waiting prompt. The request names only the service, because the server chooses
    // the page each service's login opens. A service the list gives no domain is skipped without a request.
    "  async function setupAuthService() {",
    "    const slug = setupWizard.state.selectedServices[setupWizard.state.authIndex];",
    "    const svc = setupServices.find((p) => p.tag === slug);",
    "    if(!svc || !svc.domain) { setupAdvanceAuth(); return; }",
    "    try {",
    "      const res = await fetch('/auth/login', {",
    "        body: JSON.stringify({ service: slug }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      if(data.success) renderSetupAuthWaiting();",
    "      else showToast('Could not start login: ' + extractErrorMessage(data, 'Unknown error.'), 'error');",
    "    } catch(e) { console.error('Login start request failed.', e); showToast('Could not start login.', 'error'); }",
    "  }",

    // Mark the current service auth as done and advance to the next.
    "  function setupAuthDone() {",
    "    fetch('/auth/done', { method: 'POST' }).catch((err) => { console.warn('Auth done notification failed.', err); });",
    "    setupAdvanceAuth();",
    "  }",

    // Skip the current service auth and advance.
    "  function setupAuthSkip() {",
    "    fetch('/auth/done', { method: 'POST' }).catch((err) => { console.warn('Auth done notification failed.', err); });",
    "    setupAdvanceAuth();",
    "  }",

    // Advance to the next service or to step 3 if all are done. The next service's prompt draws outside the controller's render, so it places the focus the
    // pressed Done, Skip or Log in took with it, as the controller's render does.
    "  function setupAdvanceAuth() {",
    "    setupWizard.state.authIndex++;",
    "    if(setupWizard.state.authIndex >= setupWizard.state.selectedServices.length) {",
    "      setupWizard.next();",
    "    } else {",
    "      renderSetupStep(setupWizard.getStep());",
    "      window.modalDialog.focusContent(document.getElementById('setup-modal'));",
    "    }",
    "  }",

    // Finish the setup wizard. Mark as completed and refresh the channel table.
    "  window.finishSetup = async () => {",
    "    try {",
    "      const res = await fetch('/config/channels/setup-completed', { headers: { 'Content-Type': 'application/json' }, method: 'POST' });",
    "      const data = await res.json();",
    "      setupWizard.close();",
    "      if(data.patch) { channelTable.applyPatch(data.patch); }",
    "      if(data.persistenceWarning) { showToast(data.persistenceWarning, 'warning'); }",
    "    } catch(err) { console.error('Setup finish request failed.', err); setupWizard.close(); }",
    "  };",

    // Render the auth waiting state - shows a message while the user authenticates in Chrome. The Done and Skip buttons carry data-click-action attributes; the
    // project-wide dispatcher routes the clicks through the registerAction handlers installed below. The state draws outside the controller's render, in the
    // place of the Log in that held the focus, so it places that focus on its Done.
    "  function renderSetupAuthWaiting() {",
    "    const slug = setupWizard.state.selectedServices[setupWizard.state.authIndex];",
    "    const svc = setupServices.find((p) => p.tag === slug);",
    "    const label = svc ? svc.displayName : slug;",
    "    const content = document.getElementById('setup-content');",
    "    content.innerHTML = '<div class=\"wizard-spinner\">Finish logging in to ' + escapeHtml(label) +",
    "      ' in the Chrome browser window...</div>' +",
    "      '<div class=\"wizard-step-centered-compact\">' +",
    "      '<p class=\"wizard-hint\">' + LOGIN_STEP_WARNING + '</p>' +",
    "      '<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"" + ACTIONS.authDone + "\">Done</button> ' +",
    "      '<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"" + ACTIONS.authSkip + "\">Skip</button></div>';",
    "    window.modalDialog.focusContent(document.getElementById('setup-modal'));",
    "  }",

    // Render the current setup step content and update navigation buttons. The controller handles step indicator updates and error clearing.
    "  function renderSetupStep(step) {",
    "    const content = document.getElementById('setup-content');",

    // Show/hide navigation buttons based on the current step.
    "    if(step > 1) { setupWizard.show('setup-back'); } else { setupWizard.hide('setup-back'); }",
    "    if(step < 3) { setupWizard.show('setup-next'); setupWizard.show('setup-skip'); }",
    "    else { setupWizard.hide('setup-next'); setupWizard.hide('setup-skip'); }",
    "    if(step === 3) { setupWizard.show('setup-finish'); } else { setupWizard.hide('setup-finish'); }",
    "    setupListRoot.hidden = step !== 1;",

    "    let html = '';",

    // Step 1: The ranked list, which stands beside this content and shows on this step alone.
    "    if(step === 1) {",
    "      html += '<p class=\"wizard-hint\">Check the streaming services you have and put them in the order you want. " +
      "PrismCast tunes each channel from the first one that carries it.</p>';",
    "    }",

    // Step 2: Sequential authentication prompts.
    "    if(step === 2) {",
    "      const slug = setupWizard.state.selectedServices[setupWizard.state.authIndex];",
    "      const svc = setupServices.find((p) => p.tag === slug);",
    "      const label = svc ? svc.displayName : slug;",
    "      const total = setupWizard.state.selectedServices.length;",
    "      const current = setupWizard.state.authIndex + 1;",
    "      html += '<p class=\"wizard-hint\">Log in to each service in the Chrome browser window. " +
      "PrismCast uses your login session to access live streams.</p>';",
    "      html += '<div class=\"wizard-step-centered\">';",
    "      html += '<p class=\"wizard-step-provider-name\">' + escapeHtml(label) + '</p>';",
    "      html += '<p class=\"wizard-step-provider-count\">Service ' + current + ' of ' + total + '</p>';",
    "      html += '<button type=\"button\" class=\"btn btn-primary\" data-click-action=\"" + ACTIONS.authStart + "\">Log in</button> ';",
    "      html += '<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"" + ACTIONS.authSkip + "\">Skip</button>';",
    "      html += '</div>';",
    "    }",

    // Step 3: Summary and finish.
    "    if(step === 3) {",
    "      html += '<p class=\"wizard-hint\">Your services are ready. Click Finish to complete setup. " +
      "You can browse and manage channels anytime using the Browse Channels button.</p>';",
    "      html += '<div class=\"wizard-step-centered\">';",
    "      html += '<p class=\"wizard-step-summary\">Selected ' + setupWizard.state.selectedServices.length + ' service' +",
    "        (setupWizard.state.selectedServices.length === 1 ? '' : 's') + '.</p>';",
    "      html += '</div>';",
    "    }",

    "    content.innerHTML = html;",
    "  }",

    // Tag Management Modal.

    // Single function for applying tag mutation responses. Updates the tag manager modal body, the column header filter dropdown, the channel table patch, and shows
    // a toast. Exposed on window so both channels.ts and config.ts (bulkToggleTag) can use the same code path. No page reload needed. The server's message wins over
    // the caller's fallback so a mutation response can carry the playlist-reload hint; the fallback covers responses that carry no message.
    //
    // The filter dropdown's new content renders every tag checked, so its re-render keeps the user's selection: the tags unchecked in the menu it replaces are
    // read first and unchecked again in the new one, matched by data-tag, a renamed tag under its new name when a rename hands its names as the third argument
    // ({ newTag, oldTag }). A new tag starts checked and a deleted one drops out with its checkbox, and the filter is then applied to the new selection.
    //
    // Writing the Tag Manager's body again takes away the control holding the focus, so a focus inside it is read first and given back once the new body stands:
    // to the pill of a rename's new name for the rename's input, to the control of the same id, or of the same click action and tag name, else to that action's
    // control at the same place or the last, so a deleted tag's Delete hands the focus to the next tag's, and with none of these modalDialog.focusContent places
    // it on the body's first control, as it places a focus any served dialog's redraw took. A tag name is compared through the dataset and never built into a
    // selector, because a name can hold a quote. A focus outside the body stays where it is.
    "  window.applyTagResponse = (data, toastMessage, rename) => {",
    "    const contentDiv = document.getElementById('tag-manager-modal-content');",
    "    const held = (contentDiv && data.modalBody && contentDiv.contains(document.activeElement)) ? document.activeElement : null;",
    "    const renamed = Boolean(held && rename && held.classList.contains('tag-rename-input'));",
    "    const action = renamed ? '" + ACTIONS.startTagRename + "' : held?.dataset.clickAction;",
    "    const controlsOfAction = () => Array.from(contentDiv.querySelectorAll('[data-click-action]')).filter((control) => control.dataset.clickAction === action);",
    // The held control's place is the count of its action's controls before it, which for a rename's input is the place its pill held.
    "    const place = held ? controlsOfAction().filter((control) => control.compareDocumentPosition(held) & Node.DOCUMENT_POSITION_FOLLOWING).length : -1;",
    "    const tagName = renamed ? rename.newTag : held?.dataset.tagName;",
    "    if(contentDiv && data.modalBody) { contentDiv.innerHTML = data.modalBody; }",
    "    if(held) {",
    "      const controls = controlsOfAction();",
    "      const control = (held.id && document.getElementById(held.id)) || controls.find((each) => each.dataset.tagName === tagName) || controls[place] ||",
    "        controls.at(-1);",
    "      if(control) { control.focus({ preventScroll: true }); } else { window.modalDialog.focusContent(document.getElementById('tag-manager-modal')); }",
    "    }",
    "    const filterMenu = document.getElementById('tag-filter-menu');",
    "    if(filterMenu && data.filterContent) {",
    "      const unchecked = new Set(Array.from(filterMenu.querySelectorAll('.tag-filter-checkbox:not(:checked)'), (checkbox) => checkbox.getAttribute('data-tag')));",
    "      if(rename && unchecked.has(rename.oldTag)) { unchecked.add(rename.newTag); }",
    "      filterMenu.innerHTML = data.filterContent;",
    "      for(const checkbox of filterMenu.querySelectorAll('.tag-filter-checkbox')) {",
    "        if(unchecked.has(checkbox.getAttribute('data-tag'))) { checkbox.checked = false; }",
    "      }",
    "      channelTable.applyTagColumnFilter();",
    "    }",
    "    if(data.patch) { channelTable.applyPatch(data.patch); }",
    "    const toast = data.message || toastMessage;",
    "    if(toast && window.showToast) { window.showToast(toast); }",
    "  };",

    "  window.openTagManager = (opener) => {",
    "    const modal = document.getElementById('tag-manager-modal');",
    "    if(modal) { window.modalDialog.open(modal, opener); }",
    "  };",

    "  window.closeTagManager = () => {",
    "    const modal = document.getElementById('tag-manager-modal');",
    "    if(modal) { window.modalDialog.close(modal); }",
    "  };",

    // Create a new tag via the API, then update the modal incrementally and show a toast.
    "  window.createTag = async () => {",
    "    const input = document.getElementById('tag-manager-input');",
    "    const errorDiv = document.getElementById('tag-manager-error');",
    "    const tag = input ? input.value.trim() : '';",
    "    if(!tag) return;",
    "    errorDiv.style.display = 'none';",
    "    try {",
    "      const res = await fetch('/config/tags', {",
    "        body: JSON.stringify({ tag }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      if(!data.success) {",
    "        errorDiv.textContent = extractErrorMessage(data, 'Failed to create tag.');",
    "        errorDiv.style.display = '';",
    "        return;",
    "      }",
    "      applyTagResponse(data, 'Tag created: ' + tag);",
    "    } catch(err) {",
    "      console.error('Tag creation request failed.', err);",
    "      errorDiv.textContent = 'Failed to create tag.';",
    "      errorDiv.style.display = '';",
    "    }",
    "  };",

    // Delete a tag via the API, then update the modal and channel table incrementally.
    "  window.deleteTag = async (tag) => {",
    "    try {",
    "      const res = await fetch('/config/tags/' + encodeURIComponent(tag), { method: 'DELETE' });",
    "      const data = await res.json();",
    "      if(!data.success) {",
    "        showToast(extractErrorMessage(data, 'Failed to delete tag.'), 'error');",
    "        return;",
    "      }",
    "      applyTagResponse(data, 'Tag deleted: ' + tag);",
    "    } catch(err) {",
    "      console.error('Tag deletion request failed.', err);",
    "      showToast('Failed to delete tag.', 'error');",
    "    }",
    "  };",

    // Restore a deleted predefined tag via the API, then update the modal and channel table incrementally.
    "  window.restoreTag = async (tag) => {",
    "    try {",
    "      const res = await fetch('/config/tags/restore', {",
    "        body: JSON.stringify({ tag }),",
    "        headers: { 'Content-Type': 'application/json' },",
    "        method: 'POST'",
    "      });",
    "      const data = await res.json();",
    "      if(!data.success) {",
    "        showToast(extractErrorMessage(data, 'Failed to restore tag.'), 'error');",
    "        return;",
    "      }",
    "      applyTagResponse(data, 'Tag restored: ' + tag);",
    "    } catch(err) {",
    "      console.error('Tag restore request failed.', err);",
    "      showToast('Failed to restore tag.', 'error');",
    "    }",
    "  };",

    // Toggle all tag filter checkboxes. When all are checked, uncheck all. When any are unchecked, check all. Matches the browse modal's Select All pattern.
    "  window.toggleTagColumnFilter = () => {",
    "    const checkboxes = document.querySelectorAll('.tag-filter-checkbox');",
    "    let allChecked = true;",
    "    for(const checkbox of checkboxes) { if(!checkbox.checked) { allChecked = false; break; } }",
    "    for(const checkbox of checkboxes) { checkbox.checked = !allChecked; }",
    "    channelTable.applyTagColumnFilter();",
    "  };",

    // Playlist hint popover. Builds the content dynamically from the current filter state and shows it using the existing dropdown portal pattern, handing on the
    // press, so a key's open gives the focus to its Copy. Uses whichever form (include or exclude) produces a shorter URL. The label names the specific tags so the
    // user sees exactly what the URL produces.
    "  window.showPlaylistHint = (btn, event) => {",
    "    const checkboxes = document.querySelectorAll('.tag-filter-checkbox');",
    "    const checked = [];",
    "    const unchecked = [];",
    "    for(const checkbox of checkboxes) {",
    "      const tag = checkbox.getAttribute('data-tag');",
    "      if(checkbox.checked) { checked.push(tag); }",
    "      else { unchecked.push(tag); }",
    "    }",
    "    const useExclude = unchecked.length < checked.length;",
    "    const tagParam = useExclude ? unchecked.map((t) => '-' + t).join(',') : checked.join(',');",
    "    const url = location.origin + '/playlist?tag=' + tagParam;",
    "    const label = useExclude ? 'all channels except those tagged <strong>' + unchecked.map((t) => escapeHtml(t)).join(', ') + '</strong>'",
    "      : 'channels tagged <strong>' + checked.map((t) => escapeHtml(t)).join(', ') + '</strong>';",
    "    toggleDropdown(btn, { event, onOpen: (menu) => {",
    "      menu.innerHTML = '<div class=\"playlist-hint-content\">' +",
    "        '<p>Playlist URL for Channels DVR: ' + label + '.</p>' +",
    "        '<div class=\"playlist-hint-url\">' +",
    "        '<code>' + escapeHtml(url) + '</code>' +",
    "        '<button type=\"button\" class=\"btn btn-primary btn-sm\" data-click-action=\"" + ACTIONS.copyPlaylistHintUrl + "\">Copy</button>' +",
    "        '</div></div>';",
    "    }});",
    "  };",

    // Copy the playlist hint URL to the clipboard. Thin wrapper that reads the URL from the popover's code element and delegates to the shared copyToClipboard utility.
    "  window.copyPlaylistHintUrl = () => {",
    "    const code = document.querySelector('.playlist-hint-content code');",
    "    if(code) { copyToClipboard(code.textContent, 'Playlist URL copied to clipboard.'); }",
    "  };",

    /* Inline tag rename - the tag's pill gives way to an input field, and the same pill comes back on a cancel, an unchanged name or a failed rename without a page
     * reload. The pill takes the focus back only when the input held it as it left, so Escape and a refused Enter land on the pill and a blur leaves the focus
     * where it went. Escape marks the rename submitted before the pill returns, because a browser can fire a blur as the input leaves the page, and that blur
     * must send nothing.
     */
    "  window.startTagRename = (pill, oldTag) => {",
    "    const input = document.createElement('input');",
    "    input.type = 'text';",
    "    input.value = oldTag;",
    "    input.className = 'tag-rename-input';",
    "    input.maxLength = 30;",
    "    let submitted = false;",
    "    function restore() {",
    "      if(!input.parentNode) return;",
    "      const focused = document.activeElement === input;",
    "      input.replaceWith(pill);",
    "      if(focused) pill.focus({ preventScroll: true });",
    "    }",
    "    async function submit() {",
    "      if(submitted) return;",
    "      submitted = true;",
    "      const newTag = input.value.trim();",
    "      if(!newTag || (newTag === oldTag)) { restore(); return; }",
    "      try {",
    "        const res = await fetch('/config/tags/rename', {",
    "          body: JSON.stringify({ newTag, oldTag }),",
    "          headers: { 'Content-Type': 'application/json' },",
    "          method: 'POST'",
    "        });",
    "        const data = await res.json();",
    "        if(!data.success) {",
    "          restore();",
    "          showToast(extractErrorMessage(data, 'Failed to rename tag.'), 'error');",
    "          return;",
    "        }",
    "        applyTagResponse(data, 'Tag renamed: ' + oldTag + ' \\u2192 ' + newTag, { newTag, oldTag });",
    "      } catch(err) {",
    "        console.error('Tag rename request failed.', err);",
    "        restore();",
    "        showToast('Failed to rename tag.', 'error');",
    "      }",
    "    }",
    "    input.onkeydown = (e) => {",
    "      if(e.key === 'Enter') { e.preventDefault(); submit(); }",
    "      if(e.key === 'Escape') { e.preventDefault(); submitted = true; restore(); }",
    "    };",
    "    input.onblur = () => { submit(); };",
    "    pill.replaceWith(input);",
    "    input.focus();",
    "    input.select();",
    "  };",

    // Auto-show the setup wizard on first visit if setupCompleted is false.
    "  const setupModal = document.getElementById('setup-modal');",
    "  if(setupModal && setupModal.getAttribute('data-setup-completed') === 'false') {",
    "    openSetupWizard();",
    "  }",

    // Process channel logos and service icons on page load. These shared functions are also called after DOM mutations (row insertion, a placed panel) to ensure
    // dynamically added elements get the same icon rendering as the initial server-rendered content.
    "  channelTable.processLogos();",
    "  processServiceDisplays();",

    /* Action registrations. Each binds an ACTIONS name to a window-exposed handler defined above; the project-wide dispatcher in shared.ts looks up the handler
     * by name when a click / change / keydown / submit event lands on a matching [data-<event>-action] element. Handlers express only the action's intent -
     * event mechanics (default prevention and dropdown close) live declaratively on the trigger element via the event-type-scoped
     * data-<event>-prevent-default and data-<event>-close-dropdown attributes that the dispatcher processes before the handler runs.
     */
    "  window.registerAction('" + ACTIONS.authDone + "', () => setupAuthDone());",
    "  window.registerAction('" + ACTIONS.authSkip + "', () => setupAuthSkip());",
    "  window.registerAction('" + ACTIONS.authStart + "', () => setupAuthService());",
    "  window.registerAction('" + ACTIONS.checkBrowseAgain + "', () => loadBrowseChannels(browseWizard.state.slug, browseWizard.state.label, true));",
    "  window.registerAction('" + ACTIONS.checkSelectors + "', () => checkSelectors());",
    "  window.registerAction('" + ACTIONS.copyPlaylistHintUrl + "', () => copyPlaylistHintUrl());",
    "  window.registerAction('" + ACTIONS.closeExportModal + "', () => closeExportModal());",
    "  window.registerAction('" + ACTIONS.closeImportModal + "', () => closeImportModal());",
    "  window.registerAction('" + ACTIONS.closeTagManager + "', () => closeTagManager());",
    "  window.registerAction('" + ACTIONS.createTag + "', () => createTag());",
    /* Conditional preventDefault on a specific key. data-keydown-prevent-default would fire on every keystroke; only Enter should be canceled. The conditional
     * filtering logic lives in the handler since the dispatcher's modifier walk has no per-key scope.
     */
    "  window.registerAction('" + ACTIONS.createTagOnEnter + "', (target, event) => {",
    "    if(event.key === 'Enter') { event.preventDefault(); createTag(); }",
    "  });",
    "  window.registerAction('" + ACTIONS.deleteTag + "', (target) => deleteTag(target.dataset.tagName));",
    "  window.registerAction('" + ACTIONS.deleteUserProfile + "', (target) => deleteUserProfile(target.dataset.profileKey));",
    "  window.registerAction('" + ACTIONS.editUserProfile + "', (target) => editUserProfile(target.dataset.profileKey, target));",
    "  window.registerAction('" + ACTIONS.endProfileTest + "', () => endProfileTest());",
    "  window.registerAction('" + ACTIONS.executeExport + "', () => executeExport());",
    "  window.registerAction('" + ACTIONS.executeImport + "', () => executeImport());",
    "  window.registerAction('" + ACTIONS.finishSetup + "', () => finishSetup());",
    "  window.registerAction('" + ACTIONS.openBrowseModal + "', (target) => openBrowseModal(target));",
    "  window.registerAction('" + ACTIONS.openSetupWizard + "', (target) => openSetupWizard(target));",
    "  window.registerAction('" + ACTIONS.openTagManager + "', (target) => openTagManager(target));",
    "  window.registerAction('" + ACTIONS.openWizard + "', (target) => openWizard(target));",
    "  window.registerAction('" + ACTIONS.restoreTag + "', (target) => restoreTag(target.dataset.tagName));",
    "  window.registerAction('" + ACTIONS.saveProfile + "', (target) => saveProfile(target.dataset.withTest === 'true'));",
    "  window.registerAction('" + ACTIONS.showPlaylistHint + "', (target, event) => showPlaylistHint(target, event));",
    "  window.registerAction('" + ACTIONS.skipSetup + "', () => skipSetup());",
    "  window.registerAction('" + ACTIONS.startServiceExport + "', (target) => startServiceExport(target));",
    "  window.registerAction('" + ACTIONS.startServiceImport + "', (target) => startServiceImport(target));",
    "  window.registerAction('" + ACTIONS.startTagRename + "', (target) => startTagRename(target, target.dataset.tagName));",
    "  window.registerAction('" + ACTIONS.submitBrowseChannels + "', () => submitBrowseChannels());",
    "  window.registerAction('" + ACTIONS.toggleExportAll + "', (target) => toggleExportAll(target));",
    "  window.registerAction('" + ACTIONS.toggleTagColumnFilter + "', () => toggleTagColumnFilter());",

    "})();",
    "</script>"
  ].join("\n");
}
