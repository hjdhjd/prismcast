/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.ts: Service profile UI and route handlers for the PrismCast configuration interface.
 */

import { ACTIONS, actionAttribute } from "../kit/clientActions.shared.ts";
import type { DomainConfig, SiteProfile } from "../../types/index.ts";
import type { Express, Request, Response } from "express";
import { ICON_ADD, ICON_DELETE, ICON_EDIT, ICON_EXPORT, ICON_IMPORT } from "../kit/icons.ts";
import { LOG, escapeHtml, evaluateWithAbort, formatError, html, isPlainObject, joinMarkup, readTextField, sanitizeString, sanitizeStringFields,
  stringifySorted } from "../../utils/index.ts";
import { PROFILE_DIALOG_IDS, PROFILE_EXPORT_BUTTON_ID, PROFILE_EXPORT_DIALOG_ID, PROFILE_IMPORT_PICKER_ID, PROFILE_WIZARD_DATA } from "./profiles.shared.ts";
import type { PackImport, ProfileCheckBody, ProfileSaveBody, ProfileTestBody, ProfileTestEnd, ProfileWizardData, ProfileWrite, SelectorCheck, WizardFieldDescriptor,
  WizardStrategy } from "./profiles.shared.ts";
import { categorizeProfiles, getProfiles } from "../../config/profiles/profiles.ts";
import { deleteUserProfile, dropRetiredProfileFlags, getUserDomains, getUserProfiles, isKnownProfile, isUserProfile, mutateProfiles, restoreUserProfile,
  validateDomain, validateProfile, validateProfileKey } from "../../config/profiles/userProfiles.ts";
import { endLoginMode, getLoginPage, startLoginMode } from "../../browser/window/loginMode.ts";
import { exportServicePack, importServicePack, parseServicePack, readPackProfile } from "../../config/profiles/servicePacks.ts";
import { generateDataBlock, generateWizardModal } from "../kit/components.ts";
import { generateServicesLink, generateServicesPanel } from "./channels/servicesPanel.ts";
import { readRequestBody, sendConflictError, sendErrorResponse, sendNotFoundError, sendSuccess, sendValidationError } from "./http/envelope.ts";
import { readSignedRecord, signRecord } from "./http/signedRecord.ts";
import type { DeletedProfile } from "../../config/profiles/userProfiles.ts";
import { FileStoreRefusalError } from "../../config/persistence.ts";
import type { Markup } from "../../utils/index.ts";
import { PROFILE_CATEGORIES } from "../../types/index.ts";
import type { ProfileInfo } from "../../config/profiles/profiles.ts";
import { SERVER_FAILURE_STATUS } from "./http/envelope.shared.ts";
import type { UndoableAnswer } from "./http/envelope.shared.ts";
import type { UntrustedBody } from "../../types/common.shared.ts";
import { getChannelListing } from "../../config/channels/userChannels.ts";
import { validateChannelUrl } from "../../config/channels/channelValidation.ts";

// A profile or a domain mapping can change any channel's service tag and label, so the answer to a write re-renders every row, and the panels those tags feed follow it.
const everyListedChannel = (): string[] => getChannelListing().map((entry) => entry.key);

/**
 * Counts channels per user profile key by scanning the channel listing: what a pack of each profile with its domain mappings takes, as readPackProfile reads it,
 * so the Custom Profiles table and the export dialog count what an export carries. Returns a record mapping profile key to channel count.
 * @param profileKeys - The set of user profile keys to count channels for.
 * @returns Record of profile key to channel count.
 */
function countChannelsByProfile(profileKeys: Set<string>): Record<string, number> {

  const counts: Record<string, number> = {};
  const listing = getChannelListing();

  for(const entry of listing) {

    const prof = readPackProfile(entry);

    if(prof && profileKeys.has(prof)) {

      counts[prof] = countOf(counts, prof) + 1;
    }
  }

  return counts;
}

/**
 * Reads a profile's channel count from a count record. A profile name is user data, so only an own entry is a count: a profile named toString that no channel
 * uses counts zero rather than reading the inherited function.
 * @param counts - The record countChannelsByProfile answered.
 * @param key - The profile key.
 * @returns The profile's channel count, zero when the record holds none.
 */
function countOf(counts: Record<string, number>, key: string): number {

  return (Object.hasOwn(counts, key) ? counts[key] : undefined) ?? 0;
}

/**
 * Generates Custom Profiles' toolbar: Import with the pack's hidden picker beside it, then Export, then New Profile, the primary act last. The Channels tab's
 * subtab row holds it beside the tab list, outside the list's element, and the stylesheet shows it on the Custom Profiles subtab alone. Import's press opens the
 * picker, whose pick the page previews through the picker's change action, as Backup's imports work. Export acts on the user's own profiles, so it renders
 * hidden while they hold none, and the page shows or hides it as each profile write's answer places the panel, whose Export Service Profiles dialog comes with
 * the first profile and goes with the last.
 * @returns HTML for the toolbar.
 */
export function generateProfileToolbar(): Markup {

  const hasProfiles = Object.keys(getUserProfiles()).length > 0;

  return joinMarkup([
    html("<div class=\"profile-toolbar\">"),
    html("<button type=\"button\" class=\"btn btn-secondary toolbar-icon-btn\" ", actionAttribute("click", ACTIONS.startServiceImport), ">", ICON_IMPORT,
      " Import</button>"),
    html("<input type=\"file\" id=\"", PROFILE_IMPORT_PICKER_ID, "\" accept=\".json,application/json\" ", actionAttribute("change", ACTIONS.previewServicePack),
      " hidden>"),
    html("<button type=\"button\" class=\"btn btn-secondary toolbar-icon-btn\" id=\"", PROFILE_EXPORT_BUTTON_ID, "\" ",
      actionAttribute("click", ACTIONS.startServiceExport), hasProfiles ? "" : " hidden", ">", ICON_EXPORT, " Export</button>"),
    html("<button type=\"button\" class=\"btn btn-primary toolbar-icon-btn\" ", actionAttribute("click", ACTIONS.openWizard), ">", ICON_ADD, " New Profile</button>"),
    html("</div>")
  ], "\n");
}

/**
 * Generates the Custom Profiles panel content for the Channels tab's Custom Profiles subtab. Shows a table of user-defined profiles with their domain mappings and
 * edit/delete buttons, or the empty state while there are none, with the import dialog and, beside a table, the export dialog. Its acts, New Profile, Import and
 * Export, stand in the toolbar generateProfileToolbar renders.
 * @returns HTML content for the Custom Profiles panel.
 */
export function generateCustomProfilesPanel(): Markup {

  const userProfiles = getUserProfiles();
  const userDomains = getUserDomains();
  const lines: Markup[] = [];

  // Panel description.
  lines.push(html("<div class=\"settings-panel-description\">"));
  lines.push(html("<p>Define custom site profiles and domain mappings to add support for streaming services not built into PrismCast.</p>"));
  lines.push(html("<p class=\"description-hint\">Tip: Use the <strong>Profile Builder</strong> wizard to create new profiles step by step, "));
  lines.push(html("or <strong>Import</strong> a pre-made service pack shared by others. User profiles extend builtin profiles and can override "));
  lines.push(html("specific behaviors like channel selection strategy or playback controls.</p>"));
  lines.push(html("</div>"));

  const profileKeys = Object.keys(userProfiles).sort();

  // Import preview modal: shows pack contents with optional skip-channels toggle. Always rendered because import is available even when no profiles exist.
  // The content area is filled by client-side JavaScript when the user selects a file.
  lines.push(generateWizardModal({

    buttons: [
      { action: ACTIONS.closeImportModal, label: "Cancel", position: "right" },
      { action: ACTIONS.executeImport, id: "import-btn", label: "Import", position: "right", variant: "primary" }
    ],
    closeAction: ACTIONS.closeImportModal,
    contentId: PROFILE_DIALOG_IDS.import.body,
    id: PROFILE_DIALOG_IDS.import.dialog,
    title: "Import Service Pack"
  }));

  // Empty state when no user services are installed, on a card where a table would stand.
  if(profileKeys.length === 0) {

    lines.push(html("<div class=\"card profiles-empty\">"));
    lines.push(html("<div class=\"empty-state\">"));
    lines.push(html("<p class=\"empty-state-title\">No custom services installed</p>"));
    lines.push(html("<p class=\"empty-state-text\">Custom services let you add support for streaming sites not built into PrismCast. "));
    lines.push(html("Click <strong>New Profile</strong> to create one using the step-by-step wizard, or <strong>Import</strong> a service "));
    lines.push(html("pack shared by another user.</p>"));
    lines.push(html("</div>"));
    lines.push(html("</div>"));

    return joinMarkup(lines, "\n");
  }

  // Build a reverse lookup: profile key -> list of domains mapped to it.
  const profileDomains: Record<string, { domain: string; service?: string; serviceTag?: string }[]> = {};

  for(const key of profileKeys) {

    profileDomains[key] = [];
  }

  for(const [ domain, config ] of Object.entries(userDomains)) {

    // A mapping's profile is stored data, so only a profile the store holds as its own gathers the domain: a mapping onto an inherited name such as toString
    // would otherwise push onto the inherited function and throw before the panel renders.
    if(config.profile && isUserProfile(config.profile)) {

      (profileDomains[config.profile] ??= []).push({ domain, service: config.service, serviceTag: config.serviceTag });
    }
  }

  // Compute channel counts per profile key.
  const channelCounts = countChannelsByProfile(new Set(profileKeys));

  // Service table, in a card of the channel table's class, which draws it in the channel table's look and scrolls it sideways rather than widening the page when
  // its columns are wider. The profile's key reads in the mono stack, its service in the heading color and its base in the muted text.
  lines.push(html("<div class=\"channel-table-wrapper profiles-table\">"));
  lines.push(html("<table class=\"channel-table\">"));
  lines.push(html("<thead><tr>"));
  lines.push(html("<th>Profile</th>"));
  lines.push(html("<th>Service</th>"));
  lines.push(html("<th>Base</th>"));
  lines.push(html("<th>Domains</th>"));
  lines.push(html("<th>Strategy</th>"));
  lines.push(html("<th>Channels</th>"));
  lines.push(html("<th class=\"col-actions\">Actions</th>"));
  lines.push(html("</tr></thead>"));
  lines.push(html("<tbody>"));

  for(const key of profileKeys) {

    const profile = userProfiles[key];

    if(!profile) {

      continue;
    }

    const domains = profileDomains[key] ?? [];
    const strategy = profile.channelSelection?.strategy ?? "inherited";
    const count = countOf(channelCounts, key);

    // Service name: use the first non-empty service name from domain mappings, or a placeholder if none.
    const serviceName = domains.find((d) => d.service)?.service;
    const serviceHtml = serviceName ? escapeHtml(serviceName) : html("<span class=\"text-muted\">\u2014</span>");

    // Domain list: show each mapped domain, or a placeholder if none.
    const domainHtml = (domains.length > 0) ?
      joinMarkup(domains.map((d) => escapeHtml(d.domain)), "<br>") :
      html("<span class=\"text-muted\">none</span>");

    lines.push(html("<tr>"));
    lines.push(html("<td class=\"profile-key\"><strong>", escapeHtml(key), "</strong></td>"));
    lines.push(html("<td class=\"profile-service\">", serviceHtml, "</td>"));
    lines.push(html("<td class=\"text-muted\">", escapeHtml(profile.extends ?? "\u2014"), "</td>"));
    lines.push(html("<td>", domainHtml, "</td>"));
    lines.push(html("<td>", escapeHtml(strategy), "</td>"));
    lines.push(html("<td>", count, "</td>"));
    lines.push(html("<td class=\"col-actions\">"));
    lines.push(html("<div class=\"btn-group\">"));
    lines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-edit\" title=\"Edit\" aria-label=\"Edit profile ", escapeHtml(key), "\" ",
      actionAttribute("click", ACTIONS.editUserProfile), " data-profile-key=\"", escapeHtml(key), "\">", ICON_EDIT, "</button>"));
    lines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-delete\" title=\"Delete\" aria-label=\"Delete profile ", escapeHtml(key), "\" ",
      actionAttribute("click", ACTIONS.deleteUserProfile), " data-profile-key=\"", escapeHtml(key), "\">", ICON_DELETE, "</button>"));
    lines.push(html("</div>"));
    lines.push(html("</td>"));
    lines.push(html("</tr>"));
  }

  lines.push(html("</tbody>"));
  lines.push(html("</table>"));
  lines.push(html("</div>"));

  // Export modal: profile checklist with select-all and include-channels toggle. The select-all row is hidden by client-side JavaScript when only one profile
  // exists since it would be redundant with the single profile checkbox. Body content is pre-rendered server-side.
  const exportBody = joinMarkup([
    html("<div id=\"", PROFILE_DIALOG_IDS.export.selectAllRow, "\" class=\"export-section-header\">"),
    html("<label class=\"export-option-label\">"),
    html("<input type=\"checkbox\" id=\"", PROFILE_DIALOG_IDS.export.selectAll, "\" checked ", actionAttribute("change", ACTIONS.toggleExportAll),
      "> Select all</label>"),
    html("</div>"),
    html("<div id=\"", PROFILE_DIALOG_IDS.export.profileList, "\"></div>"),
    html("<div class=\"export-divider\"></div>"),
    html("<label class=\"export-option-label\">"),
    html("<input type=\"checkbox\" id=\"", PROFILE_DIALOG_IDS.export.includeChannels, "\"> Include channels</label>"),
    html("<div class=\"export-hint\">Bundle the channel definitions assigned to these profiles so recipients can import a complete lineup.</div>")
  ], "\n");

  lines.push(generateWizardModal({

    body: exportBody,
    buttons: [
      { action: ACTIONS.closeExportModal, label: "Cancel", position: "right" },
      { action: ACTIONS.executeExport, id: "export-btn", label: "Export", position: "right", variant: "primary" }
    ],
    closeAction: ACTIONS.closeExportModal,
    id: PROFILE_EXPORT_DIALOG_ID,
    title: "Export Service Profiles"
  }));

  return joinMarkup(lines, "\n");
}

/**
 * Generates the profile builder's multi-step wizard modal. Configures the shared wizard modal shell with profile-specific steps (Base, Strategy, Flags, Domain,
 * Save), navigation buttons, and the data block of its registries (categories, profiles, strategies, fields) for the page's wizard.
 * @returns HTML string for the wizard modal.
 */
export function generateProfileWizardModal(): Markup {

  // Build the profile data for Step 1 radio buttons. getProfiles() returns both builtin and user-defined profiles; we narrow the set to builtin only below.
  const profiles = getProfiles();
  const groups = categorizeProfiles(profiles);

  // Only general builtin profiles are shown in the wizard. Service profiles live in a separate table (PROVIDER_PROFILES) and are already excluded from
  // getProfiles(). User-defined profiles are also excluded because chained extensions (custom B extends custom A extends builtin X) are not supported.
  const include = (p: ProfileInfo): boolean => (p.source === "builtin");

  // The profile groups the wizard offers. Each entry has name, description, and summary.
  const profileData = {

    custom: groups.custom.filter(include).map((p) => ({ description: p.description, name: p.name, summary: p.summary })),
    embedded: groups.embedded.filter(include).map((p) => ({ description: p.description, name: p.name, summary: p.summary })),
    multiChannel: groups.multiChannel.filter(include).map((p) => ({ description: p.description, name: p.name, summary: p.summary })),
    special: groups.special.filter(include).map((p) => ({ description: p.description, name: p.name, summary: p.summary })),
    standard: groups.standard.filter(include).map((p) => ({ description: p.description, name: p.name, summary: p.summary }))
  };

  // Server-side registries for the wizard. Strategies define user-configurable channel selection approaches (service-specific strategies like foxGrid, slingGrid,
  // etc. are builtin only and never appear in the wizard). WIZARD_FIELDS defines the profile-level fields exposed in step 3 - boolean flags plus text selectors -
  // rendered by type. Both travel in the wizard's data block so the page's wizard is fully data-driven: adding a new strategy field or profile field only requires
  // updating these arrays. Every WIZARD_FIELDS id must be a valid SiteProfile field so the save round-trips through validateProfile.
  const WIZARD_STRATEGIES: readonly WizardStrategy[] = [
    {

      description: "Click a channel tile, optionally click a play button.",
      fields: [
        { hint: "Finds the channel element. Use {channel} as the placeholder for the channel selector value.", id: "matchSelector",
          label: "Match Selector (CSS)", placeholder: "e.g., [style*=\"{channel}\"]", required: true, selector: true, type: "text" },
        { hint: "Play button that appears after clicking the tile. Leave empty if the site auto-plays.", id: "playSelector",
          label: "Play Selector (CSS)", placeholder: "e.g., [aria-label^=\"on now,\"]", required: false, selector: true, type: "text" },
        { hint: "Scroll the page to the bottom before looking for channel tiles. Useful for lazy-loaded content.", id: "scrollToBottom",
          label: "Scroll to bottom before selection", required: false, type: "boolean" }
      ],
      id: "tileClick",
      name: "Tile Click"
    },
    {

      description: "Match a channel thumbnail image, click adjacent entry.",
      fields: [
        { hint: "Finds the channel element. Use {channel} as the placeholder for the channel selector value.", id: "matchSelector",
          label: "Match Selector (CSS)", placeholder: "e.g., img[src*=\"{channel}\"]", required: true, selector: true, type: "text" },
        { hint: "Play button that appears after clicking the thumbnail row. Leave empty if the site auto-plays.", id: "playSelector",
          label: "Play Selector (CSS)", placeholder: "", required: false, selector: true, type: "text" },
        { hint: "Scroll the page to the bottom before looking for channel thumbnails. Useful for lazy-loaded content.", id: "scrollToBottom",
          label: "Scroll to bottom before selection", required: false, type: "boolean" }
      ],
      id: "thumbnailRow",
      name: "Thumbnail Row"
    },
    {

      description: "No channel selection needed.",
      fields: [],
      id: "none",
      name: "None (single-channel site)"
    }
  ];

  const WIZARD_FIELDS: readonly WizardFieldDescriptor[] = [
    { description: "Find video with readyState >= 3. For pages with multiple video elements.", id: "selectReadyVideo", label: "Select ready video", type: "boolean" },
    { description: "Prevent the site from auto-muting.", id: "lockVolumeProperties", label: "Lock volume properties", type: "boolean" },
    { description: "Click an element to start playback.", id: "clickToPlay", label: "Click to play", type: "boolean" },
    { description: "Video is embedded in an iframe.", id: "needsIframeHandling", label: "Needs iframe handling", type: "boolean" },
    { description: "Wait for network to settle before capture.", id: "waitForNetworkIdle", label: "Wait for network idle", type: "boolean" },
    { hint: "Overlay elements to hide during capture.", id: "hideSelector", label: "Hide Selector (CSS)", placeholder: "e.g., .overlay, .ad-banner", selector: true,
      type: "text" },
    { hint: "A CSS selector for a site modal to dismiss automatically while tuning. Save & Test checks it, and a malformed selector is disabled at runtime with a " +
      "logged warning.", id: "dismissSelector", label: "Dismiss Selector (CSS)", placeholder: "e.g., .watch-live-modal", selector: true, type: "text" }
  ];

  // The wizard's registries, which its data block carries.
  const wizardData: ProfileWizardData = { categories: PROFILE_CATEGORIES, fields: WIZARD_FIELDS, profiles: profileData, strategies: WIZARD_STRATEGIES };

  return generateWizardModal({

    buttons: [
      { id: PROFILE_DIALOG_IDS.wizard.back, label: "Back", position: "left", role: "back", visible: false },
      { label: "Cancel", position: "right", role: "close" },
      { id: PROFILE_DIALOG_IDS.wizard.next, label: "Next", position: "right", role: "next", variant: "primary" },
      { action: ACTIONS.saveProfile, data: { withTest: "false" }, id: PROFILE_DIALOG_IDS.wizard.save, label: "Save", position: "right", variant: "primary",
        visible: false },
      { action: ACTIONS.saveProfile, data: { withTest: "true" }, id: PROFILE_DIALOG_IDS.wizard.saveTest, label: "Save & Test", position: "right",
        variant: "primary", visible: false }
    ],
    contentId: PROFILE_DIALOG_IDS.wizard.content,
    dataBlocks: [generateDataBlock(PROFILE_WIZARD_DATA, wizardData)],
    errorId: PROFILE_DIALOG_IDS.wizard.error,
    id: PROFILE_DIALOG_IDS.wizard.dialog,
    steps: [ "Base", "Strategy", "Flags", "Domain", "Save" ],
    title: "New Service Profile",
    titleId: PROFILE_DIALOG_IDS.wizard.title
  });
}

/**
 * Installs all profile-related route handlers on the Express application.
 * @param app - The Express application.
 */
export function setupProfileRoutes(app: Express): void {

  // GET /config/profiles - List user-defined profiles and domain mappings.
  app.get("/config/profiles", (_req: Request, res: Response): void => {

    try {

      const profiles = getUserProfiles();
      const domains = getUserDomains();

      // Compute channel counts per profile key.
      const profileChannelCounts = countChannelsByProfile(new Set(Object.keys(profiles)));

      // Build a summary for each profile including its domain mappings and channel count.
      const profileList = Object.entries(profiles).toSorted(([a], [b]) => a.localeCompare(b)).map(([ key, profile ]) => {

        // Find domains that reference this profile. The `config.profile === key` join is the projection's single source of truth - the client never re-implements
        // it. Each row carries the full raw DomainConfig so every domain-level field the wizard does not render survives an edit-resave; iconUrl, service and
        // serviceTag are surfaced flat for the rendered inputs.
        const profileDomains = Object.entries(domains).filter(([ , config ]) => (config.profile === key)).map(([ domain, config ]) => ({

          config,
          domain,
          iconUrl: config.iconUrl ?? "",
          service: config.service ?? "",
          serviceTag: config.serviceTag ?? ""
        }));

        return {

          channelCount: countOf(profileChannelCounts, key),
          domains: profileDomains,
          extends: profile.extends ?? "default",
          key,
          profile,
          strategy: profile.channelSelection?.strategy ?? "inherited"
        };
      });

      sendSuccess(res, { data: { domains, profiles: profileList } });
    } catch(error) {

      sendErrorResponse(res, error, "list profiles");
    }
  });

  // POST /config/profiles - Create or update a user-defined profile with domain mappings.
  app.post("/config/profiles", async (req: Request, res: Response): Promise<void> => {

    const body = readRequestBody<UntrustedBody<ProfileSaveBody>>(req, res);

    if(!body) {

      return;
    }

    try {

      const key = sanitizeString(readTextField(body.key));
      const submittedProfile = body.profile;
      const submittedDomains = body.domains;

      // Validate key.
      if(!key) {

        sendValidationError(res, "Profile key is required.");

        return;
      }

      // Validate profile object. An array is an object to typeof, so the check is the plain-object predicate.
      if(!isPlainObject(submittedProfile)) {

        sendValidationError(res, "Profile definition is required.");

        return;
      }

      /* The sanitize sweep below assigns into every object it is handed, so the channel selection, the domain mappings and each mapping are checked before it.
       * Each is optional, but one that is present - neither undefined nor null - and not a JSON object answers its own sentence rather than reaching the sweep,
       * where a string would throw and a number would be dropped or stored as sent.
       */
      const channelSelection = submittedProfile["channelSelection"];

      if((channelSelection !== undefined) && (channelSelection !== null) && !isPlainObject(channelSelection)) {

        sendValidationError(res, "A profile's channel selection must be a JSON object.");

        return;
      }

      // One typed view of the domain mappings serves the checks and the save. It exists only for a JSON object, so a present value with no view is refused.
      const domainMappings = isPlainObject(submittedDomains) ? (submittedDomains as Record<string, DomainConfig>) : undefined;

      if((submittedDomains !== undefined) && (submittedDomains !== null) && !domainMappings) {

        sendValidationError(res, "Domain mappings must be a JSON object.");

        return;
      }

      const malformedDomain = domainMappings ? Object.entries(domainMappings).find(([ , config ]) => !isPlainObject(config))?.[0] : undefined;

      if(malformedDomain !== undefined) {

        sendValidationError(res, "Domain '" + malformedDomain + "': The mapping must be a JSON object.");

        return;
      }

      // The checks above leave an object wherever the save reads one, and the validators below check each field the profile and its mappings carry.
      const profile = submittedProfile as SiteProfile;

      /* Sanitize every string the submitted profile carries, one nesting level at a time: the profile's own members, then its channelSelection block, which
       * carries its own free-text selectors. Sweeping a whole object beats naming its string fields, because the shape grows as new sites need new selectors,
       * and a field left off a hand-written list reaches profiles.json with whatever padding or invisible characters were pasted into the form. The strategy
       * member is a fixed literal rather than free text, and the sweep is harmless to it: a valid literal comes back unchanged, and a padded one comes back valid.
       */
      sanitizeStringFields(profile);

      if(profile.channelSelection) {

        sanitizeStringFields(profile.channelSelection);
      }

      // Sanitize string fields in domain mappings if provided.
      if(domainMappings) {

        for(const [ domain, config ] of Object.entries(domainMappings)) {

          sanitizeStringFields(config);

          // Sanitize domain keys themselves. If the sanitized domain differs from the original, replace the entry.
          const cleanDomain = sanitizeString(domain);

          if(cleanDomain !== domain) {

            domainMappings[cleanDomain] = config;
            Reflect.deleteProperty(domainMappings, domain);
          }
        }
      }

      // Check if this is a new profile or an update to an existing one.
      const isNew = !isUserProfile(key);

      // Validate the key format and builtin conflict.
      const keyError = validateProfileKey(key, isNew);

      if(keyError) {

        sendValidationError(res, keyError);

        return;
      }

      // The wizard posts back every stored field it does not render, so a retired flag an older build wrote into the file comes back with the profile. It is
      // dropped here, as the migration and the pack import drop it, rather than refusing the save over a field nothing reads.
      dropRetiredProfileFlags({ [key]: profile });

      // Validate the profile content: extends must reference a builtin profile, strategy must be recognized and generic, all flags must be valid SiteProfile fields.
      const profileErrors = validateProfile(key, profile);

      if(profileErrors.length > 0) {

        sendValidationError(res, profileErrors.join(" "));

        return;
      }

      // Validate domain mappings if provided. A mapping may reference any builtin profile, any profile already in the user store, or the profile being saved.
      // Profile existence questions go through the single builtin lookup rather than an enumerated table, which is what lets a mapping name a provider profile
      // or a provider module's registered profile - neither appears in the UI profile catalog.
      if(domainMappings && (Object.keys(domainMappings).length > 0)) {

        const isKnownToSave = (name: string): boolean => isKnownProfile(name) || (name === key);
        const domainErrors: string[] = [];

        for(const [ domain, config ] of Object.entries(domainMappings)) {

          domainErrors.push(...validateDomain(domain, config, isKnownToSave));
        }

        if(domainErrors.length > 0) {

          sendValidationError(res, domainErrors.join(" "));

          return;
        }
      }

      // Save the profile and domain mappings. The read-modify-write happens inside the mutator callback so the merge applies against the latest serialized
      // state under the per-store queue's lock - concurrent POSTs to different keys each see the other's writes and both land on disk. When updating an existing
      // profile, stale domain mappings that pointed to it are stripped first so the new mappings replace them cleanly rather than coexisting.
      await mutateProfiles((data) => {

        for(const [ domain, config ] of Object.entries(data.domains)) {

          if(config.profile === key) {

            Reflect.deleteProperty(data.domains, domain);
          }
        }

        data.profiles[key] = profile;

        if(domainMappings) {

          Object.assign(data.domains, domainMappings);
        }
      });

      const actionLabel = isNew ? "created" : "updated";

      LOG.info("User profile '%s' %s.", key, actionLabel);

      sendSuccess(res, {

        affectedKeys: everyListedChannel(),
        data: { key, linkHtml: generateServicesLink(), panelHtml: generateCustomProfilesPanel(), servicesPanelHtml: generateServicesPanel() } satisfies ProfileWrite,
        message: "Profile '" + key + "' " + actionLabel + " successfully."
      });
    } catch(error) {

      sendErrorResponse(res, error, "save profile");
    }
  });

  // DELETE /config/profiles/:key - Delete a user-defined profile and its domain mappings. The answer carries in previous the signed record of the profile and the
  // mappings the delete removed, read inside the write, which the page posts back for an Undo.
  app.delete("/config/profiles/:key", async (req: Request, res: Response): Promise<void> => {

    try {

      const key = req.params["key"] as string;

      if(!key) {

        sendValidationError(res, "Profile key is required.");

        return;
      }

      // Verify the profile exists as a user profile.
      if(!isUserProfile(key)) {

        sendNotFoundError(res, "Only a custom profile can be deleted.");

        return;
      }

      const deleted = await deleteUserProfile(key);

      sendSuccess(res, {

        affectedKeys: everyListedChannel(),
        data: { key, linkHtml: generateServicesLink(), panelHtml: generateCustomProfilesPanel(), servicesPanelHtml: generateServicesPanel(),
          ...(deleted ? { previous: signRecord("profile", deleted) } : {}) } satisfies ProfileWrite & UndoableAnswer,
        message: "Profile '" + key + "' deleted successfully."
      });
    } catch(error) {

      sendErrorResponse(res, error, "delete profile");
    }
  });

  /* POST /config/profiles/restore - Put back the profile a delete answered with in previous, its key read from that signed text alone, in one write, with no
   * validator over what goes back. A key that is a profile again refuses the whole restore, nothing written, and a mapping whose domain is mapped since is passed
   * over. The answer is the delete's, the panels drawn after the write.
   */
  app.post("/config/profiles/restore", async (req: Request, res: Response): Promise<void> => {

    try {

      const deleted = readSignedRecord<DeletedProfile>(req, res, "profile");

      if(!deleted) {

        return;
      }

      await restoreUserProfile(deleted);

      sendSuccess(res, {

        affectedKeys: everyListedChannel(),
        data: { key: deleted.key, linkHtml: generateServicesLink(), panelHtml: generateCustomProfilesPanel(), servicesPanelHtml: generateServicesPanel() } satisfies
          ProfileWrite,
        message: "Profile '" + deleted.key + "' restored successfully."
      });
    } catch(error) {

      sendErrorResponse(res, error, "restore profile");
    }
  });

  // POST /config/profiles/import - Import a service pack. Accepts optional skipChannels flag in the request body.
  app.post("/config/profiles/import", async (req: Request, res: Response): Promise<void> => {

    const rawData = readRequestBody<Record<string, unknown>>(req, res);

    if(!rawData) {

      return;
    }

    try {

      const skipChannels = rawData["skipChannels"] === true;

      // Parse and validate the service pack. The skipChannels flag read above is threaded into both stages of the import, so a pack whose channels are being
      // skipped is not judged on them: the parse leaves them out of the result and the import never looks for them.
      const parseResult = parseServicePack(rawData, { skipChannels });

      if(!parseResult.pack) {

        sendValidationError(res, "A service pack imports only when every part of it is valid.\n" + parseResult.errors.join("\n"));

        return;
      }

      /* Import the validated pack. Channel import failures are non-fatal warnings included in the response, and a failed profile save is fatal, answered by
       * the error's class the way the caught-exception envelope answers it. A store refusal is a conflict with the file's current state: the request is valid
       * and the file is unusable until someone repairs it, so it answers 409 with no log line, because the store's read has already warned once for the file.
       * Any other failure is the server's own, so it answers 500 and is logged. Each answer carries the sentence with the error's own message on the next line.
       */
      const importResult = await importServicePack(parseResult.pack, { skipChannels });

      if(!importResult.success) {

        const { error } = importResult;
        const message = "PrismCast could not save the service pack's profiles.\n" + ((error instanceof Error) ? error.message : String(error));

        if(error instanceof FileStoreRefusalError) {

          sendConflictError(res, message);

          return;
        }

        LOG.error("Failed to save the service pack's profiles: %s.", formatError(error));
        sendErrorResponse(res, { error: message }, SERVER_FAILURE_STATUS);

        return;
      }

      const parts: string[] = [];

      if(importResult.profilesAdded > 0) {

        parts.push(String(importResult.profilesAdded) + " profile(s)");
      }

      if(importResult.domainsAdded > 0) {

        parts.push(String(importResult.domainsAdded) + " domain mapping(s)");
      }

      if(importResult.channelsAdded > 0) {

        parts.push(String(importResult.channelsAdded) + " channel(s)");
      }

      const summary = "Imported " + parts.join(", ") + " from '" + parseResult.pack.name + "'.";

      LOG.info("%s", summary);

      // Include any non-fatal warnings (e.g., channel import failures) so the client can report what succeeded and what didn't.
      if(importResult.warnings.length > 0) {

        for(const warning of importResult.warnings) {

          LOG.warn("Import warning: %s.", warning);
        }
      }

      sendSuccess(res, {

        affectedKeys: everyListedChannel(),
        data: { linkHtml: generateServicesLink(), panelHtml: generateCustomProfilesPanel(), servicesPanelHtml: generateServicesPanel(), summary: importResult,
          warnings: importResult.warnings } satisfies PackImport,
        message: summary
      });
    } catch(error) {

      sendErrorResponse(res, error, "import service pack");
    }
  });

  // GET /config/profiles/export - Export one or more user profiles as a service pack. Accepts comma-separated profile keys.
  app.get("/config/profiles/export", (req: Request, res: Response): void => {

    try {

      // A query value repeats into an array when its name repeats, so each text value is read only when it is a string: a profile list that is not one answers
      // the required sentence, and a name that is empty or not text, read through readTextField, leaves the pack its default name.
      const profileParam = (typeof req.query["profile"] === "string") ? req.query["profile"] : "";
      const includeDomains = req.query["domains"] !== "0";
      const includeChannels = req.query["channels"] === "1";
      const name = readTextField(req.query["name"]) || undefined;

      if(!profileParam) {

        sendValidationError(res, "Profile key is required (use ?profile=key).");

        return;
      }

      // Split comma-separated keys and trim whitespace.
      const profileKeys = profileParam.split(",").map((k) => k.trim()).filter(Boolean);

      if(profileKeys.length === 0) {

        sendValidationError(res, "No valid profile keys provided.");

        return;
      }

      const pack = exportServicePack(profileKeys, { includeChannels, includeDomains, name: name ?? profileKeys.join(", ") });

      if(!pack) {

        sendNotFoundError(res, "None of the requested profiles were found.");

        return;
      }

      // Use the first profile key for the filename when exporting a single profile; fall back to a generic name for multi-profile packs or empty lists.
      const filename = ((profileKeys.length === 1) ? profileKeys[0] : undefined) ?? "prismcast";

      res.setHeader("Content-Type", "application/json");
      res.setHeader("Content-Disposition", "attachment; filename=\"" + filename + "-service-pack.json\"");
      res.send(stringifySorted(pack) + "\n");
    } catch(error) {

      sendErrorResponse(res, error, "export service pack");
    }
  });

  // POST /config/profiles/test - Start a test flow by navigating a visible browser tab to the candidate profile's URL for manual selector
  // verification (no profile behaviors are applied, though the page is prepared for its site's strategy before the load, since the flow starts login mode).
  app.post("/config/profiles/test", async (req: Request, res: Response): Promise<void> => {

    const body = readRequestBody<UntrustedBody<ProfileTestBody>>(req, res);

    if(!body) {

      return;
    }

    try {

      const url = readTextField(body.url);

      // The URL validator refuses an empty, malformed or non-web URL before the route opens a browser tab.
      const urlError = validateChannelUrl(url);

      if(urlError) {

        sendValidationError(res, urlError);

        return;
      }

      const result = await startLoginMode(url);

      if(!result.success) {

        sendValidationError(res, result.error ?? "Failed to start test.");

        return;
      }

      sendSuccess(res, { message: "Test page opened. The Chrome window should be visible." });
    } catch(error) {

      sendErrorResponse(res, error, "start test");
    }
  });

  // POST /config/profiles/test/check - Check CSS selectors against the live test page, each as the profile save stores it.
  app.post("/config/profiles/test/check", async (req: Request, res: Response): Promise<void> => {

    const body = readRequestBody<UntrustedBody<ProfileCheckBody>>(req, res);

    if(!body) {

      return;
    }

    try {

      const selectors = body.selectors;

      if(!selectors || (typeof selectors !== "object")) {

        sendValidationError(res, "Selectors object is required.");

        return;
      }

      // The profile save sweeps a profile's strings through this rule before it stores them, so each selector is checked as the stored profile holds it, one
      // pasted with an invisible character among them. A value that is no string is left as the sweep leaves it and reaches the page as posted.
      sanitizeStringFields(selectors);

      const page = getLoginPage();

      if(!page) {

        sendValidationError(res, "No active test page. Start a test first.");

        return;
      }

      /* Evaluate all selectors in a single evaluate call to avoid await-in-loop. The selectors arrive as an object whose values the route has not checked, and the
       * page hands querySelectorAll each value's string form, which is the string the query converts a value that is no string to, so each count and each refusal
       * reads as the query reads the value posted.
       */
      const counts = await evaluateWithAbort(page, (selectorMap: object) => {

        const output: Record<string, number> = {};

        for(const [ name, sel ] of Object.entries(selectorMap)) {

          try {

            output[name] = document.querySelectorAll(String(sel)).length;
          } catch {

            // A negative sentinel signals an invalid selector back across the evaluate boundary; the caller treats any count below zero as invalid.
            output[name] = -1;
          }
        }

        return output;
      }, [selectors]);

      const results: Record<string, { count: number; valid: boolean }> = {};

      for(const [ name, count ] of Object.entries(counts)) {

        results[name] = { count: Math.max(count, 0), valid: count >= 0 };
      }

      sendSuccess(res, { data: { results } satisfies SelectorCheck });
    } catch(error) {

      sendErrorResponse(res, error, "check selectors");
    }
  });

  // POST /config/profiles/test/done - End an active test flow.
  app.post("/config/profiles/test/done", async (_req: Request, res: Response): Promise<void> => {

    try {

      await endLoginMode();

      sendSuccess(res, { data: { panelHtml: generateCustomProfilesPanel() } satisfies ProfileTestEnd, message: "Test flow ended." });
    } catch(error) {

      sendErrorResponse(res, error, "end test");
    }
  });
}
