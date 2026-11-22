/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * table.ts: Channel table rendering for the PrismCast configuration interface.
 */
import { CHANNEL_KEY_PATTERN, TAG_NAME_MAX_LENGTH, TAG_NAME_PATTERN, getActiveTagVocabulary, getChannelEffectiveTags, getChannelListing,
  getChannelsParseErrorMessage, getEffectiveHdhrEnabled, getPredefinedScopeCounts, getTagRegistry, getUserChannelsFilePath, hasChannelsParseError,
  isPredefinedChannel, isPredefinedChannelDisabled, isUserChannel, isVisibleChannel, resolveChannelLogo, tagsMatch } from "../../../config/userChannels.ts";
import { CHANNEL_WEBSITE_TAG, countOwnOrders, getAllServiceTags, getChannelAvailability, getChannelServiceLabel, getChannelSource, getPredefinedDomainMap, getServiceMeta,
  getServiceTagForChannel, getSourceLabel, hasOwnOrder, listChannelSources, readTuneWalk, resolvePredefinedVariant, resolveSourceIcon,
  resolveSourceRead } from "../../../config/services.ts";
import type { ChannelAvailability, ServiceMeta } from "../../../config/services.ts";
import type { ChannelListingEntry, ChannelSortField, Nullable, ResolvedChannel } from "../../../types/index.ts";
import { ICON_BOLT, ICON_COPY, ICON_DELETE, ICON_DISABLE, ICON_EDIT, ICON_ENABLE, ICON_FILTER, ICON_HEALTH, ICON_LINK, ICON_LOGIN, ICON_MANAGE,
  ICON_REVERT, ICON_TRANSFER } from "../../icons.ts";
import { categorizeProfiles, getProfileForChannel, getProfiles } from "../../../config/profiles.ts";
import { describeSourceLogin, generateServiceList, generateServicesLink, generateSourcePanelShell, offeredServiceOrder } from "./servicesPanel.ts";
import { escapeHtml, formatTimeAgo, serializeAttrs } from "../../../utils/index.ts";
import { generateBadge, generateWizardModal, loginStateClass, serviceDisplaySpan } from "../../components.ts";
import { getCachedProviderChannels, getProviderDomainMap, getProviderGuideUrls, getProviderModuleInfo } from "../../../browser/channelSelection.ts";
import { getChannelSortKey, getSourcesSortKey, sortChannels } from "../../../config/channelSort.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CONFIG } from "../../../config/index.ts";
import { PREDEFINED_CHANNELS } from "../../../channels/index.ts";
import { PROFILE_CATEGORIES } from "../../../types/index.ts";
import type { ProfileInfo } from "../../../config/profiles.ts";
import { randomUUID } from "node:crypto";
import { readChannelTune } from "../../../config/health.ts";

// Optional column definitions for the channels table. These columns can be shown or hidden by the user via the column picker. The order here determines the
// column order in the table, slotted between Sources and Actions. Every optional column is sortable, so each field is one of the server's sort fields.
export const OPTIONAL_COLUMNS: readonly {
  readonly align: string; readonly cssClass: string; readonly field: ChannelSortField; readonly label: string; readonly width: string;
}[] = [

  { align: "center", cssClass: "col-chnum", field: "channelNumber", label: "Number", width: "70px" },
  { align: "center", cssClass: "col-hdhr", field: "hdhrEnabled", label: "HDHR", width: "55px" },
  { align: "center", cssClass: "col-stationid", field: "stationId", label: "Station ID", width: "100px" },
  { align: "left", cssClass: "col-profile", field: "profile", label: "Profile", width: "130px" },
  { align: "left", cssClass: "col-selector", field: "channelSelector", label: "Selector", width: "130px" },
  { align: "left", cssClass: "col-tags", field: "tags", label: "Tags", width: "150px" }
];

// Valid optional column field names, a set of strings because the display-prefs validator asks it about any string a request carries.
export const VALID_OPTIONAL_COLUMNS: ReadonlySet<string> = new Set(OPTIONAL_COLUMNS.map((c) => c.field));

// How many of the sources after the first a Sources cell shows as icons before it counts the rest.
const SOURCE_ICON_COUNT = 4;

/* These helper functions generate HTML for channel form fields. They are used by both the add and edit forms to reduce code duplication and ensure consistent
 * styling and behavior.
 */

/**
 * Options for generating a text input field.
 */
interface TextFieldOptions {

  // The value the per-field reset button substitutes when the field is customized. Rendered as the data-default HTML attribute that the client-side reset
  // reads. The attribute is emitted whenever defaultValue is set, independent of isCustomized; only the reset button's presence depends on isCustomized
  // being true.
  defaultValue?: string;

  // Whether the field shows its value and takes none (optional).
  disabled?: boolean;

  // Hint text displayed below the input (optional).
  hint?: string;

  // True when the user has explicitly customized this field (the field is present in their stored channel deltas, on either the canonical or active variant
  // entry). Determines whether the field renders with the "modified" visual treatment - left-border accent, blue dot, and per-field reset button. This is the
  // single source of truth for customization status; do not infer it from value comparison.
  isCustomized?: boolean;

  // Associates the input with a <datalist> for suggestions. When provided, a list attribute is added to the input and an empty <datalist> element is appended.
  list?: string;

  // HTML pattern attribute for validation (optional).
  pattern?: string;

  // Placeholder text (optional).
  placeholder?: string;

  // Whether the field is required.
  required?: boolean;

  // Input type (text, url, etc). Defaults to "text".
  type?: string;
}

/**
 * Generates HTML for a text input form field with label and optional hint.
 * @param id - The input element ID.
 * @param name - The input name attribute.
 * @param label - The label text.
 * @param value - The current value.
 * @param options - Additional options (hint, list, pattern, placeholder, required, type).
 * @returns Array of HTML strings for the form row.
 */
export function generateTextField(id: string, name: string, label: string, value: string, options: TextFieldOptions = {}): string[] {

  const lines: string[] = [];
  const inputType = options.type ?? "text";
  const listAttr = options.list ? " list=\"" + options.list + "\"" : "";
  const required = options.required ? " required" : "";
  const disabled = options.disabled ? " disabled" : "";
  const pattern = options.pattern ? " pattern=\"" + options.pattern + "\"" : "";
  const placeholder = options.placeholder ? " placeholder=\"" + escapeHtml(options.placeholder) + "\"" : "";

  // Modification tracking is driven by storage provenance (isCustomized), not value comparison. A field is customized iff the user has explicitly set it on
  // the canonical or active variant stored entry - that is the single source of truth, supplied by getChannelCustomizations in the storage layer.
  const isModified = options.isCustomized === true;
  const modifiedClass = isModified ? " modified" : "";
  const modifiedDot = isModified ? "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>" : "";
  const defaultAttr = (options.defaultValue !== undefined) ? " data-default=\"" + escapeHtml(options.defaultValue) + "\"" : "";
  const resetBtn = isModified ? "<button type=\"button\" class=\"btn-reset\" title=\"Reset to predefined default\" aria-label=\"Reset to predefined default\" " +
    "data-click-action=\"" + ACTIONS.resetChannelField + "\" data-field-id=\"" + id + "\">&#8635;</button>" : "";

  // The modified dot is the label's first child in every channel-form row, as the settings form places it, so it keeps its size beside a field that shrinks.
  lines.push("<div class=\"form-row" + modifiedClass + "\">");
  lines.push("<label for=\"" + id + "\">" + modifiedDot + label + "</label>");
  lines.push("<input class=\"form-input\" type=\"" + inputType + "\" id=\"" + id + "\" name=\"" + name + "\"" + required + disabled + listAttr + pattern +
    placeholder + defaultAttr + " value=\"" + escapeHtml(value) + "\">" + resetBtn);
  lines.push("</div>");

  // When a datalist ID is specified, append an empty <datalist> element outside the form-row flex container. The client-side JavaScript populates it dynamically
  // based on the URL field value.
  if(options.list) {

    lines.push("<datalist id=\"" + options.list + "\"></datalist>");
  }

  if(options.hint) {

    lines.push("<div class=\"hint\">" + options.hint + "</div>");
  }

  return lines;
}

/**
 * Options for the profile dropdown field.
 */
interface ProfileDropdownOptions {

  // Used as the data-default attribute for the per-field reset button. Should be supplied alongside isCustomized=true.
  defaultProfile?: string;

  // Whether the field shows its value and takes none.
  disabled?: boolean;

  // The name the select posts under. Defaults to "profile".
  fieldName?: string;

  // True when the user has explicitly customized the profile field (presence in stored deltas). Drives the modified visual treatment and the per-field reset button.
  // Independent of value comparison - storage provenance is the single source of truth.
  isCustomized?: boolean;

  // Whether to show the hint text with the profile reference link. Defaults to true.
  showHint?: boolean;
}

/**
 * Generates HTML for the profile dropdown field with descriptions as tooltips and summaries inline.
 * @param id - The select element ID.
 * @param selectedProfile - The currently selected profile (empty string for autodetect).
 * @param profiles - List of available profiles with descriptions and summaries.
 * @param options - The field's options. See ProfileDropdownOptions.
 * @returns Array of HTML strings for the form row.
 */
export function generateProfileDropdown(id: string, selectedProfile: string, profiles: readonly ProfileInfo[], options: ProfileDropdownOptions = {}): string[] {

  const { defaultProfile, disabled = false, fieldName = "profile", isCustomized, showHint = true } = options;
  const lines: string[] = [];
  const groups = categorizeProfiles(profiles);

  // Modification tracking is driven by storage provenance (isCustomized), not value comparison. Symmetric with generateTextField.
  const isModified = isCustomized === true;
  const modifiedClass = isModified ? " modified" : "";
  const modifiedDot = isModified ? "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>" : "";
  const defaultAttr = (defaultProfile !== undefined) ? " data-default=\"" + escapeHtml(defaultProfile) + "\"" : "";
  const resetBtn = isModified ? "<button type=\"button\" class=\"btn-reset\" title=\"Reset to predefined default\" aria-label=\"Reset to predefined default\" " +
    "data-click-action=\"" + ACTIONS.resetChannelField + "\" data-field-id=\"" + id + "\">&#8635;</button>" : "";

  // Helper to generate option elements for a profile.
  const renderOption = (profile: ProfileInfo): string => {

    const selected = (profile.name === selectedProfile) ? " selected" : "";
    const title = profile.description ? " title=\"" + escapeHtml(profile.description) + "\"" : "";
    const displayText = profile.summary ? profile.name + " \u2014 " + profile.summary : profile.name;

    return "<option value=\"" + escapeHtml(profile.name) + "\"" + title + selected + ">" + escapeHtml(displayText) + "</option>";
  };

  lines.push("<div class=\"form-row" + modifiedClass + "\">");
  lines.push("<label for=\"" + id + "\">" + modifiedDot + "Profile</label>");

  // The select carries no field-width class: a channel form lets it shrink below its widest option at every width, so a width minimum would never apply here.
  lines.push("<select class=\"form-select\" id=\"" + id + "\" name=\"" + escapeHtml(fieldName) + "\"" + (disabled ? " disabled" : "") + defaultAttr + ">");
  lines.push("<option value=\"\">Autodetect (Recommended)</option>");

  // One optgroup per category, in the table's display order. The "(needs selector)" note is keyed on requiresSelector so the label and the reference's
  // selector guide stay tied to the same property rather than to a repeated category name. An empty category renders nothing.
  for(const category of PROFILE_CATEGORIES) {

    const group = groups[category.key];

    if(group.length === 0) {

      continue;
    }

    lines.push("<optgroup label=\"" + category.title + (category.requiresSelector ? " (needs selector)" : "") + "\">");

    for(const profile of group) {

      lines.push(renderOption(profile));
    }

    lines.push("</optgroup>");
  }

  lines.push("</select>" + resetBtn);
  lines.push("</div>");

  if(showHint) {

    lines.push("<div class=\"hint\">Autodetect uses predefined profiles for known sites. If the video doesn't play or doesn't fill the picture, " +
      "try experimenting with different profiles. ");
    lines.push("<a href=\"#\" data-click-action=\"" + ACTIONS.toggleProfileReference + "\" data-click-prevent-default>View profile reference</a></div>");
  }

  return lines;
}

/**
 * Generates HTML for the profile reference section. This collapsible section provides detailed documentation for all available profiles, grouped by category to
 * help users understand which profile to select for their site.
 * @param profiles - List of available profiles with descriptions and summaries.
 * @returns HTML string for the profile reference section.
 */
function generateProfileReference(profiles: ProfileInfo[]): string {

  const lines: string[] = [];

  const groups = categorizeProfiles(profiles);

  lines.push("<div id=\"profile-reference\" class=\"profile-reference\" style=\"display: none;\">");
  lines.push("<div class=\"profile-reference-header\">");
  lines.push("<h3>Profile Reference</h3>");
  lines.push("<button type=\"button\" class=\"profile-reference-close\" aria-label=\"Close\" data-click-action=\"" +
    ACTIONS.toggleProfileReference + "\">\u2715</button>");
  lines.push("</div>");
  lines.push("<p class=\"reference-intro\">Profiles configure how PrismCast interacts with different video players. Autodetect uses predefined " +
    "profiles for known sites. If the video doesn't play or doesn't fill the picture, use this reference to experiment with different profiles.</p>");

  // One block per category, in the table's display order, each rendering the table's own title and description. An empty category renders nothing.
  for(const category of PROFILE_CATEGORIES) {

    const group = groups[category.key];

    if(group.length === 0) {

      continue;
    }

    lines.push("<div class=\"profile-category\">");
    lines.push("<h4>" + category.title + " Profiles</h4>");
    lines.push("<p class=\"category-desc\">" + escapeHtml(category.description) + "</p>");
    lines.push("<dl class=\"profile-list\">");

    for(const profile of group) {

      lines.push("<dt>" + escapeHtml(profile.name) + "</dt>");
      lines.push("<dd>" + escapeHtml(profile.description || "No description provided.") + "</dd>");
    }

    lines.push("</dl>");

    // The channel-selector guide belongs to the category whose profiles need a selector, so it is keyed on requiresSelector rather than on a category name.
    if(category.requiresSelector) {

      // Per-strategy guidance for finding Channel Selector values. Organized by strategy type since the same strategy can be used across multiple profiles.
      lines.push("<h4 class=\"selector-guide-heading\">Finding Your Channel Selector</h4>");
      lines.push("<p class=\"category-desc\">Predefined channels already have Channel Selector values set. For custom channels, the value depends on the " +
        "profile's strategy type:</p>");
      lines.push("<dl class=\"profile-list\">");
      lines.push("<dt>disneyPlus, multiChannelThumbnails, multiChannelTiles (element selector)</dt>");
      lines.push("<dd>These profiles use a <code>matchSelector</code> CSS template to find the channel element. The default pattern matches image URLs: " +
        "right-click the channel's image on the site \u2192 Inspect Element \u2192 find the &lt;img&gt; tag \u2192 copy a unique portion " +
        "of the <code>src</code> URL that identifies the channel (e.g., \"espn\" from a URL containing \"poster_linear_espn_none\"). " +
        "Custom <code>matchSelector</code> patterns can match any attribute (aria-label, data-testid, title, etc.).</dd>");
      lines.push("<dt>foxLive (station code)</dt>");
      lines.push("<dd>Inspect a channel logo in the guide \u2192 find the <code>&lt;button&gt;</code> inside <code>GuideChannelLogo</code> \u2192 use " +
        "the <code>title</code> attribute value (e.g., BTN, FOXD2C, FS1, FS2, FWX).</dd>");
      lines.push("<dt>hboMax (channel name)</dt>");
      lines.push("<dd>Inspect a channel tile in the HBO rail \u2192 find the <code>&lt;p aria-hidden=\"true\"&gt;</code> element \u2192 use the text " +
        "content (e.g., HBO, HBO Comedy, HBO Drama, HBO Hits, HBO Movies).</dd>");
      lines.push("<dt>huluLive (channel name)</dt>");
      lines.push("<dd>Inspect a channel entry in the guide \u2192 find the <code>data-testid</code> attribute starting with " +
        "<code>live-guide-channel-kyber-</code> \u2192 use the portion after that prefix. The name may differ from the logo shown " +
        "(e.g., the full name rather than an abbreviation). For local affiliates (ABC, CBS, FOX, NBC), use the network name \u2014 PrismCast " +
        "resolves the local station automatically.</dd>");
      lines.push("<dt>slingLive (channel name)</dt>");
      lines.push("<dd>Inspect a channel entry in the guide \u2192 find the <code>data-testid</code> attribute starting with <code>channel-</code> " +
        "\u2192 use the portion after that prefix. The name may differ from the logo shown (e.g., \"FOX Sports 1\" not \"FS1\"). For local " +
        "affiliates (ABC, CBS, FOX, NBC), use the network name \u2014 PrismCast resolves the local station automatically.</dd>");
      lines.push("<dt>youtubeTV (channel name)</dt>");
      lines.push("<dd>Use the name shown under the channel's logo in the guide (e.g., CNN). " +
        "For locals, use the network name (e.g., NBC) \u2014 a local affiliate listed as the network name followed by its channel number is resolved " +
        "automatically. PBS resolves to the local affiliate in major markets.</dd>");
      lines.push("</dl>");
    }

    lines.push("</div>");
  }

  lines.push("</div>");

  return lines.join("\n");
}

/**
 * Options for the advanced fields section of the channel add/edit form.
 */
interface AdvancedFieldOptions {

  // Current channel number value (empty string for none).
  channelNumberValue?: string;

  // Current channel selector value (empty string for none).
  channelSelectorValue?: string;

  // Set of field names the user has explicitly customized (presence in stored deltas, on either canonical or active variant entry). Drives the "modified"
  // visual treatment for each field. Independent of value comparison - storage provenance is the single source of truth. Field names use the form-input
  // names (channelNumber, channelSelector, forceCapture, guideTitle, hdhrEnabled, logoUrl, stationId, tags). Omit for forms with no predefined baseline (add,
  // user-created).
  customizedFields?: ReadonlySet<string>;

  // Reset values for each field. Each entry is the stringified default value the form embeds into the data-default attribute on the input - resetValueFor in
  // the caller handles all stringification (boolean -> "true"/"false", arrays -> comma-joined). Required when customizedFields contains the field; ignored
  // otherwise. Uniform `string | undefined` shape across every field, including hdhrEnabled and tags.
  defaults?: {

    channelNumber?: string;
    channelSelector?: string;
    forceCapture?: string;
    guideTitle?: string;
    hdhrEnabled?: string;
    logoUrl?: string;
    stationId?: string;
    tags?: string;
  };

  // Whether the channel is locked to screen capture, skipping native HLS extraction. Defaults to false.
  forceCapture?: boolean;

  // Current guide title value (empty string for none).
  guideTitleValue?: string;

  // Whether the channel is included in the HDHomeRun/Plex lineup. Defaults to true.
  hdhrEnabled?: boolean;

  // Current logo URL value (empty string for none).
  logoUrlValue?: string;

  // Whether to display hint text beneath each field. Defaults to true.
  showHints?: boolean;

  // Current station ID value (empty string for none).
  stationIdValue?: string;

  // Current tags as a comma-separated string (empty string for none).
  tagsValue?: string;
}

/**
 * Options for the channel selector field, on the add form and on a source's row.
 */
interface ChannelSelectorFieldOptions {

  // The reset value the field embeds, when the field is customized.
  defaultValue?: string;

  // Whether the field shows its value and takes none.
  disabled?: boolean;

  // The name the input posts under. Defaults to "channelSelector".
  fieldName?: string;

  // True when the user has explicitly customized this field.
  isCustomized?: boolean;

  // Whether to display the field's hint and placeholder. Defaults to true.
  showHints?: boolean;
}

/**
 * Generates HTML for the channel selector field, whose datalist the page fills from the URL beside it.
 * @param idPrefix - Prefix for the element IDs.
 * @param value - The field's current value.
 * @param options - The field's options. See ChannelSelectorFieldOptions.
 * @returns Array of HTML strings for the field.
 */
export function generateChannelSelectorField(idPrefix: string, value: string, options: ChannelSelectorFieldOptions = {}): string[] {

  const { defaultValue, disabled, fieldName = "channelSelector", isCustomized, showHints = true } = options;

  // The guide-based service list is derived from the provider module registry so it stays current as services are added.
  const guideProviderNames = getProviderModuleInfo().map((p) => p.label).sort().join(", ");
  const hint = showHints ?
    "Identifies which channel to select on sites that host multiple live streams. Known values are suggested when the URL matches a supported site. " +
    "For guide-based profiles (" + guideProviderNames + "), use the channel name or station code from the guide. " +
    "For tile and thumbnail profiles, right-click the channel element \u2192 Inspect \u2192 copy a unique value matching the profile's selector pattern " +
    "(typically a portion of the image src URL)." :
    undefined;

  return generateTextField(idPrefix + "-channelSelector", fieldName, "Channel Selector", value, { defaultValue, disabled, hint, isCustomized,
    list: idPrefix + "-selectorList", placeholder: showHints ? "e.g., ESPN" : undefined });
}

/**
 * Generates HTML for a channel's identity fields, grouped so a form can lay them out in its own order: the editor's Details tab shows them flat, and the add form keeps
 * them behind its toggle with the channel selector among them.
 * @param idPrefix - Prefix for element IDs ("add" or "edit").
 * @param options - Field values, defaults, and customization metadata. See AdvancedFieldOptions.
 * @returns The channel number field, the guide fields (station ID, guide title, logo URL), and the lineup fields (tags, HDHomeRun toggle, force capture).
 */
export function generateChannelFieldGroups(idPrefix: string, options: AdvancedFieldOptions = {}): { channelNumber: string[]; guide: string[]; lineup: string[] } {

  const { channelNumberValue = "", forceCapture = false, guideTitleValue = "", hdhrEnabled = true, logoUrlValue = "", showHints = true, stationIdValue = "",
    tagsValue = "" } = options;
  const channelNumber: string[] = [];
  const guide: string[] = [];
  const lineup: string[] = [];

  // Station ID.
  const stationIdHint = showHints ? "Optional Gracenote station ID for guide data (tvc-guide-stationid)." : undefined;
  const defs = options.defaults;
  const customized = options.customizedFields;

  guide.push(...generateTextField(idPrefix + "-stationId", "stationId", "Station ID", stationIdValue,
    { defaultValue: defs?.stationId, hint: stationIdHint, isCustomized: customized?.has("stationId"), placeholder: showHints ? "e.g., 12345" : undefined }));

  // Guide title override. When set, this value replaces the channel name in the M3U playlist's tvg-name attribute and guide placeholder airings.
  const guideTitleHint = showHints ? "Optional title for guide display. When set, overrides the channel name in the M3U playlist (tvg-name)." : undefined;

  guide.push(...generateTextField(idPrefix + "-guideTitle", "guideTitle", "Guide Title", guideTitleValue,
    { defaultValue: defs?.guideTitle, hint: guideTitleHint, isCustomized: customized?.has("guideTitle"),
      placeholder: showHints ? "e.g., Flighty Airport Delays" : undefined }));

  // Custom logo URL. When set, this value is emitted as the tvg-logo attribute in the M3U playlist.
  const logoUrlHint = showHints ? "Optional logo URL for the channel. Overrides any logo derived from Channels DVR." : undefined;

  guide.push(...generateTextField(idPrefix + "-logoUrl", "logoUrl", "Logo URL", logoUrlValue,
    { defaultValue: defs?.logoUrl, hint: logoUrlHint, isCustomized: customized?.has("logoUrl"),
      placeholder: showHints ? "https://example.com/logo.png" : undefined, type: "url" }));

  // Channel number for Channels DVR and Plex integration.
  const channelNumberHint = showHints ?
    "Optional numeric channel number for guide matching in Channels DVR and Plex." :
    undefined;

  channelNumber.push(...generateTextField(idPrefix + "-channelNumber", "channelNumber", "Channel Number", channelNumberValue,
    { defaultValue: defs?.channelNumber, hint: channelNumberHint, isCustomized: customized?.has("channelNumber"),
      placeholder: showHints ? "e.g., 501" : undefined }));

  // Tags field: checkbox grid of the active tag vocabulary. Checked tags are collected into a hidden input as a comma-separated value on form submission.
  // This prevents users from entering tag names that don't exist in the managed vocabulary.
  const vocabulary = getActiveTagVocabulary();
  const currentTags = tagsValue ? tagsValue.split(",").map((t) => t.trim()).filter((t) => t.length > 0) : [];

  if(vocabulary.length > 0) {

    // Tags are an identity field stored on the canonical entry. Customization is presence in the canonical-stored entry, surfaced via customizedFields.
    const tagsModified = customized?.has("tags") === true;
    const tagsModifiedClass = tagsModified ? " modified" : "";
    const tagsModifiedDot = tagsModified ? "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>" : "";
    const tagsDefaultAttr = (defs?.tags !== undefined) ? " data-default=\"" + escapeHtml(defs.tags) + "\"" : "";

    lineup.push("<div class=\"form-row" + tagsModifiedClass + "\">");
    lineup.push("<label>" + tagsModifiedDot + "Tags</label>");
    lineup.push("<input type=\"hidden\" name=\"tags\" id=\"" + idPrefix + "-tags-hidden\" value=\"" + escapeHtml(tagsValue) + "\"" + tagsDefaultAttr + ">");
    lineup.push("<div class=\"tag-checkbox-grid\">");

    for(const tag of vocabulary) {

      const checked = currentTags.some((t) => tagsMatch(t, tag)) ? " checked" : "";

      lineup.push("<label class=\"tag-checkbox-label\">" +
        "<input type=\"checkbox\" class=\"tag-checkbox\" data-tag=\"" + escapeHtml(tag) + "\"" + checked +
        " data-change-action=\"" + ACTIONS.updateTagsHidden + "\">" + generateBadge(tag, { variant: "tag" }) + "</label>");
    }

    lineup.push("</div>");

    if(showHints) {

      lineup.push("<div class=\"hint\">Select tags for playlist filtering. Manage available tags via Manage Channels &gt; Manage Tags.</div>");
    }

    lineup.push("</div>");
  }

  // HDHomeRun lineup inclusion. A hidden input provides the "false" value when the checkbox is unchecked (unchecked checkboxes are not submitted in FormData).
  // When checked, the checkbox value "true" overwrites the hidden input's "false" since it appears later in DOM order.
  const hdhrChecked = hdhrEnabled ? " checked" : "";
  // Customization is presence in stored deltas (identity field, lives on canonical entry); surfaced via customizedFields. The default value (when present)
  // arrives pre-stringified as "true" or "false" from resetValueFor -> getEffectiveHdhrEnabled, so it goes directly into the data-default attribute.
  const hdhrModified = customized?.has("hdhrEnabled") === true;
  const hdhrModifiedClass = hdhrModified ? " modified" : "";
  const hdhrModifiedDot = hdhrModified ? "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>" : "";
  const hdhrDefaultAttr = (defs?.hdhrEnabled !== undefined) ? " data-default=\"" + defs.hdhrEnabled + "\"" : "";
  const hdhrHint = showHints ? "When unchecked, this channel is hidden from the HDHomeRun lineup and not available in Plex." : undefined;

  lineup.push("<div class=\"form-row form-row-checkbox" + hdhrModifiedClass + "\">");
  lineup.push("<label for=\"" + idPrefix + "-hdhrEnabled\">" + hdhrModifiedDot + "Include in HDHomeRun/Plex Lineup</label>");
  lineup.push("<input type=\"hidden\" name=\"hdhrEnabled\" value=\"false\">");
  lineup.push("<input type=\"checkbox\" id=\"" + idPrefix + "-hdhrEnabled\" name=\"hdhrEnabled\" value=\"true\"" + hdhrChecked + hdhrDefaultAttr + ">");
  lineup.push("</div>");

  if(hdhrHint) {

    lineup.push("<div class=\"hint\">" + hdhrHint + "</div>");
  }

  // Force screen capture. There is no hidden-input partner here: this field's default is false, so an unchecked box submitting nothing is unambiguous and the
  // stored shape stays sparse. The value="true" the checkbox carries is the exact token parseFormBody tests for.
  const forceCaptureChecked = forceCapture ? " checked" : "";
  // Customization is presence in stored deltas (identity field, lives on canonical entry); surfaced via customizedFields. The default value arrives
  // pre-stringified from resetValueFor, which yields the empty string for a field no predefined source declares - and the empty string unchecks the box.
  const forceCaptureModified = customized?.has("forceCapture") === true;
  const forceCaptureModifiedClass = forceCaptureModified ? " modified" : "";
  const forceCaptureModifiedDot = forceCaptureModified ? "<span class=\"modified-dot\" title=\"Modified from predefined default\"></span>" : "";
  const forceCaptureDefaultAttr = (defs?.forceCapture !== undefined) ? " data-default=\"" + defs.forceCapture + "\"" : "";
  const forceCaptureHint = showHints ?
    "When checked, this channel always uses screen capture, skipping native HLS streaming. Useful for sites whose native stream misbehaves." :
    undefined;

  lineup.push("<div class=\"form-row form-row-checkbox" + forceCaptureModifiedClass + "\">");
  lineup.push("<label for=\"" + idPrefix + "-forceCapture\">" + forceCaptureModifiedDot + "Force capture</label>");
  lineup.push("<input type=\"checkbox\" id=\"" + idPrefix + "-forceCapture\" name=\"forceCapture\" value=\"true\"" + forceCaptureChecked +
    forceCaptureDefaultAttr + ">");
  lineup.push("</div>");

  if(forceCaptureHint) {

    lineup.push("<div class=\"hint\">" + forceCaptureHint + "</div>");
  }

  return { channelNumber, guide, lineup };
}

/**
 * Generates HTML for the add form's advanced fields section (station ID, guide title, logo URL, channel selector, channel number, tags, HDHomeRun toggle, force capture).
 * @param idPrefix - Prefix for element IDs.
 * @param options - Field values, defaults, and customization metadata. See AdvancedFieldOptions.
 * @returns Array of HTML strings for the advanced fields section.
 */
function generateAdvancedFields(idPrefix: string, options: AdvancedFieldOptions = {}): string[] {

  const { channelNumber, guide, lineup } = generateChannelFieldGroups(idPrefix, options);
  const advancedId = idPrefix + "-advanced";

  // The control is a button, so the keyboard reaches it, and it says whether its section is open. The page's script finds the section by data-advanced-id.
  return [
    "<button type=\"button\" class=\"btn-link advanced-toggle\" aria-expanded=\"false\" aria-controls=\"" + advancedId + "\" data-click-action=\"" +
      ACTIONS.toggleAdvancedFields + "\" data-advanced-id=\"" + advancedId + "\">Show Advanced Options</button>",
    "<div id=\"" + advancedId + "\" class=\"advanced-fields\">",
    ...guide,
    ...generateChannelSelectorField(idPrefix, options.channelSelectorValue ?? "", { defaultValue: options.defaults?.channelSelector,
      isCustomized: options.customizedFields?.has("channelSelector"), showHints: options.showHints }),
    ...channelNumber,
    ...lineup,
    "</div>"
  ];
}

/**
 * Generates JavaScript variables for channel selector datalist population. Produces the datalist variables: `channelSelectorsByDomain` maps URL hostnames to known
 * channel selector values (from predefined channels and cached service discovery), `serviceByDomain` maps service guide URL hostnames to service slugs for
 * client-side async discovery, `serviceGuideUrl` maps service slugs to their guide URLs for URL correction hints, and `predefinedByDomain` maps domains to
 * predefined channel summaries so the manual add form can show inline hints without a server round-trip. Embedded as a `<script>` block in the channels panel.
 *
 * @returns JavaScript variable declarations ready to embed in a `<script>` tag.
 */
function generateChannelSelectorData(): string {

  const byDomain: Record<string, { label: string; stationId?: string; value: string }[]> = {};
  const seen: Record<string, Set<string>> = {};

  for(const [ key, raw ] of Object.entries(PREDEFINED_CHANNELS)) {

    if(!raw.channelSelector) {

      continue;
    }

    // Use the resolved channel (with inheritance from the canonical) so stationId, name, and other inherited fields are populated correctly for variants.
    // The channelSelector is captured from the raw entry (already validated as non-null) to avoid non-null assertions on the resolved channel's optional field.
    // resolvePredefinedVariant returns a fully-typed ResolvedChannel for both canonical and variant keys; defensive skip for the rare missing-canonical case.
    const selector = raw.channelSelector;
    const channel = resolvePredefinedVariant(key);

    if(!channel) {

      continue;
    }

    const hostname = new URL(channel.url).hostname;

    seen[hostname] ??= new Set();

    if(seen[hostname].has(selector)) {

      continue;
    }

    seen[hostname].add(selector);
    byDomain[hostname] ??= [];
    byDomain[hostname].push({ label: channel.name ?? selector, stationId: channel.stationId, value: selector });
  }

  // Merge cached service-discovered channels into the domain map. Predefined entries take precedence - we only add discovered channels whose channelSelector
  // value is not already present for that domain. This enriches the datalist with the full service lineup when precaching or prior discovery has run.
  for(const provider of getCachedProviderChannels()) {

    const seenForHost = seen[provider.hostname] ??= new Set();
    const entriesForHost = byDomain[provider.hostname] ??= [];

    for(const entry of provider.entries) {

      if(!seenForHost.has(entry.value)) {

        seenForHost.add(entry.value);
        entriesForHost.push(entry);
      }
    }
  }

  // Build the hostname->slug map and slug->guideUrl map for all services (including those with cold caches) so the client-side fetch can trigger discovery for any
  // service domain and the URL hint can suggest the correct guide URL.
  const serviceByDomain = getProviderDomainMap();
  const serviceGuideUrl = getProviderGuideUrls();

  // Sort entries within each domain alphabetically by label for consistent ordering in the datalist dropdown.
  for(const entries of Object.values(byDomain)) {

    entries.sort((a, b) => a.label.localeCompare(b.label));
  }

  return "var channelSelectorsByDomain = " + JSON.stringify(byDomain) + ";\n" +
    "var serviceByDomain = " + JSON.stringify(serviceByDomain) + ";\n" +
    "var serviceGuideUrl = " + JSON.stringify(serviceGuideUrl) + ";\n" +
    "var predefinedByDomain = " + JSON.stringify(getPredefinedDomainMap()) + ";";
}

/**
 * Generates the tag column filter dropdown content. This is the single source of truth for the filter checkbox list - used for both the initial header render
 * and for incremental updates after tag CRUD operations. The dropdown shell (button, dropdown-menu wrapper) is rendered by the header generator; this function
 * provides only the inner content (checkbox labels + "Show All" item).
 * @returns HTML string for the filter dropdown content.
 */
export function generateTagFilterContent(): string {

  const vocabulary = getActiveTagVocabulary();
  const lines: string[] = [];

  for(const tag of vocabulary) {

    lines.push("<label class=\"provider-option\">" +
      "<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"" + escapeHtml(tag) + "\" checked data-change-action=\"" +
      ACTIONS.applyTagColumnFilter + "\"> " + escapeHtml(tag) + "</label>");
  }

  if(vocabulary.length > 0) {

    lines.push("<div class=\"dropdown-divider\"></div>");
    lines.push("<button type=\"button\" class=\"dropdown-item\" id=\"tag-filter-toggle\" data-click-action=\"" + ACTIONS.toggleTagColumnFilter +
      "\">Show None</button>");
  }

  return lines.join("");
}

/**
 * Generates the Tag Management modal body HTML. This is the single source of truth for tag manager content - used for both the initial server render and for
 * incremental updates after tag CRUD operations. The endpoints return this HTML in the response so the client can replace the modal content without a page reload.
 * @returns HTML string for the tag manager body (tag list, input field, deleted tags section).
 */
export function generateTagManagerBody(): string {

  const vocabulary = getActiveTagVocabulary();
  const registry = getTagRegistry();

  // Build the tag list HTML. Each tag is a badge with a delete button and inline rename on click.
  const tagListItems: string[] = [];

  for(const tag of vocabulary) {

    tagListItems.push("<div class=\"tag-manager-item\" data-tag=\"" + escapeHtml(tag) + "\">" +
      generateBadge(tag, { action: ACTIONS.startTagRename, className: "tag-editable", dataAttributes: { "tag-name": tag }, title: "Click to rename", variant: "tag" }) +
      "<button type=\"button\" class=\"btn-icon btn-icon-delete\" title=\"Delete tag\" data-click-action=\"" +
      ACTIONS.deleteTag + "\" data-tag-name=\"" + escapeHtml(tag) +
      "\">" + ICON_DELETE + "</button></div>");
  }

  // Deleted predefined tags section - show restore option for tags the user has deleted.
  const deletedItems: string[] = [];

  for(const tag of registry.deletedTags) {

    deletedItems.push("<div class=\"tag-manager-item tag-deleted\" data-tag=\"" + escapeHtml(tag) + "\">" +
      generateBadge(tag, { variant: "tag" }) + " <span class=\"tag-annotation\">(deleted)</span>" +
      "<button type=\"button\" class=\"btn-icon\" title=\"Restore tag\" data-click-action=\"" + ACTIONS.restoreTag + "\" data-tag-name=\"" + escapeHtml(tag) +
      "\">" + ICON_REVERT + "</button></div>");
  }

  return "<div class=\"tag-manager\">" +
    "<p class=\"wizard-hint\">Create and manage the tag vocabulary. Tags can be assigned to channels via the channel table " +
    "for playlist filtering and organization.</p>" +
    "<div class=\"tag-manager-add\">" +
    "<input type=\"text\" id=\"tag-manager-input\" placeholder=\"New tag name\" maxlength=\"" + String(TAG_NAME_MAX_LENGTH) + "\" " +
    "pattern=\"" + TAG_NAME_PATTERN + "\" data-keydown-action=\"" + ACTIONS.createTagOnEnter + "\">" +
    "<button type=\"button\" class=\"btn btn-primary btn-sm\" data-click-action=\"" + ACTIONS.createTag + "\">Add</button>" +
    "</div>" +
    "<div id=\"tag-manager-error\" class=\"wizard-error\" style=\"display: none;\"></div>" +
    "<div id=\"tag-manager-list\" class=\"tag-manager-list\">" +
    (tagListItems.length > 0 ? tagListItems.join("") : "<div class=\"empty-state-text\">No tags defined.</div>") +
    "</div>" +
    (deletedItems.length > 0 ? "<div class=\"tag-manager-section-label\">Deleted Predefined Tags</div>" +
      "<div id=\"tag-manager-deleted\" class=\"tag-manager-list\">" + deletedItems.join("") + "</div>" : "") +
    "</div>";
}

/**
 * Generates the Tag Management modal shell using the wizard modal infrastructure for consistent styling.
 * @returns HTML string for the complete tag management modal.
 */
function generateTagManagementModal(): string {

  return generateWizardModal({

    body: generateTagManagerBody(),
    buttons: [
      { action: ACTIONS.closeTagManager, label: "Done", position: "right", variant: "primary" }
    ],
    closeAction: ACTIONS.closeTagManager,
    id: "tag-manager-modal",
    title: "Manage Tags",
    width: "420px"
  });
}

/**
 * Generates the Browse Channels wizard modal. Steps: the service picker grid, then channel discovery and management. Channel state detection
 * (new, switch, current) is handled server-side by the annotated discovery response - no client-side matching logic is needed. Service and guide URL data are
 * embedded as JSON data blocks for the client-side wizard controller.
 * @returns HTML string for the browse modal.
 */
function generateBrowseModal(): string {

  // Build the service info array from the provider module registry. The client uses this to render the service picker.
  const providers = getProviderModuleInfo();
  const guideUrls = getProviderGuideUrls();

  return generateWizardModal({

    buttons: [
      { id: "browse-back", label: "Back", position: "left", role: "back", visible: false },
      { label: "Cancel", position: "right", role: "close" },
      { action: ACTIONS.submitBrowseChannels, id: "browse-add-btn", label: "Apply", position: "right", variant: "primary", visible: false }
    ],
    contentId: "browse-content",
    dataBlocks: [
      "<script type=\"application/json\" id=\"browse-services-data\">" + JSON.stringify(providers) + "</script>",
      "<script type=\"application/json\" id=\"browse-guide-urls-data\">" + JSON.stringify(guideUrls) + "</script>"
    ],
    description: "Choose which of a service's channels PrismCast may use. A check adds the service as a source for that channel. Unchecking turns that source off, and " +
      "deletes a channel you added on only this service.",
    id: "browse-modal",
    steps: [ "Service", "Channels" ],
    title: "Browse Channels",
    titleId: "browse-title"
  });
}

/**
 * Generates the Service Setup wizard modal. Steps: Services (the ranked list), Log in (sequential auth), Channels (summary + finish). The list stands beside the content
 * the client rewrites on each step, so its rows and what the user has done to them outlive a step. The setupCompleted flag is embedded as a data attribute so the client
 * can auto-show the wizard on first visit.
 * @returns HTML string for the setup wizard modal.
 */
function generateSetupWizardModal(): string {

  // getAllServiceTags is the single source of truth for service metadata (domain, iconUrl, displayName), which the login steps name each service by. Channel Website has
  // no login.
  const tags = getAllServiceTags().filter((t) => t.tag !== CHANNEL_WEBSITE_TAG);

  return generateWizardModal({

    body: "<div id=\"setup-content\"></div><div id=\"setup-service-list\">" + generateServiceList({ idPrefix: "setup", order: offeredServiceOrder() }) +
      "</div>",
    buttons: [
      { id: "setup-back", label: "Back", position: "left", role: "back", visible: false },
      { action: ACTIONS.skipSetup, id: "setup-skip", label: "Skip Setup", position: "right" },
      { id: "setup-next", label: "Next", position: "right", role: "next", variant: "primary" },
      { action: ACTIONS.finishSetup, id: "setup-finish", label: "Finish", position: "right", variant: "primary", visible: false }
    ],
    contentId: "setup-body",
    dataAttributes: { "setup-completed": CONFIG.channels.setupCompleted ? "true" : "false" },
    dataBlocks: [
      "<script type=\"application/json\" id=\"setup-services-data\">" + JSON.stringify(tags) + "</script>"
    ],
    description: "Set up your streaming services: rank the services you have, log in, and choose your channels.",
    errorId: "setup-error",
    id: "setup-modal",
    steps: [ "Services", "Log in", "Channels" ],
    stepsId: "setup-steps",
    title: "Service Setup",
    titleId: "setup-title"
  });
}

/**
 * The inputs a channel's display row and its editor share, resolved once from the channel listing.
 */
interface ChannelRowInputs {

  // The resolved channel for the selected service variant, whose values the rows show.
  readonly channel: ResolvedChannel;

  // The channel's tags as the active vocabulary filters them.
  readonly effectiveTags: readonly string[];

  // The channel key, HTML-escaped for the ids and attributes the rows carry.
  readonly escapedKey: string;

  // Whether the channel is a predefined channel the user has customized.
  readonly isOverride: boolean;
}

/**
 * Resolves the inputs a channel's rows share: the channel's listing entry, looked up when the caller has none in hand, and from it the resolved channel,
 * the override flag, the effective tags and the escaped key.
 * @param key - The channel key.
 * @param entry - Optional pre-resolved listing entry. When omitted, looked up from getChannelListing().
 * @returns The resolved inputs, or null for a key the listing lacks.
 */
export function resolveChannelRowInputs(key: string, entry?: ChannelListingEntry): Nullable<ChannelRowInputs> {

  const listing = entry ?? getChannelListing().find((e) => e.key === key);

  if(!listing) {

    return null;
  }

  return {

    channel: listing.channel,
    effectiveTags: getChannelEffectiveTags(listing.channel),
    escapedKey: escapeHtml(key),
    isOverride: isPredefinedChannel(key) && isUserChannel(key)
  };
}

/**
 * A channel's standing record, with the label its source is named by.
 */
export type ChannelRecord = NonNullable<ReturnType<typeof readChannelTune>> & { readonly label: string };

/**
 * Reads the record a channel's health icon describes, and its login icon while the tune walk holds the record's source: the source last tuned, the newest played,
 * failed or excused result among the sources the channel lists, each read under its own binding as the channel resolves the source and under its own domain, so a
 * source the user edited reads as untuned until it tunes again. A source that resolves to no channel has no binding to read under, so it reads none.
 * @param key - The channel key.
 * @returns The record with its source's label, or null when none stands.
 */
export function readChannelRecord(key: string): Nullable<ChannelRecord> {

  const sources = listChannelSources(key).flatMap(({ key: sourceKey }) => {

    const read = resolveSourceRead(sourceKey);

    return read ? [{ ...read, sourceKey }] : [];
  });

  const record = readChannelTune(sources);
  const label = record ? getSourceLabel(record.source) : null;

  return (record && (label !== null)) ? { ...record, label } : null;
}

/**
 * Words what a channel's health icon and its editor's head say: why a channel with no source a tune could try has none, or else what its last tune did, a success
 * naming the source it played on.
 * @param options - The sentence's options.
 * @param options.availability - The channel's availability.
 * @param options.record - The channel's standing record, or null when none stands.
 * @returns The sentence.
 */
export function channelHealthSentence({ availability, record }: { readonly availability: ChannelAvailability; readonly record: Nullable<ChannelRecord> }): string {

  switch(availability) {

    case "sourcesOff": {

      return "Every source is off, so this channel has no available sources.";
    }

    case "unlisted": {

      return "None of this channel's services is on your list, so it has no available sources.";
    }

    case "available": {

      if(!record) {

        return "Not yet tuned.";
      }

      return ((record.status === "success") ? "Last tune succeeded via " + record.label + " " : "Last tune failed ") + formatTimeAgo(record.timestamp) + ".";
    }
  }
}

/**
 * Generates the button a number, station ID or tags cell holds: what the cell shows, under a label naming the field, the channel and the value, or none for an
 * empty cell, which a screen reader reads in place of the content as the Sources cell's label stands for its badges. The button carries no action, so a press on
 * it reaches the cell's action once through the dispatcher's closest trigger, and the cell stays the mouse's target. Every render of the row builds the label
 * anew, so it follows the value.
 * @param options - The button's options.
 * @param options.content - What the cell shows, as HTML.
 * @param options.field - The field, as the label names it.
 * @param options.name - The channel's name, HTML-escaped.
 * @param options.value - The value, HTML-escaped, empty for an empty cell.
 * @returns The button's HTML.
 */
function generateCellButton({ content, field, name, value }: { readonly content: string; readonly field: string; readonly name: string;
  readonly value: string; }): string {

  return "<button type=\"button\" class=\"editable-cell-button\" aria-label=\"" + field + " for " + name + ": " + (value || "none") + "\">" + content + "</button>";
}

/**
 * Generates a channel's Sources cell: one button opening the channel's sources, naming the source its next tune tries by icon and name, showing each source that follows
 * it as its service's icon, and carrying the badge of a channel holding an order of its own and the badge of a channel whose walk automatic ranking ordered. A source's
 * icon reads its service's, a source no service's domain speaks for, a channel website or a URL the user entered, draws its own URL's domain and the icon its site's
 * row declares, and a service carrying a domain and no icon takes the site's icon, as resolveSourceIcon resolves them. A channel with nothing to walk says so in the
 * first source's place.
 * @param options - The cell's options.
 * @param options.channel - The channel as the listing resolves it, which names a channel with no group's one source.
 * @param options.key - The channel key.
 * @param options.ranked - Whether automatic ranking ordered the walk.
 * @param options.safeName - The channel's name, HTML-escaped.
 * @param options.serviceMeta - What the service list knows of each service.
 * @param options.walk - The sources the next tune walks.
 * @returns The cell's button.
 */
function generateSourcesCell({ channel, key, ranked, safeName, serviceMeta, walk }: { readonly channel: ResolvedChannel;
  readonly key: string; readonly ranked: boolean; readonly safeName: string; readonly serviceMeta: ServiceMeta; readonly walk: readonly string[];
}): string {

  const named = walk.map((sourceKey) => ({ key: sourceKey, label: getSourceLabel(sourceKey) ?? getChannelServiceLabel(channel) }));
  const [ first, ...rest ] = named;
  const accessibleSources = first ? named.map(({ label }) => escapeHtml(label)).join(", ") : "none available";
  const parts: string[] = [];

  if(first) {

    const icon = resolveSourceIcon(first.key, serviceMeta.get(getServiceTagForChannel(first.key)));

    parts.push(serviceDisplaySpan(first.label, icon.domain, icon.iconUrl));
  } else {

    parts.push("<em class=\"no-provider-label\">No available sources</em>");
  }

  // Every source after the first shows as its service's icon alone, read as the first source's is, in walk order behind a joiner the button's label leaves unspoken.
  // Past the run's length the rest are counted, their names in the count's title, and the label names every source whatever the cell shows.
  if(rest.length > 0) {

    const icons = rest.slice(0, SOURCE_ICON_COUNT).map(({ key: sourceKey, label }) => {

      const icon = resolveSourceIcon(sourceKey, serviceMeta.get(getServiceTagForChannel(sourceKey)));

      return serviceDisplaySpan(label, icon.domain, icon.iconUrl, false, true);
    });
    const hidden = rest.slice(SOURCE_ICON_COUNT).map(({ label }) => label);
    const count = (hidden.length > 0) ? "<span class=\"sources-cell-more\" title=\"" + escapeHtml(hidden.join(", ")) + "\">+" + String(hidden.length) + "</span>" : "";

    parts.push("<span class=\"sources-cell-more\" aria-hidden=\"true\">&rsaquo;</span><span class=\"sources-cell-icons\">" + icons.join("") + count + "</span>");
  }

  if(hasOwnOrder(getChannelSource(key))) {

    parts.push(generateBadge("Own order", { variant: "next-stream" }));
  }

  if(ranked) {

    parts.push(generateBadge("Ranked automatically", { variant: "tag" }));
  }

  return "<button type=\"button\" class=\"sources-cell\" aria-label=\"Sources for " + safeName + ": " + accessibleSources + "\" data-click-action=\"" +
    ACTIONS.openChannelSources + "\" data-channel-key=\"" + escapeHtml(key) + "\">" + parts.join("") + "</button>";
}

/**
 * Generates the display row HTML for a single channel, the row the channel table shows for every channel - predefined, override, and user-defined. Callers pass
 * a pre-resolved listing entry via the entry parameter to avoid redundant getChannelListing() calls; the parameter is optional so an internal lookup remains
 * available as a fallback. A caller rendering several rows passes one service map, because building it walks the catalog.
 * @param key - The channel key.
 * @param entry - Optional pre-resolved listing entry. When omitted, looked up from getChannelListing().
 * @param serviceMeta - What the service list knows of each service.
 * @returns The display row HTML, or an empty string for a key the listing lacks.
 */
export function generateChannelRowHtml(key: string, entry?: ChannelListingEntry, serviceMeta: ServiceMeta = getServiceMeta()): string {

  const inputs = resolveChannelRowInputs(key, entry);

  if(!inputs) {

    return "";
  }

  const { channel, effectiveTags, escapedKey, isOverride } = inputs;
  const isUser = isUserChannel(key);
  const isPredefined = isPredefinedChannel(key);
  const isDisabled = isPredefinedChannelDisabled(key);

  // What the next tune walks and the head of the rank it walks from, the one rank this row reads. Asking why a channel has nothing to walk ranks again, so only such a
  // row pays for it.
  const { first, ranked, walk } = readTuneWalk(key);
  const availability = (walk.length > 0) ? "available" : getChannelAvailability(key);

  // The record the health icon describes, and the login icon while the walk holds its source: the source the channel last tuned.
  const record = readChannelRecord(key);

  // A channel's name, as its row and the labels of its row's controls read it.
  const safeName = escapeHtml(channel.name ?? key);

  // Generate display row. User-created channels and predefined overrides get distinct CSS classes - user-created channels have a subtle background tint
  // ("user-channel"), while predefined overrides get a left-border accent and blue dot indicator via CSS ::before ("channel-override") matching the settings
  // form's visual language for "modified from defaults." Disabled and unavailable rows get additional classes for opacity and visibility control: a channel the list
  // leaves out hides until Show disabled is on, and a channel the user switched every source off for stays in view, dimmed, because it is theirs to switch back on.
  const displayLines: string[] = [];
  const rowClasses: string[] = [];

  if(isOverride) {

    rowClasses.push("channel-override");
  } else if(isUser) {

    rowClasses.push("user-channel");
  }

  if(isDisabled) {

    rowClasses.push("channel-disabled");
  }

  if(availability === "unlisted") {

    rowClasses.push("channel-unavailable");
  } else if(availability === "sourcesOff") {

    rowClasses.push("channel-sources-off");
  }

  const rowClassAttr = (rowClasses.length > 0) ? " class=\"" + rowClasses.join(" ") + "\"" : "";
  const rowTitleAttr = isOverride ? " title=\"Customized from predefined defaults\"" : "";

  // The effective tags feed the row data attribute (tag column filter) and the Tags column cell rendering below.
  const channelTagsAttr = (effectiveTags.length > 0) ? " data-channel-tags=\"" + escapeHtml(effectiveTags.join(",")) + "\"" : "";

  displayLines.push("<tr id=\"display-row-" + escapedKey + "\"" + rowClassAttr + rowTitleAttr + channelTagsAttr + ">");
  displayLines.push("<td class=\"ch-key\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "key")) + "\">" + escapedKey + "</td>");
  const channelLogoUrl = resolveChannelLogo(key) ?? "";
  const logoAttr = channelLogoUrl ? " data-logo=\"" + escapeHtml(channelLogoUrl) + "\"" : "";

  displayLines.push("<td data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "name")) + "\"" + logoAttr +
    "><span class=\"channel-name-cell\">" + safeName + "</span></td>");

  // Sources column: what the next tune tries, in the button that opens the channel's sources. The sort value is the label of the head of the channel's rank, the row's
  // own read, so the row ranks once, and a channel with nothing to walk hands none.
  displayLines.push("<td data-sort-value=\"" + escapeHtml(getSourcesSortKey(channel, (walk.length > 0) ? first : undefined)) + "\">" +
    generateSourcesCell({ channel, key, ranked, safeName, serviceMeta, walk }) + "</td>");

  // Optional columns: Number, HDHR, Station ID, Profile, Selector - every optional column except Tags is rendered here individually; Tags is rendered
  // separately below because it needs dropdown/portal markup. All are always rendered here; visibility is controlled by CSS classes on the table element. The
  // number, station ID and tags cells each hold their cell button, which the keyboard reaches while the cell keeps its action for the mouse.
  const channelNumber = channel.channelNumber ? escapeHtml(String(channel.channelNumber)) : "";
  const stationId = channel.stationId ? escapeHtml(channel.stationId) : "";

  displayLines.push("<td class=\"col-chnum editable-cell\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "channelNumber")) +
    "\" data-field=\"channelNumber\" data-key=\"" + escapedKey + "\" data-value=\"" + channelNumber + "\" data-click-action=\"" + ACTIONS.startInlineEdit + "\">" +
    generateCellButton({ content: channelNumber || "<span class=\"text-muted\">&ndash;</span>", field: "Channel number", name: safeName, value: channelNumber }) +
    "</td>");

  // HDHR column: inline checkbox for quick toggling. The checkbox submits changes via the toggleHdhr() client-side function.
  const hdhrCheckedAttr = getEffectiveHdhrEnabled(channel) ? " checked" : "";

  displayLines.push("<td class=\"col-hdhr\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "hdhrEnabled")) +
    "\"><input type=\"checkbox\" data-key=\"" + escapedKey + "\"" + hdhrCheckedAttr +
    " data-change-action=\"" + ACTIONS.toggleHdhr + "\" title=\"Include in HDHomeRun/Plex lineup\"></td>");

  displayLines.push("<td class=\"col-stationid editable-cell\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "stationId")) +
    "\" data-field=\"stationId\" data-key=\"" + escapedKey + "\" data-value=\"" + stationId + "\" data-click-action=\"" + ACTIONS.startInlineEdit + "\">" +
    generateCellButton({ content: stationId || "<span class=\"text-muted\">&ndash;</span>", field: "Station ID", name: safeName, value: stationId }) + "</td>");

  // Profile column: show explicit profile as-is, or the auto-resolved friendly name with "(auto)" suffix in muted style.
  const profileSortKey = escapeHtml(getChannelSortKey(channel, key, "profile"));

  if(channel.profile) {

    displayLines.push("<td class=\"col-profile\" data-sort-value=\"" + profileSortKey + "\">" + escapeHtml(channel.profile) + "</td>");
  } else {

    const resolved = getProfileForChannel(channel);

    if(resolved.profileName !== "default") {

      const label = getChannelServiceLabel(channel);

      displayLines.push("<td class=\"col-profile\" data-sort-value=\"" + profileSortKey +
        "\"><span class=\"text-muted\">" + escapeHtml(label + " (auto)") + "</span></td>");
    } else {

      displayLines.push("<td class=\"col-profile\" data-sort-value=\"" + profileSortKey + "\"></td>");
    }
  }

  displayLines.push("<td class=\"col-selector\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "channelSelector")) + "\">" +
    (channel.channelSelector ? escapeHtml(channel.channelSelector) : "<span class=\"text-muted\">&ndash;</span>") + "</td>");

  // Tags column: render effective tags as pills. Clicking the cell opens a shared portal dropdown (rendered in <body>, positioned via getBoundingClientRect)
  // for inline tag editing. The cell carries data-key and data-tags so the dropdown can populate the correct checked state.
  const tagsHtml = (effectiveTags.length > 0) ?
    effectiveTags.map((tag) => generateBadge(tag, { variant: "tag" })).join(" ") :
    "<span class=\"text-muted\">&ndash;</span>";

  displayLines.push("<td class=\"col-tags editable-cell dropdown\" data-sort-value=\"" + escapeHtml(getChannelSortKey(channel, key, "tags")) +
    "\" data-key=\"" + escapedKey + "\" data-tags=\"" + escapeHtml(effectiveTags.join(",")) + "\" data-click-action=\"" + ACTIONS.toggleInlineTagDropdown + "\">" +
    generateCellButton({ content: tagsHtml, field: "Tags", name: safeName, value: effectiveTags.map((tag) => escapeHtml(tag)).join(", ") }) + "</td>");

  // Actions column with icon buttons, one entry per position below: Edit (always), Login/placeholder, Health/placeholder, context-sensitive, and Copy URL.
  displayLines.push("<td>");
  displayLines.push("<div class=\"btn-group\">");

  // Position 1: Edit (all channels).
  displayLines.push("<button type=\"button\" class=\"btn-icon btn-icon-edit\" title=\"Edit\" aria-label=\"Edit " + safeName + "\" " +
    "data-click-action=\"" + ACTIONS.showEditForm + "\" data-channel-key=\"" + escapedKey + "\">" + ICON_EDIT + "</button>");

  // Position 2: Login for a channel a tune can use, a placeholder for a disabled predefined channel and for one with no source a tune can use, whose dimmed or
  // hidden row already says it cannot tune and whose panel would list nothing. The icon opens the panel listing each source a tune of the channel can use, and it
  // reads the panel's answer for the source the channel's record names while the panel lists that source, and otherwise for the head of the channel's rank, the
  // source the user ranked first even while a tune tries it last, so the two agree: green verified, red needs login, neutral not yet verified, and neutral with
  // no state named for a URL with no service behind it. Its .dropdown wrapper is what the outside closer leaves open, as the copy menu's is.
  if(!isDisabled && (walk.length > 0)) {

    const recorded = ((record !== null) && walk.includes(record.source)) ? record : null;
    const loginSource = recorded?.source ?? first;
    const login = describeSourceLogin(loginSource);
    const loginColorClass = loginStateClass(login.status);

    // Lead the title with the action so users discover that the icon is interactive...the trailing fact names the source the icon reads and reports its
    // service-scoped sign-in state, since a sign-in subject's state is shared across every channel of the same service. No login is tracked for a URL the user
    // typed, so its title ends with the action.
    const loginLabel = recorded?.label ?? getSourceLabel(loginSource) ?? getChannelServiceLabel(channel);
    const loginState = (login.status === "needsLogin") ? " needs login (detected " + formatTimeAgo(login.timestamp) + ")." :
      (login.status === "verified") ? " verified " + formatTimeAgo(login.timestamp) + "." : " not yet verified.";
    const loginTitle = "Click to log in to this channel's sources." + ((login.status === "untracked") ? "" : " " + loginLabel + loginState);

    displayLines.push("<div class=\"dropdown\"><button type=\"button\" class=\"btn-icon btn-icon-login" + loginColorClass + "\" title=\"" + escapeHtml(loginTitle) +
      "\" aria-label=\"Login status for " + safeName + "\" aria-haspopup=\"dialog\" data-click-action=\"" + ACTIONS.toggleChannelLoginPanel + "\" data-channel-key=\"" +
      escapedKey + "\">" + ICON_LOGIN + "</button></div>");
  } else {

    displayLines.push("<span class=\"btn-icon-placeholder\"></span>");
  }

  // Position 3: Channel health. Shows the last tune result via color and opens the panel saying so, in the same .dropdown wrapper as the login icon. A channel with no
  // source a tune could try says why rather than what its last tune did. Disabled channels get a placeholder instead.
  if(!isDisabled) {

    const healthColorClass = (record?.status === "success") ? " health-success" : (record?.status === "failed") ? " health-failed" : "";
    const healthTitle = channelHealthSentence({ availability, record });

    displayLines.push("<div class=\"dropdown\"><button type=\"button\" class=\"btn-icon btn-icon-health" + healthColorClass + "\" title=\"" + escapeHtml(healthTitle) +
      "\" aria-label=\"Health for " + safeName + "\" aria-haspopup=\"dialog\" data-click-action=\"" + ACTIONS.toggleChannelHealthPanel + "\" data-channel-key=\"" +
      escapedKey + "\">" + ICON_HEALTH + "</button></div>");
  } else {

    displayLines.push("<span class=\"btn-icon-placeholder\"></span>");
  }

  // Position 4: enable/disable toggle for predefined channels (regardless of override state), delete for user-defined channels. The enable/disable state and
  // property overrides are independent concerns - a predefined channel can be disabled AND have customizations, and the toggle always reflects the visibility state.
  if(isPredefined) {

    if(isDisabled) {

      displayLines.push("<button type=\"button\" class=\"btn-icon btn-icon-enable\" title=\"Enable\" aria-label=\"Enable " + safeName + "\" " +
        "data-click-action=\"" + ACTIONS.togglePredefinedChannel + "\" data-channel-key=\"" + escapedKey + "\" data-enabled=\"true\">" + ICON_ENABLE + "</button>");
    } else {

      displayLines.push("<button type=\"button\" class=\"btn-icon btn-icon-disable\" title=\"Disable\" aria-label=\"Disable " + safeName + "\" " +
        "data-click-action=\"" + ACTIONS.togglePredefinedChannel + "\" data-channel-key=\"" + escapedKey + "\" data-enabled=\"false\">" + ICON_DISABLE + "</button>");
    }
  } else if(isUser) {

    displayLines.push("<button type=\"button\" class=\"btn-icon btn-icon-delete\" title=\"Delete\" aria-label=\"Delete " + safeName + "\" " +
      "data-click-action=\"" + ACTIONS.deleteChannel + "\" data-channel-key=\"" + escapedKey + "\">" + ICON_DELETE + "</button>");
  }

  // Position 5: Copy URL dropdown (all channels). The button carries the channel's key, as the login and health icons do, so its menu's close finds the copy
  // button the row holds at that moment, a rebuilt row's among them.
  displayLines.push("<div class=\"dropdown copy-dropdown\">");
  displayLines.push("<button type=\"button\" class=\"btn-icon btn-icon-copy\" title=\"Copy stream URL\" aria-label=\"Copy the stream URL for " + safeName + "\" " +
    "data-click-action=\"" + ACTIONS.toggleCopyMenu + "\" data-channel-key=\"" + escapedKey + "\">" + ICON_COPY + "</button>");
  displayLines.push("<div class=\"dropdown-menu copy-url-menu\">");
  displayLines.push("<button type=\"button\" class=\"dropdown-item\" data-click-action=\"" + ACTIONS.copyStreamUrl + "\" data-protocol=\"hls\" data-channel-key=\"" +
    escapedKey + "\">Copy HLS URL</button>");
  displayLines.push("<button type=\"button\" class=\"dropdown-item\" data-click-action=\"" + ACTIONS.copyStreamUrl + "\" data-protocol=\"mpegts\" data-channel-key=\"" +
    escapedKey + "\">Copy MPEG-TS URL</button>");
  displayLines.push("</div>");
  displayLines.push("</div>");

  displayLines.push("</div>");
  displayLines.push("</td>");
  displayLines.push("</tr>");

  return displayLines.join("\n");
}

// Channel table patch system.

/**
 * Channel table state snapshot. Represents the complete set of summary counts for the channel header and scope toggles. Computed server-side as the single
 * source of truth - the client applies these values directly to DOM elements without recalculation.
 */
export interface ChannelTableCounts {

  // Number of channels that are disabled or unavailable by the service list (predefined or user).
  disabled: number;

  // Number of channels that are enabled and available by service list.
  enabled: number;

  // Number of channels holding an order of their own, which do not follow the service list.
  ownOrders: number;

  // Number of predefined channels (regardless of disabled state).
  predefined: number;

  // Total number of canonical channels in the listing (predefined + user, excluding service variants).
  total: number;

  // Number of user-defined channels (pure user + overrides of predefined).
  user: number;
}

/**
 * Patch response structure for channel table mutations. Contains everything the client needs to update the UI without a page reload. Mutation endpoints return
 * this alongside their existing success/message fields. The client's channelTable.applyPatch function applies whichever fields are present.
 */
export interface ChannelTablePatch {

  // Summary counts for the channel header.
  counts: ChannelTableCounts;

  // HDHR bulk toggle counts (enabled channels vs total) for the Quick Actions tri-state checkbox.
  hdhrCounts: { enabled: number; total: number };

  // Channel logos keyed by channel key. Present when logos were resolved during the mutation.
  logos?: Record<string, string>;

  // Where this patch stands among the server's renders: the run of the process that built it, and its order among that run's patches, counted from one. The page
  // applies a row, a removal or the counts only from a patch that stands above the last it holds for them.
  render: { order: number; run: string };

  // Affected rows: an update carries the channel's display row HTML, and a remove carries only its key. A patch carries no edit form, because a broadcast
  // reaches every open page alike, and the server builds a channel's form on request when the user opens Edit.
  rows: ({ action: "remove"; key: string } | { action: "update"; displayRow: string; key: string })[];

  // Scope toggle counts for Quick Actions (all/east/pacific, each with total and enabled).
  scopeCounts: { all: { enabled: number; total: number }; east: { enabled: number; total: number }; pacific: { enabled: number; total: number } };

  // Tag bulk toggle counts for Quick Actions. Maps each active tag to how many enabled channels have it vs total enabled channels. Omitted when the tags column
  // is hidden or the active tag vocabulary is empty (no tag toggles to update).
  tagCounts?: Record<string, { count: number; total: number }>;
}

/**
 * Computes the complete channel table state - summary counts and scope toggle counts - from the current channel listing. This is the server-side single source
 * of truth for all count computation: the client applies these counts directly and never derives them from the DOM. Called once per mutation as part of
 * building a patch.
 * @param listing - Optional pre-fetched listing. When omitted, fetches from getChannelListing(). Passing the listing avoids a redundant computation when
 *   buildChannelTablePatch already has it.
 * @returns The channel table counts and scope toggle counts.
 */
export function buildChannelTableState(listing?: ChannelListingEntry[]): { counts: ChannelTableCounts;
  scopeCounts: { all: { enabled: number; total: number }; east: { enabled: number; total: number }; pacific: { enabled: number; total: number } };
} {

  listing ??= getChannelListing();

  let predefined = 0;
  let user = 0;
  let disabled = 0;

  for(const entry of listing) {

    if((entry.source === "user") || (entry.source === "override")) {

      user++;
    } else {

      predefined++;
    }

    if(!entry.enabled || !entry.availableByService) {

      disabled++;
    }
  }

  const total = listing.length;
  const enabled = total - disabled;

  return {

    counts: { disabled, enabled, ownOrders: countOwnOrders(), predefined, total, user },
    scopeCounts: getPredefinedScopeCounts()
  };
}

/**
 * Counts channels included and excluded from the HDHomeRun lineup. Only counts enabled channels a tune could try, so a channel with every source off shows in the table
 * while staying outside the count.
 * @param listing - The channel listing entries.
 * @returns An object with `enabled` (HDHR-included) and `total` counts.
 */
function getHdhrCounts(listing: ChannelListingEntry[]): { enabled: number; total: number } {

  let enabled = 0;
  let total = 0;

  for(const entry of listing) {

    if(!entry.enabled || !entry.availableByService) {

      continue;
    }

    total++;

    if(getEffectiveHdhrEnabled(entry.channel)) {

      enabled++;
    }
  }

  return { enabled, total };
}

/**
 * Computes per-tag channel counts for the Quick Actions tag bulk toggles. For each tag in the active vocabulary, counts how many enabled, service-available
 * channels have that tag in their effective tags. Returns undefined when the tags column is hidden or the active tag vocabulary is empty (no tag toggles to
 * update).
 * @param listing - The channel listing entries.
 * @returns A record mapping tag names to { count, total }, or undefined when hidden.
 */
function getTagCounts(listing: ChannelListingEntry[]): Record<string, { count: number; total: number }> | undefined {

  const visibleCols = new Set(CONFIG.channels.visibleColumns);

  if(!visibleCols.has("tags")) {

    return undefined;
  }

  const vocabulary = getActiveTagVocabulary();

  if(vocabulary.length === 0) {

    return undefined;
  }

  const result: Record<string, { count: number; total: number }> = {};
  let total = 0;
  const counts = new Map<string, number>();

  for(const tag of vocabulary) {

    counts.set(tag, 0);
  }

  for(const entry of listing) {

    if(!entry.enabled || !entry.availableByService) {

      continue;
    }

    total++;

    // Use the canonical helper for vocabulary-filtered tags. Inline filtering would diverge from the rest of the codebase on the case-insensitive matching
    // policy that getChannelEffectiveTags applies via tagsMatch.
    const effectiveTags = getChannelEffectiveTags(entry.channel);

    for(const tag of effectiveTags) {

      const current = counts.get(tag);

      if(current !== undefined) {

        counts.set(tag, current + 1);
      }
    }
  }

  for(const tag of vocabulary) {

    result[tag] = { count: counts.get(tag) ?? 0, total };
  }

  return result;
}

/* The place each patch takes among the server's renders. This builder is synchronous and the one function that renders a patch, so one counter beside it orders
 * every render this process makes, and a render later in that order reads the stores and caches at least as new as an earlier one did. An answer and a status
 * event travel separate connections and can reach the page in any order, so the page compares each patch's place with the last it holds for a row or for the
 * counts rather than going by arrival. The counter starts again in every process, so the run, an identifier made once as this module loads, names the process
 * that rendered a patch, and the page reads a run it has left as older than every patch of its newest. The identifier is random rather than read from the
 * clock, because processes can start within one tick of each other and a clock can move backward.
 */
const RENDER_RUN = randomUUID();
let renderOrder = 0;

/**
 * Builds a complete channel table patch for the given set of affected channel keys. Generates the display row HTML for keys that exist in the listing (update
 * action) and remove actions for keys that no longer exist. Includes the current summary counts and scope toggle counts, and the patch's place among the
 * server's renders. This is the single function that renders a patch, for a route's answer and for a status event alike.
 * @param affectedKeys - The channel keys that were added, modified, or removed by the mutation.
 * @returns A complete ChannelTablePatch ready for client-side application.
 */
export function buildChannelTablePatch(affectedKeys: readonly string[]): ChannelTablePatch {

  const listing = getChannelListing();
  const listingByKey = new Map(listing.map((entry) => [ entry.key, entry ]));
  const rows: ChannelTablePatch["rows"] = [];

  // Building the service map walks the catalog, so one map serves the whole patch and a patch rendering no row builds none.
  let serviceMeta: ServiceMeta | undefined;

  for(const key of affectedKeys) {

    const entry = listingByKey.get(key);

    if(entry) {

      serviceMeta ??= getServiceMeta();
      rows.push({ action: "update", displayRow: generateChannelRowHtml(key, entry, serviceMeta), key });
    } else {

      rows.push({ action: "remove", key });
    }
  }

  const { counts, scopeCounts } = buildChannelTableState(listing);

  return { counts, hdhrCounts: getHdhrCounts(listing), render: { order: ++renderOrder, run: RENDER_RUN }, rows, scopeCounts, tagCounts: getTagCounts(listing) };
}

/**
 * Generates one Quick Actions toggle row: a checkbox whose change runs the row's bulk action with the arguments the box carries, the row's label, and the count the
 * page draws the box from. A press on the label's text or count reaches the box as a click on the box does, so the box's change is the one signal every press
 * gives and the label carries no action. The box renders checked when every channel of a nonzero total counts, the rule the page draws by, and the page draws a
 * partial count as it loads, since HTML has no attribute for it.
 * @param options - The row's options.
 * @param options.action - The bulk action the box's change runs.
 * @param options.box - The attributes naming the box, the action's arguments among them.
 * @param options.count - The attributes naming the count.
 * @param options.enabled - How many channels the count counts.
 * @param options.label - The row's label.
 * @param options.total - How many channels the count is out of.
 * @param options.unit - The text after the count's numbers, none by default.
 * @returns The row's HTML.
 */
function generateBulkToggleRow({ action, box, count, enabled, label, total, unit = "" }: { readonly action: string; readonly box: Readonly<Record<string, string>>;
  readonly count: Readonly<Record<string, string>>; readonly enabled: number; readonly label: string; readonly total: number; readonly unit?: string; }): string {

  return "<label class=\"provider-option\"><input type=\"checkbox\"" +
    serializeAttrs({ ...box, checked: (total > 0) && (enabled === total), "data-change-action": action }) + "> " + escapeHtml(label) +
    "<span class=\"quick-action-count\"" + serializeAttrs({ ...count, "data-enabled": String(enabled), "data-total": String(total) }) + ">" + String(enabled) + " of " +
    String(total) + unit + "</span></label>";
}

/**
 * Generates the Channels panel HTML content.
 * @param channelMessage - Optional message to display (success or error).
 * @param channelError - If true, display as error; otherwise as success.
 * @param showAddForm - If true, show the add channel form.
 * @param formErrors - Validation errors for the channel form.
 * @param formValues - Form values to re-populate after validation error.
 * @returns HTML string for the Channels panel content.
 */
export function generateChannelsPanel(channelMessage?: string, channelError?: boolean, showAddForm?: boolean, formErrors?: Map<string, string>,
  formValues?: Map<string, string>): string {

  // Get the canonical channel listing (service variants already filtered out, sorted by key). This is the single source of truth for merged channel data -
  // it handles predefined/user merging, disabled state, and service availability.
  const listing = getChannelListing();
  const profiles = getProfiles();

  // Count channels hidden from the default view: disabled predefined channels OR channels with no available services.
  const totalHiddenCount = listing.filter((entry) => !entry.enabled || !entry.availableByService).length;

  const lines: string[] = [];

  // Panel description.
  lines.push("<div class=\"settings-panel-description\">");
  lines.push("<p>Define and manage streaming channels for the playlist. Customized channels are highlighted.</p>");
  lines.push("<p class=\"description-hint\">Tip: Rank the services you have on the <strong>Services</strong> tab. PrismCast tunes each channel from the first one that " +
    "carries it, and this also controls which channels Channels DVR sees in the playlist. Click a channel's <strong>Sources</strong> to give it an order of its own. " +
    "Click the <strong>edit icon</strong> to customize any channel's name, Gracenote station ID, or other properties.</p>");
  lines.push("</div>");

  // Toolbar dropdown menus: Manage Channels (primary actions), Import/Export (data I/O), and Quick Actions (bulk operations). Each dropdown has an
  // inline SVG icon + label + chevron for visual discoverability. Grouped menus reduce visual clutter and separate channel management from data I/O and bulk
  // operations.

  // A toggle's chevron is drawn for the eye alone, in a span a screen reader passes over, so the toggle reads as its label. The span is a flex item of its own,
  // so the button's gap rather than a space sets it off from the label.
  const chevron = "<span aria-hidden=\"true\">&#9662;</span>";

  lines.push("<div class=\"channel-toolbar\">");
  lines.push("<div class=\"toolbar-group\">");

  // Manage Channels dropdown - primary channel creation and setup actions.
  lines.push("<div class=\"dropdown\">");
  lines.push("<button type=\"button\" class=\"btn btn-primary btn-sm toolbar-icon-btn\" id=\"manage-channels-btn\" title=\"Add, browse, or set up channels\" " +
    "data-click-action=\"" + ACTIONS.toggleDropdown + "\">" + ICON_MANAGE + " Manage Channels" + chevron + "</button>");
  lines.push("<div class=\"dropdown-menu\">");
  // Dropdown item icons: tinted variants of the shared icons for visual differentiation in menu items. Each uses a distinct color so items are scannable at
  // a glance. These are local to this function because the tint colors are context-specific to this dropdown.
  const TINTED_ADD = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#22a563\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 3v10M3 8h10\"/></svg>";

  const TINTED_BROWSE = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#5b8def\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><rect x=\"2\" y=\"2\" width=\"5\" height=\"5\" rx=\"1\"/><rect x=\"9\" y=\"2\" width=\"5\" " +
    "height=\"5\" rx=\"1\"/><rect x=\"2\" y=\"9\" width=\"5\" height=\"5\" rx=\"1\"/><rect x=\"9\" y=\"9\" width=\"5\" height=\"5\" rx=\"1\"/></svg>";

  const TINTED_SETUP = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#9b8cd8\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><circle cx=\"8\" cy=\"8\" r=\"2.5\"/><path d=\"M8 1.5v2M8 12.5v2M1.5 8h2M12.5 8h2M3.1 " +
    "3.1l1.4 1.4M11.5 11.5l1.4 1.4M3.1 12.9l1.4-1.4M11.5 4.5l1.4-1.4\"/></svg>";

  const TINTED_TAG = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#9b59b6\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M1.5 8.7V2.5a1 1 0 011-1h6.2a1 1 0 01.7.3l5.1 5.1a1 1 0 010 1.4l-5.5 5.5a1 " +
    "1 0 01-1.4 0L1.8 9.4a1 1 0 01-.3-.7z\"/><circle cx=\"5\" cy=\"5\" r=\"1\"/></svg>";

  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.showAddChannelForm + "\" data-click-close-dropdown>" +
    TINTED_ADD + " Add Channel</button>");
  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.openBrowseModal + "\" data-click-close-dropdown>" +
    TINTED_BROWSE + " Browse Service Channels</button>");
  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.openTagManager + "\" data-click-close-dropdown>" +
    TINTED_TAG + " Manage Tags</button>");
  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.openSetupWizard + "\" data-click-close-dropdown>" +
    TINTED_SETUP + " Service Setup</button>");
  lines.push("</div>");
  lines.push("</div>");

  // Import / Export dropdown - data I/O operations.
  lines.push("<div class=\"dropdown\">");
  lines.push("<button type=\"button\" class=\"btn btn-secondary btn-sm toolbar-icon-btn\" title=\"Import or export channel data\" " +
    "data-click-action=\"" + ACTIONS.toggleDropdown + "\">" + ICON_TRANSFER + " Import / Export" + chevron + "</button>");
  lines.push("<div class=\"dropdown-menu\">");
  const TINTED_IMPORT = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#5b8def\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 2v8M5 7l3 3 3-3\"/><path d=\"M2 11v2a1 1 0 001 1h10a1 1 0 001-1v-2\"/></svg>";

  const TINTED_EXPORT = "<svg width=\"14\" height=\"14\" viewBox=\"0 0 16 16\" fill=\"none\" stroke=\"#22a563\" stroke-width=\"1.5\" " +
    "stroke-linecap=\"round\" stroke-linejoin=\"round\"><path d=\"M8 10V2M5 5l3-3 3 3\"/><path d=\"M2 11v2a1 1 0 001 1h10a1 1 0 001-1v-2\"/></svg>";

  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.triggerChannelsImport + "\" data-click-close-dropdown>" +
    TINTED_IMPORT + " Import Channels (JSON)</button>");
  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.triggerM3uImport + "\" data-click-close-dropdown>" +
    TINTED_IMPORT + " Import M3U Playlist</button>");
  lines.push("<label class=\"dropdown-option\"><input type=\"checkbox\" id=\"m3u-replace-duplicates\"> Replace duplicates on M3U import</label>");
  lines.push("<div class=\"dropdown-divider\"></div>");
  lines.push("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" data-click-action=\"" + ACTIONS.exportChannels + "\" data-click-close-dropdown>" +
    TINTED_EXPORT + " Export Channels (JSON)</button>");
  lines.push("</div>");
  lines.push("</div>");
  lines.push("<input type=\"file\" id=\"import-m3u-file\" accept=\".m3u,.m3u8\" style=\"display: none;\" data-change-action=\"" + ACTIONS.importM3u + "\">");

  // Visible column set, used by Quick Actions to gate column-dependent options and by the table header to set initial hide classes.
  const visibleCols = new Set(CONFIG.channels.visibleColumns);

  // Quick Actions dropdown - bulk operations for predefined channels.
  lines.push("<div class=\"dropdown quick-actions-dropdown\">");
  lines.push("<button type=\"button\" class=\"btn btn-secondary btn-sm toolbar-icon-btn\" title=\"Bulk operations for predefined channels\" " +
    "data-click-action=\"" + ACTIONS.toggleDropdown + "\">" + ICON_BOLT + " Quick Actions" + chevron + "</button>");
  lines.push("<div class=\"dropdown-menu\">");

  // Compute initial toggle counts for predefined channel scopes. The server is the single source of truth - the client renders what we return here.
  const scopeCounts = getPredefinedScopeCounts();

  // One toggle row per predefined scope, whose box's change runs bulkTogglePredefined for its scope toward the state the press left the box in. The box shows
  // the direction that press asked for while its request runs, a further press on it being ignored, and is drawn from its count again once the request settles.
  const scopes: { count: number; label: string; scope: string; total: number }[] = [
    { count: scopeCounts.all.enabled, label: "All Predefined", scope: "all", total: scopeCounts.all.total },
    { count: scopeCounts.east.enabled, label: "East Variants", scope: "east", total: scopeCounts.east.total },
    { count: scopeCounts.pacific.enabled, label: "Pacific Variants", scope: "pacific", total: scopeCounts.pacific.total }
  ];

  for(const s of scopes) {

    lines.push(generateBulkToggleRow({ action: ACTIONS.bulkTogglePredefined, box: { "class": "scope-toggle", "data-scope": s.scope }, count: { "data-scope": s.scope },
      enabled: s.count, label: s.label, total: s.total, unit: " enabled" }));
  }

  // Divider before column-gated quick actions. Hidden when neither the channel number nor HDHR column is visible.
  const dividerVisible = (visibleCols.has("channelNumber") || visibleCols.has("hdhrEnabled")) ? "" : " style=\"display: none;\"";

  lines.push("<div class=\"dropdown-divider\" id=\"quick-action-divider\"" + dividerVisible + "></div>");

  // Auto-number channels - assign sequential channel numbers to visible channels in current sort order. Visible when the channel number column is shown.
  const autoNumberVisible = visibleCols.has("channelNumber") ? "" : " style=\"display: none;\"";

  lines.push("<div id=\"quick-action-autonumber\"" + autoNumberVisible + ">");
  lines.push("<div class=\"quick-action-row\">");
  lines.push("<span>Auto-number from:</span>");
  lines.push("<input type=\"number\" id=\"auto-number-start\" class=\"auto-number-input\" value=\"1\" min=\"0\" max=\"99999\" " +
    "placeholder=\"Clear\">");
  lines.push("<button type=\"button\" class=\"btn btn-sm btn-secondary\" data-click-action=\"" + ACTIONS.autoNumberChannels +
    "\" data-click-close-dropdown>Apply</button>");
  lines.push("</div>");
  lines.push("</div>");

  // HDHR bulk toggle - tri-state checkbox to enable/disable all channels for the HDHomeRun lineup. Visible when the HDHR column is shown.
  const hdhrVisible = visibleCols.has("hdhrEnabled") ? "" : " style=\"display: none;\"";
  const hdhrCounts = getHdhrCounts(listing);

  lines.push("<div id=\"quick-action-hdhr\"" + hdhrVisible + ">");
  lines.push(generateBulkToggleRow({ action: ACTIONS.bulkToggleHdhr, box: { id: "hdhr-bulk-toggle" }, count: { id: "hdhr-bulk-count" }, enabled: hdhrCounts.enabled,
    label: "Include all in HDHR/Plex", total: hdhrCounts.total }));
  lines.push("</div>");

  // Bulk tag toggles - tristate checkboxes for each tag in the active vocabulary. Visible when the tags column is shown. Each checkbox shows how many enabled
  // channels have the tag, and clicking it adds or removes the tag on all visible channels.
  const tagsVisible = visibleCols.has("tags") ? "" : " style=\"display: none;\"";
  const tagsVocabulary = getActiveTagVocabulary();

  if(tagsVocabulary.length > 0) {

    // Count how many enabled, service-available channels have each tag.
    const enabledListing = listing.filter(isVisibleChannel);
    const totalEnabled = enabledListing.length;
    const tagCountMap = new Map<string, number>();

    for(const tag of tagsVocabulary) {

      tagCountMap.set(tag, 0);
    }

    for(const entry of enabledListing) {

      const effectiveTags = getChannelEffectiveTags(entry.channel);

      for(const tag of effectiveTags) {

        const current = tagCountMap.get(tag);

        if(current !== undefined) {

          tagCountMap.set(tag, current + 1);
        }
      }
    }

    lines.push("<div class=\"dropdown-divider\" id=\"quick-action-tags-divider\"" + tagsVisible + "></div>");
    lines.push("<div id=\"quick-action-tags\"" + tagsVisible + ">");
    lines.push("<div class=\"quick-action-section-label\">Tag Channels</div>");

    for(const tag of tagsVocabulary) {

      lines.push(generateBulkToggleRow({ action: ACTIONS.bulkToggleTag, box: { "class": "tag-bulk-toggle", "data-tag": tag }, count: { "data-tag-count": tag },
        enabled: tagCountMap.get(tag) ?? 0, label: tag, total: totalEnabled }));
    }

    lines.push("</div>");
  }

  lines.push("</div>");
  lines.push("</div>");
  lines.push("</div>");
  lines.push("</div>");

  const totalCount = listing.length;
  const userCount = listing.filter((entry) => entry.source !== "predefined").length;
  const predefinedCount = totalCount - userCount;
  const enabledCount = totalCount - totalHiddenCount;

  // Show channels file parse error if applicable.
  if(hasChannelsParseError()) {

    lines.push("<div class=\"error\">");
    lines.push("<div class=\"error-title\">Channels File Error</div>");
    lines.push("The channels file at <code>" + escapeHtml(getUserChannelsFilePath()) + "</code> contains invalid JSON and could not be loaded. ");
    lines.push("User channels are disabled. Fix the file manually or add a new channel to create a valid file.");

    const parseError = getChannelsParseErrorMessage();

    if(parseError) {

      lines.push("<br><br>Error: <code>" + escapeHtml(parseError) + "</code>");
    }

    lines.push("</div>");
  }

  // Show channel message if present.
  if(channelMessage) {

    const messageClass = channelError ? "error" : "success";
    const titleClass = channelError ? "error-title" : "success-title";
    const title = channelError ? "Error" : "Success";

    lines.push("<div class=\"" + messageClass + "\">");
    lines.push("<div class=\"" + titleClass + "\">" + title + "</div>");
    lines.push(escapeHtml(channelMessage));
    lines.push("</div>");
  }

  // Show validation errors if present.
  if(formErrors && (formErrors.size > 0)) {

    lines.push("<div class=\"error\">");
    lines.push("<div class=\"error-title\">Validation Errors</div>");
    lines.push("Please correct the following errors:");
    lines.push("<ul>");

    for(const [ field, error ] of formErrors) {

      lines.push("<li><strong>" + escapeHtml(field) + "</strong>: " + escapeHtml(error) + "</li>");
    }

    lines.push("</ul>");
    lines.push("</div>");
  }

  // Add channel form (hidden by default unless showAddForm is true or there are form errors for a new channel).
  const addFormVisible = (showAddForm === true) || (formErrors?.has("key") === true);

  lines.push("<div id=\"add-channel-form\" class=\"channel-form\" style=\"display: " + (addFormVisible ? "block" : "none") + ";\">");
  lines.push("<h3>Add New Channel</h3>");
  lines.push("<form id=\"add-channel-form-el\" data-submit-action=\"" + ACTIONS.submitChannelFormAdd + "\" data-submit-prevent-default data-keydown-action=\"" +
    ACTIONS.closeChannelFormOnEscape + "\">");
  lines.push("<input type=\"hidden\" name=\"action\" value=\"add\">");

  // Service pills. Clicking a service auto-fills the URL field, which triggers the existing URL-change infrastructure (datalist population, profile
  // resolution). The pills use serviceDisplaySpan for icon rendering via the shared processServiceDisplays path. Guide-grid services fill with their
  // guideUrl; non-guide-grid services fill with https://{domain}/.
  const addFormTags = getAllServiceTags();
  const addFormGuideUrls = getProviderGuideUrls();

  lines.push("<div class=\"form-row\"><label>Service</label>");
  lines.push("<div class=\"provider-pills\">");

  for(const tagInfo of addFormTags) {

    if(tagInfo.tag === CHANNEL_WEBSITE_TAG) {

      continue;
    }

    const pillUrl = addFormGuideUrls[tagInfo.tag] ?? (tagInfo.domain ? "https://" + tagInfo.domain + "/" : "");

    lines.push("<button type=\"button\" class=\"provider-pill\" data-slug=\"" + escapeHtml(tagInfo.tag) + "\" data-url=\"" + escapeHtml(pillUrl) +
      "\" data-click-action=\"" + ACTIONS.selectServicePill + "\">" + serviceDisplaySpan(tagInfo.displayName, tagInfo.domain, tagInfo.iconUrl) + "</button>");
  }

  lines.push("</div>");
  lines.push("</div>");
  lines.push("<div class=\"hint\">Select a service to auto-fill the URL, or enter one manually below.</div>");

  // Channel key (add form only).
  lines.push(...generateTextField("add-key", "key", "Channel Key", formValues?.get("key") ?? "", {

    hint: "Lowercase letters, numbers, and hyphens only. Used in the URL: /stream/channel-key",
    pattern: CHANNEL_KEY_PATTERN,
    placeholder: "e.g., my-channel",
    required: true
  }));

  // Channel name.
  lines.push(...generateTextField("add-name", "name", "Display Name", formValues?.get("name") ?? "", {

    hint: "Friendly name shown in the playlist and UI.",
    placeholder: "e.g., My Channel",
    required: true
  }));

  // Channel URL.
  lines.push(...generateTextField("add-url", "url", "Stream URL", formValues?.get("url") ?? "", {

    hint: "The URL of the streaming page to capture.",
    placeholder: "https://example.com/live",
    required: true,
    type: "url"
  }));

  // Inline hint for predefined channel matches. Hidden by default, shown by the URL field change listener in config.ts when the entered URL's domain matches a
  // predefined channel. This extends the form's existing URL-based intelligence (channelSelector suggestions, stationId auto-fill, profile auto-detection).
  lines.push("<div id=\"add-predefined-hint\" class=\"hint predefined-hint\" style=\"display: none;\"></div>");

  // Profile dropdown.
  lines.push(...generateProfileDropdown("add-profile", formValues?.get("profile") ?? "", profiles));

  // Advanced fields (station ID, guide title, logo URL, channel selector, channel number, tags, HDHR, force capture). The force-capture read mirrors
  // parseFormBody's exact-"true" test, so a re-render after a validation error preserves whatever the user had checked.
  lines.push(...generateAdvancedFields("add", {

    channelNumberValue: formValues?.get("channelNumber") ?? "",
    channelSelectorValue: formValues?.get("channelSelector") ?? "",
    forceCapture: formValues?.get("forceCapture") === "true",
    hdhrEnabled: formValues?.get("hdhrEnabled") !== "false",
    stationIdValue: formValues?.get("stationId") ?? ""
  }));

  // Form buttons.
  lines.push("<div class=\"form-buttons\">");
  lines.push("<button type=\"submit\" class=\"btn btn-primary\">Add Channel</button>");
  lines.push("<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"" + ACTIONS.hideAddChannelForm + "\">Cancel</button>");
  lines.push("</div>");

  lines.push("</form>");

  // Close the add-channel-form wrapper opened at the top of this builder.
  lines.push("</div>");

  // Profile reference section (hidden by default, toggled via link in profile dropdown hint).
  lines.push(generateProfileReference(profiles));

  // Channels table. Disabled predefined channels are hidden by default and revealed via the "Show disabled" toggle. The wrapper div enables horizontal scrolling on
  // small screens. Table classes dynamically include hide-col-* for each hidden optional column.
  const tableClasses = [ "channel-table", "hide-disabled" ];

  for(const col of OPTIONAL_COLUMNS) {

    if(!visibleCols.has(col.field)) {

      tableClasses.push("hide-" + col.cssClass);
    }
  }

  const sortField = CONFIG.channels.channelSortField;
  const sortDir = CONFIG.channels.channelSortDirection;

  // The Services link, in the place a list save's answer puts a new one.
  lines.push("<div class=\"services-link-row\" id=\"services-link-row\">" + generateServicesLink() + "</div>");

  // Channel summary line with predefined/user breakdown, placed directly above the table for visual proximity. The user-count span contains the entire user
  // portion (comma, count, and label) so the client can toggle it by setting textContent. When there are no user channels, the span is empty.
  const userPortion = (userCount > 0) ? ", " + String(userCount) + " user" : "";

  lines.push("<div class=\"channel-summary\"><span id=\"total-count\">" + String(totalCount) + "</span> channels " +
    "(<span id=\"predefined-count\">" + String(predefinedCount) + "</span> predefined<span id=\"user-count\">" + userPortion + "</span>) &middot; " +
    "<span id=\"enabled-count\">" + String(enabledCount) + "</span> enabled &middot; " +
    "<span id=\"disabled-count\">" + String(totalHiddenCount) + "</span> disabled</div>");

  // Channels table. The wrapper uses fit-content so it shrinks when columns are hidden, with max-width: 100% to prevent viewport overflow. Centered via auto
  // margins. Dropdown menus escape the container via portal to <body>.
  lines.push("<div class=\"channel-table-wrapper\">");
  lines.push("<table class=\"" + tableClasses.join(" ") + "\" data-sort-field=\"" + sortField + "\" data-sort-dir=\"" + sortDir + "\">");
  lines.push("<thead>");
  lines.push("<tr>");

  // Sortable column headers. All columns except Actions are sortable. The active sort column gets a direction indicator triangle. A header's field is the sort
  // preference its click saves, so each one is a server sort field the display-prefs endpoint accepts.
  const sortableHeaders: { cssClass: string; field: ChannelSortField; label: string }[] = [

    { cssClass: "col-key", field: "key", label: "Key" },
    { cssClass: "col-name", field: "name", label: "Name" },
    { cssClass: "col-provider", field: "service", label: "Sources" },
    ...OPTIONAL_COLUMNS
  ];

  /* All sortable headers use the same DOM structure: <th data-click-action> holds a button of type button, the keyboard's way to the sort, wrapping the label and
   * its arrow. The button carries no action, so a press on it reaches the header's sort once through the dispatcher's closest trigger, and a click anywhere else
   * on the header sorts the same way. The arrow sits in a span hidden from screen readers, which hear the order through the sorted header's aria-sort, and the
   * client's sort writes the arrow and aria-sort alone, never the label, so a focused button keeps its focus. The Tags header's filter and hint buttons sit
   * outside the label's button, and a click on one of them never sorts, because the dispatcher resolves the nearest trigger - the button itself - rather than the
   * header.
   */
  for(const hdr of sortableHeaders) {

    const isActive = (sortField === hdr.field);
    const sortAttr = isActive ? " aria-sort=\"" + ((sortDir === "asc") ? "ascending" : "descending") + "\"" : "";
    const arrow = isActive ? ((sortDir === "asc") ? " &#9650;" : " &#9660;") : "";

    lines.push("<th class=\"" + hdr.cssClass + " sortable\" data-sort-field=\"" + hdr.field +
      "\" data-click-action=\"" + ACTIONS.channelTableSort + "\" data-field=\"" + hdr.field + "\"" + sortAttr + ">");
    lines.push("<button type=\"button\" class=\"sort-label\">" + hdr.label + "<span class=\"sort-arrow\" aria-hidden=\"true\">" + arrow + "</span></button>");

    // Tags header: additional filter dropdown alongside the sort label. The dropdown is a client-side-only view filter (transient, not persisted) that
    // shows/hides rows based on their data-channel-tags attribute. The dropdown content comes from generateTagFilterContent() - the single source of truth
    // shared with the tag CRUD incremental update path.
    if(hdr.field === "tags") {

      lines.push("<div class=\"dropdown tag-filter-dropdown\" style=\"display: inline;\">");
      lines.push("<button type=\"button\" class=\"btn-icon btn-tag-filter\" title=\"Filter by tag\" " +
        "data-click-action=\"" + ACTIONS.toggleDropdown + "\">" + ICON_FILTER + "</button>");
      lines.push("<div class=\"dropdown-menu\" id=\"tag-filter-menu\">" + generateTagFilterContent() + "</div>");
      lines.push("</div>");

      // Playlist hint icon. Hidden by default, shown by channelTable.applyTagColumnFilter() when the filter is active. Clicking opens a popover with the
      // playlist URL that corresponds to the current tag filter, so users can copy it for Channels DVR configuration.
      lines.push("<div class=\"dropdown\" style=\"display: inline;\">");
      lines.push("<button type=\"button\" class=\"btn-icon btn-playlist-hint\" id=\"playlist-hint-btn\" " +
        "title=\"Playlist URL for this filter\" style=\"display: none;\" " +
        "data-click-action=\"" + ACTIONS.showPlaylistHint + "\">" + ICON_LINK + "</button>");
      lines.push("<div class=\"dropdown-menu playlist-hint-menu\"></div>");
      lines.push("</div>");
    }

    lines.push("</th>");
  }

  // Actions header with table options dropdown (kebab menu). Contains the show-disabled toggle and column visibility checkboxes.
  lines.push("<th class=\"col-actions\"><span>Actions</span>");
  lines.push("<div class=\"dropdown column-picker\">");
  lines.push("<button type=\"button\" class=\"btn-icon btn-col-picker\" title=\"Table options\" aria-label=\"Table options\" " +
    "data-click-action=\"" + ACTIONS.toggleDropdown + "\">&#8942;</button>");
  lines.push("<div class=\"dropdown-menu column-picker-menu\">");
  lines.push("<label class=\"provider-option\"><input type=\"checkbox\" id=\"show-disabled-toggle\" data-change-action=\"" + ACTIONS.toggleDisabledVisibility + "\"> " +
    "Show disabled channels</label>");
  lines.push("<div class=\"dropdown-divider\"></div>");

  for(const col of OPTIONAL_COLUMNS) {

    const checked = visibleCols.has(col.field) ? " checked" : "";

    lines.push("<label class=\"provider-option\"><input type=\"checkbox\" data-col-class=\"" + col.cssClass + "\" data-col-field=\"" + col.field +
      "\" data-change-action=\"" + ACTIONS.toggleColumn + "\"" + checked + "> " + col.label + "</label>");
  }

  lines.push("</div>");
  lines.push("</div>");
  lines.push("</th>");

  lines.push("</tr>");
  lines.push("</thead>");
  lines.push("<tbody>");

  // Sort the listing by the user's preferred field and direction before rendering rows. The canonical getChannelListing() order is preserved for other callers.
  const sortedListing = sortChannels(listing, { direction: sortDir, field: sortField, read: (entry) => entry });

  // Render every channel's display row through the shared row builder. The page carries no edit form: the server builds a channel's form when the user opens
  // Edit, so the page stays light and an opened form is current. Building the service map walks the catalog, so one map serves every row, and no row builds none.
  const serviceMeta = (sortedListing.length > 0) ? getServiceMeta() : undefined;

  for(const entry of sortedListing) {

    lines.push(generateChannelRowHtml(entry.key, entry, serviceMeta));
  }

  lines.push("</tbody>");
  lines.push("</table>");
  lines.push("</div>");

  // Embed channel selector data for datalist population. The client-side JavaScript uses this to offer known selector suggestions when the URL matches a
  // multi-channel site like Disney+ or USA Network.
  lines.push("<script>" + generateChannelSelectorData() + "</script>");

  // Browse Channels modal. The shell is server-rendered using wizard modal CSS classes. The content area (service picker, channel list) is rendered
  // client-side after fetching discovered channels from the services endpoint.
  lines.push(generateBrowseModal());

  // Service Setup wizard modal. Follows the same wizard pattern as the service profile builder.
  lines.push(generateSetupWizardModal());

  // Tag Management modal. A simple dialog for creating, deleting, and restoring organizational tags. Client-side handlers drive the CRUD operations via the
  // tag management API endpoints.
  lines.push(generateTagManagementModal());

  // The one channel editor. It stays empty until the server's form lands for the channel a user opens, and the form carries its own footer because Save submits it.
  lines.push(generateWizardModal({ buttons: [], closeAction: ACTIONS.closeChannelEditor, id: "channel-editor", title: "Edit Channel", width: "780px" }));

  // The question a changed editor's X and Escape ask, which stacks over the editor. The page writes the channel's name into its message as it opens.
  lines.push(generateWizardModal({

    body: "<p id=\"channel-discard-message\" class=\"services-intro\"></p>",
    buttons: [
      { action: ACTIONS.keepEditingChannel, id: "channel-discard-keep", label: "Keep Editing", position: "right" },
      { action: ACTIONS.discardChannelEdits, id: "channel-discard-yes", label: "Discard", position: "right", variant: "danger" }
    ],
    closeAction: ACTIONS.keepEditingChannel,
    describedBy: "channel-discard-message",
    id: "channel-discard",
    title: "Discard Changes?",
    width: "420px"
  }));

  // Inline tag edit portal - a shared dropdown portaled to <body> on first use by getTagPortal() in config.ts. One instance shared across all channel rows;
  // populated dynamically from the clicked cell's data-tags attribute. Positioned via getBoundingClientRect() to escape the table wrapper's overflow:auto clipping.
  const vocabulary = getActiveTagVocabulary();

  // The Log in and Channel health panels' one portal, which a rebuilt row leaves open because it sits outside every row.
  lines.push(generateSourcePanelShell());

  lines.push("<div id=\"inline-tag-portal\" class=\"dropdown-menu inline-tag-menu\">");

  for(const tag of vocabulary) {

    lines.push("<label class=\"provider-option\">" +
      "<input type=\"checkbox\" class=\"inline-tag-checkbox\" data-tag=\"" + escapeHtml(tag) + "\"> " + escapeHtml(tag) + "</label>");
  }

  lines.push("</div>");

  return lines.join("\n");
}
