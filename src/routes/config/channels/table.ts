/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * table.ts: Channel table rendering for the PrismCast configuration interface.
 */

import { ACTIONS, ACTION_ATTRIBUTES, PREVENT_DEFAULT_ATTRIBUTES, actionAttribute } from "../../kit/clientActions.shared.ts";
import { BROWSE_DIALOG_IDS, CHANNEL_ACT_ATTRIBUTE, CHANNEL_EDITOR_IDS, CHANNEL_MENU_IDS, PREDEFINED_SCOPES, QUICK_ACTION_IDS, SETUP_COMPLETED_FLAG, SETUP_DIALOG_IDS,
  SHOW_DISABLED, TAG_FILTER_TOGGLE, TAG_MANAGER_IDS } from "./menus.shared.ts";
import { BROWSE_GUIDE_URLS_DATA, BROWSE_SERVICES_DATA, CHANNEL_NAME_CLASSES, CHANNEL_SELECTOR_DATA, SCOPE_COUNT_UNIT, SETUP_SERVICES_DATA, bulkCountText,
  channelNameHtml, channelRowId, userCountText } from "./table.shared.ts";
import type { BrowseGuideUrls, BrowseService, ChannelSelectorData, ChannelTableCounts, ChannelTablePatch, SelectorSuggestion, SetupService } from "./table.shared.ts";
import type { ChannelAvailability, ServiceMeta } from "../../../config/services/services.ts";
import type { ChannelListingEntry, ChannelSortField, Nullable, ResolvedChannel } from "../../../types/index.ts";
import { DEFAULT_VALUE_ATTRIBUTE, SETTINGS_IDS } from "../vocabulary.shared.ts";
import { ICON_ADD, ICON_BOLT, ICON_BROWSE, ICON_COLUMNS, ICON_COPY, ICON_DELETE, ICON_DISABLE, ICON_EDIT, ICON_ENABLE, ICON_EXPORT, ICON_FILTER, ICON_HEALTH,
  ICON_IMPORT, ICON_LINK, ICON_LOGIN, ICON_MANAGE, ICON_MORE, ICON_REVERT, ICON_SETUP, ICON_TAG, ICON_TRANSFER } from "../../kit/icons.ts";
import { MODIFIED_DOT_CLASS, RESET_BUTTON_CLASS, checkboxState, generateBadge } from "../../kit/components.shared.ts";
import { NO_SOURCES_LABEL, NO_SOURCES_SENTENCE } from "./editor.shared.ts";
import { TAG_NAME_MAX_LENGTH, TAG_NAME_PATTERN, joinTagList, splitTagField } from "../../../config/channels/userChannels.shared.ts";
import { categorizeProfiles, getProfileForChannel, getProfiles } from "../../../config/profiles/profiles.ts";
import { countOwnOrders, getAllServiceTags, getChannelAvailability, getChannelServiceLabel, getChannelSource, getPredefinedDomainMap, getServiceMeta,
  getServiceTagForChannel, getSourceLabel, hasOwnOrder, listChannelSources, readTuneWalk, resolvePredefinedVariant, resolveSourceIcon,
  resolveSourceRead } from "../../../config/services/services.ts";
import { describeSourceLogin, generateServiceList, generateServicesLink, generateSourcePanelShell, offeredServiceOrder } from "./servicesPanel.ts";
import { escapeHtml, formatTimeAgo, html, joinMarkup, serializeAttrs } from "../../../utils/index.ts";
import { generateDataBlock, generateWizardModal, loginStateClass, menuAttributes, menuHideAttributes, serviceDisplaySpan } from "../../kit/components.ts";
import { getActiveTagVocabulary, getChannelEffectiveTags, getTagRegistry } from "../../../config/channels/tagRegistry.ts";
import { getCachedProviderChannels, getProviderDomainMap, getProviderGuideUrls, getProviderModuleInfo } from "../../../browser/tuning/channelSelection.ts";
import { getChannelListing, getEffectiveHdhrEnabled, isUserChannel, isVisibleChannel } from "../../../config/channels/userChannels.ts";
import { getChannelSortKey, getSourcesSortKey, sortChannels } from "../../../config/channels/channelSort.ts";
import { getChannelsParseErrorMessage, hasChannelsParseError } from "../../../config/channels/store/loadedChannels.ts";
import { getPredefinedScopeCounts, isPredefinedChannel } from "../../../config/channels/predefinedChannels.ts";
import type { ActionName } from "../../kit/clientActions.shared.ts";
import { CHANNEL_KEY_PATTERN } from "../../../config/channels/channelValidation.ts";
import { CHANNEL_WEBSITE_TAG } from "../../../config/services/services.shared.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { Markup } from "../../../utils/index.ts";
import { PREDEFINED_CHANNELS } from "../../../config/channels/catalog.ts";
import { PROFILE_CATEGORIES } from "../../../types/index.ts";
import type { PredefinedScope } from "./menus.shared.ts";
import type { ProfileInfo } from "../../../config/profiles/profiles.ts";
import { getUserChannelsFilePath } from "../../../config/channels/store/channelsFile.ts";
import { isPredefinedChannelDisabled } from "../../../config/channels/pageState.ts";
import { randomUUID } from "node:crypto";
import { readChannelTune } from "../../../config/services/health/sourceHealth.ts";
import { resolveChannelLogo } from "../../../config/channels/logos.ts";
import { sortMarks } from "../../../config/channels/channelSort.shared.ts";
import { tagsMatch } from "../../../config/channels/tags.ts";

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

// What Manage Tags and the Tags filter's menu each say while the vocabulary holds no tag, in one sentence they share.
const TAG_VOCABULARY_EMPTY = html("<div class=\"empty-state-text\">No tags defined.</div>");

/* The acts the More menu offers for its channel, one item each, every item rendered hidden: a row's More button names the act its channel takes, Disable or Enable
 * for a predefined channel and Delete for one of the user's own, and the menu shows that item alone for the row it opens for. An item names no channel, so its
 * press acts on the channel the menu is open for.
 */
const CHANNEL_ACT_ITEMS: readonly { readonly act: string; readonly action: string; readonly danger?: boolean; readonly enabled?: string; readonly icon: Markup;
  readonly label: string; }[] = [

  { act: "disable", action: ACTIONS.togglePredefinedChannel, enabled: "false", icon: ICON_DISABLE, label: "Disable" },
  { act: "enable", action: ACTIONS.togglePredefinedChannel, enabled: "true", icon: ICON_ENABLE, label: "Enable" },
  { act: "delete", action: ACTIONS.deleteChannel, danger: true, icon: ICON_DELETE, label: "Delete" }
];

/* These helper functions generate HTML for channel form fields. They are used by both the add and edit forms to reduce code duplication and ensure consistent
 * styling and behavior.
 */

/* A channel form's changed field shows the dot and the reset button a settings field does, by the same classes, in words of its own: a channel's field departs
 * from its predefined default rather than a setting's, and its reset is the channel editor's own action, which names the field by its id. Every channel field
 * draws its marks and writes its default through these, so the fields of one form cannot mark a change differently.
 */
const CHANNEL_MODIFIED_DOT = html("<span class=\"", MODIFIED_DOT_CLASS, "\" title=\"Modified from predefined default\"></span>");

// The reset button of a changed channel field, its press reaching resetChannelField through the action dispatcher.
function channelResetButton(escapedId: Markup): Markup {

  return html("<button type=\"button\" class=\"", RESET_BUTTON_CLASS, "\" title=\"Reset to predefined default\" aria-label=\"Reset to predefined default\" ",
    actionAttribute("click", ACTIONS.resetChannelField), " data-field-id=\"", escapedId, "\">&#8635;</button>");
}

// The attribute that carries a channel field's default for its reset, written only for a field whose default is known.
function channelDefaultAttribute(value: string | undefined): Markup {

  return (value !== undefined) ? html(" ", DEFAULT_VALUE_ATTRIBUTE, "=\"", escapeHtml(value), "\"") : html();
}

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

  // Hint markup displayed below the input (optional). The caller builds it, so an apostrophe in a hint stands as written rather than as an entity.
  hint?: Markup;

  // True when the user has explicitly customized this field (the field is present in their stored channel deltas, on either the canonical or active variant
  // entry). Determines whether the field renders the changed dot before its label and the per-field reset button. This is the single source of truth for
  // customization status; do not infer it from value comparison.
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
export function generateTextField(id: string, name: string, label: string, value: string, options: TextFieldOptions = {}): Markup[] {

  const lines: Markup[] = [];

  // An id carries the stored channel or source key the editor derives it from, and a stored channels file loads whatever its keys hold, so the id, the name
  // and the datalist's id reach their attributes escaped.
  const escapedId = escapeHtml(id);
  const inputType = escapeHtml(options.type ?? "text");
  const listAttr = options.list ? html(" list=\"", escapeHtml(options.list), "\"") : "";
  const required = options.required ? " required" : "";
  const disabled = options.disabled ? " disabled" : "";
  const pattern = options.pattern ? html(" pattern=\"", escapeHtml(options.pattern), "\"") : "";
  const placeholder = options.placeholder ? html(" placeholder=\"", escapeHtml(options.placeholder), "\"") : "";

  // Modification tracking is driven by storage provenance (isCustomized), not value comparison. A field is customized iff the user has explicitly set it on
  // the canonical or active variant stored entry - that is the single source of truth, supplied by getChannelCustomizations in the storage layer.
  const isModified = options.isCustomized === true;
  const modifiedDot = isModified ? CHANNEL_MODIFIED_DOT : "";
  const defaultAttr = channelDefaultAttribute(options.defaultValue);
  const resetBtn = isModified ? channelResetButton(escapedId) : "";

  // The modified dot is the label's first child in every channel-form row, as the settings form places it, so it keeps its size beside a field that shrinks.
  lines.push(html("<div class=\"form-row\">"));
  lines.push(html("<label for=\"", escapedId, "\">", modifiedDot, escapeHtml(label), "</label>"));
  lines.push(html("<input class=\"form-input\" type=\"", inputType, "\" id=\"", escapedId, "\" name=\"", escapeHtml(name), "\"", required, disabled, listAttr,
    pattern, placeholder, defaultAttr, " value=\"", escapeHtml(value), "\">", resetBtn));
  lines.push(html("</div>"));

  // When a datalist ID is specified, append an empty <datalist> element outside the form-row flex container. The client-side JavaScript populates it dynamically
  // based on the URL field value.
  if(options.list) {

    lines.push(html("<datalist id=\"", escapeHtml(options.list), "\"></datalist>"));
  }

  if(options.hint) {

    lines.push(html("<div class=\"hint\">", options.hint, "</div>"));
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

  // True when the user has explicitly customized the profile field (presence in stored deltas). Drives the changed dot before its label and the per-field reset button.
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
export function generateProfileDropdown(id: string, selectedProfile: string, profiles: readonly ProfileInfo[], options: ProfileDropdownOptions = {}): Markup[] {

  const { defaultProfile, disabled = false, fieldName = "profile", isCustomized, showHint = true } = options;
  const lines: Markup[] = [];

  // The id carries a stored source key, so every attribute writes it escaped, as generateTextField does.
  const escapedId = escapeHtml(id);
  const groups = categorizeProfiles(profiles);

  // Modification tracking is driven by storage provenance (isCustomized), not value comparison. Symmetric with generateTextField.
  const isModified = isCustomized === true;
  const modifiedDot = isModified ? CHANNEL_MODIFIED_DOT : "";
  const defaultAttr = channelDefaultAttribute(defaultProfile);
  const resetBtn = isModified ? channelResetButton(escapedId) : "";

  // Helper to generate option elements for a profile.
  const renderOption = (profile: ProfileInfo): Markup => {

    const selected = (profile.name === selectedProfile) ? " selected" : "";
    const title = profile.description ? html(" title=\"", escapeHtml(profile.description), "\"") : "";
    const displayText = profile.summary ? profile.name + " \u2014 " + profile.summary : profile.name;

    return html("<option value=\"", escapeHtml(profile.name), "\"", title, selected, ">", escapeHtml(displayText), "</option>");
  };

  lines.push(html("<div class=\"form-row\">"));
  lines.push(html("<label for=\"", escapedId, "\">", modifiedDot, "Profile</label>"));

  // The select carries no field-width class: a channel form lets it shrink below its widest option at every width, so a width minimum would never apply here.
  lines.push(html("<select class=\"form-select\" id=\"", escapedId, "\" name=\"", escapeHtml(fieldName), "\"", disabled ? " disabled" : "", defaultAttr, ">"));
  lines.push(html("<option value=\"\">Autodetect (Recommended)</option>"));

  // One optgroup per category, in the table's display order. The "(needs selector)" note is keyed on requiresSelector so the label and the reference's
  // selector guide stay tied to the same property rather than to a repeated category name. An empty category renders nothing.
  for(const category of PROFILE_CATEGORIES) {

    const group = groups[category.key];

    if(group.length === 0) {

      continue;
    }

    lines.push(html("<optgroup label=\"", category.title, category.requiresSelector ? " (needs selector)" : "", "\">"));

    for(const profile of group) {

      lines.push(renderOption(profile));
    }

    lines.push(html("</optgroup>"));
  }

  lines.push(html("</select>", resetBtn));
  lines.push(html("</div>"));

  if(showHint) {

    lines.push(html("<div class=\"hint\">Autodetect uses predefined profiles for known sites. If the video doesn't play or doesn't fill the picture, ",
      "try experimenting with different profiles. "));
    // The link names the one profile reference panel and says whether that panel stands open beside it.
    lines.push(html("<a href=\"#\" ", actionAttribute("click", ACTIONS.toggleProfileReference), " ", PREVENT_DEFAULT_ATTRIBUTES.click, " aria-expanded=\"false\" ",
      "aria-controls=\"", CHANNEL_EDITOR_IDS.profileReference, "\">View profile reference</a></div>"));
  }

  return lines;
}

/**
 * Generates HTML for the profile reference section. This collapsible section provides detailed documentation for all available profiles, grouped by category to
 * help users understand which profile to select for their site.
 * @param profiles - List of available profiles with descriptions and summaries.
 * @returns HTML string for the profile reference section.
 */
function generateProfileReference(profiles: ProfileInfo[]): Markup {

  return joinMarkup([
    html("<div id=\"", CHANNEL_EDITOR_IDS.profileReference, "\" class=\"profile-reference\">"),
    html("<div class=\"profile-reference-header\">"),
    html("<h3>Profile Reference</h3>"),
    html("<button type=\"button\" class=\"profile-reference-close\" aria-label=\"Close\" ", actionAttribute("click", ACTIONS.toggleProfileReference), ">\u2715</button>"),
    html("</div>"),
    html("<p class=\"reference-intro\">Profiles configure how PrismCast interacts with different video players. Autodetect uses predefined ",
      "profiles for known sites. If the video doesn't play or doesn't fill the picture, use this reference to experiment with different profiles.</p>"),
    generateProfileGroups(profiles),
    html("</div>")
  ], "\n");
}

/**
 * Generates the profiles grouped by category, each group's profiles with their descriptions, and the guide to finding a Channel Selector beside the group whose
 * profiles need one: the list the channel form's profile reference holds and Help's Profile reference piece renders from the same source.
 * @param profiles - List of available profiles with descriptions and summaries.
 * @returns HTML for the groups.
 */
export function generateProfileGroups(profiles: ProfileInfo[]): Markup {

  const lines: Markup[] = [];

  const groups = categorizeProfiles(profiles);

  // One block per category, in the table's display order, each rendering the table's own title and description. An empty category renders nothing.
  for(const category of PROFILE_CATEGORIES) {

    const group = groups[category.key];

    if(group.length === 0) {

      continue;
    }

    lines.push(html("<div class=\"profile-category\">"));
    lines.push(html("<h4>", category.title, " Profiles</h4>"));
    lines.push(html("<p class=\"category-desc\">", escapeHtml(category.description), "</p>"));
    lines.push(html("<dl class=\"profile-list\">"));

    for(const profile of group) {

      lines.push(html("<dt>", escapeHtml(profile.name), "</dt>"));
      lines.push(html("<dd>", escapeHtml(profile.description || "No description provided."), "</dd>"));
    }

    lines.push(html("</dl>"));

    // The channel-selector guide belongs to the category whose profiles need a selector, so it is keyed on requiresSelector rather than on a category name.
    if(category.requiresSelector) {

      // Per-strategy guidance for finding Channel Selector values. Organized by strategy type since the same strategy can be used across multiple profiles.
      lines.push(html("<h4 class=\"selector-guide-heading\">Finding Your Channel Selector</h4>"));
      lines.push(html("<p class=\"category-desc\">Predefined channels already have Channel Selector values set. For custom channels, the value depends on the ",
        "profile's strategy type:</p>"));
      lines.push(html("<dl class=\"profile-list\">"));
      lines.push(html("<dt>discoveryNetworks (channel name)</dt>"));
      lines.push(html("<dd>Inspect a channel's tile in the schedule → find the <code>&lt;p aria-hidden=\"true\"&gt;</code> element → use the text ",
        "content (e.g., Food Network, HGTV, TLC).</dd>"));
      lines.push(html("<dt>disneyPlus, multiChannelThumbnails, multiChannelTiles (element selector)</dt>"));
      lines.push(html("<dd>These profiles use a <code>matchSelector</code> CSS template to find the channel element. The default pattern matches image URLs: ",
        "right-click the channel's image on the site \u2192 Inspect Element \u2192 find the &lt;img&gt; tag \u2192 copy a unique portion ",
        "of the <code>src</code> URL that identifies the channel (e.g., \"espn\" from a URL containing \"poster_linear_espn_none\"). ",
        "Custom <code>matchSelector</code> patterns can match any attribute (aria-label, data-testid, title, etc.).</dd>"));
      lines.push(html("<dt>foxLive (station code)</dt>"));
      lines.push(html("<dd>Inspect a channel logo in the guide \u2192 find the <code>&lt;button&gt;</code> inside <code>GuideChannelLogo</code> \u2192 use ",
        "the <code>title</code> attribute value (e.g., BTN, FOXD2C, FS1, FS2, FWX).</dd>"));
      lines.push(html("<dt>hboMax (channel name)</dt>"));
      lines.push(html("<dd>Inspect a channel tile in the HBO rail \u2192 find the <code>&lt;p aria-hidden=\"true\"&gt;</code> element \u2192 use the text ",
        "content (e.g., HBO, HBO Comedy, HBO Drama, HBO Hits, HBO Movies).</dd>"));
      lines.push(html("<dt>huluLive (channel name)</dt>"));
      lines.push(html("<dd>Inspect a channel entry in the guide \u2192 find the <code>data-testid</code> attribute starting with ",
        "<code>live-guide-channel-kyber-</code> \u2192 use the portion after that prefix. The name may differ from the logo shown ",
        "(e.g., the full name rather than an abbreviation). For local affiliates (ABC, CBS, FOX, NBC), use the network name \u2014 PrismCast ",
        "resolves the local station automatically.</dd>"));
      lines.push(html("<dt>slingLive (channel name)</dt>"));
      lines.push(html("<dd>Inspect a channel entry in the guide \u2192 find the <code>data-testid</code> attribute starting with <code>channel-</code> ",
        "\u2192 use the portion after that prefix. The name may differ from the logo shown (e.g., \"FOX Sports 1\" not \"FS1\"). For local ",
        "affiliates (ABC, CBS, FOX, NBC), use the network name \u2014 PrismCast resolves the local station automatically.</dd>"));
      lines.push(html("<dt>youtubeTV (channel name)</dt>"));
      lines.push(html("<dd>Use the name shown under the channel's logo in the guide (e.g., CNN). ",
        "For locals, use the network name (e.g., NBC) \u2014 a local affiliate listed as the network name followed by its channel number is resolved ",
        "automatically. PBS resolves to the local affiliate in major markets.</dd>"));
      lines.push(html("</dl>"));
    }

    lines.push(html("</div>"));
  }

  return joinMarkup(lines, "\n");
}

/**
 * Options for the advanced fields section of the channel add/edit form.
 */
interface AdvancedFieldOptions {

  // Current channel number value (empty string for none).
  channelNumberValue?: string;

  // Current channel selector value (empty string for none).
  channelSelectorValue?: string;

  // Set of field names the user has explicitly customized (presence in stored deltas, on either canonical or active variant entry). Drives each field's
  // changed dot and per-field reset button. Independent of value comparison - storage provenance is the single source of truth. Field names use the form-input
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
export function generateChannelSelectorField(idPrefix: string, value: string, options: ChannelSelectorFieldOptions = {}): Markup[] {

  const { defaultValue, disabled, fieldName = "channelSelector", isCustomized, showHints = true } = options;

  // The guide-based service list is derived from the provider module registry so it stays current as services are added.
  const guideProviderNames = getProviderModuleInfo().map((p) => p.label).sort().join(", ");
  const hint = showHints ?
    html("Identifies which channel to select on sites that host multiple live streams. Known values are suggested when the URL matches a supported site. ",
      "For guide-based profiles (", escapeHtml(guideProviderNames), "), use the channel name or station code from the guide. ",
      "For tile and thumbnail profiles, right-click the channel element \u2192 Inspect \u2192 copy a unique value matching the profile's selector pattern ",
      "(typically a portion of the image src URL).") :
    undefined;

  return generateTextField(idPrefix + "-channelSelector", fieldName, "Channel Selector", value, { defaultValue, disabled, hint, isCustomized,
    list: idPrefix + "-selectorList", placeholder: showHints ? "e.g., ESPN" : undefined });
}

/**
 * A channel's identity fields, each field's markup apart, so a form lays them out in its own order: the editor's Details tab sets them in its grid after the name,
 * and the add form keeps them behind its toggle in its grid with the channel selector among them.
 */
interface ChannelFieldGroups {

  // The channel number field.
  readonly channelNumber: Markup[];

  // The guide title field.
  readonly guideTitle: Markup[];

  // The lineup fields: the tags, the HDHomeRun toggle and force capture.
  readonly lineup: Markup[];

  // The logo URL field.
  readonly logoUrl: Markup[];

  // The station ID field.
  readonly stationId: Markup[];
}

/**
 * Generates HTML for a channel's identity fields. See ChannelFieldGroups.
 * @param idPrefix - Prefix for element IDs ("add" or "edit").
 * @param options - Field values, defaults, and customization metadata. See AdvancedFieldOptions.
 * @returns Each identity field's markup.
 */
export function generateChannelFieldGroups(idPrefix: string, options: AdvancedFieldOptions = {}): ChannelFieldGroups {

  const { channelNumberValue = "", forceCapture = false, guideTitleValue = "", hdhrEnabled = true, logoUrlValue = "", showHints = true, stationIdValue = "",
    tagsValue = "" } = options;
  const lineup: Markup[] = [];

  // The prefix carries a stored channel key, so the ids this function writes itself take it escaped, as generateTextField does for the fields it builds.
  const escapedPrefix = escapeHtml(idPrefix);

  // Station ID.
  const stationIdHint = showHints ? html("Optional Gracenote station ID for guide data (tvc-guide-stationid).") : undefined;
  const defs = options.defaults;
  const customized = options.customizedFields;
  const stationId = generateTextField(idPrefix + "-stationId", "stationId", "Station ID", stationIdValue,
    { defaultValue: defs?.stationId, hint: stationIdHint, isCustomized: customized?.has("stationId"), placeholder: showHints ? "e.g., 12345" : undefined });

  // Guide title override. When set, this value replaces the channel name in the M3U playlist's tvg-name attribute and guide placeholder airings.
  const guideTitleHint = showHints ? html("Optional title for guide display. When set, overrides the channel name in the M3U playlist (tvg-name).") : undefined;
  const guideTitle = generateTextField(idPrefix + "-guideTitle", "guideTitle", "Guide Title", guideTitleValue,
    { defaultValue: defs?.guideTitle, hint: guideTitleHint, isCustomized: customized?.has("guideTitle"),
      placeholder: showHints ? "e.g., Flighty Airport Delays" : undefined });

  // Custom logo URL. When set, this value is emitted as the tvg-logo attribute in the M3U playlist.
  const logoUrlHint = showHints ? html("Optional logo URL for the channel. Overrides any logo derived from Channels DVR.") : undefined;
  const logoUrl = generateTextField(idPrefix + "-logoUrl", "logoUrl", "Logo URL", logoUrlValue,
    { defaultValue: defs?.logoUrl, hint: logoUrlHint, isCustomized: customized?.has("logoUrl"),
      placeholder: showHints ? "https://example.com/logo.png" : undefined, type: "url" });

  // Channel number for Channels DVR and Plex integration.
  const channelNumberHint = showHints ?
    html("Optional numeric channel number for guide matching in Channels DVR and Plex.") :
    undefined;
  const channelNumber = generateTextField(idPrefix + "-channelNumber", "channelNumber", "Channel Number", channelNumberValue,
    { defaultValue: defs?.channelNumber, hint: channelNumberHint, isCustomized: customized?.has("channelNumber"),
      placeholder: showHints ? "e.g., 501" : undefined });

  // Tags field: checkbox grid of the active tag vocabulary. Checked tags are collected into a hidden input as a comma-separated value on form submission.
  // This prevents users from entering tag names that don't exist in the managed vocabulary.
  const vocabulary = getActiveTagVocabulary();
  const currentTags = splitTagField(tagsValue);

  if(vocabulary.length > 0) {

    // Tags are an identity field stored on the canonical entry. Customization is presence in the canonical-stored entry, surfaced via customizedFields.
    const tagsModified = customized?.has("tags") === true;
    const tagsModifiedDot = tagsModified ? CHANNEL_MODIFIED_DOT : "";
    const tagsDefaultAttr = channelDefaultAttribute(defs?.tags);

    lineup.push(html("<div class=\"form-row\">"));
    lineup.push(html("<label>", tagsModifiedDot, "Tags</label>"));
    lineup.push(html("<input type=\"hidden\" name=\"tags\" id=\"", escapedPrefix, "-tags-hidden\" value=\"", escapeHtml(tagsValue), "\"", tagsDefaultAttr, ">"));
    lineup.push(html("<div class=\"tag-checkbox-grid\">"));

    for(const tag of vocabulary) {

      const checked = currentTags.some((t) => tagsMatch(t, tag)) ? " checked" : "";

      lineup.push(html("<label class=\"tag-checkbox-label\">",
        "<input type=\"checkbox\" class=\"tag-checkbox\" data-tag=\"", escapeHtml(tag), "\"", checked,
        " ", actionAttribute("change", ACTIONS.updateTagsHidden), ">", generateBadge(tag, { variant: "tag" }), "</label>"));
    }

    lineup.push(html("</div>"));

    if(showHints) {

      lineup.push(html("<div class=\"hint\">Select tags for playlist filtering. Manage available tags via Manage Channels &gt; Manage Tags.</div>"));
    }

    lineup.push(html("</div>"));
  }

  // HDHomeRun lineup inclusion. A hidden input provides the "false" value when the checkbox is unchecked (unchecked checkboxes are not submitted in FormData).
  // When checked, the checkbox value "true" overwrites the hidden input's "false" since it appears later in DOM order.
  const hdhrChecked = hdhrEnabled ? " checked" : "";
  // Customization is presence in stored deltas (identity field, lives on canonical entry); surfaced via customizedFields. The default value (when present)
  // arrives pre-stringified as "true" or "false" from resetValueFor -> getEffectiveHdhrEnabled, so its escape into the data-default attribute writes it as it stands.
  const hdhrModified = customized?.has("hdhrEnabled") === true;
  const hdhrModifiedDot = hdhrModified ? CHANNEL_MODIFIED_DOT : "";
  const hdhrDefaultAttr = channelDefaultAttribute(defs?.hdhrEnabled);
  const hdhrHint = showHints ? "When unchecked, this channel is hidden from the HDHomeRun lineup and not available in Plex." : undefined;

  // A checkbox row sets its box ahead of the label naming it.
  lineup.push(html("<div class=\"form-row form-row-checkbox\">"));
  lineup.push(html("<input type=\"hidden\" name=\"hdhrEnabled\" value=\"false\">"));
  lineup.push(html("<input type=\"checkbox\" id=\"", escapedPrefix, "-hdhrEnabled\" name=\"hdhrEnabled\" value=\"true\"", hdhrChecked, hdhrDefaultAttr, ">"));
  lineup.push(html("<label for=\"", escapedPrefix, "-hdhrEnabled\">", hdhrModifiedDot, "Include in HDHomeRun/Plex Lineup</label>"));
  lineup.push(html("</div>"));

  if(hdhrHint) {

    lineup.push(html("<div class=\"hint\">", hdhrHint, "</div>"));
  }

  // Force screen capture. There is no hidden-input partner here: this field's default is false, so an unchecked box submitting nothing is unambiguous and the
  // stored shape stays sparse. The value="true" the checkbox carries is the exact token parseFormBody tests for.
  const forceCaptureChecked = forceCapture ? " checked" : "";
  // Customization is presence in stored deltas (identity field, lives on canonical entry); surfaced via customizedFields. The default value arrives
  // pre-stringified from resetValueFor, which yields the empty string for a field no predefined source declares - and the empty string unchecks the box.
  const forceCaptureModified = customized?.has("forceCapture") === true;
  const forceCaptureModifiedDot = forceCaptureModified ? CHANNEL_MODIFIED_DOT : "";
  const forceCaptureDefaultAttr = channelDefaultAttribute(defs?.forceCapture);
  const forceCaptureHint = showHints ?
    "When checked, this channel always uses screen capture, skipping native HLS streaming. Useful for sites whose native stream misbehaves." :
    undefined;

  lineup.push(html("<div class=\"form-row form-row-checkbox\">"));
  lineup.push(html("<input type=\"checkbox\" id=\"", escapedPrefix, "-forceCapture\" name=\"forceCapture\" value=\"true\"", forceCaptureChecked,
    forceCaptureDefaultAttr, ">"));
  lineup.push(html("<label for=\"", escapedPrefix, "-forceCapture\">", forceCaptureModifiedDot, "Force capture</label>"));
  lineup.push(html("</div>"));

  if(forceCaptureHint) {

    lineup.push(html("<div class=\"hint\">", forceCaptureHint, "</div>"));
  }

  return { channelNumber, guideTitle, lineup, logoUrl, stationId };
}

/**
 * Wraps a field's markup, its row and the hints beneath it, in a cell of a channel form's grid, so the field's hint stands under its own field.
 * @param lines - The field's markup.
 * @param full - Whether the cell spans the grid's width. Defaults to false.
 * @returns The cell's markup.
 */
export function formField(lines: readonly Markup[], full = false): Markup[] {

  return [ html("<div class=\"form-field", full ? " form-field-full" : "", "\">"), ...lines, html("</div>") ];
}

/**
 * Generates HTML for the add form's advanced fields section: its grid of the channel selector, channel number, station ID, guide title and logo URL, then the
 * tags, the HDHomeRun toggle and force capture.
 * @param idPrefix - Prefix for element IDs.
 * @param options - Field values, defaults, and customization metadata. See AdvancedFieldOptions.
 * @returns Array of HTML strings for the advanced fields section.
 */
function generateAdvancedFields(idPrefix: string, options: AdvancedFieldOptions = {}): Markup[] {

  const { channelNumber, guideTitle, lineup, logoUrl, stationId } = generateChannelFieldGroups(idPrefix, options);
  const advancedId = escapeHtml(idPrefix + "-advanced");

  /* The section is a details element, so the browser opens and closes it by its summary, from the keyboard, and states whether it is open. The summary holds a
   * label for each state, and the stylesheet shows the one its section's open attribute names, so no script writes it.
   */
  return [
    html("<details id=\"", advancedId, "\" class=\"advanced-fields\">"),
    html("<summary class=\"btn-link advanced-toggle\"><span class=\"advanced-label-closed\">Show Advanced Options</span><span class=\"advanced-label-open\">",
      "Hide Advanced Options</span></summary>"),
    html("<div class=\"form-grid\">"),
    ...formField(generateChannelSelectorField(idPrefix, options.channelSelectorValue ?? "", { defaultValue: options.defaults?.channelSelector,
      isCustomized: options.customizedFields?.has("channelSelector"), showHints: options.showHints })),
    ...formField(channelNumber),
    ...formField(stationId),
    ...formField(guideTitle),
    ...formField(logoUrl, true),
    html("</div>"),
    ...lineup,
    html("</details>")
  ];
}

/**
 * Builds the data the page suggests channel selectors from: `channelSelectorsByDomain` maps URL hostnames to known channel selector values (from predefined
 * channels and cached service discovery), `serviceByDomain` maps service guide URL hostnames to service slugs for client-side async discovery, `serviceGuideUrl`
 * maps service slugs to their guide URLs for URL correction hints, and `predefinedByDomain` maps domains to predefined channel summaries so the manual add form
 * can show inline hints without a server round-trip. The channels panel carries it as a data block.
 * @returns The selector data.
 */
function buildChannelSelectorData(): ChannelSelectorData {

  const byDomain: Record<string, SelectorSuggestion[]> = {};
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

  return { channelSelectorsByDomain: byDomain, predefinedByDomain: getPredefinedDomainMap(), serviceByDomain, serviceGuideUrl };
}

/**
 * Generates the tag column filter dropdown content. This is the single source of truth for the filter checkbox list - used for both the initial header render
 * and for incremental updates after tag CRUD operations. The dropdown shell (button, dropdown-menu wrapper) is rendered by the header generator; this function
 * provides only the inner content (checkbox labels + "Show None" item), or with no tag the empty state Manage Tags says the same with.
 * @returns HTML string for the filter dropdown content.
 */
export function generateTagFilterContent(): Markup {

  const vocabulary = getActiveTagVocabulary();

  if(vocabulary.length === 0) {

    return TAG_VOCABULARY_EMPTY;
  }

  const lines: Markup[] = [];

  for(const tag of vocabulary) {

    lines.push(html("<label class=\"provider-option\">",
      "<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"", escapeHtml(tag), "\" checked ",
      actionAttribute("change", ACTIONS.applyTagColumnFilter), "> ", escapeHtml(tag), "</label>"));
  }

  lines.push(html("<div class=\"dropdown-divider\"></div>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item\" id=\"", TAG_FILTER_TOGGLE.id, "\" ", actionAttribute("click", ACTIONS.toggleTagColumnFilter), ">",
    TAG_FILTER_TOGGLE.showNone, "</button>"));

  return joinMarkup(lines);
}

/**
 * Generates the boxes of the inline tag menu every row shares, one for each tag of the active vocabulary, each unchecked, since the page checks them from the
 * pressed cell's tags as the menu opens. The panel's render writes them into the menu, and the tag bundle carries them, so a tag answer rewrites the menu with
 * the vocabulary it leaves.
 * @returns HTML string for the menu's boxes.
 */
export function generateRowTagMenuContent(): Markup {

  return joinMarkup(getActiveTagVocabulary().map((tag) => html("<label class=\"provider-option\"><input type=\"checkbox\" class=\"inline-tag-checkbox\" data-tag=\"",
    escapeHtml(tag), "\"> ", escapeHtml(tag), "</label>")));
}

/**
 * Generates the Tag Management modal body HTML. This is the single source of truth for tag manager content - used for both the initial server render and for
 * incremental updates after tag CRUD operations. The endpoints return this HTML in the response so the client can replace the modal content without a page reload.
 * @returns HTML string for the tag manager body (tag list, input field, deleted tags section).
 */
export function generateTagManagerBody(): Markup {

  const vocabulary = getActiveTagVocabulary();
  const registry = getTagRegistry();

  // Build the tag list HTML. Each tag is a badge with a delete button and inline rename on click.
  const tagListItems: Markup[] = [];

  for(const tag of vocabulary) {

    tagListItems.push(html("<div class=\"tag-manager-item\" data-tag=\"", escapeHtml(tag), "\">",
      generateBadge(tag, { action: ACTIONS.startTagRename, className: "tag-editable", dataAttributes: { "tag-name": tag }, title: "Click to rename", variant: "tag" }),
      "<button type=\"button\" class=\"btn-icon btn-icon-delete\" title=\"Delete tag\" ",
      actionAttribute("click", ACTIONS.deleteTag), " data-tag-name=\"", escapeHtml(tag), "\" aria-label=\"Delete tag ", escapeHtml(tag), "\">", ICON_DELETE,
      "</button></div>"));
  }

  // Deleted predefined tags section - show restore option for tags the user has deleted.
  const deletedItems: Markup[] = [];

  for(const tag of registry.deletedTags) {

    deletedItems.push(html("<div class=\"tag-manager-item tag-deleted\" data-tag=\"", escapeHtml(tag), "\">",
      generateBadge(tag, { variant: "tag" }), " <span class=\"tag-annotation\">(deleted)</span>",
      "<button type=\"button\" class=\"btn-icon\" title=\"Restore tag\" ", actionAttribute("click", ACTIONS.restoreTag), " data-tag-name=\"", escapeHtml(tag),
      "\" aria-label=\"Restore tag ", escapeHtml(tag), "\">", ICON_REVERT, "</button></div>"));
  }

  return html("<div class=\"tag-manager\">",
    "<p class=\"wizard-hint\">Create and manage the tag vocabulary. Tags can be assigned to channels via the channel table ",
    "for playlist filtering and organization.</p>",
    "<div class=\"tag-manager-add\">",
    "<input type=\"text\" id=\"", TAG_MANAGER_IDS.input, "\" placeholder=\"New tag name\" maxlength=\"", TAG_NAME_MAX_LENGTH, "\" ",
    "pattern=\"", TAG_NAME_PATTERN, "\" ", actionAttribute("keydown", ACTIONS.createTagOnEnter), " class=\"form-input\">",
    "<button type=\"button\" class=\"btn btn-tinted\" ", actionAttribute("click", ACTIONS.createTag), ">Add</button>",
    "</div>",
    "<div id=\"", TAG_MANAGER_IDS.error, "\" class=\"wizard-error\" hidden></div>",
    "<div id=\"tag-manager-list\" class=\"tag-manager-list\">",
    (tagListItems.length > 0) ? joinMarkup(tagListItems) : TAG_VOCABULARY_EMPTY,
    "</div>",
    (deletedItems.length > 0) ? html("<div class=\"tag-manager-section-label\">Deleted Predefined Tags</div>",
      "<div id=\"tag-manager-deleted\" class=\"tag-manager-list\">", joinMarkup(deletedItems), "</div>") : "",
    "</div>");
}

/**
 * Generates the Tag Management modal shell using the wizard modal infrastructure for consistent styling.
 * @returns HTML string for the complete tag management modal.
 */
function generateTagManagementModal(): Markup {

  return generateWizardModal({

    body: generateTagManagerBody(),
    buttons: [
      { action: ACTIONS.closeTagManager, label: "Done", position: "right", variant: "primary" }
    ],
    closeAction: ACTIONS.closeTagManager,
    contentId: TAG_MANAGER_IDS.content,
    id: TAG_MANAGER_IDS.modal,
    title: "Manage Tags"
  });
}

/**
 * Generates the Browse Channels wizard modal. Steps: the service picker grid, then channel discovery and management. Channel state detection
 * (new, switch, current) is handled server-side by the annotated discovery response - no client-side matching logic is needed. Service and guide URL data are
 * embedded as JSON data blocks for the client-side wizard controller.
 * @returns HTML string for the browse modal.
 */
function generateBrowseModal(): Markup {

  // Build the service info array from the provider module registry. The client uses this to render the service picker.
  const providers: readonly BrowseService[] = getProviderModuleInfo();
  const guideUrls: BrowseGuideUrls = getProviderGuideUrls();

  return generateWizardModal({

    buttons: [
      { id: BROWSE_DIALOG_IDS.back, label: "Back", position: "left", role: "back", visible: false },
      { label: "Cancel", position: "right", role: "close" },
      { action: ACTIONS.submitBrowseChannels, id: BROWSE_DIALOG_IDS.apply, label: "Apply", position: "right", variant: "primary", visible: false }
    ],
    contentId: BROWSE_DIALOG_IDS.content,
    dataBlocks: [ generateDataBlock(BROWSE_SERVICES_DATA, providers), generateDataBlock(BROWSE_GUIDE_URLS_DATA, guideUrls) ],
    description: "Choose which of a service's channels PrismCast may use. A check adds the service as a source for that channel. Unchecking turns that source off, and " +
      "deletes a channel you added on only this service.",
    id: BROWSE_DIALOG_IDS.dialog,
    size: "wide",
    steps: [ "Service", "Channels" ],
    title: "Browse Channels",
    titleId: BROWSE_DIALOG_IDS.title
  });
}

/**
 * Generates the Service Setup wizard modal. Steps: Services (the ranked list), Log in (sequential auth), Channels (summary + finish). The list stands beside the content
 * the client rewrites on each step, so its rows and what the user has done to them outlive a step. The setupCompleted flag is embedded as a data attribute so the client
 * can auto-show the wizard on first visit.
 * @returns HTML string for the setup wizard modal.
 */
function generateSetupWizardModal(): Markup {

  // getAllServiceTags is the single source of truth for service metadata (domain, iconUrl, displayName), which the login steps name each service by. Channel Website has
  // no login.
  const tags: readonly SetupService[] = getAllServiceTags().filter((t) => t.tag !== CHANNEL_WEBSITE_TAG);

  return generateWizardModal({

    body: html("<div id=\"", SETUP_DIALOG_IDS.content, "\"></div><div id=\"", SETUP_DIALOG_IDS.list, "\">", generateServiceList({ idPrefix: "setup",
      order: offeredServiceOrder() }), "</div>"),
    buttons: [
      { id: SETUP_DIALOG_IDS.back, label: "Back", position: "left", role: "back", visible: false },
      { action: ACTIONS.skipSetup, id: SETUP_DIALOG_IDS.skip, label: "Skip Setup", position: "right" },
      { id: SETUP_DIALOG_IDS.next, label: "Next", position: "right", role: "next", variant: "primary" },
      { action: ACTIONS.finishSetup, id: SETUP_DIALOG_IDS.finish, label: "Finish", position: "right", variant: "primary", visible: false }
    ],
    contentId: "setup-body",
    dataAttributes: { [SETUP_COMPLETED_FLAG]: CONFIG.channels.setupCompleted ? "true" : "false" },
    dataBlocks: [generateDataBlock(SETUP_SERVICES_DATA, tags)],
    description: "Set up your streaming services: rank the services you have, log in, and choose your channels.",
    errorId: SETUP_DIALOG_IDS.error,
    id: SETUP_DIALOG_IDS.dialog,
    steps: [ "Services", "Log in", "Channels" ],
    stepsId: SETUP_DIALOG_IDS.steps,
    title: "Service Setup",
    titleId: SETUP_DIALOG_IDS.title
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
  readonly escapedKey: Markup;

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

      return NO_SOURCES_SENTENCE;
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
 * empty cell, which a screen reader reads in place of the content as the Sources cell's label stands for its badges. A number or station ID cell's button carries
 * no action, so a press on it reaches the cell's action once through the dispatcher's closest trigger, and the cell stays the mouse's target. The tags cell's
 * button carries the action itself, because it is the invoker of the tag menu every row shares, which the browser opens from the button a press lands on, and the
 * stylesheet stretches its press over the whole cell, and the button renders collapsed, as each button of a menu every row shares does, until the page names the
 * menu on it. Every render of the row builds the label anew, so it follows the value.
 * @param options - The button's options.
 * @param options.action - The button's own action, for the tags cell's alone, the tag menu's invoker.
 * @param options.content - What the cell shows, as HTML.
 * @param options.field - The field, as the label names it.
 * @param options.name - The channel's name, HTML-escaped.
 * @param options.value - The value, HTML-escaped, empty for an empty cell.
 * @returns The button's HTML.
 */
function generateCellButton({ action, content, field, name, value }: { readonly action?: ActionName; readonly content: Markup; readonly field: string;
  readonly name: Markup; readonly value: Markup; }): Markup {

  return html("<button type=\"button\" class=\"editable-cell-button\" aria-label=\"", escapeHtml(field), " for ", name, ": ", value || "none", "\"",
    (action === undefined) ? "" : html(" ", actionAttribute("click", action), " aria-expanded=\"false\""), ">", content, "</button>");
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
  readonly key: string; readonly ranked: boolean; readonly safeName: Markup; readonly serviceMeta: ServiceMeta; readonly walk: readonly string[];
}): Markup {

  const named = walk.map((sourceKey) => ({ key: sourceKey, label: getSourceLabel(sourceKey) ?? getChannelServiceLabel(channel) }));
  const [ first, ...rest ] = named;
  const accessibleSources = first ? joinMarkup(named.map(({ label }) => escapeHtml(label)), ", ") : "none available";
  const parts: Markup[] = [];

  if(first) {

    const icon = resolveSourceIcon(first.key, serviceMeta.get(getServiceTagForChannel(first.key)));

    parts.push(serviceDisplaySpan(first.label, icon.domain, icon.iconUrl));
  } else {

    parts.push(html("<em class=\"no-provider-label\">", escapeHtml(NO_SOURCES_LABEL), "</em>"));
  }

  // Every source after the first shows as its service's icon alone, read as the first source's is, in walk order behind a joiner the button's label leaves unspoken.
  // Past the run's length the rest are counted, their names in the count's title, and the label names every source whatever the cell shows.
  if(rest.length > 0) {

    const icons = rest.slice(0, SOURCE_ICON_COUNT).map(({ key: sourceKey, label }) => {

      const icon = resolveSourceIcon(sourceKey, serviceMeta.get(getServiceTagForChannel(sourceKey)));

      return serviceDisplaySpan(label, icon.domain, icon.iconUrl, false, true);
    });
    const hidden = rest.slice(SOURCE_ICON_COUNT).map(({ label }) => label);
    const count = (hidden.length > 0) ? html("<span class=\"sources-cell-more\" title=\"", escapeHtml(hidden.join(", ")), "\">+", hidden.length, "</span>") : "";

    parts.push(html("<span class=\"sources-cell-more\" aria-hidden=\"true\">&rsaquo;</span><span class=\"sources-cell-icons\">", joinMarkup(icons), count, "</span>"));
  }

  if(hasOwnOrder(getChannelSource(key))) {

    parts.push(generateBadge("Own order", { variant: "next-stream" }));
  }

  if(ranked) {

    parts.push(generateBadge("Ranked automatically", { variant: "tag" }));
  }

  return html("<button type=\"button\" class=\"sources-cell\" aria-label=\"Sources for ", safeName, ": ", accessibleSources, "\" ",
    actionAttribute("click", ACTIONS.openChannelSources), " data-channel-key=\"", escapeHtml(key), "\">", joinMarkup(parts), "</button>");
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
export function generateChannelRowHtml(key: string, entry?: ChannelListingEntry, serviceMeta: ServiceMeta = getServiceMeta()): Markup {

  const inputs = resolveChannelRowInputs(key, entry);

  if(!inputs) {

    return html();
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

  // A channel's name, escaped, as the labels of its row's controls read it.
  const safeName = escapeHtml(channel.name ?? key);

  // Generate display row. User-created channels and predefined overrides get distinct CSS classes - user-created channels have a subtle background tint
  // ("user-channel"), while predefined overrides get an accent bar on the row's first cell ("channel-override"). Disabled and unavailable rows get additional
  // classes for opacity and visibility control: a channel the list leaves out hides until Show disabled is on, and a channel the user switched every source off
  // for stays in view, dimmed, because it is theirs to switch back on.
  const displayLines: Markup[] = [];
  const rowClasses: Markup[] = [];

  if(isOverride) {

    rowClasses.push(html("channel-override"));
  } else if(isUser) {

    rowClasses.push(html("user-channel"));
  }

  if(isDisabled) {

    rowClasses.push(html("channel-disabled"));
  }

  if(availability === "unlisted") {

    rowClasses.push(html("channel-unavailable"));
  } else if(availability === "sourcesOff") {

    rowClasses.push(html("channel-sources-off"));
  }

  const rowClassAttr = (rowClasses.length > 0) ? html(" class=\"", joinMarkup(rowClasses, " "), "\"") : "";
  const rowTitleAttr = isOverride ? " title=\"Customized from predefined defaults\"" : "";

  // The effective tags feed the row data attribute (tag column filter) and the Tags column cell rendering below.
  const tagList = escapeHtml(joinTagList(effectiveTags));
  const channelTagsAttr = (effectiveTags.length > 0) ? html(" data-channel-tags=\"", tagList, "\"") : "";

  // The row's cells stand in the order of the header's columns, the name first and the key beside it, because the page reads a cell's sort value by its header's
  // place. The name cell holds the channel's logo beside its name where the channel has one, drawn as the row renders, so the logo shows with the page.
  displayLines.push(html("<tr id=\"", escapeHtml(channelRowId(key)), "\"", rowClassAttr, rowTitleAttr, channelTagsAttr, ">"));
  displayLines.push(html("<td data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "name")), "\"><span class=\"", CHANNEL_NAME_CLASSES.cell, "\">",
    channelNameHtml({ logoUrl: resolveChannelLogo(key) ?? "", name: channel.name ?? key }), "</span></td>"));
  displayLines.push(html("<td class=\"ch-key\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "key")), "\">", escapedKey, "</td>"));

  // Sources column: what the next tune tries, in the button that opens the channel's sources. The sort value is the label of the head of the channel's rank, the row's
  // own read, so the row ranks once, and a channel with nothing to walk hands none.
  displayLines.push(html("<td data-sort-value=\"", escapeHtml(getSourcesSortKey(channel, (walk.length > 0) ? first : undefined)), "\">",
    generateSourcesCell({ channel, key, ranked, safeName, serviceMeta, walk }), "</td>"));

  // Optional columns: Number, HDHR, Station ID, Profile, Selector - every optional column except Tags is rendered here individually; Tags is rendered
  // separately below because its button opens the tag menu. All are always rendered here; visibility is controlled by CSS classes on the table element. The
  // number and station ID cells each hold their cell button, which the keyboard reaches while the cell keeps its action for the mouse.
  const channelNumber = channel.channelNumber ? escapeHtml(String(channel.channelNumber)) : html();
  const stationId = channel.stationId ? escapeHtml(channel.stationId) : html();

  displayLines.push(html("<td class=\"col-chnum editable-cell\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "channelNumber")),
    "\" data-field=\"channelNumber\" data-key=\"", escapedKey, "\" data-value=\"", channelNumber, "\" ", actionAttribute("click", ACTIONS.startInlineEdit), ">",
    generateCellButton({ content: channelNumber || html("<span class=\"text-muted\">&ndash;</span>"), field: "Channel number", name: safeName,
      value: channelNumber }),
    "</td>"));

  // HDHR column: inline checkbox for quick toggling. The checkbox submits changes via the toggleHdhr() client-side function.
  const hdhrCheckedAttr = getEffectiveHdhrEnabled(channel) ? " checked" : "";

  displayLines.push(html("<td class=\"col-hdhr\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "hdhrEnabled")),
    "\"><input type=\"checkbox\" data-key=\"", escapedKey, "\"", hdhrCheckedAttr,
    " ", actionAttribute("change", ACTIONS.toggleHdhr), " title=\"Include in HDHomeRun/Plex lineup\"></td>"));

  displayLines.push(html("<td class=\"col-stationid editable-cell\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "stationId")),
    "\" data-field=\"stationId\" data-key=\"", escapedKey, "\" data-value=\"", stationId, "\" ", actionAttribute("click", ACTIONS.startInlineEdit), ">",
    generateCellButton({ content: stationId || html("<span class=\"text-muted\">&ndash;</span>"), field: "Station ID", name: safeName, value: stationId }), "</td>"));

  // Profile column: show explicit profile as-is, or the auto-resolved friendly name with "(auto)" suffix in muted style.
  const profileSortKey = escapeHtml(getChannelSortKey(channel, key, "profile"));

  if(channel.profile) {

    displayLines.push(html("<td class=\"col-profile\" data-sort-value=\"", profileSortKey, "\">", escapeHtml(channel.profile), "</td>"));
  } else {

    const resolved = getProfileForChannel(channel);

    if(resolved.profileName !== "default") {

      const label = getChannelServiceLabel(channel);

      displayLines.push(html("<td class=\"col-profile\" data-sort-value=\"", profileSortKey,
        "\"><span class=\"text-muted\">", escapeHtml(label + " (auto)"), "</span></td>"));
    } else {

      displayLines.push(html("<td class=\"col-profile\" data-sort-value=\"", profileSortKey, "\"></td>"));
    }
  }

  displayLines.push(html("<td class=\"col-selector\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "channelSelector")), "\">",
    channel.channelSelector ? escapeHtml(channel.channelSelector) : "<span class=\"text-muted\">&ndash;</span>", "</td>"));

  // Tags column: render effective tags as pills. A press anywhere in the cell is a press on its button, which opens the tag menu every row shares for inline tag
  // editing. The cell carries data-key and data-tags so the menu can draw the correct checked state.
  const tagsHtml = (effectiveTags.length > 0) ?
    joinMarkup(effectiveTags.map((tag) => generateBadge(tag, { variant: "tag" })), " ") :
    html("<span class=\"text-muted\">&ndash;</span>");

  displayLines.push(html("<td class=\"col-tags editable-cell\" data-sort-value=\"", escapeHtml(getChannelSortKey(channel, key, "tags")),
    "\" data-key=\"", escapedKey, "\" data-tags=\"", tagList, "\">", generateCellButton({ action: ACTIONS.toggleInlineTagDropdown,
      content: tagsHtml, field: "Tags", name: safeName, value: joinMarkup(effectiveTags.map((tag) => escapeHtml(tag)), ", ") }), "</td>"));

  // The actions column with its icon buttons, in the order they read: Login, Last tune, Edit, then More, which opens the menu every row shares for the
  // channel's other acts. Each icon that opens a menu every row shares renders collapsed, and once the page names the menu on it the browser reports its state.
  displayLines.push(html("<td class=\"col-actions\">"));
  displayLines.push(html("<div class=\"btn-group\">"));

  // Login for a channel a tune can use, a placeholder for a disabled predefined channel and for one with no source a tune can use, whose dimmed or hidden row
  // already says it cannot tune and whose panel would list nothing. The icon opens the panel listing each source a tune of the channel can use, and it reads the
  // panel's answer for the source the channel's record names while the panel lists that source, and otherwise for the head of the channel's rank, the source the
  // user ranked first even while a tune tries it last, so the two agree: green verified, red needs login, neutral not yet verified, and neutral with no state
  // named for a URL with no service behind it.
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

    displayLines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-login", loginColorClass, "\" title=\"", escapeHtml(loginTitle),
      "\" aria-label=\"Login status for ", safeName, "\" aria-haspopup=\"dialog\" aria-expanded=\"false\" ", actionAttribute("click", ACTIONS.toggleChannelLoginPanel),
      " data-channel-key=\"", escapedKey, "\">", ICON_LOGIN, "</button>"));
  } else {

    displayLines.push(html("<span class=\"btn-icon-placeholder\"></span>"));
  }

  // Last tune: the channel's health. Shows the last tune result via color and opens the panel saying so, the same panel the login icon opens. A channel with no
  // source a tune could try says why rather than what its last tune did. Disabled channels get a placeholder instead.
  if(!isDisabled) {

    const healthColorClass = (record?.status === "success") ? " health-success" : (record?.status === "failed") ? " health-failed" : "";
    const healthTitle = channelHealthSentence({ availability, record });

    displayLines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-health", healthColorClass, "\" title=\"", escapeHtml(healthTitle),
      "\" aria-label=\"Health for ", safeName, "\" aria-haspopup=\"dialog\" aria-expanded=\"false\" ", actionAttribute("click", ACTIONS.toggleChannelHealthPanel),
      " data-channel-key=\"", escapedKey, "\">", ICON_HEALTH, "</button>"));
  } else {

    displayLines.push(html("<span class=\"btn-icon-placeholder\"></span>"));
  }

  // Edit, for every channel.
  displayLines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-edit\" title=\"Edit\" aria-label=\"Edit ", safeName, "\" ",
    actionAttribute("click", ACTIONS.showEditForm), " data-channel-key=\"", escapedKey, "\">", ICON_EDIT, "</button>"));

  /* More, for every channel, which opens the menu every row shares: its copy pair, then the act the channel takes. A predefined channel takes Disable or Enable
   * whatever its customizations, since its state and its overrides are independent concerns, and one of the user's own takes Delete. The button carries the
   * channel's key, as the login and health icons do, so the menu acts on that channel and its close finds the More button the row holds at that moment, a
   * rebuilt row's among them, and it names the act the menu shows.
   */
  const act = isPredefined ? (isDisabled ? "enable" : "disable") : "delete";

  displayLines.push(html("<button type=\"button\" class=\"btn-icon btn-icon-more\" title=\"More\" aria-label=\"More actions for ", safeName, "\" ",
    "aria-expanded=\"false\" ", actionAttribute("click", ACTIONS.toggleMoreMenu), " data-channel-key=\"", escapedKey, "\" ", CHANNEL_ACT_ATTRIBUTE, "=\"", act, "\">",
    ICON_MORE, "</button>"));

  displayLines.push(html("</div>"));
  displayLines.push(html("</td>"));
  displayLines.push(html("</tr>"));

  return joinMarkup(displayLines, "\n");
}

// Channel table patch system.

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
  readonly count: Readonly<Record<string, string>>; readonly enabled: number; readonly label: string; readonly total: number; readonly unit?: string; }): Markup {

  return html("<label class=\"provider-option\"><input type=\"checkbox\"",
    serializeAttrs({ ...box, checked: checkboxState({ enabled, total }).checked, [ACTION_ATTRIBUTES.change]: action }), "> ", escapeHtml(label),
    "<span class=\"quick-action-count\"", serializeAttrs({ ...count, "data-enabled": String(enabled), "data-total": String(total) }), ">",
    escapeHtml(bulkCountText({ enabled, total, unit })), "</span></label>");
}

/**
 * Generates the channel summary the Channels tab's title carries: how many channels the table holds, how many of them are predefined and the user's own, and how
 * many are enabled and disabled, each in the span a patch's counts rewrite. The counts are the ones every patch carries, so the first render and each patch
 * agree. The user's span holds the whole of the user's part, its comma, count and word, so the page writes it whole, and is empty while the user has none.
 * @returns HTML string for the summary.
 */
export function generateChannelSummary(): Markup {

  const { counts } = buildChannelTableState();

  return html("<div class=\"channel-summary\"><span id=\"total-count\">", counts.total, "</span> channels ",
    "(<span id=\"predefined-count\">", counts.predefined, "</span> predefined<span id=\"user-count\">", escapeHtml(userCountText(counts.user)), "</span>) &middot; ",
    "<span id=\"enabled-count\">", counts.enabled, "</span> enabled &middot; ",
    "<span id=\"disabled-count\">", counts.disabled, "</span> disabled</div>");
}

/**
 * Generates the Channels subtab's toolbar: Quick Actions, Import / Export and Manage Channels, in the order they read, each a menu its button opens, with the
 * file input the M3U import presses. The Channels tab stands it in the row its subtab bar heads, beside that bar and outside its tab list.
 * @returns HTML string for the toolbar.
 */
export function generateChannelToolbar(): Markup {

  const listing = getChannelListing();
  const lines: Markup[] = [];

  // The toolbar's menus, in the order they read: Quick Actions (bulk operations), Import / Export (data I/O) and Manage Channels (primary actions), the primary
  // one last. Each dropdown has an inline SVG icon, its label and a chevron. Each button names its menu, a popover that takes the button's words as its own
  // name through the button's id, and an item that closes its menu carries the menu's hide action, which runs once the item's own action has.

  // A toggle's chevron is drawn for the eye alone, in a span a screen reader passes over, so the toggle reads as its label. The span is a flex item of its own,
  // so the button's gap rather than a space sets it off from the label.
  const chevron = "<span aria-hidden=\"true\">&#9662;</span>";

  lines.push(html("<div class=\"channel-toolbar\">"));

  // Visible column set, used by Quick Actions to gate column-dependent options and by the table header to set initial hide classes.
  const visibleCols = new Set(CONFIG.channels.visibleColumns);

  // Quick Actions dropdown - bulk operations for predefined channels.
  lines.push(html("<div class=\"dropdown quick-actions-dropdown\">"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary toolbar-icon-btn\" id=\"quick-actions-btn\" title=\"Bulk operations for predefined channels\" ",
    "popovertarget=\"quick-actions-menu\">", ICON_BOLT, " Quick Actions", chevron, "</button>"));
  lines.push(html("<div class=\"dropdown-menu\" id=\"quick-actions-menu\" ", menuAttributes("quick-actions-btn"), ">"));

  // Compute initial toggle counts for predefined channel scopes. The server is the single source of truth - the client renders what we return here.
  const scopeCounts = getPredefinedScopeCounts();

  // One toggle row per predefined scope, in the menu's order the scope table keeps and under the name it gives, whose box's change runs bulkTogglePredefined for
  // its scope toward the state the press left the box in. The box shows the direction that press asked for while its request runs, a further press on it being
  // ignored, and is drawn from its count again once the request settles.
  for(const scope of Object.keys(PREDEFINED_SCOPES) as PredefinedScope[]) {

    const { enabled, total } = scopeCounts[scope];

    lines.push(generateBulkToggleRow({ action: ACTIONS.bulkTogglePredefined, box: { "class": "scope-toggle", "data-scope": scope }, count: { "data-scope": scope },
      enabled, label: PREDEFINED_SCOPES[scope], total, unit: SCOPE_COUNT_UNIT }));
  }

  // The opening of a Quick Actions section an optional column gates, hidden while its column is.
  const gatedSection = (field: keyof typeof QUICK_ACTION_IDS.sections): Markup => html("<div id=\"", QUICK_ACTION_IDS.sections[field], "\"",
    serializeAttrs({ hidden: !visibleCols.has(field) }), ">");

  // Divider before column-gated quick actions. Hidden when no column a section is gated on is visible.
  lines.push(html("<div class=\"dropdown-divider\" id=\"", QUICK_ACTION_IDS.divider, "\"",
    serializeAttrs({ hidden: !Object.keys(QUICK_ACTION_IDS.sections).some((field) => visibleCols.has(field)) }), "></div>"));

  // Auto-number channels - assign sequential channel numbers to visible channels in current sort order. Visible when the channel number column is shown.
  lines.push(gatedSection("channelNumber"));
  lines.push(html("<div class=\"quick-action-row\">"));
  lines.push(html("<span>Auto-number from:</span>"));
  lines.push(html("<input type=\"number\" id=\"auto-number-start\" class=\"auto-number-input\" value=\"1\" min=\"0\" max=\"99999\" ",
    "placeholder=\"Clear\">"));
  lines.push(html("<button type=\"button\" class=\"btn btn-sm btn-secondary\" ", actionAttribute("click", ACTIONS.autoNumberChannels),
    " ", menuHideAttributes("quick-actions-menu"), ">Apply</button>"));
  lines.push(html("</div>"));
  lines.push(html("</div>"));

  // HDHR bulk toggle - tri-state checkbox to enable/disable all channels for the HDHomeRun lineup. Visible when the HDHR column is shown.
  const hdhrCounts = getHdhrCounts(listing);

  lines.push(gatedSection("hdhrEnabled"));
  lines.push(generateBulkToggleRow({ action: ACTIONS.bulkToggleHdhr, box: { id: "hdhr-bulk-toggle" }, count: { id: "hdhr-bulk-count" }, enabled: hdhrCounts.enabled,
    label: "Include all in HDHR/Plex", total: hdhrCounts.total }));
  lines.push(html("</div>"));

  // Bulk tag toggles - tristate checkboxes for each tag in the active vocabulary. Visible when the tags column is shown. Each checkbox shows how many enabled
  // channels have the tag, and clicking it adds or removes the tag on all visible channels.
  const tagsHidden = serializeAttrs({ hidden: !visibleCols.has("tags") });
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

    lines.push(html("<div class=\"dropdown-divider\" id=\"", QUICK_ACTION_IDS.tags.divider, "\"", tagsHidden, "></div>"));
    lines.push(html("<div id=\"", QUICK_ACTION_IDS.tags.section, "\"", tagsHidden, ">"));
    lines.push(html("<div class=\"quick-action-section-label\">Tag Channels</div>"));

    for(const tag of tagsVocabulary) {

      lines.push(generateBulkToggleRow({ action: ACTIONS.bulkToggleTag, box: { "class": "tag-bulk-toggle", "data-tag": tag }, count: { "data-tag-count": tag },
        enabled: tagCountMap.get(tag) ?? 0, label: tag, total: totalEnabled }));
    }

    lines.push(html("</div>"));
  }

  lines.push(html("</div>"));
  lines.push(html("</div>"));

  // Import / Export dropdown - data I/O operations.
  lines.push(html("<div class=\"dropdown\">"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary toolbar-icon-btn\" id=\"import-export-btn\" title=\"Import or export channel data\" ",
    "popovertarget=\"import-export-menu\">", ICON_TRANSFER, " Import / Export", chevron, "</button>"));
  lines.push(html("<div class=\"dropdown-menu\" id=\"import-export-menu\" ", menuAttributes("import-export-btn"), ">"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.triggerChannelsImport), " ",
    menuHideAttributes("import-export-menu"), ">", ICON_IMPORT, " Import Channels</button>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.triggerM3uImport), " ",
    menuHideAttributes("import-export-menu"), ">", ICON_IMPORT, " Import M3U Playlist</button>"));
  lines.push(html("<label class=\"dropdown-option\"><input type=\"checkbox\" id=\"", SETTINGS_IDS.backup.m3uReplaceDuplicates,
    "\"> Replace duplicates on M3U import</label>"));
  lines.push(html("<div class=\"dropdown-divider\"></div>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.exportChannels), " ",
    menuHideAttributes("import-export-menu"), ">", ICON_EXPORT, " Download Channels</button>"));
  lines.push(html("</div>"));
  lines.push(html("</div>"));
  // The file input the M3U import presses on the person's behalf, hidden, as Backup's import inputs are.
  lines.push(html("<input type=\"file\" id=\"", SETTINGS_IDS.backup.m3uPicker, "\" accept=\".m3u,.m3u8\" ", actionAttribute("change", ACTIONS.importM3u), " hidden>"));

  // Manage Channels dropdown - primary channel creation and setup actions.
  lines.push(html("<div class=\"dropdown\">"));
  lines.push(html("<button type=\"button\" class=\"btn btn-primary toolbar-icon-btn\" id=\"manage-channels-btn\" title=\"Add, browse, or set up channels\" ",
    "popovertarget=\"manage-channels-menu\">", ICON_MANAGE, " Manage Channels", chevron, "</button>"));
  lines.push(html("<div class=\"dropdown-menu\" id=\"manage-channels-menu\" ", menuAttributes("manage-channels-btn"), ">"));
  // The menus' items draw their icons in the one quiet color the stylesheet gives every menu icon.
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.showAddChannelForm), " ",
    menuHideAttributes("manage-channels-menu"), ">", ICON_ADD, " Add Channel</button>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.openBrowseModal), " ",
    menuHideAttributes("manage-channels-menu"), ">", ICON_BROWSE, " Browse Service Channels</button>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.openTagManager), " ",
    menuHideAttributes("manage-channels-menu"), ">", ICON_TAG, " Manage Tags</button>"));
  lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.openSetupWizard), " ",
    menuHideAttributes("manage-channels-menu"), ">", ICON_SETUP, " Service Setup</button>"));
  lines.push(html("</div>"));
  lines.push(html("</div>"));
  lines.push(html("</div>"));

  return joinMarkup(lines, "\n");
}

/**
 * Generates the Channels subtab's panel: its description, the channels file's error, the add form, the profile reference, the Services link, the channel table
 * and the dialogs and menus the table opens.
 * @returns HTML string for the Channels panel content.
 */
export function generateChannelsPanel(): Markup {

  // Get the canonical channel listing (service variants already filtered out, sorted by key). This is the single source of truth for merged channel data -
  // it handles predefined/user merging, disabled state, and service availability.
  const listing = getChannelListing();
  const profiles = getProfiles();
  const lines: Markup[] = [];

  // Panel description.
  lines.push(html("<div class=\"settings-panel-description\">"));
  lines.push(html("<p>Define and manage streaming channels for the playlist. Customized channels are highlighted.</p>"));
  lines.push(html("<p class=\"description-hint\">Tip: Rank the services you have on the <strong>Services</strong> tab. PrismCast tunes each channel from the first ",
    "one that carries it, and this also controls which channels Channels DVR sees in the playlist. Click a channel's <strong>Sources</strong> to give it an order ",
    "of its own. Click the <strong>edit icon</strong> to customize any channel's name, Gracenote station ID, or other properties.</p>"));
  lines.push(html("</div>"));

  // Show channels file parse error if applicable.
  if(hasChannelsParseError()) {

    lines.push(html("<div class=\"error\">"));
    lines.push(html("<div class=\"error-title\">Channels File Error</div>"));
    lines.push(html("The channels file at <code>", escapeHtml(getUserChannelsFilePath()), "</code> contains invalid JSON and could not be loaded. "));
    lines.push(html("User channels are disabled. Fix the file manually or add a new channel to create a valid file."));

    const parseError = getChannelsParseErrorMessage();

    if(parseError) {

      lines.push(html("<br><br>Error: <code>", escapeHtml(parseError), "</code>"));
    }

    lines.push(html("</div>"));
  }

  // The add form, a card hidden until Add Channel shows it.
  lines.push(html("<div id=\"add-channel-form\" class=\"channel-form card\" hidden>"));
  lines.push(html("<h3>Add New Channel</h3>"));
  lines.push(html("<form id=\"add-channel-form-el\" ", actionAttribute("submit", ACTIONS.submitChannelFormAdd), " ", PREVENT_DEFAULT_ATTRIBUTES.submit, " ",
    actionAttribute("keydown", ACTIONS.closeChannelFormOnEscape), ">"));
  lines.push(html("<input type=\"hidden\" name=\"action\" value=\"add\">"));

  // Service pills. Clicking a service auto-fills the URL field, which triggers the existing URL-change infrastructure (datalist population, profile
  // resolution). The pills use serviceDisplaySpan for icon rendering via the shared processServiceDisplays path. Guide-grid services fill with their
  // guideUrl; non-guide-grid services fill with https://{domain}/.
  const addFormTags = getAllServiceTags();
  const addFormGuideUrls = getProviderGuideUrls();

  lines.push(html("<div class=\"form-row\"><label>Service</label>"));
  lines.push(html("<div class=\"provider-pills\">"));

  for(const tagInfo of addFormTags) {

    if(tagInfo.tag === CHANNEL_WEBSITE_TAG) {

      continue;
    }

    const pillUrl = addFormGuideUrls[tagInfo.tag] ?? (tagInfo.domain ? "https://" + tagInfo.domain + "/" : "");

    lines.push(html("<button type=\"button\" class=\"provider-pill\" data-slug=\"", escapeHtml(tagInfo.tag), "\" data-url=\"", escapeHtml(pillUrl),
      "\" ", actionAttribute("click", ACTIONS.selectServicePill), ">", serviceDisplaySpan(tagInfo.displayName, tagInfo.domain, tagInfo.iconUrl), "</button>"));
  }

  lines.push(html("</div>"));
  lines.push(html("</div>"));
  lines.push(html("<div class=\"hint\">Select a service to auto-fill the URL, or enter one manually below.</div>"));

  // The form's grid: the channel key and its name, then the address with the hints it raises beneath it and the profile.
  lines.push(html("<div class=\"form-grid\">"));

  // Channel key (add form only).
  lines.push(...formField(generateTextField("add-key", "key", "Channel Key", "", {

    hint: html("Lowercase letters, numbers, and hyphens only. Used in the URL: /stream/channel-key"),
    pattern: CHANNEL_KEY_PATTERN,
    placeholder: "e.g., my-channel",
    required: true
  })));

  // Channel name.
  lines.push(...formField(generateTextField("add-name", "name", "Display Name", "", {

    hint: html("Friendly name shown in the playlist and UI."),
    placeholder: "e.g., My Channel",
    required: true
  })));

  // Channel URL, then the inline hint for predefined channel matches. The hint is hidden by default, shown by the URL field change listener when the entered URL's
  // domain matches a predefined channel. This extends the form's existing URL-based intelligence (channelSelector suggestions, stationId auto-fill, profile
  // auto-detection).
  lines.push(...formField([ ...generateTextField("add-url", "url", "Stream URL", "", {

    hint: html("The URL of the streaming page to capture."),
    placeholder: "https://example.com/live",
    required: true,
    type: "url"
  }), html("<div id=\"add-predefined-hint\" class=\"hint predefined-hint\" hidden></div>") ]));

  // Profile dropdown.
  lines.push(...formField(generateProfileDropdown("add-profile", "", profiles)));
  lines.push(html("</div>"));

  // Advanced fields (channel selector, channel number, station ID, guide title, logo URL, tags, HDHR, force capture), each at its default.
  lines.push(...generateAdvancedFields("add"));

  // Form buttons, the way out ahead of the act, as a dialog's foot sets them.
  lines.push(html("<div class=\"form-buttons\">"));
  lines.push(html("<button type=\"button\" class=\"btn btn-secondary\" ", actionAttribute("click", ACTIONS.hideAddChannelForm), ">Cancel</button>"));
  lines.push(html("<button type=\"submit\" class=\"btn btn-primary\">Add Channel</button>"));
  lines.push(html("</div>"));

  lines.push(html("</form>"));

  // Close the add-channel-form wrapper opened at the top of this builder.
  lines.push(html("</div>"));

  // Profile reference section (hidden by default, toggled via link in profile dropdown hint).
  lines.push(generateProfileReference(profiles));

  // Channels table. Disabled predefined channels are hidden by default and revealed via the "Show disabled" toggle. Table classes dynamically include hide-col-*
  // for each hidden optional column.
  const visibleCols = new Set(CONFIG.channels.visibleColumns);
  const tableClasses = [ html("channel-table"), html(SHOW_DISABLED.hidingClass) ];

  for(const col of OPTIONAL_COLUMNS) {

    if(!visibleCols.has(col.field)) {

      tableClasses.push(html("hide-", escapeHtml(col.cssClass)));
    }
  }

  const sortField = CONFIG.channels.channelSortField;
  const sortDir = CONFIG.channels.channelSortDirection;

  // The Services link, in the place a list save's answer puts a new one.
  lines.push(html("<div class=\"services-link-row\" id=\"services-link-row\">", generateServicesLink(), "</div>"));

  /* The channel table in its card, which clips the table to its corners and scrolls nothing, so a table wider than the window widens the page, which pans it,
   * and its heading cells stick under the bar as the page scrolls. Its menus are popovers, which the top layer draws outside the card's clipping. The cap
   * before the card is an empty element the stylesheet draws, sticking with the heading row so the row keeps the card's top corners, and assistive technology
   * passes it over.
   */
  lines.push(html("<div class=\"channel-table-cap\" aria-hidden=\"true\"></div>"));
  lines.push(html("<div class=\"channel-table-wrapper\">"));
  lines.push(html("<table class=\"", joinMarkup(tableClasses, " "), "\" data-sort-field=\"", escapeHtml(sortField), "\" data-sort-dir=\"", escapeHtml(sortDir), "\">"));
  lines.push(html("<thead>"));
  lines.push(html("<tr>"));

  // Sortable column headers, Name first, in the order of the row's cells. All columns except Actions are sortable. The active sort column gets a direction
  // indicator triangle. A header's field is the sort preference its click saves, so each one is a server sort field the display-prefs endpoint accepts.
  const sortableHeaders: { cssClass: string; field: ChannelSortField; label: string }[] = [

    { cssClass: "col-name", field: "name", label: "Name" },
    { cssClass: "col-key", field: "key", label: "Key" },
    { cssClass: "col-provider", field: "service", label: "Sources" },
    ...OPTIONAL_COLUMNS
  ];

  /* All sortable headers use the same DOM structure: <th data-click-action> holds a button of type button, the keyboard's way to the sort, wrapping the label and
   * its arrow. The button carries no action, so a press on it reaches the header's sort once through the dispatcher's closest trigger, and a click anywhere else
   * on the header sorts the same way. The arrow sits in a span hidden from screen readers, which hear the order through the sorted header's aria-sort, and the
   * client's sort writes the arrow and aria-sort alone, never the label, so a focused button keeps its focus. The Tags header's filter and hint buttons sit
   * outside the label's button, and a click on one of them never sorts, because the dispatcher resolves no trigger outside a button that invokes a popover.
   */
  for(const hdr of sortableHeaders) {

    const field = escapeHtml(hdr.field);
    const marks = (sortField === hdr.field) ? sortMarks(sortDir) : null;
    const sortAttr = marks ? html(" aria-sort=\"", marks.ariaSort, "\"") : "";

    // The arrow is written as its numeric character reference, so the header's markup stays ASCII. Its type holds glyphs of the basic plane alone, each one code
    // unit, so its first code unit is its code point.
    const arrow = marks ? html(" &#", marks.arrow.charCodeAt(0), ";") : "";

    lines.push(html("<th class=\"", escapeHtml(hdr.cssClass), " sortable\" data-sort-field=\"", field,
      "\" ", actionAttribute("click", ACTIONS.channelTableSort), " data-field=\"", field, "\"", sortAttr, ">"));
    lines.push(html("<button type=\"button\" class=\"sort-label\">", escapeHtml(hdr.label), "<span class=\"sort-arrow\" aria-hidden=\"true\">", arrow,
      "</span></button>"));

    // Tags header: the filter's button alongside the sort label. The filter is a client-side-only view filter (transient, not persisted) that shows/hides rows
    // based on their data-channel-tags attribute. Its menu renders after the table, outside this header, so a press inside it never sorts, and its content
    // comes from generateTagFilterContent(), written into the menu as the panel renders and into the tag bundle a tag answer carries, which the page writes
    // into the menu in its place. An icon holds no words, so the filter's button and the hint's carry a label equal to their title, as Table options does, and
    // each menu is named by its button.
    if(hdr.field === "tags") {

      lines.push(html("<button type=\"button\" class=\"btn-icon btn-tag-filter\" id=\"tag-filter-btn\" title=\"Filter by tag\" aria-label=\"Filter by tag\" ",
        "popovertarget=\"", CHANNEL_MENU_IDS.tagFilter, "\">", ICON_FILTER, "</button>"));

      // Playlist hint icon. Hidden by default, shown by channelTable.applyTagColumnFilter() when the filter is active. Clicking opens a popover with the
      // playlist URL that corresponds to the current tag filter, so users can copy it for Channels DVR configuration. Its menu renders after the table too.
      lines.push(html("<button type=\"button\" class=\"btn-icon btn-playlist-hint\" id=\"playlist-hint-btn\" title=\"Playlist URL for this filter\" ",
        "aria-label=\"Playlist URL for this filter\" hidden popovertarget=\"", CHANNEL_MENU_IDS.playlistHint, "\">", ICON_LINK, "</button>"));
    }

    lines.push(html("</th>"));
  }

  // Actions header with the table options dropdown, its button drawn as the columns glyph. Contains the show-disabled toggle and column visibility checkboxes.
  lines.push(html("<th class=\"col-actions\"><span>Actions</span>"));
  lines.push(html("<div class=\"dropdown column-picker\">"));
  lines.push(html("<button type=\"button\" class=\"btn-icon btn-col-picker\" id=\"column-picker-btn\" title=\"Table options\" aria-label=\"Table options\" ",
    "popovertarget=\"column-picker-menu\">", ICON_COLUMNS, "</button>"));
  lines.push(html("<div class=\"dropdown-menu column-picker-menu\" id=\"column-picker-menu\" ", menuAttributes("column-picker-btn"), ">"));
  lines.push(html("<label class=\"provider-option\"><input type=\"checkbox\" id=\"", SHOW_DISABLED.box, "\" ",
    actionAttribute("change", ACTIONS.toggleDisabledVisibility), "> Show disabled channels</label>"));
  lines.push(html("<div class=\"dropdown-divider\"></div>"));

  for(const col of OPTIONAL_COLUMNS) {

    const checked = visibleCols.has(col.field) ? " checked" : "";

    lines.push(html("<label class=\"provider-option\"><input type=\"checkbox\" data-col-class=\"", escapeHtml(col.cssClass), "\" data-col-field=\"",
      escapeHtml(col.field), "\" ", actionAttribute("change", ACTIONS.toggleColumn), checked, "> ", escapeHtml(col.label), "</label>"));
  }

  lines.push(html("</div>"));
  lines.push(html("</div>"));
  lines.push(html("</th>"));

  lines.push(html("</tr>"));
  lines.push(html("</thead>"));
  lines.push(html("<tbody>"));

  // Sort the listing by the user's preferred field and direction before rendering rows. The canonical getChannelListing() order is preserved for other callers.
  const sortedListing = sortChannels(listing, { direction: sortDir, field: sortField, read: (entry) => entry });

  // Render every channel's display row through the shared row builder. The page carries no edit form: the server builds a channel's form when the user opens
  // Edit, so the page stays light and an opened form is current. Building the service map walks the catalog, so one map serves every row, and no row builds none.
  const serviceMeta = (sortedListing.length > 0) ? getServiceMeta() : undefined;

  for(const entry of sortedListing) {

    lines.push(generateChannelRowHtml(entry.key, entry, serviceMeta));
  }

  lines.push(html("</tbody>"));
  lines.push(html("</table>"));
  lines.push(html("</div>"));

  // Embed channel selector data for datalist population. The page uses this to offer known selector suggestions when the URL matches a multi-channel site
  // like Disney+ or USA Network.
  lines.push(generateDataBlock(CHANNEL_SELECTOR_DATA, buildChannelSelectorData()));

  // Browse Channels modal. The shell is server-rendered using wizard modal CSS classes. The content area (service picker, channel list) is rendered
  // client-side after fetching discovered channels from the services endpoint.
  lines.push(generateBrowseModal());

  // Service Setup wizard modal. Follows the same wizard pattern as the service profile builder.
  lines.push(generateSetupWizardModal());

  // Tag Management modal. A simple dialog for creating, deleting, and restoring organizational tags. Client-side handlers drive the CRUD operations via the
  // tag management API endpoints.
  lines.push(generateTagManagementModal());

  // The one channel editor. It stays empty until the server's form lands for the channel a user opens, and the form carries its own footer because Save submits it.
  lines.push(generateWizardModal({ buttons: [], closeAction: ACTIONS.closeChannelEditor, contentId: CHANNEL_EDITOR_IDS.content, id: CHANNEL_EDITOR_IDS.shell,
    size: "wide", title: "Edit Channel", titleId: CHANNEL_EDITOR_IDS.title }));

  // The menus every row shares, each rendered once here beside the others, outside every row, so a patch that rebuilds a row leaves an open one open: the Log in
  // and Channel health panels, the inline tag menu, whose boxes the page checks from the pressed cell's data-tags attribute, and the More menu, whose items act on
  // the channel it is open for: its copy pair, a rule, then the act the channel takes. A row's button names the menu from the press that opens it, so none names
  // one as served, and the menu takes that button's label as its name.
  lines.push(generateSourcePanelShell());

  lines.push(html("<div id=\"", CHANNEL_MENU_IDS.rowTags, "\" class=\"dropdown-menu inline-tag-menu\" ", menuAttributes(), ">", generateRowTagMenuContent(), "</div>"));

  lines.push(html("<div id=\"", CHANNEL_MENU_IDS.more, "\" class=\"dropdown-menu more-menu\" ", menuAttributes(), ">"));

  for(const [ protocol, label ] of [ [ "hls", "Copy HLS URL" ], [ "mpegts", "Copy MPEG-TS URL" ] ] as const) {

    lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon\" ", actionAttribute("click", ACTIONS.copyStreamUrl), " data-protocol=\"",
      escapeHtml(protocol), "\" ", menuHideAttributes(CHANNEL_MENU_IDS.more), ">", ICON_COPY, " ", escapeHtml(label), "</button>"));
  }

  lines.push(html("<div class=\"dropdown-divider\"></div>"));

  for(const { act, action, danger, enabled, icon, label } of CHANNEL_ACT_ITEMS) {

    lines.push(html("<button type=\"button\" class=\"dropdown-item dropdown-item-icon", danger ? " dropdown-item-danger" : "", "\"",
      serializeAttrs({ [CHANNEL_ACT_ATTRIBUTE]: act, [ACTION_ATTRIBUTES.click]: action, "data-enabled": enabled, hidden: true }), " ",
      menuHideAttributes(CHANNEL_MENU_IDS.more), ">", icon, " ", escapeHtml(label), "</button>"));
  }

  lines.push(html("</div>"));

  // The Tags header's menus, the filter's and the playlist address's, beside the row menus rather than in the sortable header that holds their buttons.
  lines.push(html("<div class=\"dropdown-menu\" id=\"", CHANNEL_MENU_IDS.tagFilter, "\" ", menuAttributes("tag-filter-btn"), ">", generateTagFilterContent(), "</div>"));
  lines.push(html("<div class=\"dropdown-menu playlist-hint-menu\" id=\"", CHANNEL_MENU_IDS.playlistHint, "\" ", menuAttributes("playlist-hint-btn"), "></div>"));

  return joinMarkup(lines, "\n");
}
