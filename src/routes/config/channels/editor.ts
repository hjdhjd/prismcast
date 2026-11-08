/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.ts: The server's render of the channel editor's form, whose Details and Sources tabs share one Save.
 *
 * The server composes every row and the page moves the row nodes, so the form's own serialization sees a move or a switch with no machinery of its own: a row carries its
 * place as a hidden order input and its switch as a box valued by the source's key, and a save reads the whole form. Every panel stays in the document, so what the user
 * types on one tab is there when the other saves.
 */
import type { DemotionReason, ServiceMeta, SourceRow } from "../../../config/services.ts";
import { HELD_NONE_MS, RECENT_FAILURE_MS } from "../../../config/demotion.ts";
import { NEW_CUSTOM_SOURCE, getAuthDomainForChannel, getChannelAvailability, getChannelServiceLabel, getChannelSource, getDefaultSourceRows, getDemotionReasons,
  getRecentFailurePhrase, getResolvedChannel, getServiceMeta, getServiceOrder, getSourceLabel, getSourceRows, getStreamLimitReading, getUnlistedSources, hasOwnOrder,
  hasPredefinedSuffix, listChannelSources, readTuneWalk } from "../../../config/services.ts";
import { channelHealthSentence, generateChannelFieldGroups, generateChannelSelectorField, generateProfileDropdown, generateTextField, readChannelRecord,
  resolveChannelRowInputs } from "./table.ts";
import { generateBadge, generateRowGrip, serviceDisplaySpan } from "../../components.ts";
import { getChannelCustomizations, getEffectiveHdhrEnabled, hasChannelOverrides, isPredefinedChannel, isRemovableSource } from "../../../config/userChannels.ts";
import { ACTIONS } from "../../clientActions.ts";
import type { ChannelCustomizations } from "../../../config/userChannels.ts";
import type { ChannelListingEntry } from "../../../types/index.ts";
import type { CustomizableField } from "../../../types/channels.ts";
import { ICON_EDIT } from "../../icons.ts";
import type { ProfileInfo } from "../../../config/profiles.ts";
import type { SourceLogin } from "./servicesPanel.ts";
import { describeSourceLogin } from "./servicesPanel.ts";
import { escapeHtml } from "../../../utils/index.ts";
import { formatTimeAgo } from "../../../utils/format.ts";

// The channel editor's tabs.
type EditorTab = "details" | "sources";

// A list of source names in the page's sentences, with no comma before the last.
const SOURCE_NAME_LIST = new Intl.ListFormat("en-GB", { type: "conjunction" });

// What a source's row calls each login state.
const SOURCE_CHIPS: Readonly<Record<SourceLogin["status"], { readonly label: string; readonly variant: "next-stream" | "restart" | "tag" }>> = {

  needsLogin: { label: "Needs login", variant: "restart" },
  notVerified: { label: "Not yet verified", variant: "tag" },
  untracked: { label: "Your URL", variant: "tag" },
  verified: { label: "Verified", variant: "next-stream" }
};

// The reasons a tune tries a source last that its row names with a chip of their own. A login the source needs has its chip already, the login chip's "Needs login".
type DemotionChipReason = Exclude<DemotionReason, "needsLogin">;

// What a source's row calls each reason a tune tries it last that has a chip of its own.
const DEMOTION_CHIPS: Readonly<Record<DemotionChipReason, { readonly label: string; readonly variant: "restart" }>> = {

  atLimit: { label: "At stream limit", variant: "restart" },
  failedRecently: { label: "Failed recently", variant: "restart" }
};

/**
 * Words what the Sources tab derives from its rows. The server renders them with the form and the page rewrites them as the rows change, so both read this one function.
 * The body is deliberately self-contained, literals and no module-scope helpers, because it is emitted to the browser via Function.prototype.toString() and may therefore
 * reference only its parameter.
 * @param options - What the words derive from.
 * @param options.following - Whether the channel follows the service list.
 * @param options.labels - The names of the sources a tune walks, in order.
 * @param options.rowCount - How many sources the tab lists.
 * @returns The words.
 */
export function sourcesViewWords({ following, labels, rowCount }: { readonly following: boolean; readonly labels: readonly string[]; readonly rowCount: number }): {
  mode: string; nextTune: string; summary: string; tab: string;
} {

  const words = {

    mode: following ? "This channel follows your service order." : "This channel has its own order.",
    tab: "Sources (" + String(rowCount) + ")"
  };

  if(labels.length > 0) {

    return { ...words, nextTune: labels.join(" \u2192 "), summary: labels.join(", then ") };
  }

  // With no row at all every source sits on a service the list leaves out, and the switches cannot be why nothing is left.
  const nextTune = (rowCount > 0) ? "Nothing. Every source is off, so this channel has no available sources and leaves your playlist." :
    "None of this channel's services is on your list, so it has no available sources.";

  return { ...words, nextTune, summary: "No available sources" };
}

/**
 * Emits the browser-runtime statement that installs sourcesViewWords as a const inside the configuration script's IIFE, as ownOrderLabel installs the count's words.
 * @returns The script fragment that installs it, indented to sit inside the IIFE.
 */
export function generateSourcesViewWordsDeclaration(): string {

  return "  const sourcesViewWords = " + sourcesViewWords.toString() + ";";
}

/**
 * Reads a customized field's reset value as the form embeds it. Array values (tags) are joined with ", " to match the comma-separated form representation, a primitive is
 * stringified, and an absent value is the empty string, which clears the field.
 * @param customizations - The channel's customization map.
 * @param field - The field.
 * @returns The value for the input's data-default attribute, or undefined when the field is not customized, which skips the modified treatment.
 */
function resetValueOf(customizations: ChannelCustomizations["customizations"] | undefined, field: CustomizableField): string | undefined {

  const entry = customizations?.get(field);

  if(!entry) {

    return undefined;
  }

  const value = entry.resetValue;

  if(Array.isArray(value)) {

    return value.join(", ");
  }

  return ((typeof value === "string") || (typeof value === "number") || (typeof value === "boolean")) ? String(value) : "";
}

/**
 * Words what a source's row says beneath its name about the source itself. A channel the user added has one source and the foot of the tab says so, which leaves its
 * row nothing to add. A source a tune tries last until the user logs in says so in place of the plain login sentence.
 * @param options - The row's options.
 * @param options.isOriginal - Whether the row is the original a custom source sits beside, which cannot change here.
 * @param options.login - The source's login.
 * @param options.reasons - Why a tune tries the source last, empty with no list saved.
 * @param options.source - The source.
 * @returns The sentence, empty when the row has none.
 */
function sourceDetail({ isOriginal, login, reasons, source }: { readonly isOriginal: boolean; readonly login: SourceLogin; readonly reasons: readonly DemotionReason[];
  readonly source: SourceRow; }): string {

  if(isOriginal) {

    return "This is the channel's predefined source, so its values cannot change here.";
  }

  switch(login.status) {

    case "needsLogin": {

      return reasons.includes("needsLogin") ? "Tried last until you log in from this channel's login icon." : "Log in from this channel's login icon.";
    }

    case "notVerified": {

      return "PrismCast cannot tell whether this website needs a login until a tune succeeds.";
    }

    case "untracked": {

      return source.custom ? "A URL you entered. It goes first by default and moves like any source." : "";
    }

    case "verified": {

      return "Verified " + formatTimeAgo(login.timestamp) + ".";
    }
  }
}

/**
 * Words why a tune tries a source last, for a reason its row names with a chip of its own.
 * @param reason - The reason.
 * @param sourceKey - The source's key, whose recent failure names the phrase and whose service's reading names how long a limit holds it back.
 * @returns The sentence, empty when the memory holds no failure for the source.
 */
function demotionDetail(reason: DemotionChipReason, sourceKey: string): string {

  switch(reason) {

    case "atLimit": {

      return (getStreamLimitReading(sourceKey) === "heldNone") ? "Tried last for " + String(HELD_NONE_MS / 60000) + " minutes after it showed its stream limit " +
        "while PrismCast held no stream on it." : "Tried last while PrismCast holds as many streams on it as it allows at once.";
    }

    case "failedRecently": {

      const phrase = getRecentFailurePhrase(sourceKey);

      return (phrase === null) ? "" : "Tried last for " + String(RECENT_FAILURE_MS / 60000) + " minutes because its last try failed: it " + phrase + ".";
    }
  }
}

/**
 * Renders the fields under a source's Settings: URL, Profile and Channel Selector, each keyed by the source, so a form holding every source's fields posts them apart.
 * Only a source with a catalog value to go back to marks a changed field and offers its reset, so a custom source and a source the user added show neither, and a source
 * reads its own entry alone, so one source's change never marks another's. The original beside a custom source shows its values and takes none, and a source the user
 * added offers its removal.
 * @param options - The fields' options.
 * @param options.canonicalKey - The channel's key.
 * @param options.isOriginal - Whether the source is the original a custom source sits beside.
 * @param options.isUserAdded - Whether the user added the source, so a save can remove it.
 * @param options.profiles - The profiles for the dropdown.
 * @param options.source - The source.
 * @returns The fields' HTML.
 */
function generateSourceSettings({ canonicalKey, isOriginal, isUserAdded, profiles, source }: { readonly canonicalKey: string; readonly isOriginal: boolean;
  readonly isUserAdded: boolean; readonly profiles: readonly ProfileInfo[]; readonly source: SourceRow; }): string {

  const channel = getResolvedChannel(source.key);
  const customizations = (isPredefinedChannel(source.key) && !source.custom) ? getChannelCustomizations(canonicalKey, source.key).customizations : undefined;
  const fieldOptions = (field: CustomizableField): { defaultValue: string | undefined; disabled: boolean; isCustomized: boolean } => ({

    defaultValue: resetValueOf(customizations, field),
    disabled: isOriginal,
    isCustomized: customizations?.has(field) === true
  });

  return [
    ...generateTextField("edit-url-" + source.key, "url:" + source.key, "Stream URL", channel?.url ?? "", {

      ...fieldOptions("url"),
      hint: "The URL of the streaming page to capture.",
      required: true,
      type: "url"
    }),
    ...generateProfileDropdown("edit-profile-" + source.key, channel?.profile ?? "", profiles, {

      defaultProfile: resetValueOf(customizations, "profile"),
      disabled: isOriginal,
      fieldName: "profile:" + source.key,
      isCustomized: customizations?.has("profile") === true,
      showHint: !isOriginal
    }),
    ...generateChannelSelectorField("edit-" + source.key, channel?.channelSelector ?? "", {

      ...fieldOptions("channelSelector"),
      fieldName: "channelSelector:" + source.key
    }),
    ...(isUserAdded ? ["<button type=\"button\" class=\"btn btn-secondary btn-sm source-remove\" data-click-action=\"" + ACTIONS.removeSourceRow +
      "\">Remove Source</button>"] : [])
  ].join("\n");
}

/**
 * Renders one source's row. The row carries what the page derives the tab from: its source's key, the place it takes with no order of its own, and its name. The hidden
 * order input and the box valued by the key are what a save reads, in the row's place in the document.
 * @param options - The row's options.
 * @param options.canonicalKey - The channel's key.
 * @param options.channelName - The channel's name, for the box's label.
 * @param options.defaultRank - The place the row takes with no order of its own.
 * @param options.hasList - Whether a service list is saved, the one case a tune walks past its head and so moves a source last.
 * @param options.profiles - The profiles for the dropdown.
 * @param options.rank - The row's place, counted from one.
 * @param options.serviceMeta - What the service list knows of each service.
 * @param options.source - The source.
 * @returns The row's HTML.
 */
function generateSourceRow({ canonicalKey, channelName, defaultRank, hasList, profiles, rank, serviceMeta, source }: { readonly canonicalKey: string;
  readonly channelName: string; readonly defaultRank: number; readonly hasList: boolean; readonly profiles: readonly ProfileInfo[]; readonly rank: number;
  readonly serviceMeta: ServiceMeta; readonly source: SourceRow;
}): string {

  const safeKey = escapeHtml(source.key);
  const safeLabel = escapeHtml(source.label);
  const isOriginal = hasPredefinedSuffix(source.key);
  const isUserAdded = isRemovableSource(canonicalKey, source);

  // A custom source reads as tracked by nothing, and the row of one not yet saved holds no entry for the read to find.
  const login: SourceLogin = source.custom ? { status: "untracked" } : describeSourceLogin(source.key);
  const chip = SOURCE_CHIPS[login.status];

  // Why a tune tries the source after every other source, as of this request, so the row's chips, its words and the page's recompute of Next Tune Tries agree with
  // the walk the server worded. A switched-off row carries its reasons too, so switching it on names it where the walk would try it.
  const reasons = (hasList && (source.key !== NEW_CUSTOM_SOURCE.key)) ? getDemotionReasons(source.key) : [];
  const chipReasons = reasons.filter((reason): reason is DemotionChipReason => (reason !== "needsLogin"));
  const details = [ sourceDetail({ isOriginal, login, reasons, source }), ...chipReasons.map((reason) => demotionDetail(reason, source.key)) ];
  const detail = details.filter((line) => (line !== "")).join(" ");
  const info = serviceMeta.get(source.tag);
  const settingsId = "edit-settings-" + safeKey;

  return [
    "<li class=\"source-row" + (source.off ? " source-row-off" : "") + "\" data-source-key=\"" + safeKey + "\" data-default-rank=\"" + String(defaultRank) +
      "\" data-label=\"" + safeLabel + "\"" + ((reasons.length > 0) ? " data-demoted" : "") + ">",
    "<input type=\"hidden\" name=\"order\" value=\"" + safeKey + "\">",

    // The removal a press of Remove Source enables, so the form's own serialization sees it. A row not yet saved has nothing to remove, and the page takes the row away.
    ...((isUserAdded && (source.key !== NEW_CUSTOM_SOURCE.key)) ? ["<input type=\"hidden\" name=\"remove\" value=\"" + safeKey + "\" disabled>"] : []),
    "<div class=\"source-row-main\">",
    generateRowGrip(source.label),
    "<span class=\"service-rank\">" + String(rank) + "</span>",
    "<input type=\"checkbox\" class=\"service-box\" name=\"on\" value=\"" + safeKey + "\" aria-label=\"Use " + safeLabel + " for " + escapeHtml(channelName) + "\"" +
      (source.off ? "" : " checked") + " data-change-action=\"" + ACTIONS.toggleSource + "\">",
    "<div class=\"source-row-text\"><div class=\"source-row-name\">",
    serviceDisplaySpan(source.label, info?.domain ?? getAuthDomainForChannel(source.key), info?.iconUrl, true),
    ...((chip.label === source.label) ? [] : [generateBadge(chip.label, { variant: chip.variant })]),
    ...chipReasons.map((reason) => generateBadge(DEMOTION_CHIPS[reason].label, { variant: DEMOTION_CHIPS[reason].variant })),
    "</div>" + ((detail === "") ? "" : "<div class=\"source-row-detail\">" + escapeHtml(detail) + "</div>") + "</div>",
    "<button type=\"button\" class=\"btn-icon btn-icon-edit source-settings-toggle\" title=\"Settings\" aria-label=\"Settings for " + safeLabel +
      "\" aria-expanded=\"false\" aria-controls=\"" + settingsId + "\" data-click-action=\"" + ACTIONS.toggleSourceSettings + "\">" + ICON_EDIT + "</button>",
    "</div>",
    "<div class=\"source-settings\" id=\"" + settingsId + "\">",
    generateSourceSettings({ canonicalKey, isOriginal, isUserAdded, profiles, source }),
    "</div>",
    "</li>"
  ].join("\n");
}

/**
 * Words the line at the foot of the Sources tab: why the channel holds the sources it does, when something the rows cannot show explains that.
 * @param key - The channel's key.
 * @param name - The channel's name.
 * @returns The sentence, empty when the rows say it all.
 */
function sourcesFootLine(key: string, name: string): string {

  const sources = listChannelSources(key);
  const unlisted = getUnlistedSources(key).map((source) => source.label);
  const [only] = unlisted;

  if((only !== undefined) && (sources.length === 1)) {

    return name + " is only on " + only + ". Check " + only + " on the Services tab to use it.";
  }

  if(!isPredefinedChannel(key) && (sources.length === 1)) {

    return "A channel you added. It has one source, its custom URL.";
  }

  return (only === undefined) ? "" : name + " is also on " + SOURCE_NAME_LIST.format(unlisted) + ". Check a service on the Services tab to use it here.";
}

/**
 * Generates the editor's content for a single channel - predefined, override, or user-defined - the form the channel editor shows when the user clicks Edit. The server
 * builds it on that request rather than with the page, so an opened form shows the channel, its tags and the profiles as they stand. Details holds what the channel is,
 * and Sources holds one row per source the list holds, each with its own binding.
 * @param key - The channel key.
 * @param profiles - List of available profiles with descriptions for the dropdown.
 * @param entry - Optional pre-resolved listing entry. When omitted, looked up from getChannelListing().
 * @returns The form's HTML, or an empty string for a key the listing lacks.
 */
export function generateChannelEditor(key: string, profiles: readonly ProfileInfo[], entry?: ChannelListingEntry): string {

  const inputs = resolveChannelRowInputs(key, entry);

  if(!inputs) {

    return "";
  }

  const { channel, effectiveTags, escapedKey, isOverride } = inputs;
  const name = channel.name ?? key;
  const safeName = escapeHtml(name);
  const rows = getSourceRows(key);
  const defaultRanks = new Map(getDefaultSourceRows(key).map((row, index) => [ row.key, index ]));
  const choice = getChannelSource(key);
  const listedKeys = new Set(rows.map((row) => row.key));
  const inDefaultPlace = rows.every((row, index) => (defaultRanks.get(row.key) === index) && !row.off);

  // A choice naming a source the rows do not hold, or one the rows cannot show because they read as the list does, stays an order of its own after the rows go back to
  // the list's order. Only Reset clears it, so the page's mode line has to know.
  const holdsHiddenChoice = hasOwnOrder(choice) && (inDefaultPlace ||
    [ ...(choice?.first ?? []), ...(choice?.off ?? []) ].some((sourceKey) => !listedKeys.has(sourceKey)));
  const { first, walk } = readTuneWalk(key);

  // The walk's names are the Sources cell's, so the summary and the Next Tune Tries line name each source as the table row does, and the record is read against
  // the head of the rank, as the row's is.
  const words = sourcesViewWords({ following: !hasOwnOrder(choice), labels: walk.map((sourceKey) => getSourceLabel(sourceKey) ?? getChannelServiceLabel(channel)),
    rowCount: rows.length });
  const availability = (walk.length > 0) ? "available" : getChannelAvailability(key);
  const healthSentence = channelHealthSentence({ availability, record: readChannelRecord(key, first) });
  const serviceMeta = getServiceMeta();
  const footLine = sourcesFootLine(key, name);
  const hasList = getServiceOrder().length > 0;

  // A channel holds one custom source, read from every source it lists rather than the rows, so a custom source on a service the list leaves out holds the place and the
  // foot line names it. A channel the user added has no original for one to sit beside.
  const canAddCustom = isPredefinedChannel(key) && !listChannelSources(key).some((source) => source.custom);

  // Identity is the canonical's, and the customization concept applies only to a channel with a catalog baseline: a predefined-only channel has no change to mark and a
  // channel the user added has no baseline to compare against. Storage provenance, not value comparison, drives the treatment, which produces no false positives when
  // another source leads the channel.
  const customizations = isOverride ? getChannelCustomizations(key).customizations : undefined;
  const customizedFields = customizations ? new Set(customizations.keys()) : undefined;
  const identityFields = generateChannelFieldGroups("edit-" + key, {

    channelNumberValue: channel.channelNumber ? String(channel.channelNumber) : "",
    customizedFields,
    defaults: isOverride ? {

      channelNumber: resetValueOf(customizations, "channelNumber"),
      forceCapture: resetValueOf(customizations, "forceCapture"),
      guideTitle: resetValueOf(customizations, "guideTitle"),
      hdhrEnabled: resetValueOf(customizations, "hdhrEnabled"),
      logoUrl: resetValueOf(customizations, "logoUrl"),
      stationId: resetValueOf(customizations, "stationId"),
      tags: resetValueOf(customizations, "tags")
    } : undefined,
    forceCapture: channel.forceCapture === true,
    guideTitleValue: channel.guideTitle ?? "",
    hdhrEnabled: getEffectiveHdhrEnabled(channel),
    logoUrlValue: channel.logoUrl ?? "",
    stationIdValue: channel.stationId ?? "",
    tagsValue: effectiveTags.join(", ")
  });
  const tab = (panel: EditorTab, label: string, selected: boolean): string => "<button type=\"button\" role=\"tab\" class=\"channel-editor-tab\" id=\"edit-tab-" + panel +
    "\" aria-selected=\"" + String(selected) + "\" aria-controls=\"edit-panel-" + panel + "\" data-editor-tab=\"" + panel + "\" data-click-action=\"" +
    ACTIONS.switchEditorTab + "\" data-keydown-action=\"" + ACTIONS.moveEditorTab + "\">" + label + "</button>";

  return [
    "<div class=\"channel-form\">",

    // The form carries what the shell around it shows and asks, and what the page reads as it derives the Sources tab from its rows.
    "<form id=\"edit-channel-form-" + escapedKey + "\" class=\"channel-editor-form\" novalidate data-submit-action=\"" + ACTIONS.submitChannelFormEdit +
      "\" data-submit-prevent-default data-channel-name=\"" + safeName + "\" data-editor-title=\"Edit " + safeName + "\" data-editor-tab=\"details\" data-has-list=\"" +
      String(hasList) + "\" data-holds-hidden-choice=\"" + String(holdsHiddenChoice) + "\">",
    "<input type=\"hidden\" name=\"action\" value=\"edit\">",
    "<input type=\"hidden\" name=\"key\" value=\"" + escapedKey + "\">",
    "<input type=\"hidden\" name=\"reset\" value=\"\">",
    "<p class=\"channel-editor-status\"><span class=\"channel-editor-key\">Key: " + escapedKey + "</span> <span>" + escapeHtml(healthSentence) + "</span></p>",
    "<div role=\"tablist\" class=\"channel-editor-tabs\" aria-label=\"Channel editor\">",
    tab("details", "Details", true),
    tab("sources", words.tab, false),
    "</div>",

    "<div role=\"tabpanel\" class=\"channel-editor-panel channel-editor-panel-details\" id=\"edit-panel-details\" aria-labelledby=\"edit-tab-details\">",
    "<button type=\"button\" class=\"sources-summary\" data-editor-tab=\"sources\" data-click-action=\"" + ACTIONS.switchEditorTab + "\">" +
      "<span class=\"sources-summary-text\"><span class=\"sources-summary-title\">Sources</span><span class=\"sources-summary-walk\">" + escapeHtml(words.summary) +
      "</span></span><span class=\"sources-summary-action\">Manage Sources</span></button>",
    ...generateTextField("edit-name-" + key, "name", "Display Name", name, {

      defaultValue: resetValueOf(customizations, "name"),
      hint: "Friendly name shown in the playlist and UI.",
      isCustomized: customizedFields?.has("name"),
      required: true
    }),
    ...identityFields.channelNumber,
    ...identityFields.guide,
    ...identityFields.lineup,
    "</div>",

    "<div role=\"tabpanel\" class=\"channel-editor-panel channel-editor-panel-sources\" id=\"edit-panel-sources\" aria-labelledby=\"edit-tab-sources\">",
    "<p class=\"source-mode\">" + escapeHtml(words.mode) + "</p>",
    "<ol class=\"source-rows\">",
    ...rows.map((source, index) => generateSourceRow({ canonicalKey: key, channelName: name, defaultRank: defaultRanks.get(source.key) ?? index, hasList, profiles,
      rank: index + 1, serviceMeta, source })),
    "</ol>",
    "<div class=\"source-rows-status service-list-status\" role=\"status\"></div>",
    ...(canAddCustom ? [
      "<button type=\"button\" class=\"btn btn-secondary btn-sm source-add-custom\" data-click-action=\"" + ACTIONS.addCustomSource + "\">Add Custom Source</button>",

      // The server composes the row a press adds, so the page holds no row markup of its own, and a template's content stays out of the form's serialization until
      // placed.
      "<template class=\"source-custom-template\">",
      generateSourceRow({ canonicalKey: key, channelName: name, defaultRank: -1, hasList, profiles, rank: 1, serviceMeta, source: { ...NEW_CUSTOM_SOURCE, off: false } }),
      "</template>"
    ] : []),
    "<div class=\"source-next-tune\"><span class=\"source-next-tune-title\">Next Tune Tries</span> <span class=\"source-next-tune-walk\">" + escapeHtml(words.nextTune) +
      "</span></div>",
    ...((footLine === "") ? [] : ["<p class=\"source-foot-line\">" + escapeHtml(footLine) + "</p>"]),
    "</div>",

    "<div class=\"form-buttons\">",
    "<button type=\"button\" class=\"btn btn-secondary channel-editor-sources-only\" data-click-action=\"" + ACTIONS.resetSourceRows + "\"" +
      (hasOwnOrder(choice) ? "" : " disabled") + ">Reset to Service Order</button>",
    ...(hasChannelOverrides(key) ? ["<button type=\"button\" class=\"btn btn-secondary btn-revert channel-editor-details-only\" data-click-action=\"" +
      ACTIONS.revertChannel + "\" data-channel-key=\"" + escapedKey + "\">Revert to Defaults</button>"] : []),
    "<span class=\"form-buttons-end\">",
    "<button type=\"button\" class=\"btn btn-secondary\" data-click-action=\"" + ACTIONS.hideEditForm + "\" data-channel-key=\"" + escapedKey + "\">Cancel</button>",
    "<button type=\"submit\" class=\"btn btn-primary\">Save Changes</button>",
    "</span>",
    "</div>",
    "</form>",
    "</div>"
  ].join("\n");
}
