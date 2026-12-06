/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.ts: The server's render of the channel editor's form, whose Details and Sources tabs share one Save.
 *
 * The server composes every row and the page moves the row nodes, so the form's own serialization sees a move or a switch with no machinery of its own: a row carries its
 * place as a hidden order input and its switch as a box valued by the source's key, and a save reads the whole form. Every panel stays in the document, so what the user
 * types on one tab is there when the other saves.
 */

import { ACTIONS, PREVENT_DEFAULT_ATTRIBUTES, actionAttribute } from "../../kit/clientActions.shared.ts";
import type { ChannelListingEntry, Nullable } from "../../../types/index.ts";
import type { DemotionReason, RankInputs, RankKey, ServiceMeta, SourceRow } from "../../../config/services/services.ts";
import { EDITOR_TABS, SOURCES_VIEW_MARKS, generateSourceLines, rankingDetail, sourcesViewWords } from "./editor.shared.ts";
import type { EditorTab, SourceLine } from "./editor.shared.ts";
import { HELD_NONE_MS, RECENT_FAILURE_MS } from "../../../config/services/demotion.ts";
import { NEW_CUSTOM_SOURCE, compareRankedSources, getChannelAvailability, getChannelServiceLabel, getChannelSource, getDefaultSourceRows,
  getDemotionReasons, getRecentFailurePhrase, getResolvedChannel, getServiceMeta, getServiceOrder, getSourceLabel, getSourceRows, getStreamLimitReading,
  getUnlistedSources, hasOwnOrder, hasPredefinedSuffix, isAutomaticRanking, isServiceAnchored, isSourceAnchored, listChannelSources, readRankedInputs, readTuneWalk,
  resolveSourceIcon } from "../../../config/services/services.ts";
import type { TabBarDescription, TabMarkup } from "../../kit/pageWrapper.ts";
import { channelHealthSentence, formField, generateChannelFieldGroups, generateChannelSelectorField, generateProfileDropdown, generateTextField,
  readChannelRecord, resolveChannelRowInputs } from "./table.ts";
import { escapeHtml, html, joinMarkup } from "../../../utils/index.ts";
import { formatResolution, formatResolutionLabel, formatTimeAgo } from "../../../utils/format.ts";
import { generateAnchorToggle, generateRowGrip, generateSelect, serviceDisplaySpan } from "../../kit/components.ts";
import { generateTabBar, generateTabPanel } from "../../kit/pageWrapper.ts";
import { getEffectiveHdhrEnabled, hasChannelOverrides } from "../../../config/channels/userChannels.ts";
import { isPredefinedChannel, isRemovableSource } from "../../../config/channels/predefinedChannels.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { ChannelCustomizations } from "../../../config/channels/channelCustomizations.ts";
import type { CustomizableField } from "../../../types/channels.ts";
import { ICON_EDIT } from "../../kit/icons.ts";
import type { Markup } from "../../../utils/index.ts";
import type { ProfileInfo } from "../../../config/profiles/profiles.ts";
import type { SourceBand } from "../../../config/services/health/health.shared.ts";
import type { SourceDelivery } from "../../../config/services/health/healthRecords.ts";
import type { SourceLogin } from "./servicesPanel.ts";
import type { StatusChip } from "../../kit/components.shared.ts";
import { describeSourceLogin } from "./servicesPanel.ts";
import { editFormId } from "./table.shared.ts";
import { formatMegabits } from "../../../utils/rules/rates.shared.ts";
import { generateStatusChip } from "../../kit/components.shared.ts";
import { getChannelCustomizations } from "../../../config/channels/channelCustomizations.ts";
import { joinTagField } from "../../../config/channels/userChannels.shared.ts";
import { readSourceBand } from "../../../config/services/health/sourceHealth.ts";
import { sourceFieldName } from "./endpoints/crud.shared.ts";

// A list of source names in the page's sentences, with no comma before the last.
const SOURCE_NAME_LIST = new Intl.ListFormat("en-GB", { type: "conjunction" });

/* A source's row names its login state, each reason a tune tries it last and its band below healthy with status chips, each colored by what it says: a verified
 * login in the success colors, a login the source needs, a reason it is tried last and a shaky band in the warning colors, a failing band in the error colors,
 * and a state that says nothing good or bad, a source not yet verified or a URL the user typed, on the neutral fill.
 */

// What a source's row calls each login state.
const SOURCE_CHIPS: Readonly<Record<SourceLogin["status"], StatusChip>> = {

  needsLogin: { kind: "warning", label: "Needs login" },
  notVerified: { label: "Not yet verified" },
  untracked: { label: "Your URL" },
  verified: { kind: "success", label: "Verified" }
};

// The reasons a tune tries a source last that its row names with a chip of their own. A login the source needs has its chip already, the login chip's "Needs login".
type DemotionChipReason = Exclude<DemotionReason, "needsLogin">;

// What a source's row calls each reason a tune tries it last that has a chip of its own.
const DEMOTION_CHIPS: Readonly<Record<DemotionChipReason, StatusChip>> = {

  atLimit: { kind: "warning", label: "At stream limit" },
  failedRecently: { kind: "warning", label: "Failed recently" }
};

// A band below healthy, which a source's row names with a chip under automatic ranking.
type LowerBand = Exclude<SourceBand, "healthy">;

// What a source's row calls each band below healthy.
const BAND_CHIPS: Readonly<Record<LowerBand, StatusChip>> = { failing: { kind: "error", label: "Failing" }, shaky: { kind: "warning", label: "Shaky" } };

// An hour, the unit a failing source's detail counts the rest of its window in.
const HOUR_MS = 60 * 60 * 1000;

// A quality key, at which a move line names what each source delivers.
type QualityKey = Extract<RankKey, "bitrate" | "frameRate" | "resolution">;

/* The words of each quality key's move line: how the source above's value reads and how the line names it, how the source below's value follows its name, and the
 * ending for a source below that has not measured or does not report it. Each value is read from a delivery as the ranking compared it.
 */
const QUALITY_MOVES: Readonly<Record<QualityKey, { readonly ours: (value: string) => string; readonly read: (delivery: SourceDelivery) => Nullable<string>;
  readonly theirs: string; readonly unknown: string; }>> = {

  bitrate: { ours: (rate): string => "it streams at " + rate, read: ({ bandwidth }): Nullable<string> => ((bandwidth === null) ? null : formatMegabits(bandwidth)),
    theirs: " streams at ", unknown: " does not report its bitrate" },
  frameRate: { ours: (rate): string => "it delivers " + rate + " frames a second",
    read: ({ frameRate }): Nullable<string> => ((frameRate === null) ? null : String(frameRate)), theirs: " delivers ",
    unknown: "'s frame rate has not been measured yet" },
  resolution: { ours: (size): string => "it delivers " + size,
    read: ({ size }): Nullable<string> => (size ? formatResolutionLabel(formatResolution(size.width, size.height)) : null), theirs: " delivers ",
    unknown: "'s picture size has not been measured yet" }
};

/**
 * What automatic ranking says of one of a channel's rows.
 */
interface RowRanking {

  // The row's band, which its chip names below healthy, healthy for a channel the ranking does not order.
  readonly band: SourceBand;

  // The failures that set the row's band, which its words count below healthy.
  readonly failures: number;

  // The whole hours left of a failing band's hold on the row, rounded up, which its words name while no anchor holds it.
  readonly hours: number;

  // The sentence naming the nearest row the ranking placed this one above, empty where it names none or the ranking does not order the channel.
  readonly move: string;

  // The row's place in the ranked order with the user's order left out, so sources tying on every other key share one.
  readonly tier: number;
}

/**
 * A row's anchor as its toggle shows it with a list saved.
 */
interface RowAnchor {

  // Whether the walk holds the row's source in the place its order gives it, the channel's own anchor or its service's.
  readonly anchored: boolean;

  // Whether the row's service is anchored on the Services tab, the state the toggle reads as following.
  readonly service: boolean;
}

/**
 * Reads a customized field's reset value as the form embeds it. Array values (tags) are joined by the tags field's one join, the form's comma-separated
 * representation, a primitive is stringified, and an absent value is the empty string, which clears the field.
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

    return joinTagField(value);
  }

  return ((typeof value === "string") || (typeof value === "number") || (typeof value === "boolean")) ? String(value) : "";
}

/**
 * Words what a source's row says beneath its name about the source itself, a fact of the source that carries no mark. A channel the user added has one source and
 * the foot of the tab says so, which leaves its row nothing to add. A source a tune tries last until the user logs in says so in place of the plain login sentence,
 * a line marked down, since it says why a tune tries the source last.
 * @param options - The row's options.
 * @param options.isOriginal - Whether the row is the original a custom source sits beside, which cannot change here.
 * @param options.login - The source's login.
 * @param options.reasons - Why a tune tries the source last, empty with no list saved.
 * @param options.source - The source.
 * @returns The line, none when the row has nothing to say of the source.
 */
function sourceDetail({ isOriginal, login, reasons, source }: { readonly isOriginal: boolean; readonly login: SourceLogin; readonly reasons: readonly DemotionReason[];
  readonly source: SourceRow; }): SourceLine[] {

  if(isOriginal) {

    return [{ mark: null, text: "This is the channel's predefined source, so its values cannot change here." }];
  }

  switch(login.status) {

    case "needsLogin": {

      return [reasons.includes("needsLogin") ? { mark: "down", text: "Tried last until you log in from this channel's login icon." } :
        { mark: null, text: "Log in from this channel's login icon." }];
    }

    case "notVerified": {

      return [{ mark: null, text: "PrismCast cannot tell whether this website needs a login until a tune succeeds." }];
    }

    case "untracked": {

      return source.custom ? [{ mark: null, text: "A URL you entered. It goes first by default and moves like any source." }] : [];
    }

    case "verified": {

      return [{ mark: null, text: "Verified " + formatTimeAgo(login.timestamp) + "." }];
    }
  }
}

/**
 * Words why a tune tries a source last, for a reason its row names with a chip of its own, a line marked down.
 * @param reason - The reason.
 * @param sourceKey - The source's key, whose recent failure names the phrase and whose service's reading names how long a limit holds it back.
 * @returns The line, none when the memory holds no failure for the source.
 */
function demotionDetail(reason: DemotionChipReason, sourceKey: string): SourceLine[] {

  switch(reason) {

    case "atLimit": {

      return [{ mark: "down", text: (getStreamLimitReading(sourceKey) === "heldNone") ? "Tried last for " + String(HELD_NONE_MS / 60000) + " minutes after it " +
        "showed its stream limit while PrismCast held no stream on it." : "Tried last while PrismCast holds as many streams on it as it allows at once." }];
    }

    case "failedRecently": {

      const phrase = getRecentFailurePhrase(sourceKey);

      return (phrase === null) ? [] : [{ mark: "down", text: "Tried last for " + String(RECENT_FAILURE_MS / 60000) + " minutes because its last try failed: it " +
        phrase + "." }];
    }
  }
}

/**
 * Words why automatic ranking placed a source above one the user's order put above it, from the key that decided between them. A source that has never established
 * wins at the relay key, the first quality key, so the relay key's line for it says it gets one try, and its line for an established source names a relay above a
 * capture. At a later quality key each source has established, and the source above holds a value there, because a known value ranks above an unknown one.
 * @param options - The line's options.
 * @param options.above - The inputs of the source the ranking placed higher.
 * @param options.below - The inputs of the source below it that the user's order put above it.
 * @param options.key - The key that decided between them.
 * @param options.label - The name of the source below.
 * @returns The sentence, empty for the user's order, which moves no source.
 */
function moveLine({ above, below, key, label }: { readonly above: RankInputs; readonly below: RankInputs; readonly key: RankKey; readonly label: string }): string {

  const head = "Ranked above " + label;

  switch(key) {

    case "band": {

      return head + ((below.band === "failing") ? ", which failed its last tries." : ", which has failed some of its recent tries.");
    }

    case "bitrate":
    case "frameRate":
    case "resolution": {

      const words = QUALITY_MOVES[key];
      const ours = above.delivery ? words.read(above.delivery) : null;
      const theirs = below.delivery ? words.read(below.delivery) : null;

      return head + ": " + words.ours(ours ?? "") + ", and " + label + ((theirs === null) ? words.unknown : words.theirs + theirs) + ".";
    }

    case "oneStream": {

      return head + ", which plays one stream at a time.";
    }

    case "order": {

      return "";
    }

    case "relay": {

      return head + (above.delivery ? ": it streams as native HLS, and " + label + " is captured." : ": its picture has not been measured yet and it gets one try.");
    }

    case "website": {

      return head + ": it is the channel's own website, which has no stream limit.";
    }
  }
}

/**
 * Reads what automatic ranking says of each of a channel's rows. Each source's inputs are read once, as readTuneWalk reads them, a switched-off row's and an anchored
 * row's among them, and every row takes its tier, its place in the ranked order with the user's order left out, so the page can order the rows no anchor holds by
 * tier and then by their own order as a drag or a switch moves them, which is the order the ranking reads, and place them around the anchored rows as the walk
 * does. For a channel the ranking orders, a row below healthy names its band, its chip and note taking a band reading of their own beside the inputs, and a
 * switched-on row the ranking placed above one the user's order put above it names the nearest such row below it and the key that decided. A move is read over
 * the placed order before the demotion, the ranking's own placement, among the rows no anchor holds, because an anchored row keeps its place, and a row a tune
 * tries last says why in its own chips. A row's words of its band and its anchor are rankingDetail's, from the band, failures and hours read here and the anchor
 * its toggle shows, so an anchored row says so whether or not the ranking orders the channel.
 * @param options - The read's options.
 * @param options.anchors - Each row's anchor, keyed by its source's key.
 * @param options.ranked - Whether automatic ranking orders the channel's sources.
 * @param options.rows - The channel's rows, in the user's order.
 * @returns Each row's reading, keyed by its source's key.
 */
function readRowRankings({ anchors, ranked, rows }: { readonly anchors: ReadonlyMap<string, RowAnchor>; readonly ranked: boolean; readonly rows: readonly SourceRow[] }):
ReadonlyMap<string, RowRanking> {

  const labels = new Map(rows.map((row) => [ row.key, row.label ]));
  const held = new Set(rows.filter((row) => row.off || anchors.get(row.key)?.anchored).map((row) => row.key));
  const ordered = readRankedInputs(rows.map((row, index) => ({ index, listTag: row.listTag, sourceKey: row.key })));

  // The rows a move can name, in the order the walk places them: the switched-on rows no anchor holds, which fill the walk's free places in the ranked order.
  const walked = ordered.filter(({ sourceKey }) => !held.has(sourceKey));
  const moves = new Map<string, string>();
  const rankings = new Map<string, RowRanking>();
  let tier = 0;

  if(ranked) {

    for(const [ place, above ] of walked.entries()) {

      const below = walked.slice(place + 1).find(({ index }) => (index < above.index));

      if(below) {

        moves.set(above.sourceKey, moveLine({ above, below, key: compareRankedSources(above, below).key, label: labels.get(below.sourceKey) ?? "" }));
      }
    }
  }

  for(const [ place, inputs ] of ordered.entries()) {

    const previous = ordered[place - 1];

    // The sort reads the user's order last, so rows tying on every other key stand together, and a row any other key separates from the one before it opens the
    // next tier.
    if(previous && (compareRankedSources(previous, inputs).key !== "order")) {

      tier++;
    }

    // A ranked row's chip and note read one band reading, so the note states the failures that set the chip: its chip that reading's band, healthy without
    // one, and its note the failures and hours of the reading.
    const reading = (ranked && inputs.read) ? readSourceBand(inputs.sourceKey, inputs.read) : null;

    rankings.set(inputs.sourceKey, { band: reading?.band ?? "healthy", failures: reading?.failures ?? 0, hours: Math.ceil((reading?.heldMs ?? 0) / HOUR_MS),
      move: moves.get(inputs.sourceKey) ?? "", tier });
  }

  return rankings;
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
  readonly isUserAdded: boolean; readonly profiles: readonly ProfileInfo[]; readonly source: SourceRow; }): Markup {

  const channel = getResolvedChannel(source.key);
  const customizations = (isPredefinedChannel(source.key) && !source.custom) ? getChannelCustomizations(canonicalKey, source.key).customizations : undefined;
  const fieldOptions = (field: CustomizableField): { defaultValue: string | undefined; disabled: boolean; isCustomized: boolean } => ({

    defaultValue: resetValueOf(customizations, field),
    disabled: isOriginal,
    isCustomized: customizations?.has(field) === true
  });

  // The fields stand in the channel forms' grid: the address across its width, then the profile beside the channel selector.
  return joinMarkup([
    html("<div class=\"form-grid\">"),
    ...formField(generateTextField("edit-url-" + source.key, sourceFieldName({ field: "url", sourceKey: source.key }), "Stream URL", channel?.url ?? "", {

      ...fieldOptions("url"),
      hint: html("The URL of the streaming page to capture."),
      required: true,
      type: "url"
    }), true),
    ...formField(generateProfileDropdown("edit-profile-" + source.key, channel?.profile ?? "", profiles, {

      defaultProfile: resetValueOf(customizations, "profile"),
      disabled: isOriginal,
      fieldName: sourceFieldName({ field: "profile", sourceKey: source.key }),
      isCustomized: customizations?.has("profile") === true,
      showHint: !isOriginal
    })),
    ...formField(generateChannelSelectorField("edit-" + source.key, channel?.channelSelector ?? "", {

      ...fieldOptions("channelSelector"),
      fieldName: sourceFieldName({ field: "channelSelector", sourceKey: source.key })
    })),
    html("</div>"),
    ...(isUserAdded ? [html("<button type=\"button\" class=\"btn btn-quiet source-remove\" ", actionAttribute("click", ACTIONS.removeSourceRow),
      ">Remove Source</button>")] : [])
  ], "\n");
}

/**
 * Renders one source's row. The row carries what the page derives the tab from: its source's key, the place it takes with no order of its own, its name, and with a
 * list saved its tier under automatic ranking and its anchor toggle, which carries its service's anchor as the state the toggle reads as following. The hidden order
 * input and the boxes valued by the key are what a save reads, in the row's place in the document.
 * @param options - The row's options.
 * @param options.anchor - The row's anchor, absent with no list saved, when automatic ranking has no walk to place it in and the row offers no toggle.
 * @param options.canonicalKey - The channel's key.
 * @param options.channelName - The channel's name, for the box's label.
 * @param options.defaultRank - The place the row takes with no order of its own.
 * @param options.hasList - Whether a service list is saved, the one case a tune walks past its head and so moves a source last.
 * @param options.profiles - The profiles for the dropdown.
 * @param options.rank - The row's place, counted from one.
 * @param options.ranking - What automatic ranking says of the row, absent with no list saved.
 * @param options.serviceMeta - What the service list knows of each service.
 * @param options.source - The source.
 * @returns The row's HTML.
 */
function generateSourceRow({ anchor, canonicalKey, channelName, defaultRank, hasList, profiles, rank, ranking, serviceMeta, source }: { readonly anchor?: RowAnchor;
  readonly canonicalKey: string; readonly channelName: string; readonly defaultRank: number; readonly hasList: boolean; readonly profiles: readonly ProfileInfo[];
  readonly rank: number; readonly ranking?: RowRanking; readonly serviceMeta: ServiceMeta; readonly source: SourceRow;
}): Markup {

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
  const own = [ ...sourceDetail({ isOriginal, login, reasons, source }), ...chipReasons.flatMap((reason) => demotionDetail(reason, source.key)) ];

  // A move names the source the ranking placed this one above, so its line carries the up mark.
  const move: SourceLine[] = (ranking && (ranking.move !== "")) ? [{ mark: "up", text: ranking.move }] : [];

  // The row's lines of its band and its anchor stand in an element of their own, the band's failures and hours on it, so the page words them again through
  // rankingDetail as the toggle moves. The element stands even while it holds no line, because a press can give it lines.
  const words = (ranking && anchor) ? html("<div class=\"source-row-ranking\" data-band=\"", escapeHtml(ranking.band), "\" data-failures=\"", ranking.failures,
    "\" data-hours=\"", ranking.hours, "\">", generateSourceLines(rankingDetail({ anchored: anchor.anchored, band: ranking.band,
      failures: ranking.failures, hours: ranking.hours, service: anchor.service })), "</div>") : "";
  const details = html(generateSourceLines(own), words, generateSourceLines(move));
  const icon = resolveSourceIcon(source.key, serviceMeta.get(source.tag));
  const settingsId = html("edit-settings-", safeKey);

  return joinMarkup([
    html("<li class=\"source-row", source.off ? html(" ", SOURCES_VIEW_MARKS.rowOff) : "", "\" data-source-key=\"", safeKey, "\" data-default-rank=\"", defaultRank,
      "\" data-label=\"", safeLabel, "\"", ranking ? html(" data-ranked-tier=\"", ranking.tier, "\"") : "", (reasons.length > 0) ? " data-demoted" : "", ">"),
    html("<input type=\"hidden\" name=\"order\" value=\"", safeKey, "\">"),

    // The removal a press of Remove Source enables, so the form's own serialization sees it. A row not yet saved has nothing to remove, and the page takes the row away.
    ...((isUserAdded && (source.key !== NEW_CUSTOM_SOURCE.key)) ? [html("<input type=\"hidden\" name=\"remove\" value=\"", safeKey, "\" disabled>")] : []),
    html("<div class=\"source-row-main\">"),
    generateRowGrip({ name: source.label }),
    html("<span class=\"service-rank\">", rank, "</span>"),
    html("<input type=\"checkbox\" class=\"service-box\" name=\"on\" value=\"", safeKey, "\" aria-label=\"Use ", safeLabel, " for ", escapeHtml(channelName), "\"",
      source.off ? "" : " checked", " ", actionAttribute("change", ACTIONS.toggleSource), ">"),
    html("<div class=\"source-row-text\"><div class=\"source-row-name\">"),
    serviceDisplaySpan(source.label, icon.domain, icon.iconUrl, true),
    ...((chip.label === source.label) ? [] : [generateStatusChip(chip)]),
    ...chipReasons.map((reason) => generateStatusChip(DEMOTION_CHIPS[reason])),
    ...((ranking && (ranking.band !== "healthy")) ? [generateStatusChip(BAND_CHIPS[ranking.band])] : []),
    html("</div>", (details === "") ? "" : html("<div class=\"source-row-detail\">", details, "</div>"), "</div>"),
    ...(anchor ? [generateAnchorToggle({ action: ACTIONS.toggleSource, anchored: anchor.anchored,
      attributes: { "data-service-anchored": String(anchor.service), name: "anchor", value: source.key }, name: source.label })] : []),
    html("<button type=\"button\" class=\"btn-icon btn-icon-edit source-settings-toggle\" title=\"Settings\" aria-label=\"Settings for ", safeLabel,
      "\" aria-expanded=\"false\" aria-controls=\"", settingsId, "\" ", actionAttribute("click", ACTIONS.toggleSourceSettings), ">", ICON_EDIT, "</button>"),
    html("</div>"),
    html("<div class=\"source-settings\" id=\"", settingsId, "\">"),
    generateSourceSettings({ canonicalKey, isOriginal, isUserAdded, profiles, source }),
    html("</div>"),
    html("</li>")
  ], "\n");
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
export function generateChannelEditor(key: string, profiles: readonly ProfileInfo[], entry?: ChannelListingEntry): Markup {

  const inputs = resolveChannelRowInputs(key, entry);

  if(!inputs) {

    return html();
  }

  const { channel, effectiveTags, escapedKey, isOverride } = inputs;
  const name = channel.name ?? key;
  const safeName = escapeHtml(name);
  const rows = getSourceRows(key);
  const defaultRanks = new Map(getDefaultSourceRows(key).map((row, index) => [ row.key, index ]));
  const choice = getChannelSource(key);
  const listedKeys = new Set(rows.map((row) => row.key));
  const inDefaultPlace = rows.every((row, index) => (defaultRanks.get(row.key) === index) && !row.off);

  /* A choice the rows cannot show stays an order of its own after the rows go back to the list's place, and only Reset clears it, so the page's mode line has to know:
   * an order or a switch while the rows read as the list does, a name of a source the rows do not hold, and an anchor of such a source that differs from its
   * service's. An anchor of a row is one the row's toggle shows, so the page reads it from the toggle.
   */
  const order = { first: choice?.first, off: choice?.off };
  const isHidden = (sourceKey: string): boolean => !listedKeys.has(sourceKey);
  const holdsHiddenChoice = (hasOwnOrder(order) && (inDefaultPlace || [ ...(order.first ?? []), ...(order.off ?? []) ].some(isHidden))) ||
    hasOwnOrder({ anchors: Object.fromEntries(Object.entries(choice?.anchors ?? {}).filter(([sourceKey]) => isHidden(sourceKey))) });
  const { ranked, walk } = readTuneWalk(key);
  const hasList = getServiceOrder().length > 0;

  // A channel holds one custom source, read from every source it lists rather than the rows, so a custom source on a service the list leaves out holds the place and the
  // foot line names it. A channel the user added has no original for one to sit beside.
  const canAddCustom = isPredefinedChannel(key) && !listChannelSources(key).some((source) => source.custom);

  // Each row's anchor with a list saved, the one case a walk holds more than its head for an anchor to place.
  const anchors = new Map<string, RowAnchor>(hasList ? rows.map((row) => [ row.key, { anchored: isSourceAnchored(key, row.key),
    service: isServiceAnchored(row.listTag) } ]) : []);

  /* The walk says whether automatic ranking orders the channel's sources, which takes a saved list and more than one source to order, so the mode line, the band
   * chips and the move lines read ranked where the walk does. The select that sets the channel's own choice needs a saved list too, and with one saved every row
   * carries its tier, so the page orders Next Tune Tries by the ranking whichever way the select turns. The row Add Custom Source places takes the tier of a source
   * that has never established, read beside the rows as one switched off, which names no move, so the page names a custom source just added where the walk would
   * try it once saved.
   */
  const rankings = hasList ? readRowRankings({ anchors, ranked, rows: canAddCustom ? [ ...rows, { ...NEW_CUSTOM_SOURCE, off: true } ] : rows }) :
    new Map<string, RowRanking>();

  // The walk's names are the Sources cell's, so the summary and the Next Tune Tries line name each source as the table row does, and the record is the source the
  // channel last tuned, as the row's is.
  const words = sourcesViewWords({ following: !hasOwnOrder(choice), labels: walk.map((sourceKey) => getSourceLabel(sourceKey) ?? getChannelServiceLabel(channel)),
    ranked, rowCount: rows.length });
  const availability = (walk.length > 0) ? "available" : getChannelAvailability(key);
  const healthSentence = channelHealthSentence({ availability, record: readChannelRecord(key) });
  const serviceMeta = getServiceMeta();
  const footLine = sourcesFootLine(key, name);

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
    tagsValue: joinTagField(effectiveTags)
  });

  // The tabs, in the order the editor's tab ids list them, Details selected as the form renders. Each tab holds its label as bare text, which the page writes again
  // as the rows change the Sources tab's.
  const openTab: EditorTab = "details";
  const tabEntries: Readonly<Record<EditorTab, Omit<TabMarkup, "id">>> = {

    details: { label: html("Details"), panelClass: "channel-editor-panel-details" },
    sources: { label: escapeHtml(words.tab), panelClass: "channel-editor-panel-sources" }
  };
  const tabs: TabBarDescription = {

    className: "channel-editor-tabs",
    clickAction: ACTIONS.switchEditorTab,
    keydownAction: ACTIONS.moveEditorTab,
    name: "Channel editor",
    names: EDITOR_TABS,
    selected: openTab,
    tabPrefix: EDITOR_TABS.tabPrefix,
    tabs: EDITOR_TABS.ids.map((id) => ({ id, ...tabEntries[id] }))
  };

  return joinMarkup([
    html("<div class=\"channel-form\">"),

    // The form carries what the shell around it shows and asks, and what the page reads as it derives the Sources tab from its rows, the Services tab's switch
    // among it, which a channel following it ranks by.
    html("<form id=\"", escapeHtml(editFormId(key)), "\" class=\"channel-editor-form\" novalidate ", actionAttribute("submit", ACTIONS.submitChannelFormEdit),
      " ", PREVENT_DEFAULT_ATTRIBUTES.submit, " data-channel-name=\"", safeName, "\" data-editor-title=\"Edit ", safeName, "\" ", EDITOR_TABS.attribute,
      "=\"", openTab, "\" data-has-list=\"", hasList ? "true" : "false", "\" data-holds-hidden-choice=\"", holdsHiddenChoice ? "true" : "false",
      "\" data-global-ranking=\"", CONFIG.channels.automaticRanking ? "true" : "false", "\">"),
    html("<input type=\"hidden\" name=\"action\" value=\"edit\">"),
    html("<input type=\"hidden\" name=\"key\" value=\"", escapedKey, "\">"),
    html("<input type=\"hidden\" name=\"reset\" value=\"\">"),
    html("<p class=\"channel-editor-status\"><span class=\"channel-editor-key\">Key: ", escapedKey, "</span> <span>", escapeHtml(healthSentence), "</span></p>"),
    generateTabBar(tabs),

    generateTabPanel(tabs, "details" satisfies EditorTab, joinMarkup([
      html("<button type=\"button\" class=\"sources-summary\" ", EDITOR_TABS.buttonAttribute, "=\"", "sources" satisfies EditorTab, "\" ",
        actionAttribute("click", ACTIONS.switchEditorTab), ">",
        "<span class=\"sources-summary-text\"><span class=\"sources-summary-title\">Sources</span><span class=\"sources-summary-walk\">", escapeHtml(words.summary),
        "</span></span><span class=\"sources-summary-action\">Manage Sources</span></button>"),
      html("<div class=\"form-grid\">"),
      ...formField(generateTextField("edit-name-" + key, "name", "Display Name", name, {

        defaultValue: resetValueOf(customizations, "name"),
        hint: html("Friendly name shown in the playlist and UI."),
        isCustomized: customizedFields?.has("name"),
        required: true
      })),
      ...formField(identityFields.channelNumber),
      ...formField(identityFields.stationId),
      ...formField(identityFields.guideTitle),
      ...formField(identityFields.logoUrl, true),
      html("</div>"),
      ...identityFields.lineup
    ], "\n")),

    generateTabPanel(tabs, "sources" satisfies EditorTab, joinMarkup([
      html("<p class=\"source-mode\">", escapeHtml(words.mode), "</p>"),

      // The channel's own automatic-ranking choice, which a saved list alone gives sources to order. The option that follows the Services tab names what its switch
      // reads as the form renders.
      ...(hasList ? [generateSelect("Automatic Ranking", {

        hint: "Anchored sources keep their place.",
        id: "edit-ranking-" + key,
        name: "automaticRanking",
        options: [
          { label: "Follow the Services tab (" + (CONFIG.channels.automaticRanking ? "on" : "off") + ")", selected: choice?.automaticRanking === undefined, value: "" },
          { label: "On for this channel", selected: choice?.automaticRanking === true, value: "true" },
          { label: "Off for this channel", selected: choice?.automaticRanking === false, value: "false" }
        ]
      })] : []),
      html("<ol class=\"source-rows\"", (hasList && !isAutomaticRanking(key)) ? html(" ", SOURCES_VIEW_MARKS.rankingOff) : "", ">"),
      ...rows.map((source, index) => generateSourceRow({ anchor: anchors.get(source.key), canonicalKey: key, channelName: name,
        defaultRank: defaultRanks.get(source.key) ?? index, hasList, profiles, rank: index + 1, ranking: rankings.get(source.key), serviceMeta, source })),
      html("</ol>"),
      ...(canAddCustom ? [
        html("<button type=\"button\" class=\"btn btn-secondary source-add-custom\" ", actionAttribute("click", ACTIONS.addCustomSource), ">Add Custom Source</button>"),

        // The server composes the row a press adds, so the page holds no row markup of its own, and a template's content stays out of the form's serialization until
        // placed. A custom source not yet saved has no service to follow, so its toggle reads released.
        html("<template class=\"source-custom-template\">"),
        generateSourceRow({ anchor: hasList ? { anchored: false, service: false } : undefined, canonicalKey: key, channelName: name, defaultRank: -1, hasList, profiles,
          rank: 1, ranking: rankings.get(NEW_CUSTOM_SOURCE.key), serviceMeta, source: { ...NEW_CUSTOM_SOURCE, off: false } }),
        html("</template>")
      ] : []),
      html("<div class=\"source-next-tune\"><span class=\"source-next-tune-title\">Next Tune Tries</span> <span class=\"source-next-tune-walk\">",
        escapeHtml(words.nextTune), "</span></div>"),
      ...((footLine === "") ? [] : [html("<p class=\"source-foot-line\">", escapeHtml(footLine), "</p>")])
    ], "\n")),

    html("<div class=\"form-buttons\">"),
    html("<button type=\"button\" class=\"btn btn-quiet channel-editor-sources-only\" ", actionAttribute("click", ACTIONS.resetSourceRows),
      hasOwnOrder(choice) ? "" : " disabled", ">Reset to Service Order</button>"),
    ...(hasChannelOverrides(key) ? [html("<button type=\"button\" class=\"btn btn-quiet btn-revert channel-editor-details-only\" ",
      actionAttribute("click", ACTIONS.revertChannel), " data-channel-key=\"", escapedKey, "\">Revert to Defaults</button>")] : []),
    html("<span class=\"form-buttons-end\">"),
    html("<button type=\"button\" class=\"btn btn-secondary\" ", actionAttribute("click", ACTIONS.hideEditForm), " data-channel-key=\"", escapedKey,
      "\">Cancel</button>"),
    html("<button type=\"submit\" class=\"btn btn-primary\">Save Changes</button>"),
    html("</span>"),
    html("</div>"),
    html("</form>"),
    html("</div>")
  ], "\n");
}
