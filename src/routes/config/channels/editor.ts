/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * editor.ts: The server's render of the channel editor's form, whose Details and Sources tabs share one Save.
 *
 * The server composes every row and the page moves the row nodes, so the form's own serialization sees a move or a switch with no machinery of its own: a row carries its
 * place as a hidden order input and its switch as a box valued by the source's key, and a save reads the whole form. Every panel stays in the document, so what the user
 * types on one tab is there when the other saves.
 */
import type { ChannelListingEntry, Nullable } from "../../../types/index.ts";
import type { DemotionReason, RankInputs, RankKey, ServiceMeta, SourceRow } from "../../../config/services.ts";
import { HELD_NONE_MS, RECENT_FAILURE_MS } from "../../../config/demotion.ts";
import { NEW_CUSTOM_SOURCE, compareRankedSources, getChannelAvailability, getChannelServiceLabel, getChannelSource, getDefaultSourceRows,
  getDemotionReasons, getRecentFailurePhrase, getResolvedChannel, getServiceMeta, getServiceOrder, getSourceLabel, getSourceRows, getStreamLimitReading,
  getUnlistedSources, hasOwnOrder, hasPredefinedSuffix, isAutomaticRanking, isServiceAnchored, isSourceAnchored, listChannelSources, placeAnchored, readRankedInputs,
  readTuneWalk, resolveSourceIcon } from "../../../config/services.ts";
import type { SourceBand, SourceDelivery } from "../../../config/health.ts";
import { channelHealthSentence, generateChannelFieldGroups, generateChannelSelectorField, generateProfileDropdown, generateTextField, readChannelRecord,
  resolveChannelRowInputs } from "./table.ts";
import { formatMegabits, formatResolution, formatResolutionLabel, formatTimeAgo } from "../../../utils/format.ts";
import { generateAnchorToggle, generateBadge, generateRowGrip, generateSelect, serviceDisplaySpan } from "../../components.ts";
import { getChannelCustomizations, getEffectiveHdhrEnabled, hasChannelOverrides, isPredefinedChannel, isRemovableSource } from "../../../config/userChannels.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CONFIG } from "../../../config/index.ts";
import type { ChannelCustomizations } from "../../../config/userChannels.ts";
import type { CustomizableField } from "../../../types/channels.ts";
import { ICON_EDIT } from "../../icons.ts";
import type { ProfileInfo } from "../../../config/profiles.ts";
import type { SourceLogin } from "./servicesPanel.ts";
import { describeSourceLogin } from "./servicesPanel.ts";
import { escapeHtml } from "../../../utils/index.ts";
import { readSourceBand } from "../../../config/health.ts";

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

// A band below healthy, which a source's row names with a chip under automatic ranking.
type LowerBand = Exclude<SourceBand, "healthy">;

// What a source's row calls each band below healthy.
const BAND_CHIPS: Readonly<Record<LowerBand, string>> = { failing: "Failing", shaky: "Shaky" };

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
 * Words what a source's row says of its band and its anchor under automatic ranking: a shaky source's one failure, a failing source's count with how long the
 * ranking tries it after the others, and an anchored source's place, which the ranking leaves it in, so an anchored failing source's words state its failures
 * alone. The anchor's sentence names the Services tab while the row's anchor is its service's. The server words each row with this function and the page words a
 * row again with it as its toggle moves, so each sentence is stated here alone. The body is deliberately self-contained, literals and no module-scope helpers,
 * because it is emitted to the browser via Function.prototype.toString() and may therefore reference only its parameter.
 * @param options - What the words derive from.
 * @param options.anchored - Whether the row's source is anchored.
 * @param options.band - The source's band, healthy for a channel the ranking does not order.
 * @param options.failures - The failures that set the band.
 * @param options.hours - The whole hours left of a failing band's hold on the source.
 * @param options.service - Whether the source's service is anchored on the Services tab.
 * @returns The sentences, empty for a healthy source no anchor holds.
 */
export function rankingDetail({ anchored, band, failures, hours, service }: { readonly anchored: boolean; readonly band: SourceBand; readonly failures: number;
  readonly hours: number; readonly service: boolean; }): string {

  const anchor = anchored ? (service ? "Anchored on the Services tab." : "Anchored.") + " Automatic ranking leaves it in this place." : "";

  switch(band) {

    case "failing": {

      return "Failed its last " + String(failures) + " tries. " + (anchored ? anchor : "Automatic ranking tries it after the others for up to " +
        ((hours === 1) ? "1 more hour" : String(hours) + " more hours") + ".");
    }

    case "healthy": {

      return anchor;
    }

    case "shaky": {

      return anchored ? "Failed its last try. " + anchor : "Failed its last try.";
    }
  }
}

/**
 * Emits the browser-runtime statement that installs rankingDetail as a const inside the configuration script's IIFE, so the page words a row's band and anchor by the
 * function the server words them by.
 * @returns The script fragment that installs it, indented to sit inside the IIFE.
 */
export function generateRankingDetailDeclaration(): string {

  return "  const rankingDetail = " + rankingDetail.toString() + ";";
}

/**
 * Words what the Sources tab derives from its rows. The server renders them with the form and the page rewrites them as the rows change, so both read this one function.
 * The body is deliberately self-contained, literals and no module-scope helpers, because it is emitted to the browser via Function.prototype.toString() and may therefore
 * reference only its parameter.
 * @param options - What the words derive from.
 * @param options.following - Whether the channel follows the service list.
 * @param options.labels - The names of the sources a tune walks, in order.
 * @param options.ranked - Whether automatic ranking orders the channel's sources, which then tie on the order the mode line names.
 * @param options.rowCount - How many sources the tab lists.
 * @returns The words.
 */
export function sourcesViewWords({ following, labels, ranked, rowCount }: { readonly following: boolean; readonly labels: readonly string[]; readonly ranked: boolean;
  readonly rowCount: number; }): { mode: string; nextTune: string; summary: string; tab: string } {

  const words = {

    mode: following ? (ranked ? "PrismCast ranks this channel's sources automatically and uses your service order where they tie." :
      "This channel follows your service order.") : (ranked ? "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie." :
      "This channel has its own order."),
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
 * Emits the browser-runtime statement that installs placeAnchored as a const inside the configuration script's IIFE, so the page places the anchored rows of Next Tune
 * Tries by the function the walk places its sources by.
 * @returns The script fragment that installs it, indented to sit inside the IIFE.
 */
export function generatePlaceAnchoredDeclaration(): string {

  return "  const placeAnchored = " + placeAnchored.toString() + ";";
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
  const own = [ sourceDetail({ isOriginal, login, reasons, source }), ...chipReasons.map((reason) => demotionDetail(reason, source.key)) ]
    .filter((line) => (line !== ""));

  // The row's words of its band and its anchor stand in a span of their own, the band's failures and hours on it, so the page words them again through
  // rankingDetail as the toggle moves. The span stands even while it says nothing, because a press can give it words.
  const words = (ranking && anchor) ? "<span class=\"source-row-ranking\" data-band=\"" + ranking.band + "\" data-failures=\"" + String(ranking.failures) +
    "\" data-hours=\"" + String(ranking.hours) + "\">" + escapeHtml(rankingDetail({ anchored: anchor.anchored, band: ranking.band, failures: ranking.failures,
    hours: ranking.hours, service: anchor.service })) + "</span>" : "";
  const details = [ escapeHtml(own.join(" ")), words, escapeHtml(ranking?.move ?? "") ].filter((part) => (part !== ""));
  const icon = resolveSourceIcon(source.key, serviceMeta.get(source.tag));
  const settingsId = "edit-settings-" + safeKey;

  return [
    "<li class=\"source-row" + (source.off ? " source-row-off" : "") + "\" data-source-key=\"" + safeKey + "\" data-default-rank=\"" + String(defaultRank) +
      "\" data-label=\"" + safeLabel + "\"" + (ranking ? " data-ranked-tier=\"" + String(ranking.tier) + "\"" : "") + ((reasons.length > 0) ? " data-demoted" : "") + ">",
    "<input type=\"hidden\" name=\"order\" value=\"" + safeKey + "\">",

    // The removal a press of Remove Source enables, so the form's own serialization sees it. A row not yet saved has nothing to remove, and the page takes the row away.
    ...((isUserAdded && (source.key !== NEW_CUSTOM_SOURCE.key)) ? ["<input type=\"hidden\" name=\"remove\" value=\"" + safeKey + "\" disabled>"] : []),
    "<div class=\"source-row-main\">",
    generateRowGrip(source.label),
    "<span class=\"service-rank\">" + String(rank) + "</span>",
    "<input type=\"checkbox\" class=\"service-box\" name=\"on\" value=\"" + safeKey + "\" aria-label=\"Use " + safeLabel + " for " + escapeHtml(channelName) + "\"" +
      (source.off ? "" : " checked") + " data-change-action=\"" + ACTIONS.toggleSource + "\">",
    "<div class=\"source-row-text\"><div class=\"source-row-name\">",
    serviceDisplaySpan(source.label, icon.domain, icon.iconUrl, true),
    ...((chip.label === source.label) ? [] : [generateBadge(chip.label, { variant: chip.variant })]),
    ...chipReasons.map((reason) => generateBadge(DEMOTION_CHIPS[reason].label, { variant: DEMOTION_CHIPS[reason].variant })),
    ...((ranking && (ranking.band !== "healthy")) ? [generateBadge(BAND_CHIPS[ranking.band], { variant: "restart" })] : []),
    "</div>" + ((details.length === 0) ? "" : "<div class=\"source-row-detail\">" + details.join(" ") + "</div>") + "</div>",
    ...(anchor ? [generateAnchorToggle({ action: ACTIONS.toggleSource, anchored: anchor.anchored,
      attributes: { "data-service-anchored": String(anchor.service), name: "anchor", value: source.key }, name: source.label })] : []),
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
    tagsValue: effectiveTags.join(", ")
  });
  const tab = (panel: EditorTab, label: string, selected: boolean): string => "<button type=\"button\" role=\"tab\" class=\"channel-editor-tab\" id=\"edit-tab-" + panel +
    "\" aria-selected=\"" + String(selected) + "\" aria-controls=\"edit-panel-" + panel + "\" data-editor-tab=\"" + panel + "\" data-click-action=\"" +
    ACTIONS.switchEditorTab + "\" data-keydown-action=\"" + ACTIONS.moveEditorTab + "\">" + label + "</button>";

  return [
    "<div class=\"channel-form\">",

    // The form carries what the shell around it shows and asks, and what the page reads as it derives the Sources tab from its rows, the Services tab's switch
    // among it, which a channel following it ranks by.
    "<form id=\"edit-channel-form-" + escapedKey + "\" class=\"channel-editor-form\" novalidate data-submit-action=\"" + ACTIONS.submitChannelFormEdit +
      "\" data-submit-prevent-default data-channel-name=\"" + safeName + "\" data-editor-title=\"Edit " + safeName + "\" data-editor-tab=\"details\" data-has-list=\"" +
      String(hasList) + "\" data-holds-hidden-choice=\"" + String(holdsHiddenChoice) + "\" data-global-ranking=\"" + String(CONFIG.channels.automaticRanking) + "\">",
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
    "<ol class=\"source-rows\"" + ((hasList && !isAutomaticRanking(key)) ? " data-ranking-off" : "") + ">",
    ...rows.map((source, index) => generateSourceRow({ anchor: anchors.get(source.key), canonicalKey: key, channelName: name,
      defaultRank: defaultRanks.get(source.key) ?? index, hasList, profiles, rank: index + 1, ranking: rankings.get(source.key), serviceMeta, source })),
    "</ol>",
    "<div class=\"source-rows-status service-list-status\" role=\"status\"></div>",
    ...(canAddCustom ? [
      "<button type=\"button\" class=\"btn btn-secondary btn-sm source-add-custom\" data-click-action=\"" + ACTIONS.addCustomSource + "\">Add Custom Source</button>",

      // The server composes the row a press adds, so the page holds no row markup of its own, and a template's content stays out of the form's serialization until
      // placed. A custom source not yet saved has no service to follow, so its toggle reads released.
      "<template class=\"source-custom-template\">",
      generateSourceRow({ anchor: hasList ? { anchored: false, service: false } : undefined, canonicalKey: key, channelName: name, defaultRank: -1, hasList, profiles,
        rank: 1, ranking: rankings.get(NEW_CUSTOM_SOURCE.key), serviceMeta, source: { ...NEW_CUSTOM_SOURCE, off: false } }),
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
