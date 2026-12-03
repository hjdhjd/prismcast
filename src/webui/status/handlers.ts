/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * handlers.ts: The status display's handlers: the formatters and renderers of a stream's row, its details and the header's status, the handler of each event
 * the status stream sends, which keeps the Overview's live cards current as well, and the header's and the Overview's controls, each a function over the
 * display's context.
 */
import { ACTIONS, actionAttribute } from "../../routes/clientActions.shared.ts";
import { BYTES_PER_MEGABYTE, formatCaptureRate, formatMegabytes, formatResolutionLabel, formatVariantQuality } from "../../utils/rates.shared.ts";
import type { ChannelPatch, channelTable } from "../kit/channelTable.ts";
import { HARDWARE_ACCELERATION_GLYPH, HARDWARE_ACCELERATION_TITLE, formatCaptureCodecLabel } from "../../streaming/codec.shared.ts";
import type { LoginAlertView, LoginCheckView } from "../../routes/root/loginAlert.shared.ts";
import { OVERVIEW_ADDRESSES, PAGE_STATES, STREAMS_COLUMNS, STREAMS_EMPTY_ROW, formatChromeState, isOverviewAddress, readChromeState,
  renderHealthLine } from "../../routes/root/overview.shared.ts";
import type { OverviewReadings, UptimeReading } from "./overview.ts";
import type { RenderedSystemStatus, SourceAttemptStatus, StreamRemoval, StreamStatus, SystemStatus } from "../../streaming/statusEmitter.shared.ts";
import { capitalize, formatDuration, plural } from "../../utils/words.shared.ts";
import { captureSurfaceReasonLabels, clientTypeLabels, healthLabels } from "./labels.ts";
import { countHeardSeconds, renderOverview, tickOverview } from "./overview.ts";
import type { dismissToast, showToast } from "../kit/toast.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/markup.shared.ts";
import { generateBadge, generateStatusDot } from "../../routes/components.shared.ts";
import { parseMarkup, placeMarkup } from "../kit/dom.ts";
import type { processServiceDisplays, serviceIconHtml } from "../kit/render.ts";
import type { DurationOptions } from "../../utils/words.shared.ts";
import { HEALTH_ATTRIBUTE } from "../../routes/theme.shared.ts";
import type { HealthState } from "../../routes/root/overview.shared.ts";
import { LOGIN_ALERT_MENU } from "../../routes/root/loginAlert.shared.ts";
import { MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { OverviewFacts } from "../../routes/root/overviewFacts.shared.ts";
import { STREAM_MENU } from "../../routes/root/streamMenu.shared.ts";
import type { SnapshotEvent } from "../../routes/streams.shared.ts";
import type { announce } from "../kit/announce.ts";
import { announceTabActivated } from "../kit/tabActivated.ts";
import type { channelDisplayHtml } from "../../routes/components.shared.ts";
import type { copyToClipboard } from "../kit/clipboard.ts";
import type { dropdowns } from "../kit/dropdowns.ts";
import { extractDomain } from "../../utils/domain.shared.ts";
import { findCounterpart } from "../kit/focus.ts";
import { selectedTab } from "../kit/selectedTab.ts";
import type { updateBrowseLoginCard } from "../channels/browse.ts";
import type { updateRestartDialogStatus } from "../system/restart.ts";

/* Every handler is a function of its inputs and the display's context: the document it writes, the display's state, and the collaborators it reaches, the kit's
 * drawing, menus, toasts and clipboard, the channel table, the Browse window's login card and the restart dialog. The status display's start-up builds one
 * context and hands it to each handler as the stream's events arrive and the header's controls are pressed, and a row builds a context of its own with
 * collaborators that record what each handler asks of them, so the handlers run alike under both.
 */

/**
 * The fields of a stream's status the display falls back from when a status lacks them: the escalation level, the native bandwidth, the service and show names,
 * the site's icon and the sources tried.
 */
type ToleratedStreamFields = "escalationLevel" | "nativeBandwidth" | "serviceName" | "showName" | "siteIcon" | "sourceAttempts";

/**
 * A stream as the status display reads it: the status the server sends for it, each field the display falls back from read as optional.
 */
export type StreamView = Omit<StreamStatus, ToleratedStreamFields> & Partial<Pick<StreamStatus, ToleratedStreamFields>>;

/**
 * A stream as the display holds it: its last status with the page's instant of hearing it, written together, which countHeardSeconds counts the stream's running
 * time on from.
 */
export type StreamRecord = StreamView & { readonly heardAt: number };

/**
 * A system status as the status display reads it: the fields the page renders, which the status dedupe compares, so a field the page starts rendering joins the
 * dedupe's comparison by joining that type, and the uptime the Overview counts on from, read as optional, a status without it leaving the count where it stands.
 */
export type SystemView = RenderedSystemStatus & Partial<Pick<SystemStatus, "uptime">>;

/**
 * The snapshot event as the status display reads it: its streams and the system status. The channel table's catch-up patch, which the channel table applies as
 * it applies any patch, the login alert's view, the Checking views of the login checks in progress and the Overview's facts are each read as optional, and a
 * snapshot without one leaves what it would have written as it stands.
 */
export type SnapshotView = Partial<Pick<SnapshotEvent, "loginAlert" | "loginChecks" | "overviewFacts">> & {

  readonly channelPatch?: ChannelPatch;
  readonly streams: readonly StreamView[];
  readonly system: SystemView;
};

/**
 * The display's state, which the status display's start-up builds through createInitialState and every handler reads and writes through its context, each field
 * written directly.
 */
export interface ClientState {

  expandedStreams: Record<string, boolean>;
  hiddenSince: number;
  lastStatusEventTime: number;
  loginCheckToasts: Map<string, HTMLElement>;

  // How many services the login alert names, as its last view said, which the next view is compared with, and null until the first view.
  loginCount: Nullable<number>;

  // The Overview's facts, as the status stream last carried them.
  overviewFacts: Nullable<OverviewFacts>;
  popoverRenderPending: boolean;

  // Each running stream's record by its id, which countHeardSeconds counts the stream's running time on from: the status and its instant of hearing, written
  // together by every handler that stores a status, so a removal takes the instant with the record and a snapshot replaces the record whole.
  streamData: Record<string, StreamRecord>;

  // Whether the open status stream's snapshot has landed, which names every stream running, so the count of the streams the display tracks is known. The
  // snapshot handler sets it, and the stream's error and each stream the display opens clear it, since a stream that starts or ends while the status stream is
  // down goes unseen until the next snapshot.
  streamsKnown: boolean;
  systemData: Nullable<RenderedSystemStatus>;
  tableRenderPending: boolean;

  // How long PrismCast had run as the status stream last said it.
  uptime: Nullable<UptimeReading>;
}

/**
 * The collaborators the handlers reach, each typed as the function or the part of the object the display calls, so a row records what a handler asks of each:
 * the kit's announcer, which says a change of Chrome's state and a new login need to a screen reader, the channel table's patch, the shared channel display, the
 * kit's service icon drawing, its pass that draws each service display span's icon, its menus' close, its toasts, which hold and dismiss every pop-up, its clipboard,
 * the Browse window's login card, which follows a login check, and the restart dialog, which a stream's removal and a snapshot advance. The shared escaper is an
 * import rather than a collaborator, because it is a pure function no row stands in for and the pure formatters read it with no context.
 */
export interface ClientExternals {

  readonly announce: typeof announce;
  readonly channelDisplayHtml: typeof channelDisplayHtml;
  readonly channelTable: Pick<typeof channelTable, "applyPatch">;
  readonly copyToClipboard: typeof copyToClipboard;
  readonly dismissToast: typeof dismissToast;
  readonly dropdowns: Pick<typeof dropdowns, "close">;
  readonly processServiceDisplays: typeof processServiceDisplays;
  readonly serviceIconHtml: typeof serviceIconHtml;
  readonly showToast: typeof showToast;
  readonly updateBrowseLoginCard: typeof updateBrowseLoginCard;
  readonly updateRestartDialogStatus: typeof updateRestartDialogStatus;
}

/**
 * The context every handler takes: the document it writes, the display's state and its collaborators.
 */
export interface HandlerContext {

  readonly document: Document;
  readonly externals: ClientExternals;
  readonly state: ClientState;
}

/**
 * Builds the display's empty state: no streams, and their count unknown until a snapshot lands, no system data, no facts and no uptime, no details expanded,
 * no login view applied and no login check pop-ups held, the page not hidden and the render gates open. The last event's time is zero, and the status display's
 * start-up sets it as it opens the stream, so the staleness check measures from the stream's opening.
 * @returns The state.
 */
export function createInitialState(): ClientState {

  return {

    expandedStreams: {},
    hiddenSince: 0,
    lastStatusEventTime: 0,
    loginCheckToasts: new Map(),
    loginCount: null,
    overviewFacts: null,
    popoverRenderPending: false,
    streamData: {},
    streamsKnown: false,
    systemData: null,
    tableRenderPending: false,
    uptime: null
  };
}

// The Overview's readings in the display's state, which its live cards are written from.
function overviewReadings({ state }: HandlerContext): OverviewReadings {

  return { facts: state.overviewFacts, logins: state.loginCount ?? 0, system: state.systemData, uptime: state.uptime };
}

/* Records the system status an event carries, with the uptime it carries and the instant the page heard it, which the Overview counts Running for on from. A
 * status that moves Chrome between Ready and another state, read against the status before it, speaks the new state's panel line, its name and its sentence, on
 * the health toggle, a move away from Ready at high priority, so a person who cannot see the bar hears that Chrome stopped capturing or came back. The first
 * status the page applies says nothing, because the page opened on what it shows, and the page's own Connecting and Updates paused are no reading of Chrome.
 * The last status outlives a dropped stream, which neither its error nor its reconnect clears, so the snapshot a reconnect opens on is read against the status
 * before the drop: a drop says nothing of its own, and a change made while the stream was down is heard.
 */
function noteSystemStatus(data: SystemView, ctx: HandlerContext): void {

  const last = ctx.state.systemData ? readChromeState(ctx.state.systemData) : null;
  const chrome = readChromeState(data);
  const toggle = ctx.document.getElementById("health-popover-toggle");

  ctx.state.systemData = data;

  if(data.uptime !== undefined) {

    ctx.state.uptime = { at: Date.now(), seconds: data.uptime };
  }

  if(last && toggle && ((last.health === "healthy") !== (chrome.health === "healthy"))) {

    ctx.externals.announce(toggle, { priority: (last.health === "healthy") ? "high" : "normal", words: chrome.name + ". " + chrome.sentence });
  }
}

// The classes the stream popover and the stream table draw a channel's logo and name with.
const POPOVER_LOGO_CLASS = html("stream-popover-logo");
const POPOVER_TEXT_CLASS = html("stream-popover-channel");
const STREAM_LOGO_CLASS = html("channel-logo");
const STREAM_TEXT_CLASS = html("channel-text");

// The attribute naming the part a stream row's button plays, its details toggle or its Stop, by which a full render hands a focused button to its stream's new one.
const STREAM_CONTROL_ATTRIBUTE = "data-stream-control";

// Every duration the display shows keeps its zero trailing part, "2m 0s" and "1h 0m", so a running time ticking each second keeps its seconds in view.
const PAGE_DURATIONS: DurationOptions = { keepZeroPart: true };

// Pure formatters. Free of DOM and free of state; only depend on their parameters. Tests call them directly with literal inputs.

// How long a stream has run at an instant, in whole seconds, its record's figure counted on through countHeardSeconds, which the table's running time, its tick
// and the stream list's menu each show. A device clock set back since the status was heard counts below zero until the next status, so the figure reads zero at
// the least.
function runningSeconds(s: StreamRecord, now: number): number {

  return Math.max(0, Math.floor(countHeardSeconds({ at: s.heardAt, now, seconds: s.duration })));
}

// Format a byte count to a human-readable label. KB/MB are 1024-based. Used for the per-stream segment-buffer memory line.
function formatBytes(bytes: number): string {

  if(bytes === 0) {

    return "0 B";
  }

  if(bytes < 1024) {

    return String(bytes) + " B";
  }

  if(bytes < BYTES_PER_MEGABYTE) {

    return (bytes / 1024).toFixed(1) + " KB";
  }

  return formatMegabytes(bytes);
}

// Format an absolute time (e.g., "6:54 AM" same-day, or "Jan 14, 6:54 AM" cross-day) on a 12-hour clock, with its seconds when asked (e.g., "6:54:02 AM"), as the
// list of the sources a stream tried reads them, a few seconds apart.
function formatTime(isoString: string, withSeconds = false): string {

  const date = new Date(isoString);
  const now = new Date();
  let hours = date.getHours();
  const minutes = date.getMinutes();
  const seconds = date.getSeconds();
  const ampm = hours >= 12 ? "PM" : "AM";

  hours %= 12;
  hours ||= 12;

  let timeStr = String(hours) + ":" + String(minutes).padStart(2, "0") + (withSeconds ? (":" + String(seconds).padStart(2, "0")) : "") + " " + ampm;

  if(date.toDateString() !== now.toDateString()) {

    const months = [ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" ];

    timeStr = String(months[date.getMonth()]) + " " + String(date.getDate()) + ", " + timeStr;
  }

  return timeStr;
}

// The text a stream's site is labeled with: its service name, else the concise domain of its URL, by the same || fall-through as the channel text below, which
// ends on it. A stream opened by URL labels its site's icon with it.
function streamSiteText(s: StreamView): string {

  return (s.serviceName ?? "") || extractDomain(s.url);
}

// The text a stream is labeled with: its channel name, else its service name, else the concise domain of its URL. The chain uses || (not ??) so an empty channel
// or service name falls through to the domain, because the server emits an empty string while the channel is not yet identified. The stream-info cell and the
// streams popover draw it, and the health handler compares it to decide whether an event changes what that cell draws.
function streamChannelText(s: StreamView): string {

  return (s.channel ?? "") || streamSiteText(s);
}

// The source a channel stream plays from: the attempt that played, since a stream that moves off a source mid-stream settles that source's row as failed. An
// ad-hoc stream tried no source, so it has none.
function findPlayedSource(s: StreamView): SourceAttemptStatus | undefined {

  return (s.sourceAttempts ?? []).find((attempt) => attempt.phrase === null);
}

// The words for the source a channel stream plays from: "via" its label, which the stream-info cell's source icon carries as its hover title and alternative
// text. An ad-hoc stream has none, and the health handler compares this text, as it compares the channel text, to decide whether an event changes that cell.
function streamSourceText(s: StreamView): string {

  const played = findPlayedSource(s);

  return played ? ("via " + played.label) : "";
}

// The fallback a channel stream's tune took, or the switch it made mid-stream, as its stream-info cell draws it. A stream that moved off a source mid-stream names
// the latest source it switched from, and why, in place of the fallback line. Otherwise the cell names the first source that failed before the first one played,
// and why: a failed row a failover walk began is marked, a candidate tried for a stream that played on, so it draws no line, and a stream that tuned its first
// source draws none. The sources list keeps every row. The health handler compares this text beside the source line.
function streamFallbackText(s: StreamView): string {

  const attempts = s.sourceAttempts ?? [];
  const switched = attempts.findLast((attempt) => attempt.failedMidStream === true);

  if(switched && (switched.phrase !== null)) {

    return "Switched from " + switched.label + ", which " + switched.phrase + ".";
  }

  for(const attempt of attempts) {

    if(attempt.phrase === null) {

      return "";
    }

    if(!attempt.failover) {

      return "Fell back from " + attempt.label + ", which " + attempt.phrase + ".";
    }
  }

  return "";
}

// Resolve the recovery-level label for a stream in the recovering state. Kept as a dedicated helper because the mapping is level-based, not string-based, so it
// cannot fold into the same lookup map as the top-level health labels. The escalation ladder lives in streaming/recovery.ts (getRecoveryMethod and
// computeNextRecoveryLevel): L1=play/unmute, L2=source reload, L3=page navigation. Only levels 1 and 2 reach the browser as "recovering", because
// deriveStreamHealth reports level 3 and above as "error", and native streams, which have no ladder, send level 2 as a severity code for any recovering state.
// The level 3 and level 4+ arms below never run for a stream the server reports as recovering; they label levels the server does not send in that state.
function getRecoveringLabel(level: number): string {

  switch(level) {

    case 1: return "Resuming playback";

    case 2: return "Syncing to live";

    case 3: return "Reloading player";

    default: return (level >= 4) ? "Reloading page" : "Recovering";
  }
}

// Get health badge HTML: the dot naming the stream's health state, which the stylesheet colors for the mode the page shows, and the state's label.
function getHealthBadge(health: string, level: number): Markup {

  const label = (health === "recovering") ? getRecoveringLabel(level) : (healthLabels[health] ?? health);

  return html(generateStatusDot(health), " <span class=\"stream-health-label\">", escapeHtml(label), "</span>");
}

/* Format the per-stream "last issue" line for the detail panel. Returns "None" for streams that have not yet hit a health event; otherwise an "{Issue} at {time}
 * ({status})" form whose status is "(recovered in {figure})" while the stream is healthy and its status carries how long the last recovery took, the figure in
 * the "tuned in" form of the sources tried, "(recovered)" while it is healthy and carries no figure, and "(recovering)" while it is not healthy, whatever its
 * figure.
 */
function formatLastIssue(s: StreamView): Markup {

  if(!s.lastIssueType || !s.lastIssueTime) {

    return html("None");
  }

  const issueLabel = escapeHtml(capitalize(s.lastIssueType));
  const timeStr = formatTime(new Date(s.lastIssueTime).toISOString());
  const issue = html(issueLabel, " at ", escapeHtml(timeStr));

  if(s.health !== "healthy") {

    return html(issue, " (recovering)");
  }

  if(s.lastRecoveryDurationMs !== null) {

    return html(issue, " (recovered in ", escapeHtml(formatDuration(s.lastRecoveryDurationMs, "ms", PAGE_DURATIONS)), ")");
  }

  return html(issue, " (recovered)");
}

// Format the per-stream "auto-recovery" line for the detail panel. "N/A" when no attempts have happened; otherwise a count and an optional page-reload tail.
function formatAutoRecovery(s: StreamView): string {

  const attempts = s.recoveryAttempts;
  const reloads = s.pageReloadsInWindow;

  if(attempts === 0) {

    return "N/A";
  }

  let str = plural(attempts, "attempt");

  if(reloads > 0) {

    str += ", " + plural(reloads, "page reload");
  }

  return str;
}

// Format the client breakdown for the detail row. "None" when the stream has zero clients; otherwise "{count} {type}" entries joined by commas.
function formatClients(s: StreamView): Markup {

  if(s.clientCount === 0) {

    return html("None");
  }

  const parts: Markup[] = [];

  for(const c of s.clients) {

    parts.push(html(c.count, " ", escapeHtml(clientTypeLabels[c.type] ?? c.type)));
  }

  return joinMarkup(parts, ", ");
}

// Health cell HTML: the health badge. Shared between the full-table render and the targeted-row update so a health cell reads alike whichever wrote it.
function renderHealthCellContent(s: StreamView): Markup {

  return getHealthBadge(s.health, s.escalationLevel ?? 0);
}

// Clients cell text: how many clients the stream serves, "2 clients", and nothing while it serves none. Shared between the full-table render and the
// targeted-row update so a row's clients read alike whichever wrote them.
function formatClientCount(s: StreamView): string {

  return (s.clientCount > 0) ? plural(s.clientCount, "client") : "";
}

/* Detail panel codec line: "{Codec}{rate}{fps} ({Mode}){suffix}". A capture stream's rate follows its codec after a comma once the status carries its video
 * bitrate and the mode its encoder resolved, composed as the log's "Streaming..." bracket composes them, and the frame rate its encoder settled on follows after
 * another comma once the capture's measurement of the page's rate has settled, its tooltip naming the rate the page delivers. A native stream's suffix carries
 * the variant's bandwidth and resolution, the rate formatted as the log's "Streaming..." line formats it so the page and the log read alike; a capture stream's
 * carries the page video's own resolution beside the size capture encodes at and why it has that size, so an operator can see a 720p source being captured at
 * 720p because the capture was fitted to it. Hardware-accelerated codecs prefix the lightning bolt; native HLS without a captureCodec fills "Native HLS" instead.
 */
function renderDetailCodec(s: StreamView): Markup {

  const rateLabel = (s.captureBitrate && s.captureBitrateMode) ? html(", ", escapeHtml(formatCaptureRate(s.captureBitrate, s.captureBitrateMode))) : "";
  const fpsText = s.captureFrameRate ? html(s.captureFrameRate, " fps") : "";
  const fpsTitle = s.sourceFrameRate ? html("The page delivers ", s.sourceFrameRate, " fps.") : "";
  const fpsLabel = fpsText ? html(", ", fpsTitle ? html("<span title=\"", fpsTitle, "\">", fpsText, "</span>") : fpsText) : "";
  const codecLabel = s.captureCodec ? html(escapeHtml(formatCaptureCodecLabel(s.captureCodec, s.hardwareAccelerated)), rateLabel, fpsLabel) :
    (s.streamingMode === "native" ? "Native HLS" : "Unknown");
  const modeLabel = s.streamingMode === "native" ? "Native HLS" : "Capture";

  // The native and capture suffixes name a resolution the same way, and a size with no standard label reads as its escaped dimensions.
  const labelFor = (resolution: string): Markup => escapeHtml(formatResolutionLabel(resolution));

  let qualitySuffix = html();

  // A native stream's suffix is the variant's words as the log's "Streaming..." line words them, escaped whole, which escapes each word alike since the space
  // between them needs no escape.
  if(s.streamingMode === "native") {

    const variant = formatVariantQuality({ bandwidth: s.nativeBandwidth ?? 0, resolution: s.nativeResolution });

    if(variant) {

      qualitySuffix = html(" - ", escapeHtml(variant));
    }
  }

  // A capture stream reports the source it is reading beside the surface it encodes to, and the reason the surface has its size when the status carries one. The
  // capture half is conditional because the pair is only worth showing once the source half is known, and the source half is what the monitor fills in on its
  // first reading with real dimensions. A reason with no label falls back to its escaped raw string, as an unlabeled resolution does.
  if((s.streamingMode !== "native") && s.sourceResolution) {

    const reasonLabel = s.captureSurfaceReason ? escapeHtml(captureSurfaceReasonLabels[s.captureSurfaceReason] ?? s.captureSurfaceReason) : null;
    const captureHalf = s.captureResolution ? html(", ", labelFor(s.captureResolution), " capture", reasonLabel ? html(" (", reasonLabel, ")") : "") : "";

    qualitySuffix = html(" - ", labelFor(s.sourceResolution), " source", captureHalf);
  }

  return html("<strong>Codec:</strong> ", codecLabel, " (", modeLabel, ")", qualitySuffix);
}

// Detail panel "Started:" line with an optional " &middot; N HLS, M MPEG-TS" client suffix (middot separator, comma-joined list, no parentheses) when clients > 0.
function renderDetailStarted(s: StreamView): Markup {

  const clientSuffix = s.clientCount > 0 ? html(" &middot; ", formatClients(s)) : "";

  return html("<strong>Started:</strong> ", escapeHtml(formatTime(s.startTime)), clientSuffix);
}

// Detail panel "Last issue:", "Recovery:" and "Memory:" lines, each shared between the full-table render and the targeted-row update as the codec and started
// lines are, so a line reads alike whichever wrote it.
function renderDetailIssue(s: StreamView): Markup {

  return html("<strong>Last issue:</strong> ", formatLastIssue(s));
}

function renderDetailRecovery(s: StreamView): Markup {

  return html("<strong>Recovery:</strong> ", escapeHtml(formatAutoRecovery(s)));
}

function renderDetailMemory(s: StreamView): Markup {

  return html("<strong>Memory:</strong> ", escapeHtml(formatBytes(s.memoryBytes)));
}

// DOM mutators. Each takes a HandlerContext (and any per-call inputs) and reads/writes ctx.document and ctx.state. Tests call them directly against happy-dom
// or stub documents.

// Write the browser health indicator and its panel's one line in the same turn, so the panel names the state the indicator shows. Every write of the indicator
// goes through here, and a page without the indicator gets neither write.
function writeBrowserHealth(state: HealthState, label: Markup, ctx: HandlerContext): void {

  const healthEl = ctx.document.getElementById("system-health");

  if(!healthEl) {

    return;
  }

  placeMarkup(healthEl, html(generateStatusDot(state.health), label));

  const lineEl = ctx.document.getElementById("health-popover-line");

  if(lineEl) {

    placeMarkup(lineEl, renderHealthLine(state));
  }
}

/* Update the system-status display in the page header. Chrome's indicator shows the state the one reading of it names, the Overview's own: a ready Chrome as
 * its dot alone, and every other state in words beside its dot, "Chrome offline" or "Chrome relaunch pending", the relaunch's words carrying the tooltip that
 * says why a tune is refused and what ends it. A stream count summary follows it.
 */
function updateSystemStatus(ctx: HandlerContext): void {

  if(!ctx.state.systemData) {

    return;
  }

  const healthEl = ctx.document.getElementById("system-health");
  const streamEl = ctx.document.getElementById("stream-count");

  if(!healthEl || !streamEl) {

    return;
  }

  const chrome = readChromeState(ctx.state.systemData);
  const words = escapeHtml(formatChromeState(chrome));

  switch(chrome.health) {

    case "healthy": {

      writeBrowserHealth(chrome, html(), ctx);

      break;
    }

    case "recovering": {

      writeBrowserHealth(chrome, html(" <span title=\"Chrome could not start a capture. It is re-checked periodically and relaunches as soon as no stream is active, ",
        "and new tunes are refused until it can start one.\">", words, "</span>"), ctx);

      break;
    }

    default: {

      writeBrowserHealth(chrome, html(" ", words), ctx);
    }
  }

  const active = ctx.state.systemData.streams.active;
  const limit = ctx.state.systemData.streams.limit;

  // The count names the stream list as its menu only while a stream runs, so no press opens an empty list, and the list closes as the last stream ends.
  const running = active !== 0;

  nameBadgeMenu({ badge: streamEl, ctx, menuId: STREAM_MENU, named: running, words: running ? (String(active) + "/" + String(limit) + " streams") : "0 streams" });
  streamEl.classList.toggle("clickable", running);
}

/**
 * What nameBadgeMenu writes a header badge and its menu from.
 */
interface BadgeMenuOptions {

  // The badge, absent on a page without it.
  readonly badge: Nullable<HTMLElement>;

  // The handler context, whose kit closes the menus.
  readonly ctx: HandlerContext;

  // The id of the menu the badge opens.
  readonly menuId: string;

  // Whether the badge names its menu, which it does only while the menu has something in it.
  readonly named: boolean;

  // The badge's words.
  readonly words: string;
}

/* Write a header badge's words, and name its menu through popovertarget only while the menu has something in it, so no press opens an empty menu. A badge that
 * stops naming its menu while the menu stands open closes the menus through the kit, ahead of the badge's own writes, so a focus the menu held goes back to the
 * badge it opened from while the badge still names it. A page without the badge still closes its menu.
 */
function nameBadgeMenu({ badge, ctx, menuId, named, words }: BadgeMenuOptions): void {

  if(!named && ctx.document.getElementById(menuId)?.matches(":popover-open")) {

    ctx.externals.dropdowns.close();
  }

  if(!badge) {

    return;
  }

  badge.textContent = words;

  if(named) {

    badge.setAttribute("popovertarget", menuId);
  } else {

    badge.removeAttribute("popovertarget");
  }
}

// Build the stream popover content from streamData. Populates the supplied menu element with one row per active stream.
function buildStreamPopoverContent(menu: Element, ctx: HandlerContext): void {

  const markup: Markup[] = [];
  const now = Date.now();

  for(const s of Object.values(ctx.state.streamData)) {

    const name = streamChannelText(s);
    const hwBadge = s.hardwareAccelerated ? html(" <span title=\"", HARDWARE_ACCELERATION_TITLE, "\">", HARDWARE_ACCELERATION_GLYPH, "</span>") : "";
    const showSuffix = s.showName ? html(" <span class=\"stream-popover-show\">", escapeHtml(s.showName), "</span>") : "";

    markup.push(html("<div class=\"stream-popover-row\">"));
    markup.push(generateStatusDot(s.health));
    markup.push(ctx.externals.channelDisplayHtml({ logoClass: POPOVER_LOGO_CLASS, logoUrl: s.logoUrl, name, textClass: POPOVER_TEXT_CLASS }));
    markup.push(html(hwBadge, showSuffix));
    markup.push(html("<span class=\"stream-popover-duration\">", escapeHtml(formatDuration(runningSeconds(s, now), "s", PAGE_DURATIONS)), "</span>"));
    markup.push(html("</div>"));
  }

  placeMarkup(menu, joinMarkup(markup));
}

// Refresh an already-open stream popover with current data. No-op if the popover is closed or there are no streams (in which case it auto-closes).
function updateStreamPopover(ctx: HandlerContext): void {

  const menu = ctx.document.getElementById(STREAM_MENU);

  if(!menu?.matches(":popover-open")) {

    return;
  }

  const ids = Object.keys(ctx.state.streamData);

  if(ids.length === 0) {

    menu.hidePopover();

    return;
  }

  buildStreamPopoverContent(menu, ctx);
}

// Render scheduling. The DOM-writing render functions funnel through requestAnimationFrame gates so multiple SSE events arriving within the same frame produce a
// single DOM write instead of redundant back-to-back rebuilds that destroy and recreate image elements.

// Schedule a full-table render on the next animation frame. Safe to call repeatedly within the same frame - repeated calls collapse into one render.
function scheduleTableRender(ctx: HandlerContext): void {

  if(!ctx.state.tableRenderPending) {

    ctx.state.tableRenderPending = true;
    requestAnimationFrame(() => {

      ctx.state.tableRenderPending = false;
      renderStreamsTable(ctx);
    });
  }
}

// Schedule a popover refresh on the next animation frame. Safe to call repeatedly within the same frame.
function schedulePopoverRender(ctx: HandlerContext): void {

  if(!ctx.state.popoverRenderPending) {

    ctx.state.popoverRenderPending = true;
    requestAnimationFrame(() => {

      ctx.state.popoverRenderPending = false;
      updateStreamPopover(ctx);
    });
  }
}

// Render the full streams table. Used by the snapshot/streamAdded/streamRemoved handlers and as the fallback when updateStreamRow cannot find an existing row.
function renderStreamsTable(ctx: HandlerContext): void {

  const tbody = ctx.document.getElementById("streams-tbody");

  if(!tbody) {

    return;
  }

  const entries = Object.entries(ctx.state.streamData);

  if(entries.length === 0) {

    placeMarkup(tbody, STREAMS_EMPTY_ROW);

    return;
  }

  /* The write below replaces every row, so a stream's button holding the focus goes with it. The render reads which stream's row holds the focus when it sits in
   * the table's body, and once the rows are written hands it through the kit's counterpart rule within that stream's new row, each button carrying the mark of
   * its part, without scrolling the page. A focus anywhere else stays where it is, and the focus on a stream that has ended goes to the page's body, as it does
   * from any removed control.
   */
  const active = ctx.document.activeElement;
  const focusedStream = (active && tbody.contains(active)) ? active.closest(".stream-row")?.getAttribute("data-stream-id") : null;

  const markup: Markup[] = [];
  const now = Date.now();

  for(const [ id, s ] of entries) {

    const isExpanded = ctx.state.expandedStreams[id];
    const safeId = escapeHtml(id);
    const chevron = isExpanded ? "&#9660;" : "&#9654;";
    const channelDisplay = ctx.externals.channelDisplayHtml({ logoClass: STREAM_LOGO_CLASS, logoUrl: s.logoUrl, name: streamChannelText(s),
      textClass: STREAM_TEXT_CLASS });

    // The row keeps its click for the mouse, and its chevron is a button the keyboard reaches. The button carries no action of its own, so the dispatcher resolves
    // a press on it to the row's action once. It names the details row while that row is rendered.
    markup.push(html("<tr class=\"stream-row\" data-id=\"", safeId, "\" ", actionAttribute("click", ACTIONS.toggleStreamDetails), " data-stream-id=\"", safeId, "\" ",
      HEALTH_ATTRIBUTE, "=\"", escapeHtml(s.health), "\">"));
    markup.push(html("<td class=\"chevron\"><button type=\"button\" class=\"stream-details-toggle\" ", STREAM_CONTROL_ATTRIBUTE, "=\"details\" aria-expanded=\"",
      isExpanded ? "true" : "false", "\"",
      isExpanded ? html(" aria-controls=\"stream-details-", safeId, "\"") : "", " aria-label=\"", escapeHtml("Details for " + streamChannelText(s)), "\">", chevron,
      "</button></td>"));

    let nativeBadge = html();

    if(s.streamingMode === "native") {

      nativeBadge = html(" ", generateBadge("Native", { title: "Native HLS", variant: "flag" }));
    } else if(s.hardwareAccelerated) {

      nativeBadge = html(" ", generateBadge(formatCaptureCodecLabel(s.captureCodec ?? "", true), { title: HARDWARE_ACCELERATION_TITLE, variant: "flag" }));
    }

    // A channel stream shows the source it plays from as that service's icon after its name and the badge of how it plays, in the channel's cell, the "via"
    // words its hover title and alternative text, and names beneath its channel the source it switched from mid-stream, or else the source it fell back from
    // when the first it tried failed. That line can outrun the cell, so its title carries the whole sentence. A stream opened by URL tried no source, so it shows
    // its site's icon in the same place, but only when the site's entry declares one, because the icons a domain alone derives are guesses that log an error
    // each time they fail.
    const played = findPlayedSource(s);
    const fallbackText = streamFallbackText(s);
    const siteLabel = streamSiteText(s);
    const via = played ? { domain: played.icon.domain, iconUrl: played.icon.iconUrl ?? "", label: played.label } :
      (s.siteIcon?.iconUrl ? { domain: s.siteIcon.domain, iconUrl: s.siteIcon.iconUrl, label: siteLabel } : null);
    const sourceIcon = via ? html("<span class=\"stream-via\">", ctx.externals.serviceIconHtml({ domain: via.domain, eager: true, iconUrl: via.iconUrl,
      label: "via " + via.label, name: via.label, small: true }), "</span>") : "";
    const fallbackLine = fallbackText ? html("<div class=\"stream-fallback\" title=\"", escapeHtml(fallbackText), "\">", escapeHtml(fallbackText), "</div>") : "";

    // The show, the running time and the clients each stand in a cell of their own, so a phone's width wraps them onto a line under the channel's name.
    markup.push(html("<td class=\"stream-info\">", channelDisplay, nativeBadge, sourceIcon, fallbackLine, "</td>"));
    markup.push(html("<td class=\"stream-show\">", escapeHtml(s.showName ?? ""), "</td>"));
    markup.push(html("<td class=\"stream-duration\" id=\"duration-", safeId, "\">", escapeHtml(formatDuration(runningSeconds(s, now), "s", PAGE_DURATIONS)), "</td>"));
    markup.push(html("<td class=\"stream-clients\">", escapeHtml(formatClientCount(s)), "</td>"));
    markup.push(html("<td class=\"stream-health\">", renderHealthCellContent(s), "</td>"));

    // Stop stream ends the row, a quiet button of its own action, so a press on it asks before it stops the stream and never opens the row's details.
    markup.push(html("<td class=\"stream-stop\"><button type=\"button\" class=\"btn-icon btn-icon-stop\" ", actionAttribute("click", ACTIONS.stopStream),
      " data-stream-id=\"", safeId, "\" ", STREAM_CONTROL_ATTRIBUTE, "=\"stop\" aria-label=\"", escapeHtml("Stop " + streamChannelText(s)),
      "\" title=\"Stop stream\"></button></td>"));
    markup.push(html("</tr>"));

    if(isExpanded) {

      markup.push(html("<tr id=\"stream-details-", safeId, "\" class=\"stream-details\" data-id=\"", safeId, "\">"));
      markup.push(html("<td colspan=\"", STREAMS_COLUMNS, "\">"));
      markup.push(html("<div class=\"details-content\">"));
      markup.push(html("<div class=\"details-header\">"));

      // The source the stream plays from leads its URL in words, so a screen that cannot hover over the row's source icon still names it once the row opens.
      markup.push(html("<div class=\"details-url\">", played ? html("<strong>Source:</strong> ", escapeHtml(played.label), " · ") : "", escapeHtml(s.url), "</div>"));
      markup.push(html("<div class=\"details-started\">", renderDetailStarted(s), "</div>"));
      markup.push(html("</div>"));
      markup.push(html("<div class=\"details-metrics\">"));
      markup.push(html("<div class=\"details-codec\">", renderDetailCodec(s), "</div>"));
      markup.push(html("<div class=\"details-issue\">", renderDetailIssue(s), "</div>"));
      markup.push(html("<div class=\"details-recovery\">", renderDetailRecovery(s), "</div>"));
      markup.push(html("<div class=\"details-memory\">", renderDetailMemory(s), "</div>"));
      markup.push(html("</div>"));

      // The sources tried, once more than one was: each attempt as it settled, the time with its seconds, the source's icon and label, and the phrase its failure
      // reads or how long the one that played took to tune. A stream that tuned its first source has nothing to list beyond its source icon. The list is the
      // stream's record of its attempts as each status carries it, which the targeted row update leaves alone, so it is redrawn by the full render a change of its
      // source or fallback line brings.
      const attempts = s.sourceAttempts ?? [];

      if(attempts.length > 1) {

        markup.push(html("<div class=\"details-sources\"><strong>Sources tried:</strong>"));

        for(const attempt of attempts) {

          const outcome = attempt.phrase ?? ("tuned in " + formatDuration(attempt.durationMs, "ms", PAGE_DURATIONS));

          markup.push(html("<div class=\"details-source\">", escapeHtml(formatTime(new Date(attempt.settledAt).toISOString(), true)), " ",
            ctx.externals.serviceIconHtml({ domain: attempt.icon.domain, eager: true, iconUrl: attempt.icon.iconUrl ?? "", name: attempt.label, small: true }),
            escapeHtml(attempt.label + " " + outcome + "."), "</div>"));
        }

        markup.push(html("</div>"));
      }

      markup.push(html("</div>"));
      markup.push(html("</td></tr>"));
    }
  }

  placeMarkup(tbody, joinMarkup(markup));

  const row = (active && focusedStream) ? Array.from(tbody.querySelectorAll(".stream-row")).find((each) => each.getAttribute("data-stream-id") === focusedStream) :
    undefined;

  if(active && row) {

    findCounterpart(active, { mark: STREAM_CONTROL_ATTRIBUTE, within: [row] })?.focus({ preventScroll: true });
  }
}

// Targeted update for a single stream row. Updates only the cells that change between health ticks (health badge, show name, client count, row tint, and detail
// panel metrics if expanded). Leaves the logo, channel name, and native/hardware badge in the stream-info cell untouched so image elements are never destroyed
// and recreated, and the running time to the tick. Falls back to a full table render if the row does not exist yet (e.g., race between streamAdded and
// streamHealthChanged).
function updateStreamRow(s: StreamView, ctx: HandlerContext): void {

  const row = ctx.document.querySelector<HTMLElement>(".stream-row[data-id=\"" + String(s.id) + "\"]");

  if(!row) {

    scheduleTableRender(ctx);

    return;
  }

  row.setAttribute(HEALTH_ATTRIBUTE, s.health);

  const healthCell = row.querySelector(".stream-health");

  if(healthCell) {

    placeMarkup(healthCell, renderHealthCellContent(s));
  }

  const showCell = row.querySelector(".stream-show");

  if(showCell) {

    showCell.textContent = s.showName ?? "";
  }

  const clientsCell = row.querySelector(".stream-clients");

  if(clientsCell) {

    clientsCell.textContent = formatClientCount(s);
  }

  if(ctx.state.expandedStreams[s.id]) {

    const detailRow = ctx.document.querySelector(".stream-details[data-id=\"" + String(s.id) + "\"]");

    if(detailRow) {

      const issueEl = detailRow.querySelector(".details-issue");

      if(issueEl) {

        placeMarkup(issueEl, renderDetailIssue(s));
      }

      const recoveryEl = detailRow.querySelector(".details-recovery");

      if(recoveryEl) {

        placeMarkup(recoveryEl, renderDetailRecovery(s));
      }

      const memoryEl = detailRow.querySelector(".details-memory");

      if(memoryEl) {

        placeMarkup(memoryEl, renderDetailMemory(s));
      }

      const codecEl = detailRow.querySelector(".details-codec");

      if(codecEl) {

        placeMarkup(codecEl, renderDetailCodec(s));
      }

      const startedEl = detailRow.querySelector(".details-started");

      if(startedEl) {

        placeMarkup(startedEl, renderDetailStarted(s));
      }
    }
  }
}

// Toggle the expanded/collapsed state of a stream's detail panel. Triggered by the project-wide action dispatcher via data-click-action on the table row.
function toggleStreamDetails(id: number | string, ctx: HandlerContext): void {

  ctx.state.expandedStreams[id] = !ctx.state.expandedStreams[id];
  renderStreamsTable(ctx);
}

// Refresh all stream-duration cells, each stream's record counted on through countHeardSeconds at one instant for the pass, so the cells tick between statuses.
// Also schedules a popover refresh so the popover's duration column ticks alongside the table, and counts the Overview's running time on.
function updateDurations(ctx: HandlerContext): void {

  const now = Date.now();

  for(const [ id, s ] of Object.entries(ctx.state.streamData)) {

    const el = ctx.document.getElementById("duration-" + id);

    if(el) {

      el.textContent = formatDuration(runningSeconds(s, now), "s", PAGE_DURATIONS);
    }
  }

  schedulePopoverRender(ctx);
  tickOverview(ctx.document, ctx.state.uptime);
}

/* Write the login alert's view into its places: the header badge's text, the badge menu's rows, the Overview's lines and each Services tab row's login button,
 * which the view carries for every sign-in record. Every string is the server's render, so nothing here composes a row, and the badge's container hides by CSS
 * while the badge is empty, so nothing here toggles visibility. The badge names its menu only while it names a service, so no press opens an empty menu, and a
 * view that empties the badge while the menu is open closes the dropdowns: the view empties on a login, a dismissal or a list change, and an emptied menu must
 * not stand open. Each service in the menu and the lines arrives as a service display span with no icon drawn yet, on every snapshot and every event alike, so
 * the shared service-display pass runs once the strings are written and draws each icon as it draws the Sources cell's.
 */
function applyLoginAlert(view: LoginAlertView, ctx: HandlerContext): void {

  const badge = ctx.document.getElementById("login-alert-badge");
  const menu = ctx.document.getElementById(LOGIN_ALERT_MENU);
  const lines = ctx.document.getElementById("login-alert-lines");

  nameBadgeMenu({ badge, ctx, menuId: LOGIN_ALERT_MENU, named: Boolean(view.badge), words: view.badge });

  if(menu) {

    placeMarkup(menu, view.menu);
  }

  if(lines) {

    placeMarkup(lines, view.lines);
  }

  const lastCount = ctx.state.loginCount;

  // The Overview's status line counts the lines with Needs attention's other rows, so it follows the view.
  ctx.state.loginCount = view.count;
  renderOverview(ctx.document, overviewReadings(ctx));

  /* A view naming more services than the view before it speaks the badge's words on the badge, so a person who cannot see the bar hears that a login a tune needs
   * has lapsed. The first view after a load says nothing, because the page opened on the alert it shows, and the count outlives a dropped stream, so the snapshot
   * a reconnect opens on speaks only for a service that joined the alert during the drop. A lapse a login check reports is heard twice by design, its toast
   * naming the service and the badge the count.
   */
  if(badge && (lastCount !== null) && (view.count > lastCount)) {

    ctx.externals.announce(badge, { words: view.badge });
  }

  // Each Services tab row's login button takes its new render, and a button whose render is unchanged stays as it is. The render is parsed before it is
  // compared, because the page writes markup back in its own form. A button that held the focus as its own login's change replaced it hands the focus to its
  // replacement, as when the login box closes back onto the button that started it and the login then turns it green.
  for(const place of ctx.document.querySelectorAll("[data-service-login]")) {

    const render = view.serviceLogins[place.getAttribute("data-service-login") ?? ""];
    const next = parseMarkup(ctx.document, render ?? html()).firstElementChild;

    if(next && (place.outerHTML !== next.outerHTML)) {

      const focused = place.contains(ctx.document.activeElement);

      place.replaceWith(next);

      if(focused) {

        next.querySelector<HTMLElement>("button")?.focus();
      }
    }
  }

  ctx.externals.processServiceDisplays();
}

// SSE handlers. Each takes an event's data, which the status display's start-up reads as its wire type, and the HandlerContext; the handlers themselves are
// pure logic. Channel row state is owned by the server - every reactive update arrives as a channelUpdate patch and is applied via channelTable.applyPatch.

// Snapshot handler. Replaces all client state with the snapshot's contents, every stream's record stamped with the one instant the page heard the snapshot,
// which countHeardSeconds counts each running time on from, marks the stream count known and re-renders everything, brings the restart dialog up to the streams
// it names, then applies the optional channel table patch and login alert view, reconciles the login check pop-ups through reconcileLoginChecks, and writes the
// Overview's live cards from the facts it carries.
function handleSnapshot(data: SnapshotView, ctx: HandlerContext): void {

  const heardAt = Date.now();

  noteSystemStatus(data.system, ctx);
  ctx.state.overviewFacts = data.overviewFacts ?? ctx.state.overviewFacts;
  ctx.state.streamData = Object.fromEntries(data.streams.map((stream) => [ stream.id, { ...stream, heardAt } ]));
  ctx.state.streamsKnown = true;
  updateSystemStatus(ctx);
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);

  // The snapshot names every stream running, so a restart waiting in its dialog while the count was unknown, before the first snapshot or across a lost stream,
  // starts once the snapshot shows none.
  ctx.externals.updateRestartDialogStatus();

  // Channel table catch-up. The server includes a patch covering any rows whose state may have changed during the SSE disconnect gap; routing it through the
  // same applyPatch primitive as live channelUpdate events keeps presentation logic in one place.
  if(data.channelPatch !== undefined) {

    ctx.externals.channelTable.applyPatch(data.channelPatch);
  }

  // Login alert catch-up. The view is written whole, as a loginAlert event's is, so a page that reconnects shows the alert as it stands.
  if(data.loginAlert !== undefined) {

    applyLoginAlert(data.loginAlert, ctx);
  }

  // Login check catch-up. A loginCheck event sent while the page was away never reaches it, so its held pop-ups are reconciled against the checks still running.
  if(data.loginChecks !== undefined) {

    reconcileLoginChecks(data.loginChecks, ctx);
  }

  renderOverview(ctx.document, overviewReadings(ctx));
}

// streamAdded handler. Inserts the new stream into streamData with the instant the page heard it, which countHeardSeconds counts its running time on from, and
// triggers a full table render plus popover refresh.
function handleStreamAdded(data: StreamView, ctx: HandlerContext): void {

  ctx.state.streamData[data.id] = { ...data, heardAt: Date.now() };
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);
}

// streamRemoved handler. Drops the stream from streamData and expandedStreams, re-renders, and brings the restart dialog up to the streams still running, so a
// restart waiting for the last stream to end starts once it has.
function handleStreamRemoved(data: StreamRemoval, ctx: HandlerContext): void {

  // Each record is keyed by the stream id, which it may or may not hold, so each delete tolerates either. A Map or a record of optional values would change the
  // data shape or leave entries Object.values would still iterate.
  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- A stream id is a key the record may hold, and the delete tolerates one it does not.
  delete ctx.state.streamData[data.id];
  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete -- The same id keys the details the page holds expanded.
  delete ctx.state.expandedStreams[data.id];
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);
  ctx.externals.updateRestartDialogStatus();
}

// streamHealthChanged handler. Replaces the stream's record, stamped with the instant the page heard the status, which countHeardSeconds counts its running time
// on from, and chooses between a targeted row update (cheap, image-preserving) and a full table render (structural change). Also schedules a popover refresh so
// the duration/badge columns tick.
function handleStreamHealthChanged(data: StreamView, ctx: HandlerContext): void {

  const prev = ctx.state.streamData[data.id];

  if(!prev) {

    return;
  }

  // The fields compared below are drawn in the stream-info cell (the channel text, the source and fallback lines, the logo, and the native or hardware badge with
  // its codec label), which updateStreamRow's targeted-update path does not touch, so a change to any of them requires the full table rebuild rather than the cheap
  // per-cell update. The channel text and the source lines are compared as drawn rather than field by field, so a URL change that resolves to the same text keeps
  // the cheap path and the logo images, and so does an unchanged list of the sources tried, which every event carries as a fresh array.
  const structuralChange = (streamChannelText(prev) !== streamChannelText(data)) || (streamSourceText(prev) !== streamSourceText(data)) ||
    (streamFallbackText(prev) !== streamFallbackText(data)) || (prev.logoUrl !== data.logoUrl) ||
    (prev.streamingMode !== data.streamingMode) || (prev.hardwareAccelerated !== data.hardwareAccelerated) || (prev.captureCodec !== data.captureCodec);

  ctx.state.streamData[data.id] = { ...data, heardAt: Date.now() };

  if(structuralChange) {

    scheduleTableRender(ctx);
  } else {

    updateStreamRow(data, ctx);
  }

  schedulePopoverRender(ctx);
}

// systemStatusChanged handler. Replaces systemData and the uptime the Overview counts on from, and refreshes the header and the Overview's live cards.
function handleSystemStatusChanged(data: SystemView, ctx: HandlerContext): void {

  noteSystemStatus(data, ctx);
  updateSystemStatus(ctx);
  renderOverview(ctx.document, overviewReadings(ctx));
}

// overviewFacts handler. Replaces the Overview's facts and writes its live cards from them.
function handleOverviewFacts(data: OverviewFacts, ctx: HandlerContext): void {

  ctx.state.overviewFacts = data;
  renderOverview(ctx.document, overviewReadings(ctx));
}

// channelUpdate handler. Forwards the patch to the kit's channel table, which applies whichever of its fields a patch carries.
function handleChannelUpdate(data: ChannelPatch, ctx: HandlerContext): void {

  ctx.externals.channelTable.applyPatch(data);
}

// loginAlert handler. Writes the view the server rendered for a change to the login alert into its places.
function handleLoginAlert(data: LoginAlertView, ctx: HandlerContext): void {

  applyLoginAlert(data, ctx);
}

/* loginCheck handler. Shows the pop-up the server rendered for a login check, reading the check's state and never the pop-up's type. Checking shows with no
 * auto-dismiss and is held by its service, and whatever the service's next view is, a result or a second Checking, dismisses the held pop-up before showing its
 * own, so a check's result replaces its Checking. A result shows at its type's own duration, and alone when no Checking is held: a check answered before it
 * started, confirmed by a read made since its request, or unconfirmed because its request or its turn found no browser or an impaired one, and the re-attempt's
 * result for a check that could not confirm its login. Only a service's newest check answers: once a newer check of the service is requested, an older one
 * sends nothing more, so a Checking it left stays held until the newer check's next view dismisses it.
 */
function handleLoginCheck(data: LoginCheckView, ctx: HandlerContext): void {

  const held = ctx.state.loginCheckToasts.get(data.service);

  if(held) {

    ctx.externals.dismissToast(held);
    ctx.state.loginCheckToasts.delete(data.service);
  }

  if(data.state === "checking") {

    const toast = ctx.externals.showToast(data.message, { busy: true, type: data.type });

    if(toast) {

      ctx.state.loginCheckToasts.set(data.service, toast);
    }
  } else {

    ctx.externals.showToast(data.message, { type: data.type });
  }

  // The Browse window's login card follows the check as well, handed every view once its pop-up is shown, so a Checking the reconcile shows reaches the card
  // the same way a live one does.
  ctx.externals.updateBrowseLoginCard(data);
}

/* Reconciles the login check pop-ups the client holds with the checks a connecting page's snapshot lists in progress. A held pop-up whose service the list
 * leaves out belongs to a check that ended while the page was away, so it is dismissed, its hold dropped and the Browse window's login card told the check
 * ended, and a listed check whose service holds nothing shows its Checking through handleLoginCheck, the one place a pop-up is shown and held. The reconcile
 * reads the client's holds rather than the pop-ups on screen, so a Checking the user closed stays closed while its check runs.
 */
function reconcileLoginChecks(views: readonly LoginCheckView[], ctx: HandlerContext): void {

  const listed = new Set(views.map((view) => view.service));

  for(const [ service, toast ] of ctx.state.loginCheckToasts) {

    if(!listed.has(service)) {

      ctx.externals.dismissToast(toast);
      ctx.state.loginCheckToasts.delete(service);

      // The check's verdict never reached the page, so a login card showing the check's Checking would keep it, with neither of the card's buttons, until the
      // user closed the window or went back. Told the check ended, the card reads its service again and shows the server's answer, and with the hold dropped
      // this runs once per check.
      ctx.externals.updateBrowseLoginCard({ service, state: "ended" });
    }
  }

  for(const view of views) {

    if(!ctx.state.loginCheckToasts.has(view.service)) {

      handleLoginCheck(view, ctx);
    }
  }
}

// onerror handler for the EventSource. Replaces the system-health badge with an offline-color dot and "Updates paused" label, and the health panel's line with
// the same state, so operators see the connection problem immediately, and marks the stream count unknown, since a stream that starts or ends while the status
// stream is down goes unseen until the next snapshot. The last status and login view stand, so the reconnect's snapshot is read against them.
function handleSseError(ctx: HandlerContext): void {

  ctx.state.streamsKnown = false;
  writeBrowserHealth(PAGE_STATES.paused, html(" ", escapeHtml(PAGE_STATES.paused.name)), ctx);
}

// The header's controls, each the handler of an action the status display's start-up registers, and its lifecycle helpers, which the start-up calls. The
// header's menus are popovers their buttons invoke, so the stream list's rows are drawn as it shows, through the hook the start-up registers for it.

// Copy an address Connect a player offers to the clipboard, the one its Copy button names. Triggered by the project-wide action dispatcher via data-click-action
// on each Copy button and on Get started's Copy playlist URL.
function copyOverviewAddress(name: string, ctx: HandlerContext): void {

  const address = isOverviewAddress(name) ? OVERVIEW_ADDRESSES[name] : null;
  const element = address ? ctx.document.getElementById(address.id) : null;

  if(address && element) {

    void ctx.externals.copyToClipboard(element.textContent, address.copied);
  }
}

// visibilitychange handler. When the page returns from being hidden for more than 30 seconds, reconnect the SSE stream and re-activate the current tab so the
// logs stream reconnects naturally through its existing tabactivated listener. The reconnect callback is supplied by the status display's start-up, which owns
// the EventSource.
function handleVisibilityChange(ctx: HandlerContext, reconnect: () => void): void {

  if(ctx.document.hidden) {

    ctx.state.hiddenSince = Date.now();
  } else if((ctx.state.hiddenSince > 0) && ((Date.now() - ctx.state.hiddenSince) > 30000)) {

    ctx.state.hiddenSince = 0;
    reconnect();

    const activeTab = selectedTab(MAIN_TAB_GROUP, ctx.document.documentElement);

    if(activeTab) {

      announceTabActivated(ctx.document, activeTab);
    }
  } else {

    ctx.state.hiddenSince = 0;
  }
}

// Initialize hover-emulating tooltips for devices whose primary input cannot hover (iPadOS Safari). A single shared tooltip element is positioned via
// getBoundingClientRect on hover and hidden on leave. It is a manual popover shown anew at each hover, which puts it on top of the top layer, so it stands above a
// dialog or a menu opened since its last show, a source row's Settings inside the channel editor among the buttons it names. The page's signal owns the document's
// listeners.
function initIPadTooltips(ctx: HandlerContext, signal: AbortSignal): void {

  if(!window.matchMedia("(hover: none)").matches) {

    return;
  }

  const tip = ctx.document.createElement("div");

  tip.className = "btn-icon-tooltip";
  tip.setAttribute("popover", "manual");
  ctx.document.body.append(tip);
  ctx.document.addEventListener("mouseenter", (e: MouseEvent): void => {

    const btn = (e.target instanceof Element) ? e.target.closest(".btn-icon[aria-label]") : null;

    if(!btn) {

      return;
    }

    const label = btn.getAttribute("title") ?? btn.getAttribute("aria-label");

    if(!label) {

      return;
    }

    const rect = btn.getBoundingClientRect();

    tip.textContent = label;
    tip.hidePopover();
    tip.showPopover();
    tip.classList.add("visible");
    tip.style.top = String(rect.bottom + 6 + (window.scrollY || 0)) + "px";
    tip.style.left = String(rect.left + (rect.width / 2) + (window.scrollX || 0)) + "px";
  }, { capture: true, signal });
  ctx.document.addEventListener("mouseleave", (e: MouseEvent): void => {

    const src = (e.target instanceof Element) ? e.target.closest(".btn-icon[aria-label]") : null;

    if(!src) {

      return;
    }

    const dest = (e.relatedTarget instanceof Element) ? e.relatedTarget.closest(".btn-icon[aria-label]") : null;

    if(dest === src) {

      return;
    }

    tip.classList.remove("visible");
  }, { capture: true, signal });
}

// Each handler the status display's start-up wires, which the suite at test/e2e/dom-runtime/status-handlers-runtime.test.ts also calls over a context of its own.
export {

  applyLoginAlert,
  buildStreamPopoverContent,
  copyOverviewAddress,
  formatClientCount,
  formatAutoRecovery,
  formatBytes,
  formatClients,
  formatLastIssue,
  formatTime,
  getHealthBadge,
  getRecoveringLabel,
  handleChannelUpdate,
  handleLoginAlert,
  handleLoginCheck,
  handleOverviewFacts,
  handleSnapshot,
  handleSseError,
  handleStreamAdded,
  handleStreamHealthChanged,
  handleStreamRemoved,
  handleSystemStatusChanged,
  handleVisibilityChange,
  initIPadTooltips,
  reconcileLoginChecks,
  renderDetailCodec,
  renderDetailStarted,
  renderHealthCellContent,
  renderStreamsTable,
  schedulePopoverRender,
  scheduleTableRender,
  streamChannelText,
  toggleStreamDetails,
  updateDurations,
  updateStreamPopover,
  updateStreamRow,
  updateSystemStatus
};
