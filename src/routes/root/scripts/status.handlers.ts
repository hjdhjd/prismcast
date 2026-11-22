/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * status.handlers.ts: Pure handler logic for the PrismCast status display script.
 *
 * The architecture is ports-and-adapters with the same shape used across upgrade/, service/, utils/ffmpeg.ts, and the library's Clock port. Every formatter,
 * renderer, DOM mutator, SSE event handler, and lifecycle helper that the status display needs is defined here as a free-standing TypeScript function over a
 * HandlerContext.
 *
 *   - HandlerContext (this file) - the runtime-input port; the document, the mutable client state, and the window.*-resolved externals
 *   - ClientState (this file) - the mutable record of streamData / systemData / expandedStreams / staleness counters / rAF gates
 *   - ClientExternals (this file) - the readonly handle to sibling-script window.* APIs (channelTable, dropdowns, copyToClipboard, etc.)
 *   - HANDLER_CONSTANTS (this file) - the registry of script-side constants (health color CSS vars, label maps, row tints) emitted into the script body
 *   - HANDLER_FUNCTIONS (this file) - the registry of free-standing handler functions (formatters, renderers, DOM mutators, and SSE handlers) plus the imported
 *     functions shipped by their source, whose .toString() output is concatenated into the emitted script body
 *   - generateStatusScript (status.ts) - the boundary; the only place that builds strings, that wires window.*, and that constructs the EventSource
 *
 * Why this file exists. Free-standing handler functions are directly importable and callable from Node tests with synthetic context literals, which avoids the
 * happy-dom EventSource gap that would otherwise force every SSE behavior test to run inside a synthetic DOM. The IIFE shell in status.ts is a thin glue layer;
 * the test surface is this handler module.
 *
 * Single source of truth. Every function defined here is consumed twice - once by Node tests that import and call it directly, and once by the browser via
 * Function.prototype.toString() concatenation in generateStatusScript(). The TypeScript function IS the source; there is no parallel hand-mirrored implementation
 * to drift away from it. The constraint this places on function bodies is that they may reference only their parameters, browser globals (document, JSON, Date,
 * Math, URL, Object, Number, requestAnimationFrame, setInterval, EventSource, window, CustomEvent, and escapeHtml - the shared client-escape SSOT installed on
 * window by shared.ts, treated here as a platform-like global), sibling functions that are also emitted, or a registered constant by its TS-side identifier, since
 * the constants are emitted via JSON.stringify ahead of the function bodies. What a body may never reference is an import binding, any other module-scope variable,
 * or a Node-only API: only the function bodies ship to the browser, so a binding they close over here simply does not exist there. The exceptions are the import
 * bindings the script declares under their own names: an imported function the registry ships under its own name, which a body may call because the browser holds
 * it by that name, its own body bound by the same rule, and an imported constant the constant registry emits under its exported name, which a body may read for
 * the same reason. A registered constant's VALUE, by contrast, may be assembled from an import - it crosses as JSON rather than as a binding, which is why the
 * module imports the shared resolution labels and capture-surface reason labels.
 */
import { BITRATE_MODE_LABELS, BITS_PER_MEGABIT, RESOLUTION_LABELS, formatCaptureRate, formatMegabits, serializeAttrs } from "../../../utils/index.ts";
import { HARDWARE_ACCELERATION_GLYPH, HARDWARE_ACCELERATION_TITLE, formatCaptureCodecLabel } from "../../../streaming/codec.ts";
import type { LoginAlertView, LoginCheckView } from "../loginAlert.ts";
import { CAPTURE_SURFACE_REASON_LABELS } from "../../../config/captureSurface.ts";
import { MAIN_TAB_GROUP } from "../tabGroups.ts";
import type { RenderedSystemStatus } from "../../../streaming/statusEmitter.ts";
import { generateBadge } from "../../components.ts";

/**
 * The shape of a single stream as carried over the SSE wire and stored in the client state. This is the script-side projection - only the fields the renderers
 * and handlers actually read are declared. The server-side statusEmitter payload is richer; the script consumes a subset.
 */
export interface StreamSummary {

  readonly captureBitrate?: number;
  readonly captureBitrateMode?: "constant" | "variable";
  readonly captureCodec?: string;
  readonly captureFrameRate?: number;
  readonly captureResolution?: string;
  readonly captureSurfaceReason?: string;
  readonly channel?: string | null;
  readonly clientCount: number;
  readonly clients: readonly { readonly count: number; readonly type: string }[];
  readonly duration: number;
  readonly escalationLevel?: number;
  readonly hardwareAccelerated?: boolean;
  readonly health: "buffering" | "error" | "healthy" | "recovering" | "stalled";
  readonly id: number | string;
  readonly lastIssueTime?: string;
  readonly lastIssueType?: string;
  readonly logoUrl?: string;
  readonly memoryBytes: number;
  readonly nativeBandwidth?: number;
  readonly nativeResolution?: string;
  readonly pageReloadsInWindow: number;
  readonly recoveryAttempts: number;
  readonly serviceName?: string;
  readonly showName?: string;
  readonly siteIcon?: { readonly domain: string; readonly iconUrl?: string };
  readonly sourceAttempts?: readonly { readonly failedMidStream?: true; readonly failover?: true; readonly icon: { readonly domain: string; readonly iconUrl?: string };
    readonly label: string; readonly phrase: string | null; readonly settledAt: number; readonly startedAt: number; }[];
  readonly sourceFrameRate?: number;
  readonly sourceResolution?: string;
  readonly startTime: string;
  readonly streamingMode?: "capture" | "native";
  readonly url: string;
}

/**
 * The shape of the system-status payload (snapshot.system and systemStatusChanged events) as the page header renders it. It is the server's RenderedSystemStatus,
 * the one statement of what the header renders, which the status dedupe compares, so a field the header starts rendering joins the dedupe's comparison by
 * joining that type. The import is type-only and erased before the script ships.
 */
export type SystemSummary = RenderedSystemStatus;

/**
 * The shape of the snapshot SSE payload. snapshot is the only event that delivers the full state in one message; subsequent events are deltas. The channel
 * table catch-up patch is opaque at this layer - the server composes it via buildSnapshotChannelPatch and the client routes it through channelTable.applyPatch
 * without inspecting its shape. The login alert's view is the server's render as well, which the client writes into its places, its strings whole and each
 * login button that changed, and so are the Checking views of the login checks in progress, which the client reconciles its held pop-ups against. Each is
 * optional, and a snapshot without one leaves what it would have written as it stands.
 */
export interface SnapshotPayload {

  readonly channelPatch?: unknown;
  readonly loginAlert?: LoginAlertView;
  readonly loginChecks?: readonly LoginCheckView[];
  readonly streams: readonly StreamSummary[];
  readonly system: SystemSummary;
}

/**
 * The shape of the streamRemoved SSE payload. Just the id.
 */
export interface StreamRemovedPayload {

  readonly id: number | string;
}

/**
 * What the Browse window's login card hears about a login check: each view the check sends, or word that a check whose Checking the page held ended while the
 * page was away, its verdict never reaching the page. The state field tells them apart, so the card's one switch handles every kind.
 */
export type BrowseLoginCardUpdate = LoginCheckView | { readonly service: string; readonly state: "ended" };

/**
 * Mutable client state. The IIFE shell constructs one of these at startup; every handler reads and writes it via ctx.state. Handlers mutate ctx.state fields
 * directly; mutation methods would add no value over field assignment.
 */
export interface ClientState {

  expandedStreams: Record<string, boolean>;
  hiddenSince: number;
  lastStatusEventTime: number;
  loginCheckToasts: Map<string, HTMLElement>;
  popoverRenderPending: boolean;
  streamData: Record<string, StreamSummary>;
  systemData: SystemSummary | null;
  tableRenderPending: boolean;
}

/**
 * Readonly handle to sibling-script window.* APIs. Resolved at IIFE construction time; tests pass stub literals. The optional hooks, config.ts's
 * updateRestartDialogStatus, which advances its restart dialog, and channels.ts's updateBrowseLoginCard, which moves the Browse window's login card through a
 * login check, are each read via a getter in the IIFE because those scripts load before status.ts's, so each function is already registered by the time this
 * script runs; the typeof guard behind each getter is defensive in case that load order ever changes.
 *
 * What belongs here versus a bare global: ClientExternals holds the collaborators tests need to stub or observe - the channelTable patch sink, the channelDisplayHtml
 * renderer (asserted for delegation), dropdowns.close and dropdowns.setOpener, which records the control a menu's close gives the focus back to, copyToClipboard,
 * showToast and dismissToast, through which shared.ts's one toast owner shows and dismisses every pop-up, processServiceDisplays, shared.ts's one pass that draws
 * each service display span's icon, and the optional hooks named above. The shared client-escape SSOT (window.escapeHtml, installed by shared.ts) is deliberately
 * NOT here: it is a pure, stateless primitive that is always used for real, never stubbed, and it is needed by the pure formatters below (renderDetailCodec,
 * formatLastIssue, formatClients) which take only their StreamSummary - threading a context into them just to reach an escaper would violate the "pure
 * formatters, literal inputs, no externals plumbing" rule. So escapeHtml is referenced as a bare browser global, exactly like Date, Math, and
 * requestAnimationFrame; production resolves it to window.escapeHtml and the test seeds globalThis.escapeHtml. This keeps one access path for the escaper across
 * both renderers and formatters.
 */
export interface ClientExternals {

  readonly channelDisplayHtml: (logoUrl: string | undefined, name: string, logoClass: string, textClass: string) => string;
  readonly channelTable: { readonly applyPatch: (patch: unknown) => void };
  readonly copyToClipboard: (text: string, message: string) => void;
  readonly dismissToast: (toast: HTMLElement) => void;
  readonly dropdowns: { readonly close: () => void; readonly setOpener: (menu: HTMLElement, opener: () => HTMLElement | null) => void };
  readonly processServiceDisplays: () => void;
  readonly serviceIconHtml: (domain: string, name: string, iconClass: string, textClass: string, mode: string, iconUrl: string,
    options?: { readonly eager?: boolean; readonly label?: string }) => string;
  readonly showToast: (message: string, type: "error" | "info" | "success" | "warning", duration?: number) => HTMLElement | null;
  readonly updateBrowseLoginCard: ((update: BrowseLoginCardUpdate) => void) | undefined;
  readonly updateRestartDialogStatus: (() => void) | undefined;
}

/**
 * The runtime-input port every handler consumes. document is the DOM; state is the mutable record; externals are the sibling-script window.* APIs. Decision
 * logic is a pure function of this shape - production wires it inside the IIFE (constructed by generateStatusScript), tests pass a context literal.
 */
export interface HandlerContext {

  readonly document: Document;
  readonly externals: ClientExternals;
  readonly state: ClientState;
}

/**
 * Builds an empty client state. This is the test-fixture seed; the production IIFE in status.ts does NOT call it - it constructs the initial state as an inline
 * object literal whose shape must be kept in sync with this function by hand (the two are parallel definitions, not a shared call). Defaults to "no streams, no
 * system data, no login check pop-ups held, watchdog timestamps zeroed, rAF gates open." lastStatusEventTime is zeroed here; the IIFE sets it to Date.now()
 * directly in its own literal right before opening the EventSource so the staleness watchdog has a meaningful baseline. Tests that exercise the watchdog seed it
 * explicitly.
 */
export function createInitialState(): ClientState {

  return {

    expandedStreams: {},
    hiddenSince: 0,
    lastStatusEventTime: 0,
    loginCheckToasts: new Map(),
    popoverRenderPending: false,
    streamData: {},
    systemData: null,
    tableRenderPending: false
  };
}

// CSS-variable-backed color tokens for the health-state badge dot. The recovering/stalled/etc. literals are the health-state values the server emits. Typed as a wide
// string-record so script-side handlers can index by any health value with a `?? fallback` pattern (consistent with how the other lookup tables below are
// structured).
const healthColorVars: Record<string, string> = {

  buffering: "var(--stream-buffering)",
  error: "var(--stream-error)",
  healthy: "var(--stream-healthy)",
  recovering: "var(--stream-recovering)",
  stalled: "var(--stream-stalled)"
};

// Static labels for each top-level health state. The recovering state delegates to getRecoveringLabel which dispatches on the escalation level.
const healthLabels: Record<string, string> = {

  buffering: "Buffering",
  error: "Error",
  healthy: "Healthy",
  stalled: "Stalled"
};

/* Capture-surface reason labels for the detail row's capture suffix, taken from the shared map so the status page and the "Streaming..." log put a reason in the
 * same words. The binding is a string record because the reason crosses the wire as a string the renderer indexes with a fallback.
 */
const captureSurfaceReasonLabels: Record<string, string> = CAPTURE_SURFACE_REASON_LABELS;

// Client-type display labels for the detail row's client breakdown. Hoisted to module scope so formatClients does not reallocate the map on every render.
const clientTypeLabels: Record<string, string> = {

  hls: "HLS",
  mpegts: "MPEG-TS"
};

/* Resolution display labels, taken from the shared map so a resolution renders under the same name everywhere it is shown. The camelCase alias is the script-side
 * identifier: a HANDLER_CONSTANTS name is what the emitted script declares and what the handler bodies reference, and those names follow the client's own
 * convention rather than the utility module's. A constant a shipped body references by its own exported name, as the codec module's label composer reads
 * HARDWARE_ACCELERATION_GLYPH, is emitted under that name instead, and the bodies here read it by the same name.
 */
const resolutionLabels: Record<string, string> = RESOLUTION_LABELS;

// Row background tints keyed by health state. Module-scope constant so renderStreamsTable reads from a single shared map instead of allocating a fresh object
// for every stream row. Consistent with clientTypeLabels above - accessed inline at the call site, no wrapper helper.
const rowTints: Record<string, string> = {

  buffering: "var(--stream-tint-buffering)",
  error: "var(--stream-tint-error)",
  healthy: "transparent",
  recovering: "var(--stream-tint-recovering)",
  stalled: "var(--stream-tint-stalled)"
};

/**
 * The script-side constant registry. generateStatusScript() emits each entry as `const NAME = <JSON.stringify(value)>;`. Naming is the IIFE-side identifier
 * (matches the closure references inside the function bodies below). Adding a new constant means appending here and using its name in handler bodies; nothing
 * else changes.
 */
export const HANDLER_CONSTANTS: readonly { readonly name: string; readonly value: unknown }[] = [

  { name: "BITRATE_MODE_LABELS", value: BITRATE_MODE_LABELS },
  { name: "BITS_PER_MEGABIT", value: BITS_PER_MEGABIT },
  { name: "HARDWARE_ACCELERATION_GLYPH", value: HARDWARE_ACCELERATION_GLYPH },
  { name: "HARDWARE_ACCELERATION_TITLE", value: HARDWARE_ACCELERATION_TITLE },
  { name: "MAIN_TAB_GROUP", value: MAIN_TAB_GROUP },
  { name: "captureSurfaceReasonLabels", value: captureSurfaceReasonLabels },
  { name: "clientTypeLabels", value: clientTypeLabels },
  { name: "healthColorVars", value: healthColorVars },
  { name: "healthLabels", value: healthLabels },
  { name: "resolutionLabels", value: RESOLUTION_LABELS },
  { name: "rowTints", value: rowTints }
];

/* Ambient declaration for the shared client-escape SSOT. escapeHtml is installed on window by shared.ts and referenced here as a bare global (see the ClientExternals
 * doc above for why it is a global rather than a context port). This declaration gives TypeScript its type without an import - an import binding would be undefined in
 * the browser, since only the function bodies ship there via .toString(). Production resolves the bare reference to window.escapeHtml; the DOM-runtime test seeds
 * globalThis.escapeHtml. It is scoped to this module deliberately: the global exists only in the browser client, never in server code.
 */
declare const escapeHtml: (value: string) => string;

// Pure formatters. Free of DOM and free of state; only depend on their parameters. Tests call them directly with literal inputs.

// Format a duration in seconds to a human-readable label. Threshold ladder: <60s -> seconds, <3600s -> minutes+seconds, otherwise hours+minutes.
function formatDuration(seconds: number): string {

  if(seconds < 60) {

    return String(seconds) + "s";
  }

  if(seconds < 3600) {

    return String(Math.floor(seconds / 60)) + "m " + String(seconds % 60) + "s";
  }

  const h = Math.floor(seconds / 3600);
  const m = Math.floor((seconds % 3600) / 60);

  return String(h) + "h " + String(m) + "m";
}

// Format a byte count to a human-readable label. KB/MB are 1024-based. Used for the per-stream segment-buffer memory line.
function formatBytes(bytes: number): string {

  if(bytes === 0) {

    return "0 B";
  }

  if(bytes < 1024) {

    return String(bytes) + " B";
  }

  if(bytes < 1048576) {

    return (bytes / 1024).toFixed(1) + " KB";
  }

  return (bytes / 1048576).toFixed(1) + " MB";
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

  hours = hours % 12;
  hours = hours ? hours : 12;

  let timeStr = String(hours) + ":" + (minutes < 10 ? "0" : "") + String(minutes) + (withSeconds ? (":" + (seconds < 10 ? "0" : "") + String(seconds)) : "") + " " +
    ampm;

  if(date.toDateString() !== now.toDateString()) {

    const months = [ "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec" ];

    timeStr = String(months[date.getMonth()]) + " " + String(date.getDate()) + ", " + timeStr;
  }

  return timeStr;
}

// Format a timestamp as "N {unit}s ago" relative to now.
function formatTimeAgo(ts: number): string {

  const seconds = Math.floor((Date.now() - ts) / 1000);

  if(seconds < 60) {

    return "just now";
  }

  const minutes = Math.floor(seconds / 60);

  if(minutes < 60) {

    return String(minutes) + (minutes === 1 ? " minute ago" : " minutes ago");
  }

  const hours = Math.floor(minutes / 60);

  if(hours < 24) {

    return String(hours) + (hours === 1 ? " hour ago" : " hours ago");
  }

  const days = Math.floor(hours / 24);

  return String(days) + (days === 1 ? " day ago" : " days ago");
}

// Extract a concise display domain from a URL (last two hostname parts), returning an IP-literal host whole because an address has no registrable domain to
// shorten. Mirrors the server-side extractDomain() in utils/format.ts so the popover label and the table fallback agree on what "the domain" means. Uses the static
// URL.parse, which returns null on a malformed URL rather than throwing... this is the deliberate browser-side counterpart to the new URL() + try/catch shape used
// server-side, and it requires the target browser runtime to support URL.parse. The IP test is a dotted-quad shape check rather than the server's node:net isIP,
// which the browser has no access to; only the dotted-quad form needs it, since a bracketed IPv6 literal carries no dots and the part count already returns it
// whole. No registrable domain ends in a numeric label, so the shape check cannot claim a real domain.
function getDomain(url: string): string {

  const parsed = URL.parse(url);

  if(!parsed) {

    return url;
  }

  // The IPv4 literal shape URL.hostname yields: exactly four dot-separated numeric groups. The literal lives here rather than as a module constant because this
  // function reaches the browser through its own source text, where the module's constants do not exist.
  if(/^\d{1,3}(?:\.\d{1,3}){3}$/.test(parsed.hostname)) {

    return parsed.hostname;
  }

  const parts = parsed.hostname.split(".");

  return (parts.length > 2) ? parts.slice(-2).join(".") : parts.join(".");
}

// The text a stream is labeled with: its channel name, else its service name, else the concise domain of its URL. The chain uses || (not ??) so an empty channel
// or service name falls through to the domain, because the server emits an empty string while the channel is not yet identified. The stream-info cell and the
// streams popover draw it, and the health handler compares it to decide whether an event changes what that cell draws.
function streamChannelText(s: StreamSummary): string {

  return (s.channel ?? "") || (s.serviceName ?? "") || getDomain(s.url);
}

// The source a channel stream plays from: the attempt that played, since a stream that moves off a source mid-stream settles that source's row as failed. An
// ad-hoc stream tried no source, so it has none.
function findPlayedSource(s: StreamSummary): NonNullable<StreamSummary["sourceAttempts"]>[number] | undefined {

  return (s.sourceAttempts ?? []).find((attempt) => attempt.phrase === null);
}

// The words for the source a channel stream plays from: "via" its label, which the stream-info cell's source icon carries as its hover title and alternative
// text. An ad-hoc stream has none, and the health handler compares this text, as it compares the channel text, to decide whether an event changes that cell.
function streamSourceText(s: StreamSummary): string {

  const played = findPlayedSource(s);

  return played ? ("via " + played.label) : "";
}

// The fallback a channel stream's tune took, or the switch it made mid-stream, as its stream-info cell draws it. A stream that moved off a source mid-stream names
// the latest source it switched from, and why, in place of the fallback line. Otherwise the cell names the first source that failed before the first one played,
// and why: a failed row a failover walk began is marked, a candidate tried for a stream that played on, so it draws no line, and a stream that tuned its first
// source draws none. The sources list keeps every row. The health handler compares this text beside the source line.
function streamFallbackText(s: StreamSummary): string {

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

// Get health badge HTML using CSS variables for theme-aware colors.
function getHealthBadge(health: string, level: number): string {

  const label = (health === "recovering") ? getRecoveringLabel(level) : (healthLabels[health] ?? health);

  return "<span class=\"status-dot\" style=\"color: " + (healthColorVars[health] ?? "var(--text-muted)") + ";\">&#9679;</span> " +
    "<span style=\"color: var(--text-secondary);\">" + label + "</span>";
}

// Format the per-stream "last issue" line for the detail panel. Returns "None" for streams that have not yet hit a health event; otherwise an "{Issue} at {time}
// ({status})" form where status is "(recovered)" if currently healthy or "(recovering)" otherwise.
function formatLastIssue(s: StreamSummary): string {

  if(!s.lastIssueType || !s.lastIssueTime) {

    return "None";
  }

  const issueLabel = escapeHtml(s.lastIssueType.charAt(0).toUpperCase() + s.lastIssueType.slice(1));
  const timeStr = formatTime(new Date(s.lastIssueTime).toISOString());
  const status = (s.health === "healthy") ? " (recovered)" : " (recovering)";

  return issueLabel + " at " + timeStr + status;
}

// Format the per-stream "auto-recovery" line for the detail panel. "N/A" when no attempts have happened; otherwise a count and an optional page-reload tail.
function formatAutoRecovery(s: StreamSummary): string {

  const attempts = s.recoveryAttempts;
  const reloads = s.pageReloadsInWindow;

  if(attempts === 0) {

    return "N/A";
  }

  let str = String(attempts) + (attempts === 1 ? " attempt" : " attempts");

  if(reloads > 0) {

    str += ", " + String(reloads) + (reloads === 1 ? " page reload" : " page reloads");
  }

  return str;
}

// Format the client breakdown for the detail row. "None" when the stream has zero clients; otherwise "{count} {type}" entries joined by commas.
function formatClients(s: StreamSummary): string {

  if(s.clientCount === 0) {

    return "None";
  }

  const parts: string[] = [];

  for(const c of s.clients) {

    parts.push(String(c.count) + " " + (clientTypeLabels[c.type] ?? escapeHtml(c.type)));
  }

  return parts.join(", ");
}

// Health cell HTML: client-count indicator (when clients > 0) followed by the health badge. Shared between the full-table render and the targeted-row update so
// the two paths always produce identical health cells.
function renderHealthCellContent(s: StreamSummary): string {

  let clientIndicator = "";

  if(s.clientCount > 0) {

    const title = String(s.clientCount) + (s.clientCount !== 1 ? " clients" : " client");

    clientIndicator = "<span class=\"client-count\" title=\"" + title + "\">&#9673; " + String(s.clientCount) + "</span> ";
  }

  return clientIndicator + getHealthBadge(s.health, s.escalationLevel ?? 0);
}

/* Detail panel codec line: "{Codec}{rate}{fps} ({Mode}){suffix}". A capture stream's rate follows its codec after a comma once the status carries its video
 * bitrate and the mode its encoder resolved, composed as the log's "Streaming..." bracket composes them, and the frame rate its encoder settled on follows after
 * another comma once the capture's measurement of the page's rate has settled, its tooltip naming the rate the page delivers. A native stream's suffix carries
 * the variant's bandwidth and resolution, the rate formatted as the log's "Streaming..." line formats it so the page and the log read alike; a capture stream's
 * carries the page video's own resolution beside the size capture encodes at and why it has that size, so an operator can see a 720p source being captured at
 * 720p because the capture was fitted to it. Hardware-accelerated codecs prefix the lightning bolt; native HLS without a captureCodec fills "Native HLS" instead.
 */
function renderDetailCodec(s: StreamSummary): string {

  const codec = s.captureCodec ? escapeHtml(s.captureCodec) : "";
  const rateLabel = (s.captureBitrate && s.captureBitrateMode) ? (", " + formatCaptureRate(s.captureBitrate, s.captureBitrateMode)) : "";
  const fpsText = s.captureFrameRate ? (String(s.captureFrameRate) + " fps") : "";
  const fpsTitle = s.sourceFrameRate ? ("The page delivers " + String(s.sourceFrameRate) + " fps.") : "";
  const fpsLabel = fpsText ? (", " + (fpsTitle ? ("<span title=\"" + fpsTitle + "\">" + fpsText + "</span>") : fpsText)) : "";
  const codecLabel = s.captureCodec ? (formatCaptureCodecLabel(codec, s.hardwareAccelerated === true) + rateLabel + fpsLabel) :
    (s.streamingMode === "native" ? "Native HLS" : "Unknown");
  const modeLabel = s.streamingMode === "native" ? "Native HLS" : "Capture";

  // The native and capture suffixes name a resolution the same way, and a size with no standard label reads as its escaped dimensions.
  const labelFor = (resolution: string): string => resolutionLabels[resolution] ?? escapeHtml(resolution);

  let qualitySuffix = "";

  if(s.streamingMode === "native") {

    const qParts: string[] = [];

    if((s.nativeBandwidth ?? 0) > 0) {

      qParts.push(formatMegabits(s.nativeBandwidth ?? 0));
    }

    if(s.nativeResolution) {

      qParts.push(labelFor(s.nativeResolution));
    }

    if(qParts.length > 0) {

      qualitySuffix = " - " + qParts.join(" ");
    }
  }

  // A capture stream reports the source it is reading beside the surface it encodes to, and the reason the surface has its size when the status carries one. The
  // capture half is conditional because the pair is only worth showing once the source half is known, and the source half is what the monitor fills in on its
  // first reading with real dimensions. A reason with no label falls back to its escaped raw string, as an unlabeled resolution does.
  if((s.streamingMode !== "native") && s.sourceResolution) {

    const reasonLabel = s.captureSurfaceReason ? (captureSurfaceReasonLabels[s.captureSurfaceReason] ?? escapeHtml(s.captureSurfaceReason)) : null;
    const captureHalf = s.captureResolution ? (", " + labelFor(s.captureResolution) + " capture" + (reasonLabel ? (" (" + reasonLabel + ")") : "")) : "";

    qualitySuffix = " - " + labelFor(s.sourceResolution) + " source" + captureHalf;
  }

  return "<strong>Codec:</strong> " + codecLabel + " (" + modeLabel + ")" + qualitySuffix;
}

// Detail panel "Started:" line with an optional " &middot; N HLS, M MPEG-TS" client suffix (middot separator, comma-joined list, no parentheses) when clients > 0.
function renderDetailStarted(s: StreamSummary): string {

  const clientSuffix = s.clientCount > 0 ? " &middot; " + formatClients(s) : "";

  return "<strong>Started:</strong> " + formatTime(s.startTime) + clientSuffix;
}

// DOM mutators. Each takes a HandlerContext (and any per-call inputs) and reads/writes ctx.document and ctx.state. Tests call them directly against happy-dom
// or stub documents.

/**
 * A state of the browser health indicator as the script writes it.
 */
interface BrowserHealthView {

  // The dot's color.
  readonly color: string;

  // The markup the indicator shows after the dot, empty when the dot stands alone.
  readonly label: string;

  // The state's name, which the health panel's state line shows.
  readonly name: string;
}

// Write the browser health indicator and its panel's state line in the same turn, so the panel names the state the indicator shows. Every write of the
// indicator goes through here, and a page without the indicator gets neither write.
function writeBrowserHealth(view: BrowserHealthView, ctx: HandlerContext): void {

  const healthEl = ctx.document.getElementById("system-health");

  if(!healthEl) {

    return;
  }

  healthEl.innerHTML = "<span class=\"status-dot\" style=\"color: " + view.color + ";\">&#9679;</span>" + view.label;

  const stateEl = ctx.document.getElementById("health-popover-state");

  if(stateEl) {

    stateEl.textContent = view.name;
  }
}

// Update the system-status display in the page header. The browser's indicator shows one state at a time, in precedence order: disconnected, which outranks
// everything else and shows a red dot with "Browser offline"; connected but marked unable to start a capture, re-checked periodically and waiting to relaunch,
// which shows the recovering-state dot and a "Browser relaunch pending" label whose tooltip explains why a tune is being refused and what ends it; and connected
// and able to start captures, which shows the plain green dot, the panel naming it Ready. A stream count summary follows it.
function updateSystemStatus(ctx: HandlerContext): void {

  if(!ctx.state.systemData) {

    return;
  }

  const healthEl = ctx.document.getElementById("system-health");
  const streamEl = ctx.document.getElementById("stream-count");

  if(!healthEl || !streamEl) {

    return;
  }

  if(!ctx.state.systemData.browser.connected) {

    writeBrowserHealth({ color: "var(--stream-error)", label: " Browser offline", name: "Browser offline" }, ctx);
  } else if(ctx.state.systemData.browser.captureImpaired) {

    writeBrowserHealth({

      color: "var(--stream-recovering)",
      label: " <span title=\"The browser could not start a capture. It is re-checked periodically and relaunches as soon as no stream is active, and new tunes " +
        "are refused until it can start one.\">Browser relaunch pending</span>",
      name: "Browser relaunch pending"
    }, ctx);
  } else {

    writeBrowserHealth({ color: "var(--stream-healthy)", label: "", name: "Ready" }, ctx);
  }

  const active = ctx.state.systemData.streams.active;
  const limit = ctx.state.systemData.streams.limit;

  if(active === 0) {

    streamEl.textContent = "0 streams";
    streamEl.classList.remove("clickable");

    const popMenu = ctx.document.getElementById("stream-popover-menu");

    if(popMenu) {

      popMenu.classList.remove("show");
    }
  } else {

    streamEl.textContent = String(active) + "/" + String(limit) + " streams";
    streamEl.classList.add("clickable");
  }
}

// Build the stream popover content from streamData. Populates the supplied menu element with one row per active stream.
function buildStreamPopoverContent(menu: Element, ctx: HandlerContext): void {

  let html = "";
  const now = Date.now();

  for(const s of Object.values(ctx.state.streamData)) {

    const color = healthColorVars[s.health] ?? "var(--text-muted)";
    const name = streamChannelText(s);
    const dur = Math.floor((now - new Date(s.startTime).getTime()) / 1000);
    const hwBadge = s.hardwareAccelerated ? (" <span title=\"" + HARDWARE_ACCELERATION_TITLE + "\">" + HARDWARE_ACCELERATION_GLYPH + "</span>") : "";
    const showSuffix = s.showName ? " <span class=\"stream-popover-show\">" + escapeHtml(s.showName) + "</span>" : "";

    html += "<div class=\"stream-popover-row\">";
    html += "<span class=\"status-dot\" style=\"color: " + color + ";\">&#9679;</span>";
    html += ctx.externals.channelDisplayHtml(s.logoUrl, name, "stream-popover-logo", "stream-popover-channel");
    html += hwBadge + showSuffix;
    html += "<span class=\"stream-popover-duration\">" + formatDuration(dur) + "</span>";
    html += "</div>";
  }

  menu.innerHTML = html;
}

// Refresh an already-open stream popover with current data. No-op if the popover is closed or there are no streams (in which case it auto-closes).
function updateStreamPopover(ctx: HandlerContext): void {

  const menu = ctx.document.getElementById("stream-popover-menu");

  if(!menu?.classList.contains("show")) {

    return;
  }

  const ids = Object.keys(ctx.state.streamData);

  if(ids.length === 0) {

    menu.classList.remove("show");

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

    tbody.innerHTML = "<tr class=\"empty-row\"><td colspan=\"4\">No active streams</td></tr>";

    return;
  }

  /* The write below replaces every row, so a stream's button holding the focus goes with it. The render reads which stream's button holds the focus, when the
   * focus sits in the table's body, and hands the focus to that stream's new button once the rows are written. A focus anywhere else stays where it is, and the
   * focus on a stream that has ended goes to the page's body, as it does from any removed control.
   */
  const active = ctx.document.activeElement;
  const focusedStream = (active && tbody.contains(active)) ? active.closest(".stream-row")?.getAttribute("data-stream-id") : null;

  let html = "";

  for(const [ id, s ] of entries) {

    const isExpanded = ctx.state.expandedStreams[id];
    const chevron = isExpanded ? "&#9660;" : "&#9654;";
    const rowTint = rowTints[s.health] ?? "transparent";
    const channelDisplay = ctx.externals.channelDisplayHtml(s.logoUrl, streamChannelText(s), "channel-logo", "channel-text");

    // The row keeps its click for the mouse, and its chevron is a button the keyboard reaches. The button carries no action of its own, so the dispatcher resolves
    // a press on it to the row's action once.
    html += "<tr class=\"stream-row\" data-id=\"" + id + "\" data-click-action=\"toggle-stream-details\" data-stream-id=\"" + id +
      "\" style=\"background-color: " + rowTint + ";\">";
    html += "<td class=\"chevron\"><button type=\"button\" class=\"stream-details-toggle\" aria-expanded=\"" + String(Boolean(isExpanded)) + "\" aria-label=\"" +
      escapeHtml("Details for " + streamChannelText(s)) + "\">" + chevron + "</button></td>";

    let nativeBadge = "";

    if(s.streamingMode === "native") {

      nativeBadge = " " + generateBadge("Native", { title: "Native HLS", variant: "flag" });
    } else if(s.hardwareAccelerated) {

      nativeBadge = " " + generateBadge(formatCaptureCodecLabel(s.captureCodec ?? "", true), { title: HARDWARE_ACCELERATION_TITLE, variant: "flag" });
    }

    const durationSpan = "<span class=\"stream-duration\" id=\"duration-" + id + "\">· " + formatDuration(s.duration) + "</span>";

    // A channel stream shows the source it plays from as that service's icon after its duration, the "via" words its hover title and alternative text, and names
    // beneath its channel the source it switched from mid-stream, or else the source it fell back from when the first it tried failed. That line can outrun the
    // cell, so its title carries the whole sentence. A stream opened by URL tried no source, so it shows its site's icon in the same place, but only when the site's
    // entry declares one, because the icons a domain alone derives are guesses that log an error each time they fail.
    const played = findPlayedSource(s);
    const fallbackText = streamFallbackText(s);
    const siteLabel = (s.serviceName ?? "") || getDomain(s.url);
    const via = played ? { domain: played.icon.domain, iconUrl: played.icon.iconUrl ?? "", label: played.label } :
      (s.siteIcon?.iconUrl ? { domain: s.siteIcon.domain, iconUrl: s.siteIcon.iconUrl, label: siteLabel } : null);
    const sourceIcon = via ? ("<span class=\"stream-via\">" + ctx.externals.serviceIconHtml(via.domain, via.label, "provider-icon-sm", "provider-icon-text-sm", "logo",
      via.iconUrl, { eager: true, label: "via " + via.label }) + "</span>") : "";
    const fallbackLine = fallbackText ? ("<div class=\"stream-fallback\" title=\"" + escapeHtml(fallbackText) + "\">" + escapeHtml(fallbackText) + "</div>") : "";

    html += "<td class=\"stream-info\">" + channelDisplay + nativeBadge + " " + durationSpan + sourceIcon + fallbackLine + "</td>";

    const showDisplay = escapeHtml(s.showName ?? "");

    html += "<td class=\"stream-show\">" + showDisplay + "</td>";
    html += "<td class=\"stream-health\">" + renderHealthCellContent(s) + "</td>";
    html += "</tr>";

    if(isExpanded) {

      html += "<tr class=\"stream-details\" data-id=\"" + id + "\">";
      html += "<td colspan=\"4\">";
      html += "<div class=\"details-content\">";
      html += "<div class=\"details-header\">";

      // The source the stream plays from leads its URL in words, so a screen that cannot hover over the row's source icon still names it once the row opens.
      html += "<div class=\"details-url\">" + (played ? "<strong>Source:</strong> " + escapeHtml(played.label) + " · " : "") + escapeHtml(s.url) + "</div>";
      html += "<div class=\"details-started\">" + renderDetailStarted(s) + "</div>";
      html += "</div>";
      html += "<div class=\"details-metrics\">";
      html += "<div class=\"details-codec\">" + renderDetailCodec(s) + "</div>";
      html += "<div class=\"details-issue\"><strong>Last issue:</strong> " + formatLastIssue(s) + "</div>";
      html += "<div class=\"details-recovery\"><strong>Recovery:</strong> " + formatAutoRecovery(s) + "</div>";
      html += "<div class=\"details-memory\"><strong>Memory:</strong> " + formatBytes(s.memoryBytes) + "</div>";
      html += "</div>";

      // The sources tried, once more than one was: each attempt as it settled, the time with its seconds, the source's icon and label, and the phrase its failure
      // reads or how long the one that played took to tune. A stream that tuned its first source has nothing to list beyond its source icon. The list is the
      // stream's record of its attempts as each status carries it, which the targeted row update leaves alone, so it is redrawn by the full render a change of its
      // source or fallback line brings.
      const attempts = s.sourceAttempts ?? [];

      if(attempts.length > 1) {

        html += "<div class=\"details-sources\"><strong>Sources tried:</strong>";

        for(const attempt of attempts) {

          const outcome = attempt.phrase ?? ("tuned in " + formatDuration(Math.round((attempt.settledAt - attempt.startedAt) / 1000)));

          html += "<div class=\"details-source\">" + formatTime(new Date(attempt.settledAt).toISOString(), true) + " " +
            ctx.externals.serviceIconHtml(attempt.icon.domain, attempt.label, "provider-icon-sm", "provider-icon-text-sm", "logo", attempt.icon.iconUrl ?? "",
              { eager: true }) +
            escapeHtml(attempt.label + " " + outcome + ".") + "</div>";
        }

        html += "</div>";
      }

      html += "</div>";
      html += "</td></tr>";
    }
  }

  tbody.innerHTML = html;

  if(focusedStream) {

    tbody.querySelector<HTMLElement>(".stream-row[data-stream-id=\"" + focusedStream + "\"] .stream-details-toggle")?.focus({ preventScroll: true });
  }
}

// Targeted update for a single stream row. Updates only the cells that change between health ticks (health badge, show name, client count, row tint, and detail
// panel metrics if expanded). Leaves the logo, channel name, and native/hardware badge in the stream-info cell untouched so image elements are never destroyed
// and recreated. Falls back to a full table render if the row does not exist yet (e.g., race between streamAdded and streamHealthChanged).
function updateStreamRow(s: StreamSummary, ctx: HandlerContext): void {

  const row = ctx.document.querySelector<HTMLElement>(".stream-row[data-id=\"" + String(s.id) + "\"]");

  if(!row) {

    scheduleTableRender(ctx);

    return;
  }

  row.style.backgroundColor = rowTints[s.health] ?? "transparent";

  const healthCell = row.querySelector(".stream-health");

  if(healthCell) {

    healthCell.innerHTML = renderHealthCellContent(s);
  }

  const showCell = row.querySelector(".stream-show");

  if(showCell) {

    showCell.textContent = s.showName ?? "";
  }

  if(ctx.state.expandedStreams[s.id]) {

    const detailRow = ctx.document.querySelector(".stream-details[data-id=\"" + String(s.id) + "\"]");

    if(detailRow) {

      const issueEl = detailRow.querySelector(".details-issue");

      if(issueEl) {

        issueEl.innerHTML = "<strong>Last issue:</strong> " + formatLastIssue(s);
      }

      const recoveryEl = detailRow.querySelector(".details-recovery");

      if(recoveryEl) {

        recoveryEl.innerHTML = "<strong>Recovery:</strong> " + formatAutoRecovery(s);
      }

      const memoryEl = detailRow.querySelector(".details-memory");

      if(memoryEl) {

        memoryEl.innerHTML = "<strong>Memory:</strong> " + formatBytes(s.memoryBytes);
      }

      const codecEl = detailRow.querySelector(".details-codec");

      if(codecEl) {

        codecEl.innerHTML = renderDetailCodec(s);
      }

      const startedEl = detailRow.querySelector(".details-started");

      if(startedEl) {

        startedEl.innerHTML = renderDetailStarted(s);
      }
    }
  }
}

// Toggle the expanded/collapsed state of a stream's detail panel. Triggered by the project-wide action dispatcher via data-click-action on the table row.
function toggleStreamDetails(id: number | string, ctx: HandlerContext): void {

  ctx.state.expandedStreams[id] = !ctx.state.expandedStreams[id];
  renderStreamsTable(ctx);
}

// Refresh all stream-duration cells. Computed from the immutable startTime so the displayed duration is always accurate regardless of any staleness in
// server-sent updates. Also schedules a popover refresh so the popover's duration column ticks alongside the table.
function updateDurations(ctx: HandlerContext): void {

  const now = Date.now();

  for(const [ id, s ] of Object.entries(ctx.state.streamData)) {

    const durationSec = Math.floor((now - new Date(s.startTime).getTime()) / 1000);
    const el = ctx.document.getElementById("duration-" + id);

    if(el) {

      el.textContent = "· " + formatDuration(durationSec);
    }
  }

  schedulePopoverRender(ctx);
}

/* Write the login alert's view into its places: the header badge's text, the badge menu's rows, the Overview's lines and each Services tab row's login button,
 * which the view carries for every sign-in record. Every string is the server's render, so nothing here composes a row, and the badge's container hides by CSS
 * while the badge is empty, so nothing here toggles visibility. A view that empties the badge while the menu is open closes the dropdowns: the view empties on a
 * login, a dismissal or a list change, and an emptied view must not leave the menu marked open, to reopen by itself when a later view names a service. Each
 * service in the menu and the lines arrives as a service display span with no icon drawn yet, on every snapshot and every event alike, so the shared
 * service-display pass runs once the strings are written and draws each icon as it draws the Sources cell's.
 */
function applyLoginAlert(view: LoginAlertView, ctx: HandlerContext): void {

  const badge = ctx.document.getElementById("login-alert-badge");
  const menu = ctx.document.getElementById("login-alert-menu");
  const lines = ctx.document.getElementById("login-alert-lines");

  if(!view.badge && menu?.classList.contains("show")) {

    ctx.externals.dropdowns.close();
  }

  if(badge) {

    badge.textContent = view.badge;
  }

  if(menu) {

    menu.innerHTML = view.menu;
  }

  if(lines) {

    lines.innerHTML = view.lines;
  }

  // Each Services tab row's login button takes its new render, and a button whose render is unchanged stays as it is. The render is parsed before it is
  // compared, because the page writes markup back in its own form. A button that held the focus as its own login's change replaced it hands the focus to its
  // replacement, as when the login box closes back onto the button that started it and the login then turns it green.
  for(const place of Array.from(ctx.document.querySelectorAll("[data-service-login]"))) {

    const render = view.serviceLogins[place.getAttribute("data-service-login") ?? ""];
    const parsed = ctx.document.createElement("template");

    parsed.innerHTML = render ?? "";

    const next = parsed.content.firstElementChild;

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

// SSE handlers. Each takes the parsed event payload and the HandlerContext. The IIFE wires JSON.parse and event-listener registration; the handlers themselves
// are pure logic. Channel row state is owned by the server - every reactive update arrives as a channelUpdate patch and is applied via channelTable.applyPatch.

// Snapshot handler. Replaces all client state with the snapshot's contents and re-renders everything, then applies the optional channel table patch and login
// alert view, and reconciles the login check pop-ups through reconcileLoginChecks.
function handleSnapshot(data: SnapshotPayload, ctx: HandlerContext): void {

  ctx.state.systemData = data.system;
  ctx.state.streamData = {};

  for(const stream of data.streams) {

    ctx.state.streamData[stream.id] = stream;
  }

  updateSystemStatus(ctx);
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);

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
}

// streamAdded handler. Inserts the new stream into streamData and triggers a full table render plus popover refresh.
function handleStreamAdded(data: StreamSummary, ctx: HandlerContext): void {

  ctx.state.streamData[data.id] = data;
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);
}

// streamRemoved handler. Drops the stream from streamData and expandedStreams, re-renders, and invokes the deferred-restart callback if config.ts has registered
// one. The optional ?.() form is used because the callback may not be registered yet when this handler fires.
function handleStreamRemoved(data: StreamRemovedPayload, ctx: HandlerContext): void {

  // The dynamic-delete lint rule fires because TS cannot statically verify the key exists. Here the key is a stream id that may or may not be present in the
  // record, so the delete is intentionally tolerant. eslint-disable on these two lines is the right call; the alternatives (Map<string, T>,
  // Record<string, T | undefined>) would either change the on-the-wire data shape or leave dead "undefined" entries that Object.values would still iterate.
  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete
  delete ctx.state.streamData[data.id];
  // eslint-disable-next-line @typescript-eslint/no-dynamic-delete
  delete ctx.state.expandedStreams[data.id];
  renderStreamsTable(ctx);
  updateStreamPopover(ctx);
  ctx.externals.updateRestartDialogStatus?.();
}

// streamHealthChanged handler. Replaces the stream's record and chooses between a targeted row update (cheap, image-preserving) and a full table render
// (structural change). Also schedules a popover refresh so the duration/badge columns tick.
function handleStreamHealthChanged(data: StreamSummary, ctx: HandlerContext): void {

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

  ctx.state.streamData[data.id] = data;

  if(structuralChange) {

    scheduleTableRender(ctx);
  } else {

    updateStreamRow(data, ctx);
  }

  schedulePopoverRender(ctx);
}

// systemStatusChanged handler. Replaces systemData and refreshes the header.
function handleSystemStatusChanged(data: SystemSummary, ctx: HandlerContext): void {

  ctx.state.systemData = data;
  updateSystemStatus(ctx);
}

// channelUpdate handler. Forwards the patch to the shared channelTable namespace exposed by shared.ts.
function handleChannelUpdate(data: unknown, ctx: HandlerContext): void {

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

    const toast = ctx.externals.showToast(data.message, data.type, 0);

    if(toast) {

      ctx.state.loginCheckToasts.set(data.service, toast);
    }
  } else {

    ctx.externals.showToast(data.message, data.type);
  }

  // The Browse window's login card follows the check as well, handed every view once its pop-up is shown, so a Checking the reconcile shows reaches the card
  // the same way a live one does.
  ctx.externals.updateBrowseLoginCard?.(data);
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
      ctx.externals.updateBrowseLoginCard?.({ service, state: "ended" });
    }
  }

  for(const view of views) {

    if(!ctx.state.loginCheckToasts.has(view.service)) {

      handleLoginCheck(view, ctx);
    }
  }
}

// onerror handler for the EventSource. Replaces the system-health badge with a stalled-color dot and "Updates paused" label, and the health panel's state line
// with the same state, so operators see the connection problem immediately.
function handleSseError(ctx: HandlerContext): void {

  writeBrowserHealth({ color: "var(--stream-stalled)", label: " Updates paused", name: "Updates paused" }, ctx);
}

// Window-bound trampolines and lifecycle helpers. These are invoked from the IIFE either via window.* assignment or directly.

// Toggle the stream popover open/closed. Triggered by the project-wide action dispatcher via data-click-action on the header stream-count button.
function toggleStreamPopover(ctx: HandlerContext): void {

  const ids = Object.keys(ctx.state.streamData);

  if(ids.length === 0) {

    return;
  }

  const menu = ctx.document.getElementById("stream-popover-menu");

  if(!menu) {

    return;
  }

  const isOpen = menu.classList.contains("show");

  ctx.externals.dropdowns.close();

  if(!isOpen) {

    buildStreamPopoverContent(menu, ctx);
    menu.classList.add("show");
  }
}

// Toggle the browser health panel open or closed. Triggered by the project-wide action dispatcher via data-click-action on the header's health indicator. The
// panel always holds its state line and the colors' meaning, so it opens in every state; every other dropdown closes first, as the stream popover's toggle
// closes them.
function toggleHealthPopover(ctx: HandlerContext): void {

  const menu = ctx.document.getElementById("health-popover-menu");

  if(!menu) {

    return;
  }

  const isOpen = menu.classList.contains("show");

  ctx.externals.dropdowns.close();

  if(!isOpen) {

    menu.classList.add("show");
  }
}

// Toggle the login alert's menu open or closed. Triggered by the project-wide action dispatcher via data-click-action on the header badge. An empty badge means
// the alert names no service, so there is no menu to open; otherwise every other dropdown closes first, as the stream popover's toggle closes them. An open
// records the badge as the menu's opener, so a close finding the focus in the menu, and the login box a row's Log in opens, give the focus back to the badge
// rather than to a button the menu has hidden.
function toggleLoginAlert(ctx: HandlerContext): void {

  const badge = ctx.document.getElementById("login-alert-badge");
  const menu = ctx.document.getElementById("login-alert-menu");

  if(!badge?.textContent || !menu) {

    return;
  }

  const isOpen = menu.classList.contains("show");

  ctx.externals.dropdowns.close();

  if(!isOpen) {

    ctx.externals.dropdowns.setOpener(menu, () => badge);
    menu.classList.add("show");
  }
}

// Copy the Quick Start playlist URL to the clipboard. Triggered by the project-wide action dispatcher via data-click-action on the Copy button.
function copyOverviewPlaylistUrl(ctx: HandlerContext): void {

  const urlEl = ctx.document.getElementById("overview-playlist-url");

  if(urlEl) {

    ctx.externals.copyToClipboard(urlEl.textContent, "Playlist URL copied to clipboard.");
  }
}

// visibilitychange handler. When the page returns from being hidden for more than 30 seconds, reconnect the SSE stream and re-activate the current tab so the
// logs stream reconnects naturally through its existing tabactivated listener. The reconnect callback is supplied by the IIFE - it owns the EventSource
// instance.
function handleVisibilityChange(ctx: HandlerContext, reconnect: () => void): void {

  if(ctx.document.hidden) {

    ctx.state.hiddenSince = Date.now();
  } else if((ctx.state.hiddenSince > 0) && ((Date.now() - ctx.state.hiddenSince) > 30000)) {

    ctx.state.hiddenSince = 0;
    reconnect();

    const activeTab = ctx.document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute);

    if(activeTab) {

      ctx.document.dispatchEvent(new CustomEvent("tabactivated", { detail: { category: activeTab } }));
    }
  } else {

    ctx.state.hiddenSince = 0;
  }
}

// Initialize hover-emulating tooltips for devices whose primary input cannot hover (iPadOS Safari). A single shared tooltip element is positioned via
// getBoundingClientRect on hover and hidden on leave; immune to overflow containers and stacking contexts.
function initIPadTooltips(ctx: HandlerContext): void {

  if(!window.matchMedia("(hover: none)").matches) {

    return;
  }

  const tip = ctx.document.createElement("div");

  tip.className = "btn-icon-tooltip";
  ctx.document.body.appendChild(tip);
  ctx.document.addEventListener("mouseenter", (e: Event) => {

    const target = e.target as Element | null;
    const btn = target?.closest(".btn-icon[aria-label]");

    if(!btn) {

      return;
    }

    const label = btn.getAttribute("title") ?? btn.getAttribute("aria-label");

    if(!label) {

      return;
    }

    const rect = btn.getBoundingClientRect();

    tip.textContent = label;
    tip.classList.add("visible");
    tip.style.top = String(rect.bottom + 6 + (window.scrollY || 0)) + "px";
    tip.style.left = String(rect.left + (rect.width / 2) + (window.scrollX || 0)) + "px";
    tip.style.transform = "translateX(-50%)";
  }, true);
  ctx.document.addEventListener("mouseleave", (e: Event) => {

    const target = e.target as Element | null;
    const src = target?.closest(".btn-icon[aria-label]");

    if(!src) {

      return;
    }

    const related = (e as MouseEvent).relatedTarget as Element | null;
    const dest = related?.closest(".btn-icon[aria-label]");

    if(dest === src) {

      return;
    }

    tip.classList.remove("visible");
  }, true);
}

/**
 * The narrowly-typed function shape consumers of HANDLER_FUNCTIONS see. `(...args: never[]) => unknown` is the TS-idiomatic "any function" type that does not
 * fall back to the unsafe Function global - it is contravariant on parameters so it accepts any specific signature, and unknown on return so callers narrow at
 * the use site. The registry consumer (status.ts:generateStatusScript) only ever calls .toString() on each entry, so any function-shape works.
 */
type EmittableFn = (...args: never[]) => unknown;

/**
 * The script-side function registry. generateStatusScript() emits each entry's .toString() output in order. Order is hoisting-irrelevant for function
 * declarations but reflects the logical groups: pure formatters, state-derived renderers, DOM mutators (writeBrowserHealth / updateSystemStatus /
 * buildStreamPopoverContent / updateStreamPopover), the render-scheduler pair, more DOM mutators (renderStreamsTable / updateStreamRow / toggleStreamDetails /
 * updateDurations / applyLoginAlert), SSE handlers with reconcileLoginChecks, the login check catch-up handleSnapshot runs, trampolines and lifecycle helpers,
 * then the shipped badge builder, the attribute serializer it calls, the capture codec label's composer, the megabit formatter and the capture rate formatter
 * that calls it.
 * Adding a function defined in this file means appending here and using its identifier in the IIFE; nothing else changes. An imported entry ships its defining
 * module's source, so that body is bound by the same rule: it may reference only its parameters, the other shipped functions, a registered constant by the name
 * the constant registry emits, escapeHtml and browser builtins.
 *
 * The exported individual functions remain importable for tests; this registry is just the emission order for the script body.
 */
export const HANDLER_FUNCTIONS: readonly EmittableFn[] = [

  formatDuration,
  formatBytes,
  formatTime,
  formatTimeAgo,
  getDomain,
  streamChannelText,
  findPlayedSource,
  streamSourceText,
  streamFallbackText,
  getRecoveringLabel,
  getHealthBadge,
  formatLastIssue,
  formatAutoRecovery,
  formatClients,
  renderHealthCellContent,
  renderDetailCodec,
  renderDetailStarted,
  writeBrowserHealth,
  updateSystemStatus,
  buildStreamPopoverContent,
  updateStreamPopover,
  scheduleTableRender,
  schedulePopoverRender,
  renderStreamsTable,
  updateStreamRow,
  toggleStreamDetails,
  updateDurations,
  applyLoginAlert,
  handleSnapshot,
  handleStreamAdded,
  handleStreamRemoved,
  handleStreamHealthChanged,
  handleSystemStatusChanged,
  handleChannelUpdate,
  handleLoginAlert,
  handleLoginCheck,
  reconcileLoginChecks,
  handleSseError,
  toggleStreamPopover,
  toggleHealthPopover,
  toggleLoginAlert,
  copyOverviewPlaylistUrl,
  handleVisibilityChange,
  initIPadTooltips,

  // The badge builder and the attribute serializer it calls, the capture codec label's composer, and the megabit formatter and the capture rate formatter that
  // calls it ship from the modules that define them, so the browser runs the server's own builder, composer and formatters.
  serializeAttrs,
  generateBadge,
  formatCaptureCodecLabel,
  formatMegabits,
  formatCaptureRate
];

// Test surface. Each function is exported so the DOM-runtime suite at test/e2e/dom-runtime/status-handlers-runtime.test.ts can import and call them directly.
export {

  applyLoginAlert,
  buildStreamPopoverContent,
  copyOverviewPlaylistUrl,
  formatAutoRecovery,
  formatBytes,
  formatClients,
  formatDuration,
  formatLastIssue,
  formatTime,
  formatTimeAgo,
  getDomain,
  getHealthBadge,
  getRecoveringLabel,
  handleChannelUpdate,
  handleLoginAlert,
  handleLoginCheck,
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
  toggleHealthPopover,
  toggleLoginAlert,
  toggleStreamDetails,
  toggleStreamPopover,
  updateDurations,
  updateStreamPopover,
  updateStreamRow,
  updateSystemStatus
};
