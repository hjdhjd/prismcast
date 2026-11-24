/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logs.ts: The Logs tab's log viewer, which draws the log's recent history and streams each entry PrismCast writes while the tab shows.
 */
import { armStalenessCheck, closeWhileLeft, readStreamEvent } from "../kit/eventStream.ts";
import { readBody, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { LogEntry } from "../../utils/logEmitter.shared.ts";
import type { LogsResponse } from "../../routes/logs.shared.ts";
import { MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import { STREAM_HEALTH_COLORS } from "../../routes/theme.shared.ts";
import { TAB_ACTIVATED } from "../kit/tabActivated.ts";
import { activatedTab } from "../tabs/tabs.ts";
import { escapeHtml } from "../../utils/markup.shared.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";

/* The viewer connects to the log stream when its tab shows and disconnects when another tab does, so a page that never opens Logs holds no stream and no check
 * of one. It disconnects as the page is left too, so a page the browser keeps in its back-forward cache holds no connection, and connects again as the browser
 * restores the page while Logs shows, unless the restore's visibility change has connected it already through the tab's activation. The connection is one
 * value, none or the stream with the staleness check armed for it, changed through one function, so a connect and a disconnect each end the stream and the check
 * that stood. Each stream that opens loads the history again, so a reconnect redraws the history and leaves no gap.
 *
 * PrismCast may log to the console rather than to a file, which the logs route answers as its mode. Console mode is a fact of its own, read from each history
 * load: while it holds, the viewer shows its notice and draws no streamed entry.
 */

/**
 * The log viewer's elements, each of which the server renders on the Logs tab.
 */
interface LogView {

  // The element the entries are drawn in.
  readonly container: HTMLElement;

  // The level filter, whose empty value is All.
  readonly level: HTMLSelectElement;

  // The stream's state beside the controls.
  readonly status: HTMLElement;
}

// The log viewer's connection to the log stream: none, or the stream with the staleness check armed for it, which the stream's end clears.
type Connection = { readonly state: "disconnected" } | { readonly clearStaleness: () => void; readonly source: EventSource; readonly state: "connected" };

// The class of each level's line, which the stylesheet colors it by.
const LEVEL_CLASSES: Readonly<Record<LogEntry["level"], string>> = { debug: "log-entry log-debug", error: "log-entry log-error", info: "log-entry",
  warn: "log-entry log-warn" };

// How close to its end, in pixels, the view must stand to read as at the bottom, where a streamed entry keeps it.
const BOTTOM_DISTANCE = 50;

// The margin, in pixels, the view leaves below itself in the window, and the shortest height it is sized to.
const VIEW_MARGIN = 40;
const VIEW_MIN_HEIGHT = 200;

// The connection, through changeConnection alone.
let connection: Connection = { state: "disconnected" };

// Whether the last history load found PrismCast logging to the console.
let consoleMode = false;

// When the log stream last delivered anything, which its staleness check reads.
let lastEventTime = 0;

/**
 * Writes the stream's state beside the controls: a dot in a stream health color and its label.
 * @param view - The log viewer.
 * @param color - The dot's color.
 * @param label - The state's label.
 */
function writeStreamState(view: LogView, color: string, label: string): void {

  view.status.innerHTML = "<span class=\"status-dot\" style=\"color: " + color + ";\">&#9679;</span> " + label;
}

/**
 * Formats a log entry as its line: the timestamp, then the level and its category for any level but info, then the message, each escaped.
 * @param entry - The entry.
 * @returns The line's markup.
 */
function formatLogEntry(entry: LogEntry): string {

  const level = entry.level.toUpperCase();
  const badge = (entry.level === "info") ? "" : "[" + escapeHtml(entry.categoryTag ? level + ":" + entry.categoryTag : level) + "] ";

  return "<div class=\"" + LEVEL_CLASSES[entry.level] + "\">[" + escapeHtml(entry.timestamp) + "] " + badge + escapeHtml(entry.message) + "</div>";
}

/**
 * Loads the log's recent history at the level the filter names and draws it in place of what the viewer shows, scrolled to its end. A log written to the console
 * shows its notice, an empty history says so, and a load that fails shows why.
 * @param view - The log viewer.
 */
async function loadLogs(view: LogView): Promise<void> {

  const level = view.level.value;

  try {

    const answer = await readBody<LogsResponse>(await fetch("/logs?lines=500" + ((level === "") ? "" : "&level=" + level)));

    if(answer.mode === "console") {

      consoleMode = true;
      view.container.innerHTML = "<div class=\"log-warn\">File logging is disabled. Logs are being written to the console.</div>";

      return;
    }

    consoleMode = false;

    if(answer.entries.length === 0) {

      view.container.innerHTML = "<div class=\"log-muted\">No log entries found.</div>";

      return;
    }

    view.container.innerHTML = answer.entries.map((entry) => formatLogEntry(entry)).join("");
    view.container.scrollTop = view.container.scrollHeight;
  } catch(error) {

    view.container.innerHTML = "<div class=\"log-error\">Error loading logs: " + escapeHtml(thrownMessage(error, "")) + "</div>";
  }
}

/**
 * Draws a streamed entry at the end of the view, unless the log is written to the console or the filter names another level, and keeps the view at its end when
 * it stood there.
 * @param view - The log viewer.
 * @param entry - The entry.
 */
function appendLogEntry(view: LogView, entry: LogEntry): void {

  const level = view.level.value;

  if(consoleMode || ((level !== "") && (entry.level !== level))) {

    return;
  }

  const atBottom = (view.container.scrollHeight - view.container.scrollTop - view.container.clientHeight) < BOTTOM_DISTANCE;

  view.container.insertAdjacentHTML("beforeend", formatLogEntry(entry));

  if(atBottom) {

    view.container.scrollTop = view.container.scrollHeight;
  }
}

/**
 * Moves the viewer's connection to its next state, ending the stream and the staleness check of the connection it leaves.
 * @param next - The next state.
 */
function changeConnection(next: Connection): void {

  if(connection.state === "connected") {

    connection.source.close();
    connection.clearStaleness();
  }

  connection = next;
}

/**
 * Connects the viewer to the log stream, ending the connection that stands. Every event the stream delivers, its heartbeat among them, holds off the staleness
 * check, and the stream's open loads the history.
 * @param view - The log viewer.
 */
function connect(view: LogView): void {

  changeConnection({ state: "disconnected" });

  const source = new EventSource("/logs/stream");

  lastEventTime = Date.now();
  writeStreamState(view, STREAM_HEALTH_COLORS.buffering, "Connecting...");

  const listen = (type: string, handler?: (event: MessageEvent<string>) => void): void => {

    source.addEventListener(type, (event: MessageEvent<string>) => {

      lastEventTime = Date.now();
      handler?.(event);
    });
  };

  listen("heartbeat");
  listen("message", (event) => {

    try {

      appendLogEntry(view, readStreamEvent<LogEntry>(event));
    } catch {

      // An entry the viewer cannot read or draw is dropped, and the stream's next entry draws as it would have.
    }
  });

  source.onopen = (): void => {

    lastEventTime = Date.now();
    writeStreamState(view, STREAM_HEALTH_COLORS.healthy, "Live");
    void loadLogs(view);
  };

  source.onerror = (): void => {

    writeStreamState(view, STREAM_HEALTH_COLORS.error, "Disconnected");
  };

  changeConnection({

    clearStaleness: armStalenessCheck({ lastEventTime: () => lastEventTime, reconnect: () => { connect(view); } }),
    source,
    state: "connected"
  });
}

/**
 * Disconnects the viewer from the log stream and clears the stream's state.
 * @param view - The log viewer.
 */
function disconnect(view: LogView): void {

  changeConnection({ state: "disconnected" });
  view.status.innerHTML = "";
}

/**
 * Sizes the view to fill the window below its top edge, less a margin at the bottom, unless that leaves it too short to read.
 * @param view - The log viewer.
 */
function resizeLogViewer(view: LogView): void {

  const height = window.innerHeight - view.container.getBoundingClientRect().top - VIEW_MARGIN;

  if(height > VIEW_MIN_HEIGHT) {

    view.container.style.height = String(height) + "px";
  }
}

/**
 * Shows the viewer as the Logs tab opens or the browser restores a page on it: connects it to the log stream and sizes the view.
 * @param view - The log viewer.
 */
function showViewer(view: LogView): void {

  connect(view);
  resizeLogViewer(view);
}

/**
 * Starts the log viewer: the actions of the level filter and the reload control, the view's sizing with the window, and the connection that follows the tab
 * that shows, closed as the page is left and opened again as the browser restores the page on Logs.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startLogViewer(signal: AbortSignal): void {

  const view: LogView = {

    container: pageElement("#log-container", HTMLElement),
    level: pageElement("#log-level", HTMLSelectElement),
    status: pageElement("#sse-status", HTMLElement)
  };

  registerAction(ACTIONS.logLevelChange, () => {

    void loadLogs(view);
  });

  registerAction(ACTIONS.reloadLogs, () => {

    void loadLogs(view);
  });

  window.addEventListener("resize", () => {

    resizeLogViewer(view);
  }, { signal });

  document.addEventListener(TAB_ACTIVATED, (event) => {

    if(activatedTab(event) === "logs") {

      showViewer(view);

      return;
    }

    disconnect(view);
  }, { signal });

  closeWhileLeft({

    close: () => {

      disconnect(view);
    },
    reopen: () => {

      if((document.documentElement.getAttribute(MAIN_TAB_GROUP.attribute) === "logs") && (connection.state === "disconnected")) {

        showViewer(view);
      }
    },
    signal
  });
}
