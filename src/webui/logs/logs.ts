/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * logs.ts: The Logs tab's log viewer, which draws the log's recent history and streams each entry PrismCast writes while the tab shows.
 */

import { LOG_LEVEL_FILTERS, LOG_VIEWER_ENTRIES } from "../../routes/endpoints/logs.shared.ts";
import type { LogLevelFilter, LogsResponse } from "../../routes/endpoints/logs.shared.ts";
import { TAB_ACTIVATED, activatedTab } from "../kit/tabs/tabActivated.ts";
import { armStalenessCheck, closeWhileLeft, listenStamped, readStreamEvent } from "../kit/eventStream.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { insertMarkup, pageElement, placeMarkup } from "../kit/dom.ts";
import { readBody, thrownMessage } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { LogEntry } from "../../utils/logging/logEmitter.shared.ts";
import { MAIN_TAB_GROUP } from "../../routes/root/tabGroups.shared.ts";
import type { MainTabId } from "../../routes/root/tabGroups.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { StreamHealthStatus } from "../../streaming/statusEmitter.shared.ts";
import { generateStatusDot } from "../../routes/kit/components.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { selectedTab } from "../kit/tabs/selectedTab.ts";

/* The viewer connects to the log stream when its tab shows and disconnects when another tab does, so a page that never opens Logs holds no stream and no check
 * of one. It disconnects as the page is left too, so a page the browser keeps in its back-forward cache holds no connection, and connects again as the browser
 * restores the page while Logs shows, unless the restore's visibility change has connected it already through the tab's activation. The connection is one
 * value, none or the stream with the staleness check armed for it, changed through one function, so a connect and a disconnect each end the stream and the check
 * that stood. Each stream that opens loads the history again, so a reconnect redraws the history and leaves no gap, and each load ends the one before it, so the
 * history drawn is always the latest load's.
 *
 * PrismCast may log to the console rather than to a file, which the logs route answers as its mode. Console mode is a fact of its own, read from each history
 * load: while it holds, the viewer shows its notice and draws no streamed entry.
 */

// The main tab the viewer stands on, whose showing connects its stream.
const LOGS_TAB: MainTabId = "logs";

/**
 * The log viewer's elements, each of which the server renders on the Logs tab.
 */
interface LogView {

  // The element the entries are drawn in.
  readonly container: HTMLElement;

  // The level filter's radios, the checked one naming the level, All's value empty. A streamed entry reads the level, so the radios are held rather than found
  // anew for each entry.
  readonly levels: readonly HTMLInputElement[];

  // The page's signal, which ends a history load still under way as it ends the viewer's listeners.
  readonly signal: AbortSignal;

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

// The connection, through changeConnection alone.
let connection: Connection = { state: "disconnected" };

// Whether the last history load found PrismCast logging to the console.
let consoleMode = false;

// When the log stream last delivered anything, which its staleness check reads.
let lastEventTime = 0;

// The history load under way, which the next load ends, so quick changes of the level draw the history of the level chosen last, whichever answer arrives
// first.
let historyLoad = new AbortController();

/**
 * Writes the stream's state beside the controls: a dot naming the stream health state whose color it takes, and its label.
 * @param view - The log viewer.
 * @param health - The health state the dot names.
 * @param label - The state's label, as markup.
 */
function writeStreamState(view: LogView, health: StreamHealthStatus, label: Markup): void {

  placeMarkup(view.status, html(generateStatusDot(health), " ", label));
}

/**
 * Reads the level the filter names: the checked radio's value narrowed to the levels the logs route filters on, so All, whose value names no level, reads as null.
 * @param view - The log viewer.
 * @returns The level, or null for All.
 */
function chosenLevel(view: LogView): Nullable<LogLevelFilter> {

  const value = view.levels.find((radio) => radio.checked)?.value;

  return LOG_LEVEL_FILTERS.find(({ level }) => level === value)?.level ?? null;
}

/**
 * Formats a log entry as its line: the timestamp in an element of its own, which the stylesheet quiets, then the level and its category for any level but info,
 * then the message, each escaped.
 * @param entry - The entry.
 * @returns The line's markup.
 */
function formatLogEntry(entry: LogEntry): Markup {

  const level = entry.level.toUpperCase();
  const badge = (entry.level === "info") ? "" : html("[", escapeHtml(entry.categoryTag ? level + ":" + entry.categoryTag : level), "] ");

  return html("<div class=\"", escapeHtml(LEVEL_CLASSES[entry.level]), "\"><span class=\"log-time\">[", escapeHtml(entry.timestamp), "]</span> ", badge,
    escapeHtml(entry.message), "</div>");
}

/**
 * Loads the log's recent history at the level the filter names and draws it in place of what the viewer shows, scrolled to its end. A log written to the console
 * shows its notice, an empty history says so, and a load that fails shows why. The load ends the one before it, and a load that has ended, by the next load or
 * the page's end, draws nothing, whether its request is cut short or its answer arrives after all.
 * @param view - The log viewer.
 */
async function loadLogs(view: LogView): Promise<void> {

  const level = chosenLevel(view);
  const load = new AbortController();
  const signal = AbortSignal.any([ load.signal, view.signal ]);

  historyLoad.abort();
  historyLoad = load;

  try {

    const query = new URLSearchParams({ lines: String(LOG_VIEWER_ENTRIES) });

    if(level !== null) {

      query.set("level", level);
    }

    const answer = await readBody<LogsResponse>(await fetch("/logs?" + query.toString(), { signal }));

    if(signal.aborted) {

      return;
    }

    if(answer.mode === "console") {

      consoleMode = true;
      placeMarkup(view.container, html("<div class=\"log-warn\">File logging is disabled. Logs are being written to the console.</div>"));

      return;
    }

    consoleMode = false;

    if(answer.entries.length === 0) {

      placeMarkup(view.container, html("<div class=\"log-muted\">No log entries found.</div>"));

      return;
    }

    placeMarkup(view.container, joinMarkup(answer.entries.map((entry) => formatLogEntry(entry))));
    view.container.scrollTop = view.container.scrollHeight;
  } catch(error) {

    if(signal.aborted) {

      return;
    }

    placeMarkup(view.container, html("<div class=\"log-error\">Error loading logs: ", escapeHtml(thrownMessage(error, "")), "</div>"));
  }
}

/**
 * Draws a streamed entry at the end of the view, unless the log is written to the console or the filter names another level, and keeps the view at its end when
 * it stood there.
 * @param view - The log viewer.
 * @param entry - The entry.
 */
function appendLogEntry(view: LogView, entry: LogEntry): void {

  const level = chosenLevel(view);

  if(consoleMode || ((level !== null) && (entry.level !== level))) {

    return;
  }

  const atBottom = (view.container.scrollHeight - view.container.scrollTop - view.container.clientHeight) < BOTTOM_DISTANCE;

  insertMarkup(view.container, "beforeend", formatLogEntry(entry));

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
  writeStreamState(view, "buffering", html("Connecting..."));

  const listen = listenStamped(source, (time) => {

    lastEventTime = time;
  });

  listen("message", (event) => {

    try {

      appendLogEntry(view, readStreamEvent<LogEntry>(event));
    } catch {

      // An entry the viewer cannot read or draw is dropped, and the stream's next entry draws as it would have.
    }
  });

  source.onopen = (): void => {

    lastEventTime = Date.now();
    writeStreamState(view, "healthy", html("Live"));
    void loadLogs(view);
  };

  source.onerror = (): void => {

    writeStreamState(view, "error", html("Disconnected"));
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
  view.status.replaceChildren();
}

/**
 * Starts the log viewer: the actions of the level filter and the reload control, and the connection that follows the tab that shows, closed as the page is left
 * and opened again as the browser restores the page on Logs. The stylesheet sizes the view to the window.
 * @param signal - The page's signal, which owns the listeners.
 */
export function startLogViewer(signal: AbortSignal): void {

  const view: LogView = {

    container: pageElement("#log-container", HTMLElement),
    levels: Array.from(pageElement("#log-level", HTMLElement).querySelectorAll<HTMLInputElement>("input[type=\"radio\"]")),
    signal,
    status: pageElement("#sse-status", HTMLElement)
  };

  registerAction(ACTIONS.logLevelChange, () => {

    void loadLogs(view);
  });

  registerAction(ACTIONS.reloadLogs, () => {

    void loadLogs(view);
  });

  document.addEventListener(TAB_ACTIVATED, (event) => {

    if(activatedTab(event) === LOGS_TAB) {

      connect(view);

      return;
    }

    disconnect(view);
  }, { signal });

  closeWhileLeft({

    close: () => {

      disconnect(view);
    },
    reopen: () => {

      if((selectedTab(MAIN_TAB_GROUP) === LOGS_TAB) && (connection.state === "disconnected")) {

        connect(view);
      }
    },
    signal
  });
}
