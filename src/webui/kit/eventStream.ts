/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * eventStream.ts: The page's reading of the server's event streams: an event's data read as its wire type, the check that reconnects a stream gone quiet, and
 * a stream's close as the page is left with its reopen as the browser restores the page.
 */

/* A stream the server stops writing to without closing it, through a network that drops the connection silently or a server that restarted, leaves the
 * browser's EventSource waiting with no error to reconnect on, so each stream the page holds is checked for its last event. The window is 1.5 times the
 * server's 30-second heartbeat (HEARTBEAT_INTERVAL_MS in routes/sse.ts), so a heartbeat that arrives late still lands inside it and a quiet stream does not
 * reconnect. Slowing the heartbeat past this window makes every quiet stream reconnect forever, so the window and the heartbeat change together. The check runs
 * once a window, so a dead stream is found within about two windows.
 */
const STALENESS_WINDOW_MS = 45000;

/**
 * What a staleness check reads and what it runs.
 */
export interface StalenessCheckOptions {

  // Reads when the stream last delivered an event, in the milliseconds Date.now reads.
  readonly lastEventTime: () => number;

  // Opens the stream again once it has stayed quiet past the window.
  readonly reconnect: () => void;
}

/**
 * What a stream runs as the page is left and as the browser restores it.
 */
export interface PageLeaveOptions {

  // Closes the stream as the page is left.
  readonly close: () => void;

  // Opens the stream again as the browser restores the page.
  readonly reopen: () => void;

  // The page's signal, which owns the listeners.
  readonly signal: AbortSignal;
}

/**
 * Reads a stream event's data as the wire type a shared file beside the stream declares for it.
 * @param event - The event.
 * @returns The event's data.
 */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters -- The caller names the wire type its event's data is read as, which is the reader's work.
export function readStreamEvent<Data>(event: MessageEvent<string>): Data {

  // Each stream writes an event's data as JSON of the wire type its shared file declares, so the parsed data is read as that type here and nowhere else.
  return JSON.parse(event.data) as Data;
}

/**
 * Arms the check that reconnects a stream gone quiet: every window, a stream whose last event is older than the window is opened again.
 * @param options - What the check reads and what it runs.
 * @returns The check's clear, which ends it.
 */
export function armStalenessCheck({ lastEventTime, reconnect }: StalenessCheckOptions): () => void {

  const handle = window.setInterval(() => {

    if((Date.now() - lastEventTime()) > STALENESS_WINDOW_MS) {

      reconnect();
    }
  }, STALENESS_WINDOW_MS);

  return (): void => {

    window.clearInterval(handle);
  };
}

/**
 * Closes a stream as the page is left and opens it again as the browser restores the page. A document the browser keeps in its back-forward cache holds its open
 * connections against the few the browser allows one host, so a few pages left with their streams open leave the next load of the host waiting on a connection.
 * The close runs at every pagehide, whether the browser keeps the page or discards it, and the reopen at a pageshow that restores a kept page.
 * @param options - The close, the reopen and the page's signal.
 */
export function closeWhileLeft({ close, reopen, signal }: PageLeaveOptions): void {

  window.addEventListener("pagehide", () => {

    close();
  }, { signal });

  window.addEventListener("pageshow", (event) => {

    if(event.persisted) {

      reopen();
    }
  }, { signal });
}
