/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings.shared.ts: The settings save's answer as it crosses the wire, which the settings save and the configuration import send and the page reads.
 */

/**
 * A saved setting the running server has not taken, as a save's answer carries it for the page's pending marker.
 */
export interface PendingMarker {

  // Why the running value differs from the saved one: a restart-class value waits for the restart, and a live or next-stream value a handler could not
  // realize waits for a later save to retry it.
  readonly kind: "restart" | "unrealized";

  // The dot-separated path of the setting.
  readonly path: string;

  // The marker sentence, naming the running value in the units the form displays. The server composes it once, so the page and a save response carry the
  // same words and the client places them as text.
  readonly text: string;
}

/**
 * The fields a settings save or a configuration import answers with beside the envelope's: the restart the save scheduled, what its reconcile did with its changes,
 * and every pending marker after it.
 */
export interface SettingsSave {

  // The streams that were running when the save scheduled its restart, zero when it scheduled none.
  readonly activeStreams: number;

  // What the save's reconcile did with its changes, of which the page reads the ones a handler refused.
  readonly changes: { readonly rejected: readonly unknown[] };

  // Whether the scheduled restart waits for the running streams to end.
  readonly deferred: boolean;

  // Every saved setting the running server has not taken, read once the save resolved. The page replaces its markers from it.
  readonly pending: readonly PendingMarker[];

  // Whether the server restarts by itself, which it does when it runs as a service.
  readonly willRestart: boolean;
}
