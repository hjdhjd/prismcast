/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * importExport.shared.ts: The M3U import's body and answer as they cross the wire, which the M3U import route reads untrusted and answers and the page's M3U
 * import posts and reads, and the name of the channels export's file, which the channels export route names in its answer and the page's download saves the file
 * under.
 */

/**
 * The name of the channels export's file, which the export route's answer names as its attachment and the page's Download Channels saves the file under.
 */
export const CHANNELS_EXPORT_FILE_NAME = "prismcast-channels.json";

/**
 * What an M3U import does with a channel the store already holds: replace it with the playlist's, or skip it and keep the stored one.
 */
export type ConflictMode = "replace" | "skip";

/**
 * What an M3U import posts: what it does with a channel the store already holds, and the playlist's text.
 */
export interface M3uImportBody {

  readonly conflictMode: ConflictMode;
  readonly content: string;
}

/**
 * The fields an M3U import answers with beside the envelope's: what it did with each channel the playlist held, and why it passed over the ones it could not read.
 */
export interface M3uImport {

  // The key of each channel the playlist held that the store already held.
  readonly conflicts: readonly string[];

  // Why each channel the import could not read or add was passed over, a complete sentence each.
  readonly errors: readonly string[];

  // How many channels the import added.
  readonly imported: number;

  // How many channels the store already held that the import replaced.
  readonly replaced: number;

  // How many channels the store already held that the import passed over.
  readonly skipped: number;
}
