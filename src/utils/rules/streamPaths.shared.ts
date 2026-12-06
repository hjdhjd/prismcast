/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streamPaths.shared.ts: The path a channel's stream is served at, which the server's playlist, HDHomeRun lineup and play redirects and the page's copied stream
 * address compose.
 */

/**
 * The streams a channel is served as at a path of its own: its HLS playlist and its MPEG-TS stream.
 */
export type StreamPathKind = "hls" | "mpegts";

/**
 * Composes the path a channel's stream is served at, from the server's root. The key is written as given, byte for byte, because Channels DVR and Plex hold the
 * addresses the playlist and the lineup list, and an encoded key would change those bytes for a stored key holding a space or a letter outside ASCII. Each caller
 * puts its own base, and the playlist its own query, around the path.
 * @param kind - The stream the path serves: the HLS playlist or the MPEG-TS stream.
 * @param key - The channel's key.
 * @returns The path, opening with a slash.
 */
export function streamPath(kind: StreamPathKind, key: string): string {

  return (kind === "hls") ? "/hls/" + key + "/stream.m3u8" : "/stream/" + key;
}
