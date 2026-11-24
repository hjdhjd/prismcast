/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * playlistHint.shared.ts: The Channels DVR playlist reload hint, which the server appends to its answers and the page appends to its own messages.
 */

// Appended to success messages when an M3U-affecting field changed. Begins with a leading space so callers can concatenate directly onto their message.
export const PLAYLIST_HINT = " Reload the playlist in Channels DVR to see this change.";
