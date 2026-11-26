/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restore.shared.ts: The answer of the channel restore route as it crosses the wire, which the route sends and the page reads.
 */

/**
 * What a restore of a channels write answers with beside its message, the patch over the channels it wrote and, where a tags field or a registry name went
 * back, the tag bundle: how many of the record's entries went back and how many were passed over, and whether the playlist hint applies, which the page turns
 * into the hint's sentence beside its own restored words.
 */
export interface ChannelsRestored {

  readonly passedOver: number;
  readonly playlistHint: boolean;
  readonly restored: number;
}
