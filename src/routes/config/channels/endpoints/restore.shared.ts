/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restore.shared.ts: The answer of a channel change's restore as it crosses the wire, which the restore routes send and the page reads.
 */

/**
 * What a restore of a channel change, a write of the channels file or of the disabled predefined list, answers with beside its message, the patch over the
 * channels it wrote and, where a tags field or a registry name went back, the tag bundle: how many of the record's entries went back and how many were passed
 * over, and whether the playlist hint applies, which the page turns into the hint's sentence beside its own restored words.
 */
export interface ChannelsRestored {

  readonly passedOver: number;
  readonly playlistHint: boolean;
  readonly restored: number;
}
