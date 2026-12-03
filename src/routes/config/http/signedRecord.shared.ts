/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signedRecord.shared.ts: The body every restore route reads as the page sends it, which the restore read in signedRecord.ts reads untrusted and the page's
 * Undo posts, the kit's restore and the Services tab's queued restore alike.
 */

/**
 * What a restore posts: the signed record the act's answer carried in previous, handed back unread.
 */
export interface RestoreBody {

  readonly previous: string;
}
