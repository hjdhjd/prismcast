/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * restore.ts: The one restore route of the channels file, which puts back the record of any write a channel or tag route answered with.
 */

import type { Express, Request, Response } from "express";
import { availabilityMoved, readAvailability } from "./service.ts";
import type { ChannelsRestored } from "./restore.shared.ts";
import type { ChannelsWriteRecord } from "../../../../config/channels/store/writeRecords.ts";
import { LOG } from "../../../../utils/index.ts";
import { M3U_FIELDS } from "../http/playlistHint.ts";
import { getCanonicalKey } from "../../../../config/services/services.ts";
import { readSignedRecord } from "../../http/signedRecord.ts";
import { restoreChannelsWrite } from "../../../../config/channels/store/undo.ts";
import { route } from "../http/handler.ts";
import { sendSuccess } from "../../http/envelope.ts";

// The sentence a restore answers with when nothing went back, which the page shows as a warning in place of its restored words.
export const NOTHING_RESTORED_MESSAGE = "Nothing was restored, because everything this change touched has changed since.";

/**
 * Answers the sentence a restore of a channel change answers with: that nothing went back, that the change was undone, or that part of it was, by how many of the
 * record's entries went back and how many were passed over.
 * @param restored - How many of the record's entries went back.
 * @param passedOver - How many were passed over.
 * @returns The sentence.
 */
export function restoredMessage(restored: number, passedOver: number): string {

  if(restored === 0) {

    return NOTHING_RESTORED_MESSAGE;
  }

  return (passedOver === 0) ? "The change was undone." : "Part of the change was undone, because the rest of what it touched has changed since.";
}

/**
 * Registers the channel restore route on the Express application.
 * @param app - The Express application.
 */
export function registerRestoreRoutes(app: Express): void {

  /* POST /config/channels/restore - Put back the record a channels write answered with in previous, by the rules of restoreChannelsWrite, in one write. The answer
   * says how many of the record's entries went back and how many were passed over, carries the patch over the channels it wrote, and carries the tag bundle where
   * a tags field or a registry name went back. Its playlist hint follows the rule of the write it undoes, read from what went back: an entry returned whole, a
   * field the playlist shows, or a choice that moved a channel into or out of the playlist carries it, and an HDHomeRun field alone carries none. The hint
   * travels as a member apart from the message, so the page's own restored words stand whatever the message says.
   */
  app.post("/config/channels/restore", route("restore a channel change", async (req: Request, res: Response) => {

    const record = readSignedRecord<ChannelsWriteRecord>(req, res, "channels");

    if(!record) {

      return;
    }

    const before = readAvailability(Object.keys(record.channelSources));
    const restore = await restoreChannelsWrite(record);
    const keys = Array.from(new Set([ ...restore.entries, ...restore.choices ].map((key) => getCanonicalKey(key))));
    const playlistHint = restore.whole || M3U_FIELDS.some((field) => restore.fields.includes(field)) || availabilityMoved(before);

    LOG.info("A channel change was restored: %d entries went back and %d were passed over.", restore.restored, restore.passedOver);

    sendSuccess(res, {

      affectedKeys: keys,
      data: { passedOver: restore.passedOver, playlistHint, restored: restore.restored } satisfies ChannelsRestored,
      message: restoredMessage(restore.restored, restore.passedOver),
      tags: restore.registry || restore.fields.includes("tags")
    });
  }));
}
