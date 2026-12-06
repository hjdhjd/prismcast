/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * signedRecord.ts: The record an Undo puts back, as it crosses the wire: the text an answer carries in previous, signed under a key this process holds alone, and
 * the restore body that hands it back.
 */

import type { Nullable, UntrustedBody } from "../../../types/common.shared.ts";
import type { Request, Response } from "express";
import { createHmac, randomBytes, timingSafeEqual } from "node:crypto";
import { readRequestBody, sendValidationError } from "./envelope.ts";
import type { ChannelsWriteRecord } from "../../../config/channels/store/writeRecords.ts";
import type { RestoreBody } from "./signedRecord.shared.ts";
import type { UndoableAnswer } from "./envelope.shared.ts";
import { isUnchangedRecord } from "../../../config/channels/store/writeRecords.ts";

/* A restore writes back what its record names, and no reader checks the record's shapes or values, so a restore accepts only a record this server made. Each
 * record crosses the wire as text the page never reads: its JSON, then a signature over its kind and that JSON under a key the process makes as it starts and
 * keeps in memory alone. A record an earlier process signed, before a restart, an upgrade or a crash, is refused as surely as a forged one, since its key went
 * with that process. The kind is signed with the record, so a profile's record never passes as a channels record.
 */

/**
 * The sentence a restore refuses with when its text holds no record this process signed.
 */
export const UNDO_REFUSED_MESSAGE = "This change can no longer be undone.";

/**
 * The kinds of record an Undo puts back: a write of the channels file, a write of the disabled predefined list, and a deleted profile.
 */
export type SignedRecordKind = "channels" | "disabledPredefined" | "profile";

// The signing key, made as the process starts and stored nowhere.
const SIGNING_KEY = randomBytes(32);

// The signature of a record's kind and its JSON.
const signatureOf = (kind: SignedRecordKind, json: string): Buffer => createHmac("sha256", SIGNING_KEY).update(kind + "\n" + json).digest();

/**
 * Signs a record of a kind as the text an answer carries in previous.
 * @param kind - The record's kind.
 * @param record - The record.
 * @returns The signed text.
 */
export function signRecord(kind: SignedRecordKind, record: unknown): string {

  const json = JSON.stringify(record);

  return Buffer.from(json).toString("base64url") + "." + signatureOf(kind, json).toString("base64url");
}

/**
 * Answers the previous member of a channels write's answer: the write's record, signed, or none for a write that changed nothing.
 * @param record - The write's record.
 * @returns The member, empty for a write that changed nothing.
 */
export function channelsPrevious(record: ChannelsWriteRecord): UndoableAnswer {

  return isUnchangedRecord(record) ? {} : { previous: signRecord("channels", record) };
}

// The JSON a text carries when its signature holds for the kind, and null otherwise.
function verifiedJson(kind: SignedRecordKind, text: unknown): Nullable<string> {

  if(typeof text !== "string") {

    return null;
  }

  const [ body = "", signature = "", ...rest ] = text.split(".");
  const json = Buffer.from(body, "base64url").toString();
  const given = Buffer.from(signature, "base64url");
  const expected = signatureOf(kind, json);

  return ((rest.length === 0) && (given.length === expected.length) && timingSafeEqual(given, expected)) ? json : null;
}

/**
 * Reads a restore's body, { previous }, as the record of a kind this process signed. A body that is no JSON object answers the body reader's sentence, and text
 * whose signature does not hold answers the envelope's validation error with UNDO_REFUSED_MESSAGE, each with nothing written.
 * @param req - The request.
 * @param res - The response, which a refusal answers.
 * @param kind - The kind of record the route puts back.
 * @returns The record, or null once a refusal has answered.
 */
export function readSignedRecord<T>(req: Request, res: Response, kind: SignedRecordKind): Nullable<T> {

  const body = readRequestBody<UntrustedBody<RestoreBody>>(req, res);

  if(!body) {

    return null;
  }

  const json = verifiedJson(kind, body.previous);

  if(json === null) {

    sendValidationError(res, UNDO_REFUSED_MESSAGE);

    return null;
  }

  // The signature holds, so the text is the JSON this process wrote of a record of this kind, and the record is read as the route wrote it.
  return JSON.parse(json) as T;
}
