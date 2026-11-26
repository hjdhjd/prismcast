/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * undo.helpers.ts: The signed text an Undo's record crosses the wire as, read and forged for the rows of the restore routes. An answer carries the record as its
 * JSON in base64url, a dot, and the signature, so a row reads what the record holds from the text's first part, and forges text a restore must refuse by
 * putting a signature no process made after a record's own JSON.
 */

// The length in bytes of an HMAC-SHA256 digest, which is the length of every signature a process makes over a record.
const HMAC_SHA256_LENGTH = 32;

/**
 * Reads the record a signed text carries, as the route wrote it.
 * @param text - The text an answer carried in previous.
 * @returns The record.
 * @throws A TypeError when the value is no text.
 */
export function readRecordText(text: unknown): unknown {

  if(typeof text !== "string") {

    throw new TypeError("A signed record crosses the wire as text.");
  }

  return JSON.parse(Buffer.from(text.split(".")[0] ?? "", "base64url").toString()) as unknown;
}

/**
 * Writes a record as signed text under a signature no process made, which every restore refuses as it refuses a record an earlier process signed. The
 * signature is as long as a real one, because a restore turns a signature of any other length away before it compares, so a forgery of another length would be
 * refused by that length check alone and never reach the comparison the rows that post it are named for.
 * @param record - The record.
 * @returns The text.
 */
export function forgeRecordText(record: unknown): string {

  return Buffer.from(JSON.stringify(record)).toString("base64url") + "." + Buffer.alloc(HMAC_SHA256_LENGTH).toString("base64url");
}
