/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageData.ts: The page's one reading of a JSON data block the server writes into it.
 */
import { pageElement } from "./dom.ts";

/**
 * Reads a JSON data block the server always writes into the page, as the wire type a shared file beside the server code that writes the block declares for it.
 * @param id - The block's id.
 * @returns The block's data.
 * @throws An Error naming the block when the page holds none under its id.
 */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters -- The caller names the wire type its block is read as, which is the reader's work.
export function readPageData<Data>(id: string): Data {

  // The server writes each block as JSON of the wire type its shared file declares, so the parsed block is read as that type here and nowhere else.
  return JSON.parse(pageElement("#" + id, HTMLScriptElement).text) as Data;
}
