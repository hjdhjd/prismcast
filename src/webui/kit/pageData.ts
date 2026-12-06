/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageData.ts: The page's one reading of the JSON the server writes into it, a data block or an element's attribute.
 */

import { attributeOf, pageElement } from "./dom.ts";
import type { DataBlock } from "../../routes/kit/dataBlock.shared.ts";

/**
 * Reads a JSON data block the server always writes into the page, as the wire type its name carries.
 * @param block - The block's name.
 * @returns The block's data.
 * @throws An Error naming the block when the page holds none under its id.
 */
export function readPageData<Data>(block: DataBlock<Data>): Data {

  // The server writes each block as JSON of the wire type its name carries, so the parsed block is read as that type here and nowhere else.
  return JSON.parse(pageElement("#" + block.id, HTMLScriptElement).text) as Data;
}

/**
 * Reads a JSON attribute the server always writes on an element, as the wire type the caller names for it.
 * @param element - The element.
 * @param name - The attribute's name.
 * @returns The attribute's data.
 * @throws An Error naming the attribute when the element carries none.
 */
// eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters -- The caller names the wire type its attribute is read as, which is the reader's work.
export function readJsonAttribute<Data>(element: Element, name: string): Data {

  // The server writes each such attribute as JSON of the wire type its reader names, so the parsed attribute is read as that type here and nowhere else.
  return JSON.parse(attributeOf(element, name)) as Data;
}
