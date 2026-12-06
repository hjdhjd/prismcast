/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dataBlock.shared.ts: The name of a JSON data block a page reads as it starts, its id together with its wire type, which the server's data block writer and the
 * page's data block reader each take.
 */

// The key that carries a block's wire type. It exists only for the compiler, so a block's name is its id alone at run time.
declare const DATA_BLOCK_WIRE_TYPE: unique symbol;

/**
 * A JSON data block's name: the id the server writes the block under and the page reads it by, declared once in the shared file beside the server code that writes
 * the block, with the wire type the block carries. The server's write of a block is checked against that type, and the page's read answers it, so the writer and
 * the reader cannot name two types for one block.
 */
export interface DataBlock<Data> {

  // The block's id.
  readonly id: string;

  // The block's wire type, which no value carries.
  readonly [DATA_BLOCK_WIRE_TYPE]?: Data;
}
