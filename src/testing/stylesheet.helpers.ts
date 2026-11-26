/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * stylesheet.helpers.ts: The test suites' one reader of a stylesheet's blocks. The unit rows that hold each composed sheet's layers, the names its selectors read
 * and its braces, and the real-browser rows that hand each rule of a served sheet to Chrome, each read a sheet through it, so every row cuts a sheet the same
 * way and a fix to the reading reaches them all.
 */

/**
 * A block of a stylesheet: the text ahead of its opening brace, the text its braces hold, the text ahead of the opening brace of the block it stands in, empty at
 * the sheet's top level, and whether it holds a block of its own.
 */
export interface StylesheetBlock {

  readonly body: string;
  readonly holdsBlock: boolean;
  readonly parent: string;
  readonly prelude: string;
}

// A block the reader has opened and not yet closed: its prelude, where its body starts, and whether a block has opened inside it.
interface OpenBlock {

  holdsBlock: boolean;
  readonly prelude: string;
  readonly start: number;
}

/**
 * Reads a stylesheet's blocks by their braces alone, a brace inside a quoted string or after an escape set aside, and the faults its braces show: a brace that
 * closes nothing and a block left open. The reader is hand-written and parses no selector and no declaration, so a row that needs a rule judged hands it to the
 * browser. A block left open closes at the text's end, the innermost first, as a browser closes it, so every block the text opens is read.
 * @param text - The sheet's text.
 * @returns Each block in the order it closes, and the faults.
 */
export function readStylesheetBlocks(text: string): { blocks: StylesheetBlock[]; faults: string[] } {

  const blocks: StylesheetBlock[] = [];
  const faults: string[] = [];
  const open: OpenBlock[] = [];
  let escaped = false;
  let quote = "";
  let segment = 0;

  // A block closes into the list once it has left the stack, so the block it stands in is the stack's last.
  const close = ({ holdsBlock, prelude, start }: OpenBlock, end: number): void => {

    blocks.push({ body: text.slice(start, end), holdsBlock, parent: open.at(-1)?.prelude ?? "", prelude });
  };

  // The text is read character by character, so each block's bounds are indexes into it.
  for(let index = 0; index < text.length; index++) {

    const character = text.charAt(index);

    if(escaped || quote) {

      quote = (!escaped && (character === quote)) ? "" : quote;
      escaped = !escaped && (character === "\\");

      continue;
    }

    escaped = character === "\\";
    quote = [ "\"", "'" ].includes(character) ? character : "";

    if(character === "{") {

      const parent = open.at(-1);

      if(parent) {

        parent.holdsBlock = true;
      }

      open.push({ holdsBlock: false, prelude: text.slice(segment, index).trim(), start: index + 1 });
    }

    if(character === "}") {

      const block = open.pop();

      if(block) {

        close(block, index);
      } else {

        faults.push("A closing brace closes nothing, after " + text.slice(Math.max(0, index - 80), index + 1).replaceAll(/\s+/g, " ") + ".");
      }
    }

    segment = [ ";", "{", "}" ].includes(character) ? (index + 1) : segment;
  }

  for(let block = open.pop(); block; block = open.pop()) {

    faults.push("The block " + block.prelude + " is left open.");
    close(block, text.length);
  }

  return { blocks, faults };
}
