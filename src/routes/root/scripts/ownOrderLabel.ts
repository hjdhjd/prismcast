/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * ownOrderLabel.ts: The words of the count of channels holding an order of their own, and the browser-runtime statement that installs them.
 */

/* This module is the single source of truth for the own-order count's words. The server renders them into the Services tab's count card and the link above the channel
 * table, and the shared script rewrites each as a patch's counts apply, so each reads this one function: the server imports it, and the shared script receives its
 * source text, as clientEscape.ts ships the client escaper. Words written out on each side would read apart the first time one side changed.
 */

/**
 * Words the count of channels holding an order of their own. The body is deliberately self-contained, literals and no module-scope helpers, because it is emitted to the
 * browser via Function.prototype.toString() and may therefore reference only its parameter.
 * @param count - The number of channels holding an order of their own.
 * @returns The count as a note, and as the sentence the count card reads.
 */
export function ownOrderLabel(count: number): { note: string; sentence: string } {

  if(count === 1) {

    return { note: "1 channel has its own order", sentence: "1 channel has its own order and does not follow this list." };
  }

  return { note: String(count) + " channels have their own order", sentence: String(count) + " channels have their own order and do not follow this list." };
}

/**
 * Emits the browser-runtime statement that installs ownOrderLabel as a const inside the shared script's IIFE, where the channel table's patch reads it. The function
 * source is serialized via Function.prototype.toString(); TypeScript annotations strip to whitespace under Node's type stripping and to nothing under tsc compilation, so
 * the runtime body behaves identically between test and production.
 * @returns The script fragment that installs it, indented to sit inside the shared script's IIFE.
 */
export function generateOwnOrderLabelDeclaration(): string {

  return "  const ownOrderLabel = " + ownOrderLabel.toString() + ";";
}
