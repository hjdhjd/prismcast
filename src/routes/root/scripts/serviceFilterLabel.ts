/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceFilterLabel.ts: The single label function of the service filter button and the browser-runtime statement that installs it.
 */

/* This module is the single source of truth for the service filter button's label. The server's toolbar labels the button as it renders the channel table, and
 * the configuration script relabels it after each save, so each calls this one function: the server imports it, and the configuration script receives its
 * source text, as clientEscape.ts ships the client escaper. A label written out on each side would read apart the first time one side changed.
 */

/**
 * Names the state of the service filter from the list it saves: the empty list enables every service, including any a later release adds; a list naming the
 * channel-website tag alone enables the channel websites alone; and any other list enables the services it names. The body is deliberately self-contained, a
 * literal per state and no module-scope helpers, because it is emitted to the browser via Function.prototype.toString() and may therefore reference only its
 * parameter.
 * @param enabledTags - The service tags the filter saves.
 * @returns The button's label.
 */
export function serviceFilterLabel(enabledTags: readonly string[]): string {

  if(enabledTags.length === 0) {

    return "All Services";
  }

  return ((enabledTags.length === 1) && (enabledTags[0] === "direct")) ? "Channel websites only" : "Filtered";
}

/**
 * Emits the browser-runtime statement that installs serviceFilterLabel as a const inside the configuration script's IIFE, the one client script that labels the
 * button. The function source is serialized via Function.prototype.toString(); TypeScript annotations strip to whitespace under Node's type stripping and to
 * nothing under tsc compilation, so the runtime body behaves identically between test and production.
 * @returns The script fragment that installs it, indented to sit inside the configuration script's IIFE.
 */
export function generateServiceFilterLabelDeclaration(): string {

  return "  const serviceFilterLabel = " + serviceFilterLabel.toString() + ";";
}
