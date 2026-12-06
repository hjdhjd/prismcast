/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings.shared.ts: The settings save's answer as it crosses the wire, which the settings save and the configuration import send and the page reads, the id a
 * setting's field carries, which the server's settings form renders and the page's reset, refusal marks and quality presets look up, the dot and the reset
 * button of a field changed from its default, which the server's settings form renders and the page's fields place as an edit moves a field off its default,
 * and the name of the settings export's file, which the export route names in its answer and the page's download saves the file under.
 */

import { ACTIONS, actionAttribute } from "../../kit/clientActions.shared.ts";
import { MODIFIED_DOT_CLASS, RESET_BUTTON_CLASS } from "../../kit/components.shared.ts";
import { escapeHtml, html } from "../../../utils/rules/markup.shared.ts";
import type { Markup } from "../../../utils/rules/markup.shared.ts";

/**
 * The name of the settings export's file, which the export route's answer names as its attachment and the page's Download Settings saves the file under.
 */
export const SETTINGS_EXPORT_FILE_NAME = "prismcast-config.json";

/**
 * Generates the dot before a settings field's label that marks the field changed from its default.
 * @returns HTML string for the dot.
 */
export function generateSettingModifiedDot(): Markup {

  return html("<span class=\"", MODIFIED_DOT_CLASS, "\" title=\"Modified from default\"></span>");
}

/**
 * Generates the button ahead of a changed settings field's control that puts the field back to its default, its press reaching resetSetting through the action
 * dispatcher.
 * @param path - The setting's dot-separated path.
 * @returns HTML string for the button.
 */
export function generateSettingResetButton(path: string): Markup {

  return html("<button type=\"button\" class=\"", RESET_BUTTON_CLASS, "\" ", actionAttribute("click", ACTIONS.resetSetting), " data-setting-path=\"", escapeHtml(path),
    "\" title=\"Reset to default\" aria-label=\"Reset to default\">&#8635;</button>");
}

/**
 * Names the element id of a setting's field: its dot-separated path with each dot written as a hyphen. The server renders every field's control and every
 * dependent field's link to its toggle under this id, and each page lookup of a field by its setting's path reads it, so the two cannot name a field differently.
 * @param path - The setting's dot-separated path.
 * @returns The field's element id.
 */
export function settingFieldId(path: string): string {

  return path.replaceAll(".", "-");
}

/**
 * A saved setting the running server has not taken, as a save's answer carries it for the page's pending marker.
 */
export interface PendingMarker {

  // Why the running value differs from the saved one: a restart-class value waits for the restart, and a live or next-stream value a handler could not
  // realize waits for a later save to retry it.
  readonly kind: "restart" | "unrealized";

  // The dot-separated path of the setting.
  readonly path: string;

  // The marker sentence, naming the running value in the units the form displays. The server composes it once, so the page and a save response carry the
  // same words and the client places them as text.
  readonly text: string;
}

/**
 * The fields a settings save or a configuration import answers with beside the envelope's: the restart the save scheduled, what its reconcile did with its changes,
 * and every pending marker after it.
 */
export interface SettingsSave {

  // The streams that were running when the save scheduled its restart, zero when it scheduled none.
  readonly activeStreams: number;

  // What the save's reconcile did with its changes, of which the page reads the ones a handler refused.
  readonly changes: { readonly rejected: readonly unknown[] };

  // Whether the scheduled restart waits for the running streams to end.
  readonly deferred: boolean;

  // Every saved setting the running server has not taken, read once the save resolved. The page replaces its markers from it.
  readonly pending: readonly PendingMarker[];

  // Whether the server restarts by itself, which it does when it runs as a service.
  readonly willRestart: boolean;
}
