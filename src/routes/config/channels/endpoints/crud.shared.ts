/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * crud.shared.ts: A channel's own routes and their answers as they cross the wire, the body the inline edit route reads untrusted and the page's inline edits of a
 * row post, and the names a channel's edit form gives a source's controls and a refused save gives their errors, which the routes and the editor's render write
 * and the page requests, reads and answers by.
 */

import type { Markup } from "../../../../utils/rules/markup.shared.ts";
import type { Nullable } from "../../../../types/common.shared.ts";

/**
 * What an inline edit of a channel's row posts: the one field the edit changes, a value to set or null to clear it. The channel number and station ID cells post
 * their own, the HDHomeRun box the row's inclusion and the inline tag menu the row's tags.
 */
export interface InlineEditBody {

  readonly channelNumber?: Nullable<number>;
  readonly hdhrEnabled?: Nullable<boolean>;
  readonly stationId?: Nullable<string>;
  readonly tags?: Nullable<readonly string[]>;
}

/**
 * What a channel's edit form route answers with: the form the server built for the channel.
 */
export interface ChannelEditForm {

  readonly editor: Markup;
}

/**
 * What a save, an inline edit, a removal or a revert of a channel answers with beside its patch and its message: the channel's key.
 */
export interface ChannelSave {

  // Set on the answer to a channel's addition, which the page reads as it reads any save.
  readonly isNew?: true;
  readonly key: string;
}

/**
 * A route below a channel's own: its edit form, its login panel and its revert.
 */
export type ChannelSubroute = "edit-form" | "login-panel" | "revert";

/**
 * Composes the address of a channel's own route, or of a route below it, the key encoded as one part of the path.
 * @param key - The channel's key.
 * @param subroute - The route below the channel's own, none for the channel's own.
 * @returns The address.
 */
export function channelRoute(key: string, subroute?: ChannelSubroute): string {

  return "/config/channels/" + encodeURIComponent(key) + ((subroute === undefined) ? "" : "/" + subroute);
}

// What a source's control name holds between its field and the source's key. No field of the channel's own holds it in its name, so a control whose name holds
// it is a source's.
const SOURCE_FIELD_SEPARATOR = ":";

// What a refused save's error key holds between a source's key and its field. A field holds none, so the last one in a key marks where the field opens.
const SOURCE_ERROR_SEPARATOR = ".";

/**
 * Composes the name of a source's control in a channel's edit form: the field it holds, then the source's key, so each source's controls post apart.
 * @param options - The field and its source.
 * @param options.field - The field, as the source's binding names it.
 * @param options.sourceKey - The source's key.
 * @returns The control's name.
 */
export function sourceFieldName({ field, sourceKey }: { readonly field: string; readonly sourceKey: string }): string {

  return field + SOURCE_FIELD_SEPARATOR + sourceKey;
}

/**
 * Reads whether a control of a channel's edit form holds a source's field rather than one of the channel's own, by the separator sourceFieldName composes its name
 * with. The page's editor reads a save's channel fields by it.
 * @param name - The control's name.
 * @returns Whether the control holds a source's field.
 */
export function isSourceFieldName(name: string): boolean {

  return name.includes(SOURCE_FIELD_SEPARATOR);
}

/**
 * Composes the key a refused save names a source's field error by: the source's key, then the field.
 * @param options - The field and its source.
 * @param options.field - The field, as the source's binding names it.
 * @param options.sourceKey - The source's key.
 * @returns The error's key.
 */
export function sourceErrorKey({ field, sourceKey }: { readonly field: string; readonly sourceKey: string }): string {

  return sourceKey + SOURCE_ERROR_SEPARATOR + field;
}

/**
 * Reads the name of the control a refused save's error key names: a source's field under its source's key, the field read from past the last separator since a
 * field holds none, or the key itself for a field of the channel's own.
 * @param errorKey - The error's key.
 * @returns The control's name.
 */
export function erroredControlName(errorKey: string): string {

  const separator = errorKey.lastIndexOf(SOURCE_ERROR_SEPARATOR);

  return (separator === -1) ? errorKey : sourceFieldName({ field: errorKey.slice(separator + 1), sourceKey: errorKey.slice(0, separator) });
}
