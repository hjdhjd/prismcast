/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * crud.shared.ts: The answers of a channel's own routes as they cross the wire, which the routes send and the page reads.
 */
import type { Markup } from "../../../../utils/markup.shared.ts";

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
