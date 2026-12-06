/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * predefined.ts: Predefined channel enable/disable endpoints, and the restore that undoes a scope's toggle.
 *
 * Toggles predefined channels without deleting their definitions. Disabled channels remain in the lineup but are hidden from streaming and the playlist. State
 * lives in user config's disabledPredefined list - a deliberate choice since the state belongs to "which predefineds are active" rather than to the channel
 * record itself (a predefined channel has no mutable record to toggle).
 */

import type { Express, Request, Response } from "express";
import { LOG, assertNever, capitalize, readTextField } from "../../../../utils/index.ts";
import type { PredefinedBulkBody, PredefinedToggleBody } from "./predefined.shared.ts";
import { UNSAVED_CHANGE_WARNING, readRequestBody, sendSuccess, sendValidationError } from "../../http/envelope.ts";
import { disablePredefinedChannels, enablePredefinedChannels, restoreDisabledPredefined } from "../../../../config/channels/pageState.ts";
import { getEastWithPacificPredefinedKeys, getPacificPredefinedKeys, getPredefinedChannels,
  isPredefinedChannel } from "../../../../config/channels/predefinedChannels.ts";
import { readSignedRecord, signRecord } from "../../http/signedRecord.ts";
import type { ChannelsRestored } from "./restore.shared.ts";
import type { ListChange } from "../../../../config/channels/store/writeRecords.ts";
import { PREDEFINED_SCOPES } from "../menus.shared.ts";
import type { PredefinedScope } from "../menus.shared.ts";
import type { UndoableAnswer } from "../../http/envelope.shared.ts";
import type { UntrustedBody } from "../../../../types/common.shared.ts";
import { restoredMessage } from "./restore.ts";
import { route } from "../http/handler.ts";

// The refusal of a bulk toggle whose scope names none, composed from the scope table's keys in the table's order, each quoted, so the sentence names every scope
// the route accepts.
const SCOPE_REFUSAL = "Scope must be " +
  new Intl.ListFormat("en", { type: "disjunction" }).format(Object.keys(PREDEFINED_SCOPES).map((scope) => "'" + scope + "'")) + ".";

/**
 * Reads whether a bulk toggle's scope, as the untrusted body carries it, names a predefined scope: a string the scope table holds as its own key. The string is
 * tested as one, because an own-key test converts what it is given to a key's name and so reads an array holding one key as that key, and the key is tested as
 * the table's own, because a name every object inherits names no scope.
 * @param scope - The body's scope.
 * @returns Whether the scope names a predefined scope.
 */
function isPredefinedScope(scope: unknown): scope is PredefinedScope {

  return (typeof scope === "string") && Object.hasOwn(PREDEFINED_SCOPES, scope);
}

/**
 * Registers the predefined-toggle endpoints on the Express application.
 * @param app - The Express application.
 */
export function registerPredefinedRoutes(app: Express): void {

  // POST /config/channels/toggle-predefined - Toggle a single predefined channel's enabled/disabled state.
  app.post("/config/channels/toggle-predefined", route("toggle channel", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<PredefinedToggleBody>>(req, res);

    if(!body) {

      return;
    }

    const key = readTextField(body.key);
    const enabled = body.enabled;

    if(!key) {

      sendValidationError(res, "Channel key is required.");

      return;
    }

    if(typeof enabled !== "boolean") {

      sendValidationError(res, "Enabled state (true/false) is required.");

      return;
    }

    if(!isPredefinedChannel(key)) {

      sendValidationError(res, "Only a predefined channel can be enabled or disabled.");

      return;
    }

    const { persisted } = await (enabled ? enablePredefinedChannels([key]) : disablePredefinedChannels([key]));

    LOG.info("Predefined channel '%s' %s.", key, enabled ? "enabled" : "disabled");

    sendSuccess(res, { affectedKeys: [key], persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  /* POST /config/channels/bulk-toggle-predefined - Toggle predefined channels by a scope PREDEFINED_SCOPES names. The answer carries the signed record of the
   * keys the toggle added to the disabled list and removed from it, which the page posts back for an Undo, and none when the list already stood as the toggle
   * asked.
   */
  app.post("/config/channels/bulk-toggle-predefined", route("toggle channels", async (req: Request, res: Response) => {

    const body = readRequestBody<UntrustedBody<PredefinedBulkBody>>(req, res);

    if(!body) {

      return;
    }

    const enabled = body.enabled;
    const scope = body.scope;

    if(typeof enabled !== "boolean") {

      sendValidationError(res, "Enabled state (true/false) is required.");

      return;
    }

    if(!isPredefinedScope(scope)) {

      sendValidationError(res, SCOPE_REFUSAL);

      return;
    }

    // Compute the target key set based on scope.
    let targetKeys: string[];

    switch(scope) {

      case "pacific": {

        targetKeys = getPacificPredefinedKeys();

        break;
      }

      case "east": {

        targetKeys = getEastWithPacificPredefinedKeys();

        break;
      }

      case "all": {

        targetKeys = Object.keys(getPredefinedChannels());

        break;
      }

      // Every scope the scope table holds has its own case, so a scope added to the table fails to compile here until it does.
      default: {

        assertNever(scope);
      }
    }

    // Route through the shared enable/disable helpers so every path that mutates the disabled-predefined list goes through the same implementation. No separate
    // inline branches - the helpers handle the subtractive/additive set manipulation and the CONFIG sync.
    const { change, persisted } = await (enabled ? enablePredefinedChannels(targetKeys) : disablePredefinedChannels(targetKeys));

    LOG.info("%s predefined channels %s (%d affected).", capitalize(scope), enabled ? "enabled" : "disabled", targetKeys.length);

    sendSuccess(res, { affectedKeys: targetKeys,
      data: (((change.added.length + change.removed.length) === 0) ? {} : { previous: signRecord("disabledPredefined", change) }) satisfies UndoableAnswer,
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING });
  }));

  /* POST /config/channels/restore-predefined - Put back the disabled list a scope's toggle changed: the signed record its answer carried in previous, whose keys
   * go back in one write by the rules of restoreDisabledPredefined, over whatever a later write left, so a channel disabled or enabled one by one before the toggle
   * stays as it stood. A key already standing as it stood before the toggle is passed over, and the answer counts what went back and what was passed over.
   */
  app.post("/config/channels/restore-predefined", route("undo the change", async (req: Request, res: Response) => {

    const record = readSignedRecord<ListChange>(req, res, "disabledPredefined");

    if(!record) {

      return;
    }

    const { change, persisted } = await restoreDisabledPredefined(record);
    const moved = [ ...change.added, ...change.removed ];
    const passedOver = record.added.length + record.removed.length - moved.length;

    LOG.info("A predefined channel change was restored: %d channels went back and %d were passed over.", moved.length, passedOver);

    sendSuccess(res, {

      affectedKeys: moved,
      data: { passedOver, playlistHint: moved.length > 0, restored: moved.length } satisfies ChannelsRestored,
      message: restoredMessage(moved.length, passedOver),
      persistenceWarning: persisted ? undefined : UNSAVED_CHANGE_WARNING
    });
  }));
}
