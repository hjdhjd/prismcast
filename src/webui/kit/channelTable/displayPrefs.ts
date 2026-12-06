/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * displayPrefs.ts: The one save of the channel table's display preferences to the server.
 */

import { failureOutcomes, postJson, requestOutcome, showPersistenceWarning } from "../answers.ts";
import type { DisplayPrefsBody } from "../../../routes/config/channels/endpoints/prefs.shared.ts";

/**
 * The outcome of a save of the display preferences: saved, refused by the server, or failed, the last when the request never answered or its answer is not JSON.
 */
export type DisplayPrefsOutcome = "failed" | "refused" | "saved";

/**
 * Saves the channel table's display preferences, every preference's save going through here: the sort and the column visibility among them. The page already
 * shows the change when this runs, and the save is a best-effort sync to the server, so a failed request changes nothing on the page and says why in an error
 * toast, as a refusal does. A success is read for the unsaved-change warning it carries when the settings file refused the write, shown as a warning toast. A
 * caller that follows the server's answer awaits the outcome, and a caller that keeps its change does not.
 * @param body - The preferences to save.
 * @returns The save's outcome.
 */
export async function persistDisplayPrefs(body: DisplayPrefsBody): Promise<DisplayPrefsOutcome> {

  const outcomes = failureOutcomes("Failed to save the display preferences");

  return requestOutcome<object, DisplayPrefsOutcome>(async () => postJson("/config/channels/display-prefs", body), {

    fail: (error) => {

      outcomes.fail(error);

      return "failed";
    },
    land: (answer) => {

      showPersistenceWarning(answer);

      return "saved";
    },
    refuse: (answer) => {

      outcomes.refuse(answer);

      return "refused";
    }
  });
}
