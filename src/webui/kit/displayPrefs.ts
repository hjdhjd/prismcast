/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * displayPrefs.ts: The one save of the channel table's display preferences to the server.
 */
import { extractErrorMessage, postJson } from "./answers.ts";
import { showToast } from "./toast.ts";

/**
 * The outcome of a save of the display preferences: saved, refused by the server, or failed, the last when the request never answered or its answer is not JSON.
 */
export type DisplayPrefsOutcome = "failed" | "refused" | "saved";

/**
 * Saves the channel table's display preferences, every preference's save going through here: the sort and the column visibility among them. The page already
 * shows the change when this runs, and the save is a best-effort sync to the server, so a failed request changes nothing on the page. The answer is read for a
 * refusal, shown as an error toast, and for the unsaved-change warning a success carries when the configuration file refused the write, shown as a warning toast.
 * A caller that follows the server's answer awaits the outcome, and a caller that keeps its change does not.
 * @param body - The preferences to save.
 * @returns The save's outcome.
 */
export async function persistDisplayPrefs(body: Readonly<Record<string, unknown>>): Promise<DisplayPrefsOutcome> {

  try {

    const result = await postJson("/config/channels/display-prefs", body);

    if(!result.success) {

      showToast(extractErrorMessage(result, "Failed to save the display preferences."), { type: "error" });

      return "refused";
    }

    if(result.persistenceWarning) {

      showToast(result.persistenceWarning, { type: "warning" });
    }

    return "saved";
  } catch(error) {

    // eslint-disable-next-line no-console -- A save the page can do without changes nothing on the page, so the console alone says it failed.
    console.warn("Display preferences failed to persist.", error);

    return "failed";
  }
}
