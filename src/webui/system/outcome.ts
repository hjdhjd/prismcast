/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * outcome.ts: What a settings save or a configuration import that landed shows: the restart it scheduled, or the server's message.
 */
import { showPendingRestartDialog, waitForServerRestart } from "./restart.ts";
import type { RestartSettle } from "./restart.ts";
import type { SettingsSave } from "../../routes/config/settings.shared.ts";
import type { SuccessEnvelope } from "../../routes/config/http/envelope.shared.ts";

/**
 * The answer of a settings save or a configuration import that landed.
 */
export type ConfigurationOutcome = SettingsSave & Pick<SuccessEnvelope, "message">;

/**
 * How a landed save or import settles.
 */
export interface OutcomeOptions {

  // The message the outcome shows when the answer carries none.
  readonly fallbackMessage: string;

  // The step that settles the save or the import: a toast in place for a save, a toast after a reload for an import.
  readonly settle: RestartSettle;
}

/**
 * Settles a save or an import that landed. A restart the server scheduled opens the restart dialog when running streams deferred it, and otherwise starts the
 * wait for the server to come back; with no restart, the server's message settles as a success when the save refused nothing and left nothing waiting, and as an
 * info otherwise, so a blue toast tells the user to look at the pending markers. Each caller applies the outcome outside its request's catch, so a throw as the
 * outcome settles, the stream count's while it is unknown among them, before the status display has started or its status stream's next snapshot has landed, is
 * reported as an uncaught error is and never reads as a failed request.
 * @param answer - The save's or the import's answer.
 * @param options - The message shown when the answer carries none, and the step the outcome settles through.
 */
export function applyConfigurationOutcome(answer: ConfigurationOutcome, { fallbackMessage, settle }: OutcomeOptions): void {

  if(answer.willRestart) {

    if(answer.deferred) {

      showPendingRestartDialog(answer.activeStreams, settle);
    } else {

      waitForServerRestart(settle);
    }

    return;
  }

  // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message is no message, so it falls through as an absent one does.
  settle(answer.message || fallbackMessage, ((answer.changes.rejected.length === 0) && (answer.pending.length === 0)) ? "success" : "info");
}
