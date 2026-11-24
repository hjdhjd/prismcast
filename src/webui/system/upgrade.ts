/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade.ts: The in-place upgrade the changelog's Upgrade button starts, asked first while streams may be running.
 */
import type { UpgradeInfo, UpgradeOutcome } from "../../routes/upgrade.shared.ts";
import { readAnswer, readBody, thrownMessage } from "../kit/answers.ts";
import { readStreamCount, settleInPlace, waitForServerRestart } from "./restart.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { FailureSentences } from "../kit/answers.ts";
import { closeChangelogModal } from "./changelog.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

// How long the upgrade's outcome toasts stay, in milliseconds: an advisory about a manual step or a finished upgrade, and the longer one about an upgrade a helper
// is still running.
const OUTCOME_TOAST_MS = 8000;
const RUNNING_TOAST_MS = 12000;

/* The question stands between the click and an interrupted recording, so it is asked whenever streams may be running. The stream count's read throws by name
 * while the count is unknown, until the status display has started, which is the only way the read fails, and the upgrade alone asks on through that throw: an
 * unknown count never reads as zero, which would skip the question, and the question it asks then names no number.
 */
function upgradeConfirmed(): boolean {

  let count: number;

  try {

    count = readStreamCount();
  } catch {

    return confirm("The active stream count is unavailable. Upgrading will interrupt any streams that are running. Continue?");
  }

  return (count > 0) ? confirm("There are " + String(count) + " active stream(s). Upgrading will interrupt them. Continue?") : true;
}

/**
 * Upgrades PrismCast in place, once the user agrees while streams run. An installation that cannot upgrade in place closes the changelog and says how to upgrade it.
 * A success that does not restart the server can still mean the upgrade is unfinished, which the server's message tells apart: an upgrade handed to a detached
 * helper is still running when the answer lands, and names the helper's log so the user can follow it, while an upgrade that ran here is done. The toast shows the
 * server's message, a fallback for an answer that carries none, and the still-running case as an advisory that stays longer.
 */
export async function startUpgrade(): Promise<void> {

  try {

    const info = await readBody<UpgradeInfo>(await fetch("/upgrade/info"));

    if(!info.upgradeable) {

      closeChangelogModal();
      showToast((info.method === "docker") ? "Docker containers cannot be upgraded in-place. Pull the latest image and recreate the container." :
        "Manual upgrade required: " + info.upgradeCommand, { duration: OUTCOME_TOAST_MS, type: "info" });

      return;
    }

    if(!upgradeConfirmed()) {

      return;
    }

    closeChangelogModal();
    showToast("Upgrading PrismCast...", { duration: 0, type: "info" });

    const outcome = await readAnswer<UpgradeOutcome>(await fetch("/upgrade", { method: "POST" }));

    if(!outcome.success) {

      const failure: FailureSentences = outcome;

      showToast("Upgrade failed: " + String(failure.error), { type: "error" });

      return;
    }

    if(outcome.willRestart) {

      waitForServerRestart(settleInPlace);

      return;
    }

    // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message is no message, so it falls through as an absent one does.
    const message = (outcome.message || "Upgrade complete. Please restart PrismCast manually.") + (outcome.logPath ? " Helper log: " + outcome.logPath : "");

    showToast(message, outcome.logPath ? { duration: RUNNING_TOAST_MS, type: "info" } : { duration: OUTCOME_TOAST_MS, type: "success" });
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the upgrade failed, so the console alone carries what failed.
    console.error("Upgrade request failed.", error);
    showToast("Upgrade failed: " + thrownMessage(error), { type: "error" });
  }
}

/**
 * Starts the upgrade: the action of the changelog's Upgrade button.
 */
export function startUpgradeButton(): void {

  registerAction(ACTIONS.startUpgrade, () => {

    void startUpgrade();
  });
}
