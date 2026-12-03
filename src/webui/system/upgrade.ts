/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade.ts: The in-place upgrade the changelog's Upgrade button starts, asked first in the page's question dialog while streams may be running.
 */
import { CONFLICT_STATUS, extractErrorMessage, failureSentence, readAnswer, readBody, refusalSentence, requestOutcome, thrownMessage } from "../kit/answers.ts";
import { UNKNOWN_STREAM_COUNT_OPENING, readStreamCount, settleInPlace, waitForServerRestart } from "./restart.ts";
import type { UpgradeInfo, UpgradeOutcome } from "../../routes/upgrade.shared.ts";
import { dismissToast, showToast } from "../kit/toast.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Nullable } from "../../types/common.shared.ts";
import type { RestartSettle } from "./restart.ts";
import { askQuestion } from "../kit/question.ts";
import { closeChangelogModal } from "./changelog.ts";
import { plural } from "../../utils/words.shared.ts";
import { registerAction } from "../kit/actionRegistry.ts";

// How long the upgrade's outcome toasts stay, in milliseconds: an advisory about a manual step or a finished upgrade, and the longer one about an upgrade a helper
// is still running.
const OUTCOME_TOAST_MS = 8000;
const RUNNING_TOAST_MS = 12000;

// Asks the upgrade's question, the way out first.
async function askUpgrade(sentence: string, opener: Nullable<HTMLElement>): Promise<boolean> {

  return askQuestion({ act: "Upgrade", opener, sentence, title: "Upgrade PrismCast?", variant: "success", wayOut: "Cancel" }).answer;
}

/* The question stands between the click and an interrupted recording, since an upgrade cannot be undone, so it is asked whenever streams may be running. The
 * stream count's read throws by name while the count is unknown, until the status display has started and its status stream's next snapshot has landed, the
 * only ways the read fails, and the upgrade asks on through that throw, as the Overview's Restart does: an unknown count never reads as zero, which would skip
 * the question, and the question it asks then names no number, opening on the sentence the Restart's question opens on.
 */
async function upgradeAgreed(opener: Nullable<HTMLElement>): Promise<boolean> {

  let count: number;

  try {

    count = readStreamCount();
  } catch {

    return askUpgrade(UNKNOWN_STREAM_COUNT_OPENING + " Upgrading will interrupt any streams that are running.", opener);
  }

  if(count === 0) {

    return true;
  }

  return askUpgrade((count === 1) ? "There is 1 active stream. Upgrading will interrupt it." :
    "There are " + plural(count, "active stream") + ". Upgrading will interrupt them.", opener);
}

/**
 * Upgrades PrismCast in place, once the user agrees while streams run. An installation that cannot upgrade in place closes the changelog and says how to upgrade it.
 * The route that reads the installation's information fails only as a server failure, whose sentence names the act itself, so the page shows that sentence
 * whole, as refusalSentence reads a server failure's. The upgrade route refuses at the conflict status while an upgrade already runs or the one it installed
 * waits on its restart, so nothing failed: that refusal's sentence shows whole as information, and every other refusal shows after the upgrade's words as
 * refusalSentence composes it. A success that does not restart the server can still mean the upgrade is unfinished, which the server's message tells apart: an
 * upgrade handed to a detached helper is still running when the answer lands, and names the helper's log so the user can follow it, while an upgrade that ran
 * here is done. The toast shows the server's message, a fallback for an answer that carries none, and the still-running case as an advisory that stays longer.
 * The Upgrading toast stays until it is closed, so the upgrade holds it and dismisses it as the refusal, the failure or the give-up it waits on arrives: a
 * refused upgrade, a thrown request, or a restart wait that gives up. Each then settles in place, so no refusal or failure stands beside a claim that the
 * upgrade runs. An upgrade that ran here dismisses it as its success shows, while one a helper still runs leaves it standing, since that upgrade is still running.
 * Only the requests are tried, the information read in a try of its own around the read alone and the upgrade through requestOutcome, each failed request
 * settling through the one failure step, so a throw in the question, a toast or the landing reaches the console as itself.
 * @param opener - The control the question's close gives the focus back to, none when absent.
 */
export async function startUpgrade(opener: Nullable<HTMLElement> = null): Promise<void> {

  const failure = "Upgrade failed";

  // The Upgrading toast once it shows, null before then and on a page that holds no toast container.
  let upgrading: Nullable<HTMLElement> = null;

  // Settle the upgrade in place, the Upgrading toast dismissed first.
  const settle: RestartSettle = (message, type) => {

    if(upgrading) {

      dismissToast(upgrading);
    }

    settleInPlace(message, type);
  };

  // A request that fails settles with the upgrade's words, the information read's and the upgrade's alike.
  const fail = (error: unknown): void => {

    // eslint-disable-next-line no-console -- The toast says the upgrade failed, so the console alone carries what failed.
    console.error("Upgrade request failed.", error);
    settle(failureSentence(failure, thrownMessage(error)), "error");
  };

  let info: UpgradeInfo;

  try {

    const response = await fetch("/upgrade/info");

    // The information answers bare data, with no envelope, so its status tells it from the envelope's error, which reads with never for its fields.
    if(!response.ok) {

      settle(refusalSentence(failure, await readAnswer<never>(response)), "error");

      return;
    }

    info = await readBody<UpgradeInfo>(response);
  } catch(error) {

    fail(error);

    return;
  }

  if(!info.upgradeable) {

    closeChangelogModal();
    showToast((info.method === "docker") ? "Docker containers cannot be upgraded in-place. Pull the latest image and recreate the container." :
      "Manual upgrade required: " + info.upgradeCommand, { duration: OUTCOME_TOAST_MS, type: "info" });

    return;
  }

  if(!(await upgradeAgreed(opener))) {

    return;
  }

  closeChangelogModal();
  upgrading = showToast("Upgrading PrismCast...", { busy: true, duration: 0, type: "info" });

  await requestOutcome<UpgradeOutcome>(async () => readAnswer(await fetch("/upgrade", { method: "POST" })), {

    fail,
    land: (outcome) => {

      if(outcome.willRestart) {

        waitForServerRestart(settle);

        return;
      }

      // eslint-disable-next-line @typescript-eslint/prefer-nullish-coalescing -- An empty message is no message, so it falls through as an absent one does.
      const message = (outcome.message || "Upgrade complete. Please restart PrismCast manually.") + (outcome.logPath ? " Helper log: " + outcome.logPath : "");

      if(upgrading && !outcome.logPath) {

        dismissToast(upgrading);
      }

      showToast(message, outcome.logPath ? { duration: RUNNING_TOAST_MS, type: "info" } : { duration: OUTCOME_TOAST_MS, type: "success" });
    },
    refuse: (refusal) => {

      if(refusal.status === CONFLICT_STATUS) {

        settle(extractErrorMessage(refusal, ""), "info");

        return;
      }

      settle(refusalSentence(failure, refusal), "error");
    }
  });
}

/**
 * Starts the upgrade: the action of the changelog's Upgrade button.
 */
export function startUpgradeButton(): void {

  registerAction(ACTIONS.startUpgrade, (target) => {

    void startUpgrade(target);
  });
}
