/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * changelog.ts: What's new, which the System card's version and Needs attention's update row open and which offers the upgrade when one is available, and the
 * check for updates the System card's Check runs.
 */

import type { Changelog, VersionCheck } from "../../routes/root/version.shared.ts";
import { elementIn, pageElement, placeMarkup } from "../kit/dom.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import { CHANGELOG_DIALOG_IDS } from "../../routes/root/dialogs.shared.ts";
import { UPGRADE_INSTALLED_SENTENCE } from "../../routes/root/overview/overview.shared.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { readBody } from "../kit/answers.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { showErrorSentence } from "../kit/dialogs/wizard.ts";
import { showToast } from "../kit/toast.ts";

// How long the Check button shows the outcome of a check that found no update or failed, in milliseconds.
const CHECK_OUTCOME_MS = 2000;

/**
 * Opens the changelog and fills it with the changes of the release an upgrade from the page installed while its restart is owed, of the version an update would
 * bring, or of the running one, through the one escaper the server and the page share. The upgrade button shows while an update is on offer, which none is
 * while a restart is owed. The dialog goes on the page's dialog stack once its loading state is drawn, so its first focus lands on a control it shows, and its
 * close gives the focus back to the control that opened it. A changelog that holds nothing or cannot be read shows the failure line and speaks its sentence.
 * @param opener - The control that opened it: the System card's What's new, or an update row's.
 */
export async function openChangelogModal(opener?: HTMLElement): Promise<void> {

  const modal = pageElement("#" + CHANGELOG_DIALOG_IDS.dialog, HTMLDialogElement);
  const title = elementIn(modal, ".changelog-title", HTMLElement);
  const loading = elementIn(modal, ".changelog-loading", HTMLElement);
  const content = elementIn(modal, ".changelog-content", HTMLElement);
  const unavailable = elementIn(modal, ".changelog-error", HTMLElement);
  const upgradeButton = pageElement("#" + CHANGELOG_DIALOG_IDS.upgrade, HTMLElement);

  // The failure line shows the sentence the server rendered on it through the dialogs' error sentence writer, which speaks it there at high priority, so a person
  // who cannot see What's new hears why it opened empty, for a changelog holding nothing and for one that cannot be read alike.
  const showUnavailable = (): void => {

    showErrorSentence(unavailable, unavailable.textContent);
  };

  loading.hidden = false;
  content.hidden = true;
  unavailable.hidden = true;
  upgradeButton.hidden = true;
  modalDialog.open(modal, { opener });

  try {

    const changelog = await readBody<Changelog>(await fetch("/version/changelog"));
    const items = changelog.items ?? [];

    loading.hidden = true;
    title.textContent = "What's new in v" + changelog.displayVersion;

    if(items.length > 0) {

      placeMarkup(content, html("<ul class=\"changelog-list\">", joinMarkup(items.map((item) => html("<li>", escapeHtml(item), "</li>"))), "</ul>"));
      content.hidden = false;
    } else {

      showUnavailable();
    }

    if(changelog.updateAvailable) {

      upgradeButton.hidden = false;
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The changelog says it is unavailable, so the console alone carries why.
    console.error("Changelog request failed.", error);
    loading.hidden = true;
    showUnavailable();
  }
}

/**
 * Closes the changelog.
 */
export function closeChangelogModal(): void {

  modalDialog.close(pageElement("#" + CHANGELOG_DIALOG_IDS.dialog, HTMLDialogElement));
}

/**
 * Checks for an update. A newer version reaches every open page through the Overview's facts, which the check's result refreshes, so the System card and Needs
 * attention say it, and a check that finds none or fails marks the Check button for a moment. While an upgrade from the page waits on its restart, the check
 * finds no update and says the upgrade is installed in a toast rather than marking the button up to date, since the running release is the earlier one.
 */
export async function checkForUpdates(): Promise<void> {

  const button = pageElement(".version-check", HTMLElement);

  if(button.classList.contains("checking")) {

    return;
  }

  button.classList.add("checking");

  try {

    // The check's fields are read whatever the answer, and an error answer carries none of them, so each may be absent.
    const check = await readBody<Partial<VersionCheck>>(await fetch("/version/check", { method: "POST" }));

    button.classList.remove("checking");

    if(check.updateAvailable) {

      return;
    }

    if(check.upgradeRestartOwed) {

      showToast(UPGRADE_INSTALLED_SENTENCE, { type: "info" });

      return;
    }

    button.classList.add("up-to-date");
    window.setTimeout(() => {

      button.classList.remove("up-to-date");
    }, CHECK_OUTCOME_MS);
  } catch(error) {

    // eslint-disable-next-line no-console -- The Check button marks the failure, so the console alone carries why.
    console.error("Update check failed.", error);
    button.classList.remove("checking");
    button.classList.add("check-error");
    window.setTimeout(() => {

      button.classList.remove("check-error");
    }, CHECK_OUTCOME_MS);
  }
}

/**
 * Starts What's new and the check for updates: the actions of What's new, the Check button and the changelog's Close.
 */
export function startChangelog(): void {

  registerAction(ACTIONS.checkForUpdates, () => {

    void checkForUpdates();
  });

  registerAction(ACTIONS.closeChangelogModal, () => {

    closeChangelogModal();
  });

  registerAction(ACTIONS.openChangelogModal, (target) => {

    void openChangelogModal(target);
  });
}
