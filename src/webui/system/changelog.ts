/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * changelog.ts: The header's version display: the changelog its version opens, which offers the upgrade when one is available, and the check for updates its
 * refresh button runs.
 */
import type { Changelog, VersionCheck } from "../../routes/root/version.shared.ts";
import { elementIn, pageElement } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { escapeHtml } from "../../utils/markup.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { readBody } from "../kit/answers.ts";
import { registerAction } from "../kit/actionRegistry.ts";

// How long the refresh button shows the outcome of a check that found no update or failed, in milliseconds.
const CHECK_OUTCOME_MS = 2000;

/**
 * Opens the changelog and fills it with the changes of the version an update would bring, or of the running one, through the one escaper the server and the page
 * share. The upgrade button shows when an update is available. The dialog goes on the page's dialog stack once its loading state is drawn, so its first focus
 * lands on a control it shows, and its close gives the focus back to the control that opened it.
 * @param opener - The control that opened it, the header's version link.
 */
export async function openChangelogModal(opener?: HTMLElement): Promise<void> {

  const modal = pageElement("#changelog-modal", HTMLDialogElement);
  const title = elementIn(modal, ".changelog-title", HTMLElement);
  const loading = elementIn(modal, ".changelog-loading", HTMLElement);
  const content = elementIn(modal, ".changelog-content", HTMLElement);
  const unavailable = elementIn(modal, ".changelog-error", HTMLElement);
  const upgradeButton = pageElement("#changelog-upgrade-btn", HTMLElement);

  loading.style.display = "block";
  content.style.display = "none";
  unavailable.style.display = "none";
  upgradeButton.style.display = "none";
  modalDialog.open(modal, { opener });

  try {

    const changelog = await readBody<Changelog>(await fetch("/version/changelog"));
    const items = changelog.items ?? [];

    loading.style.display = "none";
    title.textContent = "What's new in v" + changelog.displayVersion;

    if(items.length > 0) {

      content.innerHTML = "<ul class=\"changelog-list\">" + items.map((item) => "<li>" + escapeHtml(item) + "</li>").join("") + "</ul>";
      content.style.display = "block";
    } else {

      unavailable.style.display = "block";
    }

    if(changelog.updateAvailable) {

      upgradeButton.style.display = "";
    }
  } catch(error) {

    // eslint-disable-next-line no-console -- The changelog says it is unavailable, so the console alone carries why.
    console.error("Changelog request failed.", error);
    loading.style.display = "none";
    unavailable.style.display = "block";
  }
}

/**
 * Closes the changelog.
 */
export function closeChangelogModal(): void {

  modalDialog.close(pageElement("#changelog-modal", HTMLDialogElement));
}

/**
 * Checks for an update. A newer version shows on the version display in place, from the running version to the new one, and a check that finds none or fails
 * marks the refresh button for a moment.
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

    if(check.updateAvailable && check.latestVersion) {

      const version = pageElement(".version-container .version", HTMLElement);

      if(!version.classList.contains("version-update")) {

        version.textContent = "v" + String(check.currentVersion) + " → v" + check.latestVersion;
        version.classList.add("version-update");
      }

      return;
    }

    button.classList.add("up-to-date");
    window.setTimeout(() => {

      button.classList.remove("up-to-date");
    }, CHECK_OUTCOME_MS);
  } catch(error) {

    // eslint-disable-next-line no-console -- The refresh button marks the failure, so the console alone carries why.
    console.error("Update check failed.", error);
    button.classList.remove("checking");
    button.classList.add("check-error");
    window.setTimeout(() => {

      button.classList.remove("check-error");
    }, CHECK_OUTCOME_MS);
  }
}

/**
 * Starts the version display: the actions of its version, its refresh button and the changelog's Close.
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
