/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * test.ts: A profile's test: the browser opened at a site with the profile applied, the check of the profile's selectors against the page it shows, and the test's
 * end.
 */
import type { ProfileTestEnd, SelectorCheck } from "../../routes/config/services.shared.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import { applyProfilePanel } from "./panel.ts";
import { escapeHtml } from "../../utils/markup.shared.ts";
import { modalDialog } from "../kit/modal.ts";
import { pageElement } from "../kit/dom.ts";
import { registerAction } from "../kit/actionRegistry.ts";
import { showToast } from "../kit/toast.ts";

/**
 * The selectors a test checks against the page it opened, by their names.
 */
export type TestSelectors = Readonly<Record<string, string>>;

// The selectors of the test that stands, which its check sends.
let testSelectors: TestSelectors = {};

/**
 * Starts a profile's test: the browser opens at the site, a bare domain taken as https, and the test dialog opens, offering the check only when the profile names a
 * selector to check.
 * @param url - The site's address or domain.
 * @param selectors - The selectors the test checks.
 */
export async function runProfileTest(url: string, selectors: TestSelectors): Promise<void> {

  testSelectors = selectors;

  try {

    const answer = await postJson("/config/profiles/test", { url: url.includes("://") ? url : "https://" + url });

    if(!answer.success) {

      showToast("Failed to start test: " + extractErrorMessage(answer, "Unknown error."), { type: "error" });

      return;
    }

    // What the dialog shows is set before it opens, because its open places the focus on its first control that shows.
    pageElement("#test-selector-results", HTMLElement).style.display = "none";
    pageElement("#test-check-btn", HTMLElement).style.display = (Object.keys(testSelectors).length > 0) ? "" : "none";
    modalDialog.open(pageElement("#test-modal", HTMLDialogElement));
  } catch(error) {

    // eslint-disable-next-line no-console -- The toast says the test failed to start, so the console alone carries why.
    console.error("Profile test failed to start.", error);
    showToast("Failed to start test.", { type: "error" });
  }
}

/**
 * Checks the test's selectors against the page it shows and draws each selector's count of matching elements, or says the check failed.
 */
export async function checkSelectors(): Promise<void> {

  if(Object.keys(testSelectors).length === 0) {

    return;
  }

  const results = pageElement("#test-selector-results", HTMLElement);

  try {

    const answer = await postJson<SelectorCheck>("/config/profiles/test/check", { selectors: testSelectors });

    if(!answer.success) {

      results.innerHTML = "<p style=\"color: var(--status-error-text);\">Check failed.</p>";
      results.style.display = "block";

      return;
    }

    let html = "<table style=\"width: 100%; font-size: 13px; margin: 12px 0;\">";

    for(const [ name, result ] of Object.entries(answer.results)) {

      const color = (result.valid && (result.count > 0)) ? "var(--status-success-text)" : "var(--status-error-text)";

      html += "<tr><td style=\"padding: 4px 8px;\">" + escapeHtml(name) + "</td>";
      html += "<td style=\"padding: 4px 8px; color: " + color + ";\">" + (result.valid ? String(result.count) + " element(s)" : "Invalid selector") + "</td></tr>";
    }

    html += "</table>";
    results.innerHTML = html;
    results.style.display = "block";
  } catch(error) {

    // eslint-disable-next-line no-console -- The dialog says the check failed, so the console alone carries why.
    console.error("Selector check request failed.", error);
    results.innerHTML = "<p style=\"color: var(--status-error-text);\">Check request failed.</p>";
    results.style.display = "block";
  }
}

/**
 * Ends the test and closes its dialog, then places the Custom Profiles panel the end answers with.
 */
export async function endProfileTest(): Promise<void> {

  const modal = pageElement("#test-modal", HTMLDialogElement);

  try {

    const answer = await readAnswer<ProfileTestEnd>(await fetch("/config/profiles/test/done", { method: "POST" }));

    modalDialog.close(modal);
    applyProfilePanel(answer.success ? answer : {});
  } catch(error) {

    // eslint-disable-next-line no-console -- The dialog closes either way, so the console alone says the end's request failed.
    console.error("Profile test end request failed.", error);
    modalDialog.close(modal);
  }
}

/**
 * Starts the profile test: the actions of its dialog's Check and Done.
 */
export function startProfileTesting(): void {

  registerAction(ACTIONS.checkSelectors, () => {

    void checkSelectors();
  });

  registerAction(ACTIONS.endProfileTest, () => {

    void endProfileTest();
  });
}
