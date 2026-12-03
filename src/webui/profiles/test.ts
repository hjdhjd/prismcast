/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * test.ts: A profile's test: the browser opened at a site with the profile applied, the check of the profile's selectors against the page it shows, and the test's
 * end.
 */
import type { ProfileTestEnd, SelectorCheck } from "../../routes/config/services.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/markup.shared.ts";
import { extractErrorMessage, postJson, readAnswer } from "../kit/answers.ts";
import { pageElement, placeMarkup } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/clientActions.shared.ts";
import type { Markup } from "../../utils/markup.shared.ts";
import { applyProfilePanel } from "./panel.ts";
import { generateStatusChip } from "../../routes/components.shared.ts";
import { modalDialog } from "../kit/modal.ts";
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
    pageElement("#test-selector-results", HTMLElement).hidden = true;
    pageElement("#test-check-btn", HTMLElement).hidden = Object.keys(testSelectors).length === 0;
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

      placeMarkup(results, html("<p class=\"selector-check-error\">Check failed.</p>"));
      results.hidden = false;

      return;
    }

    const markup: Markup[] = [html("<table class=\"selector-check-table\">")];

    // A selector that found elements reads as a success chip, and one that found none or is not a selector as an error chip, each saying what the check read.
    for(const [ name, result ] of Object.entries(answer.results)) {

      const words = result.valid ? String(result.count) + " element(s)" : "Invalid selector";

      markup.push(html("<tr><td>", escapeHtml(name), "</td>"));
      markup.push(html("<td>", generateStatusChip({ kind: (result.valid && (result.count > 0)) ? "success" : "error", label: words }), "</td></tr>"));
    }

    markup.push(html("</table>"));
    placeMarkup(results, joinMarkup(markup));
    results.hidden = false;
  } catch(error) {

    // eslint-disable-next-line no-console -- The dialog says the check failed, so the console alone carries why.
    console.error("Selector check request failed.", error);
    placeMarkup(results, html("<p class=\"selector-check-error\">Check request failed.</p>"));
    results.hidden = false;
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
