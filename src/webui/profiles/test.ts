/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * test.ts: A profile's test: the browser opened at a site with the profile applied, the check of the profile's selectors against the page it shows, and the test's
 * end.
 */

import type { ProfileCheckBody, ProfileTestBody, ProfileTestEnd, SelectorCheck, TestSelectors } from "../../routes/config/profiles.shared.ts";
import { escapeHtml, html, joinMarkup } from "../../utils/rules/markup.shared.ts";
import { failedRequestSentence, postJson, refusalSentence, requestAnswer, requestOutcome, sendBodiless } from "../kit/answers.ts";
import { pageElement, placeMarkup } from "../kit/dom.ts";
import { ACTIONS } from "../../routes/kit/clientActions.shared.ts";
import type { Markup } from "../../utils/rules/markup.shared.ts";
import { PROFILE_DIALOG_IDS } from "../../routes/config/profiles.shared.ts";
import { announce } from "../kit/announce.ts";
import { applyProfilePanel } from "./panel.ts";
import { generateStatusChip } from "../../routes/kit/components.shared.ts";
import { modalDialog } from "../kit/dialogs/modal.ts";
import { plural } from "../../utils/rules/words.shared.ts";
import { registerAction } from "../kit/actions/actionRegistry.ts";
import { withScheme } from "../kit/typedAddress.ts";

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

  if(!(await requestAnswer(async () => postJson("/config/profiles/test", { url: withScheme(url) } satisfies ProfileTestBody), { failure: "Failed to start test" }))) {

    return;
  }

  // What the dialog shows is set before it opens, because its open places the focus on its first control that shows.
  pageElement("#" + PROFILE_DIALOG_IDS.test.results, HTMLElement).hidden = true;
  pageElement("#" + PROFILE_DIALOG_IDS.test.check, HTMLElement).hidden = Object.keys(testSelectors).length === 0;
  modalDialog.open(pageElement("#" + PROFILE_DIALOG_IDS.test.dialog, HTMLDialogElement));
}

/**
 * Checks the test's selectors against the page it shows and draws each selector's count of matching elements, or says in the dialog why the check failed, and
 * speaks what it drew to a screen reader: each result as its selector's name and its chip's words, each a sentence, or the failure's sentence at high priority.
 */
export async function checkSelectors(): Promise<void> {

  if(Object.keys(testSelectors).length === 0) {

    return;
  }

  const results = pageElement("#" + PROFILE_DIALOG_IDS.test.results, HTMLElement);
  const showFailure = (sentence: string): void => {

    placeMarkup(results, html("<p class=\"selector-check-error\">", escapeHtml(sentence), "</p>"));
    results.hidden = false;
    announce(results, { priority: "high", words: sentence });
  };

  await requestOutcome<SelectorCheck>(async () => postJson("/config/profiles/test/check", { selectors: testSelectors } satisfies ProfileCheckBody), {

    fail: (error) => {

      showFailure(failedRequestSentence("Check request failed", error));
    },
    land: (answer) => {

      const markup: Markup[] = [html("<table class=\"selector-check-table\">")];
      const heard: string[] = [];

      // A selector that found elements reads as a success chip, and one that found none or is not a selector as an error chip, each saying what the check read,
      // and a screen reader hears the row in the table's own words.
      for(const [ name, result ] of Object.entries(answer.results)) {

        const words = result.valid ? plural(result.count, "element") : "Invalid selector";

        markup.push(html("<tr><td>", escapeHtml(name), "</td>"));
        markup.push(html("<td>", generateStatusChip({ kind: (result.valid && (result.count > 0)) ? "success" : "error", label: words }), "</td></tr>"));
        heard.push(name + ": " + words + ".");
      }

      markup.push(html("</table>"));
      placeMarkup(results, joinMarkup(markup));
      results.hidden = false;
      announce(results, { words: heard.join(" ") });
    },
    refuse: (answer) => {

      showFailure(refusalSentence("Check failed", answer));
    }
  });
}

/**
 * Ends the test and closes its dialog whatever the end's answer, then places the Custom Profiles panel an end that landed answers with. An end that does not go
 * through says why in a toast.
 */
export async function endProfileTest(): Promise<void> {

  const answer = await requestAnswer<ProfileTestEnd>(async () => sendBodiless("POST", "/config/profiles/test/done"), { failure: "Failed to end test" });

  modalDialog.close(pageElement("#" + PROFILE_DIALOG_IDS.test.dialog, HTMLDialogElement));

  if(answer) {

    applyProfilePanel(answer);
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
