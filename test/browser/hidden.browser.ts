/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hidden.browser.ts: The DOM tier's rule for the hidden attribute held to Chrome: the markup test/helpers/dom.helpers.test.ts reads under the harness's rule,
 * played in the installed Chrome on a page holding no sheet of the app's, computes as it does there.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { useChrome } from "./browser.helpers.ts";

// The page the markup plays on: a document in standards mode holding nothing of the app's, so Chrome's own rule alone decides.
const EMPTY_PAGE = "<!DOCTYPE html><html><head></head><body></body></html>";

const chrome = useChrome();

describe("the hidden attribute in Chrome", () => {

  test("an element carrying the hidden attribute computes as not displayed, and the same element without it as displayed, as the harness's rule draws it",
    async () => {

      await using context = await chrome().browser.createBrowserContext();

      const page = await context.newPage();

      await page.setContent(EMPTY_PAGE);

      const displays = await page.evaluate(() => {

        const element = document.createElement("div");

        element.hidden = true;
        document.body.append(element);

        const hidden = getComputedStyle(element).display;

        element.hidden = false;

        return { hidden, shown: getComputedStyle(element).display };
      });

      assert.deepEqual(displays, { hidden: "none", shown: "block" }, "Chrome computes the hidden element as not displayed and the shown one as displayed");
    });
});
