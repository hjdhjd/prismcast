/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.test.ts: DOM-runtime coverage for the custom profiles' page modules (src/webui/profiles/): the read of the profile listing that the profile wizard's Edit
 * and Export share, the one reading of a strategy field's value the wizard's Edit, review and save each take, the selectors Save & Test checks, and the wizard's
 * check of a new profile's name against the rule the server's profile store enforces. The harness and the guidance for adding tests sit in
 * config-runtime.helpers.ts.
 */

import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { dialogOpen, installFetchSpy, readQuestion, routeFetch, settled, showChannelsTab } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { PROFILE_EXPORT_DIALOG_ID } = await import("../../../../src/routes/config/profiles.shared.ts");
const { validateProfileKey } = await import("../../../../src/config/profiles/userProfiles.ts");

// The sentence the profiles route refuses the listing with in these rows.
const REFUSAL = "The profiles could not be read.";

// What the wizard's first step says once a new profile's name has passed and only its base profile is missing.
const NAME_PASSED = "Select a base profile.";

// The press on the profile wizard's Next, as a script.
const NEXT = "document.querySelector('#wizard-modal [data-wizard-role=\"next\"]').click();";

// A stored profile naming every selector field a save keeps, its strategy's and its own.
const FOUR = { channelSelection: { matchSelector: ".cell", playSelector: ".play", strategy: "tileClick" }, dismissSelector: ".modal", extends: "default",
  hideSelector: ".overlay" };

// The profiles route's listing of that profile, which the wizard's Edit reads.
const LISTING = { domains: {}, profiles: [{ channelCount: 0, domains: [{ config: { profile: "four" }, domain: "four.example.test", iconUrl: "", service: "",
  serviceTag: "" }], extends: "default", key: "four", profile: FOUR, strategy: "tileClick" }], success: true };

/**
 * Types a value into a control of the open wizard, named by its selector, as a person does, the input event following the value.
 * @param ctx - The page.
 * @param selector - The control's selector.
 * @param value - The value typed.
 */
function typeInto(ctx: DisposableDomTestContext, selector: string, value: string): void {

  ctx.evaluate("(() => { const control = document.querySelector(" + JSON.stringify(selector) + "); control.value = " + JSON.stringify(value) + "; " +
    "control.dispatchEvent(new Event('input', { bubbles: true })); })();");
}

/**
 * Reads the open wizard's review table, each row as its label and its value as the page shows them.
 * @param ctx - The page, its profile wizard on the review step.
 * @returns The rows, in the table's order.
 */
function reviewRows(ctx: DisposableDomTestContext): [string, string][] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('#wizard-content .wizard-review-table tr'), (row) => [ row.cells[0].textContent, " +
    "row.cells[1].textContent ])") as [string, string][];
}

/**
 * Types a name into the open wizard's first step, as a person does, and presses Next, reading the sentence the step answers with.
 * @param ctx - The page, its profile wizard open on a new profile.
 * @param name - The name typed.
 * @returns The wizard's error line.
 */
async function nameStepAnswer(ctx: DisposableDomTestContext, name: string): Promise<string> {

  ctx.evaluate("const input = document.getElementById('wizard-profile-name'); input.value = " + JSON.stringify(name) + "; " +
    "input.dispatchEvent(new Event('input', { bubbles: true })); " + NEXT);
  await ctx.flushAsync();

  return String(ctx.evaluate("document.getElementById('wizard-error').textContent"));
}

describe("profiles/panel: the profile listing's read", () => {

  test("a listing that does not load says one sentence, whether the wizard's Edit or Export asked for it, and opens neither dialog", async () => {

    for(const [ opener, dialog ] of [ [ "editUserProfile('any')", "wizard-modal" ], [ "startServiceExport()", PROFILE_EXPORT_DIALOG_ID ] ] as const) {

      // eslint-disable-next-line no-await-in-loop -- each opener reads the listing on a page of its own, so one opener's toast never answers for the other's.
      await using ctx = await openLandingPage();

      showChannelsTab(ctx);
      routeFetch(ctx, { "/config/profiles": { body: { error: REFUSAL, success: false }, ok: false } });
      ctx.evaluate("window.harnessExports." + opener);
      // eslint-disable-next-line no-await-in-loop -- the listing's refusal settles before its toast is read.
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to load the profiles: " + REFUSAL, type: "error" }], opener + " says the listing's one sentence");
      assert.equal(dialogOpen(ctx, dialog), false, "and " + opener + " opens no dialog");
    }
  });
});

describe("profiles/wizard: a strategy's fields", () => {

  test("a stored strategy's text and box read into the wizard's Edit, show in its review and are written back by its save", async () => {

    const selection = { matchSelector: ".cell", scrollToBottom: true, strategy: "tileClick" };
    const listing = { domains: {}, profiles: [{ channelCount: 0, domains: [{ config: { profile: "boxes" }, domain: "boxes.example.test", iconUrl: "", service: "",
      serviceTag: "" }], extends: "default", key: "boxes", profile: { channelSelection: selection, extends: "default" }, strategy: "tileClick" }], success: true };

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    routeFetch(ctx, { "/config/profiles": { body: listing } });
    ctx.evaluate("window.harnessExports.editUserProfile('boxes')");
    await ctx.flushAsync();
    ctx.evaluate(NEXT);
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("[ document.querySelector('#wizard-content input[data-field=\"matchSelector\"]').value, " +
      "document.querySelector('#wizard-content input[data-field=\"scrollToBottom\"]').checked ]"), [ ".cell", true ], "the second step shows the stored text and box");

    for(const step of [ 3, 4, 5 ]) {

      ctx.evaluate(NEXT);
      // eslint-disable-next-line no-await-in-loop -- each step's advance settles before the next one is pressed, as a person's presses do.
      await ctx.flushAsync();
      assert.equal(ctx.evaluate("document.querySelector('#wizard-modal [aria-current=\"step\"]')?.getAttribute('data-step')"), String(step),
        "the wizard reaches step " + String(step));
    }

    assert.deepEqual(reviewRows(ctx).filter(([label]) => [ "Match Selector", "Scroll to bottom before selection" ].includes(label)),
      [ [ "Match Selector", ".cell" ], [ "Scroll to bottom before selection", "Yes" ] ], "the review shows both");

    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const save = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).find((call) => (call.method === "POST") && (call.url === "/config/profiles"));

    assert.deepEqual((JSON.parse(save?.body ?? "{}") as { profile?: { channelSelection?: unknown } }).profile?.channelSelection, selection,
      "and the save writes both back");
  });

  test("a stored profile's Hide Selector edited to spaces shows no row in the review and a padded Dismiss Selector shows trimmed, each as the save writes it",
    async () => {

      await using ctx = await openLandingPage();

      showChannelsTab(ctx);
      routeFetch(ctx, { "/config/profiles": { body: LISTING } });
      ctx.evaluate("window.harnessExports.editUserProfile('four')");
      await ctx.flushAsync();

      for(const step of [ 2, 3, 4, 5 ]) {

        ctx.evaluate(NEXT);
        // eslint-disable-next-line no-await-in-loop -- each step's advance settles before the next one is pressed, as a person's presses do.
        await ctx.flushAsync();
        assert.equal(ctx.evaluate("document.querySelector('#wizard-modal [aria-current=\"step\"]')?.getAttribute('data-step')"), String(step),
          "precondition: the wizard reaches step " + String(step));

        // The third step holds the profile's own text fields, which the row types into there, as a person does.
        if(step === 3) {

          typeInto(ctx, "#wizard-field-hideSelector", "   ");
          typeInto(ctx, "#wizard-field-dismissSelector", "  .modal  ");
        }
      }

      assert.deepEqual(reviewRows(ctx), [ [ "Profile", "four" ], [ "Extends", "default" ], [ "Strategy", "tileClick" ], [ "Domain(s)", "four.example.test" ],
        [ "Service", "none" ], [ "Match Selector", ".cell" ], [ "Play Selector", ".play" ], [ "Dismiss Selector", ".modal" ] ],
      "the review shows no Hide Selector row, the Dismiss Selector trimmed and every other field as read");
    });
});

describe("profiles/wizard: the selectors Save & Test checks", () => {

  /**
   * Chooses a radio of the open wizard's step, as a person's choice does: the one of the name holding the value, or the first of the name.
   * @param ctx - The page.
   * @param name - The radios' name.
   * @param value - The radio's value, the first radio of the name when absent.
   */
  function choose(ctx: DisposableDomTestContext, name: string, value?: string): void {

    const selector = "#wizard-content input[name=\"" + name + "\"]" + ((value === undefined) ? "" : "[value=\"" + value + "\"]");

    ctx.evaluate("(() => { const radio = document.querySelector(" + JSON.stringify(selector) + "); radio.checked = true; " +
      "radio.dispatchEvent(new Event('change', { bubbles: true })); })();");
  }

  /**
   * Runs Save & Test's test of the open wizard's profile and its Check Selectors, reading the selectors the check posted.
   * @param ctx - The page, its profile wizard open.
   * @returns The selectors, by name in the order they were posted.
   */
  async function checkedSelectors(ctx: DisposableDomTestContext): Promise<[string, string][]> {

    installFetchSpy(ctx, { results: {}, success: true });
    ctx.evaluate("window.harnessExports.startProfileTest('four.example.test')");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    const check = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).find((call) => call.url === "/config/profiles/test/check");

    return Object.entries((JSON.parse(check?.body ?? "{}") as { selectors?: Record<string, string> }).selectors ?? {});
  }

  test("a Play Selector typed under Tile Click is left out once None is chosen, so Check Selectors is not offered", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openWizard()");
    typeInto(ctx, "#wizard-profile-name", "playless");
    choose(ctx, "baseProfile");
    ctx.evaluate(NEXT);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('#wizard-modal [aria-current=\"step\"]')?.getAttribute('data-step')"), "2",
      "precondition: the wizard reaches its strategy step");

    choose(ctx, "strategy", "tileClick");
    typeInto(ctx, "#wizard-content input[data-field=\"playSelector\"]", ".play");
    choose(ctx, "strategy", "none");
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.startProfileTest('four.example.test')");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('test-check-btn').hidden"), true, "a profile naming no strategy checks no Play Selector");
  });

  test("a stored profile's selectors are checked in the order the save writes them, the strategy's and then the profile's", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    routeFetch(ctx, { "/config/profiles": { body: LISTING } });
    ctx.evaluate("window.harnessExports.editUserProfile('four')");
    await ctx.flushAsync();

    assert.deepEqual(await checkedSelectors(ctx), [ [ "matchSelector", ".cell" ], [ "playSelector", ".play" ], [ "hideSelector", ".overlay" ],
      [ "dismissSelector", ".modal" ] ], "every selector field is checked with its value, in that order");
  });

  test("a Hide Selector and a Play Selector holding only spaces are neither checked nor saved", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    routeFetch(ctx, { "/config/profiles": { body: LISTING } });
    ctx.evaluate("window.harnessExports.editUserProfile('four')");
    await ctx.flushAsync();
    ctx.evaluate(NEXT);
    await ctx.flushAsync();
    typeInto(ctx, "#wizard-content input[data-field=\"playSelector\"]", "   ");
    ctx.evaluate(NEXT);
    await ctx.flushAsync();
    typeInto(ctx, "#wizard-field-hideSelector", "   ");

    assert.deepEqual(await checkedSelectors(ctx), [ [ "matchSelector", ".cell" ], [ "dismissSelector", ".modal" ] ], "the check posts neither");

    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const save = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).find((call) => (call.method === "POST") && (call.url === "/config/profiles"));
    const { profile } = JSON.parse(save?.body ?? "{}") as { profile?: { channelSelection?: Record<string, unknown>; hideSelector?: unknown } };

    assert.deepEqual({ hideSelector: profile?.hideSelector, selection: profile?.channelSelection }, { hideSelector: undefined,
      selection: { matchSelector: ".cell", strategy: "tileClick" } }, "and the save's body carries neither");
  });
});

describe("profiles/wizard: a new profile's name", () => {

  test("the wizard's first step passes a new name exactly when the server's profile store takes it as a key", async () => {

    // Names no builtin profile holds, so only the format and the length decide, the rule the page and the server share; the longest key the store takes and one past it.
    const names = [ "a", "z9", "myProfile", "my-profile-2", "1abc", "my_profile", "my-", "-my", "my profile", " lead", "été", "a".repeat(50), "a".repeat(51) ];

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);

    const answers: [string, boolean, boolean][] = [];

    for(const name of names) {

      ctx.evaluate("window.harnessExports.openWizard()");

      // eslint-disable-next-line no-await-in-loop -- each name is typed into a wizard opened afresh, one after another.
      const passed = (await nameStepAnswer(ctx, name)) === NAME_PASSED;

      answers.push([ name, passed, validateProfileKey(name, true) === undefined ]);
    }

    assert.deepEqual(answers.filter(([ , page, server ]) => page !== server), [], "no name passes on one side and is refused on the other");
    assert.deepEqual(answers.map(([ , page ]) => page), [ true, true, true, true, false, false, false, false, false, false, false, true, false ],
      "and the names the rule takes are the ones it states");
  });
});

describe("profiles/wizard: closing an edit", () => {

  test("a saved profile's edit, changed, asks Discard Changes? at its X, saying the changes to the profile have not been saved", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    routeFetch(ctx, { "/config/profiles": { body: LISTING } });
    ctx.evaluate("window.harnessExports.editUserProfile('four')");
    await ctx.flushAsync();
    ctx.evaluate(NEXT);
    await ctx.flushAsync();
    typeInto(ctx, "#wizard-content input[data-field=\"matchSelector\"]", ".changed");
    ctx.evaluate("document.querySelector('#wizard-modal .wizard-close').click();");
    await ctx.flushAsync();

    assert.deepEqual(readQuestion(ctx), { act: "Discard", open: true, sentence: "Your changes to four have not been saved.", title: "Discard Changes?",
      wayOut: "Keep Editing" });
  });
});
