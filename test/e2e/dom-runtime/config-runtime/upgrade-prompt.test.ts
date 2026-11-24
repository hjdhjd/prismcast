/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade-prompt.test.ts: DOM-runtime coverage for the prompt the first visit after the upgrade opens: when it renders and opens, each variant's words, a list change
 * that saves nothing, Save My Order, a refusal it shows, and Keep Current Setup. What each answer leaves on disk reads across real boots in
 * test/e2e/persistence/service-order-upgrade.test.ts. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { getDisplay, holdRequests, installFetchSpy, installHoldRig, pointerEvent, releaseHeld, routeFetch, rowTop, settled } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.shared.ts");
const { CONFIG } = await import("../../../../src/config/index.ts");
const { generateUpgradePromptModal } = await import("../../../../src/routes/config/channels/servicesPanel.ts");
const { setServiceOrder } = await import("../../../../src/config/services.ts");

const PROMPT = "services-prompt";
const SAVE = "#" + PROMPT + " [data-click-action=\"" + ACTIONS.saveServicesPrompt + "\"]";
const KEEP = "#" + PROMPT + " [data-click-action=\"" + ACTIONS.keepCurrentSetup + "\"]";
const LIST = [ "direct", "hulu", "cox" ];

// A request the page sent, the fields these rows read.
interface SentRequest {

  body?: string;
  url: string;
}

/**
 * Runs a row with the prompt owed under a list, and leaves neither behind, because the configuration and the running list outlive the page.
 * @param list - The service list the page is served under.
 * @param body - The row, given the page.
 * @param beforeScripts - What the row plants before the page's scripts run.
 */
async function withPrompt(list: readonly string[], body: (ctx: DisposableDomTestContext) => Promise<void>, beforeScripts?: (ctx: DisposableDomTestContext) => void):
Promise<void> {

  CONFIG.channels.serviceOrder = [...list];
  CONFIG.channels.servicesUpgrade = "prompt";

  try {

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      page.evaluate("document.getElementById('setup-modal').setAttribute('data-setup-completed', 'true');");
      beforeScripts?.(page);
    } });

    await body(ctx);
  } finally {

    CONFIG.channels.serviceOrder = [];
    CONFIG.channels.servicesUpgrade = "done";
    setServiceOrder([]);
  }
}

/**
 * Reads the tags of the prompt's ranked rows, in their order.
 * @param ctx - The page.
 * @returns The tags.
 */
function promptRows(ctx: DisposableDomTestContext): string[] {

  return ctx.evaluateJson("Array.from(document.querySelectorAll('#" + PROMPT + " .service-list-ranked .service-row')).map((row) => row.getAttribute('data-tag'))") as
    string[];
}

/**
 * Reads the error line the prompt shows, empty when it shows none.
 * @param ctx - The page.
 * @returns The sentence.
 */
function promptError(ctx: DisposableDomTestContext): string {

  return (getDisplay(ctx, PROMPT + "-error") === "none") ? "" : ctx.evaluate("document.getElementById('" + PROMPT + "-error').textContent") as string;
}

describe("the prompt's render", () => {

  test("the page carries no prompt unless one is owed", async () => {

    for(const state of [ "done", "order" ] as const) {

      CONFIG.channels.servicesUpgrade = state;

      assert.equal(generateUpgradePromptModal(), "", state + " owes no prompt");
    }

    CONFIG.channels.servicesUpgrade = "done";

    await using ctx = await openLandingPage();

    assert.equal(ctx.document.getElementById(PROMPT) !== null, false);
  });

  test("with a list saved it names the services the user had selected, and keeping the setup keeps them", async () => {

    await withPrompt(LIST, async (ctx) => {

      const html = generateUpgradePromptModal();

      for(const words of [ "Set Your Service Order",
        "A channel is often on several services. Rank the ones you have, and PrismCast tunes each channel from the first one that works, moving down the list when a " +
        "source fails.",
        "Any service choices you had set for individual channels were reset so you can set this up with the new order in view.",
        "These are the services you had selected, with Channel Website first and the rest alphabetical.",
        "Keeping your current setup keeps the services and order shown when this opened. You can change them any time on the Services tab.",
        "Keep Current Setup", "Save My Order" ]) {

        assert.ok(html.includes(words), words);
      }

      assert.equal(html.includes("wizard-close"), false, "each answer is a button of its own, so it has no X");
      assert.ok(html.includes("service-grip") && !html.includes("service-arrow"), "each ranked row holds a grip and no arrow");
      assert.deepEqual(promptRows(ctx), LIST);
    });
  });

  test("with no list saved it starts from Channel Website and says keeping the setup means no fallback", async () => {

    await withPrompt([], async (ctx) => {

      const html = generateUpgradePromptModal();

      for(const words of [ "This list starts with Channel Website and the services you have logged in to.",
        "Keeping your current setup changes nothing: every channel stays in your playlist and lineup and tunes as it does today, without falling back to another " +
        "service. Set your order on the Services tab to turn fallback on." ]) {

        assert.ok(html.includes(words), words);
      }

      assert.equal(html.includes("These are the services you had selected"), false);
      assert.equal(promptRows(ctx)[0], "direct");
    });
  });
});

describe("the prompt's open", () => {

  test("it opens alone as the configuration script ends, and Escape leaves it open because it has no X", async () => {

    await withPrompt(LIST, async (ctx) => {

      assert.equal(getDisplay(ctx, PROMPT), "flex");
      assert.equal(ctx.evaluate("document.getElementById('" + PROMPT + "').contains(document.activeElement)"), true, "it takes the focus");
      assert.equal(ctx.evaluate("document.body.style.overflow"), "hidden", "and the scroll lock");

      ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

      assert.equal(getDisplay(ctx, PROMPT), "flex");
    });
  });

  test("it stays closed under a first visit's setup wizard, which goes first", async () => {

    await withPrompt(LIST, async (ctx) => {

      assert.equal(getDisplay(ctx, PROMPT), "none");
    }, (ctx) => {

      ctx.evaluate("document.getElementById('setup-modal').setAttribute('data-setup-completed', 'false');");
    });
  });
});

describe("the prompt's answers", () => {

  test("a move and a check save nothing, and a check recounts its notice", async () => {

    await withPrompt(LIST, async (ctx) => {

      installFetchSpy(ctx, { success: true });
      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"cox\"] [data-service-control=\"grip\"]').dispatchEvent(" +
        "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowUp' }));");

      assert.deepEqual(promptRows(ctx), [ "direct", "cox", "hulu" ]);

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-leave-notice').setAttribute('data-channel-tag-sets', '" +
        JSON.stringify([{ count: 2, tags: ["hulu"] }]) + "');");
      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"cox\"] [data-service-control=\"box\"]').click();");

      assert.equal(getDisplay(ctx, PROMPT), "flex", "a check leaves the prompt open");
      assert.equal(ctx.evaluate("document.querySelector('#" + PROMPT + " .service-leave-notice').hidden"), true, "a list leaving nothing out says nothing");

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"hulu\"] [data-service-control=\"box\"]').click();");

      assert.deepEqual(promptRows(ctx), ["direct"]);
      assert.equal(ctx.document.querySelector("#" + PROMPT + " .service-leave-notice")?.textContent,
        "If you save this list, 2 of your channels leave your playlist and lineup, because they are only on services you unchecked.");
      assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "nothing goes until an answer");
    });
  });

  test("a row held in the prompt lands where it is let go, saves nothing, and the prompt closing under it ends the hold with the order as it stood", async () => {

    await withPrompt(LIST, async (ctx) => {

      const grip = (tag: string): string => "document.querySelector('#" + PROMPT + " .service-row[data-tag=\"" + tag + "\"] .service-grip')";

      installFetchSpy(ctx, { success: true });
      installHoldRig(ctx);
      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("cox") });
      pointerEvent(ctx, "pointerup", rowTop(1));

      assert.deepEqual(promptRows(ctx), [ "direct", "cox", "hulu" ], "the row lands");
      assert.equal(ctx.document.querySelector("#" + PROMPT + " .service-list-status")?.textContent, "Cox Contour TV moved to 2 of 3.", "it speaks");
      assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "the prompt holds it until an answer");

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("hulu") });
      pointerEvent(ctx, "pointermove", 800);
      ctx.evaluate("window.harnessRunFrame();");

      assert.ok((ctx.evaluate("document.getElementById('services-prompt-content').scrollTop") as number) > 0, "the row scrolls the modal's content");
      assert.equal(ctx.evaluate("document.scrollingElement.scrollTop"), 0, "and never the page");

      ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('" + PROMPT + "'));");
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(ctx.evaluate("document.querySelectorAll('#" + PROMPT + " .service-row-lifted').length"), 0, "the hold is gone");
      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "and no frame waits");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(promptRows(ctx), [ "direct", "cox", "hulu" ], "the release moves nothing");
    });
  });

  test("Save My Order posts the rows in their order, closes the prompt, and lands as a list save does", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"cox\"] [data-service-control=\"grip\"]').dispatchEvent(" +
        "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowUp' }));");
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "none");
      assert.equal(ctx.evaluate("document.body.style.overflow"), "", "the scroll lock goes with it");
      assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Your order is saved."]);
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", "cox", "hulu" ], "the record takes the list from the answer");
      assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#channels-subtab-services .service-list-ranked .service-row')).map((row) => " +
        "row.getAttribute('data-tag'))"), [ "direct", "cox", "hulu" ], "the Services tab shows it");
    });
  });

  test("a refused save stays in the prompt and says why, and a press after it answers again", async () => {

    await withPrompt(LIST, async (ctx) => {

      routeFetch(ctx, { "/config/service-order": { body: { error: "Each service on the list must be one PrismCast offers.", success: false }, ok: false } });
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "flex", "the prompt stays");
      assert.equal(promptError(ctx), "Each service on the list must be one PrismCast offers.");
      assert.deepEqual(settled(ctx).toasts, [], "the reason shows where the user answers");

      routeFetch(ctx, { "/config/service-order": { body: { services: LIST, success: true } } });
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "none", "the press after a refusal goes");
    });
  });

  test("a save that fails on the way out says so in the prompt, in the words a list save fails with", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "flex");
      assert.equal(promptError(ctx), "Failed to save your services: Network down.");
    });
  });

  test("a second press while an answer is out sends nothing", async () => {

    await withPrompt(LIST, async (ctx) => {

      holdRequests(ctx, [{ method: "POST", urlEnd: "/config/service-order" }]);
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessHolds.length"), 1, "one answer is out");
      assert.equal(getDisplay(ctx, PROMPT), "flex", "and the prompt waits for it");

      await releaseHeld(ctx, { method: "POST", urlEnd: "/config/service-order" });

      assert.equal(getDisplay(ctx, PROMPT), "none");
    });
  });

  test("Keep Current Setup posts its route alone, closes the prompt, and leaves the list and the rows where they stand", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("(() => { const send = window.fetch; window.harnessSent = []; window.fetch = (url, options) => { " +
        "window.harnessSent.push({ body: options?.body, url }); return send(url, options); }; })();");
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.deepEqual((ctx.evaluateJson("window.harnessSent") as SentRequest[]).map(({ url }) => url), ["/config/channels/services-prompt-closed"]);
      assert.equal(getDisplay(ctx, PROMPT), "none");
      assert.equal(CONFIG.channels.servicesUpgrade, "done", "the route closed the prompt");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), LIST);
      assert.deepEqual(settled(ctx).toasts, []);
    });
  });

  test("a Keep the store refused closes the prompt and says the change is not saved, and one that never landed closes it for the next visit to ask again", async () => {

    await withPrompt(LIST, async (ctx) => {

      routeFetch(ctx, { "/config/channels/services-prompt-closed": { body: { persistenceWarning: "Not saved.", success: true } } });
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "none");
      assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Not saved."]);
    });

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.equal(getDisplay(ctx, PROMPT), "none");
      assert.equal(CONFIG.channels.servicesUpgrade, "prompt", "the state stands, so the next visit asks again");
    });
  });
});
