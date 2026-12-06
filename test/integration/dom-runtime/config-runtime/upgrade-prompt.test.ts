/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade-prompt.test.ts: DOM-runtime coverage for the prompt the first visit after the upgrade opens: when it renders and opens, each variant's words, a list change
 * that saves nothing, Save My Order, a refusal it shows, and Keep Current Setup. What each answer leaves on disk reads across real boots in
 * test/integration/persistence/service-order-upgrade.test.ts. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */

import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { dialogOpen, hiddenOf, holdRequests, installFetchSpy, readAnnouncements, releaseHeld, routeFetch, settled } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/kit/clientActions.shared.ts");
const { CONFIG } = await import("../../../../src/config/settings/configuration.ts");
const { generateUpgradePromptModal } = await import("../../../../src/routes/config/channels/servicesPanel.ts");
const { setServiceOrder } = await import("../../../../src/config/services/services.ts");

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

  return (hiddenOf(ctx, PROMPT + "-error") === true) ? "" : ctx.evaluate("document.getElementById('" + PROMPT + "-error').textContent") as string;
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

      assert.equal(dialogOpen(ctx, PROMPT), true);
      assert.equal(ctx.evaluate("document.getElementById('" + PROMPT + "').contains(document.activeElement)"), true, "it takes the focus");

      ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

      assert.equal(dialogOpen(ctx, PROMPT), true);
    });
  });

  test("it stays closed under a first visit's setup wizard, which goes first", async () => {

    await withPrompt(LIST, async (ctx) => {

      assert.equal(dialogOpen(ctx, PROMPT), false);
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

      assert.equal(dialogOpen(ctx, PROMPT), true, "a check leaves the prompt open");
      assert.equal(ctx.evaluate("document.querySelector('#" + PROMPT + " .service-leave-notice').hidden"), true, "a list leaving nothing out says nothing");

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"hulu\"] [data-service-control=\"box\"]').click();");

      assert.deepEqual(promptRows(ctx), ["direct"]);
      assert.equal(ctx.document.querySelector("#" + PROMPT + " .service-leave-notice")?.textContent,
        "If you save this list, 2 of your channels leave your playlist and lineup, because they are only on services you unchecked.");
      assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "nothing goes until an answer");
    });
  });

  test("a check that changes the notice's sentence speaks it once on the notice, and a recount that keeps the sentence or empties it says nothing", async () => {

    await withPrompt(LIST, async (ctx) => {

      const notice = "#" + PROMPT + " .service-leave-notice";
      const sentence = "If you save this list, 2 of your channels leave your playlist and lineup, because they are only on services you unchecked.";

      // What has been spoken on the prompt's leave notice, in order.
      const spoken = (): { priority: string; words: string }[] => readAnnouncements(ctx, { key: "class", selector: notice })
        .filter(({ on }) => on === "service-leave-notice").map(({ priority, words }) => ({ priority, words }));

      ctx.evaluate("document.querySelector('" + notice + "').setAttribute('data-channel-tag-sets', '" + JSON.stringify([{ count: 2, tags: ["hulu"] }]) + "');");
      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"hulu\"] [data-service-control=\"box\"]').click();");

      const changed = spoken();

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"cox\"] [data-service-control=\"box\"]').click();");

      assert.equal(ctx.document.querySelector(notice)?.textContent, sentence, "precondition: the second check leaves the sentence as it was");
      assert.deepEqual({ after: spoken(), changed }, { after: [{ priority: "normal", words: sentence }], changed: [{ priority: "normal", words: sentence }] },
        "the new sentence is spoken once at normal priority, and the recount that leaves it says nothing");

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"hulu\"] [data-service-control=\"box\"]').click();");

      assert.deepEqual({ hidden: ctx.evaluate("document.querySelector('" + notice + "').hidden"), text: ctx.document.querySelector(notice)?.textContent },
        { hidden: true, text: "" }, "precondition: checking Hulu back empties the sentence and hides the notice");
      assert.deepEqual(spoken(), [{ priority: "normal", words: sentence }], "the recount that empties the sentence says nothing");
    });
  });

  test("Save My Order posts the rows in their order, closes the prompt, and lands as a list save does", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("document.querySelector('#" + PROMPT + " .service-row[data-tag=\"cox\"] [data-service-control=\"grip\"]').dispatchEvent(" +
        "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowUp' }));");
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, PROMPT), false);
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

      assert.equal(dialogOpen(ctx, PROMPT), true, "the prompt stays");
      assert.equal(promptError(ctx), "Each service on the list must be one PrismCast offers.");
      assert.deepEqual(settled(ctx).toasts, [], "the reason shows where the user answers");

      routeFetch(ctx, { "/config/service-order": { body: { services: LIST, success: true } } });
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, PROMPT), false, "the press after a refusal goes");
    });
  });

  test("a refused save's sentence is spoken at high priority on the prompt's error line, and the press after it, which clears the line, says nothing of its own",
    async () => {

      await withPrompt(LIST, async (ctx) => {

        // What has been spoken on the prompt's error line, in order.
        const spoken = (): { priority: string; words: string }[] => readAnnouncements(ctx, { key: "id", selector: ".wizard-error" })
          .filter(({ on }) => on === (PROMPT + "-error")).map(({ priority, words }) => ({ priority, words }));
        const refusal = { priority: "high", words: "Each service on the list must be one PrismCast offers." };

        routeFetch(ctx, { "/config/service-order": { body: { error: refusal.words, success: false }, ok: false } });
        ctx.evaluate("document.querySelector('" + SAVE + "').click();");
        await ctx.flushAsync();

        const refused = spoken();

        routeFetch(ctx, { "/config/service-order": { body: { services: LIST, success: true } } });
        ctx.evaluate("document.querySelector('" + SAVE + "').click();");
        await ctx.flushAsync();

        assert.equal(dialogOpen(ctx, PROMPT), false, "precondition: the press after the refusal goes");
        assert.deepEqual({ after: spoken(), refused }, { after: [refusal], refused: [refusal] }, "the refusal is spoken once at high priority on the error line, " +
          "and the clearing the next press makes says nothing");
      });
    });

  test("a save that fails on the way out says so in the prompt, in the words a list save fails with", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
      ctx.evaluate("document.querySelector('" + SAVE + "').click();");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, PROMPT), true);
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
      assert.equal(dialogOpen(ctx, PROMPT), true, "and the prompt waits for it");

      await releaseHeld(ctx, { method: "POST", urlEnd: "/config/service-order" });

      assert.equal(dialogOpen(ctx, PROMPT), false);
    });
  });

  test("Keep Current Setup posts its route alone, closes the prompt, and leaves the list and the rows where they stand", async () => {

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("(() => { const send = window.fetch; window.harnessSent = []; window.fetch = (url, options) => { " +
        "window.harnessSent.push({ body: options?.body, url }); return send(url, options); }; })();");
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.deepEqual((ctx.evaluateJson("window.harnessSent") as SentRequest[]).map(({ url }) => url), ["/config/channels/services-prompt-closed"]);
      assert.equal(dialogOpen(ctx, PROMPT), false);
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

      assert.equal(dialogOpen(ctx, PROMPT), false);
      assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Not saved."]);
    });

    await withPrompt(LIST, async (ctx) => {

      ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.equal(dialogOpen(ctx, PROMPT), false);
      assert.equal(CONFIG.channels.servicesUpgrade, "prompt", "the state stands, so the next visit asks again");
    });
  });

  test("a Keep the server refuses closes the prompt and says nothing, as one whose request fails does", async () => {

    // The prompt has no X and takes no second answer while one is out, so Keep closes it however its request ends, and a close the server never took only
    // means the next visit asks again, so nothing is said.
    const keep = async (routes: Parameters<typeof routeFetch>[1]): Promise<void> => withPrompt(LIST, async (ctx) => {

      assert.equal(dialogOpen(ctx, PROMPT), true, "precondition: the prompt is open");

      routeFetch(ctx, routes);
      ctx.evaluate("document.querySelector('" + KEEP + "').click();");
      await ctx.flushAsync();

      assert.deepEqual({ open: dialogOpen(ctx, PROMPT), toasts: settled(ctx).toasts }, { open: false, toasts: [] }, "the prompt closes and nothing is said");
    });

    await keep({ "/config/channels/services-prompt-closed": { body: { error: "The settings file could not be read.", success: false }, ok: false, status: 500 } });
    await keep({ "/config/channels/services-prompt-closed": { throws: true } });
  });
});
