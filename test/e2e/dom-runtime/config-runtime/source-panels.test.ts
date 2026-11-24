/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * source-panels.test.ts: DOM-runtime coverage for the Log in and Channel health panels a channel's row opens: the one portal on the body, what each view holds, how a
 * rebuilt row and a late answer leave it, and where its Log in goes. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */
import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { clickRowAction, excludeFromHdhr, failHeld, getDisplay, holdRequests, installFetchSpy, openEditor, releaseHeld, routeFetch, settled, showChannelsTab } =
  await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/clientActions.shared.ts");
const { markSignInVerified } = await import("../../../../src/config/health.ts");
const { setServiceOrder } = await import("../../../../src/config/services.ts");

/**
 * Saves a service list for the length of a row, so each source on a listed service is one a tune can use and the login panel lists it.
 * @param tags - The services, in rank order.
 * @returns The handle whose disposal clears the list.
 */
function listServices(tags: readonly string[]): Disposable {

  setServiceOrder(tags);

  return { [Symbol.dispose]: (): void => { setServiceOrder([]); } };
}

// The panel, as a script expression.
const PANEL = "document.getElementById('channel-source-panel')";

// The request a row holds back, so that a newer panel lands ahead of it.
const OLDER_PANEL = { method: "GET", urlEnd: "/config/channels/cnn/login-panel" };

/**
 * The script expression reaching a row's panel icon.
 * @param key - The channel key.
 * @param view - The icon.
 * @returns The expression.
 */
function iconOf(key: string, view: "health" | "login"): string {

  return "document.querySelector('#display-row-" + key + " .btn-icon-" + view + "')";
}

/**
 * Presses a row's panel icon through the page's delegated dispatcher, with the focus on it, as a keyboard press leaves it, and settles.
 * @param ctx - The page.
 * @param key - The channel key.
 * @param view - The icon.
 */
async function pressIcon(ctx: DisposableDomTestContext, key: string, view: "health" | "login"): Promise<void> {

  ctx.evaluate("(() => { const icon = " + iconOf(key, view) + "; icon.focus(); icon.click(); })();");
  await ctx.flushAsync();
}

/**
 * Reads whether the panel shows.
 * @param ctx - The page.
 * @returns Whether it does.
 */
function panelOpen(ctx: DisposableDomTestContext): boolean {

  return ctx.evaluate(PANEL + ".classList.contains('show')") as boolean;
}

/**
 * Reads the login view's text.
 * @param ctx - The page.
 * @returns The text.
 */
function loginText(ctx: DisposableDomTestContext): string {

  return String(ctx.evaluate(PANEL + ".querySelector('.source-panel-login').textContent"));
}

/**
 * Holds each login panel request until the row answers it by its URL, so a row chooses the order answers land in.
 * @param ctx - The page.
 */
function holdPanelAnswers(ctx: DisposableDomTestContext): void {

  ctx.evaluate("window.harnessAnswers = {}; window.fetch = (url) => new Promise((resolve) => { window.harnessAnswers[url] = (panelHtml) => " +
    "resolve({ ok: true, json: () => Promise.resolve({ panelHtml, success: true }) }); });");
}

/**
 * Answers a held login panel request.
 * @param ctx - The page.
 * @param key - The channel key the request names.
 * @param panelHtml - The panel the answer carries.
 */
async function answerPanel(ctx: DisposableDomTestContext, key: string, panelHtml: string): Promise<void> {

  ctx.evaluate("window.harnessAnswers['/config/channels/" + key + "/login-panel'](" + JSON.stringify(panelHtml) + ");");
  await ctx.flushAsync();
}

describe("the login panel", () => {

  test("the icon opens the one portal on the body, listing each usable source with its state and button, and the icon pass runs over what landed", async () => {

    await using ctx = await openLandingPage();
    using _services = listServices([ "direct", "hulu" ]);

    markSignInVerified({ id: "hulu", kind: "signIn" });

    await pressIcon(ctx, "cnn", "login");

    assert.equal(panelOpen(ctx), true, "the panel shows");
    assert.equal(ctx.evaluate(PANEL + ".parentElement === document.body"), true, "and sits on the body, outside every row");
    assert.equal(ctx.evaluate("document.querySelectorAll('#channel-source-panel').length"), 1);
    assert.match(loginText(ctx), /Login for CNN's Sources/);

    const rows = ctx.evaluateJson("Array.from(" + PANEL + ".querySelectorAll('.login-alert-row'), (row) => ({ button: row.querySelector('button').textContent, " +
      "name: row.querySelector('.provider-display').textContent, state: row.querySelector('.login-alert-words').textContent }))") as
      { button: string; name: string; state: string }[];

    assert.deepEqual(rows.find(({ name }) => name === "Hulu"), { button: "Log in again", name: "Hulu", state: "Verified" });
    assert.deepEqual(rows.find(({ name }) => name === "CNN.com"), { button: "Log in", name: "CNN.com", state: "Not yet verified" });
    assert.equal(ctx.evaluate("Array.from(" + PANEL + ".querySelectorAll('.provider-display')).every((span) => span.getAttribute('data-processed') === '1')"), true,
      "the icon pass reaches every span the answer placed");
    assert.equal(ctx.evaluate(PANEL + ".querySelector('.provider-display img') !== null"), true, "so a source with a domain draws its icon");
    assert.equal(ctx.evaluate(PANEL + ".getAttribute('aria-label')"), "Login status for CNN", "the panel takes its name from the icon that opened it");
    assert.equal(ctx.evaluate("document.activeElement === " + PANEL + ".querySelector('.source-panel-login button')"), true,
      "the focus goes into the panel, whose buttons a keyboard could not otherwise reach");
  });

  test("a press on the same icon closes it, a press on another row's moves it, and a click inside it leaves it open while one outside closes it", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "login");
    await pressIcon(ctx, "cnn", "login");

    assert.equal(panelOpen(ctx), false, "the same icon closes it");

    await pressIcon(ctx, "cnn", "login");
    await pressIcon(ctx, "abc", "login");

    assert.equal(panelOpen(ctx), true, "another row's icon leaves it open");
    assert.match(loginText(ctx), /Login for ABC's Sources/, "on that row's channel");

    ctx.evaluate(PANEL + ".querySelector('.source-panel-heading').click();");

    assert.equal(panelOpen(ctx), true, "a click inside it leaves it open");

    ctx.evaluate("document.querySelector('.channel-table').click();");

    assert.equal(panelOpen(ctx), false, "a click outside it closes it");
  });

  test("a patch rebuilding the row leaves the open panel open with what it fetched, and the rebuilt icon closes it", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "login");

    const before = loginText(ctx);

    ctx.evaluate("window.harnessOldIcon = " + iconOf("cnn", "login") + ";");
    excludeFromHdhr(ctx, "cnn");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessOldIcon.isConnected"), false, "precondition: the patch rebuilt the row");
    assert.equal(panelOpen(ctx), true, "the panel stays open");
    assert.equal(loginText(ctx), before, "with what it fetched");

    await pressIcon(ctx, "cnn", "login");

    assert.equal(panelOpen(ctx), false, "the rebuilt icon closes it, because the panel's record names the channel rather than the icon");
  });

  test("Escape closes it and gives the focus to the row's icon, the rebuilt one after a patch, and a keydown already handled leaves it open", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "login");
    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, isComposing: true, key: 'Escape' }));");

    assert.equal(panelOpen(ctx), true, "an input method's Escape is the input method's");

    ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }); event.preventDefault(); " +
      "document.dispatchEvent(event); })();");

    assert.equal(panelOpen(ctx), true, "a keydown already handled is left alone");

    excludeFromHdhr(ctx, "cnn");
    await ctx.flushAsync();
    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(panelOpen(ctx), false, "Escape closes it");
    assert.equal(ctx.evaluate("document.activeElement === " + iconOf("cnn", "login")), true, "and the focus goes to the icon the rebuilt row holds");
  });

  test("Escape with the focus on the page's body, where a click on the panel's text or a rebuilt icon leaves it, gives the focus to the row's icon", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "login");
    ctx.evaluate("document.activeElement.blur();");

    assert.equal(ctx.evaluate("document.activeElement === document.body"), true, "precondition: the page's body holds the focus");

    ctx.evaluate("document.body.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(panelOpen(ctx), false, "Escape closes the panel");
    assert.equal(ctx.evaluate("document.activeElement === " + iconOf("cnn", "login")), true, "and the row's icon takes the focus");
  });

  test("an answer for a panel since moved to another channel is dropped, whichever lands first", async () => {

    await using ctx = await openLandingPage();

    holdPanelAnswers(ctx);
    await pressIcon(ctx, "cnn", "login");
    await pressIcon(ctx, "abc", "login");
    await answerPanel(ctx, "abc", "<div class=\"source-panel-heading\">Second</div>");
    await answerPanel(ctx, "cnn", "<div class=\"source-panel-heading\">First</div>");

    assert.equal(panelOpen(ctx), true);
    assert.equal(loginText(ctx), "Second", "the older answer lands on nothing");
  });

  for(const { finish, name } of [

    { finish: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, OLDER_PANEL), name: "failed" },
    { finish: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, OLDER_PANEL, "Only a channel in the channel list has a login panel."),
      name: "refused" }
  ]) {

    test("a late " + name + " answer for a panel since moved to another channel leaves the newer panel open, and says nothing", async () => {

      await using ctx = await openLandingPage();

      holdRequests(ctx, [OLDER_PANEL]);
      await pressIcon(ctx, "cnn", "login");
      await pressIcon(ctx, "abc", "login");

      const newer = loginText(ctx);

      assert.match(newer, /^Login for ABC/, "precondition: the newer panel landed");

      await finish(ctx);

      assert.equal(panelOpen(ctx), true);
      assert.equal(loginText(ctx), newer, "the newer panel holds what it fetched");
      assert.deepEqual(settled(ctx).toasts, [], "an answer for a panel since moved says nothing");
    });
  }

  test("an answer for a panel since closed fills nothing, and one for a panel reopened on the same channel gives way to the newer", async () => {

    await using ctx = await openLandingPage();

    holdPanelAnswers(ctx);
    await pressIcon(ctx, "cnn", "login");
    await pressIcon(ctx, "cnn", "login");
    await answerPanel(ctx, "cnn", "<div class=\"source-panel-heading\">Late</div>");

    assert.equal(panelOpen(ctx), false);
    assert.equal(loginText(ctx), "", "the closed panel stays empty");

    await pressIcon(ctx, "cnn", "login");
    ctx.evaluate("window.harnessFirst = window.harnessAnswers['/config/channels/cnn/login-panel'];");
    ctx.evaluate("window.harnessExports.dropdowns.close();");
    await pressIcon(ctx, "cnn", "login");
    await answerPanel(ctx, "cnn", "<div class=\"source-panel-heading\">Newer</div>");
    ctx.evaluate("window.harnessFirst('<div class=\"source-panel-heading\">Older</div>');");
    await ctx.flushAsync();

    assert.equal(loginText(ctx), "Newer", "the answer of the open the user left is dropped");
  });

  test("a landing places the panel against the box its icon had as it opened, in place, after a rebuild whose new icon answers another box, and after a rebuild " +
    "that leaves the row no login icon", async () => {

    /* The DOM lays nothing out, so the row plants the box of the icon it presses, and each landing's placement records the box its anchor answers. A rebuild is a copy of
     * the row put in its place, so each icon the copy holds is a new element standing where the row's stood. The landings are read together, so a reading shows
     * every case that differs.
     */
    await using ctx = await openLandingPage({ standIns: { "webui/kit/portal.ts": "export function positionPortal(menu, anchor) { if(!(anchor instanceof Element)) " +
      "{ window.harnessBoxes.push(anchor.getBoundingClientRect()); } }\n" } });

    const openedBox = { bottom: 130, left: 40, right: 60, top: 110 };
    const movedBox = { bottom: 930, left: 40, right: 60, top: 910 };
    const landings: { boxes: unknown; open: boolean; text: string }[] = [];

    holdPanelAnswers(ctx);
    ctx.evaluate("window.harnessBoxes = [];");

    // Closes the panel, empties the placements, plants the box of a row's login icon, keeps the icon, and presses it.
    const open = async (key: string): Promise<void> => {

      ctx.evaluate("window.harnessExports.dropdowns.close(); window.harnessBoxes = []; window.harnessOpener = " + iconOf(key, "login") + "; " +
        "window.harnessOpener.getBoundingClientRect = () => (" + JSON.stringify(openedBox) + ");");
      await pressIcon(ctx, key, "login");
    };

    // Answers the row's held request with a panel naming the case, and reads the placements, whether the panel shows and the text the landing leaves.
    const land = async (key: string, text: string): Promise<void> => {

      await answerPanel(ctx, key, "<div class=\"source-panel-heading\">" + text + "</div>");
      landings.push({ boxes: ctx.evaluateJson("window.harnessBoxes"), open: panelOpen(ctx), text: loginText(ctx) });
    };

    // A rebuild of a row, as a script expression answering the copy it puts in the row's place. The icon it takes off the page answers the zero box a browser
    // gives an element off the page, so a landing that measured that icon rather than the box kept at the open reads zeros.
    const rebuilt = (key: string): string => "(() => { const row = document.getElementById('display-row-" + key + "'); const copy = row.cloneNode(true); " +
      "row.replaceWith(copy); window.harnessOpener.getBoundingClientRect = () => ({ bottom: 0, left: 0, right: 0, top: 0 }); return copy; })()";

    await open("cnn");
    await land("cnn", "In place");

    await open("abc");
    ctx.evaluate(rebuilt("abc") + ".querySelector('.btn-icon-login').getBoundingClientRect = () => (" + JSON.stringify(movedBox) + ");");

    assert.equal(ctx.evaluate("window.harnessOpener.isConnected"), false, "precondition: the rebuild took the icon that opened the panel off the page");

    await land("abc", "Moved");

    await open("cnn");
    ctx.evaluate(rebuilt("cnn") + ".querySelector('.btn-icon-login').remove();");

    assert.equal(ctx.evaluate(iconOf("cnn", "login") + " === null"), true, "precondition: the rebuilt row holds no login icon");

    await land("cnn", "Iconless");

    assert.deepEqual(landings, [

      { boxes: [openedBox], open: true, text: "In place" },
      { boxes: [openedBox], open: true, text: "Moved" },
      { boxes: [openedBox], open: true, text: "Iconless" }
    ], "each landing places the panel once against the box its icon had as it opened, never the rebuilt icon's, and the open panel takes the answer each time");
  });

  test("a refusal and a failed request close the panel and say so", async () => {

    await using ctx = await openLandingPage();

    routeFetch(ctx, {

      "/config/channels/abc/login-panel": { throws: true },
      "/config/channels/cnn/login-panel": { body: { error: "Only a channel in the channel list has a login panel.", success: false }, ok: false }
    });
    await pressIcon(ctx, "cnn", "login");

    assert.equal(panelOpen(ctx), false, "a refusal closes the panel");

    await pressIcon(ctx, "abc", "login");

    assert.equal(panelOpen(ctx), false, "a failed request closes it too");
    assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), [ "Failed to load the login panel: Only a channel in the channel list has a login panel.",
      "Failed to load the login panel: The request failed." ]);
  });
});

describe("the login panel's Log in", () => {

  test("a website the channel tunes after another service posts its own URL, never the channel, and a provider's posts its service", async () => {

    await using ctx = await openLandingPage();
    using _services = listServices([ "hulu", "direct" ]);

    await pressIcon(ctx, "cnn", "login");

    assert.match(loginText(ctx), /CNN\.com/, "precondition: the panel lists the website the list ranks after Hulu");

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    ctx.evaluate(PANEL + ".querySelector('button[data-url]').click();");
    await ctx.flushAsync();

    assert.equal(panelOpen(ctx), false, "the Log in closes the panel, so the login box is not left beneath it");
    assert.equal(getDisplay(ctx, "login-modal"), "flex", "and the box shows");

    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");
    ctx.evaluate(PANEL + ".querySelector('button[data-service=\"hulu\"]').click();");
    await ctx.flushAsync();

    const logins = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/auth/login");

    assert.deepEqual(logins.map(({ body }) => JSON.parse(body ?? "{}") as unknown), [ { url: "https://www.cnn.com/videos/cnn" }, { service: "hulu" } ],
      "the website's Log in names its URL, and the provider's names its service");
  });

  test("hiding the box a panel's Log in opened gives the focus to the row's icon, because the panel has hidden the button that started it", async () => {

    await using ctx = await openLandingPage();
    using _services = listServices([ "direct", "hulu" ]);

    await pressIcon(ctx, "cnn", "login");

    ctx.evaluate("window.setInterval = () => 0;");
    installFetchSpy(ctx);
    showChannelsTab(ctx);
    ctx.evaluate(PANEL + ".querySelector('button[data-service=\"hulu\"]').click();");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('login-modal'));");

    assert.equal(ctx.evaluate("document.activeElement === " + iconOf("cnn", "login")), true);
  });
});

describe("the health panel", () => {

  test("the icon opens the row's own sentence and Open Sources, which opens the channel's editor and closes the panel", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "health");

    assert.equal(panelOpen(ctx), true);
    assert.equal(ctx.evaluate(PANEL + ".querySelector('.source-panel-sentence').textContent"), "Not yet tuned.", "the panel reads the row's title");
    assert.equal(ctx.evaluate(PANEL + ".querySelector('.source-panel-health').hidden"), false);
    assert.equal(ctx.evaluate(PANEL + ".getAttribute('aria-label')"), "Health for CNN");
    assert.equal(ctx.evaluate("document.activeElement.textContent"), "Open Sources", "the focus goes to the panel's one control");

    ctx.evaluate("document.activeElement.click();");
    await ctx.flushAsync();

    assert.equal(panelOpen(ctx), false, "Open Sources closes the panel");
    assert.equal(ctx.evaluate("document.getElementById('edit-channel-form-cnn') !== null"), true, "and opens the channel's editor");
  });

  test("the editor Open Sources opened gives the focus back to the row's Sources cell", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    await pressIcon(ctx, "cnn", "health");
    ctx.evaluate("document.activeElement.click();");
    await ctx.flushAsync();

    assert.equal(openEditor(ctx), "cnn", "precondition: Open Sources opened the editor");

    clickRowAction(ctx, "channel-editor", ACTIONS.hideEditForm);

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#display-row-cnn .sources-cell')"), true,
      "the Sources cell should hold the focus, because the panel's hidden button cannot take it");
  });

  test("the views share the panel, each hiding what another placed", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "login");
    await pressIcon(ctx, "cnn", "health");

    assert.equal(panelOpen(ctx), true, "a row's other icon leaves the panel open, on that view");
    assert.equal(loginText(ctx), "", "the login view is empty");
    assert.equal(ctx.evaluate(PANEL + ".querySelector('.source-panel-health').hidden"), false);

    await pressIcon(ctx, "cnn", "login");

    assert.equal(ctx.evaluate(PANEL + ".querySelector('.source-panel-health').hidden"), true, "the health view hides for the login view");
    assert.match(loginText(ctx), /Login for CNN's Sources/);
  });

  test("Escape gives the focus back to the health icon", async () => {

    await using ctx = await openLandingPage();

    await pressIcon(ctx, "cnn", "health");
    ctx.evaluate("document.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

    assert.equal(panelOpen(ctx), false);
    assert.equal(ctx.evaluate("document.activeElement === " + iconOf("cnn", "health")), true);
  });
});
