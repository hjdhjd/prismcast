/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channel-editor-tabs.test.ts: DOM-runtime coverage for the channel editor's Details and Sources tabs: typing across them, the keys that move between them, the rows the
 * page derives the Sources tab from, what one Save posts, how automatic ranking orders Next Tune Tries and what its select posts, a control's error on a tab out of
 * sight, the view a reload keeps, the suggestions a row's Settings ask for, and the profile reference that moves into the dialog. The harness and the guidance for
 * adding tests sit in config-runtime.helpers.ts.
 */

import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import type { HeardAnnouncement } from "./config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { EDIT_FORM_REQUEST, INHERITED_HOSTS, dialogOpen, editSelectorData, excludeFromHdhr, holdRequests, installFetchSpy, installHoldRig, isFocused, openEditForm,
  openEditor, pointerEvent, readAnnouncements, readPageFailures, recordPageFailures, releaseHeld, routeFetch, rowTop, servedDialog, settled, showChannelsTab,
  valueOf } = await import("./config-runtime.helpers.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { QUESTION_IDS } = await import("../../../../src/routes/root/question.shared.ts");
const { ACTIONS } = await import("../../../../src/routes/kit/clientActions.shared.ts");
const { mutateChannels } = await import("../../../../src/config/channels/store/loadedChannels.ts");
const { getChannelSource, getResolvedChannel, getSourceDomain, getSourceLabel, readTuneWalk, setServiceOrder } =
  await import("../../../../src/config/services/services.ts");
const { recordSourceFailure } = await import("../../../../src/config/services/demotion.ts");
const { CONFIG } = await import("../../../../src/config/settings/configuration.ts");
const { markSourceFailed } = await import("../../../../src/config/services/health/sourceHealth.ts");

const FORM = "document.getElementById('edit-channel-form-abc')";

// A body a save posts, the fields these rows read.
interface SaveBody {

  anchors?: Readonly<Record<string, boolean>>;
  automaticRanking?: boolean | null;
  name?: string;
  off?: readonly string[];
  order?: readonly string[];
  remove?: readonly string[];
  reset?: boolean;
  sources?: readonly { channelSelector: string; key: string; profile: string; url: string }[];
}

/**
 * Records the body of every PUT the page sends. Installed over the page's fetch, it sees each request and passes it on.
 * @param ctx - The page.
 */
function recordPuts(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { const send = window.fetch; window.harnessPuts = []; window.fetch = (url, opts) => { " +
    "if(opts && (opts.method === 'PUT')) window.harnessPuts.push(JSON.parse(opts.body)); return send(url, opts); }; })();");
}

/**
 * Presses the form's Save and settles.
 * @param ctx - The page.
 */
async function pressSave(ctx: DisposableDomTestContext): Promise<void> {

  ctx.evaluate(FORM + ".querySelector('button[type=\"submit\"]').click();");
  await ctx.flushAsync();
}

/**
 * Presses the form's Save on a page recording its PUTs.
 * @param ctx - The page.
 * @returns The bodies the page has sent.
 */
async function save(ctx: DisposableDomTestContext): Promise<readonly SaveBody[]> {

  await pressSave(ctx);

  return ctx.evaluateJson("window.harnessPuts") as SaveBody[];
}

/**
 * Presses the form's Save on a page recording its PUTs, for a row whose save goes.
 * @param ctx - The page.
 * @returns The body the press sent.
 */
async function saveOnce(ctx: DisposableDomTestContext): Promise<SaveBody> {

  const sent = (await save(ctx)).at(-1);

  assert.ok(sent, "the page sends a save");

  return sent;
}

/**
 * Reads the tab the form shows.
 * @param ctx - The page.
 * @returns The tab's name.
 */
function shownTab(ctx: DisposableDomTestContext): string {

  return ctx.evaluate(FORM + ".dataset.editorTab") as string;
}

/**
 * Reads the keys of the form's rows, in their order.
 * @param ctx - The page.
 * @returns The keys.
 */
function rowKeys(ctx: DisposableDomTestContext): string[] {

  return ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.source-row')).map((row) => row.dataset.sourceKey)") as string[];
}

/**
 * Reads a row out of the form as a script expression.
 * @param key - The row's source key.
 * @returns The expression.
 */
function row(key: string): string {

  return "Array.from(" + FORM + ".querySelectorAll('.source-row')).find((candidate) => candidate.dataset.sourceKey === '" + key + "')";
}

/**
 * The script expression reaching a row's grip.
 * @param key - The row's source key.
 * @returns The expression.
 */
function grip(key: string): string {

  return row(key) + ".querySelector('.service-grip')";
}

/**
 * Reads every announcement the page has made, in order, each with the source key of the form's row it was made on, null for any other element.
 * @param ctx - The page.
 * @returns The announcements.
 */
function spoken(ctx: DisposableDomTestContext): HeardAnnouncement[] {

  return readAnnouncements(ctx, { key: "data-source-key", selector: "#edit-channel-form-abc .source-row" });
}

/**
 * Presses one of a row's controls as a user does: Up or Down on its grip with the focus there, or a click on its box or its Settings.
 * @param ctx - The page.
 * @param key - The row's source key.
 * @param control - The control.
 */
function pressRow(ctx: DisposableDomTestContext, key: string, control: "down" | "on" | "settings" | "up"): void {

  if((control === "down") || (control === "up")) {

    ctx.evaluate("(() => { const target = " + grip(key) + "; target.focus(); target.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, " +
      "key: '" + ((control === "up") ? "ArrowUp" : "ArrowDown") + "' })); })();");

    return;
  }

  ctx.evaluate(row(key) + ".querySelector('" + ((control === "on") ? "[name=\"on\"]" : ".source-settings-toggle") + "').click();");
}

/**
 * Reads the words the tab derives from its rows.
 * @param ctx - The page.
 * @returns The words.
 */
function sourcesWords(ctx: DisposableDomTestContext): { mode: string; nextTune: string; summary: string; tab: string } {

  return ctx.evaluateJson("({ mode: " + FORM + ".querySelector('.source-mode').textContent, nextTune: " + FORM +
    ".querySelector('.source-next-tune-walk').textContent, summary: " + FORM + ".querySelector('.sources-summary-walk').textContent, " +
    "tab: document.getElementById('edit-tab-sources').textContent })") as { mode: string; nextTune: string; summary: string; tab: string };
}

/**
 * Serves the page under a list, runs the row, and clears the list and the channel's choice at its end, so the rows after it are served neither.
 * @param list - The service list.
 * @param body - The row, given the page.
 */
async function withList(list: readonly string[], body: (ctx: DisposableDomTestContext) => Promise<void>): Promise<void> {

  await using ctx = await openLandingPage();

  setServiceOrder(list);

  try {

    await body(ctx);
  } finally {

    setServiceOrder([]);
    await mutateChannels((data) => {

      delete data.channelSources["abc"];
    });
  }
}

describe("the tabs", () => {

  test("typing on one tab stands after a switch to the other, because every panel stays in the document, and one Save posts all of it", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");

    assert.equal(shownTab(ctx), "sources");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name", "the name stands on the tab out of sight");

    ctx.evaluate("document.getElementById('edit-abc-hulu-channelSelector').value = 'Typed Selector';");
    ctx.evaluate("document.getElementById('edit-tab-details').click();");

    assert.equal(shownTab(ctx), "details");
    assert.equal(valueOf(ctx, "edit-abc-hulu-channelSelector"), "Typed Selector", "the selector stands on the tab out of sight");

    const sent = await saveOnce(ctx);

    assert.equal(sent.name, "Typed Name");
    assert.equal(sent.sources?.find((source) => source.key === "abc-hulu")?.channelSelector, "Typed Selector");
  });

  test("the arrow keys, Home and End move the selection and the focus, wrapping at the ends", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const press = (key: string): void => {

      ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: '" + key + "' }));");
    };

    ctx.evaluate("document.getElementById('edit-tab-details').focus();");
    press("ArrowRight");

    assert.equal(shownTab(ctx), "sources");
    assert.equal(isFocused(ctx, "edit-tab-sources"), true);

    press("ArrowRight");
    assert.equal(shownTab(ctx), "details", "the arrow wraps past the last tab");
    press("ArrowLeft");
    assert.equal(shownTab(ctx), "sources", "and past the first");
    press("Home");
    assert.equal(shownTab(ctx), "details");
    press("End");
    assert.equal(shownTab(ctx), "sources");
    press("a");
    assert.equal(shownTab(ctx), "sources", "any other key leaves the tab");
  });

  test("each tab is a real button, the selected one alone a Tab stop in the render and after a switch, leaving Enter and Space to the browser and showing its " +
    "panel on a press", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const details = "edit-tab-details";
    const sources = "edit-tab-sources";
    const readStops = (): { attributes: (null | string)[]; stops: string[] } => ctx.evaluateJson("({ attributes: " + JSON.stringify([ details, sources ]) +
      ".map((id) => document.getElementById(id).getAttribute('tabindex')), " +
      "stops: window.harnessExports.tabStops(document.getElementById('channel-editor'))" +
      ".filter((control) => control.getAttribute('role') === 'tab').map((control) => control.id) })") as { attributes: (null | string)[]; stops: string[] };
    const keyStays = (id: string, key: string): boolean => ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, " +
      "key: '" + key + "' }); document.getElementById('" + id + "').dispatchEvent(event); return !event.defaultPrevented; })()") as boolean;

    assert.deepEqual(readStops(), { attributes: [ "0", "-1" ], stops: [details] }, "the selected tab alone is a stop as it renders");
    assert.equal(ctx.evaluate("document.getElementById('edit-tab-sources').tagName"), "BUTTON", "a real button, which takes Enter and Space as a press");

    for(const key of [ "Enter", " " ]) {

      assert.equal(keyStays("edit-tab-sources", key), true, "the press is left to the button");
      assert.equal(shownTab(ctx), "details", "the key itself moves nothing");
    }

    ctx.evaluate("document.getElementById('edit-tab-sources').click();");

    assert.equal(shownTab(ctx), "sources", "its press shows its panel");
    assert.deepEqual(readStops(), { attributes: [ "-1", "0" ], stops: [sources] }, "and the selected tab alone is a stop after a switch");

    ctx.evaluate("document.getElementById('edit-tab-details').click();");

    assert.equal(shownTab(ctx), "details", "the other's press shows its panel");
    assert.equal(isFocused(ctx, "edit-tab-details"), true, "the press leaves the focus on it");
  });

  test("Details' summary names the walk and switches to Sources, giving the focus to the tab because the summary goes out of sight", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).summary, "ABC.com, then Hulu, then Cox Contour TV");

      ctx.evaluate(FORM + ".querySelector('.sources-summary').click();");

      assert.equal(shownTab(ctx), "sources");
      assert.equal(isFocused(ctx, "edit-tab-sources"), true);
    });
  });

  test("Open Sources opens on the Sources tab with the first row's box focused, and a plain open on Details with the name focused", async () => {

    await using ctx = await openLandingPage();

    showChannelsTab(ctx);
    ctx.evaluate("document.querySelector('#display-row-abc [data-click-action=\"" + ACTIONS.openChannelSources + "\"]').click();");
    await ctx.flushAsync();

    assert.equal(shownTab(ctx), "sources");
    assert.equal(ctx.evaluate("document.activeElement === " + row(rowKeys(ctx)[0] ?? "") + ".querySelector('[name=\"on\"]')"), true);

    ctx.evaluate("window.harnessExports.hideEditForm('abc');");
    await openEditForm(ctx, "abc");

    assert.equal(shownTab(ctx), "details");
    assert.equal(isFocused(ctx, "edit-name-abc"), true);
  });
});

describe("the rows the tab derives from", () => {

  test("Up and Down on a grip move its row, renumber, keep the focus on the grip, and speak where it went, and no row holds an arrow", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ]);
      assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('.service-grip').getAttribute('aria-label')"), "Move Hulu", "the grip names the source");
      assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('.service-grip').tagName"), "BUTTON", "the grip is a real button");
      assert.equal(ctx.evaluate(FORM + ".querySelector('.service-arrow, [draggable]') !== null"), false, "no row holds an arrow or drags natively");

      const before = spoken(ctx).length;

      pressRow(ctx, "abc-hulu", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc", "abc-cox" ]);
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.service-rank')).map((rank) => rank.textContent)"), [ "1", "2", "3" ]);
      assert.equal(ctx.evaluate("document.activeElement === " + row("abc-hulu") + ".querySelector('.service-grip')"), true);
      assert.deepEqual(spoken(ctx).slice(before), [{ on: "abc-hulu", priority: "normal", words: "Hulu moved to 1 of 3." }], "the move speaks on its row");

      pressRow(ctx, "abc-hulu", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc", "abc-cox" ], "a press at the top moves nothing");
      assert.equal(ctx.evaluate("document.activeElement === " + row("abc-hulu") + ".querySelector('.service-grip')"), true, "and keeps the focus");
    });
  });

  test("a row's Settings is the table's icon button, labeled for its source, and still says what it opens and whether it is open", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");

      const button = row("abc") + ".querySelector('.source-settings-toggle')";
      const read = (attribute: string): string => ctx.evaluate(button + ".getAttribute('" + attribute + "')") as string;

      assert.ok(read("class").split(" ").includes("btn-icon"), "the table's icon button");
      assert.equal(ctx.evaluate(button + ".querySelector('svg') !== null"), true, "it draws the icon");
      assert.equal(ctx.evaluate(button + ".textContent.trim()"), "", "and no word");
      assert.equal(read("title"), "Settings");
      assert.equal(read("aria-label"), "Settings for ABC.com");
      assert.equal(read("aria-expanded"), "false");
      assert.equal(ctx.evaluate("document.getElementById('" + read("aria-controls") + "').closest('.source-row').dataset.sourceKey"), "abc", "it names its panel");

      pressRow(ctx, "abc", "settings");

      assert.equal(read("aria-expanded"), "true");
    });
  });

  test("a held row lands where it is let go, refreshing the ranks and Next Tune Tries, with no save of its own", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      installHoldRig(ctx);
      installFetchSpy(ctx, { success: true });

      const before = spoken(ctx).length;

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      pointerEvent(ctx, "pointermove", rowTop(0));
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(ctx.evaluate(row("abc-cox") + ".classList.contains('service-row-lifted')"), true, "the held row lifts");
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.source-row'), (each) => each.style.transform)"),
        [ "translateY(40px)", "translateY(40px)", "translateY(-80px)" ], "the rows it passes take its height, and it follows the pointer");
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.service-rank'), (rank) => rank.textContent)"), [ "2", "3", "1" ],
        "the numbers follow");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowKeys(ctx), [ "abc-cox", "abc", "abc-hulu" ]);
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.service-rank')).map((rank) => rank.textContent)"), [ "1", "2", "3" ]);
      assert.equal(sourcesWords(ctx).nextTune, "Cox Contour TV → ABC.com → Hulu");
      assert.deepEqual(spoken(ctx).slice(before), [{ on: "abc-cox", priority: "normal", words: "Cox Contour TV moved to 1 of 3." }], "the move speaks on its row");
      assert.equal(ctx.evaluate("document.querySelectorAll('.service-row-lifted, .service-list-sliding').length"), 0);
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.source-row'), (each) => each.style.transform)"), [ "", "", "" ],
        "the rows take no transform");
      assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "a move holds in the form until Save");
    });
  });

  test("a row a tune tries last stays named last in Next Tune Tries after a move, as the walk the server worded tries it", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      // The website failed recently, so the server marks its row data-demoted and names it last; the boot's reset empties the memory for the next row.
      const website = getResolvedChannel("abc");

      assert.ok(website, "precondition: the catalog holds abc");
      recordSourceFailure({ channel: website, phrase: "did not find the channel", sourceKey: "abc" });

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      installHoldRig(ctx);

      assert.equal(sourcesWords(ctx).nextTune, "Hulu → Cox Contour TV → ABC.com", "precondition: the server names the website last");

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      pointerEvent(ctx, "pointermove", rowTop(0));
      ctx.evaluate("window.harnessRunFrame();");
      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowKeys(ctx), [ "abc-cox", "abc", "abc-hulu" ], "the rows take the move");
      assert.equal(sourcesWords(ctx).nextTune, "Cox Contour TV → Hulu → ABC.com", "and Next Tune Tries still names the website last");
      assert.equal(sourcesWords(ctx).summary, "Cox Contour TV, then Hulu, then ABC.com", "as the summary does");
    });
  });

  test("a row with its Settings open drags as one row, and landing keeps them open", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      pressRow(ctx, "abc", "settings");
      installHoldRig(ctx);

      // ABC.com with its Settings open stands at 100 to 300, Hulu at 300 to 340, and Cox at 340 to 380.
      pointerEvent(ctx, "pointerdown", 150, { target: grip("abc") });
      pointerEvent(ctx, "pointerup", 250);

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "past its own middle it is still in its own place");

      pointerEvent(ctx, "pointerdown", 150, { target: grip("abc") });
      pointerEvent(ctx, "pointerup", 330);

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc", "abc-cox" ], "past the next row's middle it lands below it, its panel with it");
      assert.equal(ctx.evaluate(row("abc") + ".classList.contains('source-row-expanded')"), true, "its Settings stay open");
      assert.equal(ctx.evaluate(row("abc") + ".contains(document.getElementById('edit-url-abc'))"), true, "its fields go with it");
    });
  });

  test("a row with its Settings open reaches both ends of a three-row list, and a closed row reaches both past it", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      pressRow(ctx, "abc", "settings");
      installHoldRig(ctx);

      // ABC.com with its Settings open stands at 100 to 300, Hulu at 300 to 340, and Cox at 340 to 380.
      pointerEvent(ctx, "pointerdown", 150, { target: grip("abc") });
      pointerEvent(ctx, "pointerup", 361);

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc-cox", "abc" ], "down past the last row's middle");

      // Landed last, it stands at 180 to 380.
      pointerEvent(ctx, "pointerdown", 190, { target: grip("abc") });
      pointerEvent(ctx, "pointerup", 110);

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "up above the first row's middle");

      pointerEvent(ctx, "pointerdown", 310, { target: grip("abc-hulu") });
      pointerEvent(ctx, "pointerup", 150);

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc", "abc-cox" ], "a closed row reaches the first place past it");

      pointerEvent(ctx, "pointerdown", 110, { target: grip("abc-hulu") });
      pointerEvent(ctx, "pointerup", 361);

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-cox", "abc-hulu" ], "and the last");
    });
  });

  test("opening a row's Settings during a hold ends it with nothing moved, and a held row off the form ends it with no number written", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      installHoldRig(ctx);

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      pointerEvent(ctx, "pointermove", rowTop(0));
      ctx.evaluate("window.harnessRunFrame();");
      pressRow(ctx, "abc", "settings");
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "the hold is gone");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "the release moves nothing");
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.service-rank'), (rank) => rank.textContent)"), [ "1", "2", "3" ],
        "the numbers stand back");

      pressRow(ctx, "abc", "settings");
      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      pointerEvent(ctx, "pointermove", rowTop(0));
      ctx.evaluate("window.harnessRunFrame();");
      ctx.evaluate(row("abc-cox") + ".remove();");
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "a row off the form ends the hold, reading no rows through the form it left");
      assert.deepEqual(ctx.evaluateJson("Array.from(" + FORM + ".querySelectorAll('.service-rank'), (rank) => rank.textContent)"), [ "2", "3" ], "and writes no number");
    });
  });

  test("a row marked for removal is passed over by the rows that move", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate(row("abc-hulu") + ".classList.add('source-row-removed');");
      installHoldRig(ctx);

      const before = spoken(ctx).length;

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(rowKeys(ctx).filter((key) => key !== "abc-hulu"), [ "abc-cox", "abc" ], "the one key press skips the row that is going");
      assert.deepEqual(spoken(ctx).slice(before), [{ on: "abc-cox", priority: "normal", words: "Cox Contour TV moved to 1 of 2." }], "the move speaks on its row");
    });
  });

  test("the editor closing or its form being replaced ends a hold with the order as it landed, and no frame waits", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      installHoldRig(ctx);

      const held = (): number => ctx.evaluate("document.querySelectorAll('.service-row-lifted').length") as number;

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });

      assert.equal(held(), 1, "precondition: the row is held");

      ctx.evaluate("window.harnessFormHtml = document.getElementById('channel-editor-content').innerHTML.replace(/ service-row-lifted| service-list-sliding/g, '');");
      ctx.evaluate("document.getElementById('channel-editor-content').innerHTML = window.harnessFormHtml;");
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "a replaced form ends the hold");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "the release moves nothing");

      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      ctx.evaluate("window.harnessExports.modalDialog.close(document.getElementById('channel-editor'));");
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(held(), 0, "the modal closing ends the hold");
      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "and no frame waits");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "the release moves nothing");
    });
  });

  test("Escape on a held row leaves the order and keeps the dialog open, and the next Escape reaches the dialog", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate("document.getElementById('edit-tab-sources').click();");
      installHoldRig(ctx);
      pointerEvent(ctx, "pointerdown", rowTop(2), { target: grip("abc-cox") });
      ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

      assert.equal(openEditor(ctx), "abc", "the dialog stays open");
      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ], "the order stands");

      ctx.evaluate("document.activeElement.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");

      assert.equal(openEditor(ctx), null, "the next Escape closes the untouched dialog");
    });
  });

  test("a move or a switch rewrites the summary, Next Tune Tries and the mode line, and counts as a change the X asks about", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");

      assert.deepEqual(sourcesWords(ctx), { mode: "This channel follows your service order.", nextTune: "ABC.com \u2192 Hulu \u2192 Cox Contour TV",
        summary: "ABC.com, then Hulu, then Cox Contour TV", tab: "Sources (3)" });

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(sourcesWords(ctx), { mode: "This channel has its own order.", nextTune: "ABC.com \u2192 Cox Contour TV \u2192 Hulu",
        summary: "ABC.com, then Cox Contour TV, then Hulu", tab: "Sources (3)" });

      ctx.evaluate(FORM + ".closest('#channel-editor').querySelector('.wizard-close').click();");

      assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), true, "the moved row is a change");
      assert.equal(openEditor(ctx), "abc");

      ctx.evaluate("document.getElementById('" + QUESTION_IDS.wayOut + "').click();");

      pressRow(ctx, "abc-cox", "down");
      pressRow(ctx, "abc", "on");

      assert.equal(ctx.evaluate(row("abc") + ".classList.contains('source-row-off')"), true);
      assert.deepEqual(sourcesWords(ctx), { mode: "This channel has its own order.", nextTune: "Hulu \u2192 Cox Contour TV", summary: "Hulu, then Cox Contour TV",
        tab: "Sources (3)" });

      pressRow(ctx, "abc-hulu", "on");
      pressRow(ctx, "abc-cox", "on");

      assert.equal(sourcesWords(ctx).nextTune, "Nothing. Every source is off, so this channel has no available sources and leaves your playlist.");
      assert.equal(sourcesWords(ctx).summary, "No available sources");
    });
  });

  test("with no list saved the walk names the head alone, because no list means no fallback, on a move and on a switch", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const [ head = "", second = "" ] = rowKeys(ctx);
    const labelOf = (key: string): string => ctx.evaluate(row(key) + ".dataset.label") as string;

    assert.equal(sourcesWords(ctx).nextTune, labelOf(head), "the server names the head alone");
    assert.equal(sourcesWords(ctx).summary, labelOf(head));

    pressRow(ctx, second, "up");

    assert.equal(sourcesWords(ctx).nextTune, labelOf(second), "a move names the new head alone");

    pressRow(ctx, second, "on");

    assert.equal(sourcesWords(ctx).nextTune, labelOf(head), "a switch names the next head alone");
  });
});

describe("Reset", () => {

  test("Reset sorts by the default rank, turns every box on, and says the channel follows the list, and a save posts the reset", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: ["abc-cox"], off: ["abc-hulu"] };
      });
      await openEditForm(ctx, "abc");
      recordPuts(ctx);

      assert.deepEqual(rowKeys(ctx), [ "abc-cox", "abc", "abc-hulu" ]);
      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");

      ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').click();");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ]);
      assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('[name=\"on\"]').checked"), true);
      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.");
      assert.equal(ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').disabled"), true, "there is nothing left to reset");

      const sent = await saveOnce(ctx);

      assert.equal(sent.reset, true);
      assert.deepEqual(sent.order, [ "abc", "abc-hulu", "abc-cox" ]);
      assert.deepEqual(sent.off, []);
    });
  });

  test("a channel holding only a name the rows cannot show reads as its own order, offers Reset, and a save after it clears the name", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: ["abc-sling"] };
      });
      await openEditForm(ctx, "abc");
      recordPuts(ctx);

      const reset = FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]')";

      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");
      assert.equal(ctx.evaluate(reset + ".disabled"), false);

      pressRow(ctx, "abc-cox", "up");
      pressRow(ctx, "abc-cox", "down");

      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.", "rows back in the list's order leave the name the save keeps");

      ctx.evaluate(reset + ".click();");

      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.");

      const sent = await saveOnce(ctx);

      assert.equal(sent.reset, true);
      assert.equal(sent.order, undefined, "the rows read as they opened, so the reset alone speaks");
      assert.equal(openEditor(ctx), null, "the route took the body");
    });
  });
});

describe("one Save", () => {

  test("a change on Details alone posts no order and no switches, so a form whose list moved since it opened sets no order", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");

      const sent = await saveOnce(ctx);

      assert.equal(sent.name, "Renamed");
      assert.equal("order" in sent, false);
      assert.equal("off" in sent, false);
      assert.equal("reset" in sent, false);
      assert.deepEqual(sent.sources?.map((source) => source.key), [ "abc", "abc-hulu", "abc-cox" ], "every row goes, an unchanged one writing nothing");
      assert.deepEqual(Object.keys(sent).filter((name) => [ "channelSelector", "on", "profile", "url" ].includes(name) || name.includes(":")), [],
        "no row field stands at the body's top");
    });
  });

  test("a move posts the order alone and a switch the switches alone, each only when it differs from what the form opened with", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      pressRow(ctx, "abc-hulu", "up");

      const moved = await saveOnce(ctx);

      assert.deepEqual(moved.order, [ "abc-hulu", "abc", "abc-cox" ]);
      assert.equal("off" in moved, false, "a move leaves the switches as they opened");
    });

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      pressRow(ctx, "abc-hulu", "on");

      const switched = await saveOnce(ctx);

      assert.deepEqual(switched.off, ["abc-hulu"]);
      assert.equal("order" in switched, false, "a switch leaves the order as it opened");
    });
  });

  test("a move and its reverse post nothing of the order, and a switched-off row moved stays out of the switches", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { off: ["abc-cox"] };
      });
      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      pressRow(ctx, "abc-cox", "up");
      pressRow(ctx, "abc-cox", "down");
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");

      const back = await saveOnce(ctx);

      assert.equal("order" in back, false);
      assert.equal("off" in back, false);
    });
  });

  test("the original beside a custom source shows its values read-only and posts no row, its place and switch still going", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channels["abc"] = { url: "https://example.test/my-abc" };
      });

      try {

        await openEditForm(ctx, "abc");
        recordPuts(ctx);

        assert.equal(ctx.evaluate("document.getElementById('edit-url-abc:predefined').disabled"), true);
        pressRow(ctx, "abc:predefined", "up");

        const sent = await saveOnce(ctx);

        assert.equal(sent.sources?.some((source) => source.key === "abc:predefined"), false, "its fields are disabled");
        assert.equal(sent.order?.includes("abc:predefined"), true);
      } finally {

        await mutateChannels((data) => {

          delete data.channels["abc"];
        });
      }
    });
  });
});

describe("automatic ranking in the Sources tab", () => {

  /* abc under a list of its website, Hulu and Cox: with no health recorded the website ranks first and the services tie on every key the ranking reads, so the
   * server stamps the website's row with the first tier and the services' rows with one tier between them.
   */
  const LIST = [ "direct", "hulu", "cox" ];

  /**
   * Turns the Automatic Ranking select to a value as a browser does, its input event and then its change.
   * @param ctx - The page.
   * @param value - The option's value: empty to follow the Services tab, or the channel's own choice.
   */
  function choose(ctx: DisposableDomTestContext, value: "" | "false" | "true"): void {

    ctx.evaluate("(() => { const select = " + FORM + ".querySelector('[name=\"automaticRanking\"]'); select.value = '" + value + "'; " +
      "select.dispatchEvent(new Event('input', { bubbles: true })); select.dispatchEvent(new Event('change', { bubbles: true })); })();");
  }

  /**
   * Reads the tier the server stamped on each of the form's rows.
   * @param ctx - The page.
   * @returns Each row's tier, keyed by its source's key.
   */
  function tiers(ctx: DisposableDomTestContext): Record<string, string> {

    return ctx.evaluateJson("Object.fromEntries(Array.from(" + FORM + ".querySelectorAll('.source-row'), (each) => [ each.dataset.sourceKey, " +
      "each.dataset.rankedTier ]))") as Record<string, string>;
  }

  test("the select orders Next Tune Tries by each row's tier and names the ranking, and following the switch while it is off walks the rows", async () => {

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: [ "abc-hulu", "abc-cox", "abc" ] };
      });
      await openEditForm(ctx, "abc");

      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc-cox", "abc" ], "precondition: the user's order puts the website last");
      assert.deepEqual(tiers(ctx), { abc: "0", "abc-cox": "1", "abc-hulu": "1" }, "precondition: the website ranks first and the services share a tier");
      assert.equal(sourcesWords(ctx).nextTune, "Hulu → Cox Contour TV → ABC.com", "precondition: with ranking off the walk is the user's order");

      choose(ctx, "true");

      assert.deepEqual(sourcesWords(ctx), { mode: "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie.",
        nextTune: "ABC.com → Hulu → Cox Contour TV", summary: "ABC.com, then Hulu, then Cox Contour TV", tab: "Sources (3)" });
      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc-cox", "abc" ], "the rows keep the user's order");

      choose(ctx, "");

      assert.equal(sourcesWords(ctx).nextTune, "Hulu → Cox Contour TV → ABC.com", "following the Services tab, whose switch reads off, walks the rows");
      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");
    });
  });

  test("with ranking on a move of a row sharing its tier moves it in Next Tune Tries at once, and a move past another tier leaves the ranking's order", async () => {

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true };
      });
      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Hulu → Cox Contour TV", "precondition: the server worded the ranked walk");
      assert.equal(sourcesWords(ctx).mode, "PrismCast ranks this channel's sources automatically and uses your service order where they tie.");

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-cox", "abc-hulu" ]);
      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Cox Contour TV → Hulu", "Cox ties ahead of Hulu after the move");
      assert.equal(sourcesWords(ctx).mode, "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie.");

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc-cox", "abc", "abc-hulu" ]);
      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Cox Contour TV → Hulu", "the website's tier still leads");
    });
  });

  test("a switched-off row switched on under ranking takes its tier's place in Next Tune Tries", async () => {

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true, first: [ "abc-hulu", "abc-cox", "abc" ], off: ["abc"] };
      });
      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).nextTune, "Hulu → Cox Contour TV", "precondition: the website is off");
      assert.equal(tiers(ctx)["abc"], "0", "precondition: its row carries its tier");

      pressRow(ctx, "abc", "on");

      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Hulu → Cox Contour TV", "switched on, it walks first though its row stands last");
    });
  });

  test("with one row on the select's ranking orders nothing, as the walk reads it, and a second row switched on lets the ranking order the rows", async () => {

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true, off: [ "abc", "abc-cox" ] };
      });
      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.", "precondition: the server reads a walk of one source as unranked");

      choose(ctx, "true");

      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.", "the select turned on leaves a walk of one source unranked");

      pressRow(ctx, "abc-cox", "on");

      assert.equal(sourcesWords(ctx).mode, "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie.",
        "a second row on gives the ranking sources to order");
    });
  });

  test("under ranking a row a tune tries last stays named after the ranked rest in Next Tune Tries after a move, though its tier leads", async () => {

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true };
      });

      // The website failed recently, so the server marks its row data-demoted and the walk tries it last; the boot's reset empties the memory for the next row.
      const website = getResolvedChannel("abc");

      assert.ok(website, "precondition: the catalog holds abc");
      recordSourceFailure({ channel: website, phrase: "did not find the channel", sourceKey: "abc" });

      await openEditForm(ctx, "abc");

      assert.equal(tiers(ctx)["abc"], "0", "precondition: the website's tier leads");
      assert.equal(sourcesWords(ctx).nextTune, "Hulu → Cox Contour TV → ABC.com", "precondition: the server names the website after the ranked rest");

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-cox", "abc-hulu" ], "the rows take the move");
      assert.equal(sourcesWords(ctx).nextTune, "Cox Contour TV → Hulu → ABC.com", "the move orders the services' shared tier, and the website stays last");
    });
  });

  test("Save posts the choice only when the select differs from the form at open, a boolean for the channel's own and null to follow the Services tab", async () => {

    await withList(LIST, async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      choose(ctx, "true");
      choose(ctx, "");
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");

      const unchanged = await saveOnce(ctx);

      assert.equal(unchanged.name, "Renamed");
      assert.equal("automaticRanking" in unchanged, false, "a select back where it opened posts nothing of the choice");
    });

    await withList(LIST, async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      choose(ctx, "false");

      assert.equal((await saveOnce(ctx)).automaticRanking, false, "the channel's own choice posts as a boolean");
      assert.deepEqual(getChannelSource("abc"), { automaticRanking: false }, "and the route stores it");
    });

    await withList(LIST, async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true };
      });
      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      choose(ctx, "");

      assert.equal((await saveOnce(ctx)).automaticRanking, null, "following the Services tab posts null");
      assert.equal(getChannelSource("abc"), undefined, "which clears the channel's own choice");
    });
  });
});

describe("anchors in the Sources tab", () => {

  /* abc under a list of its website, Hulu and Cox, as the automatic-ranking rows serve it: with no health recorded the website ranks first and the services share
   * a tier, so with ranking on and Hulu anchored first the walk keeps Hulu at the head and ranks the website and Cox into the places after it.
   */
  const LIST = [ "direct", "hulu", "cox" ];

  /**
   * Reads a row's anchor toggle as a script expression.
   * @param key - The row's source key.
   * @returns The expression.
   */
  function anchor(key: string): string {

    return row(key) + ".querySelector('[name=\"anchor\"]')";
  }

  /**
   * Presses a row's anchor toggle as a user does.
   * @param ctx - The page.
   * @param key - The row's source key.
   */
  function pressAnchor(ctx: DisposableDomTestContext, key: string): void {

    ctx.evaluate(anchor(key) + ".click();");
  }

  /**
   * Reads the lines beneath a row's name, each its words and the mark of its meaning, null for a fact of the source.
   * @param ctx - The page.
   * @param key - The row's source key.
   * @returns The lines, in their order.
   */
  function linesOf(ctx: DisposableDomTestContext, key: string): { mark: string | null; text: string }[] {

    return ctx.evaluateJson("Array.from(" + row(key) + ".querySelectorAll('.source-row-detail .source-line'), (line) => ({ mark: line.getAttribute('data-mark'), " +
      "text: line.textContent }))") as { mark: string | null; text: string }[];
  }

  /**
   * Reads each row's toggle: whether it is checked and the service's anchor it carries.
   * @param ctx - The page.
   * @returns Each row's toggle, keyed by its source's key.
   */
  function toggles(ctx: DisposableDomTestContext): Record<string, { checked: boolean; service: string }> {

    return ctx.evaluateJson("Object.fromEntries(Array.from(" + FORM + ".querySelectorAll('.source-row'), (each) => [ each.dataset.sourceKey, { checked: " +
      "each.querySelector('[name=\"anchor\"]').checked, service: each.querySelector('[name=\"anchor\"]').dataset.serviceAnchored } ]))") as
      Record<string, { checked: boolean; service: string }>;
  }

  /**
   * Serves the page under the list with the Services tab's anchors given, runs the row, and puts the anchors back at its end.
   * @param anchored - The service tags anchored on the Services tab.
   * @param body - The row, given the page.
   */
  async function withAnchors(anchored: readonly string[], body: (ctx: DisposableDomTestContext) => Promise<void>): Promise<void> {

    CONFIG.channels.anchoredServices = [...anchored];

    try {

      await withList(LIST, body);
    } finally {

      CONFIG.channels.anchoredServices = [];
    }
  }

  // The names the server gives the walk of abc as it stands, for a row comparing Next Tune Tries with the saved channel's walk.
  const savedWalk = (): string => readTuneWalk("abc").walk.map((sourceKey) => getSourceLabel(sourceKey)).join(" → ");

  test("each row carries a toggle checked by its anchor and carrying its service's, and a press keeps the row in its place in Next Tune Tries", async () => {

    await withAnchors([], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true, first: [ "abc-hulu", "abc-cox", "abc" ] };
      });
      await openEditForm(ctx, "abc");

      assert.deepEqual(toggles(ctx), { abc: { checked: false, service: "false" }, "abc-cox": { checked: false, service: "false" },
        "abc-hulu": { checked: false, service: "false" } });
      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Hulu → Cox Contour TV", "precondition: the ranking puts the website first");

      pressAnchor(ctx, "abc-hulu");

      assert.equal(sourcesWords(ctx).nextTune, "Hulu → ABC.com → Cox Contour TV", "Hulu keeps the head its row holds, and the ranking orders the rest after it");
      assert.deepEqual(rowKeys(ctx), [ "abc-hulu", "abc-cox", "abc" ], "the rows keep the user's order");
    });
  });

  test("a move of an anchored row across another places the ranked rows around it, the anchored row keeping the place its row takes", async () => {

    await withAnchors([], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { anchors: { "abc-cox": true }, automaticRanking: true, first: [ "abc-hulu", "abc-cox", "abc" ] };
      });
      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).nextTune, "ABC.com → Cox Contour TV → Hulu", "precondition: Cox holds the middle place, the ranking filling the rest");

      pressRow(ctx, "abc-cox", "up");

      assert.deepEqual(rowKeys(ctx), [ "abc-cox", "abc-hulu", "abc" ], "Cox moves above Hulu");
      assert.equal(sourcesWords(ctx).nextTune, "Cox Contour TV → ABC.com → Hulu", "Cox keeps the head its row takes after the move, the ranking filling the rest");
    });
  });

  test("toggles dim while ranking is off for the channel and brighten when the select turns it on", async () => {

    await withAnchors([], async (ctx) => {

      const dimmed = (): boolean => ctx.evaluate(FORM + ".querySelector('.source-rows').hasAttribute('data-ranking-off')") as boolean;

      await openEditForm(ctx, "abc");

      assert.equal(dimmed(), true, "the Services tab's switch reads off, so the server renders the toggles dimmed");

      ctx.evaluate("(() => { const select = " + FORM + ".querySelector('[name=\"automaticRanking\"]'); select.value = 'true'; " +
        "select.dispatchEvent(new Event('input', { bubbles: true })); })();");

      assert.equal(dimmed(), false, "ranking on for the channel");

      ctx.evaluate("(() => { const select = " + FORM + ".querySelector('[name=\"automaticRanking\"]'); select.value = 'false'; " +
        "select.dispatchEvent(new Event('input', { bubbles: true })); })();");

      assert.equal(dimmed(), true, "ranking off for the channel");
    });
  });

  test("a toggle away from its service's reads as an own order, and every toggle back reads as following again with Reset disabled", async () => {

    await withAnchors([], async (ctx) => {

      const resetDisabled = (): boolean => ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').disabled") as boolean;

      await openEditForm(ctx, "abc");

      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.", "precondition: the channel follows the list");

      pressAnchor(ctx, "abc-cox");

      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");
      assert.equal(resetDisabled(), false);

      pressAnchor(ctx, "abc-cox");

      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.");
      assert.equal(resetDisabled(), true);
    });
  });

  test("Reset returns each toggle to its service's anchor, so the channel reads as following", async () => {

    await withAnchors(["hulu"], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { anchors: { "abc-cox": true, "abc-hulu": false } };
      });
      await openEditForm(ctx, "abc");

      assert.deepEqual(toggles(ctx), { abc: { checked: false, service: "false" }, "abc-cox": { checked: true, service: "false" },
        "abc-hulu": { checked: false, service: "true" } }, "precondition: the channel's own anchor and release stand over the services'");
      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");

      ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').click();");

      assert.deepEqual(toggles(ctx), { abc: { checked: false, service: "false" }, "abc-cox": { checked: false, service: "false" },
        "abc-hulu": { checked: true, service: "true" } });
      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.");
    });
  });

  test("each toggle's tooltip names what a press does, following a press and Reset, which sets the boxes with no event", async () => {

    await withAnchors(["hulu"], async (ctx) => {

      const tooltips = (): Record<string, string> => ctx.evaluateJson("Object.fromEntries(Array.from(" + FORM + ".querySelectorAll('.source-row'), (each) => " +
        "[ each.dataset.sourceKey, each.querySelector('.anchor-toggle').getAttribute('title') ]))") as Record<string, string>;

      await mutateChannels((data) => {

        data.channelSources["abc"] = { anchors: { "abc-cox": true } };
      });
      await openEditForm(ctx, "abc");

      assert.deepEqual(tooltips(), { abc: "Anchor ABC.com in place", "abc-cox": "Release Cox Contour TV", "abc-hulu": "Release Hulu" },
        "precondition: each served toggle names the press its state offers");

      pressAnchor(ctx, "abc-hulu");

      assert.equal(tooltips()["abc-hulu"], "Anchor Hulu in place", "a press on an anchored toggle names the anchor the next press sets");

      ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').click();");

      assert.deepEqual(tooltips(), { abc: "Anchor ABC.com in place", "abc-cox": "Anchor Cox Contour TV in place", "abc-hulu": "Release Hulu" },
        "Reset returns each toggle to its service's anchor and each tooltip with it");
    });
  });

  test("Save posts each toggle that differs from its service's, only once they differ from the form at open, and the page names the walk the server saves",
    async () => {

      await withAnchors([], async (ctx) => {

        await mutateChannels((data) => {

          data.channelSources["abc"] = { automaticRanking: true, first: [ "abc-hulu", "abc-cox", "abc" ] };
        });
        await openEditForm(ctx, "abc");
        recordPuts(ctx);
        pressAnchor(ctx, "abc-hulu");

        const named = sourcesWords(ctx).nextTune;
        const sent = await saveOnce(ctx);

        assert.deepEqual(sent.anchors, { "abc-hulu": true }, "the toggle away from its service posts");
        assert.deepEqual(getChannelSource("abc")?.anchors, { "abc-hulu": true }, "and the route stores it");
        assert.equal(savedWalk(), named, "the page named the walk the saved channel walks");
      });

      await withAnchors([], async (ctx) => {

        await mutateChannels((data) => {

          data.channelSources["abc"] = { anchors: { "abc-hulu": true } };
        });
        await openEditForm(ctx, "abc");
        recordPuts(ctx);
        ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");

        assert.equal("anchors" in await saveOnce(ctx), false, "a save leaving every toggle as it opened posts no anchors");
      });

      await withAnchors([], async (ctx) => {

        await mutateChannels((data) => {

          data.channelSources["abc"] = { anchors: { "abc-hulu": true } };
        });
        await openEditForm(ctx, "abc");
        recordPuts(ctx);
        pressAnchor(ctx, "abc-hulu");

        assert.deepEqual((await saveOnce(ctx)).anchors, {}, "a toggle back to its service's posts the empty record");
        assert.equal(getChannelSource("abc"), undefined, "which leaves the channel nothing of its own");
      });
    });

  test("a failing anchored row keeps its chip and its failures on a channel with one other source, the anchored sentence standing for the ranking's", async () => {

    await withAnchors([], async (ctx) => {

      setServiceOrder([ "direct", "hulu" ]);

      const hulu = getResolvedChannel("abc-hulu");
      const failures = 2;

      assert.ok(hulu, "precondition: the catalog holds abc-hulu");

      for(let failure = 0; failure < failures; failure++) {

        markSourceFailed("abc", { channel: hulu, domain: getSourceDomain("abc-hulu"), source: "abc-hulu" }, "failed");
      }

      await mutateChannels((data) => {

        data.channelSources["abc"] = { anchors: { "abc-hulu": true }, automaticRanking: true };
      });
      await openEditForm(ctx, "abc");

      const lines = linesOf(ctx, "abc-hulu");

      assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('.source-row-name').textContent.includes('Failing')"), true, "the chip stands");
      assert.deepEqual(lines.slice(-2), [ { mark: "down", text: "Failed its last " + String(failures) + " tries." },
        { mark: "held", text: "Anchored. Automatic ranking leaves it in this place." } ], "the failures on a line marked down, then the anchor on a line marked held");
      assert.equal(lines.some(({ text }) => text.includes("Automatic ranking tries it after the others")), false,
        "the ranking moves no anchored row, so the row says nothing of a move");
      assert.equal(sourcesWords(ctx).mode, "PrismCast ranks this channel's sources automatically and uses this channel's own order where they tie.",
        "the channel still reads as ranked");
    });
  });

  test("a row's detail follows its toggle through a release, an anchor and Reset, a failing row's clause among them, with no save", async () => {

    await withAnchors(["hulu"], async (ctx) => {

      const failures = 2;
      const failed = { mark: "down", text: "Failed its last " + String(failures) + " tries." };
      const serviceAnchor = { mark: "held", text: "Anchored on the Services tab. Automatic ranking leaves it in this place." };
      const ownAnchor = { mark: "held", text: "Anchored. Automatic ranking leaves it in this place." };
      const hulu = getResolvedChannel("abc-hulu");
      const held = (key: string): boolean => linesOf(ctx, key).some(({ mark }) => mark === "held");

      assert.ok(hulu, "precondition: the catalog holds abc-hulu");

      for(let failure = 0; failure < failures; failure++) {

        markSourceFailed("abc", { channel: hulu, domain: getSourceDomain("abc-hulu"), source: "abc-hulu" }, "failed");
      }

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true };
      });
      await openEditForm(ctx, "abc");

      assert.deepEqual(linesOf(ctx, "abc-hulu").slice(-2), [ failed, serviceAnchor ], "precondition: Hulu's service anchor holds the failing row");
      assert.equal(held("abc-cox"), false, "precondition: Cox follows its service's release");

      pressAnchor(ctx, "abc-hulu");

      const released = linesOf(ctx, "abc-hulu").at(-1);

      assert.ok(released, "precondition: the released row holds its lines");
      assert.equal(released.mark, "down", "a release states the ranking's clause on the failures' line, marked down");
      assert.match(released.text, new RegExp("^Failed its last " + String(failures) + " tries\\. Automatic ranking tries it after the others for up to " +
        "(1 more hour|\\d+ more hours)\\.$"), "and how long it tries the failing row after the others");
      assert.equal(held("abc-hulu"), false, "and names no anchor");

      pressAnchor(ctx, "abc-hulu");
      pressAnchor(ctx, "abc-cox");

      assert.deepEqual(linesOf(ctx, "abc-hulu").slice(-2), [ failed, serviceAnchor ], "a toggle back at its service's anchor names the Services tab");
      assert.deepEqual(linesOf(ctx, "abc-cox").at(-1), ownAnchor, "and an anchor of the channel's own names none");

      ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').click();");

      assert.deepEqual(linesOf(ctx, "abc-hulu").slice(-2), [ failed, serviceAnchor ], "Reset leaves Hulu at its service's anchor");
      assert.equal(held("abc-cox"), false, "and returns Cox to its service's release, its lines with it");
    });
  });

  test("a custom source just added takes the tier of a source that has never established, so Next Tune Tries names it where the saved walk tries it", async () => {

    await withAnchors([], async (ctx) => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { automaticRanking: true };
      });
      await openEditForm(ctx, "abc");
      ctx.evaluate(FORM + ".querySelector('.source-add-custom').click();");

      assert.equal(ctx.evaluate(row("+custom") + ".dataset.rankedTier"), "0", "the template row carries the website's tier, a source never established");
      assert.equal(ctx.evaluate(anchor("+custom") + ".checked"), false, "and reads released");
      assert.equal(sourcesWords(ctx).nextTune, "Your URL → ABC.com → Hulu → Cox Contour TV");
    });
  });
});

describe("a control's error on a tab out of sight", () => {

  test("an empty name saved from Sources sends nothing, and shows Details with the name focused", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    ctx.evaluate("document.getElementById('edit-name-abc').value = '';");
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");

    assert.deepEqual(await save(ctx), [], "the form holds the save back");
    assert.equal(shownTab(ctx), "details");
    assert.equal(isFocused(ctx, "edit-name-abc"), true);
    assert.equal(openEditor(ctx), "abc");
  });

  test("an empty URL saved from Details sends nothing, and shows Sources with the row's Settings open and its URL focused", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    recordPuts(ctx);
    ctx.evaluate("document.getElementById('edit-url-abc-hulu').value = '';");

    assert.deepEqual(await save(ctx), []);
    assert.equal(shownTab(ctx), "sources");
    assert.equal(ctx.evaluate(row("abc-hulu") + ".classList.contains('source-row-expanded')"), true);
    assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('.source-settings-toggle').getAttribute('aria-expanded')"), "true");
    assert.equal(isFocused(ctx, "edit-url-abc-hulu"), true);
  });

  test("a refused row's error shows its row, and a refused identity field its tab, the toast saying why and the form staying open", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");

    const refuse = (errors: Record<string, string>): void => {

      ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve(" + JSON.stringify({ errors, success: false }) + ") });");
    };

    refuse({ "abc-hulu.url": "Hulu: URL is required." });
    await pressSave(ctx);

    assert.equal(shownTab(ctx), "sources");
    assert.equal(isFocused(ctx, "edit-url-abc-hulu"), true);
    assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Failed to save channel: Hulu: URL is required."]);

    refuse({ name: "Display name is required." });
    await pressSave(ctx);

    assert.equal(shownTab(ctx), "details");
    assert.equal(isFocused(ctx, "edit-name-abc"), true);
    assert.equal(openEditor(ctx), "abc");
  });
});

describe("a save refused under the discard question", () => {

  test("closes the question first, so the error's focus stands in the open editor", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    ctx.evaluate("document.getElementById('edit-url-abc').focus();");
    ctx.evaluate("window.harnessExports.closeChannelEditor();");

    assert.equal(servedDialog(ctx), QUESTION_IDS.dialog, "precondition: the question stands over the editor");

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve(" + JSON.stringify({ errors: { name: "Display name is required." },
      success: false }) + ") });");
    await pressSave(ctx);

    assert.equal(dialogOpen(ctx, QUESTION_IDS.dialog), false, "the question closes");
    assert.equal(servedDialog(ctx), "channel-editor", "the editor holds the keys");
    assert.equal(isFocused(ctx, "edit-name-abc"), true, "and the error's field the focus");
    assert.equal(openEditor(ctx), "abc", "the editor stays open");
  });
});

describe("the view across a reload", () => {

  test("an untouched form reloaded on a new render keeps its tab, its open Settings, its scroll and its focus, and its rows' icons draw", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");
    pressRow(ctx, "abc", "settings");
    ctx.evaluate("document.getElementById('edit-url-abc').focus(); document.getElementById('channel-editor-content').scrollTop = 40;");
    ctx.evaluate(FORM + ".dataset.harnessOpen = 'yes';");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(FORM + ".dataset.harnessOpen"), undefined, "the form is the new render");
    assert.equal(shownTab(ctx), "sources");
    assert.equal(ctx.evaluate(row("abc") + ".classList.contains('source-row-expanded')"), true);
    assert.equal(ctx.evaluate(row("abc-hulu") + ".classList.contains('source-row-expanded')"), false);
    assert.equal(ctx.evaluate("document.getElementById('channel-editor-content').scrollTop"), 40);
    assert.equal(isFocused(ctx, "edit-url-abc"), true);
    assert.equal(ctx.evaluate(row("abc-hulu") + ".querySelector('.provider-display').getAttribute('data-processed')"), "1", "the new rows' icons draw");
  });

  test("a switch of tab and a Settings opened during the reload's wait carry to the new form", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    holdRequests(ctx, [EDIT_FORM_REQUEST]);
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();
    ctx.evaluate("document.getElementById('edit-tab-sources').click();");
    pressRow(ctx, "abc", "settings");
    await releaseHeld(ctx, EDIT_FORM_REQUEST);

    assert.equal(shownTab(ctx), "sources");
    assert.equal(ctx.evaluate(row("abc") + ".classList.contains('source-row-expanded')"), true);
  });
});

describe("a row's suggestions", () => {

  // Plants what the page's data block holds for a domain, and answers the discovery route it asks with one more channel, counting the requests.
  const plantSelectors = (ctx: DisposableDomTestContext): void => {

    editSelectorData(ctx, "data.channelSelectorsByDomain = { 'www.hulu.com': [{ label: 'Planted', value: 'planted' }] }; data.serviceByDomain = { " +
      "'www.hulu.com': 'hulu', 'watch.sling.com': 'sling' }; data.serviceGuideUrl = { hulu: 'https://www.hulu.com/live', " +
      "sling: 'https://watch.sling.com/dashboard/grid_guide' };");
    ctx.evaluate("window.harnessDiscoveries = 0; (() => { const send = window.fetch; window.fetch = (url, opts) => { if(String(url).startsWith('/services/')) { " +
      "window.harnessDiscoveries++; return Promise.resolve({ ok: true, json: () => Promise.resolve([{ channelSelector: 'discovered', name: 'Discovered' }]) }); } " +
      "return send(url, opts); }; })();");
  };
  const options = (ctx: DisposableDomTestContext, key: string): string[] => ctx.evaluateJson("Array.from(document.getElementById('edit-" + key +
    "-selectorList').querySelectorAll('option')).map((option) => option.value)") as string[];

  // Types an address into a row's URL as a person does. The input's suggestions fill as it is heard, so a row reads the list and the hint at once.
  const typeUrl = (ctx: DisposableDomTestContext, key: string, url: string): void => {

    ctx.evaluate("(() => { const url = document.getElementById(" + JSON.stringify("edit-url-" + key) + "); url.value = " + JSON.stringify(url) + "; " +
      "url.dispatchEvent(new Event('input', { bubbles: true })); })();");
  };

  // Reads a row's hint below its URL as a person sees it: its words, and whether it is hidden.
  const hintOf = (ctx: DisposableDomTestContext, key: string): unknown => ctx.evaluateJson("(() => { const hint = document.getElementById(" +
    JSON.stringify("edit-url-" + key + "-url-hint") + "); return { hidden: hint.hidden, text: hint.textContent }; })()");

  test("a row asks nothing until it first opens, fills its list then, and follows its URL's input with the hint for a near match", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);

    assert.deepEqual(options(ctx, "abc-hulu"), [], "a closed row's list is empty");
    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 0, "and it asks the discovery route nothing");

    pressRow(ctx, "abc-hulu", "settings");
    await ctx.flushAsync();

    assert.ok(options(ctx, "abc-hulu").includes("planted"), "the first open fills the list from the page's data");
    assert.ok(options(ctx, "abc-hulu").includes("discovered"), "and from the discovery route");
    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 1);

    pressRow(ctx, "abc-hulu", "settings");
    pressRow(ctx, "abc-hulu", "settings");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 1, "a later open asks nothing again");

    ctx.evaluate("(() => { const url = document.getElementById('edit-url-abc-hulu'); url.value = 'https://sling.com/near'; " +
      "url.dispatchEvent(new Event('input', { bubbles: true })); })();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 2, "its URL's input asks for that service");
    assert.match(ctx.evaluate("document.getElementById('edit-url-abc-hulu-url-hint').textContent") as string,
      /^Did you mean https:\/\/watch\.sling\.com\/dashboard\/grid_guide\?$/, "a URL near a service's offers that service's guide");
  });

  test("a press on the hint's guide page puts it in the URL, hides the hint and fills the list for it, leaving the page's address as it was", async () => {

    /* The press goes through the dispatcher, whose prevent-default keeps the link's own address out of the page's. The guide page's domain holds a planted
     * selector, so its URL matches exactly and shows no hint of its own, and the row empties the list before the press, so what the list holds after it is what
     * the press filled.
     */
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    editSelectorData(ctx, "data.channelSelectorsByDomain['watch.sling.com'] = [{ label: 'Guide', value: 'guide' }];");
    pressRow(ctx, "abc-hulu", "settings");
    ctx.evaluate("(() => { const url = document.getElementById('edit-url-abc-hulu'); url.value = 'https://sling.com/near'; " +
      "url.dispatchEvent(new Event('input', { bubbles: true })); })();");
    await ctx.flushAsync();

    const hint = "document.getElementById('edit-url-abc-hulu-url-hint')";

    assert.match(ctx.evaluate(hint + ".textContent") as string, /^Did you mean https:\/\/watch\.sling\.com\/dashboard\/grid_guide\?$/,
      "precondition: the near URL shows the guide page's hint");

    const address = ctx.evaluate("location.href");
    const discoveries = ctx.evaluate("window.harnessDiscoveries") as number;

    ctx.evaluate("document.getElementById('edit-abc-hulu-selectorList').innerHTML = '';");

    const followed = ctx.evaluate(hint + ".querySelector('a').dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }))");

    await ctx.flushAsync();

    assert.equal(followed, false, "the press's default is prevented");
    assert.equal(ctx.evaluate("location.href"), address, "so the page's address stays as it was");
    assert.equal(valueOf(ctx, "edit-url-abc-hulu"), "https://watch.sling.com/dashboard/grid_guide", "the URL takes the guide page");
    assert.deepEqual(ctx.evaluateJson("[ " + hint + ".textContent, " + hint + ".hidden ]"), [ "", true ], "the hint empties and hides");
    assert.deepEqual(options(ctx, "abc-hulu"), [ "guide", "discovered" ], "the list fills for the guide page");
    assert.equal(ctx.evaluate("window.harnessDiscoveries"), discoveries + 1, "asking the discovery route once more");
  });

  test("a press on the hint's guide page under a custom source puts it in that source's URL and hides the hint, with no error reported", async () => {

    /* A custom source's key opens with a +, which a selector reads as a combinator, so the press finds the source's URL and its hint without a selector built from
     * the key. The recorder hears every error the page reports from the press on.
     */
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    editSelectorData(ctx, "data.channelSelectorsByDomain['watch.sling.com'] = [{ label: 'Guide', value: 'guide' }];");
    ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.addCustomSource + "\"]').click();");
    ctx.evaluate("(() => { const url = document.getElementById('edit-url-+custom'); url.value = 'https://sling.com/near'; " +
      "url.dispatchEvent(new Event('input', { bubbles: true })); })();");
    await ctx.flushAsync();

    const hint = "document.getElementById('edit-url-+custom-url-hint')";

    assert.match(ctx.evaluate(hint + ".textContent") as string, /^Did you mean https:\/\/watch\.sling\.com\/dashboard\/grid_guide\?$/,
      "precondition: the near URL shows the guide page's hint under the custom source");

    recordPageFailures(ctx);
    ctx.evaluate(hint + ".querySelector('a').dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));");
    await ctx.flushAsync();

    assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
    assert.equal(valueOf(ctx, "edit-url-+custom"), "https://watch.sling.com/dashboard/grid_guide", "the custom source's URL takes the guide page");
    assert.deepEqual(ctx.evaluateJson("[ " + hint + ".textContent, " + hint + ".hidden ]"), [ "", true ], "the hint empties and hides");
  });

  test("a URL whose host names a member every object inherits suggests nothing and offers no guide, with no error reported", async () => {

    // The page's data holds no such host, so each reads as a host the data does not hold. The recorder hears every error the page reports from the first host on.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    pressRow(ctx, "abc-hulu", "settings");
    await ctx.flushAsync();
    recordPageFailures(ctx);

    for(const host of INHERITED_HOSTS) {

      typeUrl(ctx, "abc-hulu", "https://" + host + "/");

      assert.deepEqual({ hint: hintOf(ctx, "abc-hulu"), options: options(ctx, "abc-hulu") }, { hint: { hidden: true, text: "" }, options: [] },
        host + " suggests nothing and offers no guide");
    }

    assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 1, "and no host asks the discovery route for a service");
  });

  test("a URL on a known host's www variant, or on a provider's base host, fills the list from that host's entries and offers its service's guide", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    editSelectorData(ctx, "data.channelSelectorsByDomain['watch.sling.com'] = [{ label: 'Guide', value: 'guide' }];");
    pressRow(ctx, "abc-hulu", "settings");
    await ctx.flushAsync();
    typeUrl(ctx, "abc-hulu", "https://hulu.com/live");
    await ctx.flushAsync();

    assert.deepEqual({ hint: hintOf(ctx, "abc-hulu"), options: options(ctx, "abc-hulu") },
      { hint: { hidden: false, text: "Did you mean https://www.hulu.com/live?" }, options: [ "planted", "discovered" ] },
      "the www variant's entries fill the list, and its service's guide shows");

    typeUrl(ctx, "abc-hulu", "https://sling.com/near");
    await ctx.flushAsync();

    assert.deepEqual({ hint: hintOf(ctx, "abc-hulu"), options: options(ctx, "abc-hulu") },
      { hint: { hidden: false, text: "Did you mean https://watch.sling.com/dashboard/grid_guide?" }, options: [ "guide", "discovered" ] },
      "the provider host's entries fill the list for its base host, and its service's guide shows");
  });

  test("a URL on a host with entries of its own that is also a provider host's base fills the list from its own entries ahead of the provider host's, and " +
    "offers no guide", async () => {

    // The address's host, sling.com, is the base of the provider host watch.sling.com, so the address still asks the discovery route for that provider.
    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    editSelectorData(ctx, "Object.assign(data.channelSelectorsByDomain, { 'sling.com': [{ label: 'Own', value: 'own-sling' }], 'watch.sling.com': [{ " +
      "label: 'Guide', value: 'guide' }] });");
    pressRow(ctx, "abc-hulu", "settings");
    await ctx.flushAsync();
    typeUrl(ctx, "abc-hulu", "https://sling.com/live");
    await ctx.flushAsync();

    assert.deepEqual({ hint: hintOf(ctx, "abc-hulu"), options: options(ctx, "abc-hulu") },
      { hint: { hidden: true, text: "" }, options: [ "own-sling", "discovered" ] },
      "the exact host's entries fill the list ahead of the provider host's, and no guide shows");
  });

  test("an input on another field asks nothing", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    plantSelectors(ctx);
    ctx.evaluate("document.getElementById('edit-name-abc').dispatchEvent(new Event('input', { bubbles: true }));");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessDiscoveries"), 0);
  });
});

describe("the profile reference in the dialog", () => {

  const reference = "document.getElementById('profile-reference')";
  const inDialog = (ctx: DisposableDomTestContext): boolean => ctx.evaluate("Boolean(" + reference + ".closest('#channel-editor'))") as boolean;
  const link = (key: string): string => row(key) + ".querySelector('[data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]')";
  const isOpen = (ctx: DisposableDomTestContext): boolean => ctx.evaluate(reference + ".classList.contains('profile-reference-expanded')") as boolean;
  const expanded = (ctx: DisposableDomTestContext, key: string): unknown => ctx.evaluate(link(key) + ".getAttribute('aria-expanded')");

  test("a row's link shows the reference beside itself, a press on the same link closes it, and another row's moves it", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate(link("abc") + ".click();");

    assert.equal(inDialog(ctx), true, "the page behind the dialog is out of reach");
    assert.equal(isOpen(ctx), true);
    assert.equal(ctx.evaluate(link("abc") + ".closest('.hint').nextElementSibling === " + reference), true);
    assert.equal(expanded(ctx, "abc"), "true", "the link it stands beside reads expanded");

    ctx.evaluate(link("abc") + ".click();");

    assert.equal(isOpen(ctx), false);
    assert.equal(expanded(ctx, "abc"), "false", "and collapsed once it closes");

    ctx.evaluate(link("abc-hulu") + ".click();");

    assert.equal(ctx.evaluate(link("abc-hulu") + ".closest('.hint').nextElementSibling === " + reference), true);
    assert.equal(isOpen(ctx), true);
    assert.equal(expanded(ctx, "abc-hulu"), "true");

    ctx.evaluate(link("abc") + ".click();");

    assert.equal(ctx.evaluate(link("abc") + ".closest('.hint').nextElementSibling === " + reference), true, "a press on another row's link moves it open");
    assert.deepEqual([ expanded(ctx, "abc"), expanded(ctx, "abc-hulu") ], [ "true", "false" ], "and the link it left reads collapsed");
  });

  test("the reference goes home, closed, when the form closes and when it reloads, so the page keeps its one panel", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    ctx.evaluate(link("abc") + ".click(); window.harnessEditorLink = " + link("abc") + ";");
    ctx.evaluate("window.harnessExports.hideEditForm('abc');");

    assert.ok(ctx.document.getElementById("profile-reference"), "the panel survives the form");
    assert.equal(inDialog(ctx), false);
    assert.equal(isOpen(ctx), false);
    assert.equal(ctx.evaluate("window.harnessEditorLink.getAttribute('aria-expanded')"), "false", "the link it left reads collapsed");

    await openEditForm(ctx, "abc");
    ctx.evaluate(link("abc") + ".click();");
    excludeFromHdhr(ctx, "abc");
    await ctx.flushAsync();

    assert.equal(ctx.document.querySelectorAll("#profile-reference").length, 1);
    assert.equal(inDialog(ctx), false, "a reload places a new form, and the panel goes home ahead of it");
  });
});

describe("a custom source on the page", () => {

  const add = FORM + ".querySelector('[data-click-action=\"" + ACTIONS.addCustomSource + "\"]')";

  test("Add Custom Source places the server's row first, its Settings open and its URL focused, goes away, and a save posts the token", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      ctx.evaluate(add + ".click();");

      assert.deepEqual(rowKeys(ctx), [ "+custom", "abc", "abc-hulu", "abc-cox" ]);
      assert.equal(ctx.evaluate(row("+custom") + ".classList.contains('source-row-expanded')"), true);
      assert.equal(isFocused(ctx, "edit-url-+custom"), true);
      assert.equal(ctx.evaluate(add + ".hidden"), true, "a channel holds one custom source");
      assert.equal(sourcesWords(ctx).tab, "Sources (4)");
      assert.equal(sourcesWords(ctx).mode, "This channel follows your service order.", "it goes first by default");

      ctx.evaluate("document.getElementById('edit-url-+custom').value = 'https://example.test/typed';");

      try {

        const sent = await saveOnce(ctx);

        assert.deepEqual(sent.order, [ "+custom", "abc", "abc-hulu", "abc-cox" ]);
        assert.equal(sent.sources?.find((source) => source.key === "+custom")?.url, "https://example.test/typed");
        assert.equal(openEditor(ctx), null, "the route took the body");
      } finally {

        await mutateChannels((data) => {

          delete data.channels["abc"];
        });
      }
    });
  });

  test("an empty URL holds the save back on the added row, and a refused URL returns to it, the row and what it holds standing", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      ctx.evaluate(add + ".click();");
      ctx.evaluate("document.getElementById('edit-tab-details').click();");

      assert.deepEqual(await save(ctx), [], "the form holds the save back");
      assert.equal(shownTab(ctx), "sources");
      assert.equal(isFocused(ctx, "edit-url-+custom"), true);

      ctx.evaluate("document.getElementById('edit-url-+custom').value = 'https://www.hulu.com/elsewhere';");
      ctx.evaluate("document.getElementById('edit-tab-details').click();");
      await pressSave(ctx);

      assert.equal(shownTab(ctx), "sources", "the route's refusal comes back to the row");
      assert.equal(valueOf(ctx, "edit-url-+custom"), "https://www.hulu.com/elsewhere");
      assert.deepEqual(settled(ctx).toasts.map(({ text }) => text),
        ["Failed to save channel: This URL is on Hulu, which this channel already has. Edit Hulu's URL in its Settings."]);
    });
  });

  test("Remove Source on a row not yet saved takes the row and offers the add again, with nothing posted of it", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      recordPuts(ctx);
      ctx.evaluate(add + ".click();");
      ctx.evaluate(row("+custom") + ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]').click();");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-hulu", "abc-cox" ]);
      assert.equal(ctx.evaluate(add + ".hidden"), false);
      assert.equal(sourcesWords(ctx).tab, "Sources (3)");
      ctx.evaluate("document.getElementById('edit-name-abc').value = 'Renamed';");

      const sent = await saveOnce(ctx);

      assert.equal(sent.sources?.some((source) => source.key === "+custom"), false);
      assert.equal("remove" in sent, false);
      assert.equal("order" in sent, false);
    });
  });

  test("Remove Source on a row not yet saved that holds the reference sends the reference home, so the page keeps its one panel", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate(add + ".click();");
      ctx.evaluate(row("+custom") + ".querySelector('[data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]').click();");

      assert.equal(ctx.evaluate(row("+custom") + ".contains(document.getElementById('profile-reference'))"), true, "precondition: the row holds it");

      ctx.evaluate(row("+custom") + ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]').click();");

      assert.ok(ctx.document.getElementById("profile-reference"), "the panel survives the row");
      assert.equal(ctx.evaluate("Boolean(document.getElementById('profile-reference').closest('#channel-editor'))"), false, "and sits at its home, closed");
      assert.equal(ctx.evaluate("document.getElementById('profile-reference').classList.contains('profile-reference-expanded')"), false);
    });
  });

  test("Remove Source on a saved row holding the reference sends it home with its close button enabled, because the row's controls disable as it hides", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/abc" };
      });

      try {

        await openEditForm(ctx, "abc");
        ctx.evaluate(row("abc-mine") + ".querySelector('[data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]').click();");

        assert.equal(ctx.evaluate(row("abc-mine") + ".contains(document.getElementById('profile-reference'))"), true, "precondition: the row holds it");

        ctx.evaluate(row("abc-mine") + ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]').click();");

        assert.equal(ctx.evaluate(row("abc-mine") + ".classList.contains('source-row-removed')"), true, "the removal stands");
        assert.equal(ctx.evaluate("Boolean(document.getElementById('profile-reference').closest('#channel-editor'))"), false, "the panel sits at its home");
        assert.equal(ctx.evaluate("document.getElementById('profile-reference').classList.contains('profile-reference-expanded')"), false, "and it is closed");
        assert.equal(ctx.evaluate("document.querySelector('#profile-reference .profile-reference-close').disabled"), false, "and its close still works");
      } finally {

        await mutateChannels((data) => {

          delete data.channels["abc-mine"];
        });
      }
    });
  });

  test("Remove Source on a saved source hides its row with its inputs disabled until Save, which posts the removal, and Cancel brings it back", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await mutateChannels((data) => {

        data.channels["abc-mine"] = { canonicalKey: "abc", url: "https://other.test/abc" };
      });

      try {

        await openEditForm(ctx, "abc");
        recordPuts(ctx);

        const removed = (): boolean => ctx.evaluate("Array.from(" + FORM + ".querySelectorAll('.source-row')).find((candidate) => candidate.dataset.sourceKey === " +
          "'abc-mine').classList.contains('source-row-removed')") as boolean;

        ctx.evaluate(row("abc-mine") + ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]').click();");

        assert.equal(removed(), true);
        assert.equal(sourcesWords(ctx).tab, "Sources (3)", "the tab reads the rows a save keeps");
        assert.equal(ctx.evaluate("document.getElementById('edit-url-abc-mine').disabled"), true);
        assert.equal(sourcesWords(ctx).nextTune.includes("Custom"), false);
        assert.equal(openEditor(ctx), "abc", "a removal waits for Save");

        const sent = await saveOnce(ctx);

        assert.deepEqual(sent.remove, ["abc-mine"]);
        assert.equal(sent.order?.includes("abc-mine"), false);
        assert.equal(sent.sources?.some((source) => source.key === "abc-mine"), false);
      } finally {

        await mutateChannels((data) => {

          delete data.channels["abc-mine"];
        });
      }
    });
  });

  test("Remove Source on a saved custom source, whose form offers no Add Custom Source, hides its row with no error reported until Save, which posts the removal",
    async () => {

      /* A custom URL saved on a predefined channel off the channel's own site is the channel's custom source, and a channel holds one, so its form renders no Add
       * Custom Source for the removal to read. The recorder hears every error the page reports from the press on.
       */
      await withList([ "direct", "hulu", "cox" ], async (ctx) => {

        await mutateChannels((data) => {

          data.channels["abc"] = { url: "https://other.test/abc" };
        });

        try {

          await openEditForm(ctx, "abc");
          recordPuts(ctx);

          assert.deepEqual(ctx.evaluateJson("[ " + FORM + ".querySelector('.source-add-custom') === null, Boolean(" + row("abc") +
            ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]')) ]"), [ true, true ],
          "precondition: the form offers no Add Custom Source, and the custom source's row offers Remove Source");

          recordPageFailures(ctx);
          ctx.evaluate(row("abc") + ".querySelector('[data-click-action=\"" + ACTIONS.removeSourceRow + "\"]').click();");

          assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
          assert.equal(ctx.evaluate(row("abc") + ".classList.contains('source-row-removed')"), true, "the row is marked removed");
          assert.equal(ctx.evaluate("document.getElementById('edit-url-abc').disabled"), true, "with its inputs disabled");

          const sent = await saveOnce(ctx);

          assert.deepEqual(sent.remove, ["abc"], "the save posts the removal");
        } finally {

          await mutateChannels((data) => {

            delete data.channels["abc"];
          });
        }
      });
    });

  test("Reset keeps an added row and a row marked for removal as they stand, because it never deletes a source", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      ctx.evaluate(add + ".click();");
      pressRow(ctx, "abc-cox", "up");
      ctx.evaluate(FORM + ".querySelector('[data-click-action=\"" + ACTIONS.resetSourceRows + "\"]').click();");

      assert.deepEqual(rowKeys(ctx), [ "+custom", "abc", "abc-hulu", "abc-cox" ]);
    });
  });
});

describe("a save over the route", () => {

  test("a saved order and switch read back on the next open, the rows in that order with the box off", async () => {

    await withList([ "direct", "hulu", "cox" ], async (ctx) => {

      await openEditForm(ctx, "abc");
      pressRow(ctx, "abc-cox", "up");
      pressRow(ctx, "abc", "on");
      recordPuts(ctx);
      await save(ctx);

      assert.equal(openEditor(ctx), null, "the route took the body");

      await openEditForm(ctx, "abc");

      assert.deepEqual(rowKeys(ctx), [ "abc", "abc-cox", "abc-hulu" ]);
      assert.equal(ctx.evaluate(row("abc") + ".querySelector('[name=\"on\"]').checked"), false);
      assert.equal(sourcesWords(ctx).mode, "This channel has its own order.");
    });
  });

  test("a route refusing a body keeps what the form shows and says why", async () => {

    await using ctx = await openLandingPage();

    await openEditForm(ctx, "abc");
    routeFetch(ctx, { "/config/channels/abc": { body: { error: "This channel's sources changed. Open its editor again.", success: false }, ok: false } });
    ctx.evaluate("document.getElementById('edit-name-abc').value = 'Typed Name';");
    await pressSave(ctx);

    assert.equal(openEditor(ctx), "abc");
    assert.equal(valueOf(ctx, "edit-name-abc"), "Typed Name");
    assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Failed to save channel: This channel's sources changed. Open its editor again."]);
  });
});
