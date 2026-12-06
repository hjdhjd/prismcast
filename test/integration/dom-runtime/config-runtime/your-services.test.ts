/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * your-services.test.ts: DOM-runtime coverage for the Services tab: the list control in the kit, the record, the save, the automatic login switches and
 * the reset in the Services tab's modules, the panel the server answers each with, and what a profile write's answer places. The harness and the guidance for adding
 * tests sit in config-runtime.helpers.ts. A row saving a list or turning a switch on at the booted server clears it at its end, because the configuration outlives
 * a page context.
 */

import type { CapturedFetchCall, HeardAnnouncement, HeldRequest } from "./config-runtime.helpers.ts";
import { setTimeout as delay, setImmediate as immediate } from "node:timers/promises";
import { describe, test } from "node:test";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import type { Nullable } from "../../../../src/types/common.shared.ts";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { answerListSaves, failHeld, heldRequestCount, holdRequests, holdActionDismissal, installFetchSpy, installHoldRig, installSettleRig, openEditForm, pointerEvent,
  readAnnouncements, readGlides, readPageFailures, recordPageFailures, releaseHeld, routeFetch, rowTop, runSettle, servedDialog, settleTimers, settled } =
  await import("./config-runtime.helpers.ts");
const { dispatchPageTransition, openLandingPage, setPageHidden } = await import("../../../helpers/dom.helpers.ts");
const { assertNoUnhandledRejections } = await import("../../../../src/testing.helpers.ts");
const { ACTIONS } = await import("../../../../src/routes/kit/clientActions.shared.ts");
const { ANCHOR_NEEDS_LIST_MESSAGE, RANKING_NEEDS_LIST_MESSAGE, UNKNOWN_SERVICE_MESSAGE } = await import("../../../../src/routes/config/channels/endpoints/service.ts");
const { generateServiceList, generateServicesPanel, offeredServiceOrder } = await import("../../../../src/routes/config/channels/servicesPanel.ts");
const { getProviderBySlug } = await import("../../../../src/browser/tuning/channelSelection.ts");
const { getServiceOrder, getTuneWalk, setServiceOrder } = await import("../../../../src/config/services/services.ts");
const { markSignInNeedsLogin, markSignInVerified } = await import("../../../../src/config/services/health/signInHealth.ts");
const configModule = await import("../../../../src/config/settings/configuration.ts");
const { registerConfigChangeHandler } = await import("../../../../src/config/settings/reactivity.ts");
const { leaveNoticeLabel, ownOrderLabel } = await import("../../../../src/routes/config/channels/servicesPanel.shared.ts");
const { mutateChannels } = await import("../../../../src/config/channels/store/loadedChannels.ts");
const { ACTION_TOAST_MS, TOAST_DURATION_MS } = await import("../../../../src/webui/kit/toast.ts");
const { mutateProfiles } = await import("../../../../src/config/profiles/userProfiles.ts");
const { postJson } = await import("../../../helpers/integration.helpers.ts");
const { ENGLISH_COLLATION } = await import("../../../../src/utils/rules/collation.shared.ts");
const { generateRankedRowStyles } = await import("../../../../src/routes/styles/components/rankedRows.ts");

const execFileAsync = promisify(execFile);

// The locale the host-locale row starts its child under, one whose alphabet places ä after z.
const SWEDISH_LOCALE = "sv_SE.UTF-8";

// The bound on that child, which loads the page's module graph and the booted server in a process of its own. It is many times what that takes, and it sits
// under the runner's per-test timeout so the row reports a child that never ended itself.
const CHILD_BOUND_MS = 60000;

// The request a list save makes, and how many of it the held-answer harness has seen.
const SAVE: HeldRequest = { method: "POST", urlEnd: "/config/service-order" };
const SAVES_SEEN = "window.harnessHeldCounts['POST /config/service-order']";

// The requests an anchor, the automatic-ranking switch, an automatic login switch, the read of the Services panel after a failed request, a reset and its Undo
// make.
const ANCHOR: HeldRequest = { method: "POST", urlEnd: "/config/service-anchors" };
const LOGIN: HeldRequest = { method: "POST", urlEnd: "/config/automatic-login" };
const PANEL_READ: HeldRequest = { method: "GET", urlEnd: "/config/services-panel" };
const RANKING: HeldRequest = { method: "POST", urlEnd: "/config/automatic-ranking" };
const RESET_SAVE: HeldRequest = { method: "POST", urlEnd: "/config/channels/reset-sources" };
const UNDO_SAVE: HeldRequest = { method: "POST", urlEnd: "/config/channels/restore-sources" };

// What a move's save says once it lands, and what a check's does.
const MOVE_TOAST = "Your order is saved. New tunes follow it, and running streams stay as they are.";
const CHECK_TOAST = "Your services are saved. Reload the playlist in Channels DVR to see this change.";

// The automatic-ranking switch, the Reset button and a toast's Undo, each as a script expression or a selector.
const SWITCH = one("#automatic-ranking");
const RESET = "[data-click-action=\"" + ACTIONS.resetSourceOrders + "\"]";
const UNDO = "document.querySelector('#toast-container .toast-action')";

// Custom Profiles' pack picker, by the id the toolbar serves it under, and its Import, each as a script expression.
const PACK_PICKER = "document.getElementById('import-pack-file')";
const PACK_IMPORT = "document.querySelector('[data-click-action=\"" + ACTIONS.startServiceImport + "\"]')";

/**
 * A selector under the Services tab's section, as a script literal, so a row never reads a list another surface renders.
 * @param selector - The selector.
 * @returns The script literal.
 */
function inTab(selector: string): string {

  return JSON.stringify("#channels-subtab-services .section " + selector);
}

/**
 * The script expression reaching an element under the Services tab's section.
 * @param selector - The selector.
 * @returns The expression.
 */
function one(selector: string): string {

  return "document.querySelector(" + inTab(selector) + ")";
}

/**
 * The script expression reading an attribute or the text of every element under the Services tab's section.
 * @param selector - The selector.
 * @param read - The expression over `el`.
 * @returns The expression.
 */
function all(selector: string, read: string): string {

  return "Array.from(document.querySelectorAll(" + inTab(selector) + "), (el) => " + read + ")";
}

/**
 * Reads the tags a part of the list holds, in its order.
 * @param ctx - The page.
 * @param part - Which part of the list.
 * @returns The tags.
 */
function rowsIn(ctx: DisposableDomTestContext, part: "other" | "ranked"): string[] {

  return ctx.evaluateJson(all(".service-list-" + part + " .service-row", "el.getAttribute('data-tag')")) as string[];
}

/**
 * The script expression reaching a row's control.
 * @param tag - The row's service tag.
 * @param name - The control, the grip or the box.
 * @returns The expression.
 */
function control(tag: string, name: "box" | "grip"): string {

  return one(".service-row[data-tag=\"" + tag + "\"] [data-service-control=\"" + name + "\"]");
}

/**
 * Reads every announcement the page has made, in order, each with the tag of the Services tab's row it was made on, null for any other element.
 * @param ctx - The page.
 * @returns The announcements.
 */
function spoken(ctx: DisposableDomTestContext): HeardAnnouncement[] {

  return readAnnouncements(ctx, { key: "data-tag", selector: "#channels-subtab-services .section .service-row" });
}

/**
 * Reads a row's service name, which a move's announcement says.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @returns The name.
 */
function serviceName(ctx: DisposableDomTestContext, tag: string): string {

  return ctx.evaluate(one(".service-row[data-tag=\"" + tag + "\"]") + ".getAttribute('data-name')") as string;
}

/**
 * Reads whether a row's control holds the focus.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @param name - The control.
 * @returns Whether it does.
 */
function focused(ctx: DisposableDomTestContext, tag: string, name: "box" | "grip"): boolean {

  return ctx.evaluate("document.activeElement === " + control(tag, name)) as boolean;
}

/**
 * Presses Up or Down on a row's grip with the focus on it.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @param direction - The key's direction.
 */
function press(ctx: DisposableDomTestContext, tag: string, direction: "down" | "up"): void {

  ctx.evaluate("(() => { const grip = " + control(tag, "grip") + "; grip.focus(); grip.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, " +
    "key: '" + ((direction === "up") ? "ArrowUp" : "ArrowDown") + "' })); })();");
}

/**
 * The script that checks or unchecks a row's box through the page's delegated dispatcher, with the focus on it, as a click on a real box leaves it.
 * @param tag - The row's service tag.
 * @param checked - Whether the box ends checked.
 * @returns The script.
 */
function boxScript(tag: string, checked: boolean): string {

  return "(() => { const box = " + control(tag, "box") + "; box.focus(); box.checked = " + String(checked) + "; " +
    "box.dispatchEvent(new Event('change', { bubbles: true })); })();";
}

/**
 * Checks or unchecks a row's box through the page's delegated dispatcher, with the focus on it, as a click on a real box leaves it.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @param checked - Whether the box ends checked.
 */
function setBox(ctx: DisposableDomTestContext, tag: string, checked: boolean): void {

  ctx.evaluate(boxScript(tag, checked));
}

/**
 * Presses a button of the tab through the page's delegated dispatcher.
 * @param ctx - The page.
 * @param selector - The button's selector.
 */
function clickIn(ctx: DisposableDomTestContext, selector: string): void {

  ctx.evaluate(one(selector) + ".click();");
}

/**
 * Picks a row up by its grip.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @param y - The pointer's height.
 */
function pickUp(ctx: DisposableDomTestContext, tag: string, y: number): void {

  pointerEvent(ctx, "pointerdown", y, { target: control(tag, "grip") });
}

/**
 * Reads the tag of the row a hold has lifted.
 * @param ctx - The page, with the holding rig installed.
 * @returns The tag, or null with no row held.
 */
function heldRow(ctx: DisposableDomTestContext): null | string {

  return ctx.evaluate("document.querySelector('.service-row-lifted')?.getAttribute('data-tag') ?? null") as null | string;
}

/**
 * Marks a row of the page's panel, so a row can read whether a new panel has taken its place.
 * @param ctx - The page.
 */
function markPanel(ctx: DisposableDomTestContext): void {

  ctx.evaluate(one(".service-row[data-tag=\"direct\"]") + ".setAttribute('data-harness-old', '1');");
}

/**
 * Reads whether the marked panel still stands.
 * @param ctx - The page.
 * @returns Whether it does.
 */
function panelStands(ctx: DisposableDomTestContext): boolean {

  return ctx.evaluate("document.querySelector('[data-harness-old]') !== null") as boolean;
}

/**
 * The script expression reaching a row's anchor toggle.
 * @param tag - The row's service tag.
 * @returns The expression.
 */
function toggle(tag: string): string {

  return one(".service-row[data-tag=\"" + tag + "\"] [data-service-control=\"anchor\"]");
}

/**
 * Anchors or releases a row's service with the focus on its toggle, through the page's delegated dispatcher, as a click on a real box leaves it.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @param anchored - Whether the toggle ends anchored.
 */
function setAnchor(ctx: DisposableDomTestContext, tag: string, anchored: boolean): void {

  ctx.evaluate("(() => { const box = " + toggle(tag) + "; box.focus(); box.checked = " + String(anchored) + "; " +
    "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
}

/**
 * Reads whether each row's toggle reads anchored.
 * @param ctx - The page.
 * @param tags - The rows' service tags.
 * @returns Each toggle's state, in the order of the tags given.
 */
function anchoredOnPage(ctx: DisposableDomTestContext, tags: readonly string[]): boolean[] {

  return tags.map((tag) => ctx.evaluate(toggle(tag) + ".checked") as boolean);
}

/**
 * Reads the name a row gives its service, which an anchor's toast says.
 * @param ctx - The page.
 * @param tag - The row's service tag.
 * @returns The name.
 */
function nameOf(ctx: DisposableDomTestContext, tag: string): string {

  return ctx.evaluate(one(".service-row[data-tag=\"" + tag + "\"]") + ".getAttribute('data-name')") as string;
}

/**
 * Turns the automatic-ranking switch on or off with the focus on it, through the page's delegated dispatcher, as a click on a real box leaves it.
 * @param ctx - The page.
 * @param checked - Whether the switch ends on.
 */
function setSwitch(ctx: DisposableDomTestContext, checked: boolean): void {

  ctx.evaluate("(() => { const box = " + SWITCH + "; box.focus(); box.checked = " + String(checked) + "; " +
    "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
}

/**
 * Runs a row on a page served with a list saved, releasing each service the row left anchored and turning automatic ranking off at its end while the list still
 * stands.
 * @param list - Composes the list from the offered tags.
 * @param body - The row, given the page and the offered tags.
 */
async function withAnchors(list: (tags: [ string, string, string, ...string[] ]) => readonly string[],
  body: (ctx: DisposableDomTestContext, tags: [ string, string, string, ...string[] ]) => Promise<void>): Promise<void> {

  await withSavedList(list, async (ctx, tags) => {

    try {

      await body(ctx, tags);
    } finally {

      for(const service of [...configModule.CONFIG.channels.anchoredServices]) {

        // eslint-disable-next-line no-await-in-loop -- each release lands before the next, so the list the store keeps reads every one of them.
        await postJson(ctx, "/config/service-anchors", { anchored: false, service });
      }

      await postJson(ctx, "/config/automatic-ranking", { enabled: false });
    }
  });
}

/**
 * Dispatches what a reload or a closed tab dispatches.
 * @param ctx - The page.
 */
function hidePage(ctx: DisposableDomTestContext): void {

  dispatchPageTransition(ctx, "pagehide", false);
}

/**
 * Installs what a row reading the requests themselves needs: the settle rig, the fetch spy and a stub answering each save with the list it was sent.
 * @param ctx - The page.
 */
function spyOnSaves(ctx: DisposableDomTestContext): void {

  installSettleRig(ctx);
  installFetchSpy(ctx);
  answerListSaves(ctx);
}

/**
 * Reads the requests the fetch spy holds that went on a request outliving the page, in the order they went.
 * @param ctx - The page, with the fetch spy installed.
 * @returns Each request's route and body.
 */
function keptAlive(ctx: DisposableDomTestContext): { body: unknown; url: string }[] {

  return (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter(({ keepalive }) => keepalive === true)
    .map(({ body, url }) => ({ body: JSON.parse(body ?? "{}") as unknown, url }));
}

/**
 * Gives a channel an order of its own through the route's own answer, which shows the count card and its Reset.
 * @param ctx - The page.
 */
async function giveOwnOrder(ctx: DisposableDomTestContext): Promise<void> {

  ctx.evaluate("fetch('/config/channels/abc/sources', { body: JSON.stringify({ off: ['abc'] }), headers: { 'Content-Type': 'application/json' }, " +
    "method: 'PUT' }).then((answer) => answer.json()).then((answer) => { window.harnessExports.channelTable.applyPatch(answer.patch); });");
  await ctx.flushAsync();
}

/**
 * Hands the page's service pack import the files its picker chose, with the Custom Profiles subtab showing, since a modal in a hidden subtab holds nothing. The
 * files arrive on the toolbar's served picker, whose change the action dispatcher hands to the pack's preview, as a pick's does.
 * @param ctx - The page, its start-ups run.
 * @param files - The script expression of the picker's files, an array.
 */
async function pickPackFiles(ctx: DisposableDomTestContext, files: string): Promise<void> {

  ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels'); window.harnessExports.switchChannelsSubtab('custom-profiles', false);");
  ctx.evaluate("(() => { const picker = " + PACK_PICKER + "; Object.defineProperty(picker, 'files', { configurable: true, value: " + files + " }); " +
    "picker.dispatchEvent(new Event('change', { bubbles: true })); })();");
  await ctx.flushAsync();
}

/**
 * Hands the page's service pack import a pack, as pickPackFiles hands it a picker's files.
 * @param ctx - The page, its start-ups run.
 * @param pack - The pack's text.
 */
async function pickPack(ctx: DisposableDomTestContext, pack: string): Promise<void> {

  await pickPackFiles(ctx, "[ new File([" + JSON.stringify(pack) + "], 'pack.json', { type: 'application/json' }) ]");
}

/**
 * Reads the list saves the fetch spy holds, in the order they went.
 * @param ctx - The page, with the fetch spy installed.
 * @returns Each save's list and whether it goes on a request that outlives the page.
 */
function saveCalls(ctx: DisposableDomTestContext): { keepalive: boolean; services: string[] }[] {

  const saves = (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).filter((call) => call.url === "/config/service-order");

  return saves.map((call) => ({ keepalive: call.keepalive ?? false, services: (JSON.parse(call.body ?? "{}") as { services: string[] }).services }));
}

/**
 * Reads the bodies of the list saves the fetch spy holds, in the order they went.
 * @param ctx - The page, with the fetch spy installed.
 * @returns Each save's list.
 */
function savedLists(ctx: DisposableDomTestContext): string[][] {

  return saveCalls(ctx).map(({ services }) => services);
}

/**
 * Reads the services a page offers beside Channel Website, for a row needing real tags to rank.
 * @param ctx - The page, served with no list.
 * @returns The tags, at least three.
 */
function offeredTags(ctx: DisposableDomTestContext): [ string, string, string, ...string[] ] {

  const tags = rowsIn(ctx, "other");

  assert.ok(tags.length > 2, "precondition: the catalog offers several services");

  return tags as [ string, string, string, ...string[] ];
}

/**
 * Runs a row on a page served with a list saved, the list named from the tags a first page offers, and clears the list at its end, so the rows after it are served
 * none.
 * @param list - Composes the list from the offered tags.
 * @param body - The row, given the page and the offered tags.
 * @param open - Boots the row's page, the landing page through the landing loader by default.
 */
async function withSavedList(list: (tags: [ string, string, string, ...string[] ]) => readonly string[],
  body: (ctx: DisposableDomTestContext, tags: [ string, string, string, ...string[] ]) => Promise<void> | void,
  open: () => Promise<DisposableDomTestContext> = async () => openLandingPage()): Promise<void> {

  await using saving = await openLandingPage();

  const tags = offeredTags(saving);

  await postJson(saving, "/config/service-order", { services: list(tags) });

  await using ctx = await open();

  try {

    await body(ctx, tags);
  } finally {

    await postJson(ctx, "/config/service-order", { services: [] });
  }
}

describe("the Services tab as the server serves it", () => {

  test("with a list saved, each listed service ranks in its order, every other sits in Other Services by name, and the panel carries the list", async () => {

    await withSavedList(([ first, second ]) => [ "direct", second, first ], (ctx, [ first, second ]) => {

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "the ranked rows read the list's order");
      assert.deepEqual(ctx.evaluateJson("JSON.parse(" + one("[data-service-order]") + ".getAttribute('data-service-order'))"), [ "direct", second, first ],
        "the panel carries the list the record seeds from");
      assert.deepEqual(ctx.evaluateJson(all(".service-list-ranked .service-rank", "el.textContent")), [ "1", "2", "3" ], "the ranks number the ranked rows");
      assert.equal(ctx.evaluate(control(second, "box") + ".checked"), true, "a ranked row's box is checked");

      const others = rowsIn(ctx, "other");
      const names = ctx.evaluateJson(all(".service-list-other .service-row", "el.getAttribute('data-name')")) as string[];

      assert.ok(!others.includes(first) && !others.includes(second) && !others.includes("direct"), "a ranked service is not also in Other Services");
      assert.deepEqual(names, names.toSorted(ENGLISH_COLLATION.compare), "Other Services reads by name");
      assert.equal(ctx.evaluate(one(".service-list-other .service-box") + ".checked"), false, "an other row's box is unchecked");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), false, "with a list saved there is no Save My Order");
      assert.equal(ctx.evaluate(one(".service-leave-notice") + " !== null"), false, "with a list saved the tab shows no leave notice");
    });
  });

  test("Other Services reads in English order on a host whose own comparison places ä after z, as the server serves it and as the page places a row", async (t) => {

    /* The child runs the page and the booted server in a process of its own, started under a Swedish locale, as a plain process rather than as one of the
     * runner's test processes, so the runner's marker for those is not passed on. It maps a service whose name opens with ä and one whose name opens with z
     * through the user profile store, places the Services panel the server then serves through the page's own landing of a panel read, and checks the ä
     * service's box and unchecks it again, so the page moves its row into the ranked list and back to its name's place in Other Services. It reports each
     * reading on a line of its own, apart from anything the server logs.
     */
    const env: NodeJS.ProcessEnv = { ...process.env, LC_ALL: SWEDISH_LOCALE };

    delete env["NODE_TEST_CONTEXT"];

    const importOf = (path: string): string => "await import(" + JSON.stringify(new URL(path, import.meta.url).href) + ")";
    const otherNames = "page.evaluateJson(" + JSON.stringify(all(".service-list-other .service-row", "el.getAttribute('data-name')")) + ")";
    const script = [
      "const { usePageTestCatalog } = " + importOf("../../../helpers/catalog.helpers.ts") + ";",
      "usePageTestCatalog();",
      "const { openLandingPage } = " + importOf("../../../helpers/dom.helpers.ts") + ";",
      "const { mutateProfiles } = " + importOf("../../../../src/config/profiles/userProfiles.ts") + ";",
      "await using page = await openLandingPage();",
      "await mutateProfiles((data) => { data.domains[\"zebra.test\"] = { profile: \"standard\", service: \"Zebra TV\", serviceTag: \"zebra\" }; " +
        "data.domains[\"aepple.test\"] = { profile: \"standard\", service: \"Äpple TV\", serviceTag: \"aepple\" }; });",
      "const read = await (await fetch(page.urlFor(\"/config/services-panel\"))).json();",
      "page.window.harnessExports.applySavedServiceOrder(read);",
      "const served = " + otherNames + ";",
      "page.evaluate(" + JSON.stringify(boxScript("aepple", true)) + ");",
      "page.evaluate(" + JSON.stringify(boxScript("aepple", false)) + ");",
      "const placed = " + otherNames + ";",
      "console.log(\"reading \" + JSON.stringify({ host: \"ä\".localeCompare(\"z\"), placed, served }));"
    ].join("\n");
    const { stdout } = await execFileAsync(process.execPath, [ "--experimental-vm-modules", "--disable-warning=ExperimentalWarning", "--input-type=module", "--eval",
      script ], { env, timeout: CHILD_BOUND_MS });
    const line = stdout.split("\n").find((text) => text.startsWith("reading "));

    assert.ok(line, "the child reports its reading");

    const reading = JSON.parse(line.slice("reading ".length)) as { host: number; placed: string[]; served: string[] };

    // A host whose ICU reads no locale from the environment, or carries no Swedish, compares as English does, and there the row would check nothing.
    if(reading.host <= 0) {

      t.skip("The child's own comparison under " + SWEDISH_LOCALE + " places ä ahead of z, so this host cannot tell the English collation from its own.");

      return;
    }

    for(const [ names, when ] of [ [ reading.served, "as the server serves it" ], [ reading.placed, "once the page places the unchecked row" ] ] as const) {

      assert.ok(names.includes("Äpple TV") && names.includes("Zebra TV"), "precondition: Other Services holds Äpple TV and Zebra TV " + when);
      assert.ok(names.indexOf("Äpple TV") < names.indexOf("Zebra TV"), "Äpple TV stands ahead of Zebra TV " + when);
      assert.deepEqual(names, names.toSorted(ENGLISH_COLLATION.compare), "Other Services reads in English order " + when);
    }
  });

  test("Channel Website takes the globe ahead of a span keeping its text, its note, and a box checked and disabled", async () => {

    await using ctx = await openLandingPage();

    assert.match(ctx.evaluate(one(".service-row[data-tag=\"direct\"]") + ".outerHTML") as string,
      /<span class="provider-generic-icon"><svg[^]*<\/svg><\/span><span class="provider-display"[^>]*>/, "the globe sits in its own span ahead of the display span");
    assert.equal(ctx.evaluate(one(".service-row[data-tag=\"direct\"] .service-note") + ".textContent"),
      "Each channel's own website. Always included, and it can sit anywhere in the list.", "the row carries the note");
    assert.equal(ctx.evaluate(control("direct", "box") + ".disabled"), true, "its box is disabled");
    assert.equal(ctx.evaluate(control("direct", "box") + ".checked"), true, "its box is checked");
    assert.equal(ctx.evaluate(control("direct", "grip") + ".getAttribute('aria-label')"), "Move Channel Website", "the grip names the service");
    assert.equal(ctx.evaluate(control("direct", "grip") + ".tagName"), "BUTTON", "the grip is a real button");
  });

  test("a list leaving Channel Website out still ranks it first, each row carries a grip and no arrow, and no row is draggable", async () => {

    await using ctx = await openLandingPage();

    const [tag] = offeredTags(ctx);
    const list = generateServiceList({ idPrefix: "a", order: [tag] });
    const other = generateServiceList({ idPrefix: "b", order: [tag] });

    assert.ok(list.indexOf("data-tag=\"direct\"") < list.indexOf("data-tag=\"" + tag + "\""), "Channel Website ranks ahead of the list's first");
    assert.equal(list.split("class=\"service-grip\"").length - 1, list.split("class=\"service-row\"").length - 1, "each row carries a grip");
    assert.ok(!list.includes("draggable") && !list.includes("service-arrow"), "no row is draggable and none holds an arrow");
    assert.ok(other.includes("id=\"b-direct\"") && list.includes("id=\"a-direct\""), "the prefix keeps each list's ids its own");
  });

  test("with no list saved the panel says so, starts from Channel Website, and offers Save My Order", async () => {

    await using ctx = await openLandingPage();

    const panel = ctx.evaluate(one("") + ".textContent") as string;

    for(const words of [ "Your Services",
      "PrismCast tunes each channel from the first service on this list that carries it, and moves down the list when a source fails. Drag a service by its grip, or " +
      "focus the grip and press Up or Down, to change the order.",
      "You have not set an order yet, so each channel tunes from its usual source and does not fall back. Save this list to set your order.",
      "This list starts with Channel Website and the services you have logged in to.", "Other Services", "What This Order Does", "Save My Order" ]) {

      assert.ok(panel.includes(words), "the panel reads: " + words);
    }

    assert.deepEqual(rowsIn(ctx, "ranked"), ["direct"], "with no login recorded the list starts from Channel Website alone");
    assert.deepEqual(ctx.evaluateJson("JSON.parse(" + one("[data-service-order]") + ".getAttribute('data-service-order'))"), [],
      "the panel carries the empty list, so the record reads not chosen");
  });

  test("the offered list holds Channel Website and each service with a login recorded, a needs-login entry counting, and a saved list stands alone", async () => {

    await using ctx = await openLandingPage();

    const providers = rowsIn(ctx, "other").filter((tag) => getProviderBySlug(tag));
    const [ verified, lapsed ] = providers;

    assert.ok((verified !== undefined) && (lapsed !== undefined), "precondition: the catalog offers two provider services");

    const signInOf = (slug: string): { readonly id: string; readonly kind: "signIn" } => ({ id: getProviderBySlug(slug)!.signIn.id, kind: "signIn" });

    markSignInVerified(signInOf(verified));
    markSignInNeedsLogin(signInOf(lapsed));

    const offered = offeredServiceOrder();

    assert.equal(offered[0], "direct", "the list opens on Channel Website");
    assert.ok(offered.includes(verified), "a verified service is offered");
    assert.ok(offered.includes(lapsed), "a service needing login is offered");
    assert.ok(providers.some((tag) => !offered.includes(tag)), "a service with no login recorded is not");

    setServiceOrder([ "direct", verified ]);

    try {

      assert.deepEqual(offeredServiceOrder(), [ "direct", verified ], "a saved list is what is offered");
    } finally {

      setServiceOrder([]);
    }
  });

  test("the offered list takes a service with no provider through its sign-in record", async () => {

    await using ctx = await openLandingPage();

    await mutateChannels((data) => {

      data.channels["my-service-channel"] = { name: "My Channel", url: "https://www.disneyplus.com/live" };
    });

    try {

      assert.equal(getProviderBySlug("disneyplus"), undefined, "precondition: no provider serves this tag");
      assert.equal(offeredServiceOrder().includes("disneyplus"), false, "precondition: no login is recorded for it");

      markSignInVerified({ id: "disneyplus", kind: "signIn" });

      assert.ok(offeredServiceOrder().includes("disneyplus"), "a login recorded on its sign-in offers it");
    } finally {

      await mutateChannels((data) => {

        delete data.channels["my-service-channel"];
      });
    }
  });

  test("each row says how many enabled channels its service carries, none, one or several, a saved list that hides them changing nothing", async () => {

    await using ctx = await openLandingPage();

    const profile = { domains: { "count.example.test": { profile: "count-test", service: "CountService", serviceTag: "countservice" } }, key: "count-test",
      profile: { description: "A profile.", extends: "standard", summary: "A profile." } };
    const countOf = (tag: string): string | undefined => new RegExp("data-tag=\"" + tag + "\".*?<span class=\"service-count\">([^<]*)</span>")
      .exec(generateServiceList({ idPrefix: "count", order: offeredServiceOrder() }))?.[1];

    try {

      await postJson(ctx, "/config/profiles", profile);

      assert.equal(countOf("countservice"), "No channels", "a service no channel holds a source on says so");

      await mutateChannels((data) => {

        data.channels["count-one"] = { name: "Count One", url: "https://count.example.test/one" };
      });

      assert.equal(countOf("countservice"), "1 channel", "one channel reads in the singular");

      await mutateChannels((data) => {

        data.channels["count-two"] = { name: "Count Two", url: "https://count.example.test/two" };
      });

      assert.equal(countOf("countservice"), "2 channels", "and several in the plural");

      setServiceOrder(["direct"]);

      assert.equal(countOf("countservice"), "2 channels", "a saved list leaving the service off hides its channels and still counts them on its row");

      const list = generateServiceList({ idPrefix: "count", order: offeredServiceOrder() });

      assert.equal(list.split("class=\"service-count\"").length, list.split("class=\"service-row\"").length, "every row carries its count, ranked or not");
    } finally {

      setServiceOrder([]);
      await mutateChannels((data) => {

        delete data.channels["count-one"];
        delete data.channels["count-two"];
      });
      await fetch(ctx.urlFor("/config/profiles/count-test"), { method: "DELETE" });
    }
  });

  test("with no list saved, a service mapped by a hostname is offered once the subject its address resolves to holds a state, and not before", async () => {

    /* The mappings are laid on hostnames, as a user's mapping of a network's player host is, so each reads the subject the resolver answers for its address:
     * watch.example-tv.test the site example-tv.test, which no sign-in record holds, and www.hulu.com, a host under Hulu's builtin row, Hulu's record. The
     * mappings land through the user profile store on the booted server's data directory and leave with the row.
     */
    await using ctx = await openLandingPage();

    await mutateProfiles((data) => {

      data.domains["watch.example-tv.test"] = { profile: "standard", service: "Example TV", serviceTag: "exampletv" };
      data.domains["www.hulu.com"] = { profile: "huluLive", service: "My Hulu", serviceTag: "myhulu" };
    });

    try {

      assert.deepEqual(rowsIn(ctx, "ranked"), ["direct"], "precondition: no list is saved and no state is recorded");
      assert.equal(offeredServiceOrder().includes("exampletv"), false, "the hostname's service is not offered before its site holds a state");

      markSignInVerified({ domain: "example-tv.test", kind: "site" });

      assert.ok(offeredServiceOrder().includes("exampletv"), "and is offered once it does");
      assert.equal(offeredServiceOrder().includes("myhulu"), false, "while the service on a host under Hulu's row waits on Hulu's own state");

      markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

      assert.ok(offeredServiceOrder().includes("myhulu"), "which offers it once Hulu holds one, a needs-login entry counting");
    } finally {

      await mutateProfiles((data) => {

        Reflect.deleteProperty(data.domains, "watch.example-tv.test");
        Reflect.deleteProperty(data.domains, "www.hulu.com");
      });
    }
  });

  test("the examples are the visible channels with the longest order, ties by name, each naming its walk, and with no list the head alone", async () => {

    await withSavedList((tags) => [ "direct", ...tags ], (ctx) => {

      const examples = ctx.evaluateJson(all(".service-example", "({ name: el.querySelector('.service-example-name').textContent, " +
        "walk: el.querySelector('.service-example-walk').textContent })")) as { name: string; walk: string }[];
      const lengths = examples.map((example) => example.walk.split("→").length);

      assert.equal(examples.length, 3, "three channels are named");
      assert.ok(lengths.every((length) => length > 1), "each names more than its head under a list");
      assert.deepEqual(lengths, lengths.toSorted((left, right) => right - left), "the longest order leads");
      assert.ok(examples.every((example, index) => (index === 0) || (lengths[index] !== lengths[index - 1]) ||
        ((examples[index - 1]?.name.localeCompare(example.name) ?? 0) <= 0)), "a tie reads by name");
    });

    await using ctx = await openLandingPage();

    const heads = ctx.evaluateJson(all(".service-example-walk", "el.textContent")) as string[];

    assert.ok((heads.length > 0) && heads.every((walk) => !walk.includes("→")), "with no list each names its head alone, since no list means no fallback");
    assert.equal(getTuneWalk("abc").length, 1, "the walk the examples name is one source with no list");
  });
  test("the examples are the channels with the longest order whatever their names read, a tie reading by name", async () => {

    await withSavedList((tags) => [ "direct", ...tags ], async () => {

      await mutateChannels((data) => {

        data.channelSources["abc"] = { off: getTuneWalk("abc").slice(1, 3) };
        data.channelSources["cnn"] = { off: getTuneWalk("cnn").slice(1, 2) };
      });

      try {

        const names = Array.from(generateServicesPanel().matchAll(/service-example-name">([^<]*)</g), ([ , name ]) => name);

        assert.ok(getTuneWalk("abc").length < getTuneWalk("cnn").length, "precondition: abc's walk is the shortest");
        assert.ok(getTuneWalk("cnn").length < getTuneWalk("nbc").length, "precondition: cnn's walk is shorter than nbc's");
        assert.deepEqual(names, [ "A&amp;E", "NBC", "CNN" ], "by name alone, ABC would take a place its walk does not earn");
      } finally {

        await mutateChannels((data) => {

          delete data.channelSources["abc"];
          delete data.channelSources["cnn"];
        });
      }
    });
  });
});

describe("the leave notice", () => {

  const SETS = [ { count: 3, tags: [ "cox", "hulu" ] }, { count: 2, tags: ["direct"] }, { count: 1, tags: ["sling"] } ];

  test("no list: names how many of how many leave, and at zero says every channel stays", () => {

    assert.equal(leaveNoticeLabel({ chosen: false, services: ["direct"], sets: SETS }), "If you save this list, 4 of your 6 channels leave your playlist and lineup, " +
      "because they are only on services left off it. Check a service to keep its channels.");
    assert.equal(leaveNoticeLabel({ chosen: false, services: [ "direct", "hulu", "sling" ], sets: SETS }),
      "Every channel stays in your playlist and lineup with this list.");
    assert.equal(leaveNoticeLabel({ chosen: false, services: [ "direct", "cox" ], sets: SETS }), "If you save this list, 1 of your 6 channels leaves your playlist and " +
      "lineup, because it is only on services left off it. Check a service to keep its channels.");
  });

  test("a list chosen: names how many leave, and shows nothing at zero", () => {

    assert.equal(leaveNoticeLabel({ chosen: true, services: ["direct"], sets: SETS }),
      "If you save this list, 4 of your channels leave your playlist and lineup, because they are only on services you unchecked.");
    assert.equal(leaveNoticeLabel({ chosen: true, services: [ "direct", "cox", "sling" ], sets: SETS }), "");
    assert.equal(leaveNoticeLabel({ chosen: true, services: [ "direct", "cox" ], sets: SETS }),
      "If you save this list, 1 of your channels leaves your playlist and lineup, because it is only on services you unchecked.");
  });

  test("the count holds the visible channels alone, so a disabled channel neither leaves nor counts toward the total", async () => {

    await using ctx = await openLandingPage();

    const total = (page: DisposableDomTestContext): number => (page.evaluateJson("JSON.parse(" + one(".service-leave-notice") +
      ".getAttribute('data-channel-tag-sets'))") as { count: number }[]).reduce((sum, set) => sum + set.count, 0);
    const before = total(ctx);

    assert.ok(before > 1, "precondition: the page's channels count");

    await postJson(ctx, "/config/channels/toggle-predefined", { enabled: false, key: "abc" });

    try {

      await using after = await openLandingPage();

      assert.equal(total(after), before - 1, "a disabled channel leaves the notice's sets");
    } finally {

      await postJson(ctx, "/config/channels/toggle-predefined", { enabled: true, key: "abc" });
    }
  });

  test("a change on the tab recounts from the sets the notice carries, and the words follow", async () => {

    await using ctx = await openLandingPage();

    const text = (): string => ctx.evaluate(one(".service-leave-text") + ".textContent") as string;
    const [ first, second ] = offeredTags(ctx);
    const sets = [ { count: 2, tags: [first] }, { count: 1, tags: [second] }, { count: 1, tags: [ "direct", first ] } ];

    ctx.evaluate(one(".service-leave-notice") + ".setAttribute('data-channel-tag-sets', " + JSON.stringify(JSON.stringify(sets)) + ");");
    setBox(ctx, first, true);

    assert.equal(text(), "If you save this list, 1 of your 4 channels leaves your playlist and lineup, because it is only on services left off it. Check a service " +
      "to keep its channels.", "the notice counts what the rows now leave out");

    setBox(ctx, second, true);

    assert.equal(text(), "Every channel stays in your playlist and lineup with this list.", "every service on the list leaves none");
    assert.equal(ctx.evaluate(one(".service-leave-notice") + ".hidden"), false, "the notice stays in view with no list");

    setBox(ctx, first, false);

    assert.equal(text(), "If you save this list, 2 of your 4 channels leave your playlist and lineup, because they are only on services left off it. Check a service " +
      "to keep its channels.", "a set holding Channel Website never leaves");
  });
});

describe("the list control", () => {

  test("Up and Down on a grip move its row one place, renumber, and speak where it went, through the announcer", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    setBox(ctx, first, true);
    setBox(ctx, second, true);

    const beforeUp = spoken(ctx).length;

    press(ctx, second, "up");

    const up = spoken(ctx).slice(beforeUp);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "the row moves one place up");
    assert.deepEqual(ctx.evaluateJson(all(".service-list-ranked .service-rank", "el.textContent")), [ "1", "2", "3" ], "the ranks follow");
    assert.deepEqual(up.map(({ on, priority }) => ({ on, priority })), [{ on: second, priority: "normal" }], "the move speaks once, on its row");
    assert.ok(up[0]?.words.endsWith(" moved to 2 of 3."), "it says where the row went");

    const beforeDown = spoken(ctx).length;

    press(ctx, second, "down");

    const down = spoken(ctx).slice(beforeDown);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the row moves one place down");
    assert.deepEqual(down.map(({ on }) => on), [second], "the move speaks once, on its row");
    assert.ok(down[0]?.words.endsWith(" moved to 3 of 3."), "it says where the row went");
  });

  test("a grip keeps the focus through its moves, and a press at an end moves nothing, says nothing and leaves the page unscrolled", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    setBox(ctx, first, true);
    setBox(ctx, second, true);

    const beforeMove = spoken(ctx).length;

    press(ctx, second, "up");

    assert.equal(focused(ctx, second, "grip"), true, "the focus stays on the grip");
    assert.equal(spoken(ctx).length, beforeMove + 1, "a move speaks once");

    press(ctx, second, "up");

    assert.deepEqual(rowsIn(ctx, "ranked"), [ second, "direct", first ], "the row reached the top");
    assert.equal(focused(ctx, second, "grip"), true, "the focus stays on the grip at the top");

    const beforeEnd = spoken(ctx).length;
    const atTheTop = ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowUp' }); " + control(second, "grip") +
      ".dispatchEvent(event); return event.defaultPrevented; })()");

    assert.equal(atTheTop, true, "the press leaves the page unscrolled");
    assert.deepEqual(rowsIn(ctx, "ranked"), [ second, "direct", first ], "the press moves nothing");
    assert.equal(spoken(ctx).length, beforeEnd, "it says nothing new");
    assert.equal(focused(ctx, second, "grip"), true, "the focus stays on the grip");

    const otherKey = ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'ArrowLeft' }); " +
      control(second, "grip") + ".dispatchEvent(event); return event.defaultPrevented; })()");

    assert.equal(otherKey, false, "another key is left to the page");
  });

  test("checking a box moves its row to the bottom of the list, unchecking moves it to its name's place, and the box keeps the focus through each", async () => {

    await using ctx = await openLandingPage();

    const others = offeredTags(ctx);
    const [ first, second ] = others;

    setBox(ctx, second, true);

    const beforeCheck = spoken(ctx).length;

    setBox(ctx, first, true);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "each check lands at the bottom");
    assert.equal(focused(ctx, first, "box"), true, "the checked box holds the focus");
    assert.deepEqual(spoken(ctx).slice(beforeCheck), [{ on: first, priority: "normal", words: serviceName(ctx, first) + " moved to 3 of 3." }],
      "the check says where the row went, on the row");

    const beforeUncheck = spoken(ctx).length;

    setBox(ctx, first, false);

    assert.deepEqual(rowsIn(ctx, "other"), others.filter((tag) => tag !== second), "the unchecked row is back in its name's place");
    assert.equal(focused(ctx, first, "box"), true, "the unchecked box holds the focus");
    assert.equal(spoken(ctx).length, beforeUncheck, "the uncheck says nothing");
    assert.equal(ctx.evaluate(control(first, "grip") + ".disabled"), true, "a row out of the list holds its grip disabled");

    setBox(ctx, first, true);

    assert.equal(ctx.evaluate(control(first, "grip") + ".disabled"), false, "a row back on the list takes its grip back");
  });

  /**
   * Reads what a hold leaves on the page.
   * @param ctx - The page.
   * @returns The frames waiting, the rows lifted, the rows with a transform of their own, and the lists sliding.
   */
  const holdMarks = (ctx: DisposableDomTestContext): { displaced: number; frames: number; lifted: number; sliding: number } => ctx.evaluateJson("({ displaced: " +
    "Array.from(document.querySelectorAll('.service-row'), (row) => row.style.transform).filter((transform) => transform !== '').length, " +
    "frames: window.harnessPendingFrames(), lifted: document.querySelectorAll('.service-row-lifted').length, " +
    "sliding: document.querySelectorAll('.service-list-sliding').length })") as { displaced: number; frames: number; lifted: number; sliding: number };

  const NO_HOLD = { displaced: 0, frames: 0, lifted: 0, sliding: 0 };

  /**
   * Reads each ranked row's inline transform, in the rows' order.
   * @param ctx - The page.
   * @returns The transforms.
   */
  const shifts = (ctx: DisposableDomTestContext): string[] => ctx.evaluateJson(all(".service-list-ranked .service-row", "el.style.transform")) as string[];

  /**
   * Reads each ranked row's number, in the rows' order.
   * @param ctx - The page.
   * @returns The numbers.
   */
  const ranks = (ctx: DisposableDomTestContext): string[] => ctx.evaluateJson(all(".service-list-ranked .service-rank", "el.textContent")) as string[];

  /**
   * Runs the frames a hold has waiting, a given number of them.
   * @param ctx - The page.
   * @param count - How many.
   */
  const runFrames = (ctx: DisposableDomTestContext, count = 1): void => {

    for(let frame = 0; frame < count; frame++) {

      ctx.evaluate("window.harnessRunFrame();");
    }
  };

  /**
   * Ranks the first services the page offers behind Channel Website, the holding rig in place and no list saved, so a move calls no save of its own.
   * @param ctx - The page.
   * @returns The ranked services' tags.
   */
  const rigList = (ctx: DisposableDomTestContext): readonly [ string, string, string ] => {

    const [ first, second, third ] = offeredTags(ctx);

    for(const tag of [ first, second, third ]) {

      setBox(ctx, tag, true);
    }

    installHoldRig(ctx);

    return [ first, second, third ];
  };

  test("a held row lands where it is let go, down and up, both ends reachable, and renumbers, speaks and keeps the focus on its grip", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);
    const before = spoken(ctx).length;

    pickUp(ctx, "direct", rowTop(0));
    pointerEvent(ctx, "pointermove", rowTop(4));
    pointerEvent(ctx, "pointerup", rowTop(4));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ first, second, third, "direct" ], "a pointer past the last row lands it last");
    assert.deepEqual(ctx.evaluateJson(all(".service-list-ranked .service-rank", "el.textContent")), [ "1", "2", "3", "4" ], "the ranks follow");
    assert.deepEqual(spoken(ctx).slice(before), [{ on: "direct", priority: "normal", words: "Channel Website moved to 4 of 4." }],
      "it says where the row went, on the row");
    assert.equal(focused(ctx, "direct", "grip"), true, "the grip takes the focus back after its row moved");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold leaves nothing behind");

    pickUp(ctx, third, rowTop(2));
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, first, second, "direct" ], "a pointer above the first row's middle lands it first");

    pickUp(ctx, first, rowTop(1));
    pointerEvent(ctx, "pointerup", rowTop(3));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, second, first, "direct" ], "a pointer on a row's top half lands it above that row");
  });

  test("a release in the row's own place moves nothing and calls no change", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installFetchSpy(ctx);
      answerListSaves(ctx);
      installHoldRig(ctx);

      pointerEvent(ctx, "pointerdown", rowTop(1), { target: control(first, "grip") });
      pointerEvent(ctx, "pointerup", rowTop(1));
      pointerEvent(ctx, "pointerdown", rowTop(1), { target: control(first, "grip") });
      pointerEvent(ctx, "pointerup", rowTop(2));
      await ctx.flushAsync();

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "above its own middle and above the next row's are both its own place");
      assert.deepEqual(savedLists(ctx), [], "nothing saves");
    });
  });

  test("a held row lifts and follows the pointer within the list, the rows between its home and its landing take its height, and the numbers follow", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, "direct", rowTop(0));

    assert.equal(ctx.evaluate(one(".service-row-lifted") + ".getAttribute('data-tag')"), "direct", "the held row lifts");
    assert.equal(ctx.evaluate(one(".service-list-ranked") + ".classList.contains('service-list-sliding')"), true, "the list slides its rows for the hold");

    // The press stands 5 into the list, and the next row's middle at 60 of it.
    pointerEvent(ctx, "pointermove", rowTop(1) + 20);
    runFrames(ctx);

    assert.deepEqual(shifts(ctx), [ "translateY(60px)", "translateY(-40px)", "", "" ], "past the next row's middle that row takes the held row's height");
    assert.deepEqual(ranks(ctx), [ "2", "1", "3", "4" ], "the numbers follow the rows");

    pointerEvent(ctx, "pointermove", 800);
    runFrames(ctx);

    assert.deepEqual(shifts(ctx), [ "translateY(120px)", "translateY(-40px)", "translateY(-40px)", "translateY(-40px)" ], "the held row stops at the list's end");
    assert.deepEqual(ranks(ctx), [ "4", "1", "2", "3" ]);
    assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 1, "one frame waits while the row is held");
    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "only a release moves a node");

    pointerEvent(ctx, "pointermove", 0);
    runFrames(ctx);

    assert.deepEqual(shifts(ctx), [ "translateY(0px)", "", "", "" ], "back above its own place the rows stand home, and it stops at the list's top");
    assert.deepEqual(ranks(ctx), [ "1", "2", "3", "4" ]);

    pointerEvent(ctx, "pointercancel", 0);
    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));
    runFrames(ctx);

    assert.deepEqual(shifts(ctx), [ "translateY(40px)", "translateY(40px)", "translateY(40px)", "translateY(-120px)" ], "a row going up takes the others down");
    assert.deepEqual(ranks(ctx), [ "2", "3", "4", "1" ]);

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, "direct", first, second ], "the release moves the node");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "and the hold goes with it");
    assert.deepEqual(ranks(ctx), [ "1", "2", "3", "4" ]);
  });

  test("a Control-press holds nothing and its release moves nothing", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pointerEvent(ctx, "pointerdown", rowTop(3), { ctrlKey: true, target: control(third, "grip") });

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the row stands");

    pointerEvent(ctx, "pointermove", rowTop(0));
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ]);
  });

  test("a release just after a move with no button down lands, because a browser sends that move as the button lifts", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0), { buttons: 0 });
    runFrames(ctx);
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, "direct", first, second ]);
  });

  test("a move with no button down that no release follows ends a hold whose release went missing, and moves nothing", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0), { buttons: 0 });
    runFrames(ctx, 7);

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the later release moves nothing");
  });

  test("the next primary press ends a stale hold, anywhere, and on a grip goes on to a clean hold of its own", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointerdown", 0, { target: "document.body" });

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "a press off the rows ends the hold");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "its release moves nothing");

    pickUp(ctx, third, rowTop(3));
    pickUp(ctx, first, rowTop(1));

    assert.deepEqual(ctx.evaluateJson(all(".service-row-lifted", "el.getAttribute('data-tag')")), [first], "a press on a grip holds that row alone");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ first, "direct", second, third ], "and its release lands that row");
  });

  test("a release after the list has scrolled lands by the pointer's height in the list, and the rows draw that landing", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    ctx.evaluate("document.scrollingElement.scrollTop = 80;");
    pointerEvent(ctx, "pointermove", 105);
    runFrames(ctx);

    assert.deepEqual(shifts(ctx), [ "", "", "translateY(40px)", "translateY(-40px)" ], "the scroll counts toward the landing and the row's own drawing");
    assert.deepEqual(ranks(ctx), [ "1", "2", "4", "3" ]);

    pointerEvent(ctx, "pointerup", 105);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, third, second ]);
  });

  test("a still press or a small wobble in an edge zone neither scrolls nor moves, and 10 pixels of travel starts the scroll for the rest of the hold", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);
    const scrolled = (): number => ctx.evaluate("document.scrollingElement.scrollTop") as number;

    // The viewport ends 20 below the press, so the row stands in the bottom's zone.
    ctx.evaluate("Object.defineProperty(window, 'innerHeight', { configurable: true, value: " + String(rowTop(1) + 20) + " });");
    pickUp(ctx, first, rowTop(1));
    runFrames(ctx, 3);

    assert.equal(scrolled(), 0, "a still press scrolls nothing");

    pointerEvent(ctx, "pointermove", rowTop(1) + 9);
    runFrames(ctx, 3);

    assert.equal(scrolled(), 0, "nor does a wobble");

    pointerEvent(ctx, "pointerup", rowTop(1) + 9);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "and the release moves nothing");
    assert.equal(scrolled(), 0);

    pickUp(ctx, first, rowTop(1));
    pointerEvent(ctx, "pointermove", rowTop(1) + 10);
    pointerEvent(ctx, "pointermove", rowTop(1));
    runFrames(ctx);

    assert.ok(scrolled() > 0, "travel holds for the rest of the hold, the pointer back at the press or not");

    pointerEvent(ctx, "pointercancel", rowTop(1));
  });

  for(const { draws, end, name } of [
    { draws: true, end: (ctx: DisposableDomTestContext): void => pointerEvent(ctx, "pointercancel", rowTop(0)), name: "a pointer cancel" },
    {

      draws: true,
      end: (ctx: DisposableDomTestContext): void => {

        ctx.evaluate("document.body.dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }));");
      },
      name: "Escape"
    },
    {

      draws: true,
      end: (ctx: DisposableDomTestContext): void => {

        setPageHidden(ctx, true);
      },
      name: "the tab hiding"
    },
    {

      draws: true,
      end: (ctx: DisposableDomTestContext): void => {

        pointerEvent(ctx, "pointermove", rowTop(0), { buttons: 0 });
        runFrames(ctx, 7);
      },
      name: "a move with no button down that no release follows"
    },
    { draws: true, end: (ctx: DisposableDomTestContext): void => pointerEvent(ctx, "pointerdown", 0, { target: "document.body" }), name: "the next primary press" },
    {

      draws: false,
      end: (ctx: DisposableDomTestContext): void => {

        ctx.evaluate("document.getElementById('channels-subtab-services').style.display = 'none'; window.harnessRunFrame();");
      },
      name: "a subtab hiding"
    },
    {

      draws: false,
      end: (ctx: DisposableDomTestContext): void => {

        ctx.evaluate("Object.defineProperty(" + one(".service-list-ranked") + ", 'clientHeight', { configurable: true, value: 999 }); window.harnessRunFrame();");
      },
      name: "the list's height changing"
    }
  ]) {

    test(name + " ends a hold with nothing moved, every transform and number written back, " + (draws ? "and the rows glide home" : "and nothing to draw"), async () => {

      await using ctx = await openLandingPage();

      const [ first, second, third ] = rigList(ctx);

      pickUp(ctx, third, rowTop(3));
      pointerEvent(ctx, "pointermove", rowTop(0));
      runFrames(ctx);

      assert.deepEqual(ranks(ctx), [ "2", "3", "4", "1" ], "precondition: the row is carried");

      end(ctx);

      assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");
      assert.deepEqual(shifts(ctx), [ "", "", "", "" ], "every row stands with no transform");
      assert.deepEqual(ranks(ctx), [ "1", "2", "3", "4" ], "every number is its row's place");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the order stands");
      assert.deepEqual(readGlides(ctx).map(({ distance, key, lifted }) => ({ distance, key, lifted })), draws ? [
        { distance: 40, key: "direct", lifted: false },
        { distance: 40, key: first, lifted: false },
        { distance: 40, key: second, lifted: false },
        { distance: -120, key: third, lifted: true }
      ] : [], draws ? "each row glides home from where it stood" : "a row out of place draws nothing");

      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "a later release moves nothing");
    });
  }

  test("a release at the row's own place writes the numbers back and moves nothing, and a release after the rows changed moves nothing", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);
    const [unlisted] = rowsIn(ctx, "other");

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));
    runFrames(ctx);
    pointerEvent(ctx, "pointerup", rowTop(3));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "its own place moves nothing");
    assert.deepEqual(ranks(ctx), [ "1", "2", "3", "4" ], "the numbers stand back");
    assert.deepEqual(holdMarks(ctx), NO_HOLD);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));
    runFrames(ctx);
    setBox(ctx, unlisted ?? "", true);
    setBox(ctx, first, false);
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, third, unlisted ], "one in and one out holds the height and still makes the homes wrong");
    assert.deepEqual(ranks(ctx), [ "1", "2", "3", "4" ], "the numbers read the rows as they stand then");
    assert.deepEqual(holdMarks(ctx), NO_HOLD);
  });

  test("a held row off the page writes no number, because what took it does", async () => {

    await using ctx = await openLandingPage();

    const [ , , third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));
    runFrames(ctx);
    ctx.evaluate(control(third, "grip") + ".closest('.service-row').remove();");
    runFrames(ctx);

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");
    assert.deepEqual(ranks(ctx), [ "2", "3", "4" ], "the numbers stand as the hold left them");
    assert.deepEqual(readGlides(ctx), [], "and nothing draws");
  });

  test("a surface's onHold hears the press, and each end of a hold after the move and the glide", async () => {

    await using ctx = await openLandingPage();

    const [ , , third ] = rigList(ctx);
    const grip = "document.querySelector('#harness-list .service-row[data-tag=\"" + third + "\"] .service-grip')";

    ctx.evaluate("(() => { const list = document.createElement('div'); list.id = 'harness-list'; list.innerHTML = " + one("") + ".innerHTML;" +
      " document.body.append(list); window.harnessHeard = [];" +
      " window.harnessOnGlide = () => { if(window.harnessHeard.at(-1) !== 'glide') window.harnessHeard.push('glide'); };" +
      " window.harnessExports.createServiceList(list, { onChange: (change) => { window.harnessHeard.push(change); }," +
      " onHold: (isHeld) => { window.harnessHeard.push(isHeld); }, signal: window.harnessExports.pageController.signal }); })();");

    const heard = (): unknown => ctx.evaluateJson("window.harnessHeard.splice(0)");

    pointerEvent(ctx, "pointerdown", rowTop(3), { target: grip });

    assert.deepEqual(heard(), [true], "the press says a row is held");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(heard(), [ "move", "glide", false ], "a drop says so last");

    pointerEvent(ctx, "pointerdown", rowTop(0), { target: grip });
    pointerEvent(ctx, "pointercancel", rowTop(0));

    assert.deepEqual(heard(), [ true, false ], "an end with no move says so too");
  });

  test("Save My Order right after a release posts the new order, with the glide still running", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    answerListSaves(ctx);

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.ok(readGlides(ctx).every(({ running }) => running), "precondition: the glide runs");

    clickIn(ctx, ".services-save");
    await ctx.flushAsync();

    assert.deepEqual(savedLists(ctx), [[ third, "direct", first, second ]]);
  });

  test("a press during a glide cancels it before it measures, so the homes it reads are true", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.ok(readGlides(ctx).every(({ running }) => running), "precondition: the rows glide");

    pickUp(ctx, first, rowTop(2));

    assert.equal(readGlides(ctx).some(({ running }) => running), false, "the press cancels every glide");

    pointerEvent(ctx, "pointerup", rowTop(1) + 1);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, first, "direct", second ], "the landing reads the rows' true homes");
  });

  test("Up during a glide reads where the rows stand, then cancels it before the new tops are read", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    press(ctx, third, "up");

    assert.deepEqual(readGlides(ctx).map(({ distance, key, lifted }) => ({ distance, key, lifted })), [
      { distance: -40, key: second, lifted: false },
      { distance: 40, key: third, lifted: true }
    ], "the first press glides the rows it swapped, the pressed row lifted");

    press(ctx, third, "up");

    const glides = readGlides(ctx);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", third, first, second ]);
    assert.deepEqual(glides.slice(0, 2).map(({ running }) => running), [ false, false ], "the second press cancels the first's glides");
    assert.deepEqual(glides.slice(2).map(({ distance, key, lifted }) => ({ distance, key, lifted })), [
      { distance: -40, key: first, lifted: false },
      { distance: 80, key: third, lifted: true },
      { distance: -40, key: second, lifted: false }
    ], "each row goes on from where the running glide stood it");
    assert.equal(focused(ctx, third, "grip"), true, "the grip keeps the focus");
  });

  test("a panel placed during a glide draws its rows from where the rows it replaces stood, the focused row lifted, and a row standing still draws nothing", async () => {

    await using ctx = await openLandingPage();

    const [ , second, third ] = rigList(ctx);

    press(ctx, third, "up");
    ctx.evaluate("window.harnessPanel = " + one("") + ".innerHTML;");

    const before = readGlides(ctx).length;

    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ panelHtml: window.harnessPanel });");

    assert.deepEqual(readGlides(ctx).slice(before).map(({ distance, key, lifted }) => ({ distance, key, lifted })), [
      { distance: 40, key: third, lifted: true },
      { distance: -40, key: second, lifted: false }
    ], "the rows that moved carry on, and no other row draws");
    assert.equal(focused(ctx, third, "grip"), true, "the new grip takes the focus");
  });

  test("a reduced-motion preference draws no glide, and the rows still take their places", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    ctx.evaluate("window.harnessReducedMotion = true;");
    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, "direct", first, second ], "a release lands");

    press(ctx, first, "up");

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, first, "direct", second ], "a key moves");
    assert.deepEqual(readGlides(ctx), [], "and nothing draws");
    assert.deepEqual(holdMarks(ctx), NO_HOLD);
  });

  test("with the first row 1 pixel shorter, as its missing top border makes it, a row still reaches the first and last places", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    ctx.evaluate(one(".service-list-ranked .service-row") + ".dataset.harnessHeight = '39';");

    // The list stands from 100 to 259, the press near the row's top and the pointer at the list's end, past where the drawing stops.
    pickUp(ctx, "direct", rowTop(0));
    pointerEvent(ctx, "pointerup", 259);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ first, second, third, "direct" ], "the last place");

    // Landed last, it stands from 220 to 259.
    pickUp(ctx, "direct", 225);
    pointerEvent(ctx, "pointerup", 100);

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the first place");
  });

  test("a pointer cancel leaves the order as it stood and ends the hold, so its later release moves nothing", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));
    ctx.evaluate("window.harnessRunFrame();");
    pointerEvent(ctx, "pointercancel", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the order stands");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the release moves nothing");
  });

  test("Escape leaves the order as it stood, marked handled so a modal's Escape stays out, and a later Escape goes back to the page", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);
    const escape = (): boolean => ctx.evaluate("(() => { const event = new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: 'Escape' }); " +
      "document.body.dispatchEvent(event); return event.defaultPrevented; })()") as boolean;

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointermove", rowTop(0));

    assert.equal(escape(), true, "a held row takes the key");
    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the order stands");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");
    assert.equal(ctx.evaluate(control(third, "grip") + ".hasPointerCapture(1)"), false, "the grip lets the pointer go");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the release moves nothing");
    assert.equal(escape(), false, "with nothing held the key goes back to the page, because its listener went with the hold");
  });

  test("the tab hiding ends the hold with the order as it stood, and the tab showing does not", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    setPageHidden(ctx, false);

    assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 1, "showing the tab leaves the hold alone");

    setPageHidden(ctx, true);

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the release moves nothing");
  });

  test("rows replaced under a hold end it on its next frame, leaving the order as the new rows read", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    ctx.evaluate("window.harnessPanel = " + one("") + ".innerHTML;");
    pickUp(ctx, third, rowTop(3));
    ctx.evaluate(one("") + ".innerHTML = window.harnessPanel;");
    ctx.evaluate("window.harnessRunFrame();");

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the frame ends the hold, and asks for no other");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the release moves nothing");
  });

  test("a release after the rows were replaced and before a frame moves nothing either", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    ctx.evaluate("window.harnessPanel = " + one("") + ".innerHTML;");
    pickUp(ctx, third, rowTop(3));
    ctx.evaluate(one("") + ".innerHTML = window.harnessPanel;");
    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the release moves nothing");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "the hold is gone");
  });

  test("a held row taken off the list, or off the page, ends the hold", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    setBox(ctx, third, false);
    ctx.evaluate("window.harnessRunFrame();");

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "a row unchecked out of the list ends its hold");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the release moves nothing");

    pickUp(ctx, second, rowTop(2));
    ctx.evaluate(control(second, "grip") + ".closest('.service-row').remove();");
    ctx.evaluate("window.harnessRunFrame();");

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "a row off the page ends its hold");
  });

  test("only the primary button of the primary pointer picks a row up, a row out of the list is never picked up, and a held pointer alone ends its hold", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);
    const [unlisted] = rowsIn(ctx, "other");

    pointerEvent(ctx, "pointerdown", rowTop(3), { button: 2, target: control(third, "grip") });
    pointerEvent(ctx, "pointerdown", rowTop(3), { isPrimary: false, target: control(third, "grip") });
    pointerEvent(ctx, "pointerdown", rowTop(0), { target: control(unlisted ?? "", "grip") });

    assert.deepEqual(holdMarks(ctx), NO_HOLD, "none of those is a hold");

    pickUp(ctx, third, rowTop(3));
    pointerEvent(ctx, "pointerdown", rowTop(1), { isPrimary: false, pointerId: 2, target: control(second, "grip") });

    assert.equal(ctx.evaluate(all(".service-row-lifted", "1") + ".length"), 1, "a second pointer picks up nothing");

    pointerEvent(ctx, "pointercancel", rowTop(0), { pointerId: 2 });
    pointerEvent(ctx, "pointerup", rowTop(0), { pointerId: 2 });

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "another pointer's release moves nothing");
    assert.equal(ctx.evaluate(all(".service-row-lifted", "1") + ".length"), 1, "the hold stands through another pointer's end");

    pointerEvent(ctx, "pointerup", rowTop(0));

    assert.deepEqual(rowsIn(ctx, "ranked"), [ third, "direct", first, second ], "the held pointer's release lands it");
  });

  test("Up and Down do nothing to a row while one is held", async () => {

    await using ctx = await openLandingPage();

    const [ first, second, third ] = rigList(ctx);

    pickUp(ctx, third, rowTop(3));
    press(ctx, second, "up");

    assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the key moves nothing");

    pointerEvent(ctx, "pointercancel", rowTop(3));
  });

  test("a row on the Services tab scrolls the page near its edges, by the frame and only while held", async () => {

    await using ctx = await openLandingPage();

    const [ , , third ] = rigList(ctx);
    const scrolled = (): number => ctx.evaluate("document.scrollingElement.scrollTop") as number;
    const edge = ctx.evaluate("window.innerHeight") as number;

    pickUp(ctx, third, rowTop(3));
    ctx.evaluate("window.harnessRunFrame();");

    assert.equal(scrolled(), 0, "away from an edge it stands");

    pointerEvent(ctx, "pointermove", edge);
    ctx.evaluate("window.harnessRunFrame();");

    const down = scrolled();

    assert.ok(down > 0, "at the bottom of the viewport the page scrolls down");

    ctx.evaluate("window.harnessRunFrame();");

    assert.ok(scrolled() > down, "and goes on with each frame");

    pointerEvent(ctx, "pointermove", 0);
    ctx.evaluate("window.harnessRunFrame();");

    assert.ok(scrolled() < (2 * down), "at the top it scrolls back up");

    const atRelease = scrolled();

    pointerEvent(ctx, "pointercancel", 0);
    ctx.evaluate("window.harnessRunFrame();");

    assert.equal(scrolled(), atRelease, "no frame runs past the hold");
    assert.deepEqual(holdMarks(ctx), NO_HOLD, "and none waits");
  });
});

describe("the record and the save", () => {

  test("with no list saved a check saves nothing, and Save My Order posts the rows in their order, then a change saves once it settles", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    installFetchSpy(ctx);
    answerListSaves(ctx);
    setBox(ctx, first, true);
    setBox(ctx, second, true);
    press(ctx, second, "up");
    await ctx.flushAsync();

    assert.deepEqual(savedLists(ctx), [], "a check and a move save nothing with no list");
    assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [], "the record still reads not chosen");

    clickIn(ctx, ".services-save");
    await ctx.flushAsync();

    assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "Save My Order posts the rows, Channel Website in its place");
    assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", second, first ], "the record takes the answer's list");
    assert.deepEqual(settled(ctx).toasts, [{ text: "Your order is saved.", type: "success" }], "the first save says the order is saved");

    press(ctx, first, "up");
    await ctx.flushAsync();

    assert.deepEqual(savedLists(ctx).at(-1), [ "direct", first, second ], "with a list a move saves");
  });

  test("every service checked posts each by name, the list a user chose, never the empty list that means none was", async () => {

    await using ctx = await openLandingPage();

    const others = offeredTags(ctx);

    installFetchSpy(ctx);
    answerListSaves(ctx);

    for(const tag of others) {

      setBox(ctx, tag, true);
    }

    clickIn(ctx, ".services-save");
    await ctx.flushAsync();

    assert.deepEqual(rowsIn(ctx, "other"), [], "precondition: every box is checked");
    assert.deepEqual(savedLists(ctx), [[ "direct", ...others ]], "the save names every service");
  });

  test("a change made while Save My Order is out goes behind it rather than being lost to the answer's panel", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      holdRequests(ctx, [SAVE]);
      setBox(ctx, first, true);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();
      setBox(ctx, second, true);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the last answer's panel holds the change");
      assert.deepEqual(getServiceOrder(), [ "direct", first, second ], "the server holds it too");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("two settled presses with the first answer held send the newest list when it lands, ending on it, with one toast and the panel placed once", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      holdRequests(ctx, [SAVE]);
      press(ctx, third, "up");
      await ctx.flushAsync();
      press(ctx, third, "up");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(SAVES_SEEN), 1, "the second press waits for the first answer");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", third, first, second ], "the rows show the newest order throughout");

      await releaseHeld(ctx, SAVE);

      assert.equal(ctx.evaluate(SAVES_SEEN), 2, "the first landing sends the newest list");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", third, first, second ], "a landing with a list behind it leaves the rows as they are");
      assert.deepEqual(settled(ctx).toasts, [], "a landing with a list behind it says nothing yet");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first, third, second ], "the record takes the first answer's list");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", third, first, second ], "the record ends on the newest list");
      assert.deepEqual(getServiceOrder(), [ "direct", third, first, second ], "the server ends on the newest list");
      assert.deepEqual(settled(ctx).toasts, [{ text: MOVE_TOAST, type: "success" }], "the last landing alone says so");
    });
  });

  test("a landing behind which a list waits still applies its patch, whose rows the next answer does not repeat", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);
    const counts = { disabled: 9, enabled: 1, ownOrders: 0, predefined: 1, total: 10, user: 0 };

    routeFetch(ctx, { "/config/service-order": { body: { patch: { counts }, success: true } } });
    answerListSaves(ctx);
    installSettleRig(ctx);
    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ services: ['direct'] });");
    ctx.evaluate("(() => { const apply = window.harnessExports.channelTable.applyPatch; window.harnessPatches = 0; " +
      "window.harnessExports.channelTable.applyPatch = function(patch) { window.harnessPatches++; apply.call(this, patch); }; })();");
    setBox(ctx, first, true);
    runSettle(ctx);
    setBox(ctx, second, true);
    runSettle(ctx);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessPatches"), 2, "each landing's patch applies");
  });

  test("a move says the order is saved, and a check says the services are, with the reload hint, also when a move ran with it", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second, third ]) => {

      setBox(ctx, third, true);
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts.at(-1), { text: CHECK_TOAST, type: "success" }, "a check asks for the reload");

      press(ctx, third, "up");
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts.at(-1), { text: MOVE_TOAST, type: "success" }, "a move does not");

      holdRequests(ctx, [SAVE]);
      press(ctx, third, "up");
      await ctx.flushAsync();
      setBox(ctx, second, false);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(settled(ctx).toasts.at(-1), { text: CHECK_TOAST, type: "success" }, "a run holding a check asks for the reload");
    });
  });

  /* A move that does not land puts back the panel and the record of the list last accepted, and says why. The refusal answers UNKNOWN_SERVICE_MESSAGE, and a request that
   * fails answers the routed stub's own error.
   */
  for(const { answer, outcome, toast } of [
    { answer: { body: { error: UNKNOWN_SERVICE_MESSAGE, success: false }, ok: false }, outcome: "the server refuses",
      toast: "Failed to save your services: " + UNKNOWN_SERVICE_MESSAGE },
    { answer: { throws: true }, outcome: "whose request fails", toast: "Failed to save your services: The request failed." }
  ]) {

    test("a move " + outcome + " goes back to the panel last accepted, says why, and the next change starts from that list", async () => {

      await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

        routeFetch(ctx, { "/config/service-order": answer });
        press(ctx, second, "up");
        await ctx.flushAsync();

        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the row goes back");
        assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first, second ], "the record never moved");
        assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }], "the failure says why");

        installFetchSpy(ctx);
        answerListSaves(ctx);
        press(ctx, first, "down");
        await ctx.flushAsync();

        assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "the next save starts from the list last accepted");
      });
    });
  }

  test("a failure behind which a list waits drops it, because it was composed on top of the change that failed", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      holdRequests(ctx, [SAVE]);
      press(ctx, second, "up");
      await ctx.flushAsync();
      press(ctx, second, "up");
      await ctx.flushAsync();
      await failHeld(ctx, SAVE);

      assert.equal(ctx.evaluate(SAVES_SEEN), 1, "the list behind it never goes");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the panel goes back");
    });
  });

  test("a failure after a landing goes back to that landing's panel, the list the record holds, rather than the list the page opened on", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      holdRequests(ctx, [SAVE]);
      press(ctx, third, "up");
      await ctx.flushAsync();
      press(ctx, third, "up");
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);
      await failHeld(ctx, SAVE);

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first, third, second ],
        "the record holds the first landing's list");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, third, second ], "the panel shows it");
    });
  });

  test("the last landing places the answer's panel, draws its icons, and keeps the focus on the same control of the same service", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second ]) => {

      ctx.evaluate(one(".service-row[data-tag=\"direct\"]") + ".setAttribute('data-harness-old', '1');");
      press(ctx, second, "up");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("document.querySelector('[data-harness-old]') !== null"), false, "the panel is the answer's");
      assert.equal(focused(ctx, second, "grip"), true, "the focus is on the same grip of the same row");
      assert.deepEqual((ctx.evaluateJson(all(".provider-display", "el.getAttribute('data-processed')")) as string[]).filter((mark) => mark !== "1"), [],
        "every span in the placed panel takes the icon pass");

      press(ctx, second, "up");
      await ctx.flushAsync();

      assert.equal(focused(ctx, second, "grip"), true, "the focus holds at the top of the list");
    });
  });

  test("a focus on a control the answer's panel no longer holds goes to the list rather than the page", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    try {

      setBox(ctx, first, true);
      ctx.evaluate("(() => { const save = " + one(".services-save") + "; save.focus(); save.click(); })();");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), false, "precondition: the answer's panel has no Save My Order");
      assert.equal(ctx.evaluate(one("") + ".contains(document.activeElement)"), true, "the focus stays in the panel");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("a focus whose counterpart the placed panel disables, a grip whose row the answer takes off the list, lands on that row's box", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      const grip = one(".service-row[data-tag=\"" + second + "\"] [data-service-control=\"grip\"]");

      ctx.evaluate(grip + ".focus();");

      assert.equal(focused(ctx, second, "grip"), true, "precondition: the focus is on the listed row's grip");

      // The server's list leaves the row out, so the panel the page places holds the row in Other Services with its grip disabled.
      setServiceOrder([ "direct", first ]);
      ctx.evaluate("window.harnessExports.applySavedServiceOrder(" + JSON.stringify({ panelHtml: generateServicesPanel(), services: [ "direct", first ] }) + ");");

      assert.equal(ctx.evaluate(grip + ".disabled"), true, "precondition: the placed panel disables the row's grip");
      assert.equal(focused(ctx, second, "box"), true, "the focus lands on the row's box");
    });
  });

  test("a focus whose counterpart the placed panel hides, a row's anchor, automatic login switch or How it works once the answer takes the row off the list, " +
    "lands on that row's box", async () => {

    // The tier loads no linked sheet, so each page plants the Services list's own rules, which hide a row's anchor and its login lines in Other Services.
    for(const mark of [ "anchor", "login", "note" ]) {

      // eslint-disable-next-line no-await-in-loop -- Each control is read on a page of its own, one after another.
      await withSavedList(() => [ "direct", "hulu" ], (ctx) => {

        const held = one(".service-row[data-tag=\"hulu\"] [data-service-control=\"" + mark + "\"]");

        ctx.evaluate("document.head.insertAdjacentHTML('beforeend', " + JSON.stringify("<style>" + generateRankedRowStyles() + "</style>") + ");");
        ctx.evaluate(held + ".focus();");

        assert.equal(ctx.evaluate("document.activeElement === " + held), true, "precondition: the focus is on the listed row's " + mark);

        setServiceOrder(["direct"]);
        ctx.evaluate("window.harnessExports.applySavedServiceOrder(" + JSON.stringify({ panelHtml: generateServicesPanel(), services: ["direct"] }) + ");");

        assert.equal(ctx.evaluate(held + ".checkVisibility()"), false, "precondition: the placed panel hides the row's " + mark);
        assert.equal(focused(ctx, "hulu", "box"), true, "the focus on the " + mark + " lands on the row's box");
      });
    }
  });

  test("a focus on a row's risk line link, which carries no mark, lands on that row's box when a placed panel takes its place", async () => {

    await withSavedList(() => [ "direct", "hulu" ], (ctx) => {

      const link = one(".service-row[data-tag=\"hulu\"] .service-login-risk a");

      ctx.evaluate(link + ".focus();");

      assert.equal(ctx.evaluate("document.activeElement === " + link), true, "precondition: the focus is on the risk line's link");

      markPanel(ctx);
      setServiceOrder([ "direct", "hulu" ]);
      ctx.evaluate("window.harnessExports.applySavedServiceOrder(" + JSON.stringify({ panelHtml: generateServicesPanel(), services: [ "direct", "hulu" ] }) + ");");

      assert.equal(panelStands(ctx), false, "precondition: a new panel stands");
      assert.equal(focused(ctx, "hulu", "box"), true, "the focus lands on the row's box");
    });
  });

  test("a listed tag no store names shows as the tag itself, and its box takes it off the list", async () => {

    await using ctx = await openLandingPage();

    try {

      setServiceOrder([ "direct", "gone-service" ]);
      ctx.evaluate("window.harnessExports.applySavedServiceOrder(" + JSON.stringify({ panelHtml: generateServicesPanel(), services: [ "direct", "gone-service" ] }) +
        ");");

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "gone-service" ], "the tag has its row");
      assert.equal(ctx.evaluate(one(".service-row[data-tag=\"gone-service\"] .provider-display") + ".textContent"), "gone-service", "the row names the tag itself");

      setBox(ctx, "gone-service", false);
      await ctx.flushAsync();

      assert.deepEqual(getServiceOrder(), ["direct"], "the server took it off the list");
      assert.deepEqual(rowsIn(ctx, "ranked"), ["direct"], "the row is gone");
      assert.ok(!rowsIn(ctx, "other").includes("gone-service"), "no store names it, so it leaves the page");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("a persistence warning shows after the save's own toast", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    installFetchSpy(ctx, { persistenceWarning: "The file refused.", success: true });
    answerListSaves(ctx);
    ctx.evaluate("window.harnessExports.applySavedServiceOrder({ services: ['direct'] });");
    setBox(ctx, first, true);
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts.map((toast) => toast.type), [ "success", "warning" ]);
  });

  test("a wizard's landed save places the Services tab's panel as well, and the hash reaches the tab", async () => {

    // The page's tab selection reads #channels/services as the Channels tab's Services subtab, so the page loads at that address.
    await using ctx = await openLandingPage({ hash: "#channels/services" });

    try {

      assert.equal(ctx.evaluate("document.querySelector('[data-channels-subtab=\"services\"]').getAttribute('aria-selected')"), "true", "its button reads selected");

      ctx.evaluate("window.harnessExports.openSetupWizard();");

      const tag = ctx.evaluate("(() => { const row = document.querySelector('#setup-service-list .service-list-other .service-row'); " +
        "row.querySelector('.service-box').click(); return row.getAttribute('data-tag'); })()") as string;

      ctx.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"next\"]').click();");
      await ctx.flushAsync();

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", tag ], "the tab shows the list the wizard saved");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", tag ], "the record holds it");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), false, "the tab's panel is past its first save");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });
});

describe("a change on the tab settles before it saves", () => {

  /**
   * Makes a move the page saves with the answer held, on the rigs a hold reads.
   * @param ctx - The page, served with the list direct, first, second, third.
   * @param tag - The row that moves up a place.
   */
  const moveWithSaveOut = async (ctx: DisposableDomTestContext, tag: string): Promise<void> => {

    installHoldRig(ctx);
    installSettleRig(ctx);
    holdRequests(ctx, [SAVE]);
    press(ctx, tag, "up");
    runSettle(ctx);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(SAVES_SEEN), 1, "precondition: the save is out");

    markPanel(ctx);
  };

  test("a burst of moves and ticks sends one request once the list stands still, and shows one toast, what the strongest change asks", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      spyOnSaves(ctx);
      press(ctx, second, "up");
      setBox(ctx, third, true);
      press(ctx, third, "up");
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [], "nothing goes while the list is settling");
      assert.equal(settleTimers(ctx), 1, "the burst stands on one timer");

      runSettle(ctx);
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ "direct", second, third, first ]], "one request holds the newest list");
      assert.deepEqual(settled(ctx).toasts, [{ text: CHECK_TOAST, type: "success" }], "one toast says what the check asks");
      assert.equal(settleTimers(ctx), 0, "no timer is left");
    });
  });

  test("each change starts the delay again, so a list saves the whole delay after the last of them", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      spyOnSaves(ctx);
      press(ctx, second, "up");
      runSettle(ctx, 500);
      press(ctx, first, "up");
      runSettle(ctx, 749);

      assert.deepEqual(savedLists(ctx), [], "the second change started the delay again");

      runSettle(ctx, 1);

      assert.deepEqual(savedLists(ctx), [[ "direct", first, second ]], "and the delay's end sends the newest list");
    });
  });

  test("a press holds a settling list's timer off however long the hold stands, and a hold ending with no move gives it the whole delay from then", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installHoldRig(ctx);
      spyOnSaves(ctx);
      press(ctx, second, "up");
      runSettle(ctx, 500);
      pickUp(ctx, first, rowTop(2));

      assert.equal(settleTimers(ctx), 0, "the press stops the timer");

      runSettle(ctx, 5000);

      assert.deepEqual(savedLists(ctx), [], "nothing goes during the hold");

      pointerEvent(ctx, "pointerup", rowTop(2));

      assert.equal(settleTimers(ctx), 1, "the hold's end starts it again");

      runSettle(ctx, 749);

      assert.deepEqual(savedLists(ctx), [], "with the whole delay to run");

      runSettle(ctx, 1);

      assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "and the list that was settling goes");
      assert.equal(settleTimers(ctx), 0, "no timer is left");
    });
  });

  test("a drop within the delay of another move is one save of the newest list, at a whole delay from the drop", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installHoldRig(ctx);
      spyOnSaves(ctx);
      pickUp(ctx, second, rowTop(2));
      pointerEvent(ctx, "pointerup", rowTop(1));
      runSettle(ctx, 500);
      pickUp(ctx, first, rowTop(2));
      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.equal(heldRow(ctx), null, "the re-grab landed");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ first, "direct", second ], "and moved its row");
      assert.equal(settleTimers(ctx), 1, "one timer stands");

      runSettle(ctx, 749);

      assert.deepEqual(savedLists(ctx), [], "the drop started the delay again");

      runSettle(ctx, 1);
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ first, "direct", second ]], "one request holds both moves");
      assert.deepEqual(settled(ctx).toasts, [{ text: MOVE_TOAST, type: "success" }], "and one toast says so");
    });
  });

  test("a landing during a hold leaves the held row in place and applies its record, and a release in place places its panel", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      pickUp(ctx, first, rowTop(1));
      await releaseHeld(ctx, SAVE);
      ctx.evaluate("window.harnessRunFrame();");

      assert.equal(heldRow(ctx), first, "the row stays held through the landing and the next frame");
      assert.equal(panelStands(ctx), true, "the rows stand");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first, third, second ], "the record applies at once");
      assert.deepEqual(settled(ctx).toasts, [{ text: MOVE_TOAST, type: "success" }], "and so does the toast");

      pointerEvent(ctx, "pointerup", rowTop(1));

      assert.equal(panelStands(ctx), false, "the release places the held panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, third, second ], "whose rows read true");
      assert.equal(focused(ctx, first, "grip"), true, "the focus stays on the same grip");
      assert.deepEqual((ctx.evaluateJson(all(".provider-display", "el.getAttribute('data-processed')")) as string[]).filter((mark) => mark !== "1"), [],
        "the placed panel takes the icon pass");
      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "the hold leaves no frame");
      assert.equal(settleTimers(ctx), 0, "and no timer");
    });
  });

  test("a placed panel's row takes the icon its service's row already drew, and draws its own where the name the icon is drawn from moved", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      const icon = (tag: string): string => one(".service-row[data-tag=\"" + tag + "\"] .provider-display");

      await moveWithSaveOut(ctx, third);
      markPanel(ctx);
      ctx.evaluate(icon(first) + ".setAttribute('data-harness-icon', 'kept');");
      ctx.evaluate(icon(second) + ".setAttribute('data-harness-icon', 'renamed');");
      ctx.evaluate(one(".service-row[data-tag=\"" + second + "\"]") + ".setAttribute('data-name', 'A name the server does not render');");
      ctx.evaluate(icon(third) + ".setAttribute('data-harness-icon', 'moved');");
      ctx.evaluate(icon(third) + ".setAttribute('data-domain', 'a-domain-the-server-does-not-render.test');");
      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "precondition: the landing places its panel, every row a new node");
      assert.equal(ctx.evaluate(icon(first) + ".getAttribute('data-harness-icon')"), "kept", "a row drawn from the same service keeps the icon already on the page");
      assert.equal(ctx.evaluate(icon(second) + ".getAttribute('data-harness-icon')"), null, "a row whose name moved draws its own");
      assert.equal(ctx.evaluate(icon(third) + ".getAttribute('data-harness-icon')"), null, "and so does a row whose icon's domain moved");
    });
  });

  test("a placed panel's row draws its own icon where the image its service's row drew gave up on every address, so the addresses are tried again", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, , third ]) => {

      const icon = (tag: string): string => one(".service-row[data-tag=\"" + tag + "\"] .provider-display");

      await moveWithSaveOut(ctx, third);
      ctx.evaluate(icon(first) + ".setAttribute('data-harness-icon', 'gave up');");
      ctx.evaluate(icon(first) + ".innerHTML = '<img hidden>';");
      await releaseHeld(ctx, SAVE);

      assert.equal(ctx.evaluate(icon(first) + ".getAttribute('data-harness-icon')"), null, "the row draws its own");
    });
  });

  test("a drop during a hold a landing met settles what the rows show, and that save's landing places the panel", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      pickUp(ctx, first, rowTop(1));
      await releaseHeld(ctx, SAVE);
      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.equal(panelStands(ctx), true, "the drop leaves the rows standing, with a save settling");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ first, "direct", third, second ], "the drop moved its row");

      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(SAVES_SEEN), 2, "the drop's list goes");
      assert.equal(panelStands(ctx), true, "and the panel waits for its landing");

      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "the landing places its own panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ first, "direct", third, second ], "with the rows true");
      assert.deepEqual(getServiceOrder(), [ first, "direct", third, second ], "and on the server");
    });
  });

  test("a hold ending with a save still out leaves the panel it kept for that landing, whose own panel holds the newest list", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      press(ctx, third, "up");
      runSettle(ctx);
      pickUp(ctx, first, rowTop(2));
      await releaseHeld(ctx, SAVE);

      assert.equal(ctx.evaluate(SAVES_SEEN), 2, "precondition: the first landing kept its panel and sent the list behind it");

      pointerEvent(ctx, "pointerup", rowTop(2));

      assert.equal(panelStands(ctx), true, "the hold's end leaves the panel it kept, an older list than the rows show");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", third, first, second ], "so the rows stand");

      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "the landing places its own");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", third, first, second ]);
    });
  });

  test("a row held while a save is out and a list settles sends nothing until it lands, and the panel is placed once after", async () => {

    /* An anchor's save is out with its answer held, a tick starts a settling list and a press holds a row, so the save that is out, the settling list and the held
     * row stand together. Each placement writes the section's markup whole, so the row counts the writes of the section's own markup.
     */
    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      const placements = (): unknown => ctx.evaluate("window.harnessPlacements");

      installHoldRig(ctx);
      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      ctx.evaluate("(() => { const section = document.querySelector('#channels-subtab-services .section'); let owner = Object.getPrototypeOf(section); " +
        "while(!Object.getOwnPropertyDescriptor(owner, 'innerHTML')) owner = Object.getPrototypeOf(owner); " +
        "const markup = Object.getOwnPropertyDescriptor(owner, 'innerHTML'); window.harnessPlacements = 0; " +
        "Object.defineProperty(section, 'innerHTML', { configurable: true, get() { return markup.get.call(this); }, " +
        "set(html) { window.harnessPlacements++; markup.set.call(this, html); } }); })();");
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, ANCHOR), 1, "precondition: the anchor's save is out");

      setBox(ctx, third, true);
      pickUp(ctx, first, rowTop(1));
      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 0, "the settle delay passing during the hold sends no list");

      await releaseHeld(ctx, ANCHOR);

      assert.equal(heldRequestCount(ctx, SAVE), 0, "the save's landing sends no list while the row is held");
      assert.equal(placements(), 0, "and places no panel");

      pointerEvent(ctx, "pointerup", rowTop(1));
      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the drop and then the settle delay send one list");
      assert.equal(placements(), 0, "whose landing the panel waits for");

      await releaseHeld(ctx, SAVE);

      assert.equal(placements(), 1, "the list's landing places the panel once");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "holding the list the tick made");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "and the anchor saved ahead of it");
    });
  });

  test("a landing with a list settling holds its panel and its toast for the landing to come, which says what the whole run asks", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      setBox(ctx, third, true);
      runSettle(ctx);
      await ctx.flushAsync();
      markPanel(ctx);
      press(ctx, second, "up");
      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), true, "the landing leaves the rows standing");
      assert.deepEqual(settled(ctx).toasts, [], "and says nothing yet");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first, second, third ], "while its record applies");
      assert.equal(settleTimers(ctx), 1, "the settling list's timer runs on");

      runSettle(ctx);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "the last landing places its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first, third ], "with the rows true");
      assert.deepEqual(settled(ctx).toasts, [{ text: CHECK_TOAST, type: "success" }], "and says what the check that landed first asks");
    });
  });

  test("a failure clears a settling list and its timer, because it was composed on the change that failed", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      press(ctx, third, "up");

      assert.equal(settleTimers(ctx), 1, "precondition: a list is settling");

      await failHeld(ctx, SAVE);

      assert.equal(settleTimers(ctx), 0, "the timer goes");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the rows go back to the list last accepted");
      assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save your services: The request failed.", type: "error" }], "and the list says why once");

      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(SAVES_SEEN), 1, "and the list goes with it");

      hidePage(ctx);

      assert.equal(ctx.evaluate(SAVES_SEEN), 1, "even when the page goes");
    });
  });

  test("a failure during a hold holds the panel it puts back for the hold's end, and a release in place places it", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      pickUp(ctx, first, rowTop(1));
      await failHeld(ctx, SAVE);

      assert.equal(heldRow(ctx), first, "the row stays held");
      assert.equal(panelStands(ctx), true, "the rows stand");
      assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save your services: The request failed.", type: "error" }], "the failure says why at once");

      pointerEvent(ctx, "pointerup", rowTop(1));

      assert.equal(panelStands(ctx), false, "the hold's end places the panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second, third ], "the rows read the list last accepted");
      assert.equal(ctx.evaluate("window.harnessPendingFrames()"), 0, "the hold leaves no frame");
      assert.equal(settleTimers(ctx), 0, "and no timer");
    });
  });

  test("a drop in a hold a failure met settles a new list from what the rows show", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      await moveWithSaveOut(ctx, third);
      pickUp(ctx, first, rowTop(1));
      await failHeld(ctx, SAVE);
      pointerEvent(ctx, "pointerup", rowTop(0));

      assert.equal(settleTimers(ctx), 1, "the drop settles as any change does");
      assert.equal(panelStands(ctx), true, "and the rows stand");

      runSettle(ctx);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), [ first, "direct", third, second ], "the server takes what the rows showed");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ first, "direct", third, second ], "and the last landing's rows read it");
    });
  });

  test("the warning's Add within the delay sends the settling list first, with the timer cleared, and its own list holds the move and the service", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      spyOnSaves(ctx);
      press(ctx, second, "up");
      ctx.evaluate("window.harnessExports.showServiceOrderWarning({ serviceWarning: { serviceLabel: 'Warned Service', serviceTag: " + JSON.stringify(third) + " } });");
      ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");

      assert.equal(settleTimers(ctx), 0, "the timer is cleared");

      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [ [ "direct", second, first ], [ "direct", second, first, third ] ], "the settling list goes first, and the last holds both");
      assert.deepEqual(settled(ctx).toasts.at(-1), { text: CHECK_TOAST, type: "success" }, "the run says what the check asks");
    });
  });

  test("the warning's Add for a service a settling tick has listed saves that list alone", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      spyOnSaves(ctx);
      setBox(ctx, third, true);
      ctx.evaluate("window.harnessExports.showServiceOrderWarning({ serviceWarning: { serviceLabel: 'Warned Service', serviceTag: " + JSON.stringify(third) + " } });");
      ctx.evaluate("document.querySelector('#toast-container .toast.warning .toast-action').click();");
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ "direct", first, second, third ]], "the service goes once");
    });
  });

  test("Save My Order saves with no delay, and with a list settling behind its first press sends that list first, with the timer cleared", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      setBox(ctx, first, true);
      clickIn(ctx, ".services-save");

      assert.equal(ctx.evaluate(SAVES_SEEN), 1, "the press saves with no delay");
      assert.equal(settleTimers(ctx), 0, "and no timer");

      setBox(ctx, second, true);

      assert.equal(settleTimers(ctx), 1, "a change behind it settles");

      clickIn(ctx, ".services-save");

      assert.equal(settleTimers(ctx), 0, "a second press clears the timer");

      await releaseHeld(ctx, SAVE);
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), [ "direct", first, second ], "the server ends on the newest list");
      assert.deepEqual(settled(ctx).toasts, [{ text: "Your order is saved.", type: "success" }], "with one toast");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("the page going sends a settling list on a request that outlives it, even with a row held", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installHoldRig(ctx);
      spyOnSaves(ctx);
      press(ctx, second, "up");
      press(ctx, first, "up");
      pickUp(ctx, second, rowTop(2));
      hidePage(ctx);

      assert.deepEqual(saveCalls(ctx), [{ keepalive: true, services: [ "direct", first, second ] }]);
    });
  });

  test("the page going leaves its unsent list for the page a reload brings, unless the browser keeps the page to restore", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second ]) => {

      spyOnSaves(ctx);
      press(ctx, second, "up");
      dispatchPageTransition(ctx, "pagehide", true);

      assert.equal(ctx.evaluate("sessionStorage.getItem('unsentServiceOrder')"), null, "a kept page still holds the list");

      hidePage(ctx);

      const left = JSON.parse(ctx.evaluate("sessionStorage.getItem('unsentServiceOrder')") as string) as { changes: string[]; services: string[] };

      assert.deepEqual(left.changes, ["move"]);
      assert.equal(left.services.indexOf(second) < left.services.indexOf(first), true);
    });
  });

  for(const { age, saves, title } of [
    { age: 0, saves: 1, title: "the page a reload brings saves a recent list it was left, once" },
    { age: 60000, saves: 0, title: "the page a reload brings drops a list it was left long ago" }
  ]) {

    test(title, async () => {

      await using ctx = await openLandingPage({ beforeScripts: (page) => {

        page.evaluate("sessionStorage.setItem('unsentServiceOrder', JSON.stringify({ at: Date.now() - " + String(age) + ", changes: ['move'], services: ['left'] }));");
        installFetchSpy(page);
      } });

      assert.equal(saveCalls(ctx).length, saves);
      assert.equal(ctx.evaluate("sessionStorage.getItem('unsentServiceOrder')"), null, "the entry is read once");
    });
  }

  test("the page going sends a save's waiting list on a request that outlives it, and a list settling behind that instead, the newest", async () => {

    await withSavedList(([ first, second, third ]) => [ "direct", first, second, third ], async (ctx, [ first, second, third ]) => {

      spyOnSaves(ctx);
      holdRequests(ctx, [SAVE]);
      press(ctx, third, "up");
      runSettle(ctx);
      press(ctx, third, "up");
      runSettle(ctx);

      assert.deepEqual(saveCalls(ctx), [{ keepalive: false, services: [ "direct", first, third, second ] }], "precondition: a save is out and a list waits");

      hidePage(ctx);

      assert.deepEqual(saveCalls(ctx).at(-1), { keepalive: true, services: [ "direct", third, first, second ] }, "the waiting list goes");

      press(ctx, first, "up");
      hidePage(ctx);

      assert.deepEqual(saveCalls(ctx).at(-1), { keepalive: true, services: [ "direct", first, third, second ] }, "the settling list goes ahead of the waiting one");
    });
  });

  test("the page going with nothing unsent sends nothing", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second ]) => {

      spyOnSaves(ctx);
      hidePage(ctx);

      assert.deepEqual(saveCalls(ctx), [], "an idle page has nothing to send");

      holdRequests(ctx, [SAVE]);
      press(ctx, second, "up");
      runSettle(ctx);
      hidePage(ctx);

      assert.equal(saveCalls(ctx).length, 1, "a save out with nothing behind it is the only request");

      await releaseHeld(ctx, SAVE);
      hidePage(ctx);

      assert.equal(saveCalls(ctx).length, 1, "and once it lands there is still nothing to send");
    });
  });

  test("with no list saved a change settles nothing, and the page going sends nothing", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    spyOnSaves(ctx);
    setBox(ctx, first, true);
    press(ctx, first, "up");
    hidePage(ctx);

    assert.equal(settleTimers(ctx), 0, "no timer stands");
    assert.deepEqual(saveCalls(ctx), [], "and nothing goes");
  });
});

describe("the automatic-ranking switch", () => {

  // How many requests of the switch the held-answer harness has seen, and the hint the card shows with a list saved.
  const RANKING_SEEN = "window.harnessHeldCounts['POST /config/automatic-ranking']";
  const RANKING_HINT = "PrismCast orders each channel's sources by how reliably they have played, then by picture quality, and uses your order where they tie. A " +
    "channel can turn this on or off for itself in its editor. Anchor a service to keep it where this list puts it on every channel.";

  // What the switch's card says: its heading, null where no section title stands above the card, its hint and the switch's label.
  interface CardWords {

    readonly heading: Nullable<string>;
    readonly hint: string;
    readonly label: string;
  }

  // Reads the switch's card, the first in the side column, with the section title standing above it.
  const card = (ctx: DisposableDomTestContext): CardWords => ctx.evaluateJson("(() => { const card = " + one(".services-panel-side > .service-card") +
    "; const heading = card.previousElementSibling; return { heading: heading?.matches('h3') ? heading.textContent : null, hint: card.querySelector('span')" +
    ".textContent, label: card.querySelector('label').textContent }; })()") as CardWords;

  // Reads the keys of the channel table's rows whose Sources cell carries the Ranked automatically badge, sorted, so one page's rows compare with another's
  // whatever order each table holds them in.
  const rankedRows = (ctx: DisposableDomTestContext): string[] => (ctx.evaluateJson("Array.from(document.querySelectorAll('tr[id^=\"display-row-\"]'))" +
    ".filter((row) => Array.from(row.querySelectorAll('.badge-tag'), (badge) => badge.textContent).includes('Ranked automatically'))" +
    ".map((row) => row.id.slice('display-row-'.length))") as string[]).toSorted();

  test("with no list saved the switch is disabled and its card says to save the order first", async () => {

    await using ctx = await openLandingPage();

    assert.equal(ctx.evaluate(SWITCH + ".disabled"), true, "the switch is disabled");
    assert.equal(ctx.evaluate(SWITCH + ".getAttribute('data-change-action')"), ACTIONS.saveAutomaticRanking, "the switch saves through its action");
    assert.deepEqual(card(ctx), { heading: "Automatic Ranking", hint: "Save your order to use automatic ranking.", label: "Rank each channel's sources automatically" },
      "the side column opens with the switch's card, its hint saying what it waits for");
  });

  test("with a list saved, a change saves the switch and places the answer's column with the focus kept on the switch", async () => {

    await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

      try {

        assert.equal(ctx.evaluate(SWITCH + ".disabled"), false, "precondition: the switch is enabled");
        assert.equal(card(ctx).hint, RANKING_HINT, "the card says what the switch does");

        ctx.evaluate(one(".services-panel-side") + ".setAttribute('data-harness-old', '1');");
        setSwitch(ctx, true);
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "the answer's column takes the place of the one the page held");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "the answer's switch reads on");
        assert.equal(ctx.evaluate("document.activeElement === " + SWITCH), true, "the focus stays on the switch");
        assert.equal(configModule.CONFIG.channels.automaticRanking, true, "the server holds the switch");
        assert.deepEqual(settled(ctx).toasts, [], "the switch shows its own state, so the landing says nothing more");

        setSwitch(ctx, false);
        await ctx.flushAsync();

        assert.equal(configModule.CONFIG.channels.automaticRanking, false, "the server turns it off");
      } finally {

        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("a persistence warning shows when the file refuses the switch's save", async () => {

    await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

      installFetchSpy(ctx, { enabled: true, persistenceWarning: "The file refused.", success: true });
      setSwitch(ctx, true);
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: "The file refused.", type: "warning" }]);
    });
  });

  /* A change that does not land puts the switch back and says why in the switch's own words: a refusal with its own sentence after them, a refusal carrying none
   * with them alone, and a request that fails with the routed stub's error after them.
   */
  for(const { answer, outcome, toast } of [
    { answer: { body: { error: RANKING_NEEDS_LIST_MESSAGE, success: false }, ok: false }, outcome: "the server refuses",
      toast: "Failed to save automatic ranking: " + RANKING_NEEDS_LIST_MESSAGE },
    { answer: { body: { success: false }, ok: false }, outcome: "refused with no sentence", toast: "Failed to save automatic ranking." },
    { answer: { throws: true }, outcome: "whose request fails", toast: "Failed to save automatic ranking: The request failed." }
  ]) {

    test("a change " + outcome + " puts the switch back and says why", async () => {

      await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

        routeFetch(ctx, { "/config/automatic-ranking": answer });
        setSwitch(ctx, true);
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "the switch goes back");
        assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }]);
      });
    });
  }

  test("a change made while a save is out goes once that save lands, and only the last landing places the column", async () => {

    await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

      try {

        holdRequests(ctx, [RANKING]);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        setSwitch(ctx, false);
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(RANKING_SEEN), 1, "the second change waits for the first answer");

        await releaseHeld(ctx, RANKING);

        assert.equal(ctx.evaluate(RANKING_SEEN), 2, "the first landing sends the newest choice");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "the switch stays as the user left it");
        assert.deepEqual(settled(ctx).toasts, [], "a landing with a choice behind it says nothing yet");

        await releaseHeld(ctx, RANKING);

        assert.equal(configModule.CONFIG.channels.automaticRanking, false, "the server ends on the newest choice");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "the last answer's switch reads off");
        assert.deepEqual(settled(ctx).toasts, [], "and no landing says more than the switch shows");
      } finally {

        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("a change undone while its save is out sends nothing more once the save lands", async () => {

    await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

      try {

        holdRequests(ctx, [RANKING]);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        setSwitch(ctx, false);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        await releaseHeld(ctx, RANKING);

        assert.equal(ctx.evaluate(RANKING_SEEN), 1, "the server already holds the newest choice");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "the switch reads on");
        assert.deepEqual(settled(ctx).toasts, []);
      } finally {

        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("a change whose request fails behind a landing places the column the server holds, the switch reading the choice that change saved", async () => {

    await withSavedList(([first]) => [ "direct", first ], async (ctx) => {

      try {

        holdRequests(ctx, [RANKING]);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        setSwitch(ctx, false);
        await ctx.flushAsync();
        ctx.evaluate(one(".services-panel-side") + ".setAttribute('data-harness-old', '1');");
        await releaseHeld(ctx, RANKING);

        assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), true, "precondition: the first landing's column waits behind the save it sent");

        await failHeld(ctx, RANKING);

        assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "the failure's read places the column the server holds");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "and the switch reads off, as the server holds it");
        assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save automatic ranking: The request failed.", type: "error" }]);
      } finally {

        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("a change whose request fails once the server took it reads the rows afresh with the column, each ranked row carrying its badge as on a fresh page",
    async () => {

      await withSavedList((tags) => [ ...tags, "direct" ], async (ctx) => {

        try {

          holdRequests(ctx, [RANKING]);
          setSwitch(ctx, true);
          await ctx.flushAsync();

          assert.equal(configModule.CONFIG.channels.automaticRanking, true, "precondition: the server took the save");
          assert.deepEqual(rankedRows(ctx), [], "precondition: no row carries the badge before the failure's read");

          await failHeld(ctx, RANKING);

          await using fresh = await openLandingPage();

          assert.ok(rankedRows(fresh).length > 0, "precondition: a fresh page's rows carry the badge");
          assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "the failure's read places the switch on, as the server holds it");
          assert.deepEqual(rankedRows(ctx), rankedRows(fresh), "and the rows beside it, each ranked row carrying its badge as a fresh page's does");
        } finally {

          await postJson(ctx, "/config/automatic-ranking", { enabled: false });
        }
      });
    });
});

describe("the service anchors", () => {

  // How many requests of an anchor the held-answer harness has seen.
  const ANCHORS_SEEN = "window.harnessHeldCounts['POST /config/service-anchors']";

  test("a toggle saves at once and places the answer's panel with the focus kept on it, and a second toggle releases the service", async () => {

    await withAnchors(([first]) => [ "direct", first ], async (ctx, [first]) => {

      ctx.evaluate(one(".service-list-ranked") + ".setAttribute('data-harness-old', '1');");
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "the answer's panel takes the place of the one the page held");
      assert.equal(ctx.evaluate(toggle(first) + ".checked"), true, "the answer's toggle reads anchored");
      assert.equal(ctx.evaluate("document.activeElement === " + toggle(first)), true, "the focus stays on the toggle");
      assert.deepEqual(configModule.CONFIG.channels.anchoredServices, [first], "the server holds the anchor");
      assert.deepEqual(settled(ctx).toasts, [], "the toggle shows its own state, so the landing says nothing more");

      setAnchor(ctx, first, false);
      await ctx.flushAsync();

      assert.deepEqual(configModule.CONFIG.channels.anchoredServices, [], "the release drops it");
    });
  });

  test("a toggle made while a save is out waits, the newest per service, and the last landing places the panel", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      holdRequests(ctx, [ANCHOR]);
      setAnchor(ctx, first, true);
      setAnchor(ctx, second, true);
      setAnchor(ctx, first, false);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(ANCHORS_SEEN), 1, "the later toggles wait for the first answer");

      await releaseHeld(ctx, ANCHOR);

      assert.equal(ctx.evaluate(ANCHORS_SEEN), 2, "the first landing sends the one change the server does not hold");
      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, true ], "the toggles stay as the user left them");

      await releaseHeld(ctx, ANCHOR);

      assert.equal(ctx.evaluate(ANCHORS_SEEN), 2, "nothing more goes");
      assert.deepEqual(configModule.CONFIG.channels.anchoredServices, [ first, second ], "the server holds each anchor");
      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, true ], "the last answer's panel reads each anchored");
      assert.deepEqual(settled(ctx).toasts, [], "and no landing says more than the toggles show");
    });
  });

  test("a list's answer landing between anchor saves holds its panel, so no toggle goes back, and the last landing places a panel holding every anchor", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      press(ctx, second, "up");
      runSettle(ctx);
      setAnchor(ctx, first, true);
      setAnchor(ctx, second, true);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, true ],
        "the list's answer, rendered before any anchor was saved, leaves the toggles as the user left them");

      await releaseHeld(ctx, ANCHOR);

      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, true ], "and so does the first anchor's");

      await releaseHeld(ctx, ANCHOR);

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "the last panel holds the list as moved");
      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, true ], "and every anchor");
      assert.deepEqual(configModule.CONFIG.channels.anchoredServices, [ first, second ], "as the server does");
    });
  });

  /* A refusal puts back the panel last accepted, and a request that fails, which the held-answer harness lets the server take, places the panel the read after
   * it answers, which holds the first service's anchor as the server took it.
   */
  for(const { anchored, outcome, placed, release, toast } of [
    { anchored: [ false, false ], outcome: "the server refuses", placed: "puts back the panel last accepted",
      release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, ANCHOR, ANCHOR_NEEDS_LIST_MESSAGE),
      toast: "Failed to save the service anchor: " + ANCHOR_NEEDS_LIST_MESSAGE },
    { anchored: [ true, false ], outcome: "whose request fails", placed: "places the panel the server holds",
      release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, ANCHOR), toast: "Failed to save the service anchor: The request failed." }
  ]) {

    test("a toggle " + outcome + " says why once, sends no change waiting behind it, its own or another service's, and " + placed,
      async () => {

        await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

          holdRequests(ctx, [ANCHOR]);
          setAnchor(ctx, first, true);
          setAnchor(ctx, second, true);
          setAnchor(ctx, first, false);
          await ctx.flushAsync();
          ctx.evaluate(one(".service-list-ranked") + ".setAttribute('data-harness-old', '1');");
          await release(ctx);

          assert.equal(ctx.evaluate(ANCHORS_SEEN), 1, "no waiting change goes");
          assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "the failure " + placed);
          assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), anchored, "which reads each anchor as that panel holds it");
          assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }], "the failure says why once, for every change of its kind");
        });
      });
  }

  test("a toggle's tooltip names what a press does, following a press before its save lands, the landing's panel and the panel a failed request reads", async () => {

    await withAnchors(([first]) => [ "direct", first ], async (ctx, [first]) => {

      const tooltip = (): string => ctx.evaluate(toggle(first) + ".closest('.anchor-toggle').getAttribute('title')") as string;
      const name = nameOf(ctx, first);

      assert.equal(tooltip(), "Anchor " + name + " in place", "precondition: the served toggle names the anchor a press sets");

      holdRequests(ctx, [ANCHOR]);
      setAnchor(ctx, first, true);

      assert.equal(tooltip(), "Release " + name, "a press names the release the next press makes, before its save lands");

      ctx.evaluate(one(".service-list-ranked") + ".setAttribute('data-harness-old', '1');");
      await releaseHeld(ctx, ANCHOR);

      assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "precondition: the landing's panel takes the place of the one the page held");
      assert.equal(tooltip(), "Release " + name, "the landing's toggle names the release");

      setAnchor(ctx, first, false);
      await ctx.flushAsync();

      assert.equal(tooltip(), "Anchor " + name + " in place", "a release names the anchor");

      await failHeld(ctx, ANCHOR);

      assert.equal(ctx.evaluate(toggle(first) + ".checked"), false, "precondition: the failure's read places the panel the server holds, the anchor released");
      assert.equal(tooltip(), "Anchor " + name + " in place", "and its toggle names the anchor");
    });
  });

  test("the page going sends a waiting ranking change and each waiting anchor on a request that outlives it", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installFetchSpy(ctx);
      holdRequests(ctx, [ ANCHOR, RANKING ]);
      setAnchor(ctx, first, true);
      setAnchor(ctx, second, true);

      for(const enabled of [ true, false ]) {

        ctx.evaluate("(() => { const box = " + one("#automatic-ranking") + "; box.checked = " + String(enabled) + "; " +
          "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
      }

      hidePage(ctx);

      assert.deepEqual(keptAlive(ctx), [ { body: { anchored: true, service: second }, url: "/config/service-anchors" },
        { body: { enabled: false }, url: "/config/automatic-ranking" } ], "the waiting changes go in the queue's order, the newest per key, and no save out goes again");
    });
  });
});

describe("the automatic login switches", () => {

  // How many requests of a switch the held-answer harness has seen.
  const LOGINS_SEEN = "(window.harnessHeldCounts['POST /config/automatic-login'] || 0)";

  // What a failed save of Channel Website's switch says.
  const DIRECT_FAILURE = "Failed to save the Automatic TV Everywhere login switch";

  // How long a row's server holds a switch's write before its gate opens: the real-time interval the configuration layer's ordering suite gives a pending write,
  // so a read of the panel that waited for nothing has answered before the write lands.
  const FILE_IO_SETTLE_MS = 300;

  /**
   * The script expression reaching a row's automatic login switch.
   * @param tag - The row's service tag.
   * @returns The expression.
   */
  const loginSwitch = (tag: string): string => one(".service-row[data-tag=\"" + tag + "\"] [data-service-control=\"login\"]");

  // Turns a row's switch on or off with the focus on it, through the page's delegated dispatcher, as a click on a real box leaves it.
  const setLogin = (ctx: DisposableDomTestContext, tag: string, enabled: boolean): void => {

    ctx.evaluate("(() => { const box = " + loginSwitch(tag) + "; box.focus(); box.checked = " + String(enabled) + "; " +
      "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
  };

  // Reads whether each row's switch reads on.
  const loginOnPage = (ctx: DisposableDomTestContext, tags: readonly string[]): boolean[] => tags.map((tag) => ctx.evaluate(loginSwitch(tag) + ".checked") as boolean);

  /**
   * Runs a row on a page and turns off at its end every switch the server holds on, once every request the row sent has settled, since the configuration outlives
   * a page context.
   * @param ctx - The page.
   * @param body - The row.
   */
  const withSwitches = async (ctx: DisposableDomTestContext, body: () => Promise<void>): Promise<void> => {

    try {

      await body();
    } finally {

      await ctx.flushAsync();

      for(const service of [...configModule.CONFIG.channels.automaticLoginServices]) {

        // eslint-disable-next-line no-await-in-loop -- each switch lands before the next, so the list the store keeps reads every one of them off.
        await postJson(ctx, "/config/automatic-login", { enabled: false, service });
      }
    }
  };

  test("a switch saves at once with no list saved and places the answer's panel with the focus kept on it", async () => {

    await using ctx = await openLandingPage();

    await withSwitches(ctx, async () => {

      setBox(ctx, "hulu", true);
      markPanel(ctx);
      setLogin(ctx, "direct", true);
      await ctx.flushAsync();

      assert.equal(panelStands(ctx), false, "the answer's panel takes the place of the one the page held");
      assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "the answer's switch reads on");
      assert.equal(ctx.evaluate("document.activeElement === " + loginSwitch("direct")), true, "the focus stays on the switch");
      assert.deepEqual(configModule.CONFIG.channels.automaticLoginServices, ["direct"], "the server holds the switch");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "the rows keep the arrangement no save has carried");
      assert.deepEqual(settled(ctx).toasts, [], "the switch shows its own state, so the landing says nothing more");

      setLogin(ctx, "hulu", true);
      await ctx.flushAsync();

      assert.deepEqual(configModule.CONFIG.channels.automaticLoginServices, [ "direct", "hulu" ], "the server holds each switch");

      setLogin(ctx, "hulu", false);
      await ctx.flushAsync();

      assert.deepEqual(configModule.CONFIG.channels.automaticLoginServices, ["direct"], "turning one off drops it alone");
    });
  });

  test("a row's login button stands through the panel a save places, so a color the status stream wrote stays, and a focused one keeps the focus", async () => {

    await using ctx = await openLandingPage();

    // Hulu's login button as a script expression, and its place, which the row carries.
    const loginButton = "document.querySelector('.service-row[data-tag=\"hulu\"] [data-service-login] button')";
    const loginPlace = "document.querySelector('.service-row[data-tag=\"hulu\"] [data-service-login]')";

    await withSwitches(ctx, async () => {

      setBox(ctx, "hulu", true);
      holdRequests(ctx, [LOGIN]);
      setLogin(ctx, "hulu", true);

      // The mark stands for a color the status stream wrote after the panel the save brings was rendered, which the new panel would otherwise paint over.
      ctx.evaluate(loginPlace + ".setAttribute('data-stream-written', '');");
      ctx.evaluate(loginButton + ".focus();");
      markPanel(ctx);
      await releaseHeld(ctx, LOGIN);

      assert.equal(panelStands(ctx), false, "precondition: the switch's answer places a new panel");
      assert.equal(ctx.evaluate(loginPlace + ".hasAttribute('data-stream-written')"), true, "Hulu's row keeps the button the stream wrote");
      assert.equal(ctx.evaluate("document.activeElement === " + loginButton), true, "and the focus stays on it");
    });
  });

  /* The leave notice speaks a sentence the person has not heard. A switch save's answer carries the sentence the server writes for its own order, which the person
   * never heard over an arrangement no save has carried, so its placing recounts for that arrangement and says nothing when the sentence the notice showed stands.
   */
  test("with no list saved, a check speaks the leave notice's new sentence once, and a switch save whose panel lands over the arrangement says nothing more",
    async () => {

      await using ctx = await openLandingPage();

      await withSwitches(ctx, async () => {

        const sets = [ { count: 2, tags: ["hulu"] }, { count: 1, tags: ["sling"] }, { count: 1, tags: ["direct"] } ];
        const served = leaveNoticeLabel({ chosen: false, services: ["direct"], sets });
        const checked = leaveNoticeLabel({ chosen: false, services: [ "direct", "hulu" ], sets });

        // What has been spoken on a leave notice, in order, the notice a placement takes away included.
        const heard = (): string[] => readAnnouncements(ctx, { key: "class", selector: ".service-leave-notice" }).filter(({ on }) => on === "service-leave-notice")
          .map(({ words }) => words);

        /* The served notice carries the sets, and the switch save's answer carries that same notice with the sentence the server writes for its own order over them,
         * as a server whose listing held those channels would write both.
         */
        ctx.evaluate("(() => { const notice = " + one(".service-leave-notice") + "; notice.setAttribute('data-channel-tag-sets', " +
          JSON.stringify(JSON.stringify(sets)) + "); notice.querySelector('.service-leave-text').textContent = " + JSON.stringify(served) + "; " +
          "const planted = notice.outerHTML; const pass = window.fetch; window.fetch = async (url, options) => { const response = await pass(url, options); " +
          "if(url !== '/config/automatic-login') { return response; } const body = await response.json(); " +
          "body.panelHtml = body.panelHtml.replace(/<p class=\"service-leave-notice\"[^>]*>.*?<\\/p>/s, () => planted); " +
          "window.harnessNoticePlanted = body.panelHtml.includes(planted); " +
          "return new Response(JSON.stringify(body), { headers: response.headers, status: response.status }); }; })();");
        setBox(ctx, "hulu", true);

        assert.deepEqual(heard(), [checked], "the check speaks the notice's new sentence once");

        markPanel(ctx);
        setLogin(ctx, "direct", true);
        await ctx.flushAsync();

        assert.deepEqual({ planted: ctx.evaluate("window.harnessNoticePlanted"), ranked: rowsIn(ctx, "ranked"), stands: panelStands(ctx) },
          { planted: true, ranked: [ "direct", "hulu" ], stands: false }, "precondition: the answer's panel, carrying the server's sentence, lands over the arrangement");
        assert.equal(ctx.evaluate(one(".service-leave-text") + ".textContent"), checked, "the notice recounts for the arrangement the rows keep");
        assert.deepEqual(heard(), [checked], "the placement says nothing more");
      });
    });

  /* A refusal with no list saved puts its own box back through the switch's restore, while the rows keep the arrangement no save has carried, and says why in the
   * switch's own words: with its own sentence after them, or with them alone when it carries none. A request that fails reads the panel afresh, in the row after
   * these.
   */
  for(const { outcome, prepare, release, toast } of [
    { outcome: "the server refuses", prepare: (ctx: DisposableDomTestContext): void => holdRequests(ctx, [LOGIN]),
      release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, LOGIN, "The switch was refused."),
      toast: DIRECT_FAILURE + ": The switch was refused." },
    { outcome: "refused with no sentence", prepare: (ctx: DisposableDomTestContext): void => routeFetch(ctx, { "/config/automatic-login": { body: { success: false },
      ok: false } }), release: async (ctx: DisposableDomTestContext): Promise<void> => ctx.flushAsync(), toast: DIRECT_FAILURE + "." }
  ]) {

    test("with no list saved, a switch save " + outcome + " says why and puts its own box back, the rows keeping their arrangement", async () => {

      await using ctx = await openLandingPage();

      await withSwitches(ctx, async () => {

        setBox(ctx, "hulu", true);
        prepare(ctx);
        setLogin(ctx, "direct", true);

        assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "precondition: the switch reads on while its save is out");

        await release(ctx);

        assert.deepEqual(loginOnPage(ctx, ["direct"]), [false], "the box goes back to the panel last accepted");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "and the rows keep the arrangement no save has carried");
        assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }]);
      });
    });
  }

  test("with no list saved, a switch save whose request fails once the server took it says why and reads its box as the server holds it, the rows keeping " +
    "their arrangement", async () => {

    await using ctx = await openLandingPage();

    await withSwitches(ctx, async () => {

      setBox(ctx, "hulu", true);
      holdRequests(ctx, [LOGIN]);
      setLogin(ctx, "direct", true);

      assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "precondition: the switch reads on while its save is out");

      // The server takes the save before its request fails, as every other failed request of this suite lets it, so the read after the failure finds it.
      await ctx.flushAsync();
      await failHeld(ctx, LOGIN);

      assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "the box reads on, as the server holds it");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "and the rows keep the arrangement no save has carried");
      assert.deepEqual(settled(ctx).toasts, [{ text: DIRECT_FAILURE + ": The request failed.", type: "error" }]);
    });
  });

  test("with no list saved, a switch save whose request fails while the server is still writing it reads its box as the server holds it once the write lands, " +
    "the rows keeping their arrangement", async () => {

    await using ctx = await openLandingPage();

    await withSwitches(ctx, async () => {

      const entered = Promise.withResolvers<null>();
      const gate = Promise.withResolvers<null>();

      setBox(ctx, "hulu", true);

      // The handler holds the switch's write at its commit until the gate opens. Its registration stands for the rest of the file, answering at once after the
      // gate opens, and no other row registers the path.
      registerConfigChangeHandler("channels.automaticLoginServices", async () => {

        entered.resolve(null);
        await gate.promise;

        return [];
      });

      holdRequests(ctx, [LOGIN]);
      setLogin(ctx, "direct", true);

      try {

        await entered.promise;

        assert.deepEqual(configModule.CONFIG.channels.automaticLoginServices, [], "precondition: the running configuration does not hold the switch yet");

        // The failure's settle waits on every request the page has out, the held write's own among them, so a timer opens the gate once the interval has passed.
        const opened = delay(FILE_IO_SETTLE_MS).then(() => gate.resolve(null));

        await failHeld(ctx, LOGIN);
        await opened;
      } finally {

        gate.resolve(null);
      }

      assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "the box reads on, as the server holds it once the write lands");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "and the rows keep the arrangement no save has carried");
      assert.deepEqual(settled(ctx).toasts, [{ text: DIRECT_FAILURE + ": The request failed.", type: "error" }]);
    });
  });

  test("with no list saved, a switch save failing while another service's waits shows each box as the server holds it and says why once", async () => {

    await using ctx = await openLandingPage();

    await withSwitches(ctx, async () => {

      setBox(ctx, "hulu", true);
      holdRequests(ctx, [LOGIN]);
      setLogin(ctx, "direct", true);
      setLogin(ctx, "hulu", true);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(LOGINS_SEEN), 1, "precondition: the second save waits behind the first");

      await failHeld(ctx, LOGIN);

      assert.equal(ctx.evaluate(LOGINS_SEEN), 1, "the waiting save never goes");
      assert.deepEqual(loginOnPage(ctx, [ "direct", "hulu" ]), [ true, false ],
        "each box reads as the server holds it, the failed save's on and the discarded one's off");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "the rows keep their arrangement");
      assert.deepEqual(settled(ctx).toasts, [{ text: DIRECT_FAILURE + ": The request failed.", type: "error" }], "the failure says why once, for every switch");
    });
  });

  test("with a list saved, a switch save failing with another service's waiting behind it places the panel the server holds, each box as it holds it", async () => {

    await withSavedList((tags) => [ "direct", ...tags.filter((tag) => tag === "hulu") ], async (ctx) => {

      await withSwitches(ctx, async () => {

        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", "hulu" ], "precondition: Hulu is on the list");

        holdRequests(ctx, [LOGIN]);
        setLogin(ctx, "direct", true);
        setLogin(ctx, "hulu", true);
        await ctx.flushAsync();
        markPanel(ctx);
        await failHeld(ctx, LOGIN);

        assert.equal(ctx.evaluate(LOGINS_SEEN), 1, "the waiting save never goes");
        assert.equal(panelStands(ctx), false, "the failure's read places the panel the server holds");
        assert.deepEqual(loginOnPage(ctx, [ "direct", "hulu" ]), [ true, false ], "which reads each switch as the server holds it, the failed save's on");
        assert.deepEqual(settled(ctx).toasts, [{ text: DIRECT_FAILURE + ": The request failed.", type: "error" }]);
      });
    });
  });

  // Runs a row on a page served with no list saved, Hulu checked onto the unsaved arrangement so its switch shows.
  const withNoList = async (body: (ctx: DisposableDomTestContext) => Promise<void>): Promise<void> => {

    await using ctx = await openLandingPage();

    setBox(ctx, "hulu", true);
    await body(ctx);
  };

  // Runs a row on a page served with a list naming Channel Website and Hulu.
  const withHuluListed = async (body: (ctx: DisposableDomTestContext) => Promise<void>): Promise<void> => {

    await withSavedList((tags) => [ "direct", ...tags.filter((tag) => tag === "hulu") ], async (ctx) => body(ctx));
  };

  for(const { open, saved } of [ { open: withNoList, saved: "with no list saved" }, { open: withHuluListed, saved: "with a list saved" } ]) {

    test(saved + ", a switch save whose request fails after the server took it reads the panel afresh, its box as the server holds it, and says why once",
      async () => {

        await open(async (ctx) => withSwitches(ctx, async () => {

          holdRequests(ctx, [LOGIN]);
          setLogin(ctx, "hulu", true);
          await ctx.flushAsync();

          assert.deepEqual(configModule.CONFIG.channels.automaticLoginServices, ["hulu"], "precondition: the server took the save");

          markPanel(ctx);
          await failHeld(ctx, LOGIN);

          assert.equal(panelStands(ctx), false, "the failure's read places the panel the server holds");
          assert.deepEqual(loginOnPage(ctx, ["hulu"]), [true], "whose box reads on, as the server holds it");
          assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save the Automatic login switch: The request failed.", type: "error" }], "the failure says why once");
        }));
      });

    test(saved + ", a switch save whose request fails, the read after it failing as well, leaves the box as the panel last accepted holds it", async () => {

      await open(async (ctx) => withSwitches(ctx, async () => {

        // A routed stub fails every request it holds no route for, the read of the panel among them.
        routeFetch(ctx, { "/config/automatic-login": { throws: true } });
        setLogin(ctx, "hulu", true);
        await ctx.flushAsync();

        assert.deepEqual(loginOnPage(ctx, ["hulu"]), [false], "the read's failure puts back what the failure would have, the box as the panel last accepted holds it");
        assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save the Automatic login switch: The request failed.", type: "error" }],
          "and the failure alone says why");
      }));
    });
  }

  test("a switch changed while the read after a failed request is out goes once that read lands, and its own landing places the panel", async () => {

    await using ctx = await openLandingPage();

    await withSwitches(ctx, async () => {

      setBox(ctx, "hulu", true);
      holdRequests(ctx, [ LOGIN, PANEL_READ ]);
      setLogin(ctx, "direct", true);
      await ctx.flushAsync();
      await failHeld(ctx, LOGIN);

      assert.equal(heldRequestCount(ctx, PANEL_READ), 1, "precondition: the failure's read is out");

      setLogin(ctx, "hulu", true);
      await ctx.flushAsync();

      assert.equal(ctx.evaluate(LOGINS_SEEN), 1, "the change waits behind the read");

      markPanel(ctx);
      await releaseHeld(ctx, PANEL_READ);

      assert.equal(ctx.evaluate(LOGINS_SEEN), 2, "the read's landing sends the change");
      assert.equal(panelStands(ctx), true, "and holds its panel for the change's landing");

      await releaseHeld(ctx, LOGIN);

      assert.equal(panelStands(ctx), false, "the change's landing places its panel");
      assert.deepEqual(loginOnPage(ctx, [ "direct", "hulu" ]), [ true, true ], "which reads each switch as the server holds it");
    });
  });

  test("a switch changed while a list save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      await withSwitches(ctx, async () => {

        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, LOGIN ]);
        press(ctx, second, "up");
        runSettle(ctx);
        await ctx.flushAsync();
        setLogin(ctx, "direct", true);
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(LOGINS_SEEN), 0, "the switch waits for the list's answer");

        markPanel(ctx);
        await releaseHeld(ctx, SAVE);

        assert.equal(ctx.evaluate(LOGINS_SEEN), 1, "the list's landing sends the switch");
        assert.equal(panelStands(ctx), true, "and holds its panel, drawn before the switch was saved");
        assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "so the switch stays as the user left it");

        await releaseHeld(ctx, LOGIN);

        assert.equal(panelStands(ctx), false, "the switch's landing places its panel");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "which holds the list as moved");
        assert.deepEqual(loginOnPage(ctx, ["direct"]), [true], "and the switch on");
      });
    });
  });
});

describe("the count card and its reset", () => {

  test("the card is hidden at zero, and a patch's count shows it, words it, and hides it again", async () => {

    await using ctx = await openLandingPage();

    const hidden = (): boolean => ctx.evaluate("document.getElementById('own-order-card').hidden") as boolean;
    const words = (): string => ctx.evaluate("document.getElementById('own-order-count').textContent") as string;
    const apply = (ownOrders: number): void => {

      ctx.evaluate("window.harnessExports.channelTable.applyPatch({ counts: { disabled: 0, enabled: 1, ownOrders: " + String(ownOrders) +
        ", predefined: 1, total: 1, user: 0 } });");
    };

    assert.equal(hidden(), true, "the card is served hidden with no own order");

    apply(1);
    assert.equal(hidden(), false, "a count shows the card");
    assert.equal(words(), "1 channel has its own order and does not follow this list.");

    apply(37);
    assert.equal(words(), "37 channels have their own order and do not follow this list.");

    apply(0);
    assert.equal(hidden(), true, "zero hides it again");
  });

  test("a panel a hold kept shows the newest count as the hold's end places it, though its answer was drawn before that count", async () => {

    // The switch's save is held, so the server draws its panel and patch at request time with no own order, and only their delivery waits behind the own order.
    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [first]) => {

      try {

        installHoldRig(ctx);
        holdRequests(ctx, [RANKING]);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        await giveOwnOrder(ctx);

        assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "precondition: the card shows the own order");

        pickUp(ctx, first, rowTop(1));
        markPanel(ctx);
        await releaseHeld(ctx, RANKING);

        assert.equal(panelStands(ctx), true, "precondition: the landing's panel waits for the hold's end");

        pointerEvent(ctx, "pointerup", rowTop(1));

        assert.equal(panelStands(ctx), false, "the hold's end places the panel");
        assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "whose card shows the newest count");
        assert.equal(ctx.evaluate("document.getElementById('own-order-count').textContent"), ownOrderLabel(1).sentence, "worded for that count");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("a page served with an own order and no count applied keeps its card through a failed save's put-back", async () => {

    // The panel is served as the server renders it for one channel holding an order of its own, its card shown and worded, before any script reads it, so the
    // count the page holds comes from its HTML alone and no patch has applied one.
    const open = async (): Promise<DisposableDomTestContext> => openLandingPage({ beforeScripts: (page) => {

      page.evaluate("document.getElementById('own-order-card').hidden = false; document.getElementById('own-order-count').textContent = " +
        JSON.stringify(ownOrderLabel(1).sentence) + ";");
    } });

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      routeFetch(ctx, { "/config/service-order": { throws: true } });
      press(ctx, second, "up");
      await ctx.flushAsync();

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "precondition: the failed save put the panel back");
      assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "the put-back's card shows the count the page was served with");
    }, open);
  });

  test("the link's note reads the newest count when a queued answer drawn before a channel editor's save lands after it", async () => {

    // The switch's save is held, so the server draws its link at request time with no own order, and the editor's save, outside the queue, lands first.
    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx) => {

      const note = (): unknown => ctx.evaluateJson("(() => { const note = document.getElementById('own-order-note'); return [ note.hidden, note.textContent ]; })()");

      try {

        holdRequests(ctx, [RANKING]);
        setSwitch(ctx, true);
        await ctx.flushAsync();
        await openEditForm(ctx, "abc");
        ctx.evaluate("(() => { const form = document.getElementById('edit-channel-form-abc'); Array.from(form.querySelectorAll('.source-row'))" +
          ".find((row) => row.dataset.sourceKey === 'abc').querySelector('[name=\"on\"]').click(); form.querySelector('button[type=\"submit\"]').click(); })();");
        await ctx.flushAsync();

        assert.deepEqual(note(), [ false, ownOrderLabel(1).note ], "precondition: the editor's save shows the channel's own order in the note");

        await releaseHeld(ctx, RANKING);

        assert.deepEqual(note(), [ false, ownOrderLabel(1).note ], "the queued answer's link reads the newest count");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
        await postJson(ctx, "/config/automatic-ranking", { enabled: false });
      }
    });
  });

  test("Reset posts the route, the toast offers Undo for 10 seconds with the focus on it, and Undo posts back what the reset cleared", async () => {

    await using ctx = await openLandingPage();

    // A switch made through the route's own answer shows the card, and a spy on the page's timers reads what the toast arms.
    await giveOwnOrder(ctx);
    ctx.evaluate("(() => { const arm = window.setTimeout; window.harnessDelays = []; window.setTimeout = (callback, delay) => { window.harnessDelays.push(delay); " +
      "return arm(callback, delay); }; })();");

    assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "precondition: the card shows the channel's own order");

    holdActionDismissal(ctx);
    clickIn(ctx, RESET);
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: "1 channel now follows your service order.", type: "success" }]);
    assert.equal(ctx.evaluate(UNDO + ".textContent"), "Undo", "the toast offers Undo");
    assert.equal(ctx.evaluate("document.activeElement === " + UNDO), true, "the focus is on Undo");
    assert.ok((ctx.evaluateJson("window.harnessDelays") as number[]).includes(10000), "the toast stands for 10 seconds");
    assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), true, "the card is gone");

    ctx.evaluate(UNDO + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "the Undo brings the card back");
    assert.equal(settled(ctx).toasts.at(-1)?.text, "1 channel has its own order again.");

    await postJson(ctx, "/config/channels/reset-sources", {});
  });

  for(const { answer, name, toast } of [
    { answer: { body: { error: "The file is unusable.", success: false }, ok: false }, name: "refused",
      toast: "Failed to reset the channel orders: The file is unusable." },
    { answer: { throws: true }, name: "failed", toast: "Failed to reset the channel orders: The request failed." }
  ]) {

    test("a " + name + " reset says why and offers no Undo", async () => {

      await using ctx = await openLandingPage();

      routeFetch(ctx, { "/config/channels/reset-sources": answer });
      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }]);
      assert.equal(ctx.evaluate(UNDO + " !== null"), false);
    });
  }

  test("a failed Undo says why", async () => {

    await using ctx = await openLandingPage();

    routeFetch(ctx, { "/config/channels/reset-sources": { body: { count: 1, message: "1 channel now follows your service order.", previous: "the reset's record",
      success: true } } });
    holdActionDismissal(ctx);
    clickIn(ctx, RESET);
    await ctx.flushAsync();
    ctx.evaluate(UNDO + ".click();");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts.at(-1), { text: "Failed to restore the channel orders: The request failed.", type: "error" });
  });

  test("an Undo whose restore puts nothing back says the answer's own words as a warning", async () => {

    // The restore passes over a channel a write has removed since the reset, so its answer can count none.
    await using ctx = await openLandingPage();

    routeFetch(ctx, {

      "/config/channels/reset-sources": { body: { count: 1, message: "1 channel now follows your service order.", previous: "the reset's record", success: true } },
      "/config/channels/restore-sources": { body: { count: 0, message: "0 channels have their own order again.", success: true } }
    });
    holdActionDismissal(ctx);
    clickIn(ctx, RESET);
    await ctx.flushAsync();
    ctx.evaluate(UNDO + ".click();");
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts.at(-1), { text: "0 channels have their own order again.", type: "warning" });
  });

  test("a reset that finds nothing offers no Undo", async () => {

    await using ctx = await openLandingPage();

    routeFetch(ctx, { "/config/channels/reset-sources": { body: { count: 0, message: "0 channels now follow your service order.", success: true } } });
    clickIn(ctx, RESET);
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(UNDO + " !== null"), false);
  });

  test("a reset that finds nothing shows its toast for a success toast's own time, as the other acts with nothing to undo do", async () => {

    await using ctx = await openLandingPage();

    // A spy on the page's timers reads what the toast arms, as the reset's Undo row reads it.
    ctx.evaluate("(() => { const arm = window.setTimeout; window.harnessDelays = []; window.setTimeout = (callback, delay) => { window.harnessDelays.push(delay); " +
      "return arm(callback, delay); }; })();");
    routeFetch(ctx, { "/config/channels/reset-sources": { body: { count: 0, message: "0 channels now follow your service order.", success: true } } });
    clickIn(ctx, RESET);
    await ctx.flushAsync();

    const delays = ctx.evaluateJson("window.harnessDelays") as number[];

    assert.deepEqual(settled(ctx).toasts, [{ text: "0 channels now follow your service order.", type: "success" }]);
    assert.equal(delays.includes(TOAST_DURATION_MS.success), true, "the toast stands for a success toast's time");
    assert.equal(delays.includes(ACTION_TOAST_MS), false, "and not for the time a toast offering a button stands");
  });

  test("a reset that finds nothing offers no Undo even when its answer carries a record", async () => {

    await using ctx = await openLandingPage();

    routeFetch(ctx, { "/config/channels/reset-sources": { body: { count: 0, message: "0 channels now follow your service order.", previous: "the reset's record",
      success: true } } });
    clickIn(ctx, RESET);
    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [{ text: "0 channels now follow your service order.", type: "success" }]);
    assert.equal(ctx.evaluate(UNDO + " !== null"), false, "a count of zero offers nothing to take back");
  });
});

describe("a profile write on an open page", () => {

  test("a delete and a pack import place the Services panel and every row they moved, and the import's modal leaves the stack before its panel goes", async () => {

    await using ctx = await openLandingPage();

    const profile = { domains: { "myservice.example.test": { profile: "follow-test", service: "MyService", serviceTag: "myservice" } }, key: "follow-test",
      profile: { description: "A profile.", extends: "standard", summary: "A profile." } };

    await mutateChannels((data) => {

      data.channels["on-my-service"] = { name: "On My Service", url: "https://myservice.example.test/live" };
    });
    await postJson(ctx, "/config/profiles", profile);

    const pack = await (await fetch(ctx.urlFor("/config/profiles/export?profile=follow-test"))).text();
    const row = "document.getElementById('display-row-on-my-service')";

    assert.equal(ctx.evaluate(row + " !== null"), false, "precondition: the page was served ahead of the channel");

    ctx.evaluate(one("[data-service-order]") + ".setAttribute('data-harness-old', '1'); window.harnessExports.deleteUserProfile('follow-test');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(UNDO + ".textContent"), "Undo", "the delete's toast offers Undo");
    assert.equal(ctx.evaluate(one("[data-harness-old]") + " !== null"), false, "the delete places the answer's Services panel");
    assert.ok(!(ctx.evaluate(row + ".textContent") as string).includes("MyService"), "the patch holds every listed channel's row, this one with the service gone");
    assert.ok(!rowsIn(ctx, "other").includes("myservice"), "the panel offers no service the delete took");

    await pickPack(ctx, pack);

    assert.equal(servedDialog(ctx), "import-modal", "precondition: the import's modal is the served one");

    ctx.evaluate("window.harnessExports.executeImport();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessExports.modalDialog.isServing()"), false, "no detached modal holds the keys");
    assert.ok((ctx.evaluate(row + ".textContent") as string).includes("MyService"), "the row follows the service the pack maps");
    assert.ok(rowsIn(ctx, "other").includes("myservice"), "the panel offers the service the pack brought");
    assert.equal(ctx.evaluate(one(".service-row[data-tag=\"myservice\"] .provider-display") + ".getAttribute('data-processed')"), "1",
      "the placed panel takes the icon pass");
  });
});

describe("a service pack's picked file", () => {

  test("a pack file that cannot be read says so with the pack import's words and the reason, and previews nothing", async () => {

    // The file's bytes are a pack a read would preview, so only a read that failed leaves the preview closed, and its sentence carries the reason it failed with.
    await using ctx = await openLandingPage();

    await pickPackFiles(ctx, "(() => { const file = new File(['{ \"name\": \"Pack\" }'], 'pack.json', { type: 'application/json' }); file.text = () => " +
      "Promise.reject(new Error('The file could not be read.')); return [file]; })()");

    assert.deepEqual(settled(ctx).toasts, [{ text: "Import failed: The file could not be read.", type: "error" }], "the import says why it read nothing");
    assert.equal(servedDialog(ctx), null, "and previews nothing");
  });

  test("a pack file that is no JSON says so, and previews nothing", async () => {

    await using ctx = await openLandingPage();

    await pickPack(ctx, "not json");

    assert.deepEqual(settled(ctx).toasts, [{ text: "Invalid JSON file.", type: "error" }], "the import says the file is no JSON");
    assert.equal(servedDialog(ctx), null, "and previews nothing");
  });

  // The JSON a file can hold that is no object, each with the words its row names it by.
  const NOT_OBJECTS = [ [ "null", "null" ], [ "an array", "[]" ], [ "a string", "\"text\"" ], [ "a number", "3" ], [ "a boolean", "false" ] ] as const;

  for(const [ kind, text ] of NOT_OBJECTS) {

    test("a pack file whose JSON is " + kind + " is refused as a file that is no JSON is, and previews nothing, with no error reported and no rejection left " +
      "unhandled", async () => {

      // This tier's window raises no unhandledrejection event, so a rejection the page leaves unhandled is heard on the process, and a macrotask passes before
      // the guard's read so any such rejection has been emitted.
      await using ctx = await openLandingPage();

      const restore = assertNoUnhandledRejections();

      recordPageFailures(ctx, { consoleErrors: false });
      await pickPack(ctx, text);
      await immediate();
      restore();

      assert.deepEqual(settled(ctx).toasts, [{ text: "Invalid JSON file.", type: "error" }], "the import says the file is no JSON");
      assert.equal(servedDialog(ctx), null, "and previews nothing");
      assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
    });
  }

  test("a pack file whose JSON is an empty object previews an unnamed pack with no profile, no domain and no channel", async () => {

    await using ctx = await openLandingPage();

    await pickPack(ctx, "{}");

    assert.deepEqual(settled(ctx).toasts, [], "no toast shows");
    assert.equal(servedDialog(ctx), "import-modal", "the preview opens");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#import-modal-body .import-summary-table tr'), (row) => " +
      "Array.from(row.querySelectorAll('td'), (cell) => cell.textContent))"), [ [ "Pack name", "Unnamed" ], [ "Profiles", "0 profiles" ],
      [ "Domains", "0 domains" ], [ "Channels", "0 channels" ] ], "naming an unnamed pack with no profile, no domain and no channel");
    assert.equal(ctx.evaluate("document.getElementById('import-include-channels') === null"), true, "and offering no choice of its channels");
  });

  test("a picker that chose no file starts nothing", async () => {

    await using ctx = await openLandingPage();

    await pickPackFiles(ctx, "[]");

    assert.deepEqual(settled(ctx).toasts, [], "no toast shows");
    assert.equal(servedDialog(ctx), null, "and nothing is previewed");
  });

  test("Import opens the served picker, a pick previews with Import taking the focus back at the close, and the same file picked again previews " +
    "again", async () => {

    /* This tier opens no file chooser, so the picker's click is counted rather than run, and the value a pick gives the picker is written beside its files, so
     * the row reads that each read clears it, which is what lets a browser hand the same file over again. A person's press of Import holds its focus, which
     * the preview's open takes into the dialog, so the focus reads on Import after the close only when the preview gave it back.
     */
    await using ctx = await openLandingPage();

    const pickAndClose = async (round: string): Promise<void> => {

      ctx.evaluate("(() => { const picker = " + PACK_PICKER + "; Object.defineProperty(picker, 'files', { configurable: true, value: [ new File(['{}'], " +
        "'pack.json', { type: 'application/json' }) ] }); Object.defineProperty(picker, 'value', { configurable: true, value: 'pack.json', writable: true }); " +
        "picker.dispatchEvent(new Event('change', { bubbles: true })); })();");
      await ctx.flushAsync();

      assert.equal(servedDialog(ctx), "import-modal", "the " + round + " pick previews the pack");
      assert.equal(ctx.evaluate(PACK_PICKER + ".value"), "", "the " + round + " read clears the picker");

      ctx.evaluate("document.querySelector('#import-modal [data-click-action=\"" + ACTIONS.closeImportModal + "\"]').click();");

      assert.equal(servedDialog(ctx), null, "the " + round + " preview closes");
      assert.equal(ctx.evaluate("document.activeElement === " + PACK_IMPORT), true, "the " + round + " preview's close gives the focus back to Import");
    };

    ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels'); window.harnessExports.switchChannelsSubtab('custom-profiles', false);");
    ctx.evaluate("window.harnessPickerClicks = 0; " + PACK_PICKER + ".click = () => { window.harnessPickerClicks++; }; " + PACK_IMPORT + ".focus(); " +
      PACK_IMPORT + ".click();");

    assert.equal(ctx.evaluate("window.harnessPickerClicks"), 1, "Import's press opens the served picker");

    await pickAndClose("first");
    await pickAndClose("second");
  });
});

describe("one save queue for every write that places the Services panel", () => {

  // The Setup Wizard's Next, and the ranked rows of its list, as script expressions.
  const WIZARD_NEXT = "document.querySelector('#setup-modal [data-wizard-role=\"next\"]')";
  const WIZARD_LIST = "Array.from(document.querySelectorAll('#setup-service-list .service-list-ranked .service-row'), (row) => row.getAttribute('data-tag'))";

  // The upgrade prompt's Save, its error line and the prompt itself, as script expressions.
  const PROMPT_SAVE = "document.querySelector('#services-prompt [data-click-action=\"" + ACTIONS.saveServicesPrompt + "\"]')";
  const PROMPT_ERROR = "document.getElementById('services-prompt-error')";
  const PROMPT = "document.getElementById('services-prompt')";

  // A profile a row writes, its route's answer placing the Services panel, and the request that deletes it.
  const QUEUE_PROFILE = { domains: { "queue.example.test": { profile: "queue-test", service: "QueueService", serviceTag: "queueservice" } }, key: "queue-test",
    profile: { description: "A profile.", extends: "standard", summary: "A profile." } };
  const QUEUE_PROFILE_DELETE: HeldRequest = { method: "DELETE", urlEnd: "/config/profiles/queue-test" };

  /**
   * Makes a move the page saves with its answer held, the held-answer harness and the settle rig installed.
   * @param ctx - The page.
   * @param tag - The row that moves up a place.
   */
  const moveOut = async (ctx: DisposableDomTestContext, tag: string): Promise<void> => {

    press(ctx, tag, "up");
    runSettle(ctx);
    await ctx.flushAsync();

    assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the list save is out");
  };

  /**
   * Opens the Setup Wizard on the list last accepted and checks one more service in it.
   * @param ctx - The page.
   * @param tag - The service the wizard's list takes on.
   * @returns The wizard's list, the one its Next saves.
   */
  const openWizardWith = (ctx: DisposableDomTestContext, tag: string): string[] => {

    ctx.evaluate("window.harnessExports.openSetupWizard(); " +
      "document.querySelector('#setup-service-list .service-row[data-tag=" + JSON.stringify(tag) + "] .service-box').click();");

    return ctx.evaluateJson(WIZARD_LIST) as string[];
  };

  /**
   * Runs a row on a page serving the upgrade prompt, with a list a reload left in session storage whose save is out as the page opens, its answer held. The list
   * saved and the prompt's state are cleared at the row's end.
   * @param body - The row, given the page and the prompt's list, which differs from the rescued one.
   */
  const withPromptBehindRescue = async (body: (ctx: DisposableDomTestContext, promptList: string[]) => Promise<void>): Promise<void> => {

    await using probe = await openLandingPage();

    const [ first, second ] = offeredTags(probe);

    configModule.CONFIG.channels.serviceOrder = [ "direct", first, second ];
    configModule.CONFIG.channels.servicesUpgrade = "prompt";

    try {

      await using ctx = await openLandingPage({ beforeScripts: (page) => {

        page.evaluate("document.getElementById('setup-modal').setAttribute('data-setup-completed', 'true'); sessionStorage.setItem('unsentServiceOrder', " +
          "JSON.stringify({ at: Date.now(), changes: ['move'], services: " + JSON.stringify([ "direct", second ]) + " }));");
        holdRequests(page, [SAVE]);
      } });

      const promptList = ctx.evaluateJson("Array.from(document.querySelectorAll('#services-prompt .service-list-ranked .service-row'), (row) => " +
        "row.getAttribute('data-tag'))") as string[];

      assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the rescued list is out");
      assert.notDeepEqual(promptList, [ "direct", second ], "precondition: the prompt's list differs from the rescued one");

      await body(ctx, promptList);
    } finally {

      configModule.CONFIG.channels.serviceOrder = [];
      configModule.CONFIG.channels.servicesUpgrade = "done";
      setServiceOrder([]);
    }
  };

  test("an anchor made while a list save is out sends nothing until that save lands, then goes, and the panel placed is the last landing's", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      await moveOut(ctx, second);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, ANCHOR), 0, "the anchor waits for the list's answer");

      markPanel(ctx);
      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, ANCHOR), 1, "the list's landing sends the anchor");
      assert.equal(panelStands(ctx), true, "and holds its panel, drawn before the anchor was saved");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "so the toggle stays as the user left it");

      await releaseHeld(ctx, ANCHOR);

      assert.equal(panelStands(ctx), false, "the anchor's landing places its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "which holds the list as moved");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "and the anchor");
    });
  });

  test("the switch pressed while an anchor's save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    await withAnchors(([first]) => [ "direct", first ], async (ctx, [first]) => {

      holdRequests(ctx, [ ANCHOR, RANKING ]);
      setAnchor(ctx, first, true);
      setSwitch(ctx, true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, RANKING), 0, "the switch waits for the anchor's answer");

      markPanel(ctx);
      await releaseHeld(ctx, ANCHOR);

      assert.equal(heldRequestCount(ctx, RANKING), 1, "the anchor's landing sends the switch");
      assert.equal(panelStands(ctx), true, "and holds its panel");
      assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "so the switch stays as the user left it");

      await releaseHeld(ctx, RANKING);

      assert.equal(panelStands(ctx), false, "the switch's landing places its panel");
      assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "which holds the switch on");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "and the anchor");
    });
  });

  test("a list settled while an anchor's save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      setAnchor(ctx, first, true);
      press(ctx, second, "up");
      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 0, "the list waits for the anchor's answer");

      markPanel(ctx);
      await releaseHeld(ctx, ANCHOR);

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the anchor's landing sends the list");
      assert.equal(panelStands(ctx), true, "and holds its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "so the rows stay as the user left them");

      await releaseHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "the list's landing places its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "which holds the list as moved");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "and the anchor saved ahead of it");
    });
  });

  test("a reset pressed while a list save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, RESET_SAVE ]);
      await moveOut(ctx, second);
      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, RESET_SAVE), 0, "the reset waits for the list's answer");

      markPanel(ctx);
      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, RESET_SAVE), 1, "the list's landing sends the reset");
      assert.equal(panelStands(ctx), true, "and holds its panel");

      await releaseHeld(ctx, RESET_SAVE);

      assert.equal(panelStands(ctx), false, "the reset's landing places its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "drawn after the list's move");
      assert.deepEqual(settled(ctx).toasts.map(({ type }) => type), [ "success", "success" ], "and each landing says what it saved");
    });
  });

  test("an Undo pressed while a list save is out waits for that landing, then puts the channels back", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second ]) => {

      try {

        await giveOwnOrder(ctx);
        holdActionDismissal(ctx);
        clickIn(ctx, RESET);
        await ctx.flushAsync();

        assert.equal(ctx.evaluate(UNDO + ".textContent"), "Undo", "precondition: the reset offers Undo");

        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, UNDO_SAVE ]);
        await moveOut(ctx, second);
        ctx.evaluate(UNDO + ".click();");
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, UNDO_SAVE), 0, "the Undo waits for the list's answer");

        await releaseHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, UNDO_SAVE), 1, "the list's landing sends it");

        await releaseHeld(ctx, UNDO_SAVE);

        assert.equal(settled(ctx).toasts.at(-1)?.text, "1 channel has its own order again.");
        assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "the card comes back");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
      }
    });
  });

  test("a check and an anchor draining together: the check's landing says what it saved with its playlist hint, and the anchor's adds nothing", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, , third ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      setBox(ctx, third, true);
      runSettle(ctx);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, ANCHOR), 0, "precondition: the anchor waits behind the list");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(settled(ctx).toasts, [{ text: CHECK_TOAST, type: "success" }], "the list's landing says what the list saved, the anchor still to go");
      assert.equal(heldRequestCount(ctx, ANCHOR), 1, "and the anchor's request goes out once the list lands");

      await releaseHeld(ctx, ANCHOR);

      assert.deepEqual(settled(ctx).toasts, [{ text: CHECK_TOAST, type: "success" }], "and the anchor's landing, which its toggle shows, adds nothing");
    });
  });

  test("with no list saved, a check made while a reset is out saves nothing, and Save My Order then waits for the reset", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    try {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, RESET_SAVE ]);
      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, RESET_SAVE), 1, "precondition: the reset is out");

      setBox(ctx, first, true);

      assert.equal(settleTimers(ctx), 0, "the check settles nothing, since no list save is out or waiting");

      clickIn(ctx, ".services-save");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 0, "Save My Order waits for the reset's answer");

      await releaseHeld(ctx, RESET_SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 1, "and goes once it lands");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), [ "direct", first ], "the first list is the one the user saved");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  /* A list save that does not go through ends the anchors and the switch waiting behind it, each anchor a change of one kind: the refusal answers with its own
   * sentence after the save's words, and a request that fails with the held stub's error after them.
   */
  for(const { outcome, release, toast } of [
    { outcome: "fails", release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, SAVE),
      toast: "Failed to save your services: The request failed." },
    { outcome: "is refused", release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, SAVE, UNKNOWN_SERVICE_MESSAGE),
      toast: "Failed to save your services: " + UNKNOWN_SERVICE_MESSAGE }
  ]) {

    test("a list save that " + outcome + " with anchors and the switch waiting sends none of them, each kind says once that it failed, and the panel last " +
      "accepted goes back", async () => {

      await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, ANCHOR, RANKING ]);
        await moveOut(ctx, second);
        setAnchor(ctx, first, true);
        setAnchor(ctx, second, true);
        setSwitch(ctx, true);
        await ctx.flushAsync();

        assert.deepEqual([ heldRequestCount(ctx, ANCHOR), heldRequestCount(ctx, RANKING) ], [ 0, 0 ], "precondition: the anchors and the switch wait behind the list");

        markPanel(ctx);
        await release(ctx);

        assert.deepEqual([ heldRequestCount(ctx, SAVE), heldRequestCount(ctx, ANCHOR), heldRequestCount(ctx, RANKING) ], [ 1, 0, 0 ], "nothing waiting goes");
        assert.deepEqual(settled(ctx).toasts, [ { text: toast, type: "error" }, { text: "Failed to save the service anchor: An earlier save failed.", type: "error" },
          { text: "Failed to save automatic ranking: An earlier save failed.", type: "error" } ], "the save says why, then each kind it discarded says it failed, once");
        assert.equal(panelStands(ctx), false, "the panel last accepted goes back");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "with the list it holds");
        assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ false, false ], "each anchor as the server holds it, none having gone");
        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "and the switch off, as the server holds it");
      });
    });
  }

  test("a list save out past its time limit fails in the list's words, and the anchor waiting behind it never goes", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      // The list's request never answers, and ends only when its signal does, as a hung request does.
      ctx.evaluate("(() => { const pass = window.fetch; window.fetch = (url, options) => (url === '/config/service-order') ? new Promise((resolve, reject) => { " +
        "options.signal?.addEventListener('abort', () => { reject(options.signal.reason); }); }) : pass(url, options); })();");
      installSettleRig(ctx);
      holdRequests(ctx, [ANCHOR]);
      press(ctx, second, "up");
      runSettle(ctx);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, ANCHOR), 0, "precondition: the anchor waits behind the list");
      assert.deepEqual(ctx.runTimeLimits(), [10000], "the list's request went with its ten-second limit");

      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, [ { text: "Failed to save your services: signal timed out", type: "error" },
        { text: "Failed to save the service anchor: An earlier save failed.", type: "error" } ], "the limit fails it as a failed request, which ends the anchor too");
      assert.equal(heldRequestCount(ctx, ANCHOR), 0, "so the anchor never goes");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [false], "and the panel put back reads it as the server holds it");
    });
  });

  test("a landing that throws while it applies its answer is reported as that throw, with no failed save shown, and the queue goes on", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      await moveOut(ctx, second);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();
      ctx.evaluate("(() => { const query = document.querySelectorAll; window.harnessErrors = []; console.error = (message) => { " +
        "window.harnessErrors.push(String(message)); }; document.querySelectorAll = function(selector) { if(selector !== '.provider-display:not([data-processed])') " +
        "return query.call(this, selector); document.querySelectorAll = query; throw new Error('The icon pass failed.'); }; })();");
      await releaseHeld(ctx, SAVE);

      assert.deepEqual(settled(ctx).toasts.filter(({ type }) => type === "error"), [], "no failed save shows");
      assert.deepEqual(ctx.evaluateJson("window.harnessErrors"), ["The outcome of a save failed to apply."], "the throw is reported as itself");
      assert.equal(heldRequestCount(ctx, ANCHOR), 1, "and the anchor goes");

      await releaseHeld(ctx, ANCHOR);

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "whose landing places a panel holding the list as moved");
      assert.deepEqual(anchoredOnPage(ctx, [first]), [true], "and the anchor");
    });
  });

  test("a reset's Undo takes the focus only while the focus stands on Reset or on nothing, so a reset landing late leaves the user's control focused", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      const lastUndo = "Array.from(document.querySelectorAll('#toast-container .toast-action')).at(-1)";
      const pressReset = (): void => {

        ctx.evaluate("(() => { const reset = " + one(RESET) + "; reset.focus(); reset.click(); })();");
      };

      try {

        await giveOwnOrder(ctx);
        holdActionDismissal(ctx);
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, RESET_SAVE ]);
        await moveOut(ctx, second);
        pressReset();
        ctx.evaluate(control(first, "grip") + ".focus();");
        await releaseHeld(ctx, SAVE);
        await releaseHeld(ctx, RESET_SAVE);

        assert.equal(ctx.evaluate(lastUndo + ".textContent"), "Undo", "precondition: the reset offers Undo");
        assert.equal(focused(ctx, first, "grip"), true, "a reset landing after the user moved on leaves the focus where the user put it");

        ctx.evaluate(lastUndo + ".click();");
        await ctx.flushAsync();
        pressReset();
        await releaseHeld(ctx, RESET_SAVE);

        assert.equal(ctx.evaluate("document.activeElement === " + lastUndo), true, "a reset landing with the focus still on Reset moves it to Undo");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
      }
    });
  });

  test("a profile delete made while a list save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      await postJson(ctx, "/config/profiles", QUEUE_PROFILE);
      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, QUEUE_PROFILE_DELETE ]);
      await moveOut(ctx, second);
      ctx.evaluate("window.harnessExports.deleteUserProfile('queue-test');");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, QUEUE_PROFILE_DELETE), 0, "the delete waits for the list's answer");

      markPanel(ctx);
      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, QUEUE_PROFILE_DELETE), 1, "the list's landing sends it");
      assert.equal(panelStands(ctx), true, "and holds its panel");

      await releaseHeld(ctx, QUEUE_PROFILE_DELETE);

      assert.equal(panelStands(ctx), false, "the delete's landing places the Services panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "drawn after the list's move");
      assert.equal(settled(ctx).toasts.at(-1)?.type, "success", "and says the profile went");
      assert.equal(ctx.evaluate("Array.from(document.querySelectorAll('#toast-container .toast-action')).at(-1)?.textContent"), "Undo", "offering Undo");
    });
  });

  test("a deleted profile comes back by its Undo through the save queue and the profile restore route, with its panel and the restored words", async () => {

    // The routes answer for real, so the delete's record is the server's own, and the Undo puts the profile and its domain mapping back.
    await using ctx = await openLandingPage();

    const listed = (): boolean => ctx.evaluate("document.querySelector('[data-profile-key=\"queue-test\"]') !== null") as boolean;

    await postJson(ctx, "/config/profiles", QUEUE_PROFILE);
    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.deleteUserProfile('queue-test');");
    await ctx.flushAsync();

    assert.equal(listed(), false, "precondition: the delete's panel holds no row for the profile");

    ctx.evaluate(UNDO + ".click();");
    await ctx.flushAsync();

    assert.equal(listed(), true, "the Undo places the panel holding the profile again");
    assert.deepEqual(settled(ctx).toasts.at(-1), { text: "Profile \"queue-test\" restored.", type: "info" }, "and says so");

    await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
  });

  test("the setup wizard's list save made while a tab list save is out waits for that landing, then goes, and the server ends on the wizard's list", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second, third ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      await moveOut(ctx, second);

      const wizardList = openWizardWith(ctx, third);

      ctx.evaluate(WIZARD_NEXT + ".click();");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the wizard's save waits for the tab's answer");

      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 2, "the tab's landing sends it");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), wizardList, "the server ends on the wizard's list");
      assert.equal(ctx.evaluate("document.getElementById('setup-service-list').hidden"), true, "and the wizard goes on to its login step");
    });
  });

  test("a tab list still settling at the setup wizard's Next goes out first, so the wizard's list is the one the server ends on", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second, third ]) => {

      spyOnSaves(ctx);
      press(ctx, second, "up");

      const wizardList = openWizardWith(ctx, third);

      ctx.evaluate(WIZARD_NEXT + ".click();");
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [ [ "direct", second, first ], wizardList ], "the settling list goes first, then the wizard's");
      assert.equal(settleTimers(ctx), 0, "with its timer cleared");
    });
  });

  test("the upgrade prompt's save made while the rescued list's save is out waits for that landing, then goes, and the server ends on the prompt's list", async () => {

    await withPromptBehindRescue(async (ctx, promptList) => {

      ctx.evaluate(PROMPT_SAVE + ".click();");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the prompt's save waits for the rescued list's answer");

      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 2, "the rescued list's landing sends it");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), promptList, "the server ends on the prompt's list");
      assert.equal(ctx.evaluate(PROMPT + ".open"), false, "and the prompt closes");
    });
  });

  test("the page going with a list and an anchor waiting posts each once, in the queue's order, on requests that outlive it", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      installFetchSpy(ctx);
      holdRequests(ctx, [ANCHOR]);
      setAnchor(ctx, first, true);
      press(ctx, second, "up");
      runSettle(ctx);
      setAnchor(ctx, second, true);
      await ctx.flushAsync();
      hidePage(ctx);
      hidePage(ctx);

      assert.deepEqual(keptAlive(ctx), [ { body: { services: [ "direct", second, first ] }, url: "/config/service-order" },
        { body: { anchored: true, service: second }, url: "/config/service-anchors" } ], "each waiting save goes once, and the page going again sends none of them");
    });
  });

  test("an anchor's failure with another service's anchor and a settling list behind it sends neither, says the anchor's failure once and the list's once, and " +
    "puts the rows back", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, ANCHOR ]);
      setAnchor(ctx, first, true);
      setAnchor(ctx, second, true);
      press(ctx, second, "up");
      await ctx.flushAsync();

      assert.deepEqual([ heldRequestCount(ctx, ANCHOR), settleTimers(ctx) ], [ 1, 1 ], "precondition: an anchor is out, another waits, and a list settles");

      await failHeld(ctx, ANCHOR);

      assert.equal(settleTimers(ctx), 0, "the settling list goes with its timer");

      runSettle(ctx);
      await ctx.flushAsync();

      assert.deepEqual([ heldRequestCount(ctx, ANCHOR), heldRequestCount(ctx, SAVE) ], [ 1, 0 ], "and nothing behind the failure goes");
      assert.deepEqual(settled(ctx).toasts, [ { text: "Failed to save the service anchor: The request failed.", type: "error" },
        { text: "Failed to save your services: An earlier save failed.", type: "error" } ], "the anchors say their failure once, and the list says its own");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the rows go back to the list the server holds");
      assert.deepEqual(anchoredOnPage(ctx, [ first, second ]), [ true, false ], "and each anchor as the server holds it, the failed request's taken");
    });
  });

  test("a switch's failed request met during a held row keeps the panel it reads for the hold's end, which places the switch as the server holds it", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [first]) => {

      installHoldRig(ctx);
      holdRequests(ctx, [RANKING]);
      setSwitch(ctx, true);
      await ctx.flushAsync();
      pickUp(ctx, first, rowTop(1));
      markPanel(ctx);
      await failHeld(ctx, RANKING);

      assert.equal(heldRow(ctx), first, "the row stays held");
      assert.equal(panelStands(ctx), true, "the rows stand");
      assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save automatic ranking: The request failed.", type: "error" }], "the failure says why at once");

      pointerEvent(ctx, "pointerup", rowTop(1));

      assert.equal(panelStands(ctx), false, "the hold's end places the panel");
      assert.equal(ctx.evaluate(SWITCH + ".checked"), true, "whose switch reads on, as the server holds it");
    });
  });

  test("the setup wizard's save discarded behind a failed save shows the wizard's reason on its step, and its Next saves again", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second, third ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      await moveOut(ctx, second);

      const wizardList = openWizardWith(ctx, third);

      ctx.evaluate(WIZARD_NEXT + ".click();");
      await ctx.flushAsync();
      await failHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the wizard's save never goes");
      assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), ["Failed to save your services: The request failed."], "the tab's save says why");
      assert.equal(ctx.evaluate("document.getElementById('setup-error').textContent"), "Failed to save your services: An earlier save failed.",
        "the step shows the wizard's reason");
      assert.equal(ctx.evaluate("document.getElementById('setup-service-list').hidden"), false, "and the wizard stays on it");

      ctx.evaluate(WIZARD_NEXT + ".click();");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 2, "a second Next saves again");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), wizardList, "and the server ends on the wizard's list");
      assert.equal(ctx.evaluate("document.getElementById('setup-service-list').hidden"), true, "with the wizard on its login step");
    });
  });

  test("the upgrade prompt's save discarded behind a failed save shows its reason in the prompt, and Save saves again", async () => {

    await withPromptBehindRescue(async (ctx, promptList) => {

      ctx.evaluate(PROMPT_SAVE + ".click();");
      await ctx.flushAsync();
      await failHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 1, "the prompt's save never goes");
      assert.equal(ctx.evaluate(PROMPT_ERROR + ".textContent"), "Failed to save your services: An earlier save failed.", "the prompt says why");
      assert.equal(ctx.evaluate(PROMPT + ".open"), true, "and stays open");

      ctx.evaluate(PROMPT_SAVE + ".click();");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 2, "a second Save saves again");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), promptList, "the server ends on the prompt's list");
      assert.equal(ctx.evaluate(PROMPT + ".open"), false, "and the prompt closes");
    });
  });

  test("a prompt save waiting when a kept page's unload sends it shows nothing, and the restored prompt answers again", async () => {

    await withPromptBehindRescue(async (ctx, promptList) => {

      ctx.evaluate(PROMPT_SAVE + ".click();");
      await ctx.flushAsync();
      dispatchPageTransition(ctx, "pagehide", true);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 2, "the page going sends the prompt's save");
      assert.equal(ctx.evaluate(PROMPT_ERROR + ".hidden"), true, "the prompt shows nothing");

      ctx.evaluate(PROMPT_SAVE + ".click();");
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);

      assert.equal(heldRequestCount(ctx, SAVE), 3, "a Save on the restored page goes once the rescued list lands");

      await releaseHeld(ctx, SAVE);

      assert.deepEqual(getServiceOrder(), promptList, "the server ends on the prompt's list");
      assert.equal(ctx.evaluate(PROMPT + ".open"), false, "and the prompt closes");
    });
  });

  test("a reset discarded behind a failed save never goes, and says so in its own words", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second ]) => {

      try {

        await giveOwnOrder(ctx);
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, RESET_SAVE ]);
        await moveOut(ctx, second);
        clickIn(ctx, RESET);
        await ctx.flushAsync();
        await failHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, RESET_SAVE), 0, "the reset never goes");
        assert.deepEqual(settled(ctx).toasts, [ { text: "Failed to save your services: The request failed.", type: "error" },
          { text: "Failed to reset the channel orders: An earlier save failed.", type: "error" } ], "the list says why, and the reset says it failed");
        assert.equal(ctx.evaluate(UNDO + " !== null"), false, "offering no Undo");
        assert.equal(ctx.evaluate("document.getElementById('own-order-card').hidden"), false, "the put-back's card shows the own order the reset never cleared");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
      }
    });
  });

  test("with no list saved, a first list's landing held for a reset that is refused is placed by the refusal's put-back", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, RESET_SAVE ]);
      setBox(ctx, first, true);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();
      clickIn(ctx, RESET);
      await ctx.flushAsync();
      await releaseHeld(ctx, SAVE);

      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "precondition: the first list's landing is held for the reset");

      await releaseHeld(ctx, RESET_SAVE, "The reset was refused.");

      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), false, "the refusal places the saved list's panel, which offers no Save My Order");
      assert.equal(ctx.evaluate(SWITCH + ".disabled"), false, "and enables the switch");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first ], "its rows the list the server holds");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved, a refused reset leaves the arrangement the rows hold, which no save has carried yet", async () => {

    await using ctx = await openLandingPage();

    const [first] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      setBox(ctx, first, true);

      assert.equal(rowsIn(ctx, "ranked").includes(first), true, "precondition: the check stands in the rows");

      holdRequests(ctx, [RESET_SAVE]);
      clickIn(ctx, RESET);
      await ctx.flushAsync();
      await releaseHeld(ctx, RESET_SAVE, "The reset was refused.");

      assert.deepEqual(settled(ctx).toasts.map(({ type }) => type), ["error"], "the refusal says why");
      assert.equal(rowsIn(ctx, "ranked").includes(first), true, "and the rows keep the arrangement");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
    }
  });

  /* With no list saved, a first Save My Order that does not go through leaves the rows as the user arranged them, because the panel last accepted is the one served
   * with no list. The refusal answers UNKNOWN_SERVICE_MESSAGE, and a request that fails answers the held stub's error.
   */
  for(const { outcome, release, toast } of [
    { outcome: "fails", release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, SAVE),
      toast: "Failed to save your services: The request failed." },
    { outcome: "is refused", release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, SAVE, UNKNOWN_SERVICE_MESSAGE),
      toast: "Failed to save your services: " + UNKNOWN_SERVICE_MESSAGE }
  ]) {

    test("with no list saved, a first Save My Order that " + outcome + " says why once and leaves the ticks and the order in the rows with Save My Order offered, " +
      "and a second press saves that list", async () => {

      await using ctx = await openLandingPage();

      const [ first, second ] = offeredTags(ctx);

      try {

        setBox(ctx, first, true);
        setBox(ctx, second, true);
        press(ctx, second, "up");
        holdRequests(ctx, [SAVE]);
        clickIn(ctx, ".services-save");
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the first save is out");

        await release(ctx);

        assert.deepEqual(settled(ctx).toasts, [{ text: toast, type: "error" }], "the save says why, once");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "the rows keep the ticks and the order");
        assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order still offered");
        assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [], "and the record still reads not chosen");

        installFetchSpy(ctx);
        answerListSaves(ctx);
        clickIn(ctx, ".services-save");
        await ctx.flushAsync();

        assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "a second press saves the list the rows hold");
      } finally {

        await postJson(ctx, "/config/service-order", { services: [] });
      }
    });
  }

  test("with no list saved, a change made while the first Save My Order is out stays in the rows and the notice after the save fails, and the second press saves it",
    async () => {

      await using ctx = await openLandingPage();

      const [ first, second ] = offeredTags(ctx);
      const notice = (): string => ctx.evaluate(one(".service-leave-text") + ".textContent") as string;

      // The notice counts from sets the row plants, as the notice's own rows do, so its words tell a recount for the rows from one taken before the change.
      const sets = [ { count: 2, tags: [first] }, { count: 1, tags: [second] }, { count: 1, tags: [ "direct", first ] } ];

      try {

        ctx.evaluate(one(".service-leave-notice") + ".setAttribute('data-channel-tag-sets', " + JSON.stringify(JSON.stringify(sets)) + ");");
        installSettleRig(ctx);
        holdRequests(ctx, [SAVE]);
        setBox(ctx, first, true);
        clickIn(ctx, ".services-save");
        await ctx.flushAsync();
        setBox(ctx, second, true);

        assert.equal(settleTimers(ctx), 1, "precondition: the change settles behind the first save");

        await failHeld(ctx, SAVE);

        assert.deepEqual(settled(ctx).toasts, [{ text: "Failed to save your services: The request failed.", type: "error" }], "the save says why, once");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the change made while the save was out stays in the rows");
        assert.equal(notice(), "Every channel stays in your playlist and lineup with this list.", "and the notice counts what those rows leave out");

        installFetchSpy(ctx);
        answerListSaves(ctx);
        clickIn(ctx, ".services-save");
        await ctx.flushAsync();

        assert.deepEqual(savedLists(ctx), [[ "direct", first, second ]], "the second press saves the list holding that change");
      } finally {

        await postJson(ctx, "/config/service-order", { services: [] });
      }
    });

  test("with no list saved, a change settled into a list waiting behind the first Save My Order stays in the rows after that save fails", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      setBox(ctx, first, true);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();
      setBox(ctx, second, true);
      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the settled list waits behind the first save");

      await failHeld(ctx, SAVE);

      assert.equal(settled(ctx).toasts.length, 1, "the failure says why once");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the rows keep the change");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");
    } finally {

      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved, a refused reset with the first Save My Order waiting behind it leaves the arrangement in the rows, and that save never goes", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, RESET_SAVE ]);
      clickIn(ctx, RESET);
      await ctx.flushAsync();
      setBox(ctx, first, true);
      setBox(ctx, second, true);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 0, "precondition: the first save waits behind the reset");

      await releaseHeld(ctx, RESET_SAVE, "The reset was refused.");

      assert.equal(heldRequestCount(ctx, SAVE), 0, "the first save never goes");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "the rows keep the arrangement");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved, a reset that lands places its panel around the ticks and the order the rows hold, and Save My Order saves them", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      setBox(ctx, first, true);
      setBox(ctx, second, true);
      press(ctx, second, "up");
      markPanel(ctx);
      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.equal(panelStands(ctx), false, "the reset's landing places its panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "around the ticks and the order the rows held");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");

      installFetchSpy(ctx);
      answerListSaves(ctx);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "and Save My Order saves that list");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("a placed panel carrying a list another page saved becomes the record, so the next change saves", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      await postJson(ctx, "/config/service-order", { services: [ "direct", first ] });

      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [], "precondition: the page has not heard of the list");

      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first ], "precondition: the reset's panel shows the list the server holds");
      assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), [ "direct", first ], "the record follows the placed panel");

      installSettleRig(ctx);
      installFetchSpy(ctx);
      answerListSaves(ctx);
      setBox(ctx, second, true);
      runSettle(ctx);
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ "direct", first, second ]], "and a change made on it saves");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved and no change made, a reset that lands shows the arrangement its panel carries, a login recorded since among it", async () => {

    await using ctx = await openLandingPage();

    const signedIn = rowsIn(ctx, "other").find((tag) => getProviderBySlug(tag));

    assert.ok(signedIn !== undefined, "precondition: the catalog offers a provider service the page has not ranked");

    try {

      await giveOwnOrder(ctx);
      markSignInVerified({ id: getProviderBySlug(signedIn)!.signIn.id, kind: "signIn" });
      clickIn(ctx, RESET);
      await ctx.flushAsync();

      assert.deepEqual(rowsIn(ctx, "ranked"), offeredServiceOrder(), "the rows take the panel's arrangement");
      assert.equal(rowsIn(ctx, "ranked").includes(signedIn), true, "which ranks the service whose login was recorded");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
    }
  });

  test("with no list saved, a profile save that lands shows the profile's new service and keeps the ticks the rows hold", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await postJson(ctx, "/config/profiles", QUEUE_PROFILE);
      ctx.evaluate("window.harnessExports.editUserProfile('queue-test');");
      await ctx.flushAsync();
      setBox(ctx, first, true);
      setBox(ctx, second, true);

      assert.equal(rowsIn(ctx, "other").includes("queueservice"), false, "precondition: the page's rows predate the profile's service");

      ctx.evaluate("window.harnessExports.saveProfile(false);");
      await ctx.flushAsync();

      assert.equal(rowsIn(ctx, "other").includes("queueservice"), true, "the profile save's panel lands, with its new service offered");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "around the ticks the rows held");
    } finally {

      await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved, a first Save My Order that fails after a reset landed ahead of it places the reset's panel and keeps the ticks and the order", async () => {

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await giveOwnOrder(ctx);
      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, RESET_SAVE ]);
      clickIn(ctx, RESET);
      await ctx.flushAsync();
      setBox(ctx, first, true);
      setBox(ctx, second, true);
      press(ctx, second, "up");
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();
      markPanel(ctx);
      await releaseHeld(ctx, RESET_SAVE);

      assert.equal(panelStands(ctx), true, "precondition: the reset's panel is held for the first save");

      await failHeld(ctx, SAVE);

      assert.equal(panelStands(ctx), false, "the failure places the reset's panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "under the ticks and the order the rows held");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");

      installFetchSpy(ctx);
      answerListSaves(ctx);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();

      assert.deepEqual(savedLists(ctx), [[ "direct", second, first ]], "and a second press saves that list");
    } finally {

      await postJson(ctx, "/config/channels/reset-sources", {});
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("with no list saved, a first Save My Order that fails while a row is held leaves a reset's waiting panel for the hold's end, which places it and keeps the ticks",
    async () => {

      await using ctx = await openLandingPage();

      const [ first, second ] = offeredTags(ctx);

      try {

        await giveOwnOrder(ctx);
        installSettleRig(ctx);
        installHoldRig(ctx);
        holdRequests(ctx, [ SAVE, RESET_SAVE ]);
        clickIn(ctx, RESET);
        await ctx.flushAsync();
        setBox(ctx, first, true);
        setBox(ctx, second, true);
        clickIn(ctx, ".services-save");
        await ctx.flushAsync();
        markPanel(ctx);
        await releaseHeld(ctx, RESET_SAVE);
        pickUp(ctx, first, rowTop(1));
        await failHeld(ctx, SAVE);

        assert.equal(panelStands(ctx), true, "precondition: the held row keeps the reset's panel waiting past the failure");

        pointerEvent(ctx, "pointerup", rowTop(1));
        await ctx.flushAsync();

        assert.equal(panelStands(ctx), false, "the hold's end places the reset's panel");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "under the ticks the rows held");
        assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
        await postJson(ctx, "/config/service-order", { services: [] });
      }
    });

  test("with no list saved, a first Save My Order that fails after a profile save landed ahead of it shows the profile's new service and keeps the ticks", async () => {

    const profileSave: HeldRequest = { method: "POST", urlEnd: "/config/profiles" };

    await using ctx = await openLandingPage();

    const [ first, second ] = offeredTags(ctx);

    try {

      await postJson(ctx, "/config/profiles", QUEUE_PROFILE);
      ctx.evaluate("window.harnessExports.editUserProfile('queue-test');");
      await ctx.flushAsync();

      assert.equal(rowsIn(ctx, "other").includes("queueservice"), false, "precondition: the page's rows predate the profile's service");

      installSettleRig(ctx);
      holdRequests(ctx, [ SAVE, profileSave ]);
      ctx.evaluate("window.harnessExports.saveProfile(false);");
      await ctx.flushAsync();
      setBox(ctx, first, true);
      setBox(ctx, second, true);
      clickIn(ctx, ".services-save");
      await ctx.flushAsync();
      await releaseHeld(ctx, profileSave);

      assert.equal(rowsIn(ctx, "other").includes("queueservice"), false, "precondition: the profile save's panel is held for the first save");

      await failHeld(ctx, SAVE);

      assert.equal(rowsIn(ctx, "other").includes("queueservice"), true, "the failure places the profile save's panel, with its new service offered");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", first, second ], "under the ticks the rows held");
      assert.equal(ctx.evaluate(one(".services-save") + " !== null"), true, "with Save My Order offered");
    } finally {

      await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
      await postJson(ctx, "/config/service-order", { services: [] });
    }
  });

  test("a reset and the setup wizard's save discarded behind one failed save each say so, the reset in a toast and the wizard on its step", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second, third ]) => {

      try {

        await giveOwnOrder(ctx);
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, RESET_SAVE ]);
        await moveOut(ctx, second);
        clickIn(ctx, RESET);
        await ctx.flushAsync();
        openWizardWith(ctx, third);
        ctx.evaluate(WIZARD_NEXT + ".click();");
        await ctx.flushAsync();
        await failHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, RESET_SAVE), 0, "the reset never goes");
        assert.equal(heldRequestCount(ctx, SAVE), 1, "nor does the wizard's save");
        assert.deepEqual(settled(ctx).toasts.map(({ text }) => text), [ "Failed to save your services: The request failed.",
          "Failed to reset the channel orders: An earlier save failed." ], "the list says why, and the reset says it failed");
        assert.equal(ctx.evaluate("document.getElementById('setup-error').textContent"), "Failed to save your services: An earlier save failed.",
          "and the step shows the wizard's reason");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
      }
    });
  });

  test("with a list saved, a list's landing held for a reset that is refused is placed by the refusal's put-back", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      try {

        await giveOwnOrder(ctx);
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, RESET_SAVE ]);
        await moveOut(ctx, second);
        clickIn(ctx, RESET);
        await ctx.flushAsync();
        markPanel(ctx);
        await releaseHeld(ctx, SAVE);

        assert.equal(panelStands(ctx), true, "precondition: the list's landing is held for the reset");

        await releaseHeld(ctx, RESET_SAVE, "The reset was refused.");

        assert.equal(panelStands(ctx), false, "the refusal places the list's panel");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "which holds the list as moved");
      } finally {

        await postJson(ctx, "/config/channels/reset-sources", {});
      }
    });
  });

  test("a last landing that throws before it places its panel leaves the queue's drain to place the panel an earlier landing held", async () => {

    await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);

      // The anchor's answer throws as its landing reads the panel it carries, so that landing places nothing.
      ctx.evaluate("(() => { const pass = window.fetch; window.fetch = (url, options) => (url === '/config/service-anchors') ? pass(url, options).then(() => " +
        "({ json: () => Promise.resolve({ get panelHtml() { throw new Error('The answer is unreadable.'); }, success: true }), ok: true })) : " +
        "pass(url, options); window.harnessErrors = []; console.error = (message) => { window.harnessErrors.push(String(message)); }; })();");
      await moveOut(ctx, second);
      setAnchor(ctx, first, true);
      await ctx.flushAsync();
      markPanel(ctx);
      await releaseHeld(ctx, SAVE);

      assert.equal((ctx.evaluateJson("window.harnessErrors") as string[]).length, 1, "precondition: the anchor's landing threw");
      assert.equal(panelStands(ctx), false, "the drain places the list's panel");
      assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "which holds the list as moved");
    });
  });

  test("the switch turned on and back off while it waits behind a list save sends its newest choice, whose failure leaves the box as the server holds it",
    async () => {

      await withAnchors(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second ]) => {

        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, RANKING ]);
        await moveOut(ctx, second);
        setSwitch(ctx, true);
        setSwitch(ctx, false);
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, RANKING), 0, "precondition: the switch waits behind the list");

        await releaseHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, RANKING), 1, "the list's landing sends the switch");
        assert.equal(configModule.CONFIG.channels.automaticRanking, false, "with its newest choice, off");

        await failHeld(ctx, RANKING);

        assert.equal(ctx.evaluate(SWITCH + ".checked"), false, "the failure leaves the box off, as the server holds it");
        assert.deepEqual(settled(ctx).toasts.at(-1), { text: "Failed to save automatic ranking: The request failed.", type: "error" });
      });
    });

  for(const { outcome, reason, release } of [
    { outcome: "fails", reason: "Failed to save your services: The request failed.",
      release: async (ctx: DisposableDomTestContext): Promise<void> => failHeld(ctx, SAVE) },
    { outcome: "is refused", reason: UNKNOWN_SERVICE_MESSAGE,
      release: async (ctx: DisposableDomTestContext): Promise<void> => releaseHeld(ctx, SAVE, UNKNOWN_SERVICE_MESSAGE) }
  ]) {

    test("the setup wizard's save that " + outcome + " through the queue shows its reason on the step, and the wizard stays on it", async () => {

      await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , , third ]) => {

        holdRequests(ctx, [SAVE]);
        openWizardWith(ctx, third);
        ctx.evaluate(WIZARD_NEXT + ".click();");
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the wizard's save is out");

        await release(ctx);

        assert.equal(ctx.evaluate("document.getElementById('setup-error').textContent"), reason, "the step shows the reason");
        assert.equal(ctx.evaluate("document.getElementById('setup-service-list').hidden"), false, "and the wizard stays on it");
      });
    });
  }

  test("a profile save made while a list save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    const profileSave: HeldRequest = { method: "POST", urlEnd: "/config/profiles" };

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      try {

        await postJson(ctx, "/config/profiles", QUEUE_PROFILE);
        ctx.evaluate("window.harnessExports.editUserProfile('queue-test');");
        await ctx.flushAsync();
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, profileSave ]);
        await moveOut(ctx, second);
        ctx.evaluate("window.harnessExports.saveProfile(false);");
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, profileSave), 0, "the profile save waits for the list's answer");

        markPanel(ctx);
        await releaseHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, profileSave), 1, "the list's landing sends it");
        assert.equal(panelStands(ctx), true, "and holds its panel");

        await releaseHeld(ctx, profileSave);

        assert.equal(panelStands(ctx), false, "the profile save's landing places the Services panel");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "drawn after the list's move");
      } finally {

        await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
      }
    });
  });

  test("a pack import made while a list save is out waits for that landing, then goes, and its own landing places the panel", async () => {

    const importSave: HeldRequest = { method: "POST", urlEnd: "/config/profiles/import" };

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ first, second ]) => {

      try {

        await postJson(ctx, "/config/profiles", QUEUE_PROFILE);

        const pack = await (await fetch(ctx.urlFor("/config/profiles/export?profile=queue-test"))).text();

        await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
        installSettleRig(ctx);
        holdRequests(ctx, [ SAVE, importSave ]);
        await moveOut(ctx, second);
        await pickPack(ctx, pack);
        ctx.evaluate("window.harnessExports.executeImport();");
        await ctx.flushAsync();

        assert.equal(heldRequestCount(ctx, importSave), 0, "the import waits for the list's answer");

        markPanel(ctx);
        await releaseHeld(ctx, SAVE);

        assert.equal(heldRequestCount(ctx, importSave), 1, "the list's landing sends it");
        assert.equal(panelStands(ctx), true, "and holds its panel");

        await releaseHeld(ctx, importSave);

        assert.equal(panelStands(ctx), false, "the import's landing places the Services panel");
        assert.deepEqual(rowsIn(ctx, "ranked"), [ "direct", second, first ], "drawn after the list's move");
        assert.equal(settled(ctx).toasts.at(-1)?.type, "success", "and says what it imported");
      } finally {

        await fetch(ctx.urlFor("/config/profiles/queue-test"), { method: "DELETE" });
      }
    });
  });

  test("the page going with a list save out leaves that save's changes beside the settling list's for the page a reload brings", async () => {

    await withSavedList(([ first, second ]) => [ "direct", first, second ], async (ctx, [ , second, third ]) => {

      installSettleRig(ctx);
      holdRequests(ctx, [SAVE]);
      setBox(ctx, third, true);
      runSettle(ctx);
      await ctx.flushAsync();

      assert.equal(heldRequestCount(ctx, SAVE), 1, "precondition: the check's save is out");

      press(ctx, second, "up");
      hidePage(ctx);

      const left = JSON.parse(ctx.evaluate("sessionStorage.getItem('unsentServiceOrder')") as string) as { changes: string[] };

      assert.deepEqual(left.changes.toSorted(), [ "check", "move" ], "the list left carries the check out with the move settling");

      // The save out and the request the page going sent are held, so each lands before the page is closed under it.
      await releaseHeld(ctx, SAVE);
    });
  });
});
