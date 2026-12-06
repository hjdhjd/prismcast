/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * reorder.browser.ts: The one reorder control in the installed Google Chrome, on every surface that ranks rows: the Setup Wizard's list, the channel editor's
 * Sources tab, the upgrade prompt and the Services tab. The rows hold what the control reads off the page's own stylesheet, which no synthetic DOM computes: the
 * ancestor a held row scrolls near its edges, which is a dialog's content and never the page behind it, and the lift a moved row glides in. Each row holds a grip
 * with Chrome's own pointer and reads the page as it stands.
 *
 * The page is served over the page-test catalog (test/helpers/catalog.helpers.ts), and every PrismCast value import is dynamic, after the swap.
 */

import type * as ModalModule from "../../src/webui/kit/dialogs/modal.ts";
import { describe, test } from "node:test";
import type { BrowserRow } from "./browser.helpers.ts";
import type { HTTPRequest } from "puppeteer-core";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { openChannelEditor, openRow, pageModule, resolveInPage, settleFrames, useChrome } = await import("./browser.helpers.ts");
const { ACTIONS } = await import("../../src/routes/kit/clientActions.shared.ts");
// The configuration module is held whole, because each row's boot assigns its configuration anew and a name taken from it at import would keep the first.
const configModule = await import("../../src/config/settings/configuration.ts");
const { ROW_LIFT_SHADOW, ROW_SLIDE_EASING, ROW_SLIDE_MS } = await import("../../src/routes/styles/components/rankedRows.shared.ts");
const { setServiceOrder } = await import("../../src/config/services/services.ts");

const chrome = useChrome();

// A window short enough that a dialog's content overflows its box, so a held row has something to scroll.
const SHORT_WINDOW = { height: 480, width: 1280 };

// How far above a scroller's lower edge a held pointer stands, inside the band where the control scrolls.
const EDGE_INSET = 8;

/**
 * Brings a grip to the middle of whatever scrolls it, so a press lands on the grip rather than on a dialog's foot or a bar standing over it, and reads where its
 * center then stands in the window.
 * @param row - The row.
 * @param grip - The grip's selector.
 * @returns The grip's center.
 */
async function reachGrip(row: BrowserRow, grip: string): Promise<{ x: number; y: number }> {

  const reach = await row.page.$eval(grip, (element) => {

    element.scrollIntoView({ block: "center" });

    const box = element.getBoundingClientRect();
    const x = box.left + (box.width / 2);
    const y = box.top + (box.height / 2);

    return { hit: element.contains(document.elementFromPoint(x, y)), x, y };
  });

  assert.ok(reach.hit, "precondition: a press at the middle of " + grip + " lands on it");

  return { x: reach.x, y: reach.y };
}

/**
 * Presses a grip with Chrome's own pointer and keeps the button down, which holds the grip's row.
 * @param row - The row.
 * @param at - Where the grip's center stands, as reachGrip reads it.
 * @returns Where the pointer pressed.
 */
async function pressAt(row: BrowserRow, at: { x: number; y: number }): Promise<{ x: number; y: number }> {

  await row.page.mouse.move(at.x, at.y);
  await row.page.mouse.down();

  return at;
}

/**
 * Brings a grip within reach and presses it, which holds its row.
 * @param row - The row.
 * @param grip - The grip's selector.
 * @returns Where the pointer pressed.
 */
async function pressGrip(row: BrowserRow, grip: string): Promise<{ x: number; y: number }> {

  return pressAt(row, await reachGrip(row, grip));
}

/**
 * Carries a held row's pointer to a height in the window, in steps, as a hand moves it, and lets the browser draw the frames the hold runs on.
 * @param row - The row.
 * @param from - Where the pointer stands.
 * @param y - The height it is carried to.
 */
async function carryTo(row: BrowserRow, from: { x: number; y: number }, y: number): Promise<void> {

  await row.page.mouse.move(from.x, y, { steps: 8 });
  await settleFrames(row);
}

/**
 * Reads the height a held row's pointer lands it at a place in its list: just inside the top of the row standing at that place among the other rows, or just past
 * the last of them for the end.
 * @param row - The row.
 * @param others - The selectors of the rows the held row moves among, the held row left out, in their order.
 * @param place - The place, counted from zero.
 * @returns The height in the window.
 */
async function landingHeight(row: BrowserRow, others: readonly string[], place: number): Promise<number> {

  const target = others[place];

  if(target !== undefined) {

    return row.page.$eval(target, (element) => element.getBoundingClientRect().top + 2);
  }

  return row.page.$eval(others.at(-1) ?? "", (element) => element.getBoundingClientRect().bottom + 2);
}

/**
 * Holds a row near the lower edge of the scroller its list stands in, and reads what scrolled: the scroller, once the control has moved it on from where the press
 * found it, and whether the page behind it kept its own scroll.
 * @param row - The row.
 * @param grip - The held row's grip.
 * @param scroller - The selector of the scroller the row's list stands in.
 * @returns Whether the scroller scrolled and the page stood.
 */
async function holdNearEdge(row: BrowserRow, grip: string, scroller: string): Promise<{ pageStood: boolean; scrolled: boolean }> {

  const at = await reachGrip(row, grip);
  const readScrolls = async (): Promise<{ page: number; scroller: number }> => row.page.evaluate((selector) => ({ page: document.scrollingElement?.scrollTop ?? 0,
    scroller: document.querySelector(selector)?.scrollTop ?? 0 }), scroller);
  const before = await readScrolls();
  const from = await pressAt(row, at);
  const edge = await row.page.$eval(scroller, (element) => element.getBoundingClientRect().bottom);

  await carryTo(row, from, edge - EDGE_INSET);

  const scrolled = await row.page.waitForFunction((selector, start) => (document.querySelector(selector)?.scrollTop ?? 0) > start, { timeout: 5000 }, scroller,
    before.scroller).then(() => true, () => false);

  return { pageStood: (await readScrolls()).page === before.page, scrolled };
}

/**
 * Reads whether a scroller's content overflows its box, which a scroll needs.
 * @param row - The row.
 * @param scroller - The scroller's selector.
 * @returns Whether it does.
 */
async function overflows(row: BrowserRow, scroller: string): Promise<boolean> {

  return row.page.$eval(scroller, (element) => element.scrollHeight > element.clientHeight);
}

/**
 * Records the list saves the page sends, as the route each one names.
 * @param row - The row.
 * @returns The saves, which fill as the page sends them.
 */
function recordListSaves(row: BrowserRow): string[] {

  const saves: string[] = [];

  row.page.on("request", (request: HTTPRequest) => {

    if((request.method() === "POST") && (new URL(request.url()).pathname === "/config/service-order")) {

      saves.push(request.url());
    }
  });

  return saves;
}

/**
 * Reads the tags of the rows a list holds, in their order.
 * @param row - The row.
 * @param list - The list's selector.
 * @returns The tags.
 */
async function rowsOf(row: BrowserRow, list: string): Promise<string[]> {

  return row.page.$$eval(list + " .service-row", (rows) => rows.map((each) => each.getAttribute("data-tag") ?? ""));
}

/**
 * One announcement the page made, as a row reads it: its words, its priority, and the tag of the service row it was made on, null for any other element.
 */
interface Announced {

  readonly priority: string;
  readonly row: string | null;
  readonly words: string;
}

/**
 * Records every announcement the page makes from here on, in order, in the window's harnessAnnounced, each still made through the browser's own ariaNotify, which
 * Chrome keeps no record of, so a row reads what a screen reader was told.
 * @param row - The row.
 */
async function recordAnnouncements(row: BrowserRow): Promise<void> {

  await row.page.evaluate(() => {

    // The platform's types do not name ariaNotify, so the wrap reads it through a view of its own.
    type Notify = (this: Element, words: string, options?: { readonly priority?: string }) => void;

    const announced: { priority: string; row: string | null; words: string }[] = [];
    const notify = Reflect.get(Element.prototype, "ariaNotify") as Notify;

    Object.assign(window, { harnessAnnounced: announced });
    Reflect.set(Element.prototype, "ariaNotify", function(this: Element, words: string, options?: { readonly priority?: string }): void {

      announced.push({ priority: options?.priority ?? "normal", row: this.matches(".service-row") ? this.getAttribute("data-tag") : null, words });
      notify.call(this, words, options);
    });
  });
}

/**
 * Reads every announcement the page has made since its recording started.
 * @param row - The row, its page recording.
 * @returns The announcements.
 */
async function readAnnouncements(row: BrowserRow): Promise<Announced[]> {

  return row.page.evaluate(() => (window as unknown as { harnessAnnounced: Announced[] }).harnessAnnounced);
}

describe("channels/setup: the Setup Wizard's list in Chrome", () => {

  test("a row held in the wizard lands where it is let go, saves nothing, and scrolls the modal's content near its edges, never the page", async () => {

    // Two services checked onto the wizard's list behind Channel Website, the wizard opened as a person opens it from the Manage Channels menu.
    await using row = await openRow(chrome());

    const ranked = "#setup-service-list .service-list-ranked";
    const grip = ranked + " .service-row[data-tag=\"direct\"] .service-grip";
    const saves = recordListSaves(row);

    await row.page.setViewport(SHORT_WINDOW);
    await row.load("/#channels");
    await row.page.click("#manage-channels-btn");
    await row.page.click("[data-click-action=\"" + ACTIONS.openSetupWizard + "\"]");
    await row.page.waitForFunction(() => (document.getElementById("setup-modal") as HTMLDialogElement | null)?.open ?? false);

    for(let check = 0; check < 2; check++) {

      // eslint-disable-next-line no-await-in-loop -- Each check moves its row onto the list before the next row is read.
      await row.page.click("#setup-service-list .service-list-other .service-row:not([data-tag=\"direct\"]) [data-service-control=\"box\"]");
    }

    const [ , ...rest ] = await rowsOf(row, ranked);

    assert.equal(rest.length, 2, "precondition: two services stand on the list behind Channel Website");

    const from = await pressGrip(row, grip);

    await carryTo(row, from, await landingHeight(row, rest.map((tag) => ranked + " .service-row[data-tag=\"" + tag + "\"]"), rest.length));
    await row.page.mouse.up();
    await settleFrames(row);

    assert.deepEqual(await rowsOf(row, ranked), [ ...rest, "direct" ], "the row lands last");
    assert.deepEqual(saves, [], "the wizard holds it until Next");

    const content = "#setup-modal .wizard-content";

    assert.equal(await overflows(row, content), true, "precondition: the wizard's content overflows its box");
    assert.deepEqual(await holdNearEdge(row, grip, content), { pageStood: true, scrolled: true }, "the modal's content scrolls, and the page stands");

    // Escape ends a hold with nothing landed, as a lost pointer's cancel does, and the release after it holds nothing.
    await row.page.keyboard.press("Escape");
    await row.page.mouse.up();

    assert.deepEqual(await rowsOf(row, ranked), [ ...rest, "direct" ], "the cancel leaves the order");
  });
});

describe("channels/editor: the Sources tab's rows in Chrome", () => {

  test("a row in the dialog scrolls the dialog's content near its edges, never the page behind it", async () => {

    // A list saved behind Channel Website gives abc a source row for each service, and a short window leaves the dialog's content more than it shows.
    await using row = await openRow(chrome());

    setServiceOrder([ "direct", "hulu", "cox" ]);

    try {

      await row.page.setViewport(SHORT_WINDOW);
      await row.load("/#channels");
      await openChannelEditor(row, "#display-row-abc");
      await row.page.click("#edit-tab-sources");

      const content = "#channel-editor-content";

      assert.equal(await overflows(row, content), true, "precondition: the dialog's content overflows its box");
      assert.deepEqual(await holdNearEdge(row, "#edit-channel-form-abc .source-row[data-source-key=\"abc-cox\"] .service-grip", content),
        { pageStood: true, scrolled: true }, "the dialog's content scrolls, and the page stands");

      await row.page.keyboard.press("Escape");
      await row.page.mouse.up();
    } finally {

      setServiceOrder([]);
    }
  });
});

describe("services/prompt: the upgrade prompt's list in Chrome", () => {

  test("a row held in the prompt lands where it is let go, saves nothing, and the prompt closing under it ends the hold with the order as it stood", async () => {

    // The configuration and the running list outlive the page, so the row sets them for its own page and leaves neither behind.
    await using row = await openRow(chrome());

    const prompt = "#services-prompt";
    const ranked = prompt + " .service-list-ranked";
    const rowIn = (tag: string): string => ranked + " .service-row[data-tag=\"" + tag + "\"]";
    const saves = recordListSaves(row);

    configModule.CONFIG.channels.serviceOrder = [ "direct", "hulu", "cox" ];
    configModule.CONFIG.channels.servicesUpgrade = "prompt";
    setServiceOrder([ "direct", "hulu", "cox" ]);

    try {

      await row.page.setViewport(SHORT_WINDOW);
      await row.load("/");
      await row.page.waitForFunction((id) => (document.getElementById(id) as HTMLDialogElement | null)?.open ?? false, {}, "services-prompt");
      await recordAnnouncements(row);

      const from = await pressGrip(row, rowIn("cox") + " .service-grip");

      await carryTo(row, from, await landingHeight(row, [ rowIn("direct"), rowIn("hulu") ], 1));
      await row.page.mouse.up();
      await settleFrames(row);

      assert.deepEqual(await rowsOf(row, ranked), [ "direct", "cox", "hulu" ], "the row lands");
      assert.deepEqual(await readAnnouncements(row), [{ priority: "normal", row: "cox", words: "Cox Contour TV moved to 2 of 3." }], "it speaks, on the row");
      assert.deepEqual(saves, [], "the prompt holds it until an answer");

      const content = "#services-prompt-content";

      assert.equal(await overflows(row, content), true, "precondition: the prompt's content overflows its box");

      // Every frame the page asks for is counted until it runs or is cancelled, so the row reads whether the hold's frame loop still waits on one.
      await row.page.evaluate(() => {

        const pending = new Set<number>();
        const request = window.requestAnimationFrame.bind(window);
        const cancel = window.cancelAnimationFrame.bind(window);

        window.requestAnimationFrame = (callback: FrameRequestCallback): number => {

          const id = request((time) => {

            pending.delete(id);
            callback(time);
          });

          pending.add(id);

          return id;
        };

        window.cancelAnimationFrame = (id: number): void => {

          pending.delete(id);
          cancel(id);
        };

        Object.assign(window, { harnessPendingFrames: (): number => pending.size });
      });

      assert.deepEqual(await holdNearEdge(row, rowIn("hulu") + " .service-grip", content), { pageStood: true, scrolled: true },
        "the row scrolls the modal's content, and never the page");

      await using modal = await pageModule<typeof ModalModule>(row, "webui/kit/dialogs/modal.js");

      await row.page.evaluate((module, id) => {

        const dialog = document.getElementById(id);

        if(dialog instanceof HTMLDialogElement) {

          module.modalDialog.close(dialog);
        }
      }, modal, "services-prompt");
      await settleFrames(row);

      assert.equal(await row.page.$$eval(prompt + " .service-row-lifted", (rows) => rows.length), 0, "the hold is gone");
      assert.equal(await row.page.evaluate(() => (window as unknown as { harnessPendingFrames: () => number }).harnessPendingFrames()), 0, "and no frame waits");

      await row.page.mouse.move(from.x, from.y);
      await row.page.mouse.up();

      assert.deepEqual(await rowsOf(row, ranked), [ "direct", "cox", "hulu" ], "the release moves nothing");
    } finally {

      configModule.CONFIG.channels.serviceOrder = [];
      configModule.CONFIG.channels.servicesUpgrade = "done";
      setServiceOrder([]);
    }
  });
});

describe("services/list: the Services tab's list in Chrome", () => {

  test("a release moves the node and calls the surface before any glide, and the glide draws from where each row stood", async () => {

    // Three services the page offers are checked onto the list behind Channel Website, with no list saved, so a move calls no save of its own. A glide is drawn
    // only where no reduced-motion preference stands, and Chrome takes the machine's own, so the page reads the preference as unset.
    await using row = await openRow(chrome());

    const list = "#channels-subtab-services .section .service-list-ranked";
    const rowIn = (tag: string): string => list + " .service-row[data-tag=\"" + tag + "\"]";

    await row.page.emulateMediaFeatures([{ name: "prefers-reduced-motion", value: "no-preference" }]);
    await row.load("/#channels/services");

    const offered = await rowsOf(row, "#channels-subtab-services .section .service-list-other");

    assert.ok(offered.length > 2, "precondition: the catalog offers several services");

    const [ first = "", second = "", third = "" ] = offered;

    for(const tag of [ first, second, third ]) {

      // eslint-disable-next-line no-await-in-loop -- Each check moves its row onto the list before the next.
      await row.page.click("#channels-subtab-services .section .service-row[data-tag=\"" + tag + "\"] [data-service-control=\"box\"]");
    }

    assert.deepEqual(await rowsOf(row, list), [ "direct", first, second, third ], "precondition: the list holds the checked services in their order");

    // Every glide the page starts is recorded with the row it moves and its first keyframe and timing, and the first records the rows and what the page has
    // announced as they stand when it starts.
    await recordAnnouncements(row);
    await row.page.evaluate((listSelector) => {

      const glides: { animation: Animation; keyframe: Keyframe; key: string; timing: unknown }[] = [];

      // eslint-disable-next-line @typescript-eslint/unbound-method -- The browser's own animate is kept to be called with each element as its this.
      const animate = Element.prototype.animate;

      Object.assign(window, { harnessGlides: glides });

      Element.prototype.animate = function(this: Element, keyframes: Keyframe[] | PropertyIndexedKeyframes | null,
        timing?: number | KeyframeAnimationOptions): Animation {

        if(glides.length === 0) {

          Object.assign(window, { harnessAtGlide: { rows: Array.from(document.querySelectorAll(listSelector + " .service-row"), (each) => each.getAttribute("data-tag")),
            spoken: (window as unknown as { harnessAnnounced: Announced[] }).harnessAnnounced.slice() } });
        }

        const animation = animate.call(this, keyframes, timing);

        glides.push({ animation, key: this.getAttribute("data-tag") ?? "", keyframe: Array.isArray(keyframes) ? (keyframes[0] ?? {}) : {}, timing });

        return animation;
      };
    }, list);

    // The row is carried to the second place and let go once the rows beside it have finished sliding, so each stands where the hold drew it.
    const from = await pressGrip(row, rowIn(third) + " .service-grip");

    await carryTo(row, from, await landingHeight(row, [ rowIn("direct"), rowIn(first), rowIn(second) ], 1));
    await row.page.waitForFunction((selectors) => selectors.every((selector) => document.querySelector(selector)?.getAnimations().length === 0), {},
      [ rowIn("direct"), rowIn(first), rowIn(second) ]);

    const tags = [ "direct", first, second, third ];
    const drawn = await row.page.evaluate((selectors) => selectors.map((selector) => document.querySelector(selector)?.getBoundingClientRect().top ?? 0),
      tags.map(rowIn));

    // The lift the held row wears, read from its computed style, and what the theme resolves the elevated surface and the lift's shadow to.
    const lift = await row.page.$eval(rowIn(third), (held) => {

      const { backgroundColor, boxShadow, zIndex } = getComputedStyle(held);

      return { backgroundColor, boxShadow, lifted: held.classList.contains("service-row-lifted"), zIndex };
    });
    const theme = { backgroundColor: await resolveInPage(row, "background-color", "var(--surface-elevated)"),
      boxShadow: await resolveInPage(row, "box-shadow", ROW_LIFT_SHADOW) };

    await row.page.mouse.up();

    const atGlide = await row.page.evaluate(() => (window as unknown as { harnessAtGlide: { rows: string[]; spoken: Announced[] } }).harnessAtGlide);
    const movedName = await row.page.$eval(rowIn(third), (moved) => moved.getAttribute("data-name") ?? "");
    const glides = await row.page.evaluate(() => (window as unknown as { harnessGlides: { animation: Animation; keyframe: Keyframe; key: string;
      timing: unknown; }[]; }).harnessGlides.map(({ animation, key, keyframe, timing }) => ({ backgroundColor: keyframe["backgroundColor"] ?? null,
      boxShadow: keyframe["boxShadow"] ?? null, distance: Math.round(Number(/translateY\((-?[0-9.]+)px\)/.exec(String(keyframe["transform"]))?.[1] ?? 0)),
      key, lifted: [ "backgroundColor", "boxShadow", "zIndex" ].every((name) => name in keyframe), running: animation.playState === "running", timing,
      zIndex: keyframe["zIndex"] ?? null })));

    // Each row's top once every glide has run out, which a glide's distance is drawn back from.
    const settled = await row.page.evaluate(async (selectors) => {

      await Promise.all(selectors.flatMap((selector) => document.querySelector(selector)?.getAnimations().map(async (animation) => animation.finished) ?? []));

      return selectors.map((selector) => document.querySelector(selector)?.getBoundingClientRect().top ?? 0);
    }, tags.map(rowIn));
    const distanceOf = (tag: string): number => Math.round((drawn[tags.indexOf(tag)] ?? 0) - (settled[tags.indexOf(tag)] ?? 0));

    // A row the hold slid aside stands where it lands once its slide has run, so it glides nowhere, and the row that moved glides from where the pointer drew it.
    assert.equal(lift.lifted, true, "precondition: the held row wears the lift while held");
    assert.notEqual(distanceOf(third), 0, "precondition: the moved row is let go away from where it lands");
    assert.deepEqual(atGlide.rows, [ "direct", third, first, second ], "the node has moved by the first glide");
    assert.deepEqual(atGlide.spoken, [{ priority: "normal", row: third, words: movedName + " moved to 2 of 4." }], "and the surface has heard, speaking on the row");
    assert.deepEqual(glides.map(({ distance, key, lifted, running }) => ({ distance, key, lifted, running })), tags.filter((tag) => distanceOf(tag) !== 0)
      .map((tag) => ({ distance: distanceOf(tag), key: tag, lifted: tag === third, running: true })),
    "each row glides from where it stood to where it lands, and only the row that moved wears the lift");

    const moved = glides.find(({ key }) => key === third);

    assert.ok(moved, "precondition: the moved row's glide is recorded");
    assert.deepEqual(moved.timing, { duration: ROW_SLIDE_MS, easing: ROW_SLIDE_EASING }, "on the one duration and curve");
    assert.equal(moved.zIndex, "1", "its lift reads the stylesheet's rule");
    assert.deepEqual({ backgroundColor: moved.backgroundColor, boxShadow: moved.boxShadow }, { backgroundColor: lift.backgroundColor, boxShadow: lift.boxShadow },
      "its keyframe carries the lift the held row computed");
    assert.deepEqual({ backgroundColor: lift.backgroundColor, boxShadow: lift.boxShadow }, theme, "its background the elevated surface and its shadow the lift's");
    assert.equal(await row.page.evaluate((selector) => document.activeElement === document.querySelector(selector), rowIn(third) + " .service-grip"), true,
      "its grip keeps the focus");
  });
});
