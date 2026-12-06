/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * phone.browser.ts: The page at a phone's width in the installed Google Chrome, measured as it is laid out. The DOM tier lays nothing out, so only here can a
 * row see a control cut by its container, standing off the screen, running under the phone's tab bar, scrolling the page sideways or shortened with an
 * ellipsis. Each surface's rows read the surface as its own commit draws it: the frame, the bar with its tab bar, the menus, panels and toasts the shared
 * components draw, and each dialog's box, head and foot, whose content each surface reads as it draws it. A row opens each menu and panel at its own control
 * and reads it where it stands, and reads the rows a surface lists for one of a row's parts lying over another. The last row holds every tab, subtab, dialog,
 * menu and panel the page holds to a reading of its content by the rows before it.
 */

import type * as ComponentsModule from "../../src/routes/kit/components.shared.ts";
import type * as HandlersModule from "../../src/webui/status/handlers.ts";
import type * as ProfileTestModule from "../../src/webui/profiles/test.ts";
import type * as QuestionModule from "../../src/webui/kit/dialogs/question.ts";
import type * as RenderModule from "../../src/webui/kit/render.ts";
import type * as ToastModule from "../../src/webui/kit/toast.ts";
import type { AnnotatedChannel, LineupState } from "../../src/routes/endpoints/services.shared.ts";
import { CHANNELS_SUBTAB_GROUP, HELP_PIECE_GROUP, MAIN_TABS, MAIN_TAB_GROUP, panelIdOf } from "../../src/routes/root/tabGroups.shared.ts";
import type { JSHandle, Protocol } from "puppeteer-core";
import { PHONE, openChannelEditor, openRow, pageModule, resolveInPage, settleFrames, showEveryColumn, useChrome } from "./browser.helpers.ts";
import { describe, test } from "node:test";
import { getResolvedChannel, getSourceDomain, setServiceOrder } from "../../src/config/services/services.ts";
import { markSignInNeedsLogin, markSignInVerified } from "../../src/config/services/health/signInHealth.ts";
import { ACTIONS } from "../../src/routes/kit/clientActions.shared.ts";
import type { BrowserRow } from "./browser.helpers.ts";
import { CHANNEL_MENU_IDS } from "../../src/routes/config/channels/menus.shared.ts";
import { CONFIG } from "../../src/config/settings/configuration.ts";
import type { Changelog } from "../../src/routes/root/version.shared.ts";
import { PREDEFINED_TAGS } from "../../src/config/channels/catalog.ts";
import { PROFILE_EXPORT_BUTTON_ID } from "../../src/routes/config/profiles.shared.ts";
import { QUESTION_IDS } from "../../src/routes/root/question.shared.ts";
import assert from "node:assert/strict";
import { createInitialStreamStatus } from "../../src/streaming/statusEmitter.ts";
import { markSourceFailed } from "../../src/config/services/health/sourceHealth.ts";
import { mutateChannels } from "../../src/config/channels/store/loadedChannels.ts";
import { mutateProfiles } from "../../src/config/profiles/userProfiles.ts";
import path from "node:path";
import { postJson } from "../helpers/integration.helpers.ts";
import { writeFile } from "node:fs/promises";

const chrome = useChrome();

// The narrowest width a phone gives the page, a small phone's or a larger one's under the system's larger display zoom.
const NARROWEST_PHONE = 320;

// The bottom safe-area inset of a phone whose screen runs under a home indicator, as Chrome is told to report it.
const SAFE_AREA_INSET = 34;

// A site whose name runs past a phone's width, as the login menu names a site by its address.
const LONG_SITE = "a-site-whose-name-runs-past-the-width-of-a-phone.test";

// A channel whose name runs past a phone's width, as a service's lineup or a stream may name one.
const LONG_CHANNEL = "A Channel Whose Name Runs Past The Width Of A Phone And Then Some";

// The most logins Service Setup's walk skips before its last step shows, past the number of services it can offer.
const MAX_SETUP_SKIPS = 50;

// The most Tabs a walk of the General subtab's controls takes before it leaves the subtab, past the number of controls the subtab holds.
const MAX_FORM_STEPS = 60;

// The browser's default text size, in pixels, under a person's larger text setting: half again the size the browser starts at.
const LARGER_TEXT_SIZE = 24;

/**
 * A service's channels as the server's discovery answers them for Browse Channels, holding each state a row shows: a new channel whose name runs past a phone's
 * width on the service's free tier, a local affiliate, a channel another service carries, one the service carries, and one turned off.
 * @param slug - The browsed service's slug.
 * @returns The channels.
 */
function browseChannels(slug: string): AnnotatedChannel[] {

  const lineup = (key: string, currentTag: string, enabled = true): LineupState => ({ canonicalKey: key, currentService: "Another Service", currentTag,
    displayName: "Lineup " + key, enabled, hasAlternatives: true, source: "predefined" });

  return [
    { channelSelector: "long", name: LONG_CHANNEL, tier: "free" },
    { affiliate: "Network", channelSelector: "local", name: "Local Station" },
    { channelSelector: "elsewhere", lineup: lineup("elsewhere", "another-service"), name: "Elsewhere" },
    { channelSelector: "here", lineup: lineup("here", slug), name: "Here" },
    { channelSelector: "off", lineup: lineup("off", slug, false), name: "Off" }
  ];
}

/**
 * What the measurement reads: the selectors of the elements to read, each with everything inside it, and whether each must also stand clear of the phone's tab
 * bar, which a modal dialog covers and so is never read against.
 */
interface Reading {

  readonly clearOfTabBar: boolean;
  readonly selectors: readonly string[];
}

/**
 * The page's measurement: the function that reads a reading and answers its findings, and the surfaces it has read, each by its id, which the suite gathers.
 */
interface Measurement {

  (reading: Reading): string[];
  readonly surfaces: Set<string>;
}

// The kinds of surface the page holds, each a tab's or a subtab's panel, a dialog, or a menu or panel the page opens as a popover.
const SURFACES = ".tab-panel, .subtab-panel, .channels-subtab-panel, dialog, [popover]";

// The frame of a surface, a tab's title and a dialog's head and foot, which every surface of its kind draws alike, so a reading of it reads none of the content
// that tells one surface from another.
const FRAMES = ".tab-panel > .tab-title, dialog > .wizard-header, dialog > .wizard-buttons";

// The channel table's card, which scrolls nothing, the page panning its table where it is wider than the window.
const PANNED_CARD = "#" + panelIdOf(CHANNELS_SUBTAB_GROUP, "channels") + " > .section > .channel-table-wrapper";

// The id of each surface a reading of the suite has read, gathered across its rows for the last row, which holds every surface the page holds to a reading.
const READ_SURFACES = new Set<string>();

/**
 * Makes the page's measurement: a function in the page that reads every shown element a reading names, and everything inside it, for what a phone's width does
 * wrong to it, and answers a sentence for each finding. An element is cut where a container that clips its overflow without scrolling ends before it does, with no
 * box between them scrolling on that axis, off the screen where it runs past the window's left or right edge outside a box that scrolls sideways, under the tab
 * bar where it runs past the tab bar's top outside a box that scrolls, shortened where its text ends in an ellipsis, and scrolling sideways where it is a box whose
 * content runs past its width. A box scrolls an axis only where its overflow lets it and its content runs past it on that axis, so a box with nothing to scroll
 * on an axis clips it as any other clipping box does. The walk outward from an element stops at the top layer, an open popover or a modal dialog, which stands
 * above every box of the page, so a menu, a panel or a dialog is read whole wherever its markup stands. The page scrolls sideways where its content runs past the
 * window, but for the channel table's card, whose table the page pans: while the card shows, an element inside it is reached by the page's pan rather than off
 * the screen, and the page scrolling sideways is a finding only where an element the reading reads outside the card runs past the window. An element a screen
 * reader alone reads, clipped to nothing on purpose, and the shapes inside an icon are read as no box of the page's own. Each reading keeps the id of the
 * surface holding each element it names, the nearest tab or subtab panel, dialog, menu or panel, among the measurement's surfaces, unless the element is the
 * surface's frame, a tab's title or a dialog's head or foot, so a surface counts as measured only once a reading reaches its content.
 * @param row - The row, its page loaded.
 * @returns The measurement, as a handle the caller passes into its page reads and disposes.
 */
async function measurement(row: BrowserRow): Promise<JSHandle<Measurement>> {

  return row.page.evaluateHandle((surfaceKinds, frames, pannedCard) => {

    const surfaces = new Set<string>();

    return Object.assign(({ clearOfTabBar, selectors }: Reading): string[] => {

      const findings = new Set<string>();
      const width = document.documentElement.clientWidth;
      const panned = Array.from(document.querySelectorAll(pannedCard)).find((card) => card.checkVisibility()) ?? null;
      let pastOutsideCard = false;
      const tabBar = document.querySelector(".tab-bar");
      const foot = (clearOfTabBar && tabBar) ? tabBar.getBoundingClientRect().top : Number.POSITIVE_INFINITY;
      const scrolls = (overflow: string): boolean => [ "auto", "scroll" ].includes(overflow);
      const topLayer = (element: Element): boolean => element.matches(":popover-open, dialog:modal");
      const named = (element: Element): string => element.tagName.toLowerCase() + (element.id ? "#" + element.id : "") +
        Array.from(element.classList, (name) => "." + name).join("") + " \"" + element.textContent.trim().replaceAll(/\s+/g, " ").slice(0, 40) + "\"";
      const unseen = (element: Element): boolean => {

        for(let at: Element | null = element; at; at = at.parentElement) {

          if(getComputedStyle(at).clipPath.startsWith("inset(50%")) {

            return true;
          }
        }

        return (element instanceof SVGElement) && !(element instanceof SVGSVGElement);
      };

      for(const selector of selectors) {

        const roots = Array.from(document.querySelectorAll(selector)).filter((root) => root.checkVisibility());

        if(roots.length === 0) {

          findings.add("Nothing shows at " + selector + ".");
        }

        for(const root of roots.filter((each) => !each.matches(frames))) {

          const surface = root.closest(surfaceKinds);

          if(surface?.id) {

            surfaces.add(surface.id);
          }
        }

        for(const element of roots.flatMap((root) => [ root, ...Array.from(root.querySelectorAll("*")) ])) {

          const box = element.getBoundingClientRect();

          if(!element.checkVisibility() || unseen(element) || (box.width === 0) || (box.height === 0)) {

            continue;
          }

          const style = getComputedStyle(element);
          let scrolledSideways = false;
          let scrolledDown = false;

          if((style.textOverflow === "ellipsis") && (element.scrollWidth > element.clientWidth)) {

            findings.add(named(element) + " is shortened with an ellipsis.");
          }

          if(scrolls(style.overflowX) && (element.scrollWidth > (element.clientWidth + 1))) {

            findings.add(named(element) + " scrolls sideways.");
          }

          // The walk stops past an element of the top layer, the element itself among them, since no box outside it clips it or scrolls it.
          for(let ancestor = topLayer(element) ? null : element.parentElement; ancestor; ancestor = topLayer(ancestor) ? null : ancestor.parentElement) {

            const clip = getComputedStyle(ancestor);

            if((clip.overflowX === "visible") && (clip.overflowY === "visible")) {

              continue;
            }

            const edge = ancestor.getBoundingClientRect();
            const left = edge.left + ancestor.clientLeft;
            const top = edge.top + ancestor.clientTop;
            const sideways = scrolls(clip.overflowX) && (ancestor.scrollWidth > (ancestor.clientWidth + 1));
            const down = scrolls(clip.overflowY) && (ancestor.scrollHeight > (ancestor.clientHeight + 1));

            // An element inside a box that scrolls on an axis is reached by that scroll, so a box outside it clips the scrolling box on that axis and not the element.
            if(!scrolledSideways && !sideways && (clip.overflowX !== "visible") && ((box.left < (left - 0.5)) || (box.right > (left + ancestor.clientWidth + 0.5)))) {

              findings.add(named(element) + " is cut by " + named(ancestor) + ".");
            }

            if(!scrolledDown && !down && (clip.overflowY !== "visible") && ((box.top < (top - 0.5)) || (box.bottom > (top + ancestor.clientHeight + 0.5)))) {

              findings.add(named(element) + " is cut by " + named(ancestor) + ".");
            }

            scrolledSideways ||= sideways;
            scrolledDown ||= down;
          }

          if(!scrolledSideways && !(panned?.contains(element) ?? false) && ((box.left < -0.5) || (box.right > (width + 0.5)))) {

            findings.add(named(element) + " stands off the screen.");
            pastOutsideCard = true;
          }

          if(!scrolledDown && !tabBar?.contains(element) && (box.bottom > (foot + 0.5))) {

            findings.add(named(element) + " runs under the tab bar.");
          }
        }
      }

      if((document.documentElement.scrollWidth > width) && ((panned === null) || pastOutsideCard)) {

        findings.add("The page scrolls sideways.");
      }

      return Array.from(findings);
    }, { surfaces });
  }, SURFACES, FRAMES, PANNED_CARD);
}

/**
 * Reads a reading through the page's measurement, and gathers each surface the measurement has read into the suite's, a reading the page made through it
 * directly among them.
 * @param row - The row.
 * @param measure - The page's measurement.
 * @param reading - The reading.
 * @returns The findings.
 */
async function measure(row: BrowserRow, measure: JSHandle<Measurement>, reading: Reading): Promise<string[]> {

  await settleFrames(row);

  const { findings, surfaces } = await row.page.evaluate((read, given) => ({ findings: read(given), surfaces: Array.from(read.surfaces) }), measure, reading);

  for(const surface of surfaces) {

    READ_SURFACES.add(surface);
  }

  return findings;
}

/**
 * Reads each shown part of each row a selector names against every other shown part of its row for a box lying over another, which the measurement does not
 * read. A row's parts are the boxes it lays out: its children, each child that lays out no box of its own giving way to its own children. A part a screen reader
 * alone reads, clipped to nothing on purpose, is no box a person sees. A selector that names no shown row is a finding, so a reading that reaches no row fails.
 * @param row - The row, its page loaded.
 * @param label - What the findings are prefixed with.
 * @param rows - The selector of the rows.
 * @returns The findings.
 */
async function apart(row: BrowserRow, label: string, rows: string): Promise<string[]> {

  await settleFrames(row);

  return (await row.page.$$eval(rows, (found, selector) => found.some((each) => each.checkVisibility()) ? found.flatMap((each) => {

    const laidOut = (parent: Element): Element[] => Array.from(parent.children).flatMap((child) => (getComputedStyle(child).display === "contents") ?
      laidOut(child) : [child]);
    const parts = laidOut(each).map((part) => ({ box: part.getBoundingClientRect(), name: part.className || part.tagName.toLowerCase(),
      shown: part.checkVisibility() && !getComputedStyle(part).clipPath.startsWith("inset(50%") }))
      .filter(({ box, shown }) => shown && (box.width > 0) && (box.height > 0));
    const named = (each.getAttribute("data-tag") ?? each.getAttribute("data-source-key") ?? each.textContent.trim().replaceAll(/\s+/g, " ").slice(0, 30));

    return parts.flatMap((part, index) => parts.slice(index + 1).filter(({ box }) => ((Math.min(part.box.right, box.right) - Math.max(part.box.left, box.left)) >
      0.5) && ((Math.min(part.box.bottom, box.bottom) - Math.max(part.box.top, box.top)) > 0.5))
      .map(({ name }) => named + "'s " + part.name + " lies over its " + name + "."));
  }) : ["No row shows at " + selector + "."], rows)).map((finding) => label + ": " + finding);
}

/**
 * Reads each of the Overview's login lines for its dot standing on a line of its own rather than on its name's first line. The dot is drawn by the sheet before
 * an element of the line and has no element of its own a page script can measure, so its box is read through the DevTools protocol, as the first box the sheet
 * draws before an element of the line, and the name's first line as the first line box of the first text its service holds. A reading that reaches no line is a
 * finding.
 * @param row - The row, its page showing the login lines.
 * @returns The findings.
 */
async function loginDotsApart(row: BrowserRow): Promise<string[]> {

  await using session = await row.page.createCDPSession();
  const { root } = await session.send("DOM.getDocument", { depth: -1 });
  const attribute = (node: Protocol.DOM.Node, name: string): string => {

    const attributes = node.attributes ?? [];

    for(let index = 0; index < attributes.length; index += 2) {

      if(attributes[index] === name) {

        return attributes[index + 1] ?? "";
      }
    }

    return "";
  };
  const within = (node: Protocol.DOM.Node): Protocol.DOM.Node[] => [ node, ...(node.children ?? []).flatMap(within) ];
  const classed = (name: string) => (node: Protocol.DOM.Node): boolean => attribute(node, "class").split(" ").includes(name);
  const vertical = (quad: readonly number[]): { bottom: number; top: number } => {

    const ys = quad.filter((_value, index) => (index % 2) === 1);

    return { bottom: Math.max(...ys), top: Math.min(...ys) };
  };
  const card = within(root).find((node) => attribute(node, "id") === "login-alert-lines");
  const lines = card ? within(card).filter(classed("login-alert-row")) : [];
  const found: string[] = [];

  if(lines.length === 0) {

    return ["No login line shows."];
  }

  for(const line of lines) {

    const parts = within(line);
    const dot = parts.flatMap((node) => node.pseudoElements ?? []).find(({ pseudoType }) => pseudoType === "before");
    const service = parts.find(classed("login-alert-service"));
    const name = service ? within(service).find((node) => (node.nodeName === "#text") && (node.nodeValue.trim().length > 0)) : undefined;

    if(!dot || !name) {

      found.push("A login line holds no dot or no name.");

      continue;
    }

    /* eslint-disable no-await-in-loop -- Each line is read in turn. */
    const mark = vertical((await session.send("DOM.getBoxModel", { nodeId: dot.nodeId })).model.content);
    const [first = []] = (await session.send("DOM.getContentQuads", { nodeId: name.nodeId })).quads;
    /* eslint-enable no-await-in-loop */
    const opening = vertical(first);

    if((Math.min(mark.bottom, opening.bottom) - Math.max(mark.top, opening.top)) <= 0.5) {

      found.push(name.nodeValue.trim() + "'s dot stands on a line of its own, apart from its name's first line.");
    }
  }

  return found;
}

/**
 * Walks the keys through the controls of Settings' General subtab from its first field, each Tab read once its scroll has settled, until the keys leave the
 * subtab, and reads each control the keys reach for standing under the save bar. The keys leave the subtab for the save bar, so a walk that ends anywhere else
 * fails.
 * @param row - The row, its page showing General.
 * @returns A finding for each control that stands under the save bar.
 */
async function walkGeneral(row: BrowserRow): Promise<string[]> {

  const found: string[] = [];

  await row.page.focus("#subtab-settings .form-group input:not([type=\"hidden\"])");

  for(let step = 0; step < MAX_FORM_STEPS; step++) {

    /* eslint-disable no-await-in-loop -- Each Tab moves from the control the Tab before it reached, read once its scroll has settled. */
    await row.page.keyboard.press("Tab");
    await settleFrames(row);

    const reached = await row.page.evaluate(() => {

      const focused = document.activeElement;
      const bar = document.getElementById("settings-buttons");

      if(!focused?.closest("#subtab-settings") || !bar) {

        return null;
      }

      const under = focused.getBoundingClientRect().bottom > (bar.getBoundingClientRect().top + 0.5);

      return under ? [(focused.id || focused.className) + " stands under the save bar."] : [];
    });
    /* eslint-enable no-await-in-loop */

    if(reached === null) {

      break;
    }

    found.push(...reached.map((finding) => "the keys on Settings: " + finding));
  }

  assert.ok(await row.page.evaluate(() => document.activeElement === document.querySelector("#settings-buttons button")),
    "the walk of the keys on Settings ends on the save bar's first button");

  return found;
}

describe("the page at a phone's width in Chrome", () => {

  test("the frame, the bar and its tab bar, every menu, panel and toast, and each dialog's box, head and foot stand whole inside the window at a phone's width",
    async () => {

      /* A service that needs a login gives the bar its login alert, so the bar holds every chip it can show, and a site whose name runs past a phone's width,
       * which a channel of the user's tunes, needs one too, so its row in the login menu must wrap the name. Each main tab is read with the page scrolled to its
       * foot, its title, the bar and the panel's end clear of the tab bar, and the tab bar's buttons standing one beside the next, at a phone's width and at the
       * narrowest a phone gives the page. Each menu and panel opens at its own control. The streams list holds a stream whose channel name and show name each
       * run past a phone's width, drawn by the status display's own writer, which no stream of a row's app can run. The list must wrap each name inside the
       * panel and keep each at least a third of the panel's width wide, since a part narrowed to a few characters a line is a squeeze the measurement does not
       * read. Each kind of toast shows, one with an action and one marked as work in progress. Each dialog is shown modal on its own. The dialogs the page
       * holds at its own level, apart from every tab's surface, are each read whole as a person meets them: What's new opened by the version link, with its list
       * from an answer given here as the changelog route answers it, since the route reads the project's releases over the network; the page's question with the
       * words a question writes into it; and Restart Required and Service Login with the words the server renders in them. The Overview opens on its status
       * line, so its title is a screen reader's alone, which the measurement reads as no box.
       */
      await using row = await openRow(chrome());
      const changelog: Changelog = { displayVersion: "2.0.0", items: [ "Every tab in the new look, at every width from a phone's to a wide window's.",
        "A More menu on each channel's row." ], updateAvailable: true };

      assert.equal((await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "long-site",
        logoUrl: "", name: "Long Site", profile: "", stationId: "", tags: "", url: "https://" + LONG_SITE + "/live" })).body["success"], true,
      "precondition: the site's channel is created");
      markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
      markSignInNeedsLogin({ domain: LONG_SITE, kind: "site" });
      await row.page.setRequestInterception(true);
      row.page.on("request", (request) => {

        void ((new URL(request.url()).pathname === "/version/changelog") ?
          request.respond({ body: JSON.stringify(changelog), contentType: "application/json", status: 200 }) : request.continue());
      });
      await row.page.setViewport(PHONE);
      await row.load("/#overview");
      await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

      await using measured = await measurement(row);
      const findings: string[] = [];

      assert.equal(await row.page.evaluate(() => document.getElementById("login-alert-badge")?.textContent ?? ""), "2 services need login",
        "precondition: the bar shows the login alert");
      assert.ok(await row.page.$eval("#login-alert-menu", (menu, site) => menu.textContent.includes(site), LONG_SITE),
        "precondition: the login menu names the site whose name runs past a phone's width");

      for(const { id } of MAIN_TABS) {

        /* eslint-disable no-await-in-loop -- Each tab is read on the one page in turn. */
        await row.page.click(".tab-btn[data-category=\"" + id + "\"]");
        await row.page.evaluate(() => { window.scrollTo(0, document.documentElement.scrollHeight); });
        findings.push(...await measure(row, measured, { clearOfTabBar: true, selectors: [ ".header", "#panel-" + id + " > .tab-title" ] }));
        findings.push(...await row.page.evaluate((panelId) => {

          const panel = document.getElementById(panelId);
          const tabBar = document.querySelector(".tab-bar");

          if(!panel || !tabBar) {

            return ["The panel or the tab bar is missing."];
          }

          const end = panel.getBoundingClientRect().bottom - parseFloat(getComputedStyle(panel).paddingBottom);

          return (end > (tabBar.getBoundingClientRect().top + 0.5)) ? ["The " + panelId + " panel's end runs under the tab bar."] : [];
        }, "panel-" + id));
        /* eslint-enable no-await-in-loop */
      }

      // The tab bar at a phone's width and at the narrowest a phone gives the page: every tab on the screen, none over the one before it, its label whole inside it.
      for(const width of [ PHONE.width, NARROWEST_PHONE ]) {

        /* eslint-disable no-await-in-loop -- Each width is read on the one page in turn. */
        await row.page.setViewport({ ...PHONE, width });
        await settleFrames(row);

        const tabs = await row.page.evaluate(() => Array.from(document.querySelectorAll<HTMLElement>(".tab-bar .tab-btn"), (button) => {

          const { left, right } = button.getBoundingClientRect();

          return { left, right, whole: button.scrollWidth <= button.clientWidth };
        }));
        /* eslint-enable no-await-in-loop */

        for(const [ index, { left, right, whole } ] of tabs.entries()) {

          const tab = String(width) + " pixels: tab " + String(index + 1);

          if((left < -0.5) || (right > (width + 0.5))) {

            findings.push(tab + " stands off the screen.");
          }

          if((index > 0) && (left < ((tabs[index - 1]?.right ?? 0) - 0.5))) {

            findings.push(tab + " overlaps the tab before it.");
          }

          if(!whole) {

            findings.push(tab + "'s label runs past its tab.");
          }
        }
      }

      await row.page.setViewport(PHONE);

      // The header's menus, each opened by its button.
      for(const [ control, menu ] of [ [ "#login-alert-badge", "#login-alert-menu" ], [ "#health-popover-toggle", "#health-popover-menu" ] ] as const) {

        /* eslint-disable no-await-in-loop -- Each menu opens and closes in turn. */
        await row.page.click(control);
        await row.page.waitForSelector(menu + ":popover-open");
        findings.push(...await measure(row, measured, { clearOfTabBar: true, selectors: [menu] }));
        await row.page.keyboard.press("Escape");
        /* eslint-enable no-await-in-loop */
      }

      // The streams list, opened as the stream count opens it while a stream runs and filled by the status display's own writer.
      await using handlers = await pageModule<typeof HandlersModule>(row, "webui/status/handlers.js");
      await using render = await pageModule<typeof RenderModule>(row, "webui/kit/render.js");
      await using components = await pageModule<typeof ComponentsModule>(row, "routes/kit/components.shared.js");
      const stream = { ...createInitialStreamStatus({ channelName: "A Channel Whose Name Runs Past The Width Of A Phone", numericStreamId: 1, serviceName: "",
        startTime: Date.now(), url: "https://example.test/measure" }), heardAt: Date.now(),
      showName: "A Show Whose Name Runs Past The Width Of A Phone And Then Some" };

      findings.push(...await row.page.evaluate((module, kit, shared, view, read) => {

        const count = document.getElementById("stream-count");
        const menu = document.getElementById("stream-popover-menu");
        const ctx = { document, externals: { channelDisplayHtml: shared.channelDisplayHtml, serviceIconHtml: kit.serviceIconHtml },
          state: { ...module.createInitialState(), streamData: { [String(view.id)]: view } } } as unknown as HandlersModule.HandlerContext;

        if(!count || !menu) {

          return ["The stream count or its list is missing."];
        }

        /* The count names its list as the status display names it while a stream runs, and its press opens the list, whose content the writer then draws. The
         * list is opened, drawn and read in one turn of the page, so the status display's next tick, which closes the list while no stream of its own runs,
         * cannot land between them.
         */
        count.setAttribute("popovertarget", menu.id);
        count.click();
        module.buildStreamPopoverContent(menu, ctx);

        const found = read({ clearOfTabBar: true, selectors: ["#stream-popover-menu"] });
        const third = menu.getBoundingClientRect().width / 3;

        for(const part of [ ".stream-popover-channel", ".stream-popover-show" ]) {

          const width = menu.querySelector(part)?.getBoundingClientRect().width ?? 0;

          if(width < third) {

            found.push("The streams list's " + part + " is narrowed to " + String(Math.round(width)) + " pixels, under a third of its panel's width.");
          }
        }

        menu.hidePopover();
        count.removeAttribute("popovertarget");

        return found;
      }, handlers, render, components, stream, measured));

      // The Channels subtab's toolbar menus and Table options, each opened by its button, and a row's login and last tune panels, each opened by its icon.
      await row.page.click(".tab-btn[data-category=\"channels\"]");

      for(const [ control, menu ] of [ [ "#manage-channels-btn", "#manage-channels-menu" ], [ ".toolbar-icon-btn[popovertarget=\"import-export-menu\"]",
        "#import-export-menu" ], [ ".toolbar-icon-btn[popovertarget=\"quick-actions-menu\"]", "#quick-actions-menu" ], [ ".btn-col-picker", "#column-picker-menu" ],
      [ "[data-click-action=\"toggle-channel-login-panel\"]", "#channel-source-panel" ], [ "[data-click-action=\"toggle-channel-health-panel\"]",
        "#channel-source-panel" ] ] as const) {

        /* eslint-disable no-await-in-loop -- Each menu opens and closes in turn. */
        await row.page.evaluate(() => { window.scrollTo(0, 0); });
        await row.page.click(control);
        await row.page.waitForSelector(menu + ":popover-open");
        findings.push(...(await measure(row, measured, { clearOfTabBar: true, selectors: [menu] })).map((finding) => control + ": " + finding));
        await row.page.keyboard.press("Escape");
        /* eslint-enable no-await-in-loop */
      }

      // Each kind of toast, one with an action and one marked as work in progress, each read once its entrance has ended.
      await using toasts = await pageModule<typeof ToastModule>(row, "webui/kit/toast.js");

      await row.page.evaluate((module) => {

        module.showToast("Playlist URL copied to clipboard.", { duration: 0, type: "success" });
        module.showToast("Channel numbers assigned. The Tags filter hides some of the channels this changed.", { action: { label: "Undo" }, duration: 0,
          type: "success" });
        module.showToast("A service is not on your list, so PrismCast does not use it for this channel until you add it.", { duration: 0, type: "warning" });
        module.showToast("Upgrade failed: the package manager did not finish.", { duration: 0, type: "error" });
        module.showToast("Settings restored.", { duration: 0, type: "info" });
        module.showToast("Checking your login...", { busy: true, duration: 0, type: "info" });
      }, toasts);
      await row.page.waitForFunction(() => Array.from(document.querySelectorAll("#toast-container .toast")).every((toast) => toast.getAnimations().length === 0));
      findings.push(...await measure(row, measured, { clearOfTabBar: true, selectors: ["#toast-container"] }));
      await row.page.evaluate(() => { document.getElementById("toast-container")?.replaceChildren(); });

      /* Each dialog's box inside the window, and its head and foot, shown modal on its own from the tab and subtab that hold it, since a dialog standing in a
       * hidden panel draws nothing. The address names the tab and the subtab as a link to them does.
       */
      const dialogs = await row.page.evaluate(() => Array.from(document.querySelectorAll("dialog.wizard-modal"), (dialog) => ({ address: "#" +
        [ dialog.closest(".tab-panel")?.id.replace(/^panel-/, ""), dialog.closest(".channels-subtab-panel, .subtab-panel")?.id.replace(/^(channels-)?subtab-/, "") ]
          .filter((part) => part !== undefined).join("/"), id: dialog.id })));

      assert.ok(dialogs.length > 0, "precondition: the page holds its dialogs");

      for(const { address, id } of dialogs) {

        /* eslint-disable no-await-in-loop -- Each dialog shows and closes in turn. */
        await row.page.evaluate((hash) => { location.hash = hash; }, address);
        await settleFrames(row);

        const parts = await row.page.evaluate((dialogId) => {

          (document.getElementById(dialogId) as HTMLDialogElement | null)?.showModal();

          // A dialog whose foot its page writes into its content, Edit Channel's, holds no foot of the shell's own.
          return [ "#" + dialogId + " > .wizard-header", "#" + dialogId + " > .wizard-buttons" ].filter((selector) => document.querySelector(selector) !== null);
        }, id);

        findings.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: parts })).map((finding) => id + ": " + finding));
        findings.push(...await row.page.evaluate((dialogId) => {

          const box = document.getElementById(dialogId)?.getBoundingClientRect();

          return (!box || (box.left < 0) || (box.top < 0) || (box.right > window.innerWidth) || (box.bottom > window.innerHeight)) ?
            [dialogId + ": the dialog's box runs past the window."] : [];
        }, id));
        await row.page.evaluate((dialogId) => { (document.getElementById(dialogId) as HTMLDialogElement | null)?.close(); }, id);
        /* eslint-enable no-await-in-loop */
      }

      // What's new, opened by the version link the Overview's System card holds, with its list and its Upgrade, then the page's question as the Import Channels
      // question asks it.
      await row.page.click(".tab-btn[data-category=\"overview\"]");
      await row.page.click(".version-container [data-click-action=\"" + ACTIONS.openChangelogModal + "\"]");
      await row.page.waitForSelector("#changelog-modal .changelog-content:not([hidden])");
      findings.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: ["#changelog-modal"] })).map((finding) => "changelog-modal: " + finding));
      await row.page.keyboard.press("Escape");

      await using question = await pageModule<typeof QuestionModule>(row, "webui/kit/dialogs/question.js");

      await row.page.evaluate((module) => {

        module.askQuestion({ act: "Import", sentence: "This will replace all existing user channels.", title: "Import Channels?", variant: "danger", wayOut: "Cancel" });
      }, question);
      findings.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: ["#" + QUESTION_IDS.dialog] }))
        .map((finding) => QUESTION_IDS.dialog + ": " + finding));
      await row.page.keyboard.press("Escape");

      // Restart Required and Service Login, each shown modal on its own with the words the server renders in it.
      for(const id of [ "restart-dialog", "login-modal" ]) {

        /* eslint-disable no-await-in-loop -- Each dialog shows and closes in turn. */
        await row.page.evaluate((dialogId) => { (document.getElementById(dialogId) as HTMLDialogElement | null)?.showModal(); }, id);
        findings.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: ["#" + id] })).map((finding) => id + ": " + finding));
        await row.page.evaluate((dialogId) => { (document.getElementById(dialogId) as HTMLDialogElement | null)?.close(); }, id);
        /* eslint-enable no-await-in-loop */
      }

      assert.deepEqual(findings, [], "nothing is cut, off the screen, under the tab bar, scrolling sideways or shortened");
    });

  test("the page pans the channel table with every column Table options has on, and its toolbar row, the Tags filter, the playlist address, a cell's edit " +
    "in place, the row tag menu and the More menu stand whole inside the window at a phone's width", async () => {

    /* Table options has every optional column on, as a person may leave it, so the table runs wider than a phone and the page pans it, its card scrolling
     * nothing, while nothing around it or inside it is cut. A tag of the user's gives the Tags filter a choice to narrow by, so the playlist address's button
     * shows. Each menu and panel opens at its own control, the control scrolled to the window's middle first, as a person brings a control into view before
     * pressing it.
     */
    await using row = await openRow(chrome());

    assert.equal((await postJson(row, "/config/tags", { tag: "phoneread" })).status, 200, "precondition: the tag is created");

    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await showEveryColumn(row);

    await using measured = await measurement(row);
    const wrapper = ".channel-table-wrapper";
    const found = await measure(row, measured, { clearOfTabBar: false, selectors: [ ".channel-summary", ".channels-subtab-row", ".services-link-row", wrapper ] });

    assert.ok(await row.page.evaluate(() => document.documentElement.scrollWidth > document.documentElement.clientWidth),
      "precondition: the page pans the table, wider than a phone");
    const open = async (control: string, menu: string): Promise<void> => {

      await row.page.$eval(control, (element) => { element.scrollIntoView({ block: "center", inline: "center" }); });
      await row.page.click(control);
      await row.page.waitForSelector(menu + ":popover-open");
      found.push(...(await measure(row, measured, { clearOfTabBar: true, selectors: [menu] })).map((finding) => control + ": " + finding));
    };

    // The Tags filter, then the playlist address its narrowing shows, then a row's tags and its More menu, each closed before the next opens.
    await open(".btn-tag-filter", "#" + CHANNEL_MENU_IDS.tagFilter);
    await row.page.click("#" + CHANNEL_MENU_IDS.tagFilter + " .tag-filter-checkbox[data-tag=\"phoneread\"]");
    await row.page.keyboard.press("Escape");
    await open("#playlist-hint-btn", "#" + CHANNEL_MENU_IDS.playlistHint);
    await row.page.keyboard.press("Escape");
    await row.page.evaluate(() => { document.getElementById("tag-filter-toggle")?.click(); });

    for(const [ control, menu ] of [ [ "#display-row-ae .col-tags .editable-cell-button", CHANNEL_MENU_IDS.rowTags ],
      [ "#display-row-ae [data-click-action=\"" + ACTIONS.toggleMoreMenu + "\"]", CHANNEL_MENU_IDS.more ] ] as const) {

      /* eslint-disable no-await-in-loop -- Each menu opens and closes in turn. */
      await open(control, "#" + menu);
      await row.page.keyboard.press("Escape");
      /* eslint-enable no-await-in-loop */
    }

    // A number cell's edit in place, its field standing whole in its cell.
    await row.page.$eval("#display-row-ae .col-chnum", (cell) => { cell.scrollIntoView({ block: "center", inline: "center" }); });
    await row.page.click("#display-row-ae .col-chnum .editable-cell-button");
    await row.page.waitForSelector("#display-row-ae input.inline-edit");
    found.push(...await measure(row, measured, { clearOfTabBar: true, selectors: ["#display-row-ae .col-chnum"] }));

    assert.deepEqual(found, [], "nothing is cut, off the screen, under the tab bar, scrolling sideways or shortened");
  });

  test("the add form with its tag pills, the Profile Reference panel, Manage Tags, and each step of Browse Channels and of Service Setup stand whole inside the " +
    "window at a phone's width", async () => {

    /* A tag of the user's and a deleted builtin tag give Manage Tags each kind of row. The add form opens as a person opens it, its advanced section open, a
     * service and a tag chosen, and then its address naming a site that holds builtin channels, which raises their hint; the Profile Reference panel opens from
     * the form's link. Browse Channels reads a service's channels from an answer given here as the server's discovery answers, holding each state a row shows
     * and a name that runs past a phone's width, and Service Setup is walked through each step, its login's start and end answered here as the server answers
     * them, since the server's own start opens a Chrome window. Each window is read whole as each step draws it, and each row it shows for its parts apart: a
     * field's row, a tag's row in Manage Tags, a service's card and a channel's row in Browse Channels, and a service's row in Service Setup.
     */
    await using row = await openRow(chrome());
    const [deleted] = PREDEFINED_TAGS;

    assert.ok(deleted !== undefined, "precondition: a builtin tag stands to delete");
    assert.equal((await postJson(row, "/config/tags", { tag: "phonetag" })).status, 200, "precondition: the user's tag is created");
    assert.equal((await fetch(row.urlFor("/config/tags/" + encodeURIComponent(deleted)), { method: "DELETE" })).status, 200,
      "precondition: the builtin tag is deleted");

    await row.page.setRequestInterception(true);
    row.page.on("request", (request) => {

      const address = new URL(request.url());
      const slug = /^\/services\/([^/]+)\/channels$/.exec(address.pathname)?.[1];

      if(slug !== undefined) {

        void request.respond({ body: JSON.stringify(browseChannels(decodeURIComponent(slug))), contentType: "application/json", status: 200 });

        return;
      }

      if([ "/auth/login", "/auth/done" ].includes(address.pathname)) {

        void request.respond({ body: JSON.stringify({ success: true }), contentType: "application/json", status: 200 });

        return;
      }

      void request.continue();
    });

    await row.page.setViewport(PHONE);
    await row.load("/#channels");

    await using measured = await measurement(row);
    const found: string[] = [];
    const read = async (label: string, selectors: readonly string[], rows?: string): Promise<void> => {

      found.push(...(await measure(row, measured, { clearOfTabBar: false, selectors })).map((finding) => label + ": " + finding));

      if(rows !== undefined) {

        found.push(...await apart(row, label, rows));
      }
    };
    const pick = async (action: string): Promise<void> => {

      await row.page.evaluate(() => { window.scrollTo(0, 0); });
      await row.page.click("#manage-channels-btn");
      await row.page.click("#manage-channels-menu [data-click-action=\"" + action + "\"]");
    };
    const shown = async (selector: string): Promise<void> => {

      await row.page.waitForFunction((target) => document.querySelector(target)?.checkVisibility() ?? false, {}, selector);
    };

    // The add form, a service and a tag chosen, then its address raising the builtin channels' hint, and the Profile Reference panel its link opens.
    await pick(ACTIONS.showAddChannelForm);
    await shown("#add-channel-form");
    await row.page.click("#add-advanced > summary");
    await row.page.click("#add-channel-form .provider-pill");
    await row.page.click("#add-channel-form .tag-checkbox-label");
    await read("the add form", ["#add-channel-form"], "#add-channel-form .form-row");
    await row.page.$eval("#add-url", (field) => { (field as HTMLInputElement).value = ""; });
    await row.page.type("#add-url", "https://abc.com/watch-live");
    await shown("#add-predefined-hint");
    await read("the add form with its hint", ["#add-channel-form"], "#add-channel-form .form-row");
    await row.page.click("#add-channel-form [data-click-action=\"" + ACTIONS.toggleProfileReference + "\"]");
    await shown("#profile-reference");
    await read("the Profile Reference panel", ["#profile-reference"]);
    await row.page.click("#profile-reference .profile-reference-close");

    // Manage Tags with its rows and a deleted builtin tag's, then a tag's name taken over by its rename field.
    await pick(ACTIONS.openTagManager);
    await shown("#tag-manager-modal");
    await read("Manage Tags", ["#tag-manager-modal"], "#tag-manager-modal .tag-manager-item");
    await row.page.click("#tag-manager-modal .tag-editable[data-tag-name=\"phonetag\"]");
    await shown("#tag-manager-modal .tag-rename-input");
    await read("Manage Tags renaming a tag", ["#tag-manager-modal"], "#tag-manager-modal .tag-manager-item");
    await row.page.keyboard.press("Escape");
    await row.page.click("#tag-manager-modal .wizard-close");

    // Browse Channels' services, then the first service's channels.
    await pick(ACTIONS.openBrowseModal);
    await shown("#browse-content .wizard-provider-card");
    await read("Browse Channels' services", ["#browse-modal"], "#browse-content .wizard-provider-card");
    await row.page.click("#browse-content .wizard-provider-card");
    await shown("#browse-channel-list");
    await read("Browse Channels' channels", ["#browse-modal"], "#browse-channel-list .browse-channel-item");
    await row.page.click("#browse-modal .wizard-close");

    // Service Setup: its services with one more checked, its login, its wait for the login, and once each service's login is skipped, its last step.
    await pick(ACTIONS.openSetupWizard);
    await shown("#setup-content .wizard-hint");
    await read("Service Setup's services", ["#setup-modal"], "#setup-service-list .service-row");
    await row.page.$$eval("#setup-service-list .service-box:not(:checked):not(:disabled)", (boxes) => { (boxes[0] as HTMLInputElement | undefined)?.click(); });
    await row.page.click("#setup-next");
    await shown("#setup-content [data-click-action=\"" + ACTIONS.authStart + "\"]");
    await read("Service Setup's login", ["#setup-modal"]);
    await row.page.click("#setup-content [data-click-action=\"" + ACTIONS.authStart + "\"]");
    await shown("#setup-content .wizard-spinner");
    await read("Service Setup's wait for the login", ["#setup-modal"]);

    const lastStep = async (): Promise<boolean> => row.page.$eval("#setup-content", (content) => content.querySelector(".wizard-step-summary") !== null);

    /* eslint-disable no-await-in-loop -- Each service's login is skipped in turn, the step drawn again before the next. */
    for(let skipped = 0; (skipped < MAX_SETUP_SKIPS) && !await lastStep(); skipped++) {

      await using skip = await row.page.$("#setup-content [data-click-action=\"" + ACTIONS.authSkip + "\"]");

      assert.ok(skip, "precondition: the login step offers Skip");

      await skip.click();
      await row.page.waitForFunction((element) => !element.isConnected, {}, skip);
    }
    /* eslint-enable no-await-in-loop */

    await shown("#setup-content .wizard-step-summary");
    await read("Service Setup's last step", ["#setup-modal"]);

    assert.deepEqual(found, [], "nothing is cut, off the screen, scrolling sideways, shortened or lying over its row's other parts");
  });

  test("Edit Channel on each tab, its Sources list with a chip of each kind and a line of each mark, a row's Settings, a custom source's row and its foot " +
    "stand whole inside the window at a phone's width", async () => {

    /* A saved list ranks the channel's sources automatically, and the channel's own order puts Hulu ahead of the website, so the website's row names the move;
     * Hulu's login is verified, Cox is anchored by the channel and failing, so its row states each on a line of its own, and YouTube TV needs a login, so the
     * Sources list holds a chip of each kind and a line of each mark. A name of the channel's own that runs past a phone's width titles the editor and gives
     * Details a changed field and its foot Revert to Defaults. The editor is read on Details, on Sources, with a row's Settings open, and with a custom source
     * added, whose row opens its Settings with Remove Source. At each reading each field's row and each source's row are read for their parts apart.
     */
    await using row = await openRow(chrome());
    const cox = getResolvedChannel("abc-cox");

    assert.ok(cox, "precondition: the catalog holds abc-cox");

    setServiceOrder([ "direct", "hulu", "cox", "yttv" ]);
    await mutateChannels((data) => {

      data.channels["abc"] = { name: "A Channel Whose Name Runs Past The Width Of A Phone" };
      data.channelSources["abc"] = { anchors: { "abc-cox": true }, automaticRanking: true, first: [ "abc-hulu", "abc", "abc-cox", "abc-yttv" ] };
    });

    for(let failure = 0; failure < 2; failure++) {

      markSourceFailed("abc", { channel: cox, domain: getSourceDomain("abc-cox"), source: "abc-cox" }, "failed");
    }

    markSignInVerified({ id: "hulu", kind: "signIn" });
    markSignInNeedsLogin({ id: "yttv", kind: "signIn" });
    await row.page.setViewport(PHONE);
    await row.load("/#channels");
    await openChannelEditor(row, "#display-row-abc");

    await using measured = await measurement(row);
    const found: string[] = [];
    const read = async (label: string): Promise<void> => {

      found.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: ["#channel-editor"] })).map((finding) => label + ": " + finding));
      found.push(...await apart(row, label, "#channel-editor :is(.form-row, .source-row)"));
    };

    assert.deepEqual(await row.page.$$eval("#channel-editor .source-row .status-chip", (chips) => Array.from(new Set(chips.map((chip) => chip.className))).sort()),
      [ "status-chip", "status-chip status-chip-error", "status-chip status-chip-success", "status-chip status-chip-warning" ],
      "precondition: the Sources list holds a chip of each kind");
    const marks = await row.page.$$eval("#channel-editor .source-line[data-mark]", (lines) => lines.map((line) => line.getAttribute("data-mark")));

    assert.deepEqual(Array.from(new Set(marks)).sort(), [ "down", "held", "up" ], "precondition: the Sources list holds a line of each mark");

    await read("Details");
    await row.page.click("#channel-editor .channel-editor-tab[data-editor-tab=\"sources\"]");
    await read("Sources");
    await row.page.click("#channel-editor .source-row .source-settings-toggle");
    await read("a row's Settings");
    await row.page.click("#channel-editor .source-add-custom");
    await row.page.waitForFunction(() => document.querySelector("#channel-editor .source-row[data-source-key=\"+custom\"] .source-remove")?.checkVisibility() ??
      false);
    await read("a custom source's row");

    assert.deepEqual(found, [], "nothing is cut, off the screen, scrolling sideways, shortened or lying over its row's other parts");
  });

  test("the Services tab before and after an order is saved, its rows' parts apart, Custom Profiles empty and with its table, the profile wizard at each " +
    "step, Export Service Profiles, Import Service Pack, Profile Test and Set Your Service Order stand whole inside the window at a phone's width", async () => {

    /* The Services tab is read before an order is saved, its note above the list saying what saving it leaves out, and then with an order saved: Hulu first, its
     * automatic login on with its risk line and its full note open, Channel Website with its own note, YouTube TV needing a login, and a channel holding an
     * order of its own, so the side column shows each card. A ranked row's parts are read for one lying over another, which the measurement does not read.
     * Custom Profiles is read empty, then with a profile, whose table alone scrolls sideways in its own card. The wizard opens on the profile and is read at
     * each step; Export lists the profile; Import previews a pack whose name runs past a phone's width; Profile Test checks its selectors against answers given
     * here as the server's routes answer them, since the server's own start opens a Chrome window; and Set Your Service Order opens as an upgrade owes it, with
     * no order saved, so it says what saving its list leaves out. Each dialog's box stands inside the window.
     */
    await using row = await openRow(chrome());
    const pack = path.join(row.dataDir, "measure-pack.json");
    const packName = "A Service Pack Whose Name Runs Past The Width Of A Phone";

    await writeFile(pack, JSON.stringify({ channels: { measureOne: {}, measureTwo: {} }, domains: { "measure.example": {} }, name: packName,
      profiles: { measurePack: {} } }));
    await row.page.setRequestInterception(true);
    row.page.on("request", (request) => {

      const answers: Readonly<Record<string, unknown>> = {

        "/config/profiles/test": { success: true },
        "/config/profiles/test/check": { results: { hideSelector: { count: 0, valid: false }, matchSelector: { count: 3, valid: true },
          playSelector: { count: 0, valid: true } }, success: true }
      };
      const answer = answers[new URL(request.url()).pathname];

      void ((answer === undefined) ? request.continue() : request.respond({ body: JSON.stringify(answer), contentType: "application/json", status: 200 }));
    });

    try {

      await row.page.setViewport(PHONE);
      await row.load("/#channels/services");

      // The row loads the page anew between its surfaces, so each reading makes the measurement in the page it reads.
      const findings = async (label: string, selectors: readonly string[]): Promise<string[]> => {

        await using measured = await measurement(row);

        return (await measure(row, measured, { clearOfTabBar: false, selectors })).map((finding) => label + ": " + finding);
      };
      const found: string[] = [];
      const read = async (label: string, selectors: readonly string[]): Promise<void> => {

        found.push(...await findings(label, selectors));
      };
      const shows = async (selector: string): Promise<boolean> => row.page.evaluate((target) => document.querySelector(target)?.checkVisibility() ?? false, selector);
      const until = async (selector: string): Promise<void> => {

        await row.page.waitForFunction((target) => document.querySelector(target)?.checkVisibility() ?? false, {}, selector);
      };

      const dialog = async (label: string, id: string): Promise<void> => {

        await until("#" + id);
        await read(label, ["#" + id]);
        found.push(...await row.page.evaluate((dialogId, name) => {

          const box = document.getElementById(dialogId)?.getBoundingClientRect();

          return (!box || (box.left < 0) || (box.top < 0) || (box.right > window.innerWidth) || (box.bottom > window.innerHeight)) ?
            [name + ": the dialog's box runs past the window."] : [];
        }, id, label));
      };

      // The Services tab before an order is saved, then with one saved.
      assert.ok(await shows("#channels-subtab-services .services-unsaved .service-leave-notice"), "precondition: the note says what saving the list leaves out");
      await read("the Services tab before an order is saved", ["#channels-subtab-services"]);
      found.push(...await apart(row, "the Services tab before an order is saved", "#channels-subtab-services .service-row"));

      await postJson(row, "/config/service-order", { services: [ "hulu", "direct", "yttv" ] });
      await postJson(row, "/config/automatic-login", { enabled: true, service: "hulu" });
      await mutateChannels((data) => {

        data.channelSources["abc"] = { first: [ "abc-hulu", "abc" ] };
      });
      markSignInVerified({ id: "hulu", kind: "signIn" });
      markSignInNeedsLogin({ id: "yttv", kind: "signIn" });
      await row.load("/#channels/services");
      await row.page.click("#channels-subtab-services .service-row[data-tag=\"hulu\"] [data-service-control=\"note\"]");
      await until("#channels-subtab-services .service-row[data-tag=\"hulu\"] .service-login-details");

      assert.deepEqual([ await shows("#own-order-card"), await shows("#channels-subtab-services .service-login-risk") ], [ true, true ],
        "precondition: the side column shows each card, and Hulu's switch its risk line");
      await read("the Services tab with an order saved", ["#channels-subtab-services"]);
      found.push(...await apart(row, "the Services tab with an order saved", "#channels-subtab-services .service-row"));

      // Custom Profiles empty, then with a profile, whose table scrolls sideways in its own card and nothing else does.
      await row.load("/#channels/custom-profiles");
      await read("Custom Profiles with no profile", [ ".channels-subtab-row", "#channels-subtab-custom-profiles .profiles-empty" ]);
      await mutateProfiles((data) => {

        data.profiles["measure-news"] = { channelSelection: { matchSelector: "[data-channel=\"{channel}\"]", strategy: "tileClick" }, description: "A profile.",
          extends: "staticPage" };
        data.domains["measure-news.example"] = { profile: "measure-news", service: "Measure News", serviceTag: "measurenews" };
      });
      await row.load("/#channels/custom-profiles");

      const table = await findings("Custom Profiles with a profile", [ ".channels-subtab-row", ".profile-toolbar", "#channels-subtab-custom-profiles",
        "#channels-subtab-custom-profiles td.profile-key" ]);
      const sideways = table.filter((finding) => finding.includes("div.channel-table-wrapper.profiles-table ") && finding.endsWith(" scrolls sideways."));

      assert.equal(sideways.length, 1, "precondition: the profiles table scrolls sideways in its own card, " + JSON.stringify(table));
      found.push(...table.filter((finding) => !sideways.includes(finding)));

      // The wizard on the profile at each step, Export with the profile, Import with the pack, and Profile Test with its selectors checked.
      await row.page.click("[data-click-action=\"" + ACTIONS.editUserProfile + "\"][data-profile-key=\"measure-news\"]");
      await until("#wizard-modal #wizard-profile-name[readonly]");

      // Edit Service Profile's first step draws the profile's name, which an edit cannot change, in the secondary text, so it never reads lighter than a placeholder.
      assert.equal(await row.page.$eval("#wizard-profile-name", (field) => getComputedStyle(field).color), await resolveInPage(row, "color", "var(--text-secondary)"),
        "Edit Service Profile's read-only Profile Name is drawn in the secondary text");

      for(const step of [ 1, 2, 3, 4, 5 ]) {

        /* eslint-disable no-await-in-loop -- Each step draws and is read in turn. */
        await row.page.click("#wizard-modal .wizard-step[data-step=\"" + String(step) + "\"]");
        await row.page.waitForSelector("#wizard-modal .wizard-step[data-step=\"" + String(step) + "\"][aria-current=\"step\"]");
        await dialog("the profile wizard's step " + String(step), "wizard-modal");
        /* eslint-enable no-await-in-loop */
      }

      await row.page.click("#wizard-modal .wizard-close");
      await row.page.click("#" + PROFILE_EXPORT_BUTTON_ID);
      await dialog("Export Service Profiles", "export-modal");
      await row.page.click("#export-modal .wizard-close");

      const [chooser] = await Promise.all([ row.page.waitForFileChooser(), row.page.click("[data-click-action=\"" + ACTIONS.startServiceImport + "\"]") ]);

      await chooser.accept([pack]);
      await dialog("Import Service Pack", "import-modal");

      // Each label of the pack's summary stands on one line beside the pack's name, which wraps, since a label broken over lines is a squeeze the measurement
      // does not read.
      const summary = await row.page.$$eval("#import-modal .import-summary-table tr", (rows) => rows.map((each) => Array.from(each.cells, (cell) => {

        const range = document.createRange();

        range.selectNodeContents(cell);

        return { lines: new Set(Array.from(range.getClientRects(), ({ top }) => Math.round(top))).size, text: cell.textContent };
      })));

      assert.ok(summary.some(([ , value ]) => (value?.text === packName) && (value.lines > 1)), "precondition: the pack's name wraps beside its label");
      found.push(...summary.flatMap(([label]) => (label && (label.lines > 1)) ? ["Import Service Pack: the label " + label.text + " breaks over lines."] : []));
      await row.page.click("#import-modal .wizard-close");

      // The page module's handle belongs to this document, so it is let go before the next load.
      {

        await using profileTest = await pageModule<typeof ProfileTestModule>(row, "webui/profiles/test.js");

        await row.page.evaluate(async (module) => {

          await module.runProfileTest("measure-news.example", { hideSelector: ")", matchSelector: ".tile", playSelector: ".play" });
          await module.checkSelectors();
        }, profileTest);
      }

      await until("#test-selector-results .selector-check-table");
      await dialog("Profile Test", "test-modal");

      // Set Your Service Order as an upgrade owes it, with no order saved, its rows' parts apart.
      await postJson(row, "/config/service-order", { services: [] });
      CONFIG.channels.servicesUpgrade = "prompt";
      await row.load("/");
      await dialog("Set Your Service Order", "services-prompt");
      assert.ok(await shows("#services-prompt .service-leave-notice"), "precondition: the prompt says what saving its list leaves out");
      found.push(...await apart(row, "Set Your Service Order", "#services-prompt .service-row"));

      assert.deepEqual(found, [], "nothing is cut, off the screen, scrolling sideways, shortened or lying over its row's other parts");
    } finally {

      CONFIG.channels.servicesUpgrade = "done";
      setServiceOrder([]);
    }
  });

  test("Logs with its level filter, Reload History and the stream's state over a history whose lines run past a phone's width, then the console notice and a " +
    "failed load, stands whole inside the window at a phone's width", async () => {

    /* The logs route's answer is given here as the route gives it: first a history holding a line of each level, a sentence longer than a phone's width and an
     * address with no space in it, then the notice that the log is written to the console, then an answer that is no JSON, whose failure the viewer says. Each
     * is drawn by Reload History and read with the page at its top. The viewer scrolls its own lines, so a line is read inside it, and a line running past its
     * width would scroll it sideways. The controls' parts are read for one lying over another, and each level's radio for standing inside its segment, which
     * the measurement does not read.
     */
    await using row = await openRow(chrome());
    const entry = (level: string, message: string, categoryTag?: string): unknown => ({ categoryTag, level, message, timestamp: "2026/01/02 03:04:05.006 PM" });
    const history = [ entry("info", "A tune began on a channel whose name and source together run well past the width of a phone's screen."),
      entry("error", "The guide answered nothing.", "tuning"), entry("warn", "A source asked for a login.", "tuning"), entry("debug", "A check ran.", "recovery"),
      entry("info", "Fetched https://example.test/an/address/with/no/space/in/it/that/runs/past/the/width/of/a/phone/0123456789abcdefghij.m3u8") ];
    const answers = [
      { body: JSON.stringify({ entries: history, filtered: history.length, mode: "file", total: history.length }), label: "the history", shows: "[2026/01/02" },
      { body: JSON.stringify({ entries: [], filtered: 0, mode: "console", total: 0 }), label: "the console notice", shows: "File logging is disabled." },
      { body: "An answer that is no JSON.", label: "a failed load", shows: "Error loading logs: " }
    ] as const;
    let answer: string = answers[0].body;

    await row.page.setRequestInterception(true);
    row.page.on("request", (request) => {

      void ((new URL(request.url()).pathname === "/logs") ? request.respond({ body: answer, contentType: "application/json", status: 200 }) : request.continue());
    });
    await row.page.setViewport(PHONE);
    await row.load("/#logs");
    await row.page.waitForFunction(() => document.getElementById("sse-status")?.textContent.includes("Live") ?? false);

    await using measured = await measurement(row);
    const found: string[] = [];

    for(const { body, label, shows } of answers) {

      /* eslint-disable no-await-in-loop -- Each answer is drawn and read in turn. */
      answer = body;
      await row.page.click("[data-click-action=\"" + ACTIONS.reloadLogs + "\"]");
      await row.page.waitForFunction((start) => document.getElementById("log-container")?.textContent.startsWith(start) ?? false, {}, shows);
      await row.page.evaluate(() => { window.scrollTo(0, 0); });
      found.push(...(await measure(row, measured, { clearOfTabBar: true, selectors: [ ".log-controls", "#log-container" ] })).map((finding) => label + ": " +
        finding));
      /* eslint-enable no-await-in-loop */
    }

    // The controls' parts apart: the level, Reload History and the stream's state, the level's label and its choices, and each choice from the next.
    for(const rows of [ ".log-controls", ".log-controls .log-level", ".log-controls .log-level-choices" ]) {

      // eslint-disable-next-line no-await-in-loop -- Each row of parts is read in turn.
      found.push(...await apart(row, "Logs", rows));
    }

    found.push(...await row.page.evaluate(() => {

      const inside = (inner: DOMRect, outer: DOMRect): boolean => (inner.left >= (outer.left - 0.5)) && (inner.right <= (outer.right + 0.5)) &&
        (inner.top >= (outer.top - 0.5)) && (inner.bottom <= (outer.bottom + 0.5));

      return Array.from(document.querySelectorAll(".log-level-choice"), (choice) => {

        const radio = choice.querySelector("input");

        return (radio && inside(radio.getBoundingClientRect(), choice.getBoundingClientRect())) ? [] : [choice.textContent + "'s radio stands outside its segment."];
      }).flat();
    }));

    assert.deepEqual(found, [], "nothing is cut, off the screen, under the tab bar, scrolling sideways, shortened or lying over another of the controls");
  });

  test("Settings' General, Advanced with each section open and Backup stand whole inside the window at a phone's width with a bottom safe-area inset, " +
    "the save bar standing above the tab bar and every control the keys reach standing above the save bar", async () => {

    /* Chrome is told the screen's bottom safe-area inset before the page loads, as a phone with a home indicator reports it, so the tab bar keeps the inset's
     * room and the save bar must stand above it. A restart setting saved on each subtab gives its row the changed dot, the reset and the waiting sentence, and
     * the server opens the Advanced section that holds one; a variable the environment sets gives a General row its notice and the tab the environment notice;
     * and a save the server refuses gives a row its refusal. Each subtab is read whole, its rows' words and controls apart, and on General the keys walk the
     * form's controls, each read standing above the save bar where it floats. Backup shows neither the save bar nor the Reset to Defaults, which have no
     * setting to act on there.
     */
    await using row = await openRow(chrome());

    assert.equal((await postJson(row, "/config", { paths: { logFile: path.join(row.dataDir, "held.log") }, server: { port: 5591 } })).status, 200,
      "precondition: the restart settings are saved, held for a restart");
    process.env["HDHR_FRIENDLY_NAME"] = "A Tuner Whose Name Runs Past The Width Of A Phone";

    try {

      await row.page.setViewport(PHONE);

      await using session = await row.page.createCDPSession();

      await session.send("Emulation.setSafeAreaInsetsOverride", { insets: { bottom: SAFE_AREA_INSET, bottomMax: SAFE_AREA_INSET, left: 0, right: 0, top: 0 } });
      await row.load("/#config/settings");

      assert.equal(await resolveInPage(row, "padding-bottom", "env(safe-area-inset-bottom)"), String(SAFE_AREA_INSET) + "px",
        "precondition: the page reads the inset");

      await using measured = await measurement(row);
      const found: string[] = [];
      const read = async (label: string, selectors: readonly string[], rows: readonly string[]): Promise<void> => {

        found.push(...(await measure(row, measured, { clearOfTabBar: false, selectors })).map((finding) => label + ": " + finding));

        for(const each of rows) {

          // eslint-disable-next-line no-await-in-loop -- Each row kind is read on the one page in turn.
          found.push(...await apart(row, label, each));
        }
      };
      const shows = async (selector: string): Promise<boolean> => row.page.evaluate((target) => document.querySelector(target)?.checkVisibility() ?? false, selector);

      // General, then with the server's refusal of an empty host, which it names in its answer.
      assert.ok(await shows("#subtab-settings .form-group:has(.modified-dot) .form-pending:not([hidden])"), "precondition: a changed row shows its waiting sentence");
      assert.ok(await shows("#panel-config .warning") && await shows("#subtab-settings .form-env"), "precondition: the environment's notices show");
      await read("General", [ "#panel-config .subtab-row", "#panel-config .warning", "#subtab-settings" ], [ ".subtab-row", "#subtab-settings .form-row",
        "#subtab-settings .form-control" ]);
      await row.page.$eval("#server-host", (field) => {

        (field as HTMLInputElement).value = "";
        field.dispatchEvent(new Event("input", { bubbles: true }));
      });

      const refused = row.page.waitForResponse((response) => (response.url() === row.urlFor("/config")) && (response.request().method() === "POST"));

      await row.page.click("#save-btn");
      await refused;
      await row.page.waitForSelector("#subtab-settings .form-error");
      await read("General with a refusal", ["#subtab-settings"], []);

      // The save bar where it floats over the form, the page scrolled to the form's middle, at a phone's width and at the narrowest a phone gives the page, then
      // each control the keys reach from the form's first.
      for(const width of [ PHONE.width, NARROWEST_PHONE ]) {

        /* eslint-disable no-await-in-loop -- Each width is read on the one page in turn. */
        await row.page.setViewport({ ...PHONE, width });
        await row.page.evaluate(() => { window.scrollTo(0, document.documentElement.scrollHeight / 2); });

        const label = "the save bar at " + String(width) + " pixels";

        found.push(...(await measure(row, measured, { clearOfTabBar: true, selectors: ["#settings-buttons"] })).map((finding) => label + ": " + finding));
        found.push(...await apart(row, label, "#settings-buttons"));
        found.push(...await row.page.evaluate((name) => {

          const bar = document.getElementById("settings-buttons")?.getBoundingClientRect();
          const tabBar = document.querySelector(".tab-bar")?.getBoundingClientRect();

          return (!bar || !tabBar || (bar.bottom > (tabBar.top + 0.5))) ? [name + ": the save bar does not stand above the tab bar."] : [];
        }, label));
        /* eslint-enable no-await-in-loop */
      }

      await row.page.setViewport(PHONE);
      found.push(...await walkGeneral(row));

      // Advanced with each section open, its rows' words and controls apart, and each section's header.
      await row.page.click(".subtab-btn[data-subtab=\"advanced\"]");
      await row.page.$$eval("#subtab-advanced details.advanced-section:not([open]) > summary", (summaries) => {

        for(const summary of summaries) {

          summary.click();
        }
      });
      assert.ok(await shows("#subtab-advanced .form-group:has(.modified-dot) .form-pending:not([hidden])"),
        "precondition: the changed Advanced row shows its waiting sentence");
      await read("Advanced", ["#subtab-advanced"], [ "#subtab-advanced .section-header", "#subtab-advanced .form-row", "#subtab-advanced .form-control" ]);

      // Advanced again at the narrowest a phone gives the page, where a long value's field and its reset take the whole of a stacked row's line.
      await row.page.setViewport({ ...PHONE, width: NARROWEST_PHONE });
      await read("Advanced at " + String(NARROWEST_PHONE) + " pixels", ["#subtab-advanced"], ["#subtab-advanced .form-control"]);
      await row.page.setViewport(PHONE);

      // Backup, its cards and the configuration file's path, with neither the save bar nor the Reset to Defaults shown.
      await row.page.click(".subtab-btn[data-subtab=\"backup\"]");
      await read("Backup", [ "#subtab-backup", "#panel-config .config-path" ], [ "#subtab-backup .backup-acts", ".subtab-row" ]);
      assert.deepEqual([ await shows("#settings-buttons"), await shows(".subtab-reset") ], [ false, false ], "Backup shows neither the save bar nor Reset to Defaults");

      assert.deepEqual(found, [], "nothing is cut, off the screen, scrolling sideways, shortened, lying over its row's other parts or standing under the save bar");
    } finally {

      delete process.env["HDHR_FRIENDLY_NAME"];
    }
  });

  test("at a phone's width with a larger text size, each control the keys reach on Settings' General stands clear of the save bar wrapped past two lines",
    async () => {

      /* A person's larger text setting raises the browser's default text size, which the page's root keeps, so the save bar's count and acts grow and wrap onto
       * more lines than a figure kept by hand would allow for. A setting is edited so the count shows beside Discard Changes, the bar's widest state.
       */
      await using row = await openRow(chrome());
      await using session = await row.page.createCDPSession();

      await row.page.setViewport(PHONE);
      await session.send("Page.setFontSizes", { fontSizes: { standard: LARGER_TEXT_SIZE } });
      await row.load("/#config/settings");
      await row.page.$eval("#hdhr-friendlyName", (field) => {

        (field as HTMLInputElement).value = "An Edited Tuner";
        field.dispatchEvent(new Event("input", { bubbles: true }));
      });
      await settleFrames(row);

      const lines = await row.page.evaluate(() => new Set(Array.from(document.querySelectorAll("#settings-buttons > *"),
        (part) => part.getBoundingClientRect()).filter(({ height }) => height > 0).map(({ top }) => Math.round(top))).size);

      assert.ok(lines > 2, "precondition: the save bar stands past two lines; it stands on " + String(lines));
      assert.deepEqual(await walkGeneral(row), [], "no control the keys reach stands under the save bar");
    });

  test("the Overview with its login lines and stream rows, Help and the API Reference with their tables in their scroll boxes, and the debug page stand whole " +
    "inside the window at a phone's width", async () => {

    /* The page is served under a host whose name runs past a phone's width with no hyphen to break at, as a proxy may name it, so the Overview's addresses in running
     * text must break to fit. A service and a site whose name runs past a phone's width each need a login, so the Overview shows its login lines. The streams table
     * holds a stream of each kind its rows draw, drawn by the status display's own writer: a capture with hardware acceleration, its details open, a native stream that
     * left a source mid-stream, its details open with the sources it tried, and a capture whose channel and show names run past a phone's width. Each row's cells are
     * read for one lying over another. An API Reference table runs past its scroll box and a code block past its own box, each of which scrolls sideways by design and
     * is read as such, and a table cell's code never breaks inside a run of letters. On the debug page each box stands its column's gap clear of its label.
     */
    await using row = await openRow(chrome());
    const host = "ahostwhosenamerunspastthewidthofaphoneandthensome.test:5589";

    assert.equal((await postJson(row, "/config/channels", { channelNumber: "", channelSelector: "", guideTitle: "", hdhrEnabled: "true", key: "long-site",
      logoUrl: "", name: "Long Site", profile: "", stationId: "", tags: "", url: "https://" + LONG_SITE + "/live" })).body["success"], true,
    "precondition: the site's channel is created");
    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });
    markSignInNeedsLogin({ domain: LONG_SITE, kind: "site" });
    await row.page.setRequestInterception(true);
    row.page.on("request", (request) => {

      void (request.isNavigationRequest() ? request.continue({ headers: { ...request.headers(), "x-forwarded-host": host } }) : request.continue());
    });
    await row.page.setViewport(PHONE);
    await row.load("/#overview");
    await row.page.waitForFunction(() => document.getElementById("health-popover-state")?.textContent !== "Connecting");

    assert.ok(await row.page.$eval("#overview-playlist-url", (code, named) => code.textContent.includes(named), host),
      "precondition: the Overview's playlist address names the long host");

    await using measured = await measurement(row);
    await using handlers = await pageModule<typeof HandlersModule>(row, "webui/status/handlers.js");
    await using render = await pageModule<typeof RenderModule>(row, "webui/kit/render.js");
    await using components = await pageModule<typeof ComponentsModule>(row, "routes/kit/components.shared.js");
    const found: string[] = [];
    const now = Date.now();
    const attempt = (label: string, domain: string, phrase: string | null, failedMidStream?: true): unknown => ({ durationMs: 5000, failedMidStream, icon: { domain },
      label, phrase, settledAt: now - 60000 });
    const streams = [
      { ...createInitialStreamStatus({ captureCodec: "hevc", channelName: "Measure Channel", hardwareAccelerated: true, numericStreamId: 1, serviceName: "Hulu",
        startTime: now - 4320000, url: "https://www.hulu.com/live" }), clientCount: 2, clients: [ { count: 1, type: "hls" }, { count: 1, type: "mpegts" } ],
      duration: 4320, heardAt: now, showName: "A Show", sourceAttempts: [attempt("Hulu", "hulu.com", null)] },
      { ...createInitialStreamStatus({ channelName: "Native Channel", numericStreamId: 2, serviceName: "Channel Website", startTime: now - 1440000,
        streamingMode: "native", url: "https://example.test/native" }), clientCount: 1, clients: [{ count: 1, type: "hls" }], duration: 1440, health: "buffering",
      heardAt: now, showName: "Another Show", sourceAttempts: [ attempt("Sling TV", "sling.com", "asked for a login", true),
        attempt("Channel Website", "example.test", null) ] },
      { ...createInitialStreamStatus({ captureCodec: "h264", channelName: LONG_CHANNEL, numericStreamId: 3, serviceName: "", startTime: now - 200000,
        url: "https://example.test/an/address/that/runs/past/the/width/of/a/phone" }), clientCount: 1, clients: [{ count: 1, type: "mpegts" }], duration: 200,
      escalationLevel: 1, health: "recovering", heardAt: now,
      showName: "A Show Whose Name Runs Past The Width Of A Phone And Then Some" }
    ];

    await row.page.evaluate((module, kit, shared, views) => {

      const streamData = Object.fromEntries(views.map((view) => [ String((view as { id: number }).id), view ]));
      const ctx = { document, externals: { channelDisplayHtml: shared.channelDisplayHtml, serviceIconHtml: kit.serviceIconHtml },
        state: { ...module.createInitialState(), expandedStreams: { "1": true, "2": true }, streamData } } as unknown as HandlersModule.HandlerContext;

      module.renderStreamsTable(ctx);
    }, handlers, render, components, streams);

    assert.equal(await row.page.$$eval("#streams-tbody .stream-row", (rows) => rows.length), streams.length, "precondition: the streams table holds each stream");
    assert.equal(await row.page.$$eval("#streams-tbody .details-source", (lines) => lines.length), 2, "precondition: a stream's details list the sources it tried");
    found.push(...(await measure(row, measured, { clearOfTabBar: false, selectors: [ "#overview-status", "#overview-get-started", "#overview-attention",
      "#panel-overview .overview-section" ] })).map((finding) => "Overview: " + finding));
    found.push(...await apart(row, "Overview", "#login-alert-lines .login-alert-row"));
    found.push(...await apart(row, "Overview", "#streams-tbody .stream-row"));

    /* The long channel name keeps at least half its card's width, its row's show, running time and clients stand on a line beneath its name, and each login
     * line's dot stands on its name's first line, since a name narrowed to a few words a line, a row's facts squeezed beside its name and a dot alone above its
     * name are squeezes the measurement does not read.
     */
    found.push(...await row.page.evaluate((name) => {

      const card = document.getElementById("streams-container");
      const text = Array.from(document.querySelectorAll("#streams-tbody .stream-row .channel-text")).find((each) => each.textContent === name);
      const width = text?.getBoundingClientRect().width ?? 0;
      const stream = text?.closest(".stream-row");
      const nameBottom = stream?.querySelector(".stream-info")?.getBoundingClientRect().bottom ?? 0;
      const beside = [ ".stream-show", ".stream-duration", ".stream-clients" ].filter((cell) => ((stream?.querySelector(cell)?.getBoundingClientRect().top ??
        0) + 0.5) < nameBottom);

      return [ ...((!card || (width < (card.getBoundingClientRect().width / 2))) ?
        ["Overview: the long channel name is narrowed to " + String(Math.round(width)) + " pixels, under half its card's width."] : []),
      ...beside.map((cell) => "Overview: the long channel's " + cell + " stands beside its name rather than beneath it.") ];
    }, LONG_CHANNEL));
    found.push(...(await loginDotsApart(row)).map((finding) => "Overview: " + finding));

    /* Each of Help's pieces that holds a table or a code block, the API Reference's sections among them, is opened in turn by its address. A reference table's
     * scroll box and a code block each read as scrolling sideways where what it holds runs past it, and a table cell's code wraps only where text may break, at
     * a space, a slash or a hyphen, and never inside a run of letters and digits.
     */
    const sideways: string[] = [];
    const pieces = await row.page.$$eval(".help-piece", (views) => views.filter((view) => view.querySelector("table, pre"))
      .map((view) => view.querySelector(".help-title")?.id ?? ""));

    await row.page.click(".tab-btn[data-category=\"help\"]");

    for(const piece of pieces) {

      /* eslint-disable no-await-in-loop -- Each piece is read in turn. */
      await row.page.evaluate((hash) => {

        location.hash = hash;
        window.scrollTo(0, 0);
      }, "#help/" + piece);

      const view = "#" + panelIdOf(HELP_PIECE_GROUP, piece);
      const findings = await measure(row, measured, { clearOfTabBar: false, selectors: [view] });

      sideways.push(...findings.filter((finding) => [ "div.table-scroll ", "pre " ].some((box) => finding.startsWith(box)) && finding.endsWith(" scrolls sideways.")));
      found.push(...findings.filter((finding) => !sideways.includes(finding)).map((finding) => "help " + piece + ": " + finding));
      found.push(...await row.page.$$eval(view + " td code", (codes) => codes.filter((code) => {

        const text = code.firstChild;
        const words = code.textContent;
        const range = document.createRange();

        if(!text) {

          return false;
        }

        const tops = Array.from({ length: words.length }, (_unused, index) => {

          range.setStart(text, index);
          range.setEnd(text, index + 1);

          return range.getBoundingClientRect().top;
        });

        return tops.some((top, index) => (index > 0) && (Math.abs(top - (tops[index - 1] ?? top)) > 1) && /[a-z0-9]/i.test(words.charAt(index - 1)) &&
          /[a-z0-9]/i.test(words.charAt(index)));
      }).map((code) => "help " + piece + ": " + code.textContent + " breaks inside a run of letters.")));
      /* eslint-enable no-await-in-loop */
    }

    assert.ok(pieces.includes("api-services"), "precondition: the walk reads the API Reference's sections");
    assert.ok(sideways.some((finding) => finding.startsWith("div.table-scroll ")), "precondition: a reference table runs past its scroll box");

    // The debug page, its acts, its field and its cards, with each box its column's gap clear of its label.
    await row.load("/debug");

    await using debugMeasured = await measurement(row);

    found.push(...(await measure(row, debugMeasured, { clearOfTabBar: false, selectors: [".debug-container"] })).map((finding) => "debug: " + finding));
    found.push(...await apart(row, "debug", ".debug-row"));
    found.push(...await row.page.$$eval(".debug-row", (rows) => rows.flatMap((each) => {

      const box = each.querySelector("input")?.getBoundingClientRect();
      const label = each.querySelector("label");
      const gap = parseFloat(getComputedStyle(each.closest(".debug-section") ?? each).columnGap);

      return (box && label && ((label.getBoundingClientRect().left - box.right) < (gap - 0.5))) ? ["debug: " + label.textContent + "'s box stands in its label's gap."] :
        [];
    })));

    assert.deepEqual(found, [], "nothing is cut, off the screen, scrolling sideways, shortened, lying over its row's other parts or breaking an endpoint's code");
  });

  test("the phone's tab bar floats 14 pixels clear of the window's sides and above its foot or a deeper bottom safe-area inset, its labels above the inset, the " +
    "selected tab alone on the lozenge, and a panel's end clears it", async () => {

    /* The page loads with no inset, then again once Chrome is told the screen's bottom safe-area inset, as a phone with a home indicator reports it, which the
     * capsule floats above. Each tab draws the lozenge's shape in its ::before, and the selected tab alone gives it the pill's color, which its fill and its
     * overhang's shadows take. Each load selects the first tab, so the lozenge is read once more with a later tab selected, which tells the selected tab's lozenge
     * from the first tab's.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(PHONE);

    await using session = await row.page.createCDPSession();

    // Each tab's lozenge as Chrome draws its ::before: its color, its fill, whether it draws at all, and whether its tab is the selected one.
    const readLozenges = async (): Promise<{ color: string; drawn: boolean; fill: string; selected: boolean }[]> => row.page.evaluate(
      ({ attribute, buttonAttribute }) => {

        const chosen = document.documentElement.getAttribute(attribute);

        return Array.from(document.querySelectorAll(".tab-bar .tab-btn"), (button) => {

          const lozenge = getComputedStyle(button, "::before");

          return { color: lozenge.color, drawn: (lozenge.content !== "none") && (lozenge.boxShadow !== "none"), fill: lozenge.backgroundColor,
            selected: button.getAttribute(buttonAttribute) === chosen };
        });
      }, MAIN_TAB_GROUP);
    const clear = "rgba(0, 0, 0, 0)";

    for(const inset of [ 0, SAFE_AREA_INSET ]) {

      /* eslint-disable no-await-in-loop -- Each inset is read on the one page in turn. */
      await session.send("Emulation.setSafeAreaInsetsOverride", { insets: { bottom: inset, bottomMax: inset, left: 0, right: 0, top: 0 } });
      await row.load("/#overview");

      const label = "with a " + String(inset) + "-pixel inset";

      assert.equal(await resolveInPage(row, "padding-bottom", "env(safe-area-inset-bottom)"), String(inset) + "px", "precondition " + label + ": the page reads it");

      await row.page.evaluate(() => { window.scrollTo(0, document.documentElement.scrollHeight); });
      await settleFrames(row);

      const { bar, buttons, end, height, width } = await row.page.evaluate(() => {

        const panel = document.getElementById("panel-overview");

        return {

          bar: document.querySelector(".tab-bar")?.getBoundingClientRect().toJSON() as { bottom: number; left: number; right: number; top: number } | undefined,
          buttons: Array.from(document.querySelectorAll(".tab-bar .tab-btn"), (button) => button.getBoundingClientRect().bottom),
          end: panel ? (panel.getBoundingClientRect().bottom - parseFloat(getComputedStyle(panel).paddingBottom)) : Number.POSITIVE_INFINITY,
          height: window.innerHeight,
          width: document.documentElement.clientWidth
        };
      });
      const lozenges = await readLozenges();
      const pill = await resolveInPage(row, "color", "var(--glass-pill)");
      /* eslint-enable no-await-in-loop */

      assert.ok(bar, "precondition " + label + ": the page holds the tab bar");
      assert.deepEqual({ bottom: Math.round(height - bar.bottom), left: Math.round(bar.left), right: Math.round(width - bar.right) },
        { bottom: Math.max(14, inset), left: 14, right: 14 }, label + ", the tab bar floats 14 pixels clear of each side and above the foot or the inset");
      assert.equal(buttons.length, MAIN_TABS.length, "precondition " + label + ": the tab bar holds every main tab");
      assert.deepEqual(buttons.filter((bottom) => bottom > (height - inset + 0.5)), [], label + ", every tab's label stands above the inset");
      assert.ok(end <= (bar.top + 0.5), label + ", the panel's end clears the tab bar");
      assert.deepEqual(lozenges.filter(({ selected }) => selected).map(({ color, drawn, fill }) => ({ color, drawn, fill })),
        [{ color: pill, drawn: true, fill: pill }], label + ", the selected tab draws the lozenge, its fill and its overhang, in the pill's color");
      assert.deepEqual(lozenges.filter(({ selected }) => !selected).map(({ color }) => color), Array.from({ length: MAIN_TABS.length - 1 }, () => clear),
        label + ", every other tab's lozenge is transparent");
    }

    await row.page.click(".tab-bar .tab-btn[" + MAIN_TAB_GROUP.buttonAttribute + "=\"logs\"]");
    await settleFrames(row);

    const moved = await readLozenges();
    const shade = await resolveInPage(row, "color", "var(--glass-pill)");

    assert.deepEqual(moved.map(({ selected }) => selected), MAIN_TABS.map(({ id }) => id === "logs"), "precondition: the Logs tab is the selected one");
    assert.deepEqual(moved.map(({ color, fill }) => [ color, fill ]), MAIN_TABS.map(({ id }) => ((id === "logs") ? [ shade, shade ] : [ clear, clear ])),
      "with the Logs tab selected, its lozenge alone draws in the pill's color, and the first tab's is transparent");
  });

  test("at the narrowest phone's width with a larger text size, every tab stands inside the tab bar's capsule with its label whole", async () => {

    /* A person's larger text setting raises the browser's default text size, which the page's root keeps, so each tab's icon and label grow while the capsule
     * shares the window's width evenly among the tabs. Each tab's box is read against the capsule's, within half a pixel, and each label against its tab's
     * width, past which a label too wide for its tab would scroll.
     */
    await using row = await openRow(chrome());
    await using session = await row.page.createCDPSession();

    await row.page.setViewport({ ...PHONE, width: NARROWEST_PHONE });
    await session.send("Page.setFontSizes", { fontSizes: { standard: LARGER_TEXT_SIZE } });
    await row.load("/#overview");
    await settleFrames(row);

    const { root, tabs } = await row.page.evaluate(() => {

      const capsule = document.querySelector(".tab-bar")?.getBoundingClientRect();

      return { root: getComputedStyle(document.documentElement).fontSize, tabs: Array.from(document.querySelectorAll<HTMLElement>(".tab-bar .tab-btn"), (tab) => {

        const { left, right } = tab.getBoundingClientRect();

        return { id: tab.getAttribute("data-category") ?? "", inside: (capsule !== undefined) && (left >= (capsule.left - 0.5)) && (right <= (capsule.right + 0.5)),
          whole: tab.scrollWidth <= tab.clientWidth };
      }) };
    });

    assert.equal(root, String(LARGER_TEXT_SIZE) + "px", "precondition: the page's root takes the larger text size");
    assert.ok(tabs.length > 0, "precondition: the tab bar holds its tabs");
    assert.deepEqual(tabs.filter(({ inside, whole }) => !inside || !whole), [], "every tab stands inside the capsule with its label whole");
  });

  test("every tab, subtab, dialog, menu and panel the served page holds has a measurement among the rows above", async () => {

    /* Each surface is found in the page as it is served, each tab's and subtab's panel, each dialog, and each menu and panel the page opens as a popover, by its
     * kind and never from a list, and each must stand among the surfaces the readings of the rows above have read inside, past a tab's title and a dialog's head
     * and foot, which the first row reads for every tab and dialog alike. A surface the page gains with no reading of its content at a phone's width fails here,
     * rather than going unread. The rows of a file run in the order they are written, this one last, in one process.
     */
    await using row = await openRow(chrome());

    await row.page.setViewport(PHONE);
    await row.load("/");

    const surfaces = await row.page.evaluate((kinds) => Array.from(document.querySelectorAll(kinds), (surface) => surface.id || surface.outerHTML.slice(0, 60)),
      SURFACES);

    assert.ok(READ_SURFACES.size > 0, "precondition: the rows above ran in this process and read the page");
    assert.ok(surfaces.length > 0, "precondition: the page holds its surfaces");
    assert.deepEqual(surfaces.filter((surface) => !READ_SURFACES.has(surface)), [], "every surface the page holds has a measurement");
  });
});
