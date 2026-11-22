/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicesPanel.test.ts: Tests for the automatic login switches the Services tab's service rows carry: which rows carry one and where it stands in the row, how it
 * reads the running list, the form of its label and its accessible name, the note and the risk line beside it and the description that names them, and the lists
 * that carry none. Each row renders a list over the builtin catalog with no channel listed and reads it through a synthetic document, so a row reads the markup a
 * page would; the rest of the panel is the DOM runtime's to drive.
 */
import { afterEach, describe, test } from "node:test";
import { generateServiceList, generateServicesPanel, generateUpgradePromptModal } from "./servicesPanel.ts";
import { isAutomaticLoginSwitchOn, offersAutomaticLogin, setServiceOrder } from "../../../config/services.ts";
import { ACTIONS } from "../../clientActions.ts";
import { CONFIG } from "../../../config/index.ts";
import type { Element } from "happy-dom";
import type { Nullable } from "../../../types/index.ts";
import { SIGN_INS } from "../../../providers/index.ts";
import assert from "node:assert/strict";
import { generateChannelsPanel } from "./table.ts";
import { withDocument } from "../../../testing.helpers.ts";

// What a row's switch shows and says: its service, the switch's label, accessible name, data-label and state, the note and the risk line beside it, and the ids
// its description names, each resolved to the words of the element carrying it in the same row.
interface SwitchReading {

  readonly checked: boolean;
  readonly dataLabel: Nullable<string>;
  readonly described: readonly Nullable<string>[];
  readonly label: string;
  readonly name: Nullable<string>;
  readonly note: Nullable<string>;
  readonly risk: Nullable<string>;
  readonly tag: string;
}

// The words the owner ruled for each note: a service that logs back in with the password Chrome saved, the step sentences its sign-in record adds, Channel
// Website's note with the sentences on how PrismCast finds a site's lapsed link, a TV Everywhere service's under its own name, and the risk line under a switch
// that asks Chrome.
const routeNote = (name: string): string => "When " + name + " logs you out, PrismCast logs back in with the password Chrome saved. If the login page shows a box " +
  "for agreeing to its terms, PrismCast ticks it.";
const agreeNote = (name: string): string => " If " + name + " asks you to agree to its terms before you log in, PrismCast agrees.";
const REMEMBER_NOTE = " It also ticks the box that keeps you signed in.";
const CHANNEL_WEBSITE_NOTE = "When a channel website asks you to sign in with your TV provider, whether for the first time or after its link lapses, PrismCast does " +
  "it for you through a service you are logged in to. It uses no password, and the only thing it types is your TV provider's name. If the site shows a terms " +
  "prompt, PrismCast agrees to it the way you would, and with YouTube TV it chooses your Google account when Google shows only one and continues past Google's " +
  "request to share it with the site. PrismCast checks about once a day while nothing is playing. On sites it cannot check, it finds out only when a tune " +
  "reaches the site, so that tune uses another source or fails, and PrismCast then tries to sign you in for the next one.";
const FOX_ONE_NOTE = "When Fox One asks you to sign in with your TV provider, whether for the first time or after its link lapses, PrismCast does it for you " +
  "through a service you are logged in to. It uses no password, and the only thing it types is your TV provider's name. If Fox One shows a terms prompt, " +
  "PrismCast agrees to it the way you would, and with YouTube TV it chooses your Google account when Google shows only one and continues past Google's request " +
  "to share it with Fox One.";
const RISK_LINE = "While this is on, any page of a site whose login Chrome saved can ask Chrome for that login without a prompt. It may not start working until " +
  "Chrome's next quiet restart.";

// The sign-in records whose automatic login has a route, and those whose route asks Chrome for the saved login.
const ROUTE_RECORDS = SIGN_INS.filter(({ route }) => route !== undefined);
const ASKS_CHROME = ROUTE_RECORDS.filter(({ route }) => route === "askChrome").map(({ id }) => id).toSorted();

// The Services tab's list over the builtin catalog with no channel listed: Channel Website and Hulu ranked, every other service in Other Services, each switch
// reading the running list.
const tabList = (): string => generateServiceList({ idPrefix: "services", isAnchored: () => false, isAutomaticLoginSwitchOn, listing: [], order: [ "direct", "hulu" ] });

/**
 * Reads every row of a list that carries a switch, with what its switch shows and says.
 * @param html - The list's HTML.
 * @returns Each such row's reading, in the list's order.
 */
function readSwitches(html: string): SwitchReading[] {

  return withDocument(html, (window) => Array.from(window.document.querySelectorAll(".service-row")).flatMap((row: Element) => {

    const box = row.querySelector("[data-service-control=\"login\"]");

    if(!box) {

      return [];
    }

    const byId = (id: string): Nullable<string> => Array.from(row.querySelectorAll("[id]")).find((element) => element.getAttribute("id") === id)?.textContent ?? null;
    const tag = row.getAttribute("data-tag") ?? "";
    const ids = (box.getAttribute("aria-describedby") ?? "").split(" ").filter((id) => id.length > 0);

    return [{ checked: (box as unknown as { checked: boolean }).checked, dataLabel: box.getAttribute("data-label"), described: ids.map(byId),
      label: box.closest("label")?.textContent ?? "", name: box.getAttribute("aria-label"), note: byId("services-" + tag + "-login-note"),
      risk: byId("services-" + tag + "-login-risk"), tag }];
  }));
}

describe("the automatic login switches on the Services tab", () => {

  afterEach(() => {

    CONFIG.channels.automaticLoginServices = [];
  });

  test("every row of a service that has a switch carries one, last after its anchor, and no other row does, a row in Other Services among them", () => {

    const tags = withDocument(tabList(), (window) => Array.from(window.document.querySelectorAll(".service-row"), (row) => {

      const box = row.querySelector("[data-service-control=\"login\"]");
      const children = Array.from(row.children);

      return { inOther: row.closest(".service-list-other") !== null, last: (box !== null) && (children.at(-1)?.contains(box) ?? false),
        lastButOne: children.at(-2)?.className ?? "", switched: box !== null, tag: row.getAttribute("data-tag") ?? "" };
    }));
    const switched = tags.filter(({ switched: has }) => has);

    assert.ok(tags.some(({ tag }) => tag === "yttv"), "precondition: the list holds a service whose record declares neither a route nor a TV provider link");
    assert.deepEqual(switched.map(({ tag }) => tag).toSorted(), [ "direct", "foxone", ...ROUTE_RECORDS.map(({ id }) => id) ].toSorted(),
      "Channel Website, Fox One and every service whose record declares a route carry a switch, and no other");
    assert.deepEqual(tags.filter(({ tag }) => offersAutomaticLogin(tag)).map(({ tag }) => tag).toSorted(), switched.map(({ tag }) => tag).toSorted(),
      "the rows that carry one are the services offersAutomaticLogin answers for");
    assert.ok(switched.every(({ last, lastButOne }) => last && (lastButOne === "anchor-toggle")), "each switch comes last in its row, after its anchor");
    assert.ok(switched.some(({ inOther }) => inOther), "a row in Other Services holds its switch, where the stylesheet hides it");
  });

  test("every switch is off by default and saves through its action, and a switch reads on exactly while the running list holds its tag", () => {

    assert.deepEqual(CONFIG.channels.automaticLoginServices, [], "precondition: the default list is empty");
    assert.deepEqual(readSwitches(tabList()).filter(({ checked }) => checked), [], "no switch is on by default");
    assert.ok(withDocument(tabList(), (window) => Array.from(window.document.querySelectorAll("[data-service-control=\"login\"]"))
      .every((box) => box.getAttribute("data-change-action") === ACTIONS.saveAutomaticLogin)), "each switch saves through its action");

    CONFIG.channels.automaticLoginServices = [ "hulu", "direct", "foxone" ];

    assert.deepEqual(readSwitches(tabList()).filter(({ checked }) => checked).map(({ tag }) => tag).toSorted(), [ "direct", "foxone", "hulu" ],
      "each listed service's switch reads on, ranked or not, and every other reads off");
  });

  test("the Services panel draws a switch as saved: Hulu's switch on reads checked in Other Services under a saved list leaving Hulu out, and in the ranked " +
    "list once the list names Hulu", (t) => {

    // Where Hulu's row stands in the panel and whether its switch reads on.
    const huluSwitch = (): { checked: boolean; inOther: boolean } => withDocument(generateServicesPanel(), (window) => {

      const row = Array.from(window.document.querySelectorAll(".service-row")).find((element) => element.getAttribute("data-tag") === "hulu");
      const box = row?.querySelector("[data-service-control=\"login\"]");

      assert.ok(row && box, "precondition: the panel holds Hulu's row and its switch");

      return { checked: (box as unknown as { checked: boolean }).checked, inOther: row.closest(".service-list-other") !== null };
    });

    t.after(() => { setServiceOrder([]); });
    CONFIG.channels.automaticLoginServices = ["hulu"];
    setServiceOrder([ "direct", "yttv" ]);

    assert.deepEqual(huluSwitch(), { checked: true, inOther: true }, "a service off the saved list shows its switch on, as saved");

    setServiceOrder([ "direct", "yttv", "hulu" ]);

    assert.deepEqual(huluSwitch(), { checked: true, inOther: false }, "and the list naming Hulu again shows it on in the ranked list");
  });

  test("a route record's switch reads Automatic login, and Channel Website's and Fox One's read Automatic TV Everywhere login, in the label, the name and data-label",
    () => {

      const forms = readSwitches(tabList()).map(({ dataLabel, label, name, tag }) => ({ dataLabel, label, name, tag }));
      const names = withDocument(tabList(), (window) => new Map(Array.from(window.document.querySelectorAll(".service-row"),
        (row) => [ row.getAttribute("data-tag") ?? "", row.getAttribute("data-name") ?? "" ])));

      for(const { dataLabel, label, name, tag } of forms) {

        const expected = [ "direct", "foxone" ].includes(tag) ? "Automatic TV Everywhere login" : "Automatic login";

        assert.deepEqual({ dataLabel, label, name }, { dataLabel: expected, label: expected, name: expected + " for " + (names.get(tag) ?? "") },
          tag + "'s switch reads in its form");
      }

      assert.deepEqual([ "direct", "foxone", "hbomax", "xfinity" ].map((tag) => names.get(tag)), [ "Channel Website", "Fox One", "HBO Max", "Xfinity Stream" ],
        "precondition: each row names its service as the Services tab does");
    });

  test("each note reads as ruled: a route record's with the sentence of each step its record declares, Channel Website's and Fox One's their own", () => {

    const notes = new Map(readSwitches(tabList()).map(({ note, tag }) => [ tag, note ]));
    const names = new Map(withDocument(tabList(), (window) => Array.from(window.document.querySelectorAll(".service-row"),
      (row) => [ row.getAttribute("data-tag") ?? "", row.getAttribute("data-name") ?? "" ] as const)));

    assert.equal(notes.get("hbomax"), routeNote("HBO Max") + agreeNote("HBO Max"), "HBO Max's note adds its terms agreement");
    assert.equal(notes.get("xfinity"), routeNote("Xfinity Stream") + REMEMBER_NOTE, "Xfinity Stream's note adds its keep-me-signed-in box");
    assert.ok((SIGN_INS.find(({ id }) => id === "hulu")?.steps?.close !== undefined) && (SIGN_INS.find(({ id }) => id === "disneyplus")?.steps?.choice !== undefined),
      "precondition: Hulu declares a popup's close and Disney+ a choice of the password");
    assert.equal(notes.get("hulu"), routeNote("Hulu"), "Hulu's note carries no sentence for its popup's close");
    assert.equal(notes.get("disneyplus"), routeNote("Disney+"), "Disney+'s note carries no sentence for its choice of the password");

    // Every route record's note is the route's and the terms box's sentences with the sentence of each step its record declares that a note says.
    for(const { id, steps } of ROUTE_RECORDS) {

      const name = names.get(id) ?? "";

      assert.equal(notes.get(id), routeNote(name) + ((steps?.agree === undefined) ? "" : agreeNote(name)) + ((steps?.remember === undefined) ? "" : REMEMBER_NOTE),
        id + "'s note reads as ruled for the steps its record declares");
    }

    assert.equal(notes.get("direct"), CHANNEL_WEBSITE_NOTE, "Channel Website's note ends in the sentences on the daily check and the tune that finds a site asking");
    assert.equal(notes.get("foxone"), FOX_ONE_NOTE, "Fox One's note names Fox One and carries no sentence on the check or on tunes");
  });

  test("the risk line stands under each switch whose record asks Chrome for its saved login, in the same words, and under no other", () => {

    const switches = readSwitches(tabList());

    assert.deepEqual(ASKS_CHROME, [ "directv", "disneyplus", "hulu", "xfinity" ], "precondition: these records ask Chrome");
    assert.deepEqual(switches.filter(({ risk }) => risk !== null).map(({ tag }) => tag).toSorted(), ASKS_CHROME, "each of them carries the risk line, and no other");
    assert.ok(switches.filter(({ risk }) => risk !== null).every(({ risk }) => risk === RISK_LINE), "in the same words under each");
  });

  test("each switch is described by its note and, under a record that asks Chrome, its risk line, each id standing on the element carrying those words", () => {

    for(const { described, note, risk, tag } of readSwitches(tabList())) {

      assert.deepEqual(described, (risk === null) ? [note] : [ note, risk ], tag + "'s switch names the words beside it");
      assert.ok(note !== null, tag + "'s note stands in its row under its id");
    }
  });

  test("the upgrade prompt's list and Service Setup's carry no switch", (t) => {

    const upgrade = CONFIG.channels.servicesUpgrade;

    t.after(() => { CONFIG.channels.servicesUpgrade = upgrade; });
    CONFIG.channels.automaticLoginServices = ["hulu"];
    CONFIG.channels.servicesUpgrade = "prompt";

    const prompt = generateUpgradePromptModal();
    const panel = generateChannelsPanel();
    const setup = panel.slice(panel.indexOf("<div id=\"setup-service-list\">"));

    assert.ok(prompt.includes("class=\"service-row\"") && setup.includes("class=\"service-row\""), "precondition: each surface renders the list's rows");
    assert.ok(!prompt.includes("data-service-control=\"login\""), "the upgrade prompt's list renders no switch");
    assert.ok(!setup.slice(0, setup.indexOf("</ul>")).includes("data-service-control=\"login\""), "nor does Service Setup's");
  });
});
