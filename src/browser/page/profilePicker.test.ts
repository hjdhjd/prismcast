/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profilePicker.test.ts: Unit tests for the profile picker pass. The in-page reads run against a synthetic happy-dom document; the pass, the watch and the
 * wait-and-watch race run against a page double that plays a site's screen from a script each row writes, on a virtual clock, so every poll's cadence and
 * ceiling is crossed by an advance rather than waited out.
 *
 * The double answers the module's reads and the pointer-click module's click functions by name. A row's script is the site: what the overlay read answers,
 * what each selector's tile read answers, and what a pointer click on a selector does to the page - route it, close the screen, open a confirmation. The sites
 * the rows name are the builtin declarations themselves, read through getProfilePicker, so a row tests the selectors and routes the table carries.
 *
 * The rows that read a pass's waits under a stream run it as a tune does, inside a stream context whose controller the row registers.
 */

import type { Nullable, ProfilePicker } from "../../types/index.ts";
import { ProfilePickerError, passProfilePicker, readProfilePickerOverlay, readProfilePickerTile, waitPastProfilePicker, watchForProfilePicker } from "./profilePicker.ts";
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { assertNoUnhandledRejections, makeFakePage, withDocument } from "../../testing.helpers.ts";
import { registerAbortController, runWithStreamContext, subscribeToLogs, unregisterAbortController } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { DeclaredProfilePicker } from "../../config/services/services.ts";
import type { FakePage } from "../../testing.helpers.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { getProfilePicker } from "../../config/services/services.ts";

// The consumer URLs the rows run under: an overlay site, a routed site, a routed site with its own "Don't Ask Again", and a site that declares no screen.
const HULU_URL = "https://www.hulu.com/hub/home";
const PARAMOUNT_URL = "https://www.paramountplus.com/live-tv/";
const SLING_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";
const UNDECLARED_URL = "https://www.example.test/watch";

// The pages the routed sites land on: each screen's own address, a locked profile's PIN prompt, and the home pages a pick lands on.
const PARAMOUNT_PICKER_URL = "https://www.paramountplus.com/user-profile/whos-watching/";
const PARAMOUNT_PIN_URL = "https://www.paramountplus.com/user-profile/enter-pin/1/";
const PARAMOUNT_HOME_URL = "https://www.paramountplus.com/home/";
const SLING_PICKER_URL = "https://watch.sling.com/switch_user_profile";
const SLING_MODAL_URL = "https://watch.sling.com/modal";
const SLING_HOME_URL = "https://watch.sling.com/dashboard/home";

// The name the first profile's tile reads as.
const PROFILE_NAME = "Switch profile to Alex";

// The pass's ceilings, read back by the rows that cross one.
const PASS_CEILING_MS = 5000;

// The warnings the pass logs and raises, in each declared site's name.
const HULU_NO_PROFILE = "Hulu's profile selection screen showed no profile to choose, so the page may not load. To choose a profile, click any Hulu channel's " +
  "login icon in the channel table.";
const HULU_STAYED_OPEN = "Hulu's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked profile " +
  "the first one in your Hulu account, or click any Hulu channel's login icon in the channel table and choose another profile.";
const SLING_STAYED_OPEN = "Sling TV's profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Sling TV account, or click any Sling TV channel's login icon in the channel table and choose another profile.";
const PARAMOUNT_STAYED_OPEN = "Paramount+'s profile selection screen stayed open after its first profile was chosen. If that profile is locked, make an unlocked " +
  "profile the first one in your Paramount+ account, or click any Paramount+ channel's login icon in the channel table and choose another profile.";

// The INFO lines the pass's choices log.
const HULU_CHOSE = "Automatically chose the first profile on Hulu's profile selection screen.";
const SLING_CHOSE = "Automatically chose the first profile on Sling TV's profile selection screen.";
const SLING_DONT_ASK = "Automatically chose \"Don't Ask Again\" on Sling TV's profile selection screen, so Sling TV stops asking which profile is watching.";

// What a row scripts its site's screen with.
interface SiteState {

  // What the overlay read answers.
  overlay: boolean;

  // What each selector's tile read answers. A selector with no entry reads as nothing rendered.
  readonly tiles: Map<string, string>;

  // Selectors whose next coordinate read answers nothing, which makes that one press land nowhere.
  readonly unlocated: Set<string>;

  // Selectors whose presses land nowhere until the row's clock reaches the moment given.
  readonly unlocatedUntil: Map<string, number>;
}

// A site double and the record of what the pass did to it.
interface Site {

  // Every selector a pointer click landed on, in order.
  readonly clicks: string[];

  // The page double.
  readonly fake: FakePage;

  // The pass's navigate, which records the address and lands the page there.
  readonly navigate: (url: string) => Promise<void>;

  // Every address the pass loaded back through its navigate, in order.
  readonly navigations: string[];

  // The row's script.
  readonly state: SiteState;
}

/**
 * Builds a site double on the row's clock.
 * @param clock - The row's virtual clock.
 * @param url - The page's address to start with.
 * @param onClick - What a pointer click on a selector does to the site.
 * @returns The site.
 */
function makeSite(clock: TestClock, url: string, onClick: (selector: string, site: Site) => void = (): void => { /* The click changes nothing. */ }): Site {

  const clicks: string[] = [];
  const navigations: string[] = [];
  const state: SiteState = { overlay: false, tiles: new Map(), unlocated: new Set(), unlocatedUntil: new Map() };

  // The selector the click helper last resolved, which the pointer click that follows lands on.
  let located = "";

  const fake = makeFakePage({

    clock,
    onEvaluate: (call) => {

      switch((call.args[0] as { name?: string }).name) {

        case "readProfilePickerOverlay": {

          call.resolve({ present: state.overlay });

          break;
        }

        case "readProfilePickerTile": {

          call.resolve(state.tiles.get(String(call.args[1])) ?? null);

          break;
        }

        case "locateSelectorCoordinate": {

          located = String(call.args[1]);
          call.resolve((state.unlocated.delete(located) || (clock.now() < (state.unlocatedUntil.get(located) ?? 0))) ? null : { x: 10, y: 10 });

          break;
        }

        case "isSelectorAtPoint": {

          call.resolve(true);

          break;
        }

        default: {

          call.reject(new Error("The pass evaluated a page function this double does not answer."));

          break;
        }
      }
    },
    onMouseClick: (call) => {

      clicks.push(located);
      onClick(located, site);
      call.resolve(undefined);
    },
    url
  });

  const site: Site = {

    clicks,
    fake,
    navigate: async (target: string): Promise<void> => {

      navigations.push(target);
      fake.setUrl(target);

      await Promise.resolve();
    },
    navigations,
    state
  };

  return site;
}

/**
 * Reads a site's declaration from the builtin table, asserting it has one.
 * @param url - The consumer URL.
 * @returns The declaration.
 */
function declaredFor(url: string): DeclaredProfilePicker {

  const declared = getProfilePicker(url);

  assert.ok(declared, "the site declares a profile screen");

  return declared;
}

/**
 * Reads a routed site's declaration, asserting the screen is a route.
 * @param url - The consumer URL.
 * @returns The routed screen.
 */
function routeFor(url: string): Extract<ProfilePicker, { kind: "route" }> {

  const { picker } = declaredFor(url);

  assert.equal(picker.kind, "route", "the site routes to its screen");

  return picker;
}

// Every log line a row emits, with its level.
let logs: { level: string; message: string }[] = [];
let unsubscribe: Nullable<() => void> = null;

beforeEach(() => {

  logs = [];
  unsubscribe = subscribeToLogs((entry) => { logs.push({ level: entry.level, message: entry.message }); });
});

afterEach(() => {

  unsubscribe?.();
  unsubscribe = null;
});

/**
 * Reads back the lines of one level, in order.
 * @param level - The level.
 * @returns The lines.
 */
function linesAt(level: string): string[] {

  return logs.filter((entry) => entry.level === level).map((entry) => entry.message);
}

/**
 * Lays an element out at a nonzero size, because happy-dom implements no layout and reports every element zero-sized.
 * @param el - The element.
 */
function layOut(el: Element): void {

  const rect = { bottom: 40, height: 40, left: 0, right: 80, toJSON: (): object => ({}), top: 0, width: 80, x: 0, y: 0 };

  Object.defineProperty(el, "getBoundingClientRect", { configurable: true, value: (): DOMRect => rect });
}

describe("the in-page reads", () => {

  test("an overlay read answers whether the screen's selector matches", () => {

    withDocument("<div data-testid=\"ProfileSelectorModal\"></div>", () => {

      assert.deepEqual(readProfilePickerOverlay("[data-testid=\"ProfileSelectorModal\"]"), { present: true }, "a matching screen is present");
      assert.deepEqual(readProfilePickerOverlay("[data-testid=\"Elsewhere\"]"), { present: false }, "a selector that matches nothing is not");
    });
  });

  test("a tile read answers the first match's aria-label, else its trimmed text, capped", () => {

    withDocument("<a id=\"labelled\" aria-label=\"Switch profile to Alex\">A</a><a id=\"texted\">  Sam  </a><a id=\"long\">" + "x".repeat(100) + "</a>", () => {

      for(const id of [ "labelled", "texted", "long" ]) {

        const el = document.getElementById(id);

        assert.ok(el, "the fixture holds " + id);
        layOut(el);
      }

      assert.equal(readProfilePickerTile("#labelled"), "Switch profile to Alex", "the aria-label names the tile");
      assert.equal(readProfilePickerTile("#texted"), "Sam", "the trimmed text names a tile with no aria-label");
      assert.equal(readProfilePickerTile("#long"), "x".repeat(80), "the name is capped");
    });
  });

  test("a tile read answers null for a tile that is absent or has no layout", () => {

    withDocument("<a id=\"hidden\">Sam</a>", () => {

      assert.equal(readProfilePickerTile("#missing"), null, "an absent tile reads as nothing");
      assert.equal(readProfilePickerTile("#hidden"), null, "a zero-sized tile reads as nothing to press");
    });
  });

  test("a tile read of a list item's button answers the first list item's button, past a heading and a button outside the list", () => {

    // The screen as Disney+ lays it out: a control outside the profiles comes first in the document, then the heading, then the profiles as list items, each
    // holding one button.
    const html = "<button id=\"outside\">Edit Profiles</button><h1>Who's watching?</h1><div><div role=\"listitem\"><button id=\"first\" aria-label=\"" +
      PROFILE_NAME + "\"></button></div><div role=\"listitem\"><button id=\"second\"></button></div></div>";

    withDocument(html, () => {

      for(const id of [ "outside", "first", "second" ]) {

        const el = document.getElementById(id);

        assert.ok(el, "the fixture holds " + id);
        layOut(el);
      }

      assert.equal(readProfilePickerTile("button"), "Edit Profiles", "precondition: the document's first button sits outside every list item");
      assert.equal(readProfilePickerTile("[role=\"listitem\"] button"), PROFILE_NAME, "the first list item's button names the tile");
    });
  });
});

describe("passProfilePicker", () => {

  test("answers absent, with nothing logged or pressed, when no screen shows", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, HULU_URL);
    const outcome = await passProfilePicker(site.fake.page, { clock, declared: declaredFor(HULU_URL), navigate: site.navigate, returnTo: HULU_URL });

    assert.deepEqual(outcome, { kind: "absent" }, "no screen is absent");
    assert.deepEqual(site.clicks, [], "nothing was pressed");
    assert.deepEqual(logs, [], "nothing was logged");
  });

  test("answers absent, with nothing logged, when the page closes during the pass", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, closing) => { closing.fake.setClosed(true); });

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "absent" }, "a page closed under the pass is absent");
    assert.deepEqual(site.clicks, [declared.picker.tile], "the pass got as far as the press");
    assert.deepEqual(logs, [], "and logged nothing, the choice included");
  });

  test("passes an overlay in place: the first profile pressed, the screen cleared, nothing loaded back", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, picked) => { picked.state.overlay = false; });

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the overlay is passed");
    assert.deepEqual(site.clicks, [declared.picker.tile], "the first profile was pressed once");
    assert.deepEqual(site.navigations, [], "an overlay loads nothing back");
    assert.deepEqual(linesAt("info"), [HULU_CHOSE], "the choice is logged in the service's name");
  });

  test("a route that clears back onto the return address loads nothing back", async () => {

    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_PICKER_URL, (_selector, picked) => { picked.fake.setUrl(PARAMOUNT_URL); });

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: PARAMOUNT_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the route is passed");
    assert.deepEqual(site.navigations, [], "the page landed where it was, so nothing is loaded back");
  });

  test("a route that clears elsewhere loads the return address back", async () => {

    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_PICKER_URL, (_selector, picked) => { picked.fake.setUrl(PARAMOUNT_HOME_URL); });

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: PARAMOUNT_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the route is passed");
    assert.deepEqual(site.navigations, [PARAMOUNT_URL], "the return address is loaded back once");
  });

  test("a load back that rejects still answers passed, the consumer's wait deciding the load", async () => {

    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_PICKER_URL, (_selector, picked) => { picked.fake.setUrl(PARAMOUNT_HOME_URL); });
    const loads: string[] = [];

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: async (url: string): Promise<void> => {

      loads.push(url);

      await Promise.resolve();

      throw new Error("The load back failed.");
    }, returnTo: PARAMOUNT_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "a failed load back is still a passed screen");
    assert.deepEqual(loads, [PARAMOUNT_URL], "the load back was attempted");
  });

  test("presses Sling's \"Don't Ask Again\" once its control renders after the route, confirms it, then chooses the first profile", async () => {

    /* The live site's sequence: the route lands, the tiles draw, the control renders a little later, its press opens a confirmation on /modal, the confirmation's
     * press returns the screen, and the pick lands on the dashboard home, from which the guide is loaded back.
     */
    const clock = new TestClock();
    const declared = declaredFor(SLING_URL);
    const route = routeFor(SLING_URL);

    assert.ok(route.dontAsk, "Sling declares its own setting");

    const { confirm, control, label } = route.dontAsk;
    const site = makeSite(clock, SLING_PICKER_URL, (selector, pressed) => {

      switch(selector) {

        case control: {

          pressed.state.tiles.delete(control);
          pressed.state.tiles.set(confirm, "OKAY");
          pressed.fake.setUrl(SLING_MODAL_URL);

          break;
        }

        case confirm: {

          pressed.state.tiles.delete(confirm);
          pressed.fake.setUrl(SLING_PICKER_URL);

          break;
        }

        default: {

          pressed.fake.setUrl(SLING_HOME_URL);

          break;
        }
      }
    });

    site.state.tiles.set(route.tile, PROFILE_NAME);
    clock.schedule(() => { site.state.tiles.set(control, label); }, 300);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: SLING_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the screen is passed");
    assert.deepEqual(site.clicks, [ control, confirm, route.tile ], "the control, its confirmation, then the first profile");
    assert.deepEqual(site.navigations, [SLING_URL], "the guide is loaded back from the dashboard home");
    assert.deepEqual(linesAt("info"), [ SLING_DONT_ASK, SLING_CHOSE ], "both choices are logged in the service's name");
  });

  test("never presses a control whose label does not read \"Don't Ask Again\"", async () => {

    // The control toggles, so a control reading anything else - the setting already on - is left alone and the pass chooses the profile.
    const clock = new TestClock();
    const declared = declaredFor(SLING_URL);
    const route = routeFor(SLING_URL);

    assert.ok(route.dontAsk, "Sling declares its own setting");

    const site = makeSite(clock, SLING_PICKER_URL, (_selector, picked) => { picked.fake.setUrl(SLING_HOME_URL); });

    site.state.tiles.set(route.tile, PROFILE_NAME);
    site.state.tiles.set(route.dontAsk.control, "Always Ask Me");

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: SLING_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the screen is passed");
    assert.deepEqual(site.clicks, [route.tile], "only the first profile was pressed");
    assert.deepEqual(linesAt("info"), [SLING_CHOSE], "and only the profile's choice is logged");
  });

  test("carries on to the first profile with no \"Don't Ask Again\" line when the confirmation never opens", async () => {

    const clock = new TestClock();
    const declared = declaredFor(SLING_URL);
    const route = routeFor(SLING_URL);

    assert.ok(route.dontAsk, "Sling declares its own setting");

    const { control, label } = route.dontAsk;
    const site = makeSite(clock, SLING_PICKER_URL, (selector, pressed) => {

      if(selector === route.tile) {

        pressed.fake.setUrl(SLING_HOME_URL);
      }
    });

    site.state.tiles.set(route.tile, PROFILE_NAME);
    site.state.tiles.set(control, label);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: SLING_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the screen is passed");
    assert.deepEqual(site.clicks, [ control, route.tile ], "the control was pressed, then the first profile");
    assert.deepEqual(linesAt("info"), [SLING_CHOSE], "no \"Don't Ask Again\" line, because nothing confirmed it");
  });

  test("never reads the confirmation's /modal route as the screen clearing", async () => {

    /* The confirmation closes before its route does. Read as a clear, /modal would end the pass there, loading the guide back with no profile chosen, so the
     * pass waits for the route to leave /modal, finds the screen back, and chooses the profile.
     */
    const clock = new TestClock();
    const declared = declaredFor(SLING_URL);
    const route = routeFor(SLING_URL);

    assert.ok(route.dontAsk, "Sling declares its own setting");

    const { confirm, control, label } = route.dontAsk;
    const site = makeSite(clock, SLING_PICKER_URL, (selector, pressed) => {

      switch(selector) {

        case control: {

          pressed.state.tiles.delete(control);
          pressed.state.tiles.set(confirm, "OKAY");
          pressed.fake.setUrl(SLING_MODAL_URL);

          break;
        }

        case confirm: {

          // The confirmation is gone at once, and the route stays on /modal a while longer.
          pressed.state.tiles.delete(confirm);
          clock.schedule(() => { pressed.fake.setUrl(SLING_PICKER_URL); }, 400);

          break;
        }

        default: {

          pressed.fake.setUrl(SLING_HOME_URL);

          break;
        }
      }
    });

    site.state.tiles.set(route.tile, PROFILE_NAME);
    site.state.tiles.set(control, label);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: SLING_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "the screen is passed");
    assert.deepEqual(site.clicks, [ control, confirm, route.tile ], "the first profile was still chosen once the route left /modal");
    assert.deepEqual(site.navigations, [SLING_URL], "and the guide was loaded back after the choice, not on /modal");
  });

  test("fails with the stayed-open warning when the route clears onto a locked profile's route", async () => {

    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_PICKER_URL, (_selector, picked) => { picked.fake.setUrl(PARAMOUNT_PIN_URL); });

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: PARAMOUNT_URL });

    await drainClock(clock);

    const outcome = await running;

    assert.ok((outcome.kind === "failed") && (outcome.error instanceof ProfilePickerError), "a locked profile fails the pass with the pass's own error");
    assert.equal(outcome.error.message, PARAMOUNT_STAYED_OPEN, "whose message is the stayed-open warning");
    assert.deepEqual(linesAt("warn"), [outcome.error.message], "which is the one warning logged");
    assert.deepEqual(site.navigations, [], "and nothing is loaded back");
  });

  test("fails with the no-profile warning when the screen never draws a profile", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;

    const running = passProfilePicker(site.fake.page, { clock, declared: declaredFor(HULU_URL), navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    const outcome = await running;

    assert.ok((outcome.kind === "failed") && (outcome.error instanceof ProfilePickerError), "a screen with no profile fails the pass");
    assert.equal(outcome.error.message, HULU_NO_PROFILE, "with the no-profile warning");
    assert.deepEqual(linesAt("warn"), [outcome.error.message], "which is the one warning logged");
    assert.ok(clock.now() >= PASS_CEILING_MS, "once the tile ceiling lapsed");
    assert.deepEqual(site.clicks, [], "and nothing was pressed");
  });

  test("presses the profile again when a press lands nowhere", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, picked) => { picked.state.overlay = false; });

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);
    site.state.unlocated.add(declared.picker.tile);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    const locates = site.fake.evaluations.filter((call) => (call.args[0] as { name?: string }).name === "locateSelectorCoordinate");

    assert.deepEqual(await running, { kind: "passed" }, "the second press passes the screen");
    assert.equal(locates.length, 2, "the profile was resolved twice, the first press answering false");
    assert.deepEqual(site.clicks, [declared.picker.tile], "and one pointer click landed");
    assert.deepEqual(linesAt("info"), [HULU_CHOSE], "the choice is logged once, for the press that registered");
  });

  test("passes with nothing logged when the screen leaves before a press registers", async () => {

    // The first press lands nowhere, and the screen clears on its own before the next read, so nothing is left to choose or wait out.
    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);
    site.state.unlocated.add(declared.picker.tile);

    clock.schedule(() => {

      site.state.overlay = false;
      site.state.tiles.delete(declared.picker.tile);
    }, 50);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "a screen that left is passed");
    assert.deepEqual(site.clicks, [], "no pointer click landed");
    assert.deepEqual(linesAt("info"), [], "no choice is logged, because no press registered");
    assert.deepEqual(linesAt("warn"), [], "and no warning, because the screen did not fail the pass");
    assert.ok(clock.now() < PASS_CEILING_MS, "the pick ended at its next read rather than at the tile ceiling");
  });

  test("passes a route that leaves before a press registers and loads the return address back", async () => {

    // The first press lands nowhere, and the site routes off its screen before the next read, so the pass loads the return address back with nothing chosen.
    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_PICKER_URL);

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);
    site.state.unlocated.add(declared.picker.tile);

    clock.schedule(() => {

      site.fake.setUrl(PARAMOUNT_HOME_URL);
      site.state.tiles.delete(declared.picker.tile);
    }, 50);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: PARAMOUNT_URL });

    await drainClock(clock);

    assert.deepEqual(await running, { kind: "passed" }, "a route that left is passed");
    assert.deepEqual(site.navigations, [PARAMOUNT_URL], "and the return address is loaded back once");
    assert.deepEqual(linesAt("info"), [], "no choice is logged, because no press registered");
    assert.deepEqual(linesAt("warn"), [], "and no warning, because the screen did not fail the pass");
  });

  test("fails with the stayed-open warning when the screen never clears", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL });

    await drainClock(clock);

    const outcome = await running;

    assert.ok((outcome.kind === "failed") && (outcome.error instanceof ProfilePickerError), "a screen that stays fails the pass");
    assert.equal(outcome.error.message, HULU_STAYED_OPEN, "with the stayed-open warning");
    assert.deepEqual(linesAt("warn"), [outcome.error.message], "which is the one warning logged");
    assert.deepEqual(linesAt("info"), [HULU_CHOSE], "after the choice was logged");
  });
});

// The stream the rows below run a pass under, whose id prefixes every line the pass logs inside it.
const PASS_STREAM_ID = "pass-stream";

/**
 * Reads a line as the log carries it when it was logged inside the pass's stream.
 * @param message - The line.
 * @returns The line behind the stream's prefix.
 */
function streamLine(message: string): string {

  return "[" + PASS_STREAM_ID + "] " + message;
}

/**
 * Runs a pass under a stream context, as a tune runs one, with the stream's controller registered for the row and unregistered when it ends.
 * @param t - The row's test context.
 * @param clock - The row's virtual clock, read when the pass settles.
 * @param run - The pass to run.
 * @returns The stream's controller, and the pass's outcome with the clock's reading when it settled.
 */
function passUnderStream<T>(t: TestContext, clock: TestClock, run: () => Promise<T>): { ended: Promise<{ at: number; outcome: T }>; stream: AbortController } {

  const stream = new AbortController();

  registerAbortController(PASS_STREAM_ID, stream);
  t.after(() => { unregisterAbortController(PASS_STREAM_ID); });

  return { ended: runWithStreamContext({ streamId: PASS_STREAM_ID }, run).then((outcome) => ({ at: clock.now(), outcome })), stream };
}

/**
 * Sets the Video Timeout for the length of a row.
 * @param t - The row's test context.
 * @param videoTimeout - The Video Timeout, in milliseconds.
 */
function useVideoTimeout(t: TestContext, videoTimeout: number): void {

  const saved = CONFIG.streaming.videoTimeout;

  CONFIG.streaming.videoTimeout = videoTimeout;
  t.after(() => { CONFIG.streaming.videoTimeout = saved; });
}

// How long a consumer's held wait runs before it lapses, past the end of any pass a row runs.
const WAIT_LAPSE_MS = 30000;

/**
 * A consumer's wait that answers nothing and rejects when its signal aborts, as Puppeteer's waits do, so a screen that shows abandons it. A wait still running
 * once a row's passes are done lapses on the row's clock, so a pass that answers otherwise than the row expects fails the row rather than holding it open.
 * @param clock - The row's virtual clock.
 * @returns The wait, handed the race's signal.
 */
function heldWait(clock: TestClock): (signal: AbortSignal) => Promise<string> {

  return async (signal: AbortSignal): Promise<string> => {

    const held = Promise.withResolvers<string>();
    const lapse = clock.schedule(() => { held.reject(new Error("The wait lapsed.")); }, WAIT_LAPSE_MS);

    signal.addEventListener("abort", () => {

      lapse[Symbol.dispose]();
      held.reject(new Error("The wait was aborted."));
    }, { once: true });

    return held.promise;
  };
}

/**
 * Reads back the INFO and WARN lines of a row in the order they were logged, each opening with its level.
 * @returns The lines.
 */
function choicesAndWarnings(): string[] {

  return logs.filter((entry) => [ "info", "warn" ].includes(entry.level)).map((entry) => entry.level + " " + entry.message);
}

/**
 * Builds Sling's stuck screen: its first profile draws at the given moment on the row's clock, its "Don't Ask Again" control never reads the declared label,
 * and the screen stays after the first profile's press.
 * @param clock - The row's virtual clock.
 * @param drawMs - When the first profile draws. At 0 it draws on the clock's first step, a cadence after the pass's first read.
 * @returns The site.
 */
function makeStuckSlingSite(clock: TestClock, drawMs: number): Site {

  const site = makeSite(clock, SLING_PICKER_URL);

  clock.schedule(() => { site.state.tiles.set(routeFor(SLING_URL).tile, PROFILE_NAME); }, drawMs);

  return site;
}

/**
 * Builds Sling's healthy screen on its live step timings (measured 2026-10-23): the confirmation's route 103 milliseconds after the "Don't Ask Again" control's
 * press, the screen back 21 after the confirmation's, and the dashboard 102 after the profile's.
 * @param clock - The row's virtual clock.
 * @param drawMs - When the first profile draws.
 * @param labelMs - When the control reads its declared label.
 * @returns The site.
 */
function makeLiveSlingSite(clock: TestClock, drawMs: number, labelMs: number): Site {

  const route = routeFor(SLING_URL);

  assert.ok(route.dontAsk, "Sling declares its own setting");

  const { confirm, control, label } = route.dontAsk;
  const site = makeSite(clock, SLING_PICKER_URL, (selector, pressed) => {

    switch(selector) {

      case control: {

        clock.schedule(() => {

          pressed.state.tiles.clear();
          pressed.state.tiles.set(confirm, "OKAY");
          pressed.fake.setUrl(SLING_MODAL_URL);
        }, 103);

        break;
      }

      case confirm: {

        clock.schedule(() => {

          pressed.state.tiles.delete(confirm);
          pressed.state.tiles.set(route.tile, PROFILE_NAME);
          pressed.fake.setUrl(SLING_PICKER_URL);
        }, 21);

        break;
      }

      default: {

        clock.schedule(() => {

          pressed.state.tiles.clear();
          pressed.fake.setUrl(SLING_HOME_URL);
        }, 102);

        break;
      }
    }
  });

  clock.schedule(() => { site.state.tiles.set(route.tile, PROFILE_NAME); }, drawMs);
  clock.schedule(() => { site.state.tiles.set(control, label); }, labelMs);

  return site;
}

/* The stuck screens' cells, at an 11 second Video Timeout and at one shorter than a pass's own steps: when each screen fails the pass. Every wait in a pass
 * holds its own ceiling, so a pass fails Sling's screen drawn a second in at 11.2 seconds, Sling's screen drawn at once at 10.3 and Hulu's at 5.2, whatever
 * the Video Timeout.
 */
const STUCK_SCREEN_CELLS = [

  { huluFailsAt: 5200, named: "an 11 second", slingDrawnAtOnceFailsAt: 10300, slingFailsAt: 11200, videoTimeout: 11000 },
  { huluFailsAt: 5200, named: "a 5 second", slingDrawnAtOnceFailsAt: 10300, slingFailsAt: 11200, videoTimeout: 5000 }
] as const;

describe("a pass's waits", () => {

  for(const cell of STUCK_SCREEN_CELLS) {

    const atTimeout = "under a stream at " + cell.named + " Video Timeout, ";

    test(atTimeout + "Sling's slowest stuck screen fails the pass with its warning after its choice, at " + String(cell.slingFailsAt) + "ms", async (t) => {

      /* Sling's slowest warning path: a profile that draws a second in, a "Don't Ask Again" control that never reads the declared label, and a screen that
       * stays after the first profile's press. The control's wait holds its whole ceiling, so the profile is pressed as that ceiling ends, and the clear after
       * the press holds its whole ceiling too, so the warning follows a full clear on the screen the pass pressed.
       */
      useVideoTimeout(t, cell.videoTimeout);

      const clock = new TestClock();
      const site = makeStuckSlingSite(clock, 1000);
      const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared: declaredFor(SLING_URL), navigate: site.navigate,
        returnTo: SLING_URL }));

      await drainClock(clock);

      const { at, outcome } = await ended;

      assert.ok((outcome.kind === "failed") && (outcome.error.message === SLING_STAYED_OPEN), "the screen fails the pass with the stayed-open warning");
      assert.equal(at, cell.slingFailsAt, "a whole clear after the profile's press");
      assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(SLING_CHOSE), "warn " + streamLine(SLING_STAYED_OPEN) ], "one choice, then the warning");
      assert.deepEqual(site.navigations, [], "and nothing is loaded back");
    });

    for(const { drawMs, drawn, failsAt } of [ { drawMs: 0, drawn: "at once", failsAt: cell.slingDrawnAtOnceFailsAt }, { drawMs: 1000, drawn: "a second in",
      failsAt: cell.slingFailsAt } ]) {

      test(atTimeout + "a wait that meets Sling's stuck screen drawn " + drawn + " rejects with the pass's error at " + String(failsAt) + "ms",
        async (t) => {

          // The screen shows at the watch's first read, so the wait is abandoned and its pass ends the wait on the pass's error, which a tune ends on.
          useVideoTimeout(t, cell.videoTimeout);

          const clock = new TestClock();
          const site = makeStuckSlingSite(clock, drawMs);
          const { ended } = passUnderStream(t, clock, async () => waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: SLING_URL,
            wait: heldWait(clock) }).catch((error: unknown) => error));

          await drainClock(clock);

          const { at, outcome } = await ended;

          assert.ok((outcome instanceof ProfilePickerError) && (outcome.message === SLING_STAYED_OPEN), "the wait rejects with the pass's own error");
          assert.equal(at, failsAt, "a whole clear after the profile's press");
          assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(SLING_CHOSE), "warn " + streamLine(SLING_STAYED_OPEN) ],
            "one choice, then the warning, from the one pass");
        });
    }

    test(atTimeout + "a wait that meets Hulu's stuck screen rejects with the pass's error at " + String(cell.huluFailsAt) + "ms", async (t) => {

      // Hulu's screen draws its profile at once and stays after the press, so the pass presses it at its first read and fails a whole clear later.
      useVideoTimeout(t, cell.videoTimeout);

      const clock = new TestClock();
      const declared = declaredFor(HULU_URL);
      const site = makeSite(clock, HULU_URL);

      site.state.overlay = true;
      site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

      const { ended } = passUnderStream(t, clock, async () => waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL,
        wait: heldWait(clock) }).catch((error: unknown) => error));

      await drainClock(clock);

      const { at, outcome } = await ended;

      assert.ok((outcome instanceof ProfilePickerError) && (outcome.message === HULU_STAYED_OPEN), "the wait rejects with the pass's own error");
      assert.equal(at, cell.huluFailsAt, "a whole clear after the profile's press");
      assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(HULU_CHOSE), "warn " + streamLine(HULU_STAYED_OPEN) ], "one choice, then the warning");
    });
  }

  test("under a stream, a pass ends at once with its stream, answering absent", async (t) => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const { ended, stream } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate,
      returnTo: HULU_URL }));

    clock.schedule(() => { stream.abort(); }, 1000);
    await drainClock(clock);

    const { at, outcome } = await ended;

    assert.deepEqual(outcome, { kind: "absent" }, "a pass its stream ended is absent");
    assert.equal(at, 1000, "the moment the stream ended, inside the clear poll");
    assert.deepEqual(linesAt("warn"), [], "with no warning");
  });

  test("under a stream, a clear that lapses warns at its own ceiling", async (t) => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL }));

    await drainClock(clock);

    const { at, outcome } = await ended;

    assert.ok((outcome.kind === "failed") && (outcome.error.message === HULU_STAYED_OPEN), "the screen that stays fails the pass with its warning");
    assert.equal(at, 5200, "a whole clear after the profile's press");
    assert.deepEqual(linesAt("warn"), [streamLine(HULU_STAYED_OPEN)], "and the warning is logged");
  });

  test("under a stream at a 1 second Video Timeout, a screen that clears 3 seconds in passes there", async (t) => {

    // The clear keeps its whole ceiling whatever the Video Timeout, so a screen that clears past a 1 second Video Timeout is passed as it clears.
    useVideoTimeout(t, 1000);

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);
    clock.schedule(() => { site.state.overlay = false; }, 3000);

    const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL }));

    await drainClock(clock);

    const { at, outcome } = await ended;

    assert.deepEqual(outcome, { kind: "passed" }, "the screen is passed");
    assert.equal(at, 3000, "as it clears");
    assert.deepEqual(choicesAndWarnings(), ["info " + streamLine(HULU_CHOSE)], "with its choice and no warning");
  });

  test("under a stream at a 1 second Video Timeout, a profile drawn 3 seconds in that clears 3 seconds after its press passes", async (t) => {

    // The draw, the pick and the clear each keep their whole ceiling whatever the Video Timeout, so a profile that draws 3 seconds in is pressed, and a screen
    // that answers the press 3 seconds later is passed.
    useVideoTimeout(t, 1000);

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, pressed) => { clock.schedule(() => { pressed.state.overlay = false; }, 3000); });

    site.state.overlay = true;
    clock.schedule(() => { site.state.tiles.set(declared.picker.tile, PROFILE_NAME); }, 3000);

    const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL }));

    await drainClock(clock);

    const { at, outcome } = await ended;

    assert.deepEqual(outcome, { kind: "passed" }, "the screen is passed");
    assert.equal(at, 6200, "3 seconds after the press, which landed at 3.2 seconds");
    assert.deepEqual(choicesAndWarnings(), ["info " + streamLine(HULU_CHOSE)], "with its choice and no warning");
  });

  test("under a stream at a 1 second Video Timeout, a profile drawn 3 seconds in whose press registers only 6 seconds in passes", async (t) => {

    // The pick keeps its whole ceiling whatever the Video Timeout, so a press that lands nowhere until 6 seconds in is made again on each read until it
    // registers, and the screen it clears is passed.
    useVideoTimeout(t, 1000);

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, pressed) => { pressed.state.overlay = false; });

    site.state.overlay = true;
    site.state.unlocatedUntil.set(declared.picker.tile, 6000);
    clock.schedule(() => { site.state.tiles.set(declared.picker.tile, PROFILE_NAME); }, 3000);

    const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate, returnTo: HULU_URL }));

    await drainClock(clock);

    const { at, outcome } = await ended;

    assert.deepEqual(outcome, { kind: "passed" }, "the screen is passed");
    assert.equal(at, 6200, "as the press that registered at the 6 second read clears it");
    assert.deepEqual(site.clicks, [declared.picker.tile], "the one press that registered");
    assert.deepEqual(choicesAndWarnings(), ["info " + streamLine(HULU_CHOSE)], "with its choice and no warning");
  });

  for(const { drawMs, passesAt } of [ { drawMs: 4500, passesAt: 5600 }, { drawMs: 4900, passesAt: 6000 } ]) {

    test("under a stream at a 5 second Video Timeout, Sling's screen drawn " + String(drawMs / 1000) + " seconds in on its live step timings passes", async (t) => {

      /* The control reads its label as the profile draws, and every wait after the control's press keeps its whole ceiling past the Video Timeout, so the
       * confirmation's route is waited out, the setting and the profile are chosen, and the guide is loaded back.
       */
      useVideoTimeout(t, 5000);

      const clock = new TestClock();
      const route = routeFor(SLING_URL);

      assert.ok(route.dontAsk, "Sling declares its own setting");

      const site = makeLiveSlingSite(clock, drawMs, drawMs);
      const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared: declaredFor(SLING_URL), navigate: site.navigate,
        returnTo: SLING_URL }));

      await drainClock(clock);

      const { at, outcome } = await ended;

      assert.deepEqual(outcome, { kind: "passed" }, "the screen is passed");
      assert.equal(at, passesAt, "once the dashboard shows");
      assert.deepEqual(site.clicks, [ route.dontAsk.control, route.dontAsk.confirm, route.tile ], "the control, its confirmation, then the first profile");
      assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(SLING_DONT_ASK), "info " + streamLine(SLING_CHOSE) ],
        "the setting's choice, then the profile's, and no warning");
      assert.deepEqual(site.navigations, [SLING_URL], "and the guide is loaded back");
    });
  }

  test("under a stream at a 1 second Video Timeout, Sling's control that reads its label 5.5 seconds in, after a profile drawn 4.8 seconds in, is pressed",
    async (t) => {

      // The control's wait holds its whole ceiling whatever the Video Timeout, so a label that reads well past the setting is still pressed and Sling stops
      // asking which profile is watching, and the screen passes once the dashboard shows.
      useVideoTimeout(t, 1000);

      const clock = new TestClock();
      const route = routeFor(SLING_URL);

      assert.ok(route.dontAsk, "Sling declares its own setting");

      const site = makeLiveSlingSite(clock, 4800, 5500);
      const { ended } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared: declaredFor(SLING_URL), navigate: site.navigate,
        returnTo: SLING_URL }));

      await drainClock(clock);

      const { at, outcome } = await ended;

      assert.deepEqual(outcome, { kind: "passed" }, "the screen is passed");
      assert.equal(at, 6600, "once the dashboard shows");
      assert.deepEqual(site.clicks, [ route.dontAsk.control, route.dontAsk.confirm, route.tile ], "the control, its confirmation, then the first profile");
      assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(SLING_DONT_ASK), "info " + streamLine(SLING_CHOSE) ],
        "the setting's choice, then the profile's, and no warning");
      assert.deepEqual(site.navigations, [SLING_URL], "and the guide is loaded back");
    });

  for(const { landing, onto } of [ { landing: PARAMOUNT_HOME_URL, onto: "the home page" }, { landing: PARAMOUNT_PIN_URL, onto: "a locked profile's PIN prompt" } ]) {

    test("a pass whose stream stops as the screen clears onto " + onto + " answers absent with no warning and loads nothing back", async (t) => {

      /* The stream stops during the read that finds the routed screen cleared, so the route the pass would read next decides a load back for the home page and
       * the stayed-open warning for the PIN prompt, each for a tune nobody is waiting on: the pass answers absent before reading it, and the tune's own failure
       * answers for the stop.
       */
      const clock = new TestClock();
      const declared = declaredFor(PARAMOUNT_URL);
      const pressed = { landed: false };
      const site = makeSite(clock, PARAMOUNT_PICKER_URL, (_selector, picked) => {

        picked.fake.setUrl(landing);
        pressed.landed = true;
      });
      const page = site.fake.page as unknown as { url: () => string };
      const readUrl = page.url;

      site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

      const { ended, stream } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared, navigate: site.navigate,
        returnTo: PARAMOUNT_URL }));

      page.url = (): string => {

        if(pressed.landed) {

          stream.abort();
        }

        return readUrl();
      };

      await drainClock(clock);

      assert.deepEqual((await ended).outcome, { kind: "absent" }, "a pass its stream ended before its route was read is absent");
      assert.equal(stream.signal.aborted, true, "precondition: the stream stopped as the screen cleared");
      assert.deepEqual(linesAt("warn"), [], "with no warning");
      assert.deepEqual(site.navigations, [], "and nothing was loaded back");
    });
  }

  for(const ending of [ "timeout", "stop" ] as const) {

    test("under a stream, " + ((ending === "timeout") ? "at a 2 second Video Timeout Sling's confirmation closing onto its /modal route keeps the close's " +
      "ceiling, failing the pass on the locked route" : "a stop while Sling's confirmation closes onto its /modal route ends the pass there, absent with no " +
      "warning"), async (t) => {

      /* Sling's confirmation sits on /modal, the route its locked profiles land on, and here the confirmation closes while the route stays there. The wait for
       * the close holds its whole ceiling whatever the Video Timeout, so at a 2 second one the pass then reads the screen gone and the route locked and fails
       * with the stayed-open warning. A stream that stops 2 seconds in ends the wait there instead, and the pass answers absent without a word.
       */
      const clock = new TestClock();
      const route = routeFor(SLING_URL);

      assert.ok(route.dontAsk, "Sling declares its own setting");

      const { confirm, control, label } = route.dontAsk;
      const site = makeSite(clock, SLING_PICKER_URL, (selector, pressed) => {

        if(selector === control) {

          pressed.state.tiles.delete(control);
          pressed.state.tiles.set(confirm, "OKAY");
          pressed.fake.setUrl(SLING_MODAL_URL);
        }

        // The confirmation closes, and the route stays on /modal.
        if(selector === confirm) {

          pressed.state.tiles.delete(confirm);
        }
      });

      site.state.tiles.set(route.tile, PROFILE_NAME);
      site.state.tiles.set(control, label);

      if(ending === "timeout") {

        useVideoTimeout(t, 2000);
      }

      const { ended, stream } = passUnderStream(t, clock, async () => passProfilePicker(site.fake.page, { clock, declared: declaredFor(SLING_URL),
        navigate: site.navigate, returnTo: SLING_URL }));

      if(ending === "stop") {

        clock.schedule(() => { stream.abort(); }, 2000);
      }

      await drainClock(clock);

      const { at, outcome } = await ended;

      if(ending === "timeout") {

        assert.ok((outcome.kind === "failed") && (outcome.error.message === SLING_STAYED_OPEN), "the locked route fails the pass with the stayed-open warning");
        assert.equal(at, 5400, "once the close's whole ceiling has passed after the confirmation's press");
        assert.deepEqual(choicesAndWarnings(), [ "info " + streamLine(SLING_DONT_ASK), "warn " + streamLine(SLING_STAYED_OPEN) ],
          "the setting's choice, then the warning");

        return;
      }

      assert.deepEqual(outcome, { kind: "absent" }, "the stopped pass is absent");
      assert.equal(at, 2000, "the moment the stream stopped, inside the close's wait");
      assert.deepEqual(choicesAndWarnings(), ["info " + streamLine(SLING_DONT_ASK)], "after the setting's choice, with no warning");
    });
  }

  test("waitPastProfilePicker hands its passes no limit, so with no stream Sling's control reading its label 5.5 seconds in is pressed", async (t) => {

    /* No stream runs, as on a walk, and each of the pass's waits keeps its own ceiling whatever the Video Timeout: the control that reads its label 4.5 seconds
     * after the profile draws is still pressed. The pass loads the guide back, and the wait that runs after it answers.
     */
    useVideoTimeout(t, 1000);

    const clock = new TestClock();
    const route = routeFor(SLING_URL);

    assert.ok(route.dontAsk, "Sling declares its own setting");

    const site = makeLiveSlingSite(clock, 1000, 5500);
    const held = heldWait(clock);

    let waits = 0;

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: SLING_URL, wait: async (signal: AbortSignal): Promise<string> => {

      waits++;

      return (waits === 1) ? held(signal) : "after";
    } });

    await drainClock(clock);

    assert.equal(await running, "after", "the wait that ran after the pass answered");
    assert.deepEqual(site.clicks, [ route.dontAsk.control, route.dontAsk.confirm, route.tile ], "the control, its confirmation, then the first profile");
    assert.deepEqual(choicesAndWarnings(), [ "info " + SLING_DONT_ASK, "info " + SLING_CHOSE ], "the setting's choice, then the profile's, and no warning");
    assert.deepEqual(site.navigations, [SLING_URL], "and the guide is loaded back");
  });
});

describe("watchForProfilePicker", () => {

  test("an overlay answers the consumer's URL, reading no address, when it shows after a read without it", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, "https://www.hulu.com/live");
    const running = watchForProfilePicker(site.fake.page, { clock, declared: declaredFor(HULU_URL), signal: new AbortController().signal, url: HULU_URL });

    clock.schedule(() => { site.state.overlay = true; }, 300);
    await drainClock(clock);

    assert.equal(await running, HULU_URL, "the consumer's URL, not the page's address");
  });

  test("a route showing at the first read answers the consumer's URL", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, PARAMOUNT_PICKER_URL);
    const running = watchForProfilePicker(site.fake.page, { clock, declared: declaredFor(PARAMOUNT_URL), signal: new AbortController().signal,
      url: PARAMOUNT_URL });

    assert.equal(await running, PARAMOUNT_URL, "the screen at the first read answers the consumer's URL");
  });

  test("a route answers the page's address at its last read before the screen", async () => {

    const clock = new TestClock();
    const watched = "https://www.paramountplus.com/live-tv/?channel=cbs-news";
    const site = makeSite(clock, watched);
    const running = watchForProfilePicker(site.fake.page, { clock, declared: declaredFor(PARAMOUNT_URL), signal: new AbortController().signal,
      url: PARAMOUNT_URL });

    clock.schedule(() => { site.fake.setUrl(PARAMOUNT_PICKER_URL); }, 600);
    await drainClock(clock);

    assert.equal(await running, watched, "the address the page was on before the route");
    assert.equal(clock.now(), 750, "found at the first read after the route, on the watch's cadence");
  });

  test("answers null when its signal ends it", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const site = makeSite(clock, PARAMOUNT_URL);
    const running = watchForProfilePicker(site.fake.page, { clock, declared: declaredFor(PARAMOUNT_URL), signal: controller.signal, url: PARAMOUNT_URL });

    await settle();
    controller.abort();

    assert.equal(await running, null, "an ended watch answers null");
    assert.equal(clock.pending, 0, "and leaves nothing on the clock");
  });
});

describe("waitPastProfilePicker", () => {

  test("runs the wait alone for a site that declares no screen", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, UNDECLARED_URL);
    const signals: AbortSignal[] = [];
    const answer = await waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: UNDECLARED_URL, wait: async (signal) => {

      signals.push(signal);

      return "rows";
    } });

    assert.equal(answer, "rows", "the wait's answer");
    assert.equal(signals.length, 1, "the wait ran once");
    assert.equal(signals[0]?.aborted, false, "with a signal nothing aborts");
    assert.equal(site.fake.evaluations.length, 0, "and no read of the page was made");
  });

  test("an overlay found by the read after the wait answers is passed, and the wait runs again", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, picked) => { picked.state.overlay = false; });
    const first = Promise.withResolvers<string>();
    let waits = 0;

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL, wait: async () => {

      waits++;

      return (waits === 1) ? first.promise : "second";
    } });

    // The watch has read no screen and sleeps on its cadence when the screen arrives with the wait's answer.
    await settle();
    site.state.overlay = true;
    first.resolve("first");
    await drainClock(clock);

    assert.equal(await running, "second", "the answer is the wait that ran after the pass");
    assert.equal(waits, 2, "the wait ran twice");
    assert.deepEqual(site.clicks, [declared.picker.tile], "the screen was passed once");
  });

  test("a route found by the read after the wait answers is passed and loaded back, and the wait runs again", async () => {

    const clock = new TestClock();
    const declared = declaredFor(PARAMOUNT_URL);
    const site = makeSite(clock, PARAMOUNT_URL, (_selector, picked) => { picked.fake.setUrl(PARAMOUNT_HOME_URL); });
    const first = Promise.withResolvers<string>();
    let waits = 0;

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: PARAMOUNT_URL, wait: async () => {

      waits++;

      return (waits === 1) ? first.promise : "second";
    } });

    await settle();
    site.fake.setUrl(PARAMOUNT_PICKER_URL);
    first.resolve("first");
    await drainClock(clock);

    assert.equal(await running, "second", "the answer is the wait that ran after the pass");
    assert.deepEqual(site.navigations, [PARAMOUNT_URL], "the consumer's URL was loaded back from the home page the pick landed on");
  });

  test("a screen that shows first aborts the wait, discards its rejection, passes, and waits again", async (t) => {

    const checkRejections = assertNoUnhandledRejections();

    t.after(checkRejections);

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, picked) => { picked.state.overlay = false; });
    const signals: AbortSignal[] = [];

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL, wait: async (signal) => {

      signals.push(signal);

      if(signals.length > 1) {

        return "after";
      }

      // The first wait never answers on its own, and rejects when its signal aborts, as Puppeteer's waits do.
      const held = Promise.withResolvers<string>();

      signal.addEventListener("abort", () => { held.reject(new Error("The wait was aborted.")); });

      return held.promise;
    } });

    await drainClock(clock);

    assert.equal(await running, "after", "the answer is the wait that ran after the pass");
    assert.equal(signals[0]?.aborted, true, "the superseded wait was aborted");
    assert.deepEqual(site.clicks, [declared.picker.tile], "the screen was passed once");
    await settle();
  });

  test("a wait that rejects propagates its rejection and stops the watch", async () => {

    const clock = new TestClock();
    const site = makeSite(clock, HULU_URL);

    await assert.rejects(waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL, wait: async () => {

      await Promise.resolve();

      throw new Error("The wait lapsed.");
    } }), /The wait lapsed/, "the wait's own rejection");

    await settle();

    const reads = site.fake.evaluations.length;

    clock.advance(1000);
    await settle();

    assert.equal(clock.pending, 0, "the watch left nothing on the clock");
    assert.equal(site.fake.evaluations.length, reads, "and reads no more");
  });

  test("a failed pass rejects with its ProfilePickerError", async () => {

    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL);

    site.state.overlay = true;
    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL, wait: async (signal) => {

      const held = Promise.withResolvers<string>();

      signal.addEventListener("abort", () => { held.reject(new Error("The wait was aborted.")); });

      return held.promise;
    } });

    const rejection = assert.rejects(running, { constructor: ProfilePickerError, message: HULU_STAYED_OPEN }, "the pass's own error, carrying its warning");

    await drainClock(clock);
    await rejection;
    assert.deepEqual(linesAt("warn"), [HULU_STAYED_OPEN], "the warning logged once");
  });

  test("after two passes the wait runs alone", async () => {

    // The screen returns with every wait, so the third wait answers with it still showing: no watch, no read, no third pass.
    const clock = new TestClock();
    const declared = declaredFor(HULU_URL);
    const site = makeSite(clock, HULU_URL, (_selector, picked) => { picked.state.overlay = false; });
    let waits = 0;

    site.state.tiles.set(declared.picker.tile, PROFILE_NAME);

    const running = waitPastProfilePicker(site.fake.page, { clock, navigate: site.navigate, url: HULU_URL, wait: async () => {

      waits++;
      site.state.overlay = true;

      await Promise.resolve();

      return waits;
    } });

    await drainClock(clock);

    assert.equal(await running, 3, "the third wait's answer");
    assert.deepEqual(site.clicks, [ declared.picker.tile, declared.picker.tile ], "two passes, each pressing the first profile");
    assert.deepEqual(linesAt("info"), [ HULU_CHOSE, HULU_CHOSE ], "and two choices logged");
    assert.equal(site.state.overlay, true, "the screen the third wait answered with was left to the wait's caller");
  });
});
