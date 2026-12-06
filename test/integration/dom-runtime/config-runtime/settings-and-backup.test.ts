/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * settings-and-backup.test.ts: DOM-runtime coverage for the settings form of the page's settings modules (src/webui/settings/):
 * its subtabs, resets, presets and save, its checkbox lists, input listeners and dependent fields, the pending toast on page load, and the configuration
 * export and import. The harness and the guidance for adding tests sit in config-runtime.helpers.ts.
 */

import { describe, test } from "node:test";
import type { CapturedFetchCall } from "./config-runtime.helpers.ts";
import type { DisposableDomTestContext } from "../../../helpers/dom.helpers.ts";
import type { Nullable } from "../../../../src/types/common.shared.ts";
import type { PendingMarker } from "../../../../src/routes/config/settings/settings.shared.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { answerQuestion, appendFormField, dialogOpen, holdActionDismissal, installFetchSpy, readPageFailures, readQuestion, recordPageFailures, resetAllWithService,
  routeFetch, saveResponse, sendThrough, setStreamCount, settled, stubReloadAndPoll } = await import("./config-runtime.helpers.ts");
const { PLAYLIST_HINT } = await import("../../../../src/routes/config/channels/http/playlistHint.shared.ts");
const { QUESTION_IDS } = await import("../../../../src/routes/root/question.shared.ts");
const { TOAST_EXIT_CLASS } = await import("../../../../src/routes/kit/components.shared.ts");
const { RESTART_SETTINGS_SENTENCE } = await import("../../../../src/routes/config/vocabulary.ts");
const { openLandingPage } = await import("../../../helpers/dom.helpers.ts");
const { generateCollapsibleSection } = await import("../../../../src/routes/config/settings/settings.ts");
const { getSettingsSections } = await import("../../../../src/config/settings/settingsLayout.ts");
const { ADVANCED_TAB } = await import("../../../../src/config/settings/settingsTabs.shared.ts");
const { postJson } = await import("../../../helpers/integration.helpers.ts");

// The session storage key the form's unsaved edits are kept under, which the page reads as it loads.
const UNSAVED_KEY = "unsavedSettings";

/**
 * The save bar as a person reads it.
 */
interface SaveBar {

  // The count of unsaved settings it shows, null while the count is hidden.
  readonly count: string | null;

  // Whether Discard Changes shows.
  readonly discard: boolean;

  // Whether Save takes a press.
  readonly save: boolean;
}

// Edits a settings field as a person types into it: its value, then the input its listener hears.
function edit(ctx: DisposableDomTestContext, id: string, value: string): void {

  ctx.evaluate("(() => { const field = document.getElementById(" + JSON.stringify(id) + "); field.value = " + JSON.stringify(value) + "; " +
    "field.dispatchEvent(new Event('input', { bubbles: true })); })();");
}

// Reads the save bar.
function readBar(ctx: DisposableDomTestContext): SaveBar {

  return ctx.evaluateJson("(() => { const count = document.getElementById('unsaved-count'); return { count: count.hidden ? null : count.textContent, " +
    "discard: !document.getElementById('discard-btn').hidden, save: !document.getElementById('save-btn').disabled }; })()") as SaveBar;
}

// Reads the edits the tab keeps, each by its setting's path, null while none is kept.
function keptEdits(ctx: DisposableDomTestContext): Record<string, string> | null {

  return JSON.parse((ctx.evaluate("sessionStorage.getItem(" + JSON.stringify(UNSAVED_KEY) + ")") as string | null) ?? "null") as Record<string, string> | null;
}

// Reads a field's value.
function valueOf(ctx: DisposableDomTestContext, id: string): string {

  return ctx.evaluate("document.getElementById(" + JSON.stringify(id) + ").value") as string;
}

describe("settings/subtab: subtab initialization", () => {

  test("persists subtab selection under the config-specific localStorage key when switchConfigSubtab fires", async () => {

    /* The factory's storageKey is the SSOT for the config subtab's localStorage namespace. We pick a subtab known to exist in the server-rendered page (backup,
     * advanced, settings) and call switchConfigSubtab to confirm the persistence wires through.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.switchConfigSubtab('advanced', false)");

    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-config-subtab')"), "advanced",
      "switchConfigSubtab must persist under the config-specific storage key");
  });

  test("a press on a subtab's button switches the bar and writes the subtab's address, which names the Settings tab and the subtab", async () => {

    await using ctx = await openLandingPage();

    const press = (subtab: string): unknown => {

      ctx.evaluate("document.querySelector('.subtab-btn[data-subtab=\"" + subtab + "\"]').click();");

      return ctx.evaluateJson("[ document.documentElement.getAttribute('data-active-config-subtab'), window.location.hash, " +
        "document.querySelector('.subtab-btn[data-subtab=\"" + subtab + "\"]').getAttribute('aria-selected') ]");
    };

    assert.deepEqual(press("advanced"), [ "advanced", "#config/advanced", "true" ], "a subtab's address names its tab and the subtab");
    assert.deepEqual(press("settings"), [ "settings", "#config/settings", "true" ], "the first subtab's among them");
  });
});

describe("system/pendingToast: pending toast on page load", () => {

  test("a sessionStorage entry under 'pendingToast' surfaces as a toast immediately after IIFE init", async () => {

    /* showToastAfterReload writes a pendingToast entry into sessionStorage, then reloads. On the next page load, the pending toast's start-up consumes the
     * entry and shows it via showToast. We seed the entry before the page starts and confirm both: a toast appears AND sessionStorage is cleared.
     */
    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      page.evaluate("sessionStorage.setItem('pendingToast', JSON.stringify({ message: 'Server restarted.', type: 'success' }));");
    } });

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "the queued pendingToast should surface on init");
    assert.match(toast.textContent, /Server restarted\./);
    assert.equal(ctx.evaluate("sessionStorage.getItem('pendingToast')"), null,
      "consumePendingToast must delete the sessionStorage entry after reading it");
  });
});

describe("settings/fields: resetSetting", () => {

  test("sets the input value to its data-default and dispatches both 'input' and 'change' events", async () => {

    /* resetSetting is the per-field reset entry. The contract: replace dots with hyphens to find the input id, set value to data-default, and dispatch both
     * input (so updateModifiedIndicator + validateInput re-run) and change (so cascade handlers like the preset dropdown's onPresetChange fire). We assert all three.
     */
    await using ctx = await openLandingPage();

    appendFormField(ctx, "<input id=\"my-test-field\" name=\"my.test.field\" type=\"text\" value=\"changed\" data-default=\"original\">");

    /* Capture input/change firing via addEventListener so we don't trip the production wiring that already attached on form inputs. The synthetic input is
     * outside the production wiring, so events are captured by the listener we register here.
     */
    ctx.evaluate(
      "window.harnessEvents = [];" +
      "const inp = document.getElementById('my-test-field');" +
      "inp.addEventListener('input', () => window.harnessEvents.push('input'));" +
      "inp.addEventListener('change', () => window.harnessEvents.push('change'));"
    );

    ctx.evaluate("window.harnessExports.resetSetting('my.test.field')");

    assert.equal(ctx.evaluate("document.getElementById('my-test-field').value"), "original", "input value must equal data-default");
    assert.deepEqual(ctx.evaluateJson("window.harnessEvents"), [ "input", "change" ],
      "resetSetting must dispatch input then change so both listeners fire");
  });

  test("early-returns silently when the input does not exist", async () => {

    /* Defensive guard: a stale reset binding on a removed field must not throw. We invoke the function for a path that maps to no element and confirm no error
     * propagates (the assertion is implicit in the absence of an exception).
     */
    await using ctx = await openLandingPage();

    // Wrap in a try/catch inside the sandbox so any throw is captured for inspection.
    ctx.evaluate("window.harnessThrew = null; try { window.harnessExports.resetSetting('does.not.exist'); } catch(e) { window.harnessThrew = String(e); }");

    assert.equal(ctx.evaluate("window.harnessThrew"), null, "resetSetting must not throw for a missing input id");
  });

  test("checkbox inputs receive the boolean value derived from data-default ('true'/'false' coercion)", async () => {

    /* setInputValue routes checkbox inputs to .checked = (value === 'true'). The default attribute is a string ('true' or 'false'), so the coercion has to be
     * exact. We seed a checkbox with data-default='true' and confirm reset flips .checked to true.
     */
    await using ctx = await openLandingPage();

    appendFormField(ctx, "<input id=\"my-cb\" name=\"my.cb\" type=\"checkbox\" data-default=\"true\">");

    ctx.evaluate("window.harnessExports.resetSetting('my.cb')");

    assert.equal((ctx.document.getElementById("my-cb") as unknown as { checked: boolean }).checked, true,
      "data-default='true' must reset a checkbox to checked");
  });
});

describe("settings/fields: resetAllToDefaults / resetTabToDefaults", () => {

  test("resetAllToDefaults walks every input[data-default] in the form and applies its default", async () => {

    /* The reset runs at once: every input with data-default in the form gets reset (skipping disabled inputs), and its toast offers Undo. We seed two new inputs
     * and read both reset.
     */
    await using ctx = await openLandingPage();

    appendFormField(ctx, "<input id=\"f1\" name=\"f.1\" type=\"text\" value=\"x\" data-default=\"a\">");
    appendFormField(ctx, "<input id=\"f2\" name=\"f.2\" type=\"text\" value=\"y\" data-default=\"b\">");

    ctx.evaluate("window.harnessExports.resetAllToDefaults()");

    assert.equal(ctx.evaluate("document.getElementById('f1').value"), "a");
    assert.equal(ctx.evaluate("document.getElementById('f2').value"), "b");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "the toast offers Undo");
  });

  test("resetTabToDefaults restricts the reset to inputs inside the panel matching the supplied tabId", async () => {

    /* The handler scopes the reset to #subtab-{tabId}'s descendants. An input outside that panel must NOT be reset. We seed a panel-scoped fixture and a
     * counter-fixture in the form root and confirm only the panel-scoped one resets.
     */
    await using ctx = await openLandingPage();

    /* The settings panel is #subtab-settings. Append a fresh input inside it and another at form root so we can test the scope.
     */
    ctx.evaluate(
      "const panel = document.getElementById('subtab-settings');" +
      "panel.insertAdjacentHTML('beforeend', '<input id=\"in-panel\" name=\"in.panel\" type=\"text\" value=\"x\" data-default=\"def\">');"
    );
    appendFormField(ctx, "<input id=\"out-of-panel\" name=\"out.panel\" type=\"text\" value=\"y\" data-default=\"OUT\">");

    ctx.evaluate("window.harnessExports.resetTabToDefaults('settings')");

    assert.equal(ctx.evaluate("document.getElementById('in-panel').value"), "def", "in-panel input must reset");
    assert.equal(ctx.evaluate("document.getElementById('out-of-panel').value"), "y", "out-of-panel input must NOT reset");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "the toast offers Undo");
  });

  test("with Advanced shown and a field changed on each subtab, the one Reset to Defaults resets Advanced's field alone, and its toast offers Undo", async () => {

    /* The subtab row's one Reset to Defaults resets the subtab that shows. A number field of each subtab, each served at its default, is edited one past it as a
     * person types, and the press with Advanced shown puts Advanced's field back alone, the Settings field keeping what was typed.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.harnessExports.switchConfigSubtab('advanced', false)");

    const edit = (subtab: string): { def: string; id: string } => ctx.evaluateJson("(() => { const field = document.querySelector('#subtab-" + subtab +
      " input[type=\"number\"][data-default]:not(:disabled)'); field.value = String(Number(field.getAttribute('data-default')) + 1); " +
      "field.dispatchEvent(new Event('input', { bubbles: true })); return { def: field.getAttribute('data-default'), id: field.id }; })()") as
      { def: string; id: string };
    const settings = edit("settings");
    const advanced = edit("advanced");
    const valueOf = (id: string): unknown => ctx.evaluate("document.getElementById('" + id + "').value");

    ctx.evaluate("document.querySelector('.subtab-row [data-click-action=\"reset-tab-to-defaults\"]').click()");

    assert.deepEqual({ advanced: valueOf(advanced.id), settings: valueOf(settings.id) }, { advanced: advanced.def, settings: String(Number(settings.def) + 1) },
      "Advanced's field is back at its default and the Settings field keeps what was typed");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "the toast offers Undo");
  });

  test("a reset's Undo writes each field back as the reset found it, firing no event, and says the settings came back", async () => {

    await using ctx = await openLandingPage();

    appendFormField(ctx, "<input id=\"f1\" name=\"f.1\" type=\"text\" value=\"x\" data-default=\"a\">");
    ctx.evaluate("window.harnessEvents = 0; for(const type of [ 'input', 'change' ]) { document.getElementById('f1').addEventListener(type, () => { " +
      "window.harnessEvents++; }); }");
    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.resetAllToDefaults()");

    assert.equal(ctx.evaluate("document.getElementById('f1').value"), "a", "precondition: the reset writes the default");

    ctx.evaluate("document.getElementById('f1').value = 'typed'; document.querySelector('#toast-container .toast-action').click();");

    assert.deepEqual({ events: ctx.evaluate("window.harnessEvents"), value: ctx.evaluate("document.getElementById('f1').value") }, { events: 0, value: "x" },
      "the Undo writes the value the reset found, over a later edit, firing nothing");
    assert.deepEqual(settled(ctx).toasts.at(-1), { text: "Settings restored.", type: "info" }, "and says so");
  });

  test("a settings save that lands dismisses a reset's Undo toast, since the form it would restore then differs from what is stored", async () => {

    await using ctx = await openLandingPage();

    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.resetAllToDefaults()");

    const undoLeaving = (): boolean => ctx.evaluate("document.querySelector('#toast-container .toast-action').closest('.toast').classList.contains('" +
      TOAST_EXIT_CLASS + "')") as boolean;

    assert.equal(undoLeaving(), false, "precondition: the reset's toast stands");

    routeFetch(ctx, { "/config": { body: saveResponse() } });
    await sendThrough(ctx, "save");

    assert.equal(undoLeaving(), true, "the landed save dismisses it");
  });

  test("resetAllToDefaults names the Save Settings button in its toast, which offers Undo, with the service flag set and unset", async () => {

    /* The toast names the Save button through the label constant, composed when the handler runs, and offers Undo. The page renders once with the service flag
     * set and once with it unset, and each render toasts the same sentence, read verbatim.
     */
    const expected = {

      actions: ["Undo"],
      toasts: [{ text: "All settings reset to defaults. Click Save Settings to apply changes.", type: "info" }]
    };

    assert.deepEqual(await resetAllWithService("1"), expected, "with PRISMCAST_SERVICE set to 1");
    assert.deepEqual(await resetAllWithService(undefined), expected, "with PRISMCAST_SERVICE unset");
  });
});

describe("settings/sections: the Advanced tab's collapsible sections", () => {

  /* Each row works on the page's first collapsible section, read from the page, and reads whether its details element is open and the section state the page
   * stored, one boolean per section id. A press lands on the section's summary, as a person's does.
   */
  const SECTION = "document.querySelector('.advanced-section')";
  const READ = "({ open: " + SECTION + ".open, stored: JSON.parse(localStorage.getItem('prismcast-advanced-sections')) })";
  const sectionId = (ctx: DisposableDomTestContext): string => ctx.evaluate(SECTION + ".dataset.section") as string;
  const storeState = (ctx: DisposableDomTestContext, open: boolean): void => {

    ctx.evaluate("localStorage.setItem('prismcast-advanced-sections', JSON.stringify({ [" + SECTION + ".dataset.section]: " + String(open) + " }));");
  };

  // Plants the page's first section as the server renders it for a context holding one of its settings pending, in the page's own section's place.
  const plantPendingSection = (page: DisposableDomTestContext): void => {

    const section = getSettingsSections(ADVANCED_TAB.id).find((candidate) => candidate.id === sectionId(page));
    const path = section?.settings[0]?.path;

    assert.ok(section && path, "precondition: the page's first section is an Advanced section holding a setting");

    const pending = new Map<string, PendingMarker>([[ path, { kind: "unrealized", path, text: "Held." } ]]);

    page.evaluate(SECTION + ".outerHTML = " + JSON.stringify(generateCollapsibleSection(section, { envOverrides: new Map(), pending })) + ";");
  };

  test("a press on a section's header opens the section and a second closes it, the stored state following", async () => {

    await using ctx = await openLandingPage();

    const id = sectionId(ctx);

    ctx.evaluate(SECTION + ".querySelector('.section-header').click();");

    assert.deepEqual(ctx.evaluateJson(READ), { open: true, stored: { [id]: true } }, "a press opens the section and stores it open");

    ctx.evaluate(SECTION + ".querySelector('.section-header').click();");

    assert.deepEqual(ctx.evaluateJson(READ), { open: false, stored: { [id]: false } }, "and a second closes it and stores it closed");
  });

  test("a press keeps the state the page stored for every other section", async () => {

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      page.evaluate("localStorage.setItem('prismcast-advanced-sections', JSON.stringify({ other: true }));");
    } });

    const id = sectionId(ctx);

    ctx.evaluate(SECTION + ".querySelector('.section-header').click();");

    assert.deepEqual(ctx.evaluateJson(READ), { open: true, stored: { [id]: true, other: true } });
  });

  test("a section stored open opens on load", async () => {

    await using ctx = await openLandingPage({ beforeScripts: (page) => storeState(page, true) });

    assert.deepEqual(ctx.evaluateJson(READ), { open: true, stored: { [sectionId(ctx)]: true } });
  });

  test("a section the server opens for a pending setting stays open on load under a stored closed state", async () => {

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      plantPendingSection(page);
      storeState(page, false);
    } });

    assert.deepEqual(ctx.evaluateJson(READ), { open: true, stored: { [sectionId(ctx)]: false } });
  });

  test("the toggle a browser fires after the start-up, for a section the server opened or the start-up opened, stores nothing, and a person's toggle after it " +
    "stores the section", async () => {

    /* A browser fires a details element's toggle after the change that caused it, so the toggles of the server's open and of the start-up's own arrive once the
     * start-up has run. The tier fires each at once, so the row dispatches them as the browser does. The first section is the server's, the second the start-up's.
     */
    const SECOND = "document.querySelectorAll('.advanced-section')[1]";

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      plantPendingSection(page);
      page.evaluate("localStorage.setItem('prismcast-advanced-sections', JSON.stringify({ [" + SECOND + ".dataset.section]: true }));");
    } });

    const [ first, second ] = ctx.evaluateJson("[ " + SECTION + ".dataset.section, " + SECOND + ".dataset.section ]") as [ string, string ];

    ctx.evaluate(SECTION + ".dispatchEvent(new Event('toggle')); " + SECOND + ".dispatchEvent(new Event('toggle'));");

    assert.deepEqual(ctx.evaluateJson("[ " + SECTION + ".open, " + SECOND + ".open ]"), [ true, true ], "precondition: each section opens");
    assert.deepEqual((ctx.evaluateJson(READ) as { stored: unknown }).stored, { [second]: true }, "the late toggles store nothing");

    ctx.evaluate(SECTION + ".querySelector('.section-header').click();");

    assert.deepEqual(ctx.evaluateJson(READ), { open: false, stored: { [first]: false, [second]: true } }, "and a person's close of the server's section stores it");
  });
});

describe("settings/presets: preset application (onPresetChange via streaming-qualityPreset change event)", () => {

  test("changing the quality preset auto-fills bitrate (Mbps) and frame rate fields", async () => {

    /* The preset table is keyed by preset id and emits {streaming-videoBitsPerSecond, streaming-frameRate}, with the bitrate converted to Mbps when the page
     * route writes the settings data block. The handler sets each input.value from the preset map. We select the first preset other than the current one and
     * assert that at least one of the auto-filled fields changed...a test that depends on exact preset numbers should take its preset id from
     * VIDEO_QUALITY_PRESETS.
     */
    await using ctx = await openLandingPage();

    /* Capture the pre-change values so we can compare. The preset select renders one option per VIDEO_QUALITY_PRESETS entry; we pick the first non-current one.
     */
    const initialBitrate = ctx.evaluate("document.getElementById('streaming-videoBitsPerSecond')?.value") as string;
    const initialFps = ctx.evaluate("document.getElementById('streaming-frameRate')?.value") as string;

    /* Find a preset id different from the currently-selected one. The select element renders <option value="presetId"> for each preset.
     */
    const otherPresetId = ctx.evaluate(
      "(() => {" +
      "  const sel = document.getElementById('streaming-qualityPreset');" +
      "  if(!sel) return null;" +
      "  const current = sel.value;" +
      "  for(const opt of sel.options) { if((opt.value !== current) && (opt.value !== 'custom') && (opt.value !== '')) return opt.value; }" +
      "  return null;" +
      "})()"
    ) as string | null;

    assert.ok(otherPresetId, "settings page must render at least two preset options for this test to be meaningful");

    /* Trigger onPresetChange via the change event the quality presets' start-up listens for. Setting .value alone does not fire change; dispatchEvent does.
     */
    ctx.evaluate(
      "const sel = document.getElementById('streaming-qualityPreset');" +
      "sel.value = '" + otherPresetId + "';" +
      "sel.dispatchEvent(new Event('change', { bubbles: true }));"
    );

    const newBitrate = ctx.evaluate("document.getElementById('streaming-videoBitsPerSecond')?.value") as string;
    const newFps = ctx.evaluate("document.getElementById('streaming-frameRate')?.value") as string;

    /* The preset must have changed at least one of the fields. If both are unchanged, the auto-fill did not fire.
     */
    assert.ok((newBitrate !== initialBitrate) || (newFps !== initialFps),
      "selecting a different preset must update bitrate or frame rate (got bitrate '" + initialBitrate + "'→'" + newBitrate +
      "', fps '" + initialFps + "'→'" + newFps + "')");
  });

  test("an unknown preset id is a silent no-op (no fields mutated)", async () => {

    /* The handler reads presetValues[presetId] and short-circuits when the entry is undefined. We dispatch a change with a bogus id and confirm bitrate/fps
     * stay at their original values.
     */
    await using ctx = await openLandingPage();

    const before = ctx.evaluate(
      "JSON.stringify({ b: document.getElementById('streaming-videoBitsPerSecond')?.value, f: document.getElementById('streaming-frameRate')?.value })"
    ) as string;

    ctx.evaluate(
      "const sel = document.getElementById('streaming-qualityPreset');" +
      "sel.value = '__bogus__';" +
      "sel.dispatchEvent(new Event('change', { bubbles: true }));"
    );

    const after = ctx.evaluate(
      "JSON.stringify({ b: document.getElementById('streaming-videoBitsPerSecond')?.value, f: document.getElementById('streaming-frameRate')?.value })"
    ) as string;

    assert.equal(after, before, "unknown preset id must leave bitrate/fps unchanged");
  });
});

describe("settings/fields: unsaved settings, the edits a tab keeps and Discard Changes", () => {

  test("an edit counts as unsaved and enables Save, and an edit back to the saved value leaves the count", async () => {

    await using ctx = await openLandingPage();

    const name = valueOf(ctx, "hdhr-friendlyName");

    assert.deepEqual(readBar(ctx), { count: null, discard: false, save: false }, "precondition: nothing is unsaved, so the count and Discard Changes are hidden and " +
      "Save takes no press");

    edit(ctx, "hdhr-friendlyName", "Test Tuner");

    assert.deepEqual(readBar(ctx), { count: "1 setting not saved", discard: true, save: true }, "an edit shows the count, Discard Changes and an enabled Save");

    edit(ctx, "hls-idleTimeout", "45");

    assert.equal(readBar(ctx).count, "2 settings not saved", "a second setting counts");

    edit(ctx, "hdhr-friendlyName", name);

    assert.equal(readBar(ctx).count, "1 setting not saved", "a setting edited back to its saved value leaves the count");
  });

  test("Discard Changes puts every unsaved field back to its saved value and keeps nothing, and its Undo writes the edits back", async () => {

    await using ctx = await openLandingPage();

    const saved = { "hdhr-friendlyName": valueOf(ctx, "hdhr-friendlyName"), "hls-idleTimeout": valueOf(ctx, "hls-idleTimeout") };
    const values = (): Record<string, string> => ({ "hdhr-friendlyName": valueOf(ctx, "hdhr-friendlyName"), "hls-idleTimeout": valueOf(ctx, "hls-idleTimeout") });

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    edit(ctx, "hls-idleTimeout", "45");

    assert.deepEqual(keptEdits(ctx), { "hdhr.friendlyName": "Test Tuner", "hls.idleTimeout": "45" }, "precondition: the tab keeps each edit");

    holdActionDismissal(ctx);
    ctx.evaluate("document.getElementById('discard-btn').click();");

    assert.deepEqual(values(), saved, "each field holds its saved value");
    assert.deepEqual([ keptEdits(ctx), readBar(ctx) ], [ null, { count: null, discard: false, save: false } ], "nothing is kept and nothing counts");
    assert.deepEqual(settled(ctx).toasts.at(-1), { text: "Changes discarded.", type: "info" }, "the toast says so");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");

    assert.deepEqual(values(), { "hdhr-friendlyName": "Test Tuner", "hls-idleTimeout": "45" }, "the Undo writes the edits back");
    assert.deepEqual([ keptEdits(ctx), readBar(ctx).count ], [ { "hdhr.friendlyName": "Test Tuner", "hls.idleTimeout": "45" }, "2 settings not saved" ],
      "and the tab keeps them again as unsaved");
  });

  test("a reload shows the edits the tab kept as unsaved, and drops one whose setting the form does not hold", async () => {

    let kept = "";

    {

      await using first = await openLandingPage();

      edit(first, "hdhr-friendlyName", "Test Tuner");
      kept = first.evaluate("sessionStorage.getItem(" + JSON.stringify(UNSAVED_KEY) + ")") as string;
    }

    const stored = JSON.stringify({ ...(JSON.parse(kept) as Record<string, string>), "retired.setting": "1" });

    await using ctx = await openLandingPage({ beforeScripts: (page) => {

      page.evaluate("sessionStorage.setItem(" + JSON.stringify(UNSAVED_KEY) + ", " + JSON.stringify(stored) + ");");
    } });

    assert.equal(valueOf(ctx, "hdhr-friendlyName"), "Test Tuner", "the reloaded form shows the kept edit");
    assert.deepEqual(readBar(ctx), { count: "1 setting not saved", discard: true, save: true }, "and counts it as unsaved");
    assert.deepEqual(keptEdits(ctx), { "hdhr.friendlyName": "Test Tuner" }, "the edit of a setting the form does not hold is dropped");
  });

  test("a save, an import and Discard Changes each leave nothing kept", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    installFetchSpy(ctx, saveResponse());
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    assert.notEqual(keptEdits(ctx), null, "precondition: the tab keeps the edit before the save");
    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();

    assert.deepEqual([ keptEdits(ctx), readBar(ctx).count ], [ null, null ], "a landed save keeps nothing, the posted value being saved");

    edit(ctx, "hls-idleTimeout", "45");
    assert.notEqual(keptEdits(ctx), null, "precondition: the tab keeps the edit before the import");
    ctx.evaluate("window.harnessExports.importConfig({ files: [ new File(['{}'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' });");
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    assert.equal(keptEdits(ctx), null, "a landed import keeps nothing, so its reload shows the imported settings");

    edit(ctx, "hdhr-friendlyName", "Another Tuner");
    assert.notEqual(keptEdits(ctx), null, "precondition: the tab keeps the edit before Discard Changes");
    ctx.evaluate("document.getElementById('discard-btn').click();");

    assert.equal(keptEdits(ctx), null, "Discard Changes keeps nothing");
  });

  test("an edit made while a save is out stays unsaved, counted and kept, once the save lands", async () => {

    // The stub holds the save's answer until the row releases it, so the second edit lands while the save is out, and the save posts the first edit alone.
    await using ctx = await openLandingPage();

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    ctx.evaluate("document.getElementById('settings-form').noValidate = true; window.harnessBodies = []; window.fetch = (url, options) => { " +
      "window.harnessBodies.push(options.body); return new Promise((resolve) => { window.harnessRelease = () => resolve({ ok: true, json: () => " +
      "Promise.resolve(" + JSON.stringify(saveResponse()) + ") }); }); };");
    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();
    edit(ctx, "hls-idleTimeout", "45");
    ctx.evaluate("window.harnessRelease();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessBodies.map((body) => JSON.parse(body))"), [{ hdhr: { friendlyName: "Test Tuner" } }],
      "precondition: the save posts the first edit alone");
    assert.deepEqual({ bar: readBar(ctx), kept: keptEdits(ctx) }, { bar: { count: "1 setting not saved", discard: true, save: true },
      kept: { "hls.idleTimeout": "45" } }, "the edit the save never posted stays unsaved, counted and kept");
  });

  test("a save whose answer marks a setting not applied yet leaves Save taking a press with nothing unsaved, and the press posts the empty body", async () => {

    // A save of nothing retries a saved value the server could not apply, so Save takes a press while a marker says one waits.
    await using ctx = await openLandingPage();

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    installFetchSpy(ctx, saveResponse({ pending: [{ kind: "unrealized", path: "hdhr.friendlyName", text: "Not applied yet." }] }));
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");
    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();

    assert.deepEqual(readBar(ctx), { count: null, discard: false, save: true }, "nothing is unsaved, and Save takes a press while the marker waits");

    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();

    assert.deepEqual((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).map(({ body }) => JSON.parse(body ?? "null") as unknown),
      [ { hdhr: { friendlyName: "Test Tuner" } }, {} ], "the press posts the empty body, which retries the value");
  });

  test("a kept edit of a field an environment variable locks is skipped, and the other kept edits are written", async () => {

    const original = process.env["HDHR_FRIENDLY_NAME"];

    process.env["HDHR_FRIENDLY_NAME"] = "Locked Tuner";

    try {

      await using ctx = await openLandingPage({ beforeScripts: (page) => {

        page.evaluate("sessionStorage.setItem(" + JSON.stringify(UNSAVED_KEY) + ", " + JSON.stringify(JSON.stringify({ "hdhr.friendlyName": "Typed Tuner",
          "hls.idleTimeout": "45" })) + ");");
      } });

      assert.equal(ctx.evaluate("document.getElementById('hdhr-friendlyName').disabled"), true, "precondition: the variable locks the field");
      assert.notEqual(valueOf(ctx, "hdhr-friendlyName"), "Typed Tuner", "the locked field keeps what the server rendered");
      assert.equal(valueOf(ctx, "hls-idleTimeout"), "45", "the other kept edit is written");
      assert.deepEqual([ keptEdits(ctx), readBar(ctx).count ], [ { "hls.idleTimeout": "45" }, "1 setting not saved" ], "and the locked field's edit is dropped");
    } finally {

      if(original === undefined) {

        Reflect.deleteProperty(process.env, "HDHR_FRIENDLY_NAME");
      } else {

        process.env["HDHR_FRIENDLY_NAME"] = original;
      }
    }
  });
});

describe("settings/form: submitSettingsForm", () => {

  test("a save posts only the settings this tab changed, each nested by its dot-separated path, so a save another tab made is never written back over", async () => {

    /* A setting of each subtab is edited as a person types, and the press on Save posts those two alone, nested as the server reads them, every other setting the
     * form shows left out for the server to keep as it stands. The form skips constraint validation, as the press on Save below explains.
     */
    await using ctx = await openLandingPage();

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    edit(ctx, "hls-idleTimeout", "45");
    installFetchSpy(ctx, saveResponse());
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");
    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ contentType, method, url }) => ({ contentType, method, url })), [{ contentType: "application/json", method: "POST", url: "/config" }],
      "one JSON post to /config");
    assert.deepEqual(JSON.parse(calls[0]?.body ?? "null"), { hdhr: { friendlyName: "Test Tuner" }, hls: { idleTimeout: "45" } },
      "the body holds the changed settings alone, nested by their paths");
  });

  test("a press on Save submits the settings form through the action the page registers, which posts the form once to /config", async () => {

    /* happy-dom answers a click of a submit button with its form's requestSubmit, whose submit reaches the dispatcher. The dispatcher prevents the submit's
     * default whatever the handler does, so the post is what shows the handler ran. happy-dom's step check takes the floating-point remainder of a number
     * field's value by its step, ignoring the minimum the steps count from, so a served field whose value stands a whole number of fractional steps above its
     * minimum leaves a remainder and reads as a mismatch, which Chrome does not. The row has the form skip constraint validation, so the submit goes out as it
     * does in Chrome. Save takes a press once a setting is unsaved, so the row edits one first.
     */
    await using ctx = await openLandingPage();

    edit(ctx, "hdhr-friendlyName", "Test Tuner");
    installFetchSpy(ctx, saveResponse());
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");
    ctx.evaluate("document.getElementById('save-btn').click();");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ method, url }) => ({ method, url })), [{ method: "POST", url: "/config" }], "one POST of the form to /config");
  });

  test("clears prior field errors before posting (.error and .form-error.dynamic stripped)", async () => {

    /* clearFieldErrors runs at the top of submitSettingsForm. We seed an input with .error and a sibling .form-error.dynamic, submit, and assert both are gone
     * post-submit. clearFieldErrors runs synchronously before the fetch is called, so checking the state after submit is enough.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<div class=\"form-group\"><input name=\"x\" type=\"text\" class=\"form-input error\"><div class=\"form-error dynamic\">Old</div></div>");

    installFetchSpy(ctx, saveResponse());
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector(".form-input.error") === null, ".error class must be stripped from inputs");
    assert.ok(ctx.document.querySelector(".form-error.dynamic") === null, ".form-error.dynamic must be removed");
  });

  test("data.errors shape renders inline field errors via class+message and shows an error toast", async () => {

    /* The validation-error envelope: { errors: { 'streaming.frameRate': 'Out of range' } }. The handler routes each entry to the corresponding input id (dots
     * to hyphens), adds .error, and appends a .form-error.dynamic to the input's .form-group. We seed a matching field, return the envelope from a stub fetch,
     * and confirm both the input class and the appended error div.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<div class=\"form-group\"><input id=\"streaming-frameRate\" name=\"streaming.frameRate\" type=\"text\" class=\"form-input\"></div>");

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve({ success: false, errors: { 'streaming.frameRate': 'Out of range' } }) });"
    );

    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    const input = ctx.document.getElementById("streaming-frameRate");

    assert.ok(input, "seeded input fixture must be present");
    assert.equal(input.classList.contains("error"), true, "field input must gain the .error class");

    const dynamicErr = ctx.document.querySelector(".form-error.dynamic");

    assert.ok(dynamicErr, "an inline .form-error.dynamic must be appended to the input's .form-group");
    assert.equal(dynamicErr.textContent, "Out of range", "the error text must come from the envelope's errors map");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an error toast must surface the 'please correct the errors below' message");
    assert.match(toast.textContent, /errors below/);
  });

  test("non-validation failure surfaces extractErrorMessage(data, fallback) via toast", async () => {

    /* The else branch of submitSettingsForm: response is not ok, no errors map, but a top-level error/message string. extractErrorMessage prefers .error then
     * .message then the fallback. We confirm the .error path lands in the toast.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve({ success: false, error: 'Server explosion.' }) });");
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "toast must surface non-validation failures");
    assert.match(toast.textContent, /Server explosion\./);
  });

  test("network failure toasts 'Failed to save settings' with the underlying error message", async () => {

    /* The catch branch catches network errors and toasts with the err.message appended. We override fetch to throw and assert the toast format.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "submit failure should attach a toast to #toast-container");
    assert.match(toast.textContent, /Failed to save settings: Network down\./);
  });

  test("success without willRestart shows the data.message as a success toast (no restart polling)", async () => {

    /* The simple success path: response.ok && data.success && !willRestart -> toast with data.message. We confirm the message lands.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate(
      "window.harnessSave = " + JSON.stringify(saveResponse({ message: "Settings saved." })) + ";" +
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(window.harnessSave) });"
    );
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "submit success without willRestart should attach a toast to #toast-container");
    assert.match(toast.textContent, /Settings saved\./);
  });

  test("success + willRestart + deferred shows the restart dialog with the live stream count from the status channel", async () => {

    /* The deferred-restart path: streams are active, so the server defers the restart and sends willRestart=true, deferred=true, activeStreams=N. The handler
     * shows the restart-dialog modal and writes the LIVE stream count into #restart-stream-count - showPendingRestartDialog sets the count from activeStreams
     * initially, then immediately calls updateRestartDialogStatus which overwrites it from activeStreamCount. So the displayed count is the client's own view
     * of streams, not the server's snapshot, and the two deliberately differ here. We seed a count of two so updateRestartDialogStatus does NOT collapse the
     * dialog (count > 0 keeps pendingRestart pending), then assert both visibility and the live count.
     */
    await using ctx = await openLandingPage();

    setStreamCount(ctx, 2);
    ctx.evaluate("document.getElementById('settings-form').innerHTML = '';");
    appendFormField(ctx, "<input name=\"x\" type=\"text\" value=\"1\">");

    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" +
      JSON.stringify(saveResponse({ activeStreams: 3, deferred: true, willRestart: true })) +
      ") });"
    );
    ctx.evaluate("window.harnessExports.submitSettingsForm({ preventDefault: () => {} })");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "restart-dialog"), true, "restart-dialog must be visible after deferred willRestart");
    assert.equal(ctx.document.getElementById("restart-stream-count")?.textContent, "2",
      "stream count must mirror activeStreamCount (the live client-side count), not the server's activeStreams snapshot");
  });

  test("a refused save's mark and sentence leave a field whose value changes, by Discard Changes, a typed edit and the field's own reset", async () => {

    // The stub refuses every save, naming the friendly name's field, so each leg's save marks the field afresh.
    await using ctx = await openLandingPage();

    const SENTENCE = "The name is refused.";
    const refusal = (): unknown => ctx.evaluateJson("(() => { const field = document.getElementById('hdhr-friendlyName'); return { mark: " +
      "field.classList.contains('error'), sentence: field.closest('.form-group').querySelector('.form-error.dynamic')?.textContent ?? null }; })()");
    const refuse = async (): Promise<void> => {

      edit(ctx, "hdhr-friendlyName", "Refused Tuner");
      ctx.evaluate("document.getElementById('save-btn').click();");
      await ctx.flushAsync();

      assert.deepEqual(refusal(), { mark: true, sentence: SENTENCE }, "precondition: the refusal marks the field and places its sentence");
    };
    const cleared = { mark: false, sentence: null };

    routeFetch(ctx, { "/config": { body: { errors: { "hdhr.friendlyName": SENTENCE }, success: false }, ok: false } });
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");

    await refuse();
    ctx.evaluate("document.getElementById('discard-btn').click();");

    assert.deepEqual({ bar: readBar(ctx), refusal: refusal() }, { bar: { count: null, discard: false, save: false }, refusal: cleared },
      "Discard Changes leaves the restored field with neither");

    await refuse();
    edit(ctx, "hdhr-friendlyName", "Retyped Tuner");

    assert.deepEqual(refusal(), cleared, "a typed edit drops them");

    await refuse();
    ctx.evaluate("document.getElementById('hdhr-friendlyName').closest('.form-group').querySelector('.btn-reset').click();");

    assert.deepEqual(refusal(), cleared, "and so does the field's own reset");
  });

  test("a refusal naming a field marks it invalid and describes it by the sentence shown under it, neither standing once its value changes or a save goes out, " +
    "and a number outside its bounds is marked invalid with no description", async () => {

    /* A screen reader reads a field's error from its aria-invalid and from the element its aria-describedby names, so the row resolves that id as a browser
     * would and reads the element it reaches. The first refusal answers saves sent before any answer lands, as Enter in a field can send them while Save takes
     * no press with its request out, and the field holds one sentence for them all. A save going out clears the field before its request is answered, so that
     * leg reads at the submit.
     */
    await using ctx = await openLandingPage();

    const SENTENCE = "The name is refused.";
    const readField = (id: string): unknown => ctx.evaluateJson("(() => { const field = document.getElementById(" + JSON.stringify(id) + "); " +
      "const named = field.getAttribute('aria-describedby'); const described = (named === null) ? null : document.getElementById(named); " +
      "const shown = Array.from(field.closest('.form-group').querySelectorAll('.form-error.dynamic')); return { description: described?.textContent ?? null, " +
      "invalid: field.getAttribute('aria-invalid'), shown: shown.map((sentence) => sentence.textContent), shownIsDescription: (shown.length === 1) && " +
      "(shown[0] === described) }; })()");
    const submit = (): void => {

      ctx.evaluate("document.getElementById('settings-form').requestSubmit();");
    };
    const cleared = { description: null, invalid: null, shown: [], shownIsDescription: false };

    routeFetch(ctx, { "/config": { body: { errors: { "hdhr.friendlyName": SENTENCE }, success: false }, ok: false } });
    ctx.evaluate("document.getElementById('settings-form').noValidate = true;");
    edit(ctx, "hdhr-friendlyName", "Refused Tuner");
    submit();
    submit();
    await ctx.flushAsync();

    assert.deepEqual(readField("hdhr-friendlyName"), { description: SENTENCE, invalid: "true", shown: [SENTENCE], shownIsDescription: true },
      "the refusal marks the field invalid and describes it by the one sentence shown under it");

    edit(ctx, "hdhr-friendlyName", "Retyped Tuner");

    assert.deepEqual(readField("hdhr-friendlyName"), cleared, "a changed value takes the mark, the description and the sentence off");

    submit();
    await ctx.flushAsync();

    assert.equal((readField("hdhr-friendlyName") as { invalid: unknown }).invalid, "true", "precondition: a second refusal marks the field again");

    routeFetch(ctx, { "/config": { body: saveResponse(), ok: true } });
    submit();

    assert.deepEqual(readField("hdhr-friendlyName"), cleared, "a save going out takes them off");

    await ctx.flushAsync();

    const bounded = ctx.evaluate("Array.from(document.querySelectorAll('#settings-form input[type=\"number\"]')).find((input) => (input.min !== '') && " +
      "(input.max !== ''))?.id ?? null") as string | null;

    assert.ok(bounded, "precondition: the page renders a bounded number field");

    edit(ctx, bounded, String(Number(ctx.evaluate("document.getElementById(" + JSON.stringify(bounded) + ").max")) + 1000));

    assert.deepEqual(readField(bounded), { ...cleared, invalid: "true" }, "a number outside its bounds is marked invalid with no description");

    edit(ctx, bounded, ctx.evaluate("document.getElementById(" + JSON.stringify(bounded) + ").max") as string);

    assert.deepEqual(readField(bounded), cleared, "and a number back inside them is not");
  });
});

describe("settings/backup: exportConfig / exportChannels", () => {

  test("exportConfig GETs /config/export and triggers a synthetic download anchor click", async () => {

    /* The export path constructs an <a download="prismcast-config.json"> via createObjectURL, appends, clicks, and removes. happy-dom's createObjectURL returns a
     * blob: URL string; we capture the constructed anchor's attributes by spying on appendChild.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, blob: () => Promise.resolve(new Blob(['x'], { type: 'application/json' })) });" +
      "};" +
      "window.harnessAnchorClicks = [];" +
      "const origAppend = document.body.appendChild.bind(document.body);" +
      "document.body.appendChild = (el) => {" +
      "  if(el && (el.tagName === 'A')) {" +
      "    window.harnessAnchorClicks.push({ download: el.download, hasHref: !!el.href });" +
      "  }" +
      "  return origAppend(el);" +
      "};"
    );

    ctx.evaluate("window.harnessExports.exportConfig()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/export");
    assert.equal(calls[0]!.method, "GET");

    const anchorClicks = ctx.evaluateJson("window.harnessAnchorClicks") as { download: string; hasHref: boolean }[];

    assert.equal(anchorClicks.length, 1, "exportConfig must construct exactly one download anchor");
    assert.equal(anchorClicks[0]!.download, "prismcast-config.json", "download attribute must use the canonical filename");
    assert.equal(anchorClicks[0]!.hasHref, true, "anchor must have an href set (the createObjectURL blob URL)");
  });

  test("exportChannels GETs /config/channels/export with the channels-specific download filename", async () => {

    await using ctx = await openLandingPage();

    ctx.evaluate(
      "window.harnessFetchCalls = [];" +
      "window.fetch = (url, opts) => {" +
      "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET' });" +
      "  return Promise.resolve({ ok: true, blob: () => Promise.resolve(new Blob(['{}'], { type: 'application/json' })) });" +
      "};" +
      "window.harnessAnchorClicks = [];" +
      "const origAppend = document.body.appendChild.bind(document.body);" +
      "document.body.appendChild = (el) => {" +
      "  if(el && (el.tagName === 'A')) { window.harnessAnchorClicks.push({ download: el.download }); }" +
      "  return origAppend(el);" +
      "};"
    );

    ctx.evaluate("window.harnessExports.exportChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls[0]!.url, "/config/channels/export");

    const anchorClicks = ctx.evaluateJson("window.harnessAnchorClicks") as { download: string }[];

    assert.equal(anchorClicks[0]!.download, "prismcast-channels.json");
  });

  test("exportConfig surfaces fetch failures via an error toast", async () => {

    /* The catch branch surfaces err.message in a toast. We override fetch to throw and confirm.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("window.fetch = () => Promise.reject(new Error('Disk full.'));");
    ctx.evaluate("window.harnessExports.exportConfig()");
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "export failure should attach a toast to #toast-container");
    assert.match(toast.textContent, /Failed to download settings: Disk full\./);
  });

  test("a refused download says why and downloads nothing", async () => {

    // The stub answers the export as its route refuses one, the envelope's error, its body readable as a file too, and counts each download anchor the page
    // builds, so a refusal read as the file shows as an anchor.
    await using ctx = await openLandingPage();

    const refusal = JSON.stringify({ error: "The settings could not be read.", success: false });

    ctx.evaluate("window.fetch = () => Promise.resolve({ blob: () => Promise.resolve(new Blob([" + JSON.stringify(refusal) + "])), json: () => Promise.resolve(" +
      refusal + "), ok: false }); window.harnessAnchors = 0; (() => { const append = document.body.appendChild.bind(document.body); " +
      "document.body.appendChild = (element) => { window.harnessAnchors += (element.tagName === 'A') ? 1 : 0; return append(element); }; })();");
    ctx.evaluate("window.harnessExports.exportConfig()");
    await ctx.flushAsync();

    assert.deepEqual({ anchors: ctx.evaluate("window.harnessAnchors"), toasts: settled(ctx).toasts }, { anchors: 0,
      toasts: [{ text: "Failed to download settings: The settings could not be read.", type: "error" }] }, "the refusal says why and builds no download");
  });
});

describe("settings/backup: importConfig", () => {

  test("aborts the import when the question is answered Cancel", async () => {

    /* The handler reads the file, parses JSON, and gates the POST behind the page's question. We seed a valid file, answer the question Cancel, and assert no
     * fetch.
     */
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, saveResponse());

    /* The import reads the picked file through the file's own text(), which happy-dom's File provides. We hand importConfig a plain object standing in for the
     * picker, its files holding one File with the text and its value the one the import clears.
     */
    ctx.evaluate(
      "const input = { files: [ new File(['{ \"foo\": 1 }'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' };" +
      "window.harnessExports.importConfig(input);"
    );
    await ctx.flushAsync();
    await answerQuestion(ctx, "wayOut");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "a question answered Cancel must not POST /config/import");
  });

  test("asks in the question dialog, its sentence closing on the restart sentence the page shares", async () => {

    // The question names the settings that wait for a restart in the one sentence every restart promise on the page reads, so it reads that sentence rather
    // than words of its own.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx, saveResponse());
    ctx.evaluate("window.harnessExports.importConfig({ files: [ new File(['{}'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' });");
    await ctx.flushAsync();

    assert.deepEqual(readQuestion(ctx), { act: "Import", open: true, sentence: "This replaces the current settings. " + RESTART_SETTINGS_SENTENCE,
      title: "Import Settings?", wayOut: "Cancel" }, "the import asks once, its sentence closing on the shared restart sentence");
    assert.equal(ctx.document.getElementById(QUESTION_IDS.act)?.className, "btn btn-danger", "Import takes the look of an act that replaces what stands");
  });

  test("POSTs /config/import with the parsed JSON content when the question is answered Import", async () => {

    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    installFetchSpy(ctx, saveResponse({ message: "Imported." }));
    ctx.evaluate(
      "const input = { files: [ new File(['{\\\"foo\\\":\\\"bar\\\"}'], 'cfg.json', { type: 'application/json' }) ], value: 'unset' };" +
      "window.harnessExports.importConfig(input);"
    );
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);
    assert.equal(calls[0]!.url, "/config/import");
    assert.equal(calls[0]!.method, "POST");
    assert.equal(calls[0]!.contentType, "application/json");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { foo: string };

    assert.deepEqual(body, { foo: "bar" }, "request body must mirror the parsed file content");
  });

  test("clears the file input value after the read so re-selecting the same file fires onchange again", async () => {

    /* Browsers do not re-fire change when the same file is reselected unless the input value is reset. The handler clears it post-read so the user can retry.
     */
    await using ctx = await openLandingPage();

    stubReloadAndPoll(ctx);
    installFetchSpy(ctx, saveResponse());
    ctx.evaluate(
      "window.harnessFileInput = { files: [ new File(['{\\\"x\\\":1}'], 'a.json', { type: 'application/json' }) ], value: 'unset' };" +
      "window.harnessExports.importConfig(window.harnessFileInput);"
    );
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    assert.equal(ctx.evaluate("window.harnessFileInput.value"), "", "post-import the file input value must be cleared to ''");
  });
});

describe("the channel imports' toasts", () => {

  test("a playlist-changing change's toast carries the reload hint, and an M3U import that adds or replaces no channel carries none", async () => {

    // A channel import replaces the user's channels and an M3U import that adds or replaces one changes the playlist, so each success toast closes on the hint to
    // reload it in Channels DVR, and an M3U import that only passed channels over leaves the playlist as it was.
    await using ctx = await openLandingPage();

    const m3u = (imported: number): Record<string, unknown> => ({ conflicts: [], errors: [], imported, replaced: 0, skipped: 1, success: true });
    const toasts = (): string[] => settled(ctx).toasts.map(({ text }) => text);

    routeFetch(ctx, { "/config/channels/import": { body: { message: "Channels imported.", success: true } }, "/config/channels/import-m3u": { body: m3u(2) } });
    ctx.evaluate("window.harnessExports.importChannels({ files: [ new File(['{}'], 'channels.json', { type: 'application/json' }) ], value: 'unset' });");
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");
    ctx.evaluate("window.harnessExports.importM3U({ files: [ new File(['#EXTM3U'], 'playlist.m3u') ], value: 'unset' });");
    await ctx.flushAsync();

    assert.deepEqual(toasts().map((text) => text.endsWith(PLAYLIST_HINT)), [ true, true ], "the channel import's toast and the M3U import's close on the hint");

    routeFetch(ctx, { "/config/channels/import-m3u": { body: m3u(0) } });
    ctx.evaluate("window.harnessExports.importM3U({ files: [ new File(['#EXTM3U'], 'playlist.m3u') ], value: 'unset' });");
    await ctx.flushAsync();

    assert.equal(toasts().at(-1)?.includes(PLAYLIST_HINT), false, "an M3U import that changed no channel carries no hint");
  });

  test("an M3U import's toast words each of its counts in number, one channel imported as \"1 channel imported\"", async () => {

    await using ctx = await openLandingPage();

    // Imports a playlist the server answers with the count given of each outcome, one error line apiece, and reads the toast it shows.
    const toastOf = async (count: number): Promise<string | undefined> => {

      routeFetch(ctx, { "/config/channels/import-m3u": { body: { conflicts: [], errors: Array.from({ length: count }, (_, index) => "Line " + String(index + 1) + "."),
        imported: count, replaced: count, skipped: count, success: true } } });
      ctx.evaluate("window.harnessExports.importM3U({ files: [ new File(['#EXTM3U'], 'playlist.m3u') ], value: 'unset' });");
      await ctx.flushAsync();

      return settled(ctx).toasts.at(-1)?.text;
    };

    assert.equal(await toastOf(1), "M3U Import Complete\n\n✓ 1 channel imported\n↻ 1 channel replaced\n○ 1 duplicate skipped\n\n! 1 error:\n  - Line 1.\n" +
      PLAYLIST_HINT, "one of each reads in the singular");
    assert.equal(await toastOf(2), "M3U Import Complete\n\n✓ 2 channels imported\n↻ 2 channels replaced\n○ 2 duplicates skipped\n\n! 2 errors:\n  - Line 1.\n" +
      "  - Line 2.\n" + PLAYLIST_HINT, "several of each read in the plural");
  });
});

describe("an import's picked file", () => {

  // The settings, channel and playlist imports, each with the words its failure sentence opens with and bytes its read would import.
  const IMPORTS = [
    { bytes: "{}", failure: "Failed to import settings", name: "importConfig" },
    { bytes: "{}", failure: "Failed to import channels", name: "importChannels" },
    { bytes: "#EXTM3U", failure: "Failed to import M3U", name: "importM3U" }
  ] as const;

  // Hands an import, by its export's name, a picker holding the file a script expression makes, the picker kept in window.harnessPickers in the order handed.
  const pick = (ctx: DisposableDomTestContext, name: string, file: string): void => {

    ctx.evaluate("(() => { const picker = { files: [" + file + "], value: 'unset' }; window.harnessPickers = [ ...(window.harnessPickers ?? []), picker ]; " +
      "window.harnessExports." + name + "(picker); })();");
  };

  test("a file that cannot be read says so with each import's words and the reason, asks and sends nothing, and clears its picker", async () => {

    // Each file's bytes are an import a read would go on with, so only a read that failed leaves the import unasked and unsent.
    await using ctx = await openLandingPage();

    installFetchSpy(ctx);
    ctx.evaluate("window.harnessConsole = []; console.error = (...args) => { window.harnessConsole.push(String(args[0])); };");

    for(const { bytes, name } of IMPORTS) {

      pick(ctx, name, "(() => { const file = new File([" + JSON.stringify(bytes) + "], 'picked'); file.text = () => " +
        "Promise.reject(new Error('The file could not be read.')); return file; })()");
    }

    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, IMPORTS.map(({ failure }) => ({ text: failure + ": The file could not be read.", type: "error" })),
      "each import says why it read nothing");
    assert.deepEqual(ctx.evaluateJson("window.harnessConsole"), IMPORTS.map(({ failure }) => failure + "."), "and writes its failure to the console");
    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "no import sends a request");
    assert.equal(readQuestion(ctx).open, false, "or asks its question");
    assert.deepEqual(ctx.evaluateJson("window.harnessPickers.map((picker) => picker.value)"), IMPORTS.map(() => ""), "and each picker clears");
  });

  test("a picker that chose no file starts nothing", async () => {

    await using ctx = await openLandingPage();

    installFetchSpy(ctx);

    for(const { name } of IMPORTS) {

      ctx.evaluate("window.harnessExports." + name + "({ files: [], value: 'unset' });");
    }

    await ctx.flushAsync();

    assert.deepEqual(settled(ctx).toasts, [], "no toast shows");
    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "no request is sent");
    assert.equal(readQuestion(ctx).open, false, "and no question is asked");
  });

  test("a settings or channel file that is no JSON says so with its import's words and the parse's reason, asks and sends nothing, and clears its picker",
    async () => {

      await using ctx = await openLandingPage();

      const reason = ctx.evaluate("(() => { try { JSON.parse('not json'); } catch(error) { return error.message; } })()") as string;
      const imports = IMPORTS.filter(({ name }) => name !== "importM3U");

      installFetchSpy(ctx);

      for(const { name } of imports) {

        pick(ctx, name, "new File(['not json'], 'picked.json', { type: 'application/json' })");
      }

      await ctx.flushAsync();

      assert.deepEqual(settled(ctx).toasts, imports.map(({ failure }) => ({ text: failure + ": " + reason, type: "error" })), "each import says the file is no JSON");
      assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "no import sends a request");
      assert.equal(readQuestion(ctx).open, false, "or asks its question");
      assert.deepEqual(ctx.evaluateJson("window.harnessPickers.map((picker) => picker.value)"), imports.map(() => ""), "and each picker clears");
    });

  test("a picker clears after an import that threw, the throw reaching the import's caller as itself and no failure sentence showing", async () => {

    // The channel import's read and its request each go through, and the channel table's patch throws as the landed answer places it.
    await using ctx = await openLandingPage();

    routeFetch(ctx, { "/config/channels/import": { body: { message: "Channels imported.", patch: { counts: {} }, success: true } } });
    ctx.evaluate("window.harnessExports.channelTable.applyPatch = () => { throw new Error('The patch failed to apply.'); }; window.harnessOutcome = 'pending'; " +
      "window.harnessPicker = { files: [ new File(['{}'], 'channels.json', { type: 'application/json' }) ], value: 'unset' }; " +
      "window.harnessExports.importChannels(window.harnessPicker).then(() => { window.harnessOutcome = 'settled'; }, (error) => { " +
      "window.harnessOutcome = error.message; });");
    await ctx.flushAsync();
    await answerQuestion(ctx, "act");

    assert.equal(ctx.evaluate("window.harnessOutcome"), "The patch failed to apply.", "the import's throw reaches its caller as itself");
    assert.deepEqual(settled(ctx).toasts, [{ text: "Channels imported." + PLAYLIST_HINT, type: "success" }], "and no failure sentence shows");
    assert.equal(ctx.evaluate("window.harnessPicker.value"), "", "and the picker clears");
  });
});

describe("settings/fields: updateCheckboxList", () => {

  test("collects the checked .checkbox-list-grid checkboxes into the hidden input as a JSON array string", async () => {

    /* The handler walks every checkbox in the form-group's grid and writes a JSON-serialized array of checked values into the hidden input. The settings page
     * already renders its own data-checkbox-list inputs for its checkboxList settings (streaming.captureCodecs among them), which
     * would shadow our fixture under document.querySelector; we strip every existing data-checkbox-list element first, then insert a clean isolated form-group.
     * We also explicitly set .checked = true after parsing because happy-dom does not always reflect the `checked` attribute into the property for checkboxes
     * inserted via insertAdjacentHTML.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate("document.querySelectorAll('[data-checkbox-list]').forEach((el) => el.closest('.form-group')?.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"form-group\" id=\"ucl-group\">' + " +
      "'<input type=\"hidden\" data-checkbox-list value=\"\" data-default=\"[]\">' + " +
      "'<div class=\"checkbox-list-grid\">' + " +
      "'<input type=\"checkbox\" id=\"ucl-a\" value=\"alpha\">' + " +
      "'<input type=\"checkbox\" id=\"ucl-b\" value=\"beta\">' + " +
      "'<input type=\"checkbox\" id=\"ucl-c\" value=\"gamma\">' + " +
      "'</div>' + " +
      "'</div>');" +
      "document.getElementById('ucl-a').checked = true;" +
      "document.getElementById('ucl-c').checked = true;"
    );

    ctx.evaluate("window.harnessExports.updateCheckboxList(document.getElementById('ucl-a'))");

    const hiddenValue = ctx.evaluate(
      "document.getElementById('ucl-group').querySelector('input[type=\"hidden\"][data-checkbox-list]').value"
    ) as string;

    assert.deepEqual(JSON.parse(hiddenValue) as string[], [ "alpha", "gamma" ],
      "hidden value must serialize the checked checkbox values as a JSON array");
  });

  test("reads a list unmodified when its members match its default in another order, and modified when its members differ", async () => {

    /* The handler writes the checked members in grid order, while the server renders a list's default in its stored order, so a list whose members match its
     * default in another order must read unmodified. The grid lays its checkboxes out of alphabetical order and every one is checked, so the hidden input's
     * members arrive unsorted, and the default lists the same members in an order that is neither sorted nor the grid's, so only a comparison that sorts the
     * checked members and the default's reads them equal. The fixture's label starts with the changed dot, as the server renders a modified field's, so the
     * unmodified reading has to clear the dot. Each default whose members differ must read modified: one of the same length with one member swapped for
     * another, one holding every member and one more, and one missing a member, so neither a length comparison nor a one-way containment passes.
     */
    await using ctx = await openLandingPage();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"form-group\" id=\"lme-group\">' + " +
      "'<label class=\"form-label\"><span class=\"modified-dot\"></span></label>' + " +
      "'<input type=\"hidden\" id=\"lme-hidden\" data-checkbox-list value=\"\">' + " +
      "'<div class=\"checkbox-list-grid\">' + " +
      "'<input type=\"checkbox\" id=\"lme-c\" value=\"gamma\">' + " +
      "'<input type=\"checkbox\" id=\"lme-b\" value=\"beta\">' + " +
      "'<input type=\"checkbox\" id=\"lme-a\" value=\"alpha\">' + " +
      "'</div>' + " +
      "'</div>');" +
      "document.getElementById('lme-a').checked = true;" +
      "document.getElementById('lme-b').checked = true;" +
      "document.getElementById('lme-c').checked = true;"
    );

    // Sets the list's default, fires updateCheckboxList on a checkbox whose state does not change, and reads whether the field shows its changed dot.
    const modifiedAgainst = (defaultMembers: readonly string[]): boolean => {

      ctx.evaluate("document.getElementById('lme-hidden').setAttribute('data-default', " + JSON.stringify(JSON.stringify(defaultMembers)) + ");");
      ctx.evaluate("window.harnessExports.updateCheckboxList(document.getElementById('lme-a'))");

      return ctx.evaluate("document.getElementById('lme-group').querySelector('.modified-dot') !== null") as boolean;
    };

    assert.equal(modifiedAgainst([ "beta", "gamma", "alpha" ]), false, "the same members in another order read unmodified");
    assert.equal(ctx.evaluate("document.getElementById('lme-hidden').value"), "[\"gamma\",\"beta\",\"alpha\"]",
      "precondition: the hidden input lists the checked members in grid order, unsorted");
    assert.equal(modifiedAgainst([ "alpha", "beta", "delta" ]), true, "a default of the same length with one member swapped reads modified");
    assert.equal(modifiedAgainst([ "alpha", "beta", "delta", "gamma" ]), true, "a default holding every member and one more reads modified");
    assert.equal(modifiedAgainst([ "alpha", "beta" ]), true, "a default missing one member reads modified");
  });
});

describe("settings/fields: form input listeners (validation + modified indicator wiring)", () => {

  test("typing into a number input that exceeds its max adds the .error class via validateInput", async () => {

    /* The settings fields' start-up wires every form input/select to fire validateInput + updateModifiedIndicator on input/change. validateInput adds .error
     * when value is out of range. We find a server-rendered bounded number input, set it past its max, dispatch input, and assert the class.
     */
    await using ctx = await openLandingPage();

    /* The settings fields' start-up attached the validation listener to every server-rendered input when the page started, so we look up a bounded number input in
     * #settings-form rather than injecting one, which would carry no listener. Production renders several in the streaming and HDHR sections.
     */
    const probe = ctx.evaluate(
      "(() => {" +
      "  const inputs = document.querySelectorAll('#settings-form input[type=\"number\"]');" +
      "  for(const i of inputs) {" +
      "    if((i.min !== '') && (i.max !== '')) return { id: i.id, max: i.max };" +
      "  }" +
      "  return null;" +
      "})()"
    ) as { id: string; max: string } | null;

    if(!probe) {

      /* A missing bounded number input is a precondition failure. validateInput is closure-scoped, so the input event is its only public surface, and without a
       * bounded number input the test cannot reach validateInput's error branch...so it fails loudly rather than passing without exercising it.
       */
      assert.fail("settings page must render at least one bounded number input for this validation test (test infrastructure precondition)");
    }

    ctx.evaluate(
      "const inp = document.getElementById('" + probe.id + "');" +
      "inp.value = String(Number(inp.max) + 1000);" +
      "inp.dispatchEvent(new Event('input', { bubbles: true }));"
    );

    assert.equal(ctx.evaluate("document.getElementById('" + probe.id + "').classList.contains('error')"), true,
      "validateInput must add .error for an out-of-range number input");
  });

  test("editing a field away from its data-default adds a .modified-dot to the form-group", async () => {

    /* updateModifiedIndicator runs alongside validateInput. We pick a production-rendered text/number input that has data-default (every settings input does),
     * change its value to something not equal to the default, and confirm the form-group gains a .modified-dot.
     */
    await using ctx = await openLandingPage();

    const probe = ctx.evaluate(
      "(() => {" +
      "  const inputs = document.querySelectorAll('#settings-form input[data-default]');" +
      "  for(const i of inputs) { if((i.type === 'text') || (i.type === 'number')) return { id: i.id, def: i.getAttribute('data-default') }; }" +
      "  return null;" +
      "})()"
    ) as { def: string; id: string } | null;

    if(!probe) {

      assert.fail("settings page must render at least one input[data-default]");
    }

    ctx.evaluate(
      "const inp = document.getElementById('" + probe.id + "');" +
      "inp.value = (inp.value === '__zzz__') ? '__yyy__' : '__zzz__';" +
      "inp.dispatchEvent(new Event('input', { bubbles: true }));"
    );

    const dot = ctx.evaluate(
      "document.getElementById('" + probe.id + "').closest('.form-group').querySelector('.modified-dot') !== null"
    ) as boolean;

    assert.equal(dot, true, ".modified-dot must be inserted into the form-group's label");
  });

  test("a setting edited from its default carries the dot and the reset the served form renders for that setting saved off its default, attribute for attribute",
    async () => {

      /* The page is served with Stop Idle Stream After at its default, and a save through the app then holds it changed, so the landing page served again draws the
       * changed field's dot and reset. Each mark is read from that served page and from the page's own field once a person's edit has marked it, each through
       * the one parser, so the served marks and the page's compare as the browser holds them. The save is put back, because the process keeps the saved settings
       * for the file's later rows.
       */
      await using ctx = await openLandingPage();

      const marks = "(group) => [ group.querySelector('.modified-dot')?.outerHTML ?? null, group.querySelector('.btn-reset')?.outerHTML ?? null ]";
      const fallback = ctx.evaluate("document.getElementById('hls-idleTimeout').getAttribute('data-default')") as string;

      assert.deepEqual(ctx.evaluateJson("(" + marks + ")(document.getElementById('hls-idleTimeout').closest('.form-group'))"), [ null, null ],
        "precondition: the page serves the field at its default, unmarked");

      try {

        assert.equal((await postJson(ctx, "/config", { hls: { idleTimeout: 45 } })).status, 200, "precondition: the save holds the field changed");

        const served = await (await fetch(ctx.urlFor("/"))).text();
        const servedMarks = ctx.evaluateJson("(() => { const page = new DOMParser().parseFromString(" + JSON.stringify(served) + ", 'text/html'); return (" + marks +
          ")(page.getElementById('hls-idleTimeout').closest('.form-group')); })()") as [ Nullable<string>, Nullable<string> ];

        assert.ok(servedMarks.every((mark) => mark !== null), "precondition: the served form draws the changed field's dot and reset");

        ctx.evaluate("(() => { const field = document.getElementById('hls-idleTimeout'); field.value = '45'; " +
          "field.dispatchEvent(new Event('input', { bubbles: true })); })();");

        assert.deepEqual(ctx.evaluateJson("(" + marks + ")(document.getElementById('hls-idleTimeout').closest('.form-group'))"), servedMarks,
          "the page's edit draws the served dot and reset");
      } finally {

        await postJson(ctx, "/config", { hls: { idleTimeout: Number(fallback) } });
      }
    });

  test("a setting edited from its default gains its changed dot inside its label and its reset ahead of its control, in the places the server renders a changed " +
    "field's", async () => {

    /* Stop Idle Stream After holds its unit inside its field, so its control stands in a wrapper the reset must stand ahead of rather than inside. The page is
     * served with the field at its default; a save through the app then holds it changed, and the server's render of its section draws the changed field, read in
     * the page beside the page's own field once a person's edit has marked it. Each is read as its label's elements and its control column's, in order.
     */
    await using ctx = await openLandingPage();

    const section = getSettingsSections(ADVANCED_TAB.id).find((candidate) => candidate.settings.some((setting) => setting.path === "hls.idleTimeout"));

    assert.ok(section, "precondition: an Advanced section holds Stop Idle Stream After");

    const places = "(group) => ({ control: Array.from(group.querySelector('.form-control').children, (child) => child.className), " +
      "label: Array.from(group.querySelector('.form-label').children, (child) => child.className) })";
    const page = (): unknown => ctx.evaluateJson("(" + places + ")(document.getElementById('hls-idleTimeout').closest('.form-group'))");

    assert.deepEqual(page(), { control: ["form-affix"], label: [] }, "precondition: the page serves the field at its default, unmarked");
    assert.equal((await postJson(ctx, "/config", { hls: { idleTimeout: 45 } })).status, 200, "precondition: the save holds the field changed");

    const served = ctx.evaluateJson("(() => { const template = document.createElement('template'); template.innerHTML = " +
      JSON.stringify(generateCollapsibleSection(section, { envOverrides: new Map(), pending: new Map() })) + "; return (" + places +
      ")(template.content.getElementById('hls-idleTimeout').closest('.form-group')); })()");

    assert.deepEqual(served, { control: [ "btn-reset", "form-affix" ], label: ["modified-dot"] }, "precondition: the server renders the changed field's marks");

    ctx.evaluate("(() => { const field = document.getElementById('hls-idleTimeout'); field.value = '45'; field.dispatchEvent(new Event('input', { bubbles: true })); " +
      "})();");

    assert.deepEqual(page(), served, "the page's edit places the dot and the reset where the server renders them");
  });

  test("a change of a box in a checkbox list at its default reports no error and leaves one reset button, which names the list's setting", async () => {

    /* A checkbox list's grid boxes carry neither a name nor a default, so the list's hidden input, which carries the list's name and its default, takes the mark
     * through the boxes' own action. The server renders Capture Codecs at its default on a fresh data directory, its baseline's box fixed and the HEVC box
     * disabled while the GPU cannot capture HEVC, so the row enables that box as the server renders it on a GPU that can. The start-up met every box as the page
     * started, and the recorder hears every error the page reports from the change on.
     */
    await using ctx = await openLandingPage();

    const list = "document.getElementById('streaming-captureCodecs')";
    const group = list + ".closest('.form-group')";
    const standing = ctx.evaluateJson("[ " + list + ".value === " + list + ".getAttribute('data-default'), Boolean(" + group + ".querySelector('.modified-dot')), " +
      group + ".querySelectorAll('.btn-reset').length, Boolean(" + group + ".querySelector('.checkbox-list-grid input[value=\"hevc\"]')) ]");

    assert.deepEqual(standing, [ true, false, 0, true ], "precondition: the list stands at its default, unmarked, with a box for HEVC");

    recordPageFailures(ctx);
    ctx.evaluate("(() => { const box = " + group + ".querySelector('.checkbox-list-grid input[value=\"hevc\"]'); box.disabled = false; box.checked = !box.checked; " +
      "box.dispatchEvent(new Event('change', { bubbles: true })); })();");
    await ctx.flushAsync();

    assert.deepEqual(readPageFailures(ctx), [], "the page reports no error");
    assert.deepEqual(ctx.evaluateJson("Array.from(" + group + ".querySelectorAll('.btn-reset'), (button) => button.getAttribute('data-setting-path'))"),
      ["streaming.captureCodecs"], "the list's one reset button names its setting");
  });
});

describe("settings/fields: dependent fields wiring (data-depends-on)", () => {

  test("unchecking a parent checkbox adds .depends-disabled to elements with data-depends-on=<parent>", async () => {

    /* updateDependentFields runs on parent checkbox change, through the listener the settings fields' start-up attaches to each server-rendered checkbox.
     * The settings page renders a parent with its dependents, so the row drives the production pair: the dependent starts enabled, gains .depends-disabled
     * when the parent unchecks, and loses it again when the parent re-checks. A page that renders no pair fails the row as a broken precondition.
     */
    await using ctx = await openLandingPage();

    const productionParent = ctx.evaluate(
      "(() => {" +
      "  const cbs = document.querySelectorAll('#settings-form input[type=\"checkbox\"]');" +
      "  for(const cb of cbs) {" +
      "    if(cb.id && cb.checked && document.querySelector('[data-depends-on=\"' + cb.id + '\"]')) return cb.id;" +
      "  }" +
      "  return null;" +
      "})()"
    ) as string | null;

    if(!productionParent) {

      assert.fail("settings page must render a checked parent checkbox with a data-depends-on dependent for this wiring test (test infrastructure precondition)");
    }

    const dependentSelector = "[data-depends-on=\"" + productionParent + "\"]";
    const dependentDisabled = (): boolean => ctx.evaluate("document.querySelector('" + dependentSelector + "').classList.contains('depends-disabled')") as boolean;
    const toggle = (checked: boolean): void => {

      ctx.evaluate(
        "const cb = document.getElementById('" + productionParent + "');" +
        "cb.checked = " + String(checked) + ";" +
        "cb.dispatchEvent(new Event('change', { bubbles: true }));"
      );
    };

    assert.equal(dependentDisabled(), false, "precondition: the dependent of a checked parent starts enabled");

    toggle(false);

    assert.equal(dependentDisabled(), true, "production-rendered dependent must gain .depends-disabled when parent unchecks");

    toggle(true);

    assert.equal(dependentDisabled(), false, "the dependent loses .depends-disabled when the parent re-checks");
  });
});
