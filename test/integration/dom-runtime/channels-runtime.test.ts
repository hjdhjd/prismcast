/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channels-runtime.test.ts: DOM-runtime coverage for the Channels tab's page modules (src/webui/channels/ and src/webui/profiles/): the profile wizard and its
 * test, the service packs, Browse Channels, the Setup Wizard and the tags. It asserts their runtime behavior in a synthetic browser ("when createTag runs against a
 * real DOM, it POSTs the right body and updates the modal").
 *
 * The bug class this tier catches is the one most likely to bite the operator-facing UI: a typo in a fetch URL, a stale closure capturing the wrong service slug,
 * a wrong action label in a browse entry, a missed branch when toggling a select-all checkbox. These regressions ship past the unit suite (the string shape is
 * still right) and past the rendering suite (the static HTML is still right) but blow up the moment a user clicks the affected control. These modules are the
 * highest-leverage code in the page - they own the profile wizard, the Browse Channels modal, the Tag Manager, and the Setup Wizard - so this suite is where the
 * Fox/FoxOne-class bugs (variant resolution, service-order interaction, identity-vs-binding edits) would surface first.
 *
 * Each row opens the full landing page through the landing loader (test/helpers/dom.helpers.ts § openLandingPage), which runs the page's real entry and every
 * start-up it holds, as a browser loads it, so these modules run beside the kit and the Services tab they call.
 *
 * Pattern guidance for adding tests:
 *
 *   - Assert the guarantee, not historical incidents. "saveProfile sends the canonical body shape" is the contract; "the d2ee7be variant-dropdown bug doesn't recur" is
 *     a symptom to derive coverage from but not the test name.
 *   - Use evaluate(...) for one-shot expressions and DOM seeding; for complex setup, set ctx.document.body.innerHTML or insertAdjacentHTML in a single block.
 *   - For fetch-shape verification (POST bodies, URL paths, methods), override window.fetch with a spy before triggering the operation. Asserting on persisted
 *     state via the bootApp listener is also acceptable but couples the test to the server response shape - the spy is preferred when only the call shape matters.
 *   - When a test reveals a real bug, assert current (buggy) behavior with a FIX-PENDING comment showing exactly which assertion to flip post-fix.
 *     Fix the production module in its own change, never in this suite.
 *
 * Auto-open guard: the Setup Wizard's start-up opens the wizard when the setup-modal carries data-setup-completed='false', which is the default for a fresh
 * data directory. The landing loader flips the attribute to 'true' BEFORE the page starts so the wizard does not show during normal tests. The dedicated
 * "auto-opens setup wizard" test keeps the attribute at its default to assert the auto-open path explicitly.
 */

import type { DisposableDomTestContext, DisposableLandingPage } from "../../helpers/dom.helpers.ts";
import { describe, test } from "node:test";
import type { BrowseLoginCardUpdate } from "../../../src/routes/root/loginAlert.shared.ts";
import type { HeardAnnouncement } from "./config-runtime/config-runtime.helpers.ts";
import assert from "node:assert/strict";
import { usePageTestCatalog } from "../../helpers/catalog.helpers.ts";

// The page-test catalog is swapped in before any PrismCast module loads, so every PrismCast value import below is dynamic (test/helpers/catalog.helpers.ts).
usePageTestCatalog();

const { ACTIONS } = await import("../../../src/routes/kit/clientActions.shared.ts");
const { PLAYLIST_HINT } = await import("../../../src/routes/config/channels/http/playlistHint.shared.ts");
const { PROFILE_EXPORT_BUTTON_ID } = await import("../../../src/routes/config/profiles.shared.ts");
const { UNKNOWN_SERVICE_MESSAGE } = await import("../../../src/routes/config/channels/endpoints/service.ts");
const { checkThrowingSetupClosesPage, openLandingPage } = await import("../../helpers/dom.helpers.ts");
const { answerQuestion, dialogOpen, hiddenOf, holdActionDismissal, readAnnouncements, readQuestion, routeFetch, settled, showChannelsTab } =
  await import("./config-runtime/config-runtime.helpers.ts");
const { UNSAVED_CHANGE_WARNING } = await import("../../../src/routes/config/http/envelope.ts");
const { TOAST_EXIT_CLASS, generateBadge } = await import("../../../src/routes/kit/components.shared.ts");
const { escapeHtml } = await import("../../../src/utils/rules/markup.shared.ts");
const { renderLoginCheck } = await import("../../../src/routes/root/loginAlert.ts");

/**
 * Shared bootstrap for the suite: the landing page opened through the landing loader, which marks the Setup Wizard as seen, so it does not open during normal
 * tests, and runs the page's real entry. Tests that need the auto-open behavior pass leaveSetupIncomplete: true, which leaves the wizard unseen.
 * @param options - The page's options: beforeScripts, which is given the page just before its entry runs, so a row can plant what the page meets as it starts,
 *   leaveSetupIncomplete, which leaves the wizard unseen so the Setup Wizard's auto-open path runs, and setupServices, which replaces the entries of the Setup
 *   Wizard's embedded service data before the page starts, so a test controls the services it offers.
 * @returns The page with its entry run.
 */
async function setupChannelsRuntime(options?: {
  readonly beforeScripts?: (ctx: DisposableDomTestContext) => void;
  readonly leaveSetupIncomplete?: boolean;
  readonly setupServices?: readonly Readonly<Record<string, unknown>>[];
}): Promise<DisposableLandingPage> {

  return openLandingPage({

    beforeScripts: (ctx) => {

      // The Setup Wizard reads the service data block once, as it starts, so the replacement lands before the page starts.
      if(options?.setupServices) {

        ctx.evaluate("document.getElementById('setup-services-data').textContent = " + JSON.stringify(JSON.stringify(options.setupServices)) + ";");
      }

      options?.beforeScripts?.(ctx);
    },
    unseenWizard: options?.leaveSetupIncomplete
  });
}

/**
 * Installs a fetch spy on the Window. Captured calls are JSON-introspectable via ctx.evaluateJson("window.harnessFetchCalls"). The default response is the
 * supplied responseBody serialized as JSON. Use the spy whenever a test cares only about the call shape (URL, method, body) and not about the server response.
 */
function installFetchSpy(ctx: DisposableDomTestContext, responseBody: Record<string, unknown> = { success: true }): void {

  ctx.evaluate(
    "window.harnessFetchCalls = []; " +
    "window.fetch = (url, opts) => { " +
    "  window.harnessFetchCalls.push({ url, method: (opts && opts.method) || 'GET', body: opts && opts.body, " +
    "    contentType: opts && opts.headers && opts.headers['Content-Type'] }); " +
    "  return Promise.resolve({ ok: true, json: () => Promise.resolve(" + JSON.stringify(responseBody) + ") }); " +
    "};"
  );
}

/**
 * Captured fetch call shape used by tests reading window.harnessFetchCalls back through evaluateJson.
 */
interface CapturedFetchCall {

  body?: string;
  contentType?: string;
  method: string;
  url: string;
}

/**
 * Shows the Channels tab's panel, which a fresh visit leaves hidden behind the Overview, so a modal inside it reads as rendered. The row sets the root attribute a
 * main tab switch sets and nothing else, so no address is written and no tab is announced.
 * @param ctx - The DOM test context.
 */
function showChannelsPanel(ctx: DisposableDomTestContext): void {

  ctx.evaluate("document.documentElement.setAttribute('data-active-tab', 'channels');");
}

/**
 * Dispatches a keydown from the focused element, or the body with none focused, as a key press reaches the document.
 * @param ctx - The DOM test context.
 * @param key - The key.
 */
function pressKey(ctx: DisposableDomTestContext, key: string): void {

  ctx.evaluate("(document.activeElement || document.body).dispatchEvent(new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: '" + key + "' }));");
}

/**
 * Plants a button in the page's body carrying a click action, the control a row opens a modal from.
 * @param ctx - The DOM test context.
 * @param action - The action the button dispatches.
 */
function plantOpener(ctx: DisposableDomTestContext, action: string): void {

  ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button id=\"harness-opener\" data-click-action=\"" + action + "\">Open</button>');");
}

/**
 * Seeds the profile wizard via editUserProfile with a synthetic /config/profiles response. The wizard's controller (profileWizard) is private to the profile
 * wizard's module and cannot be referenced from outside; this helper is the supported way to plant a known state shape so subsequent saveProfile /
 * startProfileTest tests have something to operate on. The wizard ends up at step 1 in edit mode with the supplied profile loaded.
 *
 * @param ctx - The DOM test context.
 * @param spec - Profile shape to inject. Mirrors the GET /config/profiles entry shape: { key, profile, domains }.
 */
async function seedProfileWizardEdit(ctx: DisposableDomTestContext, spec: {
  domains?: { config?: Record<string, unknown>; domain: string; service?: string; serviceTag?: string }[];
  extraDomains?: Record<string, unknown>;
  key: string;
  profile: Record<string, unknown>;
}): Promise<void> {

  /* Mirror the real GET /config/profiles projection: each per-profile domain row carries the full raw DomainConfig under `config`, with iconUrl, service and
   * serviceTag also surfaced flat. Callers may pass `config` directly (to seed unrendered domain-level fields for a round-trip test) or the flat
   * service/serviceTag (a convenience that builds the config). extraDomains seeds the top-level domains record - which the wizard must NOT consult - so a
   * cross-profile scoping test can prove the save never pulls another profile's domains in.
   */
  const projectedDomains = (spec.domains ?? []).map((d) => {

    const config: Record<string, unknown> = d.config ?? { profile: spec.key };

    if(d.config === undefined) {

      if(d.service !== undefined) {

        config["service"] = d.service;
      }

      if(d.serviceTag !== undefined) {

        config["serviceTag"] = d.serviceTag;
      }
    }

    return { config, domain: d.domain, iconUrl: config["iconUrl"] ?? "", service: config["service"] ?? "", serviceTag: config["serviceTag"] ?? "" };
  });

  const payload = JSON.stringify({

    domains: spec.extraDomains ?? {},
    profiles: [{

      domains: projectedDomains,
      key: spec.key,
      profile: spec.profile
    }],
    success: true
  });

  ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(" + payload + ") });");
  ctx.evaluate("window.harnessExports.editUserProfile('" + spec.key + "')");
  await ctx.flushAsync();
}

/**
 * Clicks the controller-bound role=next button inside the supplied modal id. createWizardController binds the button's onclick to ctrl.next() at construction
 * time, so this is the public surface for advancing a wizard step from a test (the controller itself is closure-scoped).
 */
function clickWizardNext(ctx: DisposableDomTestContext, modalId: string): void {

  ctx.evaluate("document.querySelector('#" + modalId + " [data-wizard-role=\"next\"]').click();");
}

/**
 * Opens the Browse Channels wizard and ensures browseWizard.state.slug is set, so subsequent submitBrowseChannels calls have the service context they need.
 * Replaces window.fetch with a stub that answers /services/* discovery with the channels the caller supplies, an empty list by default (so the step-2 spinner
 * resolves cleanly without a real upstream), then opens the modal. The first available service is selected: either by openBrowseModal's single-service
 * short-circuit, or by clicking the first .wizard-provider-card in the rendered step-1 grid (which invokes the closure-scoped selectBrowseService).
 *
 * Side effect: assigns window.__harnessClickedSlug to the slug that was clicked (or empty string if openBrowseModal short-circuited). Tests that need to
 * predict the entry's serviceSlug field can read this value via ctx.evaluate("window.__harnessClickedSlug"). Every discovery URL the stub answers is recorded
 * in window.harnessBrowseUrls, in order, and every answer carries the response headers the caller supplies, read by name as a real response's are.
 * @param ctx - The DOM context.
 * @param discovered - The channels the discovery stub answers with.
 * @param headers - The response headers every answer carries, none by default.
 */
async function openBrowseAndSelectFirstService(ctx: DisposableDomTestContext, discovered: readonly Readonly<Record<string, unknown>>[] = [],
  headers: Readonly<Record<string, string>> = {}): Promise<void> {

  const named = Object.fromEntries(Object.entries(headers).map(([ name, value ]) => [ name.toLowerCase(), value ]));

  ctx.evaluate(
    "window.harnessBrowseUrls = []; " +
    "window.fetch = (url) => { " +
    "  if(url.indexOf('/services/') === 0) { window.harnessBrowseUrls.push(url); } " +
    "  const named = " + JSON.stringify(named) + "; " +
    "  return Promise.resolve({ headers: { get: (name) => named[name.toLowerCase()] ?? null }, json: () => Promise.resolve(" +
    "    url.indexOf('/services/') === 0 ? " + JSON.stringify(discovered) + " : { success: true }), ok: true }); " +
    "};"
  );

  ctx.evaluate("window.harnessExports.openBrowseModal()");

  /* Capture the slug we are about to click in the same evaluate call so the read happens before the click replaces the DOM. If openBrowseModal short-circuited
   * to step 2, no .wizard-provider-card exists and the captured slug stays empty - tests that require a slug must check window.__harnessClickedSlug.
   */
  ctx.evaluate(
    "window.__harnessClickedSlug = '';" +
    "const card = document.querySelector('.wizard-provider-card');" +
    "if(card) { window.__harnessClickedSlug = card.getAttribute('data-slug') || ''; card.click(); }"
  );
  await ctx.flushAsync();
}

/**
 * Keeps the first two of the services Browse offers, before the scripts read them, so a row reads a service picker of more than one card.
 * @param page - The page, before its scripts run.
 */
function keepTwoBrowseServices(page: DisposableDomTestContext): void {

  page.evaluate("(() => { const data = document.getElementById('browse-services-data'); " +
    "data.textContent = JSON.stringify(JSON.parse(data.textContent).slice(0, 2)); })();");
}

// The services the Setup Wizard's login step rows offer, in the shape the server embeds, more than one so a row can watch the step advance to the next service and past
// the last one to the summary.
const LOGIN_STEP_SERVICES = [
  { displayName: "Fios TV", domain: "tv.verizon.com", tag: "fios" },
  { displayName: "Hulu", domain: "hulu.com", tag: "hulu" }
];

/**
 * Presses Up or Down on a grip of the Setup Wizard's list.
 * @param ctx - The DOM context, with the wizard open.
 * @param tag - The row's service tag.
 * @param key - The key.
 */
function pressSetupGrip(ctx: DisposableDomTestContext, tag: string, key: "ArrowDown" | "ArrowUp"): void {

  ctx.evaluate("document.querySelector('#setup-service-list .service-row[data-tag=\"" + tag + "\"] [data-service-control=\"grip\"]').dispatchEvent(" +
    "new KeyboardEvent('keydown', { bubbles: true, cancelable: true, key: '" + key + "' }));");
}

/**
 * Checks services on the Setup Wizard's list, through their boxes as an operator's click reaches them, each going to the bottom of the list.
 * @param ctx - The DOM context, with the wizard open.
 * @param tags - The services to check.
 */
function checkSetupServices(ctx: DisposableDomTestContext, tags: readonly string[] = LOGIN_STEP_SERVICES.map(({ tag }) => tag)): void {

  for(const tag of tags) {

    ctx.evaluate("document.querySelector('#setup-service-list .service-row[data-tag=\"" + tag + "\"] [data-service-control=\"box\"]').click();");
  }
}

/**
 * Reads whether the Setup Wizard shows its service step, whose list stands beside the step's content, and no login step.
 * @param ctx - The DOM context.
 * @returns Whether the list shows and no login step is rendered.
 */
function onServiceStep(ctx: DisposableDomTestContext): boolean {

  return (ctx.evaluate("document.getElementById('setup-service-list').hidden") === false) &&
    (ctx.document.querySelector("#setup-content .wizard-step-provider-name") === null);
}

/**
 * Opens the Setup Wizard and advances to the login step through the Next button, the service list save the service step makes answering a success,
 * then installs the fetch spy afresh, so a test reads only the requests the login step makes and every one of them answers responseBody.
 * @param ctx - The DOM context, booted with the services the test offers.
 * @param responseBody - The body every request the login step makes answers with.
 */
async function openSetupLoginStep(ctx: DisposableDomTestContext, responseBody: Record<string, unknown> = { success: true }): Promise<void> {

  ctx.evaluate("window.harnessExports.openSetupWizard()");
  checkSetupServices(ctx);
  installFetchSpy(ctx);
  clickWizardNext(ctx, "setup-modal");
  await ctx.flushAsync();
  installFetchSpy(ctx, responseBody);
}

/**
 * Clicks the Setup Wizard control carrying the given click action, through the document-level dispatcher exactly as an operator's click reaches it.
 * @param ctx - The DOM context.
 * @param action - The control's data-click-action name.
 */
function clickSetupAction(ctx: DisposableDomTestContext, action: string): void {

  ctx.evaluate("document.querySelector('#setup-content [data-click-action=\"" + action + "\"]').click();");
}

/**
 * Renders the tag filter menu content a tag response carries, in the markup the server's generateTagFilterContent renders for a vocabulary: every tag checked,
 * each checkbox carrying the filter's change action, and the Show None toggle after them.
 * @param tags - The tags the menu offers.
 * @returns The menu content.
 */
function tagFilterContent(tags: readonly string[]): string {

  return tags.map((tag) => "<label class=\"provider-option\"><input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"" + tag + "\" checked " +
    "data-change-action=\"" + ACTIONS.applyTagColumnFilter + "\"> " + tag + "</label>").join("") + "<div class=\"dropdown-divider\"></div>" +
    "<button type=\"button\" class=\"dropdown-item\" id=\"tag-filter-toggle\" data-click-action=\"" + ACTIONS.toggleTagColumnFilter + "\">Show None</button>";
}

/**
 * Renders the Tag Manager's body a tag response carries, in the markup the server's generateTagManagerBody renders for a vocabulary: the new tag's input, its
 * Add button and its error line, then each tag's rename pill, drawn through the builder the server draws it with, and its Delete.
 * @param tags - The tags the body lists, in its order.
 * @returns The body.
 */
function tagManagerBody(tags: readonly string[]): string {

  return "<div class=\"tag-manager\"><div class=\"tag-manager-add\"><input type=\"text\" id=\"tag-manager-input\" data-keydown-action=\"" + ACTIONS.createTagOnEnter +
    "\"><button type=\"button\" class=\"btn btn-primary btn-sm\" data-click-action=\"" + ACTIONS.createTag + "\">Add</button></div>" +
    "<div id=\"tag-manager-error\" class=\"wizard-error\" hidden></div>" +
    "<div id=\"tag-manager-list\" class=\"tag-manager-list\">" + tags.map((tag) => "<div class=\"tag-manager-item\" data-tag=\"" + escapeHtml(tag) + "\">" +
    generateBadge(tag, { action: ACTIONS.startTagRename, className: "tag-editable", dataAttributes: { "tag-name": tag }, title: "Click to rename", variant: "tag" }) +
    "<button type=\"button\" class=\"btn-icon btn-icon-delete\" title=\"Delete tag\" data-click-action=\"" + ACTIONS.deleteTag + "\" data-tag-name=\"" +
    escapeHtml(tag) + "\">Delete</button></div>").join("") + "</div></div>";
}

/**
 * The source text naming the Tag Manager's control of a click action for a tag, found through the dataset as the page finds it, because a tag can hold a quote.
 * @param action - The control's click action.
 * @param tag - The control's tag.
 * @returns The expression.
 */
function tagControl(action: string, tag: string): string {

  return "Array.from(document.querySelectorAll('#tag-manager-modal-content [data-click-action=\"" + action + "\"]')).find((control) => control.dataset.tagName === " +
    JSON.stringify(tag) + ")";
}

/**
 * Opens the Tag Manager over the Channels tab with a body listing the tags given, so a row reads where the focus goes as a response writes the body again.
 * @param ctx - The DOM context.
 * @param tags - The tags the body lists.
 */
function openTagManagerWith(ctx: DisposableDomTestContext, tags: readonly string[]): void {

  showChannelsPanel(ctx);
  ctx.evaluate("document.getElementById('tag-manager-modal-content').innerHTML = " + JSON.stringify(tagManagerBody(tags)) + "; window.harnessExports.openTagManager();");
}

/**
 * Wraps every element's focus so a row reads the preventScroll each call asked for, null when it asked none, in window.harnessFocusCalls.
 * @param ctx - The DOM context.
 */
function recordFocusCalls(ctx: DisposableDomTestContext): void {

  ctx.evaluate("(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; HTMLElement.prototype.focus = function(options) { " +
    "window.harnessFocusCalls.push(options?.preventScroll ?? null); return focus.call(this, options); }; })();");
}

describe("channels/subtab: subtab initialization", () => {

  test("persists subtab selection under the channels-specific localStorage key when switchChannelsSubtab fires", async () => {

    /* The factory's storageKey is the SSOT for the channels subtab's localStorage namespace. We switch to a subtab the server-rendered page already carries
     * and assert localStorage carries the expected key/value pair.
     */
    await using ctx = await setupChannelsRuntime();

    /* The production page already renders channels-subtab-btn buttons and channels-subtab-* panels for each subtab. We pick a subtab known to exist in the
     * server-rendered page (manage) and call switchChannelsSubtab to confirm the persistence wires through.
     */
    ctx.evaluate("window.harnessExports.switchChannelsSubtab('manage', false)");

    assert.equal(ctx.evaluate("localStorage.getItem('prismcast-channels-subtab')"), "manage",
      "switchChannelsSubtab must persist under the channels-specific storage key");
  });

  test("a press on a subtab's button switches the bar and writes the subtab's address, which names the Channels tab and the subtab", async () => {

    await using ctx = await setupChannelsRuntime();

    const press = (subtab: string): unknown => {

      ctx.evaluate("document.querySelector('.channels-subtab-btn[data-channels-subtab=\"" + subtab + "\"]').click();");

      return ctx.evaluateJson("[ document.documentElement.getAttribute('data-active-channels-subtab'), window.location.hash, " +
        "document.querySelector('.channels-subtab-btn[data-channels-subtab=\"" + subtab + "\"]').getAttribute('aria-selected') ]");
    };

    assert.deepEqual(press("services"), [ "services", "#channels/services", "true" ], "a subtab's address names its tab and the subtab");
    assert.deepEqual(press("channels"), [ "channels", "#channels/channels", "true" ], "the Channels subtab's among them");
  });
});

describe("profiles/panel: deleteUserProfile", () => {

  test("DELETEs /config/profiles/<key> with URL-encoded key at once, its toast offering Undo", async () => {

    /* The handler issues DELETE to /config/profiles/<key> at once, with the key URL-encoded. We use a key with a slash to confirm encoding semantics - %2F must
     * appear in the URL, not a literal forward slash that would re-route the request.
     */
    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx, { message: "Deleted.", previous: "the delete's record", success: true });
    ctx.evaluate("window.harnessExports.deleteUserProfile('my/profile')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/profiles/my%2Fprofile", "key must be URL-encoded so route matching is deterministic");
    assert.equal(call.method, "DELETE");
    assert.equal(ctx.evaluate("document.querySelector('#toast-container .toast-action')?.textContent"), "Undo", "its toast offers Undo");
  });
});

describe("profiles/wizard: editUserProfile", () => {

  test("loads /config/profiles, opens the wizard in edit mode with the profile name pre-populated and locked readonly", async () => {

    /* editUserProfile fetches the profile list, finds the matching entry by key, and pre-populates the wizard for editing. The internal profileWizard controller
     * is closure-scoped (not on window), so we assert through user-visible DOM state: the wizard modal becomes visible, step 1 renders, the profile name input
     * carries the loaded key, and the readonly attribute is set (which is the visible signal of edit mode - the step-1 renderer adds 'readonly' only when
     * editMode is true).
     */
    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  success: true," +
      "  profiles: [{" +
      "    key: 'myProfile'," +
      "    profile: {" +
      "      extends: 'default'," +
      "      channelSelection: { strategy: 'guideGrid', matchSelector: '.cell' }," +
      "      hideSelector: '.overlay'," +
      "      description: 'My docs'" +
      "    }," +
      "    domains: [{ config: { profile: 'myProfile', service: 'My Service', serviceTag: 'myservice' }, domain: 'example.test', iconUrl: '', " +
      "      service: 'My Service', serviceTag: 'myservice' }]" +
      "  }]" +
      "}) });"
    );

    ctx.evaluate("window.harnessExports.editUserProfile('myProfile')");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "wizard-modal"), true, "wizard modal should be open after editUserProfile resolves");

    // Step 1 renders the profile name input. In edit mode the step-1 renderer adds 'readonly' so the user cannot change the identity field after creation.
    assert.equal(ctx.evaluate("(document.getElementById('wizard-profile-name') || {}).value"), "myProfile",
      "profile name input should be pre-populated with the loaded key");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').hasAttribute('readonly')"), true,
      "edit mode renders the profile name input as readonly");
  });

  test("the Flags step shows a stored base holding markup as text", async () => {

    /* A profiles file edited by hand loads with no check of the base a profile extends, so the base can hold markup. The Flags step names the base in its hint,
     * so the hint must show the stored text as the Review step does, and the page must gain no element from it.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [], key: "probeProfile", profile: { extends: "<img src=x id=probe-extends>" } });
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    assert.match(String(ctx.evaluate("document.querySelector('#wizard-content .field-hint').textContent")), /differs from <img src=x id=probe-extends>\.$/,
      "the Flags hint names the stored base as text");
    assert.equal(ctx.evaluate("document.getElementById('probe-extends') === null"), true, "the stored base adds no element to the page");
  });

  test("shows an error toast and does not open the wizard when the GET response carries success:false", async () => {

    /* The handler bails when the load fails. We confirm by overriding fetch to return success:false and asserting the wizard stays closed. The toast itself is
     * verified via DOM presence under #toast-container.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ success: false, error: 'Read failed.' }) });");
    ctx.evaluate("window.harnessExports.editUserProfile('any')");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "wizard-modal"), false,
      "wizard modal must NOT open when the profile load fails");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an error toast should appear when the load fails");
  });
});

describe("profiles/wizard: openWizard (create mode)", () => {

  test("opens the wizard at step 1 with empty profile name input and no readonly attribute", async () => {

    /* openWizard is the create-mode entry point. The behavioral signals visible to the test: the wizard modal is shown, the profile name input renders blank,
     * and the readonly attribute is absent (i.e., editMode is false so the user can type a new name). The internal profileWizard.state is closure-scoped so we
     * cannot inspect it directly - the rendered form is the proxy that proves the reset happened.
     */
    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    // First open the wizard in edit mode so we can confirm openWizard wipes the prior state. Use editUserProfile with a stub fetch.
    ctx.evaluate(
      "window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({" +
      "  success: true," +
      "  profiles: [{ key: 'stale', profile: { extends: 'default' }, domains: [] }]" +
      "}) });"
    );
    ctx.evaluate("window.harnessExports.editUserProfile('stale')");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').value"), "stale", "edit-mode pre-condition: input shows 'stale'");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').hasAttribute('readonly')"), true, "edit-mode pre-condition: readonly is set");

    ctx.evaluate("window.harnessExports.openWizard()");

    assert.equal(dialogOpen(ctx, "wizard-modal"), true, "wizard should be visible after openWizard");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').value"), "", "profile name input must be cleared");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').hasAttribute('readonly')"), false,
      "create mode must remove the readonly attribute so the user can type");
  });

  test("a press on New Profile opens the wizard in create mode through the action the page registers", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("document.querySelector('[data-click-action=\"" + ACTIONS.openWizard + "\"]').click();");

    assert.equal(dialogOpen(ctx, "wizard-modal"), true, "the wizard opens");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').value"), "", "on a blank profile name");
    assert.equal(ctx.evaluate("document.getElementById('wizard-profile-name').hasAttribute('readonly')"), false, "which create mode leaves open to typing");
  });
});

describe("profiles/wizard: saveProfile", () => {

  test("POSTs /config/profiles with the canonical body shape (key + profile + domains)", async () => {

    /* The save body is the contract between the wizard form and the POST endpoint. The shape is { key, profile, domains } where:
     *   - key is the profile name
     *   - profile carries extends, channelSelection, override flags, hideSelector, description
     *   - domains is keyed by domain string, with profile/service/serviceTag fields
     * A regression in any of these would either break creation or silently drop user-entered values.
     */
    await using ctx = await setupChannelsRuntime();

    /* Seed the wizard via editUserProfile (the only externally-driveable path that sets state). The fake server response carries the canonical mix of fields:
     * extends, hideSelector, description, and one domain row. After this resolves, the wizard's internal state is populated.
     */
    await seedProfileWizardEdit(ctx, {

      domains: [{ domain: "example.test", service: "Example", serviceTag: "example" }],
      key: "myProfile",
      profile: { description: "docs", extends: "default", hideSelector: ".overlay", lockVolumeProperties: true }
    });

    installFetchSpy(ctx, { message: "Saved.", success: true });

    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "saveProfile should issue exactly one POST");

    const call = calls[0]!;

    assert.equal(call.url, "/config/profiles");
    assert.equal(call.method, "POST");
    assert.equal(call.contentType, "application/json");

    interface SaveBody {

      domains: Record<string, { profile: string; service?: string; serviceTag?: string }>;
      key: string;
      profile: { channelSelection?: unknown; description?: string; extends?: string; hideSelector?: string; lockVolumeProperties?: boolean };
    }

    const body = JSON.parse(call.body ?? "{}") as SaveBody;

    assert.equal(body.key, "myProfile");
    assert.deepEqual(body.profile, {

      description: "docs",
      extends: "default",
      hideSelector: ".overlay",
      lockVolumeProperties: true
    }, "profile body must merge extends, hideSelector, description, and override flags");
    assert.deepEqual(body.domains, {

      "example.test": {

        profile: "myProfile",
        service: "Example",
        serviceTag: "example"
      }
    }, "domains must be keyed by domain string, with profile pointing to the saved profile name");
  });

  test("attaches channelSelection only when strategy is not 'none'", async () => {

    /* The 'none' strategy means inherit-from-base; the body must omit channelSelection so the server doesn't store an empty selector block. Loading a profile
     * with no channelSelection block via editUserProfile sets state.strategy to 'none' (the `editCs.strategy || 'none'` default), which is the path we want to assert.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      domains: [{ domain: "example.test", service: "Example", serviceTag: "example" }],
      key: "p1",
      profile: { extends: "default" }
    });

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const body = JSON.parse(calls[0]!.body ?? "{}") as { profile: { channelSelection?: unknown } };

    assert.equal(Object.hasOwn(body.profile, "channelSelection"), false,
      "strategy === 'none' must NOT attach channelSelection to the profile body");
  });

  test("surfaces server-side error envelopes via the wizard's error display without closing the wizard", async () => {

    /* The save handler keeps the wizard open on failure so the user can correct and retry. We assert: the error appears in #wizard-error AND the wizard is still
     * displayed (display:flex). The reverse - closing on error - would lose the user's form data.
     */
    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    await seedProfileWizardEdit(ctx, {

      domains: [{ domain: "example.test", service: "Example", serviceTag: "example" }],
      key: "p1",
      profile: { extends: "default" }
    });

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ success: false, error: 'Conflict.' }) });");
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "wizard-modal"), true, "wizard must remain open on save failure");
    assert.equal(ctx.document.getElementById("wizard-error")?.textContent, "Conflict.");
  });

  test("a save that lands closes the wizard and says so in a toast naming the profile", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    await seedProfileWizardEdit(ctx, {

      domains: [{ domain: "example.test", service: "Example", serviceTag: "example" }],
      key: "myProfile",
      profile: { extends: "default" }
    });

    installFetchSpy(ctx, { key: "myProfile", success: true });
    ctx.evaluate("document.getElementById('toast-container').replaceChildren(); window.harnessExports.saveProfile(false);");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "wizard-modal"), false, "precondition: the save closes the wizard");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => toast.firstChild.textContent)"),
      ["Profile 'myProfile' saved."], "a toast says the profile is saved");
  });

  test("shows a domain's icon address on the domain step, saves the address typed there, and drops it once cleared", async () => {

    await using ctx = await setupChannelsRuntime();

    // Opens the wizard on a profile whose domain carries an icon address and advances to the domain step (step 1 -> 2 -> 3 -> 4), draining the controller's
    // async validate/advance queue after each click. A successful save closes the wizard, so each save opens it afresh.
    const openDomainStep = async (): Promise<void> => {

      await seedProfileWizardEdit(ctx, {

        domains: [{ config: { iconUrl: "https://icon.test/old.png", profile: "iconed", service: "Iconed" }, domain: "icon.test" }],
        key: "iconed",
        profile: { extends: "default" }
      });

      for(let step = 1; step < 4; step++) {

        clickWizardNext(ctx, "wizard-modal");
        // eslint-disable-next-line no-await-in-loop
        await ctx.flushAsync();
      }
    };
    const saveWithIcon = async (value: string): Promise<unknown> => {

      await openDomainStep();
      ctx.evaluate("const ii = document.querySelector('.wizard-domain-row .icon-url-input'); ii.value = " + JSON.stringify(value) +
        "; ii.dispatchEvent(new Event('input', { bubbles: true }));");
      installFetchSpy(ctx, { success: true });
      ctx.evaluate("window.harnessExports.saveProfile(false)");
      await ctx.flushAsync();

      const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

      return (JSON.parse(calls.at(-1)?.body ?? "{}") as { domains: Record<string, Record<string, unknown>> }).domains["icon.test"]?.["iconUrl"];
    };

    await openDomainStep();
    assert.equal(ctx.evaluate("document.querySelector('.wizard-domain-row .icon-url-input')?.value"), "https://icon.test/old.png",
      "the domain step shows the saved address");
    assert.equal(await saveWithIcon(" https://icon.test/new.png "), "https://icon.test/new.png", "the address typed there is saved, trimmed");
    assert.equal(await saveWithIcon(""), undefined, "and a cleared field saves no address");
  });

  test("the domain step's service tag field says what the identifier names", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [{ domain: "keyed.test", service: "Keyed", serviceTag: "keyed" }], key: "keyed", profile: { extends: "default" } });

    for(let step = 1; step < 4; step++) {

      clickWizardNext(ctx, "wizard-modal");
      // eslint-disable-next-line no-await-in-loop -- Each step validates and advances before the next press.
      await ctx.flushAsync();
    }

    assert.equal(ctx.evaluate("document.querySelector('.wizard-domain-row .provider-tag-input').closest('.field-group').querySelector('.field-hint').textContent"),
      "Identifier for the service on your list. Auto-generated from the service name.");
  });

  test("a landed save places the Services link its answer carries", async () => {

    /* A profile's domains name the services the Services link shows, so a save's answer carries the link beside the panels, and the page places it where the
     * server renders it. The row empties the link's place first, so the link standing after the save is the answer's.
     */
    const { generateServicesLink } = await import("../../../src/routes/config/channels/servicesPanel.ts");

    await using ctx = await setupChannelsRuntime();

    const link = generateServicesLink();

    await seedProfileWizardEdit(ctx, { domains: [{ domain: "linked.test", service: "Linked", serviceTag: "linked" }], key: "linked", profile: { extends: "default" } });
    ctx.evaluate("document.getElementById('services-link-row').replaceChildren();");
    installFetchSpy(ctx, { key: "linked", linkHtml: link, success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    // The link is compared as the page parses it, which writes a bare attribute with an empty value.
    assert.equal(dialogOpen(ctx, "wizard-modal"), false, "precondition: the save landed and closed the wizard");
    assert.equal(ctx.document.getElementById("services-link-row")?.innerHTML, ctx.evaluate("(() => { const parsed = document.createElement('div'); " +
      "parsed.innerHTML = " + JSON.stringify(link) + "; return parsed.innerHTML; })()"), "the answer's link stands in its place");
  });

  test("round-trips unrendered profile, channelSelection, and domain fields while a cleared rendered field is deleted", async () => {

    /* The complete-object round-trip: saveProfile copies the fetched profile and deletes only the rendered vocabulary, so fields the wizard never renders survive at
     * every level - a profile flag (staticCapture), a channelSelection sub-field the strategy does not expose (scrollSelector), and domain-level config (videoTimeout,
     * loginUrl). Clearing a rendered field (hideSelector) in step 3 must still delete it, proving the vocabulary is authoritative for exactly what it renders.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      domains: [{ config: { loginUrl: "https://login.pres.test", profile: "pres", service: "Pres", serviceTag: "pres", videoTimeout: 25000 }, domain: "pres.test" }],
      key: "pres",
      profile: {

        channelSelection: { matchSelector: ".cell", scrollSelector: ".shelf", strategy: "tileClick" },
        extends: "default",
        hideSelector: ".overlay",
        staticCapture: true
      }
    });

    // Advance to step 3 (step 1 -> 2 -> 3), draining the controller's async validate/advance queue after each click, then clear the rendered hideSelector field.
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    ctx.evaluate("const hi = document.getElementById('wizard-field-hideSelector'); hi.value = ''; hi.dispatchEvent(new Event('input', { bubbles: true }));");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    interface PreservationBody {

      domains: Record<string, Record<string, unknown>>;
      profile: { channelSelection?: Record<string, unknown>; hideSelector?: string; staticCapture?: boolean };
    }

    const body = JSON.parse(calls[0]!.body ?? "{}") as PreservationBody;
    const cs = body.profile.channelSelection;
    const presDomain = body.domains["pres.test"];

    assert.ok(cs, "the profile carries a channelSelection block");
    assert.ok(presDomain, "the domain entry is present in the save body");
    assert.equal(body.profile.staticCapture, true, "the unrendered profile flag survives");
    assert.equal(cs["scrollSelector"], ".shelf", "the unrendered channelSelection sub-field survives");
    assert.equal(cs["matchSelector"], ".cell", "the rendered strategy field is preserved");
    assert.equal(Object.hasOwn(body.profile, "hideSelector"), false, "the cleared rendered field is deleted from the round-tripped profile");
    assert.equal(presDomain["videoTimeout"], 25000, "the unrendered domain videoTimeout survives");
    assert.equal(presDomain["loginUrl"], "https://login.pres.test", "the unrendered domain loginUrl survives");
    assert.equal(presDomain["profile"], "pres", "the domain still points at the saved profile");
  });

  test("scopes the save to the edited profile's own domains, ignoring the top-level domains record", async () => {

    /* The per-profile domain projection is the wizard's single source of truth; the GET response's top-level domains record (which carries every profile's domains)
     * plays no part in the save body. Seeding a second profile's domain into that record and asserting it never appears in the save body proves the cross-profile
     * scoping - a regression that read the top-level record would leak another profile's domains into this save and the server's whole-replace would clobber them.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      domains: [{ domain: "a.test", service: "A", serviceTag: "a" }],
      extraDomains: { "b.test": { profile: "otherProfile", service: "B", serviceTag: "b" } },
      key: "p1",
      profile: { extends: "default" }
    });

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const body = JSON.parse(calls[0]!.body ?? "{}") as { domains: Record<string, unknown> };

    assert.deepEqual(Object.keys(body.domains), ["a.test"], "the save carries only the edited profile's domains");
  });

  test("switching strategy does not resurrect the previous strategy's stale rendered value", async () => {

    /* The channelSelection rebuild subtracts the CHOSEN strategy's rendered field ids from the base copy before applying current values, so a field
     * cleared after switching strategies cannot carry through from the base. Seed tileClick with a playSelector, switch to thumbnailRow, clear the carried-over
     * playSelector in the re-rendered step-2 form, and assert the saved channelSelection drops playSelector while keeping the new strategy and an unrendered sub-field.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      key: "sw",
      profile: { channelSelection: { matchSelector: ".old", playSelector: ".oldplay", scrollSelector: ".shelf", strategy: "tileClick" }, extends: "default" }
    });

    // Advance to step 2 (draining the controller's async advance), switch the strategy to thumbnailRow, then clear the carried-over playSelector in the re-render.
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    ctx.evaluate("const r = Array.from(document.querySelectorAll('input[name=\"strategy\"]')).find((x) => x.value === 'thumbnailRow'); " +
      "r.checked = true; r.dispatchEvent(new Event('change', { bubbles: true }));");
    ctx.evaluate("const ps = document.querySelector('#wizard-content input[data-field=\"playSelector\"]'); " +
      "if(ps) { ps.value = ''; ps.dispatchEvent(new Event('input', { bubbles: true })); }");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const body = JSON.parse(calls[0]!.body ?? "{}") as { profile: { channelSelection?: Record<string, unknown> } };
    const cs = body.profile.channelSelection ?? {};

    assert.equal(cs["strategy"], "thumbnailRow", "the newly chosen strategy is saved");
    assert.equal(Object.hasOwn(cs, "playSelector"), false, "the cleared playSelector does not resurrect from the base copy");
    assert.equal(cs["scrollSelector"], ".shelf", "an unrendered channelSelection sub-field still survives the switch");
  });

  // Types a value into a control of the wizard, named by a script expression, as a person does, the input event following the value.
  const typeInto = (ctx: DisposableDomTestContext, control: string, value: string): void => {

    ctx.evaluate("(() => { const control = " + control + "; control.value = " + JSON.stringify(value) + "; " +
      "control.dispatchEvent(new Event('input', { bubbles: true })); })();");
  };

  // The step 2 field of the strategy shown that holds its match selector.
  const MATCH_FIELD = "document.querySelector('#wizard-content input[data-field=\"matchSelector\"]')";

  // Chooses a strategy on step 2 by its radio, as a person's choice does.
  const chooseStrategy = (ctx: DisposableDomTestContext, strategy: string): void => {

    ctx.evaluate("(() => { const radio = document.querySelector('#wizard-content input[name=\"strategy\"][value=\"" + strategy + "\"]'); radio.focus(); " +
      "radio.checked = true; radio.dispatchEvent(new Event('change', { bubbles: true })); })();");
  };

  // Saves the wizard's profile and reads the body the save sent.
  const saveBody = async (ctx: DisposableDomTestContext): Promise<{ domains: Record<string, Record<string, unknown>>; profile: Record<string, unknown> }> => {

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    return JSON.parse((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).at(-1)?.body ?? "{}") as
      { domains: Record<string, Record<string, unknown>>; profile: Record<string, unknown> };
  };

  test("a strategy change keeps the radio it chose on the page holding the focus, and shows the chosen strategy's fields bound to the save", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [{ domain: "kept.test" }], key: "kept", profile: { extends: "default" } });
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessRadio = document.querySelector('#wizard-content input[name=\"strategy\"][value=\"thumbnailRow\"]');");
    chooseStrategy(ctx, "thumbnailRow");

    assert.equal(ctx.evaluate("window.harnessRadio.isConnected && (document.activeElement === window.harnessRadio)"), true,
      "the radio the change chose stays on the page with the focus");
    assert.equal(ctx.evaluate("document.querySelectorAll('#wizard-strategy-fields input[data-field=\"matchSelector\"]').length"), 1,
      "the chosen strategy's fields show");

    typeInto(ctx, MATCH_FIELD, "img.kept");

    const cs = (await saveBody(ctx)).profile["channelSelection"] as Record<string, unknown> | undefined;

    assert.deepEqual(cs, { matchSelector: "img.kept", strategy: "thumbnailRow" }, "and the field typed into reaches the save");
  });

  test("a strategy switched away and back shows the values typed into its fields before", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { key: "back", profile: { channelSelection: { matchSelector: ".seeded", strategy: "tileClick" }, extends: "default" } });
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    typeInto(ctx, MATCH_FIELD, ".typed");
    chooseStrategy(ctx, "none");

    assert.equal(ctx.evaluate("document.querySelector('#wizard-content input[data-field]')"), null, "precondition: the strategy with no fields shows none");

    chooseStrategy(ctx, "tileClick");

    assert.equal(ctx.evaluate(MATCH_FIELD + ".value"), ".typed", "the typed value shows again");
  });

  test("an added domain keeps the add button on the page holding the focus, appends one row ahead of it, keeps the rows before it and binds the new row", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [{ domain: "first.test", service: "First", serviceTag: "first" }], key: "added", profile: { extends: "default" } });

    for(let step = 1; step < 4; step++) {

      clickWizardNext(ctx, "wizard-modal");
      // eslint-disable-next-line no-await-in-loop
      await ctx.flushAsync();
    }

    ctx.evaluate("(() => { const button = document.getElementById('wizard-add-domain-btn'); window.harnessAdd = button; " +
      "window.harnessFirstRow = document.querySelector('.wizard-domain-row'); button.focus(); button.click(); })();");

    assert.equal(ctx.evaluate("window.harnessAdd.isConnected && (document.activeElement === window.harnessAdd)"), true,
      "the add button stays on the page with the focus");
    assert.equal(ctx.evaluate("document.querySelectorAll('.wizard-domain-row').length"), 2, "one row is added");
    assert.equal(ctx.evaluate("(document.querySelector('.wizard-domain-row') === window.harnessFirstRow) && window.harnessFirstRow.isConnected"), true,
      "the row before it is the same element");
    assert.equal(ctx.evaluate("window.harnessAdd.previousElementSibling === document.querySelectorAll('.wizard-domain-row')[1]"), true,
      "and the new row stands ahead of the add button");

    typeInto(ctx, "window.harnessAdd.previousElementSibling.querySelector('.domain-input')", "second.test");
    typeInto(ctx, "window.harnessAdd.previousElementSibling.querySelector('.provider-input')", "Second");

    const domains = (await saveBody(ctx)).domains;

    assert.deepEqual(Object.keys(domains), [ "first.test", "second.test" ], "the save carries the first domain and the added one");
    assert.deepEqual(domains["second.test"], { profile: "added", service: "Second", serviceTag: "second" }, "the new row's inputs reach the save");
  });

  test("step 4 drawn again binds each domain row to the domain at its own place", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [ { domain: "first.test", service: "First", serviceTag: "first" }, { domain: "second.test", service: "Second",
      serviceTag: "second" } ], key: "drawn", profile: { extends: "default" } });

    for(let step = 1; step < 4; step++) {

      clickWizardNext(ctx, "wizard-modal");
      // eslint-disable-next-line no-await-in-loop -- Each step draws once the press before it has landed.
      await ctx.flushAsync();
    }

    typeInto(ctx, "document.querySelectorAll('.wizard-domain-row')[1].querySelector('.provider-input')", "Renamed");

    const domains = (await saveBody(ctx)).domains;

    assert.deepEqual(domains["first.test"], { profile: "drawn", service: "First", serviceTag: "first" }, "the first row's domain keeps its values");
    assert.deepEqual(domains["second.test"], { profile: "drawn", service: "Renamed", serviceTag: "renamed" }, "and the second row's typing reaches its own domain");
  });

  test("Save & Test starts the profile's test once the save lands, at its first domain and with its selectors", async () => {

    /* A landed save closes the wizard, and the test reads its domain and its selectors from the state the save captured as it began, which the close leaves whole.
     * The fake server answers every request with a success, so the save lands, the test's request follows it, and the test's check sends the selectors the test
     * holds.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      domains: [ { domain: "first.test", service: "First", serviceTag: "first" }, { domain: "second.test", service: "Second", serviceTag: "second" } ],
      key: "tested",
      profile: { channelSelection: { matchSelector: ".cell", strategy: "tileClick" }, extends: "default", hideSelector: ".overlay" }
    });

    installFetchSpy(ctx, { results: {}, success: true });
    ctx.evaluate("window.harnessExports.saveProfile(true)");
    await ctx.flushAsync();
    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map(({ method, url }) => method + " " + url), [ "POST /config/profiles", "POST /config/profiles/test", "POST /config/profiles/test/check" ],
      "the save lands, then the test starts and its check runs");
    assert.deepEqual(JSON.parse(calls[1]?.body ?? "{}"), { url: "https://first.test" }, "the test opens the profile's first domain");
    assert.deepEqual(JSON.parse(calls[2]?.body ?? "{}"), { selectors: { hideSelector: ".overlay", matchSelector: ".cell" } }, "the test checks the profile's selectors");
  });

  // Opens a seeded profile's wizard at its domain step, the fourth, each step drawn once the press before it has landed.
  const openDomainStep = async (ctx: DisposableDomTestContext): Promise<void> => {

    for(let step = 1; step < 4; step++) {

      clickWizardNext(ctx, "wizard-modal");
      // eslint-disable-next-line no-await-in-loop -- Each step draws once the press before it has landed.
      await ctx.flushAsync();
    }
  };

  // Runs Save & Test with every request answering a success, and reads the domains the save wrote and the address each test start sent, in order.
  const saveAndTest = async (ctx: DisposableDomTestContext): Promise<{ saved: string[]; tested: string[] }> => {

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.saveProfile(true)");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const bodies = (url: string): unknown[] => calls.filter((call) => call.url === url).map((call) => JSON.parse(call.body ?? "{}") as unknown);

    return { saved: bodies("/config/profiles").flatMap((body) => Object.keys((body as { domains: Record<string, unknown> }).domains)),
      tested: bodies("/config/profiles/test").map((body) => (body as { url: string }).url) };
  };

  test("Save & Test of a first domain typed with a leading space tests the domain the save writes, trimmed", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [{ domain: "first.test", service: "First", serviceTag: "first" }], key: "spaced", profile: { extends: "default" } });
    await openDomainStep(ctx);
    typeInto(ctx, "document.querySelector('.wizard-domain-row .domain-input')", " first.test");

    assert.deepEqual(await saveAndTest(ctx), { saved: ["first.test"], tested: ["https://first.test"] }, "the save writes the domain trimmed, and the test opens it");
  });

  test("Save & Test with its first domain row blank tests the domain of the first row the save writes", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [ { domain: "first.test", service: "First", serviceTag: "first" }, { domain: "second.test", service: "Second",
      serviceTag: "second" } ], key: "blank", profile: { extends: "default" } });
    await openDomainStep(ctx);
    typeInto(ctx, "document.querySelector('.wizard-domain-row .domain-input')", "");

    assert.deepEqual(await saveAndTest(ctx), { saved: ["second.test"], tested: ["https://second.test"] }, "the save passes the blank row over, and the test opens " +
      "the domain it writes");
  });

  // Reads the review step's entry under a label, or null when the review lists none.
  const reviewEntry = (ctx: DisposableDomTestContext, label: string): unknown => ctx.evaluate("(() => { const row = Array.from(document.querySelectorAll(" +
    "'#wizard-modal .wizard-review-table tr')).find((tr) => tr.firstElementChild?.textContent === " + JSON.stringify(label) + "); return " +
    "row?.lastElementChild?.textContent ?? null; })()");

  // Opens the review step of a seeded profile whose first domain row's service is typed with spaces around it and whose second domain row holds only spaces,
  // each row naming its own service.
  const openReviewWithSecondDomainBlank = async (ctx: DisposableDomTestContext): Promise<void> => {

    await seedProfileWizardEdit(ctx, { domains: [ { domain: "first.test", service: "First", serviceTag: "first" }, { domain: "second.test", service: "Second",
      serviceTag: "second" } ], key: "reviewed", profile: { extends: "default" } });
    await openDomainStep(ctx);
    typeInto(ctx, "document.querySelector('.wizard-domain-row .provider-input')", " First ");
    typeInto(ctx, "document.querySelectorAll('.wizard-domain-row')[1].querySelector('.domain-input')", "   ");
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
  };

  test("the review step lists the domains the save writes, so a domain row holding only spaces beside a named one lists the named one alone", async () => {

    await using ctx = await setupChannelsRuntime();

    await openReviewWithSecondDomainBlank(ctx);

    assert.equal(reviewEntry(ctx, "Domain(s)"), "first.test", "the review lists the named domain alone, as the save writes it");
  });

  test("the review step lists the services of the domains the save writes, trimmed, so a domain row holding only spaces leaves its service unlisted",
    async () => {

      await using ctx = await setupChannelsRuntime();

      await openReviewWithSecondDomainBlank(ctx);

      assert.equal(reviewEntry(ctx, "Service"), "First", "the review names the first row's service alone, trimmed as the save writes it");
    });

  test("the review step lists a domain a later row names again once, with the later row's service alone, as the save writes them", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [ { domain: "shared.test", service: "Earlier", serviceTag: "earlier" }, { domain: "shared.test",
      service: "Later", serviceTag: "later" } ], key: "repeated", profile: { extends: "default" } });
    await openDomainStep(ctx);
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    assert.equal(reviewEntry(ctx, "Domain(s)"), "shared.test", "the review lists the domain once, as the save writes it");
    assert.equal(reviewEntry(ctx, "Service"), "Later", "and the later row's service alone, the mapping the save writes for it");
  });
});

describe("profiles/wizard: profile wizard attribute round-trip", () => {

  test("a stored strategy field carrying entity text renders back byte-faithfully on the first render and across a re-render", async () => {

    /* The step-2 renderer concatenates stored state into a value attribute, so the attribute writer has to neutralize every character the HTML parser would
     * otherwise decode - not just the double quote that would break out of the attribute. An escaper that leaves the ampersand raw lets the parser decode any
     * entity text the value actually contains, so a stored '&amp;' reads back as '&' and the value the user saved is silently corrupted. The fixture carries a
     * double quote, a bare ampersand, a literal entity, and angle brackets, and each assertion covers the full path: state -> escape -> attribute -> DOM parse ->
     * value. The second pass matters on its own because the strategy radio draws the chosen strategy's fields again from the same state, so a value that
     * survives one render must survive every subsequent one.
     */
    await using ctx = await setupChannelsRuntime();

    const fixture = "Say \"hi\" & &amp; <b>";

    await seedProfileWizardEdit(ctx, {

      key: "roundtrip",
      profile: { channelSelection: { matchSelector: fixture, strategy: "tileClick" }, extends: "default" }
    });

    // Advancing to step 2 renders tileClick's matchSelector text field, whose value attribute is written from the seeded state.
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    const readField = "(document.querySelector('#wizard-content input[data-field=\"matchSelector\"]') || {}).value";

    assert.equal(ctx.evaluate(readField), fixture, "the seeded strategy field renders back unchanged on the first render");

    /* The strategy radio's change handler draws the chosen strategy's fields again unconditionally, with no guard on whether the selection actually changed, so
     * dispatching change on the already-selected tileClick radio drives a second render pass over state the first pass never mutated.
     */
    ctx.evaluate("const r = Array.from(document.querySelectorAll('input[name=\"strategy\"]')).find((x) => x.value === 'tileClick'); " +
      "r.dispatchEvent(new Event('change', { bubbles: true }));");

    assert.equal(ctx.evaluate(readField), fixture, "the strategy field survives the re-render unchanged");
  });
});

describe("profiles/wizard: profile wizard validation gates (driven via clickWizardNext)", () => {

  /* Validation is what gates the wizard's next() advance. We drive each test by triggering the role=next button click (the controller binds it to ctrl.next at
   * construction) and observing the rendered #wizard-error message. Tests cannot inspect the closure-scoped controller's currentStep directly; they instead
   * assert via the error message text which is uniquely keyed per validation failure mode.
   */

  test("step 1 rejects empty profile name in create mode (error message contains 'Profile name is required')", async () => {

    await using ctx = await setupChannelsRuntime();

    /* Open the wizard fresh in create mode (openWizard resets state to a blank shape with profileName = ''). The Next click triggers validateProfileStep(1)
     * which fails immediately because s.profileName.trim() is falsy.
     */
    ctx.evaluate("window.harnessExports.openWizard()");

    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    assert.match(ctx.document.getElementById("wizard-error")?.textContent ?? "", /Profile name is required/,
      "the validation error string must surface the 'profile name required' message");
  });

  test("step 1 rejects profile names that violate the character pattern (underscore is rejected)", async () => {

    /* The regex: /^[a-zA-Z]([a-zA-Z0-9-]*[a-zA-Z0-9])?$/ rejects underscores. We type 'my_profile' into the wizard-profile-name input via a synthetic input
     * event so the bound 'input' handler in attachProfileHandlers sets state.profileName, then click Next.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("window.harnessExports.openWizard()");
    ctx.evaluate(
      "const inp = document.getElementById('wizard-profile-name');" +
      "inp.value = 'my_profile';" +
      "inp.dispatchEvent(new Event('input', { bubbles: true }));"
    );

    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    assert.match(ctx.document.getElementById("wizard-error")?.textContent ?? "", /letters, numbers, and hyphens/,
      "the validation error string must explain the allowed character set");
  });

  test("step 4 rejects when no domain row contains a non-blank domain (after navigating from step 1 to step 4 in edit mode)", async () => {

    /* Step 4 is the domain-mapping step. Validation requires at least one non-blank domain row. To reach step 4 we seed an edit-mode wizard with a baseProfile
     * (so step 1 passes) and the default empty domains array (so step 4 will fail). We click Next 3 times to traverse 1->2->3->4 (each prior step validates clean
     * because there is no required strategy field with strategy='none' and step 3 has no validation), then click Next once more on step 4 to fire the gate.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      // Empty domains list - editUserProfile fills with a single { domain: '', service: '', serviceTag: '' } fallback row.
      domains: [],
      key: "p1",
      profile: { extends: "default" }
    });

    /* Click next 3 times to land on step 4. Each click must flushAsync to drain the controller's microtask queue (validateAndAdvance is async).
     */
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    /* The 4th click on Next is the one that should fail. The error message is the witness that we (a) made it to step 4 and (b) the domain validation fired.
     */
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();

    assert.match(ctx.document.getElementById("wizard-error")?.textContent ?? "", /At least one domain is required/,
      "step 4 must reject submission when every domain row is blank");
  });

  test("Back from the second step keeps its marker clickable, and a press on it goes there", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { domains: [], key: "p1", profile: { extends: "default" } });
    clickWizardNext(ctx, "wizard-modal");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#wizard-modal [data-wizard-role=\"back\"]').click();");

    const marker = "document.querySelector('#wizard-modal .wizard-step[data-step=\"2\"]')";

    assert.equal(ctx.evaluate("!" + marker + ".disabled && " + marker + ".classList.contains('clickable')"), true, "the second step stays visited");

    ctx.evaluate(marker + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(marker + ".classList.contains('active')"), true, "the press draws the second step");
  });
});

describe("profiles: profile test flow handlers", () => {

  test("startProfileTest prefixes 'https://' when the URL has no scheme and POSTs /config/profiles/test", async () => {

    /* The contract: a bare domain like "example.test" becomes "https://example.test"; a fully-qualified URL is shipped as-is. Asserting both ensures the wrong
     * scheme isn't injected when the user pastes an http:// URL.
     */
    await using ctx = await setupChannelsRuntime();

    /* startProfileTest reads profileWizard.state to populate testSelectors; a seeded edit-mode profile gives the handler the closure-state it needs. The empty
     * profile is enough because we only care about the URL transformation, not the selectors.
     */
    await seedProfileWizardEdit(ctx, { key: "p1", profile: { extends: "default" } });

    installFetchSpy(ctx, { success: true });

    ctx.evaluate("window.harnessExports.startProfileTest('example.test')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/profiles/test");
    assert.equal(call.method, "POST");

    const body = JSON.parse(call.body ?? "{}") as { url: string };

    assert.equal(body.url, "https://example.test", "scheme-less URL must be coerced to https://");
  });

  test("startProfileTest preserves a URL that already carries a scheme", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { key: "p1", profile: { extends: "default" } });

    installFetchSpy(ctx, { success: true });

    ctx.evaluate("window.harnessExports.startProfileTest('http://internal.example/path')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const body = JSON.parse(calls[0]!.body ?? "{}") as { url: string };

    assert.equal(body.url, "http://internal.example/path", "URL with scheme must NOT be re-prefixed");
  });

  test("checkSelectors POSTs the testSelectors map to /config/profiles/test/check", async () => {

    /* checkSelectors uses the closure-scoped testSelectors variable that startProfileTest populates. We seed the profileWizard with a 'tileClick' strategy
     * (a strategy the wizard data offers - editUserProfile filters strategy fields against the wizard data's strategies, so unknown strategies leave
     * strategyFields empty and the selectors never reach testSelectors). After seeding, startProfileTest copies the relevant selectors into the closure-scoped
     * testSelectors; checkSelectors then ships them. We assert the second fetch call carries the full selector map.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      key: "p1",
      profile: {

        channelSelection: { matchSelector: ".cell", playSelector: ".play", strategy: "tileClick" },
        extends: "default",
        hideSelector: ".overlay"
      }
    });

    installFetchSpy(ctx, { results: {}, success: true });
    ctx.evaluate("window.harnessExports.startProfileTest('example.test')");
    await ctx.flushAsync();

    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 2, "startProfileTest then checkSelectors should produce two fetch calls");

    const checkCall = calls[1]!;

    assert.equal(checkCall.url, "/config/profiles/test/check");

    const body = JSON.parse(checkCall.body ?? "{}") as { selectors: Record<string, string> };

    assert.deepEqual(body.selectors, { hideSelector: ".overlay", matchSelector: ".cell", playSelector: ".play" });
  });

  test("a selector check speaks each result as its selector's name and its chip's words, each a sentence, and a refused check speaks the sentence the dialog " +
    "shows at high priority", async () => {

    // A person who cannot see the dialog hears what the check read, on the results the dialog shows, in the words the dialog shows them.
    await using ctx = await setupChannelsRuntime();

    const heard = (): HeardAnnouncement[] => readAnnouncements(ctx, { key: "id", selector: "#test-selector-results" });
    const results = { hideSelector: { count: 3, valid: true }, matchSelector: { count: 0, valid: false }, playSelector: { count: 1, valid: true } };

    await seedProfileWizardEdit(ctx, {

      key: "p1",
      profile: { channelSelection: { matchSelector: ".cell", playSelector: ".play", strategy: "tileClick" }, extends: "default", hideSelector: ".overlay" }
    });
    routeFetch(ctx, { "/config/profiles/test": { body: { success: true } }, "/config/profiles/test/check": { body: { results, success: true } } });
    ctx.evaluate("window.harnessExports.startProfileTest('example.test')");
    await ctx.flushAsync();

    const beforeCheck = heard().length;

    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    assert.deepEqual(heard().slice(beforeCheck), [{ on: "test-selector-results", priority: "normal",
      words: "hideSelector: 3 elements. matchSelector: Invalid selector. playSelector: 1 element." }], "the check speaks each row in the table's words");
    assert.deepEqual(ctx.evaluateJson("(() => { const area = document.getElementById('test-selector-results'); return { hidden: area.hidden, " +
      "rows: area.querySelectorAll('.selector-check-table tr').length }; })()"), { hidden: false, rows: Object.keys(results).length },
    "and the results area shows, holding a table row for each result");

    routeFetch(ctx, { "/config/profiles/test/check": { body: { error: "The test page has closed.", success: false }, ok: false } });

    const beforeRefusal = heard().length;

    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    const sentence = ctx.evaluate("document.querySelector('#test-selector-results .selector-check-error').textContent");

    assert.equal(sentence, "Check failed: The test page has closed.", "precondition: the dialog says why the check failed");
    assert.deepEqual(heard().slice(beforeRefusal), [{ on: "test-selector-results", priority: "high", words: sentence }],
      "a refused check speaks the dialog's sentence ahead of what a screen reader is saying");
  });

  test("Save & Test carries the dismiss selector into the test-selectors payload", async () => {

    /* dismissSelector is a rendered text field, so Save & Test must offer it for checking alongside the hide selector. Seed a profile carrying dismissSelector, run
     * the test flow, and assert the selector map shipped to /config/profiles/test/check includes it.
     */
    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, {

      key: "p1",
      profile: {

        channelSelection: { matchSelector: ".cell", strategy: "tileClick" },
        dismissSelector: ".watch-live-modal",
        extends: "default",
        hideSelector: ".overlay"
      }
    });

    installFetchSpy(ctx, { results: {}, success: true });
    ctx.evaluate("window.harnessExports.startProfileTest('example.test')");
    await ctx.flushAsync();

    ctx.evaluate("window.harnessExports.checkSelectors()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];
    const checkCall = calls[1]!;

    assert.equal(checkCall.url, "/config/profiles/test/check");

    const body = JSON.parse(checkCall.body ?? "{}") as { selectors: Record<string, string> };

    assert.equal(body.selectors["dismissSelector"], ".watch-live-modal", "the dismiss selector is offered for checking");
    assert.equal(body.selectors["hideSelector"], ".overlay", "the hide selector is still offered alongside it");
  });

  test("a test of a profile with no selectors opens the test box with Done focused and Check Selectors not shown", async () => {

    await using ctx = await setupChannelsRuntime();

    await seedProfileWizardEdit(ctx, { key: "p1", profile: { extends: "default" } });
    showChannelsPanel(ctx);
    ctx.evaluate("document.documentElement.setAttribute('data-active-channels-subtab', 'custom-profiles');");
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.startProfileTest('example.test')");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "test-modal"), true, "precondition: the test box opened");
    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#test-modal [data-click-action=\"" + ACTIONS.endProfileTest + "\"]')"), true,
      "Done holds the first focus");
    assert.equal(ctx.evaluate("document.getElementById('test-check-btn').hidden"), true, "Check Selectors is not shown");
  });

  test("endProfileTest POSTs /config/profiles/test/done and hides the test modal", async () => {

    // The dialog stands in the Custom Profiles subtab, which shows for the dialog to open, as a test the user starts there opens it.
    await using ctx = await setupChannelsRuntime();

    const openTestDialog = (): void => {

      ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('test-modal'));");

      assert.equal(dialogOpen(ctx, "test-modal"), true, "precondition: the test dialog is open");
    };

    showChannelsPanel(ctx);
    ctx.evaluate("document.documentElement.setAttribute('data-active-channels-subtab', 'custom-profiles');");
    openTestDialog();
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.endProfileTest()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/profiles/test/done");
    assert.equal(call.method, "POST");
    assert.equal(dialogOpen(ctx, "test-modal"), false, "test modal must be hidden after endProfileTest");

    // A Done the server fails still closes the dialog, and shows whole the sentence the route composes for a failure, which it answers at a server failure's status.
    openTestDialog();
    ctx.evaluate("window.fetch = () => Promise.resolve({ json: () => Promise.resolve({ error: 'Failed to end test: The login tab could not be closed', " +
      "success: false }), ok: false, status: 500 });");
    ctx.evaluate("window.harnessExports.endProfileTest()");
    await ctx.flushAsync();

    assert.deepEqual({ open: dialogOpen(ctx, "test-modal"), toasts: ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), " +
      "(toast) => toast.firstChild.textContent)") }, { open: false, toasts: ["Failed to end test: The login tab could not be closed"] },
    "a failed Done closes the dialog and shows the server's sentence");
  });
});

describe("profiles/packs: import/export modal handlers", () => {

  test("closeImportModal hides the import-modal element and clears the pending import data", async () => {

    /* The import flow stores the parsed file content in a closure-scope pendingImportData variable that executeImport reads. closeImportModal must clear this
     * (so cancelling the modal doesn't leave a stale payload that a subsequent confirm could re-submit).
     *
     * We can only observe the clearing indirectly: after closeImportModal, calling executeImport must early-return without firing a fetch. That's the
     * property this test asserts.
     */
    await using ctx = await setupChannelsRuntime();

    // Show the modal first so we can assert it's hidden after close.
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('import-modal'));");

    ctx.evaluate("window.harnessExports.closeImportModal()");

    assert.equal(dialogOpen(ctx, "import-modal"), false);

    // Cross-check by attempting executeImport - with pendingImportData null, it must early-return without firing fetch.
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.executeImport()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "executeImport must early-return when pendingImportData is null (closeImportModal cleared it)");
  });

  test("closeExportModal hides the export-modal element", async () => {

    /* The production page only renders the export modal when at least one user profile exists (see generateCustomProfilesPanel - the modal is gated on user
     * profile count). For this isolated test we synthesize the element so we can assert the function's behavior independently of profile state. The handler reads
     * the element by id and closes it through the modal stack, so a synthetic fixture opened on the stack is structurally identical to the production-rendered one.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<dialog id=\"export-modal\"></dialog>');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('export-modal'));");

    assert.equal(dialogOpen(ctx, "export-modal"), true, "precondition: the modal is open");

    ctx.evaluate("window.harnessExports.closeExportModal()");

    assert.equal(dialogOpen(ctx, "export-modal"), false);
  });

  test("Export opens its dialog over the custom profiles, each checked with its service and counts, Select all only for more than one, channels left out", async () => {

    /* The Export control stands in the toolbar, and its dialog is the server's render of the Custom Profiles panel, which holds it once a custom profile exists,
     * so each page seeds its profiles through the profile store on its booted server's data directory, where they leave with that directory, and places the panel
     * where a profile write's answer places it. The dialog is left as a last export left it, Select all off and the channels on, so the open shows it set afresh.
     * The press goes through the dispatcher, and the dialog lists what the profiles route answers.
     */
    const { mutateProfiles } = await import("../../../src/config/profiles/userProfiles.ts");
    const { generateCustomProfilesPanel } = await import("../../../src/routes/config/profiles.ts");

    // Opens a page holding the profiles named, the Alpha TV domain mapped to the first, and presses Export. A setup that fails closes the page it opened.
    const openExport = async (profiles: readonly string[]): Promise<DisposableLandingPage> => {

      await using stack = new AsyncDisposableStack();

      const page = stack.use(await setupChannelsRuntime());

      // The dialog stands in the Custom Profiles subtab, which shows, as it does for a user pressing Export.
      showChannelsTab(page);
      page.evaluate("document.documentElement.setAttribute('data-active-channels-subtab', 'custom-profiles');");

      await mutateProfiles((data) => {

        for(const profile of profiles) {

          data.profiles[profile] = { extends: "default" };
        }

        data.domains["alpha.example.test"] = { profile: "exportAlpha", service: "Alpha TV", serviceTag: "alphatv" };
      });

      page.evaluate("document.querySelector('#channels-subtab-custom-profiles .section').innerHTML = " + JSON.stringify(generateCustomProfilesPanel()) + "; " +
        "document.getElementById('export-select-all').checked = false; document.getElementById('export-include-channels').checked = true; " +
        "document.querySelector('[data-click-action=\"" + ACTIONS.startServiceExport + "\"]').click();");
      await page.flushAsync();
      stack.move();

      return page;
    };

    {

      await using ctx = await openExport([ "exportAlpha", "exportBeta" ]);

      assert.equal(dialogOpen(ctx, "export-modal"), true, "the dialog opens");
      assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#export-profile-list .export-profile-item'), (item) => [ " +
        "item.querySelector('.export-profile-cb').value, item.querySelector('.export-profile-cb').checked, item.querySelector('.export-profile-name').textContent, " +
        "item.querySelector('.export-profile-meta').textContent ])"), [ [ "exportAlpha", true, "exportAlpha", "Alpha TV · 1 domain · 0 channels" ],
        [ "exportBeta", true, "exportBeta", "0 domains · 0 channels" ] ], "each profile is listed checked, with its service and its counts");
      assert.equal(ctx.evaluate("document.getElementById('export-select-all').checked"), true, "Select all is on");
      assert.equal(hiddenOf(ctx, "export-select-all-row"), false, "and shown for more than one profile");
      assert.equal(ctx.evaluate("document.getElementById('export-include-channels').checked"), false, "and the channels are left out");
    }

    await using ctx = await openExport(["exportAlpha"]);

    assert.equal(dialogOpen(ctx, "export-modal"), true, "precondition: the dialog opens for one profile");
    assert.equal(hiddenOf(ctx, "export-select-all-row"), true, "which hides Select all");
  });

  test("a profile save's answer placing a panel with a profile shows Export, and a delete's answer placing a panel with none hides it", async () => {

    /* Export stands in the toolbar outside the panel and opens the panel's export dialog, which the server renders while the user holds a profile. Each answer
     * carries the panel the server renders over the profile store on the page's booted server's data directory: the one with no profile read before the seed,
     * the one with a profile after it. A save lands through the open wizard, and a delete through its handler, each placing its answer's panel.
     */
    const { mutateProfiles } = await import("../../../src/config/profiles/userProfiles.ts");
    const { generateCustomProfilesPanel } = await import("../../../src/routes/config/profiles.ts");

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("document.documentElement.setAttribute('data-active-channels-subtab', 'custom-profiles');");

    const emptyPanel = generateCustomProfilesPanel();

    await mutateProfiles((data) => {

      data.profiles["exportGamma"] = { extends: "default" };
    });

    const profilePanel = generateCustomProfilesPanel();
    const placedRow = "document.querySelector('#channels-subtab-custom-profiles [data-profile-key=\"exportGamma\"]') !== null";

    assert.equal(hiddenOf(ctx, PROFILE_EXPORT_BUTTON_ID), true, "precondition: the page renders Export hidden with no profile");
    assert.ok(profilePanel.includes("id=\"export-modal\"") && !emptyPanel.includes("id=\"export-modal\""), "precondition: the export dialog comes with a profile");

    await seedProfileWizardEdit(ctx, { domains: [], key: "exportGamma", profile: { extends: "default" } });
    installFetchSpy(ctx, { key: "exportGamma", message: "Saved.", panelHtml: profilePanel, success: true });
    ctx.evaluate("window.harnessExports.saveProfile(false)");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(placedRow), true, "precondition: the save placed its panel, which lists the profile");
    assert.equal(hiddenOf(ctx, PROFILE_EXPORT_BUTTON_ID), false, "the save's panel holds a profile, so Export shows");

    installFetchSpy(ctx, { key: "exportGamma", message: "Deleted.", panelHtml: emptyPanel, success: true });
    ctx.evaluate("window.harnessExports.deleteUserProfile('exportGamma')");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate(placedRow), false, "precondition: the delete placed its panel, which lists none");
    assert.equal(hiddenOf(ctx, PROFILE_EXPORT_BUTTON_ID), true, "the delete's panel holds none, so Export hides");
  });

  test("toggleExportAll cascades the master checkbox state to every .export-profile-cb", async () => {

    /* The master "select all" checkbox toggles every per-profile checkbox in the export list. We seed three checkboxes in mixed states, fire toggleExportAll
     * with a master that is checked=true, and assert all three end checked. Then flip the master and assert all three uncheck.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"export-profile-cb\" id=\"epc-1\" checked>' + " +
      "'<input type=\"checkbox\" class=\"export-profile-cb\" id=\"epc-2\">' + " +
      "'<input type=\"checkbox\" class=\"export-profile-cb\" id=\"epc-3\" checked>' + " +
      "'<input type=\"checkbox\" id=\"epc-master\">');"
    );

    ctx.evaluate("const m = document.getElementById('epc-master'); m.checked = true; window.harnessExports.toggleExportAll(m);");

    assert.equal((ctx.document.getElementById("epc-1") as unknown as { checked: boolean }).checked, true);
    assert.equal((ctx.document.getElementById("epc-2") as unknown as { checked: boolean }).checked, true);
    assert.equal((ctx.document.getElementById("epc-3") as unknown as { checked: boolean }).checked, true);

    ctx.evaluate("const m2 = document.getElementById('epc-master'); m2.checked = false; window.harnessExports.toggleExportAll(m2);");

    assert.equal((ctx.document.getElementById("epc-1") as unknown as { checked: boolean }).checked, false);
    assert.equal((ctx.document.getElementById("epc-2") as unknown as { checked: boolean }).checked, false);
    assert.equal((ctx.document.getElementById("epc-3") as unknown as { checked: boolean }).checked, false);
  });

  test("executeExport without selected profiles shows an error toast and does not navigate", async () => {

    /* The handler bails when zero profiles are checked. We seed an empty-selection state, capture the assignment to window.location.href via a setter spy, and
     * confirm both: (a) no navigation, (b) an error toast appeared.
     */
    await using ctx = await setupChannelsRuntime();

    /* Set up an empty .export-profile-cb:checked selection (no checked elements at all) and a placeholder include-channels checkbox so the executor's DOM lookups
     * don't throw on the missing element.
     */
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<input type=\"checkbox\" class=\"export-profile-cb\">');" +
      "if(!document.getElementById('export-include-channels')) {" +
      "  document.body.insertAdjacentHTML('beforeend', '<input type=\"checkbox\" id=\"export-include-channels\">');" +
      "}"
    );

    /* Capture location.href assignments. happy-dom's location is a settable property; setting it does not navigate but does change the value. We snapshot before
     * and after to confirm nothing was assigned.
     */
    const before = ctx.evaluate("window.location.href") as string;

    ctx.evaluate("window.harnessExports.executeExport()");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.location.href"), before, "executeExport must not navigate when no profiles are checked");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "an error toast should appear");
    assert.match(toast.textContent, /Select at least one profile/);
  });
});

describe("channels/browse: openBrowseModal", () => {

  test("opens the browse-modal and renders content (either a service grid for multi-service or the discovery spinner for single-service)", async () => {

    /* openBrowseModal reads embedded service data from the #browse-services-data script tag, applies the service list the Services tab records, and opens the
     * wizard. We confirm the modal is visible and that browse-content is non-empty. We do not assert specific service tags or grid count because the embedded
     * data depends on the production provider registry which evolves over time.
     */
    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openBrowseModal()");

    assert.equal(dialogOpen(ctx, "browse-modal"), true);
    assert.notEqual(ctx.evaluate("(document.getElementById('browse-content').innerHTML || '').length"), 0,
      "browse-content must be populated by the open call (either picker grid or step-2 spinner)");
  });

  test("draws the server builder's free badge once, on the free channel's metadata, and none on a channel without a tier", async () => {

    /* The browse view renders in the browser from the provider's discovery, so the free badge reaches it from the server's builder, which the Browse module imports.
     * The discovery stub answers one free channel and one with no tier, and the rendered list must carry the builder's badge exactly once, inside the free
     * channel's metadata span.
     */
    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "FREE1", name: "Free One", tier: "free" }, { channelSelector: "PAID1", name: "Paid One" } ]);

    const badge = generateBadge("Free", { variant: "flag" });
    const content = ctx.document.getElementById("browse-content")?.innerHTML ?? "";
    const freeMeta = ctx.evaluate("document.querySelector('.browse-channel-cb[data-selector=\"FREE1\"]').closest('label')" +
      ".querySelector('.browse-channel-meta').innerHTML") as string;
    const paidMeta = ctx.evaluate("document.querySelector('.browse-channel-cb[data-selector=\"PAID1\"]').closest('label')" +
      ".querySelector('.browse-channel-meta').innerHTML") as string;

    assert.equal(content.split(badge).length - 1, 1, "the browse list carries the builder's free badge exactly once");
    assert.ok(freeMeta.includes(badge), "the badge sits in the free channel's metadata");
    assert.equal(paidMeta.includes("badge"), false, "a channel without a tier carries no badge");
  });

  test("the search box finds a name the guide writes with a curly apostrophe from one typed with a straight one", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "KIM", name: "Kim’s Corner" }, { channelSelector: "ZULU", name: "Zulu" } ]);

    ctx.evaluate("const search = document.getElementById('browse-search'); search.value = 'KIM\\'S'; search.dispatchEvent(new Event('input'));");

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.browse-channel-item')).map((row) => row.hidden)"), [ false, true ],
      "the matching row stays shown and the other hides");
  });

  /**
   * The source text naming one of Browse's step markers.
   * @param step - The marker's step.
   * @returns The expression.
   */
  const browseMarker = (step: number): string => "document.querySelector('#browse-modal .wizard-step[data-step=\"" + String(step) + "\"]')";

  /**
   * The source text naming Browse's first service card.
   */
  const firstCard = "document.querySelector('#browse-content .wizard-provider-card')";

  test("the service cards are buttons, and Browse opens with the focus on its first card", async () => {

    await using ctx = await setupChannelsRuntime({ beforeScripts: keepTwoBrowseServices });

    showChannelsPanel(ctx);
    ctx.evaluate("window.harnessExports.openBrowseModal();");

    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#browse-content .wizard-provider-card')).map((card) => card.tagName + ' ' + card.type)"),
      [ "BUTTON button", "BUTTON button" ], "each card is a button of type button");
    assert.equal(ctx.evaluate("document.activeElement === " + firstCard), true, "the first card holds the focus");
  });

  test("with more than one service, Back from the channel list and a press on the first step's marker each leave the second marker unpressable", async () => {

    await using ctx = await setupChannelsRuntime({ beforeScripts: keepTwoBrowseServices });

    const cardCount = (): unknown => ctx.evaluate("document.querySelectorAll('#browse-content .wizard-provider-card').length");

    // The second marker's own handler, called past its disabled state, turns away at the controller's guard, so the picker stays drawn.
    const assertSecondStepForgotten = async (way: string): Promise<void> => {

      assert.equal(ctx.evaluate(browseMarker(2) + ".disabled"), true, "the second step's marker is disabled after " + way);

      ctx.evaluate(browseMarker(2) + ".onclick();");
      await ctx.flushAsync();

      assert.equal(cardCount(), 2, "and its press leaves the picker drawn after " + way);
    };

    showChannelsPanel(ctx);
    await openBrowseAndSelectFirstService(ctx, [{ channelSelector: "ONE", name: "One" }]);

    assert.equal(cardCount(), 0, "precondition: the pick draws the channel list");

    ctx.evaluate("document.getElementById('browse-back').click();");
    await assertSecondStepForgotten("Back");

    ctx.evaluate(firstCard + ".click();");
    await ctx.flushAsync();
    ctx.evaluate(browseMarker(1) + ".click();");
    await assertSecondStepForgotten("a press on the first marker");
  });

  test("a picked card lands on its channel list's first control once the list loads, and Back and the first step's marker each land on the first card", async () => {

    await using ctx = await setupChannelsRuntime({ beforeScripts: keepTwoBrowseServices });

    showChannelsPanel(ctx);
    await openBrowseAndSelectFirstService(ctx, [{ channelSelector: "ONE", name: "One" }]);

    assert.equal(ctx.evaluate("document.activeElement.id"), "browse-select-all-cb", "the list's first control holds the focus");

    ctx.evaluate("document.getElementById('browse-back').focus(); document.getElementById('browse-back').click();");

    assert.equal(ctx.evaluate("document.activeElement === " + firstCard), true, "Back, hidden on the picker, hands the focus to the first card");

    ctx.evaluate(firstCard + ".click();");
    await ctx.flushAsync();
    ctx.evaluate(browseMarker(1) + ".focus(); " + browseMarker(1) + ".click();");

    assert.equal(ctx.evaluate("document.activeElement === " + firstCard), true, "the marker, current and disabled once pressed, hands the focus to the first card");
  });

  test("a picked card whose service needs a login lands on the login card's Log in", async () => {

    await using ctx = await setupChannelsRuntime({ beforeScripts: keepTwoBrowseServices });

    showChannelsPanel(ctx);
    await openBrowseAndSelectFirstService(ctx, [], { "X-PrismCast-Login": "needed" });

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#browse-content .btn-primary')"), true, "the card's Log in holds the focus");
  });

  test("a login box served above Browse keeps its focus as the login card draws again beneath it", async () => {

    await using ctx = await setupChannelsRuntime({ beforeScripts: keepTwoBrowseServices });

    showChannelsPanel(ctx);
    await openBrowseAndSelectFirstService(ctx, [], { "X-PrismCast-Login": "needed" });
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('login-modal'), { opener: document.querySelector('#browse-content .btn-primary') });");

    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "precondition: the box holds the focus");

    ctx.evaluate("window.harnessExports.updateBrowseLoginCard(" + JSON.stringify(renderLoginCheck({ service: ctx.evaluate("window.__harnessClickedSlug") as string,
      state: "loggedOut" })) + ");");

    assert.match(ctx.evaluate("document.querySelector('#browse-content .wizard-empty-title').textContent") as string, / needs a login\.$/,
      "precondition: the card draws again");
    assert.equal(ctx.evaluate("document.getElementById('login-modal').contains(document.activeElement)"), true, "the box keeps the focus");
  });
});

describe("the X of Browse Channels and of the profile wizard: Discard Changes? over unsaved work", () => {

  /* The X asks Discard Changes? in the page's question dialog while the dialog holds work its close would lose, closes at once while it holds none, and closes on
   * Discard. Cancel closes at once whatever the dialog holds, since its word says it discards. Escape presses the X, as the dialog kit's own rows hold.
   */
  const press = (ctx: DisposableDomTestContext, modal: string, control: string): void => {

    ctx.evaluate("document.querySelector('#" + modal + " " + control + "').click();");
  };

  test("Browse asks over a box that asks for a change, closes at once over none, and Cancel closes at once", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "ONE", name: "Channel One" }, { channelSelector: "TWO", name: "Channel Two" } ]);

    const label = ctx.evaluate("(() => { const services = JSON.parse(document.getElementById('browse-services-data').textContent); " +
      "const slug = window.__harnessClickedSlug; return (slug ? services.find((service) => service.slug === slug) : services[0]).label; })()") as string;
    const checkFirst = (): void => {

      ctx.evaluate("(() => { const box = document.querySelector('.browse-channel-cb'); box.click(); })();");
    };

    assert.equal(dialogOpen(ctx, "browse-modal"), true, "precondition: Browse shows the service's channels");

    press(ctx, "browse-modal", ".wizard-close");

    assert.deepEqual([ dialogOpen(ctx, "browse-modal"), readQuestion(ctx).open ], [ false, false ], "the X closes Browse at once while no box asks for a change");

    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "ONE", name: "Channel One" }, { channelSelector: "TWO", name: "Channel Two" } ]);
    checkFirst();
    press(ctx, "browse-modal", ".wizard-close");

    assert.deepEqual(readQuestion(ctx), { act: "Discard", open: true, sentence: "Your changes to " + label + "'s channels have not been applied.",
      title: "Discard Changes?", wayOut: "Keep Editing" }, "the X asks first while a box asks for a change");
    assert.equal(dialogOpen(ctx, "browse-modal"), true, "and Browse stays open beneath the question");

    await answerQuestion(ctx, "act");

    assert.equal(dialogOpen(ctx, "browse-modal"), false, "Discard closes Browse");

    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "ONE", name: "Channel One" }, { channelSelector: "TWO", name: "Channel Two" } ]);
    checkFirst();
    press(ctx, "browse-modal", "[data-wizard-role=\"close\"]");

    assert.deepEqual([ dialogOpen(ctx, "browse-modal"), readQuestion(ctx).open ], [ false, false ], "Cancel closes Browse at once over a change");

    // A box checked and then hidden by the filter still asks for its change, so the X asks over it.
    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "ONE", name: "Channel One" }, { channelSelector: "TWO", name: "Channel Two" } ]);
    checkFirst();
    ctx.evaluate("(() => { const input = document.getElementById('browse-search'); input.value = 'two'; " +
      "input.dispatchEvent(new Event('input', { bubbles: true })); })();");

    assert.equal(ctx.evaluate("document.querySelector('.browse-channel-cb').closest('.browse-channel-item').hidden"), true,
      "precondition: the filter hides the checked box's row");

    press(ctx, "browse-modal", ".wizard-close");

    assert.deepEqual([ dialogOpen(ctx, "browse-modal"), readQuestion(ctx).open ], [ true, true ], "the X asks over the hidden box's change");
  });

  test("the profile wizard asks over a profile a save would write differently, closes at once over one it would not, and Cancel closes at once", async () => {

    await using ctx = await setupChannelsRuntime();

    const typeName = (name: string): void => {

      ctx.evaluate("(() => { const input = document.getElementById('wizard-profile-name'); input.value = " + JSON.stringify(name) + "; " +
        "input.dispatchEvent(new Event('input', { bubbles: true })); })();");
    };

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openWizard()");
    typeName("Typed");
    typeName("");
    press(ctx, "wizard-modal", ".wizard-close");

    assert.deepEqual([ dialogOpen(ctx, "wizard-modal"), readQuestion(ctx).open ], [ false, false ],
      "the X closes the wizard at once over a name typed and cleared, which a save writes as it opened");

    ctx.evaluate("window.harnessExports.openWizard()");
    typeName("Test Profile");
    press(ctx, "wizard-modal", ".wizard-close");

    assert.deepEqual(readQuestion(ctx), { act: "Discard", open: true, sentence: "Your new profile has not been saved.", title: "Discard Changes?",
      wayOut: "Keep Editing" }, "the X asks first over a typed name");
    assert.equal(dialogOpen(ctx, "wizard-modal"), true, "and the wizard stays open beneath the question");

    await answerQuestion(ctx, "act");

    assert.equal(dialogOpen(ctx, "wizard-modal"), false, "Discard closes the wizard");

    ctx.evaluate("window.harnessExports.openWizard()");
    typeName("Test Profile");
    press(ctx, "wizard-modal", "[data-wizard-role=\"close\"]");

    assert.deepEqual([ dialogOpen(ctx, "wizard-modal"), readQuestion(ctx).open ], [ false, false ], "Cancel closes the wizard at once over a typed name");
  });
});

/* The services route marks an answer for a service that needs a login with the X-PrismCast-Login header, and the browse view renders an empty answer carrying it
 * as a login card: the service's name with "needs a login.", a Log in button carrying the login alert's own action and the service, and a Check again button
 * that reads the guide anyway. An empty answer without the header keeps the "No channels found." text. Each row reads the service the stub was asked for off
 * the URL it recorded, and the service's label off the browse view's embedded service data.
 *
 * While the card shows, the service's login check drives it through updateBrowseLoginCard, the hook the status display's loginCheck handler hands each
 * view to, and its snapshot reconcile word that a check whose Checking the page held ended while the page was away: Checking replaces the card with the
 * check's own text, a confirmed login or an ended check reads the channels without a refresh, and any other verdict puts the card back. The rows hand the hook
 * the server's own renders of the check's views, as that handler does, and an update for another service, or one after the window closed or went back to the
 * service picker, changes nothing. Every render of the window's content but the card and its Checking clears the card's record, so a read that answers after
 * another read drew the card leaves the service's next Checking off what it drew.
 */
describe("channels/browse: the browse view's login card", () => {

  /**
   * Reads the service the first discovery request asked for, and that service's label as the browse view's embedded data names it.
   * @param ctx - The DOM context, after openBrowseAndSelectFirstService.
   * @returns The service's slug and label.
   */
  function browsedService(ctx: DisposableDomTestContext): { label: string; slug: string } {

    const urls = ctx.evaluateJson("window.harnessBrowseUrls") as string[];
    const slug = decodeURIComponent((urls[0] ?? "").split("/")[2] ?? "");
    const services = ctx.evaluateJson("JSON.parse(document.getElementById('browse-services-data').textContent)") as { label: string; slug: string }[];

    return { label: services.find((service) => service.slug === slug)?.label ?? "", slug };
  }

  /**
   * Reads the browse view's content as markup.
   * @param ctx - The DOM context.
   * @returns The content's markup.
   */
  function browseContent(ctx: DisposableDomTestContext): string {

    return ctx.document.getElementById("browse-content")?.innerHTML ?? "";
  }

  /**
   * Opens the browse view on the first service's login card.
   * @param ctx - The DOM context.
   * @returns The card's service, its slug and label, and the card's markup as first rendered.
   */
  async function openLoginCard(ctx: DisposableDomTestContext): Promise<{ card: string; label: string; slug: string }> {

    await openBrowseAndSelectFirstService(ctx, [], { "X-PrismCast-Login": "needed" });

    const service = browsedService(ctx);

    assert.equal(ctx.evaluate("document.querySelector('#browse-content .wizard-empty-title').textContent"), service.label + " needs a login.",
      "precondition: the browse view shows the service's login card");

    return { ...service, card: browseContent(ctx) };
  }

  /**
   * Hands the browse view an update of a login check through the hook the status display calls.
   * @param ctx - The DOM context.
   * @param update - One of the check's views, or word that the check ended.
   */
  function sendLoginCheck(ctx: DisposableDomTestContext, update: BrowseLoginCardUpdate): void {

    ctx.evaluate("window.harnessExports.updateBrowseLoginCard(" + JSON.stringify(update) + ");");
  }

  /**
   * Lists the updates a service's login check can hand the card, the Checking first: each view the check sends, then word that the check ended.
   * @param slug - The checked service's slug.
   * @returns The updates, in the order a row hands them over.
   */
  function loginCardUpdates(slug: string): BrowseLoginCardUpdate[] {

    return [ ...([ "checking", "confirmed", "loggedOut" ] as const).map((state) => renderLoginCheck({ service: slug, state })), { service: slug, state: "ended" } ];
  }

  /**
   * Reads a service the browse view offers besides the given one.
   * @param ctx - The DOM context.
   * @param slug - The service to pass over.
   * @returns Another service's slug, or the empty string when the view offers no other.
   */
  function anotherService(ctx: DisposableDomTestContext, slug: string): string {

    const services = ctx.evaluateJson("JSON.parse(document.getElementById('browse-services-data').textContent)") as { slug: string }[];

    return services.find((service) => service.slug !== slug)?.slug ?? "";
  }

  /**
   * Hands the card each update in turn and reads the window once each has settled, so an update that reached the window fails the row on what it drew, before
   * any later update could fail it some other way. An update that reached a closed window's card throws on the label the reset state lacks, so the hand-off
   * itself is asserted not to throw, and that failure reads as the row's own.
   * @param ctx - The DOM context.
   * @param options - content, the window's markup every update must leave standing; slug, the card's service, whose one read every update must leave the only
   *   one; updates, the updates in the order they are handed over; and what, the name of what the content shows, for the assertion messages.
   */
  async function assertUpdatesChangeNothing(ctx: DisposableDomTestContext, options: {
    readonly content: string;
    readonly slug: string;
    readonly updates: readonly BrowseLoginCardUpdate[];
    readonly what: string;
  }): Promise<void> {

    for(const update of options.updates) {

      assert.doesNotThrow(() => sendLoginCheck(ctx, update), "the " + update.state + " update reaches nothing that throws");
      // eslint-disable-next-line no-await-in-loop -- each update settles before the window is read, as the status display hands them over one at a time.
      await ctx.flushAsync();

      assert.equal(browseContent(ctx), options.content, options.what + " stands as it was after the " + update.state + " update");
      assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), ["/services/" + encodeURIComponent(options.slug) + "/channels?lineup=true"],
        "and the " + update.state + " update made no read");
    }
  }

  test("an empty answer carrying the login header renders the service's login card with Log in and Check again", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, [], { "X-PrismCast-Login": "needed" });

    const { label, slug } = browsedService(ctx);
    const title = ctx.evaluate("document.querySelector('#browse-content .wizard-empty-title').textContent") as string;
    const logIn = ctx.evaluateJson("(() => { const b = document.querySelector('#browse-content .btn-primary'); return { action: b.getAttribute('data-click-action'), " +
      "service: b.getAttribute('data-service'), text: b.textContent }; })()") as { action: string; service: string; text: string };
    const checkAgain = ctx.evaluateJson("(() => { const b = document.querySelector('#browse-content .btn-secondary'); " +
      "return { action: b.getAttribute('data-click-action'), text: b.textContent }; })()") as { action: string; text: string };

    assert.ok(label.length > 0, "precondition: the browsed service has a label");
    assert.equal(title, label + " needs a login.", "the card names the service that needs a login");
    assert.deepEqual(logIn, { action: ACTIONS.startServiceLogin, service: slug, text: "Log in" }, "Log in opens the login alert's own login for the service");
    assert.deepEqual(checkAgain, { action: ACTIONS.checkBrowseAgain, text: "Check again" }, "Check again carries its registered action");
    assert.ok(!(ctx.document.getElementById("browse-content")?.innerHTML ?? "").includes("No channels found."), "and the empty-list text is not shown");
  });

  test("a channel list carrying the login header renders the list and no login card", async () => {

    await using ctx = await setupChannelsRuntime();

    // A service whose guide lists channels while signed out answers the channels it read beside the login header.
    await openBrowseAndSelectFirstService(ctx, [{ channelSelector: "FREE1", name: "Free One" }], { "X-PrismCast-Login": "needed" });

    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"FREE1\"]"), "the channel list renders the channels the read answered");
    assert.equal(ctx.document.querySelector("#browse-content .wizard-empty-title") !== null, false, "and no login card shows beside it");
  });

  test("Check again reads the guide again with refresh=true and renders what that read answers", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, [], { "X-PrismCast-Login": "needed" });

    // The read Check again makes finds the login completed: it answers a channel and no login header.
    ctx.evaluate("window.fetch = (url) => { window.harnessBrowseUrls.push(url); return Promise.resolve({ headers: { get: () => null }, " +
      "json: () => Promise.resolve([{ channelSelector: 'AGAIN1', name: 'Again One' }]), ok: true }); };");
    ctx.evaluate("document.querySelector('#browse-content [data-click-action=\"" + ACTIONS.checkBrowseAgain + "\"]').click();");
    await ctx.flushAsync();

    const { slug } = browsedService(ctx);
    const urls = ctx.evaluateJson("window.harnessBrowseUrls") as string[];

    assert.deepEqual(urls, [ "/services/" + encodeURIComponent(slug) + "/channels?lineup=true",
      "/services/" + encodeURIComponent(slug) + "/channels?lineup=true&refresh=true" ], "Check again asked for the same service's channels with refresh=true");
    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"AGAIN1\"]"), "and the channel list renders the channels the read answered");
  });

  test("an empty answer without the login header renders No channels found.", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx);

    const content = ctx.document.getElementById("browse-content")?.innerHTML ?? "";

    assert.ok(content.includes("No channels found."), "the empty-list text is shown");
    assert.ok(!content.includes("needs a login."), "and no login card");
    assert.equal(ctx.document.querySelector("#browse-content [data-click-action=\"" + ACTIONS.checkBrowseAgain + "\"]") !== null, false, "with no Check again button");
  });

  test("a login check arriving over the status stream reaches the card, its Checking replacing the card with the check's text", async () => {

    // The page's status display hands each login check view the stream delivers to the card's hook, so the row sends the view as the server's stream event.
    await using ctx = await setupChannelsRuntime();
    const { slug } = await openLoginCard(ctx);
    const checking = renderLoginCheck({ service: slug, state: "checking" });

    ctx.evaluate("window.harnessDispatch('loginCheck', " + JSON.stringify(checking) + ");");

    assert.equal(ctx.evaluate("document.querySelector('#browse-content .wizard-spinner')?.textContent"), checking.message, "the spinner holds the check's text");
  });

  test("a Checking view for the card's service replaces the card with the check's text, with no Log in or Check again button", async () => {

    await using ctx = await setupChannelsRuntime();
    const { slug } = await openLoginCard(ctx);
    const checking = renderLoginCheck({ service: slug, state: "checking" });

    sendLoginCheck(ctx, checking);

    assert.equal(ctx.evaluate("document.querySelector('#browse-content .wizard-spinner').textContent"), checking.message, "the spinner holds the check's text");
    assert.equal(ctx.document.querySelector("#browse-content [data-click-action=\"" + ACTIONS.startServiceLogin + "\"]") !== null, false, "with no Log in button");
    assert.equal(ctx.document.querySelector("#browse-content [data-click-action=\"" + ACTIONS.checkBrowseAgain + "\"]") !== null, false, "and no Check again button");

    sendLoginCheck(ctx, { ...checking, message: "<b>Checking</b> & waiting" });

    assert.equal(ctx.evaluate("document.querySelector('#browse-content .wizard-spinner').textContent"), "<b>Checking</b> & waiting",
      "a message carrying markup shows as its text");
    assert.equal(ctx.document.querySelector("#browse-content .wizard-spinner b") !== null, false, "and draws no element");
  });

  test("a confirmed view for the card's service reads the channels without refresh=true and renders the list", async () => {

    await using ctx = await setupChannelsRuntime();
    const { slug } = await openLoginCard(ctx);

    // The read the confirmed login makes answers a channel and no login header, as the server answers once the check has read the guide.
    ctx.evaluate("window.fetch = (url) => { window.harnessBrowseUrls.push(url); return Promise.resolve({ headers: { get: () => null }, " +
      "json: () => Promise.resolve([{ channelSelector: 'CONFIRMED1', name: 'Confirmed One' }]), ok: true }); };");
    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));
    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "confirmed" }));
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), [ "/services/" + encodeURIComponent(slug) + "/channels?lineup=true",
      "/services/" + encodeURIComponent(slug) + "/channels?lineup=true" ], "the confirmed login asked for the service's channels without refresh=true");
    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"CONFIRMED1\"]"), "and the channel list renders the channels the read answered");

    // The read that drew the list took the card's place, so a later view of the service's login check leaves the list standing.
    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "loggedOut" }));
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"CONFIRMED1\"]"), "a later view of the service's check leaves the list standing");
  });

  for(const state of [ "loggedOut", "unconfirmed" ] as const) {

    test("a check's " + state + " verdict for the card's service puts the card back as it was, with no read", async () => {

      await using ctx = await setupChannelsRuntime();
      const { card, slug } = await openLoginCard(ctx);

      sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));

      assert.notEqual(browseContent(ctx), card, "precondition: the Checking view shows in the card's place");

      sendLoginCheck(ctx, renderLoginCheck({ service: slug, state }));
      await ctx.flushAsync();

      assert.equal(browseContent(ctx), card, "the card shows again as it first rendered");
      assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), ["/services/" + encodeURIComponent(slug) + "/channels?lineup=true"],
        "and no read is made");
    });
  }

  test("an ended check for the card's service reads the channels without refresh=true, and a Checking landing during the read leaves the window to it", async () => {

    await using ctx = await setupChannelsRuntime();
    const { slug } = await openLoginCard(ctx);

    // The read the ended check makes is held until a new check's Checking has landed, then answers a channel and no login header, as the server answers once
    // a check it confirmed has read the guide.
    ctx.evaluate("window.fetch = (url) => { window.harnessBrowseUrls.push(url); const read = Promise.withResolvers(); " +
      "window.harnessReleaseRead = () => read.resolve({ headers: { get: () => null }, json: () => Promise.resolve([{ channelSelector: 'ENDED1', " +
      "name: 'Ended One' }]), ok: true }); return read.promise; };");
    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));
    sendLoginCheck(ctx, { service: slug, state: "ended" });

    const reading = browseContent(ctx);

    assert.ok(reading.includes("Discovering channels from"), "precondition: the ended check's read shows its spinner");

    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));

    assert.equal(browseContent(ctx), reading, "a Checking landing while the read runs leaves the window to the read");

    ctx.evaluate("window.harnessReleaseRead();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), [ "/services/" + encodeURIComponent(slug) + "/channels?lineup=true",
      "/services/" + encodeURIComponent(slug) + "/channels?lineup=true" ], "the ended check asked for the service's channels without refresh=true");
    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"ENDED1\"]"), "and the channel list renders the channels the read answered");
  });

  test("an ended check for the card's service reads the channels without refresh=true and draws the card again on a login-header answer", async () => {

    await using ctx = await setupChannelsRuntime();

    // The discovery stub openLoginCard installs answers every read empty with the login header, as the server answers a service whose check found no login.
    const { card, slug } = await openLoginCard(ctx);

    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));

    assert.notEqual(browseContent(ctx), card, "precondition: the Checking view shows in the card's place");

    sendLoginCheck(ctx, { service: slug, state: "ended" });
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), [ "/services/" + encodeURIComponent(slug) + "/channels?lineup=true",
      "/services/" + encodeURIComponent(slug) + "/channels?lineup=true" ], "the ended check asked for the service's channels without refresh=true");
    assert.equal(browseContent(ctx), card, "and the card the server's answer calls for shows as it first rendered");

    sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));

    assert.notEqual(browseContent(ctx), card, "and it follows the service's next check, as the first card did");
  });

  test("an update for another service changes nothing", async () => {

    await using ctx = await setupChannelsRuntime();
    const { card, slug } = await openLoginCard(ctx);
    const other = anotherService(ctx, slug);

    assert.ok(other.length > 0, "precondition: the browse view offers another service");

    await assertUpdatesChangeNothing(ctx, { content: card, slug, updates: loginCardUpdates(other), what: "the card" });
  });

  test("an update after the window closed changes nothing", async () => {

    await using ctx = await setupChannelsRuntime();
    const { card, slug } = await openLoginCard(ctx);

    ctx.evaluate("document.querySelector('#browse-modal .wizard-close').click();");

    assert.equal(dialogOpen(ctx, "browse-modal"), false, "precondition: the window closed");

    await assertUpdatesChangeNothing(ctx, { content: card, slug, updates: loginCardUpdates(slug), what: "the closed window's content" });
  });

  test("an update after the window went back to the service picker changes nothing", async () => {

    await using ctx = await setupChannelsRuntime();
    const { slug } = await openLoginCard(ctx);

    ctx.evaluate("document.querySelector('#browse-modal [data-wizard-role=\"back\"]').click();");

    assert.ok(ctx.document.querySelector("#browse-content .wizard-provider-card"), "precondition: the window shows the service picker");

    await assertUpdatesChangeNothing(ctx, { content: browseContent(ctx), slug, updates: loginCardUpdates(slug), what: "the service picker" });
  });

  /* Reads of the card's service overlap when the user goes back and picks the service again while its first read runs. The first answers that the service
   * needs a login and draws the card, and the later one draws its own answer over it, which clears the card's record, so the service's next Checking leaves
   * that answer standing. Each row holds the reads and releases them in that order, one row for each answer the later read can draw.
   */
  const LATER_ANSWERS = [
    { answer: "{ headers: { get: () => null }, json: () => Promise.resolve([{ channelSelector: 'LATER1', name: 'Later One' }]), ok: true }",
      drawn: "data-selector=\"LATER1\"", name: "channel list" },
    { answer: "{ headers: { get: () => null }, json: () => Promise.resolve([]), ok: true }", drawn: "No channels found.", name: "empty list" },
    { answer: "{ headers: { get: () => null }, json: () => Promise.resolve({ error: 'The guide could not be read.' }), ok: false }",
      drawn: "Could not discover channels.", name: "error" }
  ];

  for(const { answer, drawn, name } of LATER_ANSWERS) {

    test("overlapping reads of the card's service leave the " + name + " the later read drew standing under the service's next Checking", async () => {

      await using ctx = await setupChannelsRuntime();

      ctx.evaluate("window.harnessReads = []; window.fetch = () => { const read = Promise.withResolvers(); window.harnessReads.push(read); return read.promise; };");
      ctx.evaluate("window.harnessExports.openBrowseModal()");

      const slug = ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card').getAttribute('data-slug')") as string;

      ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + slug + "\"]').click();");
      await ctx.flushAsync();
      ctx.evaluate("document.querySelector('#browse-modal [data-wizard-role=\"back\"]').click();");
      ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + slug + "\"]').click();");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("window.harnessReads.length"), 2, "precondition: the service's first read is still in flight as its second starts");

      ctx.evaluate("window.harnessReads[0].resolve({ headers: { get: (name) => (name.toLowerCase() === 'x-prismcast-login') ? 'needed' : null }, " +
        "json: () => Promise.resolve([]), ok: true });");
      await ctx.flushAsync();

      assert.ok(browseContent(ctx).includes("needs a login."), "precondition: the first read draws the login card");

      ctx.evaluate("window.harnessReads[1].resolve(" + answer + ");");
      await ctx.flushAsync();

      const later = browseContent(ctx);

      assert.ok(later.includes(drawn), "precondition: the later read draws the " + name);

      sendLoginCheck(ctx, renderLoginCheck({ service: slug, state: "checking" }));

      assert.equal(browseContent(ctx), later, "the service's next Checking leaves the " + name + " standing");
    });
  }

  /* The user picks a service, goes back and picks another while the first service's read runs. The second read answers that its service needs a login and
   * draws the card, and the first read then fails. The stale-answer check drops that failure before it reaches the card's record, so the card still follows
   * its own service's login check...a failure that cleared the record would leave the card on its login prompt after a login that worked.
   */
  test("a failed read of a service the user left, landing after another service drew its login card, leaves that card following its service's check", async () => {

    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("window.harnessReads = []; window.fetch = () => { const read = Promise.withResolvers(); window.harnessReads.push(read); return read.promise; };");
    ctx.evaluate("window.harnessExports.openBrowseModal()");

    const [ first, second ] = ctx.evaluateJson("Array.from(document.querySelectorAll('#browse-content .wizard-provider-card'), " +
      "(card) => card.getAttribute('data-slug'))") as string[];

    assert.ok(first && second && (first !== second), "precondition: the service picker offers a second service to switch to");

    ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + first + "\"]').click();");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#browse-modal [data-wizard-role=\"back\"]').click();");
    ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + second + "\"]').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessReads.length"), 2, "precondition: the first service's read is still in flight as the second's starts");

    ctx.evaluate("window.harnessReads[1].resolve({ headers: { get: (name) => (name.toLowerCase() === 'x-prismcast-login') ? 'needed' : null }, " +
      "json: () => Promise.resolve([]), ok: true });");
    await ctx.flushAsync();

    const card = browseContent(ctx);

    assert.ok(card.includes("needs a login."), "precondition: the second service's read draws its login card");

    ctx.evaluate("window.harnessReads[0].reject(new Error('The guide could not be read.'));");
    await ctx.flushAsync();

    assert.equal(browseContent(ctx), card, "precondition: the first service's late failure is dropped");

    const checking = renderLoginCheck({ service: second, state: "checking" });

    sendLoginCheck(ctx, checking);

    assert.equal(ctx.document.querySelector("#browse-content .wizard-spinner")?.textContent, checking.message, "the second service's Checking still reaches its card");
  });
});

describe("channels/browse: the browse view's service switch", () => {

  test("an answer that lands after another service was picked is dropped, so the view shows the answer for the service picked last", async () => {

    /* The first service's discovery is held while the user goes back and picks a second service, whose answer lands at once and renders its list. The first
     * answer is released only then, so the view reads the service picked last only when loadBrowseChannels drops an answer whose service is not the one
     * selected. Each service answers a channel whose selector names the service.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "window.harnessBrowseUrls = []; " +
      "window.fetch = (url) => { " +
      "  window.harnessBrowseUrls.push(url); " +
      "  const slug = decodeURIComponent(url.split('/')[2]); " +
      "  const answer = { headers: { get: () => null }, json: () => Promise.resolve([{ channelSelector: 'CH-' + slug, name: slug + ' channel' }]), ok: true }; " +
      "  if(window.harnessBrowseUrls.length > 1) { return Promise.resolve(answer); } " +
      "  const held = Promise.withResolvers(); " +
      "  window.harnessReleaseFirst = () => held.resolve(answer); " +
      "  return held.promise; " +
      "};"
    );
    ctx.evaluate("window.harnessExports.openBrowseModal()");

    const [ first, second ] = ctx.evaluateJson("Array.from(document.querySelectorAll('#browse-content .wizard-provider-card'), " +
      "(card) => card.getAttribute('data-slug'))") as string[];

    assert.ok(first && second && (first !== second), "precondition: the service picker offers a second service to switch to");

    ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + first + "\"]').click();");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#browse-modal [data-wizard-role=\"back\"]').click();");
    ctx.evaluate("document.querySelector('#browse-content .wizard-provider-card[data-slug=\"" + second + "\"]').click();");
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"CH-" + second + "\"]"), "precondition: the second service's answer renders its list");

    ctx.evaluate("window.harnessReleaseFirst();");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessBrowseUrls"), [ "/services/" + encodeURIComponent(first) + "/channels?lineup=true",
      "/services/" + encodeURIComponent(second) + "/channels?lineup=true" ], "each pick asked for its own service's channels");
    assert.ok(ctx.document.querySelector(".browse-channel-cb[data-selector=\"CH-" + second + "\"]"), "the view still shows the second service's channels");
    assert.equal(ctx.document.querySelector(".browse-channel-cb[data-selector=\"CH-" + first + "\"]") !== null, false, "and the first service's late answer is dropped");
  });
});

describe("channels/browse: submitBrowseChannels", () => {

  test("collects 'add' entries from new+checked checkboxes and POSTs to /config/channels/modify with the right serviceSlug", async () => {

    /* The browse modal collects categorized actions (add/enable/switch/remove) into a single POST. This test asserts the 'add' action: a new channel (data-original=
     * 'new') that's checked must surface as { action: 'add', name, channelSelector, ... } in the request body, with serviceSlug matching the wizard's selected
     * service. We use the openBrowseAndSelectFirstService helper to set the closure-scoped browseWizard.state.slug, then synthesize a checkbox fixture and submit.
     */
    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx);

    /* Replace browse-content with our controlled checkbox fixture. The submitBrowseChannels handler reads .browse-channel-cb selectors document-wide, so the
     * scope of insertion does not matter; we mount inside browse-content for visual hygiene. The button id browse-add-btn is the action target the handler
     * disables on submit.
     */
    ctx.evaluate(
      "document.getElementById('browse-content').innerHTML = " +
      "'<div class=\"browse-channel-item\">' + " +
      "'<input type=\"checkbox\" class=\"browse-channel-cb\" data-name=\"NewChan\" data-selector=\"NEW\" data-original=\"new\" checked>' + " +
      "'</div>';"
    );

    installFetchSpy(ctx, { message: "Added.", success: true });

    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "submitBrowseChannels should POST once when there is a checked new channel");

    const call = calls[0]!;

    assert.equal(call.url, "/config/channels/modify");
    assert.equal(call.method, "POST");

    const body = JSON.parse(call.body ?? "{}") as { channels: { action: string; canonicalKey?: string; channelSelector: string; name: string; serviceSlug: string }[] };

    assert.equal(body.channels.length, 1);

    const entry = body.channels[0]!;
    const expectedSlug = ctx.evaluate("window.__harnessClickedSlug") as string;

    assert.equal(entry.action, "add");
    assert.equal(entry.name, "NewChan");
    assert.equal(entry.channelSelector, "NEW");
    assert.ok(entry.serviceSlug, "serviceSlug must be present");

    if(expectedSlug) {

      // Multi-service path: the slug we clicked must show up verbatim. Single-service short-circuit leaves expectedSlug empty and the assertion is skipped.
      assert.equal(entry.serviceSlug, expectedSlug);
    }
  });

  test("classifies switch action only when checked AND not indeterminate (a checked-but-indeterminate switch must NOT submit)", async () => {

    /* The browse modal's three-state semantics: a 'switch' channel becomes a 'switch' action only when the user explicitly checks it (not just leaves it
     * indeterminate). This asserts the gating: a checkbox with data-original='switch' that is left as indeterminate must NOT produce a switch action.
     */
    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx);

    ctx.evaluate(
      "document.getElementById('browse-content').innerHTML = " +
      "'<div class=\"browse-channel-item\">' + " +
      "'<input type=\"checkbox\" class=\"browse-channel-cb\" id=\"sw-cb\" data-name=\"S\" data-selector=\"S\" data-original=\"switch\" data-canonical=\"S\">' + " +
      "'</div>';" +
      "const cb = document.getElementById('sw-cb'); cb.checked = true; cb.indeterminate = true;"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "checked + indeterminate switch checkbox must NOT trigger a fetch");
  });

  test("classifies remove action when a current-state checkbox is unchecked", async () => {

    /* A currently-active channel becomes a 'remove' action when the user unchecks it. The handler reads data-original='current' and the cb.checked=false
     * combination.
     */
    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx);

    ctx.evaluate(
      "document.getElementById('browse-content').innerHTML = " +
      "'<div class=\"browse-channel-item\">' + " +
      "'<input type=\"checkbox\" class=\"browse-channel-cb\" data-name=\"R\" data-selector=\"R\" data-original=\"current\" data-canonical=\"R\">' + " +
      "'</div>';"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const body = JSON.parse(calls[0]!.body ?? "{}") as { channels: { action: string; canonicalKey: string }[] };

    assert.equal(body.channels.length, 1);

    const entry = body.channels[0]!;

    assert.equal(entry.action, "remove");
    assert.equal(entry.canonicalKey, "R");
  });

  test("sends a checked box whose row the search filter hides", async () => {

    /* The search filter sets the hidden attribute on the rows it does not match. A box checked and then hidden asks for its change as a showing one does, so
     * submitBrowseChannels sends it: what a person ticked is what Apply sends, whatever the filter shows.
     */
    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx);

    ctx.evaluate(
      "document.getElementById('browse-content').innerHTML = " +
      "'<div class=\"browse-channel-item\" hidden>' + " +
      "'<input type=\"checkbox\" class=\"browse-channel-cb\" data-name=\"H\" data-selector=\"H\" data-original=\"new\" checked>' + " +
      "'</div>';"
    );

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1, "a hidden row's checked box posts its change");

    const body = JSON.parse(calls[0]!.body ?? "{}") as { channels: { action: string; channelSelector: string }[] };

    assert.deepEqual(body.channels.map(({ action, channelSelector }) => [ action, channelSelector ]), [[ "add", "H" ]]);
  });
});

describe("channels/browse: Browse's words, counts and Select All", () => {

  // A lineup field as the server annotates one, on another service unless a row says otherwise.
  const lineupOf = (canonicalKey: string, fields: Readonly<Record<string, unknown>> = {}): Readonly<Record<string, unknown>> => {

    return { canonicalKey, currentService: "Other", currentTag: "other", displayName: canonicalKey, enabled: true, hasAlternatives: true, source: "predefined",
      ...fields };
  };

  // The service Browse opens on with no list saved, the first its picker offers, which a fixture names as the one browsed.
  const browsedSlug = (ctx: DisposableDomTestContext): string => {

    return (JSON.parse(ctx.evaluate("document.getElementById('browse-services-data').textContent") as string) as { slug: string }[])[0]?.slug ?? "";
  };

  // One row of each state the list draws.
  const everyState = (slug: string): readonly Readonly<Record<string, unknown>>[] => [
    { channelSelector: "ALLOFF", lineup: lineupOf("alloff", { currentService: "", currentTag: "" }), name: "All Off" },
    { channelSelector: "DISABLED", lineup: lineupOf("disabled", { enabled: false }), name: "Disabled One" },
    { channelSelector: "ELSEWHERE", lineup: lineupOf("elsewhere"), name: "Elsewhere" },
    { channelSelector: "HERE", lineup: lineupOf("here", { currentService: "This", currentTag: slug }), name: "Here" },
    { channelSelector: "NEW", name: "New One" }
  ];

  const box = (selector: string): string => "document.querySelector('.browse-channel-cb[data-selector=\"" + selector + "\"]')";
  const selectAll = "document.getElementById('browse-select-all-cb')";
  const apply = (ctx: DisposableDomTestContext): string => ctx.evaluate("document.getElementById('browse-add-btn').textContent") as string;
  const filterTo = (ctx: DisposableDomTestContext, text: string): void => {

    ctx.evaluate("(() => { const input = document.getElementById('browse-search'); input.value = '" + text + "'; " +
      "input.dispatchEvent(new Event('input', { bubbles: true })); })();");
  };

  // Reads whether the toast offering Undo stands, and leaving whether it is on its way out.
  const undoToast = (ctx: DisposableDomTestContext): string => ctx.evaluate("(() => { const action = Array.from(document.querySelectorAll(" +
    "'#toast-container .toast-action')).at(-1); return action ? (action.closest('.toast').classList.contains('" + TOAST_EXIT_CLASS + "') ? 'leaving' : " +
    "'standing') : 'none'; })()") as string;
  const sentEntries = (ctx: DisposableDomTestContext): { action: string; canonicalKey: string }[] => {

    const [call] = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    return (JSON.parse(call?.body ?? "{}") as { channels: { action: string; canonicalKey: string }[] }).channels;
  };
  const toasts = (ctx: DisposableDomTestContext): string[] => {

    return ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => toast.firstChild.textContent)") as string[];
  };

  test("the description, the hint, the legend and each row's label name what a check means", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));

    assert.ok((ctx.document.getElementById("browse-modal")?.textContent ?? "").includes("Choose which of a service's channels PrismCast may use. A check adds the " +
      "service as a source for that channel. Unchecking turns that source off, and deletes a channel you added on only this service."));
    assert.equal(ctx.document.querySelector("#browse-content .wizard-hint")?.textContent,
      "Check to add this service as a source. Uncheck to turn that source off. Changes take effect when you click Apply.");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.browse-legend-item'), (item) => item.textContent.trim())"),
      [ "New channel", "On another service", "Uses this service" ]);
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.browse-channel-item')).map((row) => [ row.querySelector('.browse-channel-cb')." +
      "dataset.selector, row.querySelector('.browse-state-label')?.textContent ?? '' ])"),
    [ [ "ALLOFF", "No available sources" ], [ "DISABLED", "Disabled" ], [ "ELSEWHERE", "via Other" ], [ "HERE", "Predefined" ], [ "NEW", "" ] ],
    "a channel with nothing eligible reads as having no available sources, where every other channel on another service names it");
  });

  test("each switch channel's box and the legend's box for a channel on another service start indeterminate once the list stands, and no other box does",
    async () => {

      await using ctx = await setupChannelsRuntime();

      await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));

      assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.browse-channel-cb'), (cb) => [ cb.dataset.selector, cb.dataset.original, " +
        "cb.indeterminate ])"), [ [ "ALLOFF", "switch", true ], [ "DISABLED", "disabled", false ], [ "ELSEWHERE", "switch", true ], [ "HERE", "current", false ],
        [ "NEW", "new", false ] ], "a box starts indeterminate exactly when its channel is a switch");
      assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('.browse-legend-item'), (item) => [ item.textContent.trim(), " +
        "item.querySelector('input').indeterminate ])"), [ [ "New channel", false ], [ "On another service", true ], [ "Uses this service", false ] ],
      "the legend draws the switch's box as the list draws it");
    });

  test("Apply names one count per kind of change, and stays disabled with nothing to send", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));

    const disabled = (): boolean => ctx.evaluate("document.getElementById('browse-add-btn').disabled") as boolean;

    assert.equal(apply(ctx), "Apply");
    assert.equal(disabled(), true);

    ctx.evaluate(box("NEW") + ".click();");
    assert.equal(apply(ctx), "Apply (add 1)");
    assert.equal(disabled(), false);

    ctx.evaluate(box("DISABLED") + ".click();");
    assert.equal(apply(ctx), "Apply (add 2)", "checking a disabled channel enables it and counts as an add");

    ctx.evaluate(box("ELSEWHERE") + ".click();");
    assert.equal(apply(ctx), "Apply (add 2, turn on 1)");

    ctx.evaluate(box("HERE") + ".click();");
    assert.equal(apply(ctx), "Apply (add 2, turn on 1, turn off 1)");

    ctx.evaluate(box("ELSEWHERE") + ".click();");
    assert.equal(ctx.evaluate(box("ELSEWHERE") + ".indeterminate"), true, "a channel on another service goes back to how it arrived");
    assert.equal(apply(ctx), "Apply (add 2, turn off 1)");
  });

  test("a filter leaves the count, because a row it hides is sent, and refreshes Select All, which reads the rows showing", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));
    ctx.evaluate(box("NEW") + ".click();");
    ctx.evaluate(box("ELSEWHERE") + ".click();");

    assert.equal(apply(ctx), "Apply (add 1, turn on 1)");
    assert.equal(ctx.evaluate(selectAll + ".checked"), false);

    filterTo(ctx, "elsewhere");

    assert.equal(ctx.evaluate(box("NEW") + ".closest('.browse-channel-item').hidden"), true, "precondition: the filter hides the new channel's row");
    assert.equal(apply(ctx), "Apply (add 1, turn on 1)", "the count reads what a press would send, the hidden row's box among it");
    assert.equal(ctx.evaluate(selectAll + ".checked"), true, "Select All reads the rows showing");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(sentEntries(ctx).map(({ action, canonicalKey }) => [ action, canonicalKey ]), [ [ "switch", "elsewhere" ], [ "add", "" ] ],
      "a press sends the hidden new channel beside the switch showing");
  });

  test("Select All's uncheck turns the rows off at once, its toast naming the channels it turns off and offering Undo, which draws every row back", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));
    ctx.evaluate(selectAll + ".click();");

    assert.deepEqual({ apply: apply(ctx), toasts: toasts(ctx) }, { apply: "Apply (add 2, turn on 2)", toasts: [] }, "checking every row says nothing");

    holdActionDismissal(ctx);
    ctx.evaluate(selectAll + ".click();");

    assert.deepEqual(toasts(ctx), ["This service turns off for 1 channel when you apply."]);
    assert.equal(undoToast(ctx), "standing", "the toast offers Undo");
    assert.equal(ctx.evaluate(box("HERE") + ".checked"), false);
    assert.equal(ctx.evaluate(selectAll + ".checked"), false);
    assert.equal(apply(ctx), "Apply (turn off 1)");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");

    assert.equal(ctx.evaluate(box("HERE") + ".checked"), true, "the Undo draws the row back");
    assert.equal(ctx.evaluate(box("NEW") + ".checked"), true, "and every other row");
    assert.equal(ctx.evaluate(selectAll + ".checked"), true, "and Select All reads them again");
    assert.equal(apply(ctx), "Apply (add 2, turn on 2)");
  });

  test("the Undo of Select All's uncheck leaves as the list is drawn again, as Apply is sent and as Browse closes", async () => {

    await using ctx = await setupChannelsRuntime();

    const uncheck = (): void => {

      ctx.evaluate(selectAll + ".click();");

      if(ctx.evaluate(selectAll + ".checked") as boolean) {

        ctx.evaluate(selectAll + ".click();");
      }
    };

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));
    holdActionDismissal(ctx);
    uncheck();

    assert.equal(undoToast(ctx), "standing", "precondition: the uncheck offers Undo");

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));

    assert.equal(undoToast(ctx), "leaving", "a list drawn again dismisses it");

    uncheck();
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.equal(undoToast(ctx), "leaving", "so does an Apply sent");

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));
    uncheck();

    assert.equal(undoToast(ctx), "standing", "precondition: a second uncheck offers Undo");

    // Cancel closes Browse at once, where the X asks first over the boxes the uncheck changed.
    ctx.evaluate("document.querySelector('#browse-modal [data-wizard-role=\"close\"]').click();");

    assert.equal(undoToast(ctx), "leaving", "and so does Browse's close");
  });

  test("Select All's uncheck counts the channels it turns off among those showing, and says nothing when there are none", async () => {

    await using ctx = await setupChannelsRuntime();

    const slug = browsedSlug(ctx);
    const here = (key: string): Readonly<Record<string, unknown>> => {

      return { channelSelector: key.toUpperCase(), lineup: lineupOf(key, { currentService: "This", currentTag: slug }), name: key };
    };

    await openBrowseAndSelectFirstService(ctx, [ here("first"), here("second"), here("third"), { channelSelector: "NEW", name: "New One" } ]);
    ctx.evaluate(box("NEW") + ".click();");
    ctx.evaluate(box("THIRD") + ".click();");
    filterTo(ctx, "new");

    assert.equal(ctx.evaluate(selectAll + ".checked"), true, "precondition: the one row showing is checked");

    ctx.evaluate(selectAll + ".click();");

    assert.deepEqual(toasts(ctx), [], "a row showing that turns nothing off says nothing");
    assert.equal(ctx.evaluate(box("NEW") + ".checked"), false);

    filterTo(ctx, "");
    ctx.evaluate(box("NEW") + ".click();");
    ctx.evaluate(box("THIRD") + ".click();");
    filterTo(ctx, "");
    ctx.evaluate(selectAll + ".click();");

    assert.deepEqual(toasts(ctx), ["This service turns off for 3 channels when you apply."], "every channel showing that it turns off counts");

    ctx.evaluate(selectAll + ".click();");
    ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
    ctx.evaluate(box("THIRD") + ".click();");
    filterTo(ctx, "s");
    ctx.evaluate(box("FIRST") + ".click();");
    ctx.evaluate(box("FIRST") + ".click();");
    ctx.evaluate(selectAll + ".click();");

    assert.equal(ctx.evaluate(selectAll + ".checked"), false, "precondition: Select All reads the rows showing");
    assert.deepEqual(toasts(ctx), ["This service turns off for 2 channels when you apply."], "a box already off and a row hidden do not count");
  });

  test("a channel's two rows move as one, a press on either moving both, and the count and the send take the channel once", async () => {

    await using ctx = await setupChannelsRuntime();

    const lineup = lineupOf("two", { currentService: "This", currentTag: browsedSlug(ctx) });

    await openBrowseAndSelectFirstService(ctx, [ { channelSelector: "TWO-A", lineup, name: "Two A" }, { channelSelector: "TWO-B", lineup, name: "Two B" },
      { channelSelector: "OTHER-A", lineup: lineupOf("otherkey"), name: "Other A" }, { channelSelector: "OTHER-B", lineup: lineupOf("otherkey"), name: "Other B" } ]);
    ctx.evaluate(box("TWO-A") + ".click();");

    assert.equal(ctx.evaluate(box("TWO-B") + ".checked"), false, "the channel's other row goes off with it");
    assert.equal(ctx.evaluate(box("TWO-B") + ".indeterminate"), true, "and draws what it draws alone");
    assert.equal(apply(ctx), "Apply (turn off 1)", "one channel counts once");

    ctx.evaluate(box("OTHER-B") + ".click();");

    assert.equal(ctx.evaluate(box("OTHER-A") + ".checked"), true, "a check moves the other row too");
    assert.equal(ctx.evaluate(box("OTHER-A") + ".indeterminate"), false);
    assert.equal(apply(ctx), "Apply (turn on 1, turn off 1)");

    filterTo(ctx, "otherkey");
    ctx.evaluate(selectAll + ".click();");
    filterTo(ctx, "");

    assert.equal(ctx.evaluate(box("TWO-A") + ".checked"), false, "a row out of the filter stays");
    assert.equal(ctx.evaluate(box("OTHER-A") + ".indeterminate"), true, "and both rows the filter left follow Select All");
    assert.equal(ctx.evaluate(box("OTHER-B") + ".indeterminate"), true);

    ctx.evaluate(box("OTHER-A") + ".click();");
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(sentEntries(ctx).map(({ action, canonicalKey }) => [ action, canonicalKey ]), [ [ "remove", "two" ], [ "switch", "otherkey" ] ],
      "the send holds each channel once");
  });

  test("Apply stays held while an apply is out, a filter or a box leaving it alone, and comes back on a refusal", async () => {

    await using ctx = await setupChannelsRuntime();

    await openBrowseAndSelectFirstService(ctx, everyState(browsedSlug(ctx)));
    ctx.evaluate(box("NEW") + ".click();");
    ctx.evaluate("window.harnessPosts = 0; window.fetch = () => { window.harnessPosts++; return new Promise((resolve) => { window.harnessAnswer = resolve; }); };");
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");

    const held = (): boolean => ctx.evaluate("document.getElementById('browse-add-btn').disabled") as boolean;

    assert.equal(apply(ctx), "Applying...");
    assert.equal(held(), true);

    filterTo(ctx, "new");
    filterTo(ctx, "");
    ctx.evaluate(box("ELSEWHERE") + ".click();");

    assert.equal(apply(ctx), "Applying...", "a filter and a box leave the button as it stands");
    assert.equal(held(), true, "so a press cannot send the same changes again");

    ctx.evaluate("window.harnessAnswer({ ok: false, json: () => Promise.resolve({ error: 'No channels provided.', success: false }) });");
    await ctx.flushAsync();

    assert.equal(apply(ctx), "Apply (add 1, turn on 1)", "a refusal gives the button back, counting what the boxes hold now");
    assert.equal(held(), false);
    assert.equal(ctx.evaluate("window.harnessPosts"), 1);
  });

  test("a save toasts the server's words, its own with none, and says the changes failed and why on a refusal and a failed request", async () => {

    await using ctx = await setupChannelsRuntime();

    const open = async (): Promise<void> => {

      await openBrowseAndSelectFirstService(ctx, [{ channelSelector: "NEW", name: "New One" }]);
      ctx.evaluate(box("NEW") + ".click();");
    };

    await open();
    installFetchSpy(ctx, { message: "Added 1 channel.", success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Added 1 channel."]);

    ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
    await open();
    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Channels updated."]);

    ctx.evaluate("document.getElementById('toast-container').innerHTML = '';");
    await open();
    installFetchSpy(ctx, { error: "No channels provided.", success: false });
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Failed to apply the changes: No channels provided."]);
    assert.equal(apply(ctx), "Apply (add 1)", "the box stands, so a press can answer again");

    ctx.evaluate("document.getElementById('toast-container').innerHTML = ''; window.fetch = () => Promise.reject(new Error('The request failed.'));");
    ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Failed to apply the changes: The request failed."]);
  });

  test("a server exception's answer shows whole, the envelope having composed it, where a refusal takes the prefix", async () => {

    await using ctx = await setupChannelsRuntime();

    const answer = (status: number, error: string): void => {

      ctx.evaluate("document.getElementById('toast-container').innerHTML = ''; window.fetch = () => Promise.resolve({ json: () => Promise.resolve({ error: " +
        JSON.stringify(error) + ", success: false }), ok: false, status: " + String(status) + " });");
      ctx.evaluate("window.harnessExports.submitBrowseChannels()");
    };

    await openBrowseAndSelectFirstService(ctx, [{ channelSelector: "NEW", name: "New One" }]);
    ctx.evaluate(box("NEW") + ".click();");

    answer(500, "Failed to apply the changes: The channel file could not be read");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Failed to apply the changes: The channel file could not be read"]);
    assert.equal(apply(ctx), "Apply (add 1)", "the box stands, so a press can answer again");

    // A route naming the act in other words than the page's still shows its sentence whole, since the status alone says the route composed it.
    answer(500, "Failed to write the channel list: The disk is full");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Failed to write the channel list: The disk is full"]);

    answer(400, "No channels provided.");
    await ctx.flushAsync();

    assert.deepEqual(toasts(ctx), ["Failed to apply the changes: No channels provided."]);
  });
});

describe("channels/tags: tag manager modal lifecycle", () => {

  test("openTagManager shows the tag-manager-modal element", async () => {

    await using ctx = await setupChannelsRuntime();

    /* The server renders the tag-manager-modal closed, and openTagManager shows it over the Channels tab, which shows first, as a user's open does. Assert both
     * endpoints so a regression in either direction surfaces here.
     */
    showChannelsTab(ctx);

    assert.equal(dialogOpen(ctx, "tag-manager-modal"), false, "modal starts hidden");

    ctx.evaluate("window.harnessExports.openTagManager()");

    assert.equal(dialogOpen(ctx, "tag-manager-modal"), true);
  });

  test("closeTagManager hides the tag-manager-modal element", async () => {

    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('tag-manager-modal'));");

    ctx.evaluate("window.harnessExports.closeTagManager()");

    assert.equal(dialogOpen(ctx, "tag-manager-modal"), false);
  });
});

describe("kit/modal: the modals on the page's modal stack", () => {

  test("the Tag Manager opens over the channels panel, and Escape closes it and gives the focus back to its opener", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsPanel(ctx);
    plantOpener(ctx, ACTIONS.openTagManager);
    ctx.evaluate("document.getElementById('harness-opener').click();");

    assert.equal(dialogOpen(ctx, "tag-manager-modal"), true, "the action opens the modal");
    assert.equal(ctx.evaluate("document.getElementById('tag-manager-modal').contains(document.activeElement)"), true, "the modal takes the focus");

    pressKey(ctx, "Escape");

    assert.equal(dialogOpen(ctx, "tag-manager-modal"), false, "Escape is the X");
    assert.equal(ctx.evaluate("document.activeElement.id"), "harness-opener", "the focus returns to the control the action passed");
  });

  test("Browse opens from its action with the opener the action passed, and its X gives the focus back", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsPanel(ctx);
    plantOpener(ctx, ACTIONS.openBrowseModal);
    ctx.evaluate("document.getElementById('harness-opener').click();");

    assert.equal(dialogOpen(ctx, "browse-modal"), true);
    assert.equal(ctx.evaluate("document.getElementById('browse-modal').contains(document.activeElement)"), true, "the focus is in the wizard");

    ctx.evaluate("document.querySelector('#browse-modal .wizard-close').click();");

    assert.equal(dialogOpen(ctx, "browse-modal"), false);
    assert.equal(ctx.evaluate("document.activeElement.id"), "harness-opener");
  });

  test("the first visit's wizard, opened on the Overview, shows and holds the keys and the focus only once the Channels tab shows it", async () => {

    await using ctx = await setupChannelsRuntime({ leaveSetupIncomplete: true });

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "precondition: the first visit opens the wizard, which waits while its tab is hidden");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), false, "and no focus");

    pressKey(ctx, "Escape");

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "Escape on the Overview leaves the pending wizard as it was");

    showChannelsPanel(ctx);
    ctx.evaluate("document.dispatchEvent(new CustomEvent('tabactivated', { detail: { category: 'channels' } }));");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "the Channels tab shows the wizard");
    assert.equal(ctx.evaluate("document.getElementById('setup-modal').contains(document.activeElement)"), true, "and the focus");

    pressKey(ctx, "Escape");

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "and Escape closes it once it shows");
  });

  test("the profile test box has no X, so it keeps Escape to itself and closes through its Done", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsPanel(ctx);
    ctx.evaluate("document.documentElement.setAttribute('data-active-channels-subtab', 'custom-profiles');");
    ctx.evaluate("window.harnessExports.modalDialog.open(document.getElementById('test-modal'));");

    assert.equal(ctx.evaluate("document.querySelector('#test-modal .wizard-close') === null"), true, "the box holds no X");

    pressKey(ctx, "Escape");

    assert.equal(dialogOpen(ctx, "test-modal"), true, "Escape leaves the box open");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.endProfileTest()");
    await ctx.flushAsync();

    assert.equal(dialogOpen(ctx, "test-modal"), false, "Done closes it");
  });
});

/**
 * Reads what has been spoken on Tag Manager's error line, in order.
 * @param ctx - The DOM test context.
 * @returns Each announcement's priority and words.
 */
function tagManagerSpoken(ctx: DisposableDomTestContext): { priority: string; words: string }[] {

  return readAnnouncements(ctx, { key: "id", selector: ".wizard-error" }).filter(({ on }) => on === "tag-manager-error").map(({ priority, words }) => ({ priority,
    words }));
}

describe("channels/tags: createTag", () => {

  test("early-returns without firing fetch when the input is empty", async () => {

    /* Defensive guard: empty/whitespace tag values must not hit the server. We seed an empty input and confirm the spy captured no calls.
     */
    await using ctx = await setupChannelsRuntime();

    /* The tag-manager-input lives inside the tag-manager-modal which is hidden. createTag reads document.getElementById('tag-manager-input'). The element is
     * present (it's inside the rendered modal) and starts with empty value.
     */
    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.createTag()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "createTag must not fetch with an empty input value");
  });

  test("POSTs /config/tags with { tag: <name> } when the input is non-empty", async () => {

    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.getElementById('tag-manager-input').value = 'sports';");

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.harnessExports.createTag()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/tags");
    assert.equal(call.method, "POST");
    assert.equal(call.contentType, "application/json");

    const body = JSON.parse(call.body ?? "{}") as { tag: string };

    assert.equal(body.tag, "sports");
  });

  test("surfaces server validation errors via the inline error div without a toast", async () => {

    /* The error display path: data.success === false -> the error message is written to #tag-manager-error and shown. createTag reports a server validation
     * error inline instead of with a toast, while a success still shows a toast through applyTagResponse.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.getElementById('tag-manager-input').value = 'badtag';");

    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ success: false, error: 'Already exists.' }) });");

    ctx.evaluate("window.harnessExports.createTag()");
    await ctx.flushAsync();

    const errorDiv = ctx.document.getElementById("tag-manager-error");

    assert.equal(errorDiv?.textContent, "Already exists.");
    assert.equal(hiddenOf(ctx, "tag-manager-error"), false, "error div must be visible after a server validation error");
    assert.ok(ctx.document.querySelector("#toast-container .toast") === null, "a server validation error must not raise a toast");
  });

  test("a refused create's sentence is spoken at high priority on Tag Manager's error line, and the next create, which clears the line, says nothing", async () => {

    await using ctx = await setupChannelsRuntime();

    const refusal = { priority: "high", words: "Already exists." };

    ctx.evaluate("document.getElementById('tag-manager-input').value = 'badtag';");
    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ success: false, error: 'Already exists.' }) });");
    ctx.evaluate("window.harnessExports.createTag()");
    await ctx.flushAsync();

    const refused = tagManagerSpoken(ctx);

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("document.getElementById('tag-manager-input').value = 'goodtag'; window.harnessExports.createTag()");
    await ctx.flushAsync();

    assert.equal(hiddenOf(ctx, "tag-manager-error"), true, "precondition: the next create clears the line");
    assert.deepEqual({ after: tagManagerSpoken(ctx), refused }, { after: [refusal], refused: [refusal] }, "the refusal is spoken once at high priority on the " +
      "error line, and the next create's clearing says nothing");
  });

  test("Tag Manager opened again after a refused create shows no refusal, and its opening says nothing", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openTagManager();");
    ctx.evaluate("document.getElementById('tag-manager-input').value = 'badtag';");
    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve({ success: false, error: 'Already exists.' }) });");
    ctx.evaluate("window.harnessExports.createTag()");
    await ctx.flushAsync();

    assert.equal(hiddenOf(ctx, "tag-manager-error"), false, "precondition: the refusal shows");

    const spokenBefore = tagManagerSpoken(ctx).length;

    ctx.evaluate("window.harnessExports.closeTagManager(); document.querySelector('#manage-channels-menu [data-click-action=\"" + ACTIONS.openTagManager +
      "\"]').click();");

    assert.deepEqual({ hidden: hiddenOf(ctx, "tag-manager-error"), open: dialogOpen(ctx, "tag-manager-modal"), spoken: tagManagerSpoken(ctx).length - spokenBefore,
      text: ctx.document.getElementById("tag-manager-error")?.textContent }, { hidden: true, open: true, spoken: 0, text: "" },
    "the open through Manage Tags shows Tag Manager with its error line hidden and empty, and says nothing");
  });
});

describe("channels/tags: deleteTag and restoreTag", () => {

  test("deleteTag DELETEs /config/tags/<encoded-tag>", async () => {

    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });

    ctx.evaluate("window.harnessExports.deleteTag('news/sports')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/tags/news%2Fsports");
    assert.equal(call.method, "DELETE");
  });

  test("a delete the server refuses, or whose request fails, says so in one error toast, the delete's words and then why", async () => {

    // The routes answer for real, so the refusal is the route's own sentence for a tag the Tag Manager does not hold, and the failed request rejects with the
    // stub's error. Each toast opens with the delete's words.
    await using ctx = await setupChannelsRuntime();

    const shown = (): { error: boolean; text: string }[] => ctx.evaluateJson("Array.from(document.querySelectorAll('#toast-container .toast'), (toast) => " +
      "({ error: toast.classList.contains('error'), text: toast.firstChild.textContent }))") as { error: boolean; text: string }[];

    ctx.evaluate("window.harnessExports.deleteTag('never-made')");
    await ctx.flushAsync();

    assert.deepEqual(shown(), [{ error: true, text: "Failed to delete tag: Only a tag in the tag manager can be deleted." }],
      "the refusal says the delete failed and why");

    ctx.evaluate("document.getElementById('toast-container').replaceChildren(); window.fetch = () => Promise.reject(new Error('The request failed.'));");
    ctx.evaluate("window.harnessExports.deleteTag('never-made')");
    await ctx.flushAsync();

    assert.deepEqual(shown(), [{ error: true, text: "Failed to delete tag: The request failed." }], "and so does the request that fails");
  });

  test("a deleted tag comes back by its Undo through the channel restore route, the Tag Manager and the restored words following", async () => {

    // The routes answer for real, so the delete's record is the server's own, and the Undo puts the tag back in the vocabulary the Tag Manager draws.
    await using ctx = await setupChannelsRuntime();

    const listed = (): boolean => ctx.evaluate("document.querySelector('#tag-manager-modal-content [data-tag=\"undo-tag\"]') !== null") as boolean;

    await fetch(ctx.urlFor("/config/tags"), { body: JSON.stringify({ tag: "undo-tag" }), headers: { "Content-Type": "application/json" }, method: "POST" });
    holdActionDismissal(ctx);
    ctx.evaluate("window.harnessExports.deleteTag('undo-tag')");
    await ctx.flushAsync();

    assert.equal(listed(), false, "precondition: the delete's Tag Manager holds no row for the tag");

    ctx.evaluate("document.querySelector('#toast-container .toast-action').click();");
    await ctx.flushAsync();

    assert.equal(listed(), true, "the Undo draws the tag in the Tag Manager again");
    assert.equal(ctx.evaluate("Array.from(document.querySelectorAll('#toast-container .toast')).at(-1).firstChild.textContent.startsWith('Tag \\'undo-tag\\' " +
      "restored.')"), true, "and says so");

    await fetch(ctx.urlFor("/config/tags/undo-tag"), { method: "DELETE" });
  });

  test("a Delete pressed while the focus stands on the Tag Manager's dialog, where a Safari press leaves it, gives the focus to its Undo", async () => {

    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "Beta" ]);
    holdActionDismissal(ctx);
    installFetchSpy(ctx, { modalBody: tagManagerBody(["Alpha"]), previous: "record", success: true });
    ctx.evaluate("document.getElementById('tag-manager-modal').focus();");

    assert.equal(ctx.evaluate("document.activeElement?.id"), "tag-manager-modal", "precondition: the dialog element holds the focus");

    ctx.evaluate(tagControl(ACTIONS.deleteTag, "Beta") + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#toast-container .toast:last-child .toast-action')"), true,
      "the delete's Undo holds the focus");
  });

  test("restoreTag POSTs /config/tags/restore with the tag in the body", async () => {

    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });

    ctx.evaluate("window.harnessExports.restoreTag('news')");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/tags/restore");
    assert.equal(call.method, "POST");

    const body = JSON.parse(call.body ?? "{}") as { tag: string };

    assert.equal(body.tag, "news");
  });
});

describe("channels/tags: startTagRename", () => {

  test("replaces the supplied span with an input pre-populated with the old tag value", async () => {

    /* startTagRename swaps the original tag pill for an inline editable input. The input must carry the existing tag as its initial value so an unintentional
     * Enter immediately after open does not blank the tag.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"trn-host\"><span id=\"trn-pill\">news</span></span>');"
    );

    ctx.evaluate("window.harnessExports.startTagRename(document.getElementById('trn-pill'), 'news')");

    const host = ctx.document.getElementById("trn-host");
    const input = host?.querySelector("input.tag-rename-input") as unknown as { value: string } | null;

    assert.ok(input, "an input.tag-rename-input must replace the pill");
    assert.equal(input.value, "news", "input must be pre-populated with the old tag value");
    assert.ok(ctx.document.getElementById("trn-pill") === null, "original pill should be removed from DOM");
  });

  test("Escape cancels the rename and restores the original span without firing fetch", async () => {

    /* Escape must restore the original pill and leave the server untouched. We dispatch a synthetic keydown with key='Escape' on the input and confirm both
     * conditions.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"trn-host2\"><span id=\"trn-pill2\">old</span></span>');"
    );

    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.startTagRename(document.getElementById('trn-pill2'), 'old')");

    /* We construct and dispatch a synthetic keydown to mirror how a real Escape press arrives. Production assigns inp.onkeydown, and happy-dom's dispatchEvent
     * reaches that property handler through the element's property-listener map, so this dispatch is the real Escape trigger and restores the pill.
     */
    ctx.evaluate(
      "const inp = document.querySelector('#trn-host2 input.tag-rename-input');" +
      "const ev = new KeyboardEvent('keydown', { key: 'Escape' });" +
      "inp.dispatchEvent(ev);"
    );

    /* The direct onkeydown call only guards a DOM that ignores property handlers on dispatch. Under happy-dom the dispatch above has already restored the pill,
     * so the query finds no rename input and the call is skipped.
     */
    ctx.evaluate(
      "const inp2 = document.querySelector('#trn-host2 input.tag-rename-input');" +
      "if(inp2 && inp2.onkeydown) { inp2.onkeydown({ key: 'Escape', preventDefault: () => {} }); }"
    );

    await ctx.flushAsync();

    const host = ctx.document.getElementById("trn-host2");

    assert.ok(host?.querySelector("#trn-pill2"), "Escape must restore the original pill");

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "Escape must NOT trigger a rename fetch");
  });

  test("Enter submits a rename POST to /config/tags/rename with both newTag and oldTag", async () => {

    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"trn-host3\"><span id=\"trn-pill3\">old</span></span>');"
    );

    installFetchSpy(ctx, { active: [], filterContent: "", modalBody: "", registry: {}, success: true });
    ctx.evaluate("window.harnessExports.startTagRename(document.getElementById('trn-pill3'), 'old')");

    /* Set the new value, then invoke onkeydown with Enter. The submit() function inside startTagRename does the POST.
     */
    ctx.evaluate(
      "const inp3 = document.querySelector('#trn-host3 input.tag-rename-input');" +
      "inp3.value = 'fresh';" +
      "if(inp3 && inp3.onkeydown) { inp3.onkeydown({ key: 'Enter', preventDefault: () => {} }); }"
    );

    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/tags/rename");
    assert.equal(call.method, "POST");

    const body = JSON.parse(call.body ?? "{}") as { newTag: string; oldTag: string };

    assert.deepEqual(body, { newTag: "fresh", oldTag: "old" });
  });

  test("submitting the same tag value as the original is a no-op (no fetch, restore the original span)", async () => {

    /* The submit() helper inside startTagRename has an early-return when newTag === oldTag (or empty trim). This avoids a pointless server roundtrip when the
     * user opens the editor and immediately commits without changing anything.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', '<span id=\"trn-host4\"><span id=\"trn-pill4\">same</span></span>');"
    );

    installFetchSpy(ctx);
    ctx.evaluate("window.harnessExports.startTagRename(document.getElementById('trn-pill4'), 'same')");

    ctx.evaluate(
      "const inp4 = document.querySelector('#trn-host4 input.tag-rename-input');" +
      "if(inp4 && inp4.onkeydown) { inp4.onkeydown({ key: 'Enter', preventDefault: () => {} }); }"
    );

    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 0, "no-change Enter must not fire a fetch");
    assert.ok(ctx.document.getElementById("trn-pill4"), "original pill must be restored");
  });

  /**
   * Plants a Tag Manager pill as a button carrying the rename action, beside a second button the focus can move to, then presses the pill through the dispatcher,
   * so its rename opens with the focus in its input, and types a new name there.
   * @param ctx - The DOM context.
   */
  function startPlantedRename(ctx: DisposableDomTestContext): void {

    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', '<button type=\"button\" id=\"trp-pill\" class=\"badge badge-tag tag-editable\" " +
      "data-click-action=\"" + ACTIONS.startTagRename + "\" data-tag-name=\"old\">old</button><button type=\"button\" id=\"trp-elsewhere\">Elsewhere</button>');" +
      "document.getElementById('trp-pill').click();");

    assert.equal(ctx.evaluate("document.activeElement.classList.contains('tag-rename-input')"), true, "precondition: the rename's input holds the focus");

    ctx.evaluate("document.activeElement.value = 'fresh';");
  }

  test("Escape after typing, then the blur a browser can fire as the input leaves the page, sends nothing and leaves the focus on the pill", async () => {

    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx);
    startPlantedRename(ctx);
    ctx.evaluate("window.harnessRenameInput = document.activeElement;");
    pressKey(ctx, "Escape");

    // happy-dom fires no blur as a focused element leaves the page, so the row fires the one a browser can.
    ctx.evaluate("window.harnessRenameInput.dispatchEvent(new FocusEvent('blur'));");
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "the typed name is never sent");
    assert.equal(ctx.evaluate("document.activeElement === document.getElementById('trp-pill')"), true, "the pill takes the focus back");
  });

  test("a refused Enter gives the pill the focus back", async () => {

    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx, { error: "A tag by that name exists.", success: false });
    startPlantedRename(ctx);
    pressKey(ctx, "Enter");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 1, "precondition: the rename was sent");
    assert.equal(ctx.evaluate("document.activeElement === document.getElementById('trp-pill')"), true, "the restored pill holds the focus");
  });

  test("a blur's refused rename leaves the focus where the blur sent it", async () => {

    await using ctx = await setupChannelsRuntime();

    installFetchSpy(ctx, { error: "A tag by that name exists.", success: false });
    startPlantedRename(ctx);
    ctx.evaluate("document.getElementById('trp-elsewhere').focus();");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 1, "precondition: the blur sent the rename");
    assert.equal(ctx.evaluate("document.getElementById('trp-pill').isConnected"), true, "precondition: the refused rename put the pill back");
    assert.equal(ctx.evaluate("document.activeElement.id"), "trp-elsewhere", "the focus stays where it went");
  });

  /**
   * Opens the Tag Manager listing one tag and presses that tag's pill through the dispatcher, so its rename opens with the focus in its input, then types a name.
   * @param ctx - The DOM context.
   * @param typed - The name typed into the rename's input.
   */
  function renameInTagManager(ctx: DisposableDomTestContext, typed: string): void {

    openTagManagerWith(ctx, ["Alpha"]);
    installFetchSpy(ctx);
    ctx.evaluate(tagControl(ACTIONS.startTagRename, "Alpha") + ".click();");

    assert.equal(ctx.evaluate("document.activeElement.classList.contains('tag-rename-input')"), true, "precondition: the rename's input holds the focus");

    ctx.evaluate("document.activeElement.value = " + JSON.stringify(typed) + ";");
  }

  test("Escape on a rename in the Tag Manager returns the pill and sends nothing, the Tag Manager staying open", async () => {

    // The Tag Manager's dialog presses its own Escape control for an Escape no control prevented, so the rename's prevented Escape is what keeps it open.
    await using ctx = await setupChannelsRuntime();

    renameInTagManager(ctx, "Beta");
    pressKey(ctx, "Escape");
    await ctx.flushAsync();

    assert.deepEqual({ calls: (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, open: dialogOpen(ctx, "tag-manager-modal"),
      pill: ctx.evaluate("Boolean(" + tagControl(ACTIONS.startTagRename, "Alpha") + ")") }, { calls: 0, open: true, pill: true });
  });

  test("Enter on a rename whose name was emptied sends nothing and returns the pill", async () => {

    await using ctx = await setupChannelsRuntime();

    renameInTagManager(ctx, "");
    pressKey(ctx, "Enter");
    await ctx.flushAsync();

    assert.deepEqual({ calls: (ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length,
      pill: ctx.evaluate("Boolean(" + tagControl(ACTIONS.startTagRename, "Alpha") + ")") }, { calls: 0, pill: true });
  });
});

describe("channels/tags: toggleTagColumnFilter", () => {

  test("toggleTagColumnFilter inverts the all-checked state to all-unchecked and vice versa", async () => {

    /* toggleTagColumnFilter is the "Show All / Show None" toggle. From all-checked it goes to all-unchecked; from any-unchecked it goes to all-checked.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\" checked id=\"tg-cb-a\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\" checked id=\"tg-cb-b\">');"
    );

    // From all-checked, toggle should uncheck both.
    ctx.evaluate("window.harnessExports.toggleTagColumnFilter()");

    assert.equal((ctx.document.getElementById("tg-cb-a") as unknown as { checked: boolean }).checked, false);
    assert.equal((ctx.document.getElementById("tg-cb-b") as unknown as { checked: boolean }).checked, false);

    // From any-unchecked, toggle should check all.
    ctx.evaluate("window.harnessExports.toggleTagColumnFilter()");

    assert.equal((ctx.document.getElementById("tg-cb-a") as unknown as { checked: boolean }).checked, true);
    assert.equal((ctx.document.getElementById("tg-cb-b") as unknown as { checked: boolean }).checked, true);
  });
});

describe("channels/tags: playlist hint dropdown", () => {

  test("the playlist hint constructs the playlist URL using the include form when fewer tags are checked than unchecked", async () => {

    /* The hint picks the shorter URL form: include (?tag=a,b) vs exclude (?tag=-c,-d). When the checked set is smaller, include wins. We seed a state with
     * 2 checked and 5 unchecked tags, open the popover by a press on its button, and verify the URL inside the dropdown content uses the include form.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"x\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"y\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"c\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"d\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"e\">');"
    );

    // The hint's menu draws its content from the page's filter boxes as it shows, so the press on its button reads the boxes the row seeded.
    ctx.evaluate("document.getElementById('playlist-hint-btn').click()");

    const content = ctx.document.querySelector(".playlist-hint-content");

    assert.ok(content, "playlist-hint-content must be rendered into the dropdown menu");

    const codeEl = content.querySelector("code");

    assert.ok(codeEl, "URL <code> element must be present");
    assert.match(codeEl.textContent, /\/playlist\?tag=x,y/, "URL must use the include form (shorter side)");
  });

  test("the playlist hint constructs the exclude form when fewer tags are unchecked than checked", async () => {

    /* The reverse of the above: 4 checked, 1 unchecked -> exclude form (?tag=-c).
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"a\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"b\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"c\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"d\" checked>' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"e\" checked>');"
    );

    ctx.evaluate("document.getElementById('playlist-hint-btn').click()");

    const codeEl = ctx.document.querySelector(".playlist-hint-content code");

    assert.match(codeEl?.textContent ?? "", /\/playlist\?tag=-c/, "URL must use the exclude form when fewer tags are unchecked");
  });

  /**
   * Seeds the page's tag filter with boxes of its own, opens the playlist hint by a press on its button, and reads the address the hint shows from its path on.
   * @param ctx - The page.
   * @param boxes - Each box's tag and whether it is checked, in the filter's order.
   * @returns The address's path and query.
   */
  function hintPathFor(ctx: DisposableDomTestContext, boxes: readonly { checked: boolean; tag: string }[]): string {

    ctx.evaluate("document.querySelectorAll('.tag-filter-checkbox').forEach((el) => el.remove());");
    ctx.evaluate("document.body.insertAdjacentHTML('beforeend', " + JSON.stringify(boxes.map(({ checked, tag }) => "<input type=\"checkbox\" " +
      "class=\"tag-filter-checkbox\" data-tag=\"" + tag + "\"" + (checked ? " checked" : "") + ">").join("")) + ");");
    ctx.evaluate("document.getElementById('playlist-hint-btn').click()");

    const url = ctx.document.querySelector(".playlist-hint-content code")?.textContent ?? "";

    return url.slice(url.indexOf("/playlist"));
  }

  test("the playlist hint shows a tag holding a space encoded in the include form, each tag encoded alone so the separator reads as typed", async () => {

    await using ctx = await setupChannelsRuntime();

    assert.equal(hintPathFor(ctx, [ { checked: true, tag: "News" }, { checked: true, tag: "Synthetic Tag" }, { checked: false, tag: "Kids" },
      { checked: false, tag: "Movies" }, { checked: false, tag: "Sports" } ]), "/playlist?tag=News,Synthetic%20Tag");
  });

  test("the playlist hint shows a tag holding a space encoded in the exclude form, the exclusion mark ahead of it as typed", async () => {

    await using ctx = await setupChannelsRuntime();

    assert.equal(hintPathFor(ctx, [ { checked: true, tag: "News" }, { checked: false, tag: "Synthetic Tag" }, { checked: true, tag: "Kids" },
      { checked: true, tag: "Movies" } ]), "/playlist?tag=-Synthetic%20Tag");
  });

  test("copyPlaylistHintUrl reads the URL from the popover and delegates to copyToClipboard", async () => {

    /* copyPlaylistHintUrl is a thin wrapper. We seed the popover content directly, override navigator.clipboard.writeText to capture the call, and confirm the
     * URL string is passed through.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<div class=\"playlist-hint-content\">' + " +
      "'<code>http://example.test/playlist?tag=a,b</code>' + " +
      "'</div>');" +
      "window.harnessClipboardWrite = null;" +
      "Object.defineProperty(navigator, 'clipboard', {" +
      "  configurable: true, value: { writeText: (text) => { window.harnessClipboardWrite = text; return Promise.resolve(); } }" +
      "});"
    );

    ctx.evaluate("window.harnessExports.copyPlaylistHintUrl()");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("window.harnessClipboardWrite"), "http://example.test/playlist?tag=a,b");
  });

  /**
   * Narrows the page's tag filter by one tag, so the hint's button shows, and records every focus call from there on, each call's element and the preventScroll
   * it asked for in window.harnessFocusCalls.
   * @param ctx - The page.
   */
  function narrowFilter(ctx: DisposableDomTestContext): void {

    ctx.evaluate("document.querySelector('.tag-filter-checkbox').checked = false; harnessExports.channelTable.applyTagColumnFilter();" +
      "(() => { window.harnessFocusCalls = []; const focus = HTMLElement.prototype.focus; HTMLElement.prototype.focus = function(options) { " +
      "window.harnessFocusCalls.push({ copy: this.closest('.playlist-hint-content') !== null, preventScroll: options?.preventScroll ?? null }); " +
      "return focus.call(this, options); }; })();");
  }

  test("a key's press on the hint opens it with the focus on its Copy, the page left unscrolled", async () => {

    await using ctx = await setupChannelsRuntime();

    narrowFilter(ctx);

    assert.equal(hiddenOf(ctx, "playlist-hint-btn"), false, "precondition: the narrowed filter shows the hint");

    ctx.evaluate("document.getElementById('playlist-hint-btn').focus(); document.getElementById('playlist-hint-btn').click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('.playlist-hint-content button')"), true, "the hint's Copy takes the focus");
    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls.at(-1)"), { copy: true, preventScroll: true }, "without scrolling the page");
  });

  test("a mouse's open of the hint moves no focus", async () => {

    await using ctx = await setupChannelsRuntime();

    narrowFilter(ctx);
    ctx.evaluate("document.getElementById('playlist-hint-btn').dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true, detail: 1 }));");

    assert.ok(ctx.document.querySelector(".playlist-hint-content"), "precondition: the hint opened");
    assert.deepEqual(ctx.evaluateJson("window.harnessFocusCalls"), [], "no control is focused");
  });
});

describe("channels/tags: the tag filter controls respond to clicks", () => {

  /* The rows above drive the tag filter through its functions. The rows here drive it the way an operator does - a click on the rendered control - so they
   * cover the whole path from the emitted markup through the document-level dispatcher into the handler. A trigger whose markup cancels its own dispatch passes
   * every row that calls a function and fails these.
   */

  test("a click on the tag filter funnel opens the tag filter menu", async () => {

    await using ctx = await setupChannelsRuntime();

    ctx.evaluate("document.querySelector('.btn-tag-filter').click();");

    const menu = ctx.document.getElementById("tag-filter-menu");

    assert.ok(menu, "the tag filter menu should exist on the rendered page");
    assert.equal(menu.matches(":popover-open"), true, "clicking the funnel should open the tag filter menu");

    // The menu renders outside the sortable header that holds the funnel, so no press inside it reaches the header's sort.
    assert.equal(menu.closest("th"), null, "the menu stands outside the header cell");
  });

  test("a press on the tag filter's button and inside its menu leaves the table's sort as it was", async () => {

    /* The funnel sits inside the Tags header, whose own action sorts the table, and a press on a button that invokes a popover resolves no trigger outside it,
     * so the open sorts nothing. The menu renders outside the header, so a press on its own controls sorts nothing as well.
     */
    await using ctx = await setupChannelsRuntime();

    const sort = (): unknown => ctx.evaluateJson("(() => { const table = document.querySelector('.channel-table'); " +
      "return [ table.getAttribute('data-sort-field'), table.getAttribute('data-sort-dir') ]; })()");
    const before = sort();

    ctx.evaluate("document.querySelector('.btn-tag-filter').click();");

    assert.equal(ctx.evaluate("document.getElementById('tag-filter-menu').matches(':popover-open')"), true, "precondition: the press opened the menu");
    assert.deepEqual(sort(), before, "the press on the funnel leaves the sort");

    ctx.evaluate("document.querySelector('#tag-filter-menu .tag-filter-checkbox').click(); document.getElementById('tag-filter-toggle').click();");

    assert.deepEqual(sort(), before, "and so do presses inside the menu");
  });

  test("a click on Show None unchecks every tag and reveals the playlist hint icon", async () => {

    await using ctx = await setupChannelsRuntime();

    const toggle = ctx.document.getElementById("tag-filter-toggle");

    assert.ok(toggle, "the Show None toggle should exist on the rendered page");

    ctx.evaluate("document.getElementById('tag-filter-toggle').click();");

    const checkedCount = ctx.evaluate("Array.from(document.querySelectorAll('.tag-filter-checkbox')).filter((cb) => cb.checked).length");

    assert.equal(ctx.document.querySelectorAll(".tag-filter-checkbox").length > 0, true, "the rendered page should carry tag filter checkboxes");
    assert.equal(checkedCount, 0, "clicking Show None should uncheck every tag");
    assert.equal(hiddenOf(ctx, "playlist-hint-btn"), false, "an active filter should reveal the playlist hint icon");
    assert.equal(toggle.textContent, "Show All", "the toggle should offer the inverse operation once the filter is active");
  });

  test("a click on the playlist hint icon opens the popover carrying the playlist URL", async () => {

    await using ctx = await setupChannelsRuntime();

    // The hint icon is only meaningful once a filter is active, so the row reaches that state through the toggle exactly as an operator would.
    ctx.evaluate("document.getElementById('tag-filter-toggle').click();");
    ctx.evaluate("document.getElementById('playlist-hint-btn').click();");

    const menu = ctx.document.querySelector(".playlist-hint-menu");

    assert.ok(menu, "the playlist hint menu should exist on the rendered page");
    assert.equal(menu.matches(":popover-open"), true, "clicking the hint icon should open the popover");
    assert.match(menu.textContent, /\/playlist\?tag=/, "the popover should carry the playlist URL for the active filter");
  });
});

describe("channels/setup: setup wizard handlers", () => {

  test("openSetupWizard opens the setup-modal on the first step: its words and the ranked list, by its grips, with Channel Website on it", async () => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openSetupWizard()");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "setup-modal must be visible after openSetupWizard");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-hint")?.textContent,
      "Check the streaming services you have and put them in the order you want. PrismCast tunes each channel from the first one that carries it.");
    assert.equal(ctx.document.querySelector("#setup-modal .wizard-description")?.textContent,
      "Set up your streaming services: rank the services you have, log in, and choose your channels.");
    assert.equal(onServiceStep(ctx), true, "the list shows");
    assert.ok(ctx.document.querySelector("#setup-service-list .service-list-ranked .service-row[data-tag=\"direct\"]"), "Channel Website is on it");
    assert.equal(ctx.document.querySelector("#setup-service-list .service-list-ranked .service-grip")?.tagName, "BUTTON", "a ranked row holds a grip");
    assert.equal(ctx.document.querySelector("#setup-service-list .service-arrow") !== null, false, "and no arrow");
    assert.equal(ctx.document.getElementById("setup-services-data")?.textContent.includes("enabled"), false, "the list says which services are on");
  });

  test("a move and a check save nothing until Next, which posts the whole list in its order, and the login steps count the services less Channel Website", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    installFetchSpy(ctx, { success: true });
    checkSetupServices(ctx);
    pressSetupGrip(ctx, "hulu", "ArrowUp");
    pressSetupGrip(ctx, "direct", "ArrowDown");

    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "the list saves nothing on its own");

    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((call) => call.method + " " + call.url), ["POST /config/service-order"]);
    assert.deepEqual(JSON.parse(calls[0]?.body ?? "null"), { services: [ "hulu", "direct", "fios" ] }, "the whole list, Channel Website in the place the user gave it");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Hulu", "the login steps walk the list's order");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-count")?.textContent, "Service 1 of 2", "and count the services less Channel Website");
  });

  test("Channel Website alone is refused with no request, the step asking for a service", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    installFetchSpy(ctx, { success: true });
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("setup-error")?.textContent, "Select at least one service.");
    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), []);
    assert.equal(onServiceStep(ctx), true, "the service step stays");
  });

  test("the list shows on the first step alone, and Back finds it as the user left it", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    checkSetupServices(ctx);
    installFetchSpy(ctx, { success: true });
    pressSetupGrip(ctx, "hulu", "ArrowUp");
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.getElementById('setup-service-list').hidden"), true, "the login step hides the list");

    ctx.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"back\"]').click();");

    assert.equal(onServiceStep(ctx), true, "Back shows the list again");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#setup-service-list .service-list-ranked .service-row')).map((row) => " +
      "row.getAttribute('data-tag'))"), [ "direct", "hulu", "fios" ], "as the user left it");
  });

  test("skipSetup POSTs /config/channels/setup-completed and closes the wizard", async () => {

    await using ctx = await setupChannelsRuntime();

    /* Open the wizard via the public entry point so the closure-scoped controller is in the open state when we call skipSetup. Without the open call, the
     * close from skipSetup would still execute (closing twice is a no-op) but we want to assert the open->closed transition. The wizard stands in the Channels
     * tab's panel, and the page shows no dialog an inactive tab holds, so the tab shows first.
     */
    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openSetupWizard()");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the wizard is open");

    installFetchSpy(ctx, { success: true });
    ctx.evaluate("window.harnessExports.skipSetup()");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/config/channels/setup-completed");
    assert.equal(call.method, "POST");
    assert.equal(dialogOpen(ctx, "setup-modal"), false, "setup-modal must close after skip");
  });

  test("finishSetup POSTs /config/channels/setup-completed, closes the wizard, and applies the returned patch via channelTable", async () => {

    /* The finish path: POST setup-completed, close the wizard, then apply the returned patch via channelTable.applyPatch. The total-count element already exists
     * on the page (it's part of the channel-table summary). The spy records each request and answers a patch with a known total, and we witness the application
     * via the rendered count text. The stub's patch carries no render, so it holds no place in the order and applies as it arrives. The wizard stands in the
     * Channels tab's panel, and the page shows no dialog an inactive tab holds, so the tab shows first.
     */
    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openSetupWizard()");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the wizard is open");

    installFetchSpy(ctx, { patch: { counts: { disabled: 0, enabled: 7, predefined: 5, total: 7, user: 2 }, rows: [], scopeCounts: {} }, success: true });
    ctx.evaluate("window.harnessExports.finishSetup()");
    await ctx.flushAsync();

    assert.deepEqual((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).map(({ method, url }) => method + " " + url),
      ["POST /config/channels/setup-completed"], "Finish sends one POST to /config/channels/setup-completed");
    assert.equal(dialogOpen(ctx, "setup-modal"), false);
    assert.equal(ctx.document.getElementById("total-count")?.textContent, "7", "patch.counts.total must land in #total-count");
    assert.equal(ctx.document.getElementById("user-count")?.textContent, ", 2 user", "patch.counts.user must land in #user-count with the 'user' suffix");
  });

  /* Skip and Finish each end the wizard on a page of its own for each way the request ends: a refusal at a server failure's status, a request that fails, and a
   * landing the settings file did not take, whose answer carries the unsaved-change sentence. The page goes on from the wizard however the request ends, so a
   * refusal and a failed request say nothing to a person. Each page shows the Channels tab, whose panel holds the wizard, and reads the wizard and the toasts
   * once the request has ended.
   */
  const endSetup = async (act: "finishSetup" | "skipSetup", route: Parameters<typeof routeFetch>[1][string]): Promise<{ open: boolean;
    toasts: ReturnType<typeof settled>["toasts"]; }> => {

    await using ctx = await setupChannelsRuntime();

    showChannelsTab(ctx);
    ctx.evaluate("window.harnessExports.openSetupWizard()");

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the wizard is open");

    routeFetch(ctx, { "/config/channels/setup-completed": route });
    ctx.evaluate("window.harnessExports." + act + "()");
    await ctx.flushAsync();

    return { open: dialogOpen(ctx, "setup-modal"), toasts: settled(ctx).toasts };
  };
  const refused = { body: { error: "The settings file could not be read.", success: false }, ok: false, status: 500 };
  const unsaved = { body: { persistenceWarning: UNSAVED_CHANGE_WARNING, success: true } };

  test("a Skip the server refuses or whose request fails closes the wizard and says nothing, and a landed Skip the settings file did not take shows the " +
    "unsaved-change warning", async () => {

    assert.deepEqual(await endSetup("skipSetup", refused), { open: false, toasts: [] }, "a refused Skip closes the wizard and says nothing");
    assert.deepEqual(await endSetup("skipSetup", { throws: true }), { open: false, toasts: [] }, "and so does one whose request fails");
    assert.deepEqual(await endSetup("skipSetup", unsaved), { open: false, toasts: [{ text: UNSAVED_CHANGE_WARNING, type: "warning" }] },
      "a landed Skip the settings file did not take closes the wizard and shows the warning alone, as a warning");
  });

  test("a Finish the server refuses or whose request fails closes the wizard and says nothing, and a landed Finish the settings file did not take shows the " +
    "unsaved-change warning", async () => {

    assert.deepEqual(await endSetup("finishSetup", refused), { open: false, toasts: [] }, "a refused Finish closes the wizard and says nothing");
    assert.deepEqual(await endSetup("finishSetup", { throws: true }), { open: false, toasts: [] }, "and so does one whose request fails");
    assert.deepEqual(await endSetup("finishSetup", unsaved), { open: false, toasts: [{ text: UNSAVED_CHANGE_WARNING, type: "warning" }] },
      "a landed Finish the settings file did not take closes the wizard and shows the warning alone, as a warning");
  });

  test("a service selection the server refuses keeps the service step and shows the refusal's reason", async () => {

    // The list's save answers 400 with its refusal, so the step's validation resolves to the server's reason rather than advancing to the login step.
    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    checkSetupServices(ctx);
    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve(" + JSON.stringify({ error: UNKNOWN_SERVICE_MESSAGE, success: false }) +
      ") });");
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("setup-error")?.textContent, UNKNOWN_SERVICE_MESSAGE, "the step shows the server's reason");
    assert.equal(hiddenOf(ctx, "setup-error"), false, "the reason is visible");
    assert.equal(onServiceStep(ctx), true, "the service step stays, and the login step is not rendered");
  });

  test("a service selection the server refuses without a reason keeps the service step and shows the fallback reason", async () => {

    // The list's save answers with a refusal that carries no reason, so the step's validation resolves to the refusal path's own fallback sentence.
    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    checkSetupServices(ctx);
    ctx.evaluate("window.fetch = () => Promise.resolve({ ok: false, json: () => Promise.resolve({ success: false }) });");
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("setup-error")?.textContent, "Failed to save your services.", "the step shows the fallback reason");
    assert.equal(hiddenOf(ctx, "setup-error"), false, "the reason is visible");
    assert.equal(onServiceStep(ctx), true, "the service step stays, and the login step is not rendered");
  });

  test("a service selection whose save never reaches the server keeps the service step and shows why", async () => {

    // The list's save rejects before any answer arrives, so the step's validation resolves to its own words and the rejection's reason rather than advancing.
    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    checkSetupServices(ctx);
    ctx.evaluate("window.fetch = () => Promise.reject(new Error('Network down.'));");
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    assert.equal(ctx.document.getElementById("setup-error")?.textContent, "Failed to save your services: Network down.", "the step shows why the save failed");
    assert.equal(hiddenOf(ctx, "setup-error"), false, "the reason is visible");
    assert.equal(onServiceStep(ctx), true, "the service step stays, and the login step is not rendered");
  });

  test("a saved service selection with a persistence warning advances to the login step and toasts the warning", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    checkSetupServices(ctx);
    installFetchSpy(ctx, { persistenceWarning: "The service selection could not be saved to disk.", success: true });
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Fios TV", "the wizard advances to the login step");
    assert.ok(toast, "the persistence warning is toasted");
    assert.ok(toast.classList.contains("warning"), "as a warning");
    assert.match(toast.textContent, /The service selection could not be saved to disk\./);
  });

  test("Next on the login step lands on Finish, because the last step's content holds no control", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    showChannelsPanel(ctx);
    await openSetupLoginStep(ctx);
    ctx.evaluate("document.getElementById('setup-next').focus(); document.getElementById('setup-next').click();");
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector("#setup-content .wizard-step-summary"), "precondition: Next reaches the last step");
    assert.equal(ctx.evaluate("document.activeElement.id"), "setup-finish", "the shown Finish holds the focus");
  });

  test("Back from the last step keeps its marker clickable, and a press on it goes there", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    showChannelsPanel(ctx);
    await openSetupLoginStep(ctx);
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();
    ctx.evaluate("document.querySelector('#setup-modal [data-wizard-role=\"back\"]').click();");

    const marker = "document.querySelector('#setup-modal .wizard-step[data-step=\"3\"]')";

    assert.equal(ctx.evaluate("!" + marker + ".disabled && " + marker + ".classList.contains('clickable')"), true, "the last step stays visited");

    ctx.evaluate(marker + ".click();");
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector("#setup-content .wizard-step-summary"), "the press draws the last step");
  });

  test("Log in on the login step lands on the waiting step's Done once it draws, and Done on the next service's Log in", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    const action = (name: string): string => "document.querySelector('#setup-content [data-click-action=\"" + name + "\"]')";

    showChannelsPanel(ctx);
    await openSetupLoginStep(ctx);
    ctx.evaluate(action(ACTIONS.authStart) + ".focus(); " + action(ACTIONS.authStart) + ".click();");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === " + action(ACTIONS.authDone)), true, "the waiting step's Done holds the focus");

    ctx.evaluate("document.activeElement.click();");
    await ctx.flushAsync();

    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Hulu", "precondition: Done moves to the next service");
    assert.equal(ctx.evaluate("document.activeElement === " + action(ACTIONS.authStart)), true, "the next service's Log in holds the focus");
  });
});

describe("channels/setup: the Setup Wizard's login step", () => {

  test("Log in posts /auth/login with the service tag alone and renders the waiting state on success", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    await openSetupLoginStep(ctx);
    clickSetupAction(ctx, ACTIONS.authStart);
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.equal(calls.length, 1);

    const call = calls[0]!;

    assert.equal(call.url, "/auth/login");
    assert.equal(call.method, "POST");
    assert.equal(call.contentType, "application/json");
    assert.deepEqual(JSON.parse(call.body ?? "null"), { service: "fios" }, "the request should name only the service, the server choosing its page");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-spinner")?.textContent, "Finish logging in to Fios TV in the Chrome browser window...",
      "the waiting state should ask the user to finish logging in to the service");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-hint")?.textContent,
      "PrismCast starts no new streams, recordings included, until you click Done or Skip.", "and warn that new streams wait for the step's Done or Skip");
    assert.ok(ctx.document.querySelector("#setup-content [data-click-action=\"" + ACTIONS.authDone + "\"]"), "the waiting state should offer Done");
  });

  test("a Log in that lands arms no interval, so the step polls nothing while its waiting state shows", async () => {

    // The landing loader records every interval the page arms in window.harnessIntervals, so the handles before and after the press read whether one was armed.
    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    const armed = (): number[] => ctx.evaluateJson("Array.from(window.harnessIntervals.keys())") as number[];

    await openSetupLoginStep(ctx);

    const before = armed();

    clickSetupAction(ctx, ACTIONS.authStart);
    await ctx.flushAsync();

    assert.ok(ctx.document.querySelector("#setup-content .wizard-spinner"), "precondition: the login landed and the waiting state shows");
    assert.deepEqual(armed(), before, "the page holds the intervals it held before the press");
  });

  test("a failed start toasts the server's error and keeps the login step", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    await openSetupLoginStep(ctx, { error: "Chrome is not connected.", success: false });
    clickSetupAction(ctx, ACTIONS.authStart);
    await ctx.flushAsync();

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "a failed start should toast");
    assert.match(toast.textContent, /Could not start login: Chrome is not connected\./);
    assert.ok(ctx.document.querySelector("#setup-content .wizard-spinner") === null, "a failed start should not render the waiting state");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Fios TV", "the step should stay on the same service");
    assert.ok(ctx.document.querySelector("#setup-content [data-click-action=\"" + ACTIONS.authStart + "\"]"), "the step should still offer Log in");
  });

  test("Done posts /auth/done and advances to the next service", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    await openSetupLoginStep(ctx);
    clickSetupAction(ctx, ACTIONS.authStart);
    await ctx.flushAsync();
    clickSetupAction(ctx, ACTIONS.authDone);
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((c) => c.method + " " + c.url), [ "POST /auth/login", "POST /auth/done" ]);
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Hulu", "Done should advance to the next service");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-count")?.textContent, "Service 2 of 2");
  });

  test("Skip posts /auth/done and advances, past the last service to the summary step", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    await openSetupLoginStep(ctx);
    clickSetupAction(ctx, ACTIONS.authSkip);
    await ctx.flushAsync();

    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Hulu", "Skip should advance to the next service");

    clickSetupAction(ctx, ACTIONS.authSkip);
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((c) => c.method + " " + c.url), [ "POST /auth/done", "POST /auth/done" ]);
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-summary")?.textContent, "Selected 2 services.",
      "Skip on the last service should advance to the summary step");
  });

  test("Escape on the login step closes the wizard as its X does, posting /auth/done and leaving setup unfinished for the next load", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    showChannelsPanel(ctx);
    await openSetupLoginStep(ctx);
    pressKey(ctx, "Escape");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((c) => c.method + " " + c.url), ["POST /auth/done"], "the close ends the login and marks nothing complete");
    assert.equal(dialogOpen(ctx, "setup-modal"), false, "Escape closes the wizard");
  });

  test("closing the wizard on the login step posts /auth/done", async () => {

    await using ctx = await setupChannelsRuntime({ setupServices: LOGIN_STEP_SERVICES });

    await openSetupLoginStep(ctx);
    ctx.evaluate("document.querySelector('#setup-modal .wizard-close').click();");
    await ctx.flushAsync();

    const calls = ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[];

    assert.deepEqual(calls.map((c) => c.method + " " + c.url), ["POST /auth/done"]);
    assert.equal(dialogOpen(ctx, "setup-modal"), false, "the close button should close the wizard");
  });

  test("a service the list gives no domain is skipped without a request", async () => {

    // A tag with no metadata in the service list carries its tag as its name and no domain, the shape the server embeds for it, and its row in the list is one the server
    // renders for a list naming it, which this one is made from.
    await using ctx = await setupChannelsRuntime({ setupServices: [ { displayName: "customtag", tag: "customtag" }, ...LOGIN_STEP_SERVICES ] });

    ctx.evaluate("window.harnessExports.openSetupWizard()");
    ctx.evaluate("(() => { const row = document.querySelector('#setup-service-list .service-row[data-tag=\"hulu\"]').cloneNode(true); " +
      "row.setAttribute('data-tag', 'customtag'); document.querySelector('#setup-service-list .service-list-other').prepend(row); })();");
    checkSetupServices(ctx, [ "customtag", "fios", "hulu" ]);
    installFetchSpy(ctx);
    clickWizardNext(ctx, "setup-modal");
    await ctx.flushAsync();
    installFetchSpy(ctx);

    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "customtag");

    clickSetupAction(ctx, ACTIONS.authStart);
    await ctx.flushAsync();

    assert.deepEqual(ctx.evaluateJson("window.harnessFetchCalls"), [], "a service with no domain should make no request");
    assert.equal(ctx.document.querySelector("#setup-content .wizard-step-provider-name")?.textContent, "Fios TV", "the step should move to the next service");
  });
});

describe("channels/tags: applyTagResponse", () => {

  test("updates the tag-manager-modal-content innerHTML and the tag-filter-menu innerHTML, then applies the patch", async () => {

    /* applyTagResponse is the helper used by both the tag manager (createTag, deleteTag, restoreTag, startTagRename) and the channel actions
     * (bulkToggleTag). It has these side effects: modalBody -> #tag-manager-modal-content innerHTML; filterContent -> #tag-filter-menu innerHTML, the user's
     * unchecked tags unchecked again, followed by channelTable.applyTagColumnFilter; rowMenuContent -> the row tag menu's boxes in #inline-tag-portal, each
     * keeping the tick it held; patch -> channelTable.applyPatch; and a toast carrying the server's message or the caller's fallback. We assert the modal body,
     * the filter menu, the patch and the toast.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "window.harnessExports.applyTagResponse({" +
      "  modalBody: '<div id=\"tmb-witness\">replaced modal</div>'," +
      "  filterContent: '<div id=\"tfm-witness\">replaced filter</div>'," +
      "  patch: { counts: { disabled: 0, enabled: 99, predefined: 50, total: 99, user: 1 } }" +
      "}, 'Tag updated.');"
    );

    assert.ok(ctx.document.getElementById("tmb-witness"), "modalBody must replace #tag-manager-modal-content innerHTML");
    assert.ok(ctx.document.getElementById("tfm-witness"), "filterContent must replace #tag-filter-menu innerHTML");
    assert.equal(ctx.document.getElementById("enabled-count")?.textContent, "99", "patch counts must land via channelTable.applyPatch");

    const toast = ctx.document.querySelector("#toast-container .toast");

    assert.ok(toast, "toast message must surface");
    assert.match(toast.textContent, /Tag updated\./);
  });

  test("the server's message wins over the caller's in a tag response's toast, and an empty one leaves the caller's", async () => {

    // A tag change's answer can carry the server's own sentence, the playlist's reload hint among it, which the toast shows in place of the caller's.
    await using ctx = await setupChannelsRuntime();

    const toastAfter = (message: string): unknown => {

      ctx.evaluate("document.getElementById('toast-container').replaceChildren(); window.harnessExports.applyTagResponse({ message: " + JSON.stringify(message) +
        ", success: true }, 'Tag updated.');");

      return ctx.evaluate("document.querySelector('#toast-container .toast').firstChild.textContent");
    };

    assert.equal(toastAfter("Tag created: News." + PLAYLIST_HINT), "Tag created: News." + PLAYLIST_HINT, "the server's message shows");
    assert.equal(toastAfter(""), "Tag updated.", "and an empty one leaves the caller's");
  });

  test("a response's menu keeps the tags the user unchecked, starts a new tag checked, drops a deleted one and filters by the kept selection", async () => {

    /* The menu content a response carries renders every tag checked, so the tags unchecked in the menu it replaces are unchecked again in the new one. The menu is
     * seeded with Kept and Gone unchecked, Gone being the tag the response deletes, and the response's menu renders Kept and the new Fresh checked. The rows
     * carry the tags the response leaves, so the one holding only Kept is filtered and the one holding Fresh is not.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.getElementById('tag-filter-menu').innerHTML = " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Kept\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Gone\">';" +
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<table><tbody>' + " +
      "'<tr id=\"display-row-tgr1\" data-channel-tags=\"Kept\"><td></td></tr>' + " +
      "'<tr id=\"display-row-tgr2\" data-channel-tags=\"Fresh\"><td></td></tr>' + " +
      "'</tbody></table>');"
    );
    ctx.evaluate("window.harnessExports.applyTagResponse({ filterContent: " + JSON.stringify(tagFilterContent([ "Fresh", "Kept" ])) + " }, 'Tag deleted: Gone');");

    assert.equal(ctx.evaluate("document.querySelector('.tag-filter-checkbox[data-tag=\"Kept\"]').checked"), false, "the tag the user unchecked should stay unchecked");
    assert.equal(ctx.evaluate("document.querySelector('.tag-filter-checkbox[data-tag=\"Fresh\"]').checked"), true, "a new tag should start checked");
    assert.ok(!ctx.document.querySelector(".tag-filter-checkbox[data-tag=\"Gone\"]"), "the deleted tag should drop out of the menu");
    assert.equal(ctx.document.getElementById("display-row-tgr1")?.classList.contains("tag-filtered"), true, "a row holding only the unchecked tag should be filtered");
    assert.equal(ctx.document.getElementById("display-row-tgr2")?.classList.contains("tag-filtered"), false, "a row holding the new checked tag should show");
  });

  test("an answer carrying an empty filter content leaves no box in the filter's menu and shows a row the filter hid", async () => {

    /* The server renders the filter's content empty for an empty vocabulary, so the answer to the last tag's delete carries an empty content. The menu is seeded
     * with that tag unchecked, which hides every row, and the row carries no tag, as the delete's patch renders it.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.getElementById('tag-filter-menu').innerHTML = '<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Last\">';" +
      "document.body.insertAdjacentHTML('beforeend', '<table><tbody><tr id=\"display-row-tle1\"><td></td></tr></tbody></table>');" +
      "window.harnessExports.channelTable.applyTagColumnFilter();"
    );

    assert.equal(ctx.document.getElementById("display-row-tle1")?.classList.contains("tag-filtered"), true, "precondition: the unchecked tag hides the row");

    ctx.evaluate("window.harnessExports.applyTagResponse({ filterContent: '' }, 'Tag deleted: Last');");

    assert.equal(ctx.document.querySelectorAll("#tag-filter-menu input[data-tag]").length, 0, "no box should stand for the deleted tag");
    assert.equal(ctx.document.getElementById("display-row-tle1")?.classList.contains("tag-filtered"), false, "the row the filter hid should show");
  });

  test("a rename keeps an unchecked tag unchecked under its new name, and its rows filtered", async () => {

    /* startTagRename hands its old and new names to applyTagResponse, whose menu content renders the new name checked. The menu is seeded with Old unchecked
     * beside Other checked, and the row carries the new name as the rename's patch would render it, so the row is filtered once the response lands.
     */
    await using ctx = await setupChannelsRuntime();

    ctx.evaluate(
      "document.getElementById('tag-filter-menu').innerHTML = " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Old\">' + " +
      "'<input type=\"checkbox\" class=\"tag-filter-checkbox\" data-tag=\"Other\" checked>';" +
      "document.body.insertAdjacentHTML('beforeend', " +
      "'<span id=\"trf-host\"><span id=\"trf-pill\">Old</span></span>' + " +
      "'<table><tbody><tr id=\"display-row-trf1\" data-channel-tags=\"Renamed\"><td></td></tr></tbody></table>');"
    );
    installFetchSpy(ctx, { filterContent: tagFilterContent([ "Other", "Renamed" ]), success: true });
    ctx.evaluate("window.harnessExports.startTagRename(document.getElementById('trf-pill'), 'Old')");
    ctx.evaluate(
      "const trfInput = document.querySelector('#trf-host input.tag-rename-input');" +
      "trfInput.value = 'Renamed';" +
      "trfInput.onkeydown({ key: 'Enter', preventDefault: () => {} });"
    );
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.querySelector('.tag-filter-checkbox[data-tag=\"Renamed\"]').checked"), false,
      "the renamed tag should stay unchecked under its new name");
    assert.equal(ctx.evaluate("document.querySelector('.tag-filter-checkbox[data-tag=\"Other\"]').checked"), true, "a tag the user left checked should stay checked");
    assert.equal(ctx.document.getElementById("display-row-trf1")?.classList.contains("tag-filtered"), true, "a row holding only the renamed tag should be filtered");
  });

  test("a rename by Enter lands on the renamed pill, a name holding a quote among them, the page left unscrolled", async () => {

    /* Each rename moves its tag to another place in the body, as the vocabulary's order does, so only the pill found by its new name, compared through the
     * dataset rather than a selector built from a name holding a quote, is the one the focus belongs on.
     */
    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "Beta", "Gamma" ]);
    recordFocusCalls(ctx);

    const rename = async (oldTag: string, newTag: string, after: readonly string[]): Promise<void> => {

      installFetchSpy(ctx, { modalBody: tagManagerBody(after), success: true });
      ctx.evaluate(tagControl(ACTIONS.startTagRename, oldTag) + ".click(); document.activeElement.value = " + JSON.stringify(newTag) + ";");
      pressKey(ctx, "Enter");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("document.activeElement === " + tagControl(ACTIONS.startTagRename, newTag)), true, newTag + "'s pill holds the focus");
      assert.equal(ctx.evaluateJson("window.harnessFocusCalls.at(-1)"), true, "the focus leaves the dialog's scroll where it stands");
    };

    await rename("Alpha", "Delta", [ "Beta", "Delta", "Gamma" ]);
    await rename("Beta", "Zulu \"Q\"", [ "Delta", "Gamma", "Zulu \"Q\"" ]);
  });

  test("a rename by Enter that changes a tag's case alone lands on the recased pill, and the tag's unchecked filter box stays unchecked under the new case", async () => {

    /* A case-only rename is the one whose names the server reads as the same tag and the page reads as two. The answer's body carries a tag another page added
     * since the Tag Manager opened, ahead of the renamed one, so only the pill found by its new name, and not the place the renamed tag's pill held, is the
     * rename's landing. The filter's menu is seeded with the renamed tag unchecked.
     */
    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "news" ]);
    ctx.evaluate("document.getElementById('tag-filter-menu').innerHTML = " + JSON.stringify(tagFilterContent([ "Alpha", "news" ])) + "; " +
      "document.querySelector('.tag-filter-checkbox[data-tag=\"news\"]').checked = false;");
    installFetchSpy(ctx, { filterContent: tagFilterContent([ "Alpha", "Beta", "News" ]), modalBody: tagManagerBody([ "Alpha", "Beta", "News" ]), success: true });
    ctx.evaluate(tagControl(ACTIONS.startTagRename, "news") + ".click(); document.activeElement.value = 'News';");
    pressKey(ctx, "Enter");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === " + tagControl(ACTIONS.startTagRename, "News")), true, "the recased pill holds the focus");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#tag-filter-menu .tag-filter-checkbox'), (box) => [ box.dataset.tag, box.checked ])"),
      [ [ "Alpha", true ], [ "Beta", true ], [ "News", false ] ], "the recased tag's box stays unchecked, the others as they stood or as the server drew them");
  });

  test("a Delete lands on the next tag's Delete, and the last tag's Delete on the one before it", async () => {

    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "Beta", "Gamma" ]);

    const remove = async (tag: string, after: readonly string[], landing: string): Promise<void> => {

      installFetchSpy(ctx, { modalBody: tagManagerBody(after), success: true });
      ctx.evaluate("(() => { const control = " + tagControl(ACTIONS.deleteTag, tag) + "; control.focus(); control.click(); })();");
      await ctx.flushAsync();

      assert.equal(ctx.evaluate("document.activeElement === " + tagControl(ACTIONS.deleteTag, landing)), true, "deleting " + tag + " lands on " + landing + "'s Delete");
    };

    await remove("Beta", [ "Alpha", "Gamma" ], "Gamma");
    await remove("Gamma", ["Alpha"], "Alpha");
  });

  test("a create by Enter lands on the new body's input", async () => {

    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, ["Alpha"]);
    installFetchSpy(ctx, { modalBody: tagManagerBody([ "Alpha", "Beta" ]), success: true });
    ctx.evaluate("document.getElementById('tag-manager-input').focus(); document.getElementById('tag-manager-input').value = 'Beta';");
    pressKey(ctx, "Enter");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 1, "precondition: Enter created the tag");
    assert.equal(ctx.evaluate("(document.activeElement === document.getElementById('tag-manager-input')) && (document.activeElement.value === '')"), true,
      "the new body's empty input holds the focus");
  });

  test("a focus outside the Tag Manager's body stays where it is", async () => {

    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "Beta" ]);
    installFetchSpy(ctx, { modalBody: tagManagerBody(["Alpha"]), success: true });
    ctx.evaluate("document.querySelector('#tag-manager-modal .wizard-buttons .btn-primary').focus(); window.harnessExports.deleteTag('Beta');");
    await ctx.flushAsync();

    assert.equal(ctx.evaluate("document.activeElement === document.querySelector('#tag-manager-modal .wizard-buttons .btn-primary')"), true, "Done keeps the focus");
  });

  test("a Delete lands on the Delete that takes its place, and the only tag's Delete on the new body's first control", async () => {

    await using ctx = await setupChannelsRuntime();

    const remove = async (tag: string, after: readonly string[]): Promise<void> => {

      installFetchSpy(ctx, { modalBody: tagManagerBody(after), success: true });
      ctx.evaluate("(() => { const control = " + tagControl(ACTIONS.deleteTag, tag) + "; control.focus(); control.click(); })();");
      await ctx.flushAsync();
    };

    openTagManagerWith(ctx, [ "Alpha", "Beta", "Gamma" ]);
    await remove("Alpha", [ "Beta", "Gamma" ]);

    assert.equal(ctx.evaluate("document.activeElement === " + tagControl(ACTIONS.deleteTag, "Beta")), true,
      "deleting the first tag lands on the Delete that takes its place");

    openTagManagerWith(ctx, ["Alpha"]);
    await remove("Alpha", []);

    assert.equal(ctx.evaluate("document.activeElement === document.getElementById('tag-manager-input')"), true, "deleting the only tag lands on the new tag's input");
  });

  test("a rename a blur sends leaves the focus, once it lands, on the control the blur moved it to", async () => {

    await using ctx = await setupChannelsRuntime();

    openTagManagerWith(ctx, [ "Alpha", "Beta" ]);
    installFetchSpy(ctx, { modalBody: tagManagerBody([ "Beta", "Delta" ]), success: true });
    ctx.evaluate(tagControl(ACTIONS.startTagRename, "Alpha") + ".click(); document.activeElement.value = 'Delta';");
    ctx.evaluate(tagControl(ACTIONS.deleteTag, "Beta") + ".focus();");
    await ctx.flushAsync();

    assert.equal((ctx.evaluateJson("window.harnessFetchCalls") as CapturedFetchCall[]).length, 1, "precondition: the blur sent the rename");
    assert.equal(ctx.evaluate("document.activeElement === " + tagControl(ACTIONS.deleteTag, "Beta")), true, "Beta's Delete keeps the focus");
  });
});

describe("channels/setup: auto-open of the Setup Wizard on first visit", () => {

  test("opens the setup-modal on IIFE init when data-setup-completed='false' (default state)", async () => {

    /* The setup-modal carries data-setup-completed='false' when CONFIG.channels.setupCompleted is false (the fresh-install default). The Setup Wizard's
     * start-up reads this attribute and calls openSetupWizard() as its last act. We confirm by NOT flipping the attribute (via the leaveSetupIncomplete option)
     * and asserting the modal shows once its tab does, since the page starts on the Overview.
     */
    await using ctx = await setupChannelsRuntime({ leaveSetupIncomplete: true });

    assert.equal(dialogOpen(ctx, "setup-modal"), false, "the opened wizard waits while the Overview shows");

    showChannelsTab(ctx);

    assert.equal(dialogOpen(ctx, "setup-modal"), true,
      "setup-modal must auto-open on first visit when setupCompleted is false");
  });

  test("does NOT open the setup-modal on IIFE init when data-setup-completed='true'", async () => {

    /* The negative case: setupChannelsRuntime() flips the attribute to 'true' before the page starts, so the auto-open branch is skipped and the modal
     * stays hidden.
     */
    await using ctx = await setupChannelsRuntime();

    assert.equal(dialogOpen(ctx, "setup-modal"), false,
      "setup-modal must NOT auto-open when setupCompleted is true");
  });

  test("a first visit's wizard shows the offered order though a list is saved", async () => {

    /* The load opens the wizard ahead of the Services tab's start-up, handing it the rows the server offered, so the open reads no saved list. The row plants a
     * saved list on the Services panel, which the Services tab reads as the list the server last accepted, ranking services of Other Services ahead of Channel
     * Website, so a wizard that read it would rank them.
     */
    await using ctx = await setupChannelsRuntime({ beforeScripts: (page) => {

      page.evaluate("(() => { const tags = (rows) => Array.from(document.querySelectorAll('#setup-service-list ' + rows + ' .service-row'), " +
        "(row) => row.getAttribute('data-tag')); window.harnessOffered = tags('.service-list-ranked'); " +
        "window.harnessSaved = [ ...tags('.service-list-other').slice(0, 2), 'direct' ]; " +
        "document.querySelector('#channels-subtab-services [data-service-order]').setAttribute('data-service-order', JSON.stringify(window.harnessSaved)); })();");
    }, leaveSetupIncomplete: true });

    const saved = ctx.evaluateJson("window.harnessSaved") as string[];

    assert.equal(saved.length, 3, "precondition: the saved list ranks services of Other Services ahead of Channel Website");
    assert.deepEqual(ctx.evaluateJson("window.harnessExports.readSavedServiceOrder()"), saved, "precondition: the Services tab reads the planted list as the saved one");

    showChannelsTab(ctx);

    assert.equal(dialogOpen(ctx, "setup-modal"), true, "precondition: the load opened the wizard, which shows with its tab");
    assert.deepEqual(ctx.evaluateJson("Array.from(document.querySelectorAll('#setup-service-list .service-list-ranked .service-row'), " +
      "(row) => row.getAttribute('data-tag'))"), ctx.evaluateJson("window.harnessOffered"), "the wizard ranks the rows the server offered");
  });
});

describe("setupChannelsRuntime: a script that throws during setup", () => {

  test("rejects the setup and closes its page", async () => {

    await checkThrowingSetupClosesPage(setupChannelsRuntime);
  });
});
