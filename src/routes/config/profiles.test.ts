/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profiles.test.ts: Unit tests for the user-profile UI generators and the route-aggregator wiring in profiles.ts. The HTML generators are pure
 * functions of the user-profile registry and the channel listing - both empty in a fresh test process - so we exercise them through the public exports
 * and verify the rendered HTML shape, escaping, and embedded JSON shapes. Of the handlers the route-aggregator setupProfileRoutes registers, we invoke the
 * listing, and the save, delete, import, export and test routes up to a pre-I/O validation branch, directly via the Express stub. A final group stands up a
 * profile store on a temporary data directory, where the save route runs through its write (mutateProfiles) and the Custom Profiles panel renders what the
 * store holds. The other continuations past those branches remain untested here: the disk-mutating ones (deleteUserProfile, importServicePack), the export's
 * (exportServicePack) and the test route's browser one (startLoginMode). The test check route's row starts login mode on a stub browser set in through
 * setLoginDeps and reads the selectors its evaluate hands getLoginPage's page. The test done route has no row here, so its continuation (endLoginMode) is
 * untested too.
 */

import type { Browser, Page } from "puppeteer-core";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginState, setLoginDeps, startLoginMode } from "../../browser/window/loginMode.ts";
import { generateCustomProfilesPanel, generateProfileToolbar, generateProfileWizardModal, setupProfileRoutes } from "./profiles.ts";
import { initializeUserProfiles, mutateProfiles, validateProfile } from "../../config/profiles/userProfiles.ts";
import { makeExpressStub, makeReqRes } from "../http/express.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { ChannelSelectionConfig } from "../../types/index.ts";
import { PROFILE_CATEGORIES } from "../../types/index.ts";
import type { ProfileWizardData } from "./profiles.shared.ts";
import { URL_REQUIRED_MESSAGE } from "../../config/channels/channelValidation.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import os from "node:os";
import path from "node:path";
import { resolveProfile } from "../../config/profiles/profiles.ts";

// The open tag of the profile wizard's data block.
const WIZARD_DATA_OPEN = "<script type=\"application/json\" id=\"profile-wizard-data\">";

/* Reads the profile wizard's data block from the modal HTML: the JSON between the block's open tag and the end tag that closes it, which no value inside it can
 * write, because the block's writer escapes each "<".
 */
function wizardData(html: string): ProfileWizardData {

  const start = html.indexOf(WIZARD_DATA_OPEN);

  assert.ok(start >= 0, "the modal carries the profile wizard's data block");

  const from = start + WIZARD_DATA_OPEN.length;

  return JSON.parse(html.slice(from, html.indexOf("</script>", from))) as ProfileWizardData;
}

/* The Express stub helper (makeExpressStub) is a shared cross-cutting test helper imported from ../express.helpers.ts. It records every route registration AND
 * captures handler references so individual handlers can be invoked with synthetic req/res for branch-coverage tests. Wiring tests below use only `calls`;
 * handler-invocation tests use `invoke(method, path, req)`.
 */

describe("generateCustomProfilesPanel", () => {

  test("returns a non-empty HTML string in a clean test environment (no user profiles installed)", () => {

    // The fresh test process has no user-profile file loaded, so getUserProfiles() and getUserDomains() both return empty objects. The renderer must
    // still produce valid HTML with the import modal and the empty-state copy.
    const html = generateCustomProfilesPanel();

    assert.ok(html.length > 0, "panel should render even with no user profiles");
    assert.ok(typeof html === "string", "panel returns a string");
  });

  test("renders the New Profile and Import toolbar buttons when no user profiles exist", () => {

    // The toolbar renders every button whatever the user holds, hiding Export while they hold no profile. New Profile and Import must always appear.
    const html = generateProfileToolbar();

    assert.match(html, /New Profile/, "toolbar has the New Profile button");
    assert.match(html, /Import/, "toolbar has the Import button");
  });

  test("renders the empty-state copy when no user profiles exist", () => {

    const html = generateCustomProfilesPanel();

    assert.match(html, /No custom services installed/, "empty-state title");
    assert.match(html, /Custom services let you add support/, "empty-state description text");
  });

  test("does NOT render the channel-table heading row when no user profiles exist (early return)", () => {

    // Boundary: the function early-returns before emitting the table when profileKeys.length is 0. No <thead> markup should appear.
    const html = generateCustomProfilesPanel();

    assert.doesNotMatch(html, /<thead>/, "no table header rendered for empty profile list");
  });

  test("emits the import modal even when no user profiles exist (always-rendered)", () => {

    // The import modal is unconditionally rendered - import is available even with no profiles. Confirm the modal id is present.
    const html = generateCustomProfilesPanel();

    assert.match(html, /id="import-modal"/, "import modal is always rendered");
  });

  test("does NOT emit the export modal when no user profiles exist (gated)", () => {

    // The export modal is rendered only when there are profiles to export. Confirm absence in the empty case.
    const html = generateCustomProfilesPanel();

    assert.doesNotMatch(html, /id="export-modal"/, "export modal is gated on profile presence");
  });

  test("includes the panel description with the Profile Builder hint", () => {

    const html = generateCustomProfilesPanel();

    assert.match(html, /Profile Builder/, "description references the Profile Builder wizard");
    assert.match(html, /service pack/, "description references service-pack import");
  });
});

describe("generateProfileWizardModal", () => {

  test("returns a non-empty HTML string", () => {

    const html = generateProfileWizardModal();

    assert.ok(html.length > 0, "wizard modal should render");
    assert.ok(typeof html === "string", "returns a string");
  });

  test("declares all five wizard steps in order: Base, Strategy, Flags, Domain, Save", () => {

    // The step indicator drives the client-side wizard controller. Reordering or dropping a step would break navigation logic that depends on these
    // labels. Lock the order.
    const html = generateProfileWizardModal();
    const baseIdx = html.indexOf(">Base<");
    const strategyIdx = html.indexOf(">Strategy<");
    const flagsIdx = html.indexOf(">Flags<");
    const domainIdx = html.indexOf(">Domain<");
    const saveIdx = html.indexOf(">Save<");

    assert.ok(baseIdx > -1, "Base step present");
    assert.ok(strategyIdx > baseIdx, "Strategy follows Base");
    assert.ok(flagsIdx > strategyIdx, "Flags follows Strategy");
    assert.ok(domainIdx > flagsIdx, "Domain follows Flags");
    assert.ok(saveIdx > domainIdx, "Save follows Domain");
  });

  test("uses the wizard-modal id and the New Service Profile title", () => {

    const html = generateProfileWizardModal();

    assert.match(html, /id="wizard-modal"/, "modal id is wizard-modal");
    assert.match(html, /New Service Profile/, "title text is the wizard heading");
  });

  test("declares Back, Next, Save, and Save & Test buttons via the controller wiring", () => {

    // The controller-managed buttons (Back, Next) declare data-wizard-role for closure-scoped handlers. Both Save buttons carry the same data-click-action
    // ("save-profile") and differentiate via data-with-test ("false" for plain Save, "true" for Save & Test). The registered handler reads target.dataset.withTest
    // to decide whether to invoke the test path. The rendered HTML carries no inline onclick attribute on any button.
    const html = generateProfileWizardModal();

    assert.match(html, /id="wizard-back"/, "Back button");
    assert.match(html, /id="wizard-next"/, "Next button");
    // Extract each Save button's tag so we can check the attributes inside, independent of attribute order.
    const saveTag = (/<button[^>]*id="wizard-save"[^>]*>/).exec(html)?.[0] ?? "";
    const saveTestTag = (/<button[^>]*id="wizard-save-test"[^>]*>/).exec(html)?.[0] ?? "";

    assert.ok(saveTag, "Save button is rendered");
    assert.ok(saveTestTag, "Save & Test button is rendered");
    assert.match(saveTag, /data-click-action="save-profile"/, "plain Save dispatches save-profile");
    assert.match(saveTag, /data-with-test="false"/, "plain Save carries withTest=false");
    assert.match(saveTestTag, /data-click-action="save-profile"/, "Save & Test dispatches save-profile");
    assert.match(saveTestTag, /data-with-test="true"/, "Save & Test carries withTest=true");
    assert.doesNotMatch(html, /onclick=/, "no wizard button carries an inline onclick attribute");
  });

  test("embeds the wizard registries as JSON in a single <script> data block", () => {

    // The data-driven wizard draws categories, profile groupings, strategies, and fields from one data block, which it reads as the page starts.
    const html = generateProfileWizardModal();

    assert.equal(html.split(WIZARD_DATA_OPEN).length - 1, 1, "the registries reach the page in one data block");
    assert.deepEqual(Object.keys(wizardData(html)).toSorted(), [ "categories", "fields", "profiles", "strategies" ], "the block carries each registry");
  });

  test("the embedded category registry is PROFILE_CATEGORIES itself", () => {

    /* The wizard renders its base-profile headings and category prose from this registry, so what the page carries has to be the same table the dropdown and
     * the profile reference render server-side.
     */
    const html = generateProfileWizardModal();
    const categories = wizardData(html).categories;

    assert.deepEqual(categories, JSON.parse(JSON.stringify(PROFILE_CATEGORIES)), "the embedded registry round-trips to the table");
  });

  test("strategy registry includes the three user-configurable strategies (tileClick, thumbnailRow, none)", () => {

    // Service-specific strategies (foxGrid, slingGrid, etc.) are builtin only and must NOT appear in the wizard. This test confirms that tileClick,
    // thumbnailRow, and none are present; the sibling test below confirms the named builtin-only strategies are absent.
    const html = generateProfileWizardModal();

    assert.match(html, /"id":"tileClick"/, "tileClick strategy");
    assert.match(html, /"id":"thumbnailRow"/, "thumbnailRow strategy");
    assert.match(html, /"id":"none"/, "none strategy");
  });

  test("strategy registry does NOT include the service-specific builtin strategies", () => {

    // Negative test: foxGrid, slingGrid, hboGrid, etc. are builtin-only strategies that must never appear in the user-facing wizard. Their absence
    // is structurally important - showing them would let users pick strategies that require code support beyond what the wizard configures.
    const html = generateProfileWizardModal();

    assert.doesNotMatch(html, /"id":"foxGrid"/, "foxGrid is excluded");
    assert.doesNotMatch(html, /"id":"slingGrid"/, "slingGrid is excluded");
    assert.doesNotMatch(html, /"id":"hboGrid"/, "hboGrid is excluded");
    assert.doesNotMatch(html, /"id":"youtubeGrid"/, "youtubeGrid is excluded");
  });

  test("field registry includes every user-configurable boolean flag", () => {

    // The flags step exposes selectReadyVideo, lockVolumeProperties, clickToPlay, needsIframeHandling, waitForNetworkIdle. Lock them all so renaming or
    // removing any of them fails this test, and hold the retired fullscreen request flag absent, since a checkbox for it would change nothing.
    const html = generateProfileWizardModal();

    assert.match(html, /"id":"selectReadyVideo"/, "selectReadyVideo flag");
    assert.match(html, /"id":"lockVolumeProperties"/, "lockVolumeProperties flag");
    assert.match(html, /"id":"clickToPlay"/, "clickToPlay flag");
    assert.match(html, /"id":"needsIframeHandling"/, "needsIframeHandling flag");
    assert.match(html, /"id":"waitForNetworkIdle"/, "waitForNetworkIdle flag");
    assert.doesNotMatch(html, /"id":"useRequestFullscreen"/, "the retired useRequestFullscreen flag is not offered");
  });

  test("embedded profile data filters to source=builtin only", () => {

    // The filter `(p.source === "builtin")` excludes user-defined profiles from the wizard. With no user profiles loaded in the test process this is
    // equivalent to "include everything", but we lock the structural shape of the embedded JSON: each top-level category key is present, even if
    // empty.
    const html = generateProfileWizardModal();

    assert.match(html, /"standard":\[/, "standard category present in embedded JSON");
    assert.match(html, /"embedded":\[/, "embedded category present");
    assert.match(html, /"multiChannel":\[/, "multiChannel category present");
    assert.match(html, /"special":\[/, "special category present");
    assert.match(html, /"custom":\[/, "custom category present");
  });

  test("declares a wizard-error region for client-side validation messages", () => {

    const html = generateProfileWizardModal();

    assert.match(html, /id="wizard-error"/, "wizard-error element is rendered");
  });

  test("declares the wizard-content container with the configured id", () => {

    const html = generateProfileWizardModal();

    assert.match(html, /id="wizard-content"/, "content area uses the configured id");
  });

  test("returns a deterministic string across two calls (repeat-safe renderer)", () => {

    // The wizard modal renderer pulls from getProfiles(), which sorts its output. Two calls in the same process must produce byte-identical HTML so
    // diffs in client-rendered output are caused by data changes, not renderer flakiness.
    const a = generateProfileWizardModal();
    const b = generateProfileWizardModal();

    assert.equal(a, b, "two calls produce identical HTML");
  });

  test("field registry exposes the hide-selector and dismiss-selector text fields", () => {

    // hideSelector and dismissSelector are text-type entries in the unified field registry - the wizard renders them as inputs and round-trips their values. The
    // dismissSelector field is what lets a user configure per-site modal dismissal from the builder.
    const html = generateProfileWizardModal();
    const fields = wizardData(html).fields;

    const byId = new Map(fields.map((field) => [ field.id, field ]));

    assert.equal(byId.get("hideSelector")?.type, "text", "hideSelector is a text field");
    assert.equal(byId.get("dismissSelector")?.type, "text", "dismissSelector is a text field");
  });

  test("every wizard profile field is a SiteProfile field accepted by validateProfile", () => {

    /* The registry-subset rule: the wizard must never render a field the validator would reject, or a complete-object resave would 400. Each field id is fed
     * through the real validateProfile as a single-field profile on a builtin base, which must come back with no error at all. This is the guard that keeps
     * the blessed complete-object round-trip from surfacing a builder-authored field as a validation error.
     */
    const html = generateProfileWizardModal();
    const fields = wizardData(html).fields;

    for(const field of fields) {

      const value = (field.type === "boolean") ? true : "x";
      const errors = validateProfile("wizard-subset-test", { extends: "standard", [field.id]: value });

      assert.deepEqual(errors, [], "wizard field '" + field.id + "' must be a valid SiteProfile field");
    }
  });

  test("every wizard strategy field id is a legal ChannelSelectionConfig key", () => {

    /* The strategy fields the wizard renders are written into channelSelection, so each id must be a real ChannelSelectionConfig key. The Record type forces every
     * config key to be listed (a renamed or removed key is a compile error here), and the runtime membership check asserts that the serialized registry only renders
     * legal keys.
     */
    const configKeys: Record<keyof ChannelSelectionConfig, true> = {

      listSelector: true, matchSelector: true, playSelector: true, scrollSelector: true, scrollTarget: true, scrollToBottom: true, strategy: true
    };

    const html = generateProfileWizardModal();
    const strategies = wizardData(html).strategies;

    for(const strategy of strategies) {

      for(const field of strategy.fields) {

        assert.ok(field.id in configKeys, "strategy field '" + field.id + "' must be a ChannelSelectionConfig key");
      }
    }
  });
});

describe("setupProfileRoutes", () => {

  test("registers the documented profile endpoints", () => {

    /* The aggregator wires:
     *   GET    /config/profiles
     *   POST   /config/profiles
     *   DELETE /config/profiles/:key
     *   POST   /config/profiles/restore
     *   POST   /config/profiles/import
     *   GET    /config/profiles/export
     *   POST   /config/profiles/test
     *   POST   /config/profiles/test/check
     *   POST   /config/profiles/test/done
     * We assert each registration so a removal or rename surfaces as a test failure.
     */
    const { app, calls } = makeExpressStub();

    setupProfileRoutes(app as never);

    const has = (method: string, path: string): boolean => calls.some((c) => (c.method === method) && (c.path === path));

    assert.ok(has("get", "/config/profiles"), "GET /config/profiles is registered");
    assert.ok(has("post", "/config/profiles"), "POST /config/profiles is registered");
    assert.ok(has("delete", "/config/profiles/:key"), "DELETE /config/profiles/:key is registered");
    assert.ok(has("post", "/config/profiles/restore"), "POST /config/profiles/restore is registered");
    assert.ok(has("post", "/config/profiles/import"), "POST /config/profiles/import is registered");
    assert.ok(has("get", "/config/profiles/export"), "GET /config/profiles/export is registered");
    assert.ok(has("post", "/config/profiles/test"), "POST /config/profiles/test is registered");
    assert.ok(has("post", "/config/profiles/test/check"), "POST /config/profiles/test/check is registered");
    assert.ok(has("post", "/config/profiles/test/done"), "POST /config/profiles/test/done is registered");
  });

  test("registers exactly the documented number of routes (no extras, no drops)", () => {

    // Assert the registration count so a route added or removed forces a test update. Nine registrations as enumerated above.
    const { app, calls } = makeExpressStub();

    setupProfileRoutes(app as never);

    assert.equal(calls.length, 9, "expected exactly 9 routes registered");
  });

  test("does not throw on a stub Express app", () => {

    // Defensive check: any synchronous call inside the registered handler factories that throws would surface here.
    const { app } = makeExpressStub();

    assert.doesNotThrow(() => {

      setupProfileRoutes(app as never);
    }, "registration should be side-effect-free at the app-stub level");
  });
});

/* The validation paths in setupProfileRoutes return 4xx envelopes before touching disk-backed state (mutateProfiles, deleteUserProfile). Those paths are pure
 * functions of req shape modulo the in-memory user-profile/domain maps, both of which are empty in a fresh test process. We exercise them via the stub's
 * invoke helper, which constructs a minimal req and captures the JSON envelope written to res.
 */
describe("setupProfileRoutes - validation handlers (invoked via Express stub)", () => {

  test("POST /config/profiles - rejects an empty key with 400", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key: "", profile: { extends: "default" } } });

    assert.equal(result.statusCode, 400);
    assert.deepEqual(result.body, { error: "Profile key is required.", success: false });
  });

  test("POST /config/profiles - rejects a missing key with 400", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { profile: { extends: "default" } } });

    assert.equal(result.statusCode, 400);
    assert.match((result.body as { error: string }).error, /Profile key is required/);
  });

  test("POST /config/profiles - rejects a missing profile object with 400", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key: "myprofile" } });

    assert.equal(result.statusCode, 400);
    assert.match((result.body as { error: string }).error, /Profile definition is required/);
  });

  test("POST /config/profiles - rejects a non-object profile with 400", async () => {

    // The handler checks the profile with the plain-object predicate. A string or number for the profile field is a structural rejection.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key: "myprofile", profile: "not an object" } });

    assert.equal(result.statusCode, 400);
    assert.match((result.body as { error: string }).error, /Profile definition is required/);
  });

  test("DELETE /config/profiles/:key - returns 400 when no key parameter is present", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    // Express normally guarantees req.params["key"] is populated for a path like /config/profiles/:key, but the handler defensively guards against the empty
    // case. We exercise that guard directly by passing an empty params map.
    const result = await invoke("delete", "/config/profiles/:key", { params: { key: "" } });

    assert.equal(result.statusCode, 400);
    assert.match((result.body as { error: string }).error, /Profile key is required/);
  });

  test("DELETE /config/profiles/:key - returns 404 when the profile does not exist", async () => {

    // No user profiles are loaded in a fresh test process, so any key lookup misses and the handler returns 404.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("delete", "/config/profiles/:key", { params: { key: "nonexistent-profile" } });

    assert.equal(result.statusCode, 404);
    assert.equal((result.body as { error: string }).error, "Only a custom profile can be deleted.");
  });

  test("POST /config/profiles/import - rejects malformed pack data with 400 and includes parser errors", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    // An empty body fails parseServicePack validation. The handler sends its lead sentence with the parser's error list after it, one item per line.
    const result = await invoke("post", "/config/profiles/import", { body: {} });

    assert.equal(result.statusCode, 400);
    assert.equal((result.body as { error: string }).error, "A service pack imports only when every part of it is valid.\nA service pack must have a name.\n" +
      "A service pack's version must be an integer.\nA service pack must hold at least one profile.");
  });

  test("POST /config/profiles/test - refuses a request with no URL, answering 400 with the required-URL sentence", async () => {

    // The URL validator refuses the empty URL before the route opens a browser tab, so the row needs no login-mode double.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles/test", { body: {} });

    assert.equal(result.statusCode, 400);
    assert.deepEqual(result.body, { error: URL_REQUIRED_MESSAGE, success: false });
  });

  test("POST /config/profiles/test - refuses an address naming a scheme other than the web's, answering 400 with the protocol sentence", async () => {

    // The page sends an address that names its own scheme as typed, so the URL validator refuses it here, before the route opens a browser tab.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles/test", { body: { url: "ftp://example.com" } });

    assert.equal(result.statusCode, 400);
    assert.deepEqual(result.body, { error: "URL must use http or https protocol.", success: false });
  });

  test("a text field that is not text reads as empty, answering the route's required sentence with 400", async () => {

    // The save's key, the test's URL and the export's profile list are each read as text, so a value of another type reaches no string method.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const save = await invoke("post", "/config/profiles", { body: { key: 7, profile: { extends: "standard" } } });

    assert.equal(save.statusCode, 400, "the save answers 400");
    assert.deepEqual(save.body, { error: "Profile key is required.", success: false });

    const profileTest = await invoke("post", "/config/profiles/test", { body: { url: 7 } });

    assert.equal(profileTest.statusCode, 400, "the test answers 400");
    assert.deepEqual(profileTest.body, { error: URL_REQUIRED_MESSAGE, success: false });

    const exported = await invoke("get", "/config/profiles/export", { query: { profile: [ "first", "second" ] } });

    assert.equal(exported.statusCode, 400, "the export answers 400");
    assert.deepEqual(exported.body, { error: "Profile key is required (use ?profile=key).", success: false });
  });

  test("POST /config/profiles - every string the profile carries is sanitized before validation, channelSelection included", async () => {

    /* The save path cleans the submitted profile in place before anything reads it, so the object the test hands to the handler is the object we assert on
     * afterwards. We steer the request into a validation rejection (an extends that names no builtin profile) so the row stops before the disk-writing
     * continuation, which is outside this file's harness - the sanitizing has already run by then, because it runs before the key and profile validators.
     *
     * The selectors below are the ones a hand-written field list leaves out, and each carries both kinds of contamination the sanitizer exists for: surrounding
     * padding, and an invisible character that trimming alone would not remove. matchSelector is included so the row covers the whole block rather than only
     * the members a named list would have missed.
     */
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const channelSelection = {

      listSelector: "  .channels-tab\u200B  ",
      matchSelector: "  img[src*=\"{channel}\"]\u200B  ",
      playSelector: "  .play-button\uFEFF  ",
      scrollSelector: "  h4\u200B  ",
      scrollTarget: "  Live Channels\uFEFF  ",
      strategy: "  tileClick  "
    };
    const profile = { channelSelection, extends: "  no-such-builtin\u200B  ", hideSelector: "  .ad-overlay\uFEFF  " };
    const result = await invoke("post", "/config/profiles", { body: { key: "myprofile", profile } });

    assert.equal(result.statusCode, 400, "the row stops at profile validation, after the sanitizing and before any disk write");

    assert.equal(channelSelection.listSelector, ".channels-tab", "listSelector is sanitized");
    assert.equal(channelSelection.matchSelector, "img[src*=\"{channel}\"]", "matchSelector is sanitized");
    assert.equal(channelSelection.playSelector, ".play-button", "playSelector is sanitized");
    assert.equal(channelSelection.scrollSelector, "h4", "scrollSelector is sanitized");
    assert.equal(channelSelection.scrollTarget, "Live Channels", "scrollTarget is sanitized");
    assert.equal(channelSelection.strategy, "tileClick", "the strategy literal comes back valid rather than padded");
    assert.equal(profile.extends, "no-such-builtin", "the profile's own top-level strings are sanitized too");
    assert.equal(profile.hideSelector, ".ad-overlay", "including the ones the wizard writes");
  });

  test("POST /config/profiles - a domain mapping's strings are sanitized through the same sweep", async () => {

    /* Domain mappings go through the same helper as the profile, so this row is the third call site's assertion. The mapping is validated after the profile, so
     * we give the profile a valid shape and let the domain reference a profile nobody knows in order to stop before the disk write.
     */
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const mapping = { dismissSelector: "  .cookie-banner\u200B  ", profile: "  no-such-profile\uFEFF  ", service: "  Example TV\u200B  " };
    const body = { domains: { "example.test": mapping }, key: "myprofile", profile: { extends: "standard" } };
    const result = await invoke("post", "/config/profiles", { body });

    assert.equal(result.statusCode, 400, "the row stops at domain validation, after the sanitizing");

    assert.equal(mapping.dismissSelector, ".cookie-banner", "dismissSelector is sanitized");
    assert.equal(mapping.service, "Example TV", "service is sanitized");
    assert.equal(mapping.profile, "no-such-profile", "and the profile reference is sanitized before it is looked up");
  });

  test("POST /config/profiles - refuses an array for the profile with the required sentence", async () => {

    // An array is an object to typeof, so only the plain-object predicate tells it from a profile.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key: "myprofile", profile: [{ extends: "standard" }] } });

    assert.equal(result.statusCode, 400);
    assert.deepEqual(result.body, { error: "Profile definition is required.", success: false });
  });

  // The sanitize sweep assigns into each object it is handed, so each part of the save that must be an object answers its own sentence when it is not one.
  for(const [ description, body, sentence ] of [

    [ "a channel selection that is text", { key: "myprofile", profile: { channelSelection: "tileClick", extends: "standard" } },
      "A profile's channel selection must be a JSON object." ],
    [ "a channel selection that is a list", { key: "myprofile", profile: { channelSelection: ["tileClick"], extends: "standard" } },
      "A profile's channel selection must be a JSON object." ],
    [ "domain mappings that are text", { domains: "example.test", key: "myprofile", profile: { extends: "standard" } }, "Domain mappings must be a JSON object." ],
    [ "domain mappings that are a number", { domains: 5, key: "myprofile", profile: { extends: "standard" } }, "Domain mappings must be a JSON object." ],
    [ "a mapping that is null", { domains: { "example.test": null }, key: "myprofile", profile: { extends: "standard" } },
      "Domain 'example.test': The mapping must be a JSON object." ],
    [ "a mapping that is a number", { domains: { "example.test": 5 }, key: "myprofile", profile: { extends: "standard" } },
      "Domain 'example.test': The mapping must be a JSON object." ]
  ] as const) {

    test("POST /config/profiles - refuses " + description + " with 400 and its sentence", async () => {

      const { app, invoke } = makeExpressStub();

      setupProfileRoutes(app as never);

      const result = await invoke("post", "/config/profiles", { body });

      assert.equal(result.statusCode, 400);
      assert.deepEqual(result.body, { error: sentence, success: false });
    });
  }

  test("GET /config/profiles - returns success: true with empty arrays in a fresh test process", async () => {

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("get", "/config/profiles", {});

    assert.equal(result.statusCode, 200);
    assert.equal((result.body as { success: boolean }).success, true);
    assert.ok(Array.isArray((result.body as { profiles: unknown[] }).profiles), "profiles is an array");
    assert.equal(typeof (result.body as { domains: unknown }).domains, "object", "domains is an object");
  });
});

describe("setupProfileRoutes - the selector check against the login page", () => {

  test("POST /config/profiles/test/check - checks each selector as the profile save stores it, and a value that is no string as posted", async () => {

    /* Login mode starts on a stub browser whose page records what each evaluate is handed and counts one element for every selector, so the row reads the
     * selectors the route hands the page. The text selectors carry what the save's sweep removes, an invisible character and padding, and the number reaches
     * the page as the sweep leaves it.
     */
    const handed: unknown[] = [];
    const page = {

      close: async (): Promise<void> => undefined,
      evaluate: async (_check: unknown, selectors: Record<string, unknown>): Promise<Record<string, number>> => {

        handed.push(selectors);

        return Object.fromEntries(Object.keys(selectors).map((name) => [ name, 1 ]));
      },
      goto: async (): Promise<null> => null,
      isClosed: (): boolean => false,
      off: (): void => undefined,
      on: (): void => undefined
    } as unknown as Page;

    setLoginDeps({

      getBrowserInstance: (): Browser => ({ connected: true, newPage: async (): Promise<Page> => page }) as unknown as Browser,
      openLoginPage: async (): Promise<Page> => page,
      prepareLoginPage: async (): Promise<void> => undefined,
      restartBrowserIfImpairedAndIdle: async (): Promise<void> => undefined,
      syncWindowVisibility: async (): Promise<void> => undefined
    });

    try {

      assert.deepEqual(await startLoginMode("https://example.test/live"), { success: true }, "precondition: login mode starts on the stub page");

      const { app, invoke } = makeExpressStub();

      setupProfileRoutes(app as never);

      const result = await invoke("post", "/config/profiles/test/check", { body: { selectors: { dismissSelector: 5, matchSelector: ".cell\u200B",
        playSelector: "  .play  " } } });

      assert.deepEqual(handed, [{ dismissSelector: 5, matchSelector: ".cell", playSelector: ".play" }],
        "the page is handed each text selector as the save stores it and the number as posted");
      assert.equal(result.statusCode, 200, "the check answers");
      assert.deepEqual(result.body, { results: { dismissSelector: { count: 1, valid: true }, matchSelector: { count: 1, valid: true },
        playSelector: { count: 1, valid: true } }, success: true }, "with a success carrying each selector's count");
    } finally {

      clearLoginState();
    }
  });
});

describe("setupProfileRoutes and generateCustomProfilesPanel over a profile store (temporary data directory)", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-profile-routes-test-"));

    initializeDataDir(dir);
    await initializeUserProfiles();
  });

  // Each row loads its profiles from its own directory, and the reload after the removal reads a missing file, which leaves the store empty again for any row
  // that relies on a fresh process.
  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
    await initializeUserProfiles();
  });

  test("POST /config/profiles - saves a new profile named toString as created, and resolution applies its flags", async () => {

    // A profile name is user data, so a name every object inherits is neither a builtin profile nor a custom one the store holds.
    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key: "toString", profile: { extends: "standard", selectReadyVideo: true } } });

    assert.equal(result.statusCode, 200, "the save succeeds: " + JSON.stringify(result.body));
    assert.equal((result.body as { message: string }).message, "Profile 'toString' created successfully.");
    assert.equal(resolveProfile("toString").selectReadyVideo, true, "the saved profile's flag applies at resolution");
  });

  test("generateCustomProfilesPanel - a domain mapped onto toString leaves the panel rendering", async () => {

    // The mapping names a profile the store does not hold, beside one it does, so the panel reaches its domain grouping rather than the empty state.
    await mutateProfiles((data) => {

      data.domains["example.com"] = { profile: "toString" };
      data.profiles["myService"] = { extends: "standard" };
    });

    const html = generateCustomProfilesPanel();

    assert.match(html, /<strong>myService<\/strong>/, "the panel lists the profile the store holds");
  });

  test("each profile's Edit and Delete name their profile to a screen reader", async () => {

    await mutateProfiles((data) => {

      data.profiles["named-profile"] = { extends: "standard" };
    });

    const html = generateCustomProfilesPanel();

    assert.match(html, /aria-label="Edit profile named-profile" data-click-action="edit-user-profile" data-profile-key="named-profile"/u, "Edit names it");
    assert.match(html, /aria-label="Delete profile named-profile" data-click-action="delete-user-profile" data-profile-key="named-profile"/u, "and so does Delete");
  });

  test("POST /config/profiles - saves a held profile whose key falls outside the key rule as updated", async () => {

    // The key rule governs a new name, so a profile saved before the rule stays editable under the key the store holds.
    const key = "My_Profile";

    await mutateProfiles((data) => {

      data.profiles[key] = { extends: "standard" };
    });

    const { app, invoke } = makeExpressStub();

    setupProfileRoutes(app as never);

    const result = await invoke("post", "/config/profiles", { body: { key, profile: { extends: "standard", selectReadyVideo: true } } });

    assert.equal(result.statusCode, 200, "the save succeeds: " + JSON.stringify(result.body));
    assert.equal((result.body as { message: string }).message, "Profile 'My_Profile' updated successfully.");
    assert.equal(resolveProfile(key).selectReadyVideo, true, "the update is what resolution reads");
  });

  // The export answers the pack as a download rather than in the envelope, so each row reads the body the handler sends.
  const exportNames: [string, string | string[]][] = [ [ "empty", "" ], [ "only whitespace", "   " ], [ "a repeated query value", [ "first", "second" ] ] ];

  for(const [ description, name ] of exportNames) {

    test("GET /config/profiles/export - a name that is " + description + " leaves the pack its default name", async () => {

      await mutateProfiles((data) => {

        data.profiles["myService"] = { extends: "standard" };
      });

      const { app, routes } = makeExpressStub();

      setupProfileRoutes(app as never);

      const exportRoute = routes.find((route) => (route.method === "get") && (route.path === "/config/profiles/export"));
      const { req, res, send } = makeReqRes();

      assert.ok(exportRoute, "the export route is registered");

      req.query = { name, profile: "myService" };

      await exportRoute.handler(req, res);

      assert.equal((JSON.parse(send.mock.calls[0]?.arguments[0] as string) as { name: string }).name, "myService");
    });
  }
});
