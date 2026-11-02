/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * blockedPage.test.ts: Unit tests for the blocked-page classifier. The pure decision core (decideBlockedPage) is exercised directly over constructed signals, the
 * in-page collector (collectSignInContainers) runs against synthetic happy-dom documents, and the full classifyBlockedPage pipeline runs against a DOM-backed page
 * stub whose evaluate executes the real in-page functions (the marker check, the CMP probe, the embed-gate locator, and the collector) on fixture markup - so the
 * acceptance fixtures below exercise the production decision path end to end without a browser.
 */
import type { BlockedPageSignals, SignInContainerRecord } from "./blockedPage.ts";
import { afterEach, beforeEach, describe, mock, test } from "node:test";
import { classifyBlockedPage, collectSignInContainers, decideBlockedPage } from "./blockedPage.ts";
import { firstOf, withDocument } from "../testing.helpers.ts";
import type { Page } from "puppeteer-core";
import { Window } from "happy-dom";
import assert from "node:assert/strict";
import { fiosProvider } from "./tuning/fios.ts";
import { hboProvider } from "./tuning/hbo.ts";
import { huluProvider } from "./tuning/hulu.ts";
import { setImmediate as immediate } from "node:timers/promises";
import { yttvProvider } from "./tuning/youtubeTv.ts";

// The collector arguments the production adapter passes. Mirrored here so collector tests exercise the same bounds production uses.
const COLLECTOR_ARGS = { maxDepth: 6, textLimit: 500 };

// Builds the baseline signal set - every field inert - so each test overrides exactly the signals its scenario turns on.
function makeSignals(overrides: Partial<BlockedPageSignals> = {}): BlockedPageSignals {

  return {

    consentOverlayPresent: false,
    containers: [],
    indicatorHostMatched: false,
    indicatorSelectorMatched: false,
    landedUrl: "https://www.example.test/guide",
    requestedUrl: "https://www.example.test/guide",
    ...overrides
  };
}

// A container record that satisfies the generic shape rule's email arm (text entry + submit + sign-in phrasing).
const QUALIFYING_CONTAINER: SignInContainerRecord = { hasPasswordInput: false, hasSubmitAffordance: true, hasTextEntry: true, text: "Enter your email Continue" };

/* Builds a Page stub backed by a happy-dom document: url() returns the landed URL, and evaluate executes the real serialized in-page function against the fixture
 * document, recording the function's name. This runs the production marker check, CMP probe, embed-gate locator, and container collector unmocked, so the
 * classification fixtures below exercise the same code a live page would.
 */
function makeDomBackedPage(html: string, landedUrl: string): { evaluateCalls: string[]; page: Page } {

  const window = new Window();

  window.document.body.innerHTML = html;

  const calls = { evaluateCalls: [] as string[] };
  const globalSlot = globalThis as { document?: unknown };

  const page = {

    evaluate: async (fn: (arg: never) => unknown, arg?: unknown): Promise<unknown> => {

      calls.evaluateCalls.push(fn.name);
      globalSlot.document = window.document;

      try {

        return fn(arg as never);
      } finally {

        delete globalSlot.document;
      }
    },
    url: (): string => landedUrl
  } as unknown as Page;

  return { evaluateCalls: calls.evaluateCalls, page };
}

describe("decideBlockedPage", () => {

  test("a provider host indicator classifies authWall with the landed host and path in the evidence", () => {

    /* Traced path: decideBlockedPage's (a) branch - the indicatorHostMatched disjunct returns authWall before any other signal is consulted. Dropping the branch
     * would fall through to unknown here since every other signal is inert. The evidence carries host and path only - the query string holds per-session tokens
     * that do not belong in a log.
     */
    const result = decideBlockedPage(makeSignals({ indicatorHostMatched: true, landedUrl: "https://auth.example.test/login?challenge=abc123" }));

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /auth\.example\.test\/login/, "evidence names the landed host and path");
    assert.doesNotMatch(result.evidence, /challenge|abc123|https:/, "evidence carries neither the query string nor the scheme");
  });

  test("a provider selector indicator classifies authWall", () => {

    // Traced path: the (a) branch's indicatorSelectorMatched disjunct.
    const result = decideBlockedPage(makeSignals({ indicatorSelectorMatched: true }));

    assert.equal(result.kind, "authWall");
  });

  test("indicators outrank a consent overlay (decision order a before b)", () => {

    /* Traced path: with both signals set, the (a) branch must return before the (b) branch is reached. Swapping the order would return consentOverlay here.
     */
    const result = decideBlockedPage(makeSignals({ consentOverlayPresent: true, indicatorHostMatched: true }));

    assert.equal(result.kind, "authWall");
  });

  test("a consent overlay outranks a qualifying sign-in container (decision order b before c)", () => {

    /* Traced path: with consent present AND a qualifying container, the (b) branch must return before the container scan in (c). Swapping the order would return
     * authWall here - the ordering exists because a CMP banner can mask a wall we cannot see through, and consent is the actionable signal.
     */
    const result = decideBlockedPage(makeSignals({ consentOverlayPresent: true, containers: [QUALIFYING_CONTAINER] }));

    assert.equal(result.kind, "consentOverlay");
  });

  test("a container with text entry, a submit affordance, and sign-in phrasing classifies authWall", () => {

    // Traced path: the (c) branch's conjunction arm. Removing any conjunct's check would still pass here; the negative tests below assert each conjunct.
    const result = decideBlockedPage(makeSignals({ containers: [QUALIFYING_CONTAINER] }));

    assert.equal(result.kind, "authWall");
  });

  test("a container with a password input classifies authWall without any phrasing", () => {

    // Traced path: the (c) branch's hasPasswordInput arm, which qualifies outright.
    const result = decideBlockedPage(makeSignals({ containers: [{ hasPasswordInput: true, hasSubmitAffordance: false, hasTextEntry: false, text: "" }] }));

    assert.equal(result.kind, "authWall");
  });

  test("a container missing the submit affordance does not classify (conjunct assertion)", () => {

    // Traced path: the hasSubmitAffordance conjunct in (c). A mutation dropping it would classify this signal set as authWall.
    const result = decideBlockedPage(makeSignals({ containers: [{ hasPasswordInput: false, hasSubmitAffordance: false, hasTextEntry: true, text: "Sign in" }] }));

    assert.equal(result.kind, "unknown");
  });

  test("a container without sign-in phrasing does not classify (conjunct assertion)", () => {

    // Traced path: the SIGN_IN_PHRASING_RE test in (c). A mutation dropping it would classify any submit-bearing email form - including a newsletter - as a wall.
    const newsletter: SignInContainerRecord = { hasPasswordInput: false, hasSubmitAffordance: true, hasTextEntry: true, text: "Get our weekly newsletter" };
    const result = decideBlockedPage(makeSignals({ containers: [newsletter] }));

    assert.equal(result.kind, "unknown");
  });

  test("a landed URL differing from the requested URL never classifies on its own", () => {

    /* Traced path: with every container/consent/indicator signal inert, the decision must fall through (d) to unknown even though the URL changed - the
     * landed-URL-differs signal strengthens evidence but never suffices alone (auth.fox.com and fox.com share a registrable domain; redirects alone are the
     * brittleness this module deliberately avoids).
     */
    const result = decideBlockedPage(makeSignals({ landedUrl: "https://auth.example.test/somewhere", requestedUrl: "https://www.example.test/guide" }));

    assert.equal(result.kind, "unknown");
  });

  test("the redirect note strengthens generic-shape evidence when the landed host differs", () => {

    // Traced path: the redirectNote composition inside (c) - both locations appear in the evidence, as host and path, when hosts differ.
    const redirected = { containers: [QUALIFYING_CONTAINER], landedUrl: "https://auth.example.test/login?token=xyz", requestedUrl: "https://www.example.test/guide" };
    const result = decideBlockedPage(makeSignals(redirected));

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /auth\.example\.test\/login/, "evidence names the landed host and path");
    assert.match(result.evidence, /instead of the requested www\.example\.test\/guide/, "evidence names the requested location it was redirected away from");
    assert.doesNotMatch(result.evidence, /token|xyz/, "evidence does not carry the query string");
  });

  test("no signals at all classifies unknown", () => {

    assert.equal(decideBlockedPage(makeSignals()).kind, "unknown");
  });
});

describe("collectSignInContainers", () => {

  test("reports the container around an email input with a submit affordance and its own text", () => {

    /* The Fox auth wall reconstruction (per the captured shape): a card with an "Enter Your Email" heading, an email input, and a Continue button. The collector
     * must resolve the card as the container (nearest submit-bearing ancestor) and carry its text so the decision core's phrasing test can match.
     */
    const fixture = "<main><div class=\"auth-card\"><h1>Enter Your Email</h1><input id=\"email-input\" type=\"email\" placeholder=\"Enter your email\">" +
      "<button type=\"button\">Continue</button><button type=\"button\">Activate with ESPN</button></div></main>";

    const records = withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS));

    assert.equal(records.length, 1, "one record for the one qualifying input");

    const record = firstOf(records, "sign-in container record");

    assert.equal(record.hasTextEntry, true, "seeded by an email input");
    assert.equal(record.hasSubmitAffordance, true, "the card carries the Continue button");
    assert.match(record.text, /Enter Your Email/, "the container's own text is carried for the phrasing test");
  });

  test("scopes the container to the enclosing form - a footer newsletter form never absorbs a header sign-in link", () => {

    /* The page-wide co-occurrence negative: an email form in the footer plus a "Sign In" link in the header. The collector must report the footer form's own text
     * only - the closest("form") resolution (and the body/documentElement exclusion behind it) is the mutation under test, since a page-level container would leak
     * the header's "Sign In" into the record and flip the decision core's phrasing test.
     */
    const fixture = "<header><a href=\"/login\">Sign In</a></header><div class=\"guide\"><button>NBC</button><button>ABC</button></div>" +
      "<footer><form class=\"newsletter\"><p>Get our weekly newsletter.</p><input type=\"email\" placeholder=\"you@example.com\">" +
      "<button type=\"submit\">Subscribe</button></form></footer>";

    const records = withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS));

    assert.equal(records.length, 1, "the newsletter form yields the only record");
    assert.doesNotMatch(records[0]?.text ?? "", /Sign In/, "the header link's text never enters the footer container's record");
  });

  test("reports a password input's container without needing phrasing", () => {

    const fixture = "<div class=\"login-box\"><input type=\"password\"><button>Go</button></div>";

    const records = withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS));

    assert.equal(records.length, 1);
    assert.equal(records[0]?.hasPasswordInput, true);
  });

  test("skips hidden inputs and inputs inside hidden subtrees (honeypot guard)", () => {

    const fixture = "<div hidden><input type=\"password\"><button>Go</button></div><div><input type=\"text\" hidden><button>Go</button></div>";

    const records = withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS));

    assert.deepEqual(records, [], "hidden inputs never seed a record");
  });

  test("returns no records for a guide-like page with no inputs", () => {

    const fixture = "<nav><a href=\"/signin\">Sign In</a></nav><div class=\"guide\"><button>NBC</button><button>ABC</button><button>CBS</button></div>";

    assert.deepEqual(withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS)), [], "no inputs, no records");
  });

  test("ignores non-credential input types (search, checkbox, radio)", () => {

    const fixture = "<form><input type=\"search\"><input type=\"checkbox\"><input type=\"radio\"><button>Filter</button></form>";

    assert.deepEqual(withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS)), [], "non-credential inputs never seed a record");
  });
});

describe("classifyBlockedPage - acceptance fixtures through the full pipeline", () => {

  test("the Fox auth wall reconstruction classifies authWall (generic shape, no provider indicators)", async () => {

    /* Acceptance criterion: the captured Fox One wall shape - "Enter Your Email" heading, email input, Continue button, landed on auth.fox.com after requesting
     * fox.com/live/channels - must classify authWall through the generic container-scoped rule with no Fox-specific indicators declared. The evidence must name
     * the landed URL and the redirect.
     */
    const fixture = "<main><div class=\"auth-card\"><h1>Enter Your Email</h1><input id=\"email-input\" type=\"email\" placeholder=\"Enter your email\">" +
      "<button type=\"button\">Continue</button><button type=\"button\">Activate with ESPN</button></div></main>";

    const { page } = makeDomBackedPage(fixture, "https://auth.fox.com/foxone/auth");
    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.fox.com/live/channels" });

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /auth\.fox\.com/, "evidence names the landed URL");
  });

  test("a wall whose sign-in phrasing lives in a terms-of-use sentence inside the form classifies authWall (gerund arm)", async () => {

    /* The faithful Fox One form shape: the "Enter Your Email" heading sits OUTSIDE the form, so the container's own text carries only the terms-of-use sentence
     * ("By entering your email and clicking Continue..."). The phrasing rule's gerund arm ("entering your email") is the mutation under test - without it, this
     * container has a text entry and a submit affordance but no matching phrasing, and the classification falls to unknown.
     */
    const fixture = "<div class=\"auth-layout\"><h2>Enter Your Email</h2><form><label for=\"e\">Email</label><input id=\"e\" type=\"email\" " +
      "placeholder=\"Enter your email\"><p>By entering your email and clicking &quot;Continue&quot;, you are agreeing to the Terms of Use and Privacy " +
      "Policy.</p><button type=\"submit\">Continue</button></form></div>";

    const { page } = makeDomBackedPage(fixture, "https://auth.fox.com/foxone/auth");
    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.fox.com/live/channels" });

    assert.equal(result.kind, "authWall");
  });

  test("a normal guide shape classifies unknown", async () => {

    const fixture = "<div class=\"guide\"><button>NBC</button><button>ABC</button><button>CBS</button><button>Fox News</button></div>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a guide with a newsletter footer form and a sign-in nav link classifies unknown (page-wide co-occurrence rejected)", async () => {

    /* Acceptance criterion: the second negative fixture. The email input, the submit affordance, and sign-in phrasing all exist on the page, but never within one
     * container - so the container-scoped rule must not match. A page-wide co-occurrence implementation would classify this as authWall.
     */
    const fixture = "<header><a href=\"/login\">Sign In</a></header><div class=\"guide\"><button>NBC</button><button>ABC</button></div>" +
      "<footer><form class=\"newsletter\"><p>Get our weekly newsletter.</p><input type=\"email\" placeholder=\"you@example.com\">" +
      "<button type=\"submit\">Subscribe</button></form></footer>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a Didomi CMP banner classifies consentOverlay (via the composed consentOverlayPresent probe)", async () => {

    /* Acceptance criterion: the CMP fixture. The classifier composes consent.ts's consentOverlayPresent - the #didomi-host container from the CMP registry's
     * detect selector is what fires here, exercised unmocked against the fixture DOM.
     */
    const fixture = "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><button id=\"didomi-notice-disagree-button\">Disagree</button></div></div>" +
      "<div class=\"guide\"></div>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "consentOverlay");
  });

  test("a provider host indicator match skips every page probe (lazy collection)", async () => {

    /* Efficiency assertion: when the landed host matches a declared indicator, the classification is decided before any page.evaluate runs. The evaluateCalls counter
     * asserts the lazy-collection contract - a regression that collected all signals eagerly would record probe calls here.
     */
    const { evaluateCalls, page } = makeDomBackedPage("<div></div>", "https://auth.example.test/login");
    const result = await classifyBlockedPage(page, { indicators: { hosts: ["auth.example.test"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
    assert.equal(evaluateCalls.length, 0, "no page probes ran once the host indicator decided");
  });

  test("a provider selector indicator classifies authWall against the fixture DOM", async () => {

    const { page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { indicators: { selectors: [".provider-wall"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
  });

  test("subdomain host patterns match per cookie-domain semantics", async () => {

    // The pattern "example.test" must match the landed host "auth.example.test" (any subdomain), per the documented matching rule.
    const { page } = makeDomBackedPage("<div></div>", "https://auth.example.test/login");
    const result = await classifyBlockedPage(page, { indicators: { hosts: ["example.test"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
  });
});

describe("classifyBlockedPage - a declared selector counts only when its match is rendered", () => {

  // The guide address every row requests and lands on, so no redirect strengthens or decides anything.
  const GUIDE_URL = "https://www.example.test/guide";

  // happy-dom omits the HTML rendering rule Chrome's own stylesheet applies to the hidden attribute, so the hidden-attribute rows supply it.
  const HIDDEN_ATTRIBUTE_RULE = "<style>[hidden] { display: none; }</style>";

  // A marker hidden each way the rendered-only rule rules out, with every other signal inert: no consent overlay and no form.
  const HIDDEN_MARKERS = [
    [ "the hidden attribute", HIDDEN_ATTRIBUTE_RULE + "<div class=\"provider-wall\" hidden><button>Sign In</button></div>" ],
    [ "a hidden-attribute ancestor", HIDDEN_ATTRIBUTE_RULE + "<div hidden><div class=\"provider-wall\"><button>Sign In</button></div></div>" ],
    [ "display: none", "<div class=\"provider-wall\" style=\"display: none\"><button>Sign In</button></div>" ],
    [ "a display: none ancestor", "<div style=\"display: none\"><div class=\"provider-wall\"><button>Sign In</button></div></div>" ],
    [ "visibility: hidden", "<div class=\"provider-wall\" style=\"visibility: hidden\"><button>Sign In</button></div>" ],
    [ "zero opacity", "<div class=\"provider-wall\" style=\"opacity: 0\"><button>Sign In</button></div>" ]
  ] as const;

  test("a shown match classifies authWall through the one marker probe, ahead of every other probe", async () => {

    /* Traced path: the marker probe's evaluate answers true for a plain, unstyled element, and the decision is taken before the consent and collector probes run.
     * This row asserts first that happy-dom reads an unstyled fixture element as shown, so every hidden row below is meaningful.
     */
    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"provider-wall\"><button>Sign In</button></div>", GUIDE_URL);
    const result = await classifyBlockedPage(page, { indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /provider auth wall selector matched/, "the evidence names the selector indicator");
    assert.deepEqual(evaluateCalls, ["isAnySelectorRendered"], "the marker probe is the only evaluate");
  });

  for(const [ form, fixture ] of HIDDEN_MARKERS) {

    test("a match hidden by " + form + " does not classify", async () => {

      // Traced path: checkVisibility answers false for the only match, so the marker probe answers false and the page falls through to the generic probes.
      const { page } = makeDomBackedPage(fixture, GUIDE_URL);
      const result = await classifyBlockedPage(page, { indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

      assert.equal(result.kind, "unknown");
    });
  }

  test("a shown match beside a hidden one classifies authWall", async () => {

    // Any rendered match counts, so a hidden copy of the marker elsewhere on the page never masks a shown one.
    const fixture = "<div class=\"provider-wall\" style=\"display: none\"></div><div class=\"provider-wall\"><button>Sign In</button></div>";
    const { page } = makeDomBackedPage(fixture, GUIDE_URL);
    const result = await classifyBlockedPage(page, { indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
  });

  test("an invalid selector ahead of a shown one still classifies authWall", async () => {

    /* Traced path: the page rejects the first selector as invalid, which counts as no match for that selector alone. A probe querying every selector in one
     * call, or one without the per-selector catch, would throw here and degrade the whole classification to unknown.
     */
    const { page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", GUIDE_URL);
    const result = await classifyBlockedPage(page, { indicators: { selectors: [ "[[invalid", ".provider-wall" ] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
  });

  test("the host indicator decides first, and no evaluate runs even when selectors are declared", async () => {

    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", "https://auth.example.test/login");
    const indicators = { hosts: ["auth.example.test"], selectors: [".provider-wall"] };
    const result = await classifyBlockedPage(page, { indicators, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /auth wall host/, "the host indicator is the one that decided");
    assert.equal(evaluateCalls.length, 0, "no page probe ran once the host indicator decided");
  });

  test("a provider declaring no selectors runs no marker probe", async () => {

    // Every provider without declared selectors takes this path, so the marker probe adds no page round trip to their classifications.
    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"guide\"></div>", GUIDE_URL);
    const result = await classifyBlockedPage(page, { indicators: { hosts: ["auth.example.test"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "unknown");
    assert.ok(!evaluateCalls.includes("isAnySelectorRendered"), "the marker probe never ran");
    assert.ok(evaluateCalls.includes("collectSignInContainers"), "the generic probes still ran");
  });
});

describe("classifyBlockedPage - Fios TV's declared indicators", () => {

  test("the signed-out site's header Sign In button classifies authWall", async () => {

    // The signed-out guide address lands on the site's home page, which carries the header Sign In button and no sign-in form for the generic rule to read.
    const fixture = "<header><div id=\"signInDiv\"><button class=\"signInButton\">Sign In</button></div></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://tv.verizon.com/watch/home/");
    const result = await classifyBlockedPage(page, { indicators: fiosProvider.authWallIndicators, requestedUrl: fiosProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in page without the button classifies as the generic probes read it", async () => {

    const fixture = "<header><div id=\"profileDiv\"><button class=\"profileButton\">Account</button></div></header><div id=\"schedule-container\"></div>";
    const { page } = makeDomBackedPage(fixture, fiosProvider.guideUrl);
    const result = await classifyBlockedPage(page, { indicators: fiosProvider.authWallIndicators, requestedUrl: fiosProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - Hulu's declared indicators", () => {

  test("the signed-out welcome page's header LOG IN link classifies authWall", async () => {

    // The signed-out guide address lands on the welcome page, which carries the header LOG IN link and no sign-in form for the generic rule to read.
    const fixture = "<header><nav><a class=\"navigation__login-button navigation__logged-out-button\" href=\"https://auth.hulu.com/web/login\">LOG IN</a></nav>" +
      "</header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://www.hulu.com/welcome");
    const result = await classifyBlockedPage(page, { indicators: huluProvider.authWallIndicators, requestedUrl: huluProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in guide whose nav carries an account link without the logged-out class classifies as the generic probes read it", async () => {

    // The account link shares the LOG IN link's nav and class prefix, so a selector broadened past the logged-out class would read this page as a wall.
    const fixture = "<header><nav><a class=\"navigation__account-button\" href=\"https://www.hulu.com/account\">Account</a></nav></header><div id=\"CHANNELS\"></div>";
    const { page } = makeDomBackedPage(fixture, huluProvider.guideUrl);
    const result = await classifyBlockedPage(page, { indicators: huluProvider.authWallIndicators, requestedUrl: huluProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - YouTube TV's declared indicators", () => {

  test("the signed-out welcome page's header SIGN IN link classifies authWall", async () => {

    // The signed-out guide address lands on the welcome page, which carries the header SIGN IN link and no sign-in form for the generic rule to read.
    const fixture = "<header><div class=\"lb-header__row\"><a class=\"lb-button lb-button--signin\" href=\"https://accounts.google.com/AccountChooser\">SIGN IN</a>" +
      "</div></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://tv.youtube.com/welcome/");
    const result = await classifyBlockedPage(page, { indicators: yttvProvider.authWallIndicators, requestedUrl: yttvProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in guide whose header carries an lb-button without the sign-in modifier classifies as the generic probes read it", async () => {

    // The header link shares the SIGN IN link's button class, so a selector broadened past the sign-in modifier would read this page as a wall.
    const fixture = "<header><div class=\"lb-header__row\"><a class=\"lb-button lb-button--overlay\" href=\"https://tv.youtube.com/library\">Library</a></div></header>" +
      "<div id=\"guide\"></div>";
    const { page } = makeDomBackedPage(fixture, yttvProvider.guideUrl);
    const result = await classifyBlockedPage(page, { indicators: yttvProvider.authWallIndicators, requestedUrl: yttvProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - HBO Max's declared indicators", () => {

  test("the signed-out home page's header Sign In link classifies authWall", async () => {

    // The signed-out guide address lands on the home page, which carries the header Sign In link to the sign-in page and no sign-in form for the generic rule.
    const fixture = "<header><a id=\"header-secondary-cta-default\" href=\"https://auth.hbomax.com/login\">Sign In</a></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://www.hbomax.com/");
    const result = await classifyBlockedPage(page, { indicators: hboProvider.authWallIndicators, requestedUrl: hboProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in hub whose header links to another sign-in host path classifies as the generic probes read it", async () => {

    // The header link points at the same sign-in host on another path, so a selector broadened past the login path would read this page as a wall.
    const fixture = "<header><a id=\"header-account\" href=\"https://auth.hbomax.com/account\">Account</a></header><div class=\"rail\"></div>";
    const { page } = makeDomBackedPage(fixture, hboProvider.guideUrl);
    const result = await classifyBlockedPage(page, { indicators: hboProvider.authWallIndicators, requestedUrl: hboProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - never throws", () => {

  test("resolves unknown when page.url() throws (page closed mid-probe)", async () => {

    const page = {

      url: (): string => {

        throw new Error("Target closed.");
      }
    } as unknown as Page;

    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("resolves unknown when the collector evaluate rejects", async () => {

    /* consentOverlayPresent absorbs its own evaluate failures (returning false), so the rejection that reaches classifyBlockedPage's catch is the collector's.
     * The never-throws guarantee lives inside the classifier, not at call sites - this asserts it.
     */
    const page = {

      evaluate: async (): Promise<never> => {

        throw new Error("Execution context was destroyed.");
      },
      url: (): string => "https://www.example.test/guide"
    } as unknown as Page;

    const result = await classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("resolves unknown when the marker probe's evaluate rejects", async () => {

    /* The declared selector makes the marker probe the first evaluate, so a page that navigated mid-probe fails there and the classifier's catch absorbs it. The
     * recorded names hold that order: the marker probe ran first, and its rejection ended the gathering before any other probe ran.
     */
    const evaluateCalls: string[] = [];
    const page = {

      evaluate: async (fn: { name: string }): Promise<never> => {

        evaluateCalls.push(fn.name);

        throw new Error("Execution context was destroyed.");
      },
      url: (): string => "https://www.example.test/guide"
    } as unknown as Page;

    const result = await classifyBlockedPage(page, { indicators: { selectors: [".provider-wall"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
    assert.deepEqual(evaluateCalls, ["isAnySelectorRendered"], "the marker probe ran first, and its rejection ended the gathering");
  });
});

describe("classifyBlockedPage - time budget", () => {

  beforeEach(() => {

    // Park the internal classification-budget timer so the test can drive its expiry explicitly.
    mock.timers.enable({ apis: ["setTimeout"] });
  });

  afterEach(() => {

    mock.timers.reset();
  });

  test("resolves unknown when the signal gathering outruns the internal time budget", async () => {

    /* Traced path: the waitWithTimeout the classifier wraps its own gathering in. A page whose evaluate never settles makes the gathering hang; the classifier must
     * abandon it at the budget and classify unknown, entirely on its own - no caller wrapper. Driving the parked timer past the budget is what tells apart the
     * self-bounded classifier from the old unbounded one, which would leave this promise pending forever.
     */
    const page = {

      evaluate: (): Promise<never> => Promise.withResolvers<never>().promise,
      url: (): string => "https://www.example.test/guide"
    } as unknown as Page;

    const pending = classifyBlockedPage(page, { requestedUrl: "https://www.example.test/guide" });

    // Let the classifier reach the internal race (register the budget timer), then expire it past the four-second budget.
    await immediate();
    mock.timers.tick(5000);

    const result = await pending;

    assert.equal(result.kind, "unknown", "a classification that outruns its budget resolves unknown");
  });
});
