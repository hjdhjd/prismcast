/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * blockedPage.test.ts: Unit tests for the blocked-page classifier. The pure decision core (decideBlockedPage) is exercised directly over constructed signals, the
 * in-page collector (collectSignInContainers) runs against synthetic happy-dom documents, and the full classifyBlockedPage pipeline runs against a DOM-backed page
 * stub whose evaluate executes the real in-page functions (the shown-marker check, which the marker probe and the CMP probe read through, the embed-gate
 * scanner, and the collector) on fixture markup - so the acceptance fixtures below exercise the production decision path end to end without a browser. The
 * login watch (watchForLoginPage) reads the same DOM-backed page on a TestClock, and its rows show, hide or fail the page's marker between the watch's reads.
 * Every timer the classification and the watch arm runs on the clock their options carry, so no row here arms a platform timer.
 */

import type { AuthWallIndicators, Nullable } from "../../types/index.ts";
import type { BlockedPageClassification, BlockedPageSignals, SignInContainerRecord } from "./blockedPage.ts";
import { TestClock, drainClock, settle } from "homebridge-plugin-utils/testing";
import { classifyBlockedPage, collectSignInContainers, decideBlockedPage, landedPageOf, watchForLoginPage } from "./blockedPage.ts";
import { describe, test } from "node:test";
import { firstOf, requireElement, stubRect, withDocument } from "../../testing.helpers.ts";
import type { Page } from "puppeteer-core";
import { Window } from "happy-dom";
import assert from "node:assert/strict";
import { coxProvider } from "../../providers/cox/tuning.ts";
import { directvProvider } from "../../providers/directv/tuning.ts";
import { fiosProvider } from "../../providers/fios/tuning.ts";
import { foxProvider } from "../../providers/foxone/tuning.ts";
import { hboProvider } from "../../providers/hbomax/tuning.ts";
import { huluProvider } from "../../providers/hulu/tuning.ts";
import { isAnySelectorRendered } from "../page/consent.ts";
import { readLoginPage } from "../background/automaticLogin/automaticLogin.ts";
import { readSignInPage } from "./signInState.ts";
import { readTvEverywhereLoginPage } from "../background/tvEverywhereLogin.ts";
import { spectrumProvider } from "../../providers/spectrum/tuning.ts";
import { xfinityProvider } from "../../providers/xfinity/tuning.ts";
import { yttvProvider } from "../../providers/yttv/tuning.ts";

// The collector arguments the production adapter passes. Mirrored here so collector tests exercise the same bounds production uses.
const COLLECTOR_ARGS = { maxDepth: 6, textLimit: 500 };

// The clock the classification rows share. Their page reads settle at once, so each bound a classification arms is disposed before its row ends.
const clock = new TestClock();

// Builds the baseline signal set - every field inert - so each test overrides exactly the signals its scenario turns on.
function makeSignals(overrides: Partial<BlockedPageSignals> = {}): BlockedPageSignals {

  return {

    consentOverlayPresent: false,
    containers: [],
    indicatorAsk: null,
    indicatorHostMatched: false,
    indicatorSelectorMatched: false,
    landedUrl: "https://www.example.test/guide",
    providerLinkShown: false,
    requestedUrl: "https://www.example.test/guide",
    ...overrides
  };
}

// A container record that satisfies the generic shape rule's email arm (text entry + submit + sign-in phrasing).
const QUALIFYING_CONTAINER: SignInContainerRecord = { hasPasswordInput: false, hasSubmitAffordance: true, hasTextEntry: true, text: "Enter your email Continue" };

/* Builds a Page stub backed by a happy-dom document: url() returns the landed URL, and evaluate executes the real serialized in-page function against the fixture
 * document, recording the function's name. This runs the production shown-marker check (the provider marker probe and the CMP probe each read through it), the
 * embed-gate scanner, the container collector and the sign-in reading's page function unmocked, so the classification fixtures below exercise the same code a
 * live page would. The window sits at the landed URL and stands as the page's window while a function runs, as the sign-in reading reads it. happy-dom lays out
 * nothing, so every element reports an empty box and the shown-marker check reads it as not shown; each element matching one of the laid-out selectors is given a
 * non-empty box instead, the way a page that shows the element lays it out. The fixture document is handed back too, so a row can change the page between reads.
 */
function makeDomBackedPage(html: string, landedUrl: string, laidOut: readonly string[] = []): { document: Window["document"]; evaluateCalls: string[]; page: Page } {

  const window = new Window({ url: landedUrl });

  window.document.body.innerHTML = html;

  for(const selector of laidOut) {

    for(const element of Array.from(window.document.querySelectorAll(selector))) {

      stubRect(element as unknown as globalThis.Element, { height: 40, width: 120, x: 10, y: 10 });
    }
  }

  const calls = { evaluateCalls: [] as string[] };
  const globalSlot = globalThis as { document?: unknown; window?: unknown };

  const page = {

    evaluate: async (fn: (...args: never[]) => unknown, ...args: unknown[]): Promise<unknown> => {

      calls.evaluateCalls.push(fn.name);
      globalSlot.document = window.document;
      globalSlot.window = window;

      try {

        return fn(...(args as never[]));
      } finally {

        delete globalSlot.document;
        delete globalSlot.window;
      }
    },
    url: (): string => landedUrl
  } as unknown as Page;

  return { document: window.document, evaluateCalls: calls.evaluateCalls, page };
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

  test("a declared ask page answers first, ahead of the login indicators and a consent overlay, carrying its ask and naming the page", () => {

    /* Traced path: the (a) branch's ask arm, read before the host and selector disjuncts and before (b). With every signal set, an arm order that read the login
     * indicators first would answer with no ask, and one that read consent first would answer consentOverlay.
     */
    const result = decideBlockedPage(makeSignals({ consentOverlayPresent: true, indicatorAsk: "zipCode", indicatorHostMatched: true, indicatorSelectorMatched: true,
      landedUrl: "https://www.example.test/onboarding/zipcode?step=1" }));

    assert.deepEqual(result, { ask: "zipCode", evidence: "the landed URL matches a provider page that needs a person at www.example.test/onboarding/zipcode",
      kind: "authWall" });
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
    assert.equal(result.evidence, "a login form is present at auth.example.test/login instead of the requested www.example.test/guide", "the evidence reads whole");
  });

  test("no signals at all classifies unknown", () => {

    assert.equal(decideBlockedPage(makeSignals()).kind, "unknown");
  });

  // A read that landed on a login page on another host, so every arm that reports the login page names the page the read asked for.
  const REDIRECTED = { landedUrl: "https://auth.example.test/login?token=xyz", requestedUrl: "https://www.example.test/guide" };

  test("a provider host match on another host names the requested page in its evidence", () => {

    // Traced path: the (a) branch's host disjunct with the redirect note the decision core builds once for every login-page arm.
    const result = decideBlockedPage(makeSignals({ ...REDIRECTED, indicatorHostMatched: true }));

    assert.deepEqual(result, { evidence: "the landed URL matches the provider's login page host at auth.example.test/login instead of the requested " +
      "www.example.test/guide", kind: "authWall" }, "the evidence names where the read landed and the page it asked for");
  });

  test("a provider selector match on another host names the requested page in its evidence", () => {

    const result = decideBlockedPage(makeSignals({ ...REDIRECTED, indicatorSelectorMatched: true }));

    assert.deepEqual(result, { evidence: "a provider login page selector matched at auth.example.test/login instead of the requested www.example.test/guide",
      kind: "authWall" }, "the evidence names where the read landed and the page it asked for");
  });

  test("a provider selector match on the requested host carries no redirect note", () => {

    const result = decideBlockedPage(makeSignals({ indicatorSelectorMatched: true }));

    assert.deepEqual(result, { evidence: "a provider login page selector matched at www.example.test/guide", kind: "authWall" },
      "the evidence names the page alone, since the read landed where it asked");
  });

  test("a shown TV provider link with nothing else deciding classifies authWall carrying the link's kind, its evidence naming the page", () => {

    // Traced path: the (d) arm, reached only once (a) to (c) found nothing. The evidence reads as every arm's does, the page's host and path with no query.
    const result = decideBlockedPage(makeSignals({ landedUrl: "https://www.example.test/live?session=abc123", providerLinkShown: true }));

    assert.deepEqual(result, { evidence: "a TV provider link is showing at www.example.test/live", kind: "authWall", providerLink: true });
  });

  test("a TV provider link on another host names the requested page in its evidence", () => {

    const result = decideBlockedPage(makeSignals({ ...REDIRECTED, providerLinkShown: true }));

    assert.deepEqual(result, { evidence: "a TV provider link is showing at auth.example.test/login instead of the requested www.example.test/guide",
      kind: "authWall", providerLink: true }, "the evidence names where the read landed and the page it asked for");
  });

  test("a qualifying sign-in container outranks a TV provider link, whose kind it never carries (decision order c before d)", () => {

    /* Traced path: with a qualifying container and the link each read, the (c) branch must return first. Swapping the order would answer the link's evidence and
     * kind here, marking a site at its link where its page showed a login form.
     */
    const result = decideBlockedPage(makeSignals({ containers: [QUALIFYING_CONTAINER], providerLinkShown: true }));

    assert.deepEqual(result, { evidence: "a login form is present at www.example.test/guide", kind: "authWall" }, "the form's evidence, carrying no link kind");
  });

  test("an indicator and a consent overlay each outrank a TV provider link (decision order a and b before d)", () => {

    assert.deepEqual(decideBlockedPage(makeSignals({ indicatorSelectorMatched: true, providerLinkShown: true })), { evidence: "a provider login page selector " +
      "matched at www.example.test/guide", kind: "authWall" }, "a declared marker answers with no link kind");
    assert.deepEqual(decideBlockedPage(makeSignals({ consentOverlayPresent: true, providerLinkShown: true })), { kind: "consentOverlay" },
      "and a consent overlay answers as itself");
  });
});

describe("collectSignInContainers", () => {

  // The box a row lays an input out with, since happy-dom lays out nothing and an input with no box reads as not shown.
  const LAID_OUT = { height: 40, width: 120, x: 10, y: 10 };

  // Runs the collector over a fixture whose every input is laid out.
  const collectLaidOut = (fixture: string): SignInContainerRecord[] => withDocument(fixture, () => {

    for(const input of Array.from(document.querySelectorAll("input"))) {

      stubRect(input, LAID_OUT);
    }

    return collectSignInContainers(COLLECTOR_ARGS);
  });

  test("writes out the same shown test the shown-marker check makes, character for character", () => {

    // A page function imports nothing, so each writes the test out, and this row is what keeps them one rule.
    const shownOf = (fn: unknown): string | undefined => /const shown = [\s\S]*?\n\s*};/.exec(String(fn))?.[0].replace(/\s+/g, " ");

    assert.ok(shownOf(isAnySelectorRendered), "the check writes the test out under its name");
    assert.equal(shownOf(collectSignInContainers), shownOf(isAnySelectorRendered));
    assert.equal(shownOf(readSignInPage), shownOf(isAnySelectorRendered));
    assert.equal(shownOf(readLoginPage), shownOf(isAnySelectorRendered));
    assert.equal(shownOf(readTvEverywhereLoginPage), shownOf(isAnySelectorRendered));
  });

  test("a signed-in page's unseen inputs seed nothing, each way an input goes unseen", () => {

    const form = "<input id=\"code\" type=\"password\"><button>Go</button>";

    // The shape a signed-in guide keeps has no box at all, and a laid-out input can be hidden each way the rule rules out.
    assert.deepEqual(withDocument("<section><form>" + form + "</form></section>", () => collectSignInContainers(COLLECTOR_ARGS)), [], "no box");

    for(const style of [ "display: none", "visibility: hidden", "opacity: 0" ]) {

      assert.deepEqual(collectLaidOut("<form style=\"" + style + "\">" + form + "</form>"), [], style);
    }
  });

  test("a shown text input beside an unseen password input reads no password", () => {

    const records = withDocument("<form><input id=\"entry\" type=\"text\"><input type=\"password\"><button>Go</button></form>", () => {

      stubRect(requireElement("#entry"), LAID_OUT);

      return collectSignInContainers(COLLECTOR_ARGS);
    });

    assert.equal(records.length, 1, "the shown input seeds its container");
    assert.equal(records[0]?.hasPasswordInput, false, "whose own password input is unseen");
  });

  test("reports the container around an email input with a submit affordance and its own text", () => {

    /* The Fox auth wall reconstruction (per the captured shape): a card with an "Enter Your Email" heading, an email input, and a Continue button. The collector
     * must resolve the card as the container (nearest submit-bearing ancestor) and carry its text so the decision core's phrasing test can match.
     */
    const fixture = "<main><div class=\"auth-card\"><h1>Enter Your Email</h1><input id=\"email-input\" type=\"email\" placeholder=\"Enter your email\">" +
      "<button type=\"button\">Continue</button><button type=\"button\">Activate with ESPN</button></div></main>";

    const records = collectLaidOut(fixture);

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

    const records = collectLaidOut(fixture);

    assert.equal(records.length, 1, "the newsletter form yields the only record");
    assert.doesNotMatch(records[0]?.text ?? "", /Sign In/, "the header link's text never enters the footer container's record");
  });

  test("reports a password input's container without needing phrasing", () => {

    const fixture = "<div class=\"login-box\"><input type=\"password\"><button>Go</button></div>";

    const records = collectLaidOut(fixture);

    assert.equal(records.length, 1);
    assert.equal(records[0]?.hasPasswordInput, true);
  });

  test("skips hidden inputs and inputs inside hidden subtrees (honeypot guard)", () => {

    // happy-dom omits the rule Chrome's own stylesheet applies to the hidden attribute, so the fixture supplies it.
    const fixture = "<style>[hidden] { display: none; }</style><div hidden><input type=\"password\"><button>Go</button></div><div><input type=\"text\" hidden>" +
      "<button>Go</button></div>";

    const records = collectLaidOut(fixture);

    assert.deepEqual(records, [], "hidden inputs never seed a record");
  });

  test("returns no records for a guide-like page with no inputs", () => {

    const fixture = "<nav><a href=\"/signin\">Sign In</a></nav><div class=\"guide\"><button>NBC</button><button>ABC</button><button>CBS</button></div>";

    assert.deepEqual(withDocument(fixture, () => collectSignInContainers(COLLECTOR_ARGS)), [], "no inputs, no records");
  });

  test("ignores non-credential input types (search, checkbox, radio)", () => {

    const fixture = "<form><input type=\"search\"><input type=\"checkbox\"><input type=\"radio\"><button>Filter</button></form>";

    assert.deepEqual(collectLaidOut(fixture), [], "non-credential inputs never seed a record");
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

    const { page } = makeDomBackedPage(fixture, "https://auth.fox.com/foxone/auth", ["input"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.fox.com/live/channels" });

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

    const { page } = makeDomBackedPage(fixture, "https://auth.fox.com/foxone/auth", ["input"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.fox.com/live/channels" });

    assert.equal(result.kind, "authWall");
  });

  test("a normal guide shape classifies unknown", async () => {

    const fixture = "<div class=\"guide\"><button>NBC</button><button>ABC</button><button>CBS</button><button>Fox News</button></div>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a guide with a newsletter footer form and a sign-in nav link classifies unknown (page-wide co-occurrence rejected)", async () => {

    /* Acceptance criterion: the second negative fixture. The email input, the submit affordance, and sign-in phrasing all exist on the page, but never within one
     * container - so the container-scoped rule must not match. A page-wide co-occurrence implementation would classify this as authWall.
     */
    const fixture = "<header><a href=\"/login\">Sign In</a></header><div class=\"guide\"><button>NBC</button><button>ABC</button></div>" +
      "<footer><form class=\"newsletter\"><p>Get our weekly newsletter.</p><input type=\"email\" placeholder=\"you@example.com\">" +
      "<button type=\"submit\">Subscribe</button></form></footer>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide", ["input"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a signed-in guide's unseen purchase PIN form and consent tool search classify unknown, with no declared wall", async () => {

    /* The shape a logged-in guide keeps, measured on one: password inputs in a form and a text input beside a button, none with a box. The generic rule read them as a
     * login form, so any tune that failed on such a guide marked its service as needing a login.
     */
    const fixture = "<section id=\"contentWrapper\"><form><input id=\"createPin\" type=\"password\"><input id=\"verifyPin\" type=\"password\"><button>Save</button>" +
      "</form></section><div id=\"ot-pc-hdr\"><input id=\"vendor-search\" type=\"text\"><button>Filter</button></div>";
    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a shown password input classifies authWall with no declared wall", async () => {

    const { page } = makeDomBackedPage("<form><input type=\"password\"><button>Go</button></form>", "https://www.example.test/login", ["input"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
  });

  test("a Didomi CMP banner classifies consentOverlay (via the composed consentOverlayPresent probe)", async () => {

    /* Acceptance criterion: the CMP fixture. The classifier composes consent.ts's consentOverlayPresent, exercised unmocked against the fixture DOM: the
     * #didomi-host container matches the CMP registry's detect selector and is laid out with a box here, so the probe's shown read counts it. The rows below take
     * the container with no box of its own, first empty and then holding a laid-out button inside its notice.
     */
    const fixture = "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><button id=\"didomi-notice-disagree-button\">Disagree</button></div></div>" +
      "<div class=\"guide\"></div>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide", ["#didomi-host"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "consentOverlay");
  });

  test("an empty Didomi container that takes no space does not classify consentOverlay", async () => {

    /* Traced path: the container a site keeps on the page after consent matches the CMP registry's detect selector, but it is empty and has no box, so the
     * consent probe's shown read answers false and the page falls through to the generic probes. A probe counting mere presence would read consentOverlay here.
     */
    const { page } = makeDomBackedPage("<div id=\"didomi-host\"></div><div class=\"guide\"></div>", "https://www.example.test/guide");
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
  });

  test("a Didomi container that takes no space but holds a laid-out button classifies consentOverlay", async () => {

    // Neither element the detect selector matches, the container or the notice, has a box of its own here, so the shown read counts the banner through the
    // laid-out button inside them, which no detect selector matches.
    const fixture = "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><button id=\"didomi-notice-disagree-button\">Disagree</button></div></div>" +
      "<div class=\"guide\"></div>";

    const { page } = makeDomBackedPage(fixture, "https://www.example.test/guide", ["#didomi-notice-disagree-button"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "consentOverlay");
  });

  test("a provider host indicator match skips every page probe (lazy collection)", async () => {

    /* Efficiency assertion: when the landed host matches a declared indicator, the classification is decided before any page.evaluate runs. The evaluateCalls counter
     * asserts the lazy-collection contract - a regression that collected all signals eagerly would record probe calls here.
     */
    const { evaluateCalls, page } = makeDomBackedPage("<div></div>", "https://auth.example.test/login");
    const result = await classifyBlockedPage(page, { clock, indicators: { hosts: ["auth.example.test"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
    assert.equal(evaluateCalls.length, 0, "no page probes ran once the host indicator decided");
  });

  test("a provider selector indicator classifies authWall against the fixture DOM", async () => {

    const { page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", "https://www.example.test/guide", [".provider-wall"]);
    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "authWall");
  });

  test("subdomain host patterns match per cookie-domain semantics", async () => {

    // The pattern "example.test" must match the landed host "auth.example.test" (any subdomain), per the documented matching rule.
    const { page } = makeDomBackedPage("<div></div>", "https://auth.example.test/login");
    const result = await classifyBlockedPage(page, { clock, indicators: { hosts: ["example.test"] }, requestedUrl: "https://www.example.test/guide" });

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

    /* Traced path: the marker probe's evaluate answers true for a plain, unstyled element laid out with a box, and the decision is taken before the consent and
     * collector probes run. This row asserts first that such an element reads as shown, so in every hidden row below, whose marker is laid out the same way, the
     * hiding alone is what refuses it.
     */
    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"provider-wall\"><button>Sign In</button></div>", GUIDE_URL, [".provider-wall"]);
    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /provider login page selector matched/, "the evidence names the selector indicator");
    assert.deepEqual(evaluateCalls, ["isAnySelectorRendered"], "the marker probe is the only evaluate");
  });

  for(const [ form, fixture ] of HIDDEN_MARKERS) {

    test("a match hidden by " + form + " does not classify", async () => {

      // Traced path: the only match and the button inside it are laid out with a box, so their hiding is what refuses them: checkVisibility answers false for
      // each, and the marker probe answers false, so the page falls through to the generic probes.
      const { page } = makeDomBackedPage(fixture, GUIDE_URL, [ ".provider-wall", ".provider-wall button" ]);
      const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

      assert.equal(result.kind, "unknown");
    });
  }

  test("a shown match beside a hidden one classifies authWall", async () => {

    // Any rendered match counts, so a hidden copy of the marker elsewhere on the page never masks a shown one.
    const fixture = "<div class=\"provider-wall\" style=\"display: none\"></div><div class=\"provider-wall\"><button>Sign In</button></div>";
    const { page } = makeDomBackedPage(fixture, GUIDE_URL, [".provider-wall"]);
    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
  });

  test("an invalid selector ahead of a shown one still classifies authWall", async () => {

    /* Traced path: the page rejects the first selector as invalid, which counts as no match for that selector alone. A probe querying every selector in one
     * call, or one without the per-selector catch, would throw here and degrade the whole classification to unknown.
     */
    const { page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", GUIDE_URL, [".provider-wall"]);
    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [ "[[invalid", ".provider-wall" ] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
  });

  test("a match that takes no space does not classify", async () => {

    // Traced path: the match passes checkVisibility but has no box, and nothing inside it has one, so the marker probe answers false and the generic probes decide.
    const { page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", GUIDE_URL);
    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "unknown");
  });

  test("the host indicator decides first, and no evaluate runs even when selectors are declared", async () => {

    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"provider-wall\"></div>", "https://auth.example.test/login");
    const indicators = { hosts: ["auth.example.test"], selectors: [".provider-wall"] };
    const result = await classifyBlockedPage(page, { clock, indicators, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "authWall");
    assert.match(result.evidence, /login page host/, "the host indicator is the one that decided");
    assert.equal(evaluateCalls.length, 0, "no page probe ran once the host indicator decided");
  });

  test("a provider declaring no selectors runs no marker probe", async () => {

    /* Every provider without declared selectors takes this path, so the marker probe adds no page round trip to their classifications. The consent probe reads
     * the CMP registry's markers through the same shared check, so the check runs once, as that read, and a marker probe would make it run twice.
     */
    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"guide\"></div>", GUIDE_URL);
    const result = await classifyBlockedPage(page, { clock, indicators: { hosts: ["auth.example.test"] }, requestedUrl: GUIDE_URL });

    assert.equal(result.kind, "unknown");
    assert.equal(evaluateCalls.filter((name) => name === "isAnySelectorRendered").length, 1,
      "the shared check ran once, as the consent probe's read, and the marker probe never ran");
    assert.ok(evaluateCalls.includes("collectSignInContainers"), "the generic probes still ran");
  });
});

// The header controls each provider row lays out: the sign-in marker on a signed-out page, and on a signed-in one the control a selector broadened past its marker
// would match, so such a selector still reads the signed-in page as a wall and its row fails.
const HEADER_CONTROLS = ["header a, header button"];

describe("classifyBlockedPage - Fios TV's declared indicators", () => {

  test("the signed-out site's header Sign In button classifies authWall", async () => {

    // The signed-out guide address lands on the site's home page, which carries the header Sign In button and no sign-in form for the generic rule to read.
    const fixture = "<header><div id=\"signInDiv\"><button class=\"signInButton\">Sign In</button></div></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://tv.verizon.com/watch/home/", HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: fiosProvider.signIn.wall, requestedUrl: fiosProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in page without the button classifies as the generic probes read it", async () => {

    const fixture = "<header><div id=\"profileDiv\"><button class=\"profileButton\">Account</button></div></header><div id=\"schedule-container\"></div>";
    const { page } = makeDomBackedPage(fixture, fiosProvider.guideUrl, HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: fiosProvider.signIn.wall, requestedUrl: fiosProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - Hulu's declared indicators", () => {

  test("the signed-out welcome page's header LOG IN link classifies authWall", async () => {

    // The signed-out guide address lands on the welcome page, which carries the header LOG IN link and no sign-in form for the generic rule to read.
    const fixture = "<header><nav><a class=\"navigation__login-button navigation__logged-out-button\" href=\"https://auth.hulu.com/web/login\">LOG IN</a></nav>" +
      "</header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://www.hulu.com/welcome", HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: huluProvider.signIn.wall, requestedUrl: huluProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in guide whose nav carries an account link without the logged-out class classifies as the generic probes read it", async () => {

    // The account link shares the LOG IN link's nav and class prefix, so a selector broadened past the logged-out class would read this page as a wall.
    const fixture = "<header><nav><a class=\"navigation__account-button\" href=\"https://www.hulu.com/account\">Account</a></nav></header><div id=\"CHANNELS\"></div>";
    const { page } = makeDomBackedPage(fixture, huluProvider.guideUrl, HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: huluProvider.signIn.wall, requestedUrl: huluProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - YouTube TV's declared indicators", () => {

  test("the signed-out welcome page's header SIGN IN link classifies authWall", async () => {

    // The signed-out guide address lands on the welcome page, which carries the header SIGN IN link and no sign-in form for the generic rule to read.
    const fixture = "<header><div class=\"lb-header__row\"><a class=\"lb-button lb-button--signin\" href=\"https://accounts.google.com/AccountChooser\">SIGN IN</a>" +
      "</div></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://tv.youtube.com/welcome/", HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: yttvProvider.signIn.wall, requestedUrl: yttvProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in guide whose header carries an lb-button without the sign-in modifier classifies as the generic probes read it", async () => {

    // The header link shares the SIGN IN link's button class, so a selector broadened past the sign-in modifier would read this page as a wall.
    const fixture = "<header><div class=\"lb-header__row\"><a class=\"lb-button lb-button--overlay\" href=\"https://tv.youtube.com/library\">Library</a></div></header>" +
      "<div id=\"guide\"></div>";
    const { page } = makeDomBackedPage(fixture, yttvProvider.guideUrl, HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: yttvProvider.signIn.wall, requestedUrl: yttvProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

describe("classifyBlockedPage - HBO Max's declared indicators", () => {

  test("the signed-out home page's header Sign In link classifies authWall", async () => {

    // The signed-out guide address lands on the home page, which carries the header Sign In link to the sign-in page and no sign-in form for the generic rule.
    const fixture = "<header><a id=\"header-secondary-cta-default\" href=\"https://auth.hbomax.com/login\">Sign In</a></header><main><div class=\"hero\"></div></main>";
    const { page } = makeDomBackedPage(fixture, "https://www.hbomax.com/", HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: hboProvider.signIn.wall, requestedUrl: hboProvider.guideUrl });

    assert.equal(result.kind, "authWall");
  });

  test("a signed-in hub whose header links to another sign-in host path classifies as the generic probes read it", async () => {

    // The header link points at the same sign-in host on another path, so a selector broadened past the login path would read this page as a wall.
    const fixture = "<header><a id=\"header-account\" href=\"https://auth.hbomax.com/account\">Account</a></header><div class=\"rail\"></div>";
    const { page } = makeDomBackedPage(fixture, hboProvider.guideUrl, HEADER_CONTROLS);
    const result = await classifyBlockedPage(page, { clock, indicators: hboProvider.signIn.wall, requestedUrl: hboProvider.guideUrl });

    assert.equal(result.kind, "unknown");
  });
});

/* The login page each of these providers' declared markers stands on, built from what a read of the provider's logged-out page captured: the element chain down
 * to the marker, the address the signed-out guide address landed on, and the element the page lays out. Each page is read shown and hidden. Laid out as the page showed
 * it, the marker classifies the page as the provider's login page, naming the requested guide when the page landed on another host. The same markup under a
 * display: none ancestor shows no marker and no input, so the page explains nothing. A page the table names a form for also classifies through the generic rule alone.
 */
const DECLARED_LOGIN_PAGES = [
  {

    fixture: "<div class=\"auth-content-inner\"><div class=\"primary-auth\"><form id=\"form32\"><div class=\"o-form-fieldset-container\">" +
      "<div class=\"o-form-fieldset o-form-label-top margin-btm-30\"><div class=\"o-form-input\"><span class=\"o-form-input-name-password o-form-control " +
      "okta-form-input-field input-fix\"><input id=\"okta-signin-password\" type=\"password\"></span></div></div></div><div class=\"o-form-button-bar\">" +
      "<input id=\"okta-signin-submit\" type=\"submit\" value=\"Sign in\"></div></form></div></div>",
    form: "a login form is present at login.cox.com/oauth2/aus1jk13u8usekFzJ0h8/v1/authorize instead of the requested watchtv.cox.com/listings",
    laidOut: ["#okta-signin-password"],
    landedUrl: "https://login.cox.com/oauth2/aus1jk13u8usekFzJ0h8/v1/authorize?response_type=code",
    provider: coxProvider,
    shown: "a provider login page selector matched at login.cox.com/oauth2/aus1jk13u8usekFzJ0h8/v1/authorize instead of the requested watchtv.cox.com/listings"
  },
  {

    fixture: "<tv-page-grid-preview class=\"x-scope tv-page-grid-preview-0\"><div class=\"unauth style-scope tv-page-grid-preview\">" +
      "<header class=\"style-scope tv-page-grid-preview\"><tv-anchor class=\"blue sign-in style-scope tv-page-grid-preview x-scope tv-anchor-0 left\">" +
      "<a class=\"style-scope tv-anchor\" href=\"https://www.xfinity.com/stream#\">Sign In</a></tv-anchor></header></div></tv-page-grid-preview>",
    form: null,
    laidOut: ["tv-anchor.sign-in a"],
    landedUrl: "https://www.xfinity.com/stream/listings",
    provider: xfinityProvider,
    shown: "a provider login page selector matched at www.xfinity.com/stream/listings"
  },
  {

    fixture: "<div class=\"idm-login-container\"><form class=\"idm-form-container\"><kite-validation-gate><kite-input id=\"cc-user-password\">" +
      "<div class=\"kite-text-input kite-text-input--masked\"><div class=\"kite-text-input__input-group\"><input id=\"kite-label-input-2\" type=\"password\">" +
      "</div></div></kite-input><kite-button id=\"signInBtn\"><button class=\"kite-button kite-button--primary\">Sign in</button></kite-button>" +
      "</kite-validation-gate></form></div>",
    form: "a login form is present at id.spectrum.net/login instead of the requested watch.spectrum.net/guide",
    laidOut: ["#cc-user-password input"],
    landedUrl: "https://id.spectrum.net/login?client_id=stva-ovp",
    provider: spectrumProvider,
    shown: "a provider login page selector matched at id.spectrum.net/login instead of the requested watch.spectrum.net/guide"
  },
  {

    fixture: "<div class=\"css-g5y9jx\"><div class=\"css-g5y9jx\"><div class=\"css-g5y9jx\"><div class=\"css-g5y9jx\">" +
      "<input class=\"css-11aywtz r-6taxm2\" type=\"email\" autocomplete=\"username\"></div></div></div></div>",
    form: null,
    laidOut: ["input[type=\"email\"]"],
    landedUrl: "https://identity.directv.com/weblogin/authenticate",
    provider: directvProvider,
    shown: "a provider login page selector matched at identity.directv.com/weblogin/authenticate instead of the requested stream.directv.com/guide"
  },
  {

    fixture: "<div class=\"sm:block sm:w-[456px]\"><div><form class=\"flex flex-col items-center justify-center\"><div class=\"mb-[15px] w-full\">" +
      "<input id=\"email-input\" type=\"email\" placeholder=\"Enter your email\"></div></form></div></div>",
    form: null,
    laidOut: ["#email-input"],
    landedUrl: "https://auth.fox.com/foxone/auth",
    provider: foxProvider,
    shown: "a provider login page selector matched at auth.fox.com/foxone/auth instead of the requested www.fox.com/live/channels"
  }
] as const;

for(const { fixture, form, laidOut, landedUrl, provider, shown } of DECLARED_LOGIN_PAGES) {

  describe("classifyBlockedPage - " + provider.label + "'s declared marker", () => {

    test("the marker the signed-out login page shows classifies the page as the provider's login page", async () => {

      const { page } = makeDomBackedPage(fixture, landedUrl, laidOut);
      const result = await classifyBlockedPage(page, { clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

      assert.deepEqual(result, { evidence: shown, kind: "authWall" }, "the declared marker decided, naming the page and the guide the read asked for");
    });

    test("the same markup hidden classifies unknown, a marker and an input the page does not show each deciding nothing", async () => {

      const { page } = makeDomBackedPage("<div style=\"display: none\">" + fixture + "</div>", landedUrl, laidOut);
      const result = await classifyBlockedPage(page, { clock, indicators: provider.signIn.wall, requestedUrl: provider.guideUrl });

      assert.deepEqual(result, { kind: "unknown" }, "nothing the page does not show decides");
    });

    // A captured form with a shown password field qualifies through the generic rule alone, with no declared marker to decide ahead of it.
    if(form !== null) {

      test("the same markup laid out with no indicators classifies as a login form through the generic rule", async () => {

        const { page } = makeDomBackedPage(fixture, landedUrl, laidOut);
        const result = await classifyBlockedPage(page, { clock, requestedUrl: provider.guideUrl });

        assert.deepEqual(result, { evidence: form, kind: "authWall" }, "the shown password input qualifies its form");
      });
    }
  });
}

/* Fox One's site row on fox.com declares the page the site shows in the guide's place after a TV provider link until a person enters a ZIP code, and the classifier
 * reads it for an address requested on fox.com. The page is matched by its host and path alone, so a landing there classifies with no page read at all, whatever
 * its query or a trailing slash, while any other path on the same host classifies exactly as Fox's login indicators alone read it.
 */
describe("classifyBlockedPage - Fox One's declared ZIP code page", () => {

  // A page the classification never reads, standing in for the ZIP code page's Confirm button.
  const ZIP_PAGE = "<div class=\"zip-entry\"><button>Confirm</button></div>";

  for(const landedUrl of [ "https://www.fox.com/onboarding/zipcode?x=1", "https://www.fox.com/onboarding/zipcode/" ]) {

    test("a read landing on " + landedUrl + " classifies as Fox One's wall carrying the ZIP code ask, with no page read", async () => {

      const { evaluateCalls, page } = makeDomBackedPage(ZIP_PAGE, landedUrl);
      const result = await classifyBlockedPage(page, { clock, indicators: foxProvider.signIn.wall, requestedUrl: foxProvider.guideUrl });

      assert.deepEqual(result, { ask: "zipCode", evidence: "the landed URL matches a provider page that needs a person at " + new URL(landedUrl).host +
        new URL(landedUrl).pathname, kind: "authWall" }, "the declared page decided, carrying its ask");
      assert.equal(evaluateCalls.length, 0, "no page probe ran once the landed URL decided");
    });
  }

  /* Each page is classified twice, once with Fox One's wall and once with the wall's marker selectors alone, each for the same address requested on fox.com. The
   * ZIP code page is the site row's rather than the wall's, so the row's calls hand the classifier equal walls, and what the rows read is the second assertion: on
   * another path of the same host the site's ask page adds no ask. The guide classifies unknown, and a page showing the sign-in form's email field classifies as
   * the login it is.
   */
  const OTHER_PAGES = [
    [ "https://www.fox.com/live/channels", "<div class=\"guide\"><button>FOX</button></div>", [] ],
    [ "https://www.fox.com/onboarding/other", "<form><input id=\"email-input\" type=\"email\"></form>", ["#email-input"] ]
  ] as const;

  for(const [ landedUrl, fixture, laidOut ] of OTHER_PAGES) {

    test("a read landing on " + landedUrl + " classifies as Fox One's login indicators alone read it", async () => {

      const loginOnly = { selectors: foxProvider.signIn.wall?.selectors };
      const declared = await classifyBlockedPage(makeDomBackedPage(fixture, landedUrl, laidOut).page, { clock, indicators: foxProvider.signIn.wall,
        requestedUrl: foxProvider.guideUrl });
      const login = await classifyBlockedPage(makeDomBackedPage(fixture, landedUrl, laidOut).page, { clock, indicators: loginOnly, requestedUrl: foxProvider.guideUrl });

      assert.deepEqual(declared, login, "the ask page changes nothing on another path of its host");
      assert.ok(!("ask" in declared), "and the classification carries no ask key");
    });
  }

  // The ZIP code page is declared on the site's row, so a classification handed no wall at all reads it for an address requested on fox.com and on no other site.
  test("a read landing on the ZIP code page with no wall handed carries the ask for a request on fox.com, and reads as the generic probes do for one elsewhere",
    async () => {

      const landedUrl = "https://www.fox.com/onboarding/zipcode";
      const onSite = await classifyBlockedPage(makeDomBackedPage(ZIP_PAGE, landedUrl).page, { clock, requestedUrl: "https://www.fox.com/live/channels" });
      const offSite = await classifyBlockedPage(makeDomBackedPage(ZIP_PAGE, landedUrl).page, { clock, requestedUrl: "https://www.zip-elsewhere.test/guide" });

      assert.deepEqual(onSite, { ask: "zipCode", evidence: "the landed URL matches a provider page that needs a person at www.fox.com/onboarding/zipcode",
        kind: "authWall" }, "a request on fox.com reads the site's ZIP code page");
      assert.deepEqual(offSite, { kind: "unknown" }, "and a request on another site reads the page as the generic probes do");
    });
});

describe("classifyBlockedPage - a channel website's TV provider link", () => {

  // The channel website a failed tune requested and landed on, so no redirect strengthens or decides anything.
  const SITE_URL = "https://www.network.test/live";

  // A page whose one shown control is a channel website's TV provider link.
  const LINK_PAGE = "<header><button>LINK TV PROVIDER</button></header><div class=\"player\"></div>";

  test("a page showing a TV provider link alone classifies authWall carrying the link's kind when the caller asks for the link", async () => {

    // Traced path: the gathering's link read, run once no indicator, consent overlay or qualifying container decided, through the sign-in reading's page function.
    const { evaluateCalls, page } = makeDomBackedPage(LINK_PAGE, SITE_URL, ["button"]);
    const result = await classifyBlockedPage(page, { clock, providerLinkWall: true, requestedUrl: SITE_URL });

    assert.deepEqual(result, { evidence: "a TV provider link is showing at www.network.test/live", kind: "authWall", providerLink: true });
    assert.ok(evaluateCalls.includes("readSignInPage"), "the link was read through the sign-in reading's page function");
  });

  test("the same page classifies unknown with no link read when the caller does not ask for the link", async () => {

    /* Traced path: the gathering's flag test. A guide read, a walk's retry, a session renewal and every tune but a channel website's leave the option absent,
     * so a gathering that read the link whatever its caller asked would mark this page's site, and read a page those callers never read for it.
     */
    const { evaluateCalls, page } = makeDomBackedPage(LINK_PAGE, SITE_URL, ["button"]);
    const result = await classifyBlockedPage(page, { clock, requestedUrl: SITE_URL });

    assert.deepEqual(result, { kind: "unknown" }, "the page classifies as it would with no link arm");
    assert.ok(!evaluateCalls.includes("readSignInPage"), "and the link is never read");
  });

  test("a TV provider link beside its unlink classifies unknown", async () => {

    // A linked page can keep a link control in its header beside the unlink in its menu, so the link counts only while no unlink shows.
    const { page } = makeDomBackedPage(LINK_PAGE + "<nav><button>Unlink TV Provider</button></nav>", SITE_URL, ["button"]);
    const result = await classifyBlockedPage(page, { clock, providerLinkWall: true, requestedUrl: SITE_URL });

    assert.deepEqual(result, { kind: "unknown" });
  });

  test("a hidden TV provider link classifies unknown", async () => {

    const { page } = makeDomBackedPage(LINK_PAGE, SITE_URL);
    const result = await classifyBlockedPage(page, { clock, providerLinkWall: true, requestedUrl: SITE_URL });

    assert.deepEqual(result, { kind: "unknown" }, "a link with no box is no link a viewer sees");
  });

  test("the link read is skipped once a consent overlay or a qualifying sign-in container decided", async () => {

    /* Traced path: the gathering's earlier-signal test. Each page shows the link beside a signal an earlier arm decides on, so a gathering that read the link
     * anyway would still answer that arm, and only the recorded reads tell the skip apart.
     */
    const consent = makeDomBackedPage(LINK_PAGE + "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"></div></div>", SITE_URL, [ "button", "#didomi-host" ]);
    const form = makeDomBackedPage(LINK_PAGE + "<form><input type=\"password\"><button>Go</button></form>", SITE_URL, [ "button", "input" ]);

    assert.equal((await classifyBlockedPage(consent.page, { clock, providerLinkWall: true, requestedUrl: SITE_URL })).kind, "consentOverlay",
      "a consent overlay answers first");
    assert.ok(!consent.evaluateCalls.includes("readSignInPage"), "with no link read");
    assert.deepEqual(await classifyBlockedPage(form.page, { clock, providerLinkWall: true, requestedUrl: SITE_URL }), { evidence: "a login form is present at " +
      "www.network.test/live", kind: "authWall" }, "a login form answers with no link kind");
    assert.ok(!form.evaluateCalls.includes("readSignInPage"), "with no link read");
  });

  test("a declared indicator decides with no page read at all, the link's included", async () => {

    const { evaluateCalls, page } = makeDomBackedPage(LINK_PAGE, "https://auth.network.test/login", ["button"]);
    const result = await classifyBlockedPage(page, { clock, indicators: { hosts: ["auth.network.test"] }, providerLinkWall: true, requestedUrl: SITE_URL });

    assert.equal(result.kind, "authWall", "the host indicator answers");
    assert.ok(!("providerLink" in result), "carrying no link kind");
    assert.deepEqual(evaluateCalls, [], "and no page probe ran");
  });
});

describe("landedPageOf", () => {

  test("answers a page's host and path without its query", () => {

    const page = { url: (): string => "https://www.example.test/onboarding/zipcode?token=abc123" } as unknown as Page;

    assert.equal(landedPageOf(page), "www.example.test/onboarding/zipcode");
  });

  test("answers an unknown address for a page whose url() throws", () => {

    const page = {

      url: (): string => {

        throw new Error("Requesting main frame too early!");
      }
    } as unknown as Page;

    assert.equal(landedPageOf(page), "an unknown address");
  });
});

describe("classifyBlockedPage - never throws", () => {

  test("resolves unknown when page.url() throws (page closed mid-probe)", async () => {

    const page = {

      url: (): string => {

        throw new Error("Target closed.");
      }
    } as unknown as Page;

    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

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

    const result = await classifyBlockedPage(page, { clock, requestedUrl: "https://www.example.test/guide" });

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

    const result = await classifyBlockedPage(page, { clock, indicators: { selectors: [".provider-wall"] }, requestedUrl: "https://www.example.test/guide" });

    assert.equal(result.kind, "unknown");
    assert.deepEqual(evaluateCalls, ["isAnySelectorRendered"], "the marker probe ran first, and its rejection ended the gathering");
  });
});

describe("classifyBlockedPage - time budget", () => {

  // The classification's own budget, mirroring BLOCKED_PAGE_CLASSIFY_TIMEOUT in blockedPage.ts, and the bound a page read takes by default, mirroring
  // DEFAULT_EVALUATE_TIMEOUT in evaluate.ts. Each module keeps its value to itself, so the row names the same values and goes red against a bound that moves.
  const CLASSIFY_BUDGET_MS = 4000;
  const READ_BOUND_MS = 15000;

  test("resolves unknown when the signal gathering outruns the internal time budget, every timer it arms on the clock it was handed", async () => {

    /* Traced path: the waitWithTimeout the classifier wraps its own gathering in. A page whose evaluate never settles makes the gathering hang; the classifier must
     * abandon it at the budget and classify unknown, entirely on its own - no caller wrapper. Advancing the clock past the budget proves the classifier ends its
     * own gathering at the budget: a gathering with no bound of its own would leave this promise pending forever. The gathering runs on past the lapse until
     * each hung read's own bound ends it, and the row drains those bounds off the same clock, so the ledger it reads holds every timer the classification armed:
     * the budget, the consent probe's read bound, and the collector's, which the consent probe's lapse reaches.
     */
    const budgetClock = new TestClock();
    const page = {

      evaluate: (): Promise<never> => Promise.withResolvers<never>().promise,
      url: (): string => "https://www.example.test/guide"
    } as unknown as Page;

    const pending = classifyBlockedPage(page, { clock: budgetClock, requestedUrl: "https://www.example.test/guide" });

    await settle();

    assert.deepEqual(budgetClock.requested, [ CLASSIFY_BUDGET_MS, READ_BOUND_MS ],
      "the budget and the consent probe's read bound are armed on the classification's clock");

    budgetClock.advance(CLASSIFY_BUDGET_MS);

    assert.equal((await pending).kind, "unknown", "a classification that outruns its budget resolves unknown");

    await drainClock(budgetClock);

    assert.deepEqual(budgetClock.requested, [ CLASSIFY_BUDGET_MS, READ_BOUND_MS, READ_BOUND_MS ],
      "each read the gathering went on to make bounded itself on the same clock");
    assert.equal(budgetClock.pending, 0, "nothing the classification armed outlives the drain");
  });

  test("bounds a declared-marker read that never settles at the budget, on the clock it was handed", async () => {

    /* Traced path: isDeclaredMarkerRendered, the one marker read the classification and the login watch share. A declared selector makes the marker read the
     * gathering's first page read, so a page whose evaluate never settles hangs the gathering there. The read arms its own bound as the gathering starts, ahead
     * of the classifier's budget, and each runs the budget's length on the classification's clock, so a read bounded on another clock or at the default read
     * bound changes the ledger this row reads. The lapse ends the gathering, so nothing is left armed once the clock drains.
     */
    const budgetClock = new TestClock();
    const page = {

      evaluate: (): Promise<never> => Promise.withResolvers<never>().promise,
      url: (): string => "https://www.example.test/guide"
    } as unknown as Page;

    const pending = classifyBlockedPage(page, { clock: budgetClock, indicators: { selectors: [".provider-wall"] }, requestedUrl: "https://www.example.test/guide" });

    await settle();

    assert.deepEqual(budgetClock.requested, [ CLASSIFY_BUDGET_MS, CLASSIFY_BUDGET_MS ],
      "the marker read's bound and the budget are armed on the classification's clock");

    budgetClock.advance(CLASSIFY_BUDGET_MS);

    assert.equal((await pending).kind, "unknown", "a marker read that outruns the budget resolves unknown");

    await drainClock(budgetClock);

    assert.equal(budgetClock.pending, 0, "nothing the classification armed outlives the drain");
  });
});

describe("watchForLoginPage", () => {

  // The guide the watched walk requested, the login page it landed on instead, and the marker the provider declares.
  const GUIDE_URL = "https://www.example.test/guide";
  const LOGIN_URL = "https://auth.example.test/login?token=xyz";
  const INDICATORS: AuthWallIndicators = { selectors: [".provider-wall"] };
  const MARKER_PAGE = "<div class=\"provider-wall\"><button>Sign In</button></div>";

  // The watch's cadence and hold, mirroring LOGIN_WATCH_INTERVAL_MS and LOGIN_WATCH_HOLD_MS in blockedPage.ts. The module keeps each to itself, so the rows name
  // the same values and go red against a cadence or a hold that moves without them.
  const INTERVAL_MS = 500;
  const HOLD_MS = 2000;

  // The classification a held marker on the login page answers with.
  const LOGIN_PAGE = { evidence: "a provider login page selector matched at auth.example.test/login instead of the requested www.example.test/guide", kind: "authWall" };

  /* Starts a watch on its own clock and signal, and records its settlement, so a row reads whether the watch has answered after each read rather than awaiting
   * a promise that may never settle. The first read runs as the watch starts, and each step lets a read settle, advances the clock through one cadence, and lets
   * the read that cadence releases settle in turn.
   */
  function startWatch(page: Page, indicators: AuthWallIndicators = INDICATORS): {
    answer: Promise<Nullable<BlockedPageClassification>>; clock: TestClock; settled: () => boolean; step: () => Promise<void>; stop: () => void;
  } {

    const watchClock = new TestClock();
    const controller = new AbortController();
    let settled = false;
    const answer = watchForLoginPage(page, { clock: watchClock, indicators, requestedUrl: GUIDE_URL, signal: controller.signal }).finally(() => {

      settled = true;
    });

    return {

      answer,
      clock: watchClock,
      settled: (): boolean => settled,
      step: async (): Promise<void> => {

        await settle();
        watchClock.advance(INTERVAL_MS);
        await settle();
      },
      stop: (): void => {

        controller.abort();
      }
    };
  }

  test("a marker shown on every read across the hold answers the login page's classification", async () => {

    const { page } = makeDomBackedPage(MARKER_PAGE, LOGIN_URL, [".provider-wall"]);
    const watch = startWatch(page);

    for(let elapsed = INTERVAL_MS; elapsed < HOLD_MS; elapsed += INTERVAL_MS) {

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();

      assert.equal(watch.settled(), false, "the watch holds on at " + String(elapsed) + " ms, short of the hold");
    }

    await watch.step();

    assert.equal(watch.settled(), true, "the read at the hold's end answers");
    assert.deepEqual(await watch.answer, LOGIN_PAGE, "the answer is the classification a declared selector match gives, naming the guide the read asked for");
  });

  /* The hold is a difference of the clock's monotonic readings, so a step of the time of day once the marker has first shown moves neither of its points: the
   * read a cadence short of the hold leaves the watch holding on, and the read at the hold's end answers.
   */
  const holdsAcrossWallStep = async (stepMs: number): Promise<void> => {

    const { page } = makeDomBackedPage(MARKER_PAGE, LOGIN_URL, [".provider-wall"]);
    const watch = startWatch(page);

    await settle();
    watch.clock.stepWall(stepMs);

    for(let elapsed = INTERVAL_MS; elapsed < HOLD_MS; elapsed += INTERVAL_MS) {

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();

      assert.equal(watch.settled(), false, "the watch holds on at " + String(elapsed) + " ms, short of the hold");
    }

    await watch.step();

    assert.equal(watch.settled(), true, "the read at the hold's end answers");
    assert.deepEqual(await watch.answer, LOGIN_PAGE, "with the login page's classification");
  };

  test("a marker shown across the hold answers at the hold's end when the time of day steps forward an hour", async () => {

    await holdsAcrossWallStep(3600000);
  });

  test("a marker shown across the hold answers at the hold's end when the time of day steps back an hour", async () => {

    await holdsAcrossWallStep(-3600000);
  });

  test("a marker shown for less than the hold restarts it at each read that finds none, and never answers", async () => {

    /* The marker shows for runs of reads short of the hold, each run broken by one read that finds it gone. Every run falls short of the hold while the time
     * since the marker first showed passes the hold many times over, so a watch that kept its hold across a gap, or held for no time at all, answers.
     */
    const { document, page } = makeDomBackedPage(MARKER_PAGE, LOGIN_URL, [".provider-wall"]);
    const marker = document.querySelector(".provider-wall");
    const watch = startWatch(page);

    assert.ok(marker, "the fixture holds the marker");

    for(let elapsed = INTERVAL_MS; elapsed <= (8 * HOLD_MS); elapsed += INTERVAL_MS) {

      if((elapsed % HOLD_MS) === 0) {

        marker.remove();
      } else if(!marker.isConnected) {

        document.body.append(marker);
      }

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();

      assert.equal(watch.settled(), false, "the watch has not answered at " + String(elapsed) + " ms");
    }

    watch.stop();

    assert.equal(await watch.answer, null, "the signal ended the watch with no answer");
  });

  test("a landed page on a declared host with no marker shown never answers", async () => {

    // The watch reads declared markers alone, so a host that a signed-in read can pass through on a redirect stops nothing.
    const { page } = makeDomBackedPage("<div class=\"guide\"></div>", LOGIN_URL);
    const watch = startWatch(page, { hosts: ["auth.example.test"], selectors: [".provider-wall"] });

    for(let elapsed = INTERVAL_MS; elapsed <= (4 * HOLD_MS); elapsed += INTERVAL_MS) {

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();
    }

    assert.equal(watch.settled(), false, "the watch never answered on the host alone");

    watch.stop();

    assert.equal(await watch.answer, null, "the signal ended the watch with no answer");
  });

  test("a read that fails counts as no marker and restarts the hold", async () => {

    /* The read at one second fails, as one on a page navigating mid-read does, and the marker shows on every other read. A watch that counted the failure as a
     * shown marker would answer at the hold's end, and one that let the failure propagate would reject; this one restarts the hold at the next read, half a
     * second later, and answers a full hold after that.
     */
    const { page: domPage } = makeDomBackedPage(MARKER_PAGE, LOGIN_URL, [".provider-wall"]);
    const readDom = domPage.evaluate.bind(domPage) as unknown as (fn: unknown, arg?: unknown) => Promise<unknown>;
    const failedAt = 2 * INTERVAL_MS;
    let reads = 0;
    const page = {

      evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => {

        reads++;

        if(reads === ((failedAt / INTERVAL_MS) + 1)) {

          throw new Error("Execution context was destroyed.");
        }

        return readDom(fn, arg);
      },
      url: (): string => domPage.url()
    } as unknown as Page;

    const watch = startWatch(page);
    const answersAt = failedAt + INTERVAL_MS + HOLD_MS;

    for(let elapsed = INTERVAL_MS; elapsed < answersAt; elapsed += INTERVAL_MS) {

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();

      assert.equal(watch.settled(), false, "the watch has not answered at " + String(elapsed) + " ms");
    }

    await watch.step();

    assert.equal(watch.settled(), true, "the watch answered a full hold after the read that followed the failed one");
    assert.deepEqual(await watch.answer, LOGIN_PAGE, "with the login page's classification");
  });

  test("the signal ends the watch with null, and no read follows", async () => {

    const { evaluateCalls, page } = makeDomBackedPage(MARKER_PAGE, LOGIN_URL, [".provider-wall"]);
    const watch = startWatch(page);

    await watch.step();

    watch.stop();

    assert.equal(await watch.answer, null, "the signal ended the watch with no answer");

    const readsAtStop = evaluateCalls.length;

    await watch.step();
    await watch.step();

    assert.equal(evaluateCalls.length, readsAtStop, "no read ran once the signal ended the watch");
  });

  test("a page showing nothing never answers", async () => {

    const { evaluateCalls, page } = makeDomBackedPage("<div class=\"guide\"><button>NBC</button></div>", GUIDE_URL, [".guide button"]);
    const watch = startWatch(page);

    for(let elapsed = INTERVAL_MS; elapsed <= (4 * HOLD_MS); elapsed += INTERVAL_MS) {

      // eslint-disable-next-line no-await-in-loop -- Each read settles before the clock releases the next.
      await watch.step();
    }

    assert.equal(watch.settled(), false, "the watch never answered");
    assert.deepEqual(new Set(evaluateCalls), new Set(["isAnySelectorRendered"]), "every read was the declared-marker read");

    watch.stop();

    assert.equal(await watch.answer, null, "the signal ended the watch with no answer");
  });
});
