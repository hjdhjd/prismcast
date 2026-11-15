/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * automaticLogin.test.ts: Unit tests for the automatic login in automaticLogin.ts. An attempt opens a page through the shared page helper, which would launch a
 * real Chrome; the driver takes the helper's members, every gate it reads, its record verbs, the guide load, the click and the ask of Chrome as an injected
 * AutomaticLoginDeps parameter, so the rows substitute stubs at that boundary and never drive a browser. The helper is real, so an attempt's page is muted,
 * registered and closed as production does it, and the click is the real pointer click, so the page double answers its piercing twins by name.
 *
 * The health store is real and established on a clock of its own, so a row raises a needs-login mark through it into the trigger, and the record an attempt
 * writes lands in a real health.json. Every timer the driver arms, the attempt's deadline, the read cadence and each click's settle among them, runs on one
 * TestClock, so a row drives an attempt by stepping it; the one wait outside it is the record's write, which a row lets finish before it steps on.
 *
 * The page double answers each read of the login page with the view the row has set, the view a row changes as the attempt clicks or as time passes, so a row
 * states exactly what the page showed at each read. The ask of Chrome for a saved login is a double the rows inject on the deps: it records its arguments,
 * answers the one value its row gives, and touches neither Chrome, a credential API, the page nor any field. No row reads the body of savedLogin.ts.
 *
 * The page read itself, readLoginPage, runs directly in the test process against a synthetic happy-dom document. happy-dom implements no layout and answers
 * :autofill false, so its rows stub each shown element's rectangle and each Chrome-filled field's match of :autofill.
 */
import type { AutomaticLoginDeps, LoginPageReading } from "./automaticLogin.ts";
import type { AutomaticLoginRoute, Nullable, ProviderModule, SignIn } from "../types/index.ts";
import type { Browser, Page } from "puppeteer-core";
import { LOG, formatError, getStreamId, runWithStreamContext } from "../utils/index.ts";
import { LOGIN_TAG_SELECTORS, defaultAutomaticLoginDeps, installAutomaticLoginTrigger, noteAutomaticLoginCheck, readLoginPage, requestAutomaticLogin,
  setAutomaticLoginStopObserver, stopAutomaticLogin } from "./automaticLogin.ts";
import { TestClock, settle, waitUntil } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearDomainAuthRequirement, endLoginAttempt, flushHealthStateNow, getDomainAuthState, getLoginAttemptEnd, isHealthStateLoaded, loadHealthState,
  markDomainAuth, markDomainAuthRequired, recordLoginAttempt } from "../config/health.ts";
import { createDiscoveryPage, emulateLayoutSurface, getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isGracefulShutdown, isLoginOnScreen,
  isSavedLoginApprovalOn, registerManagedPage, syncWindowVisibility, unregisterManagedPage } from "./index.ts";
import { firstOf, makeFakePage, requireElement, stubRect, withDocument } from "../testing.helpers.ts";
import { getProvidersForDomain, isProviderInUse } from "./channelSelection.ts";
import { heldPageWaitMs, isProviderPageHeld, requestAutomaticLoginCheck } from "./precaching.ts";
import { makeRegistryEntry, makeSourceAttempt } from "../streaming/registry.helpers.ts";
import type { CaptureImpairment } from "./browserSupervisor.ts";
import type { PendingPageCall } from "../testing.helpers.ts";
import type { SavedLoginAnswer } from "./savedLogin.ts";
import type { StreamRegistryEntry } from "../streaming/registry.ts";
import type { TestContext } from "node:test";
import { askChromeForSavedLogin } from "./savedLogin.ts";
import assert from "node:assert/strict";
import { clickSelectorByCoordinate } from "./pointerClick.ts";
import { getAllStreams } from "../streaming/registry.ts";
import { getHealthFilePath } from "../config/paths.ts";
import { getSignIn } from "../providers/index.ts";
import { isAutomaticLoginEnabled } from "../config/services.ts";
import { loadDocument } from "./navigation.ts";
import { makeSignIn } from "../providers/index.helpers.ts";
import { readFileSync } from "node:fs";
import { requestCookieCarry } from "./cookieCarry.ts";
import { startOverlayHandling } from "./consent.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// The instant every row's clock starts at.
const START = 1700000000000;

/* The driver's own timings, mirroring the module-private constants in automaticLogin.ts: the arm after a mark, the re-arm of a busy fire, the attempt's deadline,
 * the wait for Chrome's fill and the page wait. The module keeps them to itself, so the rows name the same values and go red against a driver whose timings
 * move without them.
 */
const ARM_DELAY_MS = 5000;
const REARM_DELAY_MS = 60000;
const ATTEMPT_DEADLINE_MS = 60000;
const FILL_WAIT_MS = 5000;
const PAGE_WAIT_MS = 20000;

// How far each step of a row's run advances the clock, and the macrotask boundaries a row crosses after each, so every continuation a step released has run.
const STEP_MS = 100;
const SETTLE_TURNS = 3;

// The stand-in service: its registrable domain, its guide, its login pages and the page a login lands on.
const DOMAIN = "stub-login.test";
const SLUG = "stub-login";
const GUIDE_URL = "https://www." + DOMAIN + "/guide";
const LOGIN_URL = "https://auth." + DOMAIN + "/login";
const PASSWORD_URL = "https://auth." + DOMAIN + "/password";
const PASSCODE_URL = "https://auth." + DOMAIN + "/passcode";
const HOME_URL = "https://www." + DOMAIN + "/home";

// The point each click target resolves to, so a pointer click names the control it landed on.
const ENTRY_POINT = { x: 10, y: 10 };
const SUBMIT_POINT = { x: 20, y: 20 };
const TERMS_POINT = { x: 30, y: 30 };
const AGREE_POINT = { x: 40, y: 40 };
const REMEMBER_POINT = { x: 50, y: 50 };

/**
 * What the page shows at a read: the address it landed on, the read's answer, and whether something covers the control a click resolves.
 */
interface View {

  readonly covered: boolean;
  readonly reading: LoginPageReading;
  readonly url: string;
}

// A read that shows nothing the attempt recognizes, which every view below starts from.
const NOTHING: LoginPageReading = { agree: false, entry: false, other: false, password: null, remember: null, submit: null, terms: null, username: null };

/**
 * The ask's answer by default: Chrome fills every login field the page shows, as it does from a saved login holding a username and a password.
 * @returns The ask's answer.
 */
async function fillEveryField(): Promise<SavedLoginAnswer> {

  const { password, username } = current.reading;

  current = view(current.url, { ...current.reading, password: (password === null) ? null : { filled: true }, username: (username === null) ? null : { filled: true } },
    current.covered);

  return "filled";
}

/**
 * Builds a view.
 * @param url - The address the page landed on.
 * @param reading - What the read shows beyond nothing.
 * @param covered - Whether something covers the control a click resolves.
 * @returns The view.
 */
function view(url: string, reading: Partial<LoginPageReading> = {}, covered = false): View {

  return { covered, reading: { ...NOTHING, ...reading }, url };
}

const GUIDE_SIGNED_OUT = view(GUIDE_URL, { entry: true });
const GUIDE_PROMPT = view(GUIDE_URL, { agree: true, entry: true });
const LOGIN_EMPTY = view(LOGIN_URL, { password: { filled: false }, submit: { enabled: true }, username: { filled: false } });
const LOGIN_FILLED = view(LOGIN_URL, { password: { filled: true }, submit: { enabled: true }, username: { filled: true } });
const LOGIN_GREYED = view(LOGIN_URL, { ...LOGIN_FILLED.reading, submit: { enabled: false } });
const LOGIN_TERMS = view(LOGIN_URL, { ...LOGIN_FILLED.reading, terms: { checked: false } });
const LOGIN_TERMS_TICKED = view(LOGIN_URL, { ...LOGIN_FILLED.reading, terms: { checked: true } });
const LOGIN_REMEMBER = view(LOGIN_URL, { ...LOGIN_FILLED.reading, remember: { checked: false } });
const LOGIN_REMEMBER_TICKED = view(LOGIN_URL, { ...LOGIN_FILLED.reading, remember: { checked: true } });
const EMAIL_FILLED = view(LOGIN_URL, { submit: { enabled: true }, username: { filled: true } });
const EMAIL_GREYED = view(LOGIN_URL, { ...EMAIL_FILLED.reading, submit: { enabled: false } });
const EMAIL_EMPTY = view(LOGIN_URL, { submit: { enabled: true }, username: { filled: false } });
const SIGNED_IN = view(HOME_URL);

/**
 * Builds the stand-in provider with a route, or with none for a provider that does not offer automatic login. The double-cast documents that the driver and the
 * helper touch only this subset of the provider surface.
 * @param route - The provider's declared route, or undefined for none.
 * @param signIn - The record's fields a row declares beyond the route and the marker, on top of them.
 * @returns The provider.
 */
function makeProvider(route?: AutomaticLoginRoute, signIn: Partial<SignIn> = {}): ProviderModule {

  const stub = { guideUrl: GUIDE_URL, label: "Stub Login", slug: SLUG, strategy: {} };
  const record = makeSignIn(stub, { ...((route === undefined) ? {} : { route }), wall: { selectors: ["a.sign-in"] }, ...signIn });

  return { ...stub, signIn: record } as unknown as ProviderModule;
}

/**
 * What an attempt's page double recorded: the controls the pointer clicks landed on, the in-page clicks, when it closed, its event listeners, and the page.
 */
interface AttemptPage {

  readonly clicks: string[];
  closedAt: Nullable<number>;
  inPageClicks: number;
  readonly listeners: { event: string; listener: (...args: unknown[]) => void }[];
  readonly page: Page;
}

// One call of the ask double: the page, the fields and the signal it was handed, and when.
interface AskCall {

  readonly at: number;
  readonly fields: unknown;
  readonly page: Page;
  readonly signal: AbortSignal;
}

// The mutable state the stubs read, so a row shapes each gate, each page and each answer by assignment. Every row starts from the state beforeEach writes.
let acquisitions = 0;
let afterClick: (target: string) => void = () => { /* The page stays as it is. */ };
let approvalOn = true;
let askAnswer: () => Promise<SavedLoginAnswer> = fillEveryField;
let askCalls: AskCall[] = [];
let browserConnected = true;
let carryRequests = 0;
let checkRequests: { pageClosed: boolean; slug: string }[] = [];
let clock = new TestClock(START);
let current: View = GUIDE_SIGNED_OUT;
let deps: AutomaticLoginDeps;
let enabled = new Set<string>();
let healthLoaded: Nullable<boolean> = null;
let heldSlugs = new Set<string>();
let impairment: Nullable<CaptureImpairment> = null;
let loadHold: () => Promise<void> = async () => { /* The load ends at once. */ };
let loads: { at: number; options: unknown; recordAtLoad: unknown; url: string }[] = [];
let loginOnScreen = false;
let lookupThrows = false;
let notInUse = false;
let pages: AttemptPage[] = [];
let provider = makeProvider("chromeFill");
let readArgs: unknown[][] = [];
let readInterruptions: Error[] = [];
let recordAnswer: Nullable<boolean> = null;
let shuttingDown = false;
let stopCalls = 0;
let streams: StreamRegistryEntry[] = [];
let syncs = 0;

// The clock the health store runs on, and the teardowns for that establishment and for the trigger each row installs.
let healthClock = new TestClock(START);
let disposeHealthStore: () => Promise<void>;
let uninstallTrigger: () => void;

/**
 * Answers one evaluate the attempt page receives, by the page function's name: a read of the login page with the view the row set, the piercing click's resolver with the
 * point of a control the view shows, its hit test with whether the view covers that control or a terms prompt covers its sign-in marker, and the in-page click, which the
 * attempt never allows, with a click it counts. A closed page rejects every evaluate, as Puppeteer's does.
 * @param call - The evaluate call.
 * @param record - The page's record.
 */
function answerEvaluate(call: PendingPageCall<unknown>, record: AttemptPage): void {

  if(record.closedAt !== null) {

    call.reject(new Error("Protocol error (Runtime.callFunctionOn): Target closed."));

    return;
  }

  const name = (call.args[0] as { name: string }).name;

  switch(name) {

    case "readLoginPage": {

      readArgs.push(call.args.slice(1));

      const interruption = readInterruptions.shift();

      if(interruption) {

        call.reject(interruption);

        break;
      }

      call.resolve(current.reading);

      break;
    }

    case "locatePiercingSelectorCoordinate": {

      const points = new Map([ [ LOGIN_TAG_SELECTORS.entry, current.reading.entry ? ENTRY_POINT : null ],
        [ LOGIN_TAG_SELECTORS.submit, (current.reading.submit !== null) ? SUBMIT_POINT : null ],
        [ LOGIN_TAG_SELECTORS.terms, (current.reading.terms !== null) ? TERMS_POINT : null ],
        [ LOGIN_TAG_SELECTORS.agree, current.reading.agree ? AGREE_POINT : null ],
        [ LOGIN_TAG_SELECTORS.remember, (current.reading.remember !== null) ? REMEMBER_POINT : null ] ]);

      call.resolve(points.get(call.args[1] as string) ?? null);

      break;
    }

    case "isPiercingSelectorAtPoint": {

      // A terms prompt the view shows covers the sign-in marker beneath it.
      call.resolve(!current.covered && !(current.reading.agree && ((call.args[1] as { selector: string }).selector === LOGIN_TAG_SELECTORS.entry)));

      break;
    }

    case "clickSelectorInPage": {

      record.inPageClicks++;
      call.resolve("clicked");

      break;
    }

    default: {

      call.reject(new Error("The attempt page double does not answer " + name + "."));
    }
  }
}

/**
 * Builds an attempt's page double on makeFakePage: every evaluate answered by answerEvaluate, the mute script answered, each pointer click recorded by the
 * control its point names and handed to the row's afterClick, the address read from the row's view while the page is open, and a close that records when it
 * came. A closed page's address read throws, as Puppeteer's main frame assertion does once a closed page has lost its main frame, so a row sees an address read
 * only when it was taken before the close.
 * @returns The page.
 */
function makeAttemptPage(): Page {

  const fake = makeFakePage({

    clock,
    onEvaluate: (call): void => { answerEvaluate(call, record); },
    onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "mute" }); },
    onMouseClick: (call): void => {

      const target = new Map([ [ AGREE_POINT.x, "agree" ], [ ENTRY_POINT.x, "entry" ], [ REMEMBER_POINT.x, "remember" ], [ TERMS_POINT.x, "terms" ] ])
        .get(call.args[0] as number) ?? "submit";

      record.clicks.push(target);
      call.resolve(undefined);
      afterClick(target);
    }
  });

  const record: AttemptPage = { clicks: [], closedAt: null, inPageClicks: 0, listeners: fake.listeners, page: fake.page };

  Object.defineProperty(fake.page, "close", { configurable: true, value: async (): Promise<void> => {

    record.closedAt ??= clock.now();
    fake.setClosed(true);
  } });
  Object.defineProperty(fake.page, "url", { configurable: true, value: (): string => {

    if(record.closedAt !== null) {

      throw new Error("Requesting main frame too early!");
    }

    return current.url;
  } });

  pages.push(record);

  return fake.page;
}

/**
 * Builds the driver's dependency set around a clock. Each gate reads the mutable state above at call time; the record, the loaded reader and the domain's reads
 * are the real health store's unless a row overrides them; the guide load records itself and holds as the row says; the click is the real pointer click; and
 * the ask, the check request and the cookie carry record what they were asked. Typed as the production port so the doubles cannot drift.
 * @param rowClock - The clock every timer the driver arms runs on.
 * @returns The dependencies.
 */
function makeDeps(rowClock: TestClock): AutomaticLoginDeps {

  return {

    askChromeForSavedLogin: async (page, fields, signal): Promise<SavedLoginAnswer> => {

      askCalls.push({ at: rowClock.now(), fields, page, signal });

      return askAnswer();
    },
    clickSelectorByCoordinate,
    clock: rowClock,
    createDiscoveryPage: async (): Promise<Page> => makeAttemptPage(),
    emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
    endLoginAttempt,
    getAllStreams: (): StreamRegistryEntry[] => streams,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
    getCurrentBrowser: async (): Promise<Browser> => {

      acquisitions++;

      return {} as unknown as Browser;
    },
    getDomainAuthState,
    getLoginAttemptEnd,
    getProvidersForDomain: (domain: string): ProviderModule[] => {

      if(lookupThrows) {

        throw new Error("The provider lookup failed.");
      }

      return (domain === DOMAIN) ? [provider] : [];
    },
    getSignIn: (id: string): SignIn | undefined => ((id === SLUG) ? provider.signIn : undefined),
    isAutomaticLoginEnabled: (tag: string): boolean => enabled.has(tag),
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => shuttingDown,
    isHealthStateLoaded: (): boolean => healthLoaded ?? isHealthStateLoaded(),
    isLoginOnScreen: (): boolean => loginOnScreen,
    isProviderInUse: (): boolean => !notInUse,
    isProviderPageHeld: (slug: string): boolean => heldSlugs.has(slug),
    isSavedLoginApprovalOn: (): boolean => approvalOn,
    loadDocument: async (_page, url, options): Promise<void> => {

      // What health.json holds for the domain as the load begins, read from the file itself.
      const persisted = JSON.parse(readFileSync(getHealthFilePath(), "utf8")) as { loginAttempts?: Record<string, unknown> };

      loads.push({ at: rowClock.now(), options, recordAtLoad: persisted.loginAttempts?.[DOMAIN] ?? null, url });

      await loadHold();
    },
    recordLoginAttempt: async (domain: string): Promise<boolean> => recordAnswer ?? recordLoginAttempt(domain),
    registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
    requestAutomaticLoginCheck: (checked: ProviderModule): void => { checkRequests.push({ pageClosed: pages.at(-1)?.closedAt !== null, slug: checked.slug }); },
    requestCookieCarry: (): void => { carryRequests++; },
    startOverlayHandling: async (): Promise<void> => { /* No overlay to poll. */ },
    syncWindowVisibility: async (): Promise<void> => { syncs++; },
    unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
  };
}

/**
 * Advances the clock and lets every continuation the advance released run.
 * @param ms - How far to advance.
 */
async function step(ms: number): Promise<void> {

  clock.advance(ms);

  await settle(SETTLE_TURNS);
}

/**
 * Runs the clock forward in short steps, so each wait the attempt registers after the last one fired is reached in turn.
 * @param ms - How far to run.
 */
async function runFor(ms: number): Promise<void> {

  for(let ran = 0; ran < ms; ran += STEP_MS) {

    // eslint-disable-next-line no-await-in-loop -- Each step has to settle before the next one advances the clock.
    await step(STEP_MS);
  }
}

/**
 * Raises a needs-login mark on the domain through the health store, fires the attempt it arms, and waits for the attempt's guide load, which the real record's
 * write comes before. Answers the instant the attempt fired.
 * @returns The instant of the fire.
 */
async function markAndLoad(): Promise<number> {

  markDomainAuthRequired(DOMAIN);

  await step(ARM_DELAY_MS);

  const firedAt = clock.now();

  await waitUntil(() => loads.length === 1, { description: "the attempt's guide load" });
  await settle(SETTLE_TURNS);

  return firedAt;
}

/**
 * The attempt's one page.
 * @returns The page's record.
 */
function attemptPage(): AttemptPage {

  assert.equal(pages.length, 1, "the attempt opened one page");

  return firstOf(pages, "the attempt's page");
}

/**
 * Reads the arguments of each call a mocked logger method received.
 * @param mock - The mocked method.
 * @returns Each call's arguments.
 */
function linesOf(mock: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] {

  return mock.mock.calls.map((call) => call.arguments);
}

/**
 * Mocks the logger's warn and debug for a row and answers the mocks.
 * @param t - The row's test context.
 * @returns The warn and debug mocks.
 */
function mockLog(t: TestContext): { debug: ReturnType<typeof t.mock.method>; warn: ReturnType<typeof t.mock.method> } {

  return { debug: t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ }), warn: t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ }) };
}

/**
 * Answers the evidence of the one stop warning a row logged.
 * @param warn - The warn mock.
 * @returns The evidence the warning carried.
 */
function stopEvidence(warn: { mock: { calls: { arguments: unknown[] }[] } }): string {

  const lines = linesOf(warn).filter((line) => String(line[0]).startsWith("PrismCast couldn't finish logging in to %s automatically"));

  assert.equal(lines.length, 1, "one stop warning was logged");

  return String(firstOf(lines, "the stop warning")[2]);
}

beforeEach(async () => {

  acquisitions = 0;
  afterClick = (): void => { /* The page stays as it is. */ };
  approvalOn = true;
  askAnswer = fillEveryField;
  askCalls = [];
  browserConnected = true;
  carryRequests = 0;
  checkRequests = [];
  clock = new TestClock(START);
  current = GUIDE_SIGNED_OUT;
  deps = makeDeps(clock);
  enabled = new Set<string>([SLUG]);
  healthLoaded = null;
  heldSlugs = new Set<string>();
  impairment = null;
  loadHold = async (): Promise<void> => { /* The load ends at once. */ };
  loads = [];
  loginOnScreen = false;
  lookupThrows = false;
  notInUse = false;
  pages = [];
  provider = makeProvider("chromeFill");
  readArgs = [];
  readInterruptions = [];
  recordAnswer = null;
  shuttingDown = false;
  stopCalls = 0;
  streams = [];
  syncs = 0;

  // The store's flush debounce arms on a clock of its own, which no row advances, so the debounce never writes behind a row; the record's own write is the one
  // write a row makes, and the teardown's flush lands the rest.
  healthClock = new TestClock(START);
  disposeHealthStore = await useHealthStoreOnClock(healthClock);
  uninstallTrigger = installAutomaticLoginTrigger(deps);
  setAutomaticLoginStopObserver(() => { stopCalls++; });
});

afterEach(async () => {

  // The slots are module state, so every row ends with the stop the exit sequence runs, leaving the module as a new process finds it.
  uninstallTrigger();
  stopAutomaticLogin();
  await settle(SETTLE_TURNS);
  await disposeHealthStore();
});

describe("automatic login - the trigger", () => {

  test("a needs-login mark through the store arms one attempt the arm delay out, and a repeat mark arms nothing more", () => {

    markDomainAuthRequired(DOMAIN);
    markDomainAuthRequired(DOMAIN);

    assert.equal(clock.pending, 1, "one attempt stands armed");
    assert.deepEqual(clock.requested, [ARM_DELAY_MS], "the first mark armed it the arm delay out, and the repeat armed nothing");
    assert.equal(acquisitions, 0, "an arm reaches for no browser");
  });

  test("a mark on a provider that offers no automatic login, or whose automatic login is off, arms nothing", () => {

    provider = makeProvider();
    markDomainAuthRequired(DOMAIN);

    assert.equal(clock.pending, 0, "a provider declaring no route is never armed");

    provider = makeProvider("askChrome");
    enabled = new Set<string>();
    markDomainAuthRequired(DOMAIN);

    assert.equal(clock.pending, 0, "a provider whose automatic login is off is never armed");
  });

  test("a verified mark, a dismissal and a mark asking for something besides a login arm nothing", () => {

    markDomainAuth(DOMAIN);

    assert.equal(clock.pending, 0, "a verified mark arms nothing");

    // The dismissal needs a flag to clear, and the flag's own mark arms an attempt, which the stop takes back before the dismissal lands.
    markDomainAuthRequired(DOMAIN);
    stopAutomaticLogin();
    clearDomainAuthRequirement(DOMAIN);

    assert.equal(clock.pending, 0, "a dismissal arms nothing");

    markDomainAuthRequired(DOMAIN, "zipCode");

    assert.equal(clock.pending, 0, "a mark from a page asking a person for something besides a login arms nothing");
  });

  test("a throw from the request is contained with one warning, and the mark returns to the work that raised it", (t) => {

    const { warn } = mockLog(t);

    lookupThrows = true;

    assert.doesNotThrow(() => { markDomainAuthRequired(DOMAIN); }, "the mark returns to its caller");
    assert.deepEqual(linesOf(warn), [[ "The automatic login trigger failed: %s.", formatError(new Error("The provider lookup failed.")) ]],
      "one warning names the throw");
    assert.equal(getDomainAuthState(DOMAIN)?.status, "needsLogin", "the mark itself stands");
  });

  test("the request and the attempt its arm fires run outside the stream context the request was made in", async () => {

    /* The row asks for an attempt inside a tune's stream context and advances the clock there too. The test clock runs a timer's callback inside the advance, so
     * the fire inherits the tune's context unless the arm's callback leaves it. The row reads the context itself to prove it was live, and the shutdown check, the
     * first gate the request and the fire each read, records the context each of them ran in; the browser check then drops the fire before any page.
     */
    const observed: (string | undefined)[] = [];
    let requestedIn: string | undefined;
    const rowDeps: AutomaticLoginDeps = {

      ...deps,
      isBrowserConnected: (): boolean => false,
      isGracefulShutdown: (): boolean => {

        observed.push(getStreamId());

        return false;
      }
    };

    await runWithStreamContext({ streamId: "tune-login" }, async () => {

      requestedIn = getStreamId();
      requestAutomaticLogin(DOMAIN, rowDeps);
      clock.advance(ARM_DELAY_MS);
    });

    assert.equal(requestedIn, "tune-login", "the request was made inside the tune's context");
    assert.deepEqual(observed, [ undefined, undefined ], "the request's own read and the fired attempt's read each saw no stream context");
    assert.equal(acquisitions, 0, "the fire opened no page");
  });
});

/**
 * A gate a fire reads before it opens a page: what makes it fail, and the reason its debug line gives.
 */
interface Gate {

  readonly fail: () => Promise<void>;
  readonly name: string;
  readonly reason: string;
}

describe("automatic login - the fire's gates", () => {

  // The gates that drop the slot, in the order the fire reads them. The provider asks Chrome, so the approval's gate is in play.
  const dropGates: readonly Gate[] = [

    { fail: async (): Promise<void> => { shuttingDown = true; }, name: "a shutdown", reason: "PrismCast is shutting down" },
    { fail: async (): Promise<void> => { browserConnected = false; }, name: "no browser", reason: "no browser is running" },
    { fail: async (): Promise<void> => { enabled = new Set<string>(); }, name: "the setting off", reason: "its automatic login is off" },
    { fail: async (): Promise<void> => { notInUse = true; }, name: "a provider not in use", reason: "PrismCast does not count it as in use" },
    { fail: async (): Promise<void> => { healthLoaded = false; }, name: "a health store whose load could not read health.json",
      reason: "the health store could not read health.json, so no record of the attempt could land" },
    { fail: async (): Promise<void> => { markDomainAuthRequired(DOMAIN, "zipCode"); }, name: "a mark asking for something besides a login",
      reason: "its domain does not read as needing a login a password can finish" },
    { fail: async (): Promise<void> => { assert.equal(await recordLoginAttempt(DOMAIN), true, "the earlier record landed"); }, name: "a standing record",
      reason: "the record of an earlier attempt stands until a login check confirms a login" },
    { fail: async (): Promise<void> => { approvalOn = false; }, name: "a route asking Chrome on a browser launched without the approval",
      reason: "the running browser was launched without the approval its route needs" },
    { fail: async (): Promise<void> => { loginOnScreen = true; }, name: "a login on screen", reason: "a login is on screen" }
  ];

  for(const [ index, gate ] of dropGates.entries()) {

    test("a fire drops at " + gate.name + ", ahead of every gate after it, and opens no page", async (t) => {

      const { debug } = mockLog(t);

      provider = makeProvider("askChrome");
      markDomainAuthRequired(DOMAIN);

      // Every gate from this one on fails, so the line the drop logs names the first of them the fire reads.
      for(const later of dropGates.slice(index)) {

        // eslint-disable-next-line no-await-in-loop -- Each gate fails in order, the standing record's write landing before the next.
        await later.fail();
      }

      await step(ARM_DELAY_MS);

      assert.equal(acquisitions, 0, "the fire reached for no browser");
      assert.equal(pages.length, 0, "no page opened");
      assert.equal(clock.pending, 0, "the slot was dropped with no timer left");
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping")),
        [[ "browser:automaticLogin", "Skipping the automatic login of %s: %s.", "Stub Login", gate.reason ]], "the drop names this gate");
    });
  }

  // The gates that re-arm the slot a minute out, in the order the fire reads them, each with what clears it.
  const rearmGates: readonly (Gate & { readonly clear: () => void })[] = [

    { clear: (): void => { impairment = null; }, fail: async (): Promise<void> => { impairment = { reason: "a stub impairment", since: START }; },
      name: "a capture impairment", reason: "the browser is impaired" },
    { clear: (): void => { streams = []; }, fail: async (): Promise<void> => { streams = [makeRegistryEntry({ url: GUIDE_URL })]; },
      name: "a stream on the provider", reason: "a stream on it holds its site open" },
    { clear: (): void => { heldSlugs = new Set<string>(); }, fail: async (): Promise<void> => { heldSlugs = new Set<string>([SLUG]); },
      name: "another page of the provider", reason: "another page of its site is open" }
  ];

  test("a fire holds at an attempt tuning the provider beside an established stream on another site, as at a stream on the provider", async (t) => {

    const { debug } = mockLog(t);

    // The stream plays on another site while its record holds an attempt tuning the provider, a page on the provider's site the page reader names.
    recordAnswer = false;
    markDomainAuthRequired(DOMAIN);
    streams = [makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [makeSourceAttempt({ key: "provider-source", url: GUIDE_URL })],
      url: "https://www.other-site.test/live" })];

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 0, "the fire reached for no browser");
    assert.equal(clock.nextDeadline, clock.now() + REARM_DELAY_MS, "the attempt is armed again a minute out");
    const holds = linesOf(debug).filter((line) => String(line[1]).startsWith("Holding"));

    assert.deepEqual(holds, [[ "browser:automaticLogin", "Holding the automatic login of %s: %s. Re-arming in %ds.", "Stub Login", "a stream on it holds its site open",
      REARM_DELAY_MS / 1000 ]], "the hold names the stream gate");
  });

  for(const [ index, gate ] of rearmGates.entries()) {

    test("a fire holds at " + gate.name + ", ahead of every gate after it, re-arms a minute out, and opens the page once it clears", async (t) => {

      const { debug } = mockLog(t);

      // The attempt this row opens ends before its load, so the row needs no record's write.
      recordAnswer = false;
      markDomainAuthRequired(DOMAIN);

      for(const later of rearmGates.slice(index)) {

        // eslint-disable-next-line no-await-in-loop -- Each gate fails in order.
        await later.fail();
      }

      await step(ARM_DELAY_MS);

      assert.equal(acquisitions, 0, "the fire reached for no browser");
      assert.equal(clock.nextDeadline, clock.now() + REARM_DELAY_MS, "the attempt is armed again a minute out");
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Holding")),
        [[ "browser:automaticLogin", "Holding the automatic login of %s: %s. Re-arming in %ds.", "Stub Login", gate.reason, REARM_DELAY_MS / 1000 ]],
        "the hold names this gate");

      for(const later of rearmGates) {

        later.clear();
      }

      await step(REARM_DELAY_MS);

      assert.equal(acquisitions, 1, "the re-armed fire opened the page once the gate cleared");
    });
  }

  test("an answer that health.json does not hold the record opens no load and no click, and the blank page closes", async () => {

    recordAnswer = false;
    markDomainAuthRequired(DOMAIN);

    await step(ARM_DELAY_MS);

    const page = attemptPage();

    assert.equal(loads.length, 0, "the guide never loaded");
    assert.deepEqual(page.clicks, [], "nothing was clicked");
    assert.notEqual(page.closedAt, null, "the blank page closed");
    assert.equal(clock.pending, 0, "the attempt's deadline went with it");
  });

  test("health.json holds the attempt's record when the guide's load begins", async () => {

    current = SIGNED_IN;

    await markAndLoad();

    const load = firstOf(loads, "the guide's load");

    assert.deepEqual(load.recordAtLoad, { end: "unfinished" }, "the record was in the file before the load began");
    assert.equal(load.url, GUIDE_URL, "the attempt loads the provider's guide itself");
    assert.deepEqual(load.options, { clock, readiness: "domcontentloaded" }, "at its document's DOMContentLoaded, on the driver's clock");
  });

  test("a record ended before a reload stands after it, and drops the next mark's fire", async (t) => {

    const { debug } = mockLog(t);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "the record landed");
    assert.equal(endLoginAttempt(DOMAIN, "needsPerson"), true, "and took its stop");

    await flushHealthStateNow();
    await loadHealthState(null, healthClock);

    assert.equal(getLoginAttemptEnd(DOMAIN), "needsPerson", "the reloaded store holds the ended record");

    markDomainAuthRequired(DOMAIN);

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 0, "the fire opened no page");
    assert.ok(linesOf(debug).some((line) => line[3] === "the record of an earlier attempt stands until a login check confirms a login"), "the record dropped it");
  });
});

/**
 * Asserts an attempt ended submitted: one check request, made once the page had closed, one cookie carry, no stop, and the record standing for the check.
 */
function assertSubmitted(): void {

  assert.deepEqual(checkRequests, [{ pageClosed: true, slug: SLUG }], "one automatic login check was requested, once the page had closed");
  assert.equal(carryRequests, 1, "one cookie carry was requested");
  assert.equal(stopCalls, 0, "no stop was told");
  assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the record stands until the check confirms the login");
}

/**
 * Emits a page event on the attempt's page to every listener registered for it.
 * @param event - The event's name.
 * @param arg - What the event carries.
 */
function emitOnPage(event: string, arg: unknown): void {

  for(const registration of attemptPage().listeners.filter((candidate) => candidate.event === event)) {

    registration.listener(arg);
  }
}

describe("automatic login - the walks", () => {

  test("a walk whose guide lands on a login form Chrome filled, as Cox's does, takes one submit and ends in a check request and a cookie carry", async () => {

    // The guide's declared marker is the login form's password field, so the read finds a form and no entry.
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click");
    assert.equal(askCalls.length, 0, "Chrome's own fill asked nothing");
    assert.notEqual(attemptPage().closedAt, null, "the page closed");
    assertSubmitted();
  });

  test("a walk through an entry link to a login form the ask fills, as Hulu's does, takes the entry click and one submit and ends in a check", async () => {

    provider = makeProvider("askChrome");
    afterClick = (target): void => { current = (target === "entry") ? LOGIN_EMPTY : SIGNED_IN; };

    await markAndLoad();
    await runFor(FILL_WAIT_MS + 2000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the entry click and one submit click");
    assert.equal(askCalls.length, 1, "the ask ran once");
    assert.equal(firstOf(askCalls, "the ask's call").page, attemptPage().page, "on the attempt's page");
    assert.deepEqual(firstOf(askCalls, "the ask's call").fields, { password: LOGIN_TAG_SELECTORS.password, username: LOGIN_TAG_SELECTORS.username },
      "with the tag selector of each field the read found");
    assertSubmitted();
  });

  test("a walk through an entry link to a login form Chrome fills a second later, as HBO Max's does, asks nothing and re-applies the window policy", async () => {

    afterClick = (target): void => {

      if(target === "submit") {

        current = SIGNED_IN;

        return;
      }

      current = LOGIN_EMPTY;
      clock.schedule(() => { current = LOGIN_FILLED; }, 1000);
    };

    await markAndLoad();
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the entry click and one submit click");
    assert.equal(askCalls.length, 0, "Chrome's own fill asked nothing");

    // The helper's sync after the open and in its close, the sync after the load, and one after each navigation the attempt saw.
    assert.equal(syncs, 5, "the window policy was applied after the load and after each navigation");
    assertSubmitted();
  });

  test("a login form beside an unticked terms-agreement box, as Cox's is, takes one tick and then one submit, and ends in a check", async (t) => {

    const { debug } = mockLog(t);

    current = LOGIN_TERMS;
    afterClick = (target): void => { current = (target === "terms") ? LOGIN_TERMS_TICKED : SIGNED_IN; };

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "terms", "submit" ], "the tick, then one submit click");
    assert.ok(linesOf(debug).some((line) => (line[1] === "Ticked its terms-agreement box on %s for %s.") && (line[2] === "auth.stub-login.test/login")),
      "the tick's debug line names the page");
    assertSubmitted();
  });

  test("a walk through a terms prompt over the sign-in marker, as HBO Max's is, agrees once, then clicks the marker and submits", async (t) => {

    const { debug } = mockLog(t);

    current = GUIDE_PROMPT;
    afterClick = (target): void => { current = (target === "agree") ? GUIDE_SIGNED_OUT : ((target === "entry") ? LOGIN_FILLED : SIGNED_IN); };

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "agree", "entry", "submit" ], "the agreement, then the marker, then one submit");
    assert.ok(linesOf(debug).some((line) => (line[1] === "Clicked %s on %s for %s.") && (line[2] === "its terms prompt")), "the agreement's debug line");
    assertSubmitted();
  });

  test("a terms prompt that comes over the sign-in marker while its click waits hands the page back, takes the agreement, and the marker its click", async () => {

    current = view(GUIDE_URL, { entry: true }, true);
    afterClick = (target): void => { current = (target === "agree") ? GUIDE_SIGNED_OUT : ((target === "entry") ? LOGIN_FILLED : SIGNED_IN); };

    await markAndLoad();
    clock.schedule(() => { current = GUIDE_PROMPT; }, 1000);
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "agree", "entry", "submit" ], "the agreement, then the marker, then one submit");
    assertSubmitted();
  });

  test("the attempt's page read is handed its provider's declared agree selector", async () => {

    provider = makeProvider("chromeFill", { steps: { agree: "#prompt button" } });
    current = view(GUIDE_URL, { other: true });

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(readArgs[0], [ ["a.sign-in"], "#prompt button", null ], "the markers, then the agree selector, then no keep-signed-in selector");
  });

  test("the attempt's page read is handed its provider's declared keep-signed-in selector", async () => {

    provider = makeProvider("chromeFill", { steps: { remember: "#remember" } });
    current = view(GUIDE_URL, { other: true });

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(readArgs[0], [ ["a.sign-in"], null, "#remember" ], "the markers, no agree selector, then the keep-signed-in selector");
  });

  const keeps: readonly { readonly after: View; readonly clicks: readonly string[]; readonly name: string; readonly start: View }[] = [

    { after: LOGIN_REMEMBER_TICKED, clicks: [ "remember", "submit" ], name: "ticks an unticked keep-signed-in box, then submits", start: LOGIN_REMEMBER },
    { after: LOGIN_REMEMBER, clicks: [ "remember", "submit" ], name: "submits when its keep-signed-in box does not take the tick", start: LOGIN_REMEMBER },
    { after: LOGIN_REMEMBER_TICKED, clicks: ["submit"], name: "takes no tick on a keep-signed-in box already ticked", start: LOGIN_REMEMBER_TICKED },
    { after: view(LOGIN_URL, { ...LOGIN_TERMS_TICKED.reading, remember: { checked: true } }), clicks: [ "terms", "remember", "submit" ],
      name: "ticks its terms-agreement box, then its keep-signed-in box, then submits", start: view(LOGIN_URL, { ...LOGIN_TERMS.reading, remember: { checked: false } }) }
  ];

  for(const keep of keeps) {

    test("a login form with a keep-signed-in box " + keep.name, async () => {

      current = keep.start;
      afterClick = (target): void => {

        if(target === "submit") {

          current = SIGNED_IN;

          return;
        }

        current = (target === "terms") ? view(LOGIN_URL, { ...LOGIN_TERMS_TICKED.reading, remember: keep.start.reading.remember }) : keep.after;
      };

      await markAndLoad();
      await runFor(2000);

      assert.deepEqual(attemptPage().clicks, keep.clicks, "the ticks the box takes, then one submit");
      assertSubmitted();
    });
  }

  test("a login form beside a terms-agreement box already ticked takes one submit and no tick", async () => {

    current = LOGIN_TERMS_TICKED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click, the ticked box left as it was");
    assertSubmitted();
  });
});

/**
 * A stop the walk can meet: how the row sets the page up, the end it writes, what its evidence names and the clicks it took.
 */
interface StopCase {

  readonly clicks: readonly string[];
  readonly end: "needsPerson" | "unrecognized";
  readonly evidence: string;
  readonly name: string;
  readonly runMs: number;
  readonly setup: () => void;
}

describe("automatic login - the stops", () => {

  // The stand-in provider declaring its emailed-code page as a page that needs a person, as Hulu declares its own.
  const declaringCodePage = (): ProviderModule => makeProvider("askChrome",
    { wall: { askPages: [{ ask: "oneTimeCode", page: "auth." + DOMAIN + "/passcode" }], selectors: ["a.sign-in"] } });

  const stopCases: readonly StopCase[] = [

    { clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page showing nothing yet after the password submit", runMs: 2000, setup: (): void => {

        provider = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSCODE_URL); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page whose box reads as a username field after the password submit", runMs: 2000, setup: (): void => {

        provider = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSCODE_URL, { submit: { enabled: true }, username: { filled: false } }); };
      } },
    { clicks: ["entry"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page reached while the walk waits for a page to show something", runMs: 3000, setup: (): void => {

        provider = declaringCodePage();
        afterClick = (): void => {

          current = view(LOGIN_URL);
          clock.schedule(() => { current = view(PASSCODE_URL); }, 1000);
        };
      } },

    { clicks: ["entry"], end: "needsPerson", evidence: "an input that is no login field on auth.stub-login.test/login", name: "a code page after the entry click",
      runMs: 2000, setup: (): void => { afterClick = (): void => { current = view(LOGIN_URL, { other: true, submit: { enabled: true } }); }; } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/password",
      name: "a password field after the password submit", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSWORD_URL, { password: { filled: false }, submit: { enabled: true } }); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "a rejected password, its form cleared at the same address", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = LOGIN_EMPTY; };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "a rejected password, its password field alone cleared", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, password: { filled: false } }); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "a sign-in marker beside the filled form after the password submit", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, entry: true }); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "another input beside the filled form after the password submit", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, other: true }); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "the filled form's submit control gone after the password submit", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, submit: null }); };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "the filled form's username field gone after the password submit", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, username: null }); };
      } },
    { clicks: ["submit"], end: "unrecognized", evidence: "no change within 20s of the click on its submit control on auth.stub-login.test/login",
      name: "a submit greyed out with its fields still filled", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = LOGIN_GREYED; };
      } },
    { clicks: ["submit"], end: "needsPerson", evidence: "an input that is no login field on auth.stub-login.test/login", name: "a code page after the password submit",
      runMs: 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { other: true }); };
      } },
    { clicks: ["terms"], end: "unrecognized", evidence: "its terms-agreement box did not take a tick on auth.stub-login.test/login",
      name: "a terms-agreement box still unticked after its tick", runMs: 2000, setup: (): void => { current = LOGIN_TERMS; } },
    { clicks: [], end: "unrecognized", evidence: "its terms-agreement box did not take a tick on auth.stub-login.test/login",
      name: "a terms-agreement box the tick cannot reach", runMs: 2000, setup: (): void => { current = view(LOGIN_URL, LOGIN_TERMS.reading, true); } },
    { clicks: [ "terms", "submit" ], end: "unrecognized", evidence: "no change within 20s of the click on its submit control on auth.stub-login.test/login",
      name: "a submit that leaves the filled form as it was and its terms-agreement box unticked", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_TERMS;
        afterClick = (target): void => { current = (target === "terms") ? LOGIN_TERMS_TICKED : LOGIN_TERMS; };
      } },
    { clicks: [], end: "unrecognized", evidence: "its submit control was never enabled", name: "a submit control never enabled", runMs: PAGE_WAIT_MS + 2000,
      setup: (): void => { current = LOGIN_GREYED; } },
    { clicks: [], end: "unrecognized", evidence: "its submit control was never found", name: "a login form with no submit control", runMs: PAGE_WAIT_MS + 2000,
      setup: (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, submit: null }); } },
    { clicks: [], end: "unrecognized", evidence: "its submit control never took a click", name: "a submit control always covered", runMs: PAGE_WAIT_MS + 2000,
      setup: (): void => { current = view(LOGIN_URL, LOGIN_FILLED.reading, true); } },
    { clicks: ["entry"], end: "unrecognized", evidence: "no change within 20s of the click on its sign-in marker", name: "no change after the entry click",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => { /* The guide stays as it is. */ } },
    { clicks: [], end: "unrecognized", evidence: "nothing it recognizes for 20s on www.stub-login.test/guide", name: "a page showing nothing it recognizes",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => { current = view(GUIDE_URL); } },
    { clicks: ["submit"], end: "unrecognized", evidence: "a second email-only form at the same address", name: "a second email-only form at the same address",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = EMAIL_FILLED;
        afterClick = (): void => { current = EMAIL_EMPTY; };
      } },
    { clicks: ["agree"], end: "unrecognized", evidence: "no change within 20s of the click on its terms prompt on www.stub-login.test/guide",
      name: "a terms prompt that stays after its agreement", runMs: PAGE_WAIT_MS + 2000, setup: (): void => { current = GUIDE_PROMPT; } },
    { clicks: [], end: "unrecognized", evidence: "its terms prompt never took a click", name: "a terms prompt always covered", runMs: PAGE_WAIT_MS + 2000,
      setup: (): void => { current = view(GUIDE_URL, GUIDE_PROMPT.reading, true); } },
    { clicks: [ "agree", "entry" ], end: "unrecognized", evidence: "a second terms prompt", name: "a second terms prompt", runMs: 2000,
      setup: (): void => {

        current = GUIDE_PROMPT;
        afterClick = (target): void => { current = (target === "agree") ? GUIDE_SIGNED_OUT : view(LOGIN_URL, { ...LOGIN_FILLED.reading, agree: true }); };
      } },
    { clicks: ["entry"], end: "unrecognized", evidence: "a second sign-in marker", name: "a second sign-in marker", runMs: 2000,
      setup: (): void => { afterClick = (): void => { current = view(GUIDE_URL + "/signin", { entry: true }); }; } }
  ];

  for(const stop of stopCases) {

    test("an attempt meeting " + stop.name + " ends " + stop.end + " with one warning and one stop observer call, and asks for no check", async (t) => {

      const { warn } = mockLog(t);

      stop.setup();

      await markAndLoad();
      await runFor(stop.runMs);

      assert.equal(getLoginAttemptEnd(DOMAIN), stop.end, "the record took the stop");
      assert.ok(stopEvidence(warn).includes(stop.evidence), "the warning's evidence names what the attempt saw: " + stopEvidence(warn));
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(attemptPage().clicks, stop.clicks, "the attempt took only the clicks the stop allows");
      assert.equal(attemptPage().inPageClicks, 0, "no click ever went in through the page");
      assert.notEqual(attemptPage().closedAt, null, "the page closed");
    });
  }

  for(const event of [ "dialog", "popup" ] as const) {

    test("a " + event + " on the attempt's page is answered and stops the attempt as unrecognized", async (t) => {

      const { warn } = mockLog(t);
      let answered = 0;
      const answer = async (): Promise<void> => { answered++; };

      current = view(GUIDE_URL);

      const firedAt = await markAndLoad();

      await runFor(1000);

      emitOnPage(event, (event === "dialog") ? { dismiss: answer } : { close: answer });

      await runFor(1000);

      assert.equal(answered, 1, "the " + event + " was " + ((event === "dialog") ? "dismissed" : "closed"));
      assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "the record took the stop");
      assert.ok(stopEvidence(warn).startsWith("a " + event + " on www.stub-login.test/guide"), "the evidence names the " + event);
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.equal(attemptPage().closedAt, firedAt + 1000, "the page closed as the " + event + " came");
    });
  }
});

describe("automatic login - progress after a click", () => {

  test("reads unchanged from the entry click's are not judged, and the next page is judged once it shows", async () => {

    afterClick = (target): void => {

      if(target === "submit") {

        current = SIGNED_IN;

        return;
      }

      clock.schedule(() => { current = LOGIN_FILLED; }, 2000);
    };

    await markAndLoad();
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "one entry click while the guide stayed, then the login form's submit");
    assertSubmitted();
  });

  test("reads unchanged from the submit's are not judged, and the first changed read with no form ends the attempt submitted", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => { clock.schedule(() => { current = SIGNED_IN; }, 2000); };

    await markAndLoad();
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click while the form stayed");
    assertSubmitted();
  });

  test("a submit greying out after the password submit is no change, and the page it leads to ends the attempt submitted", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = LOGIN_GREYED;
      clock.schedule(() => { current = SIGNED_IN; }, 3000);
    };

    await markAndLoad();
    await runFor(5000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click while the submit stayed greyed out");
    assertSubmitted();
  });

  test("a submit greying out on an email-only page is no change, and the password step at the same address takes the second submit", async () => {

    current = EMAIL_FILLED;
    afterClick = (): void => {

      if(attemptPage().clicks.length > 1) {

        current = SIGNED_IN;

        return;
      }

      current = EMAIL_GREYED;
      clock.schedule(() => { current = LOGIN_FILLED; }, 3000);
    };

    await markAndLoad();
    await runFor(6000);

    assert.deepEqual(attemptPage().clicks, [ "submit", "submit" ], "the email submit, and the password submit once the password step showed");
    assertSubmitted();
  });

  // A read after Continue on Hulu's email page came before its password step at an address of its own, each way the email-only form can still read changed.
  const swaps: readonly { readonly name: string; readonly swap: View }[] = [

    { name: "its submit control gone", swap: view(LOGIN_URL, { username: { filled: true } }) },
    { name: "its email cleared", swap: EMAIL_EMPTY },
    { name: "a query added to its address", swap: view(LOGIN_URL + "?step=password", EMAIL_FILLED.reading) }
  ];

  for(const { name, swap } of swaps) {

    test("an email-only form still at its address after its submit, " + name + ", is read again, and the password step after it takes the second submit", async () => {

      current = EMAIL_FILLED;
      afterClick = (): void => {

        if(attemptPage().clicks.length > 1) {

          current = SIGNED_IN;

          return;
        }

        current = swap;
        clock.schedule(() => { current = view(PASSWORD_URL, { password: { filled: true }, submit: { enabled: true } }); }, 3000);
      };

      await markAndLoad();
      await runFor(6000);

      assert.deepEqual(attemptPage().clicks, [ "submit", "submit" ], "the email submit, and the password submit once the password step showed");
      assertSubmitted();
    });
  }

  test("a password form still showing after the password submit is read again, and the page it leads to ends the attempt submitted", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, submit: null });
      clock.schedule(() => { current = SIGNED_IN; }, 3000);
    };

    await markAndLoad();
    await runFor(5000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click while the password form stayed");
    assertSubmitted();
  });

  test("an email-only form that stays at its address after its submit stops once it has shown for the page wait", async (t) => {

    const { warn } = mockLog(t);

    current = EMAIL_FILLED;
    afterClick = (): void => { current = EMAIL_EMPTY; };

    await markAndLoad();
    await runFor(PAGE_WAIT_MS - 1000);

    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "no stop while the page wait runs");

    await runFor(2000);

    assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "the stop once the form had shown for the page wait");
    assert.ok(stopEvidence(warn).startsWith("a second email-only form at the same address"), "the evidence names the form");
    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click");
  });

  test("a read a navigation interrupts while the page stays open is taken again", async (t) => {

    const { warn } = mockLog(t);

    afterClick = (target): void => {

      if(target === "submit") {

        current = SIGNED_IN;

        return;
      }

      readInterruptions = [new Error("Execution context was destroyed, most likely because of a navigation.")];
      current = LOGIN_FILLED;
    };

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the walk went on past the interrupted read");
    assert.deepEqual(linesOf(warn), [], "nothing was logged as a failure");
    assertSubmitted();
  });
});

describe("automatic login - entry pages", () => {

  const besides: readonly (readonly [ string, Partial<LoginPageReading> ])[] = [

    [ "a visible text input, a search box", { other: true } ],
    [ "a visible email input outside any form", { username: { filled: false } } ]
  ];

  for(const [ beside, reading ] of besides) {

    test("a marker beside " + beside + " takes the entry click and nothing else on that page", async () => {

      current = view(GUIDE_URL, { entry: true, ...reading });
      afterClick = (target): void => { current = (target === "entry") ? LOGIN_FILLED : SIGNED_IN; };

      await markAndLoad();
      await runFor(2000);

      assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the entry click, and the submit on the login page it led to");
      assert.equal(askCalls.length, 0, "nothing on the guide was asked for");
      assertSubmitted();
    });
  }
});

describe("automatic login - Chrome's fill and the ask", () => {

  // The debug line a filled answer logs, only once the re-read after the fill shows every field filled.
  const FILL_LINE = "PrismCast asked Chrome for the %s login it saved for %s, and Chrome filled it in.";

  test("Chrome's fill landing inside the fill wait asks nothing", async () => {

    current = LOGIN_EMPTY;
    afterClick = (): void => { current = SIGNED_IN; };
    clock.schedule(() => { current = LOGIN_FILLED; }, ARM_DELAY_MS + 3000);

    await markAndLoad();
    await runFor(5000);

    assert.equal(askCalls.length, 0, "the ask never ran");
    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit once Chrome filled the form");
    assertSubmitted();
  });

  test("a field still empty when the fill wait ends asks once, the wait counted from the read that found the fields and not from the load", async (t) => {

    const { debug } = mockLog(t);

    current = view(GUIDE_URL);
    afterClick = (): void => { current = SIGNED_IN; };

    // The form shows between reads, so the read that first finds it is the next one, 3000 ms after the load.
    clock.schedule(() => { current = LOGIN_EMPTY; }, ARM_DELAY_MS + 2750);

    const firedAt = await markAndLoad();

    await runFor(FILL_WAIT_MS + 5000);

    assert.equal(askCalls.length, 1, "the ask ran once");
    assert.equal(firstOf(askCalls, "the ask's call").at, firedAt + 3000 + FILL_WAIT_MS,
      "the fill wait after the read that found the fields, past the fill wait after the load");
    assert.equal(linesOf(debug).filter((line) => line[1] === FILL_LINE).length, 1, "the fill line logged once the re-read showed the fill");
    assertSubmitted();
  });

  for(const answer of [ "noSavedLogin", "unavailable" ] as const) {

    test("an ask answered \"" + answer + "\" stops the attempt as needing a person with no submit click", async (t) => {

      const { warn } = mockLog(t);

      provider = makeProvider("askChrome");
      current = LOGIN_EMPTY;
      askAnswer = async (): Promise<SavedLoginAnswer> => answer;

      await markAndLoad();
      await runFor(FILL_WAIT_MS + 2000);

      assert.equal(askCalls.length, 1, "the ask ran once");
      assert.deepEqual(attemptPage().clicks, [], "no submit click");
      assert.equal(getLoginAttemptEnd(DOMAIN), "needsPerson", "the record took the stop");
      assert.ok(stopEvidence(warn).includes("answered \"" + answer + "\""), "the evidence names the ask's answer");
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.deepEqual(checkRequests, [], "no check was requested");
    });
  }

  // A filled answer whose re-read still shows the password or the username empty, as a form re-rendered while Chrome answers the ask leaves it.
  const leftEmpty: readonly { readonly field: string; readonly start: View }[] = [

    { field: "password", start: view(LOGIN_URL, { password: { filled: false }, submit: { enabled: true }, username: { filled: true } }) },
    { field: "username", start: EMAIL_EMPTY }
  ];

  for(const { field, start } of leftEmpty) {

    test("an ask answered \"filled\" that left the " + field + " empty stops the attempt as needing a person, with no submit click", async (t) => {

      const { debug, warn } = mockLog(t);

      provider = makeProvider("askChrome");
      current = start;
      askAnswer = async (): Promise<SavedLoginAnswer> => "filled";

      await markAndLoad();
      await runFor(FILL_WAIT_MS + 2000);

      assert.equal(askCalls.length, 1, "the ask ran once");
      assert.deepEqual(attemptPage().clicks, [], "no submit click");
      assert.equal(getLoginAttemptEnd(DOMAIN), "needsPerson", "the record took the stop");
      assert.equal(stopEvidence(warn), "a login field stayed empty after Chrome filled its saved login on auth.stub-login.test/login",
        "the evidence states what the re-read saw");
      assert.equal(linesOf(debug).filter((line) => line[1] === FILL_LINE).length, 0, "the fill line never logged");
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.deepEqual(checkRequests, [], "no check was requested");
    });
  }

  test("the ask on an email-only page is handed the username field's tag selector and null for the password field", async () => {

    provider = makeProvider("askChrome");
    current = EMAIL_EMPTY;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(FILL_WAIT_MS + 2000);

    assert.equal(askCalls.length, 1, "the ask ran once");
    assert.equal(firstOf(askCalls, "the ask's call").page, attemptPage().page, "on the attempt's page");
    assert.deepEqual(firstOf(askCalls, "the ask's call").fields, { password: null, username: LOGIN_TAG_SELECTORS.username }, "null for the field the read found none of");
  });

  test("an ask that never settles ends the attempt at the deadline as unrecognized, and the signal it was handed hears the deadline", async (t) => {

    const { warn } = mockLog(t);

    current = LOGIN_EMPTY;
    askAnswer = async (): Promise<SavedLoginAnswer> => Promise.withResolvers<SavedLoginAnswer>().promise;

    const firedAt = await markAndLoad();

    await runFor(FILL_WAIT_MS + 1000);

    assert.equal(firstOf(askCalls, "the ask's call").signal.aborted, false, "the signal the ask was handed stands just after the call");

    await runFor(ATTEMPT_DEADLINE_MS - FILL_WAIT_MS);

    assert.equal(askCalls.length, 1, "the ask ran once and never answered");
    assert.equal(firstOf(askCalls, "the ask's call").signal.aborted, true, "and the deadline aborted it");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the deadline closed the page");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "the record took the stop");
    assert.equal(stopEvidence(warn), "no password submit within 60s, on auth.stub-login.test/login", "the evidence names the deadline and the page it ran out on");
  });

  test("an ask that never settles ends the attempt at the stop with no end written, and the signal it was handed hears the stop", async (t) => {

    const { warn } = mockLog(t);

    current = LOGIN_EMPTY;
    askAnswer = async (): Promise<SavedLoginAnswer> => Promise.withResolvers<SavedLoginAnswer>().promise;

    await markAndLoad();
    await runFor(FILL_WAIT_MS + 1000);

    assert.equal(askCalls.length, 1, "the ask is pending");
    assert.equal(firstOf(askCalls, "the ask's call").signal.aborted, false, "the signal the ask was handed stands just after the call");

    stopAutomaticLogin();

    await runFor(1000);

    assert.equal(firstOf(askCalls, "the ask's call").signal.aborted, true, "the stop aborted the signal the ask was handed");
    assert.notEqual(attemptPage().closedAt, null, "the stop closed the page");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "no end was written");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.equal(clock.pending, 0, "no timer outlived the attempt");
  });
});

describe("automatic login - the deadline", () => {

  test("a load just under its ceiling and pages that keep changing close the page sixty seconds after the fire, inside the held-page wait", async (t) => {

    const { warn } = mockLog(t);

    loadHold = async (): Promise<void> => clock.delay(29900);
    afterClick = (target): void => {

      // Each click's page changes inside the change wait, so no page wait ever lapses before the deadline does.
      clock.schedule(() => { current = (target === "entry") ? EMAIL_FILLED : view(PASSWORD_URL, EMAIL_FILLED.reading); }, 18000);
    };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_DEADLINE_MS + 2000);

    assert.ok(ATTEMPT_DEADLINE_MS < heldPageWaitMs(), "the deadline sits inside the held-page wait");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the page closed sixty seconds after the fire, whatever the load took");
    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the attempt clicked through its pages until the deadline");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "the record took the stop");
    assert.ok(stopEvidence(warn).startsWith("no password submit within 60s"), "the evidence names the deadline");
  });

  test("the deadline after a password submit ends the attempt submitted", async () => {

    loadHold = async (): Promise<void> => clock.delay(45000);
    current = LOGIN_FILLED;

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the password was submitted");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the deadline closed the page during the change wait");
    assertSubmitted();
  });

  // A page still showing a step the attempt submitted, first read so inside the deadline's last page wait, so the deadline overtakes that wait: after the
  // password submit the step's own stop ends the attempt, and before it the deadline's.
  const overtaken: readonly { readonly end: string; readonly evidence: string; readonly name: string; readonly start: View; readonly steps: readonly View[] }[] = [

    { end: "needsPerson", evidence: "a password field after its password submit on auth.stub-login.test/login",
      name: "a password field after the password submit stops the attempt on that field", start: LOGIN_FILLED, steps: [LOGIN_EMPTY] },
    { end: "unrecognized", evidence: "a second email-only form at the same address on auth.stub-login.test/login",
      name: "an email-only form back at its address after the password submit stops the attempt on that form", start: EMAIL_FILLED,
      steps: [ view(PASSWORD_URL, { password: { filled: true }, submit: { enabled: true } }), EMAIL_EMPTY ] },
    { end: "unrecognized", evidence: "no password submit within 60s, on auth.stub-login.test/login",
      name: "an email-only form at the address it submitted stops the attempt on the deadline", start: EMAIL_FILLED, steps: [EMAIL_EMPTY] }
  ];

  for(const { end, evidence, name, start, steps } of overtaken) {

    test("the deadline overtaking the page wait of " + name, async (t) => {

      const { warn } = mockLog(t);

      loadHold = async (): Promise<void> => clock.delay(45000);
      current = start;
      afterClick = (): void => { current = steps[attemptPage().clicks.length - 1] ?? current; };

      const firedAt = await markAndLoad();

      await runFor(ATTEMPT_DEADLINE_MS + 1000);

      assert.deepEqual(attemptPage().clicks, steps.map(() => "submit"), "a submit click on each step");
      assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the deadline closed the page during the page wait");
      assert.equal(getLoginAttemptEnd(DOMAIN), end, "the record took the stop");
      assert.equal(stopEvidence(warn), evidence, "the evidence names the step or the deadline");
      assert.deepEqual(checkRequests, [], "no check was requested");
    });
  }
});

describe("automatic login - giving way and the stop", () => {

  const giveWays: readonly (readonly [ string, () => void ])[] = [

    [ "a login comes on screen", (): void => { loginOnScreen = true; } ],
    [ "the setting is turned off", (): void => { enabled = new Set<string>(); } ]
  ];

  for(const [ name, giveWay ] of giveWays) {

    test("an attempt gives way before its click when " + name + ", writing no end and asking for no check", async (t) => {

      const { warn } = mockLog(t);

      loadHold = async (): Promise<void> => { giveWay(); };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the record stands with no end");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
      assert.notEqual(attemptPage().closedAt, null, "the page closed");
    });

    test("an attempt gives way before agreeing to a terms prompt when " + name + ", so no click goes out", async (t) => {

      const { warn } = mockLog(t);

      current = GUIDE_PROMPT;
      loadHold = async (): Promise<void> => { giveWay(); };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the record stands with no end");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

    test("an attempt gives way before its terms tick when " + name + ", so no click goes out", async (t) => {

      const { warn } = mockLog(t);

      current = LOGIN_TERMS;
      loadHold = async (): Promise<void> => { giveWay(); };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the record stands with no end");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

    test("an attempt gives way before its submit click when " + name + " after its entry click, so the entry click alone goes out", async (t) => {

      const { warn } = mockLog(t);

      afterClick = (): void => {

        current = LOGIN_FILLED;
        giveWay();
      };

      await markAndLoad();
      await runFor(2000);

      assert.deepEqual(attemptPage().clicks, ["entry"], "the entry click alone went out");
      assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "the record stands with no end");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
      assert.notEqual(attemptPage().closedAt, null, "the page closed");
    });
  }

  test("a stream registered on the provider during an attempt leaves the attempt running", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };
    loadHold = async (): Promise<void> => { streams = [makeRegistryEntry({ url: GUIDE_URL })]; };

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the attempt submitted beside the stream");
    assertSubmitted();
  });

  test("the stop during an attempt closes its page and disposes its timers, writing no end", async (t) => {

    const { warn } = mockLog(t);

    current = view(GUIDE_URL);

    await markAndLoad();
    await runFor(1000);

    stopAutomaticLogin();

    await runFor(1000);

    assert.notEqual(attemptPage().closedAt, null, "the page closed");
    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "no end was written");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.equal(clock.pending, 0, "no timer outlived the stop");
  });

  test("a rejection from the attempt's page ends it with no end written and one warning naming the error", async (t) => {

    const { warn } = mockLog(t);

    current = view(GUIDE_URL);
    readInterruptions = [new Error("The page double failed its read.")];

    await markAndLoad();
    await runFor(1000);

    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "no end was written");
    assert.deepEqual(linesOf(warn), [[ "The automatic login of %s failed: %s. Its record stands until a login check confirms a login.", "Stub Login",
      formatError(new Error("The page double failed its read.")) ]], "one warning names the error");
    assert.equal(stopCalls, 0, "no stop was told");
  });
});

describe("noteAutomaticLoginCheck", () => {

  test("a logged-out answer ends the record as unrecognized, warns and tells the stop observer once, and every other state writes nothing", async (t) => {

    const { warn } = mockLog(t);

    assert.equal(await recordLoginAttempt(DOMAIN), true, "the record landed");

    for(const state of [ "checking", "confirmed", "unconfirmed" ] as const) {

      noteAutomaticLoginCheck({ service: SLUG, state }, deps);
    }

    assert.equal(getLoginAttemptEnd(DOMAIN), "unfinished", "no other state wrote an end");
    assert.equal(stopCalls, 0, "and none told the stop observer");

    noteAutomaticLoginCheck({ service: SLUG, state: "loggedOut" }, deps);
    noteAutomaticLoginCheck({ service: SLUG, state: "loggedOut" }, deps);

    assert.equal(getLoginAttemptEnd(DOMAIN), "unrecognized", "the logged-out answer ended the record");
    assert.equal(stopEvidence(warn), "its login check after the submit found it still logged out", "one warning, for the end that changed");
    assert.equal(stopCalls, 1, "the stop observer was told once");
  });

  test("a logged-out answer with no record standing writes nothing", (t) => {

    const { warn } = mockLog(t);

    noteAutomaticLoginCheck({ service: SLUG, state: "loggedOut" }, deps);

    assert.equal(getLoginAttemptEnd(DOMAIN), null, "no record was made");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.equal(stopCalls, 0, "no stop was told");
  });
});

describe("defaultAutomaticLoginDeps", () => {

  test("every default port is the function its own module exports, the ask is the saved-login module's, and the clock is the system clock", () => {

    assert.deepEqual(defaultAutomaticLoginDeps, {

      askChromeForSavedLogin,
      clickSelectorByCoordinate,
      clock: systemClock,
      createDiscoveryPage,
      emulateLayoutSurface,
      endLoginAttempt,
      getAllStreams,
      getCaptureImpairment,
      getCurrentBrowser,
      getDomainAuthState,
      getLoginAttemptEnd,
      getProvidersForDomain,
      getSignIn,
      isAutomaticLoginEnabled,
      isBrowserConnected,
      isGracefulShutdown,
      isHealthStateLoaded,
      isLoginOnScreen,
      isProviderInUse,
      isProviderPageHeld,
      isSavedLoginApprovalOn,
      loadDocument,
      recordLoginAttempt,
      registerManagedPage,
      requestAutomaticLoginCheck,
      requestCookieCarry,
      startOverlayHandling,
      syncWindowVisibility,
      unregisterManagedPage
    }, "each port is its module's own function, so the driver reads the real gates and asks Chrome through the saved-login module alone");
  });
});

// The rectangle every shown element of a page-read fixture takes; an element given none keeps happy-dom's empty one, as an element with no layout does.
const SHOWN = { height: 20, width: 100, x: 0, y: 0 };

/**
 * Shows each element named, by giving it the shown rectangle.
 * @param root - The document or shadow root holding the elements.
 * @param ids - The elements' ids.
 */
function show(root: Document | ShadowRoot, ...ids: string[]): void {

  for(const id of ids) {

    const element = root.querySelector("#" + id);

    assert.ok(element, "the fixture holds #" + id);
    stubRect(element, SHOWN);
  }
}

/**
 * Marks each field named as Chrome fills it before any real input: it matches :autofill while its value still reads empty.
 * @param ids - The fields' ids.
 */
function autofill(...ids: string[]): void {

  for(const id of ids) {

    Object.defineProperty(requireElement("#" + id), "matches", { configurable: true, value: (selector: string): boolean => selector === ":autofill" });
  }
}

/**
 * Answers the id of the element a tag selector matches in the document or any open shadow root, and whether it sits in a shadow root, or null when none does.
 * @param selector - The tag selector.
 * @returns The tagged element's id and where it sits, or null.
 */
function tagged(selector: string): Nullable<{ id: string; inShadow: boolean }> {

  const roots: (Document | ShadowRoot)[] = [document];

  for(const root of roots) {

    for(const element of Array.from(root.querySelectorAll("*"))) {

      if(element.shadowRoot) {

        roots.push(element.shadowRoot);
      }
    }
  }

  const element = roots.map((root) => root.querySelector(selector)).find((match) => match !== null);

  return element ? { id: element.id, inShadow: element.getRootNode() !== document } : null;
}

/**
 * Answers the ids every tag selector matches after a read, null for a tag no element carries.
 * @returns The tagged ids, by tag.
 */
function taggedIds(): Record<keyof typeof LOGIN_TAG_SELECTORS, Nullable<string>> {

  return { agree: tagged(LOGIN_TAG_SELECTORS.agree)?.id ?? null, entry: tagged(LOGIN_TAG_SELECTORS.entry)?.id ?? null,
    password: tagged(LOGIN_TAG_SELECTORS.password)?.id ?? null, remember: tagged(LOGIN_TAG_SELECTORS.remember)?.id ?? null,
    submit: tagged(LOGIN_TAG_SELECTORS.submit)?.id ?? null, terms: tagged(LOGIN_TAG_SELECTORS.terms)?.id ?? null,
    username: tagged(LOGIN_TAG_SELECTORS.username)?.id ?? null };
}

/**
 * One fixture of the page read: its markup, what it shows and fills, the markers and the agree and keep-signed-in selectors the read is handed, and the reading and
 * tags it should answer.
 */
interface ReadFixture {

  readonly agree?: string;
  readonly autofilled?: readonly string[];
  readonly html: string;
  readonly markers?: readonly string[];
  readonly name: string;
  readonly reading: Partial<LoginPageReading>;
  readonly remember?: string;
  readonly shown: readonly string[];
  readonly tags: Partial<Record<keyof typeof LOGIN_TAG_SELECTORS, string>>;
}

// Xfinity's password page with its Keep me signed in box, named rm, as an earlier run read it; the page gives the box a generated id, for which the fixed id rm
// stands in here because the tag helper reads ids.
const XFINITY_PASSWORD = "<form><input id=\"p\" name=\"passwd\" type=\"password\" autocomplete=\"current-password\"><input id=\"rm\" name=\"rm\" " +
  "type=\"checkbox\"><button id=\"s\" type=\"submit\">Sign in</button></form>";

// A terms prompt with its one Agree button over a sign-in marker, as HBO Max's logged-out page shows it.
const PROMPT = "<div id=\"prompt\"><button id=\"ok\">Agree</button></div><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>";

// Cox's terms-agreement box with its label, as the read finds it on Cox's login page.
const EULA_BOX = "<input id=\"eulaAccept\" name=\"eulaAccept\" type=\"checkbox\"><label for=\"eulaAccept\">By checking this box and clicking Sign In, you " +
  "agree to our End User License Agreement and acknowledge our Privacy Policy.</label>";

// Each checkbox the terms rule reads, with whether it reads as agreeing to terms, its label, aria-label, name or id each the source of one row.
const AGREEMENTS: readonly (readonly [ string, boolean ])[] = [

  [ EULA_BOX, true ],
  [ "<label><input id=\"box\" type=\"checkbox\"> I have read and agree to the Terms of Service</label>", true ],
  [ "<input id=\"box\" type=\"checkbox\" aria-label=\"I accept the Terms of Use\">", true ],
  [ "<input id=\"box\" name=\"consent\" type=\"checkbox\">", true ],
  [ "<input id=\"acceptLicense\" type=\"checkbox\">", true ],
  [ "<input id=\"box\" name=\"remember\" type=\"checkbox\"><label for=\"box\">Remember me</label>", false ],
  [ "<input id=\"box\" name=\"acceptTerms\" type=\"checkbox\"><label for=\"box\">I agree to receive emails with special offers</label>", false ],
  [ "<label><input id=\"box\" type=\"checkbox\"> I consent to the newsletter</label>", false ],
  [ "<label><input id=\"box\" type=\"checkbox\"> Yes, I agree to marketing from partners</label>", false ],
  [ "<input id=\"box\" type=\"checkbox\">", false ]
];

// DirecTV's login steps, which hold no form and send each step from a plain button disabled until its field holds a value, with a Back beside Sign In.
const DIRECTV_EMAIL = "<div><input id=\"e\" type=\"email\" autocomplete=\"username\"><button id=\"next\" type=\"button\" role=\"button\" " +
  "disabled aria-disabled=\"true\"> <div><div>Next</div></div> </button></div>";
const DIRECTV_PASSWORD = "<div><input id=\"p\" type=\"password\" autocomplete=\"password\"><button id=\"back\" type=\"button\">Back</button>" +
  "<button id=\"signin\" type=\"button\" role=\"button\" disabled aria-disabled=\"true\"><div>Sign In</div></button></div>";

// The text of each plain button the submit rule reads on a page with no submit control, with whether it reads as the page's submit.
const SUBMIT_WORDS: readonly (readonly [ string, boolean ])[] = [

  [ "Next", true ],
  [ "Sign In", true ],
  [ "Log in", true ],
  [ "Back", false ],
  [ "Continue", false ],
  [ "Show password", false ],
  [ "Sign in with Apple", false ]
];

describe("readLoginPage - the page read", () => {

  for(const [ words, submits ] of SUBMIT_WORDS) {

    test("reads a plain button whose text is " + words + (submits ? " as the" : " as no") + " submit of a page with no form", () => {

      withDocument("<input id=\"e\" type=\"email\"><button id=\"b\" type=\"button\">" + words + "</button>", () => {

        show(document, "e", "b");

        assert.deepEqual(readLoginPage(["a.sign-in"]).submit, submits ? { enabled: true } : null, "the submit member");
        assert.equal(tagged(LOGIN_TAG_SELECTORS.submit)?.id ?? null, submits ? "b" : null, "the control the read tagged");
      });
    });
  }

  for(const [ box, agrees ] of AGREEMENTS) {

    test("reads " + box + (agrees ? " as" : " as no") + " terms-agreement box", () => {

      withDocument("<form><input id=\"p\" type=\"password\">" + box + "</form>", () => {

        const checkbox = requireElement("input[type=\"checkbox\"]");

        show(document, "p");
        stubRect(checkbox, SHOWN);

        assert.deepEqual(readLoginPage(["a.sign-in"]).terms, agrees ? { checked: false } : null, "the terms member");
        assert.equal(tagged(LOGIN_TAG_SELECTORS.terms)?.id ?? null, agrees ? checkbox.id : null, "the box the read tagged");
      });
    });
  }

  const fixtures: readonly ReadFixture[] = [

    { html: XFINITY_PASSWORD, name: "Xfinity's password page with its keep-signed-in box declared and unticked",
      reading: { password: { filled: false }, remember: { checked: false }, submit: { enabled: true } }, remember: "input[name=\"rm\"]", shown: [ "p", "rm", "s" ],
      tags: { password: "p", remember: "rm", submit: "s" } },
    { html: XFINITY_PASSWORD.replace("type=\"checkbox\"", "type=\"checkbox\" checked"), name: "Xfinity's password page with its keep-signed-in box declared and ticked",
      reading: { password: { filled: false }, remember: { checked: true }, submit: { enabled: true } }, remember: "input[name=\"rm\"]", shown: [ "p", "rm", "s" ],
      tags: { password: "p", remember: "rm", submit: "s" } },
    { html: XFINITY_PASSWORD, name: "Xfinity's password page with its keep-signed-in box declared and hidden",
      reading: { password: { filled: false }, submit: { enabled: true } }, remember: "input[name=\"rm\"]", shown: [ "p", "s" ], tags: { password: "p", submit: "s" } },
    { html: XFINITY_PASSWORD, name: "a password page whose keep-signed-in box its provider does not declare",
      reading: { password: { filled: false }, submit: { enabled: true } },
      shown: [ "p", "rm", "s" ], tags: { password: "p", submit: "s" } },
    { autofilled: [ "u", "p" ], html: "<form><input id=\"u\" type=\"text\" autocomplete=\"username\"><input id=\"p\" type=\"password\"><input id=\"c\" " +
      "type=\"checkbox\"><input id=\"s\" type=\"submit\" value=\"Sign in\"></form>", name: "a light form Chrome filled, beside an unticked checkbox",
    reading: { password: { filled: true }, submit: { enabled: true }, username: { filled: true } }, shown: [ "u", "p", "c", "s" ],
    tags: { password: "p", submit: "s", username: "u" } },
    { html: "<form><input id=\"user\" type=\"text\"><button id=\"next\">Next</button></form>", name: "an email page whose text field's id names the user",
      reading: { submit: { enabled: true }, username: { filled: false } }, shown: [ "user", "next" ], tags: { submit: "next", username: "user" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"next\" disabled>Next</button></form>", name: "an email-first page with its button disabled",
      reading: { submit: { enabled: false }, username: { filled: false } }, shown: [ "e", "next" ], tags: { submit: "next", username: "e" } },
    { html: "<form><input id=\"p\" type=\"password\"><button id=\"go\" type=\"submit\">Go</button></form>", name: "a password-only page",
      reading: { password: { filled: false }, submit: { enabled: true } }, shown: [ "p", "go" ], tags: { password: "p", submit: "go" } },
    { html: "<form><input id=\"code\" type=\"text\" autocomplete=\"one-time-code\"><button id=\"verify\">Verify</button></form>",
      name: "a code page with one text input", reading: { other: true }, shown: [ "code", "verify" ], tags: {} },
    { html: "<form><input id=\"p1\" type=\"password\"><input id=\"p2\" type=\"password\"><button id=\"go\">Go</button></form>",
      name: "two visible password inputs", reading: { other: true, password: { filled: false }, submit: { enabled: true } }, shown: [ "p1", "p2", "go" ],
      tags: { password: "p1", submit: "go" } },
    { html: "<form><input id=\"e\" type=\"email\"><input id=\"p\" type=\"password\"><button id=\"go\">Go</button></form>",
      name: "a hidden password input with no rectangle beside a visible email", reading: { submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "go" ], tags: { submit: "go", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><input id=\"p\" type=\"password\" style=\"visibility: hidden\"><button id=\"go\">Go</button></form>",
      name: "a password input hidden by its visibility beside a visible email", reading: { submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "p", "go" ], tags: { submit: "go", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><input id=\"p\" type=\"password\"></form>", name: "a form with no submit control",
      reading: { password: { filled: false }, username: { filled: false } }, shown: [ "e", "p" ], tags: { password: "p", username: "e" } },
    { html: "<a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>", name: "a marker rendered as a link with no inputs", reading: { entry: true },
      shown: ["in"], tags: { entry: "in" } },
    { html: "<input id=\"q\" type=\"text\" name=\"query\"><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>",
      name: "a marker rendered as a link beside a visible search box", reading: { entry: true, other: true }, shown: [ "q", "in" ], tags: { entry: "in" } },
    { html: "<input id=\"e\" type=\"email\"><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>",
      name: "a marker rendered as a link beside a visible email input outside any form", reading: { entry: true, username: { filled: false } },
      shown: [ "e", "in" ], tags: { entry: "in", username: "e" } },
    { html: "<form><input id=\"name\" type=\"text\" autocomplete=\"username\"><input id=\"secret\" type=\"password\"><input id=\"go\" type=\"submit\" " +
      "value=\"Sign In\"></form>", markers: ["#secret"], name: "a marker that is itself a password input",
    reading: { password: { filled: false }, submit: { enabled: true }, username: { filled: false } }, shown: [ "name", "secret", "go" ],
    tags: { password: "secret", submit: "go", username: "name" } },
    { autofilled: [ "u", "p" ], html: "<form><input id=\"u\" type=\"text\" autocomplete=\"username\"><input id=\"p\" type=\"password\"><input id=\"remember\" " +
      "name=\"remember\" type=\"checkbox\"><label for=\"remember\">Remember me</label>" + EULA_BOX + "<input id=\"s\" type=\"submit\"></form>",
    name: "a filled form beside a remember-me box and an unticked terms-agreement box, as Cox's is",
    reading: { password: { filled: true }, submit: { enabled: true }, terms: { checked: false }, username: { filled: true } },
    shown: [ "u", "p", "remember", "eulaAccept", "s" ], tags: { password: "p", submit: "s", terms: "eulaAccept", username: "u" } },
    { html: "<form><input id=\"p\" type=\"password\"><input id=\"t\" type=\"checkbox\" aria-label=\"I accept the Terms of Use\" checked><button id=\"go\">Go</button>" +
      "</form>", name: "a terms-agreement box already ticked", reading: { password: { filled: false }, submit: { enabled: true }, terms: { checked: true } },
    shown: [ "p", "t", "go" ], tags: { password: "p", submit: "go", terms: "t" } },
    { html: "<form><input id=\"p\" type=\"password\"><button id=\"go\">Go</button></form><input id=\"t\" type=\"checkbox\" name=\"acceptTerms\">",
      name: "a terms-agreement box outside the login form", reading: { password: { filled: false }, submit: { enabled: true } }, shown: [ "p", "go", "t" ],
      tags: { password: "p", submit: "go" } },
    { agree: "#prompt button", html: PROMPT, name: "a terms prompt's agree control over a marker", reading: { agree: true, entry: true }, shown: [ "ok", "in" ],
      tags: { agree: "ok", entry: "in" } },
    { agree: "#prompt button", html: PROMPT, name: "an agree control the page does not show", reading: { entry: true }, shown: ["in"], tags: { entry: "in" } },
    { html: PROMPT, name: "an Agree button whose provider declares no agree selector", reading: { entry: true }, shown: [ "ok", "in" ], tags: { entry: "in" } },
    { html: DIRECTV_EMAIL, name: "an email step with no form and its Next a disabled plain button, as DirecTV's is",
      reading: { submit: { enabled: false }, username: { filled: false } }, shown: [ "e", "next" ], tags: { submit: "next", username: "e" } },
    { html: DIRECTV_PASSWORD, name: "a password step with no form, its plain Back before its Sign In, as DirecTV's is",
      reading: { password: { filled: false }, submit: { enabled: false } }, shown: [ "p", "back", "signin" ], tags: { password: "p", submit: "signin" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"next\" type=\"button\">Next</button><button id=\"go\">Go</button></form>",
      name: "a plain Next button before an untyped submit", reading: { submit: { enabled: true }, username: { filled: false } }, shown: [ "e", "next", "go" ],
      tags: { submit: "go", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"></form><button id=\"next\" type=\"button\">Next</button>",
      name: "a plain Next button outside the email field's form", reading: { username: { filled: false } }, shown: [ "e", "next" ], tags: { username: "e" } },
    { html: "<div><input id=\"p\" type=\"password\"><button id=\"next\" type=\"button\">Next</button><button id=\"login\" type=\"button\">Log in</button></div>",
      name: "a hidden plain Next button before a shown Log in", reading: { password: { filled: false }, submit: { enabled: true } }, shown: [ "p", "login" ],
      tags: { password: "p", submit: "login" } }
  ];

  for(const fixture of fixtures) {

    test("reads " + fixture.name, () => {

      withDocument(fixture.html, () => {

        show(document, ...fixture.shown);
        autofill(...(fixture.autofilled ?? []));

        assert.deepEqual(readLoginPage(fixture.markers ?? ["a.sign-in"], fixture.agree ?? null, fixture.remember ?? null), { ...NOTHING, ...fixture.reading },
          "the reading, booleans alone");
        assert.deepEqual(taggedIds(), { agree: null, entry: null, password: null, remember: null, submit: null, terms: null, username: null, ...fixture.tags },
          "the controls the read tagged");
      });
    });
  }

  test("reads a login form inside nested shadow roots, and tags its fields and its submit inside the shadow root", () => {

    withDocument("<div id=\"outer\"></div>", () => {

      const innerHost = document.createElement("div");
      const innerRoot = innerHost.attachShadow({ mode: "open" });

      innerRoot.innerHTML = "<form><input id=\"email\" type=\"email\"><input id=\"pw\" type=\"password\"><button id=\"go\" type=\"submit\">Sign in</button></form>";
      requireElement("#outer").attachShadow({ mode: "open" }).append(innerHost);
      show(innerRoot, "email", "pw", "go");

      assert.deepEqual(readLoginPage(["a.sign-in"]), { ...NOTHING, password: { filled: false }, submit: { enabled: true }, username: { filled: false } },
        "the username field, the password field and the submit were found");
      assert.deepEqual([ LOGIN_TAG_SELECTORS.username, LOGIN_TAG_SELECTORS.password, LOGIN_TAG_SELECTORS.submit ].map(tagged),
        [ { id: "email", inShadow: true }, { id: "pw", inShadow: true }, { id: "go", inShadow: true } ], "each tag sits on its control inside the shadow root");
    });
  });

  test("reads an agree control inside an open shadow root, and tags it there", () => {

    withDocument("<div id=\"host\"></div><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>", () => {

      const root = requireElement("#host").attachShadow({ mode: "open" });

      root.innerHTML = "<div id=\"prompt\"><button id=\"ok\">Agree</button></div>";
      show(root, "ok");
      show(document, "in");

      assert.deepEqual(readLoginPage(["a.sign-in"], "#prompt button"), { ...NOTHING, agree: true, entry: true }, "the prompt and the marker beneath it");
      assert.deepEqual(tagged(LOGIN_TAG_SELECTORS.agree), { id: "ok", inShadow: true }, "the agree tag sits on its control inside the shadow root");
    });
  });

  test("a submit hidden after an earlier read tagged it loses its tag, and the visible submit beside it takes the tag", () => {

    withDocument("<form><input id=\"e\" type=\"email\"><button id=\"first\">One</button><button id=\"second\">Two</button></form>", () => {

      show(document, "e", "first", "second");
      readLoginPage(["a.sign-in"]);

      assert.equal(taggedIds().submit, "first", "the first read tagged the first visible submit");

      stubRect(requireElement("#first"), { height: 0, width: 0, x: 0, y: 0 });
      readLoginPage(["a.sign-in"]);

      assert.equal(requireElement("#first").getAttribute("data-prismcast-login"), null, "the hidden submit carries no tag");
      assert.equal(taggedIds().submit, "second", "the visible submit carries the submit tag");
    });
  });
});
