/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * automaticLogin.test.ts: Unit tests for the automatic login in automaticLogin.ts. An attempt opens a page through the shared page helper, which would launch a
 * real Chrome; the driver takes the helper's members, every gate it reads, its record verbs, the login page override, the guide load, the click and the ask
 * of Chrome as an injected AutomaticLoginDeps parameter, so the rows substitute stubs at that boundary and never drive a browser. The helper is real, so an
 * attempt's page is muted, registered and closed as production does it, and the click is the real pointer click, so the page double answers its piercing
 * twins by name.
 *
 * The health store is real and established on a clock of its own, so a row raises a needs-login mark through it into the trigger, and the record an attempt
 * writes lands in a real health.json. Every timer the driver arms, the attempt's limit and its cap, the read cadence, each click's settle and a too-slow end's
 * next try among them, runs on one TestClock, so a row drives an attempt by stepping it; the one wait outside it is the record's write, which a row lets
 * finish before it steps on.
 *
 * The page double answers each read of the login page with the view the row has set, the view a row changes as the attempt clicks or as time passes, so a row
 * states exactly what the page showed at each read. A row that holds a page loading sends the page's request and frame events through the page's listeners,
 * so the attempt's tracker of what its page has loaded counts the requests the row sent and no other. The ask of Chrome for a saved login is a double the rows
 * inject on the deps: it records its arguments, answers the one value its row gives, and touches neither Chrome, a credential API, the page nor any field. No
 * row reads the body of savedLogin.ts.
 *
 * The page read itself, readLoginPage, runs directly in the test process against a synthetic happy-dom document. happy-dom implements no layout and answers
 * :autofill false, so its rows stub each shown element's rectangle and each Chrome-filled field's match of :autofill. happy-dom loads no frame's page, so a
 * row holding a frame reads the frame element alone and sends no request.
 */

import { ARM_DELAY_MS, ATTEMPT_CAP_MS, ATTEMPT_DEADLINE_MS, LOGIN_TAG_SELECTORS, PAGE_WAIT_MS, REARM_DELAY_MS, defaultAutomaticLoginDeps, installAutomaticLoginTrigger,
  isAutomaticLoginTooSlow, noteAutomaticLoginCheck, readLoginPage, requestAutomaticLogin, setAutomaticLoginStopObserver, stopAutomaticLogin,
  tracksLoginPageRequest } from "./automaticLogin.ts";
import type { AutomaticLoginDeps, LoginPageReading } from "./automaticLogin.ts";
import type { AutomaticLoginRoute, Nullable, ServiceAsk, SignIn, SignInSteps, SignInSubject } from "../../../types/index.ts";
import type { Browser, HTTPRequest, HTTPResponse, Page } from "puppeteer-core";
import { LOG, formatError, getStreamId, isGracefulShutdown, runWithStreamContext } from "../../../utils/index.ts";
import type { PageRequestOptions, PendingPageCall } from "../../../testing.helpers.ts";
import { TestClock, settle, waitUntil } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearLoginAttempt, clearSignInNeedsLogin, endLoginAttempt, endLoginAttemptTooSlow, getLoginAttemptEnd, getLoginAttemptSlowTries, getSignInState,
  isLoginAttemptStanding, markSignInNeedsLogin, markSignInVerified, recordLoginAttempt } from "../../../config/services/health/signInHealth.ts";
import { createDiscoveryPage, syncWindowVisibility } from "../../window/sharedWindow.ts";
import { firstOf, makeFakePage, makePageRequest, requireElement, stubRect, withDocument } from "../../../testing.helpers.ts";
import { flushHealthStateNow, isHealthStateLoaded, loadHealthState } from "../../../config/services/health/healthFile.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isSavedLoginApprovalOn } from "../../chrome/browserAccess.ts";
import { getProviderForSignIn, isSignInInUse } from "../../tuning/channelSelection.ts";
import { heldPageWaitMs, isBackgroundPageHeld } from "../backgroundPage.ts";
import { isAutomaticLoginInEffect, setServiceOrder } from "../../../config/services/services.ts";
import { makeRegistryEntry, makeSourceAttempt } from "../../../streaming/registry.helpers.ts";
import { registerManagedPage, unregisterManagedPage } from "../../window/managedPages.ts";
import { requestAutomaticLoginCheck, requestLoginCheck, stopPrecaching } from "../precaching.ts";
import { CONFIG } from "../../../config/settings/configuration.ts";
import type { CaptureImpairment } from "../../chrome/browserSupervisor.ts";
import { LOGIN_ATTEMPT_STOPS } from "../../../config/services/health/healthRecords.ts";
import type { ListedSubjectChannels } from "../../../config/channels/userChannels.ts";
import type { LoginCheck } from "../loginCheck/providerCheck.ts";
import { PageWaitError } from "../../page/pageWait.ts";
import type { PageWaitGiveUp } from "../../page/pageWait.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import type { SavedLoginAnswer } from "./savedLogin.ts";
import type { SignInPageView } from "../../signIn/signInState.ts";
import type { StartOverlayHandlingOptions } from "../../page/consent.ts";
import type { StreamRegistryEntry } from "../../../streaming/registry.ts";
import type { TestContext } from "node:test";
import { askChromeForSavedLogin } from "./savedLogin.ts";
import assert from "node:assert/strict";
import { clickSelectorByCoordinate } from "../../page/pointerClick.ts";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { emulateLayoutSurface } from "../../window/surfaceEmulation.ts";
import { getAllStreams } from "../../../streaming/registry.ts";
import { getHealthFilePath } from "../../../config/paths.ts";
import { getSignIn } from "../../../providers/registry.ts";
import { isLoginOnScreen } from "../../window/loginMode.ts";
import { loadDocument } from "../../page/navigation.ts";
import { mutateProfiles } from "../../../config/profiles/userProfiles.ts";
import { readFileSync } from "node:fs";
import { recordSignInVerdict } from "../../signIn/signInState.ts";
import { requestCookieCarry } from "../../chrome/cookieCarry.ts";
import { resolveLoginPage } from "../../../config/profiles/profiles.ts";
import { setLoginCheckObserver } from "../loginCheck/providerCheck.ts";
import { startOverlayHandling } from "../../page/consent.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../../../config/services/health/healthFile.helpers.ts";

// The instant every row's clock starts at.
const START = 1700000000000;

/* The driver's timings the module keeps to itself, mirrored here: the wait for Chrome's fill, the read cadence, the slow tries in a row that move a too-slow
 * end's retry out, the delays that retry is armed at, and the slow tries in a row at which a slow series ends in a stop. The rows name the same values, so
 * they go red against a driver whose timings move without them. The timings the module exports are imported from it rather than mirrored.
 */
const FILL_WAIT_MS = 5000;
const READ_CADENCE_MS = 500;
const SLOW_TRIES_IN_A_ROW = 3;
const SLOW_RETRY_DELAY_MS = 600000;
const SLOW_ALERT_RETRY_DELAY_MS = 3600000;
const SLOW_TRIES_CEILING = 6;

// The human-check hosts the attempt hands its page read, mirroring the module-private HUMAN_CHECK_HOSTS, so the rows go red against a list that moves without
// them.
const HUMAN_CHECK_HOSTS = ["hcaptcha.com"];

// How far each step of a row's run advances the clock, and the macrotask boundaries a row crosses after each, so every continuation a step released has run.
const STEP_MS = 100;
const SETTLE_TURNS = 3;

// The stand-in service: its registrable domain, its sign-in record's id, its guide, its login pages and the page a login lands on.
const DOMAIN = "stub-login.test";
const RECORD_ID = "stub-login";

// The stand-in record's sign-in subject, the key its needs-login mark is filed under.
const RECORD: SignInSubject = { id: RECORD_ID, kind: "signIn" };

const GUIDE_URL = "https://www." + DOMAIN + "/guide";
const LOGIN_URL = "https://auth." + DOMAIN + "/login";
const PASSWORD_URL = "https://auth." + DOMAIN + "/password";
const PASSCODE_URL = "https://auth." + DOMAIN + "/passcode";
const HOME_URL = "https://www." + DOMAIN + "/home";

// A script the login page requests from the service's own site, as a slow login page's loader and component bundles are, which the page's loading counts.
const SCRIPT_URL = "https://auth." + DOMAIN + "/static/p-entry.js";

// The point each click target resolves to, so a pointer click names the control it landed on.
const ENTRY_POINT = { x: 10, y: 10 };
const SUBMIT_POINT = { x: 20, y: 20 };
const TERMS_POINT = { x: 30, y: 30 };
const AGREE_POINT = { x: 40, y: 40 };
const REMEMBER_POINT = { x: 50, y: 50 };
const CHOICE_POINT = { x: 60, y: 60 };
const CLOSE_POINT = { x: 70, y: 70 };

/**
 * What the page shows at a read: the address it landed on, the read's answer, and whether something covers the control a click resolves.
 */
interface View {

  readonly covered: boolean;
  readonly reading: LoginPageReading;
  readonly url: string;
}

// A read that shows nothing the attempt recognizes, which every view below starts from.
const NOTHING: LoginPageReading = { agree: false, choice: false, close: false, entry: false, humanCheck: false, other: false, password: null, remember: null,
  submit: null, terms: null, username: null };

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
 * Builds the stand-in service's sign-in record, a bare record no tuning module names, with a route, or with none for a record that does not offer automatic
 * login. Its start page is the stand-in's guide and its domain that guide's registrable domain, as a provider folder's record declares its own.
 * @param route - The record's declared route, or undefined for none.
 * @param fields - The record's fields a row declares beyond the route and the marker, on top of them.
 * @returns The record.
 */
function makeRecord(route?: AutomaticLoginRoute, fields: Partial<SignIn> = {}): SignIn {

  return { domain: DOMAIN, id: RECORD_ID, name: "Stub Login", ...((route === undefined) ? {} : { route }), startPage: GUIDE_URL,
    wall: { selectors: ["a.sign-in"] }, ...fields };
}

/**
 * What an attempt's page double recorded: the controls the pointer clicks landed on, the in-page clicks, when it closed, its event listeners, and the page,
 * with the page double's setter of whether its browser reads connected, for a row whose browser goes away while the page still reads open.
 */
interface AttemptPage {

  readonly clicks: string[];
  closedAt: Nullable<number>;
  inPageClicks: number;
  readonly listeners: { event: string; listener: (...args: unknown[]) => void }[];
  readonly page: Page;
  readonly setBrowserConnected: (connected: boolean) => void;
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
let afterLocate: (selector: string) => void = () => { /* Nothing comes on while a click settles. */ };
let approvalOn = true;
let askAnswer: () => Promise<SavedLoginAnswer> = fillEveryField;
let askCalls: AskCall[] = [];
let browserConnected = true;
let carryRequests = 0;
let checkRequests: { pageClosed: boolean; signIn: SignIn }[] = [];
let clock = new TestClock(START);
let current: View = GUIDE_SIGNED_OUT;
let deps: AutomaticLoginDeps;
let enabled = new Set<string>();
let healthLoaded: Nullable<boolean> = null;
let heldIds = new Set<string>();
let impairment: Nullable<CaptureImpairment> = null;
let loadHold: () => Promise<void> = async () => { /* The load ends at once. */ };
let loads: { at: number; options: unknown; recordAtLoad: unknown; url: string }[] = [];
let loginOnScreen = false;
let lookupThrows = false;
let notInUse = false;
let overlayOptions: StartOverlayHandlingOptions[] = [];
let pages: AttemptPage[] = [];
let signIn = makeRecord("chromeFill");
let readAnswered: () => void = () => { /* The read is answered with nothing more. */ };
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
 * attempt never allows, with a click it counts. A closed page rejects every evaluate, as Puppeteer's does, and a page whose browser reads gone rejects each as
 * a detached frame, as Puppeteer's does once its connection drops and takes the page's frames with it.
 * A read answered with the view then calls readAnswered, the hook a row sets to act in the moment the read resolves, and a resolver's answer calls afterLocate
 * with the selector it resolved, the hook a row sets to act while that click settles.
 * @param call - The evaluate call.
 * @param record - The page's record.
 */
function answerEvaluate(call: PendingPageCall<unknown>, record: AttemptPage): void {

  if(record.closedAt !== null) {

    call.reject(new Error("Protocol error (Runtime.callFunctionOn): Target closed."));

    return;
  }

  if(!record.page.browser().connected) {

    call.reject(new Error("Attempted to use detached Frame 'main'."));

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
      readAnswered();

      break;
    }

    case "locatePiercingSelectorCoordinate": {

      const points = new Map([ [ LOGIN_TAG_SELECTORS.entry, current.reading.entry ? ENTRY_POINT : null ],
        [ LOGIN_TAG_SELECTORS.submit, (current.reading.submit !== null) ? SUBMIT_POINT : null ],
        [ LOGIN_TAG_SELECTORS.terms, (current.reading.terms !== null) ? TERMS_POINT : null ],
        [ LOGIN_TAG_SELECTORS.agree, current.reading.agree ? AGREE_POINT : null ],
        [ LOGIN_TAG_SELECTORS.remember, (current.reading.remember !== null) ? REMEMBER_POINT : null ],
        [ LOGIN_TAG_SELECTORS.choice, current.reading.choice ? CHOICE_POINT : null ], [ LOGIN_TAG_SELECTORS.close, current.reading.close ? CLOSE_POINT : null ] ]);

      call.resolve(points.get(call.args[1] as string) ?? null);
      afterLocate(call.args[1] as string);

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

      const target = new Map([ [ AGREE_POINT.x, "agree" ], [ CHOICE_POINT.x, "choice" ], [ CLOSE_POINT.x, "close" ], [ ENTRY_POINT.x, "entry" ],
        [ REMEMBER_POINT.x, "remember" ], [ TERMS_POINT.x, "terms" ] ]).get(call.args[0] as number) ?? "submit";

      record.clicks.push(target);
      call.resolve(undefined);
      afterClick(target);
    }
  });

  const record: AttemptPage = { clicks: [], closedAt: null, inPageClicks: 0, listeners: fake.listeners, page: fake.page,
    setBrowserConnected: fake.setBrowserConnected };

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
 * Builds the driver's dependency set around a clock. Each gate reads the mutable state above at call time; the record, the loaded reader and the record's reads
 * are the real health store's unless a row overrides them; the login page override is the real one, so a row's user mapping moves the page an attempt opens;
 * the guide load records itself and holds as the row says; the click is the real pointer click; and the ask, the check request, the cookie carry and the
 * overlay poll, which polls nothing, record what they were asked. Typed as the production port so the doubles cannot drift.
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
    endLoginAttemptTooSlow,
    getAllStreams: (): StreamRegistryEntry[] => streams,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
    getCurrentBrowser: async (): Promise<Browser> => {

      acquisitions++;

      return {} as unknown as Browser;
    },
    getLoginAttemptSlowTries,
    getSignIn: (id: string): SignIn | undefined => {

      if(lookupThrows) {

        throw new Error("The record lookup failed.");
      }

      return (id === RECORD_ID) ? signIn : undefined;
    },
    getSignInState,
    isAutomaticLoginInEffect: (tag: string): boolean => enabled.has(tag),
    isBackgroundPageHeld: (id: string): boolean => heldIds.has(id),
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => shuttingDown,
    isHealthStateLoaded: (): boolean => healthLoaded ?? isHealthStateLoaded(),
    isLoginAttemptStanding,
    isLoginOnScreen: (): boolean => loginOnScreen,
    isSavedLoginApprovalOn: (): boolean => approvalOn,
    isSignInInUse: (): boolean => !notInUse,
    loadDocument: async (_page, url, options): Promise<void> => {

      // What health.json holds for the record as the load begins, read from the file itself.
      const persisted = JSON.parse(readFileSync(getHealthFilePath(), "utf8")) as { signIns?: Record<string, { attempt?: unknown }> };

      loads.push({ at: rowClock.now(), options, recordAtLoad: persisted.signIns?.[RECORD_ID]?.attempt ?? null, url });

      await loadHold();
    },
    recordLoginAttempt: async (record: SignIn): Promise<boolean> => recordAnswer ?? recordLoginAttempt(record),
    recordSignInVerdict,
    registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
    requestAutomaticLoginCheck: (checked: SignIn): void => { checkRequests.push({ pageClosed: pages.at(-1)?.closedAt !== null, signIn: checked }); },
    requestCookieCarry: (): void => { carryRequests++; },
    resolveLoginPage,
    startOverlayHandling: async (_page, _profile, options): Promise<void> => { overlayOptions.push(options); },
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
 * Raises a needs-login mark on the record through the health store, fires the attempt it arms, and waits for the attempt's guide load, which the real record's
 * write comes before. Answers the instant the attempt fired.
 * @returns The instant of the fire.
 */
async function markAndLoad(): Promise<number> {

  markSignInNeedsLogin(RECORD);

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
  afterLocate = (): void => { /* Nothing comes on while a click settles. */ };
  approvalOn = true;
  askAnswer = fillEveryField;
  askCalls = [];
  browserConnected = true;
  carryRequests = 0;
  checkRequests = [];
  clock = new TestClock(START);
  current = GUIDE_SIGNED_OUT;
  deps = makeDeps(clock);
  enabled = new Set<string>([RECORD_ID]);
  healthLoaded = null;
  heldIds = new Set<string>();
  impairment = null;
  loadHold = async (): Promise<void> => { /* The load ends at once. */ };
  loads = [];
  loginOnScreen = false;
  lookupThrows = false;
  notInUse = false;
  overlayOptions = [];
  pages = [];
  signIn = makeRecord("chromeFill");
  readAnswered = (): void => { /* The read is answered with nothing more. */ };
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

    markSignInNeedsLogin(RECORD);
    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "one attempt stands armed");
    assert.deepEqual(clock.requested, [ARM_DELAY_MS], "the first mark armed it the arm delay out, and the repeat armed nothing");
    assert.equal(acquisitions, 0, "an arm reaches for no browser");
  });

  test("a mark on a record that offers no automatic login, or whose automatic login is off, arms nothing", () => {

    signIn = makeRecord();
    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 0, "a record declaring no route is never armed");

    signIn = makeRecord("askChrome");
    enabled = new Set<string>();
    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 0, "a record whose automatic login is off is never armed");
  });

  test("a verified mark, a dismissal and a mark asking for something besides a login arm nothing", () => {

    markSignInVerified(RECORD);

    assert.equal(clock.pending, 0, "a verified mark arms nothing");

    // The dismissal needs a flag to clear, and the flag's own mark arms an attempt, which the stop takes back before the dismissal lands.
    markSignInNeedsLogin(RECORD);
    stopAutomaticLogin();
    clearSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 0, "a dismissal arms nothing");

    markSignInNeedsLogin(RECORD, { ask: "zipCode" });

    assert.equal(clock.pending, 0, "a mark from a page asking a person for something besides a login arms nothing");
  });

  test("a needs-login mark on a site arms nothing, the site on the record's own domain and one spelled as the record's id alike, where the record's mark arms", () => {

    /* A site is a subject no sign-in record holds, so the trigger reads no route from it: neither the site of the domain the record's guide sits on, nor a
     * dotless host such as a LAN name that happens to be spelled as the record's id, which a key read without its kind would take for the record.
     */
    markSignInNeedsLogin({ domain: DOMAIN, kind: "site" });
    markSignInNeedsLogin({ domain: RECORD_ID, kind: "site" });

    assert.equal(clock.pending, 0, "a site's mark arms nothing");

    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "while the record's mark arms its attempt");
  });

  test("a throw from the request is contained with one warning, and the mark returns to the work that raised it", (t) => {

    const { warn } = mockLog(t);

    lookupThrows = true;

    assert.doesNotThrow(() => { markSignInNeedsLogin(RECORD); }, "the mark returns to its caller");
    assert.deepEqual(linesOf(warn), [[ "The automatic login trigger failed: %s.", formatError(new Error("The record lookup failed.")) ]],
      "one warning names the throw");
    assert.equal(getSignInState(RECORD)?.status, "needsLogin", "the mark itself stands");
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
      requestAutomaticLogin(RECORD_ID, rowDeps);
      clock.advance(ARM_DELAY_MS);
    });

    assert.equal(requestedIn, "tune-login", "the request was made inside the tune's context");
    assert.deepEqual(observed, [ undefined, undefined ], "the request's own read and the fired attempt's read each saw no stream context");
    assert.equal(acquisitions, 0, "the fire opened no page");
  });
});

/* The driver takes a sign-in record whichever shape declares it: the stand-in is a bare record no tuning module names, and the registry's own rows reach the
 * trigger through its lookup by id.
 */
describe("automatic login - the sign-in record", () => {

  test("a routed record no tuning module names arms on its mark, walks its login and asks its check for the record itself", async () => {

    assert.equal(getProviderForSignIn(signIn.id), undefined, "precondition: no tuning module names the stand-in record");

    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the attempt walked its login to the submit");
    assertSubmitted();
    assert.equal(firstOf(checkRequests, "the check request").signIn, signIn, "and the check it asked for is the record itself");
  });

  test("a request on the id of each row of the sign-in rows table arms one attempt with its automatic login on, since each row declares a route", () => {

    // The registry's own lookup, so the trigger meets the rows table's own records by their ids.
    const rowDeps: AutomaticLoginDeps = { ...deps, getSignIn };
    const rowIds = [ "disneyplus", "paramountplus" ];

    enabled = new Set<string>(rowIds);

    for(const [ index, id ] of rowIds.entries()) {

      const row = getSignIn(id);

      assert.ok(row, "precondition: the registry holds the row " + id);
      assert.equal(getProviderForSignIn(id), undefined, "precondition: no tuning module names the row " + id);

      requestAutomaticLogin(row.id, rowDeps);

      assert.equal(clock.pending, index + 1, "the request on the row " + id + "'s id armed one attempt");
    }

    assert.deepEqual(clock.requested, rowIds.map(() => ARM_DELAY_MS), "each the arm delay out");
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

  // The gates that drop the slot, in the order the fire reads them. The record asks Chrome, so the approval's gate is in play.
  const dropGates: readonly Gate[] = [

    { fail: async (): Promise<void> => { shuttingDown = true; }, name: "a shutdown", reason: "PrismCast is shutting down" },
    { fail: async (): Promise<void> => { browserConnected = false; }, name: "no browser", reason: "no browser is running" },
    { fail: async (): Promise<void> => { enabled = new Set<string>(); }, name: "the setting off", reason: "its automatic login is off" },
    { fail: async (): Promise<void> => { notInUse = true; }, name: "a service not in use", reason: "PrismCast does not count it as in use" },
    { fail: async (): Promise<void> => { healthLoaded = false; }, name: "a health store whose load could not read health.json",
      reason: "the health store could not read health.json, so no record of the attempt could land" },
    { fail: async (): Promise<void> => { markSignInNeedsLogin(RECORD, { ask: "zipCode" }); }, name: "a mark asking for something besides a login",
      reason: "its sign-in does not read as needing a login a password can finish" },
    { fail: async (): Promise<void> => { assert.equal(await recordLoginAttempt(signIn), true, "the earlier record landed"); }, name: "a standing record",
      reason: "the record of an earlier attempt stands until a login check confirms a login" },
    { fail: async (): Promise<void> => { approvalOn = false; }, name: "a route asking Chrome on a browser launched without the approval",
      reason: "the running browser was launched without the approval its route needs" },
    { fail: async (): Promise<void> => { loginOnScreen = true; }, name: "a login on screen", reason: "a login is on screen" }
  ];

  for(const [ index, gate ] of dropGates.entries()) {

    test("a fire drops at " + gate.name + ", ahead of every gate after it, and opens no page", async (t) => {

      const { debug } = mockLog(t);

      signIn = makeRecord("askChrome");
      markSignInNeedsLogin(RECORD);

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

  for(const stop of LOGIN_ATTEMPT_STOPS) {

    test("a fire drops at a record ending in " + stop + ", as at an unfinished one, and opens no page", async (t) => {

      const { debug } = mockLog(t);

      assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
      assert.equal(endLoginAttempt(signIn, stop), true, "precondition: the stop ended the record");

      markSignInNeedsLogin(RECORD);

      await step(ARM_DELAY_MS);

      assert.equal(acquisitions, 0, "the fire reached for no browser");
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping")), [[ "browser:automaticLogin", "Skipping the automatic login of %s: %s.",
        "Stub Login", "the record of an earlier attempt stands until a login check confirms a login" ]], "the record's gate dropped it");
    });
  }

  test("a fire goes on past a too-slow record, which stands for nothing, and opens the page", async () => {

    assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(signIn, 1), true, "precondition: the record ended too slow");

    // The attempt this row opens ends before its load, so the row needs no record's write.
    recordAnswer = false;
    markSignInNeedsLogin(RECORD);

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 1, "the fire opened the page");
  });

  // The gates that re-arm the slot a minute out, in the order the fire reads them, each with what clears it.
  const rearmGates: readonly (Gate & { readonly clear: () => void })[] = [

    { clear: (): void => { impairment = null; }, fail: async (): Promise<void> => { impairment = { reason: "a stub impairment", since: START }; },
      name: "a capture impairment", reason: "the browser is impaired" },
    { clear: (): void => { streams = []; }, fail: async (): Promise<void> => { streams = [makeRegistryEntry({ url: GUIDE_URL })]; },
      name: "a stream on the service", reason: "a stream on it holds its site open" },
    { clear: (): void => { heldIds = new Set<string>(); }, fail: async (): Promise<void> => { heldIds = new Set<string>([RECORD_ID]); },
      name: "another page of the service", reason: "another page of its site is open" }
  ];

  test("a fire holds at an attempt tuning the service beside an established stream on another site, as at a stream on the service", async (t) => {

    const { debug } = mockLog(t);

    // The stream plays on another site while its record holds an attempt tuning the service, a page on the service's site the page reader names.
    recordAnswer = false;
    markSignInNeedsLogin(RECORD);
    streams = [makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [makeSourceAttempt({ key: "service-source", url: GUIDE_URL })],
      url: "https://www.other-site.test/live" })];

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 0, "the fire reached for no browser");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), REARM_DELAY_MS, "the attempt is armed again a minute out");
    const holds = linesOf(debug).filter((line) => String(line[1]).startsWith("Holding"));

    assert.deepEqual(holds, [[ "browser:automaticLogin", "Holding the automatic login of %s: %s. Re-arming in %ds.", "Stub Login", "a stream on it holds its site open",
      REARM_DELAY_MS / 1000 ]], "the hold names the stream gate");
  });

  for(const [ index, gate ] of rearmGates.entries()) {

    test("a fire holds at " + gate.name + ", ahead of every gate after it, re-arms a minute out, and opens the page once it clears", async (t) => {

      const { debug } = mockLog(t);

      // The attempt this row opens ends before its load, so the row needs no record's write.
      recordAnswer = false;
      markSignInNeedsLogin(RECORD);

      for(const later of rearmGates.slice(index)) {

        // eslint-disable-next-line no-await-in-loop -- Each gate fails in order.
        await later.fail();
      }

      await step(ARM_DELAY_MS);

      assert.equal(acquisitions, 0, "the fire reached for no browser");
      assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), REARM_DELAY_MS, "the attempt is armed again a minute out");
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
    markSignInNeedsLogin(RECORD);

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
    assert.equal(load.url, GUIDE_URL, "the attempt loads the record's start page itself");
    assert.deepEqual(load.options, { clock, readiness: "domcontentloaded" }, "at its document's DOMContentLoaded, on the driver's clock");
  });

  test("an attempt opens its start page through the one login page override, so a user mapping's own login page is the page it names and loads", async (t) => {

    const { debug } = mockLog(t);
    const mappedPage = "https://www." + DOMAIN + "/welcome";

    // A user mapping on the start page's host declares a login page of its own. It lands through the user profile store on the row's data directory, as a
    // user's saved mapping would, and leaves with the row.
    await mutateProfiles((data) => {

      data.domains["www." + DOMAIN] = { loginUrl: mappedPage, profile: "standard" };
    });

    try {

      current = SIGNED_IN;

      await markAndLoad();

      assert.equal(firstOf(loads, "the attempt's load").url, mappedPage, "the attempt loads the mapping's login page in place of the record's start page");
      assert.ok(linesOf(debug).some((line) => (line[1] === "Opening %s to log in to %s automatically.") && (line[2] === mappedPage)),
        "and its opening line names that page");
    } finally {

      await mutateProfiles((data) => {

        Reflect.deleteProperty(data.domains, "www." + DOMAIN);
      });
    }
  });

  test("a record ended before a reload stands after it, and drops the next mark's fire", async (t) => {

    const { debug } = mockLog(t);

    assert.equal(await recordLoginAttempt(signIn), true, "the record landed");
    assert.equal(endLoginAttempt(signIn, "needsPerson"), true, "and took its stop");

    await flushHealthStateNow();
    await loadHealthState(null, healthClock);

    assert.equal(getLoginAttemptEnd(signIn), "needsPerson", "the reloaded store holds the ended record");

    markSignInNeedsLogin(RECORD);

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 0, "the fire opened no page");
    assert.ok(linesOf(debug).some((line) => line[3] === "the record of an earlier attempt stands until a login check confirms a login"), "the record dropped it");
  });
});

/* Automatic login acts for a service only while it is in effect, its switch on and the service list enabling the service, so these rows hand the driver the
 * real reader, turn Hulu's switch on in CONFIG and save each list through setServiceOrder. They run on Hulu's own sign-in record through the registry's
 * lookup, a service a saved list can leave out, and keep the suite's in-use gate, which reads true, so a fire's drop names the switch's gate alone.
 */
describe("automatic login - the service list", () => {

  const HULU: SignInSubject = { id: "hulu", kind: "signIn" };

  /**
   * Answers Hulu's sign-in record from the registry.
   * @returns The record.
   */
  function huluRecord(): SignIn {

    const record = getSignIn("hulu");

    assert.ok(record, "precondition: the registry holds Hulu's sign-in record");

    return record;
  }

  beforeEach(() => {

    CONFIG.channels.automaticLoginServices = ["hulu"];
    deps = { ...deps, getSignIn, isAutomaticLoginInEffect };
    uninstallTrigger();
    uninstallTrigger = installAutomaticLoginTrigger(deps);
  });

  afterEach(() => {

    CONFIG.channels.automaticLoginServices = [];
    setServiceOrder([]);
  });

  test("with Hulu's switch on, a mark arms nothing while a saved list leaves Hulu out, and once the list names Hulu the next mark arms and its fire opens the page",
    async () => {

      current = view(huluRecord().startPage);
      setServiceOrder(["yttv"]);
      markSignInNeedsLogin(HULU);

      assert.equal(clock.pending, 0, "a mark on a service the saved list leaves out arms nothing");

      setServiceOrder([ "yttv", "hulu" ]);
      markSignInNeedsLogin(HULU);

      assert.equal(clock.pending, 1, "the next mark arms once the list names Hulu");

      await step(ARM_DELAY_MS);
      await waitUntil(() => loads.length === 1, { description: "the attempt's load" });

      assert.equal(pages.length, 1, "the fire opened the attempt's page");
    });

  test("an attempt armed while the list names Hulu drops at the fire's switch gate once the list leaves Hulu out, and opens no page", async (t) => {

    const { debug } = mockLog(t);

    setServiceOrder([ "yttv", "hulu" ]);
    markSignInNeedsLogin(HULU);

    assert.equal(clock.pending, 1, "precondition: the mark armed an attempt");

    setServiceOrder(["yttv"]);

    await step(ARM_DELAY_MS);

    assert.equal(acquisitions, 0, "the fire reached for no browser");
    assert.equal(pages.length, 0, "no page opened");
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping")),
      [[ "browser:automaticLogin", "Skipping the automatic login of %s: %s.", "Hulu", "its automatic login is off" ]], "the drop names the switch's gate");
  });

  test("an attempt running when the list leaves Hulu out yields at its next turn, with no click, its record standing and no stop written", async (t) => {

    const { debug, warn } = mockLog(t);
    const record = huluRecord();

    current = view(record.startPage);
    setServiceOrder([ "yttv", "hulu" ]);
    markSignInNeedsLogin(HULU);

    await step(ARM_DELAY_MS);
    await waitUntil(() => loads.length === 1, { description: "the attempt's load" });
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the attempt waits on its page");

    const leftAt = clock.now();

    setServiceOrder(["yttv"]);

    await runFor(1000);

    assert.ok((attemptPage().closedAt ?? Infinity) <= (leftAt + READ_CADENCE_MS), "the page closed within a read cadence");
    assert.deepEqual(attemptPage().clicks, [], "no click went out");
    assert.equal(getLoginAttemptEnd(record), "unfinished", "the record stands with no end");
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("The automatic login of %s gave way")),
      [[ "browser:automaticLogin", "The automatic login of %s gave way: %s.", "Hulu", "its automatic login was turned off" ]], "it yielded at the switch's read");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });
});

/**
 * Asserts an attempt ended submitted: one check request, made once the page had closed, one cookie carry, no stop, and the record standing for the check.
 */
function assertSubmitted(): void {

  assert.deepEqual(checkRequests, [{ pageClosed: true, signIn }], "one automatic login check was requested for the record, once the page had closed");
  assert.equal(carryRequests, 1, "one cookie carry was requested");
  assert.equal(stopCalls, 0, "no stop was told");
  assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands until the check confirms the login");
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

/**
 * Builds a request the attempt's page raises from its main frame, by default a script on the service's own site, which the page's loading counts.
 * @param options - What the request reports beyond the main frame and that script, on top of them.
 * @returns The request.
 */
function pageRequest(options: PageRequestOptions = {}): HTTPRequest {

  return makePageRequest({ frame: attemptPage().page.mainFrame(), resourceType: "script", url: SCRIPT_URL, ...options });
}

/**
 * The page the latest attempt opened, for a row that runs one attempt after another.
 * @returns The page's record.
 */
function latestPage(): AttemptPage {

  const record = pages.at(-1);

  assert.ok(record, "an attempt opened a page");

  return record;
}

/**
 * Makes each attempt's start page give up as its load does at its ceiling or on a stall, a script of the service's own site in flight as it gives up unless the
 * row says otherwise: the quickest end a row reaches a too-slow end by, and the start page's failure beside it.
 * @param kind - How the load gives up.
 * @param inFlight - Whether a script of the service's own site is in flight as it gives up.
 */
function slowStartPage(kind: PageWaitGiveUp = "ceiling", inFlight = true): void {

  loadHold = async (): Promise<void> => {

    const record = latestPage();

    if(inFlight) {

      for(const registration of record.listeners.filter((candidate) => candidate.event === "request")) {

        registration.listener(makePageRequest({ frame: record.page.mainFrame(), resourceType: "script", url: SCRIPT_URL }));
      }
    }

    throw new PageWaitError({ describe: "the page at " + GUIDE_URL + " to load", elapsedMs: 30000, kind, lastActivity: null, requestedUrl: GUIDE_URL,
      windowMs: 30000 });
  };
}

/**
 * Waits for the latest attempt to end and settle: its page closed and every continuation after the close run, its settle's arm of a next try among them.
 */
async function settleTry(): Promise<void> {

  await waitUntil(() => latestPage().closedAt !== null, { description: "the attempt's page to close" });
  await settle(SETTLE_TURNS);
}

/**
 * Steps the clock to the one try armed and waits for that try's load and its settle, answering the instant it fired.
 * @returns The instant the try fired.
 */
async function fireNextTry(): Promise<number> {

  const loaded = loads.length;

  assert.equal(clock.pending, 1, "one try stands armed");
  clock.advanceToNext();

  const firedAt = clock.now();

  await waitUntil(() => loads.length === (loaded + 1), { description: "the next try's load" });
  await settleTry();

  return firedAt;
}

/**
 * Steps the clock to the next try and holds that try's load until the row releases it, so a row acts while the try runs, its own record plain and unfinished,
 * and then lets the load go on as the row had set it.
 * @returns The release, which lets the held load go on and waits for the try to settle.
 */
async function holdNextTry(): Promise<() => Promise<void>> {

  const load = loadHold;
  const held = Promise.withResolvers<null>();

  loadHold = async (): Promise<void> => {

    await held.promise;
    await load();
  };

  const loaded = loads.length;

  clock.advanceToNext();

  await waitUntil(() => loads.length === (loaded + 1), { description: "the held try's load" });

  return async (): Promise<void> => {

    loadHold = load;
    held.resolve(null);
    await settleTry();
  };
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

    signIn = makeRecord("askChrome");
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

  test("the attempt's page read is handed its record's declared steps whole", async () => {

    const steps = { agree: "#prompt button", choice: "#with-password", close: "#ad button.close", remember: "#remember" };

    signIn = makeRecord("chromeFill", { steps });
    current = view(GUIDE_URL, { other: true });

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(readArgs[0], [ ["a.sign-in"], steps, HUMAN_CHECK_HOSTS ], "the markers, then every step the record declares, then the human-check hosts");
  });

  test("the attempt's page read of a record declaring no steps is handed none", async () => {

    current = view(GUIDE_URL, { other: true });

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(readArgs[0], [ ["a.sign-in"], null, HUMAN_CHECK_HOSTS ], "the markers, then no steps, then the human-check hosts");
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
 * A stop the walk can meet: how the row sets the page up, the end it writes, what its evidence names, the clicks it took, and the ask the record's entry carries
 * after it, given only for a stop on a declared ask page, whose verdict replaces the entry, every other stop leaving the mark that armed the attempt.
 */
interface StopCase {

  readonly ask?: ServiceAsk;
  readonly clicks: readonly string[];
  readonly end: "needsPerson" | "unrecognized";
  readonly evidence: string;
  readonly name: string;
  readonly runMs: number;
  readonly setup: () => void;
}

// The debug line a submitted end logs when nothing interrupted it and no give-way ended it, and the warning a failed end logs.
const SUBMITTED_LINE = "Submitted the automatic login of %s; its login check follows.";
const FAILED_WARN = "The automatic login of %s failed: %s. Its record stands until a login check confirms a login.";

describe("automatic login - the stops", () => {

  // The stand-in record declaring its emailed-code page as a page that needs a person, as Hulu's record declares its own.
  const declaringCodePage = (): SignIn => makeRecord("askChrome",
    { wall: { askPages: [{ ask: "oneTimeCode", page: "auth." + DOMAIN + "/passcode" }], selectors: ["a.sign-in"] } });

  const stopCases: readonly StopCase[] = [

    { ask: "oneTimeCode", clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page showing nothing yet after the password submit", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSCODE_URL); };
      } },
    { ask: "oneTimeCode", clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page whose box reads as a username field after the password submit", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSCODE_URL, { submit: { enabled: true }, username: { filled: false } }); };
      } },
    { ask: "oneTimeCode", clicks: ["entry"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page reached while the walk waits for a page to show something", runMs: 3000, setup: (): void => {

        signIn = declaringCodePage();
        afterClick = (): void => {

          current = view(LOGIN_URL);
          clock.schedule(() => { current = view(PASSCODE_URL); }, 1000);
        };
      } },
    { ask: "oneTimeCode", clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page after a verified mark taken during the attempt", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => {

          markSignInVerified(RECORD);
          current = view(PASSCODE_URL);
        };
      } },
    { ask: "oneTimeCode", clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page after a dismissal taken during the attempt", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => {

          clearSignInNeedsLogin(RECORD);
          current = view(PASSCODE_URL);
        };
      } },
    { ask: "oneTimeCode", clicks: ["choice"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared code page reached with the sign-in choice still drawn after its click", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = view(LOGIN_URL, { choice: true });
        afterClick = (): void => { current = view(PASSCODE_URL, { choice: true }); };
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

    // A human check beside a stop the walk makes as unrecognized turns that stop into one needing a person, naming the check, and beside a stop the walk
    // makes as needing a person it leaves that stop's own evidence and ask.
    { clicks: ["submit"], end: "needsPerson", evidence: "a human check on auth.stub-login.test/login", name: "a human check drawn after the submit click",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, humanCheck: true }); };
      } },
    { clicks: [], end: "needsPerson", evidence: "a human check on auth.stub-login.test/login", name: "a submit never enabled beside a human check",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => { current = view(LOGIN_URL, { ...LOGIN_GREYED.reading, humanCheck: true }); } },
    { ask: "oneTimeCode", clicks: ["submit"], end: "needsPerson", evidence: "a page its provider declares as needing a person on auth.stub-login.test/passcode",
      name: "a declared ask page beside a human check keeps its own evidence and ask", runMs: 2000, setup: (): void => {

        signIn = declaringCodePage();
        current = LOGIN_FILLED;
        afterClick = (): void => { current = view(PASSCODE_URL, { humanCheck: true }); };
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
      setup: (): void => { afterClick = (): void => { current = view(GUIDE_URL + "/signin", { entry: true }); }; } },
    { clicks: ["close"], end: "unrecognized", evidence: "a second popup at the same address on www.stub-login.test/guide",
      name: "a popup back at the address its close was clicked on", runMs: 3000, setup: (): void => {

        current = view(GUIDE_URL, { close: true });
        afterClick = (): void => {

          current = view(GUIDE_URL);
          clock.schedule(() => { current = view(GUIDE_URL, { close: true }); }, 1000);
        };
      } },
    { clicks: [ "close", "entry", "close" ], end: "unrecognized", evidence: "a second popup at the same address on www.stub-login.test/guide",
      name: "a popup back at an address the attempt closed one on before closing one at another", runMs: 3000, setup: (): void => {

        current = view(GUIDE_URL, { close: true, entry: true });
        afterClick = (target): void => {

          if(target === "entry") {

            current = view(LOGIN_URL, { close: true });

            return;
          }

          // The first close leaves the guide's marker, and the close on the login page leads back to the guide under its popup.
          current = (attemptPage().clicks.length === 1) ? GUIDE_SIGNED_OUT : view(GUIDE_URL, { close: true, entry: true });
        };
      } },
    { clicks: [], end: "unrecognized", evidence: "its popup's close control never took a click", name: "a popup's close control always covered",
      runMs: PAGE_WAIT_MS + 2000, setup: (): void => { current = view(GUIDE_URL, { close: true }, true); } },
    { clicks: ["choice"], end: "unrecognized", evidence: "a second sign-in choice on auth.stub-login.test/password", name: "a second sign-in choice", runMs: 3000,
      setup: (): void => {

        current = view(LOGIN_URL, { choice: true });
        afterClick = (): void => {

          current = view(PASSWORD_URL);
          clock.schedule(() => { current = view(PASSWORD_URL, { choice: true }); }, 1000);
        };
      } },
    { clicks: ["choice"], end: "unrecognized", evidence: "its sign-in choice still showing 20s after its click on auth.stub-login.test/password",
      name: "a sign-in choice still showing at a moved address a page wait after its click", runMs: PAGE_WAIT_MS + 2000, setup: (): void => {

        current = view(LOGIN_URL, { choice: true });
        afterClick = (): void => { current = view(PASSWORD_URL, { choice: true }); };
      } },
    { clicks: ["choice"], end: "unrecognized", evidence: "its sign-in choice still showing 20s after its click on auth.stub-login.test/login",
      name: "a sign-in choice still showing at the address of its click a page wait later", runMs: PAGE_WAIT_MS + 2000,
      setup: (): void => { current = view(LOGIN_URL, { choice: true }); } }
  ];

  for(const stop of stopCases) {

    test("an attempt meeting " + stop.name + " ends " + stop.end + " with one warning and one stop observer call, leaves the entry its stop reads, and asks for " +
      "no check and arms nothing", async (t) => {

      const { warn } = mockLog(t);

      stop.setup();

      await markAndLoad();

      // The store's clock moves past the mark that armed the attempt, short of its flush debounce, so an entry the stop writes reads apart from that mark.
      healthClock.advance(1000);

      await runFor(stop.runMs);

      assert.deepEqual(getSignInState(RECORD), (stop.ask === undefined) ? { status: "needsLogin", timestamp: START } :
        { ask: stop.ask, status: "needsLogin", timestamp: START + 1000 }, "the entry holds the ask page's verdict, or the mark that armed the attempt");
      assert.equal(clock.pending, 0, "no attempt stands armed");
      assert.equal(getLoginAttemptEnd(signIn), stop.end, "the record took the stop");
      assert.ok(stopEvidence(warn).includes(stop.evidence), "the warning's evidence names what the attempt saw: " + stopEvidence(warn));
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(attemptPage().clicks, stop.clicks, "the attempt took only the clicks the stop allows");
      assert.equal(attemptPage().inPageClicks, 0, "no click ever went in through the page");
      assert.notEqual(attemptPage().closedAt, null, "the page closed");
    });
  }

  test("a human check on a page that goes on stops nothing, and the attempt ends submitted, asking for one check", async () => {

    // The check shows before the submit click and after it, and the page then moves on signed in, so the walk's waits read past it.
    current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, humanCheck: true });
    afterClick = (): void => { clock.schedule(() => { current = SIGNED_IN; }, 2000); };

    await markAndLoad();
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click");
    assertSubmitted();
  });

  test("a human check gone before the lapse leaves the stop unrecognized, with the evidence it names without one", async (t) => {

    const { warn } = mockLog(t);
    let checkReads = 0;

    // The first read after the submit click shows the check, and every read after it shows the form as the click left it.
    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, humanCheck: true });
      readAnswered = (): void => {

        checkReads += current.reading.humanCheck ? 1 : 0;
        current = LOGIN_FILLED;
      };
    };

    await markAndLoad();
    await runFor(PAGE_WAIT_MS + 2000);

    assert.equal(checkReads, 1, "precondition: one read after the click showed the check");
    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click");
    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the stop");
    assert.equal(stopEvidence(warn), "no change within 20s of the click on its submit control on auth.stub-login.test/login", "the evidence names no check");
  });

  test("the limit before a password submit beside a human check ends the attempt needing a person, naming the check, and writes no ask", async (t) => {

    const { warn } = mockLog(t);

    // The ask of Chrome never settles, so the limit closes the page before any password submit, with the read before the ask showing the check.
    current = view(LOGIN_URL, { ...LOGIN_EMPTY.reading, humanCheck: true });
    askAnswer = async (): Promise<SavedLoginAnswer> => Promise.withResolvers<SavedLoginAnswer>().promise;

    const firedAt = await markAndLoad();

    // The store's clock moves past the mark that armed the attempt, so an entry the stop wrote would read apart from that mark.
    healthClock.advance(1000);

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.equal(askCalls.length, 1, "precondition: the ask ran once and never answered");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the limit closed the page");
    assert.deepEqual(attemptPage().clicks, [], "no password submit");
    assert.equal(getLoginAttemptEnd(signIn), "needsPerson", "the record took the stop");
    assert.equal(stopEvidence(warn), "a human check on auth.stub-login.test/login", "the evidence names the check and the page the limit ran out on");
    assert.deepEqual(getSignInState(RECORD), { status: "needsLogin", timestamp: START }, "the entry holds the mark that armed the attempt, carrying no ask");
    assert.equal(stopCalls, 1, "the stop observer was told once");
    assert.deepEqual(checkRequests, [], "no check was requested");
  });

  test("the limit after a password submit beside a human check ends the attempt submitted, asking for one check and writing no stop", async (t) => {

    const { warn } = mockLog(t);

    // The start page's load runs long, so the submit lands late, the check shows from the click on, and the limit closes the page during the change wait.
    loadHold = async (): Promise<void> => clock.delay(45000);
    current = LOGIN_FILLED;
    afterClick = (): void => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, humanCheck: true }); };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the password was submitted");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the limit closed the page");
    assertSubmitted();
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });

  // The page a dialog or a popup before the password submit comes on, with the rest of its row's title: the guide alone, and the guide beside a human check,
  // where the stop stays the event's own, since the event is what ended the attempt.
  const interruptedPages: readonly (readonly [ string, View ])[] = [

    [ "on the attempt's page is answered and stops the attempt as unrecognized", view(GUIDE_URL) ],
    [ "beside a human check is answered and stops the attempt as unrecognized", view(GUIDE_URL, { humanCheck: true }) ]
  ];

  for(const event of [ "dialog", "popup" ] as const) {

    for(const [ title, start ] of interruptedPages) {

      test("a " + event + " " + title, async (t) => {

        const { warn } = mockLog(t);
        let answered = 0;
        const answer = async (): Promise<void> => { answered++; };

        current = start;

        const firedAt = await markAndLoad();

        await runFor(1000);

        emitOnPage(event, (event === "dialog") ? { dismiss: answer } : { close: answer });

        await runFor(1000);

        assert.equal(answered, 1, "the " + event + " was " + ((event === "dialog") ? "dismissed" : "closed"));
        assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the stop");
        assert.ok(stopEvidence(warn).startsWith("a " + event + " on www.stub-login.test/guide"), "the evidence names the " + event);
        assert.equal(stopCalls, 1, "the stop observer was told once");
        assert.equal(attemptPage().closedAt, firedAt + 1000, "the page closed as the " + event + " came");
      });
    }
  }

  // The debug line a submitted end logs when a dialog, a popup, its page closing or its browser going away after the password submit ended it.
  const INTERRUPTED_LINE = "The automatic login of %s was interrupted after its password submit by %s. Its login check follows.";

  for(const event of [ "dialog", "popup" ] as const) {

    test("a " + event + " on the attempt's page after its password submit is answered and ends the attempt submitted, asking for one check and writing no stop",
      async (t) => {

        const { debug, warn } = mockLog(t);
        let answered = 0;
        const answer = async (): Promise<void> => { answered++; };

        // The submit greys out with its fields still filled, which is no change, so the walk is in its change wait as the event comes.
        current = LOGIN_FILLED;
        afterClick = (): void => { current = LOGIN_GREYED; };

        await markAndLoad();
        await runFor(1000);

        assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
        assert.equal(attemptPage().closedAt, null, "precondition: the walk waits on the page");

        const interruptedAt = clock.now();

        emitOnPage(event, (event === "dialog") ? { dismiss: answer } : { close: answer });

        await runFor(1000);

        assert.equal(answered, 1, "the " + event + " was " + ((event === "dialog") ? "dismissed" : "closed"));
        assert.equal(attemptPage().closedAt, interruptedAt, "the page closed as the " + event + " came");
        assertSubmitted();
        assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
        assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).endsWith("login check follows.")),
          [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "a " + event + " on auth.stub-login.test/login" ]],
          "the submitted end's one line names the " + event + " and the page it came on");
      });
  }

  test("on a record declaring no answer, a page closed after the password submit and before the read after it ends the attempt submitted, carrying its page " +
    "closing, with no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    // The page closes as the submit's click answers, as a person closing the tab or a relaunch closes it, raising no dialog or popup.
    current = LOGIN_FILLED;
    afterClick = (): void => { void attemptPage().page.close(); };

    await markAndLoad();
    await runFor(1000);

    assert.equal(signIn.settled, undefined, "precondition: the record declares no answer");
    assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
    assertSubmitted();
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).endsWith("login check follows.")),
      [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "its page closing" ]], "the submitted end's one line names its page closing");
  });

  test("a page closed before the password submit, with no dialog or popup, ends the attempt failed, its record standing, with no check", async (t) => {

    const { warn } = mockLog(t);

    // The walk reads a guide showing nothing it recognizes, so no password has gone in as the page closes, as a person closing the tab or a relaunch closes it.
    current = view(GUIDE_URL);

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, [], "precondition: no password was submitted");
    assert.equal(attemptPage().closedAt, null, "precondition: the walk reads on");

    void attemptPage().page.close();
    await runFor(1000);

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
    assert.deepEqual(checkRequests, [], "no check was asked");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [[ FAILED_WARN, "Stub Login", formatError(new Error("Protocol error (Runtime.callFunctionOn): Target closed.")) ]],
      "the failure's warning names the closed page");
  });

  for(const submitted of [ false, true ]) {

    test("a browser gone while the walk reads " + (submitted ? "after" : "before") + " the password submit, its reads rejecting as a detached frame, ends the " +
      "attempt " + (submitted ? "submitted within a read cadence, carrying its browser going away" : "failed within a read cadence, with no check"), async (t) => {

      const { debug, warn } = mockLog(t);

      // Before the password submit the walk reads a guide showing nothing it recognizes, and after it the submit greys out, which is no change, so the walk
      // reads on in its wait as the browser goes away, the page still reading open.
      current = submitted ? LOGIN_FILLED : view(GUIDE_URL);
      afterClick = (): void => { current = LOGIN_GREYED; };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, submitted ? ["submit"] : [], "precondition: the password was submitted or not");
      assert.equal(attemptPage().closedAt, null, "precondition: the walk reads on");

      const goneAt = clock.now();

      attemptPage().setBrowserConnected(false);
      await runFor(1000);

      assert.ok(((attemptPage().closedAt ?? Infinity) - goneAt) <= READ_CADENCE_MS, "the attempt ended within one read cadence");

      if(submitted) {

        assertSubmitted();
        assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
        assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).endsWith("login check follows.")),
          [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "its browser going away" ]], "the submitted end's one line names its browser going away");

        return;
      }

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.deepEqual(checkRequests, [], "no check was asked");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(linesOf(warn), [[ FAILED_WARN, "Stub Login", formatError(new Error("Attempted to use detached Frame 'main'.")) ]],
        "the failure's warning names the detached frame");
    });
  }

  test("a rejection after the password submit that is no page's death, its page open on a connected browser, ends the attempt failed with the failure's warning",
    async (t) => {

      const { warn } = mockLog(t);

      // The read after the submit rejects with an error no page's death raises, while the page reads open and its browser reads connected.
      current = LOGIN_FILLED;
      afterClick = (): void => {

        current = LOGIN_GREYED;
        readInterruptions = [new Error("The page double failed its read.")];
      };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.deepEqual(checkRequests, [], "no check was asked");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(linesOf(warn), [[ FAILED_WARN, "Stub Login", formatError(new Error("The page double failed its read.")) ]], "the failure's warning alone");
    });

  test("the stop during the change wait after the password submit ends the attempt stopped, with no check and the stopped line", async (t) => {

    const { debug, warn } = mockLog(t);

    current = LOGIN_FILLED;
    afterClick = (): void => { current = LOGIN_GREYED; };

    await markAndLoad();
    await runFor(1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
    assert.equal(attemptPage().closedAt, null, "precondition: the walk waits on the page");

    stopAutomaticLogin();
    await runFor(1000);

    assert.notEqual(attemptPage().closedAt, null, "the stop closed the page");
    assert.deepEqual(checkRequests, [], "no check was asked");
    assert.equal(carryRequests, 0, "no cookie carry was asked");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === "The automatic login of %s was stopped."),
      [[ "browser:automaticLogin", "The automatic login of %s was stopped.", "Stub Login" ]], "the attempt ended as stopped");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });

  test("the attempt's time closing the page during the change wait after the password submit ends the attempt on the plain submitted line, with no interruption",
    async (t) => {

      const { debug } = mockLog(t);

      // The start page's load runs long, so the submit lands late and the limit closes the page during the change wait.
      loadHold = async (): Promise<void> => clock.delay(45000);
      current = LOGIN_FILLED;
      afterClick = (): void => { current = LOGIN_GREYED; };

      const firedAt = await markAndLoad();

      await runFor(ATTEMPT_DEADLINE_MS + 1000);

      assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
      assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the limit closed the page");
      assertSubmitted();
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).endsWith("login check follows.")),
        [[ "browser:automaticLogin", SUBMITTED_LINE, "Stub Login" ]], "the plain submitted line alone");
    });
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

  test("a password field drawn while a disabled email submit is retried hands the page back, and the new form is asked for before its one submit", async () => {

    let submittedAt = 0;

    current = EMAIL_GREYED;
    afterClick = (): void => {

      submittedAt = clock.now();
      current = SIGNED_IN;
    };

    // A second into the attempt the page draws an empty password field beside the filled email field, and its submit comes enabled, as a page that asks for
    // the password on the email step's own address does.
    clock.schedule(() => { current = view(LOGIN_URL, { password: { filled: false }, submit: { enabled: true }, username: { filled: true } }); }, ARM_DELAY_MS + 1000);

    await markAndLoad();
    await runFor(FILL_WAIT_MS + 4000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit, on the form the ask filled, and none while the email submit stayed disabled");
    assert.equal(askCalls.length, 1, "the new form was asked for once");
    assert.deepEqual(firstOf(askCalls, "the ask's call").fields, { password: LOGIN_TAG_SELECTORS.password, username: LOGIN_TAG_SELECTORS.username },
      "with the tag selector of each field the new form shows");
    assert.ok(firstOf(askCalls, "the ask's call").at < submittedAt, "the ask came before the submit");
    assertSubmitted();
  });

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

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop while the page wait runs");

    await runFor(2000);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop once the form had shown for the page wait");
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

describe("automatic login - a page still loading", () => {

  for(const end of [ "requestfinished", "requestfailed" ] as const) {

    test("a page showing nothing while a script of its own site loads for 30s stops 20s after the script's " + end + ", never at 20s", async (t) => {

      const { warn } = mockLog(t);

      current = view(GUIDE_URL);

      const firedAt = await markAndLoad();
      const script = pageRequest();

      emitOnPage("request", script);

      await runFor(PAGE_WAIT_MS + 1000);

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop at the page wait counted from the wait's start");

      await runFor(30000 - (PAGE_WAIT_MS + 1000));
      emitOnPage(end, script);

      const leftAt = clock.now();

      await runFor(PAGE_WAIT_MS - 1000);

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop while the page has been quiet for less than the page wait");

      await runFor(2000);

      assert.equal(leftAt, firedAt + 30000, "the script left 30s after the fire");
      assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop once the page had been quiet for the page wait");
      assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "the stop's words, unchanged");
      assert.ok((attemptPage().closedAt ?? 0) >= (leftAt + PAGE_WAIT_MS), "the page closed no sooner than the page wait after the script left");
    });
  }

  const unheld: readonly (readonly [ string, () => HTTPRequest ])[] = [

    [ "a beacon of the service's own site", (): HTTPRequest => pageRequest({ resourceType: "image", url: "https://metrics." + DOMAIN + "/beacon" }) ],
    [ "a script of another site", (): HTTPRequest => pageRequest({ url: "https://assets.tags.test/launch.js" }) ],
    [ "a script of the service's own site no frame started", (): HTTPRequest => makePageRequest({ resourceType: "script", url: SCRIPT_URL }) ]
  ];

  for(const [ name, request ] of unheld) {

    test("a page showing nothing beside " + name + " that never answers stops at the page wait, as a page loading nothing does", async (t) => {

      const { warn } = mockLog(t);

      current = view(GUIDE_URL);

      const firedAt = await markAndLoad();

      emitOnPage("request", request());

      await runFor(PAGE_WAIT_MS + 1000);

      assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop at the page wait");
      assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "the stop's words");
      assert.ok((attemptPage().closedAt ?? Infinity) <= (firedAt + PAGE_WAIT_MS + 1000), "the page closed at the page wait");
    });
  }

  // The page wait is a difference of the clock's monotonic readings, so a step of the time of day once the attempt has fired moves its stop neither way.
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a page showing nothing stops at the page wait and not before it when the time of day steps " + direction + " an hour", async (t) => {

      const { warn } = mockLog(t);

      current = view(GUIDE_URL);

      await markAndLoad();
      clock.stepWall(stepMs);
      await runFor(PAGE_WAIT_MS - 1000);

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop a second short of the page wait");

      await runFor(2000);

      assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop at the page wait");
      assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "the stop's words");
    });
  }

  test("a child frame's document of the service's own site leaves the page's loading as its frame detaches, the page stopping 20s after", async (t) => {

    const { warn } = mockLog(t);
    const frame = { name: "a child frame" };

    current = view(GUIDE_URL);

    await markAndLoad();

    emitOnPage("request", makePageRequest({ frame, navigation: true, resourceType: "document", url: "https://auth." + DOMAIN + "/silent" }));

    await runFor(10000);
    emitOnPage("framedetached", frame);

    const detachedAt = clock.now();

    await runFor(PAGE_WAIT_MS - 1000);

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop while the page has been quiet for less than the page wait");

    await runFor(2000);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop once the page had been quiet for the page wait");
    assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "the stop's words");
    assert.ok((attemptPage().closedAt ?? 0) >= (detachedAt + PAGE_WAIT_MS), "the page closed no sooner than the page wait after the detach");
  });

  test("a main-frame navigation redirected hop by hop reads as one stretch of loading, the page stopping 20s after its last hop finishes", async (t) => {

    const { warn } = mockLog(t);

    current = view(GUIDE_URL);

    await markAndLoad();

    // A redirect finishes its request as it raises the next, so each hop is a finished request and a new one in the same instant.
    let hop = pageRequest({ navigation: true, resourceType: "document", url: LOGIN_URL });

    emitOnPage("request", hop);

    for(const next of [ PASSWORD_URL, PASSCODE_URL ]) {

      // eslint-disable-next-line no-await-in-loop -- Each hop lands a while after the one before it.
      await runFor(10000);
      emitOnPage("requestfinished", hop);
      hop = pageRequest({ navigation: true, resourceType: "document", url: next });
      emitOnPage("request", hop);
    }

    await runFor(10000);
    emitOnPage("requestfinished", hop);

    const lastAt = clock.now();

    await runFor(PAGE_WAIT_MS - 1000);

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop while the page has been quiet for less than the page wait");

    await runFor(2000);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the stop once the page had been quiet for the page wait after its last hop");
    assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "the stop's words");
    assert.ok((attemptPage().closedAt ?? 0) >= (lastAt + PAGE_WAIT_MS), "the page closed no sooner than the page wait after its last hop");
  });

  test("a submit control drawn 25s in while a script loads is clicked, and the attempt ends submitted", async () => {

    current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, submit: null });
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();

    const script = pageRequest();

    emitOnPage("request", script);

    await runFor(25000);

    current = LOGIN_FILLED;
    emitOnPage("requestfinished", script);

    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the submit, once it was drawn");
    assertSubmitted();
  });

  test("a click whose next document is in flight for 25s is judged once that document shows, not stopped", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      const navigation = pageRequest({ navigation: true, resourceType: "document", url: HOME_URL });

      emitOnPage("request", navigation);
      clock.schedule(() => {

        current = SIGNED_IN;
        emitOnPage("requestfinished", navigation);
      }, 25000);
    };

    await markAndLoad();
    await runFor(27000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit click");
    assertSubmitted();
  });

  test("an email-only form still showing after its submit while a script loads for 25s goes on to the password step drawn at the script's end", async () => {

    current = EMAIL_FILLED;
    afterClick = (): void => {

      if(attemptPage().clicks.length > 1) {

        current = SIGNED_IN;

        return;
      }

      const script = pageRequest();

      current = EMAIL_EMPTY;
      emitOnPage("request", script);
      clock.schedule(() => {

        current = view(PASSWORD_URL, { password: { filled: true }, submit: { enabled: true } });
        emitOnPage("requestfinished", script);
      }, 25000);
    };

    await markAndLoad();
    await runFor(28000);

    assert.deepEqual(attemptPage().clicks, [ "submit", "submit" ], "the email submit, and the password submit once the password step showed");
    assertSubmitted();
  });

  test("the tracker's request, finished, failed and frame-detached listeners stand during the attempt and none remains after it", async () => {

    const events = [ "framedetached", "request", "requestfailed", "requestfinished" ];
    const standing = (): string[] => attemptPage().listeners.map(({ event }) => event).filter((event) => events.includes(event)).toSorted();

    // The page shows nothing at first, so the attempt is still waiting on it when the row reads its listeners, and then shows a form Chrome filled.
    current = view(GUIDE_URL);
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();

    assert.deepEqual(standing(), events, "each listener stands while the attempt runs");

    current = LOGIN_FILLED;

    await runFor(2000);

    assert.notEqual(attemptPage().closedAt, null, "the attempt ended");
    assert.deepEqual(standing(), [], "no listener remains");
    assertSubmitted();
  });

  test("the stop landing as a read past the page wait is answered ends the attempt as stopped, never on the page wait's lapse", async (t) => {

    const { debug, warn } = mockLog(t);

    current = view(GUIDE_URL);

    const firedAt = await markAndLoad();

    // Puppeteer's page answers its address until its target is gone, so a read answered as the stop closes the page resolves, and the walk's next turn
    // finds the stop beside the page wait's lapse.
    Object.defineProperty(attemptPage().page, "url", { configurable: true, value: (): string => current.url });

    readAnswered = (): void => {

      if(clock.now() >= (firedAt + PAGE_WAIT_MS)) {

        readAnswered = (): void => { /* The stop lands once. */ };
        stopAutomaticLogin();
      }
    };

    await runFor(PAGE_WAIT_MS + 2000);

    assert.ok((attemptPage().closedAt ?? 0) >= (firedAt + PAGE_WAIT_MS), "the stop closed the page past the page wait");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === "The automatic login of %s was stopped."),
      [[ "browser:automaticLogin", "The automatic login of %s was stopped.", "Stub Login" ]], "the attempt ended as stopped");
    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no end was written");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });
});

/**
 * Makes the attempt's start page end its load with a script of the service's own site still in flight, so the walk's first read finds the page still loading,
 * and answers a reader of that script for the row to finish.
 * @returns The reader of the script the load raised.
 */
function loadWithScriptInFlight(): () => HTTPRequest {

  const raised: { script?: HTTPRequest } = {};

  loadHold = async (): Promise<void> => {

    raised.script = pageRequest();
    emitOnPage("request", raised.script);
  };

  return (): HTTPRequest => {

    assert.ok(raised.script, "the load raised its script");

    return raised.script;
  };
}

// The debug line the password submit logs for a keep-signed-in box the sign-in record declares and no read found.
const NEVER_SHOWN_LINE = "The keep-signed-in box %s declares never showed on %s, so the login goes on without it.";

describe("automatic login - a form read once its page has settled", () => {

  test("a form read while a script loads is not acted on, and its keep-signed-in box drawn as the script leaves is ticked before the submit", async () => {

    // The box draws after the form's fields, so acting on the first read would click the submit alone.
    signIn = makeRecord("chromeFill", { steps: { remember: "#remember" } });
    current = LOGIN_FILLED;
    afterClick = (target): void => { current = (target === "remember") ? LOGIN_REMEMBER_TICKED : SIGNED_IN; };

    const script = loadWithScriptInFlight();

    await markAndLoad();
    await runFor(5000);

    assert.deepEqual(attemptPage().clicks, [], "nothing was clicked while the script loaded");

    current = LOGIN_REMEMBER;
    emitOnPage("requestfinished", script());

    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "remember", "submit" ], "the box drawn as the script left took its tick, and then the submit");
    assertSubmitted();
  });

  test("a half-drawn read showing another input while a script loads stops nothing, and the login field drawn at the script's end takes the submit", async () => {

    // A login field whose attributes have not drawn yet reads as another input.
    current = view(LOGIN_URL, { other: true });
    afterClick = (): void => { current = SIGNED_IN; };

    const script = loadWithScriptInFlight();

    await markAndLoad();
    await runFor(5000);

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop while the script loaded");
    assert.equal(stopCalls, 0, "and no stop was told");

    current = LOGIN_FILLED;
    emitOnPage("requestfinished", script());

    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the login form drawn at the script's end took the submit");
    assertSubmitted();
  });

  test("a read within one read cadence of the last request's end is read again, and the next read is acted on", async () => {

    let readsAtClick = 0;

    current = LOGIN_FILLED;
    afterClick = (): void => {

      readsAtClick = readArgs.length;
      current = SIGNED_IN;
    };

    const script = loadWithScriptInFlight();

    await markAndLoad();

    // The reads fall on the read cadence from the fire, so a script leaving 100ms after a read puts the next read within one read cadence of the leave.
    await runFor(2100);

    emitOnPage("requestfinished", script());

    const readsAtLeave = readArgs.length;

    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one submit");
    assert.equal(readsAtClick - readsAtLeave, 2, "the read within a read cadence of the leave was unsettled, and the read after it settled");
    assertSubmitted();
  });

  test("an entry marker read while a script loads takes its click at once, and the login form it leads to waits for the script", async () => {

    afterClick = (target): void => { current = (target === "entry") ? LOGIN_FILLED : SIGNED_IN; };

    const script = loadWithScriptInFlight();

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, ["entry"], "the entry marker took its click, and the form after it none while the script loaded");

    emitOnPage("requestfinished", script());

    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the form took its submit once the script left");
    assertSubmitted();
  });

  test("on a page whose scripts never quiet, a login form is filled and submitted a page wait after it first showed, never too slow", async () => {

    const clickedAt: number[] = [];

    current = LOGIN_FILLED;
    afterClick = (): void => {

      clickedAt.push(clock.now());
      current = SIGNED_IN;
    };

    // The script the load raises never answers.
    loadWithScriptInFlight();

    const firedAt = await markAndLoad();

    await runFor(PAGE_WAIT_MS - 1000);

    assert.deepEqual(attemptPage().clicks, [], "nothing was clicked inside the page wait");

    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the form took its submit");
    assert.ok(firstOf(clickedAt, "the submit's instant") >= (firedAt + PAGE_WAIT_MS), "a page wait after the form first showed");
    assertSubmitted();
  });

  test("on a page whose scripts never quiet, another input stops the attempt as needing a person a page wait after it first showed, never too slow",
    async (t) => {

      const { warn } = mockLog(t);

      current = view(LOGIN_URL, { other: true });

      // The script the load raises never answers.
      loadWithScriptInFlight();

      const firedAt = await markAndLoad();

      await runFor(PAGE_WAIT_MS - 1000);

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop inside the page wait");

      await runFor(2000);

      assert.equal(getLoginAttemptEnd(signIn), "needsPerson", "the record took the stop");
      assert.equal(stopEvidence(warn), "an input that is no login field on auth.stub-login.test/login", "in the stop's own words");
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.ok((attemptPage().closedAt ?? 0) >= (firedAt + PAGE_WAIT_MS), "a page wait after the input first showed");
      assert.ok((attemptPage().closedAt ?? Infinity) < (firedAt + ATTEMPT_DEADLINE_MS), "well inside the attempt's limit");
    });

  // A keep-signed-in box at the password submit: whether the record declares one, the page or pages the walk submits, the clicks they take, and the line the
  // password submit logs, naming the page it was clicked on.
  const boxes: readonly { readonly clicks: readonly string[]; readonly declared: boolean; readonly lines: readonly string[]; readonly name: string;
    readonly pages: readonly View[]; }[] = [

    { clicks: ["submit"], declared: true, lines: ["auth.stub-login.test/login"], name: "a declared box never drawn logs its line once at the password submit",
      pages: [LOGIN_FILLED] },
    { clicks: [ "submit", "submit" ], declared: true, lines: ["auth.stub-login.test/password"],
      name: "an email page and then a password page drawing no declared box log the line once, at the password submit",
      pages: [ EMAIL_FILLED, view(PASSWORD_URL, { password: { filled: true }, submit: { enabled: true } }) ] },
    { clicks: [ "remember", "submit" ], declared: true, lines: [], name: "a declared box drawn and ticked logs none", pages: [LOGIN_REMEMBER] },
    { clicks: [ "submit", "remember", "submit" ], declared: true, lines: [], name: "an email page and then a password page drawing the declared box log none",
      pages: [ EMAIL_FILLED, view(PASSWORD_URL, { password: { filled: true }, remember: { checked: false }, submit: { enabled: true } }) ] },
    { clicks: [ "remember", "submit", "submit" ], declared: true, lines: [],
      name: "a declared box drawn on the email page and not on the password page logs none, a read having found it",
      pages: [ view(LOGIN_URL, { ...EMAIL_FILLED.reading, remember: { checked: false } }),
        view(PASSWORD_URL, { password: { filled: true }, submit: { enabled: true } }) ] },
    { clicks: ["submit"], declared: false, lines: [], name: "a login form with no declared box logs none", pages: [LOGIN_FILLED] }
  ];

  for(const box of boxes) {

    test(box.name, async (t) => {

      const { debug } = mockLog(t);
      let submits = 0;

      signIn = makeRecord("chromeFill", box.declared ? { steps: { remember: "#remember" } } : {});
      current = firstOf(box.pages, "the first page");
      afterClick = (target): void => {

        if(target === "remember") {

          current = view(current.url, { ...current.reading, remember: { checked: true } });

          return;
        }

        submits++;
        current = box.pages[submits] ?? SIGNED_IN;
      };

      await markAndLoad();
      await runFor(3000);

      assert.deepEqual(attemptPage().clicks, box.clicks, "the clicks the pages take");
      assert.deepEqual(linesOf(debug).filter((line) => line[1] === NEVER_SHOWN_LINE),
        box.lines.map((address) => [ "browser:automaticLogin", NEVER_SHOWN_LINE, "Stub Login", address ]), "the line the password submit logs");
      assertSubmitted();
    });
  }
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

describe("automatic login - a popup's close and a sign-in choice", () => {

  // The pages of a sign-in that asks for the email, then offers a choice between an emailed link and the password, and then asks for the password.
  const ENTER_EMAIL_URL = "https://www." + DOMAIN + "/identity/login/enter-email";
  const PASSWORDLESS_URL = "https://www." + DOMAIN + "/identity/login/passwordless";
  const ENTER_PASSWORD_URL = "https://www." + DOMAIN + "/identity/login/enter-password";

  /**
   * Starts the attempt's page on a view and leaves, after each click, the page the row names for the control the click landed on, the page staying as it is
   * after a click the row names none for.
   * @param start - The page the attempt starts on.
   * @param pages - The page each click leaves, by the control it landed on.
   */
  const clickThrough = (start: View, pages: Readonly<Record<string, View>>): void => {

    current = start;
    afterClick = (target): void => { current = pages[target] ?? current; };
  };

  test("a popup over a terms prompt and a sign-in choice is closed first, the prompt agreed to next and the choice taken last, before one submit", async () => {

    clickThrough(view(GUIDE_URL, { agree: true, choice: true, close: true }), { agree: view(GUIDE_URL, { choice: true }), choice: LOGIN_FILLED,
      close: view(GUIDE_URL, { agree: true, choice: true }), submit: SIGNED_IN });

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "close", "agree", "choice", "submit" ], "the close, then the agreement, then the choice, then one submit");
    assertSubmitted();
  });

  test("a popup that comes over the sign-in choice while its click waits hands the page back, takes the close, and the choice its click", async () => {

    // The choice is covered at first, so its click waits, and a second in the popup comes over it.
    clickThrough(view(PASSWORDLESS_URL, { choice: true }, true), { choice: LOGIN_FILLED, close: view(PASSWORDLESS_URL, { choice: true }), submit: SIGNED_IN });

    await markAndLoad();
    clock.schedule(() => { current = view(PASSWORDLESS_URL, { choice: true, close: true }); }, 1000);
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "close", "choice", "submit" ], "the close, then the choice, then one submit");
    assertSubmitted();
  });

  test("a terms prompt that comes over the sign-in choice while its click waits hands the page back, takes the agreement, and the choice its click", async () => {

    // The choice is covered at first, so its click waits, and a second in the prompt comes over it.
    clickThrough(view(PASSWORDLESS_URL, { choice: true }, true), { agree: view(PASSWORDLESS_URL, { choice: true }), choice: LOGIN_FILLED, submit: SIGNED_IN });

    await markAndLoad();
    clock.schedule(() => { current = view(PASSWORDLESS_URL, { agree: true, choice: true }); }, 1000);
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "agree", "choice", "submit" ], "the agreement, then the choice, then one submit");
    assertSubmitted();
  });

  test("a terms prompt shown alone, with no sign-in marker beside it, takes its agreement, and the walk goes on to the marker it uncovers", async () => {

    clickThrough(view(GUIDE_URL, { agree: true }), { agree: GUIDE_SIGNED_OUT, entry: LOGIN_FILLED, submit: SIGNED_IN });

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "agree", "entry", "submit" ], "the agreement, then the marker, then one submit");
    assertSubmitted();
  });

  test("a popup over a filled login form is closed, and the form takes its one password submit after it", async () => {

    clickThrough(view(LOGIN_URL, { ...LOGIN_FILLED.reading, close: true }), { close: LOGIN_FILLED, submit: SIGNED_IN });

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "close", "submit" ], "the close, then the form's submit, the close never counted as that submit");
    assertSubmitted();
  });

  test("a popup drawn over a login form as Chrome fills it is closed before the form's terms-agreement box is ticked", async () => {

    clickThrough(view(LOGIN_URL, { ...LOGIN_EMPTY.reading, terms: { checked: false } }), { close: LOGIN_TERMS, submit: SIGNED_IN, terms: LOGIN_TERMS_TICKED });

    // Chrome's fill lands a second in, and the popup with it.
    clock.schedule(() => { current = view(LOGIN_URL, { ...LOGIN_TERMS.reading, close: true }); }, ARM_DELAY_MS + 1000);

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "close", "terms", "submit" ], "the close, then the tick, then one submit");
    assert.equal(askCalls.length, 0, "Chrome's own fill asked nothing");
    assertSubmitted();
  });

  test("a popup drawn over a login form with no box as Chrome fills it is closed before the form's one password submit", async () => {

    clickThrough(LOGIN_EMPTY, { close: LOGIN_FILLED, submit: SIGNED_IN });

    // Chrome's fill lands a second in, and the popup with it.
    clock.schedule(() => { current = view(LOGIN_URL, { ...LOGIN_FILLED.reading, close: true }); }, ARM_DELAY_MS + 1000);

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "close", "submit" ], "the close, then one submit, the close never counted as that submit");
    assert.equal(askCalls.length, 0, "Chrome's own fill asked nothing");
    assertSubmitted();
  });

  test("a sign-in that asks for the email and then offers a choice of the password, as Disney+'s does, takes the email submit, the choice and one password " +
    "submit", async () => {

    signIn = makeRecord("askChrome", { steps: { choice: "[data-testid=\"passwordless-login-with-pwd-btn\"]" } });
    current = view(ENTER_EMAIL_URL, EMAIL_EMPTY.reading);
    afterClick = (target): void => {

      if(target === "choice") {

        current = view(ENTER_PASSWORD_URL, { password: { filled: false }, submit: { enabled: true } });

        return;
      }

      current = (current.url === ENTER_EMAIL_URL) ? view(PASSWORDLESS_URL, { choice: true }) : SIGNED_IN;
    };

    await markAndLoad();
    await runFor((2 * FILL_WAIT_MS) + 4000);

    assert.deepEqual(attemptPage().clicks, [ "submit", "choice", "submit" ], "the email submit, the choice on the page with no field, then the password submit");
    assert.deepEqual(askCalls.map(({ fields }) => fields), [ { password: null, username: LOGIN_TAG_SELECTORS.username },
      { password: LOGIN_TAG_SELECTORS.password, username: null } ], "Chrome was asked for the email, and then for the password");
    assertSubmitted();
  });

  test("a sign-in choice still drawn at the password page's address after its click, as Disney+ draws its own for a moment, is waited out, and the " +
    "password page takes its one submit", async () => {

    signIn = makeRecord("askChrome", { steps: { choice: "[data-testid=\"passwordless-login-with-pwd-btn\"]" } });
    current = view(ENTER_EMAIL_URL, EMAIL_EMPTY.reading);
    afterClick = (target): void => {

      // The click moves the route inside the one document at once, and the password field replaces the choice a few read cadences later.
      if(target === "choice") {

        current = view(ENTER_PASSWORD_URL, { choice: true });
        clock.schedule(() => { current = view(ENTER_PASSWORD_URL, { password: { filled: false }, submit: { enabled: true } }); }, 3 * READ_CADENCE_MS);

        return;
      }

      current = (current.url === ENTER_EMAIL_URL) ? view(PASSWORDLESS_URL, { choice: true }) : SIGNED_IN;
    };

    await markAndLoad();
    await runFor((2 * FILL_WAIT_MS) + 4000 + (3 * READ_CADENCE_MS));

    assert.deepEqual(attemptPage().clicks, [ "submit", "choice", "submit" ], "the email submit, the choice once, then the password submit");

    // The helper's sync after the open and in its close, the sync after the load, and one after each navigation the attempt saw, the choice's among them.
    assert.equal(syncs, 6, "the window policy was applied after the load and after each navigation");
    assertSubmitted();
  });

  test("a sign-in choice that gives way to the password field at its own address takes the password page's one submit", async () => {

    clickThrough(view(PASSWORDLESS_URL, { choice: true }), { choice: view(PASSWORDLESS_URL, { password: { filled: true }, submit: { enabled: true } }),
      submit: SIGNED_IN });

    await markAndLoad();
    await runFor(3000);

    assert.deepEqual(attemptPage().clicks, [ "choice", "submit" ], "the choice, then the password page's one submit");
    assertSubmitted();
  });

  test("after the password submit, a popup showing beside a form at a new address hands nothing back, and that form takes its submit", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = (attemptPage().clicks.length > 1) ? SIGNED_IN : view(PASSCODE_URL, { close: true, submit: { enabled: true }, username: { filled: true } });
    };

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "submit", "submit" ], "the password submit, then the new form's submit, and no close");
    assertSubmitted();
  });

  test("a popup drawn on the page an entry click leaves, before the click's navigation lands, is waited past, and the login page takes its submit", async () => {

    afterClick = (target): void => {

      if(target === "submit") {

        current = SIGNED_IN;

        return;
      }

      // The guide draws its popup over the marker just after the click, and the login page lands later, inside the click's change wait.
      if(target === "entry") {

        current = view(GUIDE_URL, { close: true, entry: true });
        clock.schedule(() => { current = LOGIN_FILLED; }, 2000);
      }
    };

    await markAndLoad();
    await runFor(4000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "the entry click, then the login page's submit, the popup on the page left behind unclicked");
    assertSubmitted();
  });

  // Each step that is acted on at once: its name, the control its click lands on, and the reading that shows it alone.
  const atOnce: readonly (readonly [ string, string, Partial<LoginPageReading> ])[] = [

    [ "a popup's close", "close", { close: true } ],
    [ "a sign-in choice", "choice", { choice: true } ]
  ];

  for(const [ name, target, reading ] of atOnce) {

    test("a page still loading that shows " + name + " alone has it clicked at once, as a terms prompt or an entry marker is", async () => {

      current = view(GUIDE_URL, reading);
      afterClick = (clicked): void => { current = (clicked === target) ? LOGIN_FILLED : SIGNED_IN; };

      // The script the load raises never answers, so a form waits a page wait for the page to settle.
      loadWithScriptInFlight();

      await markAndLoad();
      await runFor(2000);

      assert.deepEqual(attemptPage().clicks, [target], "the step took its click while the page was still loading, and the form it led to none yet");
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

      signIn = makeRecord("askChrome");
      current = LOGIN_EMPTY;
      askAnswer = async (): Promise<SavedLoginAnswer> => answer;

      await markAndLoad();
      await runFor(FILL_WAIT_MS + 2000);

      assert.equal(askCalls.length, 1, "the ask ran once");
      assert.deepEqual(attemptPage().clicks, [], "no submit click");
      assert.equal(getLoginAttemptEnd(signIn), "needsPerson", "the record took the stop");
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

      signIn = makeRecord("askChrome");
      current = start;
      askAnswer = async (): Promise<SavedLoginAnswer> => "filled";

      await markAndLoad();
      await runFor(FILL_WAIT_MS + 2000);

      assert.equal(askCalls.length, 1, "the ask ran once");
      assert.deepEqual(attemptPage().clicks, [], "no submit click");
      assert.equal(getLoginAttemptEnd(signIn), "needsPerson", "the record took the stop");
      assert.equal(stopEvidence(warn), "a login field stayed empty after Chrome filled its saved login on auth.stub-login.test/login",
        "the evidence states what the re-read saw");
      assert.equal(linesOf(debug).filter((line) => line[1] === FILL_LINE).length, 0, "the fill line never logged");
      assert.equal(stopCalls, 1, "the stop observer was told once");
      assert.deepEqual(checkRequests, [], "no check was requested");
    });
  }

  test("the ask on an email-only page is handed the username field's tag selector and null for the password field", async () => {

    signIn = makeRecord("askChrome");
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
    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the stop");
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
    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no end was written");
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
    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the stop");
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
      assert.equal(getLoginAttemptEnd(signIn), end, "the record took the stop");
      assert.equal(stopEvidence(warn), evidence, "the evidence names the step or the deadline");
      assert.deepEqual(checkRequests, [], "no check was requested");
    });
  }
});

// The debug line an attempt logs as its limit comes due on a page still loading.
const HOLD_LINE = "The automatic login of %s holds on to its %ds cap, because its login page is still loading.";

// The debug lines a too-slow end's settle logs: one that arms the next try, and one that arms none.
const SLOW_LINE = "The automatic login of %s ended this try: %s, slow try %d in a row. Trying again in %ds.";
const SLOW_UNARMED_LINE = "The automatic login of %s ended this try: %s. No next try is armed.";

// The evidence a too-slow end carries on the guide.
const TOO_SLOW_ON_GUIDE = "its login page was too slow to load, on www.stub-login.test/guide";

// The warning the slow end that reaches the count of slow tries in a row logs, agreeing with the login alert's too-slow line.
const TOO_SLOW_WARN = "PrismCast couldn't finish logging in to %s automatically (%s). PrismCast keeps trying and will try again later.";

// The warning a stop logs, which the stop the slow end at the ceiling writes logs as every stop does.
const STOP_WARN = "PrismCast couldn't finish logging in to %s automatically (%s). Log in to %s from the alert at the top of PrismCast's web page, or from any %s " +
  "channel's login icon in the channel table.";

/**
 * Lands every write so far and reads the attempt record health.json holds for the sign-in record, so a row reads the record's whole shape, its count included.
 * @returns The persisted record, or null when health.json holds none.
 */
async function persistedRecord(): Promise<unknown> {

  await flushHealthStateNow();

  const persisted = JSON.parse(readFileSync(getHealthFilePath(), "utf8")) as { signIns?: Record<string, { attempt?: unknown }> };

  return persisted.signIns?.[RECORD_ID]?.attempt ?? null;
}

describe("automatic login - the limit and the cap", () => {

  test("a script in flight at the limit holds the attempt, one line says so, and a form drawn at 90s is filled and submitted", async (t) => {

    const { debug } = mockLog(t);

    current = view(GUIDE_URL);
    afterClick = (): void => { current = SIGNED_IN; };

    const firedAt = await markAndLoad();
    const script = pageRequest();

    emitOnPage("request", script);
    clock.schedule(() => {

      current = LOGIN_FILLED;
      emitOnPage("requestfinished", script);
    }, 90000);

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.equal(attemptPage().closedAt, null, "the page stands past the limit");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === HOLD_LINE), [[ "browser:automaticLogin", HOLD_LINE, "Stub Login", ATTEMPT_CAP_MS / 1000 ]],
      "one line says the attempt holds on to its cap");

    await runFor(31000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the form drawn at 90s took its submit");
    assert.ok((attemptPage().closedAt ?? Infinity) < (firedAt + ATTEMPT_CAP_MS), "and the attempt ended before its cap");
    assertSubmitted();
  });

  // What keeps a page loading to the cap with nothing drawn: a script of its own site that never answers, or a main frame navigating every 5s.
  const loaders: readonly (readonly [ string, () => Disposable ])[] = [

    [ "a script of its own site that never answers", (): Disposable => {

      emitOnPage("request", pageRequest());

      return { [Symbol.dispose]: (): void => { /* The script never answers. */ } };
    } ],
    [ "a main frame navigating every 5s", (): Disposable => {

      let navigation = pageRequest({ navigation: true, resourceType: "document", url: GUIDE_URL });

      emitOnPage("request", navigation);

      return clock.schedule(() => {

        emitOnPage("requestfinished", navigation);
        navigation = pageRequest({ navigation: true, resourceType: "document", url: GUIDE_URL });
        emitOnPage("request", navigation);
      }, 5000, { repeat: true });
    } ]
  ];

  for(const [ name, load ] of loaders) {

    test("a page drawing nothing beside " + name + " closes at the cap and ends too slow, flagging nobody and arming the next try at the slow retry's delay",
      async (t) => {

        const { debug, warn } = mockLog(t);

        current = view(GUIDE_URL);

        const firedAt = await markAndLoad();

        // The store's clock moves past the mark that armed the attempt, short of its flush debounce, so an entry the end writes reads apart from that mark.
        healthClock.advance(1000);

        const loading = load();

        await runFor(ATTEMPT_CAP_MS + 1000);

        loading[Symbol.dispose]();

        const closedAt = attemptPage().closedAt;

        assert.equal(closedAt, firedAt + ATTEMPT_CAP_MS, "the page closed at the cap, counted from the fire");
        assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 1 }, "the record ended too slow, one slow try in a row");
        assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
        assert.equal(stopCalls, 0, "no stop was told");
        assert.deepEqual(checkRequests, [], "no check was requested");
        assert.deepEqual(getSignInState(RECORD), { status: "needsLogin", timestamp: START }, "the entry holds the mark that armed the attempt");
        assert.deepEqual(linesOf(debug).filter((line) => [ SLOW_LINE, SLOW_UNARMED_LINE ].includes(String(line[1]))),
          [[ "browser:automaticLogin", SLOW_LINE, "Stub Login", TOO_SLOW_ON_GUIDE, 1, SLOW_RETRY_DELAY_MS / 1000 ]], "one line names the end and the next try");
        assert.equal(clock.pending, 1, "the next try stands armed");

        // How long after the close the next try stands: how far off its deadline is on the monotonic timeline, plus how long ago the page stamped its close,
        // which is the wall reading less that stamp.
        const afterClose = ((clock.nextDeadline ?? 0) - clock.monotonic()) - (closedAt - clock.now());

        assert.ok(afterClose >= SLOW_RETRY_DELAY_MS, "the slow retry's delay out from the end");
        assert.ok(afterClose <= (SLOW_RETRY_DELAY_MS + READ_CADENCE_MS), "within the read cadence the walk took to see the close");
      });
  }

  test("a page loading at the limit and quiet from 70s stops in its page wait's own words, at no deadline", async (t) => {

    const { warn } = mockLog(t);

    current = view(GUIDE_URL);

    const firedAt = await markAndLoad();
    const script = pageRequest();

    emitOnPage("request", script);
    clock.schedule(() => { emitOnPage("requestfinished", script); }, 70000);

    await runFor(70000 + PAGE_WAIT_MS + 1000);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the page wait's stop");
    assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "in the page wait's own words");
    assert.ok((attemptPage().closedAt ?? 0) >= (firedAt + 70000 + PAGE_WAIT_MS), "a page wait after the page went quiet");
  });

  test("a password submitted, its field still showing and a navigation in flight at the cap, ends submitted with its check requested", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = LOGIN_EMPTY;
      emitOnPage("request", pageRequest({ navigation: true, resourceType: "document", url: LOGIN_URL }));
    };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_CAP_MS + 1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one password submit");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_CAP_MS, "the cap closed the page while the field still showed");
    assertSubmitted();
  });

  test("a password submitted with a script in flight at the cap ends submitted, never too slow", async () => {

    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = LOGIN_GREYED;
      emitOnPage("request", pageRequest());
    };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_CAP_MS + 1000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "one password submit");
    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_CAP_MS, "the cap closed the page during the change wait");
    assertSubmitted();
  });

  test("a start page whose load gives up at its ceiling while still loading ends too slow, flagging nobody", async (t) => {

    const { warn } = mockLog(t);

    slowStartPage();

    await markAndLoad();
    await settleTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 1 }, "the record ended too slow");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_RETRY_DELAY_MS, "the next try stands armed the slow retry's delay out");
  });

  const failedStarts: readonly (readonly [ string, PageWaitGiveUp, boolean ])[] = [

    [ "gives up at its ceiling with nothing in flight", "ceiling", false ],
    [ "stalls with a script in flight", "stalled", true ]
  ];

  for(const [ name, kind, inFlight ] of failedStarts) {

    test("a start page whose load " + name + " fails, with the warn line and the record standing", async (t) => {

      const { warn } = mockLog(t);

      slowStartPage(kind, inFlight);

      await markAndLoad();
      await settleTry();

      assert.deepEqual(await persistedRecord(), { end: "unfinished" }, "the record stands, unfinished");
      assert.deepEqual(linesOf(warn).map((line) => line[0]), ["The automatic login of %s failed: %s. Its record stands until a login check confirms a login."],
        "one warning names the failure");
      assert.equal(clock.pending, 0, "no next try is armed");
    });
  }

  test("a person's check of the record beside an attempt a page still loading holds to its cap waits past the held-page wait, and reads the page only once " +
    "the attempt's page has closed", async (t) => {

    /* The check runs through the real precaching module on the row's clock, beside the attempt, and reads the channel listed under the record's id on a
     * page of its own that shows the site signed in. The attempt's page declares its cap as its hold, so the check waits through the attempt, where a page
     * declaring none would leave it to lapse at the held-page wait from its request and answer that it could not confirm the login.
     */
    const heard: { readonly at: number; readonly state: LoginCheck["state"] }[] = [];
    const signedIn: SignInPageView = { controls: [["providerIn"]], host: "www." + DOMAIN, loaded: true, marked: false, markedOut: false, path: "/home" };
    const readingPage = { close: async (): Promise<void> => { /* Nothing to close. */ }, evaluate: async (): Promise<SignInPageView> => signedIn,
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute override is not under test here. */ }, goto: async (): Promise<null> => null,
      isClosed: (): boolean => false, off: (): void => { /* No listener is recorded. */ }, on: (): void => { /* No listener is recorded. */ } } as unknown as Page;
    const checkDeps: PrecachingDeps = { ...defaultPrecachingDeps, ...deps, createDiscoveryPage: async (): Promise<Page> => readingPage,
      readListedSubjectChannels: (): ListedSubjectChannels => ({ signIns: new Map([[ RECORD_ID, { name: "Stub Login", url: HOME_URL } ]]), sites: new Map() }) };

    t.after(() => {

      stopPrecaching();
      setLoginCheckObserver(() => { /* No observer between rows. */ });
    });
    setLoginCheckObserver(({ state }) => { heard.push({ at: clock.now(), state }); });

    current = view(GUIDE_URL);

    const firedAt = await markAndLoad();

    emitOnPage("request", pageRequest());
    requestLoginCheck({ service: RECORD_ID, url: GUIDE_URL }, checkDeps);

    await runFor(heldPageWaitMs() + 1000);

    assert.equal(attemptPage().closedAt, null, "precondition: a page still loading holds the attempt past the held-page wait");
    assert.deepEqual(heard.map(({ state }) => state), ["checking"], "the check still waits on the attempt's page, past the held-page wait from its request");

    await runFor(ATTEMPT_CAP_MS - heldPageWaitMs() + 10000);

    const closedAt = attemptPage().closedAt ?? assert.fail("The cap closed the attempt's page.");

    assert.equal(closedAt, firedAt + ATTEMPT_CAP_MS, "precondition: the attempt's page closed at its cap");
    assert.deepEqual(heard.map(({ state }) => state), [ "checking", "confirmed" ], "the check read the page and confirmed the login");
    assert.ok(heard.filter(({ state }) => state !== "checking").every(({ at }) => at >= closedAt), "answering only once the attempt's page had closed");
  });
});

describe("automatic login - too slow and its retries", () => {

  test("the next try's record is plain and unfinished as its load begins, and ending slow it writes a count of 2", async () => {

    slowStartPage();

    await markAndLoad();
    await settleTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 1 }, "precondition: the first try ended too slow");

    const firedAt = await fireNextTry();

    assert.equal(firedAt, START + ARM_DELAY_MS + SLOW_RETRY_DELAY_MS, "the next try fired the slow retry's delay after the first");
    assert.deepEqual(firstOf(loads.slice(1), "the next try's load").recordAtLoad, { end: "unfinished" }, "its record stood plain and unfinished at its load");
    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 2 }, "and ending slow it wrote a count of 2");
  });

  test("the slow try that reaches the count arms the next at the alert retry's delay, and the one after it writes a count of 4", async (t) => {

    mockLog(t);
    slowStartPage();

    await markAndLoad();
    await settleTry();
    await fireNextTry();

    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_RETRY_DELAY_MS, "the second slow try arms the next at the slow retry's delay");

    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_IN_A_ROW }, "the slow try that reaches the count");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_ALERT_RETRY_DELAY_MS, "arms the next at the alert retry's delay");

    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 4 }, "the try after it writes a count of 4");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_ALERT_RETRY_DELAY_MS, "and the next stands armed at the alert retry's delay again");
  });

  test("a mark during an armed retry, and one after the count before the alert retry fires, each arm nothing, and the alert retry runs one try", async (t) => {

    mockLog(t);
    slowStartPage();

    await markAndLoad();
    await settleTry();

    const retryAt = clock.nextDeadline;

    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "the mark during the armed retry armed nothing");
    assert.equal(clock.nextDeadline, retryAt, "and left the retry where it stood");

    await fireNextTry();
    await fireNextTry();

    const alertRetryAt = clock.nextDeadline;

    await step(SLOW_RETRY_DELAY_MS);
    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "the mark before the alert retry fires armed nothing");
    assert.equal(clock.nextDeadline, alertRetryAt, "and left the alert retry where it stood");
    assert.equal(loads.length, SLOW_TRIES_IN_A_ROW, "no try ran between");

    await fireNextTry();

    assert.equal(loads.length, SLOW_TRIES_IN_A_ROW + 1, "the alert retry ran one try");
  });

  test("a stop after slow tries replaces the record whole, with no count", async (t) => {

    mockLog(t);
    slowStartPage();

    await markAndLoad();
    await settleTry();

    loadHold = async (): Promise<void> => { /* The load ends at once. */ };
    current = view(LOGIN_URL, { other: true });

    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "needsPerson" }, "the stop's record carries no count");
  });

  const otherEnds: readonly (readonly [ string, () => void ])[] = [

    [ "submitted", (): void => {

      current = LOGIN_FILLED;
      afterClick = (): void => { current = SIGNED_IN; };
    } ],
    [ "failed", (): void => {

      current = view(GUIDE_URL);
      readInterruptions = [new Error("The page double failed its read.")];
    } ],
    [ "yielded", (): void => { loadHold = async (): Promise<void> => { loginOnScreen = true; }; } ],
    [ "aborted", (): void => { loadHold = async (): Promise<void> => { stopAutomaticLogin(); }; } ]
  ];

  for(const [ name, setup ] of otherEnds) {

    test("a try that ends " + name + " after a slow try leaves a record with no count", async (t) => {

      mockLog(t);
      slowStartPage();

      await markAndLoad();
      await settleTry();

      loadHold = async (): Promise<void> => { /* The load ends at once. */ };
      setup();

      const loaded = loads.length;

      clock.advanceToNext();

      await waitUntil(() => loads.length === (loaded + 1), { description: "the next try's load" });
      await runFor(1000);

      assert.deepEqual(await persistedRecord(), { end: "unfinished" }, "the record stands with no count");
      assert.equal(getLoginAttemptSlowTries(signIn), 0, "and the count is gone");
      assert.equal(clock.pending, 0, "and no next try is armed");
    });
  }

  const drops: readonly (readonly [ string, () => void, string, unknown ])[] = [

    [ "a dismissal", (): void => { clearSignInNeedsLogin(RECORD); }, "its sign-in does not read as needing a login a password can finish",
      { end: "tooSlow", slowTries: 1 } ],
    [ "the setting turned off", (): void => { enabled = new Set<string>(); }, "its automatic login is off", { end: "tooSlow", slowTries: 1 } ],
    [ "a confirmed login check", (): void => {

      markSignInVerified(RECORD);
      clearLoginAttempt(signIn);
    }, "its sign-in does not read as needing a login a password can finish", null ],
    [ "a verified mark", (): void => { markSignInVerified(RECORD); }, "its sign-in does not read as needing a login a password can finish", null ]
  ];

  for(const [ name, act, reason, record ] of drops) {

    test("the retry's fire after " + name + " drops at its gate, its record as that left it", async (t) => {

      const { debug } = mockLog(t);

      slowStartPage();

      await markAndLoad();
      await settleTry();
      act();

      clock.advanceToNext();

      await settle(SETTLE_TURNS);

      assert.equal(loads.length, 1, "the fire opened no page");
      assert.equal(clock.pending, 0, "and dropped the slot");
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping")),
        [[ "browser:automaticLogin", "Skipping the automatic login of %s: %s.", "Stub Login", reason ]], "the drop names its gate");
      assert.deepEqual(await persistedRecord(), record, "the record is as " + name + " left it");
    });
  }

  test("a lapse marked after a verified mark runs the retry's try, which reads no count and ending slow writes one", async () => {

    slowStartPage();

    await markAndLoad();
    await settleTry();

    markSignInVerified(RECORD);

    assert.equal(getLoginAttemptEnd(signIn), null, "precondition: the verified mark lifted the too-slow record");

    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "the lapse's mark armed nothing beside the retry");

    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 1 }, "the try read no count, and ending slow wrote one");
  });

  test("past the count, a fire landing while a login is on screen drops the slot with its record and count kept, and the next mark arms one try", async () => {

    slowStartPage();

    await markAndLoad();
    await settleTry();
    await fireNextTry();
    await fireNextTry();

    loginOnScreen = true;
    clock.advanceToNext();

    await settle(SETTLE_TURNS);

    assert.equal(loads.length, SLOW_TRIES_IN_A_ROW, "the fire opened no page");
    assert.equal(clock.pending, 0, "and dropped the slot");
    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_IN_A_ROW }, "the record and its count are kept");

    loginOnScreen = false;
    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "the next mark armed one try");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), ARM_DELAY_MS, "the arm delay out");

    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_IN_A_ROW + 1 }, "which read the count and ending slow wrote one more");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_ALERT_RETRY_DELAY_MS, "and armed the next at the alert retry's delay");
  });

  test("a slow end during a graceful shutdown writes its count and arms nothing", async (t) => {

    const { debug } = mockLog(t);

    slowStartPage();

    const slowLoad = loadHold;

    loadHold = async (): Promise<void> => {

      shuttingDown = true;
      await slowLoad();
    };

    await markAndLoad();
    await settleTry();

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: 1 }, "the record ended too slow");
    assert.equal(clock.pending, 0, "and no next try is armed");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === SLOW_UNARMED_LINE),
      [[ "browser:automaticLogin", SLOW_UNARMED_LINE, "Stub Login", TOO_SLOW_ON_GUIDE ]], "one line says none is armed");
  });

  test("a try begun a slow try short of the count, its record lifted by a confirmed login check during its load, writes no slow end, arms nothing and warns nothing",
    async (t) => {

      const { warn } = mockLog(t);

      slowStartPage();

      await markAndLoad();
      await settleTry();
      await fireNextTry();

      const release = await holdNextTry();

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "precondition: the try's own record stands plain and unfinished");

      // A confirmed login check lifts the record through clearLoginAttempt.
      clearLoginAttempt(signIn);

      await release();

      assert.equal(await persistedRecord(), null, "the record stays lifted, the slow end unwritten");
      assert.equal(clock.pending, 0, "no next try is armed");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

  test("the slow end that reaches the count warns once in the too-slow line's words and tells the stop observer once, and a later slow end does neither",
    async (t) => {

      const { warn } = mockLog(t);

      slowStartPage();

      await markAndLoad();
      await settleTry();
      await fireNextTry();

      assert.deepEqual(linesOf(warn), [], "no slow end below the count warns");
      assert.equal(stopCalls, 0, "or tells the stop observer");

      await fireNextTry();

      assert.deepEqual(linesOf(warn), [[ TOO_SLOW_WARN, "Stub Login", TOO_SLOW_ON_GUIDE ]], "the slow end that reaches the count warns once, in its own words");
      assert.equal(stopCalls, 1, "and tells the stop observer once");

      await fireNextTry();

      assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_IN_A_ROW + 1 }, "precondition: a later slow end");
      assert.equal(linesOf(warn).length, 1, "which warns nothing more");
      assert.equal(stopCalls, 1, "and tells the stop observer nothing more");
    });

  for(const [ name, setup ] of otherEnds) {

    test("a try begun at the count that ends " + name + " tells the stop observer once, as the too-slow line leaves", async (t) => {

      mockLog(t);
      slowStartPage();

      await markAndLoad();
      await settleTry();
      await fireNextTry();
      await fireNextTry();

      assert.equal(stopCalls, 1, "precondition: the slow end that reached the count told the stop observer");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), true, "precondition: the line shows");

      loadHold = async (): Promise<void> => { /* The load ends at once. */ };
      setup();

      const loaded = loads.length;

      clock.advanceToNext();

      await waitUntil(() => loads.length === (loaded + 1), { description: "the try's load" });
      await runFor(1000);

      assert.equal(stopCalls, 2, "the try's end told the stop observer once");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "as the line left");
    });
  }

  test("a try begun at the count, its record lifted by a confirmed login check during its load, tells the stop observer once as the too-slow line leaves",
    async (t) => {

      const { warn } = mockLog(t);

      slowStartPage();

      await markAndLoad();
      await settleTry();
      await fireNextTry();
      await fireNextTry();

      assert.equal(stopCalls, 1, "precondition: the slow end that reached the count told the stop observer");
      assert.equal(linesOf(warn).length, 1, "precondition: and warned once");

      const release = await holdNextTry();

      assert.equal(isAutomaticLoginTooSlow(signIn, deps), true, "precondition: the line shows through the try");

      // A confirmed login check lifts the record through clearLoginAttempt.
      clearLoginAttempt(signIn);

      await release();

      assert.equal(stopCalls, 2, "the try's end told the stop observer once");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "as the line left");
      assert.equal(await persistedRecord(), null, "the record stays lifted, the slow end unwritten");
      assert.equal(clock.pending, 0, "no next try is armed");
      assert.equal(linesOf(warn).length, 1, "and nothing more was logged at warn");
    });

  test("isAutomaticLoginTooSlow reads true over a too-slow record at the count or past it, and false over every other record and over none", async () => {

    assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "no record");
    assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
    assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "an unfinished record");

    for(const stop of LOGIN_ATTEMPT_STOPS) {

      assert.equal(endLoginAttempt(signIn, stop), true, "precondition: the record ended in " + stop);
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "a record ending in " + stop);
    }

    clearLoginAttempt(signIn);

    for(const slowTries of [ 1, SLOW_TRIES_IN_A_ROW - 1, SLOW_TRIES_IN_A_ROW, SLOW_TRIES_IN_A_ROW + 1 ]) {

      // eslint-disable-next-line no-await-in-loop -- Each record lands before its end is read.
      assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
      assert.equal(endLoginAttemptTooSlow(signIn, slowTries), true, "precondition: the record ended too slow");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), slowTries >= SLOW_TRIES_IN_A_ROW, "a too-slow record of " + String(slowTries) + " slow tries in a row");
    }
  });

  test("isAutomaticLoginTooSlow reads true through a try begun at the count, its own record plain and unfinished, and false through one begun below it",
    async (t) => {

      mockLog(t);
      slowStartPage();

      await markAndLoad();
      await settleTry();
      await fireNextTry();

      const belowCount = await holdNextTry();

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "precondition: the try's own record stands plain and unfinished");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "a try begun below the count holds no line");

      await belowCount();

      assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_IN_A_ROW }, "precondition: that try's slow end reached the count");

      const atCount = await holdNextTry();

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the try's own record stands plain and unfinished");
      assert.equal(getLoginAttemptSlowTries(signIn), 0, "with no count");
      assert.equal(isAutomaticLoginTooSlow(signIn, deps), true, "a try begun at the count holds the line through its run");

      await atCount();

      assert.equal(isAutomaticLoginTooSlow(signIn, deps), true, "and its slow end keeps it");
    });

  /**
   * Runs a slow series from its first mark until its record stands a slow try short of the ceiling with the alert retry armed, each try settled before the next
   * fires, so a row takes the series on from the try that reaches the ceiling.
   */
  async function slowTriesShortOfCeiling(): Promise<void> {

    slowStartPage();

    await markAndLoad();
    await settleTry();

    for(let tries = 1; tries < (SLOW_TRIES_CEILING - 1); tries++) {

      // eslint-disable-next-line no-await-in-loop -- Each try settles before the next one fires.
      await fireNextTry();
    }

    assert.deepEqual(await persistedRecord(), { end: "tooSlow", slowTries: SLOW_TRIES_CEILING - 1 },
      "precondition: the series stands a slow try short of the ceiling");
    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), SLOW_ALERT_RETRY_DELAY_MS, "precondition: with the alert retry armed");
  }

  test("the slow end that reaches the ceiling writes the stop stayedSlow, warns and tells the stop observer as a stop does, and arms nothing", async (t) => {

    const { debug, warn } = mockLog(t);

    await slowTriesShortOfCeiling();
    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "stayedSlow" }, "the record ends in the stop, with no count");
    assert.equal(clock.pending, 0, "no next try is armed");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === SLOW_UNARMED_LINE),
      [[ "browser:automaticLogin", SLOW_UNARMED_LINE, "Stub Login", TOO_SLOW_ON_GUIDE ]], "one line says none is armed");
    assert.equal(isAutomaticLoginTooSlow(signIn, deps), false, "the too-slow line gives way to the stop");
    assert.equal(stopCalls, 2, "the stop observer was told at the count and once at the stop");
    assert.deepEqual(linesOf(warn), [ [ TOO_SLOW_WARN, "Stub Login", TOO_SLOW_ON_GUIDE ], [ STOP_WARN, "Stub Login", TOO_SLOW_ON_GUIDE, "Stub Login", "Stub Login" ] ],
      "the count's warning, and then the stop's in a stop's words");
  });

  test("the ceiling's stop stands through a verified mark, and the next lapse's mark arms one fire that drops at the standing record", async (t) => {

    const { debug } = mockLog(t);

    await slowTriesShortOfCeiling();
    await fireNextTry();

    assert.deepEqual(await persistedRecord(), { end: "stayedSlow" }, "precondition: the series ended in the stop");

    markSignInVerified(RECORD);

    assert.deepEqual(await persistedRecord(), { end: "stayedSlow" }, "a verified mark leaves the stop");

    markSignInNeedsLogin(RECORD);

    assert.equal(clock.pending, 1, "the lapse's mark arms one fire");

    const loaded = loads.length;

    clock.advanceToNext();

    await settle(SETTLE_TURNS);

    assert.equal(loads.length, loaded, "the fire opened no page");
    assert.equal(clock.pending, 0, "and dropped the slot");
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping")), [[ "browser:automaticLogin", "Skipping the automatic login of %s: %s.",
      "Stub Login", "the record of an earlier attempt stands until a login check confirms a login" ]], "the drop names the standing record");
  });

  test("a try begun a slow try short of the ceiling, its record lifted during its load, writes and warns nothing and tells the stop observer once as the line leaves",
    async (t) => {

      const { warn } = mockLog(t);

      await slowTriesShortOfCeiling();

      const release = await holdNextTry();

      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "precondition: the try's own record stands plain and unfinished");

      // A confirmed login check lifts the record through clearLoginAttempt.
      clearLoginAttempt(signIn);

      await release();

      assert.equal(await persistedRecord(), null, "the record stays lifted, the stop unwritten");
      assert.equal(clock.pending, 0, "no next try is armed");
      assert.equal(linesOf(warn).length, 1, "the count's warning is the one line at warn");
      assert.equal(stopCalls, 2, "the try's end told the stop observer once, as the too-slow line left");
    });

  test("the slow end that reaches the ceiling during a graceful shutdown writes the stop, warns and tells the stop observer as a stop does, and arms nothing",
    async (t) => {

      const { warn } = mockLog(t);

      await slowTriesShortOfCeiling();

      const slowLoad = loadHold;

      loadHold = async (): Promise<void> => {

        shuttingDown = true;
        await slowLoad();
      };

      await fireNextTry();

      assert.deepEqual(await persistedRecord(), { end: "stayedSlow" }, "the record ends in the stop, with no count");
      assert.equal(clock.pending, 0, "no next try is armed");
      assert.deepEqual(linesOf(warn), [ [ TOO_SLOW_WARN, "Stub Login", TOO_SLOW_ON_GUIDE ], [ STOP_WARN, "Stub Login", TOO_SLOW_ON_GUIDE, "Stub Login", "Stub Login" ] ],
        "the count's warning, and then the stop's in a stop's words");
      assert.equal(stopCalls, 2, "the stop observer was told at the count and once more at the stop");
    });

  test("a too-slow record past the ceiling, as health.json can hold one, ends its next slow try in the stop", async (t) => {

    mockLog(t);
    slowStartPage();

    assert.equal(await recordLoginAttempt(signIn), true, "precondition: the record landed");
    assert.equal(endLoginAttemptTooSlow(signIn, SLOW_TRIES_CEILING + 1), true, "precondition: the record ended too slow past the ceiling");

    await markAndLoad();
    await settleTry();

    assert.deepEqual(await persistedRecord(), { end: "stayedSlow" }, "the try's slow end wrote the stop");
    assert.equal(clock.pending, 0, "and armed nothing");
    assert.equal(stopCalls, 1, "and told the stop observer once");
  });
});

describe("automatic login - giving way and the stop", () => {

  // Each give-way, and whether the attempt reads it past its limit alone, as it reads an impaired browser, so its rows inside the limit run for the others.
  const giveWays: readonly (readonly [ string, () => void, boolean ])[] = [

    [ "a login comes on screen", (): void => { loginOnScreen = true; }, false ],
    [ "the setting is turned off", (): void => { enabled = new Set<string>(); }, false ],
    [ "the browser reads impaired", (): void => { impairment = { reason: "a stub impairment", since: START }; }, true ]
  ];

  // The reason each give-way's debug line names, the words the fire's own gates use.
  const giveWayReasons: Readonly<Record<string, string>> = {

    "a login comes on screen": "a login is on screen",
    "the browser reads impaired": "the browser is impaired",
    "the setting is turned off": "its automatic login was turned off"
  };

  // The debug lines a give-way's end logs: a yield before the password submit, and a submitted login after it.
  const YIELD_LINE = "The automatic login of %s gave way: %s.";
  const GAVE_WAY_SUBMITTED_LINE = "The automatic login of %s gave way after its password submit: %s. Its login check follows.";

  // Where the walk waits after its password submit: on a submit greying out, which is no change, and on a password field still showing, which it reads again.
  const afterPasswordSubmit: readonly (readonly [ string, View ])[] = [

    [ "during the change wait after the password submit", LOGIN_GREYED ],
    [ "while the walk reads again a password field still showing after the password submit", LOGIN_EMPTY ]
  ];

  // Where the walk waits before any password submit, with the page it starts on, what a click leaves and the clicks before the wait: on an email submit
  // greying out, on an email-only form still at its address after its submit, which it reads again, and on a submit control that stays disabled.
  const beforePasswordSubmit: readonly (readonly [ string, View, (target: string) => void, readonly string[] ])[] = [

    [ "during the email-only page's change wait", EMAIL_FILLED, (): void => { current = EMAIL_GREYED; }, ["submit"] ],
    [ "while the walk reads again an email-only form still at its address after its submit", EMAIL_FILLED, (): void => { current = EMAIL_EMPTY; }, ["submit"] ],
    [ "while its submit control stays disabled", LOGIN_GREYED, (): void => { /* The submit is never clicked. */ }, [] ]
  ];

  /**
   * Asserts a give-way after the password submit ended the attempt within a read cadence as a submitted login, its check and cookie carry following, with the
   * one password submit, nothing warned and the debug line naming the give-way's reason.
   * @param gaveWayAt - When the row set the give-way.
   * @param name - The give-way's name.
   * @param log - The row's log mocks.
   */
  const assertGaveWaySubmitted = (gaveWayAt: number, name: string, log: ReturnType<typeof mockLog>): void => {

    assert.ok((attemptPage().closedAt ?? Infinity) <= (gaveWayAt + READ_CADENCE_MS), "the page closed within a read cadence");
    assert.deepEqual(attemptPage().clicks, ["submit"], "the one password submit went out");
    assertSubmitted();
    assert.deepEqual(linesOf(log.warn), [], "nothing was logged at warn");
    assert.deepEqual(linesOf(log.debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
      [[ "browser:automaticLogin", GAVE_WAY_SUBMITTED_LINE, "Stub Login", giveWayReasons[name] ]], "the submitted end names the give-way's reason");
  };

  for(const [ name, giveWay ] of giveWays) {

    test("an attempt held past its limit by a page still loading gives way within a read cadence when " + name + ", with no click and its record standing",
      async (t) => {

        const { debug, warn } = mockLog(t);

        current = view(GUIDE_URL);

        const firedAt = await markAndLoad();

        emitOnPage("request", pageRequest());

        await runFor(ATTEMPT_DEADLINE_MS + 5000);

        assert.equal(attemptPage().closedAt, null, "precondition: the attempt holds past its limit");

        const gaveWayAt = clock.now();

        giveWay();

        await runFor(1000);

        assert.ok((attemptPage().closedAt ?? Infinity) <= (gaveWayAt + READ_CADENCE_MS), "the page closed within a read cadence");
        assert.ok(gaveWayAt > (firedAt + ATTEMPT_DEADLINE_MS), "past the attempt's limit");
        assert.deepEqual(attemptPage().clicks, [], "no click went out");
        assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
        assert.deepEqual(linesOf(debug).filter((line) => line[1] === YIELD_LINE), [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", giveWayReasons[name] ]],
          "the give-way names its reason");
        assert.equal(stopCalls, 0, "no stop was told");
        assert.deepEqual(checkRequests, [], "no check was requested");
        assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
      });

    for(const [ place, after ] of afterPasswordSubmit) {

      test("a give-way " + place + ", on a page still loading past the attempt's limit, ends the attempt submitted within a read cadence when " + name,
        async (t) => {

          const log = mockLog(t);

          current = LOGIN_FILLED;
          afterClick = (): void => {

            current = after;
            emitOnPage("request", pageRequest());
          };

          const firedAt = await markAndLoad();

          await runFor(ATTEMPT_DEADLINE_MS + 5000);

          assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
          assert.equal(attemptPage().closedAt, null, "precondition: the attempt holds past its limit");

          const gaveWayAt = clock.now();

          giveWay();

          await runFor(1000);

          assert.ok(gaveWayAt > (firedAt + ATTEMPT_DEADLINE_MS), "past the attempt's limit");
          assertGaveWaySubmitted(gaveWayAt, name, log);
        });
    }
  }

  // The attempt reads an impaired browser past its limit alone, so the rows that give way inside it run for the other give-ways.
  for(const [ name, giveWay ] of giveWays.filter(([ , , pastLimitAlone ]) => !pastLimitAlone)) {

    for(const [ place, after ] of afterPasswordSubmit) {

      test("a give-way " + place + ", inside the attempt's limit, ends the attempt submitted within a read cadence when " + name, async (t) => {

        const log = mockLog(t);

        current = LOGIN_FILLED;
        afterClick = (): void => { current = after; };

        await markAndLoad();
        await runFor(2000);

        assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
        assert.equal(attemptPage().closedAt, null, "precondition: the walk waits on the page");

        const gaveWayAt = clock.now();

        giveWay();

        await runFor(1000);

        assertGaveWaySubmitted(gaveWayAt, name, log);
      });
    }

    for(const [ place, start, onClick, clicks ] of beforePasswordSubmit) {

      test("a give-way " + place + " ends the attempt as a yield within a read cadence when " + name + ", with no further click and its record standing",
        async (t) => {

          const { debug, warn } = mockLog(t);

          current = start;
          afterClick = onClick;

          await markAndLoad();
          await runFor(2000);

          assert.deepEqual(attemptPage().clicks, clicks, "precondition: the clicks before the wait");
          assert.equal(attemptPage().closedAt, null, "precondition: the walk waits on the page");

          const gaveWayAt = clock.now();

          giveWay();

          await runFor(1000);

          assert.ok((attemptPage().closedAt ?? Infinity) <= (gaveWayAt + READ_CADENCE_MS), "the page closed within a read cadence");
          assert.deepEqual(attemptPage().clicks, clicks, "no further click went out");
          assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
          assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
            [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", giveWayReasons[name] ]], "the yield names its reason");
          assert.equal(stopCalls, 0, "no stop was told");
          assert.deepEqual(checkRequests, [], "no check was requested");
          assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
        });
    }

    test("an attempt gives way within a read cadence during its fill wait when " + name + ", asking Chrome nothing and its record standing", async (t) => {

      const { debug, warn } = mockLog(t);

      current = LOGIN_EMPTY;

      await markAndLoad();
      await runFor(2000);

      assert.equal(attemptPage().closedAt, null, "precondition: the walk waits for Chrome's fill");

      const gaveWayAt = clock.now();

      giveWay();

      await runFor(FILL_WAIT_MS);

      assert.ok((attemptPage().closedAt ?? Infinity) <= (gaveWayAt + READ_CADENCE_MS), "the page closed within a read cadence");
      assert.equal(askCalls.length, 0, "Chrome was asked nothing");
      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
        [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", giveWayReasons[name] ]], "the yield names its reason");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

    test("a give-way that comes as the fill wait's last read is answered ends the attempt with no ask when " + name, async (t) => {

      const { debug } = mockLog(t);

      // The fill wait counts from the read that found the form, the start page's first read at the fire, so its last read comes the fill wait after the fire,
      // and a give-way that comes as that read is answered is read only before the ask.
      const lastFillReadAt = START + ARM_DELAY_MS + FILL_WAIT_MS;

      current = LOGIN_EMPTY;
      readAnswered = (): void => {

        if(clock.now() >= lastFillReadAt) {

          giveWay();
        }
      };

      await markAndLoad();
      await runFor(FILL_WAIT_MS + 1000);

      assert.equal(askCalls.length, 0, "Chrome was asked nothing");
      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.ok((attemptPage().closedAt ?? Infinity) <= lastFillReadAt, "the page closed at the fill wait's last read");
      assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
        [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", giveWayReasons[name] ]], "the yield names its reason");
    });

    test("an attempt gives way before its click when " + name + ", writing no end and asking for no check", async (t) => {

      const { warn } = mockLog(t);

      loadHold = async (): Promise<void> => { giveWay(); };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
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
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

    test("an attempt gives way before its terms tick when " + name + ", so no click goes out", async (t) => {

      const { warn } = mockLog(t);

      current = LOGIN_TERMS;
      loadHold = async (): Promise<void> => { giveWay(); };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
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
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(checkRequests, [], "no check was requested");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
      assert.notEqual(attemptPage().closedAt, null, "the page closed");
    });
  }

  test("a login put on screen during the terms box's settle yields with no click dispatched and no stop written", async (t) => {

    const { debug, warn } = mockLog(t);

    current = LOGIN_TERMS;
    afterClick = (target): void => { current = (target === "terms") ? LOGIN_TERMS_TICKED : SIGNED_IN; };

    // The person opens a login as the tick's point resolves, after the read before the click found no reason to give way.
    afterLocate = (selector): void => {

      if(selector === LOGIN_TAG_SELECTORS.terms) {

        loginOnScreen = true;
      }
    };

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [], "no click went out");
    assert.equal(attemptPage().inPageClicks, 0, "and none went in through the page");
    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
    assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
      [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", "a login is on screen" ]], "the attempt yielded");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });

  test("a login put on screen during the settle of a covered control's last retry at the page wait's lapse yields with no click dispatched and no stop " +
    "written", async (t) => {

    const { debug, warn } = mockLog(t);

    current = view(LOGIN_URL, LOGIN_FILLED.reading, true);

    // The submit's retries run from its first resolve, and the retry resolved at or past the page wait's lapse is the last, since the lapse is read once its
    // settle has passed. The person opens a login as that retry's point resolves.
    let firstResolveAt: Nullable<number> = null;

    afterLocate = (selector): void => {

      if(selector !== LOGIN_TAG_SELECTORS.submit) {

        return;
      }

      firstResolveAt ??= clock.now();

      if(clock.now() >= (firstResolveAt + PAGE_WAIT_MS)) {

        loginOnScreen = true;
      }
    };

    await markAndLoad();
    await runFor(PAGE_WAIT_MS + 2000);

    assert.equal(loginOnScreen, true, "precondition: a retry resolved at the page wait's lapse");
    assert.deepEqual(attemptPage().clicks, [], "no click went out");
    assert.equal(attemptPage().inPageClicks, 0, "and none went in through the page");
    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no stop was written, the record standing with no end");
    assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))),
      [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", "a login is on screen" ]], "the attempt yielded");
    assert.equal(stopCalls, 0, "no stop was told");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
  });

  test("a give-way before the terms tick of a filled username-only form the password submit leaves at a new address ends the attempt submitted, with no tick",
    async (t) => {

      const log = mockLog(t);
      const [ name, giveWay ] = firstOf(giveWays, "the give-way");

      let gaveWayAt = 0;

      current = LOGIN_FILLED;
      afterClick = (): void => {

        current = view(PASSCODE_URL, { submit: { enabled: true }, terms: { checked: false }, username: { filled: true } });

        // The give-way comes as the read showing the new form is answered, so the walk's next read of whether to give way is the one before the tick.
        readAnswered = (): void => {

          gaveWayAt = clock.now();
          giveWay();
          readAnswered = (): void => { /* The read is answered with nothing more. */ };
        };
      };

      await markAndLoad();
      await runFor(1000);

      assertGaveWaySubmitted(gaveWayAt, name, log);
    });

  test("a browser impaired from the start page's load gives way nowhere inside the attempt's limit, and its login form is filled and submitted", async (t) => {

    const { debug } = mockLog(t);

    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };
    loadHold = async (): Promise<void> => { impairment = { reason: "a stub impairment", since: clock.now() }; };

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, ["submit"], "the form took its submit");
    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))), [], "nothing gave way");
  });

  test("a browser impaired 30s in gives way nowhere inside the limit, and once a page still loading holds the attempt past it, gives way within a read cadence",
    async (t) => {

      const { debug, warn } = mockLog(t);

      current = view(GUIDE_URL);

      const firedAt = await markAndLoad();

      emitOnPage("request", pageRequest());

      await runFor(30000);

      impairment = { reason: "a stub impairment", since: clock.now() };

      await runFor(ATTEMPT_DEADLINE_MS - 30000 - STEP_MS);

      assert.equal(attemptPage().closedAt, null, "no give-way inside the limit");

      await runFor(1000);

      const closedAt = attemptPage().closedAt ?? Infinity;

      assert.deepEqual(linesOf(debug).filter((line) => line[1] === HOLD_LINE), [[ "browser:automaticLogin", HOLD_LINE, "Stub Login", ATTEMPT_CAP_MS / 1000 ]],
        "the limit's hold line logged");
      assert.ok((closedAt >= (firedAt + ATTEMPT_DEADLINE_MS)) && (closedAt <= (firedAt + ATTEMPT_DEADLINE_MS + READ_CADENCE_MS)),
        "the page closed within a read cadence after the limit");
      assert.deepEqual(linesOf(debug).filter((line) => line[1] === YIELD_LINE), [[ "browser:automaticLogin", YIELD_LINE, "Stub Login", "the browser is impaired" ]],
        "the yield names the impaired browser");
      assert.deepEqual(attemptPage().clicks, [], "no click went out");
      assert.equal(getLoginAttemptEnd(signIn), "unfinished", "the record stands with no end");
      assert.equal(stopCalls, 0, "no stop was told");
      assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    });

  test("a browser impaired 10s in on a page that loads and draws nothing stops at its page wait in the page wait's own words, never giving way", async (t) => {

    const { debug, warn } = mockLog(t);

    current = view(GUIDE_URL);

    const firedAt = await markAndLoad();

    await runFor(10000);

    impairment = { reason: "a stub impairment", since: clock.now() };

    await runFor(PAGE_WAIT_MS);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the record took the page wait's stop");
    assert.equal(stopEvidence(warn), "nothing it recognizes for 20s on www.stub-login.test/guide", "in the page wait's own words");
    assert.ok((attemptPage().closedAt ?? 0) >= (firedAt + PAGE_WAIT_MS), "at its page wait");
    assert.deepEqual(linesOf(debug).filter((line) => [ GAVE_WAY_SUBMITTED_LINE, YIELD_LINE ].includes(String(line[1]))), [], "nothing gave way");
  });

  test("a stream registered on the service during an attempt leaves the attempt running", async () => {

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
    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no end was written");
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

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no end was written");
    assert.deepEqual(linesOf(warn), [[ "The automatic login of %s failed: %s. Its record stands until a login check confirms a login.", "Stub Login",
      formatError(new Error("The page double failed its read.")) ]], "one warning names the error");
    assert.equal(stopCalls, 0, "no stop was told");
  });
});

describe("automatic login - the declared answer", () => {

  // The answer the stand-in record declares as settled, and the address of the page's own call that answers it.
  const SETTLED = { host: "api." + DOMAIN, path: "/device/session/" };
  const SETTLED_URL = "https://api." + DOMAIN + "/device/session/";

  // The debug lines the wait logs as it begins and as the answer ends it, and the warning a wait the attempt's time ends logs.
  const WAIT_LINE = "The automatic login of %s keeps its page open until its declared answer arrives.";
  const SAW_LINE = "The automatic login of %s saw its declared answer after %ds.";
  const UNSEEN_WARN = "PrismCast never saw %s's page finish setting itself up after its automatic login, so %s may have changed how its page does that, and the " +
    "login may not last.";

  // The debug line a submitted end logs when a dialog, its page closing or its browser going away after the password submit ended it.
  const INTERRUPTED_LINE = "The automatic login of %s was interrupted after its password submit by %s. Its login check follows.";

  /**
   * Builds a response the attempt's page receives, by default at the declared address.
   * @param method - The method of the request it answers.
   * @param status - Its status.
   * @param url - Its address.
   * @returns The response.
   */
  const answerOf = (method: string, status: number, url = SETTLED_URL): HTTPResponse => ({ request: (): { method: () => string } => ({ method: (): string => method }),
    status: (): number => status, url: (): string => url }) as unknown as HTTPResponse;

  // The wait's debug lines among everything a row logged at debug.
  const waitLines = (debug: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] => linesOf(debug).filter((line) => [ WAIT_LINE, SAW_LINE ]
    .includes(String(line[1])));

  // The warnings that the page never finished setting itself up, among everything a row logged at warn.
  const unseenWarnings = (warn: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] => linesOf(warn).filter((line) => line[0] === UNSEEN_WARN);

  // How many response listeners stand on the attempt's page, which only an attempt on a record declaring an answer installs.
  const responseListeners = (): number => attemptPage().listeners.filter(({ event }) => event === "response").length;

  // Makes the attempt's page close as Chrome's close does while its round trip is still in flight: the close is recorded, and the page goes on reading open.
  const closeInFlight = (): void => {

    const record = attemptPage();

    Object.defineProperty(record.page, "close", { configurable: true, value: async (): Promise<void> => {

      record.closedAt ??= clock.now();
    } });
  };

  test("a preflight's OPTIONS answer leaves the wait open, the call's own answer closes the page within a read cadence, and each wait line logs with no warning",
    async (t) => {

      const { debug, warn } = mockLog(t);
      let listenersAtClick = -1;
      let startedAt = -1;

      // The instant the wait began, read as its first line logs, which every turn of the wait and the logged seconds count from.
      debug.mock.mockImplementation((...args: unknown[]): void => {

        if(args[1] === WAIT_LINE) {

          startedAt = clock.now();
        }
      });

      signIn = makeRecord("chromeFill", { settled: SETTLED });
      current = LOGIN_FILLED;
      afterClick = (): void => {

        listenersAtClick = responseListeners();
        current = SIGNED_IN;
      };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
      assert.equal(listenersAtClick, 1, "one response listener stood during the attempt");
      assert.equal(attemptPage().closedAt, null, "the page waits for its declared answer");
      assert.deepEqual(waitLines(debug), [[ "browser:automaticLogin", WAIT_LINE, "Stub Login" ]], "the first line logged as the wait began");

      emitOnPage("response", answerOf("OPTIONS", 200));
      await runFor(3000);

      assert.equal(attemptPage().closedAt, null, "the preflight's answer left the wait open");

      /* The call's own answer comes 200ms into the wait's fifth second, between its turns, which the row's steps keep on their due instants. The clock then
       * steps to the next turn's instant, half a second past the answer's whole seconds, and a second matching answer comes there before that turn has run, so
       * the turn sees each answer. The logged seconds can then only be the first answer's, since the second answer's and the turn's own round up to the next
       * whole second; an answer sent a whole read cadence later would come after the wait had already ended.
       */
      const answeredAt = startedAt + 4200;

      await runFor(answeredAt - clock.now());
      emitOnPage("response", answerOf("POST", 200));

      assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), startedAt + 4500 - clock.now(),
        "precondition: the wait's next turn is due half a second past the answer's whole seconds");

      clock.advanceToNext();
      emitOnPage("response", answerOf("POST", 200));
      await settle(SETTLE_TURNS);
      await runFor(1000);

      const closedAt = attemptPage().closedAt ?? assert.fail("The call's answer closed the page.");
      const lines = waitLines(debug);
      const saw = lines[1] ?? assert.fail("The second line logged.");

      assert.ok((closedAt - answeredAt) <= READ_CADENCE_MS, "within one read cadence of the answer: " + String(closedAt - answeredAt));
      assertSubmitted();
      assert.equal(lines.length, 2, "the first line and the second logged");
      assert.deepEqual(saw, [ "browser:automaticLogin", SAW_LINE, "Stub Login", 4 ], "the second line, its seconds counted from the wait's start to the first answer");
      assert.deepEqual(unseenWarnings(warn), [], "no warning");
      assert.equal(responseListeners(), 0, "no response listener remains after the attempt");
    });

  test("an answer that arrives after the password submit, before the read showing the signed-in page, closes the page at that read with neither line",
    async (t) => {

      const { debug } = mockLog(t);

      signIn = makeRecord("chromeFill", { settled: SETTLED });
      current = LOGIN_FILLED;
      afterClick = (): void => { current = LOGIN_GREYED; };

      await markAndLoad();
      await runFor(1000);

      assert.deepEqual(attemptPage().clicks, ["submit"], "precondition: the password was submitted");
      assert.equal(attemptPage().closedAt, null, "precondition: the walk waits on the submit greying out");

      // The answer comes once the submit's click has answered, while the login view still holds, so no read has shown the signed-in page yet.
      emitOnPage("response", answerOf("POST", 200));
      current = SIGNED_IN;

      const shownAt = clock.now();

      await runFor(1000);

      assert.ok((attemptPage().closedAt ?? Infinity) <= (shownAt + READ_CADENCE_MS), "the page closed at the read showing the signed-in page");
      assertSubmitted();
      assert.deepEqual(waitLines(debug), [], "no wait began, so neither line logged");
    });

  test("an answer during the start page's load and one before the submit's click count for nothing, so the wait begins, and a later answer ends it within " +
    "a read cadence", async (t) => {

    const { debug } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    loadHold = async (): Promise<void> => { emitOnPage("response", answerOf("POST", 200)); };
    afterClick = (target): void => {

      if(target === "entry") {

        emitOnPage("response", answerOf("POST", 200));
        current = LOGIN_FILLED;

        return;
      }

      current = SIGNED_IN;
    };

    await markAndLoad();
    await runFor(2000);

    assert.deepEqual(attemptPage().clicks, [ "entry", "submit" ], "precondition: the entry click and the submit");
    assert.equal(attemptPage().closedAt, null, "the answers before the password submit left the wait open");
    assert.deepEqual(waitLines(debug), [[ "browser:automaticLogin", WAIT_LINE, "Stub Login" ]], "the wait began with its first line");

    const answeredAt = clock.now();

    emitOnPage("response", answerOf("POST", 200));
    await runFor(1000);

    assert.ok(((attemptPage().closedAt ?? Infinity) - answeredAt) <= READ_CADENCE_MS, "the later answer closed the page within a read cadence");
    assertSubmitted();
  });

  test("with no answer and a quiet page, the wait holds the page to the attempt's limit, ends submitted with the first line alone, and warns once", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_DEADLINE_MS - 2000);

    assert.equal(attemptPage().closedAt, null, "the page still waits before the limit");

    await runFor(3000);

    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the limit closed the page");
    assertSubmitted();
    assert.deepEqual(waitLines(debug), [[ "browser:automaticLogin", WAIT_LINE, "Stub Login" ]], "the first line alone");
    assert.deepEqual(linesOf(warn), [[ UNSEEN_WARN, "Stub Login", "Stub Login" ]], "one warning, naming the service twice");
  });

  test("with no answer and a script in flight throughout, the wait holds the page to the attempt's cap, ends submitted and warns once", async (t) => {

    const { warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => {

      current = SIGNED_IN;
      emitOnPage("request", pageRequest());
    };

    const firedAt = await markAndLoad();

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.equal(attemptPage().closedAt, null, "the limit held on to the cap, the page still loading");

    await runFor(ATTEMPT_CAP_MS - ATTEMPT_DEADLINE_MS);

    assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_CAP_MS, "the cap closed the page");
    assertSubmitted();
    assert.deepEqual(linesOf(warn), [[ UNSEEN_WARN, "Stub Login", "Stub Login" ]], "one warning, naming the service twice");
  });

  test("a page whose close never reads closed, its browser connected, ends the wait at the limit through the wait's signal, submitted with the warning",
    async (t) => {

      const { warn } = mockLog(t);

      signIn = makeRecord("chromeFill", { settled: SETTLED });
      current = LOGIN_FILLED;
      afterClick = (): void => { current = SIGNED_IN; };

      const firedAt = await markAndLoad();

      // The limit's close never lands, so the page reads open and its browser connected through the limit, and only the wait's signal can end the wait there.
      closeInFlight();
      await runFor(ATTEMPT_DEADLINE_MS - 2000);

      assert.deepEqual(checkRequests, [], "the wait still runs before the limit");

      await runFor(3000);

      assert.equal(attemptPage().closedAt, firedAt + ATTEMPT_DEADLINE_MS, "the limit asked the page to close");
      assertSubmitted();
      assert.deepEqual(linesOf(warn), [[ UNSEEN_WARN, "Stub Login", "Stub Login" ]], "one warning, naming the service twice");
    });

  test("a record declaring no answer installs no response listener and closes its page at the submitted read with neither line", async (t) => {

    const { debug } = mockLog(t);
    let listenersAtClick = -1;

    current = LOGIN_FILLED;
    afterClick = (): void => {

      listenersAtClick = responseListeners();
      current = SIGNED_IN;
    };

    await markAndLoad();
    await runFor(1000);

    assert.equal(listenersAtClick, 0, "no response listener");
    assert.notEqual(attemptPage().closedAt, null, "the page closed at the submitted read");
    assert.deepEqual(waitLines(debug), [], "neither line logged");
    assertSubmitted();
  });

  test("a login coming on screen during the wait gives way within a read cadence and ends submitted with its reason, with no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    const gaveWayAt = clock.now();

    loginOnScreen = true;
    await runFor(1000);

    assert.ok(((attemptPage().closedAt ?? Infinity) - gaveWayAt) <= READ_CADENCE_MS, "the page closed within one read cadence");
    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("The automatic login of %s gave way after its password submit")),
      [[ "browser:automaticLogin", "The automatic login of %s gave way after its password submit: %s. Its login check follows.", "Stub Login",
        "a login is on screen" ]], "the give-way's line");
    assert.deepEqual(unseenWarnings(warn), [], "no warning");
  });

  test("a dialog during the wait closes the page and ends the attempt submitted, carrying the interruption, with no second line and no warning", async (t) => {

    const { debug, warn } = mockLog(t);
    let answered = 0;

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    const interruptedAt = clock.now();

    emitOnPage("dialog", { dismiss: async (): Promise<void> => { answered++; } });
    await runFor(1000);

    assert.equal(answered, 1, "the dialog was dismissed");
    assert.equal(attemptPage().closedAt, interruptedAt, "the page closed as the dialog came");
    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === INTERRUPTED_LINE),
      [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "a dialog on www.stub-login.test/home" ]], "the interruption's line");
    assert.deepEqual(waitLines(debug), [[ "browser:automaticLogin", WAIT_LINE, "Stub Login" ]], "no second line");
    assert.deepEqual(unseenWarnings(warn), [], "no warning");
  });

  test("a 403, a 199, a 300, another path, another host, a longer path and another port leave the wait open, and a 204 with a query ends it", async (t) => {

    mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    for(const response of [ answerOf("POST", 403), answerOf("POST", 199), answerOf("POST", 300), answerOf("POST", 200, "https://api." + DOMAIN + "/device/"),
      answerOf("POST", 200, "https://www." + DOMAIN + "/device/session/"), answerOf("POST", 200, SETTLED_URL + "more"),
      answerOf("GET", 200, "https://api." + DOMAIN + ":8443/device/session/") ]) {

      emitOnPage("response", response);
    }

    await runFor(2000);

    assert.equal(attemptPage().closedAt, null, "none of them ended the wait");

    emitOnPage("response", answerOf("GET", 204, SETTLED_URL + "?session=1"));
    await runFor(1000);

    assert.notEqual(attemptPage().closedAt, null, "the 204 with a query ended the wait");
    assertSubmitted();
  });

  test("the stop during the wait ends the attempt stopped, with no check and no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    // Chrome's close is still in flight as the wait's turn resumes, so the page reads open there and the wait's own reading of the stop ends it.
    closeInFlight();
    stopAutomaticLogin();
    await runFor(1000);

    assert.notEqual(attemptPage().closedAt, null, "the stop closed the page");
    assert.deepEqual(checkRequests, [], "no check was asked");
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === "The automatic login of %s was stopped."),
      [[ "browser:automaticLogin", "The automatic login of %s was stopped.", "Stub Login" ]], "the attempt ended as stopped");
    assert.deepEqual(unseenWarnings(warn), [], "no warning");
  });

  test("a page closed under the wait with no dialog or popup ends the attempt submitted, carrying its page closing, with no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    // The page closes as a relaunch closes it, raising no dialog or popup.
    void attemptPage().page.close();
    await runFor(1000);

    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === INTERRUPTED_LINE),
      [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "its page closing" ]], "the interruption's line");
    assert.deepEqual(linesOf(warn), [], "no warning");
  });

  test("a browser gone during the wait, its page still reading open, ends the attempt submitted within a read cadence, carrying its browser going away, with " +
    "no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    await markAndLoad();
    await runFor(1000);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    const goneAt = clock.now();

    attemptPage().setBrowserConnected(false);
    await runFor(1000);

    assert.ok(((attemptPage().closedAt ?? Infinity) - goneAt) <= READ_CADENCE_MS, "the attempt ended within one read cadence");
    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => line[1] === INTERRUPTED_LINE),
      [[ "browser:automaticLogin", INTERRUPTED_LINE, "Stub Login", "its browser going away" ]], "the interruption's line");
    assert.deepEqual(linesOf(warn), [], "no warning");
  });

  test("a browser gone inside the wait's last read cadence before the limit ends the attempt submitted at the limit on the plain submitted line, with no " +
    "interruption and no warning", async (t) => {

    const { debug, warn } = mockLog(t);

    signIn = makeRecord("chromeFill", { settled: SETTLED });
    current = LOGIN_FILLED;
    afterClick = (): void => { current = SIGNED_IN; };

    const limitAt = (await markAndLoad()) + ATTEMPT_DEADLINE_MS;

    await runFor(ATTEMPT_DEADLINE_MS - READ_CADENCE_MS);

    /* The wait's next turn is its last one before the limit, so the clock steps to that turn's instant and the browser goes away once the turn has run. Each
     * turn is read as how far off it is on the clock's monotonic timeline, and the limit, a wall stamp, as how far off it is from the wall reading.
     */
    const lastTurnIn = (clock.nextDeadline ?? assert.fail("The wait has a turn due.")) - clock.monotonic();

    assert.ok(lastTurnIn < (limitAt - clock.now()), "precondition: the wait turns once more before the limit");

    await step(lastTurnIn);

    assert.equal(attemptPage().closedAt, null, "precondition: the wait runs");

    attemptPage().setBrowserConnected(false);

    assert.equal((clock.nextDeadline ?? -1) - clock.monotonic(), limitAt - clock.now(), "precondition: no turn of the wait comes before the limit");

    await runFor(1000);

    assert.equal(attemptPage().closedAt, limitAt, "the limit closed the page");
    assertSubmitted();
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).endsWith("login check follows.")),
      [[ "browser:automaticLogin", SUBMITTED_LINE, "Stub Login" ]], "the plain submitted line alone");
    assert.deepEqual(linesOf(warn), [], "no warning");
  });
});

describe("automatic login - the overlay poll's click gate", () => {

  /**
   * Answers the click gate the attempt handed its page's overlay poll, asserting the page started one poll, in the discovery phase, with a gate.
   * @returns The gate.
   */
  const overlayGate = (): (() => boolean) => {

    assert.equal(overlayOptions.length, 1, "the attempt's page started one overlay poll");

    const { mayClick, phase } = firstOf(overlayOptions, "the overlay poll's options");

    assert.equal(phase, "discovery", "in the discovery phase");
    assert.ok(mayClick, "with a click gate");

    return mayClick;
  };

  test("the gate allows a click while the attempt goes on, an impaired browser inside the attempt's limit included", async () => {

    current = view(GUIDE_URL);

    await markAndLoad();

    const mayClick = overlayGate();

    assert.equal(mayClick(), true, "a click is allowed while the attempt goes on");

    impairment = { reason: "a stub impairment", since: clock.now() };

    assert.equal(mayClick(), true, "an impaired browser inside the limit leaves the gate open, as it leaves the walk going on");
  });

  // Each give-way the walk reads from the attempt's start, and how a row sets it.
  const fromTheStart: readonly (readonly [ string, () => void ])[] = [

    [ "the setting is turned off", (): void => { enabled = new Set<string>(); } ],
    [ "a login comes on screen", (): void => { loginOnScreen = true; } ]
  ];

  for(const [ name, giveWay ] of fromTheStart) {

    test("the gate refuses a click once " + name + ", as the walk gives way", async () => {

      current = view(GUIDE_URL);

      await markAndLoad();

      const mayClick = overlayGate();

      giveWay();

      assert.equal(mayClick(), false, "the gate refuses a click");
    });
  }

  test("the gate refuses a click once an impaired browser reads past the attempt's limit, reading the limit's hold from the progress the walk writes", async () => {

    current = view(GUIDE_URL);

    const firedAt = await markAndLoad();

    emitOnPage("request", pageRequest());

    await runFor(ATTEMPT_DEADLINE_MS + 1000);

    assert.equal(attemptPage().closedAt, null, "precondition: a page still loading holds the attempt past its limit");
    assert.ok(clock.now() > (firedAt + ATTEMPT_DEADLINE_MS), "precondition: past the limit");

    const mayClick = overlayGate();

    assert.equal(mayClick(), true, "a click is allowed past the limit while the browser reads well");

    impairment = { reason: "a stub impairment", since: clock.now() };

    assert.equal(mayClick(), false, "an impaired browser past the limit refuses a click");
  });
});

describe("noteAutomaticLoginCheck", () => {

  test("a logged-out answer ends the record as unrecognized, warns and tells the stop observer once, and every other state writes nothing", async (t) => {

    const { warn } = mockLog(t);

    assert.equal(await recordLoginAttempt(signIn), true, "the record landed");

    for(const state of [ "checking", "confirmed", "unconfirmed" ] as const) {

      noteAutomaticLoginCheck({ service: RECORD_ID, state }, deps);
    }

    assert.equal(getLoginAttemptEnd(signIn), "unfinished", "no other state wrote an end");
    assert.equal(stopCalls, 0, "and none told the stop observer");

    noteAutomaticLoginCheck({ service: RECORD_ID, state: "loggedOut" }, deps);
    noteAutomaticLoginCheck({ service: RECORD_ID, state: "loggedOut" }, deps);

    assert.equal(getLoginAttemptEnd(signIn), "unrecognized", "the logged-out answer ended the record");
    assert.equal(stopEvidence(warn), "its login check after the submit found it still logged out", "one warning, for the end that changed");
    assert.equal(stopCalls, 1, "the stop observer was told once");
  });

  test("a logged-out answer with no record standing writes nothing", (t) => {

    const { warn } = mockLog(t);

    noteAutomaticLoginCheck({ service: RECORD_ID, state: "loggedOut" }, deps);

    assert.equal(getLoginAttemptEnd(signIn), null, "no record was made");
    assert.deepEqual(linesOf(warn), [], "nothing was logged at warn");
    assert.equal(stopCalls, 0, "no stop was told");
  });

  test("a sign-in row's logged-out answer, from the reading of its page, ends the row's record as unrecognized", async (t) => {

    // Disney+'s row from the real registry, which no provider's module names, so its automatic check is a reading of its page.
    const { warn } = mockLog(t);
    const row = getSignIn("disneyplus") ?? assert.fail("The registry holds Disney+'s row.");

    assert.equal(getProviderForSignIn(row.id), undefined, "precondition: no provider's module names the row");
    assert.equal(await recordLoginAttempt(row), true, "the record landed");

    noteAutomaticLoginCheck({ service: row.id, state: "loggedOut" }, { ...deps, getSignIn });

    assert.equal(getLoginAttemptEnd(row), "unrecognized", "the logged-out answer ended the row's record");
    assert.equal(stopEvidence(warn), "its login check after the submit found it still logged out", "with one warning");
    assert.equal(firstOf(linesOf(warn), "the stop warning")[1], "Disney+", "naming the row's service");
    assert.equal(stopCalls, 1, "and the stop observer was told once");
  });
});

/**
 * One row of the tracking table: the page's address, the request's address, its kind, the frame that started it, whether it navigates that frame, and whether
 * the page's loading counts it.
 */
interface TrackCase {

  readonly frame: "child" | "main" | "none";
  readonly id: string;
  readonly navigation: boolean;
  readonly page: string;
  readonly tracked: boolean;
  readonly type: string;
  readonly url: string;
}

describe("tracksLoginPageRequest", () => {

  // The tracking table's invented service: its guide and its login page, each on its own host of one registrable domain.
  const STREAM_GUIDE = "https://www.stream.test/guide";
  const STREAM_LOGIN = "https://login.stream.test/login";

  const rows: readonly TrackCase[] = [

    { frame: "main", id: "T1", navigation: true, page: STREAM_GUIDE, tracked: true, type: "document", url: STREAM_LOGIN },
    { frame: "main", id: "T2", navigation: true, page: STREAM_GUIDE, tracked: true, type: "document", url: "https://auth.broker.test/authorize" },
    { frame: "main", id: "T3", navigation: false, page: STREAM_LOGIN, tracked: true, type: "script", url: "https://login.stream.test/static/p-entry.js" },
    { frame: "main", id: "T4", navigation: false, page: STREAM_LOGIN, tracked: true, type: "stylesheet", url: "https://login.stream.test/static/bundle.css" },
    { frame: "main", id: "T5", navigation: false, page: STREAM_LOGIN, tracked: true, type: "script", url: "https://nav.stream.test/globalnav.js" },
    { frame: "main", id: "T6", navigation: false, page: STREAM_LOGIN, tracked: false, type: "stylesheet", url: "https://cdn.consent.test/consent.css" },
    { frame: "main", id: "T7", navigation: false, page: STREAM_LOGIN, tracked: false, type: "script", url: "https://assets.tags.test/launch.js" },
    { frame: "main", id: "T8", navigation: false, page: STREAM_LOGIN, tracked: false, type: "fetch", url: "https://events.stream.test/event" },
    { frame: "main", id: "T9", navigation: false, page: STREAM_LOGIN, tracked: false, type: "image", url: "https://metrics.stream.test/beacon" },
    { frame: "child", id: "T10", navigation: true, page: STREAM_GUIDE, tracked: true, type: "document", url: STREAM_LOGIN },
    { frame: "child", id: "T11", navigation: true, page: STREAM_LOGIN, tracked: false, type: "document", url: "https://sync.ads.test/frame.html" },
    { frame: "none", id: "T12", navigation: false, page: STREAM_LOGIN, tracked: false, type: "script", url: "https://login.stream.test/static/common.js" }
  ];

  for(const row of rows) {

    test(row.id + ": a " + row.type + " request to " + row.url + " from the " + row.frame + " frame on a page at " + row.page + (row.tracked ? " counts" :
      " does not count") + " toward the page still loading", () => {

      const fake = makeFakePage({ childFrames: 1, url: row.page });
      const frames: Readonly<Record<TrackCase["frame"], unknown>> = { child: firstOf(fake.childFrames, "the child frame"), main: fake.page.mainFrame(), none: null };
      const request = makePageRequest({ frame: frames[row.frame], navigation: row.navigation, resourceType: row.type, url: row.url });

      assert.equal(tracksLoginPageRequest(request, fake.page), row.tracked, "whether the request counts");
    });
  }

  test("a closed page counts no request, its main frame's navigation included", () => {

    const fake = makeFakePage({ url: STREAM_LOGIN });

    fake.setClosed(true);

    assert.equal(tracksLoginPageRequest(makePageRequest({ frame: fake.page.mainFrame(), navigation: true, resourceType: "document", url: STREAM_LOGIN }), fake.page),
      false, "the main frame's navigation counts nothing on a closed page");
    assert.equal(tracksLoginPageRequest(makePageRequest({ frame: fake.page.mainFrame(), resourceType: "script", url: "https://login.stream.test/static/p-entry.js" }),
      fake.page), false, "nor does a script of its own site");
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
      endLoginAttemptTooSlow,
      getAllStreams,
      getCaptureImpairment,
      getCurrentBrowser,
      getLoginAttemptSlowTries,
      getSignIn,
      getSignInState,
      isAutomaticLoginInEffect,
      isBackgroundPageHeld,
      isBrowserConnected,
      isGracefulShutdown,
      isHealthStateLoaded,
      isLoginAttemptStanding,
      isLoginOnScreen,
      isSavedLoginApprovalOn,
      isSignInInUse,
      loadDocument,
      recordLoginAttempt,
      recordSignInVerdict,
      registerManagedPage,
      requestAutomaticLoginCheck,
      requestCookieCarry,
      resolveLoginPage,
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

  return { agree: tagged(LOGIN_TAG_SELECTORS.agree)?.id ?? null, choice: tagged(LOGIN_TAG_SELECTORS.choice)?.id ?? null,
    close: tagged(LOGIN_TAG_SELECTORS.close)?.id ?? null, entry: tagged(LOGIN_TAG_SELECTORS.entry)?.id ?? null,
    password: tagged(LOGIN_TAG_SELECTORS.password)?.id ?? null, remember: tagged(LOGIN_TAG_SELECTORS.remember)?.id ?? null,
    submit: tagged(LOGIN_TAG_SELECTORS.submit)?.id ?? null, terms: tagged(LOGIN_TAG_SELECTORS.terms)?.id ?? null,
    username: tagged(LOGIN_TAG_SELECTORS.username)?.id ?? null };
}

/**
 * One fixture of the page read: its markup, what it shows and fills, the markers and the steps the read is handed, and the reading and tags it should answer.
 */
interface ReadFixture {

  readonly autofilled?: readonly string[];
  readonly html: string;
  readonly markers?: readonly string[];
  readonly name: string;
  readonly reading: Partial<LoginPageReading>;
  readonly shown: readonly string[];
  readonly steps?: SignInSteps;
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

// Sling TV's sign-in form, whose one control is a link typed submit and given the button role, with no button in the form.
const SLING_FORM = "<form><input id=\"u\" type=\"email\"><input id=\"p\" type=\"password\"><a id=\"s\" type=\"submit\" role=\"button\">Sign In</a></form>";

// The text of each plain button the submit rule reads on a page with no submit control, with whether it reads as the page's submit. These pages hold no form,
// and a Continue reads as a submit inside the login field's own form alone, so here it reads as none.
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
      reading: { password: { filled: false }, remember: { checked: false }, submit: { enabled: true } }, shown: [ "p", "rm", "s" ],
      steps: { remember: "input[name=\"rm\"]" }, tags: { password: "p", remember: "rm", submit: "s" } },
    { html: XFINITY_PASSWORD.replace("type=\"checkbox\"", "type=\"checkbox\" checked"), name: "Xfinity's password page with its keep-signed-in box declared and ticked",
      reading: { password: { filled: false }, remember: { checked: true }, submit: { enabled: true } }, shown: [ "p", "rm", "s" ],
      steps: { remember: "input[name=\"rm\"]" }, tags: { password: "p", remember: "rm", submit: "s" } },
    { html: XFINITY_PASSWORD, name: "Xfinity's password page with its keep-signed-in box declared and hidden",
      reading: { password: { filled: false }, submit: { enabled: true } }, shown: [ "p", "s" ], steps: { remember: "input[name=\"rm\"]" },
      tags: { password: "p", submit: "s" } },
    { html: XFINITY_PASSWORD, name: "a password page whose keep-signed-in box its sign-in record does not declare",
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
    { html: PROMPT, name: "a terms prompt's agree control over a marker", reading: { agree: true, entry: true }, shown: [ "ok", "in" ],
      steps: { agree: "#prompt button" }, tags: { agree: "ok", entry: "in" } },
    { html: PROMPT, name: "an agree control the page does not show", reading: { entry: true }, shown: ["in"], steps: { agree: "#prompt button" },
      tags: { entry: "in" } },
    { html: PROMPT, name: "an Agree button whose sign-in record declares no agree selector", reading: { entry: true }, shown: [ "ok", "in" ], tags: { entry: "in" } },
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
      tags: { password: "p", submit: "login" } },

    // A Continue the submit rule reads as the submit only when no other pass finds one and it stands in the login field's own form, its whole trimmed text the
    // word in any case. Every button is typed button unless the markup says otherwise.
    { html: "<form><input id=\"e\" type=\"email\"><input id=\"p\" type=\"password\"><button id=\"c\" type=\"button\">Continue</button></form>",
      name: "a sign-in form whose one button is a plain Continue, as Paramount+'s is", reading: { password: { filled: false }, submit: { enabled: true },
        username: { filled: false } }, shown: [ "e", "p", "c" ], tags: { password: "p", submit: "c", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\" type=\"submit\">Continue</button></form>",
      name: "an email form whose one button is a submit reading Continue, as Disney+'s is", reading: { submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "c" ], tags: { submit: "c", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\">Continue</button></form>", name: "an untyped Continue in the email field's form",
      reading: { submit: { enabled: true }, username: { filled: false } }, shown: [ "e", "c" ], tags: { submit: "c", username: "e" } },
    { html: "<div><input id=\"e\" type=\"email\"><button id=\"c\" type=\"button\">Continue</button></div>", name: "a plain Continue beside an email field in no form",
      reading: { username: { filled: false } }, shown: [ "e", "c" ], tags: { username: "e" } },
    { html: "<div id=\"banner\"><button id=\"c\" type=\"button\">Continue</button></div><form><input id=\"e\" type=\"email\"></form>",
      name: "a banner's plain Continue outside the email field's form", reading: { username: { filled: false } }, shown: [ "e", "c" ], tags: { username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\" type=\"button\">Continue</button><button id=\"s\" type=\"button\">Sign In</button></form>",
      name: "a plain Continue before a plain Sign In in the email field's form", reading: { submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "c", "s" ], tags: { submit: "s", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\" type=\"button\">Continue with Google</button></form>",
      name: "a plain Continue with Google in the email field's form", reading: { username: { filled: false } }, shown: [ "e", "c" ], tags: { username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\" type=\"button\">Continue</button></form>",
      name: "a hidden plain Continue in the email field's form", reading: { username: { filled: false } }, shown: ["e"], tags: { username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"c\" type=\"button\"> continue </button></form>",
      name: "a plain continue in lower case with spaces around it in the email field's form", reading: { submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "c" ], tags: { submit: "c", username: "e" } },
    { html: "<form><input id=\"e\" type=\"email\"><input id=\"p\" type=\"password\"><button id=\"c\" type=\"button\">CONTINUE</button></form>",
      name: "a plain CONTINUE in upper case in the sign-in form", reading: { password: { filled: false }, submit: { enabled: true }, username: { filled: false } },
      shown: [ "e", "p", "c" ], tags: { password: "p", submit: "c", username: "e" } },
    { html: "<div id=\"banner\"><button id=\"c\">Continue</button></div><form><input id=\"e\" type=\"email\"></form>",
      name: "a banner's untyped Continue outside the email field's form", reading: { username: { filled: false } }, shown: [ "e", "c" ], tags: { username: "e" } },

    // A control with the button role that is neither a button nor an input, which the submit rule reads as the submit only when no other pass finds one and it
    // stands shown in the login field's own form, its whole trimmed text a submit word.
    { html: SLING_FORM, name: "a sign-in form whose only control is a link with the button role reading Sign In, as Sling TV's is",
      reading: { password: { filled: false }, submit: { enabled: true }, username: { filled: false } }, shown: [ "u", "p", "s" ],
      tags: { password: "p", submit: "s", username: "u" } },
    { html: SLING_FORM.replace("role=\"button\"", "role=\"button\" aria-disabled=\"true\""), name: "a link with the button role marked aria-disabled",
      reading: { password: { filled: false }, submit: { enabled: false }, username: { filled: false } }, shown: [ "u", "p", "s" ],
      tags: { password: "p", submit: "s", username: "u" } },
    { html: "<form><input id=\"p\" type=\"password\"></form><a id=\"s\" type=\"submit\" role=\"button\">Sign In</a>",
      name: "a link with the button role reading Sign In outside the password field's form", reading: { password: { filled: false } }, shown: [ "p", "s" ],
      tags: { password: "p" } },
    { html: "<form><input id=\"p\" type=\"password\"><a id=\"s\" type=\"submit\" role=\"button\">Sign in with Google</a></form>",
      name: "a link with the button role reading Sign in with Google in the password field's form", reading: { password: { filled: false } },
      shown: [ "p", "s" ], tags: { password: "p" } },
    { html: "<form><input id=\"p\" type=\"password\"><div style=\"opacity: 0\"><a id=\"s\" type=\"submit\" role=\"button\">Sign In</a></div></form>",
      name: "a link with the button role at zero opacity in the password field's form, which the walk's own test would pass", reading: { password: { filled: false } },
      shown: [ "p", "s" ], tags: { password: "p" } },
    { html: "<div><input id=\"p\" type=\"password\"><a id=\"s\" type=\"submit\" role=\"button\">Sign In</a></div>",
      name: "a link with the button role reading Sign In beside a password field in no form", reading: { password: { filled: false } }, shown: [ "p", "s" ],
      tags: { password: "p" } },
    { html: SLING_FORM, name: "a link with the button role that a declared choice selector matches, which is never the submit",
      reading: { choice: true, password: { filled: false }, username: { filled: false } }, shown: [ "u", "p", "s" ], steps: { choice: "a[role=\"button\"]" },
      tags: { choice: "s", password: "p", username: "u" } },
    { html: "<form><input id=\"p\" type=\"password\"><a id=\"s\" type=\"submit\" role=\"button\">Sign In</a><button id=\"go\">Go</button></form>",
      name: "a link with the button role before an untyped submit button in the password field's form", reading: { password: { filled: false },
        submit: { enabled: true } }, shown: [ "p", "s", "go" ], tags: { password: "p", submit: "go" } },

    // A sign-in record's popup close and sign-in choice, read under the product's shown test, and the step controls no submit pass takes.
    { html: "<div id=\"ad\"><button id=\"x\" class=\"close\">Close</button></div><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>",
      name: "a popup's close control shown over a marker", reading: { close: true, entry: true }, shown: [ "x", "in" ], steps: { close: "#ad button.close" },
      tags: { close: "x", entry: "in" } },
    { html: "<div id=\"ad\" style=\"opacity: 0\"><button id=\"x\" class=\"close\">Close</button></div><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>",
      name: "a popup's close control at zero opacity, which the read leaves unread though the walk's own test would pass it", reading: { entry: true },
      shown: [ "x", "in" ], steps: { close: "#ad button.close" }, tags: { entry: "in" } },
    { html: "<div><input id=\"e\" type=\"email\"><div id=\"ad\" style=\"opacity: 0\"><button id=\"x\" class=\"close\">Close</button></div></div>",
      name: "a close selector's match at zero opacity beside an email field in no form, which is never the submit", reading: { username: { filled: false } },
      shown: [ "e", "x" ], steps: { close: "#ad button.close" }, tags: { username: "e" } },
    { html: "<div><button id=\"pwd\" data-testid=\"with-password\">Log in with password</button><button id=\"send\">Send me a link</button></div>",
      name: "a sign-in choice shown on a page with no field", reading: { choice: true }, shown: [ "pwd", "send" ],
      steps: { choice: "[data-testid=\"with-password\"]" }, tags: { choice: "pwd" } },
    { html: "<div style=\"opacity: 0\"><button id=\"pwd\" data-testid=\"with-password\">Log in with password</button></div>",
      name: "a sign-in choice inside a fully transparent container, which the read leaves unread", reading: {}, shown: ["pwd"],
      steps: { choice: "[data-testid=\"with-password\"]" }, tags: {} },
    { html: "<form><input id=\"e\" type=\"email\"><button id=\"pwd\" data-testid=\"with-password\">Log in with password</button><button id=\"c\" " +
      "type=\"button\">Continue</button></form>", name: "an untyped sign-in choice in the email field's form, which is never the submit",
    reading: { choice: true, submit: { enabled: true }, username: { filled: false } }, shown: [ "e", "pwd", "c" ],
    steps: { choice: "[data-testid=\"with-password\"]" }, tags: { choice: "pwd", submit: "c", username: "e" } },
    { html: "<div><input id=\"e\" type=\"email\"><button id=\"in\" class=\"sign-in\">Sign in</button></div>", markers: ["button.sign-in"],
      name: "an entry marker that is an untyped button beside an email field in no form, which is never the submit",
      reading: { entry: true, username: { filled: false } }, shown: [ "e", "in" ], tags: { entry: "in", username: "e" } }
  ];

  for(const fixture of fixtures) {

    test("reads " + fixture.name, () => {

      withDocument(fixture.html, () => {

        show(document, ...fixture.shown);
        autofill(...(fixture.autofilled ?? []));

        assert.deepEqual(readLoginPage(fixture.markers ?? ["a.sign-in"], fixture.steps ?? null), { ...NOTHING, ...fixture.reading },
          "the reading, booleans alone");
        assert.deepEqual(taggedIds(), { agree: null, choice: null, close: null, entry: null, password: null, remember: null, submit: null, terms: null,
          username: null, ...fixture.tags }, "the controls the read tagged");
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

      assert.deepEqual(readLoginPage(["a.sign-in"], { agree: "#prompt button" }), { ...NOTHING, agree: true, entry: true }, "the prompt and the marker beneath it");
      assert.deepEqual(tagged(LOGIN_TAG_SELECTORS.agree), { id: "ok", inShadow: true }, "the agree tag sits on its control inside the shadow root");
    });
  });

  test("reads a popup's close control inside an open shadow root, and tags it there", () => {

    withDocument("<div id=\"host\"></div><a id=\"in\" class=\"sign-in\" href=\"/login\">Sign in</a>", () => {

      const root = requireElement("#host").attachShadow({ mode: "open" });

      root.innerHTML = "<div id=\"ad\"><button id=\"x\" class=\"close\">Close</button></div>";
      show(root, "x");
      show(document, "in");

      assert.deepEqual(readLoginPage(["a.sign-in"], { close: "#ad button.close" }), { ...NOTHING, close: true, entry: true }, "the popup and the marker beneath it");
      assert.deepEqual(tagged(LOGIN_TAG_SELECTORS.close), { id: "x", inShadow: true }, "the close tag sits on its control inside the shadow root");
    });
  });

  // The address hCaptcha serves its check's frame from, in the shape Sling TV's sign-in page loaded it.
  const HCAPTCHA_FRAME = "https://newassets.hcaptcha.com/captcha/v1/x/static/hcaptcha.html";

  // Each frame the human check reads, with its src attribute, none for a frame carrying no src, the hosts the read is handed, none for a read handed no hosts,
  // and whether it reads as a human check.
  const frames: readonly { readonly checks: boolean; readonly hosts?: readonly string[]; readonly name: string; readonly shown: boolean; readonly src?: string }[] = [

    { checks: true, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame hCaptcha serves from a subdomain of its host as a human check", shown: true,
      src: HCAPTCHA_FRAME },
    { checks: true, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame at hCaptcha's own host as a human check", shown: true, src: "https://hcaptcha.com/" },
    { checks: false, hosts: HUMAN_CHECK_HOSTS, name: "a frame hCaptcha serves with no size as no human check", shown: false, src: HCAPTCHA_FRAME },
    { checks: false, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame at a host whose name ends in hCaptcha's with no dot before it as no human check",
      shown: true, src: "https://nothcaptcha.com/" },
    { checks: false, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame a provider off the list serves as no human check", shown: true,
      src: "https://www.google.com/recaptcha/api2/anchor" },
    { checks: false, name: "a shown frame hCaptcha serves, in a read handed no hosts, as no human check", shown: true, src: HCAPTCHA_FRAME },
    { checks: false, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame with no address as no human check", shown: true },
    { checks: false, hosts: HUMAN_CHECK_HOSTS, name: "a shown frame whose address does not parse as no human check", shown: true, src: "http://[" }
  ];

  for(const frame of frames) {

    test("reads " + frame.name, () => {

      withDocument("<iframe id=\"f\"" + ((frame.src === undefined) ? "" : " src=\"" + frame.src + "\"") + "></iframe>", () => {

        if(frame.shown) {

          show(document, "f");
        }

        assert.deepEqual((frame.hosts === undefined) ? readLoginPage(["a.sign-in"]) : readLoginPage(["a.sign-in"], null, frame.hosts),
          { ...NOTHING, humanCheck: frame.checks }, "the reading, booleans alone");
        assert.equal(requireElement("#f").getAttribute("data-prismcast-login"), null, "the frame carries no tag");
      });
    });
  }

  test("reads a shown frame hCaptcha serves inside an open shadow root as a human check", () => {

    withDocument("<div id=\"host\"></div>", () => {

      const root = requireElement("#host").attachShadow({ mode: "open" });

      root.innerHTML = "<iframe id=\"f\" src=\"" + HCAPTCHA_FRAME + "\"></iframe>";
      show(root, "f");

      assert.deepEqual(readLoginPage(["a.sign-in"], null, HUMAN_CHECK_HOSTS), { ...NOTHING, humanCheck: true }, "the frame inside the shadow root");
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
