/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tvEverywhereLogin.test.ts: Unit tests for tvEverywhereLogin.ts, the TV Everywhere login of a channel website through a TV provider the person is logged in
 * to. It opens its page through the shared page helper, which would launch a real Chrome; the driver takes the helper's members, every gate it reads, the start
 * verb, the page's load, the single sign-in read, the click, the guide read it asks for and the running version as an injected TvEverywhereLoginDeps parameter, so
 * the rows substitute stubs at that boundary and never drive a browser. The helper is real, so its page is muted, held under the site's domain and closed as
 * production does it, and the network watch is real, so a row's answers reach it as Puppeteer's response events.
 *
 * The health store is real and established on a clock of its own, so a row raises a site's mark through it into the trigger, and the start a TV Everywhere login
 * writes lands in a real health.json. Every timer the driver arms runs on one TestClock, so a row drives one by stepping it; the one wait outside it is the start's
 * write, which every step lets finish before it advances the clock.
 *
 * The page double answers each read of the TV Everywhere login's page with the view the row has set, the view a row changes as it clicks or as time passes, so a
 * row states exactly what the page showed at each read; each window a row opens is a page double of its own. The page read itself, readTvEverywhereLoginPage, runs
 * directly in the test process against a synthetic happy-dom document, whose layout and hit test the rows stub, since happy-dom computes neither, and a window
 * of Google's consent page showing an input answers each read by running it over that page, so the read's own rule decides what the try does there.
 */

import { ARM_DELAY_MS, ATTEMPT_CAP_MS, ATTEMPT_DEADLINE_MS, PAGE_WAIT_MS, REARM_DELAY_MS } from "./automaticLogin/automaticLogin.ts";
import type { Browser, HTTPResponse, Page } from "puppeteer-core";
import { CONTAINER_SEARCH_DEPTH, LOGIN_WATCH_HOLD_MS, LOGIN_WATCH_INTERVAL_MS } from "../signIn/blockedPage.ts";
import { CURRENT_SCHEMA_VERSION, useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";
import type { FakePage, PendingPageCall } from "../../testing.helpers.ts";
import { LOG, getPackageVersion, getStreamId, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import type { Nullable, ResolvedChannel, SignInSubject } from "../../types/index.ts";
import type { SignInPageRule, SignInWatchAnswer } from "../signIn/signInState.ts";
import { TV_EVERYWHERE_LOGIN_TAG_SELECTORS, installTvEverywhereLoginTrigger, needsLink, noteTvEverywhereLoginWindowEnd, readTvEverywhereLoginPage,
  retryTvEverywhereLogins, setTvEverywhereLoginStopObserver, stopTvEverywhereLogin } from "./tvEverywhereLogin.ts";
import { TV_PROVIDERS, getSignIn } from "../../providers/registry.ts";
import { TestClock, settle, waitUntil } from "homebridge-plugin-utils/testing";
import type { TvEverywhereLoginCover, TvEverywhereLoginDeps, TvEverywhereLoginGoogleRead, TvEverywhereLoginPageReading, TvEverywhereLoginReadOptions,
  TvEverywhereLoginSearchRead } from "./tvEverywhereLogin.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { clearSignInNeedsLogin, endTvEverywhereLogin, getLinkEntry, getSignInState, liftTvEverywhereLoginEnd, markSignInNeedsLogin, markSignInVerified,
  noteTvEverywhereLoginProvider, recordTvEverywhereLoginStart } from "../../config/services/health/signInHealth.ts";
import { installLoginAlertBridge, refreshLoginAlert } from "../../routes/root/loginAlert.ts";
import { isAutomaticLoginInEffect, setServiceOrder } from "../../config/services/services.ts";
import { isHealthStateLoaded, loadHealthState } from "../../config/services/health/healthFile.ts";
import { makeFakePage, makePageRequest, makePageResponse, stubRect, withDocument } from "../../testing.helpers.ts";
import { CMP_REGISTRY } from "../page/consent.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { CaptureImpairment } from "../chrome/browserSupervisor.ts";
import type { LoginAlertView } from "../../routes/root/loginAlert.shared.ts";
import { SIGN_IN_PAGE_RULE } from "../signIn/signInState.ts";
import type { StartOverlayHandlingOptions } from "../page/consent.ts";
import type { StreamRegistryEntry } from "../../streaming/registry.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { getHealthFilePath } from "../../config/paths.ts";
import { makeRegistryEntry } from "../../streaming/registry.helpers.ts";
import { markSourcePlayed } from "../../config/services/health/sourceHealth.ts";
import { subscribeToStatus } from "../../streaming/statusEmitter.ts";
import { writeFile } from "node:fs/promises";

// The instant every row's clock starts at.
const START = 1700000000000;

// The instant a row's first fire writes its start at, the arm delay out from the rows' start, which the start's stamp carries.
const STARTED_AT = START + ARM_DELAY_MS;

// The running PrismCast version, which stamps every end a row writes and which the walk of the retries reads unless a row stands in another.
const VERSION = getPackageVersion();

// How far each step of a row's run advances the clock, and the macrotask boundaries a row crosses after each, so every continuation a step released has run.
const STEP_MS = 100;
const SETTLE_TURNS = 3;

// How long a row holds the return load between tries before its navigation commits or fails, several turns of the walk's cadence.
const RETURN_COMMIT_MS = 2000;

// The longest a linked page's hold lasts, counted from its start, as the module declares the bound it keeps to itself.
const LINK_HOLD_MS = 10000;

// The stand-in channel website: its registrable domain, the channel listed there, and the site as the sign-in subject its mark is kept under. No builtin row
// names the domain, so its channels read as a channel website's.
const SITE_DOMAIN = "stub-tve.test";
const SITE_URL = "https://www." + SITE_DOMAIN + "/live";
const SITE: SignInSubject = { domain: SITE_DOMAIN, kind: "site" };
const SITE_CHANNEL = { name: "Stub TVE", url: SITE_URL } as ResolvedChannel;

// A second channel website, for the rows that need two.
const OTHER_DOMAIN = "stub-other.test";
const OTHER: SignInSubject = { domain: OTHER_DOMAIN, kind: "site" };
const OTHER_CHANNEL = { name: "Stub Other", url: "https://www." + OTHER_DOMAIN + "/live" } as ResolvedChannel;

// The Adobe REST profiles answer the network watch reads, the family ESPN's and NBC's linked pages answer.
const PROFILES_URL = "https://api.auth.adobe.com/api/v2/stubtve/profiles";

// The Adobe REST authorize answer of the same site, the site's own use of its link once the profiles answer shows the provider's login took.
const AUTHORIZE_URL = "https://api.auth.adobe.com/api/v2/stubtve/decisions/authorize/StubTV";

// The Adobe classic session answer a site on Adobe's classic sign-in receives once the provider's login completes, which shows that login took.
const SESSION_URL = "https://sp.auth.adobe.com/adobe-services/session";

// The hosts Warner Bros. Discovery's platform answers its user question from, Food Network's and Discovery Networks', whose answer for an account signed in
// through its TV provider shows that the provider's login took.
const PLATFORM_HOSTS = [ "default.tve-amer.prd.api.bolt.foodnetwork.com", "default.tve-amer.prd.api.bolt.discovery.com" ] as const;

// The debug category every TV Everywhere login line logs under.
const CATEGORY = "browser:tvEverywhereLogin";

// The stop line's format.
const STOP_LINE = "PrismCast couldn't finish linking %s to your TV provider automatically (%s). Log in to %s from the alert at the top of PrismCast's web page.";

// The opening of the debug line every unfinished end logs.
const UNFINISHED_DEBUG = "The TV Everywhere login of %s ended unfinished";

// What a page shows a read of it, as readTvEverywhereLoginPage answers: what covers the link control, or null for no control, whether a password or email field shows,
// whether the focus rests on the picker's search box, whether the control of the act a read looks for on Google's pages shows, whether a label counts as a
// tile, the picker showing, whether the picker offers its search box, and what covers the provider's tile, or null for no tile.
type View = TvEverywhereLoginPageReading;

// A page showing nothing the TV Everywhere login reads.
const NOTHING: View = { control: null, field: false, focused: false, google: false, picker: false, searchBox: false, tile: null };

// One click the TV Everywhere login made: the clock's reading, the page, the control it resolved and the options it passed.
interface Click {

  readonly at: number;
  readonly options: unknown;
  readonly page: Page;
  readonly target: string;
}

// The mutable state the stubs read, so a row shapes each gate, each page and each answer by assignment. Every row starts from the state beforeEach writes.
let afterClick: (target: string) => void = () => { /* The page stays as it is. */ };
let afterType: (text: string) => void = () => { /* The picker stays as it is. */ };
let answerGoto: (call: PendingPageCall<Nullable<HTTPResponse>>) => void = (call) => { call.resolve(null); };
let browserConnected = true;
let clicks: Click[] = [];
let clock = new TestClock(START);
let deps: TvEverywhereLoginDeps;
let duringSettle: (target: string) => void = () => { /* Nothing comes on during a click's settle. */ };
let enabled = new Set<string>();
let guideReads: string[] = [];
let healthLoaded: Nullable<boolean> = null;
let heldIds = new Set<string>();
let impairment: Nullable<CaptureImpairment> = null;
let listed = new Map<string, Nullable<ResolvedChannel>>();
let loads: { at: number; url: string }[] = [];
let loginOnScreen = false;
let missed = new Set<string>();
let onLoad: (fake: FakePage, url: string) => void = () => { /* The load brings no answer. */ };
let overlayOptions: StartOverlayHandlingOptions[] = [];
let pendingWrites = 0;
let readAnswered: (options: TvEverywhereLoginReadOptions) => void = () => { /* The read is answered with nothing more. */ };
let runningVersion = VERSION;
let shuttingDown = false;
let siteReads = 0;
let siteVerdict: "confirmed" | "loggedOut" | "unconfirmed" = "unconfirmed";
let startAnswer: Nullable<boolean> = null;
let stops = 0;
let streams: StreamRegistryEntry[] = [];

// The clock's reading as the stop observer was last told, the instant the latest stop was written at, which that stop's stamp carries; null until told.
let toldAt: Nullable<number> = null;
let tabs: FakePage[] = [];
let view: View = NOTHING;

// The clock the health store runs on, and the teardowns for that establishment and for the trigger each row installs.
let healthClock = new TestClock(START);
let disposeHealthStore: () => Promise<void>;
let uninstallTrigger: () => void;

/**
 * Answers a read of a page by the view handed: the cover only for a read looking for the link control, the tile only for a read looking for one, the search box
 * only for a field read, the focus only for a focus read, the picker only for a picker read, and the act's control on Google's pages only for a read looking
 * for an act.
 * @param call - The evaluate call.
 * @param shows - What the page shows.
 */
function answerRead(call: PendingPageCall<unknown>, shows: View): void {

  const name = (call.args[0] as { name: string }).name;

  if(name !== "readTvEverywhereLoginPage") {

    call.reject(new Error("The TV Everywhere login page double does not answer " + name + "."));

    return;
  }

  const options = call.args[1] as TvEverywhereLoginReadOptions;

  call.resolve({ control: (options.control === null) ? null : shows.control, field: shows.field, focused: (options.search === "focus") && shows.focused,
    google: (options.google !== null) && shows.google, picker: options.picker && shows.picker, searchBox: (options.search === "field") && shows.searchBox,
    tile: (options.tile === null) ? null : shows.tile } satisfies TvEverywhereLoginPageReading);
  readAnswered(options);
}

/**
 * Builds a TV Everywhere login's tab on makeFakePage: every read answered with the row's view, the mute script answered, a navigation that tells the row's load
 * hook and then goes to the row's goto hook, which settles it at once unless the row holds it to settle later, so an answer a row hands the load hook arrives
 * during the load, and a text answered once it tells the row's text hook.
 * @returns The tab's double.
 */
function makeTab(): FakePage {

  const fake: FakePage = makeFakePage({

    clock,
    documentReadyState: "complete",
    onEvaluate: (call): void => {

      if(fake.page.isClosed()) {

        call.reject(new Error("Protocol error (Runtime.callFunctionOn): Target closed."));

        return;
      }

      answerRead(call, view);
    },
    onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "mute" }); },
    onGoto: (call): void => {

      onLoad(fake, String(call.args[0]));
      answerGoto(call);
    },
    onSendCharacter: (call): void => {

      afterType(String(call.args[0]));
      call.resolve(undefined);
    },
    url: SITE_URL
  });

  tabs.push(fake);

  return fake;
}

/**
 * The latest TV Everywhere login's tab.
 * @returns The tab's double.
 */
function tab(): FakePage {

  const latest = tabs.at(-1);

  assert.ok(latest, "a TV Everywhere login opened its page");

  return latest;
}

/**
 * Opens a window, at an address and showing a view, as a site's provider picker opens a provider's sign-in: from the latest tab, or from a window the row names,
 * as a provider's window opens one of its own.
 * @param url - The window's committed address.
 * @param shows - What the window shows, or a reading of it at each read for a window whose page changes.
 * @param opener - The page that opens the window; defaults to the latest tab.
 * @returns The window's double.
 */
function openWindow(url: string, shows: View | (() => View) = NOTHING, opener: FakePage = tab()): FakePage {

  const window = makeFakePage({ clock, onEvaluate: (call): void => { answerRead(call, (typeof shows === "function") ? shows() : shows); }, url });

  opener.emit("popup", window.page);

  return window;
}

/**
 * Builds the driver's dependency set around a clock. Each gate reads the mutable state above at call time, and so does the running version; the start is the
 * real store's, handed the instant the driver stamps it with, unless a row answers it, and every write of it is counted while it is in flight; the load records
 * itself and goes through the page's navigation; the single sign-in read answers the row's verdict; the click runs the row's settle hook and then reads the
 * gate it was handed, as the real click reads it once its settle has passed, a click its gate refuses answering false, and a click on a target the row has miss
 * answering false as a click whose hit test fails does; and each click that goes out, the guide read and the overlay poll record what they were asked. Typed as
 * the production port so the doubles cannot drift.
 * @returns The dependencies.
 */
function makeDeps(): TvEverywhereLoginDeps {

  return {

    clickSelectorByCoordinate: async (page, selector, options): Promise<boolean> => {

      const target = Object.entries(TV_EVERYWHERE_LOGIN_TAG_SELECTORS).find(([ , tag ]) => tag === selector)?.[0] ?? selector;

      duringSettle(target);

      if((options?.mayClick?.() === false) || missed.has(target)) {

        return false;
      }

      clicks.push({ at: clock.now(), options, page, target });
      afterClick(target);

      return true;
    },
    clock,
    createDiscoveryPage: async (): Promise<Page> => makeTab().page,
    emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
    getAllStreams: (): StreamRegistryEntry[] => streams,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
    getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
    getPackageVersion: (): string => runningVersion,
    isAutomaticLoginInEffect: (tag: string): boolean => enabled.has(tag),
    isBackgroundPageHeld: (id: string): boolean => heldIds.has(id),
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => shuttingDown,
    isHealthStateLoaded: (): boolean => healthLoaded ?? isHealthStateLoaded(),
    isLoginOnScreen: (): boolean => loginOnScreen,
    loadDocument: async (page, url): Promise<void> => {

      loads.push({ at: clock.now(), url });

      await page.goto(url);
    },
    readListedSubjectChannels: () => ({ signIns: new Map(), sites: listed }),
    readSignInOnce: async (): Promise<SignInWatchAnswer> => {

      siteReads++;

      return { last: null, reading: { verdict: siteVerdict } };
    },
    recordTvEverywhereLoginStart: async (subject: SignInSubject, at?: number): Promise<boolean> => {

      pendingWrites++;

      try {

        return startAnswer ?? await recordTvEverywhereLoginStart(subject, at);
      } finally {

        pendingWrites--;
      }
    },
    registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
    requestServiceReads: (slugs: ReadonlySet<string>): void => { guideReads.push(...slugs); },
    startOverlayHandling: async (_page, _profile, options): Promise<void> => { overlayOptions.push(options); },
    syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
    unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
  };
}

/**
 * Lets a start's write land, then advances the clock and lets every continuation the advance released run.
 * @param ms - How far to advance.
 */
async function step(ms: number): Promise<void> {

  await waitUntil(() => pendingWrites === 0, { description: "the TV Everywhere login's start to land" });

  clock.advance(ms);

  await settle(SETTLE_TURNS);
}

/**
 * Runs the clock forward in short steps, so each wait the TV Everywhere login registers after the last one fired is reached in turn.
 * @param ms - How far to run.
 */
async function runFor(ms: number): Promise<void> {

  for(let ran = 0; ran < ms; ran += STEP_MS) {

    // eslint-disable-next-line no-await-in-loop -- Each step has to settle before the next one advances the clock.
    await step(STEP_MS);
  }
}

/**
 * Runs the clock forward in short steps until a condition holds, failing by name past a bound.
 * @param done - The condition.
 * @param description - What the run waits for.
 */
async function runUntil(done: () => boolean, description: string): Promise<void> {

  for(let ran = 0; !done(); ran += STEP_MS) {

    assert.ok(ran < (ATTEMPT_CAP_MS * 2), "the TV Everywhere login never reached " + description);

    // eslint-disable-next-line no-await-in-loop -- Each step has to settle before the next one advances the clock.
    await step(STEP_MS);
  }

  await settle(SETTLE_TURNS);
}

/**
 * Runs the latest TV Everywhere login until its page has closed and it has settled.
 */
async function runToEnd(): Promise<void> {

  await runUntil(() => tab().closes.length > 0, "its page's close");
  await settle(SETTLE_TURNS);
}

/**
 * Marks the site at its TV provider link and fires the TV Everywhere login it arms.
 * @param subject - The site; defaults to the rows' site.
 */
async function markAndFire(subject: SignInSubject = SITE): Promise<void> {

  markSignInNeedsLogin(subject, { providerLink: true });

  await step(ARM_DELAY_MS);
}

/**
 * Marks TV providers logged in, through the store's verified mark a guide read makes.
 * @param ids - The providers' sign-in record ids.
 */
function loggedIn(...ids: string[]): void {

  for(const id of ids) {

    markSignInVerified({ id, kind: "signIn" });
  }
}

/**
 * Builds the Adobe REST profiles answer of a linked page, a regular profile that has not yet expired, or of an unlinked one, a profiles object holding none.
 * @param linked - Whether the page is linked.
 * @returns The answer.
 */
function profilesAnswer(linked: boolean): HTTPResponse {

  const profiles = linked ? { StubTV: { notAfter: clock.now() + 86400000, type: "regular" } } : {};

  return makePageResponse({ body: JSON.stringify({ profiles }), url: PROFILES_URL });
}

/**
 * Builds the Adobe REST authorize answer of a linked page, a decision authorized under its provider.
 * @returns The answer.
 */
function authorizeAnswer(): HTTPResponse {

  return makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: true, mvpd: "StubTV" }] }), method: "POST", url: AUTHORIZE_URL });
}

/**
 * Builds the Adobe classic session answer of a page whose provider's login completed, a sign-in token naming its provider.
 * @returns The answer.
 */
function sessionAnswer(): HTTPResponse {

  return makePageResponse({ body: "<result><authnToken>stub-token-StubTV</authnToken><userMeta>stub</userMeta></result>", method: "POST", url: SESSION_URL });
}

/**
 * Builds the platform's user answer on one of its hosts for an account signed in through its TV provider, which confirms the link.
 * @param host - The host.
 * @returns The answer.
 */
function userAnswer(host: string): HTTPResponse {

  return makePageResponse({ body: JSON.stringify({ data: { attributes: { anonymous: false, authProviders: ["gauth"] }, id: "stub-user", type: "user" } }),
    url: "https://" + host + "/users/me" });
}

/**
 * Has the site answer on its TV provider link a step after the click that asks for it, since an answer can only follow the click that brought it.
 * @param linked - Whether the answer reads the site linked.
 */
function answerSoon(linked: boolean): void {

  clock.schedule(() => { tab().emit("response", profilesAnswer(linked)); }, STEP_MS);
}

/**
 * The targets the TV Everywhere login clicked, in order.
 * @returns The targets.
 */
function clicked(): string[] {

  return clicks.map(({ target }) => target);
}

/**
 * The texts the TV Everywhere login typed on every tab it opened, in order.
 * @returns The texts.
 */
function typed(): string[] {

  return tabs.flatMap((fake) => fake.sentCharacters.map((call) => String(call.args[0])));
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
 * Reads the arguments of each call a mocked logger method received.
 * @param mock - The mocked method.
 * @returns Each call's arguments.
 */
function linesOf(mock: { mock: { calls: { arguments: unknown[] }[] } }): unknown[][] {

  return mock.mock.calls.map((call) => call.arguments);
}

/**
 * The reasons a TV Everywhere login's skip lines gave, in order.
 * @param debug - The debug mock.
 * @returns The reasons.
 */
function skips(debug: { mock: { calls: { arguments: unknown[] }[] } }): string[] {

  return linesOf(debug).filter((line) => String(line[1]).startsWith("Skipping the TV Everywhere login")).map((line) => String(line[3]));
}

/**
 * The stops the warn mock carries, each as its evidence.
 * @param warn - The warn mock.
 * @returns The evidence of each stop line.
 */
function stopEvidence(warn: { mock: { calls: { arguments: unknown[] }[] } }): string[] {

  return linesOf(warn).filter((line) => line[0] === STOP_LINE).map((line) => String(line[2]));
}

/**
 * The names the debug mock's unfinished lines were given, one per unfinished end.
 * @param debug - The debug mock.
 * @returns The name each unfinished end logged.
 */
function unfinishedEnds(debug: { mock: { calls: { arguments: unknown[] }[] } }): unknown[] {

  return linesOf(debug).filter((line) => String(line[1]).startsWith(UNFINISHED_DEBUG)).map((line) => line[2]);
}

// One debug line a row recorded: the clock's reading as it was logged, and its arguments.
interface TimedLine {

  readonly at: number;
  readonly line: unknown[];
}

/**
 * Mocks the logger's debug for a row, as mockLog does, recording each line with the clock's reading as it was logged, so a row reads when a hold began, and
 * hands each line to the row's hook as it is logged, so a row can act at the instant a line marks.
 * @param t - The row's test context.
 * @param onLine - What the row does as each line is logged; defaults to nothing.
 * @returns The lines, in the order they were logged.
 */
function recordDebug(t: TestContext, onLine: (line: readonly unknown[]) => void = () => { /* The row reads the lines alone. */ }): TimedLine[] {

  const lines: TimedLine[] = [];

  t.mock.method(LOG, "debug", (...line: unknown[]): void => {

    lines.push({ at: clock.now(), line });
    onLine(line);
  });

  return lines;
}

/**
 * Whether a debug line is the one a linked page's hold logs as it begins.
 * @param line - The line's arguments.
 * @returns True for the hold's line.
 */
function isHoldLine(line: readonly unknown[]): boolean {

  return String(line[1]).startsWith("Holding the page of");
}

/**
 * The holds of a linked page the recorded lines show, each as the clock's reading as it began and the provider its line names.
 * @param lines - The recorded lines.
 * @returns The holds, in the order they began.
 */
function holdsIn(lines: readonly TimedLine[]): { at: number; provider: unknown }[] {

  return lines.filter(({ line }) => isHoldLine(line)).map(({ at, line }) => ({ at, provider: line[3] }));
}

/**
 * Runs the latest TV Everywhere login until its linked page's hold has begun or its page has closed, whichever comes first, so a login that holds nothing ends
 * the run at its close rather than running the clock out.
 * @param lines - The lines recordDebug records.
 */
async function runToHold(lines: readonly TimedLine[]): Promise<void> {

  await runUntil(() => (holdsIn(lines).length > 0) || (tab().closes.length > 0), "its page's hold or its close");
}

// The box every element a read's fixture lays out reports.
const BOX = { height: 40, width: 120, x: 10, y: 10 };

/**
 * Lays out every element of the fixture, so each reads as shown, and has the hit test answer the element a selector names, or else the tagged tile, or the
 * tagged control where no tile is tagged. A read tags the tile only after it has read the control's cover, so each cover read finds its own target painted.
 * @param painted - The selector of the element painted at the center of the control or the tile, or null for the tagged target itself.
 */
function layOut(painted: Nullable<string> = null): void {

  for(const element of Array.from(document.querySelectorAll("*"))) {

    stubRect(element, BOX);
    (element as unknown as { scrollIntoView: () => void }).scrollIntoView = (): void => { /* The box stays where it is. */ };
  }

  const paintedAt = (): Nullable<Element> => (painted === null) ? (document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]") ??
    document.querySelector("[data-prismcast-tv-everywhere-login=\"control\"]")) : document.querySelector(painted);

  (document as unknown as { elementFromPoint: () => Nullable<Element> }).elementFromPoint = paintedAt;
}

/**
 * Builds Google's consent page: a heading, "See access details", and the Continue control with its Cancel first held the levels given above it.
 * @param heading - The heading's text.
 * @param levels - How many levels above the Continue the element holding the Cancel first stands.
 * @param cancel - The Cancel control's markup, or none.
 * @param more - Markup beside the Cancel, a second Continue or an input among it.
 * @returns The page's markup.
 */
function consentPage(heading: string, levels: number, cancel = "<button>Cancel</button>", more = ""): string {

  return "<h1>" + heading + "</h1><a href=\"#\">See access details</a>" + "<div>".repeat(levels) + "<button>Continue</button>" + "</div>".repeat(levels - 1) +
    cancel + more + "</div>";
}

beforeEach(async () => {

  afterClick = (target: string): void => {

    // A link control's click draws the picker with the provider's tile in it.
    if(target === "control") {

      view = { ...view, tile: "clear" };
    }
  };
  afterType = (): void => { /* The picker stays as it is. */ };
  answerGoto = (call): void => { call.resolve(null); };
  browserConnected = true;
  clicks = [];
  clock = new TestClock(START);
  deps = makeDeps();
  duringSettle = (): void => { /* Nothing comes on during a click's settle. */ };
  enabled = new Set<string>(["direct"]);
  guideReads = [];
  healthLoaded = null;
  heldIds = new Set<string>();
  impairment = null;
  listed = new Map([ [ SITE_DOMAIN, SITE_CHANNEL ], [ OTHER_DOMAIN, OTHER_CHANNEL ] ]);
  loads = [];
  loginOnScreen = false;
  missed = new Set<string>();
  onLoad = (): void => { /* The load brings no answer. */ };
  overlayOptions = [];
  pendingWrites = 0;
  readAnswered = (): void => { /* The read is answered with nothing more. */ };
  runningVersion = VERSION;
  shuttingDown = false;
  siteReads = 0;
  siteVerdict = "unconfirmed";
  startAnswer = null;
  stops = 0;
  streams = [];
  tabs = [];
  toldAt = null;
  view = { ...NOTHING, control: "clear" };

  // The store's flush debounce arms on a clock of its own, which no row advances, so the debounce never writes behind a row; the start's own write is the one
  // write a row makes, and the teardown's flush lands the rest. An end stamped on that clock would read the rows' start forever, so a stamp a row reads off the
  // rows' clock is one the driver took from its own dependencies.
  healthClock = new TestClock(START);
  disposeHealthStore = await useHealthStoreOnClock(healthClock);
  uninstallTrigger = installTvEverywhereLoginTrigger(deps);
  setTvEverywhereLoginStopObserver(() => {

    stops++;
    toldAt = clock.now();
  });
  setServiceOrder([]);
});

afterEach(async () => {

  // The slots are module state, so every row ends with the stop the exit sequence runs, leaving the module as a new process finds it.
  uninstallTrigger();
  stopTvEverywhereLogin();
  setServiceOrder([]);
  await settle(SETTLE_TURNS);
  await waitUntil(() => pendingWrites === 0, { description: "the TV Everywhere login's start to land" });
  await disposeHealthStore();
});

describe("TV Everywhere login - the trigger", () => {

  test("a site's TV provider link mark arms one TV Everywhere login the arm delay out while the switch is on, and a repeat mark arms nothing more", async () => {

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });

    await step(ARM_DELAY_MS - STEP_MS);

    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(tabs.length, 0, "nothing opens before the arm delay");

    await step(STEP_MS);
    await settle(SETTLE_TURNS);

    assert.equal(tabs.length, 1, "the fire opens one page");
    assert.deepEqual(loads.map(({ url }) => url), [SITE_URL], "at the listed channel's address");

    await runFor(ARM_DELAY_MS);

    assert.equal(tabs.length, 1, "the repeat mark armed nothing more");
  });

  test("arms nothing with the switch off, or for a mark carrying an ask", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    enabled = new Set<string>();

    await markAndFire();
    await runFor(ARM_DELAY_MS);

    enabled = new Set<string>(["direct"]);
    markSignInNeedsLogin(SITE, { ask: "oneTimeCode", providerLink: true });

    await runFor(ARM_DELAY_MS * 2);

    assert.equal(tabs.length, 0, "no TV Everywhere login opened a page");
    assert.deepEqual(skips(debug), [], "and nothing was armed for a fire to drop");
  });

  test("a youtube.com channel website marked at its own sign-in arms nothing, and the same site marked later at a link wall arms its TV Everywhere login",
    async (t) => {

      const { debug } = mockLog(t);
      const youtube: SignInSubject = { domain: "youtube.com", kind: "site" };
      const channel = { name: "A YouTube Channel", url: "https://www.youtube.com/@stubchannel/live" } as ResolvedChannel;

      loggedIn("hulu");
      listed.set("youtube.com", channel);
      markSignInNeedsLogin(youtube);

      await runFor(ARM_DELAY_MS * 2);

      assert.equal(tabs.length, 0, "a mark at the site's own sign-in carries no kind and arms nothing");
      assert.deepEqual(skips(debug), [], "not even a slot its fire would drop");

      await markAndFire(youtube);
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 1, "the link wall's mark arms its TV Everywhere login");
    });

  test("a mark whose fire found no TV provider logged in arms again when a TV provider reads logged in, and its TV Everywhere login tries that provider",
    async (t) => {

      const { debug } = mockLog(t);

      await markAndFire();
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 0, "the fire found no TV provider logged in and opened no page");
      assert.deepEqual(skips(debug), ["no TV provider it could link through reads logged in"], "its skip line gives that reason");

      loggedIn("hulu");

      await step(ARM_DELAY_MS);
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 1, "the provider's verified reading armed the standing mark, and its fire opened the site's page");
      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Opening %s to link")).map((line) => line[4]), ["Hulu"],
        "the TV Everywhere login tries the provider that read logged in");
    });

  test("a site whose last TV Everywhere login clicked is not tried again when a TV provider reads logged in, so a provider's every play clicks nothing twice",
    async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile" ], "the first TV Everywhere login clicked its link control and the provider's tile");

      loggedIn("hulu");

      await runFor(ARM_DELAY_MS + REARM_DELAY_MS);

      assert.equal(tabs.length, 1, "no second page opened");
      assert.deepEqual(skips(debug), ["the end of its last TV Everywhere login stands until a confirmed reading, a login of the site or its retry lifts it"],
        "the provider's reading armed the standing mark once, and its fire dropped at the end gate");
    });

  test("a slot armed at a link wall drops at the fire when the site was marked at its own sign-in before it", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });
    markSignInNeedsLogin(SITE);

    await runFor(ARM_DELAY_MS * 2);

    assert.equal(tabs.length, 0, "the fire opened no page");
    assert.deepEqual(skips(debug), ["it does not read as needing its TV provider link"], "the fire's gate read the mark afresh");
  });

  test("the fire runs outside the marking tune's stream context, so that stream's end during the TV Everywhere login leaves its page calls answering", async () => {

    const controller = new AbortController();
    const seen: (string | undefined)[] = [];

    loggedIn("hulu");
    deps = { ...deps, isGracefulShutdown: (): boolean => {

      seen.push(getStreamId());

      return false;
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);
    registerAbortController("tune-link", controller);

    try {

      // The mark and the clock's advance each run inside the tune's context, so a timer that keeps the context it was armed in fires inside it.
      await runWithStreamContext({ streamId: "tune-link" }, async () => {

        markSignInNeedsLogin(SITE, { providerLink: true });

        await step(ARM_DELAY_MS);
      });

      // The tune's stream ends as the TV Everywhere login opens its page.
      controller.abort();

      await runUntil(() => clicked().includes("control"), "its link control's click");
    } finally {

      unregisterAbortController("tune-link");
    }

    assert.deepEqual(seen.slice(0, 2), [ undefined, undefined ], "the trigger and the fire each read no stream context");
  });
});

describe("TV Everywhere login - the reading of a mark", () => {

  test("needsLink reads a site's mark at its TV provider link and a sign-in record's mark with no ask as needing a link, and no mark carrying an ask", () => {

    // Every switch is off, so no mark below arms a TV Everywhere login and the row reads the rule the login alert shares with the trigger and the fire.
    enabled = new Set<string>();

    const fox: SignInSubject = { id: "foxone", kind: "signIn" };

    markSignInNeedsLogin(SITE, { providerLink: true });

    assert.equal(needsLink(SITE), true, "a site marked at its TV provider link needs its link");

    markSignInNeedsLogin(SITE);

    assert.equal(needsLink(SITE), false, "a site marked at its own sign-in needs none");

    markSignInNeedsLogin(SITE, { ask: "zipCode" });

    assert.equal(needsLink(SITE), false, "nor does a site whose mark carries an ask");

    markSignInNeedsLogin(fox);

    assert.equal(needsLink(fox), true, "a sign-in record marked with no ask needs its link");

    markSignInNeedsLogin(fox, { ask: "zipCode" });

    assert.equal(needsLink(fox), false, "and one whose mark carries an ask needs none");
  });
});

describe("TV Everywhere login - the fire's gates", () => {

  // Each gate that drops the slot, the condition a row sets for it, and the reason its skip line gives, in the gates' order.
  const DROPS: readonly (readonly [ string, () => void, string ])[] = [
    [ "a shutdown", (): void => { shuttingDown = true; }, "PrismCast is shutting down" ],
    [ "no browser", (): void => { browserConnected = false; }, "no browser is running" ],
    [ "the switch off", (): void => { enabled = new Set<string>(); }, "its automatic TV Everywhere login is off" ],
    [ "a site no channel lists", (): void => { listed.delete(SITE_DOMAIN); }, "no channel lists it as a channel website" ],
    [ "a health store that could not read its file", (): void => { healthLoaded = false; },
      "the health store could not read health.json, so no record of the linking could land" ],
    [ "a dismissed mark", (): void => { clearSignInNeedsLogin(SITE); }, "it does not read as needing its TV provider link" ],
    [ "an end standing", (): void => { endTvEverywhereLogin(SITE, "noService"); },
      "the end of its last TV Everywhere login stands until a confirmed reading, a login of the site or its retry lifts it" ],
    [ "no provider logged in", (): void => { markSignInNeedsLogin({ id: "hulu", kind: "signIn" }); }, "no TV provider it could link through reads logged in" ],
    [ "a login on screen", (): void => { loginOnScreen = true; }, "a login is on screen" ]
  ];

  for(const [ name, set, reason ] of DROPS) {

    test("drops the slot with no page opened for " + name, async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");
      markSignInNeedsLogin(SITE, { providerLink: true });
      set();

      await runFor(ARM_DELAY_MS + REARM_DELAY_MS);

      assert.equal(tabs.length, 0, "no page opened");
      assert.deepEqual(skips(debug), [reason], "the skip line gives the gate's reason, and nothing re-armed");
    });
  }

  // Each gate that re-arms, the condition a row sets for it and clears, and the reason its line gives.
  const REARMS: readonly (readonly [ string, () => void, () => void, string ])[] = [
    [ "an impaired browser", (): void => { impairment = { reason: "The capture probe did not answer.", since: 0 }; }, (): void => { impairment = null; },
      "the browser is impaired" ],
    [ "a stream on the site's domain", (): void => { streams = [makeRegistryEntry({ url: SITE_URL })]; }, (): void => { streams = []; },
      "a stream on it holds its site open" ],
    [ "another page of the site", (): void => { heldIds = new Set([SITE_DOMAIN]); }, (): void => { heldIds = new Set<string>(); },
      "another page of its site is open" ]
  ];

  for(const [ name, set, clear, reason ] of REARMS) {

    test("re-arms the re-arm delay out for " + name + ", and the next fire opens the page", async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");
      set();

      await markAndFire();

      assert.equal(tabs.length, 0, "the fire opened no page");
      assert.ok(linesOf(debug).some((line) => String(line[1]).startsWith("Holding the TV Everywhere login") && (line[3] === reason)), "the hold line's reason");

      clear();

      await step(REARM_DELAY_MS - STEP_MS);

      assert.equal(tabs.length, 0, "nothing opens a step before the re-arm delay");

      await step(STEP_MS);
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 1, "the re-armed fire opened the page the re-arm delay out");
    });
  }

  test("one TV Everywhere login runs at a time: another site's fire re-arms while one runs", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");

    // The first TV Everywhere login's page waits on a picker that never shows its tile.
    afterClick = (): void => { /* The picker shows nothing. */ };

    await markAndFire();
    await markAndFire(OTHER);

    assert.equal(tabs.length, 1, "the second fire opened no page beside the first");
    assert.ok(linesOf(debug).some((line) => String(line[1]).startsWith("Holding the TV Everywhere login") && (line[3] === "another TV Everywhere login is running")),
      "it re-armed for the TV Everywhere login running");
  });
});

describe("TV Everywhere login - the walk of the retries", () => {

  // The waits before a retry falls due, by the retries made since the schedule began, restated here because the module keeps its table to itself.
  const HOUR_MS = 60 * 60 * 1000;
  const WAITS_MS = [ HOUR_MS, 6 * HOUR_MS, 24 * HOUR_MS ] as const;

  // A PrismCast version other than the running one, as an update leaves the version that wrote an end.
  const OTHER_VERSION = "0.0.0-other";

  /**
   * Fires the site's armed slot on a page showing no link control, which stops its TV Everywhere login unrecognized, and answers the instant the stop was
   * written, as the stop observer was told it.
   * @returns The stop's instant.
   */
  async function fireToStop(): Promise<number> {

    view = NOTHING;

    await step(ARM_DELAY_MS);
    await runToEnd();

    const at = toldAt;

    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "precondition: the TV Everywhere login stopped");
    assert.ok(at !== null, "precondition: its stop was told");

    return at;
  }

  /**
   * Walks the retries a millisecond before an instant and again at it, answering whether the site's end stood after each walk.
   * @param dueAt - The instant the site's retry should fall due.
   * @returns Whether the end stood after the early walk and after the walk at the instant.
   */
  async function walkAround(dueAt: number): Promise<readonly [boolean, boolean]> {

    await step(dueAt - 1 - clock.now());
    retryTvEverywhereLogins(deps);

    const early = getLinkEntry(SITE)?.end !== undefined;

    await step(1);
    retryTvEverywhereLogins(deps);

    return [ early, getLinkEntry(SITE)?.end !== undefined ];
  }

  /**
   * The reasons the debug mock's retry lines gave, in order.
   * @param debug - The debug mock.
   * @returns The reasons.
   */
  function retryReasons(debug: { mock: { calls: { arguments: unknown[] }[] } }): string[] {

    return linesOf(debug).filter((line) => String(line[1]).startsWith("Retrying the TV Everywhere login")).map((line) => String(line[4]));
  }

  test("a stopped site is left until an hour past its stop, then has its end lifted, its retry counted and its page opened the arm delay out", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });

    const stoppedAt = await fireToStop();
    const told = stops;

    assert.deepEqual(await walkAround(stoppedAt + HOUR_MS), [ true, false ], "the end stands a millisecond short of the hour and is lifted at it");
    assert.deepEqual(getLinkEntry(SITE), { retries: 1 }, "the retry is counted");
    assert.equal(stops, told + 1, "the walk that lifted the end told the stop observer once");
    assert.deepEqual(retryReasons(debug), ["the 1h wait after its end ran out"], "one retry line, naming why");

    await step(ARM_DELAY_MS - STEP_MS);

    assert.equal(tabs.length, 1, "nothing opens before the arm delay");

    await step(STEP_MS);
    await settle(SETTLE_TURNS);

    assert.equal(tabs.length, 2, "the retry opened the site's page");
    assert.deepEqual(loads.map(({ url }) => url), [ SITE_URL, SITE_URL ], "at the listed channel's address");
  });

  test("the next stop waits six hours and the one after a day, and the wait holds at a day", async () => {

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });

    let stoppedAt = await fireToStop();

    for(const [ index, waitMs ] of [ WAITS_MS[0], WAITS_MS[1], WAITS_MS[2], WAITS_MS[2] ].entries()) {

      // eslint-disable-next-line no-await-in-loop -- Each retry's stop sets the instant the next wait counts from.
      assert.deepEqual(await walkAround(stoppedAt + waitMs), [ true, false ], "retry " + String(index + 1) + " falls due exactly its wait after the stop");
      assert.equal(getLinkEntry(SITE)?.retries, index + 1, "and is counted");

      // eslint-disable-next-line no-await-in-loop -- The retry has to run to its stop before the next wait counts.
      stoppedAt = await fireToStop();

      assert.equal(getLinkEntry(SITE)?.retries, index + 1, "the retry's stop keeps the count");
    }

    assert.equal(tabs.length, 5, "each retry opened the site's page once");
  });

  test("an end another PrismCast version wrote is retried at once and restarts the count", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });

    const stoppedAt = await fireToStop();

    await walkAround(stoppedAt + HOUR_MS);
    await fireToStop();

    assert.equal(getLinkEntry(SITE)?.retries, 1, "precondition: a retry was counted");

    runningVersion = OTHER_VERSION;
    retryTvEverywhereLogins(deps);

    assert.equal(getLinkEntry(SITE), null, "the end is lifted with no wait, and the count restarts");
    assert.equal(retryReasons(debug).at(-1), "its end was written by another version of PrismCast", "the retry line names the version");

    await step(ARM_DELAY_MS);
    await settle(SETTLE_TURNS);

    assert.equal(tabs.length, 3, "and the retry opened the site's page");
  });

  test("an unfinished start a run left standing is retried an hour after it", async () => {

    loggedIn("hulu");
    afterClick = (): void => { /* The picker shows nothing. */ };

    await markAndFire();
    await runUntil(() => clicked().includes("control"), "its link control's click");

    // The switch turned off gives the run way at its next turn, its start standing as a crash or a restart would leave it.
    enabled = new Set<string>();

    await runToEnd();

    assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "precondition: the start stands");

    enabled = new Set<string>(["direct"]);

    assert.deepEqual(await walkAround(STARTED_AT + HOUR_MS), [ true, false ], "the start stands a millisecond short of the hour and is lifted at it");
    assert.deepEqual(getLinkEntry(SITE), { retries: 1 }, "as a counted retry");
  });

  test("an end loaded with no stamp is retried at once as another version's, its refused provider tried again, and one loaded with no instant at once too",
    async (t) => {

      const { debug } = mockLog(t);
      const mark = { providerLink: true, status: "needsLogin", timestamp: START };

      await writeFile(getHealthFilePath(), JSON.stringify({

        deliveredSizes: {},
        schemaVersion: CURRENT_SCHEMA_VERSION,
        signIns: { hulu: { state: { status: "verified", timestamp: START } } },
        sites: {

          [OTHER_DOMAIN]: { link: { end: "noService", refused: ["hulu"] }, state: mark },
          [SITE_DOMAIN]: { link: { end: "noService", endedBy: VERSION }, state: mark }
        },
        sources: {}
      }), "utf8");
      await loadHealthState(null, healthClock);

      assert.equal(needsLink(OTHER), true, "precondition: the loaded mark needs its link");

      retryTvEverywhereLogins(deps);

      assert.equal(getLinkEntry(OTHER), null, "the end is lifted with no wait, and its refused list with it");
      assert.deepEqual(getLinkEntry(SITE), { retries: 1 }, "an end the running version wrote with no instant is lifted with no wait, as a counted retry");

      afterClick = (): void => { /* The picker shows nothing. */ };

      await step(ARM_DELAY_MS);
      await settle(SETTLE_TURNS);

      assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("Opening %s to link")).map((line) => [ line[2], line[4] ]),
        [[ OTHER_CHANNEL.url, "Hulu" ]], "the retry opened the page of the first site through the provider its stop had refused, the second waiting its turn");
    });

  test("an end stamped ahead of the clock, as a clock moved back leaves it, is retried at once as a counted retry", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    endTvEverywhereLogin(SITE, "noService", clock.now() + WAITS_MS[2]);
    markSignInNeedsLogin(SITE, { providerLink: true });

    // The mark armed the site's slot, whose fire drops at the end gate, so the walk below finds no slot standing.
    await step(ARM_DELAY_MS);

    retryTvEverywhereLogins(deps);

    assert.deepEqual(getLinkEntry(SITE), { retries: 1 }, "the end is lifted at the first walk, its retry counted as a delay's");
    assert.equal(stops, 1, "the walk told the stop observer once");
    assert.deepEqual(retryReasons(debug), ["its end was stamped ahead of the clock"], "one retry line, naming why");
  });

  // An end is a time of day in health.json, which outlives the process, so its retry's wait is read against the time of day and a step of it moves the retry.
  test("a stopped site's retry falls due by the time of day its end was written at, so the time of day stepping forward its wait lifts the end at once",
    async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");
      markSignInNeedsLogin(SITE, { providerLink: true });

      await fireToStop();
      retryTvEverywhereLogins(deps);

      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the end stands while its wait has not run out by the time of day");

      clock.stepWall(HOUR_MS);
      retryTvEverywhereLogins(deps);

      assert.deepEqual(getLinkEntry(SITE), { retries: 1 }, "the step lifts the end, its retry counted");
      assert.deepEqual(retryReasons(debug), ["the 1h wait after its end ran out"], "one retry line, naming the wait");
    });

  test("a running slot's unfinished start stands, and so does an end beside an armed slot", async () => {

    loggedIn("hulu");
    afterClick = (): void => { /* The picker shows nothing. */ };

    await markAndFire();
    await runUntil(() => clicked().includes("control"), "its link control's click");

    assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "precondition: the running login's start stands");

    endTvEverywhereLogin(OTHER, "noService", clock.now());
    markSignInNeedsLogin(OTHER, { providerLink: true });
    runningVersion = OTHER_VERSION;
    retryTvEverywhereLogins(deps);

    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the running login's start stands, though another version's end is due at once");
    assert.equal(getLinkEntry(OTHER)?.end, "noService", "and so does the end of a site whose slot is armed");
    assert.equal(stops, 0, "nothing was told");
  });

  // Each condition under which a due end stands, and how a row sets it.
  const LEAVES: readonly (readonly [ string, () => void ])[] = [
    [ "a dismissed mark", (): void => { clearSignInNeedsLogin(SITE); } ],
    [ "a mark carrying an ask", (): void => { markSignInNeedsLogin(SITE, { ask: "zipCode", providerLink: true }); } ],
    [ "the switch off", (): void => { enabled = new Set<string>(); } ],
    [ "a shutdown", (): void => { shuttingDown = true; } ]
  ];

  for(const [ name, set ] of LEAVES) {

    test("leaves a due end standing for " + name + ", with no page opened and nothing told", async () => {

      loggedIn("hulu");
      markSignInNeedsLogin(SITE, { providerLink: true });

      const stoppedAt = await fireToStop();
      const told = stops;

      set();

      await step(stoppedAt + WAITS_MS[2] - clock.now());

      retryTvEverywhereLogins(deps);

      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the end stands past every wait");
      assert.equal(stops, told, "nothing was told");

      await step(ARM_DELAY_MS);
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 1, "no page opened");
    });
  }

  test("a confirmed link resets the count, so the next stop waits an hour again", async () => {

    loggedIn("hulu");
    markSignInNeedsLogin(SITE, { providerLink: true });

    let stoppedAt = await fireToStop();

    await walkAround(stoppedAt + HOUR_MS);
    await fireToStop();

    assert.equal(getLinkEntry(SITE)?.retries, 1, "precondition: a retry was counted");

    markSignInVerified(SITE);

    assert.equal(getLinkEntry(SITE), null, "the link lifted the end and the count");

    markSignInNeedsLogin(SITE, { providerLink: true });
    stoppedAt = await fireToStop();

    assert.deepEqual(await walkAround(stoppedAt + HOUR_MS), [ true, false ], "the next stop's retry falls due an hour after it");
  });

  test("a walk that lifts the ends of two sites tells the stop observer once, and a walk with nothing due tells nothing", async () => {

    loggedIn("hulu");

    for(const subject of [ SITE, OTHER ]) {

      endTvEverywhereLogin(subject, "noService", clock.now());
      markSignInNeedsLogin(subject, { providerLink: true });
    }

    // Each mark armed its site's slot, whose fire drops at the end gate, so the walk below finds no slot standing.
    await step(ARM_DELAY_MS);

    retryTvEverywhereLogins(deps);

    assert.equal(stops, 0, "a walk with nothing due tells nothing");

    await step(HOUR_MS);

    retryTvEverywhereLogins(deps);

    assert.deepEqual([ getLinkEntry(SITE), getLinkEntry(OTHER) ], [ { retries: 1 }, { retries: 1 } ], "both ends were lifted");
    assert.equal(stops, 1, "and the walk told the stop observer once");
  });
});

describe("TV Everywhere login - the candidates", () => {

  test("tries the providers logged in, in the service list's order or the table's with no list, the linked one first, refused and needs-person ones skipped",
    async (t) => {

      const { debug } = mockLog(t);
      const opening = (): unknown => linesOf(debug).filter((line) => String(line[1]).startsWith("Opening %s to link")).map((line) => line[4]).at(-1);

      loggedIn("hulu", "sling", "yttv", "spectrum", "fios");
      setServiceOrder([ "yttv", "hulu", "cox", "sling", "spectrum", "fios" ]);
      noteTvEverywhereLoginProvider(SITE, "sling", "linked");
      noteTvEverywhereLoginProvider(SITE, "spectrum", "refused");
      noteTvEverywhereLoginProvider(SITE, "fios", "needsPerson");
      afterClick = (): void => { /* The picker shows nothing. */ };

      await markAndFire();

      assert.equal(opening(), "Sling TV, YouTube TV, Hulu", "the linked provider first, then the list's order, the refused and needs-person ones left out");

      stopTvEverywhereLogin();
      await settle(SETTLE_TURNS);
      setServiceOrder([]);
      endTvEverywhereLogin(SITE, "unrecognized");
      liftTvEverywhereLoginEnd(SITE);

      await markAndFire();

      assert.equal(opening(), "Sling TV, Hulu, YouTube TV", "with no list saved, the table's order, which Your Services shows");
      assert.deepEqual(TV_PROVIDERS.map(({ id }) => id).filter((id) => [ "hulu", "yttv" ].includes(id)), [ "hulu", "yttv" ], "precondition: the table's order");
    });
});

describe("TV Everywhere login - the standing link", () => {

  test("an answer confirming the link during the page's load ends the TV Everywhere login linked with nothing clicked, the page loaded by that login itself",
    async () => {

      loggedIn("hulu");
      // The page's first load alone brings the answer, so a watch put on after that load never reads it.
      onLoad = (fake): void => {

        if(loads.length <= 1) {

          fake.emit("response", profilesAnswer(true));
        }
      };

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [], "nothing was clicked");
      assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
      assert.equal(getLinkEntry(SITE), null, "and no end or note was written");
      assert.deepEqual(loads.map(({ url }) => url), [SITE_URL], "the TV Everywhere login sent its own load");
      assert.deepEqual(overlayOptions.map(({ phase }) => phase), ["tvEverywhereLogin"], "the page's overlay poll runs in the TV Everywhere login phase");
    });

  test("a page whose single read finds it linked ends the TV Everywhere login linked with nothing clicked", async () => {

    loggedIn("hulu");
    siteVerdict = "confirmed";

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
  });

  test("a page with no link control ends unrecognized with no start standing, and the next fire drops at its end gate", async (t) => {

    const { debug, warn } = mockLog(t);
    const recordStart = deps.recordTvEverywhereLoginStart;
    let starts = 0;

    // Each write of the start is counted on its way to the suite's own verb, so a start written and then overwritten by the stop reads as written.
    deps = { ...deps, recordTvEverywhereLoginStart: async (subject): Promise<boolean> => {

      starts++;

      return recordStart(subject);
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);
    loggedIn("hulu");
    view = NOTHING;

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.equal(starts, 0, "no start was written");
    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the end verb wrote the stop with no start standing");
    assert.deepEqual(stopEvidence(warn), ["no TV provider link control on www." + SITE_DOMAIN + "/live"], "one stop line");
    assert.equal(stops, 1, "the stop observer was told once");

    await markAndFire();

    assert.equal(tabs.length, 1, "the next fire opened no page");
    assert.ok(skips(debug).at(-1)?.startsWith("the end of its last TV Everywhere login stands"), "it dropped at the end gate");
  });

  test("a window opened before the link control is found is followed and read, so its password field stops the TV Everywhere login as needing a person",
    async () => {

      let window: Nullable<FakePage> = null;

      loggedIn("hulu");
      view = NOTHING;

      // The page's load opens a window showing a password field before the page shows its link control.
      onLoad = (): void => { window = openWindow("https://www." + SITE_DOMAIN + "/sign-in", { ...NOTHING, field: true }); };

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [], "nothing was clicked");
      assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the window's field stopped the TV Everywhere login");
      assert.equal((window as Nullable<FakePage>)?.closes.length, 1, "and the window closed at the walk's end");
    });

  test("a start health.json does not take ends the TV Everywhere login with nothing clicked and nothing written", async () => {

    loggedIn("hulu");
    startAnswer = false;

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.equal(getLinkEntry(SITE), null, "nothing was written");
    assert.equal(stops, 0, "no stop was told");
  });

  /* A run's waits and its cap are differences of the clock's monotonic readings, so a step of the time of day once the page's work has begun moves neither,
   * while the stop it writes is stamped with the time of day the stop was written at, which the retries count from.
   */
  for(const [ direction, stepMs ] of [ [ "forward", 3600000 ], [ "back", -3600000 ] ] as const) {

    test("a page with no link control stops at the page wait and not before it, stamped with the time of day, when the time of day steps " + direction +
      " an hour", async (t) => {

      const { warn } = mockLog(t);

      loggedIn("hulu");
      view = NOTHING;

      await markAndFire();
      clock.stepWall(stepMs);
      await runFor(PAGE_WAIT_MS - 1000);

      assert.equal(getLinkEntry(SITE), null, "no stop a second short of the page wait");

      await runFor(2000);

      const endedAt = getLinkEntry(SITE)?.endedAt ?? Number.NaN;

      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the stop at the page wait");
      assert.deepEqual(stopEvidence(warn), ["no TV provider link control on www." + SITE_DOMAIN + "/live"], "one stop line");
      assert.ok((endedAt > (clock.now() - 2000)) && (endedAt <= clock.now()), "the stop stamped with the time of day it was written at");
    });

    test("the cap stops the TV Everywhere login at its turn past the cap and not at the turn short of it when the time of day steps " + direction + " an hour",
      async (t) => {

        const { warn } = mockLog(t);
        const held = Promise.withResolvers<undefined>();
        const recordStart = deps.recordTvEverywhereLoginStart;

        let asked = false;

        // The start's write is held while the clock runs to just short of the cap, so no wait of the walk's own is out while it runs, and the try that follows
        // reads the cap at its turns: the first short of it, the next past it.
        deps = { ...deps, recordTvEverywhereLoginStart: async (subject, at): Promise<boolean> => {

          asked = true;
          await held.promise;

          return recordStart(subject, at);
        } };
        uninstallTrigger();
        uninstallTrigger = installTvEverywhereLoginTrigger(deps);
        loggedIn("hulu");
        afterClick = (): void => { /* The picker shows nothing. */ };

        await markAndFire();

        // The cap counts from the page's work, which begins as the fire settles.
        const capAt = clock.monotonic() + ATTEMPT_CAP_MS;

        await runUntil(() => asked, "its start's write");
        clock.stepWall(stepMs);
        clock.advance(capAt - (LOGIN_WATCH_INTERVAL_MS - 1) - clock.monotonic());
        held.resolve(undefined);
        await runUntil(() => clicked().includes("control"), "its control's click");

        assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the start stands at the turn short of the cap");
        assert.deepEqual(stopEvidence(warn), [], "with no stop");

        await step(LOGIN_WATCH_INTERVAL_MS);
        await runToEnd();

        assert.equal(getLinkEntry(SITE)?.end, "noAnswer", "the stop was written over the start");
        assert.deepEqual(stopEvidence(warn), ["no answer before its time ran out"], "one stop line, with the cap's evidence");
        assert.ok(clock.monotonic() <= (capAt + LOGIN_WATCH_INTERVAL_MS + STEP_MS), "at the turn past the cap");
      });
  }
});

describe("TV Everywhere login - a try", () => {

  test("clicks the link control and the provider's tile once each, and an answer after the tile's click links the site through the provider",
    async () => {

      loggedIn("hulu");
      afterClick = (target): void => {

        // The control stays on the page behind the picker, so a second click of it would land.
        if(target === "control") {

          view = { ...view, tile: "clear" };
        }

        if(target === "tile") {

          answerSoon(true);
        }
      };

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile" ], "each act once");
      assert.ok(clicks.every(({ options }) => !(options as { inPageFallback: boolean }).inPageFallback), "no in-page fallback");
      assert.ok(clicks.every(({ options }) => (options as { piercing: boolean }).piercing), "every click pierces open shadow roots");
      assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the provider is noted and the start lifted");
    });

  test("hands every read of a site's page, its window's among them, no declared agree control, since a channel website declares none", async () => {

    const agrees: Nullable<string>[] = [];

    let windowReads = 0;

    loggedIn("hulu");
    readAnswered = (options): void => { agrees.push(options.agree); };
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      // The tile's click opens the provider's window, which the try's turns read, and the site's answer then links it.
      if(target === "tile") {

        openWindow("https://auth.stub-provider.test/login", () => {

          windowReads++;

          return NOTHING;
        });
        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.ok((windowReads > 0) && (agrees.length > windowReads), "precondition: the tab and the window were read");
    assert.deepEqual(agrees.filter((agree) => agree !== null), [], "no read carried a declared agree control");
  });

  test("an answer confirming the link after the control was found and before its click ends the TV Everywhere login with nothing clicked", async () => {

    loggedIn("hulu");

    // The start lands once the standing read found the control and read the page unlinked, so the answer arrives between the finding and the click.
    deps = { ...deps, recordTvEverywhereLoginStart: async (subject): Promise<boolean> => {

      const started = await recordTvEverywhereLoginStart(subject);

      tab().emit("response", profilesAnswer(true));

      return started;
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
    assert.equal(getLinkEntry(SITE)?.end, undefined, "the verified mark lifted the start");
  });

  test("a confirmation after a try refused at its limit ends the TV Everywhere login before the next try's click, linked through that try's provider and taken " +
    "out of refused", async () => {

    loggedIn("hulu", "sling");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      // Each tile's click brings an unlinked answer, so the try refuses at its limit.
      if(target === "tile") {

        answerSoon(false);
      }
    };

    // The return to the channel's page between the tries brings the late confirmation.
    onLoad = (fake): void => {

      if(loads.length === 2) {

        fake.emit("response", profilesAnswer(true));
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the second try clicked nothing");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the first try's provider is noted linked and taken out of refused");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
  });

  /**
   * Runs one TV Everywhere login per case, each with Hulu and Sling TV logged in and a page whose link control shows clear, and reads that each stops as needing
   * a person with the clicks the case names, no guide read asked for, no next provider tried and no provider noted refused.
   * @param cases - Each case's name, what it sets before its fire, and the clicks it takes before its field stops it.
   */
  async function readFieldStops(cases: readonly (readonly [ string, () => void, readonly string[] ])[]): Promise<void> {

    for(const [ name, set, acts ] of cases) {

      loggedIn("hulu", "sling");
      clicks = [];
      guideReads = [];
      view = { ...NOTHING, control: "clear" };
      set();

      // eslint-disable-next-line no-await-in-loop -- Each case's TV Everywhere login runs to its end before the next begins.
      await markAndFire();
      // eslint-disable-next-line no-await-in-loop -- As above.
      await runToEnd();

      assert.deepEqual(clicked(), acts, name + ": nothing clicked after the field, and no next provider's try");
      assert.equal(getLinkEntry(SITE)?.end, "needsPerson", name + ": the stop");
      assert.deepEqual(guideReads, [], name + ": no provider's guide read asked for");
      assert.equal(getLinkEntry(SITE)?.refused, undefined, name + ": no provider noted refused");

      liftTvEverywhereLoginEnd(SITE);
    }
  }

  test("a password or email field before the tile's click ends the TV Everywhere login as needing a person, nothing more clicked, no guide read asked for and " +
    "no next provider tried, at the page's load, at the tile wait and in a window off the site's domain the control's click opened", async (t) => {

    const { warn } = mockLog(t);

    await readFieldStops([
      [ "at the load", (): void => { view = { ...view, field: true }; }, [] ],
      [ "at the tile wait", (): void => { afterClick = (target): void => { view = (target === "control") ? { ...view, field: true } : view; }; }, ["control"] ],
      [ "in a window the control opened", (): void => {

        afterClick = (target): void => {

          if(target === "control") {

            openWindow("https://auth.hulu.com/login", { ...NOTHING, field: true });
          }
        };
      }, ["control"] ]
    ]);

    assert.equal(stopEvidence(warn).length, 3, "each case logged its stop");
  });

  test("a password or email field on the site's own domain after the tile's click ends the TV Everywhere login as needing a person, with no guide read asked " +
    "for and no next provider tried, on the tab and in a window the tile opened", async (t) => {

    const { warn } = mockLog(t);

    await readFieldStops([
      [ "on the tab", (): void => {

        afterClick = (target): void => { view = (target === "control") ? { ...view, tile: "clear" } : ((target === "tile") ? { ...view, field: true } : view); };
      }, [ "control", "tile" ] ],
      [ "in a window on the site's own domain", (): void => {

        afterClick = (target): void => {

          view = (target === "control") ? { ...view, tile: "clear" } : view;

          if(target === "tile") {

            openWindow("https://www." + SITE_DOMAIN + "/sign-in", { ...NOTHING, field: true });
          }
        };
      }, [ "control", "tile" ] ]
    ]);

    assert.deepEqual(stopEvidence(warn), [ "a password or email field on www." + SITE_DOMAIN + "/live", "a password or email field on www." + SITE_DOMAIN + "/sign-in" ],
      "each stop names the field's page");
  });

  test("a password or email field on a provider's page after the tile's click is that provider's login page: its guide read asked for, nothing clicked or " +
    "typed there, its window closed, and the next provider's try links the site", async () => {

    let window: Nullable<FakePage> = null;

    loggedIn("hulu", "sling");
    setServiceOrder([ "hulu", "sling" ]);

    // The first provider's tile opens its login page asking for its login; the second provider's tile links the site.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if((target === "tile") && (window === null)) {

        window = openWindow("https://auth.hulu.com/login", { ...NOTHING, field: true });

        return;
      }

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the next provider's try followed");
    assert.ok(clicks.every(({ page }) => page === tab().page), "nothing was clicked on the login page");
    assert.deepEqual(typed(), [], "nothing was typed");
    assert.deepEqual(guideReads, ["hulu"], "the first provider's guide read was asked for");
    assert.equal((window as Nullable<FakePage>)?.closes.length, 1, "its window closed at its try's end");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling" }, "the site linked through the next provider, the first noted neither refused nor linked");
    assert.equal(stops, 0, "no stop was told");
  });

  test("the providers running out after each try's page asked for a password or email off the site's own domains stop the TV Everywhere login as needing a " +
    "person on a TV provider's own login page, with a guide read asked for each provider tried", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu", "sling");
    setServiceOrder([ "hulu", "sling" ]);

    // Each tile's click opens a sign-in on a domain apart from the site's, which each try's watch reads as its own provider's login page.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        openWindow("https://sign-in.stub-provider.test/login", { ...NOTHING, field: true });
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "each provider took one try");
    assert.deepEqual(guideReads, [ "hulu", "sling" ], "one guide read for each provider tried");
    assert.deepEqual(getLinkEntry(SITE), { end: "needsPerson", endedAt: toldAt, endedBy: VERSION },
      "the stop, stamped as it was told, with no provider noted refused");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's own login page"], "the stop names a TV provider's own login page");
  });

  test("the line for a try that reached its login page says the next provider follows for an earlier provider, and for the last says only that its guide read " +
    "was asked for", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu", "sling");
    setServiceOrder([ "hulu", "sling" ]);
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        openWindow("https://sign-in.stub-provider.test/login", { ...NOTHING, field: true });
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith("The try of %s to link %s reached its login page")).map((line) => line.slice(0, 3)), [
      [ CATEGORY, "The try of %s to link %s reached its login page, so its guide read was asked for and the next provider follows.", "Hulu" ],
      [ CATEGORY, "The try of %s to link %s reached its login page, so its guide read was asked for.", "Sling TV" ]
    ], "the earlier provider's line names the next provider, and the last provider's names none");
  });

  test("a password or email field after the tile's click on the domain the site's listed address lands on, where its link control was found, is the site's " +
    "own and stops the TV Everywhere login as needing a person, with no guide read asked for and no next provider tried", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu", "sling");

    // The site's listed address lands on another registrable domain, where the tab shows a password field after the tile's click.
    onLoad = (fake): void => { fake.setUrl("https://www.stub-landing.test/live"); };
    afterClick = (target): void => { view = (target === "control") ? { ...view, tile: "clear" } : ((target === "tile") ? { ...view, field: true } : view); };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "nothing more was clicked, and no next provider's try");
    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the stop");
    assert.deepEqual(guideReads, [], "no provider's guide read was asked for");
    assert.equal(getLinkEntry(SITE)?.refused, undefined, "no provider noted refused");
    assert.deepEqual(stopEvidence(warn), ["a password or email field on www.stub-landing.test/live"], "the stop names the field's page");
  });

  test("a terms prompt over the control takes one agree before the control's click, and a second prompt, anything else or a banner past the page wait stops " +
    "the TV Everywhere login unrecognized", async () => {

    loggedIn("hulu");
    view = { ...NOTHING, control: "agree" };
    afterClick = (target): void => {

      view = (target === "agree") ? { ...view, control: "clear" } : ((target === "control") ? { ...view, tile: "clear" } : view);

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "agree", "control", "tile" ], "one agree, then the control and the tile");

    // A prompt that shows again after its agree, anything else over the control, and a banner the poll never clears each stop the TV Everywhere login with no click.
    for(const [ cover, acts ] of [ [ "agree", ["agree"] ], [ "other", [] ], [ "banner", [] ] ] as const) {

      clicks = [];
      clearSignInNeedsLogin(SITE);
      liftTvEverywhereLoginEnd(SITE);
      view = { ...NOTHING, control: cover };
      afterClick = (): void => { /* The prompt stays. */ };

      // eslint-disable-next-line no-await-in-loop -- Each case's TV Everywhere login runs to its end before the next begins.
      await markAndFire();
      // eslint-disable-next-line no-await-in-loop -- As above.
      await runToEnd();

      assert.deepEqual(clicked(), acts, cover + ": what was clicked");
      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", cover + ": the stop");
    }
  });

  test("a cookie banner over the control the poll clears within the page wait lets the control take its click", async () => {

    loggedIn("hulu");
    view = { ...NOTHING, control: "banner" };
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runFor(PAGE_WAIT_MS / 2);

    view = { ...view, control: "clear" };

    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the control took its click once the banner cleared");
    assert.equal(getSignInState(SITE)?.status, "verified", "and the site linked");
  });

  test("a site's loading screen over the control that clears within the page wait lets the control take its click, and one that stays stops the TV " +
    "Everywhere login at the wait's lapse naming it", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");
    view = { ...NOTHING, control: "other" };
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runFor(PAGE_WAIT_MS / 2);

    assert.deepEqual(clicked(), [], "nothing is clicked while the control is covered");
    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "and the TV Everywhere login is still running, its start standing");

    view = { ...view, control: "clear" };

    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the control took its click once the loading screen cleared");
    assert.equal(getSignInState(SITE)?.status, "verified", "and the site linked");

    clicks = [];
    markSignInNeedsLogin(SITE, { providerLink: true });
    view = { ...NOTHING, control: "other" };

    await step(ARM_DELAY_MS);
    await runToEnd();

    assert.deepEqual(clicked(), [], "a cover that never clears takes no click");
    assert.deepEqual(stopEvidence(warn), ["something it does not recognize over the TV provider link control on www." + SITE_DOMAIN + "/live"],
      "and the stop at the wait's lapse names what the last turn read over the control");
  });

  test("a terms prompt over the provider's tile takes one agree before the tile's click, which links the site", async () => {

    loggedIn("hulu");

    // The control's click draws the picker with a terms prompt over the provider's tile, and the prompt's agree uncovers it.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "agree" } : ((target === "agree") ? { ...view, tile: "clear" } : view);

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "agree", "tile" ], "one agree over the tile, then the tile");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
  });

  test("an agree over the provider's tile that misses its hit test leaves the try its agree, and the next agree that lands uncovers the tile, whose click links " +
    "the site", async () => {

    let agrees = 0;

    loggedIn("hulu");

    // The control's click draws the picker with a terms prompt over the provider's tile. The prompt's first agree misses its hit test, as a click on a point
    // something paints over does, and the next lands and uncovers the tile.
    missed = new Set(["agree"]);
    duringSettle = (target): void => {

      if(target !== "agree") {

        return;
      }

      agrees++;

      if(agrees > 1) {

        missed.delete("agree");
      }
    };
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "agree" } : ((target === "agree") ? { ...view, tile: "clear" } : view);

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.equal(agrees, 2, "the first agree missed, and a second went out");
    assert.deepEqual(clicked(), [ "control", "agree", "tile" ], "one agree landed over the tile, then the tile took its click");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
  });

  test("each try agrees over its own provider's tile: a terms prompt over each tile takes its agree, the first provider refused and the site linked through " +
    "the next", async () => {

    let tiles = 0;

    loggedIn("hulu", "sling");
    setServiceOrder([ "hulu", "sling" ]);

    // Each control's click draws the picker with a terms prompt over the provider's tile, which its agree uncovers. The first tile's click brings an unlinked
    // answer, so that try refuses at its limit, and the second's links the site.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "agree" } : ((target === "agree") ? { ...view, tile: "clear" } : view);

      if(target === "tile") {

        tiles++;
        answerSoon(tiles > 1);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "agree", "tile", "control", "agree", "tile" ], "each try took one agree over its tile, then its tile");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", refused: ["hulu"] }, "the first provider refused, and the site linked through the next");
  });

  test("a provider confirmation over the tile naming the provider takes the click of its Yes as the tile's, and an answer after it links the site through the " +
    "provider", async () => {

    loggedIn("hulu");

    // The control's click draws the picker under a site's question naming the provider, whose Yes picks it as its tile would.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "confirm" } : view;

      if(target === "confirm") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "confirm" ], "the control, then the question's Yes in the tile's place");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider the Yes picked");
  });

  test("a confirmation after a try whose question's Yes was refused at its limit ends the TV Everywhere login before the next try's click, linked through the " +
    "provider the Yes picked and taken out of refused", async () => {

    loggedIn("hulu", "sling");

    // Each control's click draws the picker under a site's question naming the provider, and the Yes brings an unlinked answer, so the try refuses at its limit.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "confirm" } : view;

      if(target === "confirm") {

        answerSoon(false);
      }
    };

    // The return to the channel's page between the tries brings the late confirmation.
    onLoad = (fake): void => {

      if(loads.length === 2) {

        fake.emit("response", profilesAnswer(true));
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "confirm" ], "the second try clicked nothing");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the provider the Yes picked is noted linked and taken out of refused");
  });

  test("a provider confirmation over the tile naming another provider takes one click of its No, and the tile it uncovers takes its click and links the site",
    async () => {

      loggedIn("hulu");

      // The control's click draws the picker under a site's question naming another provider, and its No uncovers the provider's tile.
      afterClick = (target): void => {

        view = (target === "control") ? { ...view, tile: "decline" } : ((target === "decline") ? { ...view, tile: "clear" } : view);

        if(target === "tile") {

          answerSoon(true);
        }
      };

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "decline", "tile" ], "one No over the tile, then the tile");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
    });

  test("a provider confirmation naming another provider shown again after its No takes no second No, and stops the TV Everywhere login unrecognized at the " +
    "tile wait's lapse naming what covered the tile, with no provider noted refused", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");

    // The control's click draws the picker under a site's question naming another provider, which the site draws again after its No.
    afterClick = (target): void => { view = (target === "control") ? { ...view, tile: "decline" } : view; };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "decline" ], "one No over the tile in the try, and nothing more");
    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the stop");
    assert.equal(getLinkEntry(SITE)?.refused, undefined, "no provider noted refused");
    assert.deepEqual(stopEvidence(warn), ["something it does not recognize over the TV provider's tile on www." + SITE_DOMAIN + "/live"],
      "the stop names the question left over the tile as anything else over it");
  });

  test("a cookie banner or anything else over the provider's tile is waited out, so a tile that then shows clear takes its click and links the site", async () => {

    const at = (target: string): number => clicks.find((click) => click.target === target)?.at ?? Number.NaN;

    loggedIn("hulu");

    for(const cover of [ "other", "banner" ] as const) {

      clicks = [];
      clearSignInNeedsLogin(SITE);
      liftTvEverywhereLoginEnd(SITE);
      view = { ...NOTHING, control: "clear" };

      // The control's click draws the picker with the provider's tile under the cover, which clears halfway through the tile's wait.
      afterClick = (target): void => {

        if(target === "control") {

          view = { ...view, tile: cover };
          clock.schedule(() => { view = { ...view, tile: "clear" }; }, PAGE_WAIT_MS / 2);
        }

        if(target === "tile") {

          answerSoon(true);
        }
      };

      // eslint-disable-next-line no-await-in-loop -- Each case's TV Everywhere login runs to its end before the next begins.
      await markAndFire();
      // eslint-disable-next-line no-await-in-loop -- As above.
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile" ], cover + ": the control and then the tile took their clicks");
      assert.ok((at("tile") - at("control")) >= (PAGE_WAIT_MS / 2), cover + ": the tile's wait read the cover until it cleared");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, cover + ": the site linked through the provider");
    }
  });

  test("a cookie banner or anything else over the provider's tile through its wait stops the TV Everywhere login unrecognized naming it, with nothing clicked " +
    "over the tile and no provider noted refused", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");

    for(const cover of [ "banner", "other" ] as const) {

      clicks = [];
      clearSignInNeedsLogin(SITE);
      liftTvEverywhereLoginEnd(SITE);
      view = { ...NOTHING, control: "clear" };
      afterClick = (target): void => { view = (target === "control") ? { ...view, tile: cover } : view; };

      // eslint-disable-next-line no-await-in-loop -- Each case's TV Everywhere login runs to its end before the next begins.
      await markAndFire();
      // eslint-disable-next-line no-await-in-loop -- As above.
      await runToEnd();

      assert.deepEqual(clicked(), ["control"], cover + ": nothing was clicked over the tile");
      assert.equal(getLinkEntry(SITE)?.end, "unrecognized", cover + ": the stop");
      assert.equal(getLinkEntry(SITE)?.refused, undefined, cover + ": no provider noted refused");
    }

    assert.deepEqual(stopEvidence(warn), [ "a cookie banner that stayed over the TV provider's tile on www." + SITE_DOMAIN + "/live",
      "something it does not recognize over the TV provider's tile on www." + SITE_DOMAIN + "/live" ], "each stop names what covered the tile");
  });

  test("a tile that shows clear and takes no click through its wait stops the TV Everywhere login unrecognized, with no provider noted refused and no next " +
    "provider tried", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu", "sling");

    // Each of the tile's clicks misses its hit test, as a click on a point something paints over does.
    missed = new Set(["tile"]);

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "no click of the tile landed, and no next provider's try");
    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the stop");
    assert.equal(getLinkEntry(SITE)?.refused, undefined, "no provider noted refused");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's tile that took no click on www." + SITE_DOMAIN + "/live"], "the stop names the tile");
  });

  test("a login on screen read before the tile's click gives way with the tile unclicked, the start standing, and the poll's click gate reads it",
    async () => {

      loggedIn("hulu");
      readAnswered = (options): void => {

        // The person opens a login in the moment the tile's read answers.
        if(options.tile !== null) {

          loginOnScreen = true;
        }
      };

      await markAndFire();

      const mayClick = overlayOptions[0]?.mayClick ?? ((): boolean => false);

      assert.equal(mayClick(), true, "the poll may click while the TV Everywhere login goes on");

      await runToEnd();

      assert.deepEqual(clicked(), ["control"], "the tile was never clicked");
      assert.equal(mayClick(), false, "the poll's click gate reads the give-way");
      assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the start stands");
      assert.equal(stops, 0, "a give-way tells no stop");
    });

  test("the overlay poll's click gate refuses while a login is on screen, before the walk has ended", async () => {

    let duringGiveWay: Nullable<boolean> = null;

    loggedIn("hulu");
    readAnswered = (options): void => {

      if((options.tile !== null) && (duringGiveWay === null)) {

        loginOnScreen = true;
        duringGiveWay = overlayOptions[0]?.mayClick?.() ?? null;
      }
    };

    await markAndFire();
    await runToEnd();

    assert.equal(duringGiveWay, false, "the gate reads the give-way while the walk still runs");
  });

  test("a login put on screen during the tile's settle gives way with the tile unclicked, no provider noted refused and the start standing", async () => {

    loggedIn("hulu");

    // The person opens a login while the tile's click settles, after the read before the click found nothing ending the walk.
    duringSettle = (target): void => {

      if(target === "tile") {

        loginOnScreen = true;
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "the tile's click never went out");
    assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "no provider was noted refused, and the start stands");
    assert.equal(stops, 0, "a give-way tells no stop");
  });

  test("a stream starting on the site's domain during a try leaves the try running, and the switch turned off mid-try gives way", async () => {

    loggedIn("hulu");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
        streams = [makeRegistryEntry({ url: SITE_URL })];
      }

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the try went on beside the stream");
    assert.equal(getSignInState(SITE)?.status, "verified", "and linked the site");

    streams = [];
    clicks = [];
    markSignInNeedsLogin(SITE, { providerLink: true });
    liftTvEverywhereLoginEnd(SITE);
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;
      enabled = new Set<string>();
    };

    await step(ARM_DELAY_MS);
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "nothing was clicked once the switch was off");
    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the start stands");
  });

  test("a play's verified mark of the site during a TV Everywhere login ends it with nothing more clicked and no end written", async () => {

    loggedIn("hulu");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
        markSourcePlayed("stub-tve", { channel: { url: SITE_URL }, domain: SITE_DOMAIN, source: "stub-tve" }, SITE);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "the tile was never clicked");
    assert.equal(getLinkEntry(SITE)?.end, undefined, "no end stands");
    assert.equal(stops, 0, "no stop was told");
  });

  test("an unlinked answer from before the tile's click decides nothing: the try's limit reads the page, and a page that cannot tell stops the TV Everywhere login " +
    "with no answer", async () => {

    loggedIn("hulu");
    onLoad = (fake): void => { fake.emit("response", profilesAnswer(false)); };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the try clicked its control and its tile");
    assert.equal(siteReads, 2, "the page was read before the first click and again at the try's limit");
    assert.deepEqual(getLinkEntry(SITE), { end: "noAnswer", endedAt: toldAt, endedBy: VERSION },
      "the provider was not refused, and the stop was written over the start, stamped as it was told");
    assert.equal(stops, 1, "the stop was told once");
  });

  test("a site's try at its limit with nothing to say whether it linked writes the noAnswer stop, warning once through the stop's line with the try's evidence and " +
    "telling the stop observer once", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");
    onLoad = (fake): void => { fake.emit("response", profilesAnswer(false)); };

    await markAndFire();
    await runToEnd();

    assert.equal(getLinkEntry(SITE)?.end, "noAnswer", "the stop was written");
    assert.deepEqual(stopEvidence(warn), ["no answer on whether Hulu linked it"], "one stop line, naming the try's provider");
    assert.equal(warn.mock.callCount(), 1, "and no other warning");
    assert.equal(stops, 1, "the stop observer was told once");
  });

  test("an unlinked answer after the tile's click refuses the provider at the try's limit, and the providers running out stop the TV Everywhere login with no service",
    async (t) => {

      const { warn } = mockLog(t);

      loggedIn("hulu", "sling");
      afterClick = (target): void => {

        view = (target === "control") ? { ...view, tile: "clear" } : view;

        if(target === "tile") {

          answerSoon(false);
        }
      };

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "each provider took one try");
      assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: toldAt, endedBy: VERSION, refused: [ "hulu", "sling" ] },
        "each refused, and the stop written, stamped as it was told");
      assert.deepEqual(stopEvidence(warn), ["none of the TV providers you are logged in to linked it"], "one stop line");
    });

  test("a request to a provider's login host with the tab still on the site, and a page with no field on the provider's own domain, leave the try running", async () => {

    loggedIn("yttv");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        tab().emit("request", makePageRequest({ url: "https://accounts.google.com/o/oauth2/auth" }));
        tab().emit("response", makePageResponse({ status: 302, url: "https://accounts.google.com/o/oauth2/auth" }));
        openWindow("https://www.youtube.com/link");
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(guideReads, [], "no login page was read");
    assert.deepEqual(getLinkEntry(SITE), { end: "noAnswer", endedAt: toldAt, endedBy: VERSION }, "the try ran to its limit with no answer, stamped as it was told");
  });

  test("a window on the provider's declared login host standing the hold is its login page: nothing clicked there, its guide read asked for, the window closed " +
    "and the next provider's try links the site in the same TV Everywhere login", async () => {

    let window: Nullable<FakePage> = null;

    loggedIn("yttv", "hulu");
    setServiceOrder([ "yttv", "hulu" ]);
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if((target === "tile") && (window === null)) {

        window = openWindow("https://accounts.google.com/v3/signin/identifier");

        return;
      }

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the next provider's try followed");
    assert.ok(clicks.every(({ page }) => page === tab().page), "nothing was clicked on the login page");
    assert.deepEqual(guideReads, ["yttv"], "the provider's guide read was asked for");
    assert.deepEqual((window as Nullable<FakePage>)?.closes.length, 1, "its window was closed at its try's end");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the next provider");
  });

  test("the last provider's try ending at its login page stops the TV Everywhere login as needing a person, and the provider's verified event naming " +
    "no source applies the pending note while a play's does not", async () => {

    loggedIn("fios");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      // Fios's declared wall host takes the tab itself.
      if(target === "tile") {

        tab().setUrl("https://secure.verizon.com/signin");
      }
    };

    await markAndFire();
    await runToEnd();

    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the stop needs a person");
    assert.deepEqual(guideReads, ["fios"], "the guide read was asked for");

    markSourcePlayed("stub-fios", { channel: { url: "https://tv.verizon.com/watch" }, domain: "verizon.com", source: "stub-fios" }, { id: "fios", kind: "signIn" });

    assert.equal(getLinkEntry(SITE)?.needsPerson, undefined, "a play's verified event applies nothing");

    markSignInVerified({ id: "fios", kind: "signIn" });

    assert.deepEqual(getLinkEntry(SITE)?.needsPerson, ["fios"], "the guide read's verified event notes the provider as needing a person");

    markSignInVerified({ id: "fios", kind: "signIn" });

    assert.deepEqual(getLinkEntry(SITE)?.needsPerson, ["fios"], "the note applied once");
  });

  test("a pending note drops at the provider's needs-login event, a person's login of the provider or the site, and the site's next TV Everywhere login", async () => {

    const pend = async (): Promise<void> => {

      clearSignInNeedsLogin(SITE);
      liftTvEverywhereLoginEnd(SITE);
      loggedIn("fios");
      afterClick = (target): void => {

        view = (target === "control") ? { ...view, tile: "clear" } : view;

        if(target === "tile") {

          tab().setUrl("https://secure.verizon.com/signin");
        }
      };

      await markAndFire();
      await runToEnd();

      tab().setUrl(SITE_URL);
      liftTvEverywhereLoginEnd(SITE);
    };

    const drops: readonly (readonly [ string, () => Promise<void> | void ])[] = [
      [ "the provider's needs-login event", (): void => { markSignInNeedsLogin({ id: "fios", kind: "signIn" }); } ],
      [ "a person's login of the provider", (): void => { noteTvEverywhereLoginWindowEnd({ service: "fios", url: "https://tv.verizon.com/" }); } ],
      [ "a person's login of the site", (): void => { noteTvEverywhereLoginWindowEnd({ service: null, url: SITE_URL }); } ],
      [ "the site's next TV Everywhere login", async (): Promise<void> => {

        afterClick = (): void => { /* The picker shows nothing. */ };
        view = { ...NOTHING, control: "clear" };

        await markAndFire();
        stopTvEverywhereLogin();
        await settle(SETTLE_TURNS);
      } ]
    ];

    for(const [ name, drop ] of drops) {

      // eslint-disable-next-line no-await-in-loop -- Each case pends its note before it drops it.
      await pend();
      // eslint-disable-next-line no-await-in-loop -- As above.
      await drop();

      noteTvEverywhereLoginProvider(SITE, "fios", "refused");
      markSignInVerified({ id: "fios", kind: "signIn" });

      assert.deepEqual(getLinkEntry(SITE)?.needsPerson, undefined, name + " dropped the note");
      assert.deepEqual(getLinkEntry(SITE)?.refused, ["fios"], name + ": precondition, the entry stands as the row left it");

      noteTvEverywhereLoginWindowEnd({ service: null, url: SITE_URL });
    }
  });

  test("a login page's pending note writes no stop at its provider's needs-login event", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("fios");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        tab().setUrl("https://secure.verizon.com/signin");
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(guideReads, ["fios"], "precondition: the login page's note was left pending on Fios");

    // The site's stop is lifted, so a stop the event wrote would stand in its place.
    liftTvEverywhereLoginEnd(SITE);

    const [ warned, told ] = [ warn.mock.callCount(), stops ];

    markSignInNeedsLogin({ id: "fios", kind: "signIn" });

    assert.equal(getLinkEntry(SITE)?.end, undefined, "no stop was written");
    assert.equal(warn.mock.callCount(), warned, "no warning");
    assert.equal(stops, told, "no stop was told");
  });

  test("the cap stops the TV Everywhere login with no answer and every window closed", async () => {

    const windows: FakePage[] = [];

    loggedIn("hulu", "sling", "spectrum", "xfinity");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        // Each provider's window confirms nothing and the site answers unlinked, so each try refuses at its limit and the next follows until the cap.
        windows.push(openWindow("https://link.stub-provider.test/confirm"));
        answerSoon(false);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.ok(windows.length >= 3, "precondition: tries ran until the cap");
    assert.ok(windows.every((window) => window.closes.length === 1), "every window was closed");
    assert.equal(getLinkEntry(SITE)?.end, "noAnswer", "the stop was written over the start");
    assert.ok(clock.now() < (START + ARM_DELAY_MS + ATTEMPT_CAP_MS + (ATTEMPT_DEADLINE_MS / 2)), "the cap ended the TV Everywhere login");
  });

  test("the cap after the start and before any tile's click stops the TV Everywhere login with the cap's evidence", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");
    afterClick = (): void => { /* The picker shows nothing. */ };

    await markAndFire();
    await runUntil(() => clicked().includes("control"), "its control's click");

    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "precondition: the start was written");

    // One step past the cap, so the tile's wait reads the cap at its next turn ahead of its own lapse.
    await step(ATTEMPT_CAP_MS);
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "no tile was clicked");
    assert.equal(getLinkEntry(SITE)?.end, "noAnswer", "the stop was written over the start");
    assert.deepEqual(stopEvidence(warn), ["no answer before its time ran out"], "one stop line, with the cap's evidence");
    assert.equal(stops, 1, "the stop observer was told once");
  });

  test("the cap with a confirmed answer the watch read since the tile's click ends the TV Everywhere login linked through the tile's provider", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");

    await markAndFire();
    await runUntil(() => clicked().includes("tile"), "its tile's click");

    // The answer lands with no turn of the try's watch after it, and the step past the cap brings the turn that reads the cap.
    tab().emit("response", profilesAnswer(true));
    await settle(SETTLE_TURNS);
    await step(ATTEMPT_CAP_MS);
    await runToEnd();

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through Hulu, the verified mark lifting the start");
    assert.deepEqual(stopEvidence(warn), [], "no stop line");
    assert.equal(stops, 0, "no stop was told");
  });

  test("a subject marked verified after the walk's last turn has no end written and no warning over the cap's stop", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");
    afterClick = (): void => { /* The picker shows nothing. */ };

    // The page helper unregisters the page once the walk has returned, after its last turn and before the settle, which is where the site reads verified.
    deps = { ...deps, unregisterManagedPage: (): void => { markSignInVerified(SITE); } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);

    await markAndFire();
    await runUntil(() => clicked().includes("control"), "its control's click");
    await step(ATTEMPT_CAP_MS);
    await runToEnd();

    assert.equal(getSignInState(SITE)?.status, "verified", "precondition: the site read verified at the page's close");
    assert.equal(getLinkEntry(SITE)?.end, undefined, "no end stands");
    assert.equal(warn.mock.callCount(), 0, "no warning");
    assert.equal(stops, 0, "no stop was told");
  });

  test("a window arriving once the TV Everywhere login has ended is closed at once and never followed", async () => {

    loggedIn("hulu");
    siteVerdict = "confirmed";

    await markAndFire();
    await runToEnd();

    const late = openWindow("https://www." + SITE_DOMAIN + "/promo");

    await settle(SETTLE_TURNS);

    assert.deepEqual(late.closes.length, 1, "the late window was closed");
  });

  test("a JavaScript dialog is dismissed and stops the TV Everywhere login unrecognized", async (t) => {

    const { warn } = mockLog(t);

    let dismissed = 0;

    loggedIn("hulu");
    afterClick = (target): void => {

      if(target === "control") {

        tab().emit("dialog", { dismiss: async (): Promise<void> => { dismissed++; } });
      }
    };

    await markAndFire();
    await runToEnd();

    assert.equal(dismissed, 1, "the dialog was dismissed");
    assert.deepEqual(clicked(), ["control"], "nothing more was clicked");
    assert.deepEqual(stopEvidence(warn), ["a JavaScript dialog over www." + SITE_DOMAIN + "/live"], "the stop names the dialog");
  });

  test("the exit sequence's stop aborts a running TV Everywhere login, closing its page, with its start standing", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu");
    afterClick = (): void => { /* The picker shows nothing. */ };

    await markAndFire();
    await runFor(PAGE_WAIT_MS / 4);

    stopTvEverywhereLogin();
    await settle(SETTLE_TURNS);
    await runToEnd();

    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the start stands");
    assert.ok(linesOf(debug).some((line) => (line[0] === CATEGORY) && String(line[1]).includes("was stopped")), "the stop's line");
  });

  test("an answer confirming the link after the control's click and before the tile's ends the TV Everywhere login linked with the tile unclicked", async () => {

    loggedIn("hulu");
    afterClick = (target): void => {

      // The site's answer confirming the link arrives a step after the control's click, and the picker draws the provider's tile only later.
      if(target === "control") {

        answerSoon(true);
        clock.schedule(() => { view = { ...view, tile: "clear" }; }, STEP_MS * 5);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "the tile was never clicked");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
    assert.equal(getLinkEntry(SITE)?.end, undefined, "the verified mark lifted the start");
  });

  test("a tab standing on a host a candidate's login page sits on takes no act, and the TV Everywhere login stops unrecognized naming the page", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("fios");

    // The tab commits on Fios's declared wall host, a link control showing clear there.
    onLoad = (fake): void => { fake.setUrl("https://secure.verizon.com/signin"); };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the stop");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's login page at secure.verizon.com/signin"], "its evidence names the tab's page as a TV provider's login page");
    assert.equal(stops, 1, "the stop observer was told once");
  });

  test("the overlay poll's click gate allows on the site's own page and refuses on a TV provider's login host the tab reaches and once the TV Everywhere login " +
    "has ended", async () => {

    const gate = (): Nullable<boolean> => overlayOptions[0]?.mayClick?.() ?? null;

    let onSite: Nullable<boolean> = null;
    let onWallHost: Nullable<boolean> = null;

    loggedIn("fios");
    afterClick = (target): void => {

      if(target === "control") {

        onSite = gate();
        view = { ...view, tile: "clear" };
      }

      // Fios's declared wall host takes the tab itself after its tile.
      if(target === "tile") {

        tab().setUrl("https://secure.verizon.com/signin");
        onWallHost = gate();
      }
    };

    await markAndFire();
    await runToEnd();

    // The tab back on the site's own page, the walk's end alone is what the gate reads.
    tab().setUrl(SITE_URL);

    assert.equal(onSite, true, "the gate allows on the site's own page");
    assert.equal(onWallHost, false, "and refuses with the tab on Fios's wall host");
    assert.equal(gate(), false, "and refuses once the TV Everywhere login has ended");
  });

  test("the overlay poll's click gate allows on the domain the site's listed address lands on, where the standing wait found the link control, so a banner over " +
    "the control there is still rejected", async () => {

    const gate = (): Nullable<boolean> => overlayOptions[0]?.mayClick?.() ?? null;

    loggedIn("hulu");

    // The site's listed address lands on another registrable domain, where a cookie banner covers the link control until the poll's reject clears it.
    onLoad = (fake): void => { fake.setUrl("https://www.stub-landing.test/live"); };
    view = { ...NOTHING, control: "banner" };
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runFor(PAGE_WAIT_MS / 2);

    const overBanner = gate();

    view = { ...view, control: "clear" };

    await runToEnd();

    assert.equal(overBanner, true, "the gate allowed the banner's reject on the landing domain");
    assert.deepEqual(clicked(), [ "control", "tile" ], "the control took its click once the banner cleared");
    assert.equal(getSignInState(SITE)?.status, "verified", "and the site linked");
  });

  test("a window a provider's window opens is followed and read, so its password field is the provider's login page, and each window closes", async (t) => {

    const { warn } = mockLog(t);
    const windows: FakePage[] = [];

    loggedIn("hulu");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      // The tile's window opens a second window of its own, which shows a password field.
      if(target === "tile") {

        const first = openWindow("https://auth.hulu.com/start");

        windows.push(first, openWindow("https://auth.hulu.com/login", { ...NOTHING, field: true }, first));
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(guideReads, ["hulu"], "the second window's field was read as the provider's login page, its guide read asked for");
    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the providers ran out after its login page");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's own login page"], "the stop names a TV provider's own login page");
    assert.deepEqual(windows.map((window) => window.closes.length), [ 1, 1 ], "each window closed");
  });
});

describe("TV Everywhere login - the return to the page between tries", () => {

  /**
   * Has the link control's click draw the picker over the control with the provider's tile in it, and each tile's click bring the site's answer: unlinked for
   * the first provider's tile, so its try refuses at its limit, and for every later tile as the row says.
   * @param laterLinked - Whether a later tile's click brings a linked answer.
   */
  function refuseFirstTry(laterLinked: boolean): void {

    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, control: "other", tile: "clear" };
      }

      if(target === "tile") {

        answerSoon(laterLinked && (clicked().filter((each) => each === "tile").length > 1));
      }
    };
  }

  /**
   * Holds the return load's goto, the second load the TV Everywhere login sends, and settles every other at once.
   * @param hold - What the row does with the held goto as it arrives.
   */
  function holdReturn(hold: (call: PendingPageCall<Nullable<HTTPResponse>>) => void): void {

    answerGoto = (call): void => {

      if(loads.length === 2) {

        hold(call);

        return;
      }

      call.resolve(null);
    };
  }

  /**
   * Commits the held return load once RETURN_COMMIT_MS has passed: the tab's view becomes the fresh page's, the link control clear and no picker, the
   * navigation commits and the goto settles.
   * @param call - The held goto.
   * @returns A reading of the clock at the commit, NaN until it lands.
   */
  function commitLater(call: PendingPageCall<Nullable<HTTPResponse>>): () => number {

    let committedAt = Number.NaN;

    clock.schedule(() => {

      committedAt = clock.now();
      view = { ...NOTHING, control: "clear" };
      tab().commitNavigation();
      call.resolve(null);
    }, RETURN_COMMIT_MS);

    return (): number => committedAt;
  }

  test("the next try begins only once the return load has committed, so a picker the last try left over the control is never read and the next provider " +
    "links the site", async () => {

    let committedAt = (): number => Number.NaN;

    loggedIn("hulu", "sling");
    refuseFirstTry(true);
    holdReturn((call): void => { committedAt = commitLater(call); });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the second provider's try ran in full");
    assert.ok((clicks[2]?.at ?? Number.NaN) >= committedAt(), "its control's click landed once the return load had committed");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", refused: ["hulu"] }, "the site linked through the second provider, the first noted refused");
  });

  test("a password field the document the tab is leaving shows during the return load stops nothing, and the next try runs on the committed page", async () => {

    let fieldReads = 0;

    loggedIn("hulu", "sling");
    refuseFirstTry(true);
    readAnswered = (): void => { fieldReads += view.field ? 1 : 0; };
    holdReturn((call): void => {

      // The last try's provider draws its field after its try ended, on the document the tab still shows until the commit puts the fresh page in its place.
      view = { ...view, field: true };
      commitLater(call);
    });

    await markAndFire();
    await runToEnd();

    assert.equal(fieldReads, 0, "nothing was read while the tab still showed the document it was leaving");
    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the second provider's try ran in full");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", refused: ["hulu"] }, "the site linked through the second provider");
    assert.equal(stops, 0, "no stop was told");
  });

  test("an answer confirming the link during the held return load ends the TV Everywhere login linked through the last tile's provider, the page unread",
    async () => {

      let reads = 0;
      let readsAtHold = Number.NaN;

      loggedIn("hulu", "sling");
      refuseFirstTry(false);
      readAnswered = (): void => { reads++; };
      holdReturn((): void => {

        // The goto is never settled; the site's answer confirming the link arrives while it is out.
        readsAtHold = reads;
        clock.schedule(() => { tab().emit("response", profilesAnswer(true)); }, RETURN_COMMIT_MS);
      });

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile" ], "nothing was clicked after the first try");
      assert.equal(reads, readsAtHold, "and nothing was read once the return load was sent");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the first try's provider is noted linked and taken out of refused");
      assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
      assert.equal(stops, 0, "no stop was told");
    });

  test("an answer confirming the link once the link control's wait has begun, on a returned page showing no control, ends the TV Everywhere login linked",
    async () => {

      let answered = false;

      loggedIn("hulu", "sling");
      refuseFirstTry(false);

      // The return load commits onto a page showing no link control, and the site's answer confirming the link arrives at the control wait's first read.
      onLoad = (): void => {

        if(loads.length === 2) {

          view = NOTHING;
        }
      };
      readAnswered = (options): void => {

        if((loads.length === 2) && (options.control !== null) && !answered) {

          answered = true;
          tab().emit("response", profilesAnswer(true));
        }
      };

      await markAndFire();
      await runToEnd();

      assert.ok(answered, "precondition: the control's wait read the returned page");
      assert.deepEqual(clicked(), [ "control", "tile" ], "nothing was clicked after the first try");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the first try's provider, with no stop written");
      assert.equal(stops, 0, "no stop was told");
    });

  test("a window the tab opens while the return load is out is closed as it arrives, unread, and the next try runs on the committed page", async () => {

    let late: Nullable<FakePage> = null;

    loggedIn("hulu", "sling");
    refuseFirstTry(true);
    holdReturn((call): void => {

      // The last try's page opens a window showing a password field after its try ended, while the return load is out.
      late = openWindow("https://auth.stub-provider.test/login", { ...NOTHING, field: true });
      commitLater(call);
    });

    await markAndFire();
    await runToEnd();

    assert.equal((late as Nullable<FakePage>)?.closes.length, 1, "the window was closed as it arrived");
    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the second provider's try ran in full");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "sling", refused: ["hulu"] }, "the site linked through the second provider");
  });

  test("a window the second try's tile opens is followed and read, so its password field is that provider's login page", async (t) => {

    const { warn } = mockLog(t);

    let window: Nullable<FakePage> = null;
    let tiles = 0;

    loggedIn("hulu", "sling");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      if(target !== "tile") {

        return;
      }

      tiles++;

      if(tiles === 1) {

        answerSoon(false);

        return;
      }

      window = openWindow("https://auth.stub-provider.test/login", { ...NOTHING, field: true });
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "the second try ran its clicks");
    assert.deepEqual(guideReads, ["sling"], "the second try's window field was read as its provider's login page, that provider's guide read asked for");
    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the providers ran out after its login page");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's own login page"], "the stop names a TV provider's own login page");
    assert.equal((window as Nullable<FakePage>)?.closes.length, 1, "and the window closed");
  });

  test("a return load that fails ends the TV Everywhere login failed, with nothing clicked after the first try and its start standing", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu", "sling");
    refuseFirstTry(false);
    holdReturn((call): void => {

      clock.schedule(() => { call.reject(new Error("net::ERR_ABORTED at the return load.")); }, RETURN_COMMIT_MS);
    });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "nothing was clicked after the first try");
    assert.ok(linesOf(debug).some((line) => String(line[1]).startsWith("The TV Everywhere login of %s ended when its page failed")), "the run ended failed");
    assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION, refused: ["hulu"] },
      "the start stands, the first provider noted refused");
    assert.equal(stops, 0, "no stop was told");
  });
});

describe("TV Everywhere login - the hold of a linked page", () => {

  // How long after the tile's click the site's own authorize answer arrives, inside the hold the profiles answer before it began.
  const AUTHORIZE_AFTER_MS = 3000;

  /**
   * Has the link control's click draw the picker with the provider's tile in it, and the tile's click bring each answer the row hands, the span given after the
   * click.
   * @param answers - Each answer's span after the tile's click, beside the answer.
   */
  function answerAfterTile(answers: readonly (readonly [ number, () => HTTPResponse ])[]): void {

    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      if(target !== "tile") {

        return;
      }

      for(const [ after, answer ] of answers) {

        clock.schedule(() => { tab().emit("response", answer()); }, after);
      }
    };
  }

  /**
   * The instant of the latest TV Everywhere login's first tile click.
   * @returns The clock's reading at the click, or NaN when no tile was clicked.
   */
  function tileClickAt(): number {

    return clicks.find(({ target }) => target === "tile")?.at ?? Number.NaN;
  }

  /**
   * The instant the latest TV Everywhere login's page closed.
   * @returns The clock's reading at the close, or NaN while the page is open.
   */
  function closedAt(): number {

    return tab().closes[0] ?? Number.NaN;
  }

  test("a profiles answer alone after the tile's click holds the page LINK_HOLD_MS from the hold's start, reading no page and taking no act, and only then " +
    "notes the provider and marks the site verified", async (t) => {

    const lines = recordDebug(t);

    let reads = 0;

    loggedIn("hulu");
    readAnswered = (): void => { reads++; };
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);

    const [hold] = holdsIn(lines);
    const readsAtHold = reads;
    const siteReadsAtHold = siteReads;

    assert.ok(hold, "the page's hold began");
    assert.deepEqual(tab().closes, [], "with the page open");
    assert.equal(hold.provider, "Hulu", "its line names the provider");
    assert.equal(getSignInState(SITE)?.status, "needsLogin", "nothing is marked while the page is held");
    assert.equal(getLinkEntry(SITE)?.linkedBy, undefined, "and nothing is noted");

    await runToEnd();

    assert.ok((closedAt() >= (hold.at + LINK_HOLD_MS)) && (closedAt() <= (hold.at + LINK_HOLD_MS + LOGIN_WATCH_INTERVAL_MS)),
      "the page closed at the turn the hold's bound came due");
    assert.deepEqual(clicked(), [ "control", "tile" ], "no click went out during the hold");
    assert.ok(clicks.every(({ at }) => at < hold.at), "every click came before it");
    assert.deepEqual(typed(), [], "no text was typed");
    assert.equal(reads, readsAtHold, "and no page was read");
    assert.equal(siteReads, siteReadsAtHold, "nor read as a channel website's page");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked once the page closed");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the provider is noted and the start lifted");
  });

  test("a classic session answer alone after the tile's click ends the try linked through its provider and holds the page LINK_HOLD_MS from the hold's start",
    async (t) => {

      const lines = recordDebug(t);

      loggedIn("hulu");
      answerAfterTile([[ STEP_MS, sessionAnswer ]]);

      await markAndFire();
      await runToEnd();

      const [hold] = holdsIn(lines);

      assert.ok(hold, "the session answer began the page's hold");
      assert.equal(hold.provider, "Hulu", "its line names the provider");
      assert.ok(hold.at <= (tileClickAt() + STEP_MS + LOGIN_WATCH_INTERVAL_MS), "the try ended linked at the turn that read the session answer");
      assert.ok((closedAt() >= (hold.at + LINK_HOLD_MS)) && (closedAt() <= (hold.at + LINK_HOLD_MS + LOGIN_WATCH_INTERVAL_MS)),
        "the page closed at the turn the hold's bound came due");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
      assert.equal(getSignInState(SITE)?.status, "verified", "and reads linked");
    });

  for(const host of PLATFORM_HOSTS) {

    test("the platform's user answer on " + host + " alone after the tile's click ends the try linked through its provider and holds the page LINK_HOLD_MS " +
      "from the hold's start", async (t) => {

      const lines = recordDebug(t);

      loggedIn("hulu");
      answerAfterTile([[ STEP_MS, (): HTTPResponse => userAnswer(host) ]]);

      await markAndFire();
      await runToEnd();

      const [hold] = holdsIn(lines);

      assert.ok(hold, "the user answer began the page's hold");
      assert.equal(hold.provider, "Hulu", "its line names the provider");
      assert.ok((closedAt() >= (hold.at + LINK_HOLD_MS)) && (closedAt() <= (hold.at + LINK_HOLD_MS + LOGIN_WATCH_INTERVAL_MS)),
        "the page closed at the turn the hold's bound came due");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
      assert.equal(getSignInState(SITE)?.status, "verified", "and reads linked");
    });
  }

  test("an authorize answer after the profiles answer ends the hold at the turn that reads it, the site linked through the provider", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([ [ STEP_MS, (): HTTPResponse => profilesAnswer(true) ], [ AUTHORIZE_AFTER_MS, authorizeAnswer ] ]);

    await markAndFire();
    await runToEnd();

    const [hold] = holdsIn(lines);
    const authorizedAt = tileClickAt() + AUTHORIZE_AFTER_MS;

    assert.ok(hold, "the profiles answer began the page's hold");
    assert.ok(hold.at < authorizedAt, "precondition: the hold began before the authorize answer arrived");
    assert.ok((closedAt() >= authorizedAt) && (closedAt() <= (authorizedAt + LOGIN_WATCH_INTERVAL_MS)), "the hold ended at the turn that read the authorize answer");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
    assert.equal(getSignInState(SITE)?.status, "verified", "and reads linked");
  });

  test("an authorize answer alone after the tile's click, confirming the link as the site's own use of it, ends the hold at its first turn", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, authorizeAnswer ]]);

    await markAndFire();
    await runToEnd();

    const [hold] = holdsIn(lines);

    assert.ok(hold, "the authorize answer that ended the try began the page's hold");
    assert.ok(closedAt() < (hold.at + LOGIN_WATCH_INTERVAL_MS), "the hold ended at its first turn, before its cadence came round");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
    assert.equal(getSignInState(SITE)?.status, "verified", "and reads linked");
  });

  test("a confirmed read of the page at the try's limit holds the page LINK_HOLD_MS from the limit", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      // The tile's click brings no answer the watch reads, and the page reads linked once its link took, so the try's limit reads it there.
      if(target === "tile") {

        siteVerdict = "confirmed";
      }
    };

    await markAndFire();
    await runToEnd();

    const [hold] = holdsIn(lines);

    assert.ok(hold, "the page's hold began");
    assert.ok(hold.at >= (tileClickAt() + ATTEMPT_DEADLINE_MS), "at the try's limit");
    assert.ok(closedAt() >= (hold.at + LINK_HOLD_MS), "and the page stayed open LINK_HOLD_MS from it");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
  });

  test("a confirmed answer read on the return between tries holds the page, the site linked through the last tile's provider", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu", "sling");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      // The first tile's click brings an unlinked answer, so its try refuses at its limit.
      if(target === "tile") {

        answerSoon(false);
      }
    };

    // The return to the channel's page between the tries brings the late confirmation.
    onLoad = (fake): void => {

      if(loads.length === 2) {

        fake.emit("response", profilesAnswer(true));
      }
    };

    await markAndFire();
    await runToEnd();

    const [hold] = holdsIn(lines);

    assert.ok(hold, "the page's hold began");
    assert.ok(hold.at >= (loads[1]?.at ?? Number.NaN), "once the return load was out");
    assert.equal(hold.provider, "Hulu", "naming the last tile's provider");
    assert.ok(closedAt() >= (hold.at + LINK_HOLD_MS), "and the page stayed open LINK_HOLD_MS from it");
    assert.deepEqual(clicked(), [ "control", "tile" ], "nothing was clicked after the first try");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the first try's provider is noted linked and taken out of refused");
  });

  test("a confirmed answer the gate before a later try's tile click reads holds the page, the tile unclicked and the site linked through the last tile's provider",
    async (t) => {

      const lines = recordDebug(t);

      loggedIn("hulu", "sling");
      setServiceOrder([ "hulu", "sling" ]);
      afterClick = (target): void => {

        // The first tile's click brings an unlinked answer, so its try refuses at its limit.
        if(target === "tile") {

          answerSoon(false);

          return;
        }

        if(clicked().filter((each) => each === "control").length < 2) {

          view = { ...view, tile: "clear" };

          return;
        }

        // The second control's click draws the tile under a cover its wait reads past, and the site's answer confirming the link arrives before the cover
        // clears, so the gate before the tile's click is the first read of it.
        view = { ...view, tile: "other" };
        answerSoon(true);
        clock.schedule(() => { view = { ...view, tile: "clear" }; }, LOGIN_WATCH_INTERVAL_MS * 2);
      };

      await markAndFire();
      await runToEnd();

      const [hold] = holdsIn(lines);

      assert.deepEqual(clicked(), [ "control", "tile", "control" ], "the second tile was never clicked");
      assert.ok(hold, "the page's hold began");
      assert.equal(hold.provider, "Hulu", "naming the last tile's provider");
      assert.ok(closedAt() >= (hold.at + LINK_HOLD_MS), "and the page stayed open LINK_HOLD_MS from it");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the first try's provider is noted linked and taken out of refused");
    });

  test("a linked try's window stands through the hold with its answers still read, and closes as the page's work ends", async (t) => {

    const lines = recordDebug(t);

    let window: Nullable<FakePage> = null;

    loggedIn("hulu");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      if(target !== "tile") {

        return;
      }

      // The tile opens the provider's window and the tab's profiles answer confirms the link, and the window's own authorize answer, the site's use of the
      // link, arrives during the hold.
      const opened = openWindow("https://link.stub-provider.test/confirm");

      window = opened;
      answerSoon(true);
      clock.schedule(() => { opened.emit("response", authorizeAnswer()); }, AUTHORIZE_AFTER_MS);
    };

    await markAndFire();
    await runToHold(lines);

    const [hold] = holdsIn(lines);

    assert.ok(hold, "the page's hold began");
    assert.deepEqual((window as Nullable<FakePage>)?.closes, [], "with the try's window still open");

    await runToEnd();

    const authorizedAt = tileClickAt() + AUTHORIZE_AFTER_MS;
    const windowCloses = (window as Nullable<FakePage>)?.closes ?? [];
    const windowClosedAt = windowCloses[0] ?? Number.NaN;

    assert.ok((closedAt() >= authorizedAt) && (closedAt() <= (authorizedAt + LOGIN_WATCH_INTERVAL_MS)), "the window's authorize answer ended the hold at its turn");
    assert.equal(windowCloses.length, 1, "the window closed once");
    assert.ok((windowClosedAt >= authorizedAt) && (windowClosedAt <= closedAt()), "as the hold ended, with the page");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
  });

  test("a window arriving during the hold is closed as it arrives and never followed, the page held on", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);

    assert.equal(holdsIn(lines).length, 1, "precondition: the page's hold began");

    const arrivedAt = clock.now();
    const late = openWindow("https://www." + SITE_DOMAIN + "/promo");

    await settle(SETTLE_TURNS);

    assert.deepEqual(late.closes, [arrivedAt], "the window was closed as it arrived");
    assert.deepEqual(late.listeners, [], "and never followed");
    assert.deepEqual(tab().closes, [], "while the page is still held");

    await runToEnd();

    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the site linked through the provider");
  });

  test("the exit sequence's stop during the hold ends the TV Everywhere login aborted, with no provider noted, no verified mark and its start standing",
    async (t) => {

      const lines = recordDebug(t);

      loggedIn("hulu");
      answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

      await markAndFire();
      await runToHold(lines);

      assert.equal(holdsIn(lines).length, 1, "precondition: the page's hold began");

      await runFor(LINK_HOLD_MS / 2);

      assert.deepEqual(tab().closes, [], "precondition: the page is still held");

      stopTvEverywhereLogin();
      await settle(SETTLE_TURNS);
      await runToEnd();

      assert.equal(getSignInState(SITE)?.status, "needsLogin", "the site was never marked verified");
      assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "no provider was noted, and the start stands");
      assert.ok(lines.some(({ line }) => (line[0] === CATEGORY) && String(line[1]).includes("was stopped")), "the stop's line");
    });

  test("the exit sequence's stop landing as the hold begins is read at the hold's first turn, and ends the TV Everywhere login aborted with no provider noted " +
    "and no verified mark", async (t) => {

    // The stop lands as the hold's line is logged, after the try's last read and before the hold's first turn, so that turn's read of what ends the walk meets
    // it ahead of any wait.
    const lines = recordDebug(t, (line) => {

      if(isHoldLine(line)) {

        stopTvEverywhereLogin();
      }
    });

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToEnd();

    assert.equal(holdsIn(lines).length, 1, "the page's hold began");
    assert.equal(getSignInState(SITE)?.status, "needsLogin", "the site was never marked verified");
    assert.deepEqual(getLinkEntry(SITE), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "no provider was noted, and the start stands");
    assert.ok(lines.some(({ line }) => (line[0] === CATEGORY) && String(line[1]).includes("was stopped")), "the stop's line");
  });

  test("a login put on screen during the hold ends it at its next turn with the link standing", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);
    await runFor(LINK_HOLD_MS / 4);

    const [hold] = holdsIn(lines);
    const shownAt = clock.now();

    loginOnScreen = true;

    await runToEnd();

    assert.ok(hold, "the page's hold began");
    assert.ok((closedAt() >= shownAt) && (closedAt() <= (shownAt + LOGIN_WATCH_INTERVAL_MS)), "the hold ended at its next turn");
    assert.ok(closedAt() < (hold.at + LINK_HOLD_MS), "short of its bound");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "through the provider");
    assert.equal(stops, 0, "and no stop was told");
  });

  test("a page dialog during the hold is dismissed and ends it at its next turn with the link standing, no stop written or told", async (t) => {

    const lines = recordDebug(t);

    let dismissed = 0;

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);
    await runFor(LINK_HOLD_MS / 4);

    const [hold] = holdsIn(lines);
    const shownAt = clock.now();

    tab().emit("dialog", { dismiss: async (): Promise<void> => { dismissed++; } });

    await runToEnd();

    assert.ok(hold, "the page's hold began");
    assert.equal(dismissed, 1, "the dialog was dismissed");
    assert.ok((closedAt() >= shownAt) && (closedAt() <= (shownAt + LOGIN_WATCH_INTERVAL_MS)), "the hold ended at its next turn");
    assert.ok(closedAt() < (hold.at + LINK_HOLD_MS), "short of its bound");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "through the provider, with no stop written");
    assert.equal(stops, 0, "and no stop was told");
  });

  test("another reading's verified mark during the hold ends it at its next turn with the link standing, the provider noted", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);
    await runFor(LINK_HOLD_MS / 4);

    const [hold] = holdsIn(lines);
    const markedAt = clock.now();

    markSignInVerified(SITE);

    await runToEnd();

    assert.ok(hold, "the page's hold began");
    assert.ok((closedAt() >= markedAt) && (closedAt() <= (markedAt + LOGIN_WATCH_INTERVAL_MS)), "the hold ended at its next turn");
    assert.ok(closedAt() < (hold.at + LINK_HOLD_MS), "short of its bound");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the provider the link came through is noted");
  });

  test("the page gone during the hold, as a relaunch leaves it, ends the hold at its next turn with the link standing", async (t) => {

    const lines = recordDebug(t);

    loggedIn("hulu");
    answerAfterTile([[ STEP_MS, (): HTTPResponse => profilesAnswer(true) ]]);

    await markAndFire();
    await runToHold(lines);
    await runFor(LINK_HOLD_MS / 4);

    const [hold] = holdsIn(lines);
    const goneAt = clock.now();

    // The browser's connection drops while the tab still reads open, as Puppeteer's page reads once a relaunch has killed it.
    tab().setBrowserConnected(false);

    await runToEnd();

    assert.ok(hold, "the page's hold began");
    assert.ok((closedAt() >= goneAt) && (closedAt() <= (goneAt + LOGIN_WATCH_INTERVAL_MS)), "the hold ended at its next turn");
    assert.ok(closedAt() < (hold.at + LINK_HOLD_MS), "short of its bound");
    assert.equal(getSignInState(SITE)?.status, "verified", "the site reads linked");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "through the provider");
  });

  test("the cap during the hold ends it with the link standing", async (t) => {

    const lines = recordDebug(t);
    const capAt = START + ARM_DELAY_MS + ATTEMPT_CAP_MS;

    let tiles = 0;

    loggedIn("hulu", "sling", "spectrum");
    setServiceOrder([ "hulu", "sling", "spectrum" ]);
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, tile: "clear" };
      }

      if(target !== "tile") {

        return;
      }

      tiles++;

      // Each earlier tile's click brings an unlinked answer, so its try refuses at its limit, and the last provider's answer confirming the link arrives
      // within the hold's bound of the cap.
      if(tiles < 3) {

        answerSoon(false);

        return;
      }

      clock.schedule(() => { tab().emit("response", profilesAnswer(true)); }, capAt - (LINK_HOLD_MS / 2) - clock.now());
    };

    await markAndFire();
    await runToEnd();

    const [hold] = holdsIn(lines);

    assert.ok(hold, "the page's hold began");
    assert.ok(hold.at < capAt, "before the cap");
    assert.ok((closedAt() >= capAt) && (closedAt() < (hold.at + LINK_HOLD_MS)), "and the cap ended it short of its bound");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "spectrum", refused: [ "hulu", "sling" ] }, "the site linked through the third try's provider");
    assert.equal(getSignInState(SITE)?.status, "verified", "and reads linked");
  });

  test("a subject that reads linked before anything is clicked ends the TV Everywhere login linked at once, its page held for nothing", async (t) => {

    const lines = recordDebug(t);
    const cases: readonly (readonly [ string, () => void ])[] = [
      [ "a page whose single read finds it linked", (): void => { siteVerdict = "confirmed"; } ],
      [ "an answer confirming the link during the page's load", (): void => {

        siteVerdict = "unconfirmed";
        onLoad = (fake): void => { fake.emit("response", profilesAnswer(true)); };
      } ]
    ];

    loggedIn("hulu");

    for(const [ name, set ] of cases) {

      set();

      // eslint-disable-next-line no-await-in-loop -- Each case's TV Everywhere login runs to its end before the next begins.
      await markAndFire();

      const firedAt = clock.now();

      // eslint-disable-next-line no-await-in-loop -- As above.
      await runToEnd();

      assert.ok((closedAt() - firedAt) <= LOGIN_WATCH_INTERVAL_MS, name + ": the page closed at once");
      assert.deepEqual(clicked(), [], name + ": nothing was clicked");
      assert.equal(getSignInState(SITE)?.status, "verified", name + ": the site reads linked");
    }

    assert.deepEqual(holdsIn(lines), [], "no hold began");
  });
});

describe("TV Everywhere login - the picker's search box", () => {

  /**
   * Has the link control's click draw a picker that shows no tile of the provider and offers its search box, the box's click take the page's focus, and the
   * provider's name typed into it leave the provider's tile, whose click links the site.
   */
  function searchablePicker(): void {

    afterClick = (target): void => {

      view = (target === "control") ? { ...view, searchBox: true } : ((target === "search") ? { ...view, focused: true } : view);

      if(target === "tile") {

        answerSoon(true);
      }
    };
    afterType = (): void => { view = { ...view, tile: "clear" }; };
  }

  test("a picker showing no tile of the provider through the page wait is searched: its box clicked once, the provider's first name from the table typed " +
    "once, and the tile it leaves clicked once, which links the site", async () => {

    const searches: (Nullable<TvEverywhereLoginSearchRead>)[] = [];

    loggedIn("spectrum");
    searchablePicker();
    readAnswered = (options): void => {

      if(options.tile !== null) {

        searches.push(options.search);
      }
    };

    await markAndFire();
    await runToEnd();

    const at = (target: string): number => clicks.find((click) => click.target === target)?.at ?? Number.NaN;

    assert.deepEqual(clicked(), [ "control", "search", "tile" ], "the box and the tile took one click each");
    assert.deepEqual(typed(), ["Spectrum"], "one text, the provider's first name from the table, through one insertion");
    assert.ok((at("search") - at("control")) >= PAGE_WAIT_MS, "the search waited out the page wait for the tile");
    assert.equal(searches.at(-1), "scoped", "the tile was read inside the search's scope once the name was typed");
    assert.ok(searches.slice(0, -1).includes("field"), "and the wait before it read the picker's search box");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "spectrum" }, "the site linked through the provider");
  });

  test("a tile drawing during the page wait takes its click with nothing typed, though the picker offers its search box", async () => {

    loggedIn("spectrum");
    afterClick = (target): void => {

      if(target === "control") {

        view = { ...view, searchBox: true };
        clock.schedule(() => { view = { ...view, tile: "clear" }; }, PAGE_WAIT_MS / 2);
      }

      if(target === "tile") {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "no search box was clicked");
    assert.deepEqual(typed(), [], "and nothing was typed");
  });

  test("a picker offering no search box at the lapse refuses the provider with nothing typed", async () => {

    loggedIn("spectrum");
    afterClick = (): void => { /* The picker shows no tile and no box naming a provider. */ };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["control"], "nothing but the link control was clicked");
    assert.deepEqual(typed(), [], "nothing was typed");
    assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: toldAt, endedBy: VERSION, refused: ["spectrum"] },
      "the provider was refused, the stop stamped as it was told");
  });

  test("a search box whose click leaves the focus on another input refuses the provider with nothing typed", async () => {

    loggedIn("spectrum");
    searchablePicker();
    afterClick = (target): void => { view = (target === "control") ? { ...view, searchBox: true } : view; };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "search" ], "the box took its click");
    assert.deepEqual(typed(), [], "and nothing was typed with the focus elsewhere");
    assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: toldAt, endedBy: VERSION, refused: ["spectrum"] },
      "the provider was refused, the stop stamped as it was told");
  });

  test("an email field at the focus read ends the TV Everywhere login as needing a person, with nothing typed and no next provider tried", async () => {

    loggedIn("spectrum", "hulu");
    searchablePicker();
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, searchBox: true } : ((target === "search") ? { ...view, field: true, focused: true } : view);
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "search" ], "nothing was clicked after the field showed, and no next provider's try");
    assert.deepEqual(typed(), [], "nothing was typed");
    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the stop needs a person");
    assert.equal(getLinkEntry(SITE)?.refused, undefined, "no provider was refused");
  });

  test("a login on screen read directly before the text gives way with nothing typed and the start standing", async () => {

    loggedIn("spectrum");
    searchablePicker();
    readAnswered = (options): void => {

      // The person opens a login in the moment the focus read answers.
      if(options.search === "focus") {

        loginOnScreen = true;
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "search" ], "the box took its click");
    assert.deepEqual(typed(), [], "and nothing was typed once the TV Everywhere login gave way");
    assert.equal(getLinkEntry(SITE)?.end, "unfinished", "the start stands");
  });

  test("no tile after the text refuses the provider with no second text in the try", async () => {

    loggedIn("spectrum");
    searchablePicker();
    afterType = (): void => { /* The search leaves no tile of the provider. */ };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "search" ], "no tile was clicked");
    assert.deepEqual(typed(), ["Spectrum"], "the name was typed once");
    assert.deepEqual(getLinkEntry(SITE), { end: "noService", endedAt: toldAt, endedBy: VERSION, refused: ["spectrum"] },
      "the provider was refused, the stop stamped as it was told");
  });

  test("a second terms prompt over the tile after the text, once the wait before it agreed over the tile, takes no second agree and stops the TV Everywhere " +
    "login unrecognized with no provider noted refused", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("spectrum");

    // The control's click draws a terms prompt over the provider's tile, and its agree leaves a picker showing no tile of the provider, which offers its
    // search box; the search draws its one result under a second prompt.
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "agree" } : ((target === "agree") ? { ...view, searchBox: true, tile: null } :
        ((target === "search") ? { ...view, focused: true } : view));
    };
    afterType = (): void => { view = { ...view, tile: "agree" }; };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "agree", "search" ], "one agree over the tile in the try, and none after the text");
    assert.deepEqual(typed(), ["Spectrum"], "the name was typed once");
    assert.equal(getLinkEntry(SITE)?.end, "unrecognized", "the stop");
    assert.equal(getLinkEntry(SITE)?.refused, undefined, "no provider noted refused");
    assert.deepEqual(stopEvidence(warn), ["something it does not recognize over the TV provider's tile on www." + SITE_DOMAIN + "/live"],
      "the stop names the prompt left over the tile");
  });
});

describe("TV Everywhere login - Google's chooser and consent page", () => {

  // Google's account chooser and consent page, as YouTube TV's links reached them, on the login host its TV provider row declares.
  const CHOOSER_URL = "https://accounts.google.com/v3/signin/accountchooser";
  const CONSENT_URL = "https://accounts.google.com/signin/oauth/v3/consent";

  // What a page showing the control of the act its read looks for shows.
  const ACT_SHOWN: View = { ...NOTHING, google: true };

  /**
   * Has the link control's click draw YouTube TV's tile, the tile's click open a window at an address, showing at each read what the row's reading answers for
   * the instant the window opened, and each act's click on Google's pages run the row's hook with the window.
   * @param url - The window's address.
   * @param shows - What the window shows at each read, from the instant it opened.
   * @param onAct - What an act's click does, handed the act and the window.
   * @returns A reading of the window the tile opened, null until it opens.
   */
  function tileOpens(url: string, shows: (openedAt: number) => View, onAct: (act: string, window: FakePage) => void): () => Nullable<FakePage> {

    let opened: Nullable<FakePage> = null;

    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        const openedAt = clock.now();

        opened = openWindow(url, () => shows(openedAt));

        return;
      }

      const window = opened;

      if((window !== null) && [ "account", "continue" ].includes(target)) {

        onAct(target, window);
      }
    };

    return (): Nullable<FakePage> => opened;
  }

  test("on the tile's window, the chooser showing one account takes its click and the consent page then takes Continue, and the answer after them " +
    "links the site", async () => {

    const consentReads: Extract<TvEverywhereLoginGoogleRead, { act: "continue" }>[] = [];

    let shows: View = ACT_SHOWN;

    loggedIn("yttv");
    readAnswered = (options): void => {

      if(options.google?.act === "continue") {

        consentReads.push(options.google);
      }
    };

    const opened = tileOpens(CHOOSER_URL, () => shows, (act, window): void => {

      if(act === "account") {

        window.setUrl(CONSENT_URL);

        return;
      }

      window.setUrl("https://www." + SITE_DOMAIN + "/provider-linked");
      shows = NOTHING;
      answerSoon(true);
    });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "account", "continue" ], "each act once");
    assert.ok(clicks.filter(({ target }) => [ "account", "continue" ].includes(target)).every(({ page }) => page === opened()?.page), "both on the window");
    assert.ok(consentReads.length > 0, "precondition: the consent page was read");
    assert.ok(consentReads.every(({ levels }) => levels === 4), "the consent read's terms");
    assert.deepEqual(guideReads, [], "no login page was read");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "yttv" }, "the site linked through YouTube TV");
  });

  test("on the tab itself, as the tile's click took it to the chooser, the account and then Continue take their clicks there", async () => {

    loggedIn("yttv");
    afterClick = (target): void => {

      switch(target) {

        case "control": {

          view = { ...view, tile: "clear" };

          break;
        }

        case "tile": {

          tab().setUrl(CHOOSER_URL);
          view = { ...NOTHING, google: true };

          break;
        }

        case "account": {

          tab().setUrl(CONSENT_URL);

          break;
        }

        default: {

          tab().setUrl(SITE_URL);
          view = NOTHING;
          answerSoon(true);
        }
      }
    };

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "account", "continue" ], "each act once");
    assert.ok(clicks.every(({ page }) => page === tab().page), "every click on the tab");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "yttv" }, "the site linked through YouTube TV");
  });

  test("Continue on a consent page met with no account click in the try takes its click", async () => {

    loggedIn("yttv");
    tileOpens(CONSENT_URL, () => ACT_SHOWN, (): void => { answerSoon(true); });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "continue" ], "Continue took its click straight after the tile");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "yttv" }, "and the site linked");
  });

  for(const [ name, url, act ] of [ [ "an account entry", CHOOSER_URL, "account" ], [ "a Continue", CONSENT_URL, "continue" ] ] as const) {

    test(name + " drawing 2.5 s after its page commits takes its click, the hold waiting the page wait on that page", async () => {

      loggedIn("yttv");
      tileOpens(url, (openedAt) => ((clock.now() - openedAt) >= 2500) ? ACT_SHOWN : NOTHING, (): void => { answerSoon(true); });

      await markAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [ "control", "tile", act ], "the late control took its click");
      assert.deepEqual(guideReads, [], "the page was not read as the login page first");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "yttv" }, "and the site linked");
    });
  }

  test("a chooser of two accounts is read as the login page once the page wait passes, and the next provider's try follows", async () => {

    loggedIn("yttv", "hulu");
    setServiceOrder([ "yttv", "hulu" ]);
    tileOpens(CHOOSER_URL, () => NOTHING, (): void => { /* No act shows. */ });

    const onTile = afterClick;

    afterClick = (target): void => {

      onTile(target);

      // The second provider's tile links the site.
      if((target === "tile") && (clicked().filter((each) => each === "tile").length > 1)) {

        answerSoon(true);
      }
    };

    await markAndFire();
    await runToEnd();

    const tiles = clicks.filter(({ target }) => target === "tile");
    const controls = clicks.filter(({ target }) => target === "control");

    assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "nothing was clicked on the chooser");
    assert.ok(((controls[1]?.at ?? 0) - (tiles[0]?.at ?? 0)) >= (PAGE_WAIT_MS + LOGIN_WATCH_HOLD_MS), "the hold counted only once the page wait passed");
    assert.deepEqual(guideReads, ["yttv"], "YouTube TV's guide read was asked for at its login page");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the next provider linked the site");
  });

  test("a consent page showing a text input is read as the login page once the page wait passes, Continue never clicked, and the next provider's try follows",
    async () => {

      // The first provider's tile opens a window whose every read runs readTvEverywhereLoginPage itself over a consent page meeting each other condition of Continue's,
      // so its input alone stands between the page and the click. The second provider's tile links the site.
      const heading = "Stub-TVE wants access to your Google Account";
      const html = consentPage(heading, 4, "<button>Cancel</button>", "<input type=\"text\" name=\"note\">");
      const reads: TvEverywhereLoginReadOptions[] = [];

      loggedIn("yttv", "hulu");
      setServiceOrder([ "yttv", "hulu" ]);
      afterClick = (target): void => {

        if(target === "control") {

          view = { ...view, tile: "clear" };

          return;
        }

        if(target !== "tile") {

          return;
        }

        if(clicked().filter((each) => each === "tile").length > 1) {

          answerSoon(true);

          return;
        }

        const window = makeFakePage({ clock, onEvaluate: (call): void => {

          const name = (call.args[0] as { name: string }).name;

          if(name !== "readTvEverywhereLoginPage") {

            call.reject(new Error("The consent window double does not answer " + name + "."));

            return;
          }

          const options = call.args[1] as TvEverywhereLoginReadOptions;

          reads.push(options);
          call.resolve(withDocument(html, () => {

            layOut();

            return readTvEverywhereLoginPage(options);
          }));
        }, url: CONSENT_URL });

        tab().emit("popup", window.page);
      };

      await markAndFire();
      await runToEnd();

      const consentRead = reads.find((options) => options.google?.act === "continue");
      const tiles = clicks.filter(({ target }) => target === "tile");
      const controls = clicks.filter(({ target }) => target === "control");

      assert.ok(consentRead, "precondition: the window was read for Continue");
      assert.equal(withDocument(consentPage(heading, 4), () => {

        layOut();

        return readTvEverywhereLoginPage(consentRead).google;
      }), true, "precondition: the same read takes Continue on the page less its input");
      assert.deepEqual(clicked(), [ "control", "tile", "control", "tile" ], "Continue was never clicked");
      assert.ok(((controls[1]?.at ?? 0) - (tiles[0]?.at ?? 0)) >= (PAGE_WAIT_MS + LOGIN_WATCH_HOLD_MS), "the hold counted only once the page wait passed");
      assert.deepEqual(guideReads, ["yttv"], "YouTube TV's guide read was asked for at its login page");
      assert.deepEqual(getLinkEntry(SITE), { linkedBy: "hulu" }, "the next provider linked the site");
    });

  test("an account click leading to no consent page is watched to a confirmed reading with nothing more clicked", async () => {

    loggedIn("yttv");
    tileOpens(CHOOSER_URL, () => ACT_SHOWN, (_act, window): void => {

      window.setUrl("https://www." + SITE_DOMAIN + "/provider-linked");
      clock.schedule(() => { tab().emit("response", profilesAnswer(true)); }, 3000);
    });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "account" ], "no act followed the account's click");
    assert.deepEqual(getLinkEntry(SITE), { linkedBy: "yttv" }, "the site linked");
  });

  test("after Continue nothing more is clicked, and with the consent page standing and no answer the try's watch runs to its limit", async () => {

    loggedIn("yttv");
    tileOpens(CONSENT_URL, () => ACT_SHOWN, (): void => { /* The consent page stays, and no answer comes. */ });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile", "continue" ], "Continue once and nothing after it");
    assert.deepEqual(guideReads, [], "the consent page whose act was taken is never the login page");
    assert.deepEqual(getLinkEntry(SITE), { end: "noAnswer", endedAt: toldAt, endedBy: VERSION }, "the try ran to its limit with no answer, stamped as it was told");
  });

  test("an email field on Google's consent page is YouTube TV's login page, with Continue never clicked", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("yttv");
    tileOpens(CONSENT_URL, () => ({ ...ACT_SHOWN, field: true }), (): void => { /* Never reached. */ });

    await markAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "Continue was never clicked");
    assert.deepEqual(guideReads, ["yttv"], "YouTube TV's guide read was asked for at its login page");
    assert.equal(getLinkEntry(SITE)?.end, "needsPerson", "the providers ran out after its login page");
    assert.deepEqual(stopEvidence(warn), ["a TV provider's own login page"], "the stop names a TV provider's own login page");
  });
});

describe("TV Everywhere login - Fox One", () => {

  // Fox One's sign-in record as the subject its TV Everywhere login links, and the start page that login opens.
  const FOX: SignInSubject = { id: "foxone", kind: "signIn" };
  const FOX_URL = "https://www.fox.com";

  /**
   * Marks Fox One needing login, as its wall does when its link lapses, and fires the TV Everywhere login it arms.
   */
  async function markFoxAndFire(): Promise<void> {

    markSignInNeedsLogin(FOX);

    await step(ARM_DELAY_MS);
  }

  /**
   * Runs a Fox One TV Everywhere login whose try clicks its control and Hulu's tile and reads nothing at its limit, so it ends unfinished and
   * leaves its link check pending.
   */
  async function pendLinkCheck(): Promise<void> {

    loggedIn("hulu");
    liftTvEverywhereLoginEnd(FOX);
    guideReads = [];

    await markFoxAndFire();
    await runToEnd();

    assert.deepEqual(guideReads, ["foxone"], "precondition: Fox One's guide read was asked for");
  }

  beforeEach(() => {

    enabled = new Set<string>(["foxone"]);
  });

  test("Fox One's needs-login mark arms its TV Everywhere login while its switch is on, which opens its start page and finds its control by its declared text, whole " +
    "and without regard to case; nothing arms with its switch off or for a record declaring no TV provider link", async (t) => {

    const { debug } = mockLog(t);
    const rules: SignInPageRule[] = [];

    loggedIn("hulu");
    readAnswered = (options): void => {

      if(options.control !== null) {

        rules.push(options.control);
      }
    };
    enabled = new Set<string>([ "direct", "hulu" ]);

    await markFoxAndFire();

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    await runFor(ARM_DELAY_MS * 2);

    assert.equal(tabs.length, 0, "Channel Website's switch arms nothing for Fox One, and Hulu's own arms no linking of Hulu");
    assert.deepEqual(skips(debug), [], "not even a slot a fire would drop");

    loggedIn("hulu");
    enabled = new Set<string>(["foxone"]);

    await markFoxAndFire();
    await runUntil(() => clicked().includes("control"), "its control's click");

    assert.deepEqual(loads.map(({ url }) => url), [FOX_URL], "its start page");

    const [rule] = rules;

    assert.ok(rule, "precondition: the control was read by a rule");

    const found = (control: string): Nullable<TvEverywhereLoginCover> => withDocument("<header><a href=\"/shows\">Shows</a>" + control + "</header>", () => {

      for(const element of Array.from(document.querySelectorAll("*"))) {

        stubRect(element, { height: 40, width: 120, x: 10, y: 10 });
      }

      const paintedAt = (): Nullable<Element> => document.querySelector("[data-prismcast-tv-everywhere-login=\"control\"]");

      (document as unknown as { elementFromPoint: () => Nullable<Element> }).elementFromPoint = paintedAt;

      return readTvEverywhereLoginPage({ agree: null, control: rule, depth: CONTAINER_SEARCH_DEPTH, google: null, picker: false,
        providers: TV_PROVIDERS.map(({ names }) => names), search: null, tile: null, vendors: CMP_REGISTRY });
    }).control;

    assert.equal(found("<button>TV Provider</button>"), "clear", "the declared text");
    assert.equal(found("<button>tv provider</button>"), "clear", "without regard to case");
    assert.equal(found("<button>Link TV Provider</button>"), null, "and whole: a longer text is no control");
  });

  test("hands every read of its page, its window's among them, no declared agree control, since its record declares none", async () => {

    const agrees: Nullable<string>[] = [];

    let windowReads = 0;

    loggedIn("hulu");
    readAnswered = (options): void => { agrees.push(options.agree); };
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      // The tile's click opens the provider's window, which the try's turns read, and Fox One's answer then links it.
      if(target === "tile") {

        openWindow("https://auth.stub-provider.test/login", () => {

          windowReads++;

          return NOTHING;
        });
        answerSoon(true);
      }
    };

    await markFoxAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "precondition: the try clicked its control and Hulu's tile");
    assert.ok((windowReads > 0) && (agrees.length > windowReads), "precondition: the tab and the window were read");
    assert.deepEqual(agrees.filter((agree) => agree !== null), [], "no read carried a declared agree control");
  });

  // Each gate that reads Fox One's record, the condition a row sets for it, whether it re-arms, and the reason its line gives.
  const GATES: readonly (readonly [ string, () => void, boolean, string ])[] = [
    [ "Fox One not in use", (): void => { setServiceOrder(["hulu"]); }, false, "PrismCast does not count it as in use" ],
    [ "a stream on Fox One's domain", (): void => { streams = [makeRegistryEntry({ url: FOX_URL + "/live" })]; }, true, "a stream on it holds its site open" ],
    [ "another page held under Fox One's id", (): void => { heldIds = new Set(["foxone"]); }, true, "another page of its site is open" ]
  ];

  for(const [ name, set, rearms, reason ] of GATES) {

    test("reads its gate by its record for " + name, async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");
      set();

      await markFoxAndFire();

      assert.equal(tabs.length, 0, "no page opened");
      assert.ok(linesOf(debug).some((line) => String(line[1]).startsWith(rearms ? "Holding the TV Everywhere login" : "Skipping the TV Everywhere login") &&
        (line[2] === "Fox One") && (line[3] === reason)), "the gate's line");
    });
  }

  test("its try's limit ends the TV Everywhere login unfinished with no page read, asks for its guide read once the page closed, and its next verified event, a play's " +
    "among them, notes the try's provider as the one it linked through, the end lifted", async () => {

    const closedAtAsk: boolean[] = [];

    loggedIn("hulu");
    deps = { ...deps, requestServiceReads: (slugs): void => {

      guideReads.push(...slugs);
      closedAtAsk.push(tab().page.isClosed());
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);

    await markFoxAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "the try clicked its control and Hulu's tile");
    assert.equal(siteReads, 0, "no page was read, since Fox One's reads alike linked and unlinked");
    assert.deepEqual(getLinkEntry(FOX), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION }, "the start stands");
    assert.deepEqual(guideReads, ["foxone"], "Fox One's guide read was asked for");
    assert.deepEqual(closedAtAsk, [true], "once its page had closed");

    markSourcePlayed("stub-fox", { channel: { url: FOX_URL + "/live" }, domain: "fox.com", source: "stub-fox" }, FOX);

    assert.deepEqual(getLinkEntry(FOX), { linkedBy: "hulu" }, "the play's verified event noted Hulu, and the verified mark lifted the end");
  });

  test("its try's limit, asking for its guide read, warns nothing, since that read answers whether the link took", async (t) => {

    const { debug, warn } = mockLog(t);

    await pendLinkCheck();

    assert.equal(unfinishedEnds(debug).length, 1, "precondition: the TV Everywhere login ended unfinished");
    assert.equal(warn.mock.callCount(), 0, "no warning beside the guide read's ask");
  });

  test("its pending link check writes the stop at its next needs-login event, which says its link did not take, and drops with nothing written at its login " +
    "window's close, clearing its lists", async (t) => {

    const { warn } = mockLog(t);
    const drops: readonly (readonly [ string, () => void, readonly string[] ])[] = [
      [ "its next needs-login event", (): void => { markSignInNeedsLogin(FOX); }, ["no answer on whether Hulu linked it"] ],
      [ "its next needs-login event carrying an ask", (): void => { markSignInNeedsLogin(FOX, { ask: "zipCode" }); }, ["no answer on whether Hulu linked it"] ],
      [ "its login window's close", (): void => {

        noteTvEverywhereLoginProvider(FOX, "sling", "refused");
        noteTvEverywhereLoginWindowEnd({ service: "foxone", url: FOX_URL });

        assert.equal(getLinkEntry(FOX)?.refused, undefined, "its lists were cleared");
      }, [] ]
    ];

    for(const [ name, drop, evidence ] of drops) {

      afterClick = (target): void => { view = (target === "control") ? { ...view, tile: "clear" } : view; };

      // eslint-disable-next-line no-await-in-loop -- Each case pends its note before it drops it.
      await pendLinkCheck();

      const [ warned, told ] = [ stopEvidence(warn).length, stops ];

      drop();

      assert.equal(getLinkEntry(FOX)?.end, (evidence.length > 0) ? "noAnswer" : "unfinished", name + ": the stop written, or the start standing");
      assert.deepEqual(stopEvidence(warn).slice(warned), evidence, name + ": its stop lines");
      assert.deepEqual(linesOf(warn).filter((line) => line[0] === STOP_LINE).slice(warned).map((line) => [ line[1], line[3] ]),
        evidence.map(() => [ "Fox One", "Fox One" ]), name + ": each stop line names Fox One for the link and the login");
      assert.equal(stops - told, evidence.length, name + ": the stop observer's calls");

      markSignInVerified(FOX);

      assert.equal(getLinkEntry(FOX)?.linkedBy, undefined, name + " dropped the note");
    }
  });

  test("its ZIP code page after the tile stops the TV Everywhere login as needing a person, with that page's ask on its logged-out verdict", async (t) => {

    const { warn } = mockLog(t);
    const told: unknown[][] = [];

    // The observer reads what the alert's refresh reads, so the ask's verdict and the stop each stand by the time it is told.
    setTvEverywhereLoginStopObserver(() => { stops++; told.push([ getSignInState(FOX)?.ask, getLinkEntry(FOX)?.end ]); });

    loggedIn("hulu");
    afterClick = (target): void => {

      view = (target === "control") ? { ...view, tile: "clear" } : view;

      if(target === "tile") {

        tab().setUrl(FOX_URL + "/onboarding/zipcode");
      }
    };

    await markFoxAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "control", "tile" ], "nothing was clicked on the ZIP code page");
    assert.equal(getLinkEntry(FOX)?.end, "needsPerson", "the stop needs a person");
    assert.deepEqual([ getSignInState(FOX)?.status, getSignInState(FOX)?.ask ], [ "needsLogin", "zipCode" ], "the ask's logged-out verdict");
    assert.deepEqual(stopEvidence(warn), ["a page asking for zipCode on www.fox.com/onboarding/zipcode"], "one stop line");
    assert.equal(stops, 1, "the stop observer was told once");
    assert.deepEqual(told, [[ "zipCode", "needsPerson" ]], "once the ask's verdict and the stop had each landed");
  });

  test("its stop over a page showing no control refreshes the login alert once through the stop observer, as the composition root wires it, the line carrying the " +
    "stop's words", async (t) => {

    t.mock.method(LOG, "warn", () => { /* The stop's warning is read by the rows on stops. */ });

    const views: LoginAlertView[] = [];

    // The alert reads Fox One's switch through the running configuration, as the walk's stub reads it on.
    t.after(() => { CONFIG.channels.automaticLoginServices = []; });
    CONFIG.channels.automaticLoginServices = ["foxone"];
    loggedIn("hulu");
    view = NOTHING;
    markSignInNeedsLogin(FOX);

    assert.equal(clock.pending, 1, "precondition: the mark armed a TV Everywhere login");

    // The bridge seeds the view once the mark stands, so the page already holds Fox One's login line, and the stop's refresh is the one change it sends.
    const uninstallBridge = installLoginAlertBridge();
    const unsubscribe = subscribeToStatus((event, data) => {

      if(event === "loginAlert") {

        views.push(data as LoginAlertView);
      }
    });

    setTvEverywhereLoginStopObserver(refreshLoginAlert);

    try {

      await step(ARM_DELAY_MS);
      await runToEnd();
    } finally {

      unsubscribe();
      uninstallBridge();
    }

    assert.equal(getLinkEntry(FOX)?.end, "unrecognized", "precondition: the TV Everywhere login stopped unrecognized");
    assert.equal(views.length, 1, "the stop refreshed the alert once");
    assert.equal(views[0]?.lines.replaceAll(/<[^>]*>/g, ""), "Fox One needs you to log in. PrismCast couldn't finish linking Fox One to your TV provider " +
      "automatically. Its page showed something PrismCast didn't recognize.Log in", "Fox One's line carries the link stop's sentence and its reason");
  });

  /* Fox One's TV Everywhere login acts only while automatic login is in effect for it, its switch on and the service list enabling it, so these rows hand the
   * driver the real reader, turn Fox One's switch on in CONFIG and save each list through setServiceOrder, every list holding Hulu, the provider the login
   * tries.
   */
  describe("on a saved service list", () => {

    beforeEach(() => {

      CONFIG.channels.automaticLoginServices = ["foxone"];
      deps = { ...deps, isAutomaticLoginInEffect };
      uninstallTrigger();
      uninstallTrigger = installTvEverywhereLoginTrigger(deps);
    });

    afterEach(() => {

      CONFIG.channels.automaticLoginServices = [];
    });

    test("a mark arms nothing while the list leaves Fox One out, and once the list names Fox One the next mark arms and its fire opens the page", async (t) => {

      const { debug } = mockLog(t);

      loggedIn("hulu");
      setServiceOrder(["hulu"]);

      await markFoxAndFire();

      assert.equal(tabs.length, 0, "a mark on a service the saved list leaves out opens nothing");
      assert.deepEqual(skips(debug), [], "not even a slot a fire would drop");

      setServiceOrder([ "hulu", "foxone" ]);

      await markFoxAndFire();
      await settle(SETTLE_TURNS);

      assert.equal(tabs.length, 1, "the next mark's fire opens the page once the list names Fox One");
      assert.deepEqual(loads.map(({ url }) => url), [FOX_URL], "its start page");
    });

    test("a TV Everywhere login armed while the list names Fox One drops at the fire's switch gate once the list leaves Fox One out, ahead of the in-use read",
      async (t) => {

        const { debug } = mockLog(t);

        loggedIn("hulu");
        setServiceOrder([ "hulu", "foxone" ]);
        markSignInNeedsLogin(FOX);

        assert.equal(clock.pending, 1, "precondition: the mark armed a TV Everywhere login");

        setServiceOrder(["hulu"]);

        await step(ARM_DELAY_MS);

        assert.equal(tabs.length, 0, "no page opened");
        assert.deepEqual(skips(debug), ["its automatic TV Everywhere login is off"], "the switch's gate dropped it, ahead of the in-use read");
      });

    test("a TV Everywhere login running when the list leaves Fox One out gives way at its next read, with the tile unclicked, the start standing and no stop told",
      async () => {

        loggedIn("hulu");
        setServiceOrder([ "hulu", "foxone" ]);

        // The list leaves Fox One out as its control's click lands, so the read before the tile's click finds the switch out of effect.
        afterClick = (target): void => {

          view = (target === "control") ? { ...view, tile: "clear" } : view;
          setServiceOrder(["hulu"]);
        };

        await markFoxAndFire();
        await runToEnd();

        assert.deepEqual(clicked(), ["control"], "nothing was clicked once the list left Fox One out");
        assert.equal(getLinkEntry(FOX)?.end, "unfinished", "the start stands");
        assert.equal(stops, 0, "a give-way tells no stop");
      });
  });
});

describe("TV Everywhere login - Discovery Networks", () => {

  // Discovery Networks' sign-in record as the subject its TV Everywhere login links, the start page that login opens, which is the TV provider picker itself,
  // that page as a stop line names it, and the platform's host its user answer arrives from.
  const DISCOVERY: SignInSubject = { id: "discovery", kind: "signIn" };
  const DISCOVERY_URL = "https://play.discovery.com/auth/providers";
  const DISCOVERY_PAGE = "play.discovery.com/auth/providers";
  const DISCOVERY_HOST = PLATFORM_HOSTS[1];

  // How long after the page's load a row's picker draws, past several turns of the walk's cadence.
  const PICKER_AFTER_MS = 3000;

  /**
   * Marks Discovery Networks needing login, as its wall does when its link lapses, and fires the TV Everywhere login it arms.
   */
  async function markDiscoveryAndFire(): Promise<void> {

    markSignInNeedsLogin(DISCOVERY);

    await step(ARM_DELAY_MS);
  }

  /**
   * Has the site's user answer confirm the link a step after the click that asks for it.
   */
  function linkSoon(): void {

    clock.schedule(() => { tab().emit("response", userAnswer(DISCOVERY_HOST)); }, STEP_MS);
  }

  /**
   * Builds the site's user answer for an anonymous account, which reads the service logged out.
   * @returns The answer.
   */
  function anonymousAnswer(): HTTPResponse {

    return makePageResponse({ body: JSON.stringify({ data: { attributes: { anonymous: true }, id: "stub-user", type: "user" } }),
      url: "https://" + DISCOVERY_HOST + "/users/me" });
  }

  /**
   * Has the first tile's click open its provider's login page in a window showing a password field off the site's domains, so that try ends at the provider's
   * login page and the next provider follows on the returned page, and every later tile's click do what the row hands.
   * @param later - What a later tile's click does.
   */
  function loginPageFirst(later: () => void): void {

    let tiles = 0;

    afterClick = (target): void => {

      if(target !== "tile") {

        return;
      }

      tiles++;

      if(tiles === 1) {

        openWindow("https://auth.stub-provider.test/login", { ...NOTHING, field: true });

        return;
      }

      later();
    };
  }

  /**
   * Counts each write of the start on its way to the store, with the clock's reading as it was asked for.
   * @returns The readings, in order.
   */
  function countStarts(): number[] {

    const recordStart = deps.recordTvEverywhereLoginStart;
    const asked: number[] = [];

    deps = { ...deps, recordTvEverywhereLoginStart: async (subject, at): Promise<boolean> => {

      asked.push(clock.now());

      return recordStart(subject, at);
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);

    return asked;
  }

  beforeEach(() => {

    enabled = new Set<string>(["discovery"]);

    // The tab commits the address each load sends, so a stop names the start page, and the page shows the picker with the provider's tile clear and no link
    // control.
    onLoad = (fake, url): void => { fake.setUrl(url); };
    view = { ...NOTHING, picker: true, tile: "clear" };
    afterClick = (): void => { /* The picker stays as it is. */ };
  });

  test("waits for a picker drawn late, writes its start once the picker shows and then clicks the provider's tile, with no control to click", async () => {

    const starts = countStarts();

    let drawnAt = Number.NaN;

    loggedIn("hulu");
    view = NOTHING;
    onLoad = (fake, url): void => {

      fake.setUrl(url);
      clock.schedule(() => {

        drawnAt = clock.now();
        view = { ...NOTHING, picker: true, tile: "clear" };
      }, PICKER_AFTER_MS);
    };
    afterClick = (target): void => {

      if(target === "tile") {

        linkSoon();
      }
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(loads.map(({ url }) => url), [DISCOVERY_URL], "its start page");
    assert.equal(starts.length, 1, "one start was written");
    assert.ok((starts[0] ?? Number.NaN) >= drawnAt, "once the picker showed");
    assert.deepEqual(clicked(), ["tile"], "the provider's tile, and no control");
    assert.ok((clicks[0]?.at ?? Number.NaN) >= (starts[0] ?? Number.NaN), "after the start");
    assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "hulu" }, "the service linked through the provider");
  });

  test("stops unrecognized at the page wait on a page that never shows the picker, naming the landed page, with nothing clicked and no start written",
    async (t) => {

      const { warn } = mockLog(t);
      const starts = countStarts();

      loggedIn("hulu");
      view = NOTHING;

      await markDiscoveryAndFire();
      await runToEnd();

      assert.deepEqual(clicked(), [], "nothing was clicked");
      assert.deepEqual(starts, [], "no start was written");
      assert.deepEqual(stopEvidence(warn), ["no TV provider picker on " + DISCOVERY_PAGE], "one stop line, in the picker lapse's words");
      assert.equal(getLinkEntry(DISCOVERY)?.end, "unrecognized", "the stop");
    });

  test("ends linked with no provider named, nothing clicked and no start written when the site's user answer confirms the link at the page's load", async (t) => {

    const { debug } = mockLog(t);
    const starts = countStarts();

    loggedIn("hulu");

    // A signed-in page draws no picker, and its load brings the site's answer confirming the link.
    view = NOTHING;
    onLoad = (fake, url): void => {

      fake.setUrl(url);
      fake.emit("response", userAnswer(DISCOVERY_HOST));
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [], "nothing was clicked");
    assert.deepEqual(starts, [], "no start was written");
    assert.equal(getSignInState(DISCOVERY)?.status, "verified", "the service reads linked");
    assert.equal(getLinkEntry(DISCOVERY), null, "and no end or note was written");
    assert.ok(linesOf(debug).some((line) => (line[1] === "Linked %s through %s.") && (line[2] === "Discovery Networks") &&
      (line[3] === "the TV provider it already held")), "its line names no provider");
  });

  test("returns to its start page between tries and opens each try with the picker's wait, clicking no control", async () => {

    loggedIn("hulu", "sling");
    loginPageFirst(linkSoon);

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "tile", "tile" ], "each try clicked its provider's tile alone");
    assert.deepEqual(loads.map(({ url }) => url), [ DISCOVERY_URL, DISCOVERY_URL ], "the return between the tries loaded the start page again");
    assert.deepEqual(guideReads, ["hulu"], "the first try ended at its provider's login page");
    assert.equal(getLinkEntry(DISCOVERY)?.linkedBy, "sling", "and the second linked the service");
  });

  test("agrees to the terms prompt over the provider's tile once in each try", async () => {

    loggedIn("hulu", "sling");
    loginPageFirst(linkSoon);

    // Each load draws the prompt over the tile, and its agree's click clears it.
    view = { ...NOTHING, picker: true, tile: "agree" };
    onLoad = (fake, url): void => {

      fake.setUrl(url);
      view = { ...NOTHING, picker: true, tile: "agree" };
    };

    const later = afterClick;

    afterClick = (target): void => {

      if(target === "agree") {

        view = { ...view, tile: "clear" };
      }

      later(target);
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "agree", "tile", "agree", "tile" ], "one agree and one tile in each try");
    assert.equal(getLinkEntry(DISCOVERY)?.linkedBy, "sling", "and the second try linked the service");
  });

  test("stops on the tile lapse's words when the terms prompt stands over the tile after its agree", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");
    view = { ...NOTHING, picker: true, tile: "agree" };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["agree"], "the prompt's agree once, and nothing more");
    assert.deepEqual(stopEvidence(warn), ["something it does not recognize over the TV provider's tile on " + DISCOVERY_PAGE], "one stop line");
    assert.equal(getLinkEntry(DISCOVERY)?.end, "unrecognized", "the stop");
  });

  test("hands its tab's reads its record's agree control and asks for the picker where it waits for it, and a window's read neither", async () => {

    const declared = getSignIn("discovery")?.steps?.agree ?? null;
    const reads: { agree: Nullable<string>; picker: boolean }[] = [];

    let windowReads = 0;

    loggedIn("hulu");
    readAnswered = (options): void => { reads.push({ agree: options.agree, picker: options.picker }); };

    // The page's load opens a window of the site's own, which every turn reads until the walk's end.
    onLoad = (fake, url): void => {

      fake.setUrl(url);
      openWindow("https://play.discovery.com/stub-help", () => {

        windowReads++;

        return NOTHING;
      });
    };
    afterClick = (target): void => {

      if(target === "tile") {

        linkSoon();
      }
    };

    await markDiscoveryAndFire();
    await runToEnd();

    const tabReads = reads.filter(({ agree }) => agree !== null);
    const others = reads.filter(({ agree }) => agree === null);

    assert.ok((declared !== null) && (windowReads > 0) && (tabReads.length > 0), "precondition: the record declares its agree, and the tab and the window were read");
    assert.ok(tabReads.every(({ agree }) => agree === declared), "each of the tab's reads carries the record's agree control");
    assert.ok(tabReads.some(({ picker }) => picker), "and those of the picker's wait ask for the picker");
    assert.equal(others.length, windowReads, "every read carrying no agree control is the window's");
    assert.ok(others.every(({ picker }) => !picker), "and the window's never asks for the picker");
  });

  test("ends linked through the last try's provider, with no next provider refused and no stop, when the returned page draws no picker and confirms the link",
    async (t) => {

      const { warn } = mockLog(t);

      let answered = false;

      loggedIn("hulu", "sling");
      loginPageFirst(() => { /* No later tile is clicked. */ });

      // The returned page draws no picker, as a linked one does, and the site's answer confirming the link arrives at its first read.
      onLoad = (fake, url): void => {

        fake.setUrl(url);

        if(loads.length === 2) {

          view = NOTHING;
        }
      };
      readAnswered = (options): void => {

        if((loads.length === 2) && (options.agree !== null) && !answered) {

          answered = true;
          tab().emit("response", userAnswer(DISCOVERY_HOST));
        }
      };

      await markDiscoveryAndFire();
      await runToEnd();

      assert.ok(answered, "precondition: the returned page was read");
      assert.deepEqual(clicked(), ["tile"], "nothing was clicked after the first try");
      assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "hulu" }, "the service linked through the first try's provider, the next never noted refused");
      assert.deepEqual(stopEvidence(warn), [], "with no stop written");
      assert.equal(stops, 0, "or told");
    });

  test("stops in the picker lapse's words when the returned page draws no picker and answers nothing", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu", "sling");
    loginPageFirst(() => { /* No later tile is clicked. */ });
    onLoad = (fake, url): void => {

      fake.setUrl(url);

      if(loads.length === 2) {

        view = NOTHING;
      }
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["tile"], "nothing was clicked after the first try");
    assert.deepEqual(stopEvidence(warn), ["no TV provider picker on " + DISCOVERY_PAGE], "one stop line, in the picker lapse's words");
    assert.equal(getLinkEntry(DISCOVERY)?.end, "unrecognized", "the stop");
  });

  // The debug line a try logs when it runs to its limit unanswered and the next provider follows.
  const UNANSWERED_DEBUG = "The try of %s to link %s ran to its limit with nothing confirming the link, so the next provider follows.";

  // What the first try's tile click brings by its limit in each case of the row below: nothing, or the site's answer reading the service logged out, which
  // ends the try no differently.
  const FIRST_TILE_ANSWERS: readonly (readonly [ string, () => void ])[] = [
    [ "nothing", (): void => { /* The click brings no answer. */ } ],
    [ "a logged-out answer", (): void => { clock.schedule(() => { tab().emit("response", anonymousAnswer()); }, STEP_MS); } ]
  ];

  for(const [ name, answerFirst ] of FIRST_TILE_ANSWERS) {

    test("leaves a try whose tile's click brought " + name + " unanswered at its limit while another provider follows, noting nothing of its provider and " +
      "asking no guide read, and the next provider's tile on the start page loaded again links the service", async (t) => {

      const { debug } = mockLog(t);

      let tiles = 0;

      loggedIn("hulu", "sling");
      afterClick = (target): void => {

        if(target !== "tile") {

          return;
        }

        tiles++;

        if(tiles === 1) {

          answerFirst();

          return;
        }

        linkSoon();
      };

      await markDiscoveryAndFire();
      await runToEnd();

      assert.deepEqual(linesOf(debug).filter((line) => line[1] === UNANSWERED_DEBUG).map((line) => line.slice(2)), [[ "Hulu", "Discovery Networks" ]],
        "the first try ran unanswered to its limit");
      assert.deepEqual(guideReads, [], "no guide read was asked for");
      assert.deepEqual(loads.map(({ url }) => url), [ DISCOVERY_URL, DISCOVERY_URL ], "the start page loaded again for the next try");
      assert.deepEqual(clicked(), [ "tile", "tile" ], "each try clicked its provider's tile");
      assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "sling" }, "the service linked through the second provider, with nothing noted of the first");
    });
  }

  test("goes on past each provider whose try ran unanswered to its limit, and a later provider's tile links the service", async () => {

    let tiles = 0;

    loggedIn("hulu", "sling", "xfinity");
    afterClick = (target): void => {

      if(target !== "tile") {

        return;
      }

      tiles++;

      // Every tile's click before the last brings nothing, and the last's brings the site's answer confirming the link.
      if(tiles === 3) {

        linkSoon();
      }
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "tile", "tile", "tile" ], "each provider's tile was clicked in turn");
    assert.deepEqual(guideReads, [], "no guide read was asked for");
    assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "xfinity" }, "the service linked through the third provider, with nothing noted of the first two");
  });

  test("ends the last provider's try unfinished at its limit after the first one ran unanswered, asking for its guide read once its page closed, with no stop " +
    "written, and the service's next verified event notes the last provider as the one it linked through", async (t) => {

    const { debug, warn } = mockLog(t);
    const closedAtAsk: boolean[] = [];

    loggedIn("hulu", "sling");
    deps = { ...deps, requestServiceReads: (slugs): void => {

      guideReads.push(...slugs);
      closedAtAsk.push(tab().page.isClosed());
    } };
    uninstallTrigger();
    uninstallTrigger = installTvEverywhereLoginTrigger(deps);

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "tile", "tile" ], "each try clicked its provider's tile, and neither click brought an answer");
    assert.deepEqual(getLinkEntry(DISCOVERY), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION },
      "nothing was noted of the first provider, and the start stands");
    assert.deepEqual(linesOf(debug).filter((line) => String(line[1]).startsWith(UNFINISHED_DEBUG)).map((line) => line.slice(2)),
      [[ "Discovery Networks", "the try of Sling TV ran to its limit with nothing to say whether it linked, so its guide read is asked to confirm the link" ]],
      "the last provider's try ended the TV Everywhere login unfinished");
    assert.deepEqual(guideReads, ["discovery"], "the service's guide read was asked for");
    assert.deepEqual(closedAtAsk, [true], "once its page had closed");
    assert.deepEqual(stopEvidence(warn), [], "with no stop line written");
    assert.equal(stops, 0, "or told");

    markSignInVerified(DISCOVERY);

    assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "sling" }, "the verified event noted the last provider, whose link the guide read was asked to confirm");
  });

  test("ends linked through a provider whose try ran unanswered to its limit, with no next tile clicked, when the start page loaded again for the next try " +
    "draws no picker and its load confirms the link", async (t) => {

    const { debug } = mockLog(t);

    loggedIn("hulu", "sling");

    // The first tile's click brings nothing by the try's limit, and the load for the next try brings the site's answer confirming the link that took late, on
    // a page that draws no picker, as a linked one does.
    onLoad = (fake, url): void => {

      fake.setUrl(url);

      if(loads.length === 2) {

        view = NOTHING;
        fake.emit("response", userAnswer(DISCOVERY_HOST));
      }
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.ok(linesOf(debug).some((line) => (line[1] === UNANSWERED_DEBUG) && (line[2] === "Hulu")), "precondition: the first try ran unanswered to its limit");
    assert.deepEqual(clicked(), ["tile"], "no next tile was clicked");
    assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "hulu" }, "the service linked through the first provider");
    assert.equal(getSignInState(DISCOVERY)?.status, "verified", "the service reads linked");
  });

  test("ends its only provider's try unfinished at its limit, asking for its guide read, with nothing noted of the provider and no stop written", async (t) => {

    const { warn } = mockLog(t);

    loggedIn("hulu");

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), ["tile"], "the one provider's tile was clicked, and its click brought no answer");
    assert.deepEqual(getLinkEntry(DISCOVERY), { end: "unfinished", endedAt: STARTED_AT, endedBy: VERSION },
      "nothing was noted of the provider, and the start stands");
    assert.deepEqual(guideReads, ["discovery"], "the service's guide read was asked for");
    assert.deepEqual(stopEvidence(warn), [], "with no stop line written");
    assert.equal(stops, 0, "or told");
  });

  test("closes the window a try opened before the next provider's try when that try ran unanswered to its limit", async () => {

    const closedAtNextTile: number[] = [];

    let tiles = 0;
    let window: Nullable<FakePage> = null;

    loggedIn("hulu", "sling");
    afterClick = (target): void => {

      if(target !== "tile") {

        return;
      }

      tiles++;

      // The first tile's click opens its provider's window, which shows nothing to fill in and brings no answer, and the next tile's click links the service.
      if(tiles === 1) {

        window = openWindow("https://auth.stub-provider.test/pending");

        return;
      }

      closedAtNextTile.push(window?.closes.length ?? 0);
      linkSoon();
    };

    await markDiscoveryAndFire();
    await runToEnd();

    assert.deepEqual(clicked(), [ "tile", "tile" ], "each try clicked its provider's tile");
    assert.deepEqual(closedAtNextTile, [1], "the first try's window had closed by the next tile's click");
    assert.deepEqual(getLinkEntry(DISCOVERY), { linkedBy: "sling" }, "and the next provider linked the service");
  });
});

describe("readTvEverywhereLoginPage", () => {

  // The read's options for the link control and a provider's tile.
  const options = (tile: Nullable<readonly string[]> = null, search: Nullable<TvEverywhereLoginSearchRead> = null, google: Nullable<TvEverywhereLoginGoogleRead> = null):
    TvEverywhereLoginReadOptions => ({ agree: null, control: SIGN_IN_PAGE_RULE, depth: CONTAINER_SEARCH_DEPTH, google, picker: false,
    providers: TV_PROVIDERS.map(({ names }) => names), search, tile, vendors: CMP_REGISTRY });

  test("reads a password or email field by its type, its autocomplete, its name or its id, and no other input", () => {

    for(const [ input, field ] of [ [ "<input type=\"password\">", true ], [ "<input type=\"email\">", true ], [ "<input autocomplete=\"Email\">", true ],
      [ "<input name=\"user_email\">", true ], [ "<input id=\"EMAIL-address\">", true ], [ "<input id=\"zip\">", false ],
      [ "<input type=\"search\">", false ] ] as const) {

      assert.equal(withDocument("<main>" + input + "</main>", () => {

        layOut();

        return readTvEverywhereLoginPage(options()).field;
      }), field, input);
    }
  });

  test("finds each probe site's link control by the sign-in rule's provider-out words, its text, its label or its path", () => {

    // The synthetic document sits at no address, so a link's path is written whole.
    for(const control of [ "<a href=\"https://www.stub-tve.test/mvpd/login\">Watch Live</a>", "<a href=\"https://www.stub-tve.test/mvpd-auth\">Sign In</a>",
      "<button>LINK TV PROVIDER</button>", "<button>More Providers</button>", "<a href=\"#\">Link to TV Provider</a>",
      "<button aria-label=\"Sign in with TV Provider\">Go</button>" ]) {

      assert.equal(withDocument("<nav><a href=\"/shows\">Shows</a>" + control + "</nav>", () => {

        layOut();

        return readTvEverywhereLoginPage(options()).control;
      }), "clear", control);
    }

    assert.equal(withDocument("<nav><a href=\"/shows\">Shows</a><button>Sign In</button></nav>", () => {

      layOut();

      return readTvEverywhereLoginPage(options()).control;
    }), null, "an account's own sign-in is no link control");
  });

  test("a page showing an account's sign-in beside a way past a remembered TV provider finds that way as its link control and tags it alone", () => {

    const read = withDocument("<nav><button>Sign in</button><button>Not My TV Provider</button></nav>", () => {

      layOut();

      return { control: readTvEverywhereLoginPage(options()).control,
        tagged: Array.from(document.querySelectorAll("[data-prismcast-tv-everywhere-login=\"control\"]")).map((element) => element.textContent) };
    });

    assert.deepEqual(read, { control: "clear", tagged: ["Not My TV Provider"] });
  });

  test("ESPN's control, painted itself inside its own dialog, takes its click", () => {

    const cover = withDocument("<div role=\"dialog\"><h2>READY. SET. STREAM.</h2><button id=\"tv\"><span>Sign in with TV Provider</span></button>" +
      "<button>Log In with MyDisney</button></div>", () => {

      layOut("#tv span");

      return readTvEverywhereLoginPage(options()).control;
    });

    assert.equal(cover, "clear");
  });

  // Each covering dialog and what the read answers of it.
  const COVERS: readonly (readonly [ string, string, TvEverywhereLoginCover ])[] = [
    [ "a terms prompt with one Agree", "<p>Legal Terms and Privacy By clicking Agree, you agree to the Terms of Use.</p><button>Agree</button>", "agree" ],
    [ "a dialog naming no terms", "<p>Before you continue</p><button>Agree</button>", "other" ],
    [ "a dialog holding a CMP control", "<p>Terms apply.</p><button>Agree</button><button id=\"didomi-notice-disagree-button\">Disagree</button>", "other" ],
    [ "a terms prompt with a second Agree control", "<p>Terms apply.</p><button>Agree</button><a href=\"#\">Agree</a>", "other" ],
    [ "a cookie dialog naming its Terms of Use", "<p>We use cookies to improve your experience. See our Terms of Use.</p><button>Continue</button>",
      "other" ],
    [ "a privacy dialog naming terms", "<p>Your Privacy Choices. We share personal information with partners. Terms apply.</p><button>Continue</button>",
      "other" ],
    [ "a sign-up modal with a name field", "<p>By clicking Continue you agree to our Terms.</p><input id=\"name\" type=\"text\"><button>Continue</button>",
      "other" ]
  ];

  for(const [ name, prompt, cover ] of COVERS) {

    test("reads " + name + " over the control as " + cover, () => {

      const read = withDocument("<a href=\"/mvpd\" id=\"link\">Link TV Provider</a><div role=\"dialog\" id=\"prompt\">" + prompt + "</div>", () => {

        layOut("#prompt p");

        return { reading: readTvEverywhereLoginPage(options()), tagged: document.querySelector("[data-prismcast-tv-everywhere-login=\"agree\"]")?.textContent ?? null };
      });

      assert.equal(read.reading.control, cover);
      assert.equal(read.tagged, (cover === "agree") ? "Agree" : null, "the agree control is tagged only for a terms prompt");
    });
  }

  test("reads a control covered by an element inside its own dialog as other, and one inside a shown Didomi banner as a banner", () => {

    assert.equal(withDocument("<div role=\"dialog\"><p id=\"note\">Read the terms.</p><a href=\"/mvpd\">Link TV Provider</a><button>Continue</button></div>", () => {

      layOut("#note");

      return readTvEverywhereLoginPage(options()).control;
    }), "other", "the control's own dialog is no terms prompt");

    const banner = "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><p id=\"cookies\">Cookies</p></div></div>";

    assert.equal(withDocument("<a href=\"/mvpd\">Link TV Provider</a>" + banner, () => {

      layOut("#cookies");

      return readTvEverywhereLoginPage(options()).control;
    }), "banner");
  });

  /**
   * Builds a picker of labels, each an li of its own text inside one list, and answers the label of the tile the read tagged for a provider.
   * @param labels - The picker's labels.
   * @param names - The provider's names.
   * @param wrap - Wraps the list's markup, as a dialog or a page around it.
   * @returns The tagged tile's text, case-folded, or null when the read tagged none.
   */
  function pick(labels: readonly string[], names: readonly string[], wrap: (list: string) => string = (list): string => list): Nullable<string> {

    const list = "<ul>" + labels.map((label) => "<li>" + label + "</li>").join("") + "</ul>";

    return withDocument(wrap(list), () => {

      layOut();

      return (readTvEverywhereLoginPage(options(names)).tile !== null) ?
        (document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]")?.textContent.toLowerCase() ?? null) : null;
    });
  }

  // The recorded pickers' labels, as the probe read them.
  const USA = [ "Hulu Hulu", "Hulu", "YouTube TV YouTube TV", "YouTube TV", "Xfinity Xfinity", "Xfinity", "Cox | Spectrum Cox | Spectrum", "Cox | Spectrum",
    "DIRECTV Puerto Rico DIRECTV Puerto Rico", "DIRECTV Puerto Rico", "DIRECTV DIRECTV", "Frontier, A Verizon Company Frontier, A Verizon Company",
    "Frontier, A Verizon Company", "Verizon Verizon", "Spectrum Spectrum", "Sling TV Sling TV", "Sling TV" ];
  const ESPN = [ "Hulu", "YouTube TV", "Xfinity", "COX is now Spectrum", "DIRECTV", "DIRECTV STREAM", "Verizon FiOS", "Charter Spectrum", "Sling TV" ];
  const NBC = [ "Hulu", "Xfinity", "DIRECTV", "DIRECTV STREAM", "Verizon", "Spectrum", "Sling TV" ];
  const HISTORY = [ "Hulu logo", "Xfinity logo", "Cox logo", "DIRECTV logo", "Verizon Fios logo", "Spectrum logo", "Sling TV logo" ];

  // NBC's labels as a picker's tiles, each an li inside one list.
  const NBC_LIST = "<ul id=\"tiles\">" + NBC.map((label) => "<li>" + label + "</li>").join("") + "</ul>";

  // The names a provider's tile is picked by, from the table.
  const namesOf = (id: string): readonly string[] => TV_PROVIDERS.find((provider) => provider.id === id)?.names ?? [];

  test("picks each probe site's tile by the table's names in order, equal before opening, the shortest in each tier", () => {

    assert.equal(pick(USA, namesOf("spectrum")), "spectrum spectrum", "USA's Spectrum, never Cox | Spectrum");
    assert.equal(pick(USA, namesOf("fios")), "verizon verizon", "USA's Fios by its second name");
    assert.equal(pick(ESPN, namesOf("cox")), "cox is now spectrum", "ESPN's Cox");
    assert.equal(pick(ESPN, namesOf("spectrum")), "charter spectrum", "ESPN's Spectrum by its second name");
    assert.equal(pick(NBC, namesOf("yttv")), null, "NBC shows no YouTube TV");
    assert.equal(pick(NBC, namesOf("cox")), null, "nor Cox");
    assert.equal(pick([ "Hulu", "Frontier, A Verizon Company", "Spectrum", "Xfinity" ], namesOf("fios")), null, "Frontier is never Fios's tile");
  });

  test("counts CBS's logo images and a picker wrapped in rows of three", () => {

    const cbs = withDocument("<ul>" + [ "hulu logo", "Youtube TV logo", "Xfinity logo", "Cox logo", "DIRECTV logo", "verizon logo", "Spectrum logo" ]
      .map((alt) => "<li><img alt=\"" + alt + "\"></li>").join("") + "</ul>", () => {

      layOut();

      return [ "yttv", "fios" ].map((id) => {

        const tagged = (readTvEverywhereLoginPage(options(namesOf(id))).tile !== null) ? document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]") :
          null;

        return tagged?.querySelector("img")?.getAttribute("alt") ?? tagged?.getAttribute("alt") ?? null;
      });
    });

    assert.deepEqual(cbs, [ "Youtube TV logo", "verizon logo" ], "CBS's YouTube TV and Fios logos count as tiles of one list");

    const rows = (list: string): string => list.replace(/<\/li><li>/g, (match, offset: number) => ((list.slice(0, offset).split("<li>").length - 1) % 3 === 0) ?
      "</li></div><div><li>" : match).replace("<ul>", "<ul><div>").replace("</ul>", "</div></ul>");

    for(const id of [ "hulu", "xfinity", "directv", "fios", "spectrum", "sling" ]) {

      assert.notEqual(pick(NBC, namesOf(id), rows), null, "NBC's " + id + " in rows of three");
    }
  });

  test("never counts a nav label with no other provider within the depth, a promo pair apart from the picker or a page badge beside a dialog " +
    "picker, and more than one dialog picker counts none", () => {

    const nav = (list: string): string => "<div><div><div><div><div><div><div><a href=\"/hulu\">Hulu</a></div></div></div></div></div></div></div>" + list;

    assert.equal(pick(NBC.filter((label) => label !== "Hulu"), namesOf("hulu"), nav), null, "the nav's Hulu past the depth never counts");

    const promo = (list: string): string => list + "<aside><div><a href=\"/a\">Hulu</a><a href=\"/b\">Sling TV</a></div></aside>";

    assert.equal(pick(HISTORY, namesOf("hulu"), promo), "hulu logo", "the promo pair never counts, so Hulu picks its logo");

    const badge = (list: string): string => "<main><a href=\"/hulu\">Hulu</a><div role=\"dialog\">" + list + "</div></main>";

    assert.equal(pick(USA.filter((label) => !label.startsWith("Hulu")), namesOf("hulu"), badge), null, "the badge outside the dialog never counts");

    const twice = (list: string): string => "<div role=\"dialog\">" + list + "</div><div role=\"dialog\">" + list + "</div>";

    assert.equal(pick(NBC, namesOf("hulu"), twice), null, "a second dialog picker counts no tile");
  });

  /**
   * Runs a picker read asking no tile and looking for no link control over the markup handed, as the wait for a start page that is the picker itself reads it,
   * and answers whether it read the picker.
   * @param html - The markup.
   * @param overrides - The options a row sets beside those; defaults to none.
   * @returns The read's picker answer.
   */
  function pickerRead(html: string, overrides: Partial<TvEverywhereLoginReadOptions> = {}): boolean {

    return withDocument(html, () => {

      layOut();

      return readTvEverywhereLoginPage({ ...options(), control: null, picker: true, ...overrides }).picker;
    });
  }

  test("a picker read asking no tile finds a list naming three providers, and neither a nav holding one provider's label nor the list drawn in each of two " +
    "dialogs, and a read that does not ask answers false, a tile read counting the same labels among them", () => {

    const list = "<ul><li>Hulu</li><li>Xfinity</li><li>Spectrum</li></ul>";

    assert.equal(pickerRead(list), true, "a list naming three providers");
    assert.equal(pickerRead("<nav><a href=\"/shows\">Shows</a><a href=\"/hulu\">Hulu</a></nav>"), false, "a nav holding one provider's label");
    assert.equal(pickerRead("<div role=\"dialog\">" + list + "</div><div role=\"dialog\">" + list + "</div>"), false, "the list inside each of two dialogs");
    assert.equal(pickerRead(list, { picker: false }), false, "the option off");
    assert.equal(pickerRead(list, { picker: false, tile: namesOf("hulu") }), false, "the option off on a tile read, which counts the same labels");
  });

  /**
   * Reads what covers Hulu's tile in NBC's list beside markup that may paint over it, and answers the cover with the text of the agree control the read tagged.
   * @param painted - The selector of the element painted at the tile's center, or null for the tile itself.
   * @param beside - The markup beside the list.
   * @returns The tile's cover, and the tagged agree control's text or null when the read tagged none.
   */
  function coverRead(painted: Nullable<string>, beside: string): { agree: Nullable<string>; tile: Nullable<TvEverywhereLoginCover> } {

    return withDocument(NBC_LIST + beside, () => {

      layOut(painted);

      const { tile } = readTvEverywhereLoginPage(options(namesOf("hulu")));

      return { agree: document.querySelector("[data-prismcast-tv-everywhere-login=\"agree\"]")?.textContent ?? null, tile };
    });
  }

  test("reads what covers the provider's tile by the link control's rule: clear, a terms prompt with its agree control tagged, a Didomi banner or anything else",
    () => {

      assert.deepEqual(coverRead(null, ""), { agree: null, tile: "clear" }, "a tile painted itself is clear");
      assert.deepEqual(coverRead("#prompt p", "<div role=\"dialog\" id=\"prompt\"><p>By clicking Agree, you agree to the Terms of Use.</p><button>Agree</button>" +
        "</div>"), { agree: "Agree", tile: "agree" }, "a terms prompt over the tile, its agree control tagged");
      assert.deepEqual(coverRead("#cookies", "<div id=\"didomi-host\"><div class=\"didomi-popup-notice\"><p id=\"cookies\">Cookies</p></div></div>"),
        { agree: null, tile: "banner" }, "a Didomi banner over the tile");
      assert.deepEqual(coverRead("#promo", "<div id=\"promo\">Watch live</div>"), { agree: null, tile: "other" }, "anything else over the tile");
    });

  // A site's question over its picker, as NBC's picker drew it with its image source stubbed: a full-viewport overlay holding a dialog that asks whether Hulu
  // is the person's TV provider and offers Yes and No.
  const QUESTION = [
    "<div class=\"ReactModal__Overlay modal__overlay\"><div class=\"ReactModal__Content modal mvpd-modal\" role=\"dialog\" aria-label=\"TV Provider\" " +
      "aria-modal=\"true\">",
    "<button type=\"button\" class=\"modal__exit--wrapper\" aria-label=\"Close\"><span class=\"modal__icon__exit\"></span></button>",
    "<h2 class=\"modal__header\">Is <span>Hulu</span> your TV Provider?</h2><div class=\"mvpd-modal__content\"><img alt=\"Hulu\" src=\"stub.png\"></div>",
    "<div class=\"mvpd-modal__actions\"><button class=\"button mvpd-modal__cta\"><span><i></i>Yes</span></button>",
    "<button class=\"button mvpd-modal__cta--cancel\"><span><i></i>No</span></button></div></div></div>"
  ].join("\n");

  // One control a read tagged: its tag, its text, and whether it sits in NBC's list.
  interface Tagged {

    readonly inList: boolean;
    readonly tag: string;
    readonly text: string;
  }

  /**
   * Reads what covers a provider's tile in the markup handed, NBC's list where it reads LIST, with the question's overlay painted at the tile's center, and
   * answers the cover with every control the read tagged.
   * @param html - The markup.
   * @param id - The provider whose tile the read looks for.
   * @param painted - The selector of the element painted at the tile's center, or null for the tile itself; defaults to the question's overlay.
   * @param agree - The agree control the read is handed as a sign-in record's declaration; defaults to none.
   * @returns The tile's cover, and each tagged control in document order.
   */
  function questionRead(html: string, id: string, painted: Nullable<string> = ".ReactModal__Overlay",
    agree: Nullable<string> = null): { tagged: Tagged[]; tile: Nullable<TvEverywhereLoginCover> } {

    return withDocument(html.replace("LIST", NBC_LIST), () => {

      layOut(painted);

      const { tile } = readTvEverywhereLoginPage({ ...options(namesOf(id)), agree });

      return { tagged: Array.from(document.querySelectorAll("[data-prismcast-tv-everywhere-login]"), (element) => ({ inList: element.closest("#tiles") !== null,
        tag: element.getAttribute("data-prismcast-tv-everywhere-login") ?? "", text: element.textContent.trim() })), tile };
    });
  }

  test("reads a site's question over the provider's tile naming that provider as confirm, its Yes tagged and the tile tagged the picker's own", () => {

    assert.deepEqual(questionRead("LIST" + QUESTION, "hulu"), { tagged: [ { inList: true, tag: "tile", text: "Hulu" }, { inList: false, tag: "confirm", text: "Yes" } ],
      tile: "confirm" }, "the question's Yes tagged, and the picker's own Hulu tagged as the tile");
  });

  test("reads a site's question over the provider's tile naming another provider as decline, its No tagged", () => {

    assert.deepEqual(questionRead("LIST" + QUESTION, "sling"), { tagged: [ { inList: true, tag: "tile", text: "Sling TV" }, { inList: false, tag: "decline",
      text: "No" } ], tile: "decline" }, "the question's No tagged over Sling TV's tile");
  });

  test("reads the question as other with an input in it, with a second Yes control or with a second No control, each tagging nothing over the tile", () => {

    assert.equal(questionRead("LIST" + QUESTION, "hulu").tile, "confirm", "precondition: the question as drawn reads confirm");

    for(const [ name, question ] of [
      [ "an input", QUESTION.replace("<div class=\"mvpd-modal__actions\">", "<input type=\"text\" name=\"zip\"><div class=\"mvpd-modal__actions\">") ],
      [ "a second Yes control", QUESTION.replace("</div></div></div>", "<div role=\"button\">Yes</div></div></div></div>") ],
      [ "a second No control", QUESTION.replace("</div></div></div>", "<div role=\"button\">No</div></div></div></div>") ]
    ] as const) {

      assert.deepEqual(questionRead("LIST" + question, "hulu"), { tagged: [{ inList: true, tag: "tile", text: "Hulu" }], tile: "other" }, name);
    }
  });

  test("reads a question whose name is no whole name of the tile's provider as decline, a variant of that provider and one PrismCast does not list among " +
    "them", () => {

    for(const [ name, asked, id, tile ] of [
      [ "a variant of the try's provider", "DIRECTV STREAM", "directv", "DIRECTV" ],
      [ "a provider PrismCast does not list", "Stub Cable", "hulu", "Hulu" ]
    ] as const) {

      assert.deepEqual(questionRead("LIST" + QUESTION.replace("<span>Hulu</span>", "<span>" + asked + "</span>"), id),
        { tagged: [ { inList: true, tag: "tile", text: tile }, { inList: false, tag: "decline", text: "No" } ], tile: "decline" }, name);
    }
  });

  test("reads the question's own heading painted over the tile as confirm, the dialog found enclosing the painted element", () => {

    assert.deepEqual(questionRead("LIST" + QUESTION, "hulu", ".modal__header"), { tagged: [ { inList: true, tag: "tile", text: "Hulu" },
      { inList: false, tag: "confirm", text: "Yes" } ], tile: "confirm" }, "the question's Yes tagged through its heading");
  });

  test("never takes the image a question shows of its provider for that provider's tile, on a picker whose labels carry a suffix", () => {

    const suffixed = "<ul id=\"tiles\">" + HISTORY.map((label) => "<li>" + label + "</li>").join("") + "</ul>";

    assert.deepEqual(questionRead(suffixed + QUESTION, "hulu"), { tagged: [ { inList: true, tag: "tile", text: "Hulu logo" },
      { inList: false, tag: "confirm", text: "Yes" } ], tile: "confirm" }, "the picker's own Hulu logo tagged as the tile, and the question's Yes");
  });

  test("reads the question over the link control in a control read as other, as it reads anything else over the control", () => {

    const read = withDocument("<a href=\"/mvpd\" id=\"link\">Link TV Provider</a>" + QUESTION, () => {

      layOut(".ReactModal__Overlay");

      return { control: readTvEverywhereLoginPage(options()).control,
        tagged: Array.from(document.querySelectorAll("[data-prismcast-tv-everywhere-login]"), (element) => element.getAttribute("data-prismcast-tv-everywhere-login")) };
    });

    assert.deepEqual(read, { control: "other", tagged: ["control"] }, "the control read tags neither the Yes nor the No");
    assert.equal(questionRead("LIST" + QUESTION, "hulu").tile, "confirm", "while the same question over the tile reads confirm");
  });

  test("reads a picker drawn in a dialog clear under its own tile, and the question over it as confirm, the tile tagged inside the picker's dialog, and a " +
    "question drawn in the picker's own dialog as other", () => {

    const dialogPicker = "<div role=\"dialog\" aria-modal=\"true\" id=\"picker\"><h2>Choose your TV provider</h2>LIST</div>" + QUESTION;

    assert.deepEqual(questionRead(dialogPicker, "hulu", null), { tagged: [{ inList: true, tag: "tile", text: "Hulu" }], tile: "clear" },
      "the tile is picked inside the picker's own dialog, and painted itself it reads clear");
    assert.deepEqual(questionRead(dialogPicker, "hulu"), { tagged: [ { inList: true, tag: "tile", text: "Hulu" }, { inList: false, tag: "confirm", text: "Yes" } ],
      tile: "confirm" }, "the question over the picker's dialog reads confirm");

    // The picker's dialog asks the question itself and holds the tile, so its heading painted over the tile is anything else over it.
    assert.deepEqual(questionRead("<div role=\"dialog\" aria-modal=\"true\" id=\"picker\"><h2>Is Hulu your TV Provider?</h2>LIST<button>Yes</button>" +
      "<button>No</button></div>", "hulu", "#picker h2"), { tagged: [{ inList: true, tag: "tile", text: "Hulu" }], tile: "other" },
    "a dialog holding the tile is no question over it");
  });

  // A platform's legal prompt, as an invented site draws it: an alertdialog naming cookies beside its terms, its links and its one Agree button, and the
  // selector a sign-in record would declare for that button.
  const LEGAL = "<div role=\"alertdialog\" aria-modal=\"true\" id=\"legal\"><p>Legal Terms. We use cookies and similar tools, as our Terms of Use and Privacy " +
    "Policy say.</p><a href=\"#\">Terms of Use</a><a href=\"#\">Privacy Policy</a><button data-testid=\"stub-legal-agree\">Agree</button></div>";
  const LEGAL_AGREE = "div[role=\"alertdialog\"] button[data-testid=\"stub-legal-agree\"]";

  /**
   * Reads what covers Hulu's tile in NBC's list beside markup painted over it, the read handed a declared agree control, and answers the cover with the
   * element the read tagged agree.
   * @param beside - The markup beside the list.
   * @param painted - The selector of the element painted at the tile's center.
   * @param agree - The declared agree control, or null for none.
   * @returns The tile's cover, and the tagged agree element's data-testid and text, or null when the read tagged none.
   */
  function declaredRead(beside: string, painted: string, agree: Nullable<string>): { agree: Nullable<string>; tile: Nullable<TvEverywhereLoginCover> } {

    return withDocument(NBC_LIST + beside, () => {

      layOut(painted);

      const { tile } = readTvEverywhereLoginPage({ ...options(namesOf("hulu")), agree });
      const tagged = document.querySelector("[data-prismcast-tv-everywhere-login=\"agree\"]");

      return { agree: tagged ? ((tagged.getAttribute("data-testid") ?? "") + " " + tagged.textContent.trim()) : null, tile };
    });
  }

  test("reads a prompt naming cookies over the tile, holding one element the declared agree control matches, as agree with that element tagged, and as other " +
    "with no declaration or holding two matches", () => {

    assert.deepEqual(declaredRead(LEGAL, "#legal p", LEGAL_AGREE), { agree: "stub-legal-agree Agree", tile: "agree" }, "the declared Agree tagged");
    assert.deepEqual(declaredRead(LEGAL, "#legal p", null), { agree: null, tile: "other" }, "with no declaration the generic rule refuses a prompt naming cookies");
    assert.deepEqual(declaredRead(LEGAL.replace("</div>", "<button data-testid=\"stub-legal-agree\">Agree</button></div>"), "#legal p", LEGAL_AGREE),
      { agree: null, tile: "other" }, "a prompt holding two matches takes no click");
  });

  test("reads a vendor banner and a provider confirmation each holding a declared agree control's match as the banner and the confirmation they are", () => {

    const banner = "<div id=\"didomi-host\" role=\"dialog\"><div class=\"didomi-popup-notice\"><p id=\"cookies\">Cookies</p><button class=\"stub-agree\">Agree</button>" +
      "</div></div>";

    assert.deepEqual(declaredRead(banner, "#cookies", ".stub-agree"), { agree: null, tile: "banner" }, "a Didomi banner holding a match");
    assert.deepEqual(questionRead("LIST" + QUESTION, "hulu", ".modal__header", ".mvpd-modal__cta"), { tagged: [ { inList: true, tag: "tile", text: "Hulu" },
      { inList: false, tag: "confirm", text: "Yes" } ], tile: "confirm" }, "a provider confirmation holding a match, its Yes tagged confirm");
  });

  for(const [ name, prompt, cover ] of COVERS) {

    test("reads " + name + " over the control as " + cover + " with a declared agree control matching nothing, as with none", () => {

      for(const agree of [ "[data-testid=\"stub-no-such-control\"]", "[[" ]) {

        const read = withDocument("<a href=\"/mvpd\" id=\"link\">Link TV Provider</a><div role=\"dialog\" id=\"prompt\">" + prompt + "</div>", () => {

          layOut("#prompt p");

          return { reading: readTvEverywhereLoginPage({ ...options(), agree }),
            tagged: document.querySelector("[data-prismcast-tv-everywhere-login=\"agree\"]")?.textContent ?? null };
        });

        assert.deepEqual([ read.reading.control, read.tagged ], [ cover, (cover === "agree") ? "Agree" : null ], agree);
      }
    });
  }

  /**
   * Reads which element a tile read tags for Hulu among buttons drawn as live picker tiles, each a link-role button labelled "<name>, <n> of <count>" holding an
   * image whose alt is the name alone, so the image's label equals the name and wins the pick.
   * @param painted - The selector of the element painted at every point.
   * @returns The tagged element's tag name and id, or null when the read tagged none, and the tile's cover.
   */
  function imageTileRead(painted: string): { tagged: Nullable<string>; tile: Nullable<TvEverywhereLoginCover> } {

    const names = [ "Hulu", "Xfinity", "Spectrum" ];
    const tiles = names.map((name, index) => "<button role=\"link\" id=\"tile-" + name.toLowerCase() + "\" aria-label=\"" + name + ", " + String(index + 1) +
      " of " + String(names.length) + "\"><img alt=\"" + name + "\"></button>").join("");

    return withDocument("<div id=\"tiles\">" + tiles + "</div><p id=\"outside\">Choose your TV provider</p>", () => {

      layOut(painted);

      const { tile } = readTvEverywhereLoginPage(options(namesOf("hulu")));
      const tagged = document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]");

      return { tagged: tagged ? (tagged.tagName.toLowerCase() + ((tagged.id === "") ? "" : "#" + tagged.id)) : null, tile };
    });
  }

  test("tags the button holding a picked image the pointer passes through, where the button paints at the image's center, and keeps the image otherwise", () => {

    assert.deepEqual(imageTileRead("#tile-hulu"), { tagged: "button#tile-hulu", tile: "clear" }, "the button painted, the button tagged and clear");
    assert.deepEqual(imageTileRead("#tile-hulu img"), { tagged: "img", tile: "clear" }, "the image painted at its own center stays the tile");
    assert.deepEqual(imageTileRead("#outside"), { tagged: "img", tile: "other" }, "an element outside the button painted, the image tagged and covered");
  });

  /**
   * Runs a field read for a provider's tile over a picker, NBC's list inside the markup handed, and answers what it tagged.
   * @param html - The markup, holding the list where it reads LIST.
   * @param id - The provider's id; defaults to YouTube TV, which NBC's list shows no tile of.
   * @returns The tagged search box's id, whether the read answered one, the id of the search's scope it tagged and whether the provider's tile was tagged.
   */
  function fieldRead(html: string, id = "yttv"): { box: Nullable<string>; scope: Nullable<string>; searchBox: boolean; tile: Nullable<TvEverywhereLoginCover> } {

    return withDocument(html.replace("LIST", NBC_LIST), () => {

      layOut();

      const reading = readTvEverywhereLoginPage(options(namesOf(id), "field"));

      return { box: document.querySelector("[data-prismcast-tv-everywhere-login=\"search\"]")?.id ?? null,
        scope: document.querySelector("[data-prismcast-tv-everywhere-login-scope]")?.id ?? null, searchBox: reading.searchBox, tile: reading.tile };
    });
  }

  test("reads the search box outward from the element every counted tile shares, the first level holding exactly one giving it and its search's scope, and " +
    "a level holding two giving none", () => {

    const nested = (depth: number, inner: string): string => "<div>".repeat(depth) + inner + "</div>".repeat(depth);

    // NBC's walk: no box at the element every counted tile shares and one at the element above it, the picker's, which holds the results the search draws.
    assert.deepEqual(fieldRead("<main><div id=\"picker\"><input id=\"nbc\" type=\"text\" placeholder=\"Type provider name to search\">LIST</div></main>"),
      { box: "nbc", scope: "picker", searchBox: true, tile: null }, "NBC's box one level above its tiles, that level the search's scope");
    const atLevelZero = fieldRead("<div id=\"tiles\"><a href=\"#\">Hulu</a><a href=\"#\">Xfinity</a><a href=\"#\">Spectrum</a><a href=\"#\">Sling TV</a>" +
      "<input id=\"inside\" type=\"search\" placeholder=\"Find your provider\"></div>");

    assert.deepEqual(atLevelZero, { box: "inside", scope: "tiles", searchBox: true, tile: null }, "one box at level 0, which is the search's scope");
    assert.deepEqual(fieldRead("<div><input id=\"first\" placeholder=\"Search providers\"><input id=\"second\" placeholder=\"Find your provider\">LIST</div>"),
      { box: null, scope: null, searchBox: false, tile: null }, "two boxes at the first level holding any give none");
    assert.equal(fieldRead("<section><input id=\"far\" placeholder=\"Search providers\">" + nested(6, "LIST") + "</section>").box, null,
      "a box past the sixth level gives none");
    assert.equal(fieldRead("<section><input id=\"near\" placeholder=\"Search providers\">" + nested(5, "LIST") + "</section>").box, "near",
      "and one at the sixth level is read");
  });

  test("takes only a box naming a provider as a whole word, by its placeholder, its bound label or its aria-label", () => {

    assert.equal(fieldRead("<div><label for=\"bound\">Choose your TV provider</label><input id=\"bound\">LIST</div>").box, "bound", "a bound label");
    assert.equal(fieldRead("<div><input id=\"labelled\" type=\"search\" aria-label=\"Search TV providers\">LIST</div>").box, "labelled", "an aria-label");

    for(const field of [ "<input id=\"site\" type=\"search\" placeholder=\"Search\">", "<input id=\"zip\" type=\"text\" placeholder=\"Enter your ZIP code\">",
      "<input id=\"word\" type=\"text\" placeholder=\"Search providerless\">", "<input id=\"range\" type=\"range\" aria-label=\"TV provider\">" ]) {

      assert.equal(fieldRead("<main><div>" + field + "</div><div>LIST</div></main>").box, null, field);
    }

    assert.equal(fieldRead("<div role=\"dialog\"><input id=\"usa\" type=\"text\" placeholder=\"Search\">LIST</div>").searchBox, false,
      "a dialog picker's own box reading Search alone is no search box");
  });

  test("never reads past a dialog picker for a box outside it, and reads no box while the provider's tile counts", () => {

    assert.equal(fieldRead("<header><input id=\"header\" type=\"search\" placeholder=\"Search shows and providers\"></header><div role=\"dialog\">LIST</div>").box,
      null, "the page's header search outside the dialog is never read");
    assert.deepEqual(fieldRead("<main><div id=\"picker\"><input id=\"nbc\" type=\"text\" placeholder=\"Type provider name to search\">LIST</div></main>", "hulu"),
      { box: null, scope: null, searchBox: false, tile: "clear" }, "Hulu's tile counts, so its picker's box is never read");
  });

  test("reads the focus resting on the tagged box, through an open shadow root as well, and not on another input", () => {

    const focusRead = (focus: "box" | "other"): boolean => withDocument("<main><input id=\"other\" type=\"text\"><div id=\"picker\"><div id=\"host\"></div><ul>" +
      NBC.map((label) => "<li>" + label + "</li>").join("") + "</ul></div></main>", () => {

      const root = document.querySelector("#host")?.attachShadow({ mode: "open" });
      const shadowed = Object.assign(document.createElement("input"), { id: "shadowed", placeholder: "Type provider name to search" });

      root?.append(shadowed);
      layOut();
      stubRect(shadowed, BOX);

      assert.equal(readTvEverywhereLoginPage(options(namesOf("yttv"), "field")).searchBox, true, "precondition: the field read tagged the shadowed box");

      ((focus === "box") ? shadowed : document.querySelector<HTMLInputElement>("#other"))?.focus();

      return readTvEverywhereLoginPage(options(null, "focus")).focused;
    });

    assert.equal(focusRead("box"), true, "the focus rests on the box, read through the shadow root");
    assert.equal(focusRead("other"), false, "the focus on another input");
  });

  test("counts a label inside the search's scope once the name is typed, and none outside it", () => {

    // The picker is drawn in a dialog, so the nav's label outside it is never a tile of the field read, and the dialog, the level holding the tiles and the box,
    // is the search's scope.
    const scopedRead = (shown: string): { scope: Nullable<string>; tile: Nullable<string> } => withDocument("<nav><a href=\"/yttv\">YouTube TV</a></nav>" +
      "<div role=\"dialog\" id=\"picker\"><input id=\"nbc\" type=\"text\" placeholder=\"Type provider name to search\">" + NBC_LIST + "</div>", () => {

      layOut();
      readTvEverywhereLoginPage(options(namesOf("yttv"), "field"));

      const tiles = document.querySelector("#tiles");

      assert.ok(tiles, "precondition: the list stands");
      tiles.innerHTML = shown;
      layOut();

      const tile = (readTvEverywhereLoginPage(options(namesOf("yttv"), "scoped")).tile !== null) ?
        (document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]")?.textContent ?? null) : null;

      return { scope: document.querySelector("[data-prismcast-tv-everywhere-login-scope]")?.id ?? null, tile };
    });

    assert.deepEqual(scopedRead("<li>YouTube TV</li>"), { scope: "picker", tile: "YouTube TV" }, "the one tile the search left counts, inside the dialog the field " +
      "read tagged as the search's scope");
    assert.deepEqual(scopedRead("<li>No results</li>"), { scope: "picker", tile: null }, "the nav's label outside the search's scope never counts");
  });

  test("counts a result the search draws beside the tiles, inside the level holding the box, once the name is typed, as NBC's picker draws it", () => {

    // NBC's picker as its read recorded it: the box three levels inside the element above the element every counted tile shares, and the results a list of
    // their own drawn beside the tiles, which stay, inside that element and outside the element every counted tile shares.
    const read = withDocument("<main><div id=\"picker\"><div><div><input id=\"nbc\" type=\"text\" placeholder=\"Type provider name to search\"></div></div>" +
      NBC_LIST + "</div></main>", () => {

      layOut();

      assert.equal(readTvEverywhereLoginPage(options(namesOf("yttv"), "field")).searchBox, true, "precondition: the field read tagged the box");

      document.querySelector("#tiles")?.insertAdjacentHTML("afterend", "<ul id=\"results\"><li><button>YouTube TV</button></li></ul>");
      layOut();

      const tile = readTvEverywhereLoginPage(options(namesOf("yttv"), "scoped")).tile;

      return { scope: document.querySelector("[data-prismcast-tv-everywhere-login-scope]")?.id ?? null,
        tile: (tile !== null) ? (document.querySelector("[data-prismcast-tv-everywhere-login=\"tile\"]")?.closest("ul")?.id ?? null) : null };
    });

    assert.deepEqual(read, { scope: "picker", tile: "results" }, "the result beside the tiles counts, inside the level the box was found at");
  });

  test("keeps the element every counted tile shares as the search's scope where the box is first held at the body, so a label elsewhere on the page never " +
    "counts", () => {

    const read = withDocument("<input id=\"page\" type=\"text\" placeholder=\"Type provider name to search\">" + NBC_LIST, () => {

      layOut();

      const { searchBox } = readTvEverywhereLoginPage(options(namesOf("yttv"), "field"));

      document.body.insertAdjacentHTML("beforeend", "<nav><a href=\"/yttv\">YouTube TV</a></nav>");
      layOut();

      return { scope: document.querySelector("[data-prismcast-tv-everywhere-login-scope]")?.id ?? null, searchBox,
        tile: readTvEverywhereLoginPage(options(namesOf("yttv"), "scoped")).tile };
    });

    assert.deepEqual(read, { scope: "tiles", searchBox: true, tile: null }, "the box held at the body scopes the element every counted tile shares, and the " +
      "page's label outside it never counts");
  });

  /**
   * Runs a read for an act on Google's pages over a page's markup, looking for no link control and no tile, and answers the reading and what it tagged.
   * @param html - The page's markup.
   * @param google - The act the read looks for.
   * @returns The reading, and the tagged element's tag value and text, or null when it tagged none.
   */
  function googleRead(html: string, google: TvEverywhereLoginGoogleRead): { reading: TvEverywhereLoginPageReading; tagged: Nullable<{ tag: string; text: string }> } {

    return withDocument(html, () => {

      layOut();

      const reading = readTvEverywhereLoginPage({ ...options(null, null, google), control: null });
      const element = document.querySelector("[data-prismcast-tv-everywhere-login]");

      return { reading, tagged: element ? { tag: element.getAttribute("data-prismcast-tv-everywhere-login") ?? "", text: element.textContent.trim() } : null };
    });
  }

  // An invented account, which no reading may carry.
  const ACCOUNT = "<div data-identifier=\"viewer@example.test\" role=\"link\"><span>Stub Viewer</span><span>viewer@example.test</span></div>";

  test("tags the one account entry Google's chooser shows, and none of two entries, of none or of a disabled one, carrying no account text", () => {

    const one = googleRead("<ul><li>" + ACCOUNT + "</li><li><div role=\"link\">Use another account</div></li></ul>", { act: "account" });

    assert.equal(one.reading.google, true, "one account entry");
    assert.equal(one.tagged?.tag, "account", "tagged for its click");
    assert.ok(!/@|viewer/i.test(JSON.stringify(one.reading)), "the reading carries no account text");
    assert.equal(googleRead("<ul><li>" + ACCOUNT + "</li><li>" + ACCOUNT.replaceAll("viewer", "other") + "</li></ul>", { act: "account" }).tagged, null,
      "two entries take no click");
    assert.equal(googleRead("<ul><li><div role=\"link\">Use another account</div></li></ul>", { act: "account" }).tagged, null, "no entry");
    assert.equal(googleRead(ACCOUNT.replace("role=\"link\"", "role=\"link\" aria-disabled=\"true\""), { act: "account" }).tagged, null, "a disabled entry");
  });

  // The consent read as a try hands it.
  const CONSENT_READ: TvEverywhereLoginGoogleRead = { act: "continue", levels: 4 };

  test("tags Continue on Google's consent page with Cancel four levels up, and never See access details", () => {

    assert.deepEqual(googleRead(consentPage("CBS wants access to your Google Account", 4), CONSENT_READ).tagged, { tag: "continue", text: "Continue" });
  });

  test("tags Continue on Google's consent page whatever name its heading shows, a site's or its parent company's", () => {

    for(const [ name, html ] of [
      [ "a heading naming a site", consentPage("NBC wants access to your Google Account", 4) ],
      [ "a heading naming a parent company", consentPage("Sign in to NBCUniversal", 4) ]
    ] as const) {

      assert.deepEqual(googleRead(html, CONSENT_READ).tagged, { tag: "continue", text: "Continue" }, name);
    }
  });

  test("tags no Continue with Cancel five levels up, with no Cancel or beside a second Continue", () => {

    for(const [ name, html ] of [
      [ "Cancel five levels up", consentPage("CBS wants access to your Google Account", 5) ],
      [ "no Cancel", consentPage("CBS wants access to your Google Account", 4, "") ],
      [ "a second Continue", consentPage("CBS wants access to your Google Account", 4, "<button>Cancel</button>", "<button>Continue</button>") ]
    ] as const) {

      assert.equal(googleRead(html, CONSENT_READ).tagged, null, name);
    }
  });

  test("tags no Continue on a consent page showing a text input or a checkbox, whose field reads false, and tags it beside a hidden input", () => {

    for(const input of [ "<input type=\"text\" name=\"note\">", "<input type=\"checkbox\" name=\"share\">" ]) {

      const { reading, tagged } = googleRead(consentPage("CBS wants access to your Google Account", 4, "<button>Cancel</button>", input), CONSENT_READ);

      assert.equal(tagged, null, "no Continue beside " + input);
      assert.equal(reading.field, false, "and no password or email field in " + input);
    }

    assert.deepEqual(googleRead(consentPage("CBS wants access to your Google Account", 4, "<button>Cancel</button>", "<input type=\"hidden\" name=\"state\">"),
      CONSENT_READ).tagged, { tag: "continue", text: "Continue" }, "Continue beside a hidden input");
  });

  test("tags no Continue on a consent page showing a select, a textarea, an editable element or an element of checkbox, switch or radio role, and tags it " +
    "beside a hidden input or an element whose contenteditable is false", () => {

    for(const more of [ "<select name=\"scope\"><option>Read</option></select>", "<textarea name=\"note\"></textarea>", "<div contenteditable=\"true\">Note</div>",
      "<div contenteditable>Note</div>", "<div contenteditable=\"plaintext-only\">Note</div>", "<div role=\"checkbox\" aria-checked=\"false\">Share</div>",
      "<div role=\"switch\" aria-checked=\"false\">Share</div>", "<div role=\"radio\" aria-checked=\"false\">Share</div>" ]) {

      assert.equal(googleRead(consentPage("CBS wants access to your Google Account", 4, "<button>Cancel</button>", more), CONSENT_READ).tagged, null,
        "no Continue beside " + more);
    }

    for(const more of [ "<input type=\"hidden\" name=\"state\">", "<div contenteditable=\"false\">Note</div>", "<div contenteditable=\"FALSE\">Note</div>" ]) {

      assert.deepEqual(googleRead(consentPage("CBS wants access to your Google Account", 4, "<button>Cancel</button>", more), CONSENT_READ).tagged,
        { tag: "continue", text: "Continue" }, "Continue beside " + more);
    }
  });
});
