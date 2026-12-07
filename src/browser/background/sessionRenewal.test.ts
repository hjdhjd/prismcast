/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sessionRenewal.test.ts: Unit tests for the provider session renewal in sessionRenewal.ts. A cycle opens a page through the shared page helper, which would
 * launch a real Chrome; session renewal takes the helper's members and every gate it reads as an injected SessionRenewalDeps parameter, so the rows substitute
 * stubs at that boundary and never drive a browser. The helper itself is real, so a cycle's page is muted, registered, loaded and closed exactly as production
 * does it, and the page double records each of those steps. The health store is real and established on a clock of its own, so the rows read each mark a cycle
 * records through getSignInState and age it on that clock, and the blocked-page classifier is real, answering from the stub page's landed URL and its probes.
 *
 * Every timer session renewal arms, the poll's cadence and each read's bound among them, runs on one TestClock, so a row drives a cycle by advancing it: the armed
 * cycle fires inside the advance, the page loads, and the hold's poll waits on the clock's cadence between reads. The page double answers each expiry read from a
 * queue the row writes, falling back to one standing answer, so a row states exactly what the renewal page reported at each read.
 *
 * The describes split the lifecycle table, one row per boundary, from the hold's own rules: the baseline and the hold's ceiling, the renewal's re-arm and its
 * clamp, a lapsed hold's warning and its sooner retry, the bound on transient failures with its warning and its resets, the re-arm a launch or a sign-in asks
 * for during a run, and the stop. The confirmed login a cycle records when it finds the session live has a describe of its own, with the cookie carry the same
 * finding asks for, and so does the logged-out warning's statement of how the stored login stood when the page loaded, with the skips and the login's end
 * that leave the slot no stored expiry. Another holds the wait beside a held page against a real renewal page held to each declared hold.
 */

import type { Browser, Page } from "puppeteer-core";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../page/navigation.ts";
import { LOG, getStreamId, isGracefulShutdown, runWithStreamContext } from "../../utils/index.ts";
import type { Nullable, SignIn, SignInSubject } from "../../types/index.ts";
import { TestClock, advanceThroughSchedule, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { armSessionRenewal, defaultSessionRenewalDeps, resumeSessionRenewal, stopSessionRenewal } from "./sessionRenewal.ts";
import { awaitBackgroundPageNotice, heldPageWaitMs, isBackgroundPageHeld } from "./backgroundPage.ts";
import { createDiscoveryPage, syncWindowVisibility } from "../window/sharedWindow.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected } from "../chrome/browserAccess.ts";
import { getProviderForDomain, getSessionRenewalProviders, isSignInInUse } from "../tuning/channelSelection.ts";
import { getServiceOrder, setServiceOrder } from "../../config/services/services.ts";
import { getSignInState, getSubjectsNeedingLogin, markSignInNeedsLogin, markSignInVerified } from "../../config/services/health/signInHealth.ts";
import { makeRegistryEntry, makeSourceAttempt } from "../../streaming/registry.helpers.ts";
import { registerManagedPage, unregisterManagedPage } from "../window/managedPages.ts";
import type { CaptureImpairment } from "../chrome/browserSupervisor.ts";
import { HEALTH_TTL } from "../../config/services/health/healthRecords.ts";
import type { HealthEvent } from "../../config/services/health/healthFile.ts";
import type { SessionRenewalDeps } from "./sessionRenewal.ts";
import type { SessionRenewalProvider } from "../tuning/channelSelection.ts";
import type { StreamRegistryEntry } from "../../streaming/registry.ts";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { emulateLayoutSurface } from "../window/surfaceEmulation.ts";
import { format } from "node:util";
import { getAllStreams } from "../../streaming/registry.ts";
import { isLoginModeActive } from "../window/loginMode.ts";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import { nthOf } from "../../testing.helpers.ts";
import { readSignInPage } from "../signIn/signInState.ts";
import { requestCookieCarry } from "../chrome/cookieCarry.ts";
import { sameSignInSubject } from "../../types/index.ts";
import { startOverlayHandling } from "../page/consent.ts";
import { subscribeToHealth } from "../../config/services/health/health.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// The instant every row's clock starts at, so the stored expiries the rows state read as epoch instants the scheduler compares against its clock.
const START = 1700000000000;

/* The scheduler's own timings, mirroring the module-private constants in sessionRenewal.ts: the re-arm delay, the shorter one after a hold that lapsed with the
 * stored expiry still ahead, the bounds a re-arm computed from an expiry is clamped to, the hold's read cadence, and the most transient failures in a row that
 * re-arm. The module keeps them to itself, so the rows name the same values and go red against a schedule that moves without them.
 */
const REARM_DELAY_MS = 60000;
const LAPSE_REARM_DELAY_MS = 15000;
const MIN_RENEWAL_DELAY_MS = 60000;
const MAX_RENEWAL_DELAY_MS = 3600000;
const HOLD_CADENCE_MS = 1000;
const MAX_TRANSIENT_REARMS = 3;

// The stand-in provider's renewal timings, and the page its renewal opens.
const LEAD_MS = 240000;
const HOLD_MS = 30000;
const RENEWAL_URL = "https://www.stub-renewal.test/home";

// The stand-in provider's registrable domain, the domain its guide, its renewal page and its sign-in host share.
const DOMAIN = "stub-renewal.test";

// The macrotask boundaries a row crosses after an advance, so every continuation the fire released has run before the row reads settled state.
const SETTLE_TURNS = 5;

// What every read of a failing cycle throws: a held session whose stored expiry the reader cannot read, which is a transient failure.
const UNREADABLE_EXPIRY = new Error("The stored expiry is not in the form the site writes.");

// The cadence reads a full hold takes, one per advance, from its first read after the load to the read at the hold's end.
const FULL_HOLD = Array.from({ length: HOLD_MS / HOLD_CADENCE_MS }, () => HOLD_CADENCE_MS);

/* The declaring provider the rows renew: a guide and a renewal page on one domain, with its sign-in wall on a host of its own. The page reader is never run here,
 * because the page double answers every expiry read itself. The double-cast documents that the scheduler and the helper touch only this subset of the provider
 * surface.
 */
const PROVIDER_STUB = {

  guideUrl: "https://www." + DOMAIN + "/guide",
  label: "Stub Renewal",
  slug: "stub-renewal",
  strategy: {}
};
const PROVIDER = { ...PROVIDER_STUB, signIn: makeSignIn(PROVIDER_STUB, {

  renewal: { holdMs: HOLD_MS, leadMs: LEAD_MS, readExpiry: (): Nullable<number> => null, url: RENEWAL_URL },
  wall: { hosts: ["auth." + DOMAIN] }
}) } as unknown as SessionRenewalProvider;

// The stand-in provider's sign-in subject, its record by id, which every mark a cycle records is filed under.
const SUBJECT: SignInSubject = { id: PROVIDER.signIn.id, kind: "signIn" };

// What one expiry read answers: a stored expiry, no session, or a read that throws.
type ExpiryAnswer = Error | Nullable<number>;

// What a renewal page double recorded: its operations in order, the events a listener was registered for, how many expiry reads it answered, how many times it
// was read for a TV provider link, and whether it has closed.
interface PageRecord {

  closed: boolean;
  events: string[];
  linkReads: number;
  listenedFor: string[];
  reads: number;
}

// The mutable state the stubs read, so a row shapes each gate and each page by assignment. Every row starts from the state the shared beforeEach writes.
let acquisitions = 0;
let carryRequests = 0;
let browserConnected = true;
let clock = new TestClock(START);
let deps: SessionRenewalDeps;
let expiryAnswers: ExpiryAnswer[] = [];
let fallbackAnswer: ExpiryAnswer = null;
let heldSlugs = new Set<string>();
let impairment: Nullable<CaptureImpairment> = null;
let landedUrl = RENEWAL_URL;
let loginActive = false;
let notInUse = new Set<string>();
let overlayPolls = 0;
let pageRecords: PageRecord[] = [];
let registrations: { inFlight?: boolean }[] = [];
let shuttingDown = false;
let streams: StreamRegistryEntry[] = [];

// The clock the health store each row establishes runs on, and the teardown for that establishment.
let healthClock = new TestClock(START);
let disposeHealthStore: () => Promise<void>;

/* Builds a renewal page double. An evaluate handed no argument is an expiry read, answered from the row's queue and then from its standing answer; an evaluate
 * handed one is a probe of the blocked-page classifier, routed on its shape the way the precaching rows route it - a string array is the consent banner probe,
 * an object carrying maxDepth is the sign-in container collector, and anything else is the embed-gate probe - each answering that nothing is there. The sign-in
 * reading's page function, which only a classification asked for a TV provider link runs, answers a page showing that link, and each such read is counted. The
 * page reports the landed URL the row set, so a row decides which host the renewal page ended up on. The shared load's listeners are answered, and the events
 * they listen for are recorded apart from the operations.
 */
function makeRenewalPage(): Page {

  const record: PageRecord = { closed: false, events: [], linkReads: 0, listenedFor: [], reads: 0 };

  pageRecords.push(record);

  return {

    $: async (): Promise<unknown> => null,
    close: async (): Promise<void> => {

      record.closed = true;
      record.events.push("close");
    },
    evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => {

      if(fn === readSignInPage) {

        const { host, pathname } = new URL(landedUrl);

        record.linkReads++;

        return { controls: [["providerOut"]], host, loaded: true, marked: false, markedOut: false, path: pathname };
      }

      if(arg !== undefined) {

        if(Array.isArray(arg)) {

          return false;
        }

        return ((typeof arg === "object") && (arg !== null) && ("maxDepth" in arg)) ? [] : null;
      }

      record.reads++;

      const answer = (expiryAnswers.length > 0) ? expiryAnswers.shift() : fallbackAnswer;

      if(answer instanceof Error) {

        throw answer;
      }

      return answer;
    },
    evaluateOnNewDocument: async (): Promise<void> => { record.events.push("mute"); },
    goto: async (url: string, options: unknown): Promise<void> => { record.events.push("goto:" + url + ":" + JSON.stringify(options)); },
    isClosed: (): boolean => record.closed,
    off: (): void => { /* Listener removal is not recorded. */ },
    on: (event: string): void => { record.listenedFor.push(event); },
    url: (): string => landedUrl
  } as unknown as Page;
}

/**
 * Builds the scheduler's dependency set around a clock. Each gate reads the mutable state above at call time, the browser acquisition counts itself, the page
 * creator hands out a fresh page double, and the overlay poll and the registration record what they were asked, so a row reads whether a cycle reached for a
 * browser, what it did to its page, and how it registered it. Typed as the production port so the doubles cannot drift.
 * @param rowClock - The clock every timer the scheduler arms runs on.
 * @returns The dependencies.
 */
function makeDeps(rowClock: TestClock): SessionRenewalDeps {

  return {

    clock: rowClock,
    createDiscoveryPage: async (): Promise<Page> => makeRenewalPage(),
    emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
    getAllStreams: (): StreamRegistryEntry[] => streams,
    getCaptureImpairment: (): Nullable<CaptureImpairment> => impairment,
    getCurrentBrowser: async (): Promise<Browser> => {

      acquisitions++;

      return {} as unknown as Browser;
    },
    getProviderForDomain: (domain: string): SessionRenewalProvider | undefined => ((domain === DOMAIN) ? PROVIDER : undefined),
    getSessionRenewalProviders: (): SessionRenewalProvider[] => [PROVIDER],
    isBackgroundPageHeld: (slug: string): boolean => heldSlugs.has(slug),
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => shuttingDown,
    isLoginModeActive: (): boolean => loginActive,
    isSignInInUse: (signIn: SignIn): boolean => !notInUse.has(signIn.id),
    registerManagedPage: (_page: Page, options?: { inFlight?: boolean }): void => {

      registrations.push(options ?? {});
    },
    requestCookieCarry: (): void => { carryRequests++; },
    startOverlayHandling: async (): Promise<void> => {

      overlayPolls++;
    },
    syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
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
 * Fires the cycle the slot has armed, by stepping the clock to its deadline, and lets the cycle run up to its first wait. The row calls it only while the armed
 * cycle is the one timer standing, so the next deadline is that cycle's.
 */
async function fireArmed(): Promise<void> {

  assert.ok(clock.advanceToNext(), "an armed cycle stood on the clock");

  await settle(SETTLE_TURNS);
}

/**
 * The deadline a timer armed a delay from now would carry on the clock's monotonic timeline, for comparing against the clock's next deadline.
 * @param delayMs - The delay.
 * @returns The deadline.
 */
function dueIn(delayMs: number): number {

  return clock.monotonic() + delayMs;
}

/**
 * The wall instant the cycle that stands armed fires at: how far off its deadline is on the clock's monotonic timeline, from the wall reading. The rows build
 * stored expiries, which are times of day, from it.
 * @returns The wall instant.
 */
function nextFire(): number {

  const deadline = clock.nextDeadline;

  assert.ok(deadline !== null, "a cycle stood armed");

  return clock.now() + (deadline - clock.monotonic());
}

/**
 * Arms the provider through a launch and fires that first cycle, with the expiry reads answered as the row lists them.
 * @param answers - The expiry reads the cycle's page answers, in order.
 * @param fallback - The answer every read past the list gets.
 */
async function launchAndFire(answers: ExpiryAnswer[], fallback: ExpiryAnswer = null): Promise<void> {

  expiryAnswers = answers;
  fallbackAnswer = fallback;

  armSessionRenewal(deps);

  await fireArmed();
}

/**
 * Arms the provider through a launch and fires that first cycle, as launchAndFire does, and answers the page the cycle opened.
 * @param answers - The expiry reads the cycle's page answers, in order.
 * @param fallback - The answer every read past the list gets.
 * @returns The page record of the page the cycle opened.
 */
async function launchAndOpen(answers: ExpiryAnswer[], fallback: ExpiryAnswer = null): Promise<PageRecord> {

  await launchAndFire(answers, fallback);

  return nthOf(pageRecords, pageRecords.length - 1, "the page the cycle opened");
}

/**
 * Fires the armed cycle once for each failure asked for, every read throwing as an unreadable expiry does, and reads whether a cycle stood armed after the last
 * of them. A cycle that left the slot midway fails the row at the next fire, so a true answer means every one of them re-armed.
 * @param count - How many failing cycles to fire.
 * @returns Whether a cycle stood armed afterwards.
 */
async function failCycles(count: number): Promise<boolean> {

  fallbackAnswer = UNREADABLE_EXPIRY;

  for(let fired = 0; fired < count; fired++) {

    // eslint-disable-next-line no-await-in-loop -- Each failure's re-arm has to fire before the next one can.
    await fireArmed();
  }

  return clock.pending === 1;
}

/**
 * Fires the armed cycle and holds its page through a whole hold, once for each lapse asked for, every read answering the row's standing expiry, and reads how
 * far out each lapse armed the next cycle, so a row reads every retry's delay. A cycle that armed nothing reads as null.
 * @param count - How many lapsing cycles to fire.
 * @returns How far out each cycle armed the next one, in order, or null for a cycle that armed nothing.
 */
async function lapseCycles(count: number): Promise<Nullable<number>[]> {

  const delays: Nullable<number>[] = [];

  for(let fired = 0; fired < count; fired++) {

    // eslint-disable-next-line no-await-in-loop -- Each lapse's re-arm has to fire before the next one can.
    await fireArmed();
    // eslint-disable-next-line no-await-in-loop -- The hold has to run out before the next fire.
    await advanceThroughSchedule(clock, FULL_HOLD);

    const deadline = clock.nextDeadline;

    delays.push((deadline === null) ? null : (deadline - clock.monotonic()));
  }

  return delays;
}

/**
 * Renders a logged line as the logger renders it, so a format argument missing for any value shows as a raw specifier.
 * @param args - The arguments the line was logged with, its message first.
 * @returns The rendered line.
 */
function rendered(args: readonly unknown[]): string {

  const [ message, ...values ] = args;

  return format(message, ...values);
}

/**
 * The warning the stand-in provider's session found signed out logs, around the evidence it states.
 * @param evidence - What the renewal page found, as the warning's parenthesis states it.
 * @returns The warning as the logger renders it.
 */
function loggedOutLine(evidence: string): string {

  return "Stub Renewal is logged out (" + evidence + "), so PrismCast has stopped keeping its session alive. Log in to Stub Renewal from the alert at the top " +
    "of PrismCast's web page, or from any Stub Renewal channel's login icon in the channel table.";
}

beforeEach(async () => {

  acquisitions = 0;
  browserConnected = true;
  clock = new TestClock(START);
  deps = makeDeps(clock);
  carryRequests = 0;
  expiryAnswers = [];
  fallbackAnswer = null;
  heldSlugs = new Set<string>();
  impairment = null;
  landedUrl = RENEWAL_URL;
  loginActive = false;
  notInUse = new Set<string>();
  overlayPolls = 0;
  pageRecords = [];
  registrations = [];
  shuttingDown = false;
  streams = [];

  // The health store's flush debounce arms on the clock this establishment supplies, which is separate from the scheduler's, so the marks a cycle records arm
  // nothing on the ledger the rows read and write nothing to a real data directory. A row ages those marks by advancing that clock on its own.
  healthClock = new TestClock(START);
  disposeHealthStore = await useHealthStoreOnClock(healthClock);
});

afterEach(async () => {

  // The scheduler's slots are module state, so every row ends with the stop the exit sequence runs, leaving the module as a new process finds it.
  stopSessionRenewal();
  await disposeHealthStore();
});

describe("session renewal - the lifecycle table", () => {

  test("a launch arms each declaring provider a minute out, and a second launch re-arms it rather than stacking a second timer", () => {

    armSessionRenewal(deps);
    armSessionRenewal(deps);

    assert.equal(clock.pending, 1, "one timer stands for the provider");
    assert.deepEqual(clock.requested, [ REARM_DELAY_MS, REARM_DELAY_MS ], "each launch armed it the re-arm delay out");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the standing timer is the second launch's");
    assert.equal(acquisitions, 0, "an arm reaches for no browser");
  });

  test("a fire that finds no browser ends the cycle without acquiring one, and the next launch arms it again", async () => {

    // The scheduler must never launch Chrome, so the connected check is read before the helper's acquisition, with nothing awaited between them.
    browserConnected = false;

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "the fire never reached for a browser");
    assert.equal(pageRecords.length, 0, "and opened no page");
    assert.equal(clock.pending, 0, "and armed nothing, leaving the slot for the next launch");

    browserConnected = true;
    armSessionRenewal(deps);

    assert.equal(clock.pending, 1, "the next launch arms it again");
  });

  test("a page that dies under the hold is a transient failure, re-armed a minute out, and never retried against a browser that is closing", async () => {

    // The baseline reads inside the renewal window, and the poll's first read meets a page whose target went away with the browser.
    const page = await launchAndOpen([ START + REARM_DELAY_MS + 200000, new Error("Protocol error (Runtime.callFunctionOn): Target closed.") ]);

    assert.equal(page.closed, true, "the helper's cleanup closed the dead page");
    assert.equal(clock.pending, 1, "the failure re-armed the provider");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the re-arm delay out");

    // The re-arm fires while the browser is closing, so the connected check stops it before any acquisition.
    browserConnected = false;

    await fireArmed();

    assert.equal(acquisitions, 1, "only the first cycle acquired a browser");
    assert.equal(clock.pending, 0, "and the re-arm that found the browser gone armed nothing");
  });

  test("a launch during a graceful shutdown arms nothing, and a fire during one acquires nothing and arms nothing", async () => {

    shuttingDown = true;
    armSessionRenewal(deps);

    assert.equal(clock.pending, 0, "the arm read the shutdown and armed nothing");

    shuttingDown = false;
    armSessionRenewal(deps);
    shuttingDown = true;

    await fireArmed();

    assert.equal(acquisitions, 0, "the fire read the shutdown before any acquisition");
    assert.equal(clock.pending, 0, "and armed nothing");
  });

  test("a login session on screen skips the cycle and re-arms it a minute out", async () => {

    loginActive = true;

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "no page opens over the window the user is signing in through");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the cycle is re-armed the re-arm delay out");
  });

  test("an attempt still tuning on the provider skips the cycle beside an established stream on another site, and the cycle runs once it settles", async () => {

    // The stream plays on another site while its record holds an attempt tuning the provider, a page on the provider's site the page reader names.
    const tuning = makeSourceAttempt({ key: "provider-source", url: "https://www." + DOMAIN + "/watch/guide/" });

    streams = [makeRegistryEntry({ page: {} as unknown as Page, sourceAttempts: [tuning], url: "https://www.other-site.test/live" })];

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "the attempt tuning the provider skips the cycle");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and re-arms it the re-arm delay out");

    tuning.outcome = { excused: true, kind: "next", marks: false, phrase: "is at its stream limit", reason: "limit" };
    tuning.settledAt = clock.now();
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 1, "once the attempt settles, the next fire runs the cycle");
  });

  test("a stream on the provider, pending or established, skips the cycle and re-arms it a minute out until it ends, and a stream on another site does not", async () => {

    // A pending stream has no page yet, which is the case a page-based check would miss, so it comes first.
    streams = [makeRegistryEntry({ url: "https://www." + DOMAIN + "/watch/guide/" })];

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "a pending stream on the provider skips the cycle");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and re-arms it the re-arm delay out");

    streams = [makeRegistryEntry({ page: {} as unknown as Page, url: "https://www." + DOMAIN + "/watch/guide/" })];

    await fireArmed();

    assert.equal(acquisitions, 0, "an established stream on the provider skips it too");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and re-arms it the re-arm delay out again");

    // The stream ends, so the next fire opens the renewal page; the session reads far from its expiry, so the page closes at once.
    streams = [];
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 1, "once the stream is gone, the next fire runs the cycle");

    // A stream on another site holds nothing of this provider's, so the cycle opens its page.
    streams = [makeRegistryEntry({ url: "https://www.other-site.test/live" })];
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 2, "a stream on another site leaves the cycle to run");
  });

  test("a provider not in use skips the cycle with no page, no mark and no warning, re-arms it a minute out, and is read again at the next fire", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    notInUse.add(PROVIDER.signIn.id);

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "a provider not in use opens no page");
    assert.equal(getSignInState(SUBJECT), null, "marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and is re-armed the re-arm delay out");

    notInUse.clear();
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 1, "back in use, the provider's next fire runs its cycle");
  });

  test("a launch and a login end each arm a provider not in use, and its fire opens no page and leaves one timer standing", async () => {

    notInUse.add(PROVIDER.signIn.id);
    armSessionRenewal(deps);

    assert.equal(clock.pending, 1, "the launch armed a provider not in use");

    await fireArmed();

    assert.equal(acquisitions, 0, "its fire opened no page");
    assert.equal(clock.pending, 1, "and left one timer standing, the skip's re-arm");

    // The skip's timer stands, so the login end's own arm reads in the delays the clock was asked for rather than in the count of standing timers.
    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);

    assert.deepEqual(clock.requested, [ REARM_DELAY_MS, REARM_DELAY_MS, REARM_DELAY_MS ], "the login end on its domain armed it as well");
    assert.equal(clock.pending, 1, "replacing the skip's timer rather than standing beside it");
  });

  test("a provider in use whose sign-in reads as needing login still opens its renewal page, and a live login is renewed", async () => {

    // A flag can come from a tune or a guide read whose page was misread as the login wall, so the renewal reads the session itself rather than the flag.
    markSignInNeedsLogin(SUBJECT);

    const firesAt = START + REARM_DELAY_MS;
    const baseline = firesAt + 200000;
    const renewed = firesAt + HOLD_CADENCE_MS + 1800000;
    const page = await launchAndOpen([ baseline, baseline, renewed ], baseline);

    await step(HOLD_CADENCE_MS);

    assert.equal(acquisitions, 1, "the flagged provider's fire opened its renewal page");
    assert.equal(page.closed, true, "which closed once the renewal landed");
    assert.equal(clock.nextDeadline, dueIn(renewed - LEAD_MS - clock.now()), "and the next cycle is armed at the new expiry less the lead, as a renewal arms it");
  });

  test("a renewal page that reads no session marks the provider's sign-in as needing login, warns once, and stays stopped past a later launch", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await launchAndFire([null]);

    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "the provider's sign-in reads as needing login");
    assert.equal(warn.mock.calls.length, 1, "one warning");

    // The line is read as the logger renders it, so a format argument missing for any mention of the service shows as a raw specifier.
    const [ message, ...args ] = warn.mock.calls[0]?.arguments ?? [];
    const expected = "Stub Renewal is logged out (its page held no session on www.stub-renewal.test), so PrismCast has stopped keeping its session alive. Log " +
      "in to Stub Renewal from the alert at the top of PrismCast's web page, or from any Stub Renewal channel's login icon in the channel table.";

    assert.equal(format(message, ...args), expected, "naming the provider and the evidence, and pointing to the login alert and the login icon");
    assert.equal(clock.pending, 0, "the slot stopped, so nothing is armed");

    armSessionRenewal(deps);

    assert.equal(clock.pending, 0, "a later launch leaves the stop standing");
  });

  test("a hold that lapses with the stored expiry already passed is a signed-out session", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // The stored expiry has just passed: inside the window, so the page is held, and never renewed, so the hold lapses with the expiry behind now.
    const expired = START + REARM_DELAY_MS - 5000;
    const page = await launchAndOpen([], expired);

    await advanceThroughSchedule(clock, FULL_HOLD);

    assert.equal(page.closed, true, "the page closed at the hold's end");
    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "the lapse past the expiry reads as signed out and marks the sign-in");
    assert.equal(clock.pending, 0, "and the slot stopped");
  });

  test("a sign-in already flagged as needing login is logged at debug rather than warned again", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    markSignInNeedsLogin(SUBJECT);

    await launchAndFire([null]);

    assert.equal(warn.mock.calls.length, 0, "no second warning for a sign-in already flagged");
    assert.ok(debug.mock.calls.some((call) => (call.arguments[0] === "browser:session") && String(call.arguments[1]).includes("already reads as needing login")),
      "the finding is logged at debug instead");
    assert.equal(clock.pending, 0, "and the slot stopped all the same");
  });

  test("a landing on an unrelated host is a transient failure, and one on the authentication wall marks the sign-in, warns once and stops the slot", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    // The reason each transient failure carried, read from the debug line the scheduler logs as it re-arms the failed cycle.
    const failureReasons = (): string[] => debug.mock.calls.filter((call) => String(call.arguments[1]).includes("session renewal failed (%s)"))
      .map((call) => String(call.arguments[3]));

    // A host the provider's indicators do not name, with nothing on it the classifier recognizes, read its own storage rather than the provider's.
    landedUrl = "https://www.elsewhere.test/maintenance";

    await launchAndFire([null]);

    assert.equal(getSignInState(SUBJECT), null, "a read of no session on an unrelated host marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "it re-arms the re-arm delay out, as a transient failure does");
    assert.match(nthOf(failureReasons(), 0, "the failure's logged reason"), /www\.elsewhere\.test/, "and the reason it logs names the host the page landed on");

    // A hold that lapses with the stored expiry behind now is another way a cycle finds a session gone, and on the same host it is a transient failure too.
    fallbackAnswer = nextFire() - 5000;

    await fireArmed();
    await advanceThroughSchedule(clock, FULL_HOLD);

    assert.equal(getSignInState(SUBJECT), null, "an expired lapse on an unrelated host marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and re-arms the re-arm delay out");
    assert.match(nthOf(failureReasons(), 1, "the second failure's logged reason"), /www\.elsewhere\.test/, "and the reason it logs names that host too");

    // The provider's sign-in host is its authentication wall, so the same finding there marks the sign-in, warns once and stops the slot.
    landedUrl = "https://auth." + DOMAIN + "/login";
    expiryAnswers = [null];

    await fireArmed();

    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "a landing on the authentication wall marks the sign-in");
    assert.equal(warn.mock.calls.length, 1, "warns once");
    assert.equal(clock.pending, 0, "and stops the slot");
  });

  test("a landing on an unrelated host showing a TV provider link is a transient failure as before, its page never read for the link", async (t) => {

    /* A renewal never asks the classification for a channel website's link, so its page, which answers any link read with a link, classifies as it would with
     * no link arm: the landing explains nothing, so it is a transient failure that marks nothing.
     */
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    t.mock.method(LOG, "debug", () => { /* The failure's debug line is not under test here. */ });

    landedUrl = "https://www.elsewhere.test/live";

    const page = await launchAndOpen([null]);

    assert.equal(getSignInState(SUBJECT), null, "the landing marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "it re-arms the re-arm delay out, as a transient failure does");
    assert.equal(page.linkReads, 0, "and the page is never read for the link");
  });

  test("a login session ending on the provider's domain lifts the stop and arms it a minute out, and one on another domain does not", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await launchAndFire([null]);

    assert.equal(clock.pending, 0, "precondition: the signed-out session stopped the slot");

    resumeSessionRenewal("https://www.unrelated.test/login", deps);

    assert.equal(clock.pending, 0, "a login on another domain lifts nothing");

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);

    assert.equal(clock.pending, 1, "a login on the provider's domain lifts the stop");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and arms the provider the re-arm delay out");
  });

  test("the arm and every cycle it schedules run outside the stream context the arm was made in", async () => {

    /* The row arms the provider inside a tune's stream context and advances the clock there too. The test clock runs a timer's callback inside the advance, so the
     * fire inherits the tune's context unless the scheduler's callback leaves it. The row reads the context itself to prove it was live, and the shutdown check, the
     * first dependency the arm and the fire each read, records the context each of them ran in; the browser check then ends the fire before any page.
     */
    const observed: (string | undefined)[] = [];
    let armedIn: string | undefined;

    deps = {

      ...deps,
      isBrowserConnected: (): boolean => false,
      isGracefulShutdown: (): boolean => {

        observed.push(getStreamId());

        return false;
      }
    };

    await runWithStreamContext({ streamId: "tune-renewal" }, async () => {

      armedIn = getStreamId();
      armSessionRenewal(deps);
      clock.advance(REARM_DELAY_MS);
    });

    assert.equal(armedIn, "tune-renewal", "the arm was made inside the tune's context");
    assert.deepEqual(observed, [ undefined, undefined ], "the arm's own read and the fired cycle's read each saw no stream context");
  });

  test("a page of the provider already open through the shared helper skips the cycle and re-arms it a minute out", async () => {

    heldSlugs.add(PROVIDER.slug);

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "no second page of the provider opens beside the one the helper holds");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and the cycle is re-armed the re-arm delay out");
  });

  test("a capture impairment skips the cycle and re-arms it a minute out, a launch meanwhile leaves one timer, and a clear in place lets the next fire run", async () => {

    impairment = { reason: "The capture probe failed.", since: START };

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "an impaired browser gets no renewal page to hold its relaunch off");
    assert.equal(clock.pending, 1, "the skip re-armed the provider");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the re-arm delay out");

    // A repair relaunch lands partway through the delay, and its arm replaces the skip's timer rather than standing beside it.
    await step(REARM_DELAY_MS / 2);

    armSessionRenewal(deps);

    assert.equal(clock.pending, 1, "one timer stands after the launch");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "at the launch's deadline");

    // The impairment clears in place on the same browser, through no launch of its own, and the next fire runs the cycle.
    impairment = null;
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 1, "the next fire after the clear opened the renewal page");
  });

  test("no await lies between the connected check and the browser acquisition, so nothing the check queues runs before it", async () => {

    /* The connected check queues a microtask and answers that the browser is connected, and the acquisition records whether that microtask had run by the time it
     * was reached. The connected check is what keeps the scheduler from ever launching a browser, so the stretch the row covers starts there: an await anywhere
     * from the check to the acquisition, the gates read after it included, would let the microtask run first, and would let the browser close between the check
     * and the acquisition. The record is read after the fire rather than asserted inside the stub, because a throw there would become a transient failure the row
     * could not see.
     */
    let checkMicrotaskRan = false;
    let ranBeforeAcquisition: Nullable<boolean> = null;

    deps = {

      ...deps,
      getCurrentBrowser: async (): Promise<Browser> => {

        ranBeforeAcquisition = checkMicrotaskRan;
        acquisitions++;

        return {} as unknown as Browser;
      },
      isBrowserConnected: (): boolean => {

        queueMicrotask(() => {

          checkMicrotaskRan = true;
        });

        return true;
      }
    };

    await launchAndFire([START + REARM_DELAY_MS + LEAD_MS + 600000]);

    assert.equal(acquisitions, 1, "the fire passed every gate and acquired a browser");
    assert.equal(checkMicrotaskRan, true, "the connected check's microtask ran by the end of the fire");
    assert.equal(ranBeforeAcquisition, false, "and had not run when the acquisition was reached");
  });

  test("a shutdown that begins during a hold settles the run to nothing armed and no login recorded, before the exit sequence's stop runs", async () => {

    // The page is held on an expiry inside the window, the shutdown begins with no stop run yet, and the renewal then lands, so the run's own settle reads it.
    const firstFire = START + REARM_DELAY_MS;
    const page = await launchAndOpen([], firstFire + 200000);

    shuttingDown = true;
    expiryAnswers = [firstFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "the renewal landed and the run ended");
    assert.equal(clock.pending, 0, "and the shutdown it settled under armed nothing");
    assert.equal(getSignInState(SUBJECT), null, "and recorded no login");
  });
});

describe("session renewal - the hold", () => {

  test("opens the renewal page at its document load with no overlay poll, and a renewal re-arms at the new expiry less the lead", async () => {

    // The baseline reads inside the renewal window, the first poll read matches it, and the read after one cadence finds the expiry moved forward.
    const firesAt = START + REARM_DELAY_MS;
    const baseline = firesAt + 200000;
    const renewed = firesAt + HOLD_CADENCE_MS + 1800000;
    const page = await launchAndOpen([ baseline, baseline, renewed ], baseline);

    assert.equal(page.closed, false, "the page is held while the expiry has not moved");

    await step(HOLD_CADENCE_MS);

    assert.deepEqual(page.events, [ "mute", "goto:" + RENEWAL_URL + ":{\"timeout\":" + String(DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS) + "}", "close" ],
      "the page was muted, loaded at the renewal URL through the shared load under its default ceiling, and closed once the renewal landed");
    assert.ok(page.listenedFor.includes("domcontentloaded"), "the load ended at the page's DOMContentLoaded, its document load");
    assert.deepEqual(registrations, [{ inFlight: true }], "the helper held the page against the stale-page sweep");
    assert.equal(overlayPolls, 0, "no overlay poll ran over a page whose work reads only its storage");
    assert.equal(clock.pending, 1, "the next cycle is armed");
    assert.equal(clock.nextDeadline, dueIn(renewed - LEAD_MS - clock.now()), "at the new expiry less the lead");
  });

  test("a baseline further out than the lead closes the page at once and re-arms at the baseline less the lead", async () => {

    // A launch's first cycle usually lands long before the renewal window, and the site would not renew from this page yet.
    const baseline = START + REARM_DELAY_MS + LEAD_MS + 600000;
    const page = await launchAndOpen([baseline]);

    assert.equal(page.reads, 1, "the page was read once, for its baseline, and never polled");
    assert.equal(page.closed, true, "and closed at once");
    assert.equal(clock.nextDeadline, dueIn(baseline - LEAD_MS - clock.now()), "the next cycle is armed at the baseline less the lead");
  });

  test("a hold that lapses with the stored expiry ahead warns once and fires again after the lapse's retry delay, its page held no longer than the hold", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const ahead = START + REARM_DELAY_MS + 200000;
    const page = await launchAndOpen([], ahead);

    await advanceThroughSchedule(clock, FULL_HOLD.slice(1));

    assert.equal(page.closed, false, "the page is still held one cadence short of the hold");

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "and closed once the hold ran out");
    assert.equal(getSignInState(SUBJECT), null, "an expiry still ahead is no sign-out");
    assert.equal(warn.mock.calls.length, 1, "the lapse warned once");

    const expected = "The Stub Renewal site did not renew its session within the " + String(HOLD_MS / 1000) + "s its renewal page was held, so PrismCast " +
      "tries again in " + String(LAPSE_REARM_DELAY_MS / 1000) + "s.";

    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), expected, "naming the provider, the hold and the retry");
    assert.equal(clock.nextDeadline, dueIn(LAPSE_REARM_DELAY_MS), "the lapse re-arms the lapse's retry delay out");

    await fireArmed();

    assert.equal(acquisitions, 2, "and the retry's fire opened the renewal page again");
  });

  test("lapsed holds and other transient failures count in one run under one bound, and a lapse past the bound warns once, naming the hold", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A run of lapses up to the bound, every read answering an expiry still ahead, leaves the failure after it past the bound.
    armSessionRenewal(deps);
    fallbackAnswer = START + REARM_DELAY_MS + 200000;

    assert.deepEqual(await lapseCycles(MAX_TRANSIENT_REARMS), Array.from({ length: MAX_TRANSIENT_REARMS }, () => LAPSE_REARM_DELAY_MS),
      "each lapse within the bound re-armed the lapse's retry delay out");
    assert.equal(await failCycles(1), false, "and the failure after them is past the bound, so it leaves the slot");

    // A launch resets the run, and a lapse after a run of other failures up to the bound is past it in turn.
    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "a run of other failures up to the bound re-arms");

    fallbackAnswer = nextFire() + 200000;
    warn.mock.resetCalls();

    assert.deepEqual(await lapseCycles(1), [null], "and the lapse after them is past the bound, so it leaves the slot");
    assert.equal(warn.mock.calls.length, 1, "with one warning");

    const expected = "The Stub Renewal session renewal failed " + String(MAX_TRANSIENT_REARMS + 1) + " times in a row (the stored expiry did not move within " +
      String(HOLD_MS / 1000) + "s), so PrismCast resumes it at the next Chrome launch.";

    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), expected, "naming the provider, the run and the hold that lapsed");
  });

  test("a renewal after a run of lapsed holds up to the bound resets the run", async () => {

    const ahead = START + REARM_DELAY_MS + 200000;

    armSessionRenewal(deps);
    fallbackAnswer = ahead;

    assert.deepEqual(await lapseCycles(MAX_TRANSIENT_REARMS), Array.from({ length: MAX_TRANSIENT_REARMS }, () => LAPSE_REARM_DELAY_MS),
      "precondition: each lapse within the bound re-armed the lapse's retry delay out");

    // The next cycle's page holds the same expiry, still ahead and inside the window, and the read after one cadence finds it renewed.
    expiryAnswers = [ ahead, ahead, nextFire() + HOLD_CADENCE_MS + 1800000 ];

    await fireArmed();
    await step(HOLD_CADENCE_MS);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after the renewal, a fresh run up to the bound still re-arms");
    assert.equal(await failCycles(1), false, "and the failure past the bound leaves the slot");
  });

  test("a try whose hold spans the expiry after a run of lapsed holds up to the bound is a signed-out finding, which stops the slot and warns once", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    /* Each lapse holds its page for the hold and re-arms the lapse's retry delay out, so the try after the run loads one hold and one retry per lapse after the
     * first fire. The stored expiry falls inside that try's hold, ahead of every earlier lapse's end, so that try alone lapses past it.
     */
    const lastTryLoad = START + REARM_DELAY_MS + (MAX_TRANSIENT_REARMS * (HOLD_MS + LAPSE_REARM_DELAY_MS));
    const shortMs = 10000;

    armSessionRenewal(deps);
    fallbackAnswer = lastTryLoad + shortMs;

    assert.deepEqual(await lapseCycles(MAX_TRANSIENT_REARMS), Array.from({ length: MAX_TRANSIENT_REARMS }, () => LAPSE_REARM_DELAY_MS),
      "precondition: each lapse within the bound re-armed the lapse's retry delay out");
    assert.equal(nextFire(), lastTryLoad, "precondition: the try after the run fires where the row expects it to load");
    assert.deepEqual(await lapseCycles(1), [null], "the try whose hold spans the expiry armed nothing");
    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "it reads as signed out and marks the sign-in");
    assert.equal(clock.pending, 0, "and the slot stopped");
    assert.equal(warn.mock.calls.length, MAX_TRANSIENT_REARMS + 1, "each lapse warned, and the finding warned once more");
    assert.equal(rendered(warn.mock.calls.at(-1)?.arguments ?? []), loggedOutLine("its stored session expired without a renewal on www.stub-renewal.test, and " +
      "the page loaded " + String(shortMs / 1000) + "s short of the stored expiry last read"), "the last warning is the logged-out one, with no bound's warning");
  });

  test("a stored expiry read below the baseline is no renewal, so the page stays held", async () => {

    // The baseline reads inside the renewal window, and the poll's first read finds the stored expiry a second earlier than the baseline.
    const baseline = START + REARM_DELAY_MS + 200000;
    const page = await launchAndOpen([ baseline, baseline - 1000 ], baseline);

    assert.equal(page.reads, 2, "the poll's first read followed the baseline");
    assert.equal(page.closed, false, "and the page is still held");

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, false, "and stays held past the next read");
  });

  test("the hold is counted from the page's load, so the time the baseline read takes falls inside it", async () => {

    /* Only the baseline read costs virtual time, less than one read's bound, so the poll starts that much after the load. The wrapper charges it inside the
     * evaluate itself, which evaluateWithAbort calls before it arms the read's bound, and records the load and the close on the clock. The stored expiry stays
     * ahead and never moves, so the hold lapses as a transient failure.
     */
    const baselineReadMs = 4000;
    const timeline: { closedAt: Nullable<number>; loadedAt: Nullable<number> } = { closedAt: null, loadedAt: null };

    let charged = false;

    // The members of the page double the wrapper reaches.
    interface PageCore {

      close: () => Promise<void>;
      evaluate: (fn: unknown, arg?: unknown) => Promise<unknown>;
      goto: (url: string, options: unknown) => Promise<void>;
    }

    deps = {

      ...deps,
      createDiscoveryPage: async (): Promise<Page> => {

        const inner = makeRenewalPage() as unknown as PageCore;

        return {

          ...inner,
          close: async (): Promise<void> => {

            timeline.closedAt ??= clock.now();

            await inner.close();
          },
          evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => {

            // An evaluate handed no argument is an expiry read, and the first of them is the baseline.
            if((arg === undefined) && !charged) {

              charged = true;
              clock.advance(baselineReadMs);
            }

            return inner.evaluate(fn, arg);
          },
          goto: async (url: string, options: unknown): Promise<void> => {

            await inner.goto(url, options);

            timeline.loadedAt = clock.now();
          }
        } as unknown as Page;
      }
    };

    await launchAndFire([], START + REARM_DELAY_MS + 200000);
    await advanceThroughSchedule(clock, Array.from({ length: (HOLD_MS + baselineReadMs) / HOLD_CADENCE_MS }, () => HOLD_CADENCE_MS));

    assert.ok(timeline.loadedAt !== null, "the page loaded");
    assert.equal(timeline.closedAt, timeline.loadedAt + HOLD_MS, "and closed at its load plus the hold, the baseline read's time counted inside it");
  });

  /* The hold counts from the page's load on the clock's monotonic reading, while the stored expiry is read against the time of day, and the hold's ceiling is
   * computed in the same turn as that calendar test. A forward step of the time of day during the baseline read leaves a session the step brought near its
   * expiry, and the hold still runs its whole span. A backward step there reads a session near its expiry as current by the time of day, so its page closes
   * with no hold whichever clock the load's instant is read on.
   */
  const wallStepCases = [
    { direction: "forward", expiry: START + REARM_DELAY_MS + 3600000 + 200000, heldMs: HOLD_MS, name: "the hold runs its whole span", stepMs: 3600000 },
    { direction: "back", expiry: START + REARM_DELAY_MS + 200000, heldMs: 0, name: "a session the step reads current closes its page with no hold", stepMs: -3600000 }
  ] as const;

  for(const { direction, expiry, heldMs, name, stepMs } of wallStepCases) {

    test(name + " when the time of day steps " + direction + " an hour during the baseline read", async () => {

      const timeline: { closedAt: Nullable<number>; loadedAt: Nullable<number>; stepped: boolean } = { closedAt: null, loadedAt: null, stepped: false };

      // The members of the page double the wrapper reaches.
      interface PageCore {

        close: () => Promise<void>;
        evaluate: (fn: unknown, arg?: unknown) => Promise<unknown>;
        goto: (url: string, options: unknown) => Promise<void>;
      }

      // The wrapper steps the time of day inside the baseline read and records the load and the close on the clock's monotonic reading.
      deps = {

        ...deps,
        createDiscoveryPage: async (): Promise<Page> => {

          const inner = makeRenewalPage() as unknown as PageCore;

          return {

            ...inner,
            close: async (): Promise<void> => {

              timeline.closedAt ??= clock.monotonic();

              await inner.close();
            },
            evaluate: async (fn: unknown, arg?: unknown): Promise<unknown> => {

              // An evaluate handed no argument is an expiry read, and the first of them is the baseline.
              if((arg === undefined) && !timeline.stepped) {

                timeline.stepped = true;
                clock.stepWall(stepMs);
              }

              return inner.evaluate(fn, arg);
            },
            goto: async (url: string, options: unknown): Promise<void> => {

              await inner.goto(url, options);

              timeline.loadedAt = clock.monotonic();
            }
          } as unknown as Page;
        }
      };

      await launchAndFire([], expiry);
      await advanceThroughSchedule(clock, Array.from({ length: HOLD_MS / HOLD_CADENCE_MS }, () => HOLD_CADENCE_MS));

      assert.ok(timeline.stepped, "the baseline read stepped the time of day");
      assert.ok(timeline.loadedAt !== null, "and the page loaded");
      assert.equal(timeline.closedAt, timeline.loadedAt + heldMs, "and the page closed " + String(heldMs) + "ms after its load");
    });
  }

  test("a re-arm computed from an expiry is clamped to the hour above and the minute below", async () => {

    // A renewal far past the ceiling would leave the slot unvisited for longer than the ceiling allows, so it re-arms at the ceiling.
    const firstFire = START + REARM_DELAY_MS;
    const firstBaseline = firstFire + 200000;

    await launchAndFire([ firstBaseline, firstBaseline, firstFire + HOLD_CADENCE_MS + 36000000 ], firstBaseline);
    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(MAX_RENEWAL_DELAY_MS), "a far renewal re-arms at the ceiling");

    // A renewal that lands just past the lead would re-arm within seconds, so it re-arms at the floor.
    const secondFire = clock.now() + MAX_RENEWAL_DELAY_MS;
    const secondBaseline = secondFire + 100000;

    expiryAnswers = [ secondBaseline, secondBaseline, secondFire + HOLD_CADENCE_MS + LEAD_MS + 10000 ];
    fallbackAnswer = secondBaseline;

    await fireArmed();
    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(MIN_RENEWAL_DELAY_MS), "a renewal just past the lead re-arms at the floor");
  });

  test("transient failures re-arm a minute out up to their bound in a row, and the failure past it leaves the slot for the next launch", async () => {

    // Every read throws, the way a held session whose expiry the reader cannot read does, so every cycle is a transient failure.
    await launchAndFire([], new Error("The stored expiry is not in the form the site writes."));

    for(let rearm = 1; rearm < MAX_TRANSIENT_REARMS; rearm++) {

      assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "failure " + String(rearm) + " re-armed the re-arm delay out");

      // eslint-disable-next-line no-await-in-loop -- Each failure's re-arm has to fire before the next one can.
      await fireArmed();
    }

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the last failure within the bound re-armed too");

    await fireArmed();

    assert.equal(acquisitions, MAX_TRANSIENT_REARMS + 1, "each re-arm ran its cycle");
    assert.equal(clock.pending, 0, "and the failure past the bound left the slot for the next launch");
  });

  test("the failure past the bound warns once, naming the provider and the last failure, and no failure within the bound warns", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "a run of failures up to the bound re-arms");
    assert.equal(warn.mock.calls.length, 0, "and no failure within the bound warns");
    assert.equal(await failCycles(1), false, "the failure past the bound leaves the slot");
    assert.equal(warn.mock.calls.length, 1, "with one warning");

    const warning = warn.mock.calls[0]?.arguments ?? [];

    assert.equal(warning[1], "Stub Renewal", "naming the provider");
    assert.equal(warning[3], "The stored expiry is not in the form the site writes", "and the last failure's reason");
    assert.match(String(warning[0]), /resumes it at the next Chrome launch\.$/, "and saying when the renewal resumes");
  });

  test("a launch, a sign-in and a renewal each reset the run of transient failures", async () => {

    // A launch's arm and a run of failures up to the bound use the run up; a second launch resets it, so a fresh run up to the bound still re-arms.
    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "a run of failures up to the bound re-arms");

    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after a launch, a fresh run up to the bound still re-arms");

    // A sign-in resets it the same way.
    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after a sign-in, a fresh run up to the bound still re-arms");

    // A renewal ends the run as well: after one renewing cycle, a fresh run up to the bound still re-arms, and the failure past it then leaves the slot.
    const firesAt = nextFire();
    const baseline = firesAt + 200000;

    expiryAnswers = [ baseline, baseline, firesAt + HOLD_CADENCE_MS + 1800000 ];
    fallbackAnswer = baseline;

    await fireArmed();
    await step(HOLD_CADENCE_MS);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after a renewal, a fresh run up to the bound still re-arms");
    assert.equal(await failCycles(1), false, "and the failure past the bound leaves the slot");
  });

  test("a current session ends the run of transient failures", async () => {

    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "precondition: a run of failures up to the bound re-arms");

    // The next cycle finds the session far from its expiry, so the page closes at once.
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after a current session, a fresh run up to the bound still re-arms");
    assert.equal(await failCycles(1), false, "and the failure past the bound leaves the slot");
  });

  test("a re-arm honored at a run's end resets the run of transient failures, even when that run failed too", async () => {

    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "precondition: a run of failures up to the bound re-arms");

    // The next cycle holds its page, a launch lands during the hold, and the hold's next read fails, so the run's end honors the launch.
    fallbackAnswer = nextFire() + 200000;

    await fireArmed();

    armSessionRenewal(deps);
    expiryAnswers = [UNREADABLE_EXPIRY];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the launch during the run re-armed it the re-arm delay out");
    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "after the honored re-arm, a fresh run up to the bound still re-arms");
    assert.equal(await failCycles(1), false, "and the failure past the bound leaves the slot");
  });

  test("a skip keeps the run of transient failures, so the failure after it past the bound leaves the slot", async () => {

    armSessionRenewal(deps);

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "precondition: a run of failures up to the bound re-arms");

    // A capture impairment stands at the next fire, so it skips and re-arms; the impairment then clears in place, with no launch.
    impairment = { reason: "The capture probe failed.", since: START };

    await fireArmed();

    assert.equal(acquisitions, MAX_TRANSIENT_REARMS, "the skip opened no page");
    assert.equal(clock.pending, 1, "and re-armed the provider");

    impairment = null;

    assert.equal(await failCycles(1), false, "the failure after the skip is past the bound, so it leaves the slot");
    assert.equal(acquisitions, MAX_TRANSIENT_REARMS + 1, "and its fire, after the clear, ran the cycle");
  });

  test("a skip for a provider not in use keeps the stored expiry and the run of transient failures", async (t) => {

    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    // A current session stores its expiry, and the next fire finds the provider not in use and skips.
    const stored = START + REARM_DELAY_MS + LEAD_MS + 600000;

    await launchAndFire([stored]);

    notInUse.add(PROVIDER.signIn.id);

    await fireArmed();

    assert.equal(acquisitions, 1, "the skip opened no page");

    // A launch's line is the one place the slot's stored expiry reads out. The launch also resets the run of transient failures, so the run is read after it.
    armSessionRenewal(deps);

    const launchLine = debug.mock.calls.findLast((call) => String(call.arguments[1]).includes("after a browser launch"))?.arguments ?? [];

    assert.equal(launchLine[4], "its stored expiry was last read as " + String(Math.round((stored - clock.now()) / 1000)) + "s away", "the skip kept the stored expiry");

    // A run of failures up to the bound, then a skip, so the failure after the skip is past the bound only when the skip kept the run.
    notInUse.clear();

    assert.ok(await failCycles(MAX_TRANSIENT_REARMS), "a run of failures up to the bound re-arms");

    notInUse.add(PROVIDER.signIn.id);

    await fireArmed();

    assert.equal(clock.pending, 1, "the skip re-armed the provider");

    notInUse.clear();

    assert.equal(await failCycles(1), false, "the failure after the skip is past the bound, so it leaves the slot");
    assert.equal(acquisitions, MAX_TRANSIENT_REARMS + 2, "and its fire, back in use, ran the cycle");
  });

  test("a launch or a sign-in during a run is honored a minute out once the run ends", async () => {

    // The page is held on an expiry inside the window, and a launch lands while it is held.
    const firstFire = START + REARM_DELAY_MS;
    const held = firstFire + 200000;
    const page = await launchAndOpen([], held);

    armSessionRenewal(deps);

    assert.equal(page.closed, false, "the launch left the running cycle's page held");
    assert.equal(acquisitions, 1, "and started no second cycle beside it");

    // The renewal lands, and the run's end honors the launch rather than arming at the new expiry.
    expiryAnswers = [firstFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "the renewal closed the page");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the launch during the run re-armed it the re-arm delay out");

    // The same holds for a sign-in on the provider's domain that ends during a run.
    const secondFire = nextFire();

    fallbackAnswer = secondFire + 200000;

    await fireArmed();

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    expiryAnswers = [secondFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the sign-in during the run re-armed it the re-arm delay out");
  });

  test("a sign-in during a run outranks a signed-out finding, and a launch during a run does not", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A sign-in ends while the page is held, and the page then reads no session: the page may have read before the sign-in landed, so the sign-in wins.
    const firstFire = START + REARM_DELAY_MS;

    await launchAndFire([], firstFire + 200000);

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    expiryAnswers = [null];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.pending, 1, "the sign-in during the run kept the provider armed");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the re-arm delay out");

    // A launch during the run proves nothing about a sign-in, so the same finding stops the slot.
    const secondFire = nextFire();

    fallbackAnswer = secondFire + 200000;

    await fireArmed();

    armSessionRenewal(deps);
    expiryAnswers = [null];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.pending, 0, "the launch during the run left the signed-out stop standing");
  });

  test("a launch after a sign-in during one run keeps the sign-in's re-arm, so a signed-out finding at the run's end still re-arms", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await launchAndFire([], START + REARM_DELAY_MS + 200000);

    // A sign-in ends while the page is held, a launch follows it in the same run, and the page then reads no session.
    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    armSessionRenewal(deps);
    expiryAnswers = [null];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.pending, 1, "the sign-in still outranks the finding, so the provider stays armed");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the re-arm delay out");
  });

  test("the stop aborts a running hold, closing its page at once, and leaves nothing armed", async () => {

    const page = await launchAndOpen([], START + REARM_DELAY_MS + 200000);

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, false, "precondition: the page is held");

    stopSessionRenewal();

    assert.equal(page.closed, true, "the stop closed the held page synchronously, through the helper's close-on-abort");

    await settle(SETTLE_TURNS);

    assert.equal(clock.pending, 0, "the aborted hold armed nothing");

    await step(REARM_DELAY_MS);

    assert.equal(acquisitions, 1, "and no cycle followed it");
  });
});

describe("session renewal - the confirmed login", () => {

  // A day on the health store's clock.
  const DAY_MS = 24 * 60 * 60 * 1000;

  /**
   * Collects every health event the store emits for the rest of the row, and unsubscribes when the row ends.
   * @param t - The row's test context.
   * @returns The events, in the order the store emitted them.
   */
  function collectHealthEvents(t: TestContext): HealthEvent[] {

    const events: HealthEvent[] = [];

    t.after(subscribeToHealth((event) => {

      events.push(event);
    }));

    return events;
  }

  test("a renewal records a confirmed login on the provider's sign-in with its health event, and none on the renewal page's own site", async (t) => {

    // The renewal page sits on a domain of its own here, so the row tells the provider's sign-in, the one a signed-out finding marks, from the page's site.
    const elsewhere: SessionRenewalProvider = { ...PROVIDER, signIn: { ...PROVIDER.signIn, renewal: { ...PROVIDER.signIn.renewal,
      url: "https://www.stub-renewal-home.test/home" } } };
    const events = collectHealthEvents(t);

    deps = { ...deps, getSessionRenewalProviders: (): SessionRenewalProvider[] => [elsewhere] };

    const firesAt = START + REARM_DELAY_MS;
    const baseline = firesAt + 200000;
    const page = await launchAndOpen([ baseline, baseline, firesAt + HOLD_CADENCE_MS + 1800000 ], baseline);

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "precondition: the renewal landed and the run ended");
    assert.deepEqual(getSignInState(SUBJECT), { status: "verified", timestamp: START },
      "the provider's sign-in reads as a confirmed login, stamped on the store's clock");
    assert.deepEqual(events, [{ channelKey: "", status: "success", subject: SUBJECT, timestamp: START }], "with the one health event a confirmed login emits");
    assert.equal(getSignInState({ domain: "stub-renewal-home.test", kind: "site" }), null, "and the renewal page's own site reads no login state");
  });

  test("a current session records a confirmed login on the provider's sign-in as well", async () => {

    // The session reads far from its expiry, so the page closes at once with no renewal.
    const page = await launchAndOpen([START + REARM_DELAY_MS + LEAD_MS + 600000]);

    assert.equal(page.reads, 1, "precondition: the page read the session current and closed");
    assert.equal(getSignInState(SUBJECT)?.status, "verified", "a current session reads as a confirmed login");
  });

  test("a renewal on a sign-in flagged as needing login clears the flag, and the login alert names the sign-in no more", async () => {

    markSignInNeedsLogin(SUBJECT);

    assert.deepEqual(getSubjectsNeedingLogin(), [SUBJECT], "precondition: the login alert names the provider's sign-in");

    const firesAt = START + REARM_DELAY_MS;
    const baseline = firesAt + 200000;

    await launchAndFire([ baseline, baseline, firesAt + HOLD_CADENCE_MS + 1800000 ], baseline);
    await step(HOLD_CADENCE_MS);

    assert.equal(getSignInState(SUBJECT)?.status, "verified", "the confirmed login overwrites the flag");
    assert.deepEqual(getSubjectsNeedingLogin(), [], "so the login alert, which lists the subjects needing login, names it no more");
  });

  test("a run a launch or a login end interrupted still records the confirmed login its page read", async (t) => {

    const events = collectHealthEvents(t);
    const confirmations = (): number => events.filter((event) => (event.subject !== null) && sameSignInSubject(event.subject, SUBJECT) &&
      (event.status === "success")).length;

    // The page is held on an expiry inside the window, a launch lands while it is held, and the renewal then lands.
    const firstFire = START + REARM_DELAY_MS;

    await launchAndFire([], firstFire + 200000);

    armSessionRenewal(deps);
    expiryAnswers = [firstFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "precondition: the run's end honored the launch's re-arm");
    assert.equal(confirmations(), 1, "and the renewal its page read was recorded");

    // The same holds for a login session on the provider's domain that ends during a run.
    const secondFire = nextFire();

    fallbackAnswer = secondFire + 200000;

    await fireArmed();

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    expiryAnswers = [secondFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "precondition: the run's end honored the login end's re-arm");
    assert.equal(confirmations(), 2, "and that renewal was recorded too");
  });

  test("a renewal and a current session each ask for one cookie carry once the page has closed", async () => {

    const firesAt = START + REARM_DELAY_MS;
    const baseline = firesAt + 200000;
    const page = await launchAndOpen([ baseline, baseline, firesAt + HOLD_CADENCE_MS + 1800000 ], baseline);

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "precondition: the renewal landed and the run ended");
    assert.equal(carryRequests, 1, "the renewal asked for one carry");

    // The next cycle's first read lies further out than the lead, so the session reads current and the page closes at once.
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(nthOf(pageRecords, pageRecords.length - 1, "the current cycle's page").closed, true, "precondition: the current cycle's page closed");
    assert.equal(carryRequests, 2, "the current session asked for one carry more");
  });

  test("a transient failure and a signed-out finding ask for no cookie carry", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await launchAndFire([], UNREADABLE_EXPIRY);

    assert.equal(carryRequests, 0, "a transient failure asks for no carry");

    fallbackAnswer = null;

    await fireArmed();

    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "precondition: the second cycle read the session signed out");
    assert.equal(carryRequests, 0, "and a signed-out finding asks for none");
  });

  test("a transient failure and a signed-out finding record no confirmed login", async (t) => {

    t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    const events = collectHealthEvents(t);

    // Every read of the first cycle throws, a failure a later cycle can get past.
    await launchAndFire([], UNREADABLE_EXPIRY);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "precondition: the transient failure re-armed the provider");
    assert.equal(getSignInState(SUBJECT), null, "a transient failure records no login state");

    // The next cycle's page reads no session on the provider's own site.
    fallbackAnswer = null;

    await fireArmed();

    assert.equal(getSignInState(SUBJECT)?.status, "needsLogin", "a signed-out finding records only the flag");
    assert.deepEqual(events.map((event) => event.status), ["needsLogin"], "and neither cycle emitted a confirmed login");
  });

  test("with nothing picked, a renewal finding the login live a day before an older mark expires keeps the provider in use a day past that expiry", async (t) => {

    const originalEnabled = getServiceOrder();

    setServiceOrder([]);
    t.after(() => {

      setServiceOrder(originalEnabled);
    });

    // The real in-use rule, so the gate reads the health store's marks and their age. The store keeps its own clock, so the row moves it across the days while the
    // scheduler's fires step on theirs.
    deps = { ...deps, isSignInInUse };

    // The older mark, a tune or a guide read on the provider's domain, ages to a day short of its expiry before the renewal finds the login live.
    markSignInVerified(SUBJECT);
    healthClock.advance(HEALTH_TTL - DAY_MS);

    await launchAndFire([START + REARM_DELAY_MS + LEAD_MS + 600000]);

    assert.equal(acquisitions, 1, "a day before the older mark expires the provider is in use, so its renewal ran");

    // A day past the older mark's expiry, where that mark on its own would leave the provider out of use.
    healthClock.advance(2 * DAY_MS);

    assert.equal(isSignInInUse(PROVIDER.signIn), true, "the renewal's own mark keeps the provider in use");

    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 2, "and its renewal keeps running");
  });
});

/* The logged-out warning states how far past or short of the stored expiry the page loaded, from the stored expiry the page read or, when it held none, from
 * the one the slot kept from an earlier cycle, a lapsed hold's reading among them. With neither known it states the finding alone, which the lifecycle table's
 * row for a page that reads no session holds to its whole line. The slot keeps no expiry after a skip at a fire that finds a login session on screen, a stream
 * on the provider or another page of its site held, whichever gate skipped, or after a login on the site ends, so the warning that follows states the finding
 * alone.
 */
describe("session renewal - the logged-out warning", () => {

  // The stored expiry a current session leaves the slot, read by the launch's first cycle far enough out that its page closes at once.
  const KEPT = START + REARM_DELAY_MS + LEAD_MS + 600000;

  test("a hold that lapses past the expiry its page held states how far past that expiry the page loaded", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const pastMs = 5000;

    await launchAndFire([], START + REARM_DELAY_MS - pastMs);
    await advanceThroughSchedule(clock, FULL_HOLD);

    assert.equal(warn.mock.calls.length, 1, "precondition: the lapse past the expiry warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its stored session expired without a renewal on www.stub-renewal.test, and the " +
      "page loaded " + String(pastMs / 1000) + "s past the stored expiry last read"), "the warning states the page loaded past the expiry it held");
  });

  test("a page that drops its session during the hold states how far short of the expiry it held the page loaded, over the one the slot kept", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const shortMs = 100000;

    // A current session leaves the slot its expiry, and the next cycle's page holds a nearer one, inside the window, and then reads no session.
    await launchAndFire([KEPT]);

    expiryAnswers = [ nextFire() + shortMs, null ];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test, and the page loaded " +
      String(shortMs / 1000) + "s short of the stored expiry last read"), "the warning reads the expiry the page held rather than the slot's");
  });

  test("a page that holds no session states how far short of the expiry the slot kept the page loaded", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A current session leaves the slot its expiry, and the next cycle, armed the lead ahead of that expiry, opens a page that holds no session.
    await launchAndFire([KEPT]);

    expiryAnswers = [null];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test, and the page loaded " +
      String(LEAD_MS / 1000) + "s short of the stored expiry last read"), "the warning reads the expiry the slot kept");
  });

  test("a page that holds no session after the time of day stepped past the expiry the slot kept states how far past it the page loaded", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const pastMs = 60000;

    // The time of day steps past the kept expiry before the next cycle fires, as across a sleep, and the cycle's deadline, on the monotonic timeline, stays put.
    await launchAndFire([KEPT]);

    clock.stepWall(LEAD_MS + pastMs);
    expiryAnswers = [null];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test, and the page loaded " +
      String(pastMs / 1000) + "s past the stored expiry last read"), "the warning reads the page's load past the expiry the slot kept");
  });

  test("a retry after a hold that ran out whose page holds no session states how far short of the expiry the lapsed page read it loaded, over the slot's", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A current session leaves the slot its expiry, and the next cycle's page holds a nearer one, inside the window, that never moves, so its hold runs out.
    await launchAndFire([KEPT]);

    const lapsedRead = nextFire() + 200000;

    fallbackAnswer = lapsedRead;

    assert.deepEqual(await lapseCycles(1), [LAPSE_REARM_DELAY_MS], "precondition: the hold ran out and armed the lapse's retry");

    // The retry's page holds no session.
    const retryLoad = nextFire();

    expiryAnswers = [null];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 2, "precondition: the lapse and the finding each warned once");
    assert.equal(rendered(warn.mock.calls[1]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test, and the page loaded " +
      String((lapsedRead - retryLoad) / 1000) + "s short of the stored expiry last read"), "the warning reads the expiry the lapsed page read rather than the slot's");
  });

  /* A page of the provider's site other than the renewal's own can move the stored expiry, so a skip at a fire that finds a login session on screen, a stream on
   * the provider or another page of its site held keeps none. The impaired browser's case skips at the impairment gate, which runs ahead of the stream gate,
   * while a stream is on the provider. Each case leaves the slot a current session's expiry, skips one fire, and clears what skipped it before the launch the
   * row reads.
   */
  const providerStream = (): StreamRegistryEntry => makeRegistryEntry({ page: {} as unknown as Page, url: "https://www." + DOMAIN + "/watch/guide/" });
  const skipCases = [
    { name: "a stream on the provider", skip: (): void => { streams = [providerStream()]; } },
    { name: "another page of its site held through the helper", skip: (): void => { heldSlugs.add(PROVIDER.slug); } },
    { name: "a login session on screen", skip: (): void => { loginActive = true; } },
    { name: "an impaired browser with a stream on the provider", skip: (): void => {

      impairment = { reason: "The capture probe failed.", since: START };
      streams = [providerStream()];
    } }
  ];

  for(const { name, skip } of skipCases) {

    test("after a skip at a fire that finds " + name + ", a launch keeps no stored expiry and a page that holds no session states no standing", async (t) => {

      const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
      const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

      await launchAndFire([KEPT]);

      skip();

      await fireArmed();

      assert.equal(acquisitions, 1, "precondition: the fire skipped, opening no page");

      heldSlugs.clear();
      impairment = null;
      loginActive = false;
      streams = [];

      armSessionRenewal(deps);

      const launchLine = debug.mock.calls.findLast((call) => String(call.arguments[1]).includes("after a browser launch"))?.arguments ?? [];

      assert.equal(launchLine[4], "it keeps no stored expiry", "the launch's line reads that the slot keeps no stored expiry");

      expiryAnswers = [null];

      await fireArmed();

      assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
      assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test"),
        "the warning states the finding alone, with no standing");
    });
  }

  test("after a login on the provider's site ends while its slot is armed, a page that holds no session states no standing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A current session leaves the slot its expiry, and the login's end arms the slot afresh.
    await launchAndFire([KEPT]);

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    expiryAnswers = [null];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test"),
      "the warning states the finding alone, with no standing");
  });

  test("after a login on the provider's site ends during a run that renews the session, a page that holds no session states no standing", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    // A current session leaves the slot its expiry, the next cycle's page is held inside the window, a login ends meanwhile, and the renewal then lands.
    await launchAndFire([KEPT]);

    const firesAt = nextFire();

    fallbackAnswer = firesAt + 200000;

    await fireArmed();

    resumeSessionRenewal("https://secure." + DOMAIN + "/sign-in", deps);
    expiryAnswers = [firesAt + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "precondition: the run's end honored the login end's re-arm");

    expiryAnswers = [null];

    await fireArmed();

    assert.equal(warn.mock.calls.length, 1, "precondition: the finding warned once");
    assert.equal(rendered(warn.mock.calls[0]?.arguments ?? []), loggedOutLine("its page held no session on www.stub-renewal.test"),
      "the warning states the finding alone, with no standing, over the expiry the renewal read");
  });
});

/* The wait beside a held page, heldPageWaitMs, bounds how long a channel browse or a login check waits for another page of a service to close, and a session
 * renewal's page is the longest such page: its load runs up to the document load's ceiling, and its hold runs the provider's declared hold after that. The row
 * holds a real renewal page to each declaring provider's hold on its worst ordinary path, a load a moment short of its ceiling and a hold that runs out, and
 * waits on the provider's notice for the bound from the moment the page opens.
 */
describe("session renewal - the wait beside its page", () => {

  // The members of the page double the wrapper reaches.
  interface PageCore {

    close: () => Promise<void>;
    goto: (url: string, options: unknown) => Promise<void>;
    on: (event: string) => void;
  }

  /**
   * Opens one renewal page of the stand-in provider held to the hold given, whose load runs to a moment short of the document load's ceiling and whose hold
   * then runs out, and waits heldPageWaitMs on the provider's notice from the helper's browser acquisition, which the helper reaches in the turn it takes the
   * page's hold. The page's goto tells the shared load that a main-frame navigation has started, so its page wait reads the page as loading and its stall
   * window stands down, as it does on a slow real load. The clock steps one deadline at a time, so every timer fires at its own deadline, until the wait has
   * answered and the page has closed, so a wait that runs out first still lets the row read the page's whole load and hold.
   * @param holdMs - The hold the renewal declares.
   * @returns The wait's answer, and the load's and the close's times from the page's open.
   */
  async function waitBesideLapsingPage(holdMs: number): Promise<{ closedMs: Nullable<number>; loadedMs: Nullable<number>; noticed: Nullable<boolean> }> {

    const provider: SessionRenewalProvider = { ...PROVIDER, signIn: { ...PROVIDER.signIn, renewal: { ...PROVIDER.signIn.renewal, holdMs } } };
    const timeline: { closedAt: Nullable<number>; loadedAt: Nullable<number>; noticed: Nullable<boolean>; openedAt: Nullable<number> } =
      { closedAt: null, loadedAt: null, noticed: null, openedAt: null };

    deps = {

      ...deps,
      createDiscoveryPage: async (): Promise<Page> => {

        const inner = makeRenewalPage() as unknown as PageCore;
        const frame = {};
        const requestListeners: ((request: unknown) => void)[] = [];

        return {

          ...inner,
          close: async (): Promise<void> => {

            timeline.closedAt ??= clock.monotonic();

            await inner.close();
          },
          goto: async (url: string, options: unknown): Promise<void> => {

            for(const listener of requestListeners) {

              listener({ frame: (): unknown => frame, isNavigationRequest: (): boolean => true, url: (): string => url });
            }

            await clock.delay(DOCUMENT_LOAD_CEILING_MS - 1);
            await inner.goto(url, options);

            timeline.loadedAt = clock.monotonic();
          },
          mainFrame: (): unknown => frame,
          on: (event: string, listener: (request: unknown) => void): void => {

            inner.on(event);

            if(event === "request") {

              requestListeners.push(listener);
            }
          }
        } as unknown as Page;
      },
      getCurrentBrowser: async (): Promise<Browser> => {

        timeline.openedAt = clock.monotonic();

        void awaitBackgroundPageNotice(provider.signIn.id, { clock, signal: new AbortController().signal, timeoutMs: heldPageWaitMs() }).then((answer) => {

          timeline.noticed = answer;
        });

        return {} as unknown as Browser;
      },
      getSessionRenewalProviders: (): SessionRenewalProvider[] => [provider]
    };

    armSessionRenewal(deps);

    // The stored expiry stands inside the window, ahead of the hold's end, and never moves.
    fallbackAnswer = nextFire() + 200000;

    while(((timeline.noticed === null) || (timeline.closedAt === null)) && clock.advanceToNext()) {

      // eslint-disable-next-line no-await-in-loop -- Each deadline's continuations run before the next deadline is stepped to.
      await settle(SETTLE_TURNS);
    }

    // The lapse armed its retry, which the next provider's page must not meet.
    stopSessionRenewal();

    const { closedAt, loadedAt, noticed, openedAt } = timeline;

    return { closedMs: ((closedAt === null) || (openedAt === null)) ? null : (closedAt - openedAt),
      loadedMs: ((loadedAt === null) || (openedAt === null)) ? null : (loadedAt - openedAt), noticed };
  }

  test("for every declaring provider's hold, a renewal page whose load runs a moment short of its ceiling and whose hold runs out closes inside the wait", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const declaring = getSessionRenewalProviders();

    assert.ok(declaring.length > 0, "precondition: a provider declares a renewal, so the row holds the wait to a real hold");

    for(const { signIn } of declaring) {

      const { holdMs } = signIn.renewal;

      warn.mock.resetCalls();

      // eslint-disable-next-line no-await-in-loop -- Each provider's page runs to its close before the next one opens.
      const { closedMs, loadedMs, noticed } = await waitBesideLapsingPage(holdMs);

      assert.equal(loadedMs, DOCUMENT_LOAD_CEILING_MS - 1, "precondition: the " + signIn.name + " hold's page loaded a moment short of the load's ceiling");
      assert.ok(warn.mock.calls.some((call) => String(call.arguments[0]).includes("did not renew its session within")),
        "precondition: and its hold ran out with the stored expiry ahead");
      assert.equal(closedMs, (DOCUMENT_LOAD_CEILING_MS - 1) + holdMs, "precondition: and it closed at its load plus the " + signIn.name + " hold");
      assert.equal(noticed, true, "the wait beside the page held to the " + signIn.name + " hold was told of its close before the wait ran out");
    }
  });
});

describe("defaultSessionRenewalDeps", () => {

  test("every default port is the function its own module exports, and the clock is the system clock", () => {

    assert.deepEqual(defaultSessionRenewalDeps, {

      clock: systemClock,
      createDiscoveryPage,
      emulateLayoutSurface,
      getAllStreams,
      getCaptureImpairment,
      getCurrentBrowser,
      getProviderForDomain,
      getSessionRenewalProviders,
      isBackgroundPageHeld,
      isBrowserConnected,
      isGracefulShutdown,
      isLoginModeActive,
      isSignInInUse,
      registerManagedPage,
      requestCookieCarry,
      startOverlayHandling,
      syncWindowVisibility,
      unregisterManagedPage
    }, "each port is its module's own function, so the scheduler reads the real gates and opens its pages through the real helper's collaborators");
  });
});
