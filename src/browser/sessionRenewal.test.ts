/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sessionRenewal.test.ts: Unit tests for the provider session renewal scheduler in sessionRenewal.ts. A cycle opens a page through the shared page helper, which
 * would launch a real Chrome; the scheduler takes the helper's members and every gate it reads as an injected SessionRenewalDeps parameter, so the rows substitute
 * stubs at that boundary and never drive a browser. The helper itself is real, so a cycle's page is muted, registered, loaded and closed exactly as production
 * does it, and the page double records each of those steps. The health store is real and established on a clock of its own, so the signed-out rows read the mark
 * through getDomainAuthState, and the blocked-page classifier is real, answering from the stub page's landed URL and its probes.
 *
 * Every timer the scheduler arms, the poll's cadence and each read's bound among them, runs on one TestClock, so a row drives a cycle by advancing it: the armed
 * cycle fires inside the advance, the page loads, and the hold's poll waits on the clock's cadence between reads. The page double answers each expiry read from a
 * queue the row writes, falling back to one standing answer, so a row states exactly what the renewal page reported at each read.
 *
 * The describes split the lifecycle table, one row per boundary, from the hold's own rules: the baseline and the hold's ceiling, the renewal's re-arm and its
 * clamp, the bound on transient failures with its warning and its resets, the re-arm a launch or a sign-in asks for during a run, and the stop.
 */
import type { Browser, Page } from "puppeteer-core";
import { LOG, getStreamId, runWithStreamContext } from "../utils/index.ts";
import { TestClock, advanceThroughSchedule, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { armSessionRenewal, defaultSessionRenewalDeps, resumeSessionRenewal, stopSessionRenewal } from "./sessionRenewal.ts";
import { createDiscoveryPage, emulateLayoutSurface, getCaptureImpairment, getCurrentBrowser, isBrowserConnected, isGracefulShutdown, registerManagedPage,
  syncWindowVisibility, unregisterManagedPage } from "./index.ts";
import { getDomainAuthState, markDomainAuthRequired } from "../config/health.ts";
import { getProvidersForDomain, getSessionRenewalProviders } from "./channelSelection.ts";
import type { CaptureImpairment } from "./browserSupervisor.ts";
import type { Nullable } from "../types/index.ts";
import type { SessionRenewalDeps } from "./sessionRenewal.ts";
import type { SessionRenewalProvider } from "./channelSelection.ts";
import type { StreamRegistryEntry } from "../streaming/registry.ts";
import assert from "node:assert/strict";
import { getAllStreams } from "../streaming/registry.ts";
import { isLoginModeActive } from "./login.ts";
import { isProviderPageHeld } from "./precaching.ts";
import { isServiceTagEnabled } from "../config/services.ts";
import { makeRegistryEntry } from "../streaming/registry.helpers.ts";
import { nthOf } from "../testing.helpers.ts";
import { startOverlayHandling } from "./consent.ts";
import { systemClock } from "homebridge-plugin-utils";
import { useHealthStoreOnClock } from "../config/health.helpers.ts";

// The instant every row's clock starts at, so the stored expiries the rows state read as epoch instants the scheduler compares against its clock.
const START = 1700000000000;

/* The scheduler's own timings, mirroring the module-private constants in sessionRenewal.ts: the re-arm delay, the bounds a re-arm computed from an expiry is
 * clamped to, the hold's read cadence, and the most transient failures in a row that re-arm. The module keeps them to itself, so the rows name the same values
 * and go red against a schedule that moves without them.
 */
const REARM_DELAY_MS = 60000;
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
const PROVIDER = {

  authWallIndicators: { hosts: ["auth." + DOMAIN] },
  guideUrl: "https://www." + DOMAIN + "/guide",
  label: "Stub Renewal",
  sessionRenewal: { holdMs: HOLD_MS, leadMs: LEAD_MS, readExpiry: (): Nullable<number> => null, url: RENEWAL_URL },
  slug: "stub-renewal",
  strategy: {}
} as unknown as SessionRenewalProvider;

// What one expiry read answers: a stored expiry, no session, or a read that throws.
type ExpiryAnswer = Error | Nullable<number>;

// What a renewal page double recorded: its operations in order, how many expiry reads it answered, and whether it has closed.
interface PageRecord {

  closed: boolean;
  events: string[];
  reads: number;
}

// The mutable state the stubs read, so a row shapes each gate and each page by assignment. Every row starts from the state the shared beforeEach writes.
let acquisitions = 0;
let browserConnected = true;
let clock = new TestClock(START);
let deps: SessionRenewalDeps;
let expiryAnswers: ExpiryAnswer[] = [];
let fallbackAnswer: ExpiryAnswer = null;
let filteredOut = new Set<string>();
let heldSlugs = new Set<string>();
let impairment: Nullable<CaptureImpairment> = null;
let landedUrl = RENEWAL_URL;
let loginActive = false;
let overlayPolls = 0;
let pageRecords: PageRecord[] = [];
let registrations: { inFlight?: boolean }[] = [];
let shuttingDown = false;
let streams: StreamRegistryEntry[] = [];

// The teardown for the health store establishment each row holds.
let disposeHealthStore: () => Promise<void>;

/* Builds a renewal page double. An evaluate handed no argument is an expiry read, answered from the row's queue and then from its standing answer; an evaluate
 * handed one is a probe of the blocked-page classifier, routed on its shape the way the precaching rows route it - a string array is the consent banner probe,
 * an object carrying maxDepth is the sign-in container collector, and anything else is the embed-gate probe - each answering that nothing is there. The page
 * reports the landed URL the row set, so a row decides which host the renewal page ended up on.
 */
function makeRenewalPage(): Page {

  const record: PageRecord = { closed: false, events: [], reads: 0 };

  pageRecords.push(record);

  return {

    $: async (): Promise<unknown> => null,
    close: async (): Promise<void> => {

      record.closed = true;
      record.events.push("close");
    },
    evaluate: async (_fn: unknown, arg?: unknown): Promise<unknown> => {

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
    goto: async (url: string, options: { waitUntil?: unknown }): Promise<void> => { record.events.push("goto:" + url + ":" + String(options.waitUntil)); },
    isClosed: (): boolean => record.closed,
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
    getProvidersForDomain: (domain: string): SessionRenewalProvider[] => ((domain === DOMAIN) ? [PROVIDER] : []),
    getSessionRenewalProviders: (): SessionRenewalProvider[] => [PROVIDER],
    isBrowserConnected: (): boolean => browserConnected,
    isGracefulShutdown: (): boolean => shuttingDown,
    isLoginModeActive: (): boolean => loginActive,
    isProviderPageHeld: (slug: string): boolean => heldSlugs.has(slug),
    isServiceTagEnabled: (slug: string): boolean => !filteredOut.has(slug),
    registerManagedPage: (_page: Page, options?: { inFlight?: boolean }): void => {

      registrations.push(options ?? {});
    },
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
 * The deadline a timer armed a delay from now would carry, for comparing against the clock's next deadline.
 * @param delayMs - The delay.
 * @returns The deadline.
 */
function dueIn(delayMs: number): number {

  return clock.now() + delayMs;
}

/**
 * The deadline of the cycle that stands armed, read off the clock.
 * @returns The deadline.
 */
function nextFire(): number {

  const deadline = clock.nextDeadline;

  assert.ok(deadline !== null, "a cycle stood armed");

  return deadline;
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

beforeEach(async () => {

  acquisitions = 0;
  browserConnected = true;
  clock = new TestClock(START);
  deps = makeDeps(clock);
  expiryAnswers = [];
  fallbackAnswer = null;
  filteredOut = new Set<string>();
  heldSlugs = new Set<string>();
  impairment = null;
  landedUrl = RENEWAL_URL;
  loginActive = false;
  overlayPolls = 0;
  pageRecords = [];
  registrations = [];
  shuttingDown = false;
  streams = [];

  // The health store's flush debounce arms on the clock this establishment supplies, which is separate from the scheduler's, so the marks a signed-out row makes
  // arm nothing on the ledger the rows read and write nothing to a real data directory.
  disposeHealthStore = await useHealthStoreOnClock(new TestClock(START));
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

  test("a provider outside the service filter skips the cycle and re-arms it a minute out, and the filter is read again at the next fire", async () => {

    filteredOut.add(PROVIDER.slug);

    await launchAndFire([]);

    assert.equal(acquisitions, 0, "a filtered-out provider opens no page");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and is re-armed the re-arm delay out");

    filteredOut.clear();
    expiryAnswers = [nextFire() + LEAD_MS + 600000];

    await fireArmed();

    assert.equal(acquisitions, 1, "re-enabled, the provider's next fire runs its cycle");
  });

  test("a renewal page that reads no session marks the provider's domain as needing sign-in, warns once, and stays stopped past a later launch", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    await launchAndFire([null]);

    assert.equal(getDomainAuthState(DOMAIN)?.status, "needsLogin", "the provider's domain reads as needing sign-in");
    assert.equal(warn.mock.calls.length, 1, "one warning");

    const warning = warn.mock.calls[0]?.arguments ?? [];

    assert.equal(warning[1], "Stub Renewal", "naming the provider");
    assert.match(String(warning[0]), /Sign in from the channel table's login icon\./, "and pointing to the login icon");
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
    assert.equal(getDomainAuthState(DOMAIN)?.status, "needsLogin", "the lapse past the expiry reads as signed out and marks the domain");
    assert.equal(clock.pending, 0, "and the slot stopped");
  });

  test("a domain already flagged as needing sign-in is logged at debug rather than warned again", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    markDomainAuthRequired(DOMAIN);

    await launchAndFire([null]);

    assert.equal(warn.mock.calls.length, 0, "no second warning for a domain already flagged");
    assert.ok(debug.mock.calls.some((call) => (call.arguments[0] === "browser:session") && String(call.arguments[1]).includes("already reads as needing sign-in")),
      "the finding is logged at debug instead");
    assert.equal(clock.pending, 0, "and the slot stopped all the same");
  });

  test("a landing on an unrelated host is a transient failure, and one on the authentication wall marks the domain, warns once and stops the slot", async (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });

    // The reason each transient failure carried, read from the debug line the scheduler logs as it re-arms the failed cycle.
    const failureReasons = (): string[] => debug.mock.calls.filter((call) => String(call.arguments[1]).includes("session renewal failed (%s)"))
      .map((call) => String(call.arguments[3]));

    // A host the provider's indicators do not name, with nothing on it the classifier recognizes, read its own storage rather than the provider's.
    landedUrl = "https://www.elsewhere.test/maintenance";

    await launchAndFire([null]);

    assert.equal(getDomainAuthState(DOMAIN), null, "a read of no session on an unrelated host marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "it re-arms the re-arm delay out, as a transient failure does");
    assert.match(nthOf(failureReasons(), 0, "the failure's logged reason"), /www\.elsewhere\.test/, "and the reason it logs names the host the page landed on");

    // A hold that lapses with the stored expiry behind now is another way a cycle finds a session gone, and on the same host it is a transient failure too.
    fallbackAnswer = nextFire() - 5000;

    await fireArmed();
    await advanceThroughSchedule(clock, FULL_HOLD);

    assert.equal(getDomainAuthState(DOMAIN), null, "an expired lapse on an unrelated host marks nothing");
    assert.equal(warn.mock.calls.length, 0, "and warns nothing");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "and re-arms the re-arm delay out");
    assert.match(nthOf(failureReasons(), 1, "the second failure's logged reason"), /www\.elsewhere\.test/, "and the reason it logs names that host too");

    // The provider's sign-in host is its authentication wall, so the same finding there marks the domain, warns once and stops the slot.
    landedUrl = "https://auth." + DOMAIN + "/login";
    expiryAnswers = [null];

    await fireArmed();

    assert.equal(getDomainAuthState(DOMAIN)?.status, "needsLogin", "a landing on the authentication wall marks the domain");
    assert.equal(warn.mock.calls.length, 1, "warns once");
    assert.equal(clock.pending, 0, "and stops the slot");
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

  test("a shutdown that begins during a hold settles the run to nothing armed, before the exit sequence's stop runs", async () => {

    // The page is held on an expiry inside the window, the shutdown begins with no stop run yet, and the renewal then lands, so the run's own settle reads it.
    const firstFire = START + REARM_DELAY_MS;
    const page = await launchAndOpen([], firstFire + 200000);

    shuttingDown = true;
    expiryAnswers = [firstFire + HOLD_CADENCE_MS + 1800000];

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "the renewal landed and the run ended");
    assert.equal(clock.pending, 0, "and the shutdown it settled under armed nothing");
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

    assert.deepEqual(page.events, [ "mute", "goto:" + RENEWAL_URL + ":domcontentloaded", "close" ],
      "the page was muted, loaded at the renewal URL to its document load, and closed once the renewal landed");
    assert.deepEqual(registrations, [{ inFlight: true }], "the helper held the page against the stale-page sweep");
    assert.equal(overlayPolls, 0, "no overlay poll ran over a page whose work reads only its storage");
    assert.equal(clock.pending, 1, "the next cycle is armed");
    assert.equal(clock.nextDeadline, renewed - LEAD_MS, "at the new expiry less the lead");
  });

  test("a baseline further out than the lead closes the page at once and re-arms at the baseline less the lead", async () => {

    // A launch's first cycle usually lands long before the renewal window, and the site would not renew from this page yet.
    const baseline = START + REARM_DELAY_MS + LEAD_MS + 600000;
    const page = await launchAndOpen([baseline]);

    assert.equal(page.reads, 1, "the page was read once, for its baseline, and never polled");
    assert.equal(page.closed, true, "and closed at once");
    assert.equal(clock.nextDeadline, baseline - LEAD_MS, "the next cycle is armed at the baseline less the lead");
  });

  test("a hold that lapses with the stored expiry still ahead is a transient failure, and the page stays open no longer than the hold", async () => {

    const ahead = START + REARM_DELAY_MS + 200000;
    const page = await launchAndOpen([], ahead);

    await advanceThroughSchedule(clock, FULL_HOLD.slice(1));

    assert.equal(page.closed, false, "the page is still held one cadence short of the hold");

    await step(HOLD_CADENCE_MS);

    assert.equal(page.closed, true, "and closed once the hold ran out");
    assert.equal(getDomainAuthState(DOMAIN), null, "an expiry still ahead is no sign-out");
    assert.equal(clock.nextDeadline, dueIn(REARM_DELAY_MS), "the failure re-arms the re-arm delay out");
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
      goto: (url: string, options: { waitUntil?: unknown }) => Promise<void>;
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
          goto: async (url: string, options: { waitUntil?: unknown }): Promise<void> => {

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
    assert.match(String(warning[0]), /resumes it at the next browser launch\.$/, "and saying when the renewal resumes");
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

describe("defaultSessionRenewalDeps", () => {

  test("every default port is the function its own module exports, and the clock is the system clock", () => {

    assert.deepEqual(defaultSessionRenewalDeps, {

      clock: systemClock,
      createDiscoveryPage,
      emulateLayoutSurface,
      getAllStreams,
      getCaptureImpairment,
      getCurrentBrowser,
      getProvidersForDomain,
      getSessionRenewalProviders,
      isBrowserConnected,
      isGracefulShutdown,
      isLoginModeActive,
      isProviderPageHeld,
      isServiceTagEnabled,
      registerManagedPage,
      startOverlayHandling,
      syncWindowVisibility,
      unregisterManagedPage
    }, "each port is its module's own function, so the scheduler reads the real gates and opens its pages through the real helper's collaborators");
  });
});
