/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * backgroundPage.test.ts: The withBackgroundPage rows read the shared page helper beneath the guide walk: its record of the holders it holds pages for, taken before the
 * browser acquisition and given back on every exit, the notice a release or a background read gives, the waits on that notice, a background read's join and its
 * settlement, the signal it hands the page creator, and the load and overlay options a caller other than the walk sets.
 */

import type { Browser, Page } from "puppeteer-core";
import { DOCUMENT_LOAD_CEILING_MS, NAVIGATION_RELEASE_MARGIN_MS } from "../page/navigation.ts";
import type { DiscoveredChannel, GuideLineup, Nullable, ProviderModule } from "../../types/index.ts";
import { EvaluateTimeoutError, LOG } from "../../utils/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { awaitBackgroundPageNotice, hasBackgroundPageWaiters, isBackgroundPageHeld, withBackgroundPage } from "./backgroundPage.ts";
import { beforeEach, describe, test } from "node:test";
import { joinBackgroundRead, precacheService } from "./lineup/guideRead.ts";
import type { PrecachingDeps } from "./precachingDeps.ts";
import assert from "node:assert/strict";
import { defaultPrecachingDeps } from "./precachingDeps.ts";
import { getEventListeners } from "node:events";
import { makeSignIn } from "../../providers/registry.helpers.ts";
import { withProviderGuidePage } from "./lineup/guideWalk.ts";

/* The shared page helper's own surface: the record of the holders it holds pages for, which work reads before it opens a page of a provider beside one already
 * open or opening, the notice a release or a background read gives the requests waiting on it, and the options a caller other than the guide walk sets. Every
 * page operation writes one shared record, and the record of held pages is read from inside those operations, so the rows observe when a page starts and stops
 * counting rather than inferring it from the session's settlement.
 */
describe("withBackgroundPage", () => {

  // The page operations a row's page recorded, and the overlay polls the session launched, reset per row.
  let events: string[] = [];
  let overlayPolls = 0;

  /**
   * Builds a page double that records each operation, and records at its close whether the slug given still reads as held. The shared load's listeners are
   * answered, and the events they listen for land in the list the row hands, apart from the operations.
   * @param slug - The slug whose held state the close records.
   * @param listenedFor - Where the events the page's listeners are registered for are recorded.
   * @returns The page double.
   */
  function makeHeldPage(slug: string, listenedFor: string[] = []): Page {

    return {

      close: async (): Promise<void> => { events.push("close:" + (isBackgroundPageHeld(slug) ? "held" : "free")); },
      evaluateOnNewDocument: async (): Promise<void> => { events.push("mute"); },
      goto: async (url: string, options: unknown): Promise<void> => { events.push("goto:" + url + ":" + JSON.stringify(options)); },
      isClosed: (): boolean => false,
      off: (): void => { /* Listener removal is not recorded. */ },
      on: (event: string): void => { listenedFor.push(event); }
    } as unknown as Page;
  }

  /**
   * Builds the page helper's dependency set over a page factory, every other member an inert stand-in unless the row hands its own.
   * @param nextPage - Answers the page each session opens, handed the options the session gave the page creator.
   * @param overrides - The members a row drives itself.
   * @returns The dependencies.
   */
  function makeHelperDeps(nextPage: () => Page | Promise<Page>, overrides: Partial<PrecachingDeps> = {}): PrecachingDeps {

    return {

      ...defaultPrecachingDeps,
      clock: new TestClock(),
      createDiscoveryPage: async (): Promise<Page> => nextPage(),
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { overlayPolls++; },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      ...overrides
    };
  }

  test("runs the overlay poll in the phase its option names, handing the poll its click gate, and runs none with no phase", async () => {

    const handed: unknown[] = [];
    const polled: (readonly [ string, boolean ])[] = [];

    // The session's gate records the page it is handed and answers false, so a poll whose gate answers false having handed it the helper's own page holds the
    // session's gate bound to that page.
    const mayClick = (page: Page): boolean => {

      handed.push(page);

      return false;
    };
    const deps = makeHelperDeps(() => makeHeldPage("held-overlay"), { startOverlayHandling: async (page, _profile, options): Promise<void> => {

      polled.push([ options.phase, (options.mayClick?.() === false) && (handed.at(-1) === page) ]);
    } });

    for(const overlay of [ "discovery", "tvEverywhereLogin", null ] as const) {

      // eslint-disable-next-line no-await-in-loop -- Each session runs to its close before the next opens.
      await withBackgroundPage({ holder: "held-overlay", mayClick, ...((overlay === null) ? {} : { overlay }), url: "https://www.held-overlay.test/home",
        waitUntil: null, work: async (): Promise<undefined> => undefined }, deps);
    }

    assert.deepEqual(polled, [ [ "discovery", true ], [ "tvEverywhereLogin", true ] ],
      "each phase named starts its poll with the session's click gate bound to the helper's page, and none starts none");
  });

  /**
   * Opens a session of a provider through the helper and holds it open until the row releases it.
   * @param slug - The provider's slug.
   * @param deps - The helper's dependencies.
   * @returns The release, and the session's settlement.
   */
  function holdSession(slug: string, deps: PrecachingDeps): { release: () => void; session: Promise<void> } {

    // eslint-disable-next-line @typescript-eslint/no-invalid-void-type -- Standard pattern for signal promises.
    const held = Promise.withResolvers<void>();
    const session = withBackgroundPage({ holder: slug, url: "https://www." + slug + ".test/home", waitUntil: null,
      work: async (): Promise<void> => held.promise }, deps);

    return { release: (): void => held.resolve(), session };
  }

  /**
   * Starts a wait on a provider's notice and records its answer once it settles, so a row reads whether the wait has ended without awaiting it, and a wait that
   * never ends fails the row rather than holding it open.
   * @param slug - The provider's slug.
   * @param options - The wait's clock, signal and bound; the bound defaults to an hour and the signal to one nobody aborts.
   * @param options.clock - The clock the bound runs on.
   * @param options.signal - The signal that ends the wait.
   * @param options.timeoutMs - The bound.
   * @returns The wait, and its answer once it has one.
   */
  function watchNotice(slug: string, { clock = new TestClock(), signal = new AbortController().signal, timeoutMs = 3600000 }: { clock?: TestClock;
    signal?: AbortSignal; timeoutMs?: number; } = {}): { answer: () => Nullable<boolean>; wait: Promise<boolean> } {

    let answer: Nullable<boolean> = null;

    const wait = awaitBackgroundPageNotice(slug, { clock, signal, timeoutMs });

    void wait.then((noticed) => { answer = noticed; }, () => { /* A row that aborts reads the rejection from the wait itself. */ });

    return { answer: (): Nullable<boolean> => answer, wait };
  }

  /**
   * Builds a stand-in provider carrying only what the helper and the walk read, whose walk answers complete when it found channels.
   * @param slug - The provider's slug.
   * @param discoverChannels - The provider's walk.
   * @returns The provider.
   */
  function heldProvider(slug: string, discoverChannels: () => Promise<DiscoveredChannel[]> = async (): Promise<DiscoveredChannel[]> => []): ProviderModule {

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => {

        const channels = await discoverChannels();

        return { channels, complete: channels.length > 0 };
      },
      guideUrl: "https://www." + slug + ".test/guide",
      handlesOwnNavigation: true,
      label: "Held Stub",
      slug,
      strategy: {}
    };

    return { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;
  }

  beforeEach(() => {

    events = [];
    overlayPolls = 0;
  });

  test("a guide walk holds its provider from before its walk until its page has closed, and releases it after", async () => {

    // The walk pends on a gate, so the held state is read while the walk is in progress, then at the close the finally runs, then once the session has settled. The
    // gate opens on a channel, so the walk never reaches the incomplete-walk retry.
    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const provider = heldProvider("held-walk", async (): Promise<DiscoveredChannel[]> => gate.promise);

    assert.equal(isBackgroundPageHeld("held-walk"), false, "nothing is held before the session begins");

    const walking = withProviderGuidePage(provider, {}, makeHelperDeps(() => makeHeldPage("held-walk")));

    await settle();

    assert.equal(isBackgroundPageHeld("held-walk"), true, "the provider is held while its walk runs");

    gate.resolve([{ channelSelector: "Stub", name: "Stub" }]);
    await walking;

    assert.deepEqual(events.filter((event) => event.startsWith("close")), ["close:held"], "the provider was still held when its page closed");
    assert.equal(isBackgroundPageHeld("held-walk"), false, "and released once the session settled");
  });

  test("overlapping sessions of one provider keep it held until the last of them has closed, a failing one included", async () => {

    // Sessions of one provider run at once, as a precache walk and an on-demand discovery can. The first fails, which still releases its own count, and the
    // provider stays held for the other until that one settles.
    const second = Promise.withResolvers<DiscoveredChannel[]>();
    const deps = makeHelperDeps(() => makeHeldPage("held-overlap"));
    const failing = withBackgroundPage({ holder: "held-overlap", url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<never> => { throw new Error("The work failed."); } }, deps);
    const pending = withBackgroundPage({ holder: "held-overlap", url: "https://www.held-overlap.test/home", waitUntil: null,
      work: async (): Promise<DiscoveredChannel[]> => second.promise }, deps);

    await assert.rejects(failing, /The work failed\./, "the failing session rejects with its work's error");

    assert.equal(isBackgroundPageHeld("held-overlap"), true, "the provider stays held while its other session is open");

    second.resolve([]);
    await pending;

    assert.equal(isBackgroundPageHeld("held-overlap"), false, "and is released once the last session has closed");
  });

  test("loads the URL it is handed with the caller's wait, and launches no overlay poll unless the caller asks for one", async () => {

    // A caller other than the guide walk names its own URL and wait, and a page whose work reads nothing the page shows asks for no overlay poll. The load goes
    // through the shared load, which issues the goto with Puppeteer's own timer just past the load's ceiling and ends at the readiness the caller names.
    const listenedFor: string[] = [];
    const deps = makeHelperDeps(() => makeHeldPage("held-options", listenedFor));
    const answer = await withBackgroundPage({ holder: "held-options", url: "https://www.held-options.test/home", waitUntil: "domcontentloaded",
      work: async ({ page }): Promise<boolean> => !page.isClosed() }, deps);

    assert.equal(answer, true, "the work's answer is the session's answer");
    assert.deepEqual(events, [ "mute", "goto:https://www.held-options.test/home:{\"timeout\":" + String(DOCUMENT_LOAD_CEILING_MS + NAVIGATION_RELEASE_MARGIN_MS) + "}",
      "close:held" ], "the page was muted, loaded at the caller's URL through the shared load under its default ceiling, and closed");
    assert.ok(listenedFor.includes("domcontentloaded"), "the load waited for the caller's readiness, the page's DOMContentLoaded");
    assert.equal(overlayPolls, 0, "no overlay poll ran");
  });

  test("holds its provider from its first statement, while it is still acquiring its browser, so a check in the caller's turn finds it held", async () => {

    const acquisition = Promise.withResolvers<Browser>();
    const deps = makeHelperDeps(() => makeHeldPage("held-acquiring"), { getCurrentBrowser: async (): Promise<Browser> => acquisition.promise });
    const { release, session } = holdSession("held-acquiring", deps);

    assert.equal(isBackgroundPageHeld("held-acquiring"), true, "the provider is held in the turn of the call, before the acquisition answers");

    await settle();

    assert.equal(isBackgroundPageHeld("held-acquiring"), true, "and stays held while the acquisition is pending");

    acquisition.resolve({} as unknown as Browser);
    release();
    await session;

    assert.equal(isBackgroundPageHeld("held-acquiring"), false, "and is released once the session has settled");
  });

  test("a failed acquisition gives the hold back, opening no page, and the release gives the provider's notice", async () => {

    const created: Page[] = [];
    const deps = makeHelperDeps(() => {

      const page = makeHeldPage("held-no-browser");

      created.push(page);

      return page;
    }, { getCurrentBrowser: async (): Promise<never> => { throw new Error("No browser could be launched."); } });
    const notice = watchNotice("held-no-browser");

    await assert.rejects(withBackgroundPage({ holder: "held-no-browser", url: "https://www.held-no-browser.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /No browser could be launched\./, "the session rejects with the acquisition's error");

    assert.equal(isBackgroundPageHeld("held-no-browser"), false, "the hold is given back");
    assert.deepEqual(created, [], "and no page was opened");

    await settle();

    assert.equal(notice.answer(), true, "the release told the provider's waiter");
  });

  test("a failed page creation gives the hold back", async () => {

    const deps = makeHelperDeps(() => { throw new Error("The tab could not be opened."); });

    await assert.rejects(withBackgroundPage({ holder: "held-no-tab", url: "https://www.held-no-tab.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The tab could not be opened\./, "the session rejects with the creation's error");

    assert.equal(isBackgroundPageHeld("held-no-tab"), false, "the hold is given back");
  });

  test("a failed first window sync closes the page it opened and gives the hold back", async () => {

    let syncs = 0;

    const deps = makeHelperDeps(() => makeHeldPage("held-no-sync"), { syncWindowVisibility: async (): Promise<void> => {

      // The first sync, the one after the open, fails; the one at cleanup succeeds, so the rejection the row reads is the first sync's.
      if(++syncs === 1) {

        throw new Error("The window could not be settled.");
      }
    } });

    await assert.rejects(withBackgroundPage({ holder: "held-no-sync", url: "https://www.held-no-sync.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* Never reached. */ } }, deps), /The window could not be settled\./, "the session rejects with the sync's error");

    assert.deepEqual(events, ["close:held"], "the page it opened was closed while the provider was still held");
    assert.equal(isBackgroundPageHeld("held-no-sync"), false, "and the hold is given back");
  });

  test("an abort during the acquisition gives the hold back without opening a page", async () => {

    const acquisition = Promise.withResolvers<Browser>();
    const controller = new AbortController();
    const created: Page[] = [];
    const deps = makeHelperDeps(() => {

      const page = makeHeldPage("held-aborted");

      created.push(page);

      return page;
    }, { getCurrentBrowser: async (): Promise<Browser> => acquisition.promise });
    const session = withBackgroundPage({ holder: "held-aborted", signal: controller.signal, url: "https://www.held-aborted.test/home",
      waitUntil: null, work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    controller.abort();
    acquisition.resolve({} as unknown as Browser);

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort as soon as its acquisition answers");

    assert.deepEqual(created, [], "and opens no page");
    assert.equal(isBackgroundPageHeld("held-aborted"), false, "and the hold is given back");
  });

  test("an audio suppression install held past its bound fails the session, closes the page and gives the hold back", async (t) => {

    // The install waits under the evaluate wrapper's default bound, which arms on the system clock, so the row drives it through the timer mock.
    const held = Promise.withResolvers<undefined>();
    const registered = Promise.withResolvers<undefined>();

    t.mock.timers.enable({ apis: ["setTimeout"] });

    const page = Object.assign(makeHeldPage("held-install"), { evaluateOnNewDocument: async (): Promise<void> => {

      events.push("mute");
      registered.resolve(undefined);

      return held.promise;
    } });
    const session = withBackgroundPage({ holder: "held-install", url: "https://www.held-install.test/home", waitUntil: null,
      work: async (): Promise<void> => { /* A session whose install lapsed never reaches its work. */ } }, makeHelperDeps(() => page, {

      registerManagedPage: (): void => { events.push("mark"); }
    }));

    let answered = false;

    const mark = (): void => { answered = true; };

    void session.then(mark, mark);

    await registered.promise;

    t.mock.timers.tick(14999);
    await settle();

    assert.equal(answered, false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(session, EvaluateTimeoutError);

    assert.deepEqual(events, [ "mute", "close:held" ], "the install went ahead of the managed mark, and the page closed while its provider was held");
    assert.equal(isBackgroundPageHeld("held-install"), false, "and the hold is given back");
  });

  test("an abort while the page is being created closes that page without loading it, and gives the hold back", async () => {

    const creation = Promise.withResolvers<Page>();
    const controller = new AbortController();
    const deps = makeHelperDeps(() => makeHeldPage("held-opening"), { createDiscoveryPage: async (): Promise<Page> => creation.promise });
    const session = withBackgroundPage({ holder: "held-opening", signal: controller.signal, url: "https://www.held-opening.test/home",
      waitUntil: "domcontentloaded", work: async (): Promise<void> => { /* Never reached. */ } }, deps);

    await settle();

    controller.abort();
    creation.resolve(makeHeldPage("held-opening"));

    await assert.rejects(session, /aborted before its first load/, "the session reads the abort once its page exists");

    assert.deepEqual(events, ["close:held"], "and closes that page, unmuted and unloaded, while the provider is still held");
    assert.equal(isBackgroundPageHeld("held-opening"), false, "and the hold is given back");
  });

  test("a release gives the provider's notice only once none of its pages is left open", async () => {

    const deps = makeHelperDeps(() => makeHeldPage("held-last"));
    const first = holdSession("held-last", deps);
    const second = holdSession("held-last", deps);
    const notice = watchNotice("held-last");

    first.release();
    await first.session;
    await settle();

    assert.equal(notice.answer(), null, "a release that leaves another page open tells no waiter");

    second.release();
    await second.session;
    await settle();

    assert.equal(notice.answer(), true, "and the release that leaves none open does");
  });

  test("a background read recording itself gives its provider's notice", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();

    // The validator rejects the read and its page decides nothing, so the outcome recorder writes no health state for it.
    const provider = Object.assign(heldProvider("held-read", async (): Promise<DiscoveredChannel[]> => gate.promise), { validatePrecache: (): boolean => false });
    const notice = watchNotice("held-read");
    const read = precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-read")));

    await settle();

    assert.equal(notice.answer(), true, "the read's record told the provider's waiter while the read ran");

    gate.resolve([{ channelSelector: "Stub", name: "Stub" }]);
    await read;
  });

  test("a request that joins a background read and the read's own caller meet the same read, its channels and its verdict", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const walked = [{ channelSelector: "Stub", name: "Stub" }] as unknown as DiscoveredChannel[];

    // The validator rejects the read and its page decides nothing, so the outcome recorder writes no health state for it and its verdict is unconfirmed.
    const provider = Object.assign(heldProvider("held-join", async (): Promise<DiscoveredChannel[]> => gate.promise), { validatePrecache: (): boolean => false });
    const read = precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-join")));

    await settle();

    const joined = joinBackgroundRead("held-join");

    assert.ok(joined, "precondition: the read is the provider's background read");

    gate.resolve(walked);

    const settled = await read;

    assert.deepEqual(settled, { channels: walked, complete: true, verdict: "unconfirmed" }, "the read's caller meets its channels with the recorder's verdict");
    assert.equal(await joined, settled, "and the joiner meets that same read");
  });

  test("a background read that fails with no request joined leaves no rejection unhandled", async (t) => {

    /* The record keeps the read's own settlement, the one promise a joiner is handed, and precacheService awaits that promise on every path. A promise derived
     * from it at the walk instead would reject with nobody holding it whenever a read no request joined fails, which the process handler reports.
     */
    const captured: unknown[] = [];
    const onRejection = (reason: unknown): void => {

      captured.push(reason);
    };

    process.on("unhandledRejection", onRejection);
    t.after(() => process.off("unhandledRejection", onRejection));

    const provider = heldProvider("held-failed", async (): Promise<DiscoveredChannel[]> => {

      throw new Error("The guide failed to render.");
    });

    await assert.rejects(precacheService(provider, {}, makeHelperDeps(() => makeHeldPage("held-failed"))), /The guide failed to render/,
      "the read's caller meets the failure");

    await settle();

    assert.deepEqual(captured, [], "and the record's own promise, which precacheService awaits, rejected with nothing left unhandled");
  });

  test("one notice wakes every waiter of the provider, and each leaves the provider's set", async () => {

    const deps = makeHelperDeps(() => makeHeldPage("held-waiters"));
    const held = holdSession("held-waiters", deps);
    const first = watchNotice("held-waiters");
    const second = watchNotice("held-waiters");

    assert.equal(hasBackgroundPageWaiters("held-waiters"), true, "precondition: the provider has waiters");

    held.release();
    await held.session;
    await settle();

    assert.deepEqual([ first.answer(), second.answer() ], [ true, true ], "one release woke every waiter");
    assert.equal(hasBackgroundPageWaiters("held-waiters"), false, "and the provider's set is gone");
  });

  test("a wait whose bound lapses answers false, leaving no waiter, no timer and no listener on its signal", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const notice = watchNotice("held-lapse", { clock, signal: controller.signal, timeoutMs: 1000 });

    clock.advance(999);
    await settle();

    assert.equal(notice.answer(), null, "the wait stands until its bound");
    assert.equal(getEventListeners(controller.signal, "abort").length, 1, "precondition: the standing wait holds one listener on its signal");

    clock.advance(1);

    assert.equal(await notice.wait, false, "and answers false at the bound");
    assert.equal(hasBackgroundPageWaiters("held-lapse"), false, "leaving no waiter in the provider's set");
    assert.equal(clock.pending, 0, "and no timer on the clock");

    // The wait on the notice inside the bound lets its listener go a few microtasks after the answer, so the listeners are read once the queue has come to rest.
    await settle();

    assert.equal(getEventListeners(controller.signal, "abort").length, 0, "and no listener on its signal");
  });

  test("an abort ends a wait with the signal's reason and leaves the provider's set", async () => {

    const clock = new TestClock();
    const controller = new AbortController();
    const reason = new Error("The request gave way to a refresh.");
    const notice = watchNotice("held-abort", { clock, signal: controller.signal });

    controller.abort(reason);

    await assert.rejects(notice.wait, (error: unknown): boolean => error === reason, "the wait rejects with the signal's own reason");
    assert.equal(hasBackgroundPageWaiters("held-abort"), false, "leaving no waiter in the provider's set");
    assert.equal(clock.pending, 0, "and no timer on the clock");
  });

  test("a signal already aborted rejects the wait with its reason, leaving no waiter", async () => {

    const controller = new AbortController();
    const reason = new Error("The request gave way to a refresh.");

    controller.abort(reason);

    await assert.rejects(awaitBackgroundPageNotice("held-pre-aborted", { clock: new TestClock(), signal: controller.signal, timeoutMs: 1000 }),
      (error: unknown): boolean => error === reason, "the wait rejects with the signal's own reason");
    assert.equal(hasBackgroundPageWaiters("held-pre-aborted"), false, "leaving no waiter in the provider's set");
  });

  test("closes the page an open hands over after the session's abort through its abort check and its finally, and runs no work", async () => {

    // An open that began before the abort runs to its end and hands over its page, which the session's abort check refuses before the first load and
    // whose finally closes it.
    const controller = new AbortController();

    let worked = false;

    const deps = makeHelperDeps((): Page => {

      controller.abort(new Error("The session was aborted."));

      return makeHeldPage("held-abort-after");
    });

    await assert.rejects(withBackgroundPage({ holder: "held-abort-after", signal: controller.signal, url: "https://www.held-abort-after.test/home",
      waitUntil: null, work: async (): Promise<void> => { worked = true; } }, deps), /aborted before its first load/, "the session fails at its abort check");

    assert.equal(worked, false, "the work never ran");
    assert.deepEqual(events, ["close:held"], "and the page was closed once, by the session's finally, with nothing muted or loaded");
    assert.equal(isBackgroundPageHeld("held-abort-after"), false, "and the provider released");
  });
});
