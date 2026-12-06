/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * shared.test.ts: Unit tests for the pure install helpers in shared.ts - installOncePerPage and installOrReplaceOnNewDocument. installOncePerPage is the single
 * source of truth for "run this page-global install exactly once per (page, key) pair". installOrReplaceOnNewDocument is its complement for evaluateOnNewDocument
 * scripts whose baked-in arguments drift across re-tunes (e.g. Hulu's UUID/EAB tokens): it removes the prior script before installing a fresh one, so exactly one
 * live interceptor carrying current arguments runs - fixing both the stale-arguments bug and the duplicate-script accumulation. Both are used by the tuning
 * strategies (comcastPolymer, hulu, directv). The bookkeeping is fully pure - it only uses the Puppeteer Page as a map key (and, for the replace helper, calls
 * page.removeScriptToEvaluateOnNewDocument) - so both are unit-testable with a plain object stub standing in for the Page reference.
 *
 * installReduxStoreFinder registers a page function that publishes the in-page react-redux store finder as a window global. Its rows read the function the page
 * double recorded and run it inside a synthetic document the row builds, with React's mount keys set on the row's own elements and the fiber tree written as
 * plain objects, so the mount search, the walk, its answers and its node ceiling are asserted with no browser behind them.
 *
 * resolveMatchSelector and logAvailableChannels are pure functions the tuning strategies and the channel-selection coordinator rely on for selector resolution and
 * the "channels you must configure manually" diagnostic; they are asserted directly below.
 *
 * createEmptyDiscoveryGuard and attemptGuideRecovery are the shared guide-recovery chassis that the virtualized-guide providers (Spectrum, YouTube TV) drive: the
 * guard counts a provider's consecutive zero-channel guide loads and reports when that streak warrants recovery, and the recovery routine clears the provider's
 * cached site data via CDP, reloads the guide, and re-runs the provider's own discovery. Both are exercised here against page and CDP-session stubs, which asserts
 * the choreography, the counter semantics, and every failure-path return. What no test tier can reach is a genuinely degraded provider guide, so whether clearing
 * site data actually revives one remains a field observation rather than something asserted here.
 *
 * waitOnGuide and waitOnTunePage hold a stream's page waits on the shared page wait, with the readinesses untilSelector and untilRead build. Their rows drive
 * the general page double on the library's test clock, which each wait is handed: each window, the stream's and the caller's endings and the page's close, and
 * what a wait leaves behind.
 *
 * walkIntoDraft runs one discovery walk into a draft of a real provider cache, and its rows read what its answer projects from the draft's mark. untilCountHolds is
 * the rule a settling guide read and Sling's cache wait share, read as a table, and settleGuideRead's rows drive the rule through the shared guide wait on mocked timers.
 */

import type { Browser, CDPSession, Frame, NewDocumentScriptEvaluation, Page } from "puppeteer-core";
import type { ChannelSelectionProfile, DiscoveredChannel, GuideLineup } from "../../types/index.ts";
import { DISCOVERY_WALK_TIMEOUT, attemptGuideRecovery, createEmptyDiscoveryGuard, installChannelNameNormalizer, installOncePerPage, installOrReplaceOnNewDocument,
  installReduxStoreFinder, logAvailableChannels, normalizeChannelName, resolveMatchSelector, settleGuideRead, untilCountHolds, untilRead, untilSelector, waitOnGuide,
  waitOnTunePage, walkIntoDraft } from "./shared.ts";
import { EvaluateTimeoutError, LOG, formatProseDuration, registerAbortController, runWithStreamContext, unregisterAbortController } from "../../utils/index.ts";
import { FakeCdpSession, assertNoUnhandledRejections, firstOf, makeFakePage, makePageRequest, nthOf, registeredScript, settleOnMockTimers,
  withDocument } from "../../testing.helpers.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { afterEach, beforeEach, describe, test } from "node:test";
import { CHANNELS } from "../../config/channels/catalog.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { FakePage } from "../../testing.helpers.ts";
import type { LogEntry } from "../../utils/logging/logEmitter.shared.ts";
import { NAVIGATION_RELEASE_MARGIN_MS } from "../page/navigation.ts";
import type { PageWaitError } from "../page/pageWait.ts";
import assert from "node:assert/strict";
import { createProviderChannelCache } from "./cache.ts";
import { getEventListeners } from "node:events";
import { setImmediate as immediate } from "node:timers/promises";
import { isPageWaitError } from "../page/pageWait.ts";
import { makeProfile } from "../../config/profiles/profiles.helpers.ts";
import { runInNewContext } from "node:vm";
import { subscribeToLogs } from "../../utils/logging/logEmitter.ts";

/* makePage returns a minimal object that stands in for a Puppeteer Page. installOncePerPage only uses the reference as a WeakMap key and never reads any property,
 * so an empty object cast through unknown is a faithful stub. Each call produces a distinct identity, which is exactly what the per-page isolation tests need.
 */
function makePage(): Page {

  return {} as unknown as Page;
}

describe("installOncePerPage", () => {

  test("runs the install and returns true on the first call for a (page, key) pair", async () => {

    const page = makePage();
    let runs = 0;

    const installed = await installOncePerPage(page, "interceptor", () => { runs++; });

    assert.equal(installed, true, "first install for the pair returns true");
    assert.equal(runs, 1, "the install function ran exactly once");
  });

  test("skips the install and returns false on a repeat call for the same (page, key) pair", async () => {

    const page = makePage();
    let runs = 0;

    const first = await installOncePerPage(page, "interceptor", () => { runs++; });
    const second = await installOncePerPage(page, "interceptor", () => { runs++; });
    const third = await installOncePerPage(page, "interceptor", () => { runs++; });

    assert.equal(first, true, "first call installs");
    assert.equal(second, false, "second call for the same pair is a no-op");
    assert.equal(third, false, "third call for the same pair is a no-op");
    assert.equal(runs, 1, "the install function ran only on the first call");
  });

  test("installs independently for distinct keys on the same page", async () => {

    // Two different install actions on one page - e.g., a request-interception listener and an evaluateOnNewDocument script - must each run once. The key
    // namespaces the bookkeeping so distinct installs never collide on a shared page.
    const page = makePage();
    const runs = { a: 0, b: 0 };

    const firstA = await installOncePerPage(page, "key-a", () => { runs.a++; });
    const firstB = await installOncePerPage(page, "key-b", () => { runs.b++; });
    const repeatA = await installOncePerPage(page, "key-a", () => { runs.a++; });

    assert.equal(firstA, true, "key-a installs on its first call");
    assert.equal(firstB, true, "key-b installs on its first call despite sharing the page");
    assert.equal(repeatA, false, "key-a does not reinstall");
    assert.deepEqual(runs, { a: 1, b: 1 }, "each key ran its install exactly once");
  });

  test("installs independently for the same key on distinct pages", async () => {

    // Each stream gets its own page, so the same logical install (same key) must run once per page. The WeakMap keys on the page identity, so two pages are
    // tracked separately even when they share the key string.
    const pageOne = makePage();
    const pageTwo = makePage();
    let runs = 0;

    const firstOne = await installOncePerPage(pageOne, "interceptor", () => { runs++; });
    const firstTwo = await installOncePerPage(pageTwo, "interceptor", () => { runs++; });
    const repeatOne = await installOncePerPage(pageOne, "interceptor", () => { runs++; });

    assert.equal(firstOne, true, "first page installs");
    assert.equal(firstTwo, true, "second page installs independently for the same key");
    assert.equal(repeatOne, false, "the first page does not reinstall");
    assert.equal(runs, 2, "the install ran once per distinct page");
  });

  test("awaits an asynchronous install before returning", async () => {

    // The install action may be async (page.setRequestInterception, page.evaluateOnNewDocument both return promises). The helper must await it so the caller can
    // rely on the install having completed once the returned promise resolves.
    const page = makePage();
    let completed = false;

    const installed = await installOncePerPage(page, "async-install", async () => {

      await Promise.resolve();

      completed = true;
    });

    assert.equal(installed, true, "the async install reports as run");
    assert.equal(completed, true, "the helper awaited the asynchronous install to completion");
  });

  test("records the key before the install runs so a failed install does not silently retry", async () => {

    // The key is recorded before fn is awaited. A one-time install that throws must not re-arm itself: a subsequent call for the same pair stays a no-op rather
    // than re-running a side-effecting install (which on a real page would stack a duplicate listener). The thrown error still propagates on the first call.
    const page = makePage();
    let attempts = 0;

    const failing = (): void => {

      attempts++;

      throw new Error("install failed");
    };

    await assert.rejects(installOncePerPage(page, "fragile", failing), /install failed/, "the first call propagates the install error");

    const retry = await installOncePerPage(page, "fragile", failing);

    assert.equal(retry, false, "the failed install is recorded and does not retry on a later call for the same pair");
    assert.equal(attempts, 1, "the install function ran only on the first (failing) call");
  });
});

describe("installOrReplaceOnNewDocument", () => {

  // makeReplacePage stands in for a Page that records the script identifiers passed to removeScriptToEvaluateOnNewDocument, so a test can assert that each re-install
  // removes exactly the previously-installed script.
  function makeReplacePage(): { page: Page; removed: string[] } {

    const removed: string[] = [];
    const page = {

      removeScriptToEvaluateOnNewDocument: async (id: string): Promise<void> => { removed.push(id); }
    } as unknown as Page;

    return { page, removed };
  }

  // makeInstall returns an install thunk that hands out sequential identifiers, mimicking page.evaluateOnNewDocument's NewDocumentScriptEvaluation result.
  function makeInstall(): { ids: string[]; install: () => Promise<NewDocumentScriptEvaluation> } {

    const ids: string[] = [];
    let n = 0;

    const install = async (): Promise<NewDocumentScriptEvaluation> => {

      const identifier = "script-" + String(n++);

      ids.push(identifier);

      return { identifier };
    };

    return { ids, install };
  }

  test("installs without removing anything on the first call for a (page, key) pair", async () => {

    const { page, removed } = makeReplacePage();
    const { ids, install } = makeInstall();

    await installOrReplaceOnNewDocument(page, "fetch-interceptor", install);

    assert.deepEqual(removed, [], "nothing is removed on the first install");
    assert.deepEqual(ids, ["script-0"], "the install ran exactly once");
  });

  test("removes the prior script before installing a fresh one on each subsequent call (never stacks)", async () => {

    // This asserts the critical Hulu guarantee: re-tuning the same page with drifting arguments must run exactly one interceptor carrying current values. Each call
    // removes the script installed by the previous call, then installs anew. A regression that dropped the removal would let stale interceptor scripts stack and
    // run competing window.fetch patches frozen at old argument values.
    const { page, removed } = makeReplacePage();
    const { install } = makeInstall();

    await installOrReplaceOnNewDocument(page, "fetch-interceptor", install);
    await installOrReplaceOnNewDocument(page, "fetch-interceptor", install);
    await installOrReplaceOnNewDocument(page, "fetch-interceptor", install);

    assert.deepEqual(removed, [ "script-0", "script-1" ], "each re-install removes exactly the previous script, never accumulating a stack");
  });

  test("tracks distinct keys independently, removing only the prior script for the key being re-installed", async () => {

    const { page, removed } = makeReplacePage();
    const { install } = makeInstall();

    await installOrReplaceOnNewDocument(page, "key-a", install);
    await installOrReplaceOnNewDocument(page, "key-b", install);
    await installOrReplaceOnNewDocument(page, "key-a", install);

    assert.deepEqual(removed, ["script-0"], "re-installing key-a removes only key-a's prior script, not key-b's");
  });

  test("swallows a removal failure and still installs the fresh script", async () => {

    // A stale identifier (the page already navigated past the script) makes removal reject; that must not abort the fresh install.
    const removed: string[] = [];
    const page = {

      removeScriptToEvaluateOnNewDocument: async (id: string): Promise<void> => {

        removed.push(id);

        throw new Error("script already gone");
      }
    } as unknown as Page;
    const { ids, install } = makeInstall();

    await installOrReplaceOnNewDocument(page, "k", install);

    await assert.doesNotReject(installOrReplaceOnNewDocument(page, "k", install), "a removal failure does not abort the fresh install");

    assert.deepEqual(ids, [ "script-0", "script-1" ], "the fresh script installed despite the prior removal failing");
  });
});

describe("installReduxStoreFinder", () => {

  // The finder as the window global declares it.
  type Finder = NonNullable<Window["__prismcastFindReduxStore"]>;

  // A fiber as the walk reads one: its pending and memoized props and its child and sibling links.
  interface Fiber {

    child?: Fiber;
    memoizedProps?: Record<string, unknown>;
    pendingProps?: Record<string, unknown>;
    sibling?: Fiber;
  }

  // What makes a value a store to the walk is that its dispatch and its getState are functions; nothing here ever calls them.
  function makeStore(): { dispatch: () => void; getState: () => Record<string, unknown> } {

    return { dispatch: (): void => { /* Never dispatched here. */ }, getState: (): Record<string, unknown> => ({}) };
  }

  // A page double that answers every registration, which is all an install needs from it.
  function makeInstallPage(): ReturnType<typeof makeFakePage> {

    return makeFakePage({ onEvaluateOnNewDocument: (registration) => { registration.resolve({ identifier: "finder" }); } });
  }

  /**
   * Installs the finder on a page double and runs the page function it registered inside a synthetic document, then hands the body the finder that function
   * published on the document's window. The body sets React's keys on the document's own elements before it asks.
   * @param html - The fixture markup installed as the document body.
   * @param body - The assertions, handed the published finder.
   */
  async function withFinder(html: string, body: (find: Finder) => void): Promise<void> {

    const script = await registeredScript(installReduxStoreFinder);

    withDocument(html, (window) => {

      script();

      const find = (window as unknown as Window).__prismcastFindReduxStore;

      assert.ok(find, "the registered script publishes the finder on the window");

      body(find);
    });
  }

  // Sets one of React's keys on a fixture element, the way React marks the element it mounts into.
  function setReactKey(element: Element | null, key: string, value: unknown): void {

    assert.ok(element, "the fixture element exists");

    (element as unknown as Record<string, unknown>)[key] = value;
  }

  test("registers its script once per page across two calls", async () => {

    const fake = makeInstallPage();

    await installReduxStoreFinder(fake.page);
    await installReduxStoreFinder(fake.page);

    assert.equal(fake.newDocumentScripts.length, 1, "the second call registers nothing on a page that already carries the finder");
  });

  test("rejects a finder held past its bound, and a later call registers nothing", async (t) => {

    // The bound is the evaluate wrapper's default, which arms on the system clock, so the row drives it through the timer mock.
    t.mock.timers.enable({ apis: ["setTimeout"] });

    const fake = makeFakePage();
    const installing = installReduxStoreFinder(fake.page);

    let answered = false;

    const mark = (): void => { answered = true; };

    void installing.then(mark, mark);

    t.mock.timers.tick(14999);
    await settle();

    assert.equal(answered, false, "the install is still out a millisecond short of its bound");

    t.mock.timers.tick(1);

    await assert.rejects(installing, EvaluateTimeoutError);
    await installReduxStoreFinder(fake.page);

    assert.equal(fake.newDocumentScripts.length, 1, "the second call registers nothing, the install's key standing after the lapse");
  });

  test("uses the preferred element when it carries a React key, ahead of an earlier keyed child of the body", async () => {

    await withFinder("<div id=\"first\"></div><div id=\"app\"></div>", (find) => {

      const app = document.getElementById("app");
      const appStore = makeStore();

      setReactKey(document.getElementById("first"), "__reactContainer$first", { current: { pendingProps: { store: makeStore() } } });
      setReactKey(app, "__reactContainer$app", { current: { child: { pendingProps: { store: appStore } } } });

      const finding = find(app);

      assert.ok((finding !== null) && Object.is(finding.mount, app), "the mount is the preferred element");
      assert.equal(finding.prefix, "__reactContainer$", "the prefix is the key up to its $");
      assert.equal(finding.store, appStore, "the store is the one under the preferred element's container");
      assert.equal(finding.visited, 2, "the walk visited the root fiber and its child");
    });
  });

  test("falls back to the first child of the body carrying a React key, reading a fiber key's fiber directly", async () => {

    await withFinder("<div id=\"app\"></div><div id=\"plain\"></div><div id=\"root\"></div>", (find) => {

      const root = document.getElementById("root");
      const store = makeStore();

      setReactKey(root, "__reactFiber$root", { memoizedProps: { store } });

      for(const preferred of [ document.getElementById("app"), null ]) {

        const finding = find(preferred);

        assert.ok((finding !== null) && Object.is(finding.mount, root), "the body scan finds the keyed child");
        assert.equal(finding.prefix, "__reactFiber$", "under the fiber key's prefix");
        assert.equal(finding.store, store, "and the fiber the key holds is walked as the root");
        assert.equal(finding.visited, 1, "the root fiber held the store");
      }
    });
  });

  test("answers null when no element carries a React key", async () => {

    await withFinder("<div id=\"app\"></div><div id=\"other\"></div>", (find) => {

      assert.ok(find(document.getElementById("app")) === null, "a preferred element with no key and a body with none answer null");
      assert.ok(find(null) === null, "and so does no preference at all");
    });
  });

  test("finds a store a Provider holds on its memoized props, with the nodes the walk visited", async () => {

    await withFinder("<div id=\"root\"></div>", (find) => {

      const store = makeStore();
      const provider: Fiber = { memoizedProps: { store } };

      setReactKey(document.getElementById("root"), "__reactContainer$x", { current: { child: { child: provider, memoizedProps: {} } } });

      const finding = find(document.getElementById("root"));

      assert.equal(finding?.store, store, "the store on memoizedProps is found");
      assert.equal(finding.visited, 3, "after the root, its child and the Provider");
    });
  });

  test("finds a store on the context value of a fiber's pending props, with the nodes the walk visited", async () => {

    await withFinder("<div id=\"root\"></div>", (find) => {

      const store = makeStore();

      setReactKey(document.getElementById("root"), "__reactContainer$x", { current: { child: { pendingProps: { value: { store } } } } });

      const finding = find(document.getElementById("root"));

      assert.equal(finding?.store, store, "the store on pendingProps.value is found");
      assert.equal(finding.visited, 2, "after the root and the context Provider");
    });
  });

  test("answers the mount with store null when the tree holds no store, counting the nodes the walk visited", async () => {

    await withFinder("<div id=\"root\"></div>", (find) => {

      const root = document.getElementById("root");

      // A store-shaped value missing its getState is no store, so the walk passes over it and runs out.
      const tree: Fiber = { child: { pendingProps: { store: { dispatch: (): void => { /* Never dispatched here. */ } } } }, sibling: { memoizedProps: {} } };

      setReactKey(root, "__reactContainer$x", { current: tree });

      const finding = find(root);

      assert.ok((finding !== null) && Object.is(finding.mount, root), "the mount is still reported");
      assert.equal(finding.store, null, "no store is found");
      assert.equal(finding.visited, 3, "after the walk visited every node the tree holds");
    });
  });

  test("stops walking at its node ceiling", async () => {

    await withFinder("<div id=\"root\"></div>", (find) => {

      // A chain one node longer than the ceiling, with the store on its last node, so only a walk that ignored the ceiling could reach it.
      const NODE_CEILING = 5000;
      const last: Fiber = { memoizedProps: { store: makeStore() } };

      let head: Fiber = last;

      for(let index = 0; index < NODE_CEILING; index++) {

        head = { child: head };
      }

      setReactKey(document.getElementById("root"), "__reactFiber$x", head);

      const finding = find(document.getElementById("root"));

      assert.equal(finding?.store, null, "the store past the ceiling is never reached");
      assert.equal(finding.visited, NODE_CEILING, "the walk visits exactly the ceiling's worth of nodes");
    });
  });
});

describe("installChannelNameNormalizer", () => {

  test("registers the normalizer's own source as the page's global once per page, which answers as the Node function does", async () => {

    /* The page copy is the function's source, so the row runs the registered script in a fresh context holding only a window, the page's scope, and compares
     * its answers with the Node function's own over names that exercise every step of it.
     */
    const fake = makeFakePage({ onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "normalizer" }); } });

    await installChannelNameNormalizer(fake.page);
    await installChannelNameNormalizer(fake.page);

    assert.equal(fake.newDocumentScripts.length, 1, "a second install on the page registers nothing");

    const page = { window: {} as { __prismcastNormalizeChannelName?: (name: string) => string } };

    runInNewContext(String(firstOf(fake.newDocumentScripts, "the normalizer's script").args[0]), page);

    for(const name of [ "  Kim\u2019s   Convenience ", "A&E\u00A0(East)", "Kim\u2018s", "ESPN" ]) {

      assert.equal(page.window.__prismcastNormalizeChannelName?.(name), normalizeChannelName(name), "the page copy answers " + JSON.stringify(name) + " alike");
    }
  });
});

describe("resolveMatchSelector", () => {

  test("interpolates every {channel} placeholder in the matchSelector template with the channelSelector", () => {

    // A template may reference {channel} more than once (e.g. a compound attribute selector matching both a data attribute and an alt text). replaceAll must
    // substitute all occurrences, not just the first, or the second selector clause would search for the literal placeholder and never match.
    const profile = makeProfile({ channelSelection: { matchSelector: "[data-ch=\"{channel}\"], img[alt*=\"{channel}\"]", strategy: "none" },
      channelSelector: "ESPN" }) as ChannelSelectionProfile;

    assert.equal(resolveMatchSelector(profile), "[data-ch=\"ESPN\"], img[alt*=\"ESPN\"]");
  });

  test("falls back to case-insensitive image-src slug matching when no matchSelector template is configured", () => {

    // Profiles that predate matchSelector leave it unset; the resolver then defaults to the img[src*="<selector>" i] form so the thumbnailRow and tileClick
    // strategies still locate the channel logo by URL slug. The trailing " i" flag keeps the match case-insensitive against mixed-case CDN paths.
    const profile = makeProfile({ channelSelection: { strategy: "none" }, channelSelector: "espn" }) as ChannelSelectionProfile;

    assert.equal(resolveMatchSelector(profile), "img[src*=\"espn\" i]");
  });
});

describe("logAvailableChannels", () => {

  // logAvailableChannels calls the module-singleton LOG, whose formatted output is broadcast to the SSE emitter that subscribeToLogs taps. Asserting on the
  // formatted message asserts what the operator sees (which channels are reported, and the covered/uncovered count) rather than a pre-format implementation detail.
  // The subscription is installed per test and reset so one test's output cannot leak into another's assertions.
  let captured: LogEntry[];

  let unsubscribe: () => void;

  beforeEach(() => {

    captured = [];
    unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });
  });

  afterEach(() => {

    unsubscribe();
  });

  test("logs every available channel unfiltered when no preset suffix is supplied", () => {

    // Small channel sets (Fox, HBO) pass no presetSuffix, so the full discovered list is actionable and reported verbatim with a plain count.
    logAvailableChannels({ availableChannels: [ "Alpha Channel", "Beta Channel" ], channelName: "Gamma", guideUrl: "https://guide.example",
      providerName: "Test Provider" });

    const warning = captured.find((line) => (line.level === "warn") && line.message.includes("Test Provider"));

    assert.ok(warning, "a warning is emitted when channels are available");
    assert.match(warning.message, /Alpha Channel/, "the unfiltered list includes the first channel");
    assert.match(warning.message, /Beta Channel/, "the unfiltered list includes the second channel");
    assert.match(warning.message, /\(2\)/, "the count label reports the total number of channels");
    assert.match(warning.message, /https:\/\/guide\.example/, "the guide URL is included so users know what to set as the channel URL");
  });

  test("excludes channels already covered by a preset definition when a preset suffix is supplied", () => {

    // The covered set is driven from the CHANNELS single source of truth: any discovered channel whose name matches a preset channelSelector for this suffix is
    // "covered" and filtered out of the diagnostic, so users see only channels that genuinely need manual configuration. We pick a real preset selector as the
    // covered case and pair it with a fabricated name no preset matches; a regression in the coverage filter changes the reported count.
    const suffix = "-yttv";
    const knownSelectors = Object.entries(CHANNELS).filter(([key]) => key.endsWith(suffix)).map(([ , channel ]) => channel.channelSelector)
      .filter((selector): selector is string => (typeof selector === "string") && (selector.length > 0));

    assert.ok(knownSelectors.length > 0, "the CHANNELS single source of truth still defines preset channels for the " + suffix + " suffix");

    const covered = knownSelectors[0] ?? "";

    logAvailableChannels({ availableChannels: [ covered, "Nonexistent Diagnostic Channel" ], channelName: "Whatever", guideUrl: "https://guide.example",
      presetSuffix: suffix, providerName: "YouTube TV" });

    const warning = captured.find((line) => (line.level === "warn") && line.message.includes("YouTube TV"));

    assert.ok(warning, "a warning is emitted because at least one channel is uncovered");
    assert.match(warning.message, /Nonexistent Diagnostic Channel/, "the uncovered fabricated channel is reported");
    assert.match(warning.message, /uncovered \(1 of 2\)/, "the count label reports one uncovered channel of two available");
  });

  test("treats additionalKnownNames as covered so they are excluded from the diagnostic", () => {

    // YouTube TV passes CHANNEL_ALTERNATES values via additionalKnownNames; a discovered channel whose name matches one of those must be filtered out even though
    // it is not itself a preset channelSelector for the suffix.
    const extra = "Some Alternate Name";

    logAvailableChannels({ additionalKnownNames: [extra], availableChannels: [ extra, "Truly Unlisted Channel" ], channelName: "Whatever",
      guideUrl: "https://guide.example", presetSuffix: "-yttv", providerName: "Alt Provider" });

    const warning = captured.find((line) => (line.level === "warn") && line.message.includes("Alt Provider"));

    assert.ok(warning, "a warning is emitted for the remaining uncovered channel");
    assert.doesNotMatch(warning.message, /Some Alternate Name/, "the additionalKnownNames entry is excluded from the reported list");
    assert.match(warning.message, /Truly Unlisted Channel/, "the genuinely-uncovered channel is still reported");
  });

  test("treats a guide name written with a curly apostrophe as covered by a known name typed with a straight one", () => {

    logAvailableChannels({ additionalKnownNames: ["Kim's Corner"], availableChannels: [ "Kim\u2019s Corner", "Truly Unlisted Channel" ], channelName: "Whatever",
      guideUrl: "https://guide.example", presetSuffix: "-yttv", providerName: "Curly Provider" });

    const warning = captured.find((line) => (line.level === "warn") && line.message.includes("Curly Provider"));

    assert.ok(warning, "a warning is emitted for the remaining uncovered channel");
    assert.doesNotMatch(warning.message, /Kim/, "the curly name a strategy would match is excluded from the reported list");
  });

  test("emits nothing when there are no available channels to report", () => {

    logAvailableChannels({ availableChannels: [], channelName: "Whatever", guideUrl: "https://guide.example", providerName: "Silent Provider" });

    assert.equal(captured.filter((line) => line.message.includes("Silent Provider")).length, 0, "no warning is emitted for an empty channel list");
  });

  test("emits nothing when every available channel is already covered by a preset", () => {

    // When the coverage filter removes every channel, there is nothing actionable to tell the user, so the diagnostic stays silent rather than logging an empty list.
    const suffix = "-yttv";
    const knownSelectors = Object.entries(CHANNELS).filter(([key]) => key.endsWith(suffix)).map(([ , channel ]) => channel.channelSelector)
      .filter((selector): selector is string => (typeof selector === "string") && (selector.length > 0));

    assert.ok(knownSelectors.length > 0, "the CHANNELS single source of truth still defines preset channels for the " + suffix + " suffix");

    logAvailableChannels({ availableChannels: [knownSelectors[0] ?? ""], channelName: "Whatever", guideUrl: "https://guide.example",
      presetSuffix: suffix, providerName: "Covered Provider" });

    assert.equal(captured.filter((line) => line.message.includes("Covered Provider")).length, 0, "a fully-covered channel list produces no diagnostic");
  });
});

describe("createEmptyDiscoveryGuard", () => {

  // The guard's warning is emitted through the module-singleton LOG, so the streak length it reports is read back off the log emitter the same way the
  // logAvailableChannels tests read theirs. The subscription is installed per test and torn down after so one test's output cannot leak into another's counts.
  let captured: LogEntry[];

  let unsubscribe: () => void;

  beforeEach(() => {

    captured = [];
    unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });
  });

  afterEach(() => {

    unsubscribe();
  });

  test("withholds the recovery signal until the streak reaches the threshold", () => {

    // Recovery discards the provider's caches and reloads the page, so a single empty discovery - which an unusually slow guide render can produce on its own -
    // must not trigger it. The guard reports true only once the streak is long enough that a slow render stops being a plausible explanation.
    const guard = createEmptyDiscoveryGuard("Test Provider");

    assert.equal(guard.recordEmpty(), false, "the first empty discovery does not call for recovery");
    assert.equal(guard.recordEmpty(), false, "the second empty discovery does not call for recovery");
    assert.equal(guard.recordEmpty(), true, "the third consecutive empty discovery calls for recovery");
  });

  test("keeps calling for recovery on every consecutive empty discovery past the threshold", () => {

    // The signal is "at or past the threshold", never "exactly at it". A guide that stays degraded has to be retried on each subsequent empty load rather than
    // getting a single attempt and then being left alone forever, which is what an equality check against the threshold would produce.
    const guard = createEmptyDiscoveryGuard("Test Provider");

    guard.recordEmpty();
    guard.recordEmpty();
    guard.recordEmpty();

    assert.equal(guard.recordEmpty(), true, "the fourth consecutive empty discovery still calls for recovery");
    assert.equal(guard.recordEmpty(), true, "the fifth consecutive empty discovery still calls for recovery");
  });

  test("restarts the streak on reset so the next recovery needs a fresh run of empty discoveries", () => {

    // A successful discovery and a browser restart both resolve the degraded state the streak stands for, so the count has to start over. Without that, a
    // provider that fails occasionally would accumulate its way into recovering on every single empty load.
    const guard = createEmptyDiscoveryGuard("Test Provider");

    guard.recordEmpty();
    guard.recordEmpty();
    guard.reset();

    assert.equal(guard.recordEmpty(), false, "the first empty discovery after a reset starts a new streak");
    assert.equal(guard.recordEmpty(), false, "the second empty discovery after a reset is still below the threshold");
    assert.equal(guard.recordEmpty(), true, "the threshold is reached again only after a full fresh streak");
  });

  test("counts each provider independently", () => {

    // Every strategy holds its own guard. Spectrum sliding into a degraded guide must not push YouTube TV toward a recovery it has no reason to run, which a
    // single shared counter would do.
    const spectrum = createEmptyDiscoveryGuard("Spectrum TV");
    const youtubeTv = createEmptyDiscoveryGuard("YouTube TV");

    spectrum.recordEmpty();
    spectrum.recordEmpty();

    assert.equal(youtubeTv.recordEmpty(), false, "the second guard starts its own streak rather than inheriting the first guard's count");
    assert.equal(spectrum.recordEmpty(), true, "the first guard reaches the threshold on its own third empty discovery");
  });

  test("warns with the provider name and the running streak length on every empty discovery", () => {

    // This warning is the operator's only view of a guide sliding into a degraded state, so it has to name the provider and say how deep the streak already is.
    const guard = createEmptyDiscoveryGuard("Test Provider");

    guard.recordEmpty();
    guard.recordEmpty();

    const warnings = captured.filter((line) => (line.level === "warn") && line.message.includes("Test Provider"));

    assert.equal(warnings.length, 2, "one warning is emitted per empty discovery");
    assert.match(firstOf(warnings, "warning").message, /\(1 consecutive\)/, "the first warning reports a streak of one");
    assert.match(nthOf(warnings, 1, "warning").message, /\(2 consecutive\)/, "the second warning reports a streak of two");
  });
});

describe("attemptGuideRecovery", () => {

  // Stand-in for a provider's own raw channel shape. The routine counts the discovered entries but never reads inside them, so any object shape serves.
  const twoChannels = [ { name: "Alpha" }, { name: "Beta" } ];

  /* RejectingSendSession is the canonical CDP session fake with a Storage.clearDataForOrigin that the browser refuses. Subclassing rather than hand-rolling a
   * session keeps detachCalls and the sent record behaving exactly as every other CDP test sees them, which is what the release assertions read.
   */
  class RejectingSendSession extends FakeCdpSession {

    public override async send(): Promise<unknown> {

      await Promise.resolve();

      throw new Error("clear rejected");
    }
  }

  /* RejectingDetachSession is the canonical fake with a release that fails, which is what a page torn down mid-recovery produces. It still counts the attempt
   * through the base implementation before rejecting, so a test can assert both that the release was tried and that its failure went nowhere.
   */
  class RejectingDetachSession extends FakeCdpSession {

    public override async detach(): Promise<void> {

      await super.detach();

      throw new Error("detach rejected");
    }
  }

  // The clear-failure warning is emitted through the module-singleton LOG, so the tests that count it read it back off the log emitter.
  let captured: LogEntry[];

  let unsubscribe: () => void;

  beforeEach(() => {

    captured = [];
    unsubscribe = subscribeToLogs((entry) => { captured.push(entry); });
  });

  afterEach(() => {

    unsubscribe();
  });

  /* makeRecoveryPage returns a Page-shaped stub carrying the surfaces the recovery routine touches, plus a record of what it did with them: the CDP session it
   * was handed, the URLs it navigated to, and the selectors it waited on. Any stage can be made to reject so a test can fail exactly one step of the
   * choreography and assert the routine's response to it.
   */
  interface RecoveryPageOptions {

    // Makes page.createCDPSession reject, standing in for a browser that will not open an auxiliary session.
    readonly createFails?: boolean;

    // Makes page.goto reject, standing in for a guide reload that never lands.
    readonly gotoFails?: boolean;

    // Holds page.goto open, standing in for a guide reload that never finishes and shows no progress.
    readonly gotoHeld?: boolean;

    // Makes browser.pages() reject, standing in for a browser that cannot report what it has open.
    readonly pagesFails?: boolean;

    // Makes page.waitForSelector reject, standing in for a grid that never renders within the timeout.
    readonly selectorFails?: boolean;

    // The CDP session page.createCDPSession hands out. Defaults to a plain canonical fake; tests that need a failing command supply a subclass.
    readonly session?: FakeCdpSession;

    // Other pages the browser reports as open alongside the recovering page. Defaults to none, so the default page is alone on its origin and the clear runs.
    readonly siblingPages?: readonly Page[];
  }

  interface RecoveryPage {

    // The options of every navigation, in the order of navigations.
    readonly gotoOptions: unknown[];

    // Every page event a listener was registered for, in order, which tells a load ending at the load event from one listening for an earlier readiness.
    readonly listenedEvents: string[];

    // Every URL the routine navigated to, in order.
    readonly navigations: string[];

    // The Page-shaped stub to hand the routine.
    readonly page: Page;

    // The options of every selector wait, in the order of selectors.
    readonly selectorOptions: unknown[];

    // Every selector the routine waited on, in order.
    readonly selectors: string[];

    // The CDP session the stub hands out, carrying the sent record and the detach counter.
    readonly session: FakeCdpSession;
  }

  function makeRecoveryPage(options: RecoveryPageOptions = {}): RecoveryPage {

    const gotoOptions: unknown[] = [];
    const listenedEvents: string[] = [];
    const navigations: string[] = [];
    const selectorOptions: unknown[] = [];
    const selectors: string[] = [];
    const session = options.session ?? new FakeCdpSession(null);

    // What browser.pages() reports. It is filled in after the page stub exists so the recovering page can be its own first entry, which is what the default
    // arrangement needs: a browser holding only the page being recovered, where the sibling gate finds nothing and the clear proceeds.
    const openPages: Page[] = [];

    const page = {

      browser: (): Browser => ({

        pages: async (): Promise<Page[]> => {

          await Promise.resolve();

          if(options.pagesFails) {

            throw new Error("pages enumeration rejected");
          }

          return openPages;
        }
      } as unknown as Browser),
      createCDPSession: async (): Promise<CDPSession> => {

        await Promise.resolve();

        if(options.createFails) {

          throw new Error("session creation rejected");
        }

        return session as unknown as CDPSession;
      },
      goto: async (url: string, loadOptions: unknown): Promise<null> => {

        gotoOptions.push(loadOptions);
        navigations.push(url);

        if(options.gotoHeld) {

          return new Promise<null>(() => { /* The reload never finishes. */ });
        }

        await Promise.resolve();

        if(options.gotoFails) {

          throw new Error("navigation rejected");
        }

        return null;
      },

      // The shared load's page wait listens on the page for its life, and nothing here raises an event, so a registration is answered with only its event
      // recorded.
      off: (): Page => page,
      on: (event: string): Page => {

        listenedEvents.push(event);

        return page;
      },

      // The recovering page sits on the origin under test. It has to, for the sibling gate's identity exclusion to mean anything: a gate that excluded pages by
      // URL instead would find this page matching and refuse every clear.
      url: (): string => "https://guide.example/guide",
      waitForSelector: async (selector: string, waitOptions: unknown): Promise<null> => {

        selectorOptions.push(waitOptions);
        selectors.push(selector);

        await Promise.resolve();

        if(options.selectorFails) {

          throw new Error("selector wait timed out");
        }

        return null;
      }
    } as unknown as Page;

    openPages.push(page, ...(options.siblingPages ?? []));

    return { gotoOptions, listenedEvents, navigations, page, selectorOptions, selectors, session };
  }

  // makeOpenPage returns a bare page stub that reports the given URL, standing in for some other tab the browser happens to have open.
  function makeOpenPage(url: string): Page {

    return { url: (): string => url } as unknown as Page;
  }

  // makeDiscover returns a discovery stub that records the pages it was called with, so a test can prove re-discovery ran against the page that was reloaded
  // rather than inferring it from the return value alone.
  function makeDiscover(result: { name: string }[]): { calls: Page[]; discover: (page: Page) => Promise<{ name: string }[]> } {

    const calls: Page[] = [];

    const discover = async (page: Page): Promise<{ name: string }[]> => {

      calls.push(page);

      return result;
    };

    return { calls, discover };
  }

  // runRecovery drives the routine with one fixed set of provider options so each test reads as the single thing it is asserting rather than repeating the
  // options object six times.
  async function runRecovery(page: Page, discover: (page: Page) => Promise<{ name: string }[]>): Promise<{ name: string }[]> {

    return await attemptGuideRecovery(page, {

      discover,
      origin: "https://guide.example",
      providerName: "Test Provider",
      reloadUrl: "https://guide.example/guide",
      storageTypes: "cache_storage",
      waitSelector: "li.channel-row"
    });
  }

  test("clears the caller's origin, reloads the guide, waits for the grid, and returns the re-discovered channels", async () => {

    // The full choreography in order. The CDP command is asserted with the caller's own origin and storage types because those are the provider policy the
    // chassis exists to carry: a chassis that cleared a hardcoded origin would silently clear the wrong site for every provider but the first.
    const { navigations, page, selectorOptions, selectors, session } = makeRecoveryPage();
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, twoChannels, "the routine returns whatever re-discovery found");
    assert.deepEqual(session.sent, [{ method: "Storage.clearDataForOrigin", params: { origin: "https://guide.example", storageTypes: "cache_storage" } }],
      "exactly one clear is issued, carrying the caller's origin and storage types");
    assert.deepEqual(navigations, ["https://guide.example/guide"], "the guide is reloaded once, at the caller's reload URL");
    assert.deepEqual(selectors, ["li.channel-row"], "the routine waits for the caller's grid selector");
    assert.deepEqual(Object.keys(firstOf(selectorOptions, "grid wait") as object), [ "signal", "timeout" ],
      "through the shared guide wait, which hands the element wait its slice's signal");
    assert.equal((firstOf(selectorOptions, "grid wait") as { timeout: number }).timeout, 0, "with Puppeteer's timer off");
    assert.deepEqual(calls, [page], "re-discovery runs against the reloaded page");

    const outcome = captured.find((line) => line.message.includes("guide recovery succeeded"));

    assert.ok(outcome, "a successful recovery reports itself");
    assert.equal(outcome.level, "info", "success is reported at info, not as a warning");
    assert.match(outcome.message, /Test Provider guide recovery succeeded - discovered 2 channels after clearing site data\./,
      "the success message names the provider and the channel count it recovered");
  });

  test("returns empty and never navigates when the CDP session cannot be created", async () => {

    // A createCDPSession failure is caught, not propagated. Nothing downstream of the strategy has a catch for it, so letting it escape would turn a recoverable
    // degraded guide into an unhandled rejection.
    const { navigations, page } = makeRecoveryPage({ createFails: true });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "a session that cannot be created ends recovery with an empty result");
    assert.deepEqual(navigations, [], "the guide is not reloaded when the clear never happened");
    assert.deepEqual(calls, [], "re-discovery does not run");
  });

  test("returns empty and never navigates when the clear command is refused", async () => {

    const { navigations, page } = makeRecoveryPage({ session: new RejectingSendSession(null) });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "a refused clear ends recovery with an empty result");
    assert.deepEqual(navigations, [], "the guide is not reloaded when the clear failed");
    assert.deepEqual(calls, [], "re-discovery does not run");
  });

  test("returns empty when the guide reload fails", async () => {

    // The clear succeeded here, so the failure lands squarely on the navigation and the routine stops before waiting for a grid that was never re-requested.
    const { page, selectors } = makeRecoveryPage({ gotoFails: true });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "a failed reload ends recovery with an empty result");
    assert.deepEqual(selectors, [], "the routine does not wait for the grid on a page it could not reload");
    assert.deepEqual(calls, [], "re-discovery does not run");
  });

  test("returns empty when the guide reload gives up at the navigation timeout, warning with the give-up", async (t) => {

    // The reload runs while a tune waits, so its ceiling is the navigation timeout. A guide that never reloads and shows no progress gives up there, before the
    // stall window, and recovery answers it as any failed reload, its warning carrying the give-up.
    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const { gotoOptions, listenedEvents, page, selectors } = makeRecoveryPage({ gotoHeld: true });
    const { calls, discover } = makeDiscover(twoChannels);
    const recovery = runRecovery(page, discover);

    await immediate();

    // The load's ceiling shows in its goto's own timer and its readiness in the events it listens for, both read before the clock moves, so a reload under any
    // other ceiling or readiness fails here by name.
    assert.deepEqual(gotoOptions, [{ timeout: CONFIG.streaming.navigationTimeout + NAVIGATION_RELEASE_MARGIN_MS }],
      "the guide reloads under a ceiling of the navigation timeout, the goto's timer just past it");
    assert.ok(!listenedEvents.includes("domcontentloaded"), "and ends at the load event, listening for no earlier readiness");

    t.mock.timers.tick(CONFIG.streaming.navigationTimeout);

    assert.deepEqual(await recovery, [], "a reload that gave up ends recovery with an empty result");
    assert.deepEqual(selectors, [], "the routine does not wait for the grid on a page that did not reload");
    assert.deepEqual(calls, [], "re-discovery does not run");

    const failure = captured.find((line) => line.message.startsWith("Failed to reload Test Provider guide after clearing site data"));

    assert.equal(failure?.message, "Failed to reload Test Provider guide after clearing site data: The wait for the page at https://guide.example/guide to load " +
      "reached its " + formatProseDuration(CONFIG.streaming.navigationTimeout, { beforeNoun: true }) + " limit; the page showed no activity.",
    "the warning carries the give-up at the navigation timeout");
  });

  test("returns empty when the guide grid never renders after the reload", async () => {

    const { navigations, page } = makeRecoveryPage({ selectorFails: true });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "a grid that never renders ends recovery with an empty result");
    assert.deepEqual(navigations, ["https://guide.example/guide"], "the reload still happened before the wait gave up");
    assert.deepEqual(calls, [], "re-discovery does not run against a guide that never rendered");
  });

  test("returns empty when re-discovery finds nothing on the reloaded guide", async () => {

    // The clear and reload can both succeed and still leave an empty guide. That is a completed recovery attempt that failed, not an error, so it returns the
    // empty result and leaves the caller's own empty-guide handling to decide what happens next.
    const { page } = makeRecoveryPage();
    const { calls, discover } = makeDiscover([]);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "recovery that revives nothing returns an empty result");
    assert.equal(calls.length, 1, "re-discovery ran exactly once");

    const outcome = captured.find((line) => line.message.includes("still empty after clearing site data"));

    assert.ok(outcome, "a recovery that revived nothing says so");
    assert.equal(outcome.level, "warn", "an unrevived guide is reported as a warning");
    assert.match(outcome.message, /Test Provider guide still empty after clearing site data\./, "the message names the provider");
  });

  test("releases the CDP session when the clear command is refused", async () => {

    // The failure path is the one that has to hold: a refused clear returns early, and without a release keyed off the block's exit rather than its happy path,
    // every failed recovery on a page that outlives it strands one more attached session.
    const session = new RejectingSendSession(null);
    const { page } = makeRecoveryPage({ session });
    const { discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(channels, [], "the refused clear still ends recovery with an empty result");
    assert.equal(session.detachCalls, 1, "the session is released even though the clear failed");
  });

  test("releases the CDP session exactly once when the clear succeeds", async () => {

    const { navigations, page, session } = makeRecoveryPage();
    const { discover } = makeDiscover(twoChannels);

    await runRecovery(page, discover);

    assert.equal(session.detachCalls, 1, "the session is released once on the success path");
    assert.deepEqual(navigations, ["https://guide.example/guide"], "releasing the session does not cost the reload that follows it");
  });

  test("attempts no release when the session was never created, and reports the clear failure once", async () => {

    // There is nothing to detach when creation itself failed, so the guarded release has to stay quiet rather than reaching through an empty binding. The single
    // warning asserts the other half of that path: a creation failure is caught and reported as a clear failure exactly once, not propagated and not double-logged.
    const session = new FakeCdpSession(null);
    const { page } = makeRecoveryPage({ createFails: true, session });
    const { discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    const failures = captured.filter((line) => (line.level === "warn") && line.message.includes("Failed to clear Test Provider site data"));

    assert.deepEqual(channels, [], "a creation failure returns an empty result rather than escaping the routine");
    assert.equal(session.detachCalls, 0, "no release is attempted for a session that was never created");
    assert.equal(failures.length, 1, "the clear failure is reported exactly once");
  });

  test("swallows a release that itself fails", async () => {

    // The release is dispatched and not awaited, so a page that went away mid-recovery makes it reject with nobody waiting. That rejection has to be absorbed at
    // the dispatch site: it must neither escape as an unhandled rejection nor change what the routine returns.
    const restore = assertNoUnhandledRejections();
    const session = new RejectingDetachSession(null);
    const { page } = makeRecoveryPage({ session });
    const { discover } = makeDiscover(twoChannels);

    try {

      const channels = await runRecovery(page, discover);

      assert.equal(session.detachCalls, 1, "the release was attempted");
      assert.deepEqual(channels, twoChannels, "a failing release neither throws nor changes the recovered channels");
    } finally {

      restore();
    }
  });

  test("skips the clear and reloads only when another live page shares the origin", async () => {

    // Storage.clearDataForOrigin discards storage the whole origin shares, so clearing here would pull a sibling stream's caching layers out from under it
    // mid-playback. One stream's degraded guide must not become every co-tuned stream's problem, so recovery gives up the clear and keeps the reload.
    const { navigations, page, selectors, session } = makeRecoveryPage({ siblingPages: [makeOpenPage("https://guide.example/watch/espn")] });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(session.sent, [], "no clear is issued while a sibling shares the origin");
    assert.deepEqual(navigations, ["https://guide.example/guide"], "the reload still runs, since it is page-scoped and costs the sibling nothing");
    assert.deepEqual(selectors, ["li.channel-row"], "the routine still waits for the grid after the reload");
    assert.deepEqual(calls, [page], "re-discovery still runs");
    assert.deepEqual(channels, twoChannels, "reload-only recovery still returns whatever it found");

    const refusal = captured.find((line) => (line.level === "warn") && line.message.includes("other open pages share the origin"));

    assert.ok(refusal, "the skip is logged rather than being silent");
    assert.match(refusal.message, /Test Provider/, "the refusal names the provider");
    assert.match(refusal.message, /\(1\)/, "the refusal reports how many pages share the origin");

    assert.equal(captured.filter((line) => line.message.includes("Clearing Test Provider cached site data")).length, 0,
      "the clear is not announced on a path that does not clear");
  });

  test("counts a sibling by identity, not by URL, so a second page on the same URL still blocks the clear", async () => {

    // Two pages can legitimately sit on the same URL - two streams tuned to the same guide. Only the page being recovered is exempt from the count, and it is
    // exempt because it is that object, not because its URL matches.
    const { page, session } = makeRecoveryPage({ siblingPages: [makeOpenPage("https://guide.example/guide")] });
    const { discover } = makeDiscover(twoChannels);

    await runRecovery(page, discover);

    assert.deepEqual(session.sent, [], "a URL-identical sibling is still a sibling and still blocks the clear");
  });

  test("clears when the recovering page is the only page on its origin", async () => {

    // The mirror of the case above: the recovering page matches the origin too, and excluding it by identity is what lets a lone page still get its clear. A
    // gate that matched on URL would refuse here and no provider would ever recover.
    const { page, session } = makeRecoveryPage();
    const { discover } = makeDiscover(twoChannels);

    await runRecovery(page, discover);

    assert.equal(session.sent.length, 1, "the clear proceeds when nothing else shares the origin");
    assert.equal(captured.filter((line) => line.message.includes("Not clearing")).length, 0, "no refusal is logged on the path that clears");
    assert.equal(captured.filter((line) => line.message.includes("Clearing Test Provider cached site data to recover from empty guide.")).length, 1,
      "the clear is announced exactly once, on the path that performs it");
  });

  test("ignores open pages on other origins and pages whose URL does not parse", async () => {

    // The browser normally holds unrelated tabs. Only pages actually sharing the origin can be hurt by the clear, and a page whose URL cannot be read has no
    // origin to share, so neither kind may block recovery.
    const siblingPages = [ makeOpenPage("https://elsewhere.example/live"), makeOpenPage("about:blank"), makeOpenPage("") ];
    const { page, session } = makeRecoveryPage({ siblingPages });
    const { discover } = makeDiscover(twoChannels);

    await runRecovery(page, discover);

    assert.equal(session.sent.length, 1, "unrelated and unreadable pages do not block the clear");
  });

  test("skips the clear and reloads only when the open pages cannot be enumerated", async () => {

    // With no way to tell whether a sibling is out there, protecting healthy streams outranks maximizing this stream's recovery odds. The dedicated message
    // says so without a count, since there is no count to report.
    const { navigations, page, session } = makeRecoveryPage({ pagesFails: true });
    const { calls, discover } = makeDiscover(twoChannels);

    const channels = await runRecovery(page, discover);

    assert.deepEqual(session.sent, [], "no clear is issued when the page list could not be read");
    assert.deepEqual(navigations, ["https://guide.example/guide"], "the reload still runs");
    assert.deepEqual(calls, [page], "re-discovery still runs");
    assert.deepEqual(channels, twoChannels, "reload-only recovery still returns whatever it found");

    const refusal = captured.find((line) => (line.level === "warn") && line.message.includes("could not be enumerated"));

    assert.ok(refusal, "the skip is logged with the dedicated no-count message");
    assert.match(refusal.message, /Test Provider/, "the refusal names the provider");
  });
});

describe("untilCountHolds", () => {

  for(const [ reads, counts, expected ] of [
    [ 1, [ 3, 3 ], [ false, true ] ],
    [ 1, [ 3, 4, 4 ], [ false, false, true ] ],
    [ 1, [ 0, 0 ], [ false, true ] ],
    [ 1, [ 5, 4, 4 ], [ false, false, true ] ],
    [ 4, [ 4, 4, 4, 4 ], [ false, false, false, false ] ],
    [ 4, [ 4, 4, 4, 4, 4 ], [ false, false, false, false, true ] ],
    [ 4, [ 4, 4, 4, 8, 8, 8, 8, 8 ], [ false, false, false, false, false, false, false, true ] ]
  ] as const) {

    test("holding for " + String(reads) + " over " + counts.join(", "), () => {

      const holds = untilCountHolds(reads);

      assert.deepEqual(counts.map((count) => holds(count)), expected);
    });
  }
});

describe("settleGuideRead", () => {

  /**
   * Builds a read answering one row per count the sequence names, the last count repeating, and a count of how many reads it made.
   * @param counts - How many rows each successive read finds.
   * @returns The read and the count.
   */
  function readsOf(counts: readonly number[]): { read: () => Promise<number[]>; reads: () => number } {

    let reads = 0;

    return { read: async (): Promise<number[]> => Array.from({ length: counts[Math.min(reads++, counts.length - 1)] ?? 0 }, (_, row) => row), reads: () => reads };
  }

  test("answers the last read, settled, once its count has held for a second of reads", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const { read, reads } = readsOf([ 1, 3, 3 ]);
    const answer = await settleOnMockTimers(settleGuideRead({ describe: "the guide", page: makeFakePage({ documentReadyState: "complete" }).page, read }),
      { stepMs: 50, timers: t.mock.timers });

    assert.deepEqual(answer, { rows: [ 0, 1, 2 ], settled: true });
    assert.equal(reads(), 6, "the first read, the change, and the four that repeated it");
    assert.equal(Date.now(), 1250, "at the cadence's five sleeps");
  });

  test("holds while what the row names counts is still changing, though the rows stand", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const named = [ 0, 0, 1, 1, 1, 1, 1 ];

    let reads = 0;

    const { rows } = await settleOnMockTimers(settleGuideRead<{ name: number }>({ count: (found) => found.reduce((sum, row) => sum + row.name, found.length),
      describe: "the guide", page: makeFakePage({ documentReadyState: "complete" }).page,
      read: async (): Promise<{ name: number }[]> => [{ name: named[reads++] ?? 1 }] }),
    { stepMs: 50, timers: t.mock.timers });

    assert.deepEqual(rows, [{ name: 1 }], "the name that arrived after the row was read");
    assert.equal(reads, 7, "the count's change started the quiet window over");
  });

  test("under a stream a guide still changing gives up at the video timeout, answering the last read, unsettled, with one warning", async (t) => {

    t.mock.timers.enable({ apis: [ "setTimeout", "Date" ], now: 0 });

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });

    let reads = 0;

    const answer = await settleOnMockTimers(runWithStreamContext({ streamId: "settle-lapse" }, async () => settleGuideRead({ describe: "the guide to fill in",
      page: makeFakePage({ documentReadyState: "complete" }).page, read: async (): Promise<number[]> => Array.from({ length: ++reads }, (_, row) => row) })),
    { maxSteps: 200, stepMs: 500, timers: t.mock.timers });

    assert.equal(answer.settled, false, "the count never held");
    assert.equal(answer.rows.length, reads, "the answer is the last read");
    assert.equal(Date.now(), CONFIG.streaming.videoTimeout, "at the tune's window");
    assert.deepEqual(warn.mock.calls.map((call) => call.arguments), [[
      "The wait for %s gave up with the guide still changing, so this read stays short of the whole lineup.", "the guide to fill in" ]],
    "and one warning names what it waited for");
  });

  test("a read that rejects ends the wait with its own rejection", async () => {

    await assert.rejects(settleGuideRead({ describe: "the guide", page: makeFakePage({ documentReadyState: "complete" }).page,
      read: async (): Promise<number[]> => { throw new Error("The page read failed."); } }), /The page read failed/);
  });
});

describe("walkIntoDraft - what its answer says about the lineup", () => {

  const READ: DiscoveredChannel[] = [{ channelSelector: "Stub", name: "Stub" }];

  /**
   * Runs one walk over a fresh cache on an open page.
   * @param options - The channels the walk answers, and whether it marks its draft.
   * @returns The walk's answer.
   */
  async function walkOver({ channels, marks }: { channels: DiscoveredChannel[]; marks: boolean }): Promise<GuideLineup> {

    return walkIntoDraft({ cache: createProviderChannelCache<DiscoveredChannel>((entry) => entry), listeners: () => ({}), page: makeFakePage().page,
      walk: async (draft): Promise<DiscoveredChannel[]> => {

        for(const channel of READ) {

          draft.map.set(channel.name, channel);
        }

        if(marks) {

          draft.markComplete();
        }

        return channels;
      } });
  }

  test("a walk that marks its draft and found channels answers them as the whole lineup", async () => {

    assert.deepEqual(await walkOver({ channels: READ, marks: true }), { channels: READ, complete: true });
  });

  test("a walk that leaves its draft unmarked answers its channels short of the whole lineup", async () => {

    assert.deepEqual(await walkOver({ channels: READ, marks: false }), { channels: READ, complete: false });
  });

  test("a walk that marks its draft and lists no channel answers false, as a fold that lists nothing playable does", async () => {

    assert.deepEqual(await walkOver({ channels: [], marks: true }), { channels: [], complete: false });
  });
});

describe("waitOnGuide", () => {

  // The stream the tune rows run under, as every tune does.
  const TUNE_STREAM = "shared-guide-wait";

  /**
   * Tracks a promise's outcome, so a row can move the clock and read whether it has settled without awaiting it.
   * @param promise - The promise.
   * @returns A reader answering "pending" while it runs, its value once it resolves, and its error once it rejects.
   */
  function track(promise: Promise<unknown>): () => unknown {

    let outcome: unknown = "pending";

    promise.then((value) => { outcome = value; }, (error: unknown) => { outcome = error; });

    return (): unknown => outcome;
  }

  /**
   * Moves the row's clock and lets every continuation the move released run.
   * @param clock - The row's clock.
   * @param ms - How far to move it.
   */
  async function tick(clock: TestClock, ms: number): Promise<void> {

    clock.advance(ms);

    await immediate();
    await immediate();
  }

  /**
   * Moves the row's clock in steps, raising a request on the page after each, so the page keeps making progress the whole way.
   * @param clock - The row's clock.
   * @param fake - The page double.
   * @param ms - How far to move the clock.
   */
  async function tickBusy(clock: TestClock, fake: FakePage, ms: number): Promise<void> {

    for(let moved = 0; moved < ms; moved += 5000) {

      // eslint-disable-next-line no-await-in-loop -- Each step lets the wait read the request before the clock moves on.
      await tick(clock, Math.min(5000, ms - moved));
      fake.emit("request", makePageRequest({ url: "https://guide.example/beacon" }));
    }
  }

  /**
   * Starts a guide wait for an element that never renders, under the tune's stream when the row asks for one, on the row's clock.
   * @param clock - The row's clock, which the wait and the page double are handed.
   * @param options - The caller's signal, whether the wait runs under the tune's stream, and the window the wait names.
   * @returns The page double and the wait's outcome reader.
   */
  function startWait(clock: TestClock, options: { signal?: AbortSignal; tune?: boolean; windowMs?: number } = {}): { fake: FakePage; outcome: () => unknown } {

    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    const wait = async (): Promise<void> => waitOnGuide({ clock, describe: "the test guide", page: fake.page, ready: untilSelector(fake.page, "li.channel-row"),
      signal: options.signal, windowMs: options.windowMs });

    return { fake, outcome: track((options.tune === true) ? runWithStreamContext({ streamId: TUNE_STREAM }, wait) : wait()) };
  }

  test("on a tune, holds the video timeout as its ceiling and its stall window, so a busy page that never renders the guide gives up there", async () => {

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock, { tune: true });

    await tickBusy(clock, fake, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the busy page holds the wait up to the video timeout");

    await tick(clock, 1);

    const error = outcome();

    assert.ok(isPageWaitError(error), "where the wait gives up with the page wait's give-up");
    assert.equal(error.kind, "ceiling", "at its ceiling");
    assert.equal(error.elapsedMs, CONFIG.streaming.videoTimeout, "one video timeout in");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");
  });

  test("on a tune, ends at once when the tune's stream ends, leaving no listener and no timer behind", async (t) => {

    const controller = new AbortController();
    const debug = t.mock.method(LOG, "debug", () => { /* Captured through the mock. */ });

    registerAbortController(TUNE_STREAM, controller);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock, { tune: true });

    await tick(clock, 1000);

    assert.equal(getEventListeners(controller.signal, "abort").length, 1, "precondition: the wait listens to the stream's signal");

    controller.abort(new Error("The stream ended."));
    await tick(clock, 0);

    assert.equal((outcome() as Error).message, "The stream ended.", "the stream's end ends the wait at once, with the stream's reason");
    assert.equal(fake.listeners.length, 0, "the wait left no listener on the page");
    assert.equal(getEventListeners(controller.signal, "abort").length, 0, "nor on the stream's signal");

    await tick(clock, DISCOVERY_WALK_TIMEOUT);

    assert.equal(debug.mock.calls.filter((call) => call.arguments[0] === "browser:pageWait").length, 0, "and no timer of the wait fired after it ended");
  });

  test("on a tune, ends at once when the page closes", async () => {

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock, { tune: true });

    await tick(clock, 1000);
    fake.emit("close");
    await tick(clock, 0);

    assert.equal((outcome() as Error).message, "Target closed while waiting for the test guide.", "the page's close ends the wait at once");
  });

  test("on a background read, holds while the page makes progress past the video timeout, up to the walk's budget", async () => {

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock);

    await tickBusy(clock, fake, DISCOVERY_WALK_TIMEOUT - 1);

    assert.equal(outcome(), "pending", "the busy page holds the wait past the video timeout, to the walk's budget");

    await tick(clock, 1);

    const error = outcome();

    assert.ok(isPageWaitError(error), "where the wait gives up with the page wait's give-up");
    assert.equal(error.kind, "ceiling", "at its ceiling");
    assert.equal(error.elapsedMs, DISCOVERY_WALK_TIMEOUT, "the walk's budget in");
  });

  test("on a background read, gives a page that shows no progress up at the video timeout", async () => {

    const clock = new TestClock();
    const { outcome } = startWait(clock);

    await tick(clock, CONFIG.streaming.videoTimeout - 1);

    assert.equal(outcome(), "pending", "the quiet page holds the wait for the stall window");

    await tick(clock, 1);

    const error = outcome();

    assert.ok(isPageWaitError(error), "where the wait gives up with the page wait's give-up");
    assert.equal(error.kind, "stalled", "on the stall");
  });

  test("a named window holds as the ceiling and the stall window on a tune and a background read alike", async () => {

    for(const tune of [ true, false ]) {

      const clock = new TestClock();
      const { fake, outcome } = startWait(clock, { tune, windowMs: 5000 });

      // eslint-disable-next-line no-await-in-loop -- Each path's wait runs on its own clock in turn.
      await tickBusy(clock, fake, 4999);

      assert.equal(outcome(), "pending", "the busy page holds the wait to its window, " + (tune ? "on a tune" : "on a background read"));

      // eslint-disable-next-line no-await-in-loop -- Each path's wait runs on its own clock in turn.
      await tick(clock, 1);

      assert.equal((outcome() as PageWaitError).elapsedMs, 5000, "and the wait gives up there, " + (tune ? "on a tune" : "on a background read"));
    }
  });

  test("the caller's own signal ends the wait beside the tune's stream, and a joined wait that ends otherwise leaves nothing on the signal it joined", async (t) => {

    /* The stream's signal and the caller's join into one signal the wait listens on, and the join adds no listener to the signals it joins, so the joined
     * signal is where the wait's own cleanup shows. The row reads each joined signal off the join as the join builds it. A wait the joined signal ends loses
     * its once-only listener with the abort, so the cleanup that can fail is a joined wait's that ends any other way, here at its window.
     */
    const stream = new AbortController();
    const caller = new AbortController();
    const joins: { joined: AbortSignal; sources: AbortSignal[] }[] = [];
    const join = AbortSignal.any.bind(AbortSignal);
    const joinedFor = (signal: AbortSignal): AbortSignal | undefined => joins.find(({ sources }) => sources.includes(signal) &&
      sources.includes(stream.signal))?.joined;

    t.mock.method(AbortSignal, "any", (sources: AbortSignal[]): AbortSignal => {

      const joined = join(sources);

      joins.push({ joined, sources });

      return joined;
    });
    registerAbortController(TUNE_STREAM, stream);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock, { signal: caller.signal, tune: true });

    await tick(clock, 1000);

    const joined = joinedFor(caller.signal);

    assert.ok(joined, "precondition: the wait joined the stream's signal and the caller's");
    assert.equal(getEventListeners(joined, "abort").length, 1, "precondition: the wait listens on the joined signal");

    caller.abort(new Error("The pass superseded the wait."));
    await tick(clock, 0);

    assert.equal((outcome() as Error).message, "The pass superseded the wait.", "the caller's signal ends the wait with its reason");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");

    const live = new AbortController();
    const windowClock = new TestClock();
    const { outcome: windowOutcome } = startWait(windowClock, { signal: live.signal, tune: true, windowMs: 5000 });

    await tick(windowClock, 0);

    const windowJoined = joinedFor(live.signal);

    assert.ok(windowJoined && (getEventListeners(windowJoined, "abort").length === 1), "precondition: a second joined wait listens on its own joined signal");

    await tick(windowClock, 5000);

    assert.ok(isPageWaitError(windowOutcome()), "precondition: that wait gave up at its window, with neither signal aborted");
    assert.equal(getEventListeners(windowJoined, "abort").length, 0, "and took its listener off the signal it joined");
  });

  test("the tune's stream ends a wait that also carries the caller's own signal", async (t) => {

    // A profile pass hands every wait it races a signal of its own, so a raced guide wait runs on the joined path, and the stream's end ends it at once there.
    const stream = new AbortController();
    const caller = new AbortController();

    registerAbortController(TUNE_STREAM, stream);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock, { signal: caller.signal, tune: true });

    await tick(clock, 1000);
    stream.abort(new Error("The stream ended."));
    await tick(clock, 0);

    assert.equal((outcome() as Error).message, "The stream ended.", "the stream's end ends the wait at once with its reason, the caller's signal still live");
    assert.equal(fake.listeners.length, 0, "and the wait left nothing on the page");
  });

  test("an element readiness waits with each slice's signal, Puppeteer's timer off, and visible only when asked", () => {

    const fake = makeFakePage();
    const slice = new AbortController();

    void untilSelector(fake.page, "li.channel-row")({ signal: slice.signal, timeoutMs: 1000 });
    void untilSelector(fake.page, "li.channel-row", { visible: true })({ signal: slice.signal, timeoutMs: 1000 });

    assert.deepEqual(fake.selectorWaits.map((call) => call.args), [ [ "li.channel-row", { signal: slice.signal, timeout: 0 } ],
      [ "li.channel-row", { signal: slice.signal, timeout: 0, visible: true } ] ], "each wait takes the slice's signal with its own timer off");
  });

  test("a read readiness reads on its cadence until a read answers, and rejects with its slice's reason when the slice ends", async () => {

    const clock = new TestClock();
    const answers = [ 0, 0, 2 ];
    const reads: number[] = [];
    const read = async (): Promise<number> => {

      reads.push(clock.now());

      return answers[reads.length - 1] ?? 0;
    };
    const answered = track(untilRead({ cadenceMs: 250, clock, read, until: (count: number): boolean => count > 0 })({ signal: new AbortController().signal,
      timeoutMs: 1000 }));

    await tick(clock, 0);
    await tick(clock, 250);
    await tick(clock, 250);

    assert.equal(answered(), 2, "the readiness answers with the read that met the condition");
    assert.deepEqual(reads, [ 0, 250, 500 ], "reading once per cadence");

    const slice = new AbortController();
    const ended = track(untilRead({ cadenceMs: 250, clock, read: async (): Promise<number> => 0, until: (count: number): boolean => count > 0 })({ signal: slice.signal,
      timeoutMs: 1000 }));

    await tick(clock, 250);
    slice.abort(new Error("The slice ended."));
    await tick(clock, 0);

    assert.equal((ended() as Error).message, "The slice ended.", "a slice that ends rejects the readiness with its reason");
  });
});

describe("waitOnTunePage", () => {

  // The stream the rows run under, and the window every row's wait holds.
  const TUNE_STREAM = "shared-tune-page-wait";
  const WINDOW_MS = 7000;

  /**
   * Starts a wait for an element that never renders, under the tune's stream, on the row's virtual clock.
   * @param clock - The row's virtual clock.
   * @param signal - The caller's own signal, when the row hands one.
   * @returns The page double and the wait's outcome reader.
   */
  function startWait(clock: TestClock, signal?: AbortSignal): { fake: FakePage; outcome: () => unknown } {

    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let outcome: unknown = "pending";

    runWithStreamContext({ streamId: TUNE_STREAM }, async () => waitOnTunePage({ clock, describe: "the test element", page: fake.page,
      ready: untilSelector(fake.page, "div.player"), signal, windowMs: WINDOW_MS })).then((value) => { outcome = value; }, (error: unknown) => { outcome = error; });

    return { fake, outcome: (): unknown => outcome };
  }

  test("holds its window as its ceiling and its stall window on the clock it is handed, on a busy page and a quiet page alike", async () => {

    for(const busy of [ true, false ]) {

      const clock = new TestClock();
      const { fake, outcome } = startWait(clock);

      for(let moved = 0; moved < (WINDOW_MS - 1); moved += 1000) {

        clock.advance(Math.min(1000, WINDOW_MS - 1 - moved));

        if(busy) {

          fake.emit("request", makePageRequest({ url: "https://player.example/beacon" }));
        }

        // eslint-disable-next-line no-await-in-loop -- Each step lets the wait read the clock's move before the next.
        await settle();
      }

      assert.equal(outcome(), "pending", "the wait holds to its window, " + (busy ? "on a busy page" : "on a quiet page"));

      clock.advance(1);
      // eslint-disable-next-line no-await-in-loop -- Each page's wait runs on its own clock in turn.
      await settle();

      const error = outcome();

      assert.ok(isPageWaitError(error), "and gives up there with the page wait's give-up, " + (busy ? "on a busy page" : "on a quiet page"));
      assert.equal(error.elapsedMs, WINDOW_MS, "one window in");
      assert.equal(fake.listeners.length, 0, "leaving nothing on the page");
      assert.equal(clock.pending, 0, "and no timer on the clock");
    }
  });

  test("holds a window past the video timeout on a quiet page, giving up only at the window", async () => {

    // A domain's own video timeout above the global one, or a frame or selection delay set high, hands the wait a window past the video timeout. The window is
    // the wait's stall window as well as its ceiling, so a quiet page is held to the window it was given.
    const clock = new TestClock();
    const windowMs = CONFIG.streaming.videoTimeout + 4000;
    const fake = makeFakePage({ clock, documentReadyState: "complete" });
    let result: unknown = "pending";
    const outcome = (): unknown => result;

    runWithStreamContext({ streamId: TUNE_STREAM }, async () => waitOnTunePage({ clock, describe: "the test element", page: fake.page,
      ready: untilSelector(fake.page, "div.player"), windowMs })).then((value) => { result = value; }, (error: unknown) => { result = error; });

    for(let moved = 0; moved < (windowMs - 1); moved += 1000) {

      clock.advance(Math.min(1000, windowMs - 1 - moved));

      // eslint-disable-next-line no-await-in-loop -- Each step lets the wait read the clock's move before the next.
      await settle();
    }

    assert.equal(outcome(), "pending", "the quiet page is held past the video timeout, to the wait's window");

    clock.advance(1);
    await settle();

    const error = outcome();

    assert.ok(isPageWaitError(error), "where the wait gives up with the page wait's give-up");
    assert.equal(error.elapsedMs, windowMs, "one window in");
  });

  test("ends at once when the stream ends, with the stream's reason, leaving no listener and no timer behind", async (t) => {

    const stream = new AbortController();

    registerAbortController(TUNE_STREAM, stream);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock);

    clock.advance(1000);
    await settle();
    stream.abort(new Error("The stream ended."));
    await settle();

    assert.equal((outcome() as Error).message, "The stream ended.", "the stream's end ends the wait at once, with its reason");
    assert.equal(fake.listeners.length, 0, "the wait left no listener on the page");
    assert.equal(getEventListeners(stream.signal, "abort").length, 0, "nor on the stream's signal");
    assert.equal(clock.pending, 0, "nor a timer on the clock");
  });

  test("ends with the caller's own signal beside the stream's", async (t) => {

    const stream = new AbortController();
    const caller = new AbortController();

    registerAbortController(TUNE_STREAM, stream);
    t.after(() => { unregisterAbortController(TUNE_STREAM); });

    const clock = new TestClock();
    const { outcome } = startWait(clock, caller.signal);

    clock.advance(1000);
    await settle();
    caller.abort(new Error("The caller superseded the wait."));
    await settle();

    assert.equal((outcome() as Error).message, "The caller superseded the wait.", "the caller's signal ends the wait with its reason");
    assert.equal(getEventListeners(stream.signal, "abort").length, 0, "and leaves nothing on the stream's signal");
  });

  test("ends at once when the page closes", async () => {

    const clock = new TestClock();
    const { fake, outcome } = startWait(clock);

    clock.advance(1000);
    await settle();
    fake.emit("close");
    await settle();

    assert.equal((outcome() as Error).message, "Target closed while waiting for the test element.", "the page's close ends the wait at once");
  });

  test("an element readiness waits on the frame it is handed, and a read readiness keeps its cadence on the clock it is handed", async () => {

    const frameWaits: unknown[][] = [];
    const frame = { waitForSelector: async (...args: unknown[]): Promise<void> => { frameWaits.push(args); } } as unknown as Frame;
    const slice = new AbortController();

    await untilSelector(frame, "video")({ signal: slice.signal, timeoutMs: 1000 });

    assert.deepEqual(frameWaits, [[ "video", { signal: slice.signal, timeout: 0 } ]], "the element wait runs on the frame, its own timer off");

    const clock = new TestClock();
    const reads: number[] = [];

    // Each read records when it ran and answers how many reads have run, so the third read meets the condition.
    const read = async (): Promise<number> => reads.push(clock.now());
    const answered = untilRead({ cadenceMs: 250, clock, read, until: (count: number): boolean => count > 2 })({ signal: slice.signal, timeoutMs: 1000 });

    await settle();
    clock.advance(250);
    await settle();
    clock.advance(250);

    assert.equal(await answered, 3, "the read readiness answers with the read that met the condition");
    assert.deepEqual(reads, [ 0, 250, 500 ], "reading once per cadence on the clock it is handed");
  });
});
