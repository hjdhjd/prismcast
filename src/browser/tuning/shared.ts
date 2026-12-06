/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * shared.ts: Shared utilities for channel selection tuning strategies.
 */

import type { CDPSession, ConsoleMessage, Frame, HTTPResponse, NewDocumentScriptEvaluation, Page, WaitForSelectorOptions } from "puppeteer-core";
import type { ChannelSelectionProfile, DiscoveredChannel, GuideLineup, Nullable } from "../../types/index.ts";
import { LOG, formatError, getStreamId, getStreamSignal, normalizeChannelName, pollUntil, withEvaluateBound } from "../../utils/index.ts";
import type { ProviderChannelCache, ProviderChannelCacheDraft } from "./cache.ts";
import { composeSignals, systemClock } from "homebridge-plugin-utils";
import { isPageWaitError, waitForPage } from "../page/pageWait.ts";
import { CHANNELS } from "../../config/channels/catalog.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { PageWaitSlice } from "../page/pageWait.ts";
import type { PollUntilOptions } from "../../utils/index.ts";
import { loadDocument } from "../page/navigation.ts";

/* These utility functions are used by multiple tuning strategy files (hulu, sling, fox, etc.) and the channel selection coordinator. They live in this shared module
 * to avoid circular imports - the coordinator imports tuning strategy modules, and those modules need these utilities. Placing the utilities in the coordinator would
 * create a circular dependency (coordinator -> tuning -> coordinator).
 */

/**
 * The broadcast networks whose local affiliates every provider resolves by network name, lowercased. A guide lists an affiliate under its own call letters or a
 * market-specific label, so each provider recognizes one by checking a candidate network name against this list, and a channel selector naming the network
 * resolves to the account's own market affiliate the same way on every provider.
 */
export const BROADCAST_NETWORKS: ReadonlySet<string> = new Set([ "abc", "cbs", "cw", "fox", "nbc", "pbs" ]);

/* Per-page record of install keys that have already run. A WeakMap keyed by Page lets the entry set be garbage-collected automatically when the page is closed and
 * its reference is released, so there is no manual cleanup and no leak across browser sessions. The value is a Set of string keys so a single page can host several
 * independent one-time installs (e.g., a request-interception listener under one key and an evaluateOnNewDocument injection under another) without collision.
 */
const installedKeysByPage = new WeakMap<Page, Set<string>>();

/**
 * Runs an install action at most once per (page, key) pair. Tuning strategies are re-entered on the same page during recovery re-tunes: every tune resolves a
 * direct URL first, whether it comes from stream setup or from the monitor's recovery tune, so install steps that are global to a page - registering a
 * `page.on("request")` listener, enabling request interception, or installing an `evaluateOnNewDocument` script - would otherwise accumulate duplicate
 * registrations every time the strategy resolves a direct URL.
 * This helper is the single source of truth for that repeat safety: the first call for a given (page, key) awaits and runs `fn`, and every subsequent call for the
 * same pair is a no-op. The key is recorded before awaiting `fn` so concurrent callers on the same page do not both pass the guard.
 * @param page - The Puppeteer page the install targets. Used as the WeakMap key so the per-page record is released when the page is closed.
 * @param key - A stable identifier for the install action (e.g., "channelmap-request-intercept", "fetch-interceptor"). Distinct keys install independently.
 * @param fn - The install action to run on the first call for this (page, key) pair. May be synchronous or return a Promise; it is awaited and its result discarded,
 *   so callers can pass a value-returning call (e.g., page.evaluateOnNewDocument) directly without an extra void-discard wrapper.
 * @returns True if the install ran on this call (first time for the pair), false if it was already installed and was skipped.
 */
export async function installOncePerPage(page: Page, key: string, fn: () => unknown): Promise<boolean> {

  let installedKeys = installedKeysByPage.get(page);

  if(!installedKeys) {

    installedKeys = new Set<string>();
    installedKeysByPage.set(page, installedKeys);
  }

  if(installedKeys.has(key)) {

    return false;
  }

  // Record the key before awaiting the install so that a second call racing on the same page sees the key already present and short-circuits rather than running a
  // duplicate install. The install itself is allowed to fail without un-recording the key - a failed one-time install should not silently retry on every re-tune.
  installedKeys.add(key);

  await fn();

  return true;
}

/* Per-page record of the current evaluateOnNewDocument script identifier for each install key. Lets installOrReplaceOnNewDocument remove the previously-installed
 * script before adding a fresh one, so a re-tune that needs different baked-in arguments runs exactly one interceptor carrying current values rather than an
 * accumulating stack. WeakMap-keyed by Page so the record is released when the page is closed.
 */
const newDocumentScriptIdsByPage = new WeakMap<Page, Map<string, string>>();

/**
 * Installs an evaluateOnNewDocument script under a (page, key) identity, first removing any script previously installed under the same identity. Use this - rather
 * than installOncePerPage - for in-page interceptors whose baked-in arguments can legitimately change between tunes on the same page. The canonical case is Hulu's
 * fetch interceptor, whose UUID/EAB tokens drift from a cold first tune to a warm recovery re-tune: installOncePerPage would freeze the first (cold) arguments and
 * starve the recovery tune, while re-installing without removal would stack duplicate scripts. This helper keeps exactly one live script carrying current arguments,
 * fixing both. installOncePerPage remains the right tool for installs that are genuinely safe to repeat - a request listener that reads live state, or a script
 * whose arguments never change. `install` must perform the page.evaluateOnNewDocument call and return its result so the script
 * identifier can be tracked for the next removal.
 * @param page - The Puppeteer page the script targets. Used as the WeakMap key so the per-page record is released when the page is closed.
 * @param key - A stable identifier for this interceptor (e.g., "fetch-interceptor"). Distinct keys are tracked independently.
 * @param install - Performs the evaluateOnNewDocument install and returns its NewDocumentScriptEvaluation, whose identifier is recorded for the next removal.
 */
export async function installOrReplaceOnNewDocument(page: Page, key: string, install: () => Promise<NewDocumentScriptEvaluation>): Promise<void> {

  let idsForPage = newDocumentScriptIdsByPage.get(page);

  if(!idsForPage) {

    idsForPage = new Map<string, string>();
    newDocumentScriptIdsByPage.set(page, idsForPage);
  }

  // Remove the previously-installed script for this identity, if any, so the page runs exactly one interceptor rather than an accumulating stack. Removal is best-
  // effort: a stale identifier (the page already navigated past it, or the script was never evaluated) is benign and must not abort the fresh install.
  const priorId = idsForPage.get(key);

  if(priorId !== undefined) {

    try {

      await page.removeScriptToEvaluateOnNewDocument(priorId);
    } catch {

      // The prior script is already gone; there is nothing to remove.
    }
  }

  const { identifier } = await install();

  idsForPage.set(key, identifier);
}

// The store finder's answer and the store it carries, read off the global's declaration so the finder and the declaration cannot drift apart. Types are erased,
// so the in-page finder below can name them without referencing anything at run time.
type ReduxStoreFinding = ReturnType<NonNullable<Window["__prismcastFindReduxStore"]>>;
type ReduxStore = NonNullable<NonNullable<ReduxStoreFinding>["store"]>;

/**
 * Installs the one in-page mount search and store walk for a react-redux store, published as window.__prismcastFindReduxStore from a new-document script. Page
 * functions cross into the page by source serialization and can call nothing of Node's, so a provider's own new-document script and its page.evaluate readers
 * reach this one implementation through the global rather than each carrying a copy of the walk. Installed once per page; its script runs on the documents the page
 * loads afterward, in the main frame and the frames Puppeteer knows at attach, and a cross-site frame attached later can miss it. It runs ahead of any script a provider
 * installs later, so a provider installs it before its own.
 *
 * The finder takes a preferred mount element, or null. It uses that element when it carries a React key, and otherwise the first child of the body that carries
 * one, answering null when no element does. From the mount it walks the fiber tree breadth-first, child and sibling links, over a bounded number of nodes for
 * the first store a react-redux Provider holds in its props - directly or on its context value - whose dispatch and getState are functions. It answers the
 * mount, its key's prefix, the store or null when the walk ran out, and the nodes the walk visited, so a caller can tell a page with no React mount from one
 * whose tree holds no store yet, and say how far the walk got.
 * @param page - The Puppeteer page to install the finder on.
 */
export async function installReduxStoreFinder(page: Page): Promise<void> {

  await installOncePerPage(page, "redux-store-finder", async () => withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

    // React's own property keys on a mount element: the createRoot container, an individual fiber, and the legacy instance. The key carries a per-build suffix
    // after its "$", so an element is matched by its key's prefix.
    const REACT_PREFIXES = [ "__reactContainer$", "__reactFiber$", "__reactInternalInstance$" ];

    // The walk's node ceiling. A react-redux Provider sits near the root of an application's tree, so a walk that has not met one by here never will.
    const MAX_NODES = 5000;

    const findReactKey = (element: Element): string | undefined => Object.keys(element).find((key) => REACT_PREFIXES.some((prefix) => key.startsWith(prefix)));

    window.__prismcastFindReduxStore = (preferred: Element | null): ReduxStoreFinding => {

      let mount: Element | null = null;
      let key: string | undefined = preferred ? findReactKey(preferred) : undefined;

      if(preferred && key) {

        mount = preferred;
      } else {

        for(const child of Array.from(document.body.children)) {

          key = findReactKey(child);

          if(key) {

            mount = child;

            break;
          }
        }
      }

      if(!mount || !key) {

        return null;
      }

      // A container key holds the root object whose current is the root fiber, and a fiber key holds the fiber itself.
      const value = (mount as unknown as Record<string, unknown>)[key] as Record<string, unknown> | null | undefined;
      const root = (value && (typeof value["current"] === "object")) ? value["current"] as Record<string, unknown> | null : (value ?? null);
      const prefix = key.slice(0, key.indexOf("$") + 1);
      const queue: Record<string, unknown>[] = root ? [root] : [];

      let visited = 0;

      while((queue.length > 0) && (visited < MAX_NODES)) {

        const node = queue.shift();

        if(!node) {

          break;
        }

        visited++;

        // React-Redux hands its Provider the store directly as a prop, or on the value of the context Provider it renders, and a fiber carries its props as
        // pendingProps before a commit and as memoizedProps after one.
        for(const props of [ node["pendingProps"], node["memoizedProps"] ] as (Record<string, unknown> | null | undefined)[]) {

          const context = props?.["value"] as Record<string, unknown> | null | undefined;
          const candidate = (props?.["store"] ?? context?.["store"]) as Record<string, unknown> | null | undefined;

          if(candidate && (typeof candidate["dispatch"] === "function") && (typeof candidate["getState"] === "function")) {

            return { mount, prefix, store: candidate as unknown as ReduxStore, visited };
          }
        }

        if(node["child"]) {

          queue.push(node["child"] as Record<string, unknown>);
        }

        if(node["sibling"]) {

          queue.push(node["sibling"] as Record<string, unknown>);
        }
      }

      return { mount, prefix, store: null, visited };
    };
  })));
}

/**
 * The page listeners a guide read fills a cache through. A tune registers its own once per page, into the live cache, and a discovery walk registers its own for
 * that walk alone and removes them when it ends, so a later walk on the same page, the incomplete-walk retry among them, reads through listeners of its own.
 */
export interface GuideReadListeners {

  // Receives the page's console messages, for a provider whose in-page script reports the lineup through a console signal.
  readonly console?: (message: ConsoleMessage) => void;

  // Receives the page's network responses, for a provider that reads the lineup from the guide's API responses.
  readonly response?: (response: HTTPResponse) => void;
}

/**
 * The ceiling on a single discovery walk, in milliseconds. Most guides' walks finish within seconds, and Sling's, the longest measured, takes about 41 seconds,
 * about 38 of them its scroll pass (measured 2026-10-31), which leaves its walk about 19 seconds under a minute. An incomplete walk's reload-and-retry gets a budget
 * of its own, so a minute holds every healthy walk with that margin: a walk still running at that point is wedged on a page that is not going to answer.
 * The ceiling is a failure to report rather than a delay anyone pays, and it sits deliberately low because the alternative is worse - the stale-page sweep is a
 * safety net for pages nothing owns, not this walk's timer, so a walk without a ceiling of its own has none at all. Failing fast hands the service to the
 * deferred re-attempt, which tries again on a settled system. The precache cycle closes the walk's page at this ceiling, and a provider whose walk waits on its
 * page holds that wait to the same ceiling, so the page's close, never a timer of the provider's own, ends it.
 */
export const DISCOVERY_WALK_TIMEOUT = 60000;

/**
 * Options for waitOnGuide().
 */
export interface GuideWaitOptions<T> {

  // The clock the wait's windows run on. Defaults to the system clock; a provider hands the clock its tune or its guide read was handed.
  readonly clock?: Clock;

  // What the wait is for, as a noun phrase the page wait's give-up and log lines name.
  readonly describe: string;

  // The page the wait watches.
  readonly page: Page;

  // Resolves once the guide is ready, handed each slice of the wait. untilSelector and untilRead build the readinesses most guide waits share.
  readonly ready: (slice: PageWaitSlice) => Promise<T>;

  // The caller's own signal, such as the profile pass's race ending a wait it superseded, which ends the wait beside the stream's.
  readonly signal?: AbortSignal;

  // The window the wait holds as its ceiling and its stall window, in milliseconds, on a tune and a background read alike, for a wait whose own bound
  // outranks its path's. Without one, the wait takes its path's windows.
  readonly windowMs?: number;
}

/**
 * Waits on a guide through the shared page wait. This is the one place a guide wait takes its windows from the path it runs on, which the stream context names,
 * so a wait a tune and a background read share needs no path of its own. A tune's wait holds the video timeout as its ceiling and its stall window, so a
 * busy page that never renders the guide answers within one video timeout, the cost the coordinator's guide retry counts a failed selection at, and it ends at
 * once with the tune's stream. A background read has no viewer waiting on it, so its wait holds while the page makes progress, giving up once the page shows
 * none for the video timeout, up to the walk's budget, whose deadline closes the page first and ends the wait through its close. A tune's wait and a wait at a
 * window of its own hold one window as their ceiling and their stall window alike, which is waitOnTunePage's wait, so they go through it and one function
 * builds a window wait. Each caller keeps its own answer to a wait that gives up.
 * @param options - The page, the readiness, its description, the caller's signal, the window and the clock. See GuideWaitOptions.
 * @returns What the readiness resolved with.
 * @throws PageWaitError when the page stalls or the ceiling arrives, a signal's reason when the stream or the caller ends the wait, an error naming the closed
 *   target when the page closes, and the readiness's own rejection otherwise.
 */
export async function waitOnGuide<T>({ clock = systemClock, describe, page, ready, signal, windowMs }: GuideWaitOptions<T>): Promise<T> {

  if((windowMs !== undefined) || (getStreamId() !== undefined)) {

    return waitOnTunePage({ clock, describe, page, ready, signal, windowMs: windowMs ?? CONFIG.streaming.videoTimeout });
  }

  // A background read runs under no stream, so the caller's signal is the only one it ends on.
  return waitForPage({ ceilingMs: DISCOVERY_WALK_TIMEOUT, clock, describe, page, ready, signal, stallMs: CONFIG.streaming.videoTimeout });
}

/**
 * Options for waitOnTunePage().
 */
export interface TunePageWaitOptions<T> {

  // The clock the window runs on. Defaults to the system clock; a tune that runs on an injected clock passes it.
  readonly clock?: Clock;

  // What the wait is for, as a noun phrase the page wait's give-up and log lines name.
  readonly describe: string;

  // The page the wait watches: for a wait on a frame, the frame's own page.
  readonly page: Page;

  // Resolves once the page is ready, handed each slice of the wait.
  readonly ready: (slice: PageWaitSlice) => Promise<T>;

  // The caller's own signal, such as a video wait's supersession, which ends the wait beside the stream's.
  readonly signal?: AbortSignal;

  // The window the wait holds as its ceiling and its stall window, in milliseconds.
  readonly windowMs: number;
}

/**
 * Waits on a stream's page through the shared page wait at the one window the wait holds, as its ceiling and its stall window alike, so the wait answers no
 * later than its window and ends at once with the stream or the page's close. The video, frame and channel-selection waits a tune and the stream's frame
 * re-search hold take this wait, each keeping its own answer to a wait that gives up.
 * @param options - The page, the readiness, its description, the window, the clock and the caller's signal. See TunePageWaitOptions.
 * @returns What the readiness resolved with.
 * @throws PageWaitError when the window runs out, a signal's reason when the stream or the caller ends the wait, an error naming the closed target when the page
 *   closes, and the readiness's own rejection otherwise.
 */
export async function waitOnTunePage<T>({ clock, describe, page, ready, signal, windowMs }: TunePageWaitOptions<T>): Promise<T> {

  return waitForPage({ ceilingMs: windowMs, clock, describe, page, ready, signal: streamWaitSignal(signal), stallMs: windowMs });
}

/**
 * Answers the signal a stream's page wait ends on: the stream's own, when the wait runs under a stream, joined with the caller's, so the wait ends at once with
 * its stream and a wait its caller supersedes ends with the caller.
 * @param signal - The caller's own signal, when it has one.
 * @returns The joined signal, the one signal there is, or undefined when there is none.
 */
function streamWaitSignal(signal?: AbortSignal): AbortSignal | undefined {

  const streamSignal = getStreamSignal();

  // The join takes at least one signal, so a wait with neither the stream's nor the caller's waits on none.
  return ((streamSignal === undefined) && (signal === undefined)) ? undefined : composeSignals(streamSignal, signal);
}

/**
 * Builds a page wait's readiness for an element matching a selector. The element wait takes each slice's signal with a timeout of 0, so the page wait alone
 * bounds it.
 * @param context - The page or frame the element renders in.
 * @param selector - The element's selector.
 * @param options - Whether the element must also be visible.
 * @returns The readiness.
 */
export function untilSelector(context: Frame | Page, selector: string,
  options: Pick<WaitForSelectorOptions, "visible"> = {}): (slice: PageWaitSlice) => Promise<void> {

  return async ({ signal }: PageWaitSlice): Promise<void> => {

    await context.waitForSelector(selector, { ...options, signal, timeout: 0 });
  };
}

/**
 * Builds a page wait's readiness for a state only a read can report: it reads the state on a cadence until a read answers, and ends with each slice, rejecting
 * with the slice's reason so the page wait reads the slice's end.
 * @param poll - What to read, how often, which value ends the wait, and the clock the cadence runs on, the system clock unless one is named.
 * @returns The readiness, which resolves with the read that answered.
 */
export function untilRead<T>(poll: Pick<PollUntilOptions<T>, "cadenceMs" | "clock" | "read" | "until">): (slice: PageWaitSlice) => Promise<T> {

  return async ({ signal }: PageWaitSlice): Promise<T> => {

    const outcome = await pollUntil({ ...poll, ceilingMs: Number.POSITIVE_INFINITY, signal });

    if(outcome.status === "aborted") {

      throw signal.reason;
    }

    return outcome.value;
  };
}

// How often a settling guide read reads the guide again, in milliseconds.
const GUIDE_SETTLE_CADENCE_MS = 250;

// How many reads after the first must find a guide's count unchanged before it reads as settled: with the cadence above, one second. Fox's grid grew at each of four
// samples 250 ms apart, so its longest gap between steps stayed under half a second, and HBO Max's rail and YouTube TV's section data each arrived in one step
// (measured 2026-11-02), so a second holds twice that gap and costs a cold read one second.
const GUIDE_SETTLE_QUIET_READS = 4;

/**
 * Builds the rule that a count has stopped changing, one the settling guide read and Sling's cache wait share. Any change starts it over, so a guide that re-renders
 * never reads as settled at its smaller count.
 * @param reads - How many reads after the first must find the count unchanged.
 * @returns A predicate handed each read's count in turn, true once that many reads in a row have repeated the one before.
 */
export function untilCountHolds(reads: number): (count: number) => boolean {

  let held = 0;
  let previous: Nullable<number> = null;

  return (count: number): boolean => {

    held = (count === previous) ? (held + 1) : 0;
    previous = count;

    return held >= reads;
  };
}

/**
 * Options for settleGuideRead().
 */
export interface GuideSettleOptions<Row> {

  // The clock the wait's windows and its read cadence run on. Defaults to the system clock; a provider hands the clock its tune or its guide read was handed.
  readonly clock?: Clock;

  // What the wait counts in a read's rows. Defaults to the rows themselves; a guide whose rows fill in after they appear counts that too.
  readonly count?: (rows: readonly Row[]) => number;

  // What the wait is for, as a noun phrase the page wait's give-up and log lines name.
  readonly describe: string;

  // The page the read runs on.
  readonly page: Page;

  // Reads the guide's rows once. The last answer is what the caller takes, so what is counted is what is read.
  readonly read: () => Promise<Row[]>;
}

/**
 * What a settling guide read found.
 */
export interface GuideSettle<Row> {

  // The last read's rows, empty when no read answered before the wait gave up.
  readonly rows: Row[];

  // True when the count held for the quiet window, and false when the guide wait gave up first.
  readonly settled: boolean;
}

/**
 * Reads a guide until what it counts has held for the quiet window, and answers the last read. The wait is the shared guide wait, which takes its windows from the path
 * it runs on, so this holds no timeout of its own: a tune holds the video timeout and ends with its stream, and a background read holds while the page makes progress,
 * the walk's own deadline closing the page past that and failing the read. A count of nothing holds like any other, so a guide whose rows show with nothing readable
 * answers an empty read within that second and earns what an empty read earns.
 *
 * A wait that gives up answers settled false with the last read's rows. The caller keeps those rows and marks nothing complete, so they replace no complete lineup, reach
 * no saved lineup and earn the walk's one more attempt. A stream's end, the page's close and a read that rejects end the wait as they end any guide read.
 * @param options - The read, its count, its description, the page and the clock. See GuideSettleOptions.
 * @returns The last read's rows and whether the count held.
 * @throws A signal's reason when the stream ends, an error naming the closed target when the page closes, and the read's own rejection otherwise.
 */
export async function settleGuideRead<Row>({ clock = systemClock, count = (rows): number => rows.length, describe, page,
  read }: GuideSettleOptions<Row>): Promise<GuideSettle<Row>> {

  const holds = untilCountHolds(GUIDE_SETTLE_QUIET_READS);

  let rows: Row[] = [];

  try {

    await waitOnGuide({ clock, describe, page, ready: untilRead({ cadenceMs: GUIDE_SETTLE_CADENCE_MS, clock, read: async (): Promise<Row[]> => {

      rows = await read();

      return rows;
    }, until: (answer: Row[]): boolean => holds(count(answer)) }) });

    return { rows, settled: true };
  } catch(error) {

    if(!isPageWaitError(error)) {

      throw error;
    }

    LOG.warn("The wait for %s gave up with the guide still changing, so this read stays short of the whole lineup.", describe);

    return { rows, settled: false };
  }
}

/**
 * Options for walkIntoDraft().
 */
export interface DraftWalkOptions<Entry> {

  // The provider's live cache, which hands the walk its draft and takes the draft's commit.
  readonly cache: ProviderChannelCache<Entry>;

  // Builds the listeners that fill the draft from page events while the walk runs.
  readonly listeners: (draft: ProviderChannelCacheDraft<Entry>) => GuideReadListeners;

  // The page the walk loads the guide on.
  readonly page: Page;

  // The walk itself. It reads, marks and returns only the draft it is handed, and its answer is the discovery result's channels, which also gate the draft's commit.
  readonly walk: (draft: ProviderChannelCacheDraft<Entry>) => Promise<DiscoveredChannel[]>;
}

/**
 * Runs one discovery walk into a draft of the provider's cache, and commits the draft once the walk returns. This is the one statement of that lifecycle every
 * provider's discovery walk shares, whether its read arrives in pieces through page events its listeners file in the draft or is one read the walk itself fills
 * the draft from at once. The listeners are bound to this walk's draft and removed in the finally, while a tune's own listeners, registered once per page, go on
 * filling the live cache. The commit runs only when the walk returned at least one channel and its page is still open, so a walk that throws or returns nothing
 * never commits, whatever its listeners filed in the draft, and nor does a walk whose page has closed by the time it returns.
 *
 * The answer carries the draft's completeness mark beside the walk's channels, projected here once so that nothing stores a second flag and nothing outlives the
 * read. A walk that found no channels answers false whatever it marked, because a fold can mark its draft and then list nothing playable.
 *
 * A response body the walk's listener began reading before its removal can still land in the draft after the walk returns. For a draft that committed, that body
 * updates entry objects the live cache holds after the commit, which is a fresh read from the same page and stops when the page closes.
 * @param options - The cache, the listener builder, the page, and the walk. See DraftWalkOptions.
 * @returns The walk's own channels, whether or not its draft committed, and whether they are the whole lineup.
 */
export async function walkIntoDraft<Entry>({ cache, listeners, page, walk }: DraftWalkOptions<Entry>): Promise<GuideLineup> {

  const draft = cache.refresh();
  const { console: onConsole, response: onResponse } = listeners(draft);

  if(onConsole) {

    page.on("console", onConsole);
  }

  if(onResponse) {

    page.on("response", onResponse);
  }

  let channels: DiscoveredChannel[];

  try {

    channels = await walk(draft);
  } finally {

    if(onConsole) {

      page.off("console", onConsole);
    }

    if(onResponse) {

      page.off("response", onResponse);
    }
  }

  if((channels.length > 0) && !page.isClosed()) {

    draft.commit();
  }

  return { channels, complete: (channels.length > 0) && draft.complete() };
}

// The tuning strategies and the channel-selection coordinator read the channel name normalizer through this module, beside the page install below.
export { normalizeChannelName } from "../../utils/index.ts";

/**
 * Installs normalizeChannelName in the page as window.__prismcastNormalizeChannelName, from a new-document script, so a page function or another new-document
 * script that matches a channel by name normalizes it as the Node side does. The page copy is the function's own source, serialized through
 * Function.prototype.toString(), so the two cannot drift apart. A provider whose page code matches names declares this as its strategy's page preparation,
 * which runs before every document load of its pages, and installs it once per page.
 * @param page - The Puppeteer page to install the normalizer on.
 */
export async function installChannelNameNormalizer(page: Page): Promise<void> {

  await installOncePerPage(page, "channel-name-normalizer", async () => withEvaluateBound(() => page.evaluateOnNewDocument("window.__prismcastNormalizeChannelName = " +
    normalizeChannelName.toString() + ";")));
}

/**
 * Resolves the CSS selector for finding a channel element. Interpolates the {channel} placeholder in the profile's matchSelector template with the channelSelector
 * value. When matchSelector is not configured, falls back to image URL matching for backward compatibility.
 * @param profile - The resolved profile with channel selection configuration.
 * @returns The CSS selector string.
 */
export function resolveMatchSelector(profile: ChannelSelectionProfile): string {

  const template = profile.channelSelection.matchSelector;

  if(template) {

    return template.replaceAll("{channel}", profile.channelSelector);
  }

  // Default to image URL slug matching for backward compatibility with profiles that don't specify matchSelector.
  return "img[src*=\"" + profile.channelSelector + "\" i]";
}

/**
 * Logs available channel names from a provider's guide grid when channel selection fails. Produces an actionable log message listing channel names that users can
 * use as `channelSelector` values in user-defined channels. When `presetSuffix` is provided, channels already covered by builtin preset definitions are filtered
 * out so users see only channels that require manual configuration. When omitted (small channel sets like Fox or HBO), all channels are logged unfiltered.
 * @param options - Diagnostic dump configuration.
 * @param options.additionalKnownNames - Extra names to exclude from the filtered list (e.g., CHANNEL_ALTERNATES values for YTTV).
 * @param options.availableChannels - Sorted list of channel names discovered in the guide grid.
 * @param options.channelName - The channelSelector value that failed to match, for the log message.
 * @param options.guideUrl - The URL of the provider's guide page, included in the log message so users know what to set as the channel URL.
 * @param options.presetSuffix - Key suffix to filter preset channels (e.g., "-yttv", "-hulu"). Omit for small unfiltered channel sets.
 * @param options.providerName - Human-readable provider name for the log message (e.g., "YouTube TV", "Hulu").
 */
export function logAvailableChannels(options: {
  additionalKnownNames?: string[];
  availableChannels: string[];
  channelName: string;
  guideUrl: string;
  presetSuffix?: string;
  providerName: string;
}): void {

  const { additionalKnownNames, availableChannels, channelName, guideUrl, presetSuffix, providerName } = options;

  if(availableChannels.length === 0) {

    return;
  }

  let filteredChannels: string[];
  let countLabel: string;

  if(presetSuffix) {

    // Collect all channelSelector values from preset channels with this suffix, normalized as the strategies normalize a name.
    const knownSelectors: string[] = Object.entries(CHANNELS)
      .filter(([key]) => key.endsWith(presetSuffix))
      .map(([ , ch ]) => normalizeChannelName(ch.channelSelector ?? ""))
      .filter((s) => s.length > 0);

    // Include additional known names (e.g., CHANNEL_ALTERNATES values for YTTV) so those are also filtered out.
    if(additionalKnownNames) {

      for(const name of additionalKnownNames) {

        knownSelectors.push(normalizeChannelName(name));
      }
    }

    // Filter to channels not matched by any known selector. A channel is "covered" if a preset would find it via exact match (with parenthetical suffix stripped)
    // or prefix+digit match. This mirrors the strategy's own matching tiers so users see only channels that genuinely need manual configuration.
    filteredChannels = availableChannels.filter((name) => {

      const lower = normalizeChannelName(name);
      const stripped = lower.replace(/ \(.*\)$/, "");

      return !knownSelectors.some((sel) => {

        return (stripped === sel) ||
          (lower.startsWith(sel + " ") && (lower.length > sel.length + 1) && (lower.charCodeAt(sel.length + 1) >= 48) && (lower.charCodeAt(sel.length + 1) <= 57));
      });
    });

    countLabel = "uncovered (" + String(filteredChannels.length) + " of " + String(availableChannels.length) + ")";
  } else {

    // No preset suffix - log all available channels unfiltered. Used for small channel sets (Fox, HBO) where the full list is actionable without filtering.
    filteredChannels = availableChannels;
    countLabel = String(filteredChannels.length);
  }

  if(filteredChannels.length === 0) {

    return;
  }

  LOG.warn("Channel \"%s\" not found in %s guide. Create a user-defined channel with one of the names below as the Channel Selector and %s as the URL. " +
    "Available channels (%s): %s.", channelName, providerName, guideUrl, countLabel, filteredChannels.join(", "));
}

// Number of consecutive empty discoveries before attempting site data recovery via CDP.
const EMPTY_DISCOVERY_RECOVERY_THRESHOLD = 3;

/**
 * Tracks consecutive guide page loads that discover zero channels for one provider, and reports when that streak warrants recovery. Each strategy holds its own
 * instance, so one provider's degradation never reads as another's.
 */
export interface EmptyDiscoveryGuard {

  // Records one guide load that discovered zero channels and warns with the running streak length. Returns true once the streak has reached the recovery
  // threshold, which is the caller's signal to attempt recovery. It keeps returning true for every further consecutive empty load, so a guide that stays
  // degraded is retried rather than being abandoned after a single attempt.
  readonly recordEmpty: () => boolean;

  // Clears the streak. Called on any successful discovery and on browser restart, both of which resolve the degraded state the streak stands for.
  readonly reset: () => void;
}

/**
 * Creates a recovery guard that tracks consecutive guide page loads that discover zero channels for one provider. The count lives in the returned guard's
 * closure rather than in module state, so every strategy that needs one holds an independent instance and no provider's streak can be advanced or cleared by
 * another's.
 * @param providerName - Human-readable provider name for the warning message (e.g., "Spectrum TV", "YouTube TV").
 * @returns A guard exposing recordEmpty and reset.
 */
export function createEmptyDiscoveryGuard(providerName: string): EmptyDiscoveryGuard {

  let consecutiveEmptyDiscoveries = 0;

  const recordEmpty = (): boolean => {

    consecutiveEmptyDiscoveries++;

    LOG.warn("%s guide loaded but no channels were discovered (%s consecutive). The guide may be in a degraded state.", providerName,
      consecutiveEmptyDiscoveries);

    return consecutiveEmptyDiscoveries >= EMPTY_DISCOVERY_RECOVERY_THRESHOLD;
  };

  const reset = (): void => {

    consecutiveEmptyDiscoveries = 0;
  };

  return { recordEmpty, reset };
}

/**
 * Reports whether clearing the given origin's cached site data is safe right now - that is, whether the recovering page is the only live page sitting on that
 * origin. Storage.clearDataForOrigin reaches CacheStorage and service-worker registrations, which the specification scopes to the origin rather than to a page,
 * so no page-scoped variant exists to fall back on: the choice is clearing for every page on the origin or for none. A sibling stream losing its caching layers
 * mid-playback can degrade it or push it into its own recovery, turning one stream's empty guide into a service-wide event, so a shared origin means no clear.
 * An enumeration that fails outright gets the same answer: when the open pages cannot be read, protecting healthy streams outranks maximizing this stream's
 * recovery odds. Both refusals are logged, because a recovery that quietly did less than the surrounding messages imply would be hard to read in the field.
 * @param page - The recovering page. Excluded from the sibling count by object identity rather than by URL, since two pages can legitimately share a URL and
 *   only this one is the page whose caches the recovery is meant to discard.
 * @param options - Naming for the check and its messages.
 * @param options.origin - The origin the clear would target.
 * @param options.providerName - Human-readable provider name for the refusal messages.
 * @returns True when no other live page shares the origin and the clear can proceed.
 */
async function originClearIsSafe(page: Page, options: { origin: string; providerName: string }): Promise<boolean> {

  const { origin, providerName } = options;

  try {

    const originToMatch = new URL(origin).origin;
    const openPages = await page.browser().pages();

    let siblings = 0;

    for(const other of openPages) {

      if(other === page) {

        continue;
      }

      try {

        if(new URL(other.url()).origin === originToMatch) {

          siblings++;
        }
      } catch {

        // A page whose URL does not parse - an about:blank tab, or a target torn down while it was being read - has no origin to share, so it never counts
        // against the clear.
      }
    }

    if(siblings > 0) {

      LOG.warn("Not clearing %s site data - other open pages share the origin (%s). Reloading the guide only.", providerName, siblings);

      return false;
    }

    return true;
  } catch {

    LOG.warn("Not clearing %s site data - the open pages could not be enumerated. Reloading the guide only.", providerName);

    return false;
  }
}

/**
 * Recovers a degraded provider guide by clearing its cached site data via CDP, reloading the guide page, and re-running the provider's own discovery. This
 * targets the failure mode where the guide grid container renders but channel entries are never populated, which stale caching layers produce. Cookies and
 * login session state survive: only the storage types the caller names are cleared, so recovery never forces re-authentication. The clear is skipped entirely
 * when another live page shares the origin, because the storage it discards belongs to the origin rather than to one page; recovery then degrades to the
 * reload, which is page-scoped and leaves the sibling pages alone. Every failure along the way is
 * logged and yields an empty array, leaving the caller's existing empty-guide handling to decide what happens next. The type parameter is the caller's own raw
 * channel shape - the routine counts the discovered entries but never inspects them, so each provider keeps its discovery type end to end.
 * @param page - The Puppeteer page object positioned on the provider's guide.
 * @param options - Provider-specific recovery parameters.
 * @param options.clock - The clock the reload and the grid wait run on. Defaults to the system clock; a provider hands the clock its tune was handed.
 * @param options.discover - The provider's guide discovery function, re-run on the reloaded page.
 * @param options.origin - Origin whose cached site data is cleared (e.g., "https://tv.youtube.com").
 * @param options.providerName - Human-readable provider name for the log messages (e.g., "Spectrum TV", "YouTube TV").
 * @param options.reloadUrl - Guide URL to reload once the clear succeeds.
 * @param options.storageTypes - Storage.clearDataForOrigin storage types to clear (e.g., "cache_storage,service_workers").
 * @param options.waitSelector - Selector whose appearance confirms the guide grid rendered after the reload.
 * @returns Discovered channels after recovery, or an empty array if recovery failed.
 */
export async function attemptGuideRecovery<T>(page: Page, options: {
  clock?: Clock;
  discover: (page: Page) => Promise<T[]>;
  origin: string;
  providerName: string;
  reloadUrl: string;
  storageTypes: string;
  waitSelector: string;
}): Promise<T[]> {

  const { clock = systemClock, discover, origin, providerName, reloadUrl, storageTypes, waitSelector } = options;

  /* Clear the caching layers the caller named for this origin, but only when this page has the origin to itself - originClearIsSafe carries that judgment and
   * logs its own refusals. The cleared layers repopulate on reload; cookies and login session state are deliberately preserved to avoid forcing
   * re-authentication.
   *
   * The session binding lives outside the try so the finally can release it no matter which way the block exits. Both the creation and the send sit inside the
   * try because a browser that refuses either one is a recoverable condition the caller handles through the empty return, not something to propagate: nothing
   * downstream of the strategy catches it. The release is fire-and-forget - awaiting a detach on a dead connection could hang the failure path, and a rejection
   * here is expected teardown noise rather than an outcome, which the catch above already owns.
   */
  if(await originClearIsSafe(page, { origin, providerName })) {

    LOG.warn("Clearing %s cached site data to recover from empty guide.", providerName);

    let client: CDPSession | undefined;

    try {

      client = await page.createCDPSession();

      await client.send("Storage.clearDataForOrigin", { origin, storageTypes });
    } catch(error) {

      LOG.warn("Failed to clear %s site data: %s.", providerName, formatError(error));

      return [];
    } finally {

      if(client) {

        void client.detach().catch(() => { /* Session may already be detached. */ });
      }
    }
  }

  // Reload the guide page with fresh state, under the navigation timeout since a tune is waiting on it. This runs on both paths: a reload is page-scoped, so it is
  // safe even when the clear was skipped, and it is the half of recovery that costs sibling streams nothing.
  try {

    await loadDocument(page, reloadUrl, { ceilingMs: CONFIG.streaming.navigationTimeout, clock, readiness: "load" });
  } catch(error) {

    LOG.warn("Failed to reload %s guide after clearing site data: %s.", providerName, formatError(error));

    return [];
  }

  // Wait for the guide grid to render after reload.
  try {

    await waitOnGuide({ clock, describe: "the " + providerName + " guide grid", page, ready: untilSelector(page, waitSelector) });
  } catch {

    LOG.warn("%s guide grid did not load after clearing site data.", providerName);

    return [];
  }

  // Re-attempt channel discovery on the reloaded page.
  const channels = await discover(page);

  if(channels.length > 0) {

    LOG.info("%s guide recovery succeeded - discovered %s channels after clearing site data.", providerName, channels.length);
  } else {

    LOG.warn("%s guide still empty after clearing site data.", providerName);
  }

  return channels;
}
