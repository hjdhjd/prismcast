/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: DirecTV Stream channel selection via webpack injection for direct tuning, with logo click fallback.
 */

import { BROADCAST_NETWORKS, installChannelNameNormalizer, installOncePerPage, installReduxStoreFinder, logAvailableChannels, normalizeChannelName, untilRead,
  untilSelector, waitOnGuide, walkIntoDraft } from "../../browser/tuning/shared.ts";
import type { ChannelSelectionProfile, ChannelSelectorResult, DiscoveredChannel, GuideLineup, GuideRunOptions, Nullable,
  ProviderModule } from "../../types/index.ts";
import type { ConsoleMessage, Page } from "puppeteer-core";
import { LOG, evaluateWithAbort, formatError, startTimer, withEvaluateBound } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { ProviderChannelCacheTarget } from "../../browser/tuning/cache.ts";
import { createProviderChannelCache } from "../../browser/tuning/cache.ts";
import { loadDocument } from "../../browser/page/navigation.ts";
import { directvSignIn as signIn } from "./signIn.ts";
import { systemClock } from "homebridge-plugin-utils";

// Unified channel cache entry combining discovery metadata and tuning identifiers. Populated from the Redux store's channel lineup emitted via the
// [DIRECTV-CHANNELS] console signal during page load. resourceId is the stable tuning artifact dispatched to the playConsumable action (as both programChannelId
// and consumableResourceId); channelId is retained for cache identity and as a presence gate during lineup parsing.
interface DirectvChannelEntry {

  callSign: string;
  channelId: string;
  displayName: string;
  resourceId: string;
}

/* Unified channel cache for DirecTV Stream. Maps normalized channel names to their combined discovery and tuning data. Populated by the webpack interceptor's
 * Redux store extraction, emitted as a [DIRECTV-CHANNELS] console signal and parsed by the console listener: a tune's listener fills the cache directly, and a
 * discovery walk reads into a draft that replaces the lineup once the walk's read succeeds. The Redux store holds the full lineup, so a single successful
 * extraction fully enumerates it and marks the cache complete, which is what lets getCachedChannels() answer. Cleared on browser disconnect via
 * clearDirectvCache().
 */
const directvCache = createProviderChannelCache<DirectvChannelEntry>((entry) => ({ channelSelector: entry.displayName, name: entry.displayName }));

// Tracks which pages have a tune's console listener registered, to avoid duplicate registrations.
const directvPagesWithListeners = new WeakSet<Page>();

// Per-page tune state. Each entry holds the resolve function for the tune result promise and the promise itself. Keyed by Page so concurrent tunes on different
// pages are isolated - the console listener resolves the correct entry via the page reference it closes over, and the strategy function retrieves the promise for
// its page. Entries are created by resolveDirectvDirectUrl before navigation and consumed by directvGridStrategy after page load.
interface TuneState {

  promise: Promise<boolean>;
  resolve: (success: boolean) => void;
}
const pendingTunes = new WeakMap<Page, TuneState>();

// DirecTV guide URL, the page discovery loads and the logo click fallback opens. A tune navigates to its channel's URL, the Watch Now page for a catalog channel,
// and the webpack interceptor handles channel selection during that page's load.
const DIRECTV_GUIDE_URL = "https://stream.directv.com/guide";

// The in-page interceptor's overall poll budget for the React mount, passed into the injected script as an argument so the Node-side waits can derive from it. The
// interceptor is the inner operation and each Node-side timeout is its outer bound, so the derivations below keep that relationship in the compiler's hands rather
// than in a comment that a later edit to one number can quietly falsify.
const INTERCEPTOR_POLL_BUDGET_MS = 10000;

// Maximum time to wait for the webpack interceptor to emit a tune result. This covers the time from page navigation start through webpack chunk interception, React
// fiber tree traversal, Redux store discovery, channel matching, and playConsumable dispatch. The margin over the poll budget covers only the console-message
// bridging that follows, since the tune signal is emitted the instant the dispatch completes. Deriving it rather than picking a smaller literal is the deliberate
// trade: a genuinely dead interceptor delays the logo-click fallback by the margin, and in exchange no tune is abandoned while the in-page poll still has budget
// left to succeed with.
const TUNE_TIMEOUT = INTERCEPTOR_POLL_BUDGET_MS + 2000;

// Maximum time to wait for the [DIRECTV-CHANNELS] console signal during discovery. The Redux store extraction polls for the React mount point within the budget
// above, with a 5-second milestone timeout after DOM content appears. The margin covers the signal processing that follows a successful in-page extraction, so this
// Node-side wait cannot expire while the browser script is still within its own budget.
const DISCOVERY_TIMEOUT = INTERCEPTOR_POLL_BUDGET_MS + 5000;

/**
 * Clears all DirecTV state: the unified channel cache along with its completeness mark. Called by clearChannelSelectionCaches() in the coordinator when the
 * browser restarts, since cached state may be stale in a new browser session. The pendingTunes WeakMap is self-cleaning - entries are GC'd when their Page
 * references are released after page close.
 */
function clearDirectvCache(): void {

  directvCache.clear();
}

/**
 * Processes the channel lineup JSON emitted by the webpack interceptor's [DIRECTV-CHANNELS] console signal. Parses the JSON array and populates the cache it is
 * handed. Each entry contains channelId, channelName, callSign, and resourceId from the Redux store's channel lineup.
 * @param json - The JSON string emitted by the console signal.
 * @param target - The cache the lineup fills and marks complete: the live cache for a tune's listener, the walk's draft for a discovery walk's.
 */
function processChannelLineup(json: string, target: ProviderChannelCacheTarget<DirectvChannelEntry>): void {

  let channels: { callSign?: string; channelId?: string; channelName?: string; resourceId?: string }[];

  try {

    channels = JSON.parse(json) as typeof channels;
  } catch {

    LOG.debug("tuning:directv", "Failed to parse [DIRECTV-CHANNELS] JSON.");

    return;
  }

  if(!Array.isArray(channels) || (channels.length === 0)) {

    return;
  }

  // Remove stale alias keys before repopulating. The population loop creates fresh objects for every channel, which would leave alias keys pointing to old objects
  // from the previous call. Deleting them first ensures the aliasing pass below always re-establishes aliases against the current objects.
  for(const network of BROADCAST_NETWORKS) {

    target.map.delete(network);
  }

  let count = 0;

  for(const ch of channels) {

    if(ch.channelName && ch.channelId && ch.resourceId) {

      const normalized = normalizeChannelName(ch.channelName);

      target.map.set(normalized, {

        callSign: ch.callSign ?? "",
        channelId: ch.channelId,
        displayName: ch.channelName,
        resourceId: ch.resourceId
      });

      count++;
    }
  }

  if(count > 0) {

    target.markComplete();

    LOG.debug("tuning:directv", "Channel lineup populated: %s channels.", count);

    // Cross-reference local affiliates so the short network name (e.g., "abc") resolves to the affiliate's cache entry (e.g., "abc-wxxd"). This mirrors the
    // affiliate-aliasing pattern used in the Hulu provider's channel cache and ensures warm-cache diagnostic logging works for local channels.
    for(const network of BROADCAST_NETWORKS) {

      // Skip if the network name itself is already an exact cache key (unlikely on DirecTV, but defensive).
      if(target.map.has(network)) {

        continue;
      }

      // Collect all affiliate entries whose normalized name starts with "{network}-", then pick the first alphabetically. Sorting ensures deterministic alias
      // resolution when a network has multiple affiliates in the same DMA (e.g., PBS-WQQC, PBS-WXXD, PBS-WZZC). For networks with a single affiliate this is a no-op.
      const affiliates: { entry: DirectvChannelEntry; key: string }[] = [];

      for(const [ key, entry ] of target.map) {

        if(key.startsWith(network + "-")) {

          affiliates.push({ entry, key });
        }
      }

      affiliates.sort((a, b) => a.key.localeCompare(b.key));

      const primaryAffiliate = affiliates[0];

      if(primaryAffiliate) {

        target.map.set(network, primaryAffiliate.entry);

        LOG.debug("tuning:directv", "Cross-referenced cache: %s -> %s.", network, primaryAffiliate.entry.displayName);
      }
    }
  }
}

/**
 * Builds the console listener that bridges in-page console signals from the evaluateOnNewDocument interceptor to the Node.js process. Handles the console signal
 * types the interceptor emits: [DIRECTV-CHANNELS] for channel lineup data, which the listener files into the cache it is built for, [DIRECTV-TUNE-OK] and
 * [DIRECTV-TUNE-FAIL] for tune result signaling, and [DIRECTV-DIAG] for diagnostic logging.
 * @param page - The Puppeteer page whose pending tune the result signals settle.
 * @param target - The cache the lineup fills: the live cache for a tune's listener, the walk's draft for a discovery walk's.
 * @returns The listener.
 */
function createConsoleListener(page: Page, target: ProviderChannelCacheTarget<DirectvChannelEntry>): (msg: ConsoleMessage) => void {

  return (msg: ConsoleMessage): void => {

    const text = msg.text();

    // Channel lineup data emitted by the webpack interceptor's Redux store extraction.
    if(text.startsWith("[DIRECTV-CHANNELS] ")) {

      processChannelLineup(text.slice("[DIRECTV-CHANNELS] ".length), target);

      return;
    }

    // Tune success signal - the playConsumable dispatch settled successfully (synchronous action or async thunk resolution).
    if(text.startsWith("[DIRECTV-TUNE-OK]")) {

      pendingTunes.get(page)?.resolve(true);

      return;
    }

    // Tune failure signal - the playConsumable dispatch failed or the target channel was not found in the Redux store.
    if(text.startsWith("[DIRECTV-TUNE-FAIL]")) {

      LOG.debug("tuning:directv", "Tune failure signal: %s.", formatError(text));
      pendingTunes.get(page)?.resolve(false);

      return;
    }

    // Diagnostic messages bridged to the debug log for troubleshooting the webpack interceptor.
    if(text.startsWith("[DIRECTV-DIAG]")) {

      LOG.debug("tuning:directv", text);
    }
  };
}

/**
 * Sets up a tune's console listener on the page, filing the lineup in the live cache. Uses a WeakSet to prevent duplicate listener registration on the same page,
 * since a recovery re-tune resolves a direct URL on the page again.
 * @param page - The Puppeteer page object.
 */
function setupConsoleListeners(page: Page): void {

  if(directvPagesWithListeners.has(page)) {

    return;
  }

  directvPagesWithListeners.add(page);

  page.on("console", createConsoleListener(page, directvCache));
}

/**
 * Installs the evaluateOnNewDocument script that intercepts webpack chunk loading to capture __webpack_require__, extracts the Redux store from the React fiber
 * tree, emits the channel lineup, and optionally dispatches playConsumable to tune to a specific channel. The script runs before any SPA JavaScript and is
 * entirely self-contained (no Node.js references). The store comes from the shared in-page finder installReduxStoreFinder publishes in tuning/shared.ts, which
 * is installed first, so its script precedes this one on every new document.
 *
 * The interceptor proceeds through these phases:
 * 1. Main-frame guard (skip ad iframes)
 * 2. Wrap webpackChunk push to capture __webpack_require__ from natural chunk callbacks (defense-in-depth for future webpack builds)
 * 3. Poll the shared finder for the React mount point and the Redux store, extract channel lineup, emit [DIRECTV-CHANNELS]
 * 4. If not discoverOnly: capture __webpack_require__ via synthetic chunk push if needed, find playConsumable module, match channel, dispatch tune
 *
 * @param page - The Puppeteer page object.
 * @param channelName - The target channel name (normalized) for tuning. Ignored when discoverOnly is true.
 * @param discoverOnly - When true, skip the tune phase and only extract the channel lineup.
 */
async function installDirectTuneInterceptor(page: Page, channelName: string, discoverOnly: boolean): Promise<void> {

  // Gate the evaluateOnNewDocument install through installOncePerPage. resolveDirectvDirectUrl runs this before every navigation, and the monitor's recovery tune
  // resolves a direct URL exactly as stream setup did - so a recovery re-tune calls it again on the same page. Without the gate, each re-tune would stack another
  // webpack-interceptor script; every subsequent navigation would then run multiple competing chunk-push wrappers and Redux-store polls in the same frame. The
  // discovery path uses its own fresh page, so the single per-page key never blocks a discover-then-tune sequence on distinct pages. The shared store finder
  // goes in first under its own once-per-page key, so its script precedes the interceptor's on every new document; the interceptor reads the finder's global
  // only inside its poll, after every new-document script has run.
  await installReduxStoreFinder(page);
  await installOncePerPage(page, "webpack-interceptor", async () => await withEvaluateBound(() => page.evaluateOnNewDocument((targetName: string,
    discoverOnlyFlag: boolean, maxPollTime: number): void => {

    // Phase 1: Main-frame guard. The evaluateOnNewDocument script reaches the frames Puppeteer knows at attach as well as the main frame, ad iframes among them, and a
    // cross-site frame attached later can miss it. We only want to intercept webpack chunks in the main frame where the DirecTV SPA loads.
    try {

      if(window.self !== window.top) {

        return;
      }
    } catch {

      return;
    }

    // eslint-disable-next-line no-console
    console.log("[DIRECTV-DIAG] Interceptor installed (target=" + targetName + ", discoverOnly=" + String(discoverOnlyFlag) + ").");

    // Captured __webpack_require__ function. Set by the chunk push wrapper when the first natural chunk callback fires. WreqType is defined inline because it
    // describes a runtime shape used in type casts - compile-time-only aliases like Nullable<T> work fine since TypeScript erases them. This webpack 5 build
    // does not expose a module cache property (.c) on __webpack_require__ - modules are loaded via wreq(moduleId) which uses an internal closure-based cache.
    interface WreqType { (moduleId: string): Record<string, unknown>; m: Record<string, unknown> }
    let wreq: WreqType | null = null;

    // Phase 2: Wrap webpackChunk push to capture __webpack_require__. This wrapper intercepts natural chunk pushes and captures __webpack_require__ from any chunk
    // that includes an entry point callback (the optional third element). DirecTV's current webpack build uses 2-element chunks without callbacks, so this wrapper
    // serves as defense-in-depth - the primary capture mechanism is the synthetic chunk push in Phase 4. If a future DirecTV deploy changes the chunk format, this
    // wrapper captures wreq early without needing a code change.
    const chunkArrayName = "webpackChunk_directv_web";

    // Ensure the chunk array exists before wrapping.
    const win = window as unknown as Record<string, unknown[]>;

    win[chunkArrayName] ??= [];

    const chunkArray = win[chunkArrayName];
    const originalPush = chunkArray.push.bind(chunkArray);

    chunkArray.push = function(...args: unknown[]): number {

      // Each chunk is an array: [ [chunkIds], { moduleId: moduleFactory }, executeCallback ]. The third element, when present, is a function that receives
      // __webpack_require__ as its argument. We intercept the first one that has a callback.
      for(const chunk of args) {

        if(!Array.isArray(chunk) || (chunk.length < 3)) {

          continue;
        }

        const callback = chunk[2] as Nullable<(wreqFn: unknown) => void>;

        if((typeof callback === "function") && !wreq) {

          // Replace the callback with our wrapper that captures __webpack_require__ before calling the original.
          chunk[2] = (wreqFn: unknown): void => {

            wreq = wreqFn as typeof wreq;

            // eslint-disable-next-line no-console
            console.log("[DIRECTV-DIAG] Captured __webpack_require__ (" + String(Object.keys((wreqFn as WreqType).m).length) + " modules).");

            callback(wreqFn);
          };
        }
      }

      return originalPush(...args);
    };

    // Phase 3: Poll for the React fiber root, extract Redux store and channel lineup. React mounts asynchronously after webpack chunks load, so we ask the shared
    // store finder at 200ms intervals for the mount and the store it walks the fiber tree to, then extract the channel lineup from the store's state. The overall
    // budget for that poll arrives as maxPollTime, passed in from Node so the waits on the other side of the console bridge derive from the same number this
    // loop spends.
    const POLL_INTERVAL = 200;

    // The script runs in the page, where no clock can be handed in, so it reads the page's own monotonic clock.
    const pollStart = performance.now();

    // One-shot diagnostic flags for the poll loop. Prevent flooding the console when the poll retries repeatedly.
    let mountPointLogged = false;
    let bfsExhaustedLogged = false;

    // Tracks when the page body first has children (DOM content loaded). Used for milestone-based early exit - if the page has rendered content but no React
    // mount point exists after MOUNT_SEARCH_TIMEOUT, the SPA structure is different from what we expect and continuing to poll is pointless.
    let pageContentTime: Nullable<number> = null;
    const MOUNT_SEARCH_TIMEOUT = 5000;

    // StoreType is declared outside the poll callback so cachedStore can reference it across iterations. The store object is stable - Redux stores are
    // created once and never replaced - so holding a reference across poll ticks is safe.
    interface StoreType { dispatch: (action: unknown) => unknown; getState: () => Record<string, unknown> }
    let cachedStore: StoreType | null = null;

    // One-shot flag for the "channels not yet populated" diagnostic. The SPA fetches the channel lineup asynchronously after the Redux store is created, so
    // several poll iterations may pass before the data arrives.
    let channelsEmptyLogged = false;

    const pollTimer = setInterval((): void => {

      if((performance.now() - pollStart) > maxPollTime) {

        clearInterval(pollTimer);

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-DIAG] Overall poll timeout (" + String(maxPollTime) + "ms) - " +
          (cachedStore ? "Redux store found but channel lineup never populated." : "Redux store not found."));

        if(!discoverOnlyFlag) {

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-TUNE-FAIL] Timed out - " +
            (cachedStore ? "channel lineup never populated in Redux store." : "React mount point or Redux store not found."));
        }

        return;
      }

      // Phase 3a: Find the React mount point and Redux store (skipped once cached). The store is found early (~400ms) but the channel lineup is populated
      // asynchronously by the SPA's API calls. We cache the store reference and continue polling for channel data in Phase 3b below.
      if(!cachedStore) {

        // Find the React mount point and the Redux store through the shared finder. It tries the known DirecTV ID first (fast path), then scans the body's
        // direct children for any element with React fiber properties, so an element ID change on DirecTV's side is survived; from the mount it walks the fiber
        // tree for the store. A null answer means no React mount exists yet.
        const finding = window.__prismcastFindReduxStore?.(document.getElementById("app-root")) ?? null;

        if(!finding) {

          // Track when the page first has DOM content. Once content exists but no React mount is found, start the milestone countdown.
          if((pageContentTime === null) && (document.body.children.length > 0)) {

            pageContentTime = performance.now();
          }

          if((pageContentTime !== null) && ((performance.now() - pageContentTime) > MOUNT_SEARCH_TIMEOUT)) {

            clearInterval(pollTimer);

            // eslint-disable-next-line no-console
            console.log("[DIRECTV-DIAG] Page has DOM content but no React mount point found after " + String(MOUNT_SEARCH_TIMEOUT) + "ms.");

            if(!discoverOnlyFlag) {

              // eslint-disable-next-line no-console
              console.log("[DIRECTV-TUNE-FAIL] No React mount point found.");
            }
          }

          return;
        }

        // Log the discovered mount point once. The tag name and ID help diagnose future element ID changes without requiring code changes.
        if(!mountPointLogged) {

          mountPointLogged = true;

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-DIAG] React mount: <" + finding.mount.tagName.toLowerCase() + " id=\"" + (finding.mount.id || "") + "\"> via " +
            finding.prefix + ".");
        }

        // A mount whose fiber tree holds no Redux store yet: the walk ran out, so say how far it got, once, and keep polling.
        if(!finding.store) {

          if(!bfsExhaustedLogged) {

            bfsExhaustedLogged = true;

            // eslint-disable-next-line no-console
            console.log("[DIRECTV-DIAG] Fiber root found but BFS visited " + String(finding.visited) + " nodes without finding Redux store. Continuing to poll.");
          }

          return;
        }

        // Cache the store reference for subsequent poll iterations. The store object is stable - Redux stores are never recreated.
        cachedStore = finding.store;

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-DIAG] Found Redux store after " + String(Math.round(performance.now() - pollStart)) + "ms (" + String(finding.visited) +
          " nodes visited).");
      }

      // Phase 3b: Extract the channel lineup from the Redux store state. The store is found early (~400ms after page load) but the SPA fetches channel data
      // asynchronously. We poll getState() each interval until the lineup appears. The validated path is state.channels.channelArrays (a ~152-element array,
      // though the exact count is market/DMA-dependent). Fallback paths cover plausible restructurings in future app versions.
      const state = cachedStore.getState();
      let channels: { callSign?: string; ccid?: string; channelName?: string; resourceId?: string }[] = [];

      if(state["channels"]) {

        const channelsState = state["channels"] as Record<string, unknown>;

        // Primary path: channelArrays is the validated location for the channel lineup array.
        if(Array.isArray(channelsState["channelArrays"])) {

          channels = channelsState["channelArrays"] as typeof channels;
        } else if(Array.isArray(channelsState["lineup"])) {

          channels = channelsState["lineup"] as typeof channels;
        } else if(Array.isArray(channelsState["channels"])) {

          channels = channelsState["channels"] as typeof channels;
        } else if(Array.isArray(channelsState["allChannels"])) {

          channels = channelsState["allChannels"] as typeof channels;
        }
      }

      // Fallback: some app versions may use a dedicated channelLineup reducer.
      if((channels.length === 0) && state["channelLineup"]) {

        const lineup = state["channelLineup"] as Record<string, unknown>;

        if(Array.isArray(lineup["channelArrays"])) {

          channels = lineup["channelArrays"] as typeof channels;
        } else if(Array.isArray(lineup["channels"])) {

          channels = lineup["channels"] as typeof channels;
        }
      }

      if(channels.length === 0) {

        // The channel data hasn't arrived yet - the SPA is still fetching from DirecTV's API. Log once and continue polling.
        if(!channelsEmptyLogged) {

          channelsEmptyLogged = true;

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-DIAG] Redux store found but channel lineup not yet populated. Waiting for async data fetch.");
        }

        return;
      }

      // Channel data found - stop polling and proceed with emission and (optionally) tuning.
      clearInterval(pollTimer);

      // eslint-disable-next-line no-console
      console.log("[DIRECTV-DIAG] Channel lineup populated: " + String(channels.length) + " channels (" + String(Math.round(performance.now() - pollStart)) +
        "ms total).");

      // Emit the channel lineup as a JSON array via console signal. The Node-side console listener parses this and populates the unified channel cache.
      const lineupData = channels.map((ch) => ({

        callSign: ch.callSign ?? "",
        channelId: ch.ccid ?? "",
        channelName: ch.channelName ?? "",
        resourceId: ch.resourceId ?? ""
      })).filter((ch) => ch.channelName && ch.channelId);

      // eslint-disable-next-line no-console
      console.log("[DIRECTV-CHANNELS] " + JSON.stringify(lineupData));

      // Phase 4: If not discovery-only, find and call playConsumable to tune to the target channel.
      if(discoverOnlyFlag) {

        return;
      }

      // If wreq wasn't captured naturally from chunk callbacks (DirecTV's current webpack build uses 2-element chunks without entry point callbacks), use a
      // synthetic chunk push to capture __webpack_require__. By this point webpack has fully initialized - it replaced the chunk array's push method with its own
      // webpackJsonpCallback handler during bootstrap. Pushing a synthetic chunk with an entry point callback (third element) triggers webpack to call it with
      // __webpack_require__ as the argument, giving us access to all loaded modules. The ref holder pattern isolates the synchronous callback mutation from
      // TypeScript's control flow narrowing - wreq is narrowed to null in this scope, so we capture into a holder and only assign after a null check.
      if(!wreq) {

        const wreqHolder: { ref: WreqType | null } = { ref: null };

        try {

          chunkArray.push([ ["__prismcast__"], {}, (wreqFn: unknown): void => {

            wreqHolder.ref = wreqFn as WreqType;
          } ]);
        } catch(err) {

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-DIAG] Synthetic chunk push error: " + String(err));
        }

        if(wreqHolder.ref) {

          wreq = wreqHolder.ref;

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-DIAG] Captured __webpack_require__ via synthetic chunk (" + String(Object.keys(wreq.m).length) + " modules).");
        } else {

          // eslint-disable-next-line no-console
          console.log("[DIRECTV-DIAG] Synthetic chunk push did not trigger callback - webpack handler may not be in place.");
        }
      }

      if(!wreq) {

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-FAIL] __webpack_require__ not captured (natural callback and synthetic chunk push both failed).");

        return;
      }

      // Names are compared through the shared normalizer, which the strategy's page preparation installs; the poll reads it after every new-document script ran.
      const normalize = window.__prismcastNormalizeChannelName;

      if(!normalize) {

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-FAIL] The channel name normalizer is not installed on this page.");

        return;
      }

      const normalizedTarget = normalize(targetName);

      // Find the target channel in the lineup by matching normalized channel name. Falls back to prefix-with-hyphen matching for local affiliates (e.g., "PBS"
      // matches "PBS-WXXD"). When multiple affiliates match the prefix (e.g., PBS-WQQC, PBS-WXXD, PBS-WZZC), we sort alphabetically and pick the first to ensure
      // deterministic selection consistent with the Node-side cache alias in processChannelLineup.
      const targetChannel = channels.find((ch) => normalize(ch.channelName ?? "") === normalizedTarget) ??
        channels.filter((ch) => normalize(ch.channelName ?? "").startsWith(normalizedTarget + "-"))
          .sort((a, b) => normalize(a.channelName ?? "").localeCompare(normalize(b.channelName ?? ""))).at(0);

      if(!targetChannel) {

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-FAIL] Channel \"" + targetName + "\" not found in lineup (" + String(channels.length) + " channels).");

        return;
      }

      // eslint-disable-next-line no-console
      console.log("[DIRECTV-DIAG] Target channel found: " + (targetChannel.channelName ?? "") + " (ccid=" + (targetChannel.ccid ?? "") +
        ", resourceId=" + (targetChannel.resourceId ?? "") + ").");

      // Find the playConsumable module by searching webpack module factories for the characteristic function signature. The factory source must contain both
      // "playConsumable" and "playAsset" to positively identify the module. Once found, load it via wreq(moduleId) which uses webpack's internal closure-based
      // cache and correctly resolves all closure dependencies. Manual factory execution (wreq.m[id](mod, exports, wreq)) does NOT work - it creates a fresh
      // closure scope where minified dependency variables are uninitialized, causing "a is not a function" at call time.
      let playConsumableFn: ((payload: Record<string, unknown>) => void) | null = null;

      for(const moduleId of Object.keys(wreq.m)) {

        // Webpack 5 may delete factories from wreq.m after loading. Skip non-function entries to avoid TypeError on .toString().
        if(typeof wreq.m[moduleId] !== "function") {

          continue;
        }

        let moduleSource: string;

        try {

          moduleSource = (wreq.m[moduleId] as { toString: () => string }).toString();
        } catch {

          continue;
        }

        if(moduleSource.includes("playConsumable") && moduleSource.includes("playAsset")) {

          // Load the module through webpack's own require function. This resolves all internal dependencies correctly via the closure-based module cache.
          try {

            const moduleExports = wreq(moduleId);

            if(typeof moduleExports["playConsumable"] === "function") {

              playConsumableFn = moduleExports["playConsumable"] as (payload: Record<string, unknown>) => void;
            } else {

              // Search all exports for a function whose source mentions playConsumable.
              for(const exportKey of Object.keys(moduleExports)) {

                const exportVal = moduleExports[exportKey];

                if((typeof exportVal === "function") && exportVal.toString().includes("playConsumable")) {

                  playConsumableFn = exportVal as (payload: Record<string, unknown>) => void;

                  break;
                }
              }
            }
          } catch(loadErr) {

            // eslint-disable-next-line no-console
            console.log("[DIRECTV-TUNE-FAIL] Found playConsumable factory (module " + moduleId + ") but failed to load: " + String(loadErr));

            return;
          }

          break;
        }
      }

      if(!playConsumableFn) {

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-FAIL] playConsumable module not found in webpack modules.");

        return;
      }

      // eslint-disable-next-line no-console
      console.log("[DIRECTV-DIAG] Dispatching playConsumable for " + (targetChannel.channelName ?? "") + ".");

      // Call playConsumable directly with the validated payload. The function is self-dispatching - it uses the dispatch and getState functions passed in the
      // payload to internally dispatch Redux actions for authorization, CDN token generation, manifest construction, and player initialization. This is NOT a
      // Redux action creator - do not wrap the call in store.dispatch().
      try {

        // The payload mirrors the live-linear consumable shape DirecTV's player expects for the "on now" program of a linear channel. These are reverse-engineered
        // values for an undocumented API: consumableType "LINEAR", the "OnNow" badge, the isPlayable constraint, makeFullscreen, and restart are the validated
        // fields a successful live tune requires. duration is a nominal one-hour placeholder (3600 seconds) for the open-ended live tile, not a real program
        // length - the player treats LINEAR content as continuous and does not honor this value.
        playConsumableFn({

          consumable: {

            augmentation: { constraints: { isPlayable: true } },
            badges: ["OnNow"],
            consumableType: "LINEAR",
            duration: 3600,
            programChannelId: targetChannel.resourceId ?? ""
          },
          consumableResourceId: targetChannel.resourceId ?? "",
          dispatch: cachedStore.dispatch,
          getState: cachedStore.getState,
          makeFullscreen: true,
          restart: false
        });

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-OK]");
      } catch(err) {

        // eslint-disable-next-line no-console
        console.log("[DIRECTV-TUNE-FAIL] Dispatch error: " + String(err));
      }
    }, POLL_INTERVAL);
  }, channelName, discoverOnly, INTERCEPTOR_POLL_BUDGET_MS)));
}

/**
 * Installs the DirecTV webpack interceptor before navigation. Called by the coordinator's resolveDirectUrl before page.goto fires. Always returns null so
 * channel selection runs directvGridStrategy, which awaits the interceptor result and falls back to logo click if it fails. The interceptor is installed
 * regardless of cache state - warm tunes dispatch playConsumable immediately, cold tunes discover the channel via Redux store extraction during page load.
 *
 * @param channelSelector - The channel selector string (e.g., "CNN", "ESPN").
 * @param page - The Puppeteer page for evaluateOnNewDocument installation and console listener setup.
 * @returns Always null - channel selection is never skipped.
 */
async function resolveDirectvDirectUrl(channelSelector: string, page: Page): Promise<Nullable<string>> {

  const normalizedName = normalizeChannelName(channelSelector);

  // Set up console listeners for all tunes. Must be registered before navigation so we capture signals emitted during page load.
  setupConsoleListeners(page);

  // Create a per-page tune state. The console listener resolves this page's entry when [DIRECTV-TUNE-OK] or [DIRECTV-TUNE-FAIL] is emitted.
  const { promise, resolve } = Promise.withResolvers<boolean>();
  const tuneState: TuneState = { promise, resolve };

  pendingTunes.set(page, tuneState);

  // Install the webpack interceptor. It runs before any page JavaScript and captures __webpack_require__ from the first webpack chunk push.
  try {

    await installDirectTuneInterceptor(page, channelSelector, false);
  } catch(error) {

    LOG.debug("tuning:directv", "Failed to install interceptor for %s: %s.", channelSelector, formatError(error));
    pendingTunes.delete(page);

    return null;
  }

  // Log cache state for diagnostics. Both warm and cold paths return null so channel selection always runs directvGridStrategy, which awaits the interceptor
  // result and falls back to logo click if it fails.
  if(directvCache.map.has(normalizedName)) {

    LOG.debug("tuning:directv", "Warm cache for %s. Interceptor will dispatch playConsumable during page load.", channelSelector);
  } else {

    LOG.debug("tuning:directv", "Cold cache for %s. Interceptor will discover and tune during page load.", channelSelector);
  }

  return null;
}

/**
 * DirecTV grid strategy: waits for the webpack interceptor to complete the tune via playConsumable dispatch. The interceptor was already installed by
 * resolveDirectvDirectUrl before navigation. This function awaits the tune result promise with a timeout, falling back to the logo click strategy if the
 * interceptor fails or times out.
 * @param page - The Puppeteer page object.
 * @param profile - The resolved site profile with a non-null channelSelector.
 * @param options - The clock the tune wait and the fallback run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function directvGridStrategy(page: Page, profile: ChannelSelectionProfile, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  const channelName = profile.channelSelector;

  // If resolveDirectvDirectUrl set up a tune promise for this page, await it with a timeout. The interceptor fires during page load and emits [DIRECTV-TUNE-OK]
  // or [DIRECTV-TUNE-FAIL] when the playConsumable dispatch completes.
  const tuneState = pendingTunes.get(page);

  if(tuneState) {

    /* Bound the tune wait through the shared guide wait, the tune timeout its ceiling and its stall window, so it also ends at once with the tune's stream or the
     * page's close. Each outcome is carried by the result value directly: true is a tune the interceptor confirmed, false is one it reported as failed,
     * and null is no signal at all, which a wait that ended any other way answers too. Keeping "reported failure" separate from "nothing arrived" is what tells
     * us whether the interceptor ran and failed or stalled silently.
     */
    let tuned: Nullable<boolean> = null;

    try {

      tuned = await waitOnGuide({ clock, describe: "the DirecTV interceptor's tune signal", page, ready: async (): Promise<boolean> => tuneState.promise,
        windowMs: TUNE_TIMEOUT });
    } catch {

      // No signal arrived before the wait ended, which the lapse's answer below reports.
    }

    // Clean up after resolution or lapse. In the success case the console listener already resolved the promise; on a lapse this removes the stale entry so a
    // late-arriving console signal is a no-op.
    pendingTunes.delete(page);

    if(tuned) {

      LOG.debug("tuning:directv", "Interceptor tune succeeded for %s.", channelName);

      return { directTune: true, success: true };
    }

    // Invalidate the cache entry so the next tune rediscovers the channel with fresh IDs from the Redux store rather than retrying with the same stale data.
    directvCache.invalidate(channelName);

    if(tuned === false) {

      LOG.debug("tuning:directv", "Interceptor reported tune failure for %s. Invalidated cache entry. Falling back to logo click.", channelName);
    } else {

      LOG.debug("tuning:directv", "Timed out waiting for interceptor signal for %s (%sms). Invalidated cache entry. Falling back to logo click.",
        channelName, TUNE_TIMEOUT);
    }
  }

  // Fallback: use the logo click strategy. The interceptor either failed or was not set up (should not happen in normal flow).
  return await directvLogoClickFallback(page, channelName, { clock });
}

/**
 * Logo click fallback for DirecTV Stream. Catalog tunes land on the Watch Now page, which carries no logo column, so the fallback opens the guide first whenever
 * the page is anywhere else. The guide's logo column is NOT virtualized - all ~152 channel logos are always in the DOM with aria-label="view {channelName}"
 * attributes. This function:
 * 1. Loads the guide, the way discovery does, unless the page is already on it; a guide that will not load fails the tune as an unavailable guide
 * 2. Finds the logo element by aria-label
 * 3. Scrolls it into view and clicks it (DOM click, not coordinate-based - an invisible overlay blocks coordinate clicks)
 * 4. Waits for the mini-guide play button to appear
 * 5. Clicks the inner Pressable to start playback
 *
 * @param page - The Puppeteer page object.
 * @param channelName - The channel selector value (display name as shown in the guide).
 * @param options - The clock the guide's load, its wait and the settle pauses run on. See GuideRunOptions.
 * @returns Result object with success status and optional failure reason.
 */
async function directvLogoClickFallback(page: Page, channelName: string, { clock = systemClock }: GuideRunOptions = {}): Promise<ChannelSelectorResult> {

  LOG.debug("tuning:directv", "Logo click fallback for %s.", channelName);

  if(!page.url().startsWith(DIRECTV_GUIDE_URL)) {

    try {

      await loadDocument(page, DIRECTV_GUIDE_URL, { ceilingMs: CONFIG.streaming.navigationTimeout, clock, readiness: "load" });
    } catch(error) {

      LOG.debug("tuning:directv", "Guide load for the logo click fallback failed for %s: %s.", channelName, formatError(error));

      return { guideUnavailable: true, reason: "DirecTV guide failed to load for the logo click fallback.", success: false };
    }
  }

  // Wait for the guide grid to render. The logo column loads progressively as React renders the channel list.
  try {

    await waitOnGuide({ clock, describe: "the DirecTV guide's channel logos", page, ready: untilSelector(page, "[aria-label^=\"view \"]", { visible: true }) });
  } catch {

    return { guideUnavailable: true, reason: "DirecTV guide grid did not load (no channel logos found).", success: false };
  }

  // Find and scroll to the target channel's logo. We use DOM element.click() rather than coordinate-based page.mouse.click because DirecTV has an invisible
  // overlay (React Native for Web Pressable) that intercepts coordinate-based clicks. DOM click dispatches directly to the element, bypassing coordinate
  // hit-testing. The find-and-scroll step tags the element with a data attribute so the subsequent click step can retrieve it without duplicating the search.
  const found = await evaluateWithAbort(page, (name: string): boolean => {

    const normalize = window.__prismcastNormalizeChannelName;

    // Try exact match first, then a match of normalized names, then prefix match for local affiliates. A page without the shared normalizer tries the exact match alone.
    let logo = document.querySelector("[aria-label=\"view " + name + "\"]");

    if(!logo && normalize) {

      const lowerName = normalize(name);

      const logos = Array.from(document.querySelectorAll("[aria-label^=\"view \"]")).map((el) => ({

        el: el as HTMLElement,
        label: normalize((el.getAttribute("aria-label") ?? "").slice("view ".length))
      }));

      // Tier 2: exact match of normalized names.
      for(const { el, label } of logos) {

        if(label === lowerName) {

          logo = el;

          break;
        }
      }

      // Tier 3: prefix match for local affiliates (e.g., "PBS" matches "PBS-WXXD"). When multiple affiliates match (e.g., PBS-WQQC, PBS-WXXD, PBS-WZZC), pick
      // the first alphabetically for deterministic selection consistent with the webpack interceptor and the Node-side cache alias in processChannelLineup.
      if(!logo) {

        const prefixMatches = logos.filter(({ label }) => label.startsWith(lowerName + "-"));

        prefixMatches.sort((a, b) => a.label.localeCompare(b.label));
        logo = prefixMatches[0]?.el ?? null;
      }
    }

    if(!logo) {

      return false;
    }

    // Tag the element so the click step can find it without repeating the search.
    logo.setAttribute("data-prismcast-target", "1");

    // Scroll the logo into view so the mini-guide overlay appears at a visible position.
    logo.scrollIntoView({ behavior: "instant", block: "center" });

    return true;
  }, [channelName]);

  if(!found) {

    // Log available channels from the logo column to help users identify the correct channelSelector value.
    const availableChannels = await evaluateWithAbort(page, (): string[] => {

      const logos = document.querySelectorAll("[aria-label^=\"view \"]");

      return Array.from(logos).map((el) => (el.getAttribute("aria-label") ?? "").slice("view ".length)).filter((name) => name.length > 0).toSorted();
    });

    logAvailableChannels({

      availableChannels,
      channelName,
      guideUrl: DIRECTV_GUIDE_URL,
      presetSuffix: "-directv",
      providerName: "DirecTV Stream"
    });

    return { reason: "Could not find channel " + channelName + " in DirecTV Stream guide.", success: false };
  }

  // Brief settle delay after scrolling for animations and lazy content to finish.
  await clock.delay(300);

  // Click the previously-tagged logo element via DOM click.
  const logoClicked = await evaluateWithAbort(page, (): boolean => {

    const logo = document.querySelector<HTMLElement>("[data-prismcast-target=\"1\"]");

    if(!logo) {

      return false;
    }

    logo.removeAttribute("data-prismcast-target");
    logo.click();

    return true;
  });

  if(!logoClicked) {

    LOG.debug("tuning:directv", "Tagged logo element not found after scroll delay for %s.", channelName);

    return { reason: "DirecTV logo element disappeared after scrolling for " + channelName + ".", success: false };
  }

  // Wait for the mini-guide overlay to appear with the "on now" play button. DirecTV shows a mini-guide strip when a logo is clicked, with the currently-airing
  // program tile that starts playback when clicked.
  try {

    await page.waitForSelector("[aria-label^=\"on now,\"]", { timeout: CONFIG.streaming.videoTimeout, visible: true });
  } catch {

    return { reason: "DirecTV mini-guide play button did not appear for " + channelName + ".", success: false };
  }

  // Brief settle delay for the play button's React state to bind.
  await clock.delay(200);

  // Click the inner Pressable element inside the on-now tile. The outer element has the aria-label but the clickable Pressable is the first focusable child.
  const clicked = await evaluateWithAbort(page, (): boolean => {

    const onNow = document.querySelector<HTMLElement>("[aria-label^=\"on now,\"]");

    if(!onNow) {

      return false;
    }

    // Find the inner clickable element. DirecTV uses tabindex="0" on Pressable components.
    const pressable = onNow.querySelector<HTMLElement>("[tabindex=\"0\"]") ?? onNow;

    pressable.click();

    return true;
  });

  if(!clicked) {

    return { reason: "Failed to click DirecTV play button for " + channelName + ".", success: false };
  }

  LOG.info("DirecTV logo click fallback succeeded for %s.", channelName);

  return { success: true };
}

/**
 * Discovers all channels from DirecTV Stream by installing the webpack interceptor with discoverOnly=true, navigating to the guide page, and waiting for the
 * Redux store extraction to emit the channel lineup, reading the guide on every call. The Redux store contains the complete channel lineup, so a single page load
 * fully enumerates all available channels. Requires handlesOwnNavigation on the provider module because the interceptor must be installed before navigation.
 *
 * The walk reads into a draft of the channel cache, which replaces the live lineup only when the read succeeds, so the held lineup serves every reader and tune
 * while the walk runs and stays in place when the walk finds nothing.
 * @param page - The Puppeteer page object (fresh page, not yet navigated).
 * @param options - The clock the walk's load and its lineup wait run on. See GuideRunOptions.
 * @returns The discovered channels, and whether they are the whole lineup.
 */
async function discoverDirectvChannels(page: Page, { clock = systemClock }: GuideRunOptions = {}): Promise<GuideLineup> {

  // The walk's console listener is registered before navigation so it captures the [DIRECTV-CHANNELS] signal.
  return walkIntoDraft({

    cache: directvCache,
    listeners: (draft) => ({ console: createConsoleListener(page, draft) }),
    page,
    walk: async (draft): Promise<DiscoveredChannel[]> => {

      // Install the interceptor in discover-only mode - skip the playConsumable tune phase.
      try {

        await installDirectTuneInterceptor(page, "", true);
      } catch(error) {

        // The walk's caller closes the page to end the walk (a refresh, the walk's deadline or a stop), so an install the close cut short is recorded at debug
        // level, and an install that failed on a page still open warns.
        if(page.isClosed()) {

          LOG.debug("tuning:directv", "Discovery stopped before its interceptor installed because its page closed.");
        } else {

          LOG.warn("Failed to install DirecTV discovery interceptor: %s.", formatError(error));
        }

        return [];
      }

      await loadDocument(page, DIRECTV_GUIDE_URL, { clock, readiness: "load" });

      /* Wait for the channel lineup to be emitted by the interceptor, through the shared guide wait with the discovery budget as its ceiling and its stall
       * window, since the interceptor's own in-page budget ends the read well inside it whatever the page does: read the draft's completeness mark on a cadence
       * and stop the moment it is set. The Redux store extraction polls at 200ms intervals in the browser context. The page's close, and the page check for a
       * page closed before the wait began, end the wait as soon as the page is gone: a closed page can never deliver another console signal, so waiting out the
       * remaining clock would only postpone the settlement of a walk its caller has already stopped. The wait's outcome is deliberately unread, because the
       * draft is the truth: the empty-result path below handles every early exit.
       */
      const elapsed = startTimer();

      try {

        await waitOnGuide({ clock, describe: "the DirecTV channel lineup", page, ready: untilRead({ cadenceMs: 500, clock,
          read: async (): Promise<boolean> => draft.complete() || page.isClosed(), until: (done: boolean): boolean => done }), windowMs: DISCOVERY_TIMEOUT });
      } catch {

        // The empty-result check below reports a wait that ended without the lineup.
      }

      if(!draft.complete() || (draft.map.size === 0)) {

        LOG.debug("tuning:directv", "Discovery timed out or returned empty results after %sms.", elapsed());

        return [];
      }

      LOG.debug("tuning:directv", "Discovery completed: %s channels in %sms.", draft.map.size, elapsed());

      return draft.discovered();
    }
  });
}

export const directvProvider: ProviderModule = {

  discoverChannels: discoverDirectvChannels,
  getCachedChannels: directvCache.cached,
  guideUrl: DIRECTV_GUIDE_URL,
  handlesOwnNavigation: true,
  label: signIn.name,

  // Profile for DirecTV Stream (stream.directv.com) live guide. The guide page is a React Native for Web SPA where all ~152 channel logos are always in the DOM
  // (not virtualized). The primary tuning mechanism bypasses DOM interaction entirely by injecting into webpack internals - capturing __webpack_require__ via the
  // chunk push array, extracting the Redux store from the React fiber tree, and dispatching the playConsumable action to switch channels. The fallback uses logo
  // aria-label matching with DOM click (coordinate clicks are blocked by an invisible overlay). Uses selectReadyVideo because the page has multiple video elements.
  profile: {

    category: "multiChannel",
    channelSelection: { strategy: "directvGrid" },
    description: "DirecTV Stream with direct tune via webpack injection. Set Channel Selector to the channel name as shown in the guide (e.g., CNN, ESPN, NBC).",
    extends: "standard",
    selectReadyVideo: true,
    summary: "DirecTV Stream (guide grid, needs selector)"
  },
  profileName: "directvStream",
  signIn,
  slug: signIn.id,
  strategy: {

    clearCache: clearDirectvCache,
    execute: directvGridStrategy,
    prepare: installChannelNameNormalizer,
    resolveDirectUrl: resolveDirectvDirectUrl
  },
  strategyName: "directvGrid",

  // DirecTV Stream plays one stream at a time for an account in a browser, and a second tab shows a screen saying so in place of the player.
  streamLimit: { known: 1, screenText: "You can only stream video in one browser tab at a time" }
};
