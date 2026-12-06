/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * dom.helpers.ts: Foundation for the DOM-runtime test tier under test/integration/dom-runtime/. Where the integration tier exercises production routes end-to-end at
 * the HTTP boundary, the DOM-runtime tier exercises the code a page runs in the browser: the page modules under src/webui/ that a page names through
 * <script type="module" src>, run through the page's real entry. Unit tests assert "the server emits X"; this tier asserts "when the page runs, it does Y."
 *
 * Architecture:
 *
 *   1. Boot a per-test integration context (temp data dir + LIFO cleanup).
 *   2. Boot the production-shaped Express app on an ephemeral port (bootApp). This is the same listener the real client would talk to - fetch calls from
 *      the synthetic DOM hit real production routes, persisting state to the temp data dir.
 *   3. Fetch the served HTML from the bootApp at the requested path.
 *   4. Construct a happy-dom Window with every timeout's delay capped at zero, intervals keeping theirs, and with a stand-in for AbortSignal.timeout whose
 *      signals end only when a row runs them out through runTimeLimits(). The Window's URL is pointed at the bootApp listener so relative-URL fetch calls from
 *      the page's code resolve against the production server.
 *   5. Load the served HTML into the Window, each option its markup marks selected selected as a browser's parser selects it. happy-dom evaluates no script of
 *      its own, and a module tag the parser meets is refused by happy-dom itself, which writes the refusal to the Window's console, where no row reads it.
 *   6. Install the top layer stand-in on the Window's document, described below, and the browser's own rule for the hidden attribute.
 *   7. Run the page's entry modules through runEntryModules(), or one module through importModule(path), each loaded from its TypeScript source under src/
 *      through Node's module linker (test/helpers/modules.helpers.ts), which needs node --experimental-vm-modules.
 *
 * happy-dom renders no top layer, so every Window the context builds carries one stand-in for it (src/testing/topLayer.helpers.ts), which models what the
 * page's code calls or reads:
 *
 *   - showPopover and hidePopover, each firing beforetoggle at once and queuing toggle a task later, a hide and a show in one task making one toggle, each event
 *     a ToggleEvent naming its states and its source. A call on an element with no popover attribute is refused, as is a show off the page, and a canceled
 *     beforetoggle keeps a show from happening. An auto popover's show hides every other open auto popover, a manual one leaves them open, and an open popover
 *     leaving the page leaves the top layer with no event.
 *   - A press on a button carrying popovertarget, or on anything inside it, run by its popovertargetaction once the press's dispatch ends, unless it was
 *     canceled.
 *   - showModal, marking the dialog modal until its close: refused on a dialog off the page or open and not modal, returning on one already modal, and hiding
 *     every open auto popover with no event, as Safari does, so a page that leaves a menu for the browser to close fails a row.
 *   - :popover-open and :modal, answered through matches, closest, querySelector and querySelectorAll, and a closed popover computing as not displayed under a
 *     rule ahead of the page's sheets, which a display the page gives a popover wins over. A page rule keyed on :popover-open or :modal is dead in this tier,
 *     because happy-dom's cascade reads the page's sheets as written.
 *   - ariaNotify on a document and an element, each call recorded for a row to read through readTopLayer, which also reads the top layer's order.
 *
 * It models no light dismiss, no key, no inertness and no focus move, which the browser tier holds, and no popover nested in another. The stand-in is held to
 * Chrome by the scenario table in test/helpers/topLayer.helpers.ts, which runs in this tier and in the browser tier alike, and each place it differs from Chrome
 * on purpose is a row of that table with its reason: a modal show hides the open auto popovers with no event, a popover removed and shown again in one task
 * reads as never hidden, the mark of an element that left the page stands until the stand-in's observer runs a microtask later, and a dialog's close event
 * fires inside its close.
 *
 * happy-dom loads no linked stylesheet, so this tier holds no page sheet, and it holds no rule of a browser's own, so an element carrying the hidden attribute
 * would compute as displayed. The Window therefore carries the browser's rule for the attribute, and that rule alone, so a row reads a hide the page writes as
 * a browser does, and test/browser/hidden.browser.ts holds Chrome to the same reading. Every other look of the page is the browser tier's to read.
 *
 * The landing page's suites open it through openLandingPage, the one landing loader: it plants the doubles the page's code needs in a synthetic DOM, marks the
 * setup wizard as seen unless a row asks otherwise, gives the row a moment to plant what the page meets as it starts, runs the page's real entry, and hands the
 * row every page module's exports in one object. A row therefore runs against the module graph and the start-up order a user's page holds, never a selection of
 * it. The doubles stand in for what happy-dom lacks or what would keep a row from settling:
 *
 *   - EventSource, which happy-dom does not implement, recording each stream the page opens in window.harnessStreams and each listener the page registers, so
 *     a row reads the streams the page holds and delivers a stream event through one stream's own emitter or through window.harnessDispatch(type, payload).
 *   - window.setInterval and window.clearInterval, through a recorder that keeps each interval under its own handle in window.harnessIntervals and drops it at
 *     its clear, because an armed interval never lets happy-dom's settle finish and the status display arms two at every load. A row that stubs either later
 *     still gets its stub, because the page reads its timer functions from window at call time.
 *   - A dismissed toast's own motion, which happy-dom draws none of, so a toast carrying the leaving mark lists one held motion until a row settles it, as a
 *     browser keeps a dismissed toast on the page while its exit runs. Without it the tier, which fires every timer at its first flush, would remove every timed
 *     toast at that flush, and no row could read a toast a person meets within its time.
 *   - reportError, which happy-dom lacks and the entry hands a start-up's throw to. A reported error rejects the setup as that error itself, and a row that
 *     watches a report and the start-ups after it plants its own reportError, since its plants run after the doubles.
 *
 * Why happy-dom and not jsdom: beyond the top layer, which neither renders, the page's DOM usage is narrow and standard (querySelector, classList,
 * addEventListener, getBoundingClientRect, localStorage, fetch). happy-dom resolves these ~3-5x faster than jsdom and has no Custom Elements or Shadow DOM
 * dependencies that would require jsdom's wider coverage.
 *
 * Disposal: composed from createIntegrationContext. The Window is registered as a cleanup hook so it closes BEFORE the bootApp listener tears down - happy-dom
 * has open async tasks (microtasks, timers) that need to settle before the surrounding context completes - and each entry's page controller is aborted ahead of
 * the Window's close, which ends every listener its start-ups added. The disposal protocol drains LIFO via the structural Symbol.asyncDispose contract of the
 * inner integration context.
 */

import type { BootedApp, DisposableIntegrationContext } from "./integration.helpers.ts";
import type { Document, HTMLOptionElement } from "happy-dom";
import { Element, Window } from "happy-dom";
import { bootApp, createIntegrationContext, initializePersistence } from "./integration.helpers.ts";
import type { ModuleNamespace } from "./modules.helpers.ts";
import { TOAST_EXIT_CLASS } from "../../src/routes/kit/components.shared.ts";
import assert from "node:assert/strict";
import { checkPageTestCatalogRows } from "./catalog.helpers.ts";
import { createModuleLoader } from "./modules.helpers.ts";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { installTopLayer } from "../../src/testing.helpers.ts";

// The source root page modules are imported from, which a static route address's path names beneath.
const SOURCE_ROOT = fileURLToPath(new URL("../../src/", import.meta.url));

// A static route address, /static/<token>/<path>.js, and the compiled path it carries.
const STATIC_ADDRESS = /^\/static\/[^/]+\/(.+)\.js$/;

// The name an entry exports the page's controller under.
const PAGE_CONTROLLER = "pageController";

// The browser's own rule for the hidden attribute, at the lowest rank an author rule takes, so a display the page writes on an element still wins over it, as it
// wins over the browser's.
const HIDDEN_RULE = ":where([hidden]) { display: none; }";

/**
 * The EventSource double the landing loader plants on the Window before the page's entry runs. The status display opens new EventSource('/streams/status') as it
 * starts, and happy-dom does not implement the class. The double satisfies the surface the page exercises - addEventListener registration, close on reconnect,
 * onopen and onerror assignment - and records each stream the page opens in window.harnessStreams, the stream itself with its address, whether it was closed
 * and an emitter of its own events, so a row reads the streams the page holds and delivers an event to one stream alone. Each listener also goes into one
 * registry every stream shares, so a row can deliver an event through window.harnessDispatch(type, payload), the only route into the status display's private
 * state, which reaches the listeners of every stream the page has opened, a closed one's among them.
 */
const EVENT_SOURCE_STUB = [

  "window.harnessSseListeners = {};",
  "window.harnessStreams = [];",
  "window.EventSource = function(url) {",
  "  const listeners = {};",
  "  this.addEventListener = (type, handler) => {",
  "    (listeners[type] ??= []).push(handler);",
  "    (window.harnessSseListeners[type] ??= []).push(handler);",
  "  };",
  "  this.close = () => { this.closed = true; };",
  "  this.closed = false;",
  "  this.emit = (type, payload) => { for(const handler of listeners[type] ?? []) { handler({ data: JSON.stringify(payload) }); } };",
  "  this.onerror = null;",
  "  this.url = url;",
  "  window.harnessStreams.push(this);",
  "};",
  "window.harnessDispatch = function(type, payload) {",
  "  var handlers = window.harnessSseListeners[type] || [];",
  "  for(var i = 0; i < handlers.length; i++) { handlers[i]({ data: JSON.stringify(payload) }); }",
  "};"
].join("\n");

/**
 * The interval recorder the landing loader plants on the Window in place of setInterval and clearInterval. Each interval is kept in window.harnessIntervals under
 * the handle it was given, with its callback and its delay, and dropped at its clear, so a row reads the intervals the page holds armed and runs one by hand.
 */
const INTERVAL_RECORDER = [

  "window.harnessIntervals = new Map();",
  "(() => {",
  "  let last = 0;",
  "  window.setInterval = (callback, delay) => { last += 1; window.harnessIntervals.set(last, { callback, delay }); return last; };",
  "  window.clearInterval = (handle) => { window.harnessIntervals.delete(handle); };",
  "})();"
].join("\n");

/**
 * One dismissed toast's held motion: the animation its getAnimations lists, the resolve and the reject its finished promise settles by, and whether a row has
 * settled it.
 */
interface HeldMotion {

  readonly animation: { readonly finished: Promise<unknown>; playState: "finished" | "idle" | "running" };
  readonly reject: (reason: unknown) => void;
  readonly resolve: (value: unknown) => void;
  settled: boolean;
}

/**
 * A page's dismissed toasts' motion: its window, whether a toast that takes the leaving class takes a held motion, and each leaving toast's motion.
 */
interface ToastMotions {

  held: boolean;
  readonly motions: WeakMap<Element, HeldMotion>;
  readonly window: Window;
}

// Each landing page's toast motion, by its document.
const toastMotions = new WeakMap<Document, ToastMotions>();

// Whether this process has patched happy-dom's getAnimations, which sits on the prototype every window of the process shares.
let toastMotionPatched = false;

/**
 * Reads a leaving toast's held motion, which it takes the first time it is read on a page holding a dismissed toast's motion, in that page's own realm.
 * @param element - The element.
 * @returns The motion, or undefined for an element that holds none.
 */
function heldMotionOf(element: Element): HeldMotion | undefined {

  const page = toastMotions.get(element.ownerDocument);
  const existing = page?.motions.get(element);

  if(!page || existing || !page.held || !element.matches(".toast." + TOAST_EXIT_CLASS)) {

    return existing;
  }

  const { promise, reject, resolve } = page.window.Promise.withResolvers<unknown>();
  const motion: HeldMotion = { animation: { finished: promise, playState: "running" }, reject, resolve, settled: false };

  // A browser marks a canceled animation's rejected finish as handled, so a cancel no caller waits on raises no unhandled rejection in this tier as well.
  promise.catch(() => undefined);
  page.motions.set(element, motion);

  return motion;
}

/**
 * Plants the stand-in for a dismissed toast's own motion on a landing page, which happy-dom lacks: its getAnimations lists only what animate() made, so the kit
 * would find no motion on a dismissed toast and remove it within the dismissal, where a browser keeps the toast on the page while its exit runs. A toast carrying
 * the leaving class lists one motion of its own after what happy-dom's method lists, the same object at every read, held until a row settles it through
 * window.harnessSettleToastMotion(toast, outcome): "finish" resolves its finished promise, and "cancel" rejects it with an AbortError, as a browser's Animation
 * does, so a leave that waits on every motion through Promise.all strands its toast here as it would in a browser. A settled motion is listed no more. The
 * motion is held rather than playing, because the tier fires every timer at its first flush and happy-dom ends a playing animation on a timer. Setting
 * window.harnessToastMotionHeld to false lists no motion for a toast that has none yet, as a page under a reduced-motion preference draws none, and the kit then
 * removes that toast within its dismissal. The patch is made once for the process and acts only for an element of a page the stand-in holds state for, as the
 * top layer stand-in's are, so no page's motion reaches another's.
 * @param window - The page's window.
 */
function installToastMotion(window: Window): void {

  if(!toastMotionPatched) {

    const listed = Reflect.get(Element.prototype, "getAnimations") as (...options: unknown[]) => unknown[];

    toastMotionPatched = true;
    Object.defineProperty(Element.prototype, "getAnimations", { configurable: true, value: function(this: Element, ...options: unknown[]): unknown[] {

      const own = Reflect.apply(listed, this, options);
      const motion = heldMotionOf(this);

      return (motion && !motion.settled) ? [ ...own, motion.animation ] : own;
    }, writable: true });
  }

  const page: ToastMotions = { held: true, motions: new WeakMap(), window };

  toastMotions.set(window.document, page);
  Object.defineProperties(window, {

    harnessSettleToastMotion: { configurable: true, value: (toast: Element, outcome: "cancel" | "finish"): void => {

      const motion = heldMotionOf(toast);

      if(!motion || motion.settled) {

        throw new Error("The toast holds no motion to settle.");
      }

      motion.settled = true;
      motion.animation.playState = (outcome === "finish") ? "finished" : "idle";

      if(outcome === "finish") {

        motion.resolve(motion.animation);

        return;
      }

      motion.reject(new window.DOMException("The animation was canceled.", "AbortError"));
    } },
    harnessToastMotionHeld: { configurable: true, get: (): boolean => page.held, set: (held: boolean): void => { page.held = held; } }
  });
}

/**
 * Options for createDomTestContext. All fields optional; defaults reflect the most common case, the landing page.
 */
export interface DomTestContextOptions {

  /**
   * The address hash the Window is built at, "#" included, so the page's tab selection reads it as a browser's first load does and no hashchange fires for it.
   * Defaults to none, the address a fresh visit carries.
   */
  readonly hash?: string;

  /** Path on the bootApp to load. Defaults to "/" - the landing page. */
  readonly path?: string;

  /** When true, skip initializePersistence. Use only for tests that exercise routes which don't read user state (rare). Default false. */
  readonly skipPersistence?: boolean;

  /**
   * The source each named page module is replaced by for this page, by the module's path under src/ with forward slashes, such as "webui/landing.ts", for a row
   * that must run the page without the behavior a module holds. Defaults to none.
   */
  readonly standIns?: Readonly<Record<string, string>>;
}

/**
 * Per-test context for DOM-runtime tests. Composes the integration context with a synthetic DOM and the bootApp listener that the synthetic DOM talks to. Tests
 * interact with the Window directly (window.document, window.localStorage, etc.) and run the page's modules through runEntryModules or importModule.
 *
 * The Window and Document fields are typed via happy-dom's exports. happy-dom's types diverge from lib.dom in places (its Window does not extend the global
 * Window interface), so tests that need a specific lib.dom type for a return value cast at the assertion site rather than fighting a structural type lift.
 */
export interface DomTestContext {

  /**
   * The bootApp Express application, for inspection. Nothing may be mounted on it: its request pipeline closes with the error handling, so anything mounted after
   * it would hand its errors to Express's own handler rather than PrismCast's.
   */
  readonly app: BootedApp["app"];

  /** Absolute path to the per-test temp data directory. Production paths resolver points here for the duration of the binding scope. */
  readonly dataDir: string;

  /** The synthetic DOM Document. Tests query/mutate the DOM through this surface. */
  readonly document: Document;

  /** The full HTML response from the bootApp at the requested path. Held so tests can assert on raw HTML if needed. */
  readonly html: string;

  /** Bound port number of the bootApp listener (ephemeral, OS-assigned). */
  readonly port: number;

  /** Composes a full URL against the bootApp listener for the given path. Convenience over manual port string concatenation. */
  readonly urlFor: (path: string) => string;

  /** The synthetic DOM Window. Carries window.fetch (resolves relative URLs against the bootApp), window.localStorage, etc. */
  readonly window: Window;

  /**
   * Evaluates JavaScript in the Window's global scope. Use to bootstrap test fixtures (e.g., setting window.somePreset before the page starts) or to inspect
   * post-execution state via expressions like ctx.evaluate("typeof window.channelTable").
   * @param code - JavaScript source text to evaluate.
   * @returns The completion value of the expression, as returned by happy-dom's eval implementation.
   */
  evaluate(code: string): unknown;

  /**
   * Evaluates JavaScript and round-trips the result through JSON.stringify (in the happy-dom sandbox) and JSON.parse (in the test process). Use this whenever
   * the expression returns an object or array - happy-dom's VM sandbox uses its own Array/Object prototypes, which fail Node's deepStrictEqual reference checks
   * even when the structure matches. JSON round-tripping returns plain Node objects, so deepEqual works as expected.
   *
   * Limitations: anything JSON.stringify drops (functions, undefined, symbols, circular references) is lost in the round-trip. For those cases, evaluate
   * primitive properties one at a time via evaluate(), or assemble an inspection-friendly object inside the eval expression.
   *
   * @param code - JavaScript expression whose result is JSON-serializable. The harness wraps this in JSON.stringify before evaluating.
   * @returns The deserialized value as `unknown`. Callers narrow at the assertion site, mirroring readPersistedJson's contract.
   */
  evaluateJson(code: string): unknown;

  /**
   * Drains happy-dom's pending microtasks and timers via window.happyDOM.waitUntilComplete(). Use after triggering any operation that returns a Promise from
   * inside the sandbox (async controllers, fetch handlers, deferred renders) and before asserting on the post-resolution state. Without this drain, the
   * sandbox's microtask queue is still pending when the test process advances to its next synchronous line, and assertions read pre-resolution values.
   */
  flushAsync(): Promise<void>;

  /**
   * Imports a module from its TypeScript source under src/ into the Window, with every module beneath it, through Node's module linker, and evaluates it. Each
   * file is one instance per Window, so a module the page's entry already imported is that instance.
   * @param path - The module's path under src/, such as "webui/debug.ts".
   * @returns The module's namespace.
   * @throws An Error naming --experimental-vm-modules when the process runs without it.
   */
  importModule(path: string): Promise<ModuleNamespace>;

  /**
   * Gathers the exports of every page module the Window holds into one object. A shared file's export and a page module's re-export of the same binding are one
   * name.
   * @returns Each export by its name.
   * @throws An Error naming both modules when two modules export one name with different values.
   */
  pageExports(): ModuleNamespace;

  /**
   * Registers a cleanup function that runs at disposal. Cleanups drain LIFO so resources acquired later tear down before their dependencies. Pass-through to
   * the underlying integration context's registry.
   * @param fn - Cleanup callback. May be sync or async; both are awaited.
   */
  registerCleanup(fn: () => Promise<void> | void): void;

  /**
   * Imports the module each <script type="module" src> tag of the page names, in document order, as a browser runs them. A tag names a compiled module under the
   * static route, /static/<token>/<path>.js, which is imported from its source, src/<path>.ts, so the token plays no part. Every tag's address is resolved
   * before any module is imported, so a tag naming anything else rejects with nothing run. The controller an entry exports is aborted at disposal, ahead of the
   * Window's close.
   * @returns The path under src/ of each module imported, in document order.
   * @throws An Error naming the tag's address when it names anything but a module under the static route.
   */
  runEntryModules(): Promise<string[]>;

  /**
   * Runs out every time limit the page has asked AbortSignal.timeout for and not yet run out, ending each signal with the TimeoutError the real limit ends it
   * with. The page's timers are capped at zero, so the Window's own AbortSignal.timeout would end every limited request at once; the context plants a stand-in
   * whose signals stay quiet until a row calls this, as installSettleRig plants the settle timer.
   * @returns The delay each limit run out was asked for, in the order the page asked.
   */
  runTimeLimits(): number[];
}

/** Disposable variant. Returned by createDomTestContext; bind via `await using` for structural cleanup. */
export type DisposableDomTestContext = DomTestContext & AsyncDisposable;

/**
 * Provisions a fresh DOM-runtime context: integration context + bootApp + happy-dom Window loaded with the served page HTML. Disposal closes the Window first,
 * then the listener, then removes the temp dir, draining the inner integration context's cleanup queue in LIFO order. No page code runs until the row runs it.
 *
 * @param options - Optional address hash / path / persistence-bypass / stand-in overrides. See DomTestContextOptions.
 * @returns A disposable DOM-runtime context. Bind via `await using ctx = await createDomTestContext()`.
 */
export async function createDomTestContext(options?: DomTestContextOptions): Promise<DisposableDomTestContext> {

  // The integration context is held on this stack from its creation until it is handed back, so a failure anywhere on the way disposes it, because a listener
  // left open would keep the file's process from exiting after its tests fail. The return moves it off the stack into the context it hands back.
  await using stack = new AsyncDisposableStack();

  const ctx: DisposableIntegrationContext = stack.use(await createIntegrationContext());

  if(!options?.skipPersistence) {

    await initializePersistence(ctx);
  }

  const booted = await bootApp(ctx);
  const path = options?.path ?? "/";

  // Fetch the page HTML directly. We do this through Node's native fetch (not happy-dom's window.fetch) so the response handling is straightforward and we
  // capture the text before constructing the Window. The Window's URL is pointed at the bootApp so subsequent in-page fetch calls (made by the page's code)
  // resolve relative paths against the same listener.
  const response = await fetch(booted.urlFor(path));

  if(!response.ok) {

    throw new Error("createDomTestContext: bootApp returned " + String(response.status) + " for " + path + "; cannot proceed without page HTML.");
  }

  const html = await response.text();

  // A file that swapped in the page-test catalog proves on every page it loads that the swap took (test/helpers/catalog.helpers.ts).
  checkPageTestCatalogRows(html);

  // Construct the happy-dom Window. The url field is what window.location.origin resolves to and what window.fetch uses to resolve relative URLs, and its hash,
  // when a row names one, is the address the page's first load reads, which stands through the page's write below.
  const window = new Window({

    settings: {

      // The page's toasts arm dismissals seconds long, and flushAsync waits on every pending timer, so with real delays a test would wait out each toast rather
      // than the page's work. Capped at zero, every timeout still runs, in the order it was armed, at once. happy-dom's timer.maxTimeout caps setTimeout alone, so
      // intervals keep their delays, their own cap being timer.maxIntervalTime.
      timer: { maxTimeout: 0 }
    },
    url: booted.urlFor("/") + (options?.hash ?? "")
  });

  // Register Window close as a cleanup hook BEFORE we trigger any DOM operations. happy-dom's Window has internal async tasks (microtasks, timers) that
  // need to drain on close; happyDOM.close() handles that and also signals the test runner that this Window's vm sandbox can be reaped. Registered here so
  // it fires before bootApp's listener teardown (LIFO).
  ctx.registerCleanup(async () => {

    await window.happyDOM.close();
  });

  // Load the served HTML. We use document.write() because it accepts a full HTML document (DOCTYPE + html + head + body), parses it, and replaces the
  // current document tree in one call.
  window.document.write(html);

  // A browser's parser selects the option its markup marks selected, and happy-dom's selects the option before it where the marked one stands third or later in
  // its select, so each marked option is selected once the page is written, and the page reads every select as the server rendered it, as it does in a browser.
  for(const option of window.document.querySelectorAll<HTMLOptionElement>("option[selected]")) {

    option.selected = true;
  }

  // The stand-in's rule goes into the head the served HTML wrote, ahead of the page's own sheets, and the rule for the hidden attribute beside it.
  installTopLayer(window);

  const hiddenRule = window.document.createElement("style");

  hiddenRule.setAttribute("data-harness-hidden", "");
  hiddenRule.textContent = HIDDEN_RULE;
  window.document.head.prepend(hiddenRule);

  // The page's time limits, each the controller behind the signal the stand-in handed out and the delay it was asked for, until runTimeLimits ends them. A
  // stand-in replaces the static on this Window's own AbortSignal alone, so the page still calls AbortSignal.timeout as it does in a browser.
  let timeLimits: { controller: AbortController; ms: number }[] = [];

  Object.defineProperty(window.AbortSignal, "timeout", { configurable: true, value: (ms: number): AbortSignal => {

    const controller = new window.AbortController() as unknown as AbortController;

    timeLimits.push({ controller, ms });

    return controller.signal;
  } });

  const modules = createModuleLoader({ root: SOURCE_ROOT, standIns: options?.standIns, window });
  const owned = stack.move();

  return {

    app: booted.app,
    dataDir: ctx.dataDir,
    document: window.document,
    evaluate(code): unknown {

      return window.eval(code);
    },
    evaluateJson(code: string): unknown {

      // JSON.stringify inside the sandbox produces a primitive string that crosses the vm boundary cleanly. Parse on this side to land a plain Node value.
      const serialized = window.eval("JSON.stringify(" + code + ")") as string | undefined;

      // happy-dom returns undefined when the expression itself evaluates to undefined; mirror JSON.parse(undefined) by returning undefined to the caller rather
      // than throwing. Tests that need to disambiguate "undefined" from "null" can call evaluate() directly.
      if(serialized === undefined) {

        return undefined;
      }

      return JSON.parse(serialized);
    },
    async flushAsync(): Promise<void> {

      await window.happyDOM.waitUntilComplete();
    },
    html,
    async importModule(path: string): Promise<ModuleNamespace> {

      return modules.importModule(path);
    },
    pageExports(): ModuleNamespace {

      // Each name the page's modules export, with its value and the first module that exports it.
      const exported = new Map<string, { module: string; value: unknown }>();

      for(const [ module, namespace ] of modules.namespaces()) {

        for(const [ name, value ] of Object.entries(namespace)) {

          const first = exported.get(name);

          if(first && (first.value !== value)) {

            throw new Error("The page modules " + first.module + " and " + module + " each export " + name + ", which a page's exports name once.");
          }

          exported.set(name, first ?? { module, value });
        }
      }

      return Object.fromEntries(Array.from(exported, ([ name, { value } ]) => [ name, value ]));
    },
    port: booted.port,
    registerCleanup(fn): void {

      ctx.registerCleanup(fn);
    },
    async runEntryModules(): Promise<string[]> {

      const entries = Array.from(window.document.querySelectorAll("script[type=module][src]"), (tag) => {

        const address = tag.getAttribute("src") ?? "";
        const compiled = STATIC_ADDRESS.exec(address)?.[1];

        if(compiled === undefined) {

          throw new Error("The page names the entry module " + address + ", which is no module under the static route.");
        }

        return compiled + ".ts";
      });

      for(const entry of entries) {

        // eslint-disable-next-line no-await-in-loop -- Each entry is imported once the one before it has evaluated, in document order.
        const controller = (await modules.importModule(entry))[PAGE_CONTROLLER];

        // The page's controller ends every listener its start-ups added, ahead of the Window's close, which the LIFO drain runs after this cleanup.
        if(controller instanceof window.AbortController) {

          ctx.registerCleanup(() => {

            controller.abort();
          });
        }
      }

      return entries;
    },
    runTimeLimits(): number[] {

      const due = timeLimits;

      timeLimits = [];

      for(const { controller } of due) {

        controller.abort(new window.DOMException("signal timed out", "TimeoutError"));
      }

      return due.map(({ ms }) => ms);
    },
    urlFor: booted.urlFor,
    window,

    async [Symbol.asyncDispose](): Promise<void> {

      // Dispose the stack the context moved to, which runs the inner integration context's disposer. The Window close cleanup is already registered there
      // (LIFO), so it fires first, then bootApp's listener.close, then temp dir removal.
      await owned.disposeAsync();
    }
  };
}

/**
 * Options for openLandingPage. All fields optional.
 */
export interface LandingPageOptions {

  /**
   * Given the page after the loader's doubles are planted and before its entry runs, so a row can plant what the page meets as it starts. A plant that throws
   * fails the setup.
   * @param page - The page.
   */
  readonly beforeScripts?: (page: DisposableDomTestContext) => void;

  /** The address hash the page is built at, "#" included. Defaults to none. */
  readonly hash?: string;

  /** The source each named page module is replaced by for this page. See DomTestContextOptions. */
  readonly standIns?: Readonly<Record<string, string>>;

  /** When true, leaves the setup wizard unseen, as a first visit finds it, so the page opens the wizard as it starts. Defaults to false. */
  readonly unseenWizard?: boolean;
}

/**
 * The landing page with its entry run, and the exports of every page module it holds.
 */
export interface LandingPage extends DomTestContext {

  /** Every page module's exports by name, which the Window also holds as window.harnessExports for a row written as a string. */
  readonly exports: ModuleNamespace;
}

/** Disposable variant. Returned by openLandingPage; bind via `await using`. */
export type DisposableLandingPage = LandingPage & AsyncDisposable;

/**
 * Opens the landing page as a browser loads it: the loader's doubles planted, the setup wizard marked as seen unless the row asks otherwise, the row's plants,
 * then the page's real entry, every module of its graph and every start-up in the page's own order, the row step among them.
 * @param options - The page's options. See LandingPageOptions.
 * @returns The page, which the caller binds with `await using`.
 * @throws The first error a start-up reported, as that error itself, and whatever a plant or a module throws.
 */
export async function openLandingPage(options?: LandingPageOptions): Promise<DisposableLandingPage> {

  // The page is held on this stack until it is handed back, so a setup that fails closes it rather than leaving its listener to keep the file's process from
  // exiting. The return moves the page off the stack, and the caller's own binding disposes it from there.
  await using stack = new AsyncDisposableStack();

  const page = stack.use(await createDomTestContext({ hash: options?.hash, standIns: options?.standIns }));
  const reported: unknown[] = [];

  page.evaluate(EVENT_SOURCE_STUB);
  page.evaluate(INTERVAL_RECORDER);
  installToastMotion(page.window);

  Object.assign(page.window, { reportError: (error: unknown): void => { reported.push(error); } });

  // The page opens the setup wizard as it starts while the server renders the setup unfinished, which a fresh data directory always does, so the loader records
  // it as seen on the page, as a visit after the first finds it.
  if(!options?.unseenWizard) {

    page.document.getElementById("setup-modal")?.setAttribute("data-setup-completed", "true");
  }

  options?.beforeScripts?.(page);

  await page.runEntryModules();

  const [failure] = reported;

  if(reported.length > 0) {

    throw failure;
  }

  const exports = page.pageExports();

  Object.assign(page.window, { harnessExports: exports });
  stack.move();

  return { ...page, exports };
}

/**
 * Dispatches a page transition on a page's window as the browser does, pagehide as it leaves the page and pageshow as it shows one, with the persisted flag that
 * says the browser keeps the page it leaves or restores one it kept. happy-dom's events of these types carry no such flag, so it is defined on the event.
 * @param ctx - The page.
 * @param type - The transition's event type.
 * @param persisted - Whether the browser keeps the page it leaves, or restores one it kept.
 */
export function dispatchPageTransition(ctx: DomTestContext, type: "pagehide" | "pageshow", persisted: boolean): void {

  ctx.evaluate("window.dispatchEvent(Object.defineProperty(new Event(" + JSON.stringify(type) + "), 'persisted', { value: " + String(persisted) + " }));");
}

/**
 * Hides or shows a page as the browser does when its tab is hidden or shown again: document.hidden reads the state, and a visibilitychange is dispatched on the
 * document.
 * @param ctx - The page.
 * @param hidden - Whether the page is hidden.
 */
export function setPageHidden(ctx: DomTestContext, hidden: boolean): void {

  ctx.evaluate("Object.defineProperty(document, 'hidden', { configurable: true, value: " + String(hidden) + " }); " +
    "document.dispatchEvent(new Event('visibilitychange'));");
}

/**
 * Checks that a page harness closes its page when the page fails during its setup. The harness is given a plant as its beforeScripts option, which keeps the page
 * the harness hands it and makes every write to the root element's attributes throw, which every start-up of the page meets as it records its state there, as a
 * page failing during its start-up would. The check asserts the setup rejects with the plant's error and the page was disposed: its data directory goes last,
 * after the Window closes and the listener stops. The kept page is disposed again at the end, a no-op once the harness has, so a page the harness leaves open
 * never holds the file's process.
 * @param setup - The page harness, called with the plant.
 */
export async function checkThrowingSetupClosesPage(
  setup: (options: { readonly beforeScripts: (ctx: DisposableDomTestContext) => void }) => Promise<DisposableDomTestContext>
): Promise<void> {

  const kept: DisposableDomTestContext[] = [];

  try {

    await assert.rejects(setup({ beforeScripts: (ctx) => {

      kept.push(ctx);
      ctx.evaluate("(() => { const fail = () => { throw new Error('The planted script failed.'); }; " +
        "Object.assign(document.documentElement, { removeAttribute: fail, setAttribute: fail }); })();");
    } }), { message: "The planted script failed." }, "the setup should reject with the planted script's error");

    const [page] = kept;

    assert.ok(page, "precondition: the setup handed its page to the plant");
    assert.equal(existsSync(page.dataDir), false, "the page's data directory should be gone, the last of its disposal");
  } finally {

    await Promise.all(kept.map(async (page) => page[Symbol.asyncDispose]()));
  }
}
