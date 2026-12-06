/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * page.helpers.ts: A general Puppeteer Page double for tests that drive page-shaped production code without a browser.
 */

import type { HTTPRequest, HTTPResponse, Metrics, NewDocumentScriptEvaluation, Page } from "puppeteer-core";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../types/index.ts";
import { firstOf } from "./narrowing.helpers.ts";
import { systemClock } from "homebridge-plugin-utils";

/* This is the general Page surface double: a stand-in for the handful of Page members that page-driving production code touches, with every asynchronous member
 * held open so the test decides when - and whether - it answers. Holding a call open is the point. A test that needs to observe what happens while an evaluate
 * is outstanding, or while a navigation is in flight, cannot get there with a double that answers immediately.
 *
 * The CDP-shaped double in cdp.helpers.ts is a separate thing: its makeFakeCdpPage stands in for a Page that is only the entry to a CDP session, for the network
 * observers that read nothing else of the page, where this one stands in for a Page as a document to read and navigate. Code that opens a session on a page it
 * also navigates, as the Comcast Polymer tune opens its channelmap replay, takes this double with its cdpSession option, which hands out a FakeCdpSession from
 * cdp.helpers.ts. createCDPSession is the one asynchronous member answered rather than held open, because the session it hands out is itself the double the test
 * drives.
 */

/**
 * One call the double received, held open for the test to settle. The timestamp is read at issue time, so a test driving a clock can assert when production code
 * chose to make the call.
 */
export interface PendingPageCall<T> {

  // The arguments the call was issued with, in order. A test reads these to assert what production code asked for - the URL of a navigation, the selector of a
  // wait - rather than only how many calls it made.
  readonly args: readonly unknown[];

  // The double's clock reading when the call was issued.
  readonly at: number;

  // Rejects the call with the supplied error.
  readonly reject: (error: unknown) => void;

  // Resolves the call with the supplied value.
  readonly resolve: (value: T) => void;
}

/**
 * A lifecycle event a frame's document reports, by the name a goto's or a reload's waitUntil gives it.
 */
export type DocumentLifecycleEvent = "domcontentloaded" | "load";

/**
 * Construction options for the Page double. Every handler receives the call as it is issued, along with its zero-based index in that member's call list; a
 * handler that settles the call decides the answer, and one that leaves it alone leaves the call pending for the test to settle later.
 */
export interface FakePageOptions {

  // What createCDPSession() resolves with, a FakeCdpSession for code that opens a session beside the document. With none given, createCDPSession() rejects, as
  // Puppeteer's does on a page that cannot open one.
  cdpSession?: unknown;

  // How many child frames the main frame holds, reachable through mainFrame().childFrames() and the double's childFrames, each reporting its own document's
  // lifecycle events through reportLifecycle. Defaults to none.
  childFrames?: number;

  // The clock each call's issue timestamp is read from. A test driving production code on a virtual clock passes that clock, so the stamps it reads back sit on
  // the same timeline as the code it is driving. Defaults to the system clock.
  clock?: Clock;

  // Answers the page wait's read of the document's readiness at once with this state, keeping the read out of evaluations and onEvaluate, for a row whose flow
  // runs a guide wait through the page wait while the row scripts and counts the reads of its own. Unset, that read is an evaluate like any other.
  documentReadyState?: DocumentReadyState;

  // What frames() reports. Defaults to an empty list.
  frames?: readonly unknown[];

  // Answers a $eval call as it is issued.
  onElementEvaluate?: (call: PendingPageCall<unknown>, index: number) => void;

  // Answers an evaluate call as it is issued.
  onEvaluate?: (call: PendingPageCall<unknown>, index: number) => void;

  // Answers an evaluateOnNewDocument call as it is issued. Puppeteer's own evaluateOnNewDocument resolves with the script's identifier, which an install awaits
  // before it moves on, and the double mirrors that.
  onEvaluateOnNewDocument?: (call: PendingPageCall<NewDocumentScriptEvaluation>, index: number) => void;

  // Answers a goto call as it is issued. Puppeteer's own goto resolves with a response or null, and the double mirrors that.
  onGoto?: (call: PendingPageCall<Nullable<HTTPResponse>>, index: number) => void;

  // Answers a metrics call as it is issued. Puppeteer's own metrics resolves with the page's performance readings, and the double mirrors that.
  onMetrics?: (call: PendingPageCall<Metrics>, index: number) => void;

  // Answers a mouse.click call as it is issued. Puppeteer's own mouse.click resolves with nothing, and the double mirrors that.
  onMouseClick?: (call: PendingPageCall<undefined>, index: number) => void;

  // Answers a reload call as it is issued.
  onReload?: (call: PendingPageCall<Nullable<HTTPResponse>>, index: number) => void;

  // Answers a keyboard.sendCharacter call as it is issued. Puppeteer's own sendCharacter resolves with nothing, and the double mirrors that.
  onSendCharacter?: (call: PendingPageCall<undefined>, index: number) => void;

  // Answers a waitForFrame call as it is issued.
  onWaitForFrame?: (call: PendingPageCall<unknown>, index: number) => void;

  // Answers a waitForFunction call as it is issued.
  onWaitForFunction?: (call: PendingPageCall<unknown>, index: number) => void;

  // Answers a waitForNetworkIdle call as it is issued. Puppeteer's own waitForNetworkIdle resolves with nothing, and the double mirrors that. A call left open
  // that names a timeout lapses there, as Puppeteer's does.
  onWaitForNetworkIdle?: (call: PendingPageCall<undefined>, index: number) => void;

  // Answers a waitForSelector call as it is issued.
  onWaitForSelector?: (call: PendingPageCall<unknown>, index: number) => void;

  // What browser().pages() resolves with. Defaults to an empty list.
  pages?: readonly unknown[];

  // What url() reports initially. Defaults to a placeholder test URL.
  url?: string;
}

/**
 * The double plus the handles a test drives it with.
 */
export interface FakePage {

  // The frame doubles the main frame holds, in order, for a row that reports their lifecycle events through reportLifecycle.
  readonly childFrames: readonly unknown[];

  // The clock's reading at each close call received, in issue order. A close settles at once and leaves the page reading closed, as Puppeteer's does once its
  // target is gone, so a window a row opens through emit("popup") as a second double shows whether the code under test closed it.
  readonly closes: number[];

  // Commits a main-frame navigation the way the browser does once a goto or a reload is under way: emits the main frame's navigation request, puts the page on
  // the URL (the page's current one unless another is named), and emits the main frame's framenavigated. No frame of the new document has reported a lifecycle
  // event yet.
  readonly commitNavigation: (url?: string) => void;

  // Every $eval call received, in issue order.
  readonly elementEvaluations: PendingPageCall<unknown>[];

  // Emits a page event: calls every listener registered for the event and not yet removed, in registration order, with the arguments supplied. This is how a
  // test stands in for Puppeteer delivering a console message or a network response to the code under test.
  readonly emit: (event: string, ...args: unknown[]) => void;

  // Every evaluate call received, in issue order.
  readonly evaluations: PendingPageCall<unknown>[];

  // Every waitForFrame call received, in issue order.
  readonly frameWaits: PendingPageCall<unknown>[];

  // Every waitForFunction call received, in issue order.
  readonly functionWaits: PendingPageCall<unknown>[];

  // Every event listener registered through on() and not yet removed through off(), in registration order. Registration is synchronous, so these are recorded
  // rather than held open.
  readonly listeners: { event: string; listener: (...args: unknown[]) => void }[];

  // Every metrics call received, in issue order.
  readonly metricsReads: PendingPageCall<Metrics>[];

  // Every mouse.click call received, in issue order, each carrying the coordinates it was issued with.
  readonly mouseClicks: PendingPageCall<undefined>[];

  // Every goto call received, in issue order.
  readonly navigations: PendingPageCall<Nullable<HTTPResponse>>[];

  // Every waitForNetworkIdle call received, in issue order.
  readonly networkIdleWaits: PendingPageCall<undefined>[];

  // Every evaluateOnNewDocument call received, in issue order, each carrying the page function and the arguments it was registered with, so a test can run the
  // function itself against a document of its own.
  readonly newDocumentScripts: PendingPageCall<NewDocumentScriptEvaluation>[];

  // The Page-shaped double to hand to the code under test.
  readonly page: Page;

  // Every reload call received, in issue order.
  readonly reloads: PendingPageCall<Nullable<HTTPResponse>>[];

  // Reports a lifecycle event of one frame's document, the main frame's unless a child frame is named. The main frame's event is also raised as the page's own
  // event of that name, as Puppeteer raises DOMContentLoaded and load for the main frame alone. Each goto and reload whose wait names only events the main
  // frame and every child frame have reported by then resolves with null, as Puppeteer's lifecycle wait settles only once every frame reports each event it waits
  // for; a call already settled is left as it stands.
  readonly reportLifecycle: (event: DocumentLifecycleEvent, frame?: unknown) => void;

  // Every waitForSelector call received, in issue order.
  readonly selectorWaits: PendingPageCall<unknown>[];

  // Every keyboard.sendCharacter call received, in issue order, each carrying the text it was issued with.
  readonly sentCharacters: PendingPageCall<undefined>[];

  // Sets what browser().connected reports from here on, which reads true until a row sets it, so a row stands in for a browser gone while its page still reads
  // open, as Puppeteer's page does once its connection drops.
  readonly setBrowserConnected: (connected: boolean) => void;

  // Sets what isClosed() reports from here on.
  readonly setClosed: (closed: boolean) => void;

  // Sets what url() reports from here on.
  readonly setUrl: (url: string) => void;
}

/**
 * Records a call and hands back both the promise the double returns and the handle the test settles it with.
 * @param clock - The clock the issue timestamp is read from.
 * @param args - The arguments the call was issued with, stamped onto the handle for the test to read.
 * @returns The pending-call handle and the promise to hand back to the caller under test.
 */
function openCall<T>(clock: Clock, ...args: unknown[]): { call: PendingPageCall<T>; promise: Promise<T> } {

  const { promise, reject, resolve } = Promise.withResolvers<T>();

  return { call: { args, at: clock.now(), reject, resolve }, promise };
}

/**
 * Builds a document-response double for a test that hands one to onGoto, for code under test that judges a document by what the server answered. The ok() answer
 * follows the HTTP definition of success rather than a caller-supplied flag, so a test states the status alone and the polarity cannot disagree with it.
 * @param status - The HTTP status the document response reports.
 * @returns The response double.
 */
export function makeDocumentResponse(status: number): HTTPResponse {

  return {

    ok: (): boolean => (status >= 200) && (status <= 299),
    status: (): number => status
  } as unknown as HTTPResponse;
}

/**
 * What a request double reports.
 */
export interface PageRequestOptions {

  // The frame that started the request. Production code compares it by identity against page.mainFrame(), so a row passes the page double's own main frame for
  // a main-frame request. Defaults to null, which Puppeteer's frame() answers for a request no frame started.
  readonly frame?: unknown;

  // Whether the request drives its frame's navigation. Defaults to false.
  readonly navigation?: boolean;

  // The kind of resource the request fetches, as Puppeteer's resourceType() names it, such as document, script or stylesheet. Defaults to other, the kind
  // Puppeteer reports for a request it cannot place.
  readonly resourceType?: string;

  // The request's URL. Defaults to a placeholder test URL.
  readonly url?: string;
}

/**
 * Builds a request double for a row that emits a page's request events, for code under test that tells a navigation of the main frame apart from every other
 * request by the frame that started it and whether it navigates that frame, and tells one kind of resource from another.
 * @param options - What the request reports. See PageRequestOptions.
 * @returns The request double.
 */
export function makePageRequest(options: PageRequestOptions = {}): HTTPRequest {

  return {

    frame: (): unknown => options.frame ?? null,
    isNavigationRequest: (): boolean => options.navigation ?? false,
    resourceType: (): string => options.resourceType ?? "other",
    url: (): string => options.url ?? "https://page.helpers.test/request"
  } as unknown as HTTPRequest;
}

/**
 * What a response double reports.
 */
export interface PageResponseOptions {

  // The response's body, which text() answers, or null for a body that cannot be read, whose read rejects as Chrome's does for a page that went away before
  // the read. Defaults to an empty body.
  readonly body?: Nullable<string>;

  // The method of the request the response answers. Defaults to GET.
  readonly method?: string;

  // The response's HTTP status. Defaults to 200.
  readonly status?: number;

  // The response's URL.
  readonly url: string;
}

/**
 * Builds a response double for a row that emits a page's response events, for code under test that reads an answer by its request's method, its status, its
 * address and its body.
 * @param options - What the response reports. See PageResponseOptions.
 * @returns The response double.
 */
export function makePageResponse({ body = "", method = "GET", status = 200, url }: PageResponseOptions): HTTPResponse {

  return {

    request: (): HTTPRequest => ({ method: (): string => method }) as unknown as HTTPRequest,
    status: (): number => status,
    text: async (): Promise<string> => {

      if(body === null) {

        throw new Error("No resource with given identifier found.");
      }

      return body;
    },
    url: (): string => url
  } as unknown as HTTPResponse;
}

// The page function the page wait reads a document's readiness with, as its source reads once its types are stripped: no parameters, answering the document's
// readyState alone.
const DOCUMENT_READINESS_READ = /^\(\)\s*=>\s*document\.readyState$/;

/**
 * Answers whether a page function is the page wait's read of the document's readiness, by its source, since the page wait keeps the function to itself. The
 * page double answers that read itself when asked to, and a hand-built page stub answers it the same way.
 * @param pageFunction - The function an evaluate call was issued with.
 * @returns True when the function is that read.
 */
export function isDocumentReadinessRead(pageFunction: unknown): boolean {

  return (typeof pageFunction === "function") && DOCUMENT_READINESS_READ.test(String(pageFunction));
}

/**
 * Builds a Page double covering the members page-driving production code reaches for: reading and navigating a document, waiting on the DOM and on network idle,
 * reading the page's performance metrics and its viewport, clicking with the mouse, sending text through the keyboard, registering scripts to run on every new
 * document, opening a CDP session, closing the page, and registering and removing event listeners, which the test fires through emit. A row stands in for a
 * navigation committing and for each frame's document reaching DOMContentLoaded and load through commitNavigation and reportLifecycle, with child frames that
 * report on their own.
 * The cast through unknown is the established convention for these doubles: the double implements what the code under test calls and nothing else, so a
 * structural conformance to Puppeteer's full Page interface would be noise rather than safety.
 * @param options - Handlers and initial values for the double's members.
 * @returns The double and the handles for driving it.
 */
export function makeFakePage(options: FakePageOptions = {}): FakePage {

  const clock = options.clock ?? systemClock;
  const closes: number[] = [];
  const elementEvaluations: PendingPageCall<unknown>[] = [];
  const evaluations: PendingPageCall<unknown>[] = [];
  const frameWaits: PendingPageCall<unknown>[] = [];
  const functionWaits: PendingPageCall<unknown>[] = [];
  const listeners: FakePage["listeners"] = [];
  const metricsReads: PendingPageCall<Metrics>[] = [];
  const mouseClicks: PendingPageCall<undefined>[] = [];
  const navigations: PendingPageCall<Nullable<HTTPResponse>>[] = [];
  const networkIdleWaits: PendingPageCall<undefined>[] = [];
  const newDocumentScripts: PendingPageCall<NewDocumentScriptEvaluation>[] = [];
  const reloads: PendingPageCall<Nullable<HTTPResponse>>[] = [];
  const selectorWaits: PendingPageCall<unknown>[] = [];
  const sentCharacters: PendingPageCall<undefined>[] = [];

  let browserConnected = true;
  let closed = false;
  let currentUrl = options.url ?? "https://page.helpers.test/";

  // One object for the page's life, so a predicate that tests a frame's identity against mainFrame() sees the same frame each time; its url follows setUrl the
  // way Puppeteer's main frame carries the page's URL, and it holds the child frames the options ask for.
  const mainFrame = { childFrames: (): readonly unknown[] => childFrames, url: (): string => currentUrl };
  const childFrames = Array.from({ length: options.childFrames ?? 0 }, (_unused, index) => ({ childFrames: (): readonly unknown[] => [],
    parentFrame: (): unknown => mainFrame, url: (): string => "https://page.helpers.test/frame/" + String(index) }));

  // The lifecycle events each frame's document has reported, cleared when a navigation commits a new document.
  const reported = new Map<unknown, Set<string>>();

  // A copy of the registrations, so a listener that removes itself while it runs does not shift the ones after it out of this emission.
  const emit = (event: string, ...args: unknown[]): void => {

    for(const registration of listeners.filter((candidate) => candidate.event === event)) {

      registration.listener(...args);
    }
  };

  // Whether the events a goto's or a reload's options wait for have each been reported by the main frame and every child frame. Puppeteer waits for the load
  // event when no wait is named.
  const lifecycleSettled = (navigationOptions: unknown): boolean => {

    const waitUntil = (navigationOptions as Nullable<{ waitUntil?: string | readonly string[] }> | undefined)?.waitUntil ?? "load";

    const frames = [ mainFrame, ...childFrames ];

    return ((typeof waitUntil === "string") ? [waitUntil] : waitUntil).every((event) => frames.every((frame) => reported.get(frame)?.has(event) ?? false));
  };

  const page = {

    $eval: (...args: unknown[]): Promise<unknown> => {

      const { call, promise } = openCall<unknown>(clock, ...args);

      elementEvaluations.push(call);
      options.onElementEvaluate?.(call, elementEvaluations.length - 1);

      return promise;
    },
    browser: (): unknown => ({ connected: browserConnected, pages: async (): Promise<readonly unknown[]> => options.pages ?? [] }),
    close: async (): Promise<void> => {

      closes.push(clock.now());
      closed = true;
    },

    // The session is answered after a microtask yield, as makeFakeCdpPage answers its own, so the boundary Puppeteer's wire roundtrip puts between the call and
    // its session is one the code under test crosses here too.
    createCDPSession: async (): Promise<unknown> => {

      await Promise.resolve();

      if(options.cdpSession === undefined) {

        throw new Error("The page double was given no CDP session.");
      }

      return options.cdpSession;
    },
    evaluate: (...args: unknown[]): Promise<unknown> => {

      if((options.documentReadyState !== undefined) && isDocumentReadinessRead(args[0])) {

        return Promise.resolve(options.documentReadyState);
      }

      const { call, promise } = openCall<unknown>(clock, ...args);

      evaluations.push(call);
      options.onEvaluate?.(call, evaluations.length - 1);

      return promise;
    },
    evaluateOnNewDocument: (...args: unknown[]): Promise<NewDocumentScriptEvaluation> => {

      const { call, promise } = openCall<NewDocumentScriptEvaluation>(clock, ...args);

      newDocumentScripts.push(call);
      options.onEvaluateOnNewDocument?.(call, newDocumentScripts.length - 1);

      return promise;
    },
    frames: (): readonly unknown[] => options.frames ?? [],
    goto: (...args: unknown[]): Promise<Nullable<HTTPResponse>> => {

      const { call, promise } = openCall<Nullable<HTTPResponse>>(clock, ...args);

      navigations.push(call);
      options.onGoto?.(call, navigations.length - 1);

      return promise;
    },
    isClosed: (): boolean => closed,
    keyboard: {

      sendCharacter: (...args: unknown[]): Promise<undefined> => {

        const { call, promise } = openCall<undefined>(clock, ...args);

        sentCharacters.push(call);
        options.onSendCharacter?.(call, sentCharacters.length - 1);

        return promise;
      }
    },
    mainFrame: (): unknown => mainFrame,
    metrics: (): Promise<Metrics> => {

      const { call, promise } = openCall<Metrics>(clock);

      metricsReads.push(call);
      options.onMetrics?.(call, metricsReads.length - 1);

      return promise;
    },
    mouse: {

      click: (...args: unknown[]): Promise<undefined> => {

        const { call, promise } = openCall<undefined>(clock, ...args);

        mouseClicks.push(call);
        options.onMouseClick?.(call, mouseClicks.length - 1);

        return promise;
      }
    },

    // Listener removal mirrors registration: synchronous, answering with the page, and removing the one registration of that listener for that event that came
    // first, as an event emitter does.
    off: (event: string, listener: (...args: unknown[]) => void): unknown => {

      const index = listeners.findIndex((registration) => (registration.event === event) && (registration.listener === listener));

      if(index >= 0) {

        listeners.splice(index, 1);
      }

      return page;
    },

    // Listener registration is synchronous and returns the page, which is what production code chains on, so this member records rather than holding open.
    on: (event: string, listener: (...args: unknown[]) => void): unknown => {

      listeners.push({ event, listener });

      return page;
    },
    reload: (...args: unknown[]): Promise<Nullable<HTTPResponse>> => {

      const { call, promise } = openCall<Nullable<HTTPResponse>>(clock, ...args);

      reloads.push(call);
      options.onReload?.(call, reloads.length - 1);

      return promise;
    },
    url: (): string => currentUrl,

    // PrismCast launches Chrome with no launch-wide viewport, so a page no emulation has declared a surface on reports none, and the capture surface's
    // re-affirm leaves such a page alone.
    viewport: (): null => null,
    waitForFrame: (...args: unknown[]): Promise<unknown> => {

      const { call, promise } = openCall<unknown>(clock, ...args);

      frameWaits.push(call);
      options.onWaitForFrame?.(call, frameWaits.length - 1);

      return promise;
    },
    waitForFunction: (...args: unknown[]): Promise<unknown> => {

      const { call, promise } = openCall<unknown>(clock, ...args);

      functionWaits.push(call);
      options.onWaitForFunction?.(call, functionWaits.length - 1);

      return promise;
    },
    waitForNetworkIdle: (...args: unknown[]): Promise<undefined> => {

      const { call, promise } = openCall<undefined>(clock, ...args);
      const timeoutMs = (args[0] as Nullable<{ timeout?: number }> | undefined)?.timeout ?? 0;

      // A call that names a timeout lapses there unless the row settles it first, with the error Puppeteer's settle lapses with. The timer goes with the call,
      // and it never holds the row's process open.
      if(timeoutMs > 0) {

        const lapse = clock.schedule((): void => {

          call.reject(Object.assign(new Error("Timed out after waiting " + String(timeoutMs) + "ms"), { name: "TimeoutError" }));
        }, timeoutMs, { unref: true });
        const dispose = (): void => { lapse[Symbol.dispose](); };

        void promise.then(dispose, dispose);
      }

      networkIdleWaits.push(call);
      options.onWaitForNetworkIdle?.(call, networkIdleWaits.length - 1);

      return promise;
    },
    waitForSelector: (...args: unknown[]): Promise<unknown> => {

      const { call, promise } = openCall<unknown>(clock, ...args);

      selectorWaits.push(call);
      options.onWaitForSelector?.(call, selectorWaits.length - 1);

      return promise;
    }
  } as unknown as Page;

  return {

    childFrames,
    closes,
    commitNavigation: (url: string = currentUrl): void => {

      reported.clear();
      emit("request", makePageRequest({ frame: mainFrame, navigation: true, url }));
      currentUrl = url;
      emit("framenavigated", mainFrame);
    },
    elementEvaluations,
    emit,
    evaluations,
    frameWaits,
    functionWaits,
    listeners,
    metricsReads,
    mouseClicks,
    navigations,
    networkIdleWaits,
    newDocumentScripts,
    page,
    reloads,
    reportLifecycle: (event: DocumentLifecycleEvent, frame: unknown = mainFrame): void => {

      const events = reported.get(frame) ?? new Set<string>();

      events.add(event);
      reported.set(frame, events);

      if(frame === mainFrame) {

        emit(event);
      }

      for(const call of navigations) {

        if(lifecycleSettled(call.args[1])) {

          call.resolve(null);
        }
      }

      for(const call of reloads) {

        if(lifecycleSettled(call.args[0])) {

          call.resolve(null);
        }
      }
    },
    selectorWaits,
    sentCharacters,
    setBrowserConnected: (value: boolean): void => {

      browserConnected = value;
    },
    setClosed: (value: boolean): void => {

      closed = value;
    },
    setUrl: (value: string): void => {

      currentUrl = value;
    }
  };
}

/**
 * Reads back the URL of every goto a page double received, the first argument each navigation was issued with, so a row asserts where production code loaded a
 * document rather than only how many loads it made.
 * @param fake - The page double to read.
 * @returns The URLs, in issue order.
 */
export function loadedUrlsOf(fake: FakePage): string[] {

  return fake.navigations.map((call) => String(call.args[0]));
}

/**
 * Captures the script a registration hands a page's evaluateOnNewDocument, so a row runs production's own new-document script against a synthetic document,
 * each run of the script being a new document's.
 * @param register - The production function that registers the script on the page it is handed.
 * @returns The first script the registration registered.
 */
export async function registeredScript(register: (page: Page) => Promise<void>): Promise<() => void> {

  const fake = makeFakePage({ onEvaluateOnNewDocument: (call): void => { call.resolve({ identifier: "registered" }); } });

  await register(fake.page);

  return firstOf(fake.newDocumentScripts, "registered script").args[0] as () => void;
}
