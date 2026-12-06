/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sharedWindow.helpers.ts: Test-only doubles for browser/window/sharedWindow.ts: the window world, the capture extension's view of a browser's windows, with
 * the page and browser stand-ins the shared-window and login-tab suites share. Excluded from the build emit by the *.helpers.ts pattern in
 * tsconfig.build.json.
 */

import type { Browser, Page, Target } from "puppeteer-core";
import type { CaptureBrowser, CaptureExtension } from "../../capture/index.ts";
import type { Nullable } from "../../types/index.ts";
import type { SharedWindowDeps } from "./sharedWindow.ts";
import { runInNewContext } from "node:vm";
import { waitWithSignal } from "homebridge-plugin-utils";

/* The doubles the topology, creator and adapter rows share. A page here answers only what those rows actually call - whether it is closed, the URL it reports,
 * the browser it belongs to, the title an identification writes into it, its focus emulation, and its close.
 */
export interface WindowPageStub {

  // The browser the page names as its own. Set by the browser double below.
  browser: Nullable<Browser>;

  // How many times the page was closed, so a row can tell a page the creator cleaned up from one it handed back.
  closeCalls: number;

  // The listeners waiting for the page's close, which closeStub fires the way Chrome's close of the tab would.
  closeListeners: (() => void)[];

  // Whether the page reports itself closed.
  closed: boolean;

  // Every focus-emulation flag the page was handed, in order, so a row can assert what the creator did to the page it opened.
  focusEmulations: boolean[];

  page: Page;

  // The title the page wears, which an identification writes its token into and puts back.
  title: string;
}

/**
 * Builds a page double for the topology, creator, and adapter rows. A page no window world lists as a tab is one the capture extension cannot name, the answer
 * a page whose identification finds no tab comes back as.
 * @param options - What the page reports about itself.
 * @param options.closed - Whether the page reports itself closed.
 * @param options.focusEmulationError - The error the page's focus emulation rejects with, for a row that wants a page refusing to be presented.
 * @param options.url - The URL the page reports. Defaults to a plain-origin one.
 * @returns The double.
 */
export function makeWindowPage(options: { closed?: boolean; focusEmulationError?: Error; url?: string } = {}): WindowPageStub {

  const stub: WindowPageStub = { browser: null, closeCalls: 0, closeListeners: [], closed: options.closed ?? false, focusEmulations: [], page: null as unknown as Page,
    title: "" };

  stub.page = {

    browser: (): Nullable<Browser> => stub.browser,
    close: async (): Promise<void> => {

      stub.closeCalls++;
    },
    emulateFocusedPage: async (enabled: boolean): Promise<void> => {

      stub.focusEmulations.push(enabled);

      if(options.focusEmulationError) {

        throw options.focusEmulationError;
      }
    },

    // The identification's writes: the token, answered with the title the page wore before it, and that title put back while the token still stands.
    evaluate: async (_write: unknown, ...args: string[]): Promise<string | undefined> => {

      const [ value, marker ] = args;

      if(marker === undefined) {

        const previous = stub.title;

        stub.title = value ?? "";

        return previous;
      }

      if(stub.title === marker) {

        stub.title = value ?? "";
      }

      return undefined;
    },
    isClosed: (): boolean => stub.closed,
    once: (event: string, listener: () => void): void => {

      if(event === "close") {

        stub.closeListeners.push(listener);
      }
    },
    url: (): string => options.url ?? "https://example.test/page"
  } as unknown as Page;

  return stub;
}

/**
 * Closes a page double the way Chrome's close of its tab reaches Puppeteer: the page reads as closed and every listener waiting for the close hears it once.
 * @param stub - The page double to close.
 */
function closeStub(stub: WindowPageStub): void {

  stub.closed = true;

  for(const listener of stub.closeListeners.splice(0)) {

    listener();
  }
}

/* The capture extension's view of a browser's windows, the one table every read of the shared window and every command to it goes through. The double is that
 * table: the windows the extension lists with their states, the tabs each holds, and every command it was asked for. Its worker runs each function it is handed
 * for real, against a chrome namespace over the table, as the real worker does, and its answer crosses back by value. Which tabs the double lists is independent
 * of the pages a browser double reports, which is how a row has Puppeteer's page list leave out a tab the extension still lists.
 */
export interface WindowWorld {

  // The window commands the extension was asked for, in order, each as the state and the window's id.
  commands: string[];

  // Each tab a create was asked for, in order, as whether it was asked selected and the window it named.
  creates: { active: boolean; windowId: number }[];

  // Closes a page's tab, and its window with it once that window holds no other tab, and fires the page's close.
  close: (stub: WindowPageStub) => void;

  // The deps a kept window runs through: the world's lookup, and the open a successor goes through, which no row reaches unless it hands one in.
  deps: (open?: SharedWindowDeps["open"]) => SharedWindowDeps;

  extension: CaptureExtension;

  // Whether every read of the windows fails, the way a read of a worker that stopped answering does.
  failReads: boolean;

  // A hold a read waits on before it answers, keyed by the read's ordinal, for a row that has one read answer after another resolve's renewal, or never.
  holds: Map<number, Promise<void>>;

  // Whether a create lands its tab in the window it names, as Chrome's does. A world that does not lands none, so an open through it falls back to a plain page.
  lands: boolean;

  lookup: SharedWindowDeps["getCaptureExtension"];

  // The id the next window a creation opens takes. Chrome never gives a window the id of one that closed, and neither does the world.
  nextWindowId: number;

  // Moves a page's tab into a window, as a user's drag does, opening that window when the extension lists none by its id and closing the one the tab left once
  // it holds no other tab.
  move: (stub: WindowPageStub, windowId: number) => void;

  // How many reads of the windows began.
  reads: number;

  // Lists a page as a tab in a window, opening the window, minimized, when the extension lists none by its id.
  tab: (windowId: number, options?: Parameters<typeof makeWindowPage>[0]) => WindowPageStub;

  // The tabs the extension lists, each with its page and the window it sits in.
  tabs: Map<number, { stub: WindowPageStub; windowId: number }>;

  // The window the extension lists a page's tab in, or undefined when it lists no tab for the page.
  windowOf: (stub: WindowPageStub) => number | undefined;

  // Each window the extension lists, with its state.
  windows: Map<number, string>;
}

/**
 * Builds a window world.
 * @returns The world, listing no window until a row lists a tab.
 */
export function makeWindowWorld(): WindowWorld {

  let nextTabId = 100;

  // Closes a window once it holds no tab, as Chrome closes a window whose last tab closes or is dragged out.
  const pruneWindow = (windowId: number): void => {

    if(!Array.from(world.tabs.values()).some((tab) => tab.windowId === windowId)) {

      world.windows.delete(windowId);
    }
  };

  const world: WindowWorld = {

    close: (stub: WindowPageStub): void => {

      const entry = Array.from(world.tabs).find(([ , tab ]) => tab.stub === stub);

      if(entry) {

        world.tabs.delete(entry[0]);
        pruneWindow(entry[1].windowId);
      }

      closeStub(stub);
    },
    commands: [],
    creates: [],
    deps: (open?: SharedWindowDeps["open"]): SharedWindowDeps => ({

      getCaptureExtension: world.lookup,
      open: open ?? (async (): Promise<Page> => { throw new Error("This row expects no open."); })
    }),
    extension: null as unknown as CaptureExtension,
    failReads: false,
    holds: new Map(),
    lands: false,
    lookup: (): CaptureBrowser => ({ extension: world.extension }) as unknown as CaptureBrowser,
    move: (stub: WindowPageStub, windowId: number): void => {

      const tab = Array.from(world.tabs.values()).find((candidate) => candidate.stub === stub);

      if(!tab) {

        return;
      }

      const left = tab.windowId;

      tab.windowId = windowId;

      if(!world.windows.has(windowId)) {

        world.windows.set(windowId, "normal");
      }

      pruneWindow(left);
    },
    nextWindowId: 1000,
    reads: 0,
    tab: (windowId: number, options?: Parameters<typeof makeWindowPage>[0]): WindowPageStub => {

      const stub = makeWindowPage(options);

      world.tabs.set(nextTabId++, { stub, windowId });

      if(!world.windows.has(windowId)) {

        world.windows.set(windowId, "minimized");
      }

      return stub;
    },
    tabs: new Map(),
    windowOf: (stub: WindowPageStub): number | undefined => Array.from(world.tabs.values()).find((tab) => tab.stub === stub)?.windowId,
    windows: new Map()
  };

  // The chrome namespace the worker functions read: the windows with their tabs, a window's command, the tabs an identification looks through, and a create,
  // which lands its tab in the window it names, listed under the URL it was asked for, only in a world that lands tabs.
  const chrome = {

    tabs: {

      create: async (properties: { active: boolean; url: string; windowId: number }): Promise<{ active: boolean; id: number; windowId: number }> => {

        world.creates.push({ active: properties.active, windowId: properties.windowId });

        if(!world.lands || !world.windows.has(properties.windowId)) {

          throw new Error("The window world lands no tab.");
        }

        const id = nextTabId;

        world.tab(properties.windowId, { url: properties.url });

        return { active: properties.active, id, windowId: properties.windowId };
      },
      query: async (query: { windowId?: number }): Promise<{ id: number; title: string; windowId: number }[]> => Array.from(world.tabs)
        .filter(([ , tab ]) => (query.windowId === undefined) || (tab.windowId === query.windowId))
        .map(([ id, tab ]) => ({ id, title: tab.stub.title, windowId: tab.windowId }))
    },
    windows: {

      getAll: async (query: { populate?: boolean }): Promise<{ id: number; state: string; tabs?: { id: number }[] }[]> => {

        await world.holds.get(++world.reads);

        if(world.failReads) {

          throw new Error("The capture extension's worker did not answer.");
        }

        return Array.from(world.windows, ([ id, state ]) => ({ id, state, ...(query.populate ? { tabs: Array.from(world.tabs).filter(([ , tab ]) => tab.windowId === id)
          .map(([tabId]) => ({ id: tabId })) } : {}) }));
      },
      update: async (id: number, properties: { state: string }): Promise<{ id: number; state: string }> => {

        world.commands.push(properties.state + ":" + String(id));

        if(!world.windows.has(id)) {

          throw new Error("No window with id: " + String(id) + ".");
        }

        world.windows.set(id, properties.state);

        return { id, state: properties.state };
      }
    }
  };

  world.extension = {

    evaluate: async (signal: AbortSignal, target: unknown, ...args: unknown[]): Promise<unknown> => {

      signal.throwIfAborted();

      // The answer is waited on under the signal, as the launcher's evaluate waits on its worker, so a bound that lapses ends a read the world never answers.
      const answer = await waitWithSignal((runInNewContext("(" + String(target) + ")", { chrome }) as (...params: unknown[]) => Promise<unknown>)(...args),
        signal);

      return (answer === undefined) ? undefined : JSON.parse(JSON.stringify(answer)) as unknown;
    },
    lifetime: new AbortController().signal
  } as unknown as CaptureExtension;

  return world;
}

/**
 * Builds a browser double over a set of page doubles and tells each page which browser owns it. Each row builds its own, so one row's recorded identity is never
 * another's, unless it hands in the published browser.
 * @param stubs - The page doubles the browser reports, in the order it reports them.
 * @param browser - The browser double to report them through. Defaults to a fresh one; a row that needs the published browser hands that in.
 * @returns The browser double.
 */
export function makeTopologyBrowser(stubs: WindowPageStub[], browser = {} as unknown as Browser): Browser {

  (browser as unknown as { pages: () => Promise<Page[]> }).pages = async (): Promise<Page[]> => stubs.map((stub) => stub.page);

  for(const stub of stubs) {

    stub.browser = browser;
  }

  return browser;
}

// A topology browser whose page creation a renewal reaches, and what each creation was handed and answered with. See makeRenewingBrowser.
interface RenewingBrowser {

  browser: Browser;

  // The page doubles the creations answered with, in order. Each joins the pages the browser reports.
  created: WindowPageStub[];

  // The options of every page creation, in order.
  creations: unknown[];
}

/**
 * Builds a topology browser whose newPage answers a page double the way Chrome's create does, and records each creation. A creation asking for a window lists
 * its page as the one tab of a new window in the world; any other lists no tab, which leaves a plain page wherever Chrome would put it. Its target wait answers
 * the tab the world lists wearing the URL an open marked it with, so an open through a world that lands tabs claims the tab its create landed.
 * @param world - The window world a created window joins.
 * @param stubs - The page doubles the browser reports, in the order it reports them. Each page a creation answers with is appended.
 * @param options - What a creation does, and the browser it is made on.
 * @param options.browser - The browser double to make it on. Defaults to a fresh one; a reinstatement acts only for the published browser.
 * @param options.hold - A promise each creation waits on before it answers, so a row can overlap resolves on one creation.
 * @returns The browser double and what its creations recorded.
 */
export function makeRenewingBrowser(world: WindowWorld, stubs: WindowPageStub[], options: { browser?: Browser; hold?: Promise<void> } = {}): RenewingBrowser {

  const browser = makeTopologyBrowser(stubs, options.browser);
  const renewing: RenewingBrowser = { browser, created: [], creations: [] };
  const targetOf = (stub: WindowPageStub): Target => ({ page: async (): Promise<Page> => stub.page, url: (): string => stub.page.url() }) as unknown as Target;

  (browser as unknown as { waitForTarget: (predicate: (target: Target) => boolean) => Promise<Target> }).waitForTarget =
    async (predicate: (target: Target) => boolean): Promise<Target> => {

      const tab = Array.from(world.tabs.values()).find((candidate) => predicate(targetOf(candidate.stub)));

      if(!tab) {

        throw new Error("No tab the world lists matched the target wait.");
      }

      return targetOf(tab.stub);
    };

  (browser as unknown as { newPage: (pageOptions?: { type?: string }) => Promise<Page> }).newPage = async (pageOptions?: { type?: string }): Promise<Page> => {

    renewing.creations.push(pageOptions);

    await options.hold;

    const stub = (pageOptions?.type === "window") ? world.tab(world.nextWindowId++) : makeWindowPage();

    stub.browser = browser;
    stubs.push(stub);
    renewing.created.push(stub);

    return stub.page;
  };

  return renewing;
}
