/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * puppeteerStream.test.ts: Unit tests for the capture adapter. The in-process rows drive the adapter over a module double installed through
 * usePuppeteerStreamModule, so no row loads the package or starts its server: they assert that the package is loaded once across every entry point, that a launch
 * waits for the extension's server before it calls the package's launch, that the server and the extension page are the package's own, and that a restore puts
 * back the loader it displaced. The child-process rows assert the lifecycle rule itself, which no in-process row can observe: a process that imports the adapter,
 * or a module that reaches the package through it, and does nothing else exits on its own.
 */
import type { Browser, LaunchOptions, Page } from "puppeteer-core";
import { captureServer, getExtensionPage, launchWithCapture, usePuppeteerStreamModule } from "./puppeteerStream.ts";
import { describe, test } from "node:test";
import { firstOf, flushMicrotasks } from "../testing.helpers.ts";
import type { PuppeteerStreamModule } from "./puppeteerStream.ts";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { launch } from "puppeteer-core";
import { promisify } from "node:util";

// The bound on a child that imports one module and does nothing else. It is many times what the largest of these graphs takes to load, so a child still running
// at the bound is held by something its imports opened rather than slow, and it sits under the runner's per-test timeout so the row reports the hold itself.
const IMPORT_EXIT_BOUND_MS = 10000;

const execFileAsync = promisify(execFile);

// The package double: the members the adapter speaks to, the loader that answers them, and the record of every load and call in the order they happened.
interface ModuleDouble {

  readonly browser: Browser;
  readonly events: string[];
  readonly launchCalls: Parameters<PuppeteerStreamModule["launch"]>[];
  readonly load: () => Promise<PuppeteerStreamModule>;
  readonly lookups: Browser[];
  readonly page: Page;
  readonly server: Awaited<PuppeteerStreamModule["wss"]>;
}

/**
 * Builds the package double. Its browser, page and server are identity tokens the rows compare by reference, so the double opens nothing and holds nothing open.
 * @param serverReady - What the double's server waits on before it resolves. Resolved by default, for the rows that are not about the server's timing.
 * @returns The double.
 */
function makeModuleDouble(serverReady: Promise<null> = Promise.resolve(null)): ModuleDouble {

  const browser = {} as Browser;
  const events: string[] = [];
  const launchCalls: Parameters<PuppeteerStreamModule["launch"]>[] = [];
  const lookups: Browser[] = [];
  const page = {} as Page;
  const server = {} as Awaited<PuppeteerStreamModule["wss"]>;

  const library: PuppeteerStreamModule = {

    getExtensionPage: async (target: Browser): Promise<Page> => {

      events.push("getExtensionPage");
      lookups.push(target);

      return page;
    },
    launch: async (...args: Parameters<PuppeteerStreamModule["launch"]>): Promise<Browser> => {

      events.push("launch");
      launchCalls.push(args);

      return browser;
    },
    wss: serverReady.then(() => {

      events.push("wss");

      return server;
    })
  };

  return {

    browser,
    events,
    launchCalls,
    load: async (): Promise<PuppeteerStreamModule> => {

      events.push("load");

      return library;
    },
    lookups,
    page,
    server
  };
}

/**
 * Imports one module in a child process that does nothing else and reports how the child ended: on its own, held past the bound, or failed.
 * @param specifier - The module, relative to this file.
 * @returns "exited" when the child exited on its own with status 0, "held" when the bound ended it, and the failure otherwise.
 */
async function importAlone(specifier: string): Promise<string> {

  // The child runs as a plain process rather than as one of the runner's test processes, so the runner's marker for those is not passed on.
  const env = { ...process.env };

  delete env["NODE_TEST_CONTEXT"];

  try {

    await execFileAsync(process.execPath, [ "--input-type=module", "--eval", "import " + JSON.stringify(new URL(specifier, import.meta.url).href) + ";" ],
      { env, timeout: IMPORT_EXIT_BOUND_MS });

    return "exited";
  } catch(error) {

    return ((error as { killed?: boolean }).killed === true) ? "held" : ("failed: " + String(error));
  }
}

describe("the capture adapter", () => {

  test("loads the package once across every entry point, concurrent first callers included", async () => {

    const double = makeModuleDouble();
    const restore = usePuppeteerStreamModule(double.load);

    try {

      await Promise.all([ launchWithCapture({}), getExtensionPage(double.browser), captureServer() ]);
      await launchWithCapture({});
      await getExtensionPage(double.browser);
      await captureServer();

      assert.equal(double.events.filter((event) => event === "load").length, 1, "the loader ran once for every entry point and every call");
    } finally {

      restore();
    }
  });

  test("waits for the extension's server before it calls the package's launch, and hands that launch puppeteer-core's own with the options unchanged",
    async () => {

      const serverReady = Promise.withResolvers<null>();
      const double = makeModuleDouble(serverReady.promise);
      const restore = usePuppeteerStreamModule(double.load);
      const options: LaunchOptions = { args: ["--capture-test"] };

      try {

        const launching = launchWithCapture(options);

        await flushMicrotasks();

        assert.equal(double.launchCalls.length, 0, "the package's launch is not called while its server is still starting");

        serverReady.resolve(null);

        assert.equal(await launching, double.browser, "the launch answers the package's browser");
        assert.deepEqual(double.events, [ "load", "wss", "launch" ], "the server resolved before the launch was called");
        assert.equal(double.launchCalls.length, 1, "the package's launch was called once");

        const [ port, passed ] = firstOf(double.launchCalls, "launch call");

        assert.deepEqual(port, { launch }, "the package launches through puppeteer-core's own launch");
        assert.equal(passed, options, "the launch options reach the package unchanged");
      } finally {

        restore();
      }
    });

  test("answers the package's server", async () => {

    const double = makeModuleDouble();
    const restore = usePuppeteerStreamModule(double.load);

    try {

      assert.equal(await captureServer(), double.server, "the server is the one the package started");
    } finally {

      restore();
    }
  });

  test("answers the package's extension page for the browser it was handed", async () => {

    const double = makeModuleDouble();
    const restore = usePuppeteerStreamModule(double.load);

    try {

      assert.equal(await getExtensionPage(double.browser), double.page, "the page is the one the package resolved");
      assert.deepEqual(double.lookups, [double.browser], "the package was asked about the browser the caller handed in");
    } finally {

      restore();
    }
  });

  test("restores the loader it displaced", async () => {

    const first = makeModuleDouble();
    const second = makeModuleDouble();
    const restoreFirst = usePuppeteerStreamModule(first.load);

    try {

      const restoreSecond = usePuppeteerStreamModule(second.load);

      assert.equal(await captureServer(), second.server, "the most recent loader answers while it is installed");

      restoreSecond();

      assert.equal(await captureServer(), first.server, "the restore puts back the loader the second install displaced");
    } finally {

      restoreFirst();
    }
  });
});

describe("the capture extension's server at import", () => {

  test("a process that imports the adapter and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("./puppeteerStream.ts"), "exited", "importing the adapter starts nothing that holds the process");
  });

  test("a process that imports the browser module and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("./index.ts"), "exited", "importing browser/index.ts starts nothing that holds the process");
  });

  test("a process that imports the capture acquisition and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("./tabCapture.ts"), "exited", "importing browser/tabCapture.ts starts nothing that holds the process");
  });

  test("a process that imports the preroll module and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("../streaming/preroll.ts"), "exited", "importing streaming/preroll.ts starts nothing that holds the process");
  });
});
