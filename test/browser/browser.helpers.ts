/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * browser.helpers.ts: The harness of the real-browser check under test/browser/. The DOM-runtime tier runs the page's scripts in a synthetic DOM; this tier
 * drives the pages as the server serves them in the installed Google Chrome, which proves what no in-process DOM can: the browser's own cascade, focus and
 * keys, its first paint and its event streams.
 *
 * Before its first page, each file emits the build project into a temporary directory and points the static route at it, so the pages load their modules as the
 * bytes that ship, compiled by the build's own project, and the route serves the default tree again once the file is done. Each file then launches one Chrome
 * through launchChrome, headless, on a temporary profile, with a temporary home and a resolver rule:
 *
 *   - The temporary home is the folder macOS answers Chrome as the user's home (CFFIXED_USER_HOME), because Chrome writes its crash database under the home's
 *     own Chrome folder at every launch whatever its profile, and the user's own Chrome folder never takes that write.
 *   - The resolver rule fails the lookup of every host but 127.0.0.1, so a page's request to another host, a service icon among them, fails inside Chrome and
 *     no row reaches another machine.
 *
 * Each row opens its own app as the DOM tier's context does - a temporary data directory, the configuration and the stores read from it, the routes listening
 * on loopback - with the setup wizard recorded as seen, so no first-visit dialog stands over the page, and its own browser context, so no storage or cache
 * carries from one row to the next. The page's console errors, page errors and failed requests are collected from the page's creation, and a clean load reads
 * those of the app's own origin, because a request to another host fails by design.
 *
 * Every refusal the page's Content-Security-Policy reports while the row runs, whichever document of the row's page raised it, is kept in this process, and a row
 * whose record still holds one when it is disposed fails, naming each, so every row guards against a part of the page the policy refuses. A refusal raised
 * after the row's last wait can be lost as the browser context closes, so the record speaks for what the row waited on. A refusal's console error names the
 * script that caused it rather than the page, which the own-origin reading above passes over, so the record is the reading a refusal needs. A row that asserts a
 * refusal takes its refusals from the record first.
 *
 * Disposal is structural: a row's disposal closes its browser context, judges the record, then closes its listener and its data directory whatever the record
 * held, and the file's after hook closes Chrome, waits for its crash handler to exit and removes its temporary directories, then restores the static route's
 * default and removes the emitted tree, after a failing row too. A launch that fails rejects with a sentence naming the installed Google Chrome, so a machine
 * without it fails the file rather than skipping it.
 */

import type { Browser, JSHandle, Page } from "puppeteer-core";
import { after, before } from "node:test";
import { bootApp, createIntegrationContext, initializePersistence, postJson } from "../helpers/integration.helpers.ts";
import { execFile, spawn } from "node:child_process";
import { mkdtemp, rm } from "node:fs/promises";
import { setStaticRoot, staticUrl } from "../../src/routes/endpoints/static.ts";
import { ACTIONS } from "../../src/routes/kit/clientActions.shared.ts";
import { FOCUSABLE } from "../../src/webui/kit/focus.ts";
import { MINIMUM_CHROME_VERSION } from "../../src/routes/root/minimumBrowsers.ts";
import type { Nullable } from "../../src/types/common.shared.ts";
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { initializeConfiguration } from "../../src/config/settings/configuration.ts";
import { launch } from "puppeteer-core";
import { once } from "node:events";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { randomUUID } from "node:crypto";

/**
 * Reads the controls Tab reaches inside an element of a page, in document order: the kit's own selector of every element that can take a place in the tab
 * order, narrowed in the page to the ones Chrome renders, enabled and not taken out of the tab order. This is the tier's one reading of them. The narrowing runs
 * in the page, where no function of this process can pass, so the controls come back as a handle a row passes into its own page read. The selector's module
 * declares the selector and a function over the page and runs no page code as it loads, so Node imports it as it stands.
 * @param page - The page.
 * @param root - The selector of the element the controls stand in.
 * @returns The controls, none where the selector matches nothing, as a handle the caller disposes.
 */
export async function reachableControls(page: Page, root: string): Promise<JSHandle<HTMLElement[]>> {

  return page.evaluateHandle((rootSelector, focusable) => Array.from(document.querySelector(rootSelector)?.querySelectorAll<HTMLElement>(focusable) ?? [])
    .filter((control) => control.checkVisibility() && !control.matches(":disabled") && (control.tabIndex >= 0)), root, FOCUSABLE);
}

/**
 * The width a phone's screen gives the page, the one the look is measured at, and a phone's height.
 */
export const PHONE = { height: 844, width: 390 };

// The opening of every temporary directory the harness makes. Chrome's command line carries its profile's path, so a Chrome a run left behind is found by it.
const TMPDIR_PREFIX = "prismcast-browser-";

// The resolver rule Chrome launches with: every host's lookup fails but loopback's address, which no lookup reaches.
const HOST_RESOLVER_RULES = "MAP * ~NOTFOUND, EXCLUDE 127.0.0.1";

// How long a disposal waits for Chrome's crash handler to exit once the browser has closed, which it does within a fraction of a second.
const CRASH_HANDLER_EXIT_MS = 10000;

// The name of the function a row's page calls with each refusal its policy reports, which hands the refusal to the row's record in this process.
const VIOLATION_BINDING = "prismcastBrowserCheckViolation";

// The repository the build project is emitted from, and the TypeScript compiler it carries.
const REPOSITORY_ROOT = fileURLToPath(new URL("../../", import.meta.url));
const TSC = path.join(REPOSITORY_ROOT, "node_modules", "typescript", "bin", "tsc");

const execFileAsync = promisify(execFile);

/**
 * The Chrome a file launches: the browser, and the temporary home and profile it runs on. Disposal closes the browser, waits for every process naming the home
 * to exit, and removes the home and the profile.
 */
export interface Chrome extends AsyncDisposable {

  readonly browser: Browser;

  // The folder Chrome takes as the user's home, under which its crash database lands.
  readonly home: string;

  // The profile directory Chrome runs on.
  readonly profile: string;
}

/**
 * What a page reported going wrong: each console error with the URL its location names, each request that failed or answered an error status with its URL, and
 * each uncaught error's message.
 */
export interface PageIssues {

  readonly consoleErrors: readonly { readonly text: string; readonly url: string }[];
  readonly failedRequests: readonly { readonly reason: string; readonly url: string }[];
  readonly pageErrors: readonly string[];
}

/**
 * A refusal the page's Content-Security-Policy reported: the address it refused, "inline" for a script, handler or style written in the page, the directive that
 * refused it, and the address of the document it was refused on.
 */
export interface PolicyViolation {

  readonly blocked: string;
  readonly directive: string;
  readonly document: string;
}

/**
 * One row's app and page. Disposal closes the browser context, then fails the row when its record of refusals holds one, then closes the app's listener and its
 * data directory.
 */
export interface BrowserRow extends AsyncDisposable {

  // The row's temporary data directory, which the app's stores read and write.
  readonly dataDir: string;

  // Everything the page reported since its creation, whatever its origin.
  readonly issues: PageIssues;

  // The app's origin, the one every address the row loads names.
  readonly origin: string;

  // The row's page, in a browser context of its own.
  readonly page: Page;

  // The app's port on loopback.
  readonly port: number;

  // Composes a full URL against the app for a path starting with "/".
  readonly urlFor: (path: string) => string;

  /**
   * Loads an address of the app as a new document, waiting for its load event, so an address differing from the current one only in its hash still loads the
   * page whole, as a reload does, rather than moving within the document.
   * @param address - The path, its hash included.
   */
  load(address: string): Promise<void>;

  /**
   * Reads what the page reported going wrong that belongs to the app's own origin. A console error naming no location is the app's own, since only the app's
   * scripts run on its pages, and so is every page error.
   * @returns The issues of the app's origin.
   */
  ownIssues(): PageIssues;

  /**
   * Takes every refusal the record holds, in the order the page reported them, and leaves the record empty, so a row that asserts a refusal reads what it caused
   * and its disposal judges only what came after.
   * @returns The refusals.
   */
  takeViolations(): readonly PolicyViolation[];
}

/**
 * Reads the processes whose command line names a directory. For the temporary home that is Chrome's crash handler, which names its database there, and which is
 * no child of Chrome's: it runs under launchd in a process group of its own, so the browser's close neither waits for it nor ends it. A handler names the home
 * only where macOS reads the home Chrome launched with, so elsewhere the answer is none. Chrome writes the path in a spelling of its own, /tmp where the
 * temporary folder reads /private/tmp, so the processes are matched by the directory's own name, which mkdtemp made unique, rather than by its whole path.
 * @param directory - The directory.
 * @returns The ids of the processes naming it.
 */
async function processesNaming(directory: string): Promise<number[]> {

  // pgrep exits 1 when no process matches, which is an answer rather than a fault.
  const { stdout } = await execFileAsync("pgrep", [ "-f", path.basename(directory).replace(/[.*+?^${}()|[\]\\]/g, "\\$&") ]).catch((error: unknown) => {

    if((error instanceof Error) && ("code" in error) && (error.code === 1)) {

      return { stdout: "" };
    }

    throw error;
  });

  return stdout.split("\n").filter((line) => line.length > 0).map(Number);
}

/**
 * Waits for a process this one did not start to exit. macOS's caffeinate -w waits on the process's exit through the kernel, which no Node API offers for a
 * process outside this one's children, and answers at once for a process already gone.
 * @param pid - The process.
 * @throws An Error naming the process when the wait fails or outlasts CRASH_HANDLER_EXIT_MS.
 */
async function waitForExit(pid: number): Promise<void> {

  const waiter = spawn("caffeinate", [ "-w", String(pid) ], { signal: AbortSignal.timeout(CRASH_HANDLER_EXIT_MS), stdio: "ignore" });

  await once(waiter, "exit").catch((error: unknown) => {

    throw new Error("The browser check could not wait for Chrome's crash handler, process " + String(pid) + ", to exit.", { cause: error });
  });
}

/**
 * Launches the installed Google Chrome for one file: headless, on a temporary profile, with the temporary home its crash database lands under and the resolver
 * rule that keeps every request on loopback. The directories are made before the launch and removed on a launch that fails, as they are at the disposal.
 * @returns The launched Chrome.
 * @throws An Error naming the installed Google Chrome when the launch fails, its cause the launcher's own error.
 */
export async function launchChrome(): Promise<Chrome> {

  // Every directory and the browser are held on this stack until the launch has succeeded, so a failure on the way removes what was made.
  await using stack = new AsyncDisposableStack();

  const home = await mkdtemp(path.join(os.tmpdir(), TMPDIR_PREFIX + "home-"));

  stack.defer(async () => rm(home, { force: true, recursive: true }));

  const profile = await mkdtemp(path.join(os.tmpdir(), TMPDIR_PREFIX + "profile-"));

  stack.defer(async () => rm(profile, { force: true, recursive: true }));

  const browser = await launch({

    args: ["--host-resolver-rules=" + HOST_RESOLVER_RULES],
    channel: "chrome",
    defaultViewport: { height: 900, width: 1280 },
    env: { ...process.env, CFFIXED_USER_HOME: home },
    headless: true,
    userDataDir: profile
  }).catch((error: unknown) => {

    throw new Error("The browser check could not launch the installed Google Chrome.", { cause: error });
  });

  // Chrome's crash handler outlives the browser's close by a moment and, as it exits, writes its folder under the home again, so the directories go only once
  // every process naming the home has exited. The handlers are read before the close, while they surely run.
  stack.defer(async () => {

    const handlers = await processesNaming(home);

    await browser.close();
    await Promise.all(handlers.map(waitForExit));
  });

  const owned = stack.move();

  return {

    browser,
    home,
    profile,

    async [Symbol.asyncDispose](): Promise<void> {

      await owned.disposeAsync();
    }
  };
}

/**
 * Emits the build project into a temporary directory, with the build's own project and no type check, and points the static route at it, so a page loads its
 * modules as the bytes that ship. The directory is removed on an emit that fails, as it is at the disposal, which also points the route back at its default.
 * @returns The emitted tree's disposal.
 * @throws An Error saying the build project could not be emitted, its cause the compiler's own failure.
 */
async function emitPages(): Promise<AsyncDisposable> {

  await using stack = new AsyncDisposableStack();

  const tree = await mkdtemp(path.join(os.tmpdir(), TMPDIR_PREFIX + "emit-"));

  stack.defer(async () => rm(tree, { force: true, recursive: true }));

  await execFileAsync(process.execPath, [ TSC, "-p", "tsconfig.build.json", "--outDir", tree, "--noCheck" ], { cwd: REPOSITORY_ROOT }).catch((error: unknown) => {

    throw new Error("The browser check could not emit the build project.", { cause: error });
  });

  setStaticRoot(tree);
  stack.defer(() => { setStaticRoot(); });

  const owned = stack.move();

  return {

    async [Symbol.asyncDispose](): Promise<void> {

      await owned.disposeAsync();
    }
  };
}

/**
 * Emits the pages and launches the file's Chrome before its first row, and disposes of them after its last, after a failing row too, through the file's own
 * hooks.
 * @returns Reads the file's Chrome, which a row reads once the file's before hook has run.
 */
export function useChrome(): () => Chrome {

  // The file's emitted tree and its Chrome, held until the after hook disposes them, Chrome first, and made only as far as the before hook got.
  const file = new AsyncDisposableStack();
  let chrome: Chrome | null = null;

  before(async () => {

    file.use(await emitPages());
    chrome = file.use(await launchChrome());
  });

  after(async () => {

    await file.disposeAsync();
  });

  return (): Chrome => {

    if(!chrome) {

      throw new Error("A row reads the file's Chrome only once the file's before hook has launched it.");
    }

    return chrome;
  };
}

/**
 * Reads the installed Chrome's major version from the version string the browser reports.
 * @param chrome - The file's Chrome.
 * @returns The major version, or 0 when the string names none.
 */
export async function chromeMajorVersion(chrome: Chrome): Promise<number> {

  return Number.parseInt(/Chrome\/(\d+)\./.exec(await chrome.browser.version())?.[1] ?? "0", 10);
}

/**
 * Opens a row: a fresh data directory with the configuration and the stores read from it, the app listening on loopback with the setup wizard recorded as seen
 * unless the row asks for a first visit, and a page in a browser context of its own whose issues are collected from its creation and whose policy's refusals are
 * recorded from the creation of each document it loads. The page loads nothing until the row asks.
 * @param chrome - The file's Chrome.
 * @param options - The row's options.
 * @param options.unseenWizard - When true, leaves the setup wizard unseen, as a first visit finds it, so the page opens the wizard as it loads. Defaults to false.
 * @returns The row, which the caller binds with `await using`.
 */
export async function openRow(chrome: Chrome, { unseenWizard = false }: { readonly unseenWizard?: boolean } = {}): Promise<BrowserRow> {

  // The row's resources are held on this stack until it is handed back, so a failure on the way disposes them. The stack drains last in first out, so the
  // browser context closes, and with it every refusal its page reports, before the record is judged and the listener and the data directory go.
  await using stack = new AsyncDisposableStack();

  const ctx = stack.use(await createIntegrationContext());

  // The configuration is read from the row's own data directory ahead of the stores, as the settings suites boot, so a setting a row saves stays that row's.
  await initializeConfiguration();
  await initializePersistence(ctx);

  const booted = await bootApp(ctx);

  if(!unseenWizard) {

    const seen = await postJson(booted, "/config/channels/setup-completed", {});

    if(seen.status !== 200) {

      throw new Error("The setup wizard could not be recorded as seen, which the route answered with status " + String(seen.status) + ".");
    }
  }

  // The record of the policy's refusals, judged once the browser context has closed, so a refusal on any document the row loaded, its last or an earlier one,
  // fails the row unless the row took it.
  const violations: PolicyViolation[] = [];

  stack.defer(() => {

    if(violations.length > 0) {

      throw new Error("The page's Content-Security-Policy refused what no row took: " + violations.map(({ blocked, directive, document }) => directive + " refused " +
        blocked + " on " + document).join("; ") + ".");
    }
  });

  const context = await chrome.browser.createBrowserContext();

  stack.defer(async () => context.close());

  const page = await context.newPage();
  const origin = new URL(booted.urlFor("/")).origin;
  const consoleErrors: { text: string; url: string }[] = [];
  const failedRequests: { reason: string; url: string }[] = [];
  const pageErrors: string[] = [];

  /* Each refusal reaches the record through a function the page calls, which runs in this process, so the record holds every document's refusals across each
   * navigation and reload, where a record kept in the page would hold only the last document's. The listener is installed as each document is created, ahead
   * of the page's own scripts, so a refusal during a load is heard too.
   */
  await page.exposeFunction(VIOLATION_BINDING, (directive: string, blocked: string, document: string): void => {

    violations.push({ blocked, directive, document });
  });
  await page.evaluateOnNewDocument((binding) => {

    document.addEventListener("securitypolicyviolation", (event) => {

      void (window as unknown as Record<string, (directive: string, blocked: string, document: string) => Promise<void>>)[binding]?.(event.effectiveDirective,
        event.blockedURI, event.documentURI);
    });
  }, VIOLATION_BINDING);

  page.on("console", (message) => {

    if(message.type() === "error") {

      consoleErrors.push({ text: message.text(), url: message.location().url ?? "" });
    }
  });

  page.on("pageerror", (error) => {

    pageErrors.push((error instanceof Error) ? error.message : String(error));
  });

  page.on("requestfailed", (request) => {

    failedRequests.push({ reason: request.failure()?.errorText ?? "", url: request.url() });
  });

  page.on("response", (response) => {

    if(response.status() >= 400) {

      failedRequests.push({ reason: "status " + String(response.status()), url: response.url() });
    }
  });

  const isOwn = (url: string): boolean => (url === "") || (URL.parse(url)?.origin === origin);
  const owned = stack.move();

  return {

    dataDir: ctx.dataDir,
    issues: { consoleErrors, failedRequests, pageErrors },

    // A page showing no document of the app, as a new one does, navigates to the address, and a page showing one takes the address in place and reloads.
    async load(address: string): Promise<void> {

      const target = booted.urlFor(address);

      if(URL.parse(page.url())?.origin !== origin) {

        await page.goto(target, { waitUntil: "load" });

        return;
      }

      await page.evaluate((url) => { history.replaceState(history.state, "", url); }, target);
      await page.reload({ waitUntil: "load" });
    },

    origin,

    ownIssues(): PageIssues {

      return {

        consoleErrors: consoleErrors.filter(({ url }) => isOwn(url)),
        failedRequests: failedRequests.filter(({ url }) => isOwn(url)),
        pageErrors: [...pageErrors]
      };
    },

    page,
    port: booted.port,

    takeViolations(): readonly PolicyViolation[] {

      return violations.splice(0);
    },

    urlFor: booted.urlFor,

    async [Symbol.asyncDispose](): Promise<void> {

      await owned.disposeAsync();
    }
  };
}

/**
 * Asserts a row's page loaded clean in a supported Chrome: no console error, no page error and no failed request of the app's own origin, in the oldest Chrome
 * the webUI supports or a later one, and Chrome's own read of the manifest the page links, the installable app's, at its address and with no error. Chrome
 * fetches a manifest only when asked for it, so the ask is what puts that fetch under the page's policy.
 * @param chrome - The file's Chrome.
 * @param row - The row whose page has loaded.
 */
export async function assertCleanLoad(chrome: Chrome, row: BrowserRow): Promise<void> {

  const major = await chromeMajorVersion(chrome);

  assert.ok(major >= MINIMUM_CHROME_VERSION, "the installed Chrome is " + String(MINIMUM_CHROME_VERSION) + " or later; it reports " + String(major));

  const linked = await row.page.evaluate(() => document.querySelector<HTMLLinkElement>("link[rel=\"manifest\"]")?.href ?? "");

  await using session = await row.page.createCDPSession();

  const { errors, url } = await session.send("Page.getAppManifest");

  assert.ok(linked.length > 0, "precondition: the page links its manifest");
  assert.deepEqual({ errors, url }, { errors: [], url: linked }, "Chrome reads the manifest the page links at its address, with no error");
  assert.deepEqual(row.ownIssues(), { consoleErrors: [], failedRequests: [], pageErrors: [] }, "the page reports nothing wrong of its own origin");
}

/**
 * Plants rules on a row's page as a stylesheet of the page's own origin, which the policy admits where it refuses a style element. Chrome answers the sheet's
 * one address itself, as text/css, through a fetch pattern of the DevTools protocol, so the request never reaches the app, and the page links the address and
 * waits for the sheet's load. The pattern stands until the row's browser context closes, so a later read of the link's address, the fetch the cascade rows'
 * judge makes among them, is answered with the same rules.
 * @param row - The row, its page loaded.
 * @param rules - The stylesheet's text.
 * @returns The selector of the planted link.
 * @throws An Error naming the address when the sheet does not load.
 */
export async function plantStylesheet(row: BrowserRow, rules: string): Promise<string> {

  const id = "planted-sheet-" + randomUUID();
  const address = row.urlFor("/" + id + ".css");
  const session = await row.page.createCDPSession();

  session.on("Fetch.requestPaused", ({ requestId }) => {

    void session.send("Fetch.fulfillRequest", { body: Buffer.from(rules).toString("base64"), requestId, responseCode: 200,
      responseHeaders: [{ name: "Content-Type", value: "text/css" }] });
  });

  await session.send("Fetch.enable", { patterns: [{ urlPattern: address }] });

  const loaded = await row.page.evaluate(async (href, linkId) => {

    const link = document.createElement("link");
    const { promise, resolve } = Promise.withResolvers<boolean>();

    link.addEventListener("load", () => { resolve(true); }, { once: true });
    link.addEventListener("error", () => { resolve(false); }, { once: true });
    Object.assign(link, { href, id: linkId, rel: "stylesheet" });
    document.head.append(link);

    return promise;
  }, address, id);

  if(!loaded) {

    throw new Error("The stylesheet planted at " + address + " did not load.");
  }

  return "link#" + id;
}

/**
 * Waits for the browser's next frames, so it has laid the page out as it last stood, a menu placed against its anchor among it, and has delivered the events it
 * queued before them, a details element's toggle among them.
 * @param row - The row.
 */
export async function settleFrames(row: BrowserRow): Promise<void> {

  await row.page.evaluate(async () => {

    for(let frame = 0; frame < 2; frame++) {

      const { promise, resolve } = Promise.withResolvers<number>();

      requestAnimationFrame(resolve);

      // eslint-disable-next-line no-await-in-loop -- Each frame follows the one before it.
      await promise;
    }
  });
}

/**
 * Has the row's page read as a touch device, whose primary input cannot hover, as an iPad's is. The page reads (hover: none) as its scripts start, so the
 * emulation is set before the row loads an address. Its session stays attached for the row's life, because a detach ends the emulation, and closes with the
 * row's browser context.
 * @param row - The row.
 */
export async function emulateTouch(row: BrowserRow): Promise<void> {

  const session = await row.page.createCDPSession();

  await session.send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 1 });
}

/**
 * Resolves a value as the page computes it for a property, a token's value among it, through a scratch element that takes the value and is removed once read, so
 * the value resolves for the mode the page shows. This is the tier's one reading of the value a row holds a computed style to.
 * @param row - The row, its page loaded.
 * @param property - The property, as a stylesheet names it, such as "background-color".
 * @param value - The value, such as "var(--focus-ring)".
 * @returns The value as the page computes it.
 */
export async function resolveInPage(row: BrowserRow, property: string, value: string): Promise<string> {

  return row.page.evaluate((name, given) => {

    const probe = document.body.appendChild(document.createElement("i"));

    probe.style.setProperty(name, given);

    const resolved = getComputedStyle(probe).getPropertyValue(name);

    probe.remove();

    return resolved;
  }, property, value);
}

/**
 * What Chrome's accessibility tree exposes for an element, as a screen reader meets it: its role, its name and its description, each empty where Chrome computes
 * none, and whether it reads expanded or collapsed, null where it reads neither.
 */
export interface AccessibleReading {

  readonly description: string;
  readonly expanded: Nullable<boolean>;
  readonly name: string;
  readonly role: string;
}

/**
 * Reads what Chrome's accessibility tree exposes for an element of a row's page, through the tree Puppeteer reads with every node kept, so an element Chrome counts
 * as uninteresting still answers. This is the tier's one reading of an element's role, name, description and state.
 * @param row - The row, its page loaded.
 * @param selector - The element's selector.
 * @returns The reading.
 * @throws An Error naming the selector when the page holds no such element or Chrome's tree holds no node for it, as for an element the page does not render.
 */
export async function readAccessible(row: BrowserRow, selector: string): Promise<AccessibleReading> {

  await using element = await row.page.$(selector);

  const node = element ? await row.page.accessibility.snapshot({ interestingOnly: false, root: element }) : null;

  if(!node) {

    throw new Error("Chrome's accessibility tree holds no node for " + selector + ".");
  }

  return { description: node.description ?? "", expanded: node.expanded ?? null, name: node.name ?? "", role: node.role };
}

/**
 * Opens a channel's editor as a person does, through a press on an Edit button of the channel table, and waits for the form the server builds for the channel to
 * land in the dialog.
 * @param row - The row, showing the Channels tab.
 * @param scope - The selector of the element the Edit button stands in: a channel's display row, or by default the table, whose first Edit button is its first
 *   row's.
 */
export async function openChannelEditor(row: BrowserRow, scope = ".channel-table"): Promise<void> {

  await row.page.click(scope + " [data-click-action=\"" + ACTIONS.showEditForm + "\"]");
  await row.page.waitForFunction(() => {

    const editor = document.getElementById("channel-editor") as HTMLDialogElement | null;

    return (editor?.open ?? false) && ((editor?.querySelector("form input[id^=\"edit-name-\"]") ?? null) !== null);
  });
}

/**
 * Shows every optional column of the channel table, as Table options does with each of its boxes on, by taking each column's hide class off the table.
 * @param row - The row, showing the Channels tab.
 */
export async function showEveryColumn(row: BrowserRow): Promise<void> {

  await row.page.evaluate(() => {

    const table = document.querySelector(".channel-table");

    for(const hide of Array.from(table?.classList ?? []).filter((name) => name.startsWith("hide-col-"))) {

      table?.classList.remove(hide);
    }
  });
}

/**
 * Imports a page module in a row's page at the address the page's own scripts import it from. A browser holds one instance of a module per address, so the
 * namespace this answers is the one those scripts hold, its state among it, and a call through it acts on the page as the page's own code does. A row reaches a
 * module this way only for code no control of the page calls directly, a kit function the page calls from inside its own flows among it.
 * @param row - The row, its page loaded.
 * @param file - The module's path under the compiled tree, with forward slashes, such as "webui/kit/channelTable/channelTable.js".
 * @returns The module's namespace, as a handle the caller passes into its page reads and disposes.
 */
export async function pageModule<Module>(row: BrowserRow, file: string): Promise<JSHandle<Module>> {

  const address = row.urlFor(await staticUrl(file));

  return row.page.evaluateHandle(async (url) => import(url) as Promise<Module>, address);
}
