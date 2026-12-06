/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * launchOptions.test.ts: Unit tests for browser/chrome/launchOptions.ts:
 *
 *   - chromeInstallPaths (the install locations the executable search tries, a Windows install for one user among them where the environment names its folder)
 *   - getExecutablePath (the env-var-or-search executable resolver)
 *   - buildLaunchOptions (the launch-option assembly that reads CONFIG)
 */

import { after, afterEach, before, beforeEach, describe, test } from "node:test";
import { buildLaunchOptions, chromeInstallPaths, getExecutablePath } from "./launchOptions.ts";
import fs, { mkdtempSync, rmSync } from "node:fs";
import { CONFIG } from "../../config/settings/configuration.ts";
import { PROTOCOL_TIMEOUT_MS } from "../../types/index.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import os from "node:os";
import path from "node:path";

/* The data directory must be initialized before buildLaunchOptions() can resolve the Chrome user-data-dir path (it derives from the data dir via getChromeDataDir).
 * We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique per test
 * file via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

describe("chromeInstallPaths", () => {

  test("lists a Windows install for one user under the local application data folder, after the installs for every user", () => {

    // A Chrome installed for one user alone lives under that user's local application data folder, which only the environment names. The folder here is invented.
    const paths = chromeInstallPaths({ LOCALAPPDATA: "C:\\Users\\viewer\\AppData\\Local" });
    const perUser = paths.indexOf("C:\\Users\\viewer\\AppData\\Local\\Google\\Chrome\\Application\\chrome.exe");

    assert.equal(perUser, paths.length - 1, "the per-user location is the last candidate");
  });

  test("lists no per-user location when the environment names no local application data folder", () => {

    // Negative test: macOS and Linux set no such variable, so the list there is the fixed locations alone.
    const paths = chromeInstallPaths({});

    assert.deepEqual(chromeInstallPaths({ LOCALAPPDATA: "C:\\Users\\viewer\\AppData\\Local" }).slice(0, -1), paths, "the fixed locations stand on their own");
    assert.ok(paths.every((candidate) => !candidate.includes("AppData")), "no candidate names a user's folder");
  });
});

describe("getExecutablePath", () => {

  let originalExecutablePath: string | null;

  beforeEach(() => {

    originalExecutablePath = CONFIG.browser.executablePath;
  });

  afterEach(() => {

    CONFIG.browser.executablePath = originalExecutablePath;
  });

  test("returns CONFIG.browser.executablePath verbatim when it is set (env-var override path)", () => {

    // Boundary: the explicit configuration takes precedence over filesystem search. We verify by setting a sentinel string and asserting it surfaces unchanged.
    CONFIG.browser.executablePath = "/sentinel/path/to/chrome";

    assert.equal(getExecutablePath(), "/sentinel/path/to/chrome", "explicit override wins");
  });

  test("does not throw on a non-empty override even if the file does not exist (no filesystem check)", () => {

    // Negative test: the override path is trusted - the function does not stat() it. This locks the documented behavior that operators can configure paths that
    // will be valid by the time Puppeteer launches Chrome (e.g., a script-mounted volume in Docker).
    CONFIG.browser.executablePath = "/this/path/definitely/does/not/exist/chrome";

    assert.doesNotThrow(() => {

      getExecutablePath();
    }, "explicit override is not stat-checked");
  });

  test("with no configured path, finds a Windows install for one user among the locations chromeInstallPaths lists", (t) => {

    /* With no path configured the search tries each location the list holds, so a Chrome installed for one user alone is found under the local application data
     * folder the environment names. The folder is invented, and the filesystem answers yes for that location alone, so no Chrome this machine holds can answer.
     */
    const original = process.env["LOCALAPPDATA"];
    const perUser = "C:\\Users\\viewer\\AppData\\Local\\Google\\Chrome\\Application\\chrome.exe";

    CONFIG.browser.executablePath = null;
    process.env["LOCALAPPDATA"] = "C:\\Users\\viewer\\AppData\\Local";
    t.mock.method(fs, "existsSync", (candidate: string) => candidate === perUser);

    try {

      assert.equal(getExecutablePath(), perUser, "the search finds the install for one user");
    } finally {

      if(original === undefined) {

        Reflect.deleteProperty(process.env, "LOCALAPPDATA");
      } else {

        process.env["LOCALAPPDATA"] = original;
      }
    }
  });
});

describe("buildLaunchOptions", () => {

  let originalExecutablePath: string | null;

  beforeEach(() => {

    // We force a known executablePath so the function does not perform a filesystem search (which would fail in CI environments without Chrome installed).
    originalExecutablePath = CONFIG.browser.executablePath;
    CONFIG.browser.executablePath = "/sentinel/chrome";
  });

  afterEach(() => {

    CONFIG.browser.executablePath = originalExecutablePath;
  });

  test("includes the configured executablePath in the launch options", () => {

    const options = buildLaunchOptions();

    assert.equal(options.executablePath, "/sentinel/chrome", "executablePath surfaces from CONFIG");
  });

  test("declares no launch viewport at all, as an explicit null", () => {

    /* The null is what keeps an emulation off every page: Puppeteer reads an absent option as its own 800x600 default and applies that override to every page it
     * creates, so a page would carry an emulation nothing asked for. Undefined would silently be a viewport, so the assertion is on the null itself rather than on
     * the key's absence.
     */
    assert.equal(buildLaunchOptions().defaultViewport, null, "no page-wide emulation and no window-dimension flags are derived from the launch");
  });

  test("runs Chrome in headed mode so the streaming extension can capture", () => {

    // The streaming extension requires a visible window for the compositor capture path. The launch must be headed.
    assert.equal(buildLaunchOptions().headless, false, "headless: false");
  });

  test("uses pipe mode for the DevTools Protocol connection", () => {

    // Pipe mode is faster and more reliable than WebSocket under load. Locks the documented choice.
    assert.equal(buildLaunchOptions().pipe, true, "pipe: true");
  });

  test("sets the protocol timeout that every DevTools Protocol command carries", () => {

    // Puppeteer arms the launch's protocolTimeout on every send of the browser connection and of each page session, so this one option bounds every command
    // PrismCast sends. Left out, Puppeteer applies its own longer default, and a stalled command holds its caller long past the page wait limit.
    assert.equal(buildLaunchOptions().protocolTimeout, PROTOCOL_TIMEOUT_MS, "protocolTimeout: PROTOCOL_TIMEOUT_MS");
  });

  test("starts Chrome with no window and waits for no first page, so the launch opens the shared window itself", () => {

    // Chrome's own startup window comes up on screen at a launch, and Puppeteer's wait for a first page would fail a launch whose Chrome opens none, so the
    // options go together: Chrome opens no window, Puppeteer waits for none, and the launch opens the shared window itself, minimized.
    const options = buildLaunchOptions();

    assert.ok((options.args ?? []).includes("--no-startup-window"), "--no-startup-window");
    assert.equal(options.waitForInitialPage, false, "waitForInitialPage: false");
  });

  test("turns off the launcher's own SIGHUP, SIGINT, and SIGTERM listeners so PrismCast owns process signals", () => {

    /* All three are asserted because a launch that carried only two would still let the launcher end Chrome's process group with SIGKILL on the third signal,
     * preempting the graceful path PrismCast runs for each of them. Asserting false rather than the keys' absence is the point: the launcher defaults every one of
     * them to true, so an omitted key is silently the wrong behavior.
     */
    const options = buildLaunchOptions();

    assert.equal(options.handleSIGHUP, false, "handleSIGHUP: false");
    assert.equal(options.handleSIGINT, false, "handleSIGINT: false");
    assert.equal(options.handleSIGTERM, false, "handleSIGTERM: false");
  });

  test("includes the autoplay-no-user-gesture-required flag in the args list", () => {

    // The autoplay flag is critical for unattended capture. We assert it is present in the args.
    const args = buildLaunchOptions().args ?? [];

    assert.ok(args.includes("--autoplay-policy=no-user-gesture-required"), "autoplay flag present");
  });

  test("carries no manual window-size flag, leaving the window's dimensions to Chrome", () => {

    // The window's size and placement are Chrome's and the user's, restored from the profile. A window-size flag assembled here would override both, and with the
    // null viewport deriving none, this is the one place such a flag could enter the launch.
    const args = buildLaunchOptions().args ?? [];

    assert.equal(args.filter((a) => a.startsWith("--window-size=")).length, 0, "no window-size arg assembled here");
  });

  test("excludes exactly the Puppeteer default args that would interfere with streaming", () => {

    /* The list holds the defaults Puppeteer really adds and nothing else: the automation flag sites detect, and the default-apps and component-extension switches.
     * The extension and audio switches are absent on purpose - the capture module's launch turns extensions on, which keeps Puppeteer's --disable-extensions out,
     * and Puppeteer adds --mute-audio only to a headless launch - so an entry for either would be dead configuration.
     */
    assert.deepEqual(buildLaunchOptions().ignoreDefaultArgs, [ "--disable-component-extensions-with-background-pages", "--disable-default-apps", "--enable-automation" ],
      "the ignored defaults are the interfering ones Puppeteer adds");
  });

  test("leaves the capture extension's own launch arguments to the capture module", () => {

    // The capture module composes the extension's allowlist flag into the launch it performs, so the flag assembled here would be a second copy of a value the
    // module owns.
    const args = buildLaunchOptions().args ?? [];

    assert.equal(args.filter((arg) => arg.startsWith("--allowlisted-extension-id=")).length, 0, "no allowlist flag assembled here");
  });
});
