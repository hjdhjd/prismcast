/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * launchOptions.ts: Where Chrome is installed, and the options PrismCast launches it with.
 */

import { CONFIG } from "../../config/settings/configuration.ts";
import type { LaunchOptions } from "puppeteer-core";
import { PROTOCOL_TIMEOUT_MS } from "../../types/index.ts";
import fs from "node:fs";
import { getChromeDataDir } from "../../config/paths.ts";
import path from "node:path";

/**
 * Lists where a Google Chrome installation puts its executable on macOS, Linux, and Windows, in the order the search tries them.
 *
 * @param env - The environment that names a Windows user's local application data folder.
 * @returns The candidate paths.
 */
export function chromeInstallPaths(env: NodeJS.ProcessEnv = process.env): string[] {

  const paths = [

    // macOS. Applications are typically in /Applications with .app bundles containing the actual executable.
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",

    // Linux. Chrome packages install to /usr/bin with naming conventions that vary by distribution.
    "/usr/bin/google-chrome",
    "/usr/bin/google-chrome-stable",

    // Windows. Both 64-bit (Program Files) and 32-bit (Program Files (x86)) installations are checked.
    "C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe",
    "C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe"
  ];

  // Windows. An installation for one user alone lands under that user's local application data folder, which only the environment names...we try it last, so an
  // installation for every user of the machine wins where both exist.
  const localAppData = env["LOCALAPPDATA"];

  if(localAppData) {

    paths.push(path.win32.join(localAppData, "Google", "Chrome", "Application", "chrome.exe"));
  }

  return paths;
}

/**
 * Locates the Google Chrome executable on the system. The CHROME_BIN environment variable takes precedence, allowing operators to specify a non-standard
 * installation. Otherwise, we search the locations chromeInstallPaths lists.
 *
 * @returns Path to the Chrome executable.
 * @throws If no Chrome installation is found.
 */
export function getExecutablePath(): string {

  // Environment variable override takes precedence. This is useful for containerized deployments or non-standard installations.
  if(CONFIG.browser.executablePath) {

    return CONFIG.browser.executablePath;
  }

  // Return the first path that exists on the filesystem.
  const found = chromeInstallPaths().find(fs.existsSync);

  if(found) {

    return found;
  }

  throw new Error("No Chrome installation found. Set CHROME_BIN environment variable.");
}

/**
 * Assembles the configuration options for launching Chrome with Puppeteer. These options are critical for reliable streaming:
 *
 * - Chrome flags configure the browser for unattended video playback without user interaction
 * - Ignored default args keep Puppeteer from adding the defaults that would interfere (the automation flag, the default-apps and component-extension switches)
 * - A persistent user data directory retains cookies and login state across restarts
 * - Pipe mode provides a faster, more reliable connection than WebSocket
 * @returns Puppeteer launch options.
 */
export function buildLaunchOptions(): LaunchOptions & { defaultViewport: null } {

  return {

    /* Chrome command-line arguments. Each flag serves a specific purpose for reliable streaming:
     *
     * --allow-running-insecure-content: Some streaming sites serve mixed HTTP/HTTPS content. Without this flag, the browser blocks HTTP resources on HTTPS
     *   pages, which can break video players that load some assets over HTTP.
     *
     * --autoplay-policy=no-user-gesture-required: Allows video and audio to play without requiring a user click first. Essential for automated streaming
     *   since we cannot simulate genuine user interaction for autoplay policy purposes.
     *
     * --disable-background-media-suspend: Prevents Chrome from pausing media when the tab is backgrounded or the window is minimized. Critical since we
     *   minimize the browser to reduce GPU usage but still need media to play.
     *
     * --disable-background-networking: Reduces unnecessary network activity from background Chrome services (Safe Browsing updates, etc). This reduces
     *   resource usage and potential interference with stream capture.
     *
     * --disable-background-timer-throttling: Prevents Chrome from throttling JavaScript timers in background tabs. Video players often use timers for
     *   playback state management, and throttling can cause stuttering or stalls.
     *
     * --disable-backgrounding-occluded-windows: Prevents Chrome from reducing activity when the window is covered by other windows. Similar to the timer
     *   throttling issue, this ensures consistent playback even when the browser isn't visible.
     *
     * --disable-blink-features=AutomationControlled: Hides the navigator.webdriver property that indicates automated control. Some sites detect and block
     *   automated browsers; this flag helps avoid that detection.
     *
     * --disable-notifications: Prevents notification permission prompts and popups that could interfere with video capture or require user interaction.
     *
     * --hide-crash-restore-bubble: Suppresses the "Chrome didn't shut down correctly" dialog that appears after a crash. This prevents the dialog from
     *   blocking the viewport during capture.
     *
     * --hide-scrollbars: Removes scrollbars from the viewport to ensure the video fills the entire capture area without UI chrome.
     *
     * --no-first-run: Skips the first-run experience dialogs and setup wizard that would require user interaction.
     *
     * --no-startup-window: Starts Chrome with no window at all. Chrome's own startup window comes up on screen, so the launch opens PrismCast's window itself,
     *   minimized, and a launch puts no window on screen.
     */
    args: [

      "--allow-running-insecure-content",
      "--autoplay-policy=no-user-gesture-required",
      "--disable-background-media-suspend",
      "--disable-background-networking",
      "--disable-background-timer-throttling",
      "--disable-backgrounding-occluded-windows",
      "--disable-blink-features=AutomationControlled",
      "--disable-notifications",
      "--hide-crash-restore-bubble",
      "--hide-scrollbars",
      "--no-first-run",
      "--no-startup-window"
    ],

    /* No launch-wide viewport, stated as an explicit null because an omitted option is not the same thing: Puppeteer reads an absent defaultViewport as its own
     * 800x600 default and applies that override to every page it creates, while a null leaves each page carrying no override at all. A page then renders at
     * whatever surface PrismCast declares on it and nothing else - the capture surface on a capture page, the preset-sized layout on the discovery and
     * capture-probe pages - so no page inherits an emulation it never asked for, and with nothing sized at launch the window's size and placement are Chrome's and
     * the user's.
     *
     * The return type names the null so the key cannot be dropped as dead configuration without a compile error, since its absence is silently a viewport rather
     * than none.
     */
    defaultViewport: null,

    // Path to the Chrome executable, either from environment variable or autodetected.
    executablePath: getExecutablePath(),

    /* PrismCast owns process signals, so the launcher's own listeners are off. Left on, the puppeteer launcher installs handlers for SIGHUP, SIGINT, and SIGTERM
     * on the node process and, on SIGTERM or SIGHUP, ends Chrome's entire process group with SIGKILL - and on SIGINT it kills the group and then exits the process
     * outright. Each of them races the shutdown handler app.ts installs for the same signal and preempts terminateChromeInstance's teardown in chromeProcesses.ts,
     * so Chrome gets no shutdown at all and forfeits whatever it had pending: a window placement inside its save debounce, its session state, its recent cookie
     * writes. With the listeners off, every one of these signals reaches PrismCast's own handlers and the exit sequence runs, whose browser close asks Chrome to
     * close through its own shutdown, which is what commits Chrome's pending writes, with the SIGTERM and SIGKILL ladder as its fallback.
     */
    handleSIGHUP: false,
    handleSIGINT: false,
    handleSIGTERM: false,

    // Run Chrome in headed (visible) mode, not headless. The capture extension records the compositor's output for a real window, which a headless
    // browser does not have. The window is on screen while a login session is active, and minimized otherwise.
    headless: false,

    /* Prevent Puppeteer from adding certain default arguments that would interfere with streaming:
     *
     * --disable-component-extensions-with-background-pages: We keep Chrome's own component extensions running as a normal Chrome runs them. The capture extension
     *   is an unpacked extension, which this switch does not touch.
     *
     * --disable-default-apps: Default apps don't interfere, but we keep them for consistency with normal Chrome behavior.
     *
     * --enable-automation: This sets navigator.webdriver=true, which some sites use to detect and block automated browsers. We disable this detection by
     *   not setting this flag (and using --disable-blink-features=AutomationControlled above).
     *
     * The extension and audio switches need no entry here: the capture module's launch turns extensions on, which keeps Puppeteer's --disable-extensions out, and
     * Puppeteer adds --mute-audio only to a headless launch.
     */
    ignoreDefaultArgs: [

      "--disable-component-extensions-with-background-pages",
      "--disable-default-apps",
      "--enable-automation"
    ],

    // Use pipe mode for browser communication instead of WebSocket. Pipe mode is faster and more reliable, especially under load. It runs the DevTools Protocol
    // over a dedicated pair of pipes (file descriptors 3 and 4) rather than a network socket.
    pipe: true,

    // The limit on every DevTools Protocol command, armed by Puppeteer on each send of this connection and of every page session it opens, so a command Chrome
    // never answers rejects at PROTOCOL_TIMEOUT_MS instead of holding its caller for as long as Chrome stays silent.
    protocolTimeout: PROTOCOL_TIMEOUT_MS,

    // Persistent user data directory for Chrome profile. This directory stores cookies, local storage, and other session data. By persisting this across
    // restarts, sites remember login state and don't require re-authentication.
    userDataDir: getChromeDataDir(CONFIG),

    // Chrome starts with no window, so there is no first page to wait for: the launch opens the shared window and its tab itself.
    waitForInitialPage: false
  };
}
