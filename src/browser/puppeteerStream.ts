/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * puppeteerStream.ts: PrismCast's adapter for puppeteer-stream, and the lifecycle of the WebSocket server the capture extension connects to.
 *
 * Evaluating the package starts that server: it scans for a free port from 55200, listens there for the extension, and exports no way to close it. The server's
 * correct lifetime is the capture session's, so nothing here runs at import. The package is loaded on first use, and the server is born when the browser launcher
 * asks for it, so a process that never launches Chrome opens no port and holds nothing that keeps it from exiting. This is the one module that imports the
 * package: the rest of the browser directory reaches it through the functions below, and the lint configuration refuses an import of it anywhere else.
 */
import type * as PuppeteerStream from "puppeteer-stream";
import type { Browser, LaunchOptions, Page } from "puppeteer-core";
import type { WebSocketServer } from "ws";
import { launch } from "puppeteer-core";
import { memoizeAsync } from "../utils/memo.ts";

/**
 * The package's surface this module speaks to: the launch that loads the capture extension into Chrome, the lookup for the extension's options page, and the
 * server the extension's recordings arrive on. A test double carries these members and nothing else.
 */
export type PuppeteerStreamModule = Pick<typeof PuppeteerStream, "getExtensionPage" | "launch" | "wss">;

/* Chrome extension ID for puppeteer-stream's bundled capture extension. This is the deterministic ID Chrome assigns based on the extension's public key, mirrored
 * from their dist at node_modules/puppeteer-stream/dist/PuppeteerStream.js (the extensionId constant), which the package does not export. browser/index.ts passes
 * it via --allowlisted-extension-id as a defensive duplicate of the flag the package's own launch() call already re-adds; see the "--allowlisted-extension-id"
 * entry in buildLaunchOptions for the full rationale.
 */
export const PUPPETEER_STREAM_EXTENSION_ID = "jjndjgheafjngoipoacpjgeicjeomjli";

/* The package, loaded on first use. The module map already evaluates it once per process, so what the memo buys is the hot path: the extension page is looked up
 * on every hold, acquisition and open, and a settled memo answers each of those with one await where a bare import() costs a module-map round trip. Its rejection
 * is sticky, which fits a failed import...a package that could not load fails every later launch the same way rather than being imported again.
 * usePuppeteerStreamModule replaces it.
 */
let loadPuppeteerStream = memoizeAsync(async (): Promise<PuppeteerStreamModule> => import("puppeteer-stream"));

/**
 * Answers the WebSocket server the capture extension sends its recordings to, starting it on the first ask. This is the one read of the package's server.
 * @returns The listening server.
 */
export async function captureServer(): Promise<WebSocketServer> {

  const { wss } = await loadPuppeteerStream();

  return wss;
}

/**
 * Resolves the capture extension's options page in a browser launched through launchWithCapture.
 * @param browser - The browser to look in.
 * @returns The extension's options page.
 */
export async function getExtensionPage(browser: Browser): Promise<Page> {

  const library = await loadPuppeteerStream();

  return library.getExtensionPage(browser);
}

/**
 * Launches Chrome with the capture extension loaded, through the package's launch wrapped around puppeteer-core's own.
 * @param options - The Chrome launch options.
 * @returns The launched browser.
 */
export async function launchWithCapture(options: LaunchOptions): Promise<Browser> {

  /* The package's launch opens the extension's options page at the port its server's startup sets, and it never awaits that server, so the server is awaited here
   * first. An options page opened before the port is known reads #undefined: it still passes the readiness gate, and the first capture is what fails.
   */
  await captureServer();

  const library = await loadPuppeteerStream();

  // We hand the package puppeteer-core's own launch as its launch port, so the browser comes from the puppeteer-core this project depends on rather than whichever
  // copy the package resolves for itself.
  return library.launch({ launch }, options);
}

/**
 * Puts the package behind another loader, memoized the way the real one is, and answers the restore that puts back the loader it displaced. The restore lives here
 * rather than in a test helper because only this module names the real loader, and a helper that restored it would need an import of the package of its own.
 * Production never calls this.
 * @param loader - The loader that answers for the package until the restore.
 * @returns The restore.
 */
export function usePuppeteerStreamModule(loader: () => Promise<PuppeteerStreamModule>): () => void {

  const displaced = loadPuppeteerStream;

  loadPuppeteerStream = memoizeAsync(loader);

  return (): void => {

    loadPuppeteerStream = displaced;
  };
}
