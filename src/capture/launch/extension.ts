/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * extension.ts: The capture extension's identity, where it lives, and what Chrome has to be launched with to run it.
 *
 * The id is Chrome's, derived from the key the manifest carries: the first thirty-two hexadecimal digits of the SHA-256 of the decoded key, each digit mapped to
 * a letter from a to p. It is written here because the launch needs it before Chrome has said anything - the allowlist flag names it - and extension.test.ts
 * derives it from the manifest's key, so the constant cannot drift from the key it stands for.
 */

import type { LaunchOptions } from "puppeteer-core";
import { fileURLToPath } from "node:url";

// The extension's directory, resolved beside this module's own: dist/capture/extension in a build, which holds the compiled worker, document and recording
// worker beside the manifest, and src/capture/extension when a suite runs from source, which holds the sources the build compiles.
export const CAPTURE_EXTENSION_DIRECTORY = fileURLToPath(new URL("../extension", import.meta.url));

// The id Chrome derives from the manifest's key.
export const CAPTURE_EXTENSION_ID = "gjgkkkcfgfmhljomdpapppemejjikjgi";

// The URL of the extension's service worker, which is what the launcher matches the worker by. Matching the exact URL rather than the first extension worker
// to appear is what keeps any other extension in the profile from answering for this one.
export const CAPTURE_WORKER_URL = "chrome-extension://" + CAPTURE_EXTENSION_ID + "/worker.js";

/**
 * Composes what the capture extension needs into the caller's launch options. Everything the caller set is kept, and the extension's needs are added to it:
 *
 * - --allowlisted-extension-id=<id>: Chrome grants an allowlisted extension the tab capture it would otherwise refuse until the extension has been invoked on the
 *   tab, so the allowlist is what makes the grant (measured 2026-10-14: refused without the flag, granted with it alone).
 *
 * - enableExtensions: Puppeteer then leaves out its own --disable-extensions and adds the flag that opens Chrome's extension domain to the DevTools protocol,
 *   which is how the launcher installs the extension.
 *
 * - pipe: Chrome serves that extension domain only over the DevTools pipe.
 * @param options - The caller's launch options.
 * @returns The launch options with the extension's needs added.
 */
export function composeLaunchOptions(options: LaunchOptions): LaunchOptions {

  return {

    ...options,
    args: [ ...(options.args ?? []), "--allowlisted-extension-id=" + CAPTURE_EXTENSION_ID ],
    enableExtensions: true,
    pipe: true
  };
}
