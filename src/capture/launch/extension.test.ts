/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * extension.test.ts: Unit tests for the capture extension's identity and its place on disk. The id is derived here from the manifest's own key, the way Chrome
 * derives it, so the constant the launch passes to the allowlist flag and matches the worker by cannot drift from the key the extension carries. The directory
 * is read as a path, because a suite runs from source, where the directory holds the extension's sources and its manifest rather than the compiled worker.
 */

import { CAPTURE_EXTENSION_DIRECTORY, CAPTURE_EXTENSION_ID, CAPTURE_WORKER_URL, composeLaunchOptions } from "./extension.ts";
import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { readFile } from "node:fs/promises";

// The manifest's fields these rows read.
interface Manifest {

  readonly background: { readonly service_worker: string; readonly type: string };
  readonly key: string;
  readonly permissions: readonly string[];
}

/**
 * Reads the extension's manifest from its directory.
 * @returns The manifest.
 */
async function readManifest(): Promise<Manifest> {

  return JSON.parse(await readFile(path.join(CAPTURE_EXTENSION_DIRECTORY, "manifest.json"), "utf8")) as Manifest;
}

describe("the capture extension's identity", () => {

  test("the id is the one Chrome derives from the manifest's key", async () => {

    // Chrome's derivation: the first thirty-two hexadecimal digits of the SHA-256 of the decoded key, each digit mapped to a letter from a to p.
    const digest = createHash("sha256").update(Buffer.from((await readManifest()).key, "base64")).digest("hex").slice(0, 32);
    const derived = Array.from(digest, (digit) => String.fromCharCode(97 + Number.parseInt(digit, 16))).join("");

    assert.equal(derived, CAPTURE_EXTENSION_ID, "the id constant is the key's own");
    assert.equal(CAPTURE_WORKER_URL, "chrome-extension://" + CAPTURE_EXTENSION_ID + "/worker.js", "and the worker is matched under that id");
  });

  test("the manifest declares its worker as a module and asks for the permissions the recording uses", async () => {

    // The extension's compile emits an ES module, which Chrome refuses as a classic worker, so the module type is what lets the worker register at all.
    const manifest = await readManifest();

    assert.deepEqual(manifest.background, { "service_worker": "worker.js", type: "module" }, "the worker is a module");
    assert.deepEqual([...manifest.permissions].sort(), [ "offscreen", "tabCapture", "tabs" ], "the permissions are the recording's own");
  });

  test("the directory resolves beside the module's own, which holds the manifest when a suite runs from source", async () => {

    assert.equal(CAPTURE_EXTENSION_DIRECTORY, path.join(path.dirname(path.dirname(fileURLToPath(import.meta.url))), "extension"),
      "the directory is the extension's, a sibling of launch/");
    assert.ok((await readManifest()).key.length > 0, "and it holds the extension's manifest");
  });
});

describe("composeLaunchOptions", () => {

  test("keeps the caller's options and adds the extension's flags, extension support and the pipe", () => {

    assert.deepEqual(composeLaunchOptions({ args: ["--caller-flag"], userDataDir: "/profile" }), {

      args: [ "--caller-flag", "--allowlisted-extension-id=" + CAPTURE_EXTENSION_ID ],
      enableExtensions: true,
      pipe: true,
      userDataDir: "/profile"
    }, "the caller's arguments come first and every other option is kept");

    assert.deepEqual(composeLaunchOptions({}).args, ["--allowlisted-extension-id=" + CAPTURE_EXTENSION_ID],
      "a launch with no arguments of its own carries the extension's alone");
  });
});
