/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * index.test.ts: The lifecycle rule for the capture module's entry, which no in-process row can observe: the server the extension connects to starts when a
 * launch asks for it and never at import, so a process that imports the entry, or a PrismCast module that reaches the capture module through it, and does
 * nothing else exits on its own. Each row imports one module in a child process and reads how the child ended.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

// The bound on a child that imports one module and does nothing else. It is many times what the largest of these graphs takes to load, so a child still running
// at the bound is held by something its imports opened rather than slow, and it sits under the runner's per-test timeout so the row reports the hold itself.
const IMPORT_EXIT_BOUND_MS = 10000;

const execFileAsync = promisify(execFile);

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

describe("the capture extension's server at import", () => {

  test("a process that imports the capture module's entry and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("./index.ts"), "exited", "importing capture/index.ts starts nothing that holds the process");
  });

  test("a process that imports the browser module and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("../browser/chrome/browserAdapter.ts"), "exited", "importing browser/chrome/browserAdapter.ts starts nothing that holds the process");
  });

  test("a process that imports the capture acquisition and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("../browser/window/tabCapture.ts"), "exited", "importing browser/window/tabCapture.ts starts nothing that holds the process");
  });

  test("a process that imports the preroll module and does nothing else exits on its own", async () => {

    assert.equal(await importAlone("../streaming/packaging/preroll.ts"), "exited", "importing streaming/packaging/preroll.ts starts nothing that holds the process");
  });
});
