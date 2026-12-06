/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * detection.context.test.ts: Unit tests for the default DetectionContext adapter's command runner. The detection logic in detection.ts is covered against
 * DetectionContext literals, which replace this runner with a stub, so the probe's own spawn is read here: a command that prints the PATH it received answers
 * the running Node's folder first. The row sets this process's PATH for its own span to a folder no Node lives in, so the answer cannot hold the Node's folder
 * first unless the runner put it there, and restores the PATH after it.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { createDefaultDetectionContext } from "./detection.context.ts";
import path from "node:path";

describe("createDefaultDetectionContext - the command runner", () => {

  test("starts a probe with the running Node's folder first on its PATH and leaves this process's PATH as it was", (t) => {

    if(process.platform === "win32") {

      t.skip("The row prints the PATH through a POSIX shell, which the Windows shell has no equivalent of.");

      return;
    }

    const previous = process.env["PATH"];
    const stale = path.join(path.sep, "stale-node", "bin");

    process.env["PATH"] = stale;

    try {

      assert.equal(createDefaultDetectionContext().runCommand("echo \"$PATH\""), [ path.dirname(process.execPath), stale ].join(path.delimiter),
        "the probe's PATH opens with the running Node's folder, then holds this process's PATH");
      assert.equal(process.env["PATH"], stale, "and this process's own PATH is unchanged");
    } finally {

      if(previous === undefined) {

        Reflect.deleteProperty(process.env, "PATH");
      } else {

        process.env["PATH"] = previous;
      }
    }
  });
});
