/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * detection.context.ts: The default adapter that produces a DetectionContext from real runtime I/O. The detection logic in detection.ts is a pure function over
 * a DetectionContext; this file is the only place in the detection layer that reads import.meta.url, calls execSync, or touches the filesystem (lifecycle.context.ts
 * separately owns the spawn that runs the upgrade command itself). detection.test.ts drives the strategies through DetectionContext
 * literals, and detection.context.test.ts covers this adapter.
 *
 * The path coming out of import.meta.url is the one place where platform-specific filesystem encoding (forward slash on POSIX, backslash on Windows) enters the
 * system. We wrap it in a PathHandle right here at the boundary so the strategies never see a raw string, which makes the cross-platform path-encoding class of
 * bugs structurally inexpressible at the strategy layer. createPathHandle defaults its platform to process.platform, so production is automatic and tests can
 * still construct platform-specific handles directly when they need to.
 */

import { getNodeFirstEnvironment, isRunningInContainer } from "../utils/platform.ts";
import type { DetectionContext } from "./detection.ts";
import { createPathHandle } from "./pathHandle.ts";
import { execSync } from "node:child_process";
import { existsSync } from "node:fs";
import url from "node:url";

/**
 * Builds the default DetectionContext from real runtime I/O.
 * @returns A DetectionContext populated from the live process.
 */
export function createDefaultDetectionContext(): DetectionContext {

  return {

    currentFile: createPathHandle(url.fileURLToPath(import.meta.url)),
    fileExists: existsSync,
    isContainer: isRunningInContainer(),
    runCommand: (cmd: string): string | null => {

      try {

        // We cap each detection probe at five seconds so that a hung command (for example, a stalled "npm prefix -g") cannot stall install-method detection. A
        // probe that exceeds the ceiling throws, which we treat the same as any other failure by returning null below. The probe starts with the running Node's
        // folder first on its PATH, so "npm prefix -g" reports the global prefix of this Node's own npm.
        return execSync(cmd, { encoding: "utf-8", env: getNodeFirstEnvironment(), timeout: 5000 }).trim();
      } catch {

        return null;
      }
    }
  };
}
