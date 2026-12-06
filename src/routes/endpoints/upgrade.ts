/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade.ts: Upgrade endpoints for PrismCast web UI.
 */

import type { Express, Request, Response } from "express";
import { LOG, fetchLatestVersion, getPackageVersion, isRunningAsService, isVersionLessThan, normalizeVersion } from "../../utils/index.ts";
import type { UpgradeInfo, UpgradeOutcome } from "./upgrade.shared.ts";
import { markUpgradeRestartOwed, readOwedUpgrade } from "../root/overview/overviewFacts.ts";
import { sendConflictError, sendErrorResponse, sendSuccess, sendValidationError } from "../config/http/envelope.ts";
import type { InstallInfo } from "../../upgrade/detection.ts";
import type { ResponseExitDeps } from "../http/responseExit.ts";
import { UPGRADE_INSTALLED_SENTENCE } from "../root/overview/overview.shared.ts";
import type { UpgradeStep } from "../../upgrade/lifecycle.ts";
import { createDefaultLifecycleContext } from "../../upgrade/lifecycle.context.ts";
import { detectInstallMethod } from "../../upgrade/detection.ts";
import { performUpgrade } from "../../upgrade/lifecycle.ts";
import { scheduleExitAfterResponse } from "../http/responseExit.ts";

/* These endpoints provide upgrade information and execution for the web UI. GET /upgrade/info returns the current install method and version status; POST /upgrade
 * dispatches the upgrade to the platform-aware upgrade lifecycle and answers with what happened, one install of PrismCast at a time: it refuses while an
 * earlier upgrade waits on its restart, and while an install it dispatched still runs.
 *
 * The route declares WHAT was asked for - an upgrade, over HTTP - and the lifecycle port (upgrade/lifecycle.ts) owns HOW that happens on each OS. POSIX runs the
 * package manager in this process and waits; Windows spawns a detached helper and hands the job to it, because npm cannot rename an install directory that a
 * running node.exe still holds open. Reusing the port is what keeps that platform knowledge in one place rather than duplicated between the CLI and here.
 */

// The deadline on an upgrade command the web UI runs in this process. It bounds a slow package install so a stalled download is killed and surfaced as a failed
// upgrade rather than holding the request open with no end in sight. The CLI runs unbounded instead, because a user is watching the terminal and can interrupt.
const UPGRADE_COMMAND_TIMEOUT_MS = 120000;

/**
 * UpgradeDeps is the boundary the upgrade handlers act through: install detection, the platform-aware upgrade dispatch, the service-mode probe, the
 * post-upgrade shutdown, and the mark of a restart owed with its read. It is injected as a default parameter so a test can drive every branch - each
 * UpgradeStep kind and the failed-command path - through the real handler on a real Express server without running a package install or exiting the process,
 * while production wires the real adapters through defaultUpgradeDeps. This mirrors the HealthDeps pattern in health.ts: a typed interface, a module-const
 * default, and a defaulted parameter.
 */
export interface UpgradeDeps {

  // Detects the install method, and with it whether an in-place upgrade is possible at all.
  readonly detect: typeof detectInstallMethod;

  // Whether the process runs under a service manager (launchd, systemd, Windows Task Scheduler). The in-process success branch exits only when it does, so the
  // service manager brings PrismCast back up on the new version; a manual install stays up on the old one until the user restarts it.
  readonly isRunningAsService: typeof isRunningAsService;

  // Marks this server as owing a restart, which the Overview names and the bar's Restart needed chip shows, once an upgrade it cannot restart into by itself has
  // installed the new release.
  readonly noteRestartOwed: () => void;

  // Performs the upgrade for one InstallInfo by dispatching to the platform-appropriate lifecycle strategy. The route holds this reference rather than building
  // a lifecycle context itself, so construction stays at the adapter and the route never learns which platform does what.
  readonly performUpgrade: (info: InstallInfo) => Promise<UpgradeStep>;

  // Reads the upgrade that left this server owing a restart, null while none has, over which the route refuses a second upgrade until the restart.
  readonly readOwedUpgrade: typeof readOwedUpgrade;

  // Shuts PrismCast down once the response has had time to flush. The Windows handoff helper is waiting on this exit to release the file locks npm must rename
  // through, and the POSIX service path uses it to hand the restart to the service manager. The optional ports exist for a test to hand the scheduled exit a
  // recording sequence, and the handlers pass none.
  readonly scheduleShutdown: (deps?: ResponseExitDeps) => void;
}

/**
 * Schedules the post-upgrade shutdown through the exit a restart or an upgrade response schedules, which waits for the response to reach the client and then
 * runs the exit sequence, the same drain a service stop runs, with the active streams' resume state saved before they are terminated. Every outcome that reaches
 * here has something waiting on this exit - a service manager to restart PrismCast on the new version, or the Windows helper to take the file locks - which is
 * why that sequence reaches its exit whatever any of its steps does, a browser close that fails among them.
 *
 * Exported for unit-test coverage of the message it composes, which production reaches only through the shutdown defaultUpgradeDeps wires after an upgrade.
 * @param deps - The scheduled exit's ports, optional so a test can hand in a recording sequence and read the message composed here; production never passes
 * them, so the scheduled exit's own defaults apply.
 */
export function scheduleShutdownAfterUpgrade(deps?: ResponseExitDeps): void {

  // The upgrade asks for no relaunch. A Windows upgrade always takes the handoff, whose own helper stops, installs and starts the task, and a second helper
  // would race it; a POSIX upgrade comes back through its service manager.
  scheduleExitAfterResponse({ message: "Exiting to complete the upgrade.", relaunch: false }, deps);
}

// The production collaborators, exported so a test reads their wiring by identity, as app.ts exports its boot dependencies.
export const defaultUpgradeDeps: UpgradeDeps = {

  detect: detectInstallMethod,
  isRunningAsService,
  noteRestartOwed: markUpgradeRestartOwed,
  performUpgrade: async (info: InstallInfo): Promise<UpgradeStep> => performUpgrade(createDefaultLifecycleContext({ commandTimeoutMs:
    UPGRADE_COMMAND_TIMEOUT_MS }), info),
  readOwedUpgrade,
  scheduleShutdown: scheduleShutdownAfterUpgrade
};

/**
 * Configures upgrade-related HTTP endpoints.
 * @param app - The Express application.
 * @param deps - The detection, dispatch, service-probe, shutdown and owed-restart boundary; defaults to defaultUpgradeDeps, injectable so a test can drive every
 *   branch.
 */
export function setupUpgradeEndpoint(app: Express, deps: UpgradeDeps = defaultUpgradeDeps): void {

  /* Whether an install this route dispatched still runs, so a second press, a What's new left open across the first or a direct request starts no install beside
   * it. It is set ahead of the dispatch and lifted only where the install answers no success, a dispatch that throws among them: after a success the process
   * exits or the owed restart stands, which the route refuses on first.
   */
  let installing = false;

  // GET /upgrade/info - Returns installation method, version information, and whether the installation is upgradeable.
  app.get("/upgrade/info", async (_req: Request, res: Response): Promise<void> => {

    try {

      const info = deps.detect();
      const currentVersion = normalizeVersion(getPackageVersion());
      const latestVersion = await fetchLatestVersion();
      const updateAvailable = (latestVersion !== null) && isVersionLessThan(currentVersion, latestVersion);

      res.json({

        currentVersion,
        latestVersion,
        method: info.method,
        updateAvailable,
        upgradeCommand: info.upgradeCommand,
        upgradeable: info.upgradeable
      } satisfies UpgradeInfo);
    } catch(error) {

      sendErrorResponse(res, error, "get upgrade info");
    }
  });

  // POST /upgrade - Executes the upgrade for the detected installation method by dispatching to the platform-aware upgrade lifecycle. The returned UpgradeStep
  // says whether the upgrade ran here or was handed to a detached helper, and each variant gets its own answer and shutdown behavior. An upgrade waiting on its
  // restart refuses with Needs attention's own sentence ahead of an install still running, so a press after an install that finished says what it left.
  app.post("/upgrade", async (_req: Request, res: Response): Promise<void> => {

    try {

      const info = deps.detect();

      if(!info.upgradeable) {

        sendValidationError(res, "This installation method does not support in-place upgrades.");

        return;
      }

      if(deps.readOwedUpgrade() !== null) {

        sendConflictError(res, UPGRADE_INSTALLED_SENTENCE);

        return;
      }

      if(installing) {

        sendConflictError(res, "An upgrade is already running.");

        return;
      }

      LOG.info("Executing upgrade via web UI: %s.", info.upgradeCommand);

      installing = true;

      let step: UpgradeStep;

      try {

        step = await deps.performUpgrade(info);
      } catch(error) {

        installing = false;

        throw error;
      }

      if(step.kind === "handed-off") {

        /* A detached helper owns the upgrade now and is waiting on this process to exit so the file locks on the install directory release. We exit
         * unconditionally for this outcome, service or not, because the helper cannot start until we are gone.
         *
         * The restart promise is deliberately two-clause. The helper restarts a registered service task itself, but a non-service install stays down until the
         * user starts it again, and we cannot tell which case applies without probing Task Scheduler on every upgrade. willRestart is reported false for the
         * same reason: the client polls for the server to come back when it is true, and this upgrade takes far longer than that poll is willing to wait.
         */
        sendSuccess(res, { data: { logPath: step.logPath, willRestart: false } satisfies UpgradeOutcome, message: "The upgrade is running in the background. " +
          "If PrismCast is registered as a Windows service, it will restart when the upgrade completes; otherwise, restart PrismCast manually." });

        deps.scheduleShutdown();

        return;
      }

      // The command ran and failed. We answer on the same envelope and status a thrown failure produces, so the web UI's error path sees no difference between
      // an upgrade that failed and one that could not be attempted.
      if(!step.success) {

        installing = false;
        sendErrorResponse(res, new Error("the upgrade command reported a failure; the package manager's output is in the PrismCast log"), "upgrade");

        return;
      }

      const willRestart = deps.isRunningAsService();

      sendSuccess(res, { data: { willRestart } satisfies UpgradeOutcome, message: "Upgrade complete." });

      // A service-managed process comes back on the new version once we exit, so we exit after the response has flushed. A manual install keeps running the old
      // version until the user restarts it, which is what the response tells them and what the server holds as an owed restart until then.
      if(willRestart) {

        deps.scheduleShutdown();
      } else {

        deps.noteRestartOwed();
      }
    } catch(error) {

      sendErrorResponse(res, error, "upgrade");
    }
  });
}
