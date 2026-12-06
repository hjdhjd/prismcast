/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * upgrade.shared.ts: The upgrade routes' answers as they cross the wire, which the upgrade routes send and the page's upgrade reads.
 */

import type { Nullable } from "../../types/common.shared.ts";

/**
 * The upgrade information's answer: the running and latest versions, how PrismCast was installed, and whether that installation upgrades in place.
 */
export interface UpgradeInfo {

  // The running version.
  readonly currentVersion: string;

  // The latest version the registry reported, or null when the registry could not be read.
  readonly latestVersion: Nullable<string>;

  // How PrismCast was installed, "docker" among the methods, which upgrade by pulling a new image.
  readonly method: string;

  // Whether the latest version is newer than the running one.
  readonly updateAvailable: boolean;

  // The command that upgrades this installation, which a user runs by hand where it cannot upgrade in place.
  readonly upgradeCommand: string;

  // Whether this installation upgrades in place.
  readonly upgradeable: boolean;
}

/**
 * The fields an upgrade answers with beside the envelope's: whether the server restarts by itself, and the log of the helper an upgrade handed off to.
 */
export interface UpgradeOutcome {

  // The log file of the detached helper still running the upgrade, present only when the upgrade was handed off to one.
  readonly logPath?: string;

  // Whether the server restarts by itself once the upgrade is done, which the page then waits for.
  readonly willRestart: boolean;
}
