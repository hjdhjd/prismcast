/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * version.shared.ts: The version routes' answers as they cross the wire, which the landing route sends and the page's version display reads.
 */

import type { Nullable } from "../../types/common.shared.ts";

/**
 * The fields the update check answers with beside the envelope's: the running version, the latest one the registry reported, whether it is newer and whether an
 * upgrade from the page waits on its restart.
 */
export interface VersionCheck {

  // The running version.
  readonly currentVersion: string;

  // The latest version the registry reported, or null when no check has recorded one.
  readonly latestVersion: Nullable<string>;

  // Whether an update is on offer: the latest version is newer than the running one, and no upgrade from the page has left a restart owed.
  readonly updateAvailable: boolean;

  // Whether an upgrade from the page installed a release this server owes a restart to run, which the page's Check says in place of up to date.
  readonly upgradeRestartOwed: boolean;
}

/**
 * The changelog's answer: the version whose changes it lists, those changes, and whether an update is available.
 */
export interface Changelog {

  // The version the changes belong to, each where its changelog was found: the release an upgrade from the page installed while its restart is owed, the latest
  // one while an update is on offer, and the running one otherwise.
  readonly displayVersion: string;

  // Each change of that version, or null when its changelog was not found.
  readonly items: Nullable<readonly string[]>;

  // Whether an update is on offer, as the update check's answer reads it, which offers the upgrade.
  readonly updateAvailable: boolean;
}
