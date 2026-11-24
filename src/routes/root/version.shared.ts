/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * version.shared.ts: The version routes' answers as they cross the wire, which the landing route sends and the page's version display reads.
 */
import type { Nullable } from "../../types/common.shared.ts";

/**
 * The fields the update check answers with beside the envelope's: the running version, the latest one the registry reported and whether it is newer.
 */
export interface VersionCheck {

  // The running version.
  readonly currentVersion: string;

  // The latest version the registry reported, or null when no check has recorded one.
  readonly latestVersion: Nullable<string>;

  // Whether the latest version is newer than the running one.
  readonly updateAvailable: boolean;
}

/**
 * The changelog's answer: the version whose changes it lists, those changes, and whether an update is available.
 */
export interface Changelog {

  // The version the changes belong to: the latest one when an update is available and its changelog was found, the running one otherwise.
  readonly displayVersion: string;

  // Each change of that version, or null when its changelog was not found.
  readonly items: Nullable<readonly string[]>;

  // Whether an update is available, which offers the upgrade.
  readonly updateAvailable: boolean;
}
