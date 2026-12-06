/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * healthFile.helpers.ts: Test-only helpers that establish the health store on a caller-supplied clock and read health.json back. Co-located with healthFile.ts, whose
 * loadHealthState is the store's one establishment point - it hydrates the maps, sets the clock every stamp and expiry test reads, and builds the registry the flush
 * debounce arms on.
 *
 * This is the establishment a test uses when it holds no data directory of its own. A suite that skipped it would leave the store on the system clock, so its
 * marks would stamp real epochs and its debounce would arm a real two-second timer that outlives the row - which is why such suites reach for a global timer
 * mock instead. Handing the load a TestClock removes the reason for that mock: the stamps are the clock's, the debounce is on virtual time, and nothing the
 * row arms can survive it.
 *
 * The temporary directory exists because the debounce writes health.json when it fires; a store pointed at a missing data directory would fail that write
 * rather than exercise it. Disposal flushes before it removes the directory, and the flush awaits the module's own pending write before it writes anything left
 * unpersisted, so every write the row made has landed before the directory it targets disappears.
 */

import { CURRENT_HEALTH_SCHEMA_VERSION, FLUSH_DELAY, flushHealthStateNow, loadHealthState } from "./healthFile.ts";
import { getHealthFilePath, initializeDataDir } from "../../paths.ts";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import type { Clock } from "homebridge-plugin-utils";
import { TMPDIR_PREFIX } from "../../../testing.helpers.ts";
import os from "node:os";
import path from "node:path";

/**
 * Puts the health store on the supplied clock, backed by a fresh temporary data directory, and answers the disposal that tears both down.
 * @param clock - The clock the store's stamps, expiry tests, and flush debounce run on for the lifetime of this establishment.
 * @returns A dispose function that clears any pending debounce, drains the module's own pending write, and removes the temporary directory.
 */
export async function useHealthStoreOnClock(clock: Clock): Promise<() => Promise<void>> {

  const dir = await mkdtemp(path.join(os.tmpdir(), TMPDIR_PREFIX));

  initializeDataDir(dir);

  await loadHealthState(null, clock);

  return async (): Promise<void> => {

    await flushHealthStateNow();
    await rm(dir, { force: true, recursive: true });
  };
}

// The module's write debounce. The rows that drive a flush advance by exactly this window.
export const FLUSH_DELAY_MS = FLUSH_DELAY;

// The schema version healthFile.ts writes. A row writing a file at this version reads it with no migration run.
export const CURRENT_SCHEMA_VERSION = CURRENT_HEALTH_SCHEMA_VERSION;

// The maps of health.json a row reads back: each sign-in record's entry and each site's, and each source's.
export interface WrittenHealth {

  signIns: Record<string, { attempt?: unknown; state?: unknown }>;
  sites: Record<string, { state?: unknown }>;
  sources: Record<string, unknown>;
}

/**
 * Reads health.json as the file stands, with no flush of its own.
 * @returns The file's maps.
 */
export async function readWritten(): Promise<WrittenHealth> {

  return JSON.parse(await readFile(getHealthFilePath(), "utf8")) as WrittenHealth;
}

/**
 * Lands every write made so far with an immediate flush and reads the entry health.json holds for a source.
 * @param source - The source whose persisted entry to read.
 * @returns The persisted entry, or undefined when the file holds none for the source.
 */
export async function persistedSource(source: string): Promise<unknown> {

  await flushHealthStateNow();

  const written = JSON.parse(await readFile(getHealthFilePath(), "utf8")) as { sources: Record<string, unknown> };

  return written.sources[source];
}
