/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * instanceSlot.ts: The server instance slot a PrismCast process claims at startup and releases on its way out.
 */

import { claim, getPackageVersion, release } from "./utils/index.ts";
import { getServerPidFilePath } from "./config/paths.ts";

/* PrismCast instance guard. Only one server instance should run at a time - a second instance would launch a competing Chrome process, bind to the same port,
 * and corrupt shared state. The guard delegates to the runtime-identity primitive in utils/process/runtimeIdentity.ts, which composes PID liveness, the current boot
 * session ID, the writer's command-line fingerprint and the holder's command line to classify the on-disk identity file. Stale records from reboots, container
 * restarts, crashes, and ungraceful shutdowns are recovered transparently: the next claim() overwrites them. A held-live record naming neither this process
 * nor its parent (same boot, alive PID, and nothing showing that PID to be another program) is the only state that rejects a startup.
 *
 * Ownership is verified structurally inside release(): the function reads the on-disk record and only removes the file when its PID matches this process's
 * PID. The file content is itself the source of truth, so a rejected duplicate startup's exit handler cannot accidentally delete the legitimate holder's file.
 */

/**
 * Claims the server instance slot for this process. On success, the identity file at getServerPidFilePath() now holds our PID and boot session ID; subsequent
 * starts of PrismCast will recover the file as stale on the next reboot/crash. On failure, a live instance already holds the slot - we surface a precise
 * diagnostic (PID + version + start time of the holder) and exit.
 */
export function claimInstanceSlot(): void {

  const result = claim(getServerPidFilePath(), { version: getPackageVersion() });

  if(result.ok) {

    return;
  }

  const conflict = result.conflict;

  // eslint-disable-next-line no-console
  console.error("Error: another PrismCast instance is already running (PID " + String(conflict.pid) + ", version " + conflict.version + ", started " +
    conflict.startedAt + "). Stop it before starting a new one.");

  process.exit(1);
}

/**
 * Releases the server instance slot if this process owns it. Called by the exit sequence and from the process exit handler. The ownership check is structural
 * (release() reads the on-disk record and refuses to remove a file belonging to a different PID), so a rejected-duplicate startup whose exit handler runs this
 * function will correctly leave the legitimate holder's file in place. Tolerates an unresolved data directory: a startup that fails before initializeDataDir()
 * runs still reaches the exit handler, and a slot we never claimed has nothing to release.
 */
export function releaseInstanceSlot(): void {

  try {

    release(getServerPidFilePath());
  } catch {

    // The data directory may not have been initialized when this runs (early-startup failure paths). Without a resolvable path there is no slot to release; the
    // legitimate holder's file, if any, is in the configured data directory which we cannot address - so we never could have touched it. Silent no-op is safe.
  }
}
