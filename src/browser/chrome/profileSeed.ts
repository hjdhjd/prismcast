/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profileSeed.ts: The seed of the Chrome profile's preferences, written before Chrome reads them.
 */

import { LOG, formatError, isPlainObject } from "../../utils/index.ts";
import fs from "node:fs";
import path from "node:path";

/**
 * Returns the object stored under a key, replacing an absent or non-object value with a fresh object so the caller always has somewhere to write. Chrome's
 * Preferences file nests its settings several levels deep and a young profile has not written most of them yet, so a seed has to build the intermediate levels
 * as it descends. A value that is present but not an object cannot be merged into and cannot appear in a file Chrome itself wrote, so we replace it rather than
 * abandon the seed.
 * @param parent - The object holding the key.
 * @param key - The key whose object value is wanted.
 * @returns The object stored under the key, created if it was absent or unusable.
 */
function ensureObjectAt(parent: Record<string, unknown>, key: string): Record<string, unknown> {

  const existing = parent[key];

  if(isPlainObject(existing)) {

    return existing;
  }

  const created: Record<string, unknown> = {};

  parent[key] = created;

  return created;
}

// The key under the profile branch of Chrome's Preferences that records Chrome's one-time approval of saved-login requests, which Chrome requires before it
// answers a page's silent request for a saved login.
const SAVED_LOGIN_APPROVAL_KEY = "was_auto_sign_in_first_run_experience_shown";

// The permissions a Preferences file the seed creates is written with, readable and writable by its owner alone, as befits a person's browser profile.
const NEW_PREFERENCES_MODE = 0o600;

// The permission bits of a file's mode, which a renamed write carries from the Preferences file it replaces.
const PERMISSION_BITS = 0o777;

// The suffix of the temporary file a renamed write lands beside Preferences before it is renamed over it.
const PREFERENCES_TEMPORARY_SUFFIX = ".prismcast-seed";

/**
 * Replaces a Preferences file through a temporary file beside it and a rename, so Chrome never reads a file torn by a write that failed partway: the rename swaps
 * the whole file in at once. The temporary file takes the existing file's permissions, or owner-only ones for a file that does not exist yet, before it is
 * renamed into place, and a write that fails leaves no temporary file behind.
 * @param preferencesPath - The Preferences file to replace.
 * @param contents - The file's new contents.
 * @throws When the existing file cannot be read for its permissions, or the new file cannot be written or renamed into place.
 */
function replacePreferencesFile(preferencesPath: string, contents: string): void {

  const temporaryPath = preferencesPath + PREFERENCES_TEMPORARY_SUFFIX;

  let mode = NEW_PREFERENCES_MODE;

  try {

    mode = fs.statSync(preferencesPath).mode & PERMISSION_BITS;
  } catch(error: unknown) {

    if((error as NodeJS.ErrnoException).code !== "ENOENT") {

      throw error;
    }
  }

  try {

    /* A temporary file a killed process left behind is removed first, so the exclusive create below makes a fresh file that is never more open than the mode
     * asks. The process umask can narrow the mode a create applies, so the mode is then set outright, which carries an existing file's permissions over whole.
     */
    fs.rmSync(temporaryPath, { force: true });
    fs.writeFileSync(temporaryPath, contents, { encoding: "utf8", flag: "wx", mode });
    fs.chmodSync(temporaryPath, mode);
    fs.renameSync(temporaryPath, preferencesPath);
  } catch(error: unknown) {

    fs.rmSync(temporaryPath, { force: true });

    throw error;
  }
}

/**
 * Seeds the Chrome profile's preferences before Chrome reads them: extension developer mode, which the capture extension needs, and Chrome's one-time approval of
 * saved-login requests, on or off as asked. Chrome loads an unpacked extension only when the profile has extension developer mode enabled, and PrismCast's capture
 * extension is loaded unpacked...without the flag the extension never registers and the capture probe fails the launch gate, so every seed sets it whatever it
 * is asked about the approval. The approval is set while automatic login is in effect for a service whose automatic login asks Chrome for its saved login, so a
 * change to an automatic login switch or to the service list can move it. Otherwise it is removed, an approval a person gave through Chrome's own prompt included,
 * so no page can ask Chrome for a saved login without a prompt while nothing needs it. We write the preferences into the profile ourselves rather than asking the
 * user to find these settings in Chrome, and we merge them into whatever the file already holds so every other profile setting survives. Chrome merges a
 * Preferences file it finds on startup, so a file carrying only these preferences is a valid starting point for a profile that has never been launched.
 *
 * A file that already holds each preference as asked is left alone, so the steady state writes nothing and the file stays byte for byte as Chrome wrote it.
 * Any other seed writes through replacePreferencesFile, whose rename never leaves Chrome a torn file that would cost the next launch its capture extension.
 *
 * Nothing here is allowed to break a launch. A profile we cannot read or cannot write earns one warning and the launch proceeds without the seed: Chrome rewrites
 * a Preferences file it cannot parse, so the next launch seeds the replacement.
 *
 * @param profileDir - The Chrome user data directory holding the profile.
 * @param approval - Whether the profile is to hold Chrome's saved-login approval.
 * @returns Whether the preferences as the seed leaves them hold the approval: the asked value after a write or a skip, the value it read when the write failed,
 *   and false when it could not read the file.
 */
export function seedProfilePreferences(profileDir: string, approval: boolean): boolean {

  const profileDefaultDir = path.join(profileDir, "Default");
  const preferencesPath = path.join(profileDefaultDir, "Preferences");

  let preferences: Record<string, unknown> = {};

  try {

    const parsed: unknown = JSON.parse(fs.readFileSync(preferencesPath, "utf8"));

    // A Preferences file that parses to anything other than an object is one we have no way to merge into, so we leave it alone and let Chrome regenerate it.
    if(!isPlainObject(parsed)) {

      LOG.warn("The Chrome profile preferences at %s are not a JSON object, so they were not seeded.", preferencesPath);

      return false;
    }

    preferences = parsed;
  } catch(error: unknown) {

    // A missing file is the fresh-profile case and seeds a new file below. Any other failure - unparseable JSON, a permissions problem, a file held open by
    // another process - earns one warning and no write.
    if((error as NodeJS.ErrnoException).code !== "ENOENT") {

      LOG.warn("Unable to load the Chrome profile preferences at %s, so they were not seeded: %s.", preferencesPath, formatError(error));

      return false;
    }
  }

  const uiPreferences = ensureObjectAt(ensureObjectAt(preferences, "extensions"), "ui");

  // The profile branch is read without building it, because a seed that removes the approval from a profile holding none has nothing to write there.
  const profileBranch = preferences["profile"];
  const profilePreferences = isPlainObject(profileBranch) ? profileBranch : null;
  const recorded = (profilePreferences !== null) && Object.hasOwn(profilePreferences, SAVED_LOGIN_APPROVAL_KEY);
  const held = profilePreferences?.[SAVED_LOGIN_APPROVAL_KEY] === true;

  // Each preference already reads as asked, so there is nothing to write. Rewriting the file on every launch would churn a file Chrome reads at startup for no gain.
  if((uiPreferences["developer_mode"] === true) && (approval ? held : !recorded)) {

    return approval;
  }

  uiPreferences["developer_mode"] = true;

  if(approval) {

    ensureObjectAt(preferences, "profile")[SAVED_LOGIN_APPROVAL_KEY] = true;
  } else if(profilePreferences) {

    Reflect.deleteProperty(profilePreferences, SAVED_LOGIN_APPROVAL_KEY);
  }

  try {

    // The Default directory does not exist on a profile Chrome has never launched, so the seed creates it before writing the file Chrome merges on its first run.
    fs.mkdirSync(profileDefaultDir, { recursive: true });
    replacePreferencesFile(preferencesPath, JSON.stringify(preferences) + "\n");

    LOG.debug("browser:lifecycle", "Seeded the Chrome profile preferences at %s, with the saved-login approval %s.", preferencesPath, approval ? "on" : "off");

    return approval;
  } catch(error: unknown) {

    LOG.warn("Unable to write the Chrome profile preferences at %s, so they were not seeded: %s.", preferencesPath, formatError(error));

    return held;
  }
}
