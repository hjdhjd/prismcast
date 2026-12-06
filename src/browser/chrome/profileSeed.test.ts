/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * profileSeed.test.ts: Unit tests for browser/chrome/profileSeed.ts:
 *
 *   - seedProfilePreferences (the profile Preferences merge that enables Chrome's extension developer mode and sets or removes its saved-login approval through
 *     a renamed write)
 */

import { after, before, describe, test } from "node:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { LOG } from "../../utils/index.ts";
import assert from "node:assert/strict";
import { initializeDataDir } from "../../config/paths.ts";
import os from "node:os";
import path from "node:path";
import { seedProfilePreferences } from "./profileSeed.ts";
import { withTempDir } from "../../testing.helpers.ts";

/* Each row builds its profile directory under a temp directory, the file's own, which initializeDataDir also points at, or one withTempDir makes, so no row can reach the
 * home data directory. We create a temp directory once for the whole file, point initializeDataDir at it, and clean it up after every test has run. The path is unique
 * per test file via mkdtemp's random suffix.
 */
const tempDataDir = mkdtempSync(path.join(os.tmpdir(), "prismcast-browser-index-test-"));

before(() => {

  initializeDataDir(tempDataDir);
});

// The runner's own hook removes the temp directory once every test in the file has run, so no run leaves it behind.
after(() => {

  rmSync(tempDataDir, { force: true, recursive: true });
});

describe("seedProfilePreferences", () => {

  test("creates the Default directory and a seeded Preferences file on a profile Chrome has never launched", async () => {

    // The fresh-install case: no Default directory, no Preferences file. The seed has to create both, because Chrome reads the profile before it writes one and
    // an unpacked extension is refused without the flag already in place.
    await withTempDir(async (dir) => {

      const profileDir = path.join(dir, "chromedata");

      seedProfilePreferences(profileDir, false);

      const preferencesPath = path.join(profileDir, "Default", "Preferences");

      assert.equal(existsSync(preferencesPath), true, "the seed created the Preferences file");

      const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } } };

      assert.equal(written.extensions.ui.developer_mode, true);
    });
  });

  test("preserves every existing preference when it seeds the flag", () => {

    // The upgrade case: a profile that has been in use carries the user's whole Chrome configuration, including an extensions branch of its own. Losing any of
    // it would silently reset the user's browser, so the seed merges rather than replaces.
    const profileDir = path.join(tempDataDir, "merge-profile");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(path.join(profileDir, "Default", "Preferences"), JSON.stringify({

      extensions: { settings: { abcdef: { state: 1 } }, ui: { "other_flag": 7 } },
      profile: { name: "Person 1" }
    }));

    seedProfilePreferences(profileDir, false);

    const written = JSON.parse(readFileSync(path.join(profileDir, "Default", "Preferences"), "utf8")) as {
      extensions: { settings: { abcdef: { state: number } }; ui: { developer_mode: boolean; other_flag: number } };
      profile: { name: string };
    };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded");
    assert.equal(written.extensions.ui.other_flag, 7, "sibling keys inside extensions.ui survive");
    assert.equal(written.extensions.settings.abcdef.state, 1, "sibling branches inside extensions survive");
    assert.equal(written.profile.name, "Person 1", "unrelated top-level branches survive");
  });

  test("does not rewrite the file when the flag is already set", () => {

    // Every launch calls the seed, so the steady state has to cost nothing. We write the file in a shape JSON.stringify would never reproduce (indented, with a
    // key order the seed does not preserve) and assert the bytes come back identical - a rewrite of any kind would normalize them.
    const profileDir = path.join(tempDataDir, "already-seeded-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");
    const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } } }, null, 2);

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, original);

    assert.equal(seedProfilePreferences(profileDir, false), false, "a profile asked for no approval holds none");
    assert.equal(readFileSync(preferencesPath, "utf8"), original, "an already-seeded profile is left byte-identical");
  });

  test("warns and leaves the file alone when the Preferences file is not parseable", (t) => {

    // A truncated or corrupt Preferences file must never take a launch down with it. Chrome regenerates a file it cannot parse, so the right response is one
    // warning and no write...the next launch seeds the replacement.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "corrupt-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "{ this is not json");

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    assert.equal(readFileSync(preferencesPath, "utf8"), "{ this is not json", "the unparseable file is left untouched");
    assert.equal(warn.mock.callCount(), 1, "exactly one warning is emitted");
  });

  test("warns and leaves the file alone when the Preferences file parses to something other than an object", (t) => {

    // JSON.parse happily returns null, a number, or an array for a file that is valid JSON but not a settings object. Merging into any of those is impossible,
    // so the seed treats them the same way it treats corruption.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "array-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "[]");

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    assert.equal(readFileSync(preferencesPath, "utf8"), "[]", "the unusable file is left untouched");
    assert.equal(warn.mock.callCount(), 1, "exactly one warning is emitted");
  });

  test("replaces a non-object extensions branch rather than abandoning the seed", () => {

    // Defensive: a Preferences file whose extensions key holds a scalar cannot be descended into. Chrome never writes such a file, but the seed still has to
    // reach its target rather than throw on a property assignment against a primitive.
    const profileDir = path.join(tempDataDir, "scalar-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: "unexpected", profile: { name: "Person 1" } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } }; profile: { name: string } };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt extensions branch");
    assert.equal(written.profile.name, "Person 1", "unrelated branches still survive");
  });

  test("replaces an array extensions branch rather than descending into it", () => {

    // An array is an object to typeof, so a test that stopped there would hand the seed an array to write a named key into, a key JSON.stringify then drops.
    // The branch is rebuilt as an object instead.
    const profileDir = path.join(tempDataDir, "array-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: [], profile: { name: "Person 1" } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as { extensions: { ui: { developer_mode: boolean } }; profile: { name: string } };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt extensions branch");
    assert.equal(written.profile.name, "Person 1", "unrelated branches still survive");
  });

  test("replaces a null ui branch one level down while keeping its siblings", () => {

    // A null is an object to typeof as well, and this one sits at the second level, so the row covers the descent into extensions.ui as well as the top level.
    const profileDir = path.join(tempDataDir, "null-branch-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { settings: { abcdef: { state: 1 } }, ui: null } }));

    assert.doesNotThrow(() => seedProfilePreferences(profileDir, false));

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as {
      extensions: { settings: { abcdef: { state: number } }; ui: { developer_mode: boolean } };
    };

    assert.equal(written.extensions.ui.developer_mode, true, "the flag was seeded into a rebuilt ui branch");
    assert.equal(written.extensions.settings.abcdef.state, 1, "the sibling branch inside extensions survives");
  });

  /* The rows below read Chrome's saved-login approval, which the seed sets while a service that asks Chrome has automatic login on and removes otherwise. Each
   * reads the answer the seed gives, which is whether the preferences as it leaves them hold the approval, beside the file itself.
   */

  // The preferences these rows read back: developer mode, and the approval as the profile branch records it beside the branch's other keys.
  interface ApprovalPreferences {

    extensions: { ui: { developer_mode: boolean } };
    profile?: { name?: string; was_auto_sign_in_first_run_experience_shown?: boolean };
  }

  // The permission bits of a file's mode.
  const modeOf = (filePath: string): number => statSync(filePath).mode & 0o777;

  test("seeds the approval into a profile Chrome has never launched, in a new file only its owner can read, leaving nothing beside it", async () => {

    await withTempDir(async (dir) => {

      const profileDir = path.join(dir, "chromedata");
      const preferencesPath = path.join(profileDir, "Default", "Preferences");

      assert.equal(seedProfilePreferences(profileDir, true), true, "the seed answers that the profile holds the approval");

      const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

      assert.equal(written.extensions.ui.developer_mode, true, "developer mode is seeded beside it");
      assert.equal(written.profile?.was_auto_sign_in_first_run_experience_shown, true, "the approval is seeded");
      assert.equal(modeOf(preferencesPath), 0o600, "a new file is written for its owner alone");
      assert.deepEqual(readdirSync(path.dirname(preferencesPath)), ["Preferences"], "the renamed write leaves no temporary file behind");
    });
  });

  test("adds the approval to a seeded profile and removes it again, keeping every other preference in the profile branch", () => {

    const profileDir = path.join(tempDataDir, "approval-toggle-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { name: "Person 1" } }));

    assert.equal(seedProfilePreferences(profileDir, true), true, "a profile asked for the approval holds it");

    const added = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.equal(added.profile?.was_auto_sign_in_first_run_experience_shown, true, "the approval was added though developer mode needed nothing");
    assert.equal(added.profile.name, "Person 1", "the profile branch keeps its other keys");

    assert.equal(seedProfilePreferences(profileDir, false), false, "and once asked for none, it holds none");

    const removed = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.ok(removed.profile, "the profile branch stays");
    assert.equal(Object.hasOwn(removed.profile, "was_auto_sign_in_first_run_experience_shown"), false, "the approval was removed");
    assert.equal(removed.profile.name, "Person 1", "and the branch's other keys survive its removal");
    assert.equal(removed.extensions.ui.developer_mode, true, "while developer mode stays seeded");
  });

  test("removes an approval a person gave, even one Chrome recorded as false, since only a missing key reads as no approval", () => {

    const profileDir = path.join(tempDataDir, "approval-false-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": false } }));

    assert.equal(seedProfilePreferences(profileDir, false), false);

    const written = JSON.parse(readFileSync(preferencesPath, "utf8")) as ApprovalPreferences;

    assert.equal(Object.hasOwn(written.profile ?? {}, "was_auto_sign_in_first_run_experience_shown"), false, "the recorded key was removed");
  });

  test("does not rewrite the file when developer mode and the approval are already in place", () => {

    // The second steady state: a profile seeded while a service asks Chrome. The file is indented, a shape JSON.stringify as the seed calls it never produces,
    // so any rewrite would show in its bytes.
    const profileDir = path.join(tempDataDir, "approval-seeded-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");
    const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": true } }, null, 2);

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, original);

    assert.equal(seedProfilePreferences(profileDir, true), true, "a profile asked for the approval it already holds still holds it");
    assert.equal(readFileSync(preferencesPath, "utf8"), original, "an already-seeded profile is left byte-identical");
  });

  test("keeps an existing file's permissions across the renamed write", () => {

    const profileDir = path.join(tempDataDir, "permissions-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, JSON.stringify({ profile: { name: "Person 1" } }));
    chmodSync(preferencesPath, 0o640);

    assert.equal(seedProfilePreferences(profileDir, true), true);
    assert.equal(modeOf(preferencesPath), 0o640, "the replacement takes the permissions of the file it replaced");
    assert.deepEqual(readdirSync(path.dirname(preferencesPath)), ["Preferences"], "and leaves no temporary file behind");
  });

  test("answers what the file held when the write fails, with one warning and the file as it was", (t) => {

    // A Default directory the process cannot write to refuses the temporary file, so the seed's write fails before anything reaches the file Chrome reads.
    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const cases = [
      { approval: false, label: "a profile that held the approval still holds it when its removal fails", recorded: true },
      { approval: true, label: "a profile that held none still holds none when the approval's write fails", recorded: false }
    ];

    for(const [ index, { approval, label, recorded } ] of cases.entries()) {

      const profileDir = path.join(tempDataDir, "unwritable-profile-" + String(index));
      const defaultDir = path.join(profileDir, "Default");
      const preferencesPath = path.join(defaultDir, "Preferences");
      const original = JSON.stringify({ extensions: { ui: { "developer_mode": true } }, profile: { "was_auto_sign_in_first_run_experience_shown": recorded } });

      mkdirSync(defaultDir, { recursive: true });
      writeFileSync(preferencesPath, original);
      chmodSync(defaultDir, 0o500);

      try {

        assert.equal(seedProfilePreferences(profileDir, approval), recorded, label);
        assert.equal(readFileSync(preferencesPath, "utf8"), original, "the file is left as it was");
      } finally {

        chmodSync(defaultDir, 0o700);
      }
    }

    assert.equal(warn.mock.callCount(), cases.length, "each failed write warns once");
  });

  test("answers false when it cannot read the file, whatever it was asked", (t) => {

    const warn = t.mock.method(LOG, "warn", () => { /* Captured via the mock. */ });
    const profileDir = path.join(tempDataDir, "unreadable-approval-profile");
    const preferencesPath = path.join(profileDir, "Default", "Preferences");

    mkdirSync(path.join(profileDir, "Default"), { recursive: true });
    writeFileSync(preferencesPath, "{ this is not json");

    assert.equal(seedProfilePreferences(profileDir, true), false, "an unparseable file holds no approval the seed can vouch for");

    writeFileSync(preferencesPath, "[]");

    assert.equal(seedProfilePreferences(profileDir, true), false, "and neither does a file that is not an object");
    assert.equal(readFileSync(preferencesPath, "utf8"), "[]", "the unusable file is left untouched");
    assert.equal(warn.mock.callCount(), 2, "each unreadable file warns once");
  });
});
