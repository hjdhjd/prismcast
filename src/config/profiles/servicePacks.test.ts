/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * servicePacks.test.ts: Unit tests for the service-pack import/export module. The pure parseServicePack pipeline does heavy validation and sanitization;
 * tests cover the version gate, missing-field detection, channel sub-validation, and the legacy flag normalization, the retired-flag drop, and the readings of
 * former builtin profile names and retired categories that run before profile validation.
 * exportServicePack is also exercised against the loaded user-profile state - which in unit tests is empty - so the test focuses on the null-return contract.
 * One group stands up the channel and profile stores on a temporary data directory, where a pack's held keys are read against what the stores hold and a
 * refused pack leaves the profile store as it was.
 */

import { afterEach, beforeEach, describe, test } from "node:test";
import { countNewKeys, exportServicePack, parseServicePack } from "./servicePacks.ts";
import { getUserProfiles, initializeUserProfiles, mutateProfiles } from "./userProfiles.ts";
import { initializeUserChannels, mutateChannels } from "../channels/store/loadedChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import assert from "node:assert/strict";
import { initializeDataDir } from "../paths.ts";
import os from "node:os";
import path from "node:path";

describe("parseServicePack", () => {

  test("rejects non-object input", () => {

    const result = parseServicePack(null);

    assert.deepEqual(result.errors, ["A service pack must be a JSON object."]);
  });

  test("rejects array input", () => {

    const result = parseServicePack([]);

    assert.deepEqual(result.errors, ["A service pack must be a JSON object."]);
  });

  test("rejects primitive input", () => {

    assert.deepEqual(parseServicePack(42).errors, ["A service pack must be a JSON object."]);
    assert.deepEqual(parseServicePack("string").errors, ["A service pack must be a JSON object."]);
  });

  test("rejects missing name field", () => {

    const result = parseServicePack({ profiles: { p: { extends: "standard" } }, version: 1 });

    assert.deepEqual(result.errors, ["A service pack must have a name."]);
  });

  test("rejects empty name field", () => {

    const result = parseServicePack({ name: "   ", profiles: { p: { extends: "standard" } }, version: 1 });

    assert.deepEqual(result.errors, ["A service pack must have a name."]);
  });

  test("rejects missing version field", () => {

    const result = parseServicePack({ name: "test", profiles: { p: { extends: "standard" } } });

    assert.deepEqual(result.errors, ["A service pack's version must be an integer."]);
  });

  test("rejects non-integer version field", () => {

    const result = parseServicePack({ name: "test", profiles: { p: { extends: "standard" } }, version: 1.5 });

    assert.deepEqual(result.errors, ["A service pack's version must be an integer."]);
  });

  test("rejects unsupported version (newer than CURRENT_VERSION)", () => {

    const result = parseServicePack({ name: "test", profiles: { p: { extends: "standard" } }, version: 999 });

    assert.deepEqual(result.errors, ["A service pack's version must be at most 1."]);
  });

  test("rejects missing profiles field", () => {

    const result = parseServicePack({ name: "test", version: 1 });

    assert.deepEqual(result.errors, ["A service pack must hold at least one profile."]);
  });

  test("rejects empty profiles object (must contain at least one)", () => {

    const result = parseServicePack({ name: "test", profiles: {}, version: 1 });

    assert.deepEqual(result.errors, ["A service pack must hold at least one profile."]);
  });

  test("accepts a minimal valid pack", () => {

    const result = parseServicePack({ name: "test", profiles: { p: { extends: "standard" } }, version: 1 });

    assert.deepEqual(result.errors, []);
    assert.ok(result.pack, "parseServicePack should return a pack on the success path");
    assert.equal(result.pack.name, "test");
    assert.equal(result.pack.version, 1);
    assert.ok(result.pack.profiles["p"]);
  });

  test("normalizes legacy noVideo flag to staticCapture before validation", () => {

    const result = parseServicePack({

      name: "test",
      profiles: {

        p: { extends: "standard", noVideo: true } as Record<string, unknown>
      },
      version: 1
    });

    assert.deepEqual(result.errors, []);
    assert.equal((result.pack?.profiles["p"] as Record<string, unknown>)["staticCapture"], true);
    assert.equal("noVideo" in (result.pack?.profiles["p"] ?? {}), false);
  });

  test("takes a pack whose profile carries each retired flag, with every one dropped before validation", () => {

    // An export copies its stored profile verbatim, so a pack an older build wrote can carry a retired flag, which validation would refuse the whole pack over.
    const result = parseServicePack({

      name: "test",
      profiles: {

        p: { extends: "standard", fullscreenKey: "f", fullscreenSelector: ".maximize", useRequestFullscreen: true } as Record<string, unknown>
      },
      version: 1
    });

    assert.deepEqual(result.errors, [], "the pack validates");
    assert.deepEqual(result.pack?.profiles["p"], { extends: "standard", fullscreenSelector: ".maximize" },
      "with every retired flag gone and every other field kept");
  });

  test("takes a pack naming former builtin profile names in a profile's extends, a domain and a channel, each read as the current name", () => {

    // A pack an older build exported carries the builtin names of its day, which validation would refuse the whole pack over.
    const result = parseServicePack({

      channels: { mine: { name: "Mine", profile: "keyboardDynamic", url: "https://www.example.test/live" } },
      domains: { "custom-site.example": { profile: "keyboardIframe" } },
      name: "test",
      profiles: { p: { extends: "fullscreenApi" } },
      version: 1
    });

    assert.deepEqual(result.errors, [], "the pack validates");
    assert.ok(result.pack, "and parses to a pack");
    assert.equal(result.pack.profiles["p"]?.extends, "standard", "the profile extends the current name");
    assert.equal(result.pack.domains?.["custom-site.example"]?.profile, "embeddedPlayer", "the domain names the current name");
    assert.equal(result.pack.channels?.["mine"]?.profile, "dynamic", "and so does the channel");
  });

  test("renames a pack's custom profile held under a current builtin name, the pack's domains and channels naming it following it", () => {

    const result = parseServicePack({

      channels: { builtin: { name: "Builtin", profile: "dynamic", url: "https://www.example.test/b" }, mine: { name: "Mine", profile: "standard",
        url: "https://www.example.test/live" } },
      domains: { "custom-site.example": { profile: "standard" } },
      name: "test",
      profiles: { standard: { extends: "keyboardMultiVideo" } },
      version: 1
    });

    assert.deepEqual(result.errors, [], "the pack validates");
    assert.ok(result.pack, "and parses to a pack");
    assert.deepEqual(Object.keys(result.pack.profiles), ["standard-custom"], "the custom profile takes its custom name");
    assert.equal(result.pack.profiles["standard-custom"]?.extends, "multiVideo", "and extends the current name");
    assert.equal(result.pack.domains?.["custom-site.example"]?.profile, "standard-custom", "the domain naming it follows it");
    assert.equal(result.pack.channels?.["mine"]?.profile, "standard-custom", "and so does the channel");
    assert.equal(result.pack.channels["builtin"]?.profile, "dynamic", "while a channel naming a builtin the pack holds no profile under keeps the builtin");
  });

  test("gives a pack profile in a retired category the category of the builtin it extends", () => {

    const result = parseServicePack({

      name: "test",
      profiles: { framed: { category: "api", extends: "keyboardIframe" }, plain: { category: "keyboard", extends: "fullscreenApi" } },
      version: 1
    });

    assert.deepEqual(result.errors, [], "the pack validates");
    assert.ok(result.pack, "and parses to a pack");
    assert.equal(result.pack.profiles["framed"]?.category, "embedded", "an embedded builtin's category");
    assert.equal(result.pack.profiles["plain"]?.category, "standard", "and a standard builtin's");
  });

  test("includes domains in the pack when valid", () => {

    const result = parseServicePack({

      domains: {

        "custom-site.example": { profile: "p" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, []);
    assert.ok(result.pack?.domains?.["custom-site.example"]);
  });

  test("rejects channels missing required name and url", () => {

    const result = parseServicePack({

      channels: {

        "broken-ch": { other: "stuff" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, ["Channel 'broken-ch': A channel needs a name and a URL."]);
  });

  test("includes channels when each entry has name and url", () => {

    const result = parseServicePack({

      channels: {

        "my-channel": { name: "My Ch", url: "https://example.com/live" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, []);
    assert.ok(result.pack?.channels?.["my-channel"]);
  });

  test("rejects a channel whose url is not http or https", () => {

    // The channel URL goes through the same shared check every other channel ingress uses, so a non-http(s) scheme is refused here rather than being stored and
    // failing later at tune time. The message is composed in this file's per-channel shape so it reads like every other channel error the pack can produce.
    const result = parseServicePack({

      channels: {

        "bad-scheme": { name: "Bad", url: "ftp://example.com/live" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.match(result.errors.join(" "), /Channel 'bad-scheme': URL must use http or https protocol\./);
    assert.equal(result.pack, undefined, "a pack carrying an unusable channel URL yields no pack");
  });

  test("accepts a pack of ordinary https channels unchanged", () => {

    // The complement of the rejection case: adding the URL check must not narrow what already imports. Two well-formed channels, both kept, no errors.
    const result = parseServicePack({

      channels: {

        "ch-one": { name: "One", url: "https://example.com/one" },
        "ch-two": { name: "Two", url: "http://example.com/two" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, []);
    assert.ok(result.pack?.channels?.["ch-one"]);
    assert.ok(result.pack.channels["ch-two"]);
  });

  test("one unusable channel url rejects the whole pack, profiles and valid channels included", () => {

    /* The failure granularity is stated outright here because it differs from the sibling channel ingresses. errors is function-scoped and parseServicePack returns
     * only the errors once any are present, so a mixed-validity pack yields nothing at all - not a pack with the good channel and a warning about the bad one.
     * A service pack is a curated artifact imported as a unit, and this file already treats a missing name or url the same way.
     */
    const result = parseServicePack({

      channels: {

        "bad-ch": { name: "Bad", url: "javascript:alert(1)" },
        "good-ch": { name: "Good", url: "https://example.com/good" }
      },
      domains: {

        "custom-site.example": { profile: "p" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.match(result.errors.join(" "), /Channel 'bad-ch': URL must use http or https protocol\./);
    assert.equal(result.pack, undefined, "no pack is produced, so the valid channel, the profile, and the domain are all discarded with it");
  });

  test("skipChannels leaves an unusable channel url unjudged and the pack importable", () => {

    /* The import route lets a caller take a pack's profiles and domains while ignoring its channels, and the people who reach for that are exactly the people
     * whose packs carry channels they do not trust. Judging a channel nobody is importing would block the profiles they came for, so the flag has to reach the
     * parse and not just the import.
     */
    const result = parseServicePack({

      channels: {

        "bad-scheme": { name: "Bad", url: "ftp://example.com/live" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    }, { skipChannels: true });

    assert.deepEqual(result.errors, []);
    assert.ok(result.pack, "the pack survives because its channels were never judged");
    assert.equal(result.pack.channels, undefined, "a pack parsed with channels skipped carries none, so no unvalidated channel can be imported later");
    assert.ok(result.pack.profiles["p"], "the profiles the caller came for are present");
  });

  test("the same unusable channel url still rejects the whole pack without skipChannels", () => {

    // The complement of the case above, and the one that shows the flag narrowed nothing about the validation itself: the identical pack parsed without the
    // flag is still refused in full.
    const result = parseServicePack({

      channels: {

        "bad-scheme": { name: "Bad", url: "ftp://example.com/live" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.match(result.errors.join(" "), /Channel 'bad-scheme': URL must use http or https protocol\./);
    assert.equal(result.pack, undefined, "without the flag the pack is still rejected in full");
  });

  test("skipChannels drops valid channels too while profiles and domains survive", () => {

    // Skipping is about what the caller asked to import, not about whether the channels were any good, so a pack of perfectly valid channels loses them just
    // the same. What must survive is everything the caller did ask for.
    const result = parseServicePack({

      channels: {

        "good-ch": { name: "Good", url: "https://example.com/good" }
      },
      domains: {

        "custom-site.example": { profile: "p" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    }, { skipChannels: true });

    assert.deepEqual(result.errors, []);
    assert.equal(result.pack?.channels, undefined, "valid channels are dropped as well when the caller skips channels");
    assert.ok(result.pack?.domains?.["custom-site.example"], "domain mappings survive");
    assert.ok(result.pack.profiles["p"], "profiles survive");
  });

  test("rejects channels with non-object value entries (silently ignored - boundary)", () => {

    // Boundary: non-object channel entries are silently dropped, not reported as errors. The pack just won't have that channel.
    const result = parseServicePack({

      channels: {

        "non-object": "not-an-object",
        "valid-channel": { name: "OK", url: "https://example.com" }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, []);

    const channels = result.pack?.channels;

    assert.ok(channels, "pack contains channels");
    assert.ok(channels["valid-channel"], "valid channel survives");
    assert.equal(channels["non-object"], undefined, "non-object value dropped");
  });

  test("rejects an array-shape channels value with the channels field-shape error", () => {

    /* Boundary: the channels-field type guard in parseServicePack explicitly rejects arrays via Array.isArray, not just non-object values. A pack with an array
     * for the channels field must surface the field-shape error rather than silently iterate a numeric-keyed shape.
     */
    const result = parseServicePack({

      channels: [],
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, ["A service pack's channels must be a JSON object."], "array-shape channels rejected with the field-shape error");
  });

  test("sanitizes non-printable characters in channel string fields before storing", () => {

    /* The channel string-field sanitization loop in parseServicePack strips non-printable characters from string fields before adding the channel to the pack.
     * Asserting the gate explicitly catches a regression where a refactor stops calling sanitizeString on a particular field; without this assertion only the
     * name/url path is exercised, leaving channelSelector / stationId / profile untested. We construct each test value with String.fromCharCode so non-printable
     * bytes are literal in the source rather than invisible characters in editor buffers.
     */
    const NUL = String.fromCharCode(0);
    const SOH = String.fromCharCode(1);
    const result = parseServicePack({

      channels: {

        "sanitized-ch": {

          channelSelector: "ABC" + NUL + "DEF",
          name: "Sanitized" + SOH + "Channel",
          profile: "full" + NUL + "screenApi",
          stationId: "12" + SOH + "345",
          url: "https://example.com" + NUL + "/live"
        }
      },
      name: "test",
      profiles: {

        p: { extends: "standard" }
      },
      version: 1
    });

    const channel: { channelSelector?: string; name?: string; profile?: string; stationId?: string; url?: string } = result.pack?.channels?.["sanitized-ch"] ?? {};

    assert.ok(result.pack, "pack returned without errors");
    assert.equal((channel.name ?? "").includes(SOH), false, "non-printable stripped from name");
    assert.equal((channel.url ?? "").includes(NUL), false, "non-printable stripped from url");
    assert.equal((channel.channelSelector ?? "").includes(NUL), false, "non-printable stripped from channelSelector");
    assert.equal((channel.stationId ?? "").includes(SOH), false, "non-printable stripped from stationId");
    assert.equal((channel.profile ?? "").includes(NUL), false, "non-printable stripped from profile");
  });

  test("propagates profile validation errors from validateImportedProfiles", () => {

    const result = parseServicePack({

      name: "test",
      profiles: {

        p: { extends: "not-a-real-profile" }
      },
      version: 1
    });

    assert.deepEqual(result.errors, ["Profile 'p': A custom profile must extend one of PrismCast's builtin profiles."]);
  });

  test("refuses a pack whose channel key is __proto__ or falls outside the channel key rule, naming the key rule", () => {

    /* A pack's channel keys meet the channel key rule unless the store holds them, and no store holds these. Object.fromEntries makes __proto__ an own key, as
     * the JSON body parser does, so the row reaches the check that runs before the channel is assigned.
     */
    const channel = { name: "Pack Channel", url: "https://example.com/live" };
    const keyRule = "Channel key must contain only lowercase letters, numbers, and hyphens.";

    for(const key of [ "__proto__", "My_Channel" ]) {

      const result = parseServicePack({ channels: Object.fromEntries([[ key, { ...channel } ]]), name: "test", profiles: { p: { extends: "standard" } },
        version: 1 });

      assert.equal(result.pack, undefined, key + " refuses the pack");
      assert.deepEqual(result.errors, ["Channel '" + key + "': " + keyRule], key + " answers the key rule");
    }
  });
});

describe("parseServicePack over held stores (temporary data directory)", () => {

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-pack-test-"));

    initializeDataDir(dir);
    await initializeUserChannels();
    await initializeUserProfiles();
  });

  // Each row loads its stores from its own directory, and the reload after the removal reads missing files, which leaves the channel and profile stores empty
  // again for the rows that rely on a fresh process.
  afterEach(async () => {

    await rm(dir, { force: true, recursive: true });
    await initializeUserChannels();
    await initializeUserProfiles();
  });

  test("accepts a channel and a profile whose keys the stores hold outside their key rules", async () => {

    // The key rules govern a new name, so a pack re-imports a channel or a profile saved before the rule under the key its store holds.
    const channelKey = "My_Channel";
    const profileKey = "My_Profile";

    await mutateChannels((data) => {

      data.channels[channelKey] = { name: "Legacy", url: "https://example.com/legacy" };
    });

    await mutateProfiles((data) => {

      data.profiles[profileKey] = { extends: "standard" };
    });

    const result = parseServicePack({ channels: Object.fromEntries([[ channelKey, { name: "Legacy", url: "https://example.com/legacy" } ]]), name: "test",
      profiles: Object.fromEntries([[ profileKey, { extends: "standard" } ]]), version: 1 });

    assert.deepEqual(result.errors, [], "the pack parses");
    assert.ok(result.pack?.channels?.[channelKey], "the held channel key is kept");
    assert.ok(result.pack.profiles[profileKey], "the held profile key is kept");
  });

  test("refuses a pack holding a current builtin name beside its custom name whole, leaving the store as it was", async () => {

    // The pack's own standard-custom holds the custom name, so its standard keeps its key, which validation refuses as a builtin's, and the store's own
    // standard-custom, which the pack's profiles would otherwise reach, stands.
    await mutateProfiles((data) => {

      data.profiles["standard-custom"] = { extends: "dynamic" };
    });

    const result = parseServicePack({ name: "test", profiles: { standard: { extends: "multiVideo" }, "standard-custom": { extends: "clickToPlay" } }, version: 1 });

    assert.equal(result.pack, undefined, "the pack is refused whole");
    assert.deepEqual(result.errors, ["Profile 'standard': A custom profile's key must differ from every builtin profile's key."],
      "over the profile left under the builtin's name");
    assert.deepEqual(getUserProfiles(), { "standard-custom": { extends: "dynamic" } }, "and the store holds what it held");
  });
});

describe("exportServicePack", () => {

  test("returns null when none of the requested profiles exist in the user catalog", () => {

    // In unit tests no user profiles are loaded, so any key returns null.
    const result = exportServicePack(["nonexistent-profile-key"]);

    assert.equal(result, null);
  });

  test("returns null for an empty array of profile keys", () => {

    const result = exportServicePack([]);

    assert.equal(result, null);
  });
});

describe("countNewKeys (net-new import accounting)", () => {

  /* countNewKeys is the pure kernel of importServicePack's summary counts. The stateful import orchestrator (which round-trips through the profiles and channels file
   * stores) is exercised at the integration tier, but the net-new arithmetic - counting only keys absent from the store so overwriting re-imports report zero
   * additions - is asserted here against the pure function so a regression to raw pack-size counting is caught at the unit tier.
   */

  test("counts every key as net-new when the existing record is empty", () => {

    assert.equal(countNewKeys({ a: 1, b: 2, c: 3 }, {}), 3);
  });

  test("reports zero net-new when the import fully overwrites pre-existing keys", () => {

    // This is the core regression guard: re-importing a pack whose keys already exist must report zero additions, not the full pack size. Differing values do not
    // matter - net-new is keyed on key presence, since Object.assign overwrites the value regardless.
    const existing = { a: "old-1", b: "old-2" };

    assert.equal(countNewKeys({ a: "new-1", b: "new-2" }, existing), 0);
  });

  test("counts only the keys absent from the existing record on a partial overlap", () => {

    // Two of the three incoming keys already exist; only the genuinely new key is counted.
    const existing = { a: 1, b: 2 };

    assert.equal(countNewKeys({ a: 9, b: 9, d: 9 }, existing), 1);
  });

  test("counts zero for an empty incoming record regardless of existing contents", () => {

    assert.equal(countNewKeys({}, { a: 1, b: 2 }), 0);
  });

  test("treats a prototype-named incoming key as net-new against an empty store (own-key membership)", () => {

    /* Boundary: countNewKeys uses Object.hasOwn, not the `in` operator, so it never treats inherited Object.prototype members as pre-existing. Service-pack keys are
     * user-controllable strings parsed from JSON, so a pack could legitimately carry a profile or channel keyed "constructor" or "toString". Against an empty store
     * such a key is genuinely net-new and must count as 1; the naive `in` operator would have falsely reported 0 because "constructor" in {} is true.
     */
    assert.equal(countNewKeys({ constructor: 1 }, {}), 1);
    assert.equal(countNewKeys({ toString: 1 }, {}), 1);
  });

  test("counts a prototype-named key as pre-existing only when it is a genuine own property of the store", () => {

    // The mirror of the boundary above: when the existing store really does contain a "constructor" entry as an own property, re-importing it is an overwrite, so it
    // is not net-new.
    const existing: Record<string, unknown> = {};

    Reflect.set(existing, "constructor", "already-here");

    assert.equal(countNewKeys({ constructor: 1 }, existing), 0);
  });
});
