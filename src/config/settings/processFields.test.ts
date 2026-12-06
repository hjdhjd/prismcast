/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * processFields.test.ts: Unit tests for processFields.ts - the reactivity classification of every configuration leaf, and the save and restore rules of the
 * fields the process writes (the PROCESS_FIELDS table, and channelsDvr.host hydration into runtime CONFIG), stated through mergeConfiguration and
 * filterDefaults.
 */

import { CONFIG_METADATA, getSettingByPath } from "./settingsCatalog.ts";
import { DEFAULTS, getNestedValue, mergeConfiguration, setNestedValue } from "./userConfig.ts";
import { PROCESS_FIELDS, getReactivityClass } from "./processFields.ts";
import { describe, test } from "node:test";
import type { ProcessFieldPath } from "./processFields.ts";
import type { ReactivityClass } from "../../types/index.ts";
import type { UserConfig } from "./store/configFile.ts";
import assert from "node:assert/strict";
import { filterDefaults } from "./store/normalize.ts";
import { listConfigLeafPaths } from "../../testing.helpers.ts";

/* The reactivity classification is total: every leaf the defaults define resolves to exactly one class, from its metadata when it is a setting and from its
 * PROCESS_FIELDS state entry otherwise. The known-answer rows restate the classification table setting by setting, grouped as that table groups them, so a class
 * that drifts from the readers it was read off fails here by name rather than in a save.
 */
describe("reactivity classification", () => {

  const KNOWN_SETTING_CLASSES: readonly (readonly [ ReactivityClass, readonly string[] ])[] = [

    // Read at each Chrome launch; a relaunch is unscheduled, so restart is the contract a user can act on.
    [ "restart", ["browser.executablePath"] ],

    // Read at each launch's extension handshake, which a running browser has finished.
    [ "live", ["browser.initTimeout"] ],

    // Read per DVR request.
    [ "live", ["channelsDvr.port"] ],

    // The HDHomeRun handler reconciles them, and the name is read per request.
    [ "live", [ "hdhr.discoveryEnabled", "hdhr.enabled", "hdhr.friendlyName", "hdhr.port" ] ],

    // Read per stored segment, per playlist, and per idle sweep.
    [ "live", [ "hls.idleTimeout", "hls.maxSegments" ] ],

    // Copied into each stream's settings when the stream registers.
    [ "next-stream", ["hls.segmentDuration"] ],

    // Read per request.
    [ "live", ["logging.httpLogLevel"] ],

    // The composition root's handler resizes the open logger.
    [ "live", ["logging.maxSize"] ],

    // Read at launch, teardown, and exit, which must agree, and the logger opens its file at boot.
    [ "restart", [ "paths.chromeDataDir", "paths.logFile" ] ],

    // Read per monitor tick, per recovery decision, or per tune step.
    [ "live", [ "playback.bufferingGracePeriod", "playback.channelSelectorDelay", "playback.channelSwitchDelay", "playback.iframeInitDelay",
      "playback.maxPageReloads", "playback.pageReloadWindow", "playback.sourceReloadDelay", "playback.stallCountThreshold", "playback.stallThreshold",
      "playback.sustainedPlaybackRequired" ] ],

    // Copied into each stream's settings when the stream registers.
    [ "next-stream", ["playback.monitorInterval"] ],

    // The browser module's handler re-arms the running stale-page sweep.
    [ "live", ["recovery.stalePageCleanupInterval"] ],

    // Read per failure, per governor decision, per sweep, or per tune.
    [ "live", [ "recovery.backoffJitter", "recovery.circuitBreakerThreshold", "recovery.circuitBreakerWindow", "recovery.maxBackoffDelay",
      "recovery.relaunchFailureThreshold", "recovery.relaunchFailureWindow", "recovery.relaunchHealthHold", "recovery.stalePageGracePeriod" ] ],

    // The listener binds once.
    [ "restart", [ "server.host", "server.port" ] ],

    // Copied into each stream's settings when the stream registers; the preroll scheduler encodes the preset's variants on a save.
    [ "next-stream", [ "streaming.audioBitsPerSecond", "streaming.captureAtPreset", "streaming.captureCodecs", "streaming.frameRate", "streaming.qualityPreset",
      "streaming.videoBitrateMode", "streaming.videoBitsPerSecond" ] ],

    // Read per admission or per use.
    [ "live", [ "streaming.maxConcurrentStreams", "streaming.maxNavigationRetries", "streaming.navigationTimeout", "streaming.videoTimeout" ] ]
  ];

  const KNOWN_PROCESS_FIELD_CLASSES: readonly (readonly [ string, ReactivityClass ])[] = [

    [ "channels.anchoredServices", "live" ],
    [ "channels.automaticLoginServices", "live" ],
    [ "channels.automaticRanking", "live" ],
    [ "channels.channelSortDirection", "live" ],
    [ "channels.channelSortField", "live" ],
    [ "channels.disabledPredefined", "live" ],
    [ "channels.getStartedCompleted", "live" ],
    [ "channels.serviceOrder", "live" ],
    [ "channels.servicesUpgrade", "live" ],
    [ "channels.setupCompleted", "live" ],
    [ "channels.visibleColumns", "live" ],
    [ "channelsDvr.host", "live" ],
    [ "hdhr.deviceId", "live" ],
    [ "logging.debugFilter", "live" ]
  ];

  const metadataPaths = new Set(Object.values(CONFIG_METADATA).flat().map((setting) => setting.path));

  test("every metadata entry declares a class of the union", () => {

    const classes = new Set<string>([ "live", "next-stream", "restart" ]);

    for(const setting of Object.values(CONFIG_METADATA).flat()) {

      assert.ok(classes.has(setting.reactivity), setting.path + " declares a class of the union");
    }
  });

  test("every setting the classification table names carries the class the table states, and the table names every setting", () => {

    const named = KNOWN_SETTING_CLASSES.flatMap(([ , settingPaths ]) => settingPaths);

    assert.deepEqual(named.toSorted(), [...metadataPaths].toSorted(), "the known-answer rows cover the settings metadata exactly");

    for(const [ reactivity, settingPaths ] of KNOWN_SETTING_CLASSES) {

      for(const settingPath of settingPaths) {

        assert.equal(getSettingByPath(settingPath)?.reactivity, reactivity, settingPath + " declares " + reactivity);
      }
    }
  });

  // The table's state entries, in the table's own key order, each with the class it states.
  const stateEntries = Object.entries(PROCESS_FIELDS).flatMap(([ fieldPath, field ]) => ((field.kind === "state") ? [[ fieldPath, field.reactivity ] as const] : []));

  test("the table's state entries are exactly the leaves the defaults define outside the metadata, each with the class the known answers state", () => {

    const outside = listConfigLeafPaths().filter((leaf) => !metadataPaths.has(leaf));

    assert.ok(outside.length > 0, "precondition: the defaults define leaves outside the metadata");
    assert.deepEqual(stateEntries.map(([fieldPath]) => fieldPath), outside, "the table's state keys are those leaves, in path order");
    assert.deepEqual(stateEntries, KNOWN_PROCESS_FIELD_CLASSES);
  });

  test("no table key is a metadata path, and every schema key is absent from the leaves the defaults define", () => {

    const leaves = new Set(listConfigLeafPaths());
    const schemaKeys = Object.entries(PROCESS_FIELDS).filter(([ , field ]) => field.kind === "schema").map(([fieldPath]) => fieldPath);

    assert.ok(schemaKeys.length > 0, "precondition: the table declares schema fields");
    assert.deepEqual(Object.keys(PROCESS_FIELDS).filter((fieldPath) => metadataPaths.has(fieldPath)), [], "the table holds no setting");
    assert.deepEqual(schemaKeys.filter((fieldPath) => leaves.has(fieldPath)), [], "a schema field exists only in the file, never in the running configuration");
  });

  test("every leaf the defaults define resolves through the resolver to the class the known-answer tables state, so a wrong answer fails the row", () => {

    // The expected class comes from the known-answer tables above rather than from the metadata or the PROCESS_FIELDS table the resolver itself reads, so a
    // resolver that consults the wrong source or answers a fixed class disagrees with an independent statement of the classification.
    const settingEntries = KNOWN_SETTING_CLASSES.flatMap(([ reactivity, settingPaths ]) => settingPaths.map((settingPath) => [ settingPath, reactivity ] as const));
    const known = new Map<string, ReactivityClass>([ ...settingEntries, ...KNOWN_PROCESS_FIELD_CLASSES ]);
    const leaves = listConfigLeafPaths();

    assert.deepEqual(leaves.toSorted(), [...known.keys()].toSorted(), "precondition: the known-answer tables state a class for every leaf the defaults define");

    for(const leaf of leaves) {

      assert.equal(getReactivityClass(leaf), known.get(leaf), leaf + " resolves to the class the known-answer tables state");
    }
  });

  test("a path neither the metadata nor the PROCESS_FIELDS table carries throws, naming the path", () => {

    assert.throws(() => getReactivityClass("hdhr.friendlyName.nested"), { message: "The configuration path hdhr.friendlyName.nested carries no reactivity class." });
  });

  test("a schema field carries no class, because it exists only in the file", () => {

    assert.throws(() => getReactivityClass("schemaVersion"), { message: "The configuration path schemaVersion carries no reactivity class." });
  });

  test("an inherited key is never read as a field, so it carries no class", () => {

    assert.throws(() => getReactivityClass("toString"), { message: "The configuration path toString carries no reactivity class." });
  });

  test("a state field type-checks as a process field path, and a schema field or a setting does not", () => {

    const state: ProcessFieldPath = "channels.setupCompleted";

    // @ts-expect-error - a schema field exists only in the file, so no process write answers it.
    const schemaVersion: ProcessFieldPath = "schemaVersion";

    // @ts-expect-error - the migration trail is a schema field too.
    const migrationsApplied: ProcessFieldPath = "migrationsApplied";

    // @ts-expect-error - a setting belongs to the settings surface, which a process write never writes.
    const setting: ProcessFieldPath = "server.port";

    assert.deepEqual([ state, schemaVersion, migrationsApplied, setting ], [ "channels.setupCompleted", "schemaVersion", "migrationsApplied", "server.port" ],
      "the rows above are compile-time assertions; this keeps the bindings read");
  });
});

describe("process field hydration", () => {

  /* Every field the process writes is declared once in PROCESS_FIELDS, so the rule that keeps it on disk and the rule that brings it back at boot derive from
   * the same entry: a state field's rules from its default, and a schema field, which has no runtime counterpart, from its predicate alone. The rows below hold
   * the restore half for the auto-discovered host and the setup flag, and the known answers further down hold the save and the restore half for every field.
   */
  test("no PROCESS_FIELDS key is a metadata path, so the metadata loop alone decides every setting", () => {

    const metadataPaths = new Set(Object.values(CONFIG_METADATA).flat().map((setting) => setting.path));

    assert.deepEqual(Object.keys(PROCESS_FIELDS).filter((fieldPath) => metadataPaths.has(fieldPath)), [], "the table holds only paths outside the metadata");
  });

  test("hydrates channelsDvr.host from persisted UserConfig into runtime CONFIG", () => {

    /* channelsDvr.host is discovered by the show-info module, which writes it to the file and to CONFIG through one process write, and its PROCESS_FIELDS
     * state entry keeps it on disk. This test asserts that the same entry brings it back into runtime CONFIG on boot, which is where the
     * show-info module and pretune read the host, so it is known from the first poll rather than after the next discovery.
     */
    const userConfig: UserConfig = { channelsDvr: { host: "192.168.1.50" } };
    const result = mergeConfiguration(userConfig);

    assert.equal(result.channelsDvr.host, "192.168.1.50", "persisted host must hydrate into runtime CONFIG");
    assert.equal(result.channelsDvr.port, DEFAULTS.channelsDvr.port, "untouched fields fall through to defaults");
  });

  test("channels.setupCompleted survives a save and hydrates back into runtime CONFIG, and only its true state is written or restored", () => {

    /* The setup flag is a one-way fact with a false default, so the file carries it only once it is true, and a stored value that is not a boolean leaves the
     * running configuration at the default. One seeded document drives the save rule, which keeps it, and the restore rule, which brings it back.
     */
    const userConfig: UserConfig = { channels: { setupCompleted: true } };

    assert.equal(filterDefaults(userConfig).channels?.setupCompleted, true, "a true flag survives the default filter on save");
    assert.equal(mergeConfiguration(userConfig).channels.setupCompleted, true, "a true flag on disk hydrates into runtime CONFIG");
    assert.equal(filterDefaults({ channels: { setupCompleted: false } }).channels?.setupCompleted, undefined, "the default false is stripped on save");
    assert.equal(mergeConfiguration({ channels: { setupCompleted: "true" as unknown as boolean } }).channels.setupCompleted, false,
      "a value that is not the boolean true leaves runtime CONFIG at the default");
  });

  test("hydration leaves runtime CONFIG at defaults when the disk value fails the restore rule", () => {

    /* Empty strings, undefined values, and other "not meaningful enough" cases must not overwrite the default. This covers the edge where a corrupted or
     * legacy file carries channelsDvr.host: "" - the runtime CONFIG should stay at the default empty string (which downstream callers already treat as "not
     * yet discovered") rather than bringing back the same empty value, because a state field's restore rule never takes the empty string.
     */
    const result = mergeConfiguration({ channelsDvr: { host: "" } });

    assert.equal(result.channelsDvr.host, DEFAULTS.channelsDvr.host, "empty string disk value does not overwrite the default");
  });
});

/* The save and restore rules of every field the process writes, as known answers. For each field and each input, the first answer is whether filterDefaults
 * keeps the key on disk, and the second is the value mergeConfiguration produces at the path, written as a literal, so an input equal to the default and an
 * input that is not brought back are both observable. The answers state the rules as behavior, so they hold however the rules are declared.
 */
describe("the fields the process writes are kept and restored by their known answers", () => {

  const INPUTS: readonly (readonly [ string, unknown ])[] = [

    [ "undefined", undefined ],
    [ "the empty string", "" ],
    [ "\"x\"", "x" ],
    [ "\"name\"", "name" ],
    [ "an empty array", [] ],
    [ "[\"a\"]", ["a"] ],
    [ "true", true ],
    [ "false", false ],
    [ "zero", 0 ]
  ];

  // Each row lists [ kept, merged ] per input, in the order INPUTS lists them.
  const EMPTY_STRING_DEFAULT: readonly (readonly [ boolean, unknown ])[] = [
    [ false, "" ], [ false, "" ], [ true, "x" ], [ true, "name" ], [ false, "" ], [ false, "" ], [ false, "" ], [ false, "" ], [ false, "" ]
  ];

  const EMPTY_ARRAY_DEFAULT: readonly (readonly [ boolean, unknown ])[] = [
    [ false, [] ], [ false, [] ], [ false, [] ], [ false, [] ], [ false, [] ], [ true, ["a"] ], [ false, [] ], [ false, [] ], [ false, [] ]
  ];

  const FALSE_DEFAULT: readonly (readonly [ boolean, unknown ])[] = [
    [ false, false ], [ false, false ], [ false, false ], [ false, false ], [ false, false ], [ false, false ], [ true, true ], [ false, false ], [ false, false ]
  ];

  const KNOWN_ANSWERS: Readonly<Record<string, readonly (readonly [ boolean, unknown ])[]>> = {

    "channels.anchoredServices": EMPTY_ARRAY_DEFAULT,
    "channels.automaticLoginServices": EMPTY_ARRAY_DEFAULT,
    "channels.automaticRanking": FALSE_DEFAULT,
    "channels.channelSortDirection": [
      [ false, "asc" ], [ true, "asc" ], [ true, "x" ], [ true, "name" ], [ false, "asc" ], [ false, "asc" ], [ false, "asc" ], [ false, "asc" ], [ false, "asc" ]
    ],
    "channels.channelSortField": [
      [ false, "name" ], [ true, "name" ], [ true, "x" ], [ false, "name" ], [ false, "name" ], [ false, "name" ], [ false, "name" ], [ false, "name" ],
      [ false, "name" ]
    ],
    "channels.disabledPredefined": EMPTY_ARRAY_DEFAULT,
    "channels.serviceOrder": EMPTY_ARRAY_DEFAULT,
    "channels.setupCompleted": FALSE_DEFAULT,
    "channels.visibleColumns": EMPTY_ARRAY_DEFAULT,
    "channelsDvr.host": EMPTY_STRING_DEFAULT,
    "hdhr.deviceId": EMPTY_STRING_DEFAULT,
    "logging.debugFilter": EMPTY_STRING_DEFAULT
  };

  // Whether the filtered document holds the key itself, so a kept value is told apart from a key filterDefaults dropped.
  const holdsKey = (document: UserConfig, fieldPath: string): boolean => {

    const parts = fieldPath.split(".");
    const parent = (parts.length === 1) ? document : getNestedValue(document, parts.slice(0, -1).join("."));

    return (typeof parent === "object") && (parent !== null) && Object.hasOwn(parent, parts.at(-1) ?? "");
  };

  for(const [ fieldPath, answers ] of Object.entries(KNOWN_ANSWERS)) {

    test(fieldPath + " is kept on disk and restored at boot as its known answers state", () => {

      assert.equal(answers.length, INPUTS.length, "precondition: " + fieldPath + " states an answer for every input");

      for(const [ index, [ label, value ] ] of INPUTS.entries()) {

        const [ kept, merged ] = answers[index] ?? assert.fail(fieldPath + " states no answer for " + label);
        const input = structuredClone(value);
        const document: UserConfig = {};

        setNestedValue(document as Record<string, unknown>, fieldPath, input);

        const filtered = filterDefaults(document);
        const result = getNestedValue(mergeConfiguration(document), fieldPath);

        assert.equal(holdsKey(filtered, fieldPath), kept, fieldPath + " given " + label + " is " + (kept ? "kept" : "dropped") + " on save");

        if(kept) {

          assert.deepEqual(getNestedValue(filtered, fieldPath), input, fieldPath + " given " + label + " is kept as written");
        }

        assert.deepEqual(result, merged, fieldPath + " given " + label + " merges to its known answer");

        if(Array.isArray(input) && Array.isArray(result)) {

          assert.notEqual(result, input, fieldPath + " given " + label + " merges as a copy, never the parsed file's own array");
        }
      }
    });
  }

  test("schemaVersion is kept as a number and dropped otherwise", () => {

    assert.equal(holdsKey(filterDefaults({ schemaVersion: 0 }), "schemaVersion"), true, "zero is kept");
    assert.equal(holdsKey(filterDefaults({ schemaVersion: 3 }), "schemaVersion"), true, "three is kept");
    assert.equal(holdsKey(filterDefaults({ schemaVersion: "1" as unknown as number }), "schemaVersion"), false, "a numeric string is dropped");
  });

  test("migrationsApplied is kept as a non-empty list and dropped otherwise", () => {

    assert.equal(holdsKey(filterDefaults({ migrationsApplied: ["m"] }), "migrationsApplied"), true, "a non-empty list is kept");
    assert.equal(holdsKey(filterDefaults({ migrationsApplied: [] }), "migrationsApplied"), false, "an empty list is dropped");
    assert.equal(holdsKey(filterDefaults({ migrationsApplied: "m" as unknown as string[] }), "migrationsApplied"), false, "a string is dropped");
  });
});
