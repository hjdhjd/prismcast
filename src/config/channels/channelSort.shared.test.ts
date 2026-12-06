/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * channelSort.shared.test.ts: Unit tests for the channel order's one comparison in channelSort.shared.ts: its levels in order, the names and the keys ascending
 * under a descending direction, and its English collation on a host whose own locale orders a letter apart, read in a child process started under that locale.
 */

import { describe, test } from "node:test";
import type { ChannelSortEntry } from "./channelSort.shared.ts";
import type { SortDirection } from "../../types/common.shared.ts";
import assert from "node:assert/strict";
import { compareChannels } from "./channelSort.shared.ts";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

// The bound on a child that imports the comparison and orders the row's entries. It is many times what that takes, and it sits under the runner's per-test
// timeout so a row reports a child that never ended itself.
const CHILD_BOUND_MS = 10000;

// The locale the host-locale row starts its child under, one whose alphabet places ä after z.
const SWEDISH_LOCALE = "sv_SE.UTF-8";

const execFileAsync = promisify(execFile);

/**
 * Sorts entries through the comparison and answers their keys in order.
 * @param entries - The entries.
 * @param direction - The direction the sort values order in.
 * @returns The keys in order.
 */
function orderedKeys(entries: readonly ChannelSortEntry[], direction: SortDirection): string[] {

  return entries.toSorted((a, b) => compareChannels(a, b, direction)).map(({ key }) => key);
}

describe("compareChannels", () => {

  // Channels that tie on the lower value, some of them on their name too, listed so that no level's order is the input's.
  const ENTRIES: readonly ChannelSortEntry[] = [

    { key: "d", name: "alpha", value: "2" },
    { key: "c", name: "beta", value: "1" },
    { key: "b", name: "alpha", value: "1" },
    { key: "a", name: "beta", value: "1" }
  ];

  test("orders by the sort value, then by the name, then by the key", () => {

    assert.deepEqual(orderedKeys(ENTRIES, "asc"), [ "b", "a", "c", "d" ], "the value orders first, the name within a value, the key within a name");
  });

  test("keeps the names and the keys ascending under a descending direction", () => {

    assert.deepEqual(orderedKeys(ENTRIES, "desc"), [ "d", "b", "a", "c" ], "the value alone turns with the direction");
  });

  test("orders a name opening with ä ahead of one opening with z on a host whose own comparison places ä after z", async (t) => {

    // The child runs as a plain process rather than as one of the runner's test processes, so the runner's marker for those is not passed on.
    const env: NodeJS.ProcessEnv = { ...process.env, LC_ALL: SWEDISH_LOCALE };

    delete env["NODE_TEST_CONTEXT"];

    const script = "const { compareChannels } = await import(" + JSON.stringify(new URL("./channelSort.shared.ts", import.meta.url).href) + ");\n" +
      "const entries = [ { key: \"a\", name: \"zebra\", value: \"\" }, { key: \"b\", name: \"äpple\", value: \"\" } ];\n" +
      "console.log(JSON.stringify({ host: \"ä\".localeCompare(\"z\"), names: entries.toSorted((a, b) => compareChannels(a, b, \"asc\")).map(({ name }) => name) }));\n";
    const { stdout } = await execFileAsync(process.execPath, [ "--input-type=module", "--eval", script ], { env, timeout: CHILD_BOUND_MS });
    const reading = JSON.parse(stdout) as { host: number; names: string[] };

    // A host whose ICU reads no locale from the environment, or carries no Swedish, compares as English does, and there the row would check nothing.
    if(reading.host <= 0) {

      t.skip("The child's own comparison under " + SWEDISH_LOCALE + " places ä ahead of z, so this host cannot tell the English collation from its own.");

      return;
    }

    assert.deepEqual(reading.names, [ "äpple", "zebra" ], "the shared comparison orders the names in English, whatever the host's locale");
  });
});
