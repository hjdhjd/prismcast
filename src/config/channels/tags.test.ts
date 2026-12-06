/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tags.test.ts: Direct unit tests for the tag canonicalization helpers - sortTags and parseTagInput - and for tagsMatch, which reads only its arguments. Both helpers are
 * exported and used as the single source of truth for tag ordering and form-input parsing. Asserting their pure-function semantics here means a regression in either is
 * caught locally rather than via indirect failure in the channels normalizer or the bulk-tag handlers. sortTags's English order on a host whose own locale orders a
 * letter apart is read in a child process started under that locale.
 */

import { describe, test } from "node:test";
import { parseTagInput, sortTags, tagsMatch } from "./tags.ts";
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { promisify } from "node:util";

// The bound on a child that imports the module and sorts the row's tags. It is many times what that takes, and it sits under the runner's per-test timeout so a
// row reports a child that never ended itself.
const CHILD_BOUND_MS = 10000;

// The locale the host-locale row starts its child under, one whose alphabet reads aa as a letter placed after z.
const DANISH_LOCALE = "da_DK.UTF-8";

const execFileAsync = promisify(execFile);

describe("sortTags", () => {

  test("returns a new array (does not mutate the input)", () => {

    const input = [ "Sports", "News" ];
    const output = sortTags(input);

    assert.notEqual(output, input, "fresh array");
    assert.deepEqual(input, [ "Sports", "News" ], "input unchanged");
  });

  test("sorts in the one tag order, the English collation's, which orders letters before case", () => {

    /* The sort compares through the one English collation, which orders letters before case, so "apple" and "Banana" compare correctly across cases.
     * Alphabetical, not ASCII.
     */
    assert.deepEqual(sortTags([ "Banana", "apple", "Cherry" ]), [ "apple", "Banana", "Cherry" ]);
  });

  test("preserves the casing of each tag's actual value", () => {

    /* The sort orders letters before case, and the values themselves are returned verbatim - we order them, we don't lowercase them.
     */
    const result = sortTags([ "BBB", "aaa", "CCC" ]);

    assert.deepEqual(result, [ "aaa", "BBB", "CCC" ]);
  });

  test("accepts a Set as input (Iterable)", () => {

    const set = new Set([ "Sports", "News", "Local" ]);
    const result = sortTags(set);

    assert.deepEqual(result, [ "Local", "News", "Sports" ]);
  });

  test("accepts a generator as input (Iterable)", () => {

    function *generate(): Generator<string> {

      yield "Sports";
      yield "News";
    }

    assert.deepEqual(sortTags(generate()), [ "News", "Sports" ]);
  });

  test("returns an empty array when given an empty iterable", () => {

    assert.deepEqual(sortTags([]), []);
    assert.deepEqual(sortTags(new Set()), []);
  });

  test("preserves duplicates (does not deduplicate; that's parseTagInput's job)", () => {

    /* Documented current behavior: sortTags is purely an ordering operation. Deduplication happens upstream in parseTagInput. A future caller that needs both
     * ordering and dedup should compose the two helpers explicitly.
     */
    assert.deepEqual(sortTags([ "Sports", "Sports", "News" ]), [ "News", "Sports", "Sports" ]);
  });

  test("orders tags that differ by case alone one way, the lowercase one first, whatever order they arrive in", () => {

    assert.deepEqual([ sortTags([ "News", "news" ]), sortTags([ "news", "News" ]) ], [ [ "news", "News" ], [ "news", "News" ] ]);
  });

  test("orders tags in English on a host whose own comparison places a letter apart, read in a child started under that locale", async (t) => {

    // The child runs as a plain process rather than as one of the runner's test processes, so the runner's marker for those is not passed on. It imports the
    // module and calls sortTags itself, so the row reads the sort every write path stores through rather than the shared comparison alone.
    const env: NodeJS.ProcessEnv = { ...process.env, LC_ALL: DANISH_LOCALE };

    delete env["NODE_TEST_CONTEXT"];

    const script = "const { sortTags } = await import(" + JSON.stringify(new URL("./tags.ts", import.meta.url).href) + ");\n" +
      "console.log(JSON.stringify({ host: \"aa\".localeCompare(\"z\"), tags: sortTags([ \"Zebra\", \"Aardvark\" ]) }));\n";
    const { stdout } = await execFileAsync(process.execPath, [ "--input-type=module", "--eval", script ], { env, timeout: CHILD_BOUND_MS });
    const reading = JSON.parse(stdout) as { host: number; tags: string[] };

    // A host whose ICU reads no locale from the environment, or carries no Danish, compares as English does, and there the row would check nothing.
    if(reading.host <= 0) {

      t.skip("The child's own comparison under " + DANISH_LOCALE + " places aa ahead of z, so this host cannot tell the English collation from its own.");

      return;
    }

    assert.deepEqual(reading.tags, [ "Aardvark", "Zebra" ], "sortTags orders the tags in English, whatever the host's locale");
  });
});

describe("parseTagInput", () => {

  /* The form-input parser splits on commas, trims each piece, drops empties, deduplicates case-sensitively, and then sorts via sortTags. The case-sensitive dedup
   * is intentional - "Sports" and "sports" are distinct user-authored values and both survive into the array; the sort canonicalizes their order.
   */

  test("returns an empty array for empty input", () => {

    assert.deepEqual(parseTagInput(""), []);
  });

  test("returns an empty array for whitespace-only input", () => {

    /* The early return path checks `if(!raw)` which catches empty strings; whitespace-only follows through the split/trim/filter pipeline and produces an empty
     * array via the filter step.
     */
    assert.deepEqual(parseTagInput("   "), []);
  });

  test("parses a single tag", () => {

    assert.deepEqual(parseTagInput("Sports"), ["Sports"]);
  });

  test("parses multiple comma-separated tags", () => {

    assert.deepEqual(parseTagInput("Sports, News, Local"), [ "Local", "News", "Sports" ]);
  });

  test("trims each tag", () => {

    assert.deepEqual(parseTagInput("  Sports  ,  News  "), [ "News", "Sports" ]);
  });

  test("drops empty tags from successive commas", () => {

    assert.deepEqual(parseTagInput("Sports,,News"), [ "News", "Sports" ]);
  });

  test("drops trailing comma", () => {

    assert.deepEqual(parseTagInput("Sports, News,"), [ "News", "Sports" ]);
  });

  test("deduplicates case-sensitively (Sports and sports both survive as distinct)", () => {

    /* The Set + map(t.trim()) construction is case-sensitive so "Sports" and "sports" are two different tags. Both survive; sortTags orders them next to each
     * other (the English collation orders letters before case) but preserves both casings.
     */
    const result = parseTagInput("Sports, sports, SPORTS");

    assert.equal(result.length, 3, "all three casings survive");
    assert.deepEqual(result.toSorted(), [ "SPORTS", "Sports", "sports" ].toSorted());
  });

  test("deduplicates exact duplicates", () => {

    assert.deepEqual(parseTagInput("Sports, Sports"), ["Sports"]);
  });

  test("sorts alphabetically in the one tag order", () => {

    assert.deepEqual(parseTagInput("Zebra, apple, Banana"), [ "apple", "Banana", "Zebra" ]);
  });
});

describe("tagsMatch", () => {

  test("returns true for identical case", () => {

    assert.equal(tagsMatch("Sports", "Sports"), true);
  });

  test("returns true for differing case (the entire reason this helper exists)", () => {

    // The single-source-of-truth for case-insensitive tag identity. Every tag comparison in the system routes through this so we can change the policy in one
    // place if the user-facing rules ever shift (e.g., to Unicode locale-aware folding).
    assert.equal(tagsMatch("Sports", "SPORTS"), true);
    assert.equal(tagsMatch("Sports", "sports"), true);
    assert.equal(tagsMatch("sPoRtS", "SpOrTs"), true);
  });

  test("returns false for different tag values", () => {

    assert.equal(tagsMatch("Sports", "News"), false);
  });

  test("returns false for different lengths even when one is a prefix of the other", () => {

    // Documents that this is identity, not prefix-match. A future refactor that confused the two would be caught here.
    assert.equal(tagsMatch("Sport", "Sports"), false);
  });

  test("treats empty strings as equal to themselves and unequal to anything else", () => {

    assert.equal(tagsMatch("", ""), true);
    assert.equal(tagsMatch("", "Sports"), false);
  });

  test("treats whitespace as significant (tag values are not auto-trimmed)", () => {

    // The trimming policy lives at the input boundary (parseTagInput); tagsMatch is a pure comparator and never normalizes whitespace itself.
    assert.equal(tagsMatch("Sports", "Sports "), false);
    assert.equal(tagsMatch(" Sports", "Sports "), false);
  });
});
