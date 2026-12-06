/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * generators.context.test.ts: Unit tests for the default GeneratorIO adapter's wiring. The generators in generators.ts are pure orchestrators over a GeneratorIO
 * and their suites hand them fakes, so none of them reads what the default adapter wires. This suite reads the adapter's process listing by identity
 * against the process inspector's listProcesses, so the listing the Windows stop's matcher reads is the real one, and an adapter wired to a listing of its own
 * fails here.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { createDefaultGeneratorIO } from "./generators.context.ts";
import { listProcesses } from "../utils/index.ts";

describe("createDefaultGeneratorIO - the process listing", () => {

  test("the process listing is the process inspector's own", () => {

    assert.equal(createDefaultGeneratorIO().listProcesses, listProcesses, "the listing the Windows stop's matcher reads is the process inspector's listProcesses");
  });
});
