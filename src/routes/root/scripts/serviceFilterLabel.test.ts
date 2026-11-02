/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceFilterLabel.test.ts: Unit tests for the single label function of the service filter button. serviceFilterLabel is read for the label each state of
 * the filter takes. The statement generateServiceFilterLabelDeclaration emits is run in a fresh realm holding nothing but the language's built-ins, as the
 * browser runs it inside the configuration script, so the label the page shows after a save is read against the one the server's toolbar renders, state by
 * state, and a body that reached past its parameter would fail to run there.
 */
import { describe, test } from "node:test";
import { generateServiceFilterLabelDeclaration, serviceFilterLabel } from "./serviceFilterLabel.ts";
import assert from "node:assert/strict";
import { runInNewContext } from "node:vm";

// Each state the service filter saves, with the label its button reads: the empty filter, the channel websites alone, and lists naming services.
const STATES: readonly { readonly enabledTags: readonly string[]; readonly label: string }[] = [

  { enabledTags: [], label: "All Services" },
  { enabledTags: ["direct"], label: "Channel websites only" },
  { enabledTags: ["hulu"], label: "Filtered" },
  { enabledTags: [ "hulu", "yttv" ], label: "Filtered" },
  { enabledTags: [ "direct", "hulu" ], label: "Filtered" }
];

describe("serviceFilterLabel", () => {

  test("names the empty filter All Services, the filter that enables every service", () => {

    assert.equal(serviceFilterLabel([]), "All Services");
  });

  test("names the filter of the channel-website tag alone Channel websites only", () => {

    assert.equal(serviceFilterLabel(["direct"]), "Channel websites only");
  });

  test("names any filter that names a service Filtered, beside the channel-website tag or not", () => {

    for(const enabledTags of [ ["hulu"], [ "hulu", "yttv" ], [ "direct", "hulu" ] ]) {

      assert.equal(serviceFilterLabel(enabledTags), "Filtered", "the filter " + JSON.stringify(enabledTags) + " reads Filtered");
    }
  });
});

describe("generateServiceFilterLabelDeclaration", () => {

  test("installs the function whose label the page reads, the server's label for every state (parity with the server's render)", () => {

    /* The configuration script holds this statement inside its IIFE and labels the button through the const it declares, so the row runs the statement the same
     * way in a fresh realm and reads the function it declares. Its label for each state must be the server's and the state's own: a branch dropped from the
     * one source fails here even though the page and the server would still agree.
     */
    const statement = generateServiceFilterLabelDeclaration();
    const shipped = runInNewContext("(function() {\n" + statement + "\n  return serviceFilterLabel;\n})()") as (enabledTags: readonly string[]) => string;

    assert.match(statement, /^ {2}const serviceFilterLabel = function serviceFilterLabel\(/, "the statement declares the const the configuration script calls");

    for(const { enabledTags, label } of STATES) {

      assert.equal(shipped(enabledTags), serviceFilterLabel(enabledTags), "the page and the server label " + JSON.stringify(enabledTags) + " alike");
      assert.equal(shipped(enabledTags), label, "the filter " + JSON.stringify(enabledTags) + " reads " + label);
    }
  });
});
