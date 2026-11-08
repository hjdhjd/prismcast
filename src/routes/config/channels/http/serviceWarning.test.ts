/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * serviceWarning.test.ts: Unit tests for buildServiceFilterWarning. The helper is the SSOT for the "service not in active filter" warning that the browse and
 * CRUD endpoints surface as a toast with a one-click enable action. Tests assert the skip paths (no active filter, the tag resolves but is already enabled, and a
 * channel on no service, whose "direct" tag the filter never hides) and the positive case where another tag is missing from the active filter, each read from the
 * channel's URL, and then the same answers read from a channel's profile through a user domain mapping on a temporary data directory.
 */
import { afterEach, beforeEach, describe, test } from "node:test";
import { mkdtemp, rm } from "node:fs/promises";
import assert from "node:assert/strict";
import { buildServiceFilterWarning } from "./serviceWarning.ts";
import { initializeDataDir } from "../../../../config/paths.ts";
import { mutateProfiles } from "../../../../config/userProfiles.ts";
import os from "node:os";
import path from "node:path";
import { setEnabledServices } from "../../../../config/services.ts";

describe("buildServiceFilterWarning", () => {

  let originalEnabled: string[];

  beforeEach(() => {

    // Reset the filter to empty for a clean baseline. These tests set their own filter per case and never depend on inheriting outer state, so the baseline is
    // unconditionally the empty "show everything" filter. setEnabledServices defensively copies, so it's safe to pass this fresh array.
    originalEnabled = [];
    setEnabledServices(originalEnabled);
  });

  afterEach(() => {

    // Reset the filter back to empty so other test files in the same run aren't perturbed by the per-case filters set here.
    setEnabledServices(originalEnabled);
  });

  test("returns undefined when no filter is active (every service is visible)", () => {

    // Boundary: empty filter is the "show everything" sentinel. The helper must short-circuit before the tag lookup since there's nothing to warn about.
    setEnabledServices([]);

    assert.equal(buildServiceFilterWarning({ url: "https://www.hulu.com/live" }), undefined);
  });

  test("returns undefined when the URL's tag is already in the active filter", () => {

    // The user is adding a Hulu channel and Hulu is already enabled - no warning needed.
    setEnabledServices(["hulu"]);

    assert.equal(buildServiceFilterWarning({ url: "https://www.hulu.com/live" }), undefined);
  });

  test("returns a warning with serviceLabel and serviceTag when the tag is missing from the active filter", () => {

    // Filter has only Sling enabled, but the user is adding a Hulu channel. The warning should surface so the client can offer a one-click enable.
    setEnabledServices(["sling"]);

    const warning = buildServiceFilterWarning({ url: "https://www.hulu.com/live" });

    assert.ok(warning, "warning should be returned for a missing tag");
    assert.equal(warning.serviceTag, "hulu", "tag derived from the URL's domain config");
    assert.equal(warning.serviceLabel, "Hulu", "label is the human-readable display name");
  });

  test("returns undefined for a 'direct' service tag even when a filter is active", () => {

    // Direct (no service overlay) is implicitly always enabled - the filter logic never hides direct channels. The helper must skip the warning for direct tags
    // even when an active filter wouldn't include 'direct'.
    setEnabledServices([ "hulu", "yttv" ]);

    // An unregistered domain reads the "direct" tag, which is enabled under every filter.
    const warning = buildServiceFilterWarning({ url: "https://no-such-service-domain.invalid/live" });

    assert.equal(warning, undefined, "direct tag must never produce a warning");
  });

  test("returns undefined for a URL no domain entry answers, which reads the direct tag", () => {

    // Boundary: an unparseable URL produces an undefined domain config, which reads the "direct" tag as an unregistered domain does.
    setEnabledServices(["hulu"]);

    assert.equal(buildServiceFilterWarning({ url: "" }), undefined, "empty URL produces no warning");
  });
});

describe("buildServiceFilterWarning on a channel's profile", () => {

  /* A user domain mapping gives a profile its service, on a data directory of each row's own. The channels sit on a URL whose domain no mapping and no builtin entry
   * answers, or on a builtin service's domain, so a row that read the URL alone would answer differently from one that reads the profile first.
   */
  const UNMAPPED_URL = "https://unmapped.example.test/watch";

  let dir: string;

  beforeEach(async () => {

    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-warning-test-"));
    initializeDataDir(dir);

    await mutateProfiles((data) => {

      data.domains["direct.example.test"] = { profile: "directProfile", serviceTag: "direct" };
      data.domains["mapped.example.test"] = { profile: "mappedProfile", service: "Mapped Service", serviceTag: "mappedservice" };
    });
  });

  // The filter and the module's mappings are cleared and the data directory pointed back at os.tmpdir(), a directory that exists, before the row's directory is removed.
  afterEach(async () => {

    await mutateProfiles((data) => {

      data.domains = {};
    });

    setEnabledServices([]);
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  test("warns of the profile's service when the filter leaves it out, on a URL that reads the direct tag", () => {

    setEnabledServices(["hulu"]);

    assert.deepEqual(buildServiceFilterWarning({ profile: "mappedProfile", url: UNMAPPED_URL }), { serviceLabel: "Mapped Service", serviceTag: "mappedservice" });
  });

  test("warns of nothing when the filter enables the profile's service, on a URL whose own service it leaves out", () => {

    setEnabledServices(["mappedservice"]);

    assert.equal(buildServiceFilterWarning({ profile: "mappedProfile", url: "https://www.hulu.com/live" }), undefined);
  });

  test("warns of the URL's service when no domain mapping names the profile", () => {

    setEnabledServices(["mappedservice"]);

    assert.deepEqual(buildServiceFilterWarning({ profile: "unmappedProfile", url: "https://www.hulu.com/live" }), { serviceLabel: "Hulu", serviceTag: "hulu" });
  });

  test("warns of nothing for a mapping that gives the profile the direct tag", () => {

    setEnabledServices(["mappedservice"]);

    assert.equal(buildServiceFilterWarning({ profile: "directProfile", url: "https://www.hulu.com/live" }), undefined);
  });
});
