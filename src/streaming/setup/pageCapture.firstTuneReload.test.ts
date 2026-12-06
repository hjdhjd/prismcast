/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * pageCapture.firstTuneReload.test.ts: Unit tests for firstTuneReload, which decides the tune that carries the first-tune reload option.
 */

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { firstTuneReload } from "./pageCapture.ts";
import { makeHandle } from "./channelPlayback.helpers.ts";

describe("firstTuneReload", () => {

  test("answers null for a tab replacement, so its tune never reloads", () => {

    // Traced path: a replacement re-establishes a page its stream already played, so the option that lets the video wait reload is withheld from it.
    const controller = new AbortController();

    assert.equal(firstTuneReload({ signal: controller.signal, tabReplacement: true }, null), null);
  });

  test("carries the interception's refusal and the stream signal on a first tune, and a null refusal when nothing observes it", () => {

    // Traced path: a first tune hands its tune the refusal promise of the interception observing it, by reference, beside the stream's own signal; a tune with
    // no interception (a capture-locked or DRM-cached channel) still takes the option, for the lapse trigger alone.
    const steps: string[] = [];
    const handle = makeHandle(steps);
    const controller = new AbortController();
    const observed = firstTuneReload({ signal: controller.signal }, handle);

    assert.equal(observed?.manifestRefusal, handle.manifestRefusal, "the interception's refusal promise is carried by reference");
    assert.equal(observed.signal, controller.signal, "beside the stream's signal");
    assert.deepEqual(firstTuneReload({ signal: controller.signal, tabReplacement: false }, null), { manifestRefusal: null, signal: controller.signal },
      "a tune nothing observes carries a null refusal");
    assert.deepEqual(steps, [], "the handle is read, never driven");
  });
});
