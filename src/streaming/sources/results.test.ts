/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * results.test.ts: Tests for the delivered-size recorder in results.ts. The recorder a channel stream's monitor reports to records a learned size and raises the newest
 * record on a raised one, each under the source and the domain it was built with, and asks for the source's fitted variants once per event, after the record is written.
 * A record or a raise writes the learned line at info only when it moves the source's learned size, naming the learned size it moved to, a learned event that leaves it
 * standing is noted at debug, and every line names a standard size by its label.
 *
 * The rows hand the recorder an ask that records its calls, so no encode runs, and reload the health store empty when they end, because a settings save and the boot ask
 * for every learned source's variant.
 */

import { CHANNEL_KEY, DELIVERED, sourceDomain } from "./results.helpers.ts";
import type { Nullable, PixelSize } from "../../types/index.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { buildServiceGroups, getChannelSources, getFirstSource, getSourceDomain, setChannelSources } from "../../config/services/services.ts";
import { getLearnedSize, readSourceDelivery, recordDeliveredSize, recordSourceDelivery } from "../../config/services/health/sourceHealth.ts";
import type { DeliveredSizeEvent } from "../recovery/recovery.ts";
import { LOG } from "../../utils/index.ts";
import { PREDEFINED_CHANNELS } from "../../config/channels/catalog.ts";
import type { SourceRead } from "../../config/services/health/sourceHealth.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createDeliveredSizeRecorder } from "./results.ts";
import { resetSourceDemotion } from "../../config/services/demotion.ts";
import { useHealthStoreOnClock } from "../../config/services/health/healthFile.helpers.ts";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

describe("createDeliveredSizeRecorder: an observation event records under the stream's source and domain and asks for the source's variants", () => {

  // The lines the recorder writes: the learned line at info for an event that moves the source's learned size, and the repeat's line and the raise's under the
  // resolution debug category.
  const LEARNED_LINE = "Learned that this channel delivers %s.";
  const RAISED_LINE = "Raised the size %s delivers to %s.";
  const REPEAT_LINE = "The channel still delivers %s.";
  const RESOLUTION_CATEGORY = "recovery:resolution";

  // A standard size, which every line names by its label, "720p", where DELIVERED has no label and keeps its dimensions.
  const STANDARD: PixelSize = { height: 720, width: 1280 };

  // The asks the recorder made, each with the learned size the store answered for the source at the moment of the ask.
  let asks: { learned: Nullable<PixelSize>; name: string }[];
  let disposeHealth: () => Promise<void>;

  // The channel a recorder's stream tuned its source as, whose binding a capture's frame rate is recorded under.
  const TUNED: SourceRead["channel"] = { url: "https://abc.com/live" };

  /**
   * Builds the recorder under test over an ask that records its calls.
   * @param domain - The domain the recorder files the source's records under.
   * @param sourceKey - The source the recorder files under. Defaults to the channel's own entry.
   * @param frameRate - The frame rate the stream's capture reports, null for a capture that has reported none.
   * @returns The recorder.
   */
  function makeRecorder(domain: string, sourceKey = CHANNEL_KEY, frameRate: Nullable<number> = null): (event: DeliveredSizeEvent) => void {

    return createDeliveredSizeRecorder({

      ask: async (name): Promise<void> => {

        asks.push({ learned: getLearnedSize(name, domain), name });
      },
      channel: TUNED,
      domain,
      readFrameRate: () => frameRate,
      sourceKey
    });
  }

  /**
   * Answers the calls among a mocked logger method's recorded calls whose first argument is the given one, in the order they were logged: an info line's
   * message, or a debug line's category.
   * @param calls - The mock's recorded calls.
   * @param first - The first argument to collect the calls of.
   * @returns Each matching call's arguments.
   */
  function callsOpeningWith(calls: readonly { readonly arguments: readonly unknown[] }[], first: string): unknown[][] {

    return calls.filter((call) => call.arguments[0] === first).map((call) => [...call.arguments]);
  }

  beforeEach(async () => {

    asks = [];
    disposeHealth = await useHealthStoreOnClock(new TestClock());
  });

  afterEach(async () => {

    await disposeHealth();

    // The helper loads the store from a fresh, empty directory, so establishing it once more and disposing of it at once leaves no record behind for a later row.
    await (await useHealthStoreOnClock(new TestClock()))();
  });

  test("a learned event records the size under the stream's domain and asks once, after the record is written", (t) => {

    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "the size is learned under the domain");
    assert.deepEqual(asks, [{ learned: DELIVERED, name: CHANNEL_KEY }], "one ask for the source, which found the record already written");

    /* The learned line names a size with no standard label by its dimensions, width first, the form every resolution in the codebase takes, so a size rendered
     * height first fails here.
     */
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "1024x576" ]], "the learned line names the delivered size once");
  });

  test("a learned event on a domain the source holds no record on writes the learned line once, naming a standard size by its label", (t) => {

    // The source's record is on another domain, the service its URL named before, so the stream's domain holds no learned size and the size learned there moves
    // it.
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, "elsewhere.test", STANDARD);

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the size is learned under the stream's domain");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names 1280x720 by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event below the source's learned size is noted at debug rather than info, alternating or repeating, and is still recorded and asks", (t) => {

    /* The learned size is the larger record, so a stream that delivers the standard size alternates below it and the next one repeats it, and neither moves the
     * size the capture surface reads. Each is recorded all the same, because every healthy stream adds to the history, and each asks once.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();
    const largest: PixelSize = { height: 1080, width: 1920 };
    const recorder = makeRecorder(domain);
    const repeat = [ RESOLUTION_CATEGORY, REPEAT_LINE, "720p" ];

    recordDeliveredSize(CHANNEL_KEY, domain, largest);

    recorder({ kind: "learned", size: STANDARD });
    recorder({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), largest, "the learned size stands at the larger record");
    assert.deepEqual(asks, [ { learned: largest, name: CHANNEL_KEY }, { learned: largest, name: CHANNEL_KEY } ], "and each event asked once");
    assert.equal(info.mock.calls.length, 0, "nothing is written at info");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [ repeat, repeat ], "each is noted once at debug, by its label");
  });

  test("a learned event whose record drops the largest from a full history writes the learned line naming the size left, though it repeats the newest", (t) => {

    /* The history is full with the oldest record the largest, so the repeat's own record pushes that one out and leaves the repeated size the learned one, which
     * the capture surface then reads: a repeat that went unrecorded would leave the oldest standing, and a line that followed the newest record would stay at
     * debug.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    for(const size of [ { height: 1080, width: 1920 }, { height: 360, width: 640 }, STANDARD ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the repeat is recorded, so the oldest, largest record fell out");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names the learned size by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event above the source's learned size writes the learned line naming it", (t) => {

    // The newest record is the learned size, and the standard size covers more pixels, so the learn's own record moves the learned size to it.
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const debug = t.mock.method(LOG, "debug", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, domain, DELIVERED);

    makeRecorder(domain)({ kind: "learned", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the size is recorded as the learned size");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(callsOpeningWith(info.mock.calls, LEARNED_LINE), [[ LEARNED_LINE, "720p" ]], "the learned line names the new size by its label, once");
    assert.deepEqual(callsOpeningWith(debug.mock.calls, RESOLUTION_CATEGORY), [], "and no repeat is noted at debug");
  });

  test("a learned event opens a record of its own, so the oldest of a full history falls out", () => {

    /* A learned size is a new stream's record, appended beside the source's recent ones, so with the history full the oldest - here the largest - is dropped
     * and the source's learned size becomes the largest of what remains. A learn that lifted the newest record instead would keep the oldest standing.
     */
    const domain = sourceDomain();

    for(const size of [ { height: 1080, width: 1920 }, { height: 360, width: 640 }, { height: 480, width: 854 } ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "the oldest record fell out, leaving the learned size the largest");
    assert.equal(asks.length, 1, "and one ask followed");
  });

  test("a raised event lifts the newest record rather than opening another, asks once, and writes no learned line while the learned size stands", (t) => {

    /* A full history with the oldest record the largest: a raise lifts the newest in place and keeps every record, so the largest still stands, where a new record would
     * push the oldest out of the store's history and leave the raised size as the largest. The learned size stands, so the raise writes its debug line alone.
     */
    const info = t.mock.method(LOG, "info", () => { /* Captured via the mock. */ });
    const domain = sourceDomain();
    const largest: PixelSize = { height: 1080, width: 1920 };

    for(const size of [ largest, { height: 360, width: 640 }, { height: 480, width: 854 } ]) {

      recordDeliveredSize(CHANNEL_KEY, domain, size);
    }

    makeRecorder(domain)({ kind: "raised", size: { height: 540, width: 960 } });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), largest, "the oldest, largest record still stands");
    assert.deepEqual(asks, [{ learned: largest, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.equal(info.mock.calls.length, 0, "with nothing written at info");
  });

  test("a raised event past the source's learned size writes its debug line and then the learned line, each naming a standard size by its label", (t) => {

    // The debug and info loggers write into one sequence, so the row reads the order the recorder wrote its lines in as well as their words.
    const lines: unknown[][] = [];

    t.mock.method(LOG, "debug", (...args: unknown[]) => { lines.push([ "debug", ...args ]); });
    t.mock.method(LOG, "info", (...args: unknown[]) => { lines.push([ "info", ...args ]); });

    const domain = sourceDomain();

    recordDeliveredSize(CHANNEL_KEY, domain, DELIVERED);

    makeRecorder(domain)({ kind: "raised", size: STANDARD });

    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), STANDARD, "the raise lifted the record to the size");
    assert.deepEqual(asks, [{ learned: STANDARD, name: CHANNEL_KEY }], "and one ask for the source followed");
    assert.deepEqual(lines, [ [ "debug", RESOLUTION_CATEGORY, RAISED_LINE, CHANNEL_KEY, "720p" ], [ "info", LEARNED_LINE, "720p" ] ],
      "the raised line, then the learned line, each naming 1280x720 by its label, once");
  });

  test("a recorder files under the source and domain it was built with, whatever the selection reads when the event arrives, leaving other sources' records", () => {

    /* abc's Hulu variant is on hulu.com, so a recorder built for a stream tuning that variant files under the variant and hulu.com. The selection then moves
     * back to abc's own entry before the event arrives, and the record still lands under the variant, the source the stream was delivered from, while the
     * record abc's own entry holds on its own domain stands beside it.
     */
    const originalSelections = getChannelSources();

    // A selection ranks only a source its group lists, so the catalog's groups stand behind this row.
    buildServiceGroups(PREDEFINED_CHANNELS);

    try {

      setChannelSources({ abc: { first: ["abc-hulu"] } });

      const domain = getSourceDomain(getFirstSource(CHANNEL_KEY));

      assert.equal(domain, "hulu.com", "precondition: the selection resolves the channel to the Hulu variant's domain");

      recordDeliveredSize(CHANNEL_KEY, sourceDomain(), STANDARD);

      const recorder = makeRecorder(domain, "abc-hulu");

      setChannelSources(originalSelections);

      assert.notEqual(getSourceDomain(getFirstSource(CHANNEL_KEY)), domain,
        "precondition: with the selection moved back, the channel resolves to another domain");

      recorder({ kind: "learned", size: DELIVERED });

      assert.deepEqual(getLearnedSize("abc-hulu", "hulu.com"), DELIVERED, "the size is learned under the source and the domain the recorder was built with");
      assert.deepEqual(getLearnedSize(CHANNEL_KEY, sourceDomain()), STANDARD, "and the channel's own entry keeps the record it learned on its own domain");
      assert.deepEqual(asks.map(({ name }) => name), ["abc-hulu"], "and the ask names the source");
    } finally {

      setChannelSources(originalSelections);
      buildServiceGroups({});
    }
  });

  test("a learned event records the frame rate the capture reports into the source's capture delivery, and a raised event records none", () => {

    // The source's establishment captured, so its delivery waits on the rate its first minute measures, the moment the learned event reports.
    const domain = sourceDomain();
    const read = { channel: TUNED, domain };

    recordSourceDelivery(CHANNEL_KEY, read, { mode: "capture" });
    makeRecorder(domain, CHANNEL_KEY, 30)({ kind: "learned", size: DELIVERED });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, 30, "the learned event records the rate the capture reports");

    makeRecorder(domain, CHANNEL_KEY, 60)({ kind: "raised", size: STANDARD });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, 30, "and a raise later in the stream leaves it");
  });

  test("a learned event while the capture has reported no frame rate records none, and the size is learned as ever", () => {

    const domain = sourceDomain();
    const read = { channel: TUNED, domain };

    recordSourceDelivery(CHANNEL_KEY, read, { mode: "capture" });
    makeRecorder(domain)({ kind: "learned", size: DELIVERED });

    assert.equal(readSourceDelivery(CHANNEL_KEY, read)?.frameRate, null, "no rate is recorded");
    assert.deepEqual(getLearnedSize(CHANNEL_KEY, domain), DELIVERED, "while the size is learned");
  });
});
