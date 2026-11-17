/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.sourceKey.test.ts: Tests that a tune carries the source validateChannel chose. initializeStream takes the sources validation read, setup is handed the first
 * one's key, the stream records its attempt on that source, and every input of the success mark reads the source validation chose before setup starts: the auth
 * domain the mark is filed under, whether the source is on a channel website, and the provider whose validateTune decides whether the tune proves a login. A write
 * while the tune runs therefore moves none of them, which is what a pretune attempt after a delay and a save during a slow setup both depend on. A play on a
 * channel website records its played result and proves no login, so its domain takes no entry, while a subscription service's play still verifies its domain.
 *
 * The rows drive the real registration, segmenter attachment and success mark through initializeStream, with its collaborators substituted at their
 * InitializeStreamDeps port, so no Chrome is involved. The substituted setup records what it was handed, answers with a real capture session over a stream double,
 * and runs whatever a row asks of the moment setup is in progress. Every row unwinds what the registration registered.
 */
import type { StreamSetupOptions, StreamSetupResult } from "./setup.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { flushHealthStateNow, getDomainAuthState, getHealthSnapshot, loadHealthState, subscribeToHealth } from "../config/health.ts";
import { getAuthDomainForChannel, setChannelSources, setServiceOrder } from "../config/services.ts";
import { initializeStream, validateChannel } from "./hls.ts";
import { initializeUserChannels, mutateChannels, promoteSource } from "../config/userChannels.ts";
import { makeAfterSetupDeps, makePlayedSetupResult } from "../testing.helpers.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { HealthEvent } from "../config/health.ts";
import type { InitializeStreamDeps } from "./hls.ts";
import type { SourceAttempt } from "./registry.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { deleteChannelStreamId } from "./lifecycle.ts";
import { getAbortController } from "../utils/index.ts";
import { getStream } from "./registry.ts";
import { getStreamStatus } from "./statusEmitter.ts";
import { initializeDataDir } from "../config/paths.ts";
import { mutateProfiles } from "../config/userProfiles.ts";
import os from "node:os";
import path from "node:path";
import { readChannelRecord } from "../routes/config/channels/table.ts";
import { resetSourceDemotion } from "../config/demotion.ts";
import { systemClock } from "homebridge-plugin-utils";

// Every row starts with an empty demotion memory and leaves one, because a source a row's tune fails is tried last by every later tune in the process.
beforeEach(() => {

  resetSourceDemotion();
});

afterEach(() => {

  resetSourceDemotion();
});

// What each row's setups were handed, and the unwinding each one owes.
let handed: StreamSetupOptions[] = [];
let unwinds: (() => void)[] = [];

/**
 * Builds the collaborators a row's tune reaches: a setup that records its options, runs the row's moment, and answers with what the registration needs to complete,
 * and the collaborators after setup, which no row here reaches: a native coordinator that finds no manifest viable, and a tab replacement whose establishment
 * fails.
 * @param during - What the row does while setup is in progress.
 * @returns The substituted collaborators.
 */
function makeDeps(during: () => Promise<void> | void = (): void => { /* Most rows do nothing during setup. */ }): InitializeStreamDeps {

  return {

    ...makeAfterSetupDeps(systemClock),
    clock: systemClock,
    setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

      handed.push(options);
      await during();

      const { result, unwind } = makePlayedSetupResult(options);

      unwinds.push(unwind);

      return result;
    }
  };
}

// A Sling guide URL, for a row's user-keyed source on a provider whose validateTune refuses a channel its empty cache has not read.
const SLING_URL = "https://watch.sling.com/dashboard/grid_guide/grid_guide_a_z";

/**
 * Stores a user-keyed source on a channel and names it first, as a user who added and chose it holds it. Its selector of its own keeps it from folding into an entry the
 * channel's group holds.
 * @param canonicalKey - The channel.
 * @param sourceKey - The source's key.
 * @param url - The source's URL.
 * @param profile - The source's profile, when it carries one.
 */
async function seedSource(canonicalKey: string, sourceKey: string, url: string, profile?: string): Promise<void> {

  await mutateChannels((data) => {

    data.channels[sourceKey] = { canonicalKey, channelSelector: "Own Spelling", ...(profile ? { profile } : {}), url };
    data.channelSources[canonicalKey] = { first: [sourceKey] };
  });
}

/**
 * Lands a real delete of a stored source.
 * @param sourceKey - The source's key.
 */
async function removeSource(sourceKey: string): Promise<void> {

  await mutateChannels((data) => {

    Reflect.deleteProperty(data.channels, sourceKey);
  });
}

/**
 * Lands a real domain mapping, which puts a binding carrying the profile on a service with no provider module.
 * @param profile - The profile to map.
 */
async function mapProfile(profile: string): Promise<void> {

  await mutateProfiles((data) => {

    data.domains["mapped.example.test"] = { profile, service: "Mapped Service", serviceTag: "mappedservice" };
  });
}

describe("initializeStream - a tune's marks name the source validation chose", () => {

  let dir: string;

  beforeEach(async () => {

    handed = [];
    unwinds = [];
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-source-key-test-"));
    initializeDataDir(dir);
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
  });

  afterEach(async () => {

    for(const unwind of unwinds) {

      unwind();
    }

    for(const key of [ "abc", "amcthrillers", "cnbc", "cnn", "espn", "play-source-key" ]) {

      deleteChannelStreamId(key);
    }

    setChannelSources({});
    setServiceOrder([]);
    await flushHealthStateNow();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Validates a channel and tunes it, as a route does, with the row's moments run between the two and during setup.
   * @param channelName - The channel to tune.
   * @param moments - What the row does after validation and during setup.
   * @param moments.afterValidation - What the row does between validation and the tune.
   * @param moments.duringSetup - What the row does while setup is in progress.
   * @returns The source validation chose.
   */
  async function tune(channelName: string, moments: { afterValidation?: () => Promise<void> | void; duringSetup?: () => Promise<void> | void } = {}): Promise<string> {

    const validation = validateChannel(channelName);

    assert.ok(validation.valid, "precondition: the channel validates");

    await moments.afterValidation?.();

    const streamId = await initializeStream({ channelName, clientAddress: null, sources: validation.sources },
      makeDeps(moments.duringSetup));

    assert.notEqual(streamId, null, "the tune completes");

    return validation.sources[0].key;
  }

  test("setup is handed the source the tune reaches, the mark names its domain, and the channel's record names the source", async () => {

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    const sourceKey = await tune("abc");
    const domain = getAuthDomainForChannel("abc-hulu");

    assert.equal(sourceKey, "abc-hulu");
    assert.equal(handed[0]?.sourceKey, "abc-hulu", "setup reads the source validation chose");
    assert.equal(handed[0].channelName, "abc", "the stream keeps the channel's own key");
    assert.equal(getDomainAuthState(domain)?.status, "verified", "the tuned source's domain is signed in");
    assert.equal(readChannelRecord("abc")?.source, "abc-hulu", "the channel's record names the source it played on");
  });

  test("the stream records its attempt on the source from the attempt's start, settled as played when setup returns, its URL the source's", async () => {

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    // What the entry holds while setup runs, copied, since the attempt the entry records is the one object its settle writes into.
    const during: { attempts: SourceAttempt[]; url: string }[] = [];
    const sourceKey = await tune("abc", { duringSetup: (): void => {

      const pending = getStream(handed[0]?.numericStreamId ?? 0);

      if(pending) {

        during.push({ attempts: pending.sourceAttempts.map((attempt) => ({ ...attempt })), url: pending.url });
      }
    } });
    const attempts = getStream(handed[0]?.numericStreamId ?? 0)?.sourceAttempts ?? [];

    assert.equal(sourceKey, "abc-hulu", "precondition: the tune reaches the Hulu source");
    assert.deepEqual(during[0]?.attempts.map(({ key, outcome, settledAt }) => ({ key, outcome, settledAt })), [{ key: "abc-hulu", outcome: null, settledAt: null }],
      "the attempt is recorded as it begins and stands unsettled while setup runs");
    assert.equal(during[0].url, handed[0]?.url, "the entry's URL is the attempt's from its start");
    assert.deepEqual(attempts.map(({ key, outcome }) => ({ key, outcome })), [{ key: "abc-hulu", outcome: { kind: "played" } }],
      "the tune made one attempt, which played");
    assert.ok((attempts[0]?.settledAt ?? 0) >= (attempts[0]?.startedAt ?? Number.POSITIVE_INFINITY), "settling once setup returned");
    assert.equal(during[0].attempts[0]?.url, handed[0]?.url, "the record carries the URL the attempt tunes from its start");
    assert.deepEqual(getStreamStatus(handed[0]?.numericStreamId ?? 0)?.sourceAttempts, [{ icon: attempts[0]?.icon, label: attempts[0]?.label, phrase: null,
      settledAt: attempts[0]?.settledAt, startedAt: attempts[0]?.startedAt }], "and the stream's first status lists the attempt by its record");
  });

  test("setup is handed a signal the termination controller the stream's registration registered ends", async () => {

    let registered: AbortController | undefined;

    await tune("abc", { duringSetup: (): void => { registered = getAbortController(handed[0]?.streamId ?? ""); } });

    const [setup] = handed;

    assert.ok(registered && setup, "the stream's controller was registered before its setup ran");
    assert.equal(setup.signal.aborted, false, "precondition: the signal setup was handed is live");

    registered.abort();

    assert.equal(setup.signal.aborted, true, "and the stream's one controller ends it");
  });

  test("setup is told the replacement closes first for a source on a service declaring a limit of one stream, and not for a source on another", async () => {

    // DirecTV's provider declares that an account holds one stream, and Hulu's declares no limit, so each tune's replacement reads the provider its own URL names.
    setChannelSources({ abc: { first: ["abc-directv"] } });

    assert.equal(await tune("abc"), "abc-directv", "precondition: the tune reaches the DirecTV source");
    assert.equal(handed[0]?.replacementClosesFirst, true, "a source on a one-stream service closes first");

    for(const unwind of unwinds.splice(0)) {

      unwind();
    }

    deleteChannelStreamId("abc");
    setChannelSources({ abc: { first: ["abc-hulu"] } });

    assert.equal(await tune("abc"), "abc-hulu", "precondition: the tune reaches the Hulu source");
    assert.equal(handed[1]?.replacementClosesFirst, false, "and a source on a service declaring no limit builds before its swap");
  });

  test("a reorder between validation and the tune leaves the marks on the domain the tune reached, as a pretune's later attempt does", async () => {

    const hulu = getAuthDomainForChannel("abc-hulu");
    const yttv = getAuthDomainForChannel("abc-yttv");

    assert.notEqual(hulu, yttv, "precondition: the two sources are on different domains");

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    await tune("abc", { afterValidation: () => { setChannelSources({ abc: { first: ["abc-yttv"] } }); } });

    assert.equal(getDomainAuthState(hulu)?.status, "verified", "the domain the tune reached is signed in");
    assert.equal(readChannelRecord("abc")?.source, "abc-hulu", "the channel's record names it, the source the tune reached");
    assert.equal(getDomainAuthState(yttv), null, "the new first source's domain has proved nothing");
    assert.equal(handed[0]?.sourceKey, "abc-hulu", "setup was handed the source validation chose");
  });

  test("a reorder during setup leaves the tune check on the tuned source's provider, which withholds the mark", async () => {

    // Sling's validateTune vouches only for a paid channel it has read, and its cache holds none here, so a tune on Sling proves no login. The channel's other source
    // has no validateTune, so a re-resolve at success would read that provider and mark the domain.
    const sling = getAuthDomainForChannel("amcthrillers");

    assert.equal(await tune("amcthrillers", { duringSetup: () => { setChannelSources({ amcthrillers: { first: ["amcthrillers-yttv"] } }); } }), "amcthrillers");

    assert.equal(getDomainAuthState(sling), null, "the tune on the tuned source's provider proved no login");
    assert.equal(readChannelRecord("amcthrillers")?.status, "success", "the tune itself succeeded");
  });

  test("a reorder during setup leaves the tune check on the tuned source's provider, which gives the mark", async () => {

    // The tuned source's provider has no validateTune, so the tune proves a login whatever Sling, the new first source's provider, would say.
    const yttv = getAuthDomainForChannel("amcthrillers-yttv");

    setChannelSources({ amcthrillers: { first: ["amcthrillers-yttv"] } });

    await tune("amcthrillers", { duringSetup: () => { setChannelSources({}); } });

    assert.equal(getDomainAuthState(yttv)?.status, "verified", "the tuned source's domain is signed in");
  });

  test("a real channels write reordering the channel during setup leaves the marks on the source the tune reached", async () => {

    const hulu = getAuthDomainForChannel("abc-hulu");
    const yttv = getAuthDomainForChannel("abc-yttv");

    await mutateChannels((data) => { promoteSource(data, "abc", "abc-hulu"); });

    await tune("abc", { duringSetup: async () => { await mutateChannels((data) => { promoteSource(data, "abc", "abc-yttv"); }); } });

    assert.equal(handed[0]?.sourceKey, "abc-hulu", "setup was handed the source validation chose");
    assert.equal(getDomainAuthState(hulu)?.status, "verified", "the domain the tune reached is signed in");
    assert.equal(readChannelRecord("abc")?.source, "abc-hulu", "the channel's record names it");
    assert.equal(getDomainAuthState(yttv), null, "the new first source's domain has proved nothing");
  });

  test("a source removed between validation and the tune files the marks under the domain it tuned, as a pretune's later attempt does", async () => {

    await seedSource("abc", "abc-mine", "https://www.hulu.com/watch/abc-mine");

    await tune("abc", { afterValidation: async () => { await removeSource("abc-mine"); } });

    assert.equal(getDomainAuthState("hulu.com")?.status, "verified", "the domain the tune reached is signed in");
    assert.equal(getHealthSnapshot().sources["abc-mine"]?.domain, "hulu.com", "the source's result is filed under the domain it tuned");
    assert.equal(getDomainAuthState(""), null, "nothing is filed under an empty domain");
  });

  test("a source removed during setup leaves the tune check on the tuned source's provider, which withholds the mark", async () => {

    await seedSource("abc", "abc-mine", SLING_URL);

    await tune("abc", { duringSetup: async () => { await removeSource("abc-mine"); } });

    assert.equal(getDomainAuthState("sling.com"), null, "the tune on the tuned source's provider proved no login");
    assert.equal(getHealthSnapshot().sources["abc-mine"]?.outcome, "played", "the tune itself played");
  });

  test("a domain mapping written during setup leaves the tune check on the service the tune read, which withholds the mark", async () => {

    // The profile names no service until the row's write maps it to one with no provider, so a read at success would give the mark that Sling withholds.
    await seedSource("abc", "abc-mine", SLING_URL, "standard");

    await tune("abc", { duringSetup: async () => { await mapProfile("standard"); } });
    await mutateProfiles((data) => { Reflect.deleteProperty(data.domains, "mapped.example.test"); });

    assert.equal(getDomainAuthState("sling.com"), null, "the tune on the tuned source's provider proved no login");
  });

  test("a domain mapping written during setup leaves the play on the channel website the attempt read, which writes no domain entry", async () => {

    // The profile names no service until the row's write maps it to one with no provider, so a read at the play would find the mapped service, which is no
    // channel website, and would verify the untagged site the attempt started on.
    await seedSource("abc", "abc-mine", "https://www.case-network.test/live", "standard");

    await tune("abc", { duringSetup: async () => { await mapProfile("standard"); } });
    await mutateProfiles((data) => { Reflect.deleteProperty(data.domains, "mapped.example.test"); });

    const played = getHealthSnapshot().sources["abc-mine"];

    assert.equal(played?.outcome, "played", "the tune itself played");
    assert.equal(played.domain, "case-network.test", "under the domain it tuned");
    assert.equal(getDomainAuthState("case-network.test"), null, "which takes no entry, as the attempt's start read the site as a channel website");
  });

  /**
   * Tunes a channel and answers the success events the health store emitted meanwhile, each read as the source it names and the domain it verified.
   * @param channelName - The channel to tune.
   * @returns The source the tune reached, and each success event's source and domain.
   */
  async function tuneForSuccesses(channelName: string): Promise<{ events: Pick<HealthEvent, "domain" | "source">[]; sourceKey: string }> {

    const events: HealthEvent[] = [];
    const unsubscribe = subscribeToHealth((event) => {

      events.push(event);
    });

    try {

      const sourceKey = await tune(channelName);

      return { events: events.filter(({ status }) => status === "success").map(({ domain, source }) => ({ domain, source })), sourceKey };
    } finally {

      unsubscribe();
    }
  }

  test("a play on an untagged channel website records its played result and no domain entry, its one event naming the source with no domain", async () => {

    setChannelSources({ cnn: { first: ["cnn"] } });

    const { events, sourceKey } = await tuneForSuccesses("cnn");

    assert.equal(sourceKey, "cnn", "precondition: the tune reaches CNN's own site");
    assert.deepEqual(events, [{ domain: "", source: "cnn" }], "one success event, naming the source and no domain");
    assert.equal(getDomainAuthState("cnn.com"), null, "the site's domain takes no entry");
    assert.equal(getHealthSnapshot().sources["cnn"]?.outcome, "played", "while the source records its play");
  });

  test("a play on USA Network's row, a channel website carrying a service tag, records its played result and no domain entry", async () => {

    setChannelSources({ cnbc: { first: ["cnbc-usa"] } });

    const { events, sourceKey } = await tuneForSuccesses("cnbc");

    assert.equal(sourceKey, "cnbc-usa", "precondition: the tune reaches the USA Network source");
    assert.deepEqual(events, [{ domain: "", source: "cnbc-usa" }], "one success event, naming the source and no domain");
    assert.equal(getDomainAuthState("usanetwork.com"), null, "the site's domain takes no entry");
    assert.equal(getHealthSnapshot().sources["cnbc-usa"]?.outcome, "played", "while the source records its play");
  });

  test("a play on a custom source on bare sling.com records its played result and writes nothing on Sling's state key", async () => {

    await seedSource("abc", "abc-mine", "https://sling.com/live");

    const { events, sourceKey } = await tuneForSuccesses("abc");

    assert.equal(sourceKey, "abc-mine", "precondition: the tune reaches the custom source");
    assert.deepEqual(events, [{ domain: "", source: "abc-mine" }], "one success event, naming the source and no domain");
    assert.equal(getDomainAuthState("sling.com"), null, "Sling's state key takes no entry");

    const played = getHealthSnapshot().sources["abc-mine"];

    assert.equal(played?.outcome, "played", "while the source records its play");
    assert.equal(played.domain, "sling.com", "under the domain it tuned");
  });

  test("a play on Disney+'s row and a play on a provider's source each still verify their domain", async () => {

    setChannelSources({ abc: { first: ["abc-hulu"] }, espn: { first: ["espn-disneyplus"] } });

    const disney = await tuneForSuccesses("espn");

    assert.equal(disney.sourceKey, "espn-disneyplus", "precondition: the tune reaches the Disney+ source");
    assert.deepEqual(disney.events, [{ domain: "disneyplus.com", source: "espn-disneyplus" }], "its success event verifies its domain");
    assert.equal(getDomainAuthState("disneyplus.com")?.status, "verified", "Disney+'s domain is signed in");

    const hulu = await tuneForSuccesses("abc");

    assert.equal(hulu.sourceKey, "abc-hulu", "precondition: the tune reaches the Hulu source");
    assert.deepEqual(hulu.events, [{ domain: "hulu.com", source: "abc-hulu" }], "its success event verifies its domain");
    assert.equal(getDomainAuthState("hulu.com")?.status, "verified", "Hulu's domain is signed in");
  });

  test("an ad-hoc stream carries no source, reads no domain and marks nothing", async () => {

    const streamId = await initializeStream({ channelName: "play-source-key", clientAddress: null, url: "https://example.test/live" }, makeDeps());

    assert.notEqual(streamId, null, "the tune completes");
    assert.equal(handed[0]?.sourceKey, undefined, "setup is handed no source");
    assert.equal(handed[0]?.channelName, undefined, "and no channel");
    assert.equal(handed[0]?.onDeliveredSize, undefined, "and its monitor is given no recorder");
    assert.deepEqual(getStream(handed[0]?.numericStreamId ?? 0)?.sourceAttempts, [], "and the stream records no source attempt");
    assert.equal(getDomainAuthState("example.test"), null, "the domain is not signed in");
  });
});
