/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * hls.sourceKey.test.ts: Tests that a tune carries the source validateChannel chose. initializeStream takes the source's key beside the channel, setup is handed it,
 * and both halves of the success mark read the channel validation chose before setup starts: the auth domain the mark is filed under and the provider whose validateTune
 * decides whether the tune proves a login. A write while the tune runs therefore moves neither, which is what a pretune attempt after a delay and a save during a slow
 * setup both depend on.
 *
 * The rows drive the real registration, segmenter attachment and success mark through initializeStream, with the setup collaborator substituted at its
 * InitializeStreamDeps port, so no Chrome is involved. The substituted setup records what it was handed, answers with a real capture session over a stream double,
 * and runs whatever a row asks of the moment setup is in progress. Every row unwinds what the registration registered.
 */
import type { CaptureStream, VideoClock } from "../capture/index.ts";
import type { StreamSetupOptions, StreamSetupResult } from "./setup.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { flushHealthStateNow, getChannelHealth, getDomainAuthState, loadHealthState } from "../config/health.ts";
import { getAuthDomainForChannel, setChannelSources, setServiceOrder } from "../config/services.ts";
import { initializeStream, validateChannel } from "./hls.ts";
import { initializeUserChannels, mutateChannels, promoteSource } from "../config/userChannels.ts";
import { mkdtemp, rm } from "node:fs/promises";
import type { InitializeStreamDeps } from "./hls.ts";
import type { Page } from "puppeteer-core";
import { PassThrough } from "node:stream";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { createCaptureSession } from "./captureSession.ts";
import { deleteChannelStreamId } from "./lifecycle.ts";
import { initializeDataDir } from "../config/paths.ts";
import { makeProfile } from "../config/profiles.helpers.ts";
import { mutateProfiles } from "../config/userProfiles.ts";
import os from "node:os";
import path from "node:path";
import { unregisterStream } from "./registry.ts";

// What each row's setups were handed, and the unwinding each one owes.
let handed: StreamSetupOptions[] = [];
let unwinds: (() => void)[] = [];

/**
 * Builds the setup collaborator a row's tune reaches: it records its options, runs the row's moment, and answers with what the registration needs to complete.
 * @param during - What the row does while setup is in progress.
 * @returns The substituted collaborator.
 */
function makeDeps(during: () => Promise<void> | void = (): void => { /* Most rows do nothing during setup. */ }): InitializeStreamDeps {

  return {

    setupStream: async (options: StreamSetupOptions): Promise<StreamSetupResult> => {

      handed.push(options);
      await during();

      const stream = Object.assign(new PassThrough(), { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }),
        startSkewMs: Promise.withResolvers<number>().promise, stopped: Promise.withResolvers<undefined>().promise,
        videoClock: Promise.withResolvers<VideoClock>().promise }) as unknown as CaptureStream;
      const captureSession = createCaptureSession({ rawCaptureStream: stream });

      unwinds.push(() => {

        captureSession.dispose();
        unregisterStream(options.numericStreamId);
      });

      return {

        captureSession,
        channelName: options.channelName ?? null,
        cleanup: async (): Promise<void> => { /* Nothing was established. */ },
        directTune: false,
        manifestInterception: null,
        monitor: { dispose: (): void => { /* No monitor runs. */ } },
        numericStreamId: options.numericStreamId,
        page: {} as unknown as Page,
        probeIdentity: options.probeIdentity,
        profile: makeProfile(),
        profileName: "stub",
        serviceName: "Stub",
        streamId: options.streamId,
        url: options.url
      } as unknown as StreamSetupResult;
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

    for(const key of [ "abc", "amcthrillers", "play-source-key" ]) {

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

    const streamId = await initializeStream({ channel: validation.channel, channelName, clientAddress: null, sourceKey: validation.sourceKey,
      url: validation.channel.url }, makeDeps(moments.duringSetup));

    assert.notEqual(streamId, null, "the tune completes");

    return validation.sourceKey;
  }

  test("setup is handed the source the tune reaches, and the mark and the channel's health name its domain", async () => {

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    const sourceKey = await tune("abc");
    const domain = getAuthDomainForChannel("abc-hulu");

    assert.equal(sourceKey, "abc-hulu");
    assert.equal(handed[0]?.sourceKey, "abc-hulu", "setup reads the source validation chose");
    assert.equal(handed[0].channelName, "abc", "the stream keeps the channel's own key");
    assert.equal(getDomainAuthState(domain)?.status, "verified", "the tuned source's domain is signed in");
    assert.equal(getChannelHealth("abc", domain)?.status, "success", "the channel's health names that domain");
  });

  test("a reorder between validation and the tune leaves the marks on the domain the tune reached, as a pretune's later attempt does", async () => {

    const hulu = getAuthDomainForChannel("abc-hulu");
    const yttv = getAuthDomainForChannel("abc-yttv");

    assert.notEqual(hulu, yttv, "precondition: the two sources are on different domains");

    setChannelSources({ abc: { first: ["abc-hulu"] } });

    await tune("abc", { afterValidation: () => { setChannelSources({ abc: { first: ["abc-yttv"] } }); } });

    assert.equal(getDomainAuthState(hulu)?.status, "verified", "the domain the tune reached is signed in");
    assert.equal(getChannelHealth("abc", hulu)?.status, "success", "the channel's health names it");
    assert.equal(getDomainAuthState(yttv), null, "the new first source's domain has proved nothing");
    assert.equal(handed[0]?.sourceKey, "abc-hulu", "setup was handed the source validation chose");
  });

  test("a reorder during setup leaves the tune check on the tuned source's provider, which withholds the mark", async () => {

    // Sling's validateTune vouches only for a paid channel it has read, and its cache holds none here, so a tune on Sling proves no login. The channel's other source
    // has no validateTune, so a re-resolve at success would read that provider and mark the domain.
    const sling = getAuthDomainForChannel("amcthrillers");

    assert.equal(await tune("amcthrillers", { duringSetup: () => { setChannelSources({ amcthrillers: { first: ["amcthrillers-yttv"] } }); } }), "amcthrillers");

    assert.equal(getDomainAuthState(sling), null, "the tune on the tuned source's provider proved no login");
    assert.equal(getChannelHealth("amcthrillers", sling)?.status, "success", "the tune itself succeeded");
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
    assert.equal(getChannelHealth("abc", hulu)?.status, "success", "the channel's health names it");
    assert.equal(getDomainAuthState(yttv), null, "the new first source's domain has proved nothing");
  });

  test("a source removed between validation and the tune files the marks under the domain it tuned, as a pretune's later attempt does", async () => {

    await seedSource("abc", "abc-mine", "https://www.hulu.com/watch/abc-mine");

    await tune("abc", { afterValidation: async () => { await removeSource("abc-mine"); } });

    assert.equal(getDomainAuthState("hulu.com")?.status, "verified", "the domain the tune reached is signed in");
    assert.equal(getChannelHealth("abc", "hulu.com")?.status, "success", "the channel's health names it");
    assert.equal(getDomainAuthState(""), null, "nothing is filed under an empty domain");
  });

  test("a source removed during setup leaves the tune check on the tuned source's provider, which withholds the mark", async () => {

    await seedSource("abc", "abc-mine", SLING_URL);

    await tune("abc", { duringSetup: async () => { await removeSource("abc-mine"); } });

    assert.equal(getDomainAuthState("sling.com"), null, "the tune on the tuned source's provider proved no login");
    assert.equal(getChannelHealth("abc", "sling.com")?.status, "success", "the tune itself succeeded");
  });

  test("a domain mapping written during setup leaves the tune check on the service the tune read, which withholds the mark", async () => {

    // The profile names no service until the row's write maps it to one with no provider, so a read at success would give the mark that Sling withholds.
    await seedSource("abc", "abc-mine", SLING_URL, "fullscreenApi");

    await tune("abc", { duringSetup: async () => { await mapProfile("fullscreenApi"); } });
    await mutateProfiles((data) => { Reflect.deleteProperty(data.domains, "mapped.example.test"); });

    assert.equal(getDomainAuthState("sling.com"), null, "the tune on the tuned source's provider proved no login");
  });

  test("an ad-hoc stream carries no source, reads no domain and marks nothing", async () => {

    const streamId = await initializeStream({ channelName: "play-source-key", clientAddress: null, url: "https://example.test/live" }, makeDeps());

    assert.notEqual(streamId, null, "the tune completes");
    assert.equal(handed[0]?.sourceKey, undefined, "setup is handed no source");
    assert.equal(handed[0]?.channelName, undefined, "and no channel");
    assert.equal(handed[0]?.onDeliveredSize, undefined, "and its monitor is given no recorder");
    assert.equal(getDomainAuthState("example.test"), null, "the domain is not signed in");
  });
});
