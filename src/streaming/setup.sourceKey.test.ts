/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * setup.sourceKey.test.ts: Tests that setupStream reads the source its tune reaches for what it writes and what it names. A category selector resolved during a tune
 * is written to that source's own entry: never a key composed from the URL's domain, never a channel's original, whose :predefined key names no stored entry, and
 * never a source removed while the tune ran, because a selector with no URL could tune nothing. And a failed tune's sign-in guidance names the source by the label its
 * channel's list gives it, a custom source's its group's, and a key the list does not hold by the channel's own service, which a profile can set apart from the service
 * of the URL's domain, and it reads the domain of the source the attempt tuned, so an attempt is never told that a source it did not tune needs login. An
 * establishment told to read a channel website's TV provider link hands that to its tune, whose failure there marks the site at its link, and reads the site's own
 * network answers on the link from the tune's load until its initialization settles, a confirmed answer holding the link wall back.
 *
 * Everything runs through the CreatePageWithCaptureDeps collaborators the sibling setup suites use: a stub browser hands back a page that navigates without complaint,
 * and the capture acquisition returns a plain Readable, so no Chrome and no CDP are involved. The tune reaches the real selectChannel, where the Fox provider's
 * category resolver and its guide walk are the members a row substitutes: the resolver answers with a call sign, which fires the write, and the walk fails, which
 * ends the tune there. The link row substitutes the tile strategy's walk the same way, and its page answers the classification's reads.
 */
import type { Browser, HTTPResponse, Page } from "puppeteer-core";
import type { CaptureStream, VideoClock } from "../capture/index.ts";
import type { CreatePageWithCaptureDeps, StreamSetupOptions } from "./setup.ts";
import { PREDEFINED_SUFFIX, getResolvedChannel } from "../config/services.ts";
import type { PixelSize, ResolvedChannel } from "../types/index.ts";
import { StreamSetupError, setupStream } from "./setup.ts";
import { afterEach, beforeEach, describe, test } from "node:test";
import { flushHealthStateNow, getSignInState, loadHealthState, markSignInNeedsLogin } from "../config/health.ts";
import { initializeUserChannels, mutateChannels } from "../config/userChannels.ts";
import { initializeUserProfiles, mutateProfiles } from "../config/userProfiles.ts";
import { makeFakePage, makePageResponse } from "../testing.helpers.ts";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { CONFIG } from "../config/index.ts";
import { LOG } from "../utils/index.ts";
import { Readable } from "node:stream";
import { TestClock } from "homebridge-plugin-utils/testing";
import type { TestContext } from "node:test";
import assert from "node:assert/strict";
import { getProviderBySlug } from "../browser/channelSelection.ts";
import { initializeDataDir } from "../config/paths.ts";
import { makeStreamSettings } from "../config/streamSettings.helpers.ts";
import os from "node:os";
import path from "node:path";
import { registerStreamController } from "./registry.helpers.ts";
import { tileClickStrategy } from "../browser/tuning/tileClick.ts";

// The capture surface every establishment is handed.
const SURFACE: PixelSize = { height: 1080, width: 1920 };

// The call sign the substituted resolver answers with. Invented, as every local here is.
const CALL_SIGN = "WZZZ";

// What each row's tune failed with, and how many times the resolver answered, which is what fires the write.
interface TuneOutcome {

  failure: StreamSetupError;
  resolved: number;
}

// channels.json as a row reads it, with the channel records at the top level.
type ChannelsFile = Record<string, { channelSelector?: string; url?: string } | undefined>;

// What a stub page's evaluate answers, read by the page function it is handed.
type StubEvaluate = (fn: { name: string }) => Promise<unknown>;

/**
 * Builds a stub page that navigates without complaint and answers the handful of members the path to channel selection touches.
 * @param url - The URL the page reports.
 * @param evaluate - What the page's evaluate answers; nothing, unless a row reads the page.
 * @returns A stub page.
 */
function makeStubPage(url: string, evaluate: StubEvaluate = async (): Promise<unknown> => undefined): Page {

  return {

    close: async (): Promise<void> => { /* Nothing was opened. */ },
    evaluate,
    evaluateOnNewDocument: async (): Promise<void> => { /* The injected video-selector helper needs no real document on a stub. */ },
    goto: async (): Promise<undefined> => undefined,
    isClosed: (): boolean => false,
    mainFrame: (): unknown => ({ url: (): string => url }),
    off: (): void => { /* The stub delivers no page events. */ },
    on: (): void => { /* The stub delivers no page events. */ },
    setBypassCSP: async (): Promise<void> => { /* Nothing to bypass on a stub. */ },
    url: (): string => url
  } as unknown as Page;
}

/**
 * Builds the browser-boundary collaborators, each answering with the least the path to channel selection needs.
 * @param url - The URL the stub page reports.
 * @param evaluate - What the stub page's evaluate answers; nothing, unless a row reads the page.
 * @returns The collaborators.
 */
function makeDeps(url: string, evaluate?: StubEvaluate): CreatePageWithCaptureDeps {

  return {

    acquireCaptureStream: async (): Promise<CaptureStream> => Object.assign(new Readable({ read: (): void => { /* Nothing is read from the stub capture. */ } }),
      { encoder: Object.freeze({ bitrateMode: "variable", hardware: true }), lastSampleArrivals: (): { audio: null; video: null } => ({ audio: null, video: null }),
        startSkewMs: Promise.resolve(0), stop: async (): Promise<void> => undefined, stopped: Promise.withResolvers<undefined>().promise,
        videoClock: Promise.resolve<VideoClock>({ latencyMs: 0, method: "bridge" }) }),
    awaitCaptureVerdict: async (): Promise<null> => null,
    emulateCaptureSurface: async (): Promise<PixelSize> => SURFACE,
    getCurrentBrowser: async (): Promise<Browser> => ({ newPage: async (): Promise<Page> => makeStubPage(url, evaluate) } as unknown as Browser),
    installActivationHeal: async (): Promise<void> => { /* The activation heal is not what this path measures. */ },
    installStreamPageLogging: (): void => { /* The page's event logging is not what this path measures. */ },
    openSharedWindowTab: async (): Promise<Page> => makeStubPage(url, evaluate),
    reaffirmCaptureSurface: async (): Promise<void> => { /* A failing establishment never reaches the re-affirmation. */ },
    startOverlayHandling: async (): Promise<void> => { /* No overlay poll matters on a failing establishment. */ },
    syncWindowVisibility: async (): Promise<void> => { /* Window presentation is not what this path measures. */ }
  };
}

/**
 * Reads a channel from the service groups, which is the channel a tune of that key reaches.
 * @param key - The channel key.
 * @returns The resolved channel.
 */
function resolvedChannel(key: string): ResolvedChannel {

  const channel = getResolvedChannel(key);

  assert.ok(channel, "precondition: the groups hold " + key);

  return channel;
}

/**
 * Runs a channel's tune through setupStream to its failure, substituting the Fox provider's resolver and guide walk so a tune on Fox's domain fires the write and
 * then ends.
 * @param t - The row's test context, which restores what it substitutes.
 * @param target - What the tune reaches.
 * @param target.channel - The channel, resolved.
 * @param target.channelName - The channel's key.
 * @param target.onResolve - What the row does as the resolver answers, ahead of the write that answer fires.
 * @param target.sourceKey - The source the tune reaches, when it has one.
 * @returns How many times the resolver answered, and the failure the tune ended with.
 */
async function tuneToFailure(t: TestContext, target: { channel: ResolvedChannel; channelName: string; onResolve?: () => void;
  sourceKey?: string; }): Promise<TuneOutcome> {

  const fox = getProviderBySlug("foxone");

  assert.ok(fox?.categoryResolution, "precondition: Fox declares a category resolution");

  const resolve = t.mock.method(fox.categoryResolution, "resolve", async () => {

    target.onResolve?.();

    return { callSign: CALL_SIGN };
  });

  t.mock.method(fox.strategy, "execute", async () => ({ reason: "The stub walks no guide.", success: false }));

  using stream = registerStreamController("source-key-case");

  const options: StreamSetupOptions = { bitrateMode: "variable", channel: target.channel, channelName: target.channelName,
    codecString: "avc1.64002A", numericStreamId: 9431, probeIdentity: { key: "source-key-case", stamp: "source-key-stamp" }, settings: makeStreamSettings(),
    signal: stream.controller.signal, sourceKey: target.sourceKey, startTime: 1700000000000, streamId: "source-key-case", surface: SURFACE,
    url: target.channel.url };

  let failure: unknown;

  try {

    await setupStream(options, (): void => { /* No circuit break here. */ }, makeDeps(target.channel.url));
  } catch(error) {

    failure = error;
  }

  assert.ok(failure instanceof StreamSetupError, "the tune ends in a setup failure");

  return { failure, resolved: resolve.mock.callCount() };
}

/**
 * Waits for the channel store's write queue to drain. The selector a tune resolves is written behind the tune without awaiting the write, and the store runs one
 * mutation at a time, so a no-op mutation resolves only once every write queued before it has landed. Each write lands at the data directory it reads
 * when it starts, and every write a tune fires is queued before setupStream settles, so a teardown that awaits this before it points the data directory away and
 * removes the row's own leaves no write to land in a removed directory or the shared temporary one.
 * @returns A promise that resolves once every write queued before this call has landed.
 */
async function settleChannelWrites(): Promise<void> {

  await mutateChannels(() => { /* Only the queue's order is wanted. */ });
}

describe("setupStream - the source a tune reaches", () => {

  let dir: string;
  let originalNavigationRetries: number;

  beforeEach(async () => {

    originalNavigationRetries = CONFIG.streaming.maxNavigationRetries;
    CONFIG.streaming.maxNavigationRetries = 1;
    dir = await mkdtemp(path.join(os.tmpdir(), "prismcast-setup-source-test-"));
    initializeDataDir(dir);
    await initializeUserProfiles();
    await initializeUserChannels();
    await loadHealthState(null, new TestClock(1700000000000));
  });

  afterEach(async () => {

    CONFIG.streaming.maxNavigationRetries = originalNavigationRetries;
    await flushHealthStateNow();
    await settleChannelWrites();
    initializeDataDir(os.tmpdir());
    await rm(dir, { force: true, recursive: true });
  });

  /**
   * Reads channels.json once every write queued so far has landed.
   * @returns The channel records, at the top level as the file holds them.
   */
  async function readChannelsFile(): Promise<ChannelsFile> {

    await settleChannelWrites();

    return JSON.parse(await readFile(path.join(dir, "channels.json"), "utf8")) as ChannelsFile;
  }

  /**
   * Answers the classification's reads of USA Network's live page, which the link rows tune: the page shows a TV provider link and nothing else the
   * classification recognizes, so the sign-in reading's page function answers one shown control carrying the link's kind, the container collector and the
   * embed-gate scanner find nothing, and every other read answers nothing.
   * @param fn - The page function the page evaluates.
   * @param fn.name - Its name, by which the read is answered.
   * @returns The read's answer.
   */
  const answerLinkPage: StubEvaluate = async ({ name }) => {

    switch(name) {

      case "collectSignInContainers": {

        return [];
      }

      case "readSignInPage": {

        return { controls: [["providerOut"]], host: "www.usanetwork.com", loaded: true, marked: false, markedOut: false, path: "/live" };
      }

      case "scanForEmbedGate": {

        return null;
      }

      default: {

        return undefined;
      }
    }
  };

  test("a resolved selector lands on the variant the tune reached, and on no key composed from the domain's service", async (t) => {

    // The user's variant is on Fox's domain under a key of its own, so the convention's mine-foxone names no entry. The channel's canonical is on another domain.
    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-own"] = { canonicalKey: "mine", channelSelector: "FOXD2C", url: "https://www.fox.com/live/channels" };
    });

    const { resolved } = await tuneToFailure(t, { channel: resolvedChannel("mine-own"), channelName: "mine", sourceKey: "mine-own" });
    const file = await readChannelsFile();

    assert.equal(resolved, 1, "precondition: the resolver answered, which fires the write");
    assert.equal(file["mine-own"]?.channelSelector, CALL_SIGN, "the selector lands on the tuned source");
    assert.equal(file["mine-own"].url, "https://www.fox.com/live/channels", "beside its own URL");
    assert.equal("mine-foxone" in file, false, "no entry is composed from the domain's service");
  });

  test("a channel whose profile puts it on its own service writes its source's key, whichever service its URL's domain has", async (t) => {

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "foxLive", service: "Mapped Service", serviceTag: "mappedservice" };
    });

    await mutateChannels((data) => {

      data.channels["mine"] = { channelSelector: "FOXD2C", name: "Mine", profile: "foxLive", url: "https://www.fox.com/live/channels" };
    });

    await tuneToFailure(t, { channel: resolvedChannel("mine"), channelName: "mine", sourceKey: "mine" });

    const file = await readChannelsFile();

    assert.equal(file["mine"]?.channelSelector, CALL_SIGN, "the selector lands on the tuned source");
    assert.equal("mine-foxone" in file, false, "no entry is composed from the URL's domain");
    assert.equal("mine-mappedservice" in file, false, "no entry is composed from the profile's service");
  });

  test("a catalog variant takes the selector as an override of its own", async (t) => {

    await tuneToFailure(t, { channel: resolvedChannel("fox-foxone"), channelName: "fox", sourceKey: "fox-foxone" });

    assert.deepEqual((await readChannelsFile())["fox-foxone"], { channelSelector: CALL_SIGN }, "the override holds the selector, and the catalog holds the rest");
  });

  test("a channel's original takes no write, because its :predefined key names no stored entry", async (t) => {

    const key = "fox" + PREDEFINED_SUFFIX;
    const { resolved } = await tuneToFailure(t, { channel: resolvedChannel("fox-foxone"), channelName: "fox", sourceKey: key });
    const file = await readChannelsFile();

    assert.equal(resolved, 1, "precondition: the resolver answered, which would fire a write");
    assert.equal(key in file, false, "no entry lands under a key with a colon");
    assert.equal(file["fox-foxone"], undefined, "and no other entry takes it");
  });

  test("a channel's original takes no write even where a hand-edited file stores an entry under its :predefined key", async (t) => {

    const key = "fox" + PREDEFINED_SUFFIX;

    await mutateChannels((data) => {

      data.channels[key] = { channelSelector: "Hand Edited", name: "Hand Edited", url: "https://www.fox.com/live/channels" };
    });

    const { resolved } = await tuneToFailure(t, { channel: resolvedChannel("fox-foxone"), channelName: "fox", sourceKey: key });

    assert.equal(resolved, 1, "precondition: the resolver answered, which would fire a write");
    assert.equal((await readChannelsFile())[key]?.channelSelector, "Hand Edited", "the key is one no tune writes to, whatever the store holds under it");
  });

  test("a source removed while the tune ran gets no entry, because a selector with no URL could tune nothing", async (t) => {

    await mutateChannels((data) => {

      data.channels["mine"] = { name: "Mine", url: "https://example.test/mine" };
      data.channels["mine-my"] = { canonicalKey: "mine", channelSelector: "FOXD2C", url: "https://www.fox.com/live/channels" };
    });

    // The delete is in the store's queue and has not landed when the write fires, so only a check inside the queue sees it.
    const { resolved } = await tuneToFailure(t, { channel: resolvedChannel("mine-my"), channelName: "mine", onResolve: () => {

      void mutateChannels((data) => { Reflect.deleteProperty(data.channels, "mine-my"); });
    }, sourceKey: "mine-my" });
    const file = await readChannelsFile();

    assert.equal(resolved, 1, "precondition: the resolver answered, which would fire a write");
    assert.equal("mine-my" in file, false, "the removed source gets no entry");
  });

  test("a stream with no source writes nothing, having no record to update", async (t) => {

    const channel = { channelSelector: "FOXD2C", name: "Mine", url: "https://www.fox.com/live/channels" } as ResolvedChannel;
    const { resolved } = await tuneToFailure(t, { channel, channelName: "mine" });
    const file = await readChannelsFile();

    assert.equal(resolved, 1, "precondition: the resolver answered, which would fire a write");
    assert.equal("mine" in file, false, "the channel's key takes no entry");
    assert.equal("mine-foxone" in file, false, "and neither does a key composed from the domain's service");
  });

  test("a failed tune's sign-in guidance names the channel's own service, which its profile sets apart from its URL's", async (t) => {

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "foxLive", service: "Mapped Service", serviceTag: "mappedservice" };
    });

    await mutateChannels((data) => {

      data.channels["mine"] = { channelSelector: "FOXD2C", name: "Mine", profile: "foxLive", url: "https://www.fox.com/live/channels" };
    });

    markSignInNeedsLogin({ id: "foxone", kind: "signIn" });

    const { failure } = await tuneToFailure(t, { channel: resolvedChannel("mine"), channelName: "mine", sourceKey: "mine" });

    assert.match(failure.userMessage, /^Mapped Service needs login\./);
  });

  test("a failed tune with no profile names the service of its URL's domain", async (t) => {

    await mutateChannels((data) => {

      data.channels["mine"] = { channelSelector: "FOXD2C", name: "Mine", url: "https://www.fox.com/live/channels" };
    });

    markSignInNeedsLogin({ id: "foxone", kind: "signIn" });

    const { failure } = await tuneToFailure(t, { channel: resolvedChannel("mine"), channelName: "mine", sourceKey: "mine" });

    assert.match(failure.userMessage, /^Fox One needs login\./);
  });

  test("a failed tune's sign-in guidance names a listed source by its channel's label for it, as the Sources cell does", async (t) => {

    // A catalog channel with no Fox One source, bound by the user to Fox's domain, is a custom source, which its group labels apart from the service its URL is on.
    await mutateChannels((data) => {

      data.channels["amcthrillers"] = { channelSelector: "FOXD2C", name: "AMC Thrillers", url: "https://www.fox.com/live/channels" };
    });

    markSignInNeedsLogin({ id: "foxone", kind: "signIn" });

    const { failure } = await tuneToFailure(t, { channel: resolvedChannel("amcthrillers"), channelName: "amcthrillers", sourceKey: "amcthrillers" });

    assert.match(failure.userMessage, /^Custom \(fox\.com\) needs login\./);
  });

  test("a failed tune whose key its channel's list does not hold names the channel's own service", async (t) => {

    await mutateProfiles((data) => {

      data.domains["mapped.example.test"] = { profile: "foxLive", service: "Mapped Service", serviceTag: "mappedservice" };
    });

    await mutateChannels((data) => {

      data.channels["mine"] = { channelSelector: "FOXD2C", name: "Mine", profile: "foxLive", url: "https://www.fox.com/live/channels" };
    });

    /* The key is a catalog channel's original, which no list holds while no override sets it apart, and it resolves to the original's own site, the subject the
     * guidance reads for the attempt's source, so that site is the one marked needs-sign-in.
     */
    markSignInNeedsLogin({ domain: "abc.com", kind: "site" });

    const { failure } = await tuneToFailure(t, { channel: resolvedChannel("mine"), channelName: "mine", sourceKey: "abc" + PREDEFINED_SUFFIX });

    assert.match(failure.userMessage, /^Mapped Service needs login\./);
  });

  test("a failed tune's sign-in guidance reads the sign-in of the source the attempt tuned, never that of the channel's first source", async (t) => {

    // The attempt tunes a source the user added on Fox's domain while the channel's first source is its Hulu one, so the sign-ins the guidance could read differ.
    await mutateChannels((data) => {

      data.channels["abc-mine"] = { canonicalKey: "abc", channelSelector: "FOXD2C", url: "https://www.fox.com/live/channels" };
      data.channelSources["abc"] = { first: ["abc-hulu"] };
    });

    markSignInNeedsLogin({ id: "hulu", kind: "signIn" });

    const headFlagged = await tuneToFailure(t, { channel: resolvedChannel("abc-mine"), channelName: "abc", sourceKey: "abc-mine" });

    assert.equal(headFlagged.failure.userMessage, "Failed to start stream.", "the first source needing login leads an attempt on another source with no guidance");

    markSignInNeedsLogin({ id: "foxone", kind: "signIn" });

    const sourceFlagged = await tuneToFailure(t, { channel: resolvedChannel("abc-mine"), channelName: "abc", sourceKey: "abc-mine" });

    assert.match(sourceFlagged.failure.userMessage, /^Fox One needs login\./, "and the attempt's own source needing login leads it with its guidance");
  });

  test("an establishment told to read the TV provider link marks the site at its link when its tune fails there, and one not told marks nothing", async (t) => {

    /* The flag goes from setupStream through the establishment's options into playback initialization, whose failed selection classifies the page. The page
     * shows a TV provider link and nothing else the classification recognizes, and the tile strategy is substituted to fail, so the tune ends at the
     * diagnosis on USA Network's channel website, a site a builtin domain configuration names and no sign-in record holds.
     */
    const url = "https://www.usanetwork.com/live";
    const site = { domain: "usanetwork.com", kind: "site" } as const;
    const channel = { channelSelector: "usa", name: "Mine", profile: "multiChannelTiles", url } as ResolvedChannel;

    t.mock.method(tileClickStrategy, "execute", async () => ({ reason: "The stub walks no tiles.", success: false }));
    t.mock.method(LOG, "warn", () => { /* The tune's warnings are not under test here. */ });

    /**
     * Runs the channel's tune through setupStream to its failure, told to read the link or not.
     * @param providerLinkWall - Whether setup is told to read the link.
     */
    const tuneOnce = async (providerLinkWall?: boolean): Promise<void> => {

      using stream = registerStreamController("link-wall-case");

      await assert.rejects(setupStream({ bitrateMode: "variable", channel, channelName: "mine", codecString: "avc1.64002A", numericStreamId: 9432,
        probeIdentity: { key: "link-wall-case", stamp: "link-wall-stamp" }, providerLinkWall, settings: makeStreamSettings(), signal: stream.controller.signal,
        startTime: 1700000000000, streamId: "link-wall-case", surface: SURFACE, url }, (): void => { /* No circuit break here. */ }, makeDeps(url, answerLinkPage)),
      StreamSetupError, "the tune ends in a setup failure");
    };

    await tuneOnce();

    assert.equal(getSignInState(site), null, "a tune not told to read the link marks nothing");

    await tuneOnce(true);

    assert.deepEqual(getSignInState(site), { providerLink: true, status: "needsLogin", timestamp: 1700000000000 }, "a tune told to read it marks the site at its link");
  });

  test("a tune told to read the link reads the site's answers from its load through its initialization, a confirmed one holding the link wall back, and no " +
    "listener stands once the tune has failed, whichever way it failed, while a tune not told reads none", async (t) => {

    /* The same failing tune as the row above, on a page whose load brings the site's answer: the channel's authorization under its TV provider, or its empty
     * profile list, each in the shape Adobe's recorded answers take with every value invented. The answer arrives as the tune navigates, before the tile walk
     * fails inside the playback initialization, so the classification there reads it.
     */
    const url = "https://www.usanetwork.com/live";
    const site = { domain: "usanetwork.com", kind: "site" } as const;
    const channel = { channelSelector: "usa", name: "Mine", profile: "multiChannelTiles", url } as ResolvedChannel;
    const linked = makePageResponse({ body: JSON.stringify({ decisions: [{ authorized: true, mvpd: "CaseProvider" }] }), method: "POST",
      url: "https://api.auth.adobe.com/api/v2/casemedia/decisions/authorize/CaseProvider" });
    const unlinked = makePageResponse({ body: JSON.stringify({ profiles: {} }), url: "https://api.auth.adobe.com/api/v2/casemedia/profiles" });

    // The shared double whose response side the page of the tune in progress takes, how many response listeners stood as its tile walk ran, and each page
    // function the page evaluated.
    let responses = makeFakePage();
    let duringWalk = -1;
    let evaluated: string[] = [];

    // How many response listeners stand on the page of the tune in progress, read from the shared double's listener record.
    const responseListeners = (): number => responses.listeners.filter(({ event }) => event === "response").length;

    const evaluate: StubEvaluate = async (fn) => {

      evaluated.push(fn.name);

      return answerLinkPage(fn);
    };

    /**
     * Runs the channel's tune through setupStream to its failure on a page whose load brings the site's answer, told to read the link or not, its stream stopped
     * as its capture is acquired when the row says so, which ends the tune at its navigation, before the initialization begins.
     * @param answer - The site's answer the page's load brings.
     * @param providerLinkWall - Whether setup is told to read the link.
     * @param stopAtCapture - Whether the stream stops as its capture is acquired.
     * @returns How many response listeners stand on the page once the tune has failed.
     */
    const tuneWith = async (answer: HTTPResponse, providerLinkWall?: boolean, stopAtCapture = false): Promise<number> => {

      const shared = makeFakePage();

      responses = shared;

      const page = Object.assign(makeStubPage(url, evaluate), {

        goto: async (): Promise<undefined> => {

          shared.emit("response", answer);

          return undefined;
        },
        off: shared.page.off.bind(shared.page),
        on: shared.page.on.bind(shared.page)
      });

      using stream = registerStreamController("link-reading-case");

      const deps = makeDeps(url, evaluate);
      const acquire = deps.acquireCaptureStream;

      duringWalk = -1;
      evaluated = [];

      await assert.rejects(setupStream({ bitrateMode: "variable", channel, channelName: "mine", codecString: "avc1.64002A", numericStreamId: 9433,
        probeIdentity: { key: "link-reading-case", stamp: "link-reading-stamp" }, providerLinkWall, settings: makeStreamSettings(), signal: stream.controller.signal,
        startTime: 1700000000000, streamId: "link-reading-case", surface: SURFACE, url }, (): void => { /* No circuit break here. */ }, {

        ...deps,
        acquireCaptureStream: async (...args: Parameters<typeof acquire>): Promise<CaptureStream> => {

          if(stopAtCapture) {

            stream.controller.abort(new Error("The row stopped the stream."));
          }

          return acquire(...args);
        },
        openSharedWindowTab: async (): Promise<Page> => page
      }), "the tune ends in a failure");

      return responseListeners();
    };

    t.mock.method(LOG, "warn", () => { /* The tune's warnings are not under test here. */ });
    t.mock.method(tileClickStrategy, "execute", async () => {

      duringWalk = responseListeners();

      return { reason: "The stub walks no tiles.", success: false };
    });

    assert.equal(await tuneWith(linked, true), 0, "the confirmed tune's reading stopped once its initialization settled");
    assert.equal(duringWalk, 1, "after reading through the tile walk inside it");
    assert.equal(getSignInState(site), null, "the confirmed answer held the link wall back, marking nothing");
    assert.ok(!evaluated.includes("readSignInPage"), "with no link read");

    assert.equal(await tuneWith(linked), 0, "a tune not told to read the link leaves no reading behind");
    assert.equal(duringWalk, 0, "and reads none during its walk");

    assert.equal(await tuneWith(unlinked, true), 0, "the unlinked tune's reading stopped as well");
    assert.deepEqual(getSignInState(site), { providerLink: true, status: "needsLogin", timestamp: 1700000000000 },
      "and its empty profile list left the link wall to mark the site");

    assert.equal(await tuneWith(linked, true, true), 0, "a tune stopped before its initialization began leaves no reading behind");
    assert.equal(duringWalk, -1, "precondition: its tile walk never ran");
  });
});
