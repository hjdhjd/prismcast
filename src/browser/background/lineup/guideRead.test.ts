/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * guideRead.test.ts: The precacheService rows run a walk over a provider built on a real cache and the shared draft walk, and read the lineup it holds
 * while the walk runs and after.
 */

import type { Browser, Page } from "puppeteer-core";
import type { DiscoveredChannel, GuideLineup, ProviderModule } from "../../../types/index.ts";
import { TestClock, settle } from "homebridge-plugin-utils/testing";
import { beforeEach, describe, test } from "node:test";
import { DiscoveryWalkTimeoutError } from "./guideWalk.ts";
import { LOG } from "../../../utils/index.ts";
import type { PrecachingDeps } from "../precachingDeps.ts";
import type { ProviderChannelCache } from "../../tuning/cache.ts";
import assert from "node:assert/strict";
import { createProviderChannelCache } from "../../tuning/cache.ts";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { makeSignIn } from "../../../providers/registry.helpers.ts";
import { nthOf } from "../../../testing.helpers.ts";
import { precacheService } from "./guideRead.ts";
import { walkIntoDraft } from "../../tuning/shared.ts";

describe("precacheService - the held lineup", () => {

  /* A precache walk never clears its provider's cache: the provider's discovery reads into a draft of the cache through the shared draft walk, the held lineup
   * answers every reader while the walk runs, and the draft replaces it only when the walk returns with its page still open. The provider here is built on a real
   * cache and the real draft walk, its read gated so a row decides when it lands, and its validator rejects every walk on a page that decides nothing, so the
   * outcome recorder writes no health state. The page records its close, which is how the walk's deadline stops a walk.
   */
  const HELD = [{ channelSelector: "Held", name: "Held" }] as unknown as DiscoveredChannel[];
  const WALKED = [{ channelSelector: "Walked", name: "Walked" }] as unknown as DiscoveredChannel[];
  const WALK_BUDGET = 60000;

  let clears = 0;

  /**
   * Builds a provider on a real cache holding the held lineup, whose walk reads whatever the gate resolves with into a draft through the shared draft walk.
   * @param gate - The deferred the walk's read waits on.
   * @returns The provider and its cache.
   */
  function heldLineupProvider(gate: PromiseWithResolvers<DiscoveredChannel[]>): { cache: ProviderChannelCache<DiscoveredChannel>; provider: ProviderModule } {

    const cache = createProviderChannelCache<DiscoveredChannel>((entry) => entry);
    const held = cache.refresh();

    held.map.set("Held", nthOf(HELD, 0));
    held.markComplete();
    held.commit();

    const stub = {

      discoverChannels: async (page: Page): Promise<GuideLineup> => walkIntoDraft({ cache, listeners: () => ({}), page,
        walk: async (draft): Promise<DiscoveredChannel[]> => {

          const channels = await gate.promise;

          for(const channel of channels) {

            draft.map.set(channel.name, channel);
          }

          draft.markComplete();

          return channels;
        } }),
      getCachedChannels: cache.cached,
      guideUrl: "https://www.held-lineup.test/guide",
      handlesOwnNavigation: true,
      label: "Held Lineup",
      slug: "held-lineup",
      strategy: { clearCache: (): void => { clears++; } },
      validatePrecache: (): boolean => false
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    return { cache, provider };
  }

  /**
   * Builds the dependencies a precache walk runs on over a page that records its close, every other member an inert stand-in.
   * @param clock - The clock the walk's deadline arms on.
   * @returns The dependencies.
   */
  function makeWalkDeps(clock: TestClock): PrecachingDeps {

    let closed = false;

    const page = {

      close: async (): Promise<void> => { closed = true; },
      evaluateOnNewDocument: async (): Promise<void> => { /* The mute override is not under test here. */ },
      isClosed: (): boolean => closed,
      off: (): void => { /* No listeners. */ },
      on: (): void => { /* No listeners. */ }
    } as unknown as Page;

    return {

      ...defaultPrecachingDeps,
      clock,
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* No overlay poll runs here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };
  }

  beforeEach(() => {

    clears = 0;
  });

  test("never clears the cache, serves the held lineup while the walk runs, and lets the walk's read replace it", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const { provider } = heldLineupProvider(gate);
    const walk = precacheService(provider, {}, makeWalkDeps(new TestClock()));

    await settle(10);

    assert.deepEqual(provider.getCachedChannels(), HELD, "the held lineup answers while the walk runs");

    gate.resolve(WALKED);

    assert.deepEqual((await walk).channels, WALKED, "the walk answers its own read");
    assert.deepEqual(provider.getCachedChannels(), WALKED, "which replaced the held lineup");
    assert.equal(clears, 0, "and nothing cleared the cache");
  });

  test("a walk its deadline stopped returns late without its read reaching the held lineup", async (t) => {

    t.mock.method(LOG, "info", () => { /* The timing line is not under test here. */ });

    const clock = new TestClock();
    const gate = Promise.withResolvers<DiscoveredChannel[]>();
    const { provider } = heldLineupProvider(gate);
    const walk = precacheService(provider, {}, makeWalkDeps(clock));

    await settle(10);

    clock.advance(WALK_BUDGET);

    await assert.rejects(walk, DiscoveryWalkTimeoutError, "the deadline stops the walk and closes its page");

    // The stopped walk's read lands after its caller has moved on, on a page that has closed.
    gate.resolve(WALKED);

    await settle(10);

    assert.deepEqual(provider.getCachedChannels(), HELD, "the late read never reached the held lineup");
    assert.equal(clears, 0, "and nothing cleared the cache");
  });
});
