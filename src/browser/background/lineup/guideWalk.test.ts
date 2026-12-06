/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * guideWalk.test.ts: One row drives withProviderGuidePage for the page preparation the walk runs before its load. The walk resolves its guide's profile from the guide
 * URL, so the row names a guide on a registered provider's domain and sets a stub preparer on that provider's strategy entry for the row's duration, the entry the
 * registry already holds, since the provider declares no preparer of its own and the registry has no registration call.
 */

import type { Browser, Page } from "puppeteer-core";
import type { GuideLineup, ProviderModule } from "../../../types/index.ts";
import { describe, test } from "node:test";
import type { PrecachingDeps } from "../precachingDeps.ts";
import { TestClock } from "homebridge-plugin-utils/testing";
import assert from "node:assert/strict";
import { defaultPrecachingDeps } from "../precachingDeps.ts";
import { huluProvider } from "../../../providers/hulu/tuning.ts";
import { makeSignIn } from "../../../providers/registry.helpers.ts";
import { withProviderGuidePage } from "./guideWalk.ts";

describe("withProviderGuidePage - page preparation", () => {

  test("prepares the guide page for its strategy before the walk's load", async () => {

    /* The guide URL sits on Hulu's domain, so the walk resolves Hulu's profile and the preparer it reads is the stub on Hulu's strategy entry. The provider itself
     * is a stand-in that leaves the navigation to the walk, which is the load the preparation has to precede; every page operation and the preparer write one
     * shared record, so the order is read rather than inferred.
     */
    const events: string[] = [];
    const page = {

      close: async (): Promise<void> => { events.push("close"); },
      evaluateOnNewDocument: async (): Promise<void> => { events.push("mute"); },
      goto: async (): Promise<void> => { events.push("goto"); },
      isClosed: (): boolean => false,
      off: (): void => { /* The shared load's listeners are not recorded. */ },
      on: (): void => { /* The shared load's listeners are not recorded. */ }
    } as unknown as Page;

    const deps: PrecachingDeps = {

      ...defaultPrecachingDeps,
      clock: new TestClock(),
      createDiscoveryPage: async (): Promise<Page> => page,
      emulateLayoutSurface: async (): Promise<{ height: number; width: number }> => ({ height: 1080, width: 1920 }),
      getCurrentBrowser: async (): Promise<Browser> => ({}) as unknown as Browser,
      isGracefulShutdown: (): boolean => false,
      registerManagedPage: (): void => { /* The stub page needs no bookkeeping. */ },
      startOverlayHandling: async (): Promise<void> => { /* The overlay poll is not under test here. */ },
      syncWindowVisibility: async (): Promise<void> => { /* No window to drive. */ },
      unregisterManagedPage: (): void => { /* The stub page needs no bookkeeping. */ }
    };

    const stub = {

      discoverChannels: async (): Promise<GuideLineup> => ({ channels: [{ channelSelector: "Stub", name: "Stub" }], complete: true }),
      guideUrl: "https://www.hulu.com/live",
      handlesOwnNavigation: false,
      label: "Stub Guide",
      slug: "stub-guide",
      strategy: {}
    };
    const provider = { ...stub, signIn: makeSignIn(stub) } as unknown as ProviderModule;

    const prepared: Page[] = [];

    huluProvider.strategy.prepare = async (preparedPage: Page): Promise<void> => {

      prepared.push(preparedPage);
      events.push("prepare");
    };

    try {

      await withProviderGuidePage(provider, {}, deps);
    } finally {

      delete huluProvider.strategy.prepare;
    }

    assert.deepEqual(prepared, [page], "the walk prepares its own page, once");
    assert.deepEqual(events.slice(0, events.indexOf("goto") + 1), [ "mute", "prepare", "goto" ], "the preparation lands before the walk loads the guide");
  });
});
