/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * precachingDeps.ts: The dependency set the precaching modules compose on, and its production default.
 */

import { createDiscoveryPage, syncWindowVisibility } from "../window/sharedWindow.ts";
import { getAllStreams, getStreamCount, onStreamRegistered } from "../../streaming/registry.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected } from "../chrome/browserAccess.ts";
import { getPersistedLineup, persistProviderLineup } from "../../config/services/providerLineups.ts";
import { getProviderBySlug, getProviderForSignIn, getProviderSlugs } from "../tuning/channelSelection.ts";
import { registerManagedPage, unregisterManagedPage } from "../window/managedPages.ts";
import type { Clock } from "homebridge-plugin-utils";
import { emulateLayoutSurface } from "../window/surfaceEmulation.ts";
import { getSignIn } from "../../providers/registry.ts";
import { isGracefulShutdown } from "../../utils/index.ts";
import { readListedSubjectChannels } from "../../config/channels/userChannels.ts";
import { resolveSignInSubject } from "../../config/services/services.ts";
import { startOverlayHandling } from "../page/consent.ts";
import { systemClock } from "homebridge-plugin-utils";

/* PrecachingDeps is the browser + provider-registry surface the precache cycle composes on: the shared-browser accessors, the browser-connected check that keeps
 * the scheduler from ever launching a browser, the busy gates - the stream registry's count, its registration subscription that stops a walk in flight, and
 * the capture impairment - the discovery-page creator and the page bookkeeping around it, the shutdown gate, the window-visibility sync, the provider lookups by
 * slug and by sign-in record id and the registry's slugs in order, the sign-in record lookup by id and the sign-in subject resolver a login's end resolves its
 * record through, the discovery-phase overlay-poll launcher, the durable-lineup read and write the discovery-outcome policy performs, and what a page reading of
 * a login reads before it opens a page: the stream registry's entries, for a stream holding a page on the domain, and the listed sign-in subjects with the
 * channel each one's page is read as.
 * It is injected as a default parameter threaded through precaching's functions so a test can substitute stubs at the same PrecachingDeps boundary - no loader
 * mock - while production uses the real defaultPrecachingDeps built from the functions this module already imports. startOverlayHandling belongs here for the same
 * reason the browser accessors do: run for real it drives a poll against the page, so a test injects a recording stub to observe the discovery poll's phase and
 * abort timing without a live poll. The lineup store's members belong here for the same reason again: run for real they touch a file, so a test observes the
 * write - and injects a failing one - and states the saved lineup the plausibility guard reads against, both at this boundary.
 * The interface carries the library's Clock itself as one of its members, so the scheduler's time source arrives at the same boundary as its collaborators.
 */
export interface PrecachingDeps {

  // Precaching's clock: every timer, deadline and cadence precaching arms, or hands a callee to arm, runs on it, and its stopwatches read it beside them
  // for each read's and each cycle's logged duration. Production wires the system clock; a test wires a virtual clock and drives the whole schedule from one advance.
  readonly clock: Clock;

  readonly createDiscoveryPage: typeof createDiscoveryPage;
  readonly emulateLayoutSurface: typeof emulateLayoutSurface;
  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getCurrentBrowser: typeof getCurrentBrowser;
  readonly getPersistedLineup: typeof getPersistedLineup;
  readonly getProviderBySlug: typeof getProviderBySlug;
  readonly getProviderForSignIn: typeof getProviderForSignIn;
  readonly getProviderSlugs: typeof getProviderSlugs;
  readonly getSignIn: typeof getSignIn;
  readonly getStreamCount: typeof getStreamCount;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly onStreamRegistered: typeof onStreamRegistered;
  readonly persistProviderLineup: typeof persistProviderLineup;
  readonly readListedSubjectChannels: typeof readListedSubjectChannels;
  readonly registerManagedPage: typeof registerManagedPage;
  readonly resolveSignInSubject: typeof resolveSignInSubject;
  readonly startOverlayHandling: typeof startOverlayHandling;
  readonly syncWindowVisibility: typeof syncWindowVisibility;
  readonly unregisterManagedPage: typeof unregisterManagedPage;
}

export const defaultPrecachingDeps: PrecachingDeps = {

  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getPersistedLineup,
  getProviderBySlug,
  getProviderForSignIn,
  getProviderSlugs,
  getSignIn,
  getStreamCount,
  isBrowserConnected,
  isGracefulShutdown,
  onStreamRegistered,
  persistProviderLineup,
  readListedSubjectChannels,
  registerManagedPage,
  resolveSignInSubject,
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};
