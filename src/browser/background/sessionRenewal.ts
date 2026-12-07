/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sessionRenewal.ts: Provider session renewal for PrismCast, keeping a short-lived sign-in alive between tunes.
 */

import { LOG, assertNever, evaluateWithAbort, extractDomain, formatError, isGracefulShutdown, pollUntil, runOutsideStreamContext } from "../../utils/index.ts";
import { createDiscoveryPage, syncWindowVisibility } from "../window/sharedWindow.ts";
import { getCaptureImpairment, getCurrentBrowser, isBrowserConnected } from "../chrome/browserAccess.ts";
import { getProviderForDomain, getSessionRenewalProviders, isDomainStreaming, isSignInInUse, providerNeedsLogin } from "../tuning/channelSelection.ts";
import { isBackgroundPageHeld, withBackgroundPage } from "./backgroundPage.ts";
import { registerManagedPage, unregisterManagedPage } from "../window/managedPages.ts";
import type { BackgroundPageDeps } from "./backgroundPage.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { Nullable } from "../../types/index.ts";
import type { Page } from "puppeteer-core";
import type { SessionRenewalProvider } from "../tuning/channelSelection.ts";
import { classifyBlockedPage } from "../signIn/blockedPage.ts";
import { createSlotScheduler } from "./slotScheduler.ts";
import { emulateLayoutSurface } from "../window/surfaceEmulation.ts";
import { getAllStreams } from "../../streaming/registry.ts";
import { isLoginModeActive } from "../window/loginMode.ts";
import { recordSignInVerdict } from "../signIn/signInState.ts";
import { requestCookieCarry } from "../chrome/cookieCarry.ts";
import { startOverlayHandling } from "../page/consent.ts";
import { systemClock } from "homebridge-plugin-utils";

/* Some providers keep their sign-in in a short-lived token that their site renews only while one of its own pages is open, inside a window before the stored
 * expiry. With no stream on such a provider, nothing opens its site, and the session lapses within the token's life. A provider says so by naming a sign-in
 * record that declares a renewal, and session renewal then opens that provider's renewal page shortly before the stored expiry, holds it until the expiry moves
 * forward, and closes it. The page comes from the shared page helper in backgroundPage.ts, so it is prepared, muted and held against the stale-page sweep the way
 * every background page of a provider is.
 *
 * A cycle reads the expiry once the page has loaded, and that first read is its baseline. A baseline further out than the provider's lead is a session something
 * else already renewed, so the page closes at once and the next cycle is armed for the baseline less the lead. Otherwise the cycle polls the expiry until it
 * passes the baseline, which is the renewal, reads no session, which on the provider's own site is its signed-out verdict, or the hold lapses. A lapse with the
 * expiry still ahead counts in the run of transient failures, but it warns as it happens and retries after a shorter delay of its own, because a try can renew
 * only in the time left before the expiry. A lapse with the expiry at or behind now is a session that is gone, and the warning a session found signed out logs
 * states how far past or short of the stored expiry its page loaded whenever that expiry is known. A renewal and a current session each find the login live,
 * so the cycle records a confirmed login under the provider's sign-in record, as a tune or a guide read does. That record keeps a provider whose session only
 * the renewal holds in use when nothing is picked in Service Setup, and it clears a flag that the sign-in needs login.
 *
 * Each declaring provider has one slot, held under its sign-in record's id and written only through the module's slot scheduler. Its state is armed with the
 * timer of its next cycle, running with whether a launch or a sign-in asked for a fresh arm meanwhile, or stopped with the reason its session was found signed
 * out; a provider with no slot waits for the next launch. Beside the state the slot keeps the run of transient failures and the stored expiry last read, which
 * it drops when a fire finds a login session on screen, a stream on the provider or another page of its site held, and when a login on the site ends, because
 * such a page can move the stored expiry, and the standing the logged-out warning states from an outdated reading is false. How each lifecycle event moves
 * a slot:
 *
 * - A browser launch, relaunch or restart is about to publish a browser and arms every declaring provider after the re-arm delay, unless its slot is stopped. A running
 *   slot is told to re-arm when its run ends instead, because one cycle per provider runs at a time.
 * - A cycle that fires finds its gates in a fixed order, read synchronously right before the helper acquires the browser: a shutdown or a missing browser ends the
 *   slot with nothing acquired. A standing capture impairment, a provider PrismCast does not count as in use, a login session on screen, a stream on the
 *   provider, pending or established, and a page of the provider already open through the helper each skip the cycle and re-arm it after the re-arm delay, so
 *   every skip reads its gate again within the delay. An impairment cleared in place on the same browser resumes the renewal that way, and a repair relaunch's
 *   arm replaces the standing timer. A stream's own page renews the session while the stream runs, and a pending stream that fails before its page loads holds
 *   the renewal back no longer than the delay. A skip while a login session is on screen, a stream is on the provider or another page of its site is held keeps
 *   no stored expiry, whichever gate skipped.
 * - A page that dies under the hold, a restart's teardown or a disconnect among the causes, is a transient failure like any other: it re-arms after the re-arm
 *   delay for as long as the run of transient failures stays within its bound, and the failure past the bound warns once and leaves the slot for the next
 *   launch. The fire-time gates are what keep a re-arm from retrying against a browser that is closing.
 * - A session found signed out on the renewal URL's own host, or on a page the classifier reads as the provider's authentication wall, stops the slot for the rest
 *   of the process and marks its sign-in record as needing sign-in. Only the end of a login session on the provider's domain lifts the stop; a
 *   launch leaves it standing. The same finding on any other host read that host's storage rather than the provider's, so it is a transient failure.
 * - The end of a login session on the provider's domain arms its slot, or re-arms a running one when its run ends, with no stored expiry, since the login's own
 *   page of the site may have moved it. A launch's arm and a launch's re-arm keep the stored expiry.
 * - A graceful shutdown is read on every arm and every fire, and the exit sequence's stop disposes every timer and aborts a running cycle through the one stop
 *   controller, which the helper and the hold's poll each carry.
 * - A process restart discards module state, and the next launch arms every declaring provider again.
 *
 * Every timer this module arms runs on the clock its dependencies carry, and every callback it arms runs outside any stream context: a launch is usually requested
 * by a stream's tune, so an arm often happens inside that tune's context, and a renewal is the process's work rather than that stream's.
 */

// How far out a launch, a sign-in, a skip and a transient failure arm the next cycle, in milliseconds.
const REARM_DELAY_MS = 60000;

// How far out a hold that lapsed with the stored expiry still ahead arms the next cycle, in milliseconds. A provider's site renews only inside its window
// before the expiry, so the try after a lapse comes sooner than the general re-arm, leaving that window room for the tries after it.
const LAPSE_REARM_DELAY_MS = 15000;

// The bounds on an arm computed from a stored expiry, in milliseconds. The floor keeps one cycle from closely following another, and the ceiling bounds how long
// an expiry far out can leave the slot unvisited.
const MIN_RENEWAL_DELAY_MS = 60000;
const MAX_RENEWAL_DELAY_MS = 3600000;

// The most transient failures in a row that re-arm a cycle, a hold that lapsed with the stored expiry still ahead among them. The next one in a row leaves the
// slot for the next launch rather than retrying for the life of the process against a site or a browser that is not answering.
const MAX_TRANSIENT_REARMS = 3;

// The cadence of the expiry reads while the renewal page is held.
const HOLD_CADENCE_MS = 1000;

// The bound on one expiry read, in milliseconds. A read is a single storage lookup in the page, so a read still pending after this is a page that has stopped
// answering, and the hold should end rather than wait on it.
const EXPIRY_READ_TIMEOUT_MS = 5000;

// What asked a running slot to re-arm when its run ends: a browser launch, which never lifts a signed-out stop, or a sign-in on the provider's domain, which does.
type RearmSource = "launch" | "signIn";

// Why a slot stopped: the renewal page read no session, or the hold lapsed with the stored expiry at or behind now.
type StopCause = "expired" | "noSession";

// A slot's state: the timer of its next cycle, the run in progress with any re-arm asked for meanwhile, or the stop a signed-out session put it in.
type RenewalState = { readonly kind: "armed"; readonly timer: Disposable } | { readonly kind: "running"; readonly rearm: Nullable<RearmSource> } |
  { readonly cause: StopCause; readonly kind: "stopped" };

/**
 * One declaring provider's slot: its state, and the facts kept beside it across cycles.
 */
interface RenewalSlot {

  // How many cycles in a row ended in a transient failure or a hold that lapsed with the stored expiry still ahead. A cycle that finds the session renewed or
  // current ends the run, and a launch's arm and a sign-in reset it.
  readonly failures: number;

  // The stored expiry the provider's renewal page last reported, in epoch milliseconds, or null before the first read, once the session is found signed out,
  // and once a page of the provider's site other than the renewal's own may have moved it: a skip that finds a login session on screen, a stream on the
  // provider or another page of its site held, and a login's end on the site.
  readonly lastExpiry: Nullable<number>;

  readonly state: RenewalState;
}

// How one cycle ended: the session was renewed, it was current and outside its renewal window, it was found signed out, the hold of the given length lapsed
// with the stored expiry it last read still ahead, or the cycle failed in another way a later cycle can get past.
type CycleOutcome = { readonly expiry: number; readonly kind: "current" } | { readonly expiry: number; readonly kind: "renewed" } |
  { readonly cause: StopCause; readonly kind: "signedOut" } | { readonly expiry: number; readonly holdMs: number; readonly kind: "lapsed" } |
  { readonly kind: "transient"; readonly reason: string };

// Every declaring provider's slot, by its sign-in record's id, and the stop controller every cycle carries as the helper's abort signal and the hold's poll
// signal, each held by the module's slot scheduler, the slots' only writer.
const scheduler = createSlotScheduler<RenewalSlot>((slot: RenewalSlot): Disposable | undefined => (slot.state.kind === "armed") ? slot.state.timer : undefined);

/* SessionRenewalDeps is the surface session renewal composes on: the shared page helper's own members, the clock among them, every gate a cycle reads before it
 * opens a page - the shutdown flag, the browser-connected check that keeps session renewal from ever launching a browser, the capture impairment, the in-use rule
 * over a sign-in record, the login session, the stream registry, the helper's record of held pages, and the registry of declaring providers - the provider
 * registry's domain match a login's end resumes renewal through, and the cookie carry a cycle asks for once it has read the login live. It is injected as a
 * default parameter threaded through the module's functions, so a test drives the whole schedule on a virtual clock with stub gates and a stub browser - no
 * loader mock - while production uses defaultSessionRenewalDeps, built from the functions this module already imports.
 */
export interface SessionRenewalDeps extends BackgroundPageDeps {

  readonly getAllStreams: typeof getAllStreams;
  readonly getCaptureImpairment: typeof getCaptureImpairment;
  readonly getProviderForDomain: typeof getProviderForDomain;
  readonly getSessionRenewalProviders: typeof getSessionRenewalProviders;
  readonly isBackgroundPageHeld: typeof isBackgroundPageHeld;
  readonly isBrowserConnected: typeof isBrowserConnected;
  readonly isGracefulShutdown: typeof isGracefulShutdown;
  readonly isLoginModeActive: typeof isLoginModeActive;
  readonly isSignInInUse: typeof isSignInInUse;
  readonly requestCookieCarry: typeof requestCookieCarry;
}

export const defaultSessionRenewalDeps: SessionRenewalDeps = {

  clock: systemClock,
  createDiscoveryPage,
  emulateLayoutSurface,
  getAllStreams,
  getCaptureImpairment,
  getCurrentBrowser,
  getProviderForDomain,
  getSessionRenewalProviders,
  isBackgroundPageHeld,
  isBrowserConnected,
  isGracefulShutdown,
  isLoginModeActive,
  isSignInInUse,
  registerManagedPage,
  requestCookieCarry,
  startOverlayHandling,
  syncWindowVisibility,
  unregisterManagedPage
};

/**
 * Arms a provider's next cycle, replacing whatever timer its slot held.
 * @param provider - The declaring provider.
 * @param delayMs - How far out the cycle fires, in milliseconds.
 * @param kept - The run of transient failures and the last stored expiry the armed slot carries.
 * @param deps - The injected dependencies; the timer arms on their clock and the cycle runs with them.
 */
function armSlot(provider: SessionRenewalProvider, delayMs: number, kept: Pick<RenewalSlot, "failures" | "lastExpiry">, deps: SessionRenewalDeps): void {

  scheduler.arm(provider.signIn.id, { armed: (timer: Disposable): RenewalSlot => ({ failures: kept.failures, lastExpiry: kept.lastExpiry,
    state: { kind: "armed", timer } }), clock: deps.clock, delayMs, fire: async (): Promise<void> => runRenewalCycle(provider, deps) });
}

/**
 * Computes how far out a cycle is armed for a stored expiry: the expiry less the provider's lead, clamped between the renewal delay bounds.
 * @param expiry - The stored expiry, in epoch milliseconds.
 * @param leadMs - How long before the expiry the renewal page opens.
 * @param now - The current time on session renewal's clock.
 * @returns The delay, in milliseconds.
 */
function delayForExpiry(expiry: number, leadMs: number, now: number): number {

  return Math.min(Math.max((expiry - leadMs) - now, MIN_RENEWAL_DELAY_MS), MAX_RENEWAL_DELAY_MS);
}

/**
 * Arms the session renewal of every declaring provider after the re-arm delay. This is the browser launch's call, made from the ready observer when a launch, a
 * relaunch or a maintenance restart is about to publish its browser, and it returns at once. A provider whose session was found signed out stays stopped, since a
 * launch proves nothing about a sign-in, and a provider whose cycle is running is told to re-arm when that run ends. Every arm resets the provider's run of
 * transient failures.
 * @param deps - The injected dependencies; defaults to defaultSessionRenewalDeps.
 */
export function armSessionRenewal(deps: SessionRenewalDeps = defaultSessionRenewalDeps): void {

  // The launch is usually requested by a stream's tune, so this runs as no stream's work, and the lines it logs carry no stream's ID.
  runOutsideStreamContext(() => {

    if(deps.isGracefulShutdown()) {

      return;
    }

    for(const provider of deps.getSessionRenewalProviders()) {

      const { id, name } = provider.signIn;
      const slot = scheduler.get(id);

      switch(slot?.state.kind) {

        case "running": {

          scheduler.write(id, { ...slot, state: { kind: "running", rearm: slot.state.rearm ?? "launch" } });

          break;
        }

        case "stopped": {

          LOG.debug("browser:session", "The %s session renewal stays stopped after the browser launch until a login on its site (%s).", name, slot.state.cause);

          break;
        }

        default: {

          const lastExpiry = slot?.lastExpiry ?? null;

          armSlot(provider, REARM_DELAY_MS, { failures: 0, lastExpiry }, deps);

          // The last stored expiry is what tells a relaunch that lands close to a session's expiry apart from one with the session's life still ahead of it.
          LOG.debug("browser:session", "Arming the %s session renewal in %ds after a browser launch; %s.", name, REARM_DELAY_MS / 1000,
            (lastExpiry === null) ? "it keeps no stored expiry" : "its stored expiry was last read as " +
            String(Math.round((lastExpiry - deps.clock.now()) / 1000)) + "s away");

          break;
        }
      }
    }
  });
}

/**
 * Resumes the session renewal of every declaring provider whose site a login session just ended on. This is the login-end observer's call, made with the
 * session's URL, and it is the one call that lifts a signed-out stop: it clears the stop, resets the run of transient failures, and arms the provider after the
 * re-arm delay, or tells a running cycle to re-arm when it ends, keeping no stored expiry in the arm, because the login's own page of the site may have moved
 * it. A login that ended without a sign-in costs one cycle, which finds the session still signed out and stops again.
 * @param url - The login session's URL; its registrable domain selects the providers to resume.
 * @param deps - The injected dependencies; defaults to defaultSessionRenewalDeps.
 */
export function resumeSessionRenewal(url: string, deps: SessionRenewalDeps = defaultSessionRenewalDeps): void {

  runOutsideStreamContext(() => {

    if(deps.isGracefulShutdown()) {

      return;
    }

    // The domain match is the provider registry's own, so a login URL on any host of the provider's registrable domain, its sign-in host among them, resumes it.
    const signInId = deps.getProviderForDomain(extractDomain(url))?.signIn.id;

    for(const provider of deps.getSessionRenewalProviders().filter((candidate) => candidate.signIn.id === signInId)) {

      const { id, name } = provider.signIn;
      const slot = scheduler.get(id);

      if(slot?.state.kind === "running") {

        scheduler.write(id, { ...slot, state: { kind: "running", rearm: "signIn" } });

        continue;
      }

      armSlot(provider, REARM_DELAY_MS, { failures: 0, lastExpiry: null }, deps);

      LOG.debug("browser:session", "Arming the %s session renewal in %ds after a login session on its site ended.", name, REARM_DELAY_MS / 1000);
    }
  });
}

/**
 * Stops every session renewal: disposes every armed timer, aborts a running cycle, which closes its page and ends its poll, and drops every slot. Called by the
 * exit sequence, so nothing scheduled can open a page after the browser has been closed. Safe to call when nothing is armed, and safe to call more than once.
 */
export function stopSessionRenewal(): void {

  scheduler.stop();
}

/**
 * Runs one renewal cycle for a provider whose timer fired: reads every gate, opens the renewal page through the shared helper when they all pass, holds it, and
 * settles the slot from what the hold found. Never rejects - it is driven by a timer with nobody to hand a rejection to, so every failure becomes an outcome.
 * @param provider - The declaring provider.
 * @param deps - The injected dependencies.
 * @returns A promise that resolves once the cycle has settled the provider's slot.
 */
async function runRenewalCycle(provider: SessionRenewalProvider, deps: SessionRenewalDeps): Promise<void> {

  const { id, name, renewal } = provider.signIn;
  const slot = scheduler.get(id);

  // A fire finds its own record in the slot, because every write that replaces an armed record disposes that record's timer first.
  if(slot?.state.kind !== "armed") {

    return;
  }

  const kept = { failures: slot.failures, lastExpiry: slot.lastExpiry };

  /* The gates, in their fixed order. Each is read synchronously, and no await lies between the last of them and the browser acquisition the helper reaches with
   * nothing awaited, so a cycle never acquires a browser the connected check found gone and session renewal never launches one; an await inserted here breaks that.
   * A shutdown and a missing browser leave the slot for the next launch. Every other gate skips the cycle and re-arms it after the re-arm delay with the run of
   * transient failures kept, so the gate is read again within the delay. A standing capture impairment is one of them, because a renewal page would hold the
   * impaired browser's repair relaunch off: an impairment cleared in place on the same browser resumes the renewal within the delay, and a repair relaunch's arm
   * replaces the standing timer.
   */
  if(deps.isGracefulShutdown()) {

    scheduler.write(id, null);

    return;
  }

  if(!deps.isBrowserConnected()) {

    LOG.debug("browser:session", "Skipping the %s session renewal: no browser is running, so the next launch arms it.", name);
    scheduler.write(id, null);

    return;
  }

  /* A stream on the provider and another page of its site held through the helper each mean a page of the site other than the renewal's own is open or
   * opening, and a login session on screen may be one on the site. Such a page can move the stored expiry, so a skip while any of them holds keeps no stored
   * expiry. They are read for every skip, whichever gate skipped, because the gates' fixed order lets an earlier gate skip while a later one's fact also holds,
   * and a skip with none of them keeps the stored expiry the slot read.
   */
  const loginOnScreen = deps.isLoginModeActive();
  const streaming = isDomainStreaming(provider.signIn.domain, deps);
  const pageHeld = deps.isBackgroundPageHeld(id);
  const keptBySkip = { failures: kept.failures, lastExpiry: (loginOnScreen || streaming || pageHeld) ? null : kept.lastExpiry };

  if(deps.getCaptureImpairment() !== null) {

    LOG.debug("browser:session", "Skipping the %s session renewal: the browser is impaired. Re-arming in %ds.", name, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, keptBySkip, deps);

    return;
  }

  // Renewing a service nobody uses serves no one, and a renewal records the login state it finds: one that finds its session gone would mark it as needing login, and
  // with nothing picked in Service Setup one that finds it live would count it as in use on its own. A provider not in use is read again at every fire, so one that comes
  // into use resumes its renewal within the re-arm delay.
  if(!deps.isSignInInUse(provider.signIn)) {

    LOG.debug("browser:session", "Skipping the %s session renewal: PrismCast does not count it as in use. Re-arming in %ds.", name, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, keptBySkip, deps);

    return;
  }

  // A login session is on screen in the shared window the renewal page would open in, and a sign-in on the provider renews its session anyway.
  if(loginOnScreen) {

    LOG.debug("browser:session", "Skipping the %s session renewal: a login session is on screen. Re-arming in %ds.", name, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, keptBySkip, deps);

    return;
  }

  /* A stream with a page on the provider, the page it plays or one still tuning, holds a page of its site, and that page renews the session inside its own window
   * while it is open. The match is each page the stream holds, as the registry's page reader names them, whose registrable domain is the sign-in record's
   * domain, so the gate reads the record's domain and a pending stream counts before its page exists. The gate is read again after the re-arm delay, so a
   * pending stream that fails before its page loads holds the renewal back no longer than that.
   */
  if(streaming) {

    LOG.debug("browser:session", "Skipping the %s session renewal: a stream on it holds its site open. Re-arming in %ds.", name, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, keptBySkip, deps);

    return;
  }

  // A precache walk, a login check's among them, or an on-demand discovery of the provider holds a page of its site, and a second page loaded beside it could
  // renew the session twice with one refresh token.
  if(pageHeld) {

    LOG.debug("browser:session", "Skipping the %s session renewal: another page of its site is open. Re-arming in %ds.", name, REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, keptBySkip, deps);

    return;
  }

  const signal = scheduler.signal();

  scheduler.write(id, { ...kept, state: { kind: "running", rearm: null } });

  LOG.debug("browser:session", "Opening %s to renew the %s session.", renewal.url, name);

  let outcome: CycleOutcome;

  try {

    // The renewal reads local storage rather than the rendered page, so the load waits only for the document, and the hold after it is the real wait.
    outcome = await withBackgroundPage({ holder: id, signal, url: renewal.url, waitUntil: "domcontentloaded",
      work: async ({ page }): Promise<CycleOutcome> => holdRenewalPage(page, provider, kept.lastExpiry, signal, deps) }, deps);
  } catch(error) {

    // No page, a navigation that timed out, an evaluate that threw or timed out, an expiry the reader could not read, and a page that died under the hold all land
    // here, and each is a failure a later cycle can get past.
    outcome = { kind: "transient", reason: formatError(error) };
  }

  settleCycle(provider, outcome, signal, deps);
}

/**
 * Holds the renewal page until the stored expiry moves past its first reading, the page reads no session, or the provider's hold lapses. The hold counts from
 * the page's load, the moment this is called, on the clock's monotonic reading, while the stored expiry, a time of day, is read against the clock's time of day.
 * A session found signed out is confirmed with how far past the stored expiry the page loaded, measured from the stored expiry the page read, or from the one
 * the slot kept when the page held none.
 * @param page - The renewal page, loaded.
 * @param provider - The declaring provider.
 * @param lastExpiry - The stored expiry the provider's slot kept from an earlier cycle, or null when it kept none.
 * @param signal - The stop controller's signal, which ends the poll.
 * @param deps - The injected dependencies; the poll, each read's bound and the signed-out page's classification run on their clock.
 * @returns How the hold ended.
 */
async function holdRenewalPage(page: Page, provider: SessionRenewalProvider, lastExpiry: Nullable<number>, signal: AbortSignal,
  deps: SessionRenewalDeps): Promise<CycleOutcome> {

  const { holdMs, leadMs, readExpiry } = provider.signIn.renewal;
  const loadedAt = deps.clock.monotonic();
  const loadTimeOfDay = deps.clock.now();
  const read = async (): Promise<Nullable<number>> => evaluateWithAbort(page, readExpiry, [], { clock: deps.clock, timeoutMs: EXPIRY_READ_TIMEOUT_MS });

  // How far past a stored expiry the page loaded, negative when it loaded short of it, or null for an expiry never read. The time of day at the load is the
  // reading it is measured on, because the expiry is a time of day.
  const pastExpiry = (expiry: Nullable<number>): Nullable<number> => (expiry === null) ? null : (loadTimeOfDay - expiry);
  const baseline = await read();

  if(baseline === null) {

    return confirmSignedOut(page, provider, "noSession", pastExpiry(lastExpiry), deps.clock);
  }

  // A session further from its expiry than the lead is one something else already renewed, and the site would not renew it from this page yet, so the page closes
  // at once rather than being held for a renewal that cannot come.
  if((baseline - deps.clock.now()) > leadMs) {

    return { expiry: baseline, kind: "current" };
  }

  const poll = await pollUntil({ cadenceMs: HOLD_CADENCE_MS, ceilingMs: Math.max(0, (loadedAt + holdMs) - deps.clock.monotonic()), clock: deps.clock, read,
    signal, until: (expiry): boolean => (expiry === null) || (expiry > baseline) });

  if(poll.status === "aborted") {

    return { kind: "transient", reason: "the renewal was stopped" };
  }

  if(poll.value === null) {

    return confirmSignedOut(page, provider, "noSession", pastExpiry(baseline), deps.clock);
  }

  if(poll.value > baseline) {

    return { expiry: poll.value, kind: "renewed" };
  }

  // The hold lapsed with the expiry where it was. Past the expiry the site's bootup clears the session rather than renewing it, so that is a session that is gone;
  // short of it, the site simply did not renew in time.
  if(poll.value <= deps.clock.now()) {

    return confirmSignedOut(page, provider, "expired", pastExpiry(poll.value), deps.clock);
  }

  return { expiry: poll.value, holdMs, kind: "lapsed" };
}

/**
 * Confirms a session found signed out against the page that found it, while that page is still open, and records the finding when it stands. A page on the
 * renewal URL's own host gives the provider's own verdict, and so does a page on another host that the classifier reads as the provider's authentication wall.
 * That verdict marks the provider's sign-in record as needing sign-in and warns once, logging at debug instead when that record already reads as needing
 * sign-in, and the line states how far past or short of the stored expiry the page loaded whenever that expiry is known. A page that landed on any other host
 * read that host's storage, which says nothing about the provider's session, so the finding is a transient failure naming the host, retried within the bound
 * on transient failures, and it marks nothing and warns nothing.
 * @param page - The renewal page.
 * @param provider - The declaring provider.
 * @param cause - How the session was found signed out.
 * @param pastExpiryMs - How far past the stored expiry the page loaded, negative when it loaded short of it, or null when no stored expiry is known.
 * @param clock - The clock the page's classification runs on.
 * @returns The signed-out outcome, or a transient one when the page landed on an unrelated host.
 */
async function confirmSignedOut(page: Page, provider: SessionRenewalProvider, cause: StopCause, pastExpiryMs: Nullable<number>, clock: Clock): Promise<CycleOutcome> {

  const { id, name, renewal, wall } = provider.signIn;
  const landedHost = URL.parse(page.url())?.hostname ?? "";

  // A moved home page or an outage page on another host would otherwise stop the renewal and tell a signed-in user to sign in again.
  if((landedHost !== URL.parse(renewal.url)?.hostname) &&
    ((await classifyBlockedPage(page, { clock, indicators: wall, requestedUrl: renewal.url })).kind !== "authWall")) {

    return { kind: "transient", reason: "the renewal page landed on " + landedHost + ", away from the provider's site and its login form" };
  }

  // How the stored login stood when the page loaded tells a session the site dropped ahead of its expiry from one whose renewals ran out past it.
  const standing = (pastExpiryMs === null) ? "" : ", and the page loaded " + String(Math.round(Math.abs(pastExpiryMs) / 1000)) + "s " +
    ((pastExpiryMs < 0) ? "short of" : "past") + " the stored expiry last read";
  const evidence = ((cause === "expired") ? "its stored session expired without a renewal" : "its page held no session") + " on " + landedHost + standing;
  const flagged = providerNeedsLogin(provider);

  recordSignInVerdict({ id, kind: "signIn" }, { verdict: "loggedOut" });

  if(flagged) {

    LOG.debug("browser:session", "The %s session renewal stops (%s), and the site already reads as needing login.", name, evidence);
  } else {

    LOG.warn("%s is logged out (%s), so PrismCast has stopped keeping its session alive. Log in to %s from the alert at the top of PrismCast's web page, or from " +
      "any %s channel's login icon in the channel table.", name, evidence, name, name);
  }

  return { cause, kind: "signedOut" };
}

/**
 * Settles a provider's slot from how its cycle ended. A stop during the cycle has already dropped the slot and a shutdown arms nothing, and neither records a
 * login. A renewal or a current session records a confirmed login under the provider's sign-in record, whatever the slot does next. A re-arm a launch or a
 * sign-in asked for during the run is honored after the re-arm delay, except that a launch never lifts a signed-out stop, and a sign-in's keeps no stored
 * expiry. Otherwise a renewal or a current session arms the next cycle at its expiry less the lead, a signed-out session stops the slot, a transient failure
 * re-arms after the re-arm delay, and a lapsed hold warns and re-arms after its own shorter delay, each of those last two counting in one run of failures until
 * it passes its bound.
 * @param provider - The declaring provider.
 * @param outcome - How the cycle ended.
 * @param signal - The stop controller's signal the cycle carried.
 * @param deps - The injected dependencies.
 */
function settleCycle(provider: SessionRenewalProvider, outcome: CycleOutcome, signal: AbortSignal, deps: SessionRenewalDeps): void {

  const { id, name, renewal } = provider.signIn;
  const slot = scheduler.get(id);

  if(signal.aborted || (slot?.state.kind !== "running")) {

    return;
  }

  if(deps.isGracefulShutdown()) {

    scheduler.write(id, null);

    return;
  }

  const { rearm } = slot.state;

  if(outcome.kind === "signedOut") {

    // A sign-in on the provider's site that ended during the run is the one thing that outranks the finding, since the page may have read before it landed.
    if(rearm === "signIn") {

      LOG.debug("browser:session", "A login session on the %s site ended during its renewal, so it re-arms in %ds.", name, REARM_DELAY_MS / 1000);
      armSlot(provider, REARM_DELAY_MS, { failures: 0, lastExpiry: null }, deps);

      return;
    }

    scheduler.write(id, { failures: 0, lastExpiry: null, state: { cause: outcome.cause, kind: "stopped" } });

    return;
  }

  /* A renewal or a current session read the login live, so it is recorded as a confirmed login under the provider's sign-in record, which a signed-out finding
   * marks and the in-use rule reads. The record comes before the re-arm branch, so a run a launch or a sign-in interrupted still records what
   * its page read. The same finding asks for a cookie carry, with the page already closed, so a session cookie its load set again is persistent ahead of the
   * schedule's next tick.
   */
  if((outcome.kind === "current") || (outcome.kind === "renewed")) {

    recordSignInVerdict({ id, kind: "signIn" }, { verdict: "confirmed" });
    deps.requestCookieCarry();
  }

  // A cycle that read the stored expiry leaves that reading as the slot's, a lapsed hold's among them, and a transient failure, whose outcome carries none,
  // leaves the slot's older one.
  const lastExpiry = (outcome.kind === "transient") ? slot.lastExpiry : outcome.expiry;

  // A login that ended on the provider's site during the run may have moved the stored expiry after the page read it, so its re-arm keeps no reading.
  if(rearm !== null) {

    LOG.debug("browser:session", "A %s during the %s session renewal re-arms it in %ds.", (rearm === "launch") ? "browser launch" : "login", name,
      REARM_DELAY_MS / 1000);
    armSlot(provider, REARM_DELAY_MS, { failures: 0, lastExpiry: (rearm === "signIn") ? null : lastExpiry }, deps);

    return;
  }

  switch(outcome.kind) {

    case "current":
    case "renewed": {

      const now = deps.clock.now();
      const delayMs = delayForExpiry(outcome.expiry, renewal.leadMs, now);
      const remaining = Math.round((outcome.expiry - now) / 1000);

      if(outcome.kind === "renewed") {

        LOG.debug("browser:session", "Renewed the %s session; its stored expiry is %ds away. Re-arming in %ds.", name, remaining, Math.round(delayMs / 1000));
      } else {

        LOG.debug("browser:session", "The %s session is outside its renewal window, its stored expiry %ds away. Re-arming in %ds.", name, remaining,
          Math.round(delayMs / 1000));
      }

      armSlot(provider, delayMs, { failures: 0, lastExpiry }, deps);

      return;
    }

    case "lapsed":
    case "transient": {

      const failures = slot.failures + 1;

      // Dropping the slot probably costs the session, so the drop is logged at warn as it happens rather than left for the user to find at a tune.
      if(failures > MAX_TRANSIENT_REARMS) {

        LOG.warn("The %s session renewal failed %d times in a row (%s), so PrismCast resumes it at the next Chrome launch.", name, failures,
          (outcome.kind === "lapsed") ? "the stored expiry did not move within " + String(outcome.holdMs / 1000) + "s" : outcome.reason);
        scheduler.write(id, null);

        return;
      }

      // A lapsed hold is a site slow to renew, and only the tries left inside its window before the expiry stand between it and a logout, so the lapse is
      // logged at warn as it happens and the next try comes sooner than the general re-arm.
      if(outcome.kind === "lapsed") {

        LOG.warn("The %s site did not renew its session within the %ds its renewal page was held, so PrismCast tries again in %ds.", name,
          outcome.holdMs / 1000, LAPSE_REARM_DELAY_MS / 1000);
        armSlot(provider, LAPSE_REARM_DELAY_MS, { failures, lastExpiry }, deps);

        return;
      }

      LOG.debug("browser:session", "The %s session renewal failed (%s). Re-arming in %ds.", name, outcome.reason, REARM_DELAY_MS / 1000);
      armSlot(provider, REARM_DELAY_MS, { failures, lastExpiry }, deps);

      return;
    }

    default: {

      assertNever(outcome);
    }
  }
}
