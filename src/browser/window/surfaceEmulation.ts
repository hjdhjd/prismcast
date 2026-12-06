/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * surfaceEmulation.ts: The surfaces PrismCast declares on its pages, and the tab-activation heal that re-affirms a capture page's surface.
 */

import type { CDPSession, Page } from "puppeteer-core";
import { EvaluateAbortError, LOG, evaluateWithAbort, formatError, withDisposingBound, withEvaluateBound } from "../../utils/index.ts";
import { CONFIG } from "../../config/settings/configuration.ts";
import type { Clock } from "homebridge-plugin-utils";
import type { PixelSize } from "../../types/index.ts";
import { getPresetViewport } from "../../config/settings/presets.ts";
import { systemClock } from "homebridge-plugin-utils";

// Chrome's documented value for disabling the device-scale-factor part of a metrics override, leaving the display's own density in effect. Naming it keeps the
// sentinel from reading as a literal density of zero.
const NATIVE_DENSITY = 0;

/**
 * Declares a device-metrics override on a page: the given dimensions at the density the caller names. Every surface this module declares is built here, so a
 * page's emulation goes through exactly one command.
 * @param page - The page to declare the surface on.
 * @param surface - The dimensions to declare.
 * @param deviceScaleFactor - The pixel density to declare. NATIVE_DENSITY leaves the display's own density in effect.
 * @returns The dimensions declared on the page.
 */
async function declareSurface(page: Page, surface: PixelSize, deviceScaleFactor: number): Promise<PixelSize> {

  await page.setViewport({ deviceScaleFactor, height: surface.height, width: surface.width });

  return { height: surface.height, width: surface.width };
}

/* The session each capture page declares its visible size on, created once by the page's capture surface emulation and kept for the page's life. Chrome restores
 * a page's visible size when the session that declared it detaches, so nothing here ever detaches one: it ends with its page, and keying on the page lets the
 * entry go with it.
 */
const visibleSizeSessions = new WeakMap<Page, CDPSession>();

// The capture pages whose visible size has warned, so each page warns once however many re-affirmations its session refuses.
const visibleSizeWarnedPages = new WeakSet<Page>();

/**
 * Warns, once per page, that a capture page's visible size could not be declared. A stream's end is no refusal, so it propagates to the caller instead.
 * @param page - The capture page.
 * @param error - What the session's creation or the command rejected with.
 * @throws EvaluateAbortError when the stream ended during the declaration.
 */
function noteVisibleSizeRefused(page: Page, error: unknown): void {

  if(error instanceof EvaluateAbortError) {

    throw error;
  }

  if(visibleSizeWarnedPages.has(page)) {

    return;
  }

  visibleSizeWarnedPages.add(page);

  LOG.warn("The capture page's visible size could not be declared, so an embedded player may paint only part of the capture: %s.", formatError(error));
}

/**
 * Sends a capture page's visible size on the session that holds it, warning once per page for a command Chrome refuses.
 * @param page - The capture page.
 * @param session - The session the page holds for its life.
 * @param size - The visible size to declare, the page's declared surface.
 * @throws EvaluateAbortError when the stream ended during the command.
 */
async function sendVisibleSize(page: Page, session: CDPSession, size: PixelSize): Promise<void> {

  try {

    await withEvaluateBound(() => session.send("Emulation.setVisibleSize", { height: size.height, width: size.width }));
  } catch(error) {

    noteVisibleSizeRefused(page, error);
  }
}

/**
 * Declares a capture page's visible size, the area Chrome paints, at its surface's width and height. The device-metrics override sizes the page's layout, while
 * the visible size is what a cross-site frame, which renders in a process of its own, paints into: without it that frame paints only the part of itself the
 * window's view shows, so an embedded player styled to fill the surface is cut where the window ends. Chrome keeps the size only while the session that declared
 * it stays attached, so the session is created here once per page, through withDisposingBound with a late detach for a creation that lands after its bound gave
 * up, and kept for the page's life. The command is experimental and deprecated with no supported equivalent, so a refused creation or command warns once per
 * page and the establishment goes on without it. Browser.setContentsSize is no replacement, because Chrome refuses it while the window is minimized and it sizes
 * the window, which the screen caps at its own height.
 * @param page - The capture page, its surface just declared.
 * @param size - The declared surface.
 * @throws EvaluateAbortError when the stream ended during the declaration.
 */
async function declareVisibleSize(page: Page, size: PixelSize): Promise<void> {

  let session = visibleSizeSessions.get(page);

  if(!session) {

    try {

      session = await withDisposingBound(() => page.createCDPSession(), async (late) => late?.detach());
    } catch(error) {

      noteVisibleSizeRefused(page, error);

      return;
    }

    visibleSizeSessions.set(page, session);
  }

  await sendVisibleSize(page, session, size);
}

/**
 * Emulates a capture surface on a page that is about to be captured: the dimensions the caller hands it, the stream's own surface, declared at the pixel density
 * the display actually has. The surface arrives as a parameter because the stream decided it once, when it registered, so every capture the stream establishes -
 * its first and each tab replacement - declares the same surface whatever a later save or a later learned size says. Chrome composes an active tab's capture
 * from the window presentation unless the page's device-metrics override declares a density explicitly and that density matches the display's real one, so the
 * density is read from the page itself - a page carrying no declared density reports the display's own - and declared back before capture acquires the page.
 * The page's visible size follows the override, declared at the same width and height on the session the page keeps for its life.
 * @param page - The page to emulate the capture surface on.
 * @param surface - The dimensions to declare, the stream's capture surface.
 * @returns The dimensions declared on the page.
 */
export async function emulateCaptureSurface(page: Page, surface: PixelSize): Promise<PixelSize> {

  const reportedDensity = await evaluateWithAbort(page, (): number => window.devicePixelRatio);

  // A reading that is not a positive finite number is no measurement at all, and the compositor still needs an explicit density...1 is the density of an
  // unscaled display, which is the safest thing to declare when the page cannot say.
  const densityIsUsable = Number.isFinite(reportedDensity) && (reportedDensity > 0);
  const deviceScaleFactor = densityIsUsable ? reportedDensity : 1;

  if(!densityIsUsable) {

    LOG.warn("The capture page reported a pixel density of %s. Emulating the capture surface at a density of %d instead.", reportedDensity, deviceScaleFactor);
  }

  const declared = await declareSurface(page, surface, deviceScaleFactor);

  await declareVisibleSize(page, declared);

  LOG.debug("browser:lifecycle", "Emulated the capture surface at %dx%d with a pixel density of %s.", declared.width, declared.height, deviceScaleFactor);

  return declared;
}

/**
 * Emulates the layout surface on a page that is laid out but never captured: the configured quality preset's dimensions at the display's own density. The guide
 * walks were written against that layout and the launch-gate capture probe acquires against it, so declaring it is what keeps both on the surface they were
 * validated on. The preset is read from the running configuration at each declaration, because a layout page belongs to no stream, so the next guide walk after a
 * saved preset lays out at the new one. The density stays the display's, because nothing reads this page's pixels. The declared dimensions are returned so the
 * caller holds its capture constraints to the surface that was emulated rather than reading the preset a second time.
 * @param page - The page to emulate the layout surface on.
 * @returns The dimensions declared on the page.
 */
export async function emulateLayoutSurface(page: Page): Promise<PixelSize> {

  return declareSurface(page, getPresetViewport(CONFIG), NATIVE_DENSITY);
}

/**
 * Re-issues a capture page's own standing device-metrics override. Chrome composes the capture of a selected tab from the window's fitted presentation rather than
 * from the emulated surface, and re-sending the page's standing override is what moves the composition back to the emulated surface, while a capture already
 * composing that surface is left exactly as it was. Callable at any time, from anywhere, at any frequency, because the values sent are the ones Puppeteer has
 * already declared on this page - nothing about the page's emulation changes.
 *
 * The re-issue goes through the page's own emulation session, the one Puppeteer keeps on the page's primary target, because the override is only as durable as
 * the session that holds it and Chrome restores the window's view size when a session that declared one detaches. The override sets the visible size along with
 * it, so the page's declared visible size is sent again after it, on the session the capture surface emulation created for that page.
 * @param page - The page to re-affirm. A page carrying no explicitly declared density is left alone.
 * @throws Whatever the viewport setter rejects with, or the stream's end during the visible size's re-send. Each trigger site decides whether that matters to it.
 */
export async function reaffirmCaptureSurface(page: Page): Promise<void> {

  /* An explicitly declared, positive density is precisely the mark of a capture page, which is what makes this function safe to fire at any page from any trigger.
   * A page PrismCast has not emulated carries no viewport at all and falls out on the first test; a page emulated for layout declares the display's own density
   * through Chrome's disable value of 0, which the positive test excludes.
   */
  const viewport = page.viewport();

  if(!viewport) {

    return;
  }

  const deviceScaleFactor = viewport.deviceScaleFactor;

  if((typeof deviceScaleFactor !== "number") || !(deviceScaleFactor > 0)) {

    return;
  }

  await page.setViewport(viewport);

  // The device-metrics override sets the visible size along with it, so the declared one goes out again after it, on the session that holds it.
  const session = visibleSizeSessions.get(page);

  if(session) {

    await sendVisibleSize(page, session, viewport);
  }
}

/* The follow-up re-issue schedule a tab activation runs, expressed as offsets in milliseconds from the activation's own invocation rather than as gaps between
 * shots. Chrome switches an activated tab's capture to the window's fitted presentation only after the focus event has fired, so the immediate re-issue that
 * event triggers lands too early to stick (measured 2026-08-30: a selected capture tab's recording stayed fitted for upwards of forty seconds, until the
 * monitor's periodic re-affirmation healed it completely with the tab still selected). These offsets bracket the switch so one shot lands just past it, the last
 * rung allowing for platforms slower than the one measured. Every shot beyond the one that sticks is a no-op by reaffirmCaptureSurface's own contract, and the
 * monitor's periodic re-affirmation remains the backstop bounding anything the whole ladder misses.
 */
const ACTIVATION_REAFFIRM_LADDER_MS: readonly number[] = [ 250, 750, 1500, 3000 ];

/**
 * Builds the callback the page's focus binding invokes: an immediate re-issue, then a ladder of follow-ups at ACTIVATION_REAFFIRM_LADDER_MS's offsets from this
 * invocation. The ladder is what makes the heal land, because the compositor's switch outlasts the focus event announcing it - the immediate shot alone cannot
 * reach the far side of the switch, so later shots have to.
 *
 * Invocations supersede rather than accumulate. A generation counter makes the newest invocation the owner of the rung schedule: the duplicate focus events a
 * single activation fires collapse into one schedule a few milliseconds newer than the first, while an activation that genuinely arrives later - another click -
 * gets a full bracket timed from its own moment instead of inheriting the tail of an in-flight one.
 * The counter lives in this closure, so a callback supersedes only the ladders it started itself and two streams' pages cannot reach each other's schedules.
 *
 * Nothing cancels a superseded ladder, because nothing has to: it returns at its next generation check, a shot against a page mid-teardown rejects into the
 * swallow below, and a shot that never settles leaves its ladder awaiting a promise nobody holds. The counter needs no reset for the same reason - a newer
 * invocation is itself the invalidation - and the schedule holds no timers, only awaited sleeps.
 *
 * A rejection is swallowed into a debug line because a focus event races page teardown by nature - the tab a user just selected can be the one a terminating
 * stream is closing - and the periodic re-affirmation corrects anything a lost re-issue leaves behind.
 * @param page - The capture page this callback re-affirms.
 * @param reaffirm - The re-issue to invoke. A parameter rather than a direct call so the callback's behavior can be driven on its own: what it does with the page
 *                   it was built for, what schedule it keeps, and what it does with a rejection, is the whole of its contract.
 * @param clock - The time source the ladder's waits run on. Defaults to the system clock.
 * @returns The callback, which never rejects. Its promise settles once the ladder is spent, which the page-side listener does not wait on.
 */
export function makeFocusReaffirmCallback(page: Page, reaffirm: (page: Page) => Promise<void>, clock: Clock = systemClock): () => Promise<void> {

  // The generation this closure hands out. It only ever increments: an invocation claims the next one and owns the rung schedule until a later invocation claims
  // a higher one.
  let generation = 0;

  // One rung's re-issue. The offset it was scheduled at is carried on the debug line, so a swallowed failure says which shot spoke; the immediate shot reports zero.
  const fireShot = async (offsetMs: number): Promise<void> => {

    try {

      await reaffirm(page);
    } catch(error) {

      LOG.debug("browser:lifecycle", "Could not re-affirm the capture surface after a tab activation (+%sms): %s.", offsetMs, formatError(error));
    }
  };

  return async (): Promise<void> => {

    const mine = ++generation;

    await fireShot(0);

    let previousOffsetMs = 0;

    for(const offsetMs of ACTIVATION_REAFFIRM_LADDER_MS) {

      // eslint-disable-next-line no-await-in-loop -- The pacing is the point: each rung waits out the distance left to its own offset before anything else runs.
      await clock.delay(offsetMs - previousOffsetMs);

      // A newer activation owns the schedule, and it carries its own rungs timed from its own moment, so this ladder has nothing left to contribute.
      if(generation !== mine) {

        return;
      }

      // eslint-disable-next-line no-await-in-loop -- Sequential by design: a rung's re-issue settles before the wait toward the next rung begins.
      await fireShot(offsetMs);

      previousOffsetMs = offsetMs;
    }
  };
}

/**
 * The collaborators a page's heal is built from: the time source its ladder's waits run on, and the re-issue each of its shots performs. Injected as a default
 * parameter in the shape CreatePageWithCaptureDeps, TabCaptureDeps, and PrecachingDeps already use, so a test drives the bound callback through the install point
 * itself rather than around it. The port holds no state, and production call sites pass nothing.
 */
export interface ActivationHealDeps {

  readonly clock: Clock;
  readonly reaffirm: (page: Page) => Promise<void>;
}

// The production collaborators.
const defaultActivationHealDeps: ActivationHealDeps = { clock: systemClock, reaffirm: reaffirmCaptureSurface };

/**
 * Installs the tab-activation heal on a capture page. Chrome composes the capture of a selected tab from the window's fitted presentation, so the instant a
 * capture tab becomes the selected one that capture starts recording a clipped view of itself; the re-issue ladder this installs moves the composition back to
 * the emulated surface about a second later.
 *
 * The exposed binding is fired by a focus listener inside the page, which covers the activation that arrives with a user's click focusing the browser window.
 * PrismCast itself selects no capture tab, so that click is the activation left to heal.
 *
 * The listener is registered through evaluateOnNewDocument so it survives the page's navigations, exactly as the shared video-selector helper does, and the
 * binding survives them on Puppeteer's own terms.
 * @param page - The capture page to install the heal on.
 * @param deps - The clock and the re-issue the ladder runs on. Defaults to the production pair.
 */
export async function installActivationHeal(page: Page, deps: ActivationHealDeps = defaultActivationHealDeps): Promise<void> {

  await withEvaluateBound(() => page.exposeFunction("__prismcastReaffirmSurface", makeFocusReaffirmCallback(page, deps.reaffirm, deps.clock)));

  await withEvaluateBound(() => page.evaluateOnNewDocument((): void => {

    window.addEventListener("focus", (): void => {

      void window.__prismcastReaffirmSurface?.();
    });
  }));
}
