/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * windowSync.ts: The shared browser window's presentation policy and its serialized executor.
 *
 * The shared browser window rests minimized: the desktop stays clear and the GPU idle, and Chrome's tab capture reads the emulated surface each capture page
 * declares, which does not depend on the window being presented. The one reason the window comes on screen is login mode, where a human has to see and click it.
 * Chrome restores a minimized window on its own at several points - opening a tab in it, navigating a page, a player entering fullscreen - which is why the policy
 * is re-applied at every lifecycle transition rather than set once: each pass returns the window to where the policy puts it.
 *
 * The decision is a pure function over that one input, and every caller reaches it through one serialized executor. That shape is deliberate: window presentation
 * is a single shared resource driven from every lifecycle transition there is (startup, establishment, teardown, recovery, precaching, login, restart), and gating
 * each of those call sites individually is what let a stale decision land after a fresh one. Here a decision cannot be older than the command that carries it,
 * because the input is read inside the serialized loop, immediately before the command that acts on it. The two window primitives wait on the window manager for
 * different lengths of time - the un-minimize path polls until the window reports its restore, the minimize path lets a transition already in flight settle
 * before it sends and, with lifecycle debugging on, polls until the window reports itself minimized - and the difference stops mattering for the same reason.
 *
 * The executor runs no timer and polls for no trigger: triggers are events, such as a capture page established, a stream ended, a discovery walk finished, or
 * login started or ended. Convergence comes from the drain loop, which keeps passing until no request is outstanding.
 *
 * The module is dependency-free by design, in the shape captureLock.ts established: it imports no browser state and constructs nothing, taking its whole world
 * through WindowSyncDeps. browser/index.ts owns the supervisor and therefore builds the one production instance.
 */
import { LOG, formatError, runOutsideStreamContext } from "../utils/index.ts";
import type { Nullable } from "../types/index.ts";
import type { Page } from "puppeteer-core";

// Types.

/**
 * The two presentation states this application drives the shared browser window between.
 */
export type WindowVisibility = "minimized" | "normal";

/**
 * The collaborators the executor composes on. Every member is injected so the executor can be driven with fakes at its own boundary, with no browser in the process.
 */
export interface WindowSyncDeps {

  // Reports whether a user is authenticating in the browser window. Read fresh on every pass.
  readonly isLoginModeActive: () => boolean;

  // Reports whether the process is tearing down. A pass that sees this abandons the loop without issuing a command, since window presentation is meaningless for a
  // browser that is closing and the command would race the teardown.
  readonly isShuttingDown: () => boolean;

  // Puts the window into its minimized state.
  readonly minimize: (page: Page) => Promise<void>;

  /* Produces the page whose CDP session carries this pass's window command, preferring the one the caller supplied. The resolution carries its own cleanup: dispose
   * is null for a page that was borrowed from the browser, and closes-and-releases a page the resolver had to create, so the loop releases exactly what the
   * resolution created and nothing else. A null resolution means there is no window to act on and the pass is skipped.
   */
  readonly resolvePage: (preferred: Nullable<Page>) => Promise<Nullable<{ dispose: Nullable<() => Promise<void>>; page: Page }>>;

  // Restores the window to its normal, visible state.
  readonly unminimize: (page: Page) => Promise<void>;
}

// Functions.

/**
 * Decides how the shared browser window should be presented. This is the single owner of that policy: the window is on screen for a login session and minimized
 * otherwise.
 * @param options - The live input the decision reads.
 * @param options.loginActive - Whether a user is authenticating in the window and needs to see and click it.
 * @returns The presentation state the window should be in.
 */
export function decideWindowVisibility(options: { loginActive: boolean }): WindowVisibility {

  return options.loginActive ? "normal" : "minimized";
}

/**
 * Builds the serialized executor that keeps the window's presentation in agreement with the policy. The returned function is what every trigger site calls; it
 * takes an optional page to prefer for the CDP session and resolves once a pass that started at or after the call has completed.
 *
 * Requests coalesce rather than queue. A call marks work outstanding and then waits for a settled boundary at which nothing is outstanding, sharing whichever run
 * is live rather than starting one of its own - so a waiter never resolves ahead of the effect it asked for, and a storm of triggers costs one CDP command per
 * genuine state change rather than one per trigger. The one case that resolves a waiter without a command is a pass that failed, which is deliberate: window
 * presentation is cosmetic enough that no caller should fail or spin over it.
 * @param deps - The injected collaborators.
 * @returns The trigger function, which is safe to call concurrently and from any layer.
 */
export function createWindowVisibilitySync(deps: WindowSyncDeps): (page?: Page) => Promise<void> {

  // Whether at least one request is outstanding. The drain loop clears it before each pass, so a trigger arriving mid-pass queues another pass rather than being
  // absorbed by the one already running.
  let pending = false;

  // The page the most recent page-carrying caller asked to use, consumed by the next pass. Callers with no page in hand leave it as it stands.
  let preferredPage: Nullable<Page> = null;

  // The live run, or null when no pass is in flight. Doubles as the coalescing gate and as the promise every waiter shares.
  let run: Nullable<Promise<void>> = null;

  /**
   * Runs passes until no request is outstanding. Each pass re-reads the policy inputs and resolves its own page, so nothing carries over from the pass before it.
   */
  const drain = async (): Promise<void> => {

    /* eslint-disable no-await-in-loop -- serialization is the whole purpose of this loop: each pass must complete its CDP command before the next pass reads state,
     * because a parallel pass would be exactly the stale-decision race the executor exists to remove.
     */
    while(pending) {

      // Cleared before the pass rather than after it, so a trigger that lands while this pass is in flight is honored by another pass instead of being lost to
      // the one already reading state.
      pending = false;

      // Checked inside the loop, not once on entry: a coalesced pass can begin after teardown started, and issuing a window command into a closing browser buys
      // nothing.
      if(deps.isShuttingDown()) {

        return;
      }

      const requested = preferredPage;

      preferredPage = null;

      let resolution: Nullable<{ dispose: Nullable<() => Promise<void>>; page: Page }> = null;

      try {

        // Resolved fresh on every pass. Tab replacement closes the page a previous pass used, and the CDP layer swallows a command issued into a closed page, so
        // a carried-over resolution would let a pass silently do nothing.
        resolution = await deps.resolvePage(requested);

        if(!resolution) {

          continue;
        }

        /* The input is read here, immediately before the command that acts on it, and the decision is taken from that same local. Serialization does the rest:
         * with one pass in flight at a time, no staler decision can be waiting behind this one to land after it. A restore is awaited to its confirmation (or to
         * its ceiling), so a login session that goes on to present the window to a user does so against a window Chrome has reported restored; a window already
         * on screen costs a single state read.
         */
        const visibility = decideWindowVisibility({ loginActive: deps.isLoginModeActive() });

        if(visibility === "normal") {

          await deps.unminimize(resolution.page);
        } else {

          await deps.minimize(resolution.page);
        }

        /* A page that died under the command took the command with it - the CDP layer swallows anything issued into a detaching target, and a terminating stream
         * closes its page fire-and-forget, which can leave that page listed as open for a moment longer. Queueing one more pass re-resolves a live page. This
         * converges rather than spinning, because a closed page is never resolved again.
         */
        if(resolution.page.isClosed()) {

          pending = true;
        }
      } catch(error) {

        /* A failed pass is not worth retrying on its own account: the next state transition triggers another one, and window presentation is cosmetic enough that
         * a caller should not fail over it. Clearing the outstanding flag on the way out is what makes that true for the trigger below as well, since it waits
         * for a settled boundary with nothing outstanding: a request that arrived during this pass is dropped with the pass rather than driving another command
         * straight back at a browser that has just refused one, and a steady arrival of triggers through failing passes cannot hold a caller in that retry.
         */
        pending = false;

        LOG.debug("browser:lifecycle", "Browser window visibility sync failed: %s.", formatError(error));

        break;
      } finally {

        // Release exactly what the resolution created. A borrowed page carries no dispose and must survive the pass.
        if(resolution?.dispose) {

          await resolution.dispose();
        }
      }
    }

    /* eslint-enable no-await-in-loop */
  };

  /**
   * Hands back the run in flight, starting one when none is. Kept separate from the trigger below so the slot is read and filled in one place. The drain runs as
   * no stream's work, because every waiter shares the run that is live, so the stream whose trigger started it is only the first of them: in that stream's
   * context, its end would abort the pass's bounded calls for every waiter sharing it.
   * @returns The live run.
   */
  const currentRun = (): Promise<void> => {

    run ??= runOutsideStreamContext(drain).finally(() => {

      run = null;
    });

    return run;
  };

  return async (page?: Page): Promise<void> => {

    if(page) {

      preferredPage = page;
    }

    pending = true;

    /* Wait across settle boundaries rather than attaching to whichever run happens to be live. A run that has already taken its last look at the outstanding flag
     * is still assigned for the microtask it takes to clear itself, and a request landing in that window would join it and resolve with nothing having acted on
     * it. Re-reading the flag after each settled run closes that window: this returns only at a boundary where no request is outstanding, which is the guarantee
     * every awaiting caller is entitled to - login mode awaits this before presenting the window to a user, and a false resolution there hands the user a
     * window that was never brought on screen.
     *
     * The first pass is unconditional, because the line above just marked a request. Requests still coalesce: concurrent callers share whatever run is live and
     * cost one command per genuine state change, not one per caller.
     */
    do {

      // eslint-disable-next-line no-await-in-loop -- waiting on successive runs is the point: each pass has to settle before this caller can read the flag again.
      await currentRun();

    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the drain loop clears both of these from its own closure; TS cannot track that.
    } while(pending || run);
  };
}
