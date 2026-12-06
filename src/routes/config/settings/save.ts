/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * save.ts: The settings-surface save and the server restart it may schedule, for the PrismCast configuration interface.
 */

import { LOG, isRunningAsService } from "../../../utils/index.ts";
import { NEXT_STREAM_SCOPE, REACTIVITY_BADGES } from "../vocabulary.ts";
import { agreeing, plural } from "../../../utils/rules/words.shared.ts";
import type { ApplyResult } from "../../../config/settings/reactivity.ts";
import type { Nullable } from "../../../types/index.ts";
import type { ResponseExitDeps } from "../../http/responseExit.ts";
import type { UserConfig } from "../../../config/settings/store/configFile.ts";
import { emitCurrentSystemStatus } from "../../../streaming/systemStatus.ts";
import { formatSettingCount } from "../vocabulary.shared.ts";
import { getStreamCount } from "../../../streaming/registry.ts";
import { saveConfiguration } from "../../../config/settings/configuration.ts";
import { scheduleExitAfterResponse } from "../../http/responseExit.ts";

/* This module holds the save every writer of the settings surface takes and the restart scheduling that save may trigger, and it hands a scheduled or forced
 * restart's exit to the scheduled exit in routes/http/responseExit.ts, which runs the one exit sequence once the response has flushed. Its value imports under
 * routes/ are the vocabulary leaf and that exit module, and nothing else it reaches is a route module, so no module-initialization cycle can pass through it,
 * and every consumer imports it directly rather than through a barrel.
 */

/**
 * Result of scheduling a server restart.
 */
export interface RestartResult {

  // Number of active streams at the time of the restart request.
  activeStreams: number;

  // Whether the restart was deferred due to active streams.
  deferred: boolean;

  // The message to display to the user.
  message: string;

  // Whether the server will auto-restart (true if running as a service, false if manual restart required).
  willRestart: boolean;
}

/**
 * Combined result of applying a configuration change. apply describes which subsystems took the change live, deferred it, or rejected it; restart is non-null
 * only when at least one change deferred and a restart was scheduled. Callers use this shape to build the user-facing response message and to decide which UI
 * dialog to show (active-streams deferral, restart-in-progress spinner, or a simple toast).
 */
export interface ApplyConfigurationResult {

  // The result of dispatching the diff to registered handlers.
  apply: ApplyResult;

  // The restart schedule outcome, or null if no restart was scheduled.
  restart: Nullable<RestartResult>;
}

/**
 * Schedules the process exit that carries out a server restart, for the service layer to start PrismCast again. It composes the restart's log message and
 * hands it, with a request for the relaunch step, to the exit a restart or an upgrade response schedules, which waits for the response to reach the client and
 * then runs the exit sequence: the relaunch helper is spawned where the platform needs one, the active streams' resume state is saved and the streams
 * terminated, and everything a service stop drains is drained before the process goes. Every restart the settings surface triggers, whether a save scheduled
 * it or the settings page forced it, takes this path.
 * @param reason - A description of why the server is restarting, used in the log message.
 * @param deps - The scheduled exit's ports, optional so a test can hand in a recording sequence and read the message composed here; production never passes
 * them, so the scheduled exit's own defaults apply.
 */
export function scheduleRestartExit(reason: string, deps?: ResponseExitDeps): void {

  scheduleExitAfterResponse({ message: "Exiting to restart " + reason + ".", relaunch: true }, deps);
}

/**
 * Schedules a server restart for a save that holds a restart-class change, after a brief delay so the response is sent first. Not running as a service, nothing
 * can restart the process, so the result asks the user to restart PrismCast for the settings marked Restart. Running as a service with active streams, the
 * restart is deferred until the streams end, so the client can show a dialog and let the user choose to wait or force it. Otherwise the exit sequence runs
 * for the service layer to start PrismCast again.
 * @param reason - A description of why the server is restarting, used in the log message.
 * @returns Information about the restart including the message to display and whether auto-restart will occur.
 */
export function scheduleServerRestart(reason: string): RestartResult {

  const willRestart = isRunningAsService();

  // When not running as a service, nothing can restart the process for the user, so the message asks for a manual restart of the settings marked Restart.
  if(!willRestart) {

    LOG.info("Settings saved %s. The settings marked %s take effect after a manual restart.", reason, REACTIVITY_BADGES.restart.label);

    return {

      activeStreams: 0,
      deferred: false,
      message: "Settings saved. Restart PrismCast for the settings marked " + REACTIVITY_BADGES.restart.label + " to take effect.",
      willRestart: false
    };
  }

  // Check for active streams. If streams are active, defer the restart to avoid interrupting recordings or live viewing.
  const activeStreams = getStreamCount();

  if(activeStreams > 0) {

    LOG.info("Settings saved %s. Restart deferred until %d active stream(s) end.", reason, activeStreams);

    return {

      activeStreams,
      deferred: true,
      message: "Settings saved. " + String(activeStreams) + " stream(s) are active.",
      willRestart: true
    };
  }

  // No active streams, so the restart goes ahead at once through the one exit sequence.
  scheduleRestartExit(reason);

  return {

    activeStreams: 0,
    deferred: false,
    message: "Settings saved. Server is restarting...",
    willRestart: true
  };
}

/**
 * Saves a change to the settings surface through the one validated save and schedules a server restart only when the save holds a restart-class change of its
 * own for a restart. Every writer of the settings surface - the /config save, the /config/import handler, and the debug page - calls it with the mutation it
 * wants applied to the file. The returned shape lets each caller tailor its response message and pick between the "show toast" and "restart in progress" UI
 * flows, and lets the debug page, whose redirect carries no response body, log the outcome instead.
 *
 * Rejected changes do not trigger a restart on their own - rejection means a handler refused the change after the disk write, so the value is persisted but
 * the live side-effect did not occur (e.g., a handler that refused to start a port-conflicting server). Callers should surface rejected reasons to the user so
 * they can fix the underlying cause and re-save rather than restarting blindly.
 *
 * Once the reconcile resolves, the save composes the current system status for the page, so a saved stream limit reaches every connected tab without a reload;
 * the status dedupe compares the fields the page renders from the status, Chrome's connection and capture mark, the memory in whole megabytes, the active
 * streams and the limit, and turns that emission into nothing when none of them changed.
 * @param reason - A description of why configuration is changing, used in the restart log message when a restart is scheduled.
 * @param mutator - Applies the change to the current configuration file in place.
 * @returns Combined apply and restart result.
 * @throws ConfigurationRejectedError when the saved configuration would fail validation, and the store's error when the file cannot be parsed, read, or written.
 */
export async function applyConfigurationChange(reason: string, mutator: (current: UserConfig) => void): Promise<ApplyConfigurationResult> {

  const apply = await saveConfiguration(mutator);

  // A save can change a field the page renders from the status, since the stream limit is live. The caller of a status change owns its emission, as every other
  // status change's caller does, so the save composes the status here; the dedupe turns it into nothing when none of the fields it compares changed.
  void emitCurrentSystemStatus();

  // When this save holds nothing for a restart, there is nothing for the service layer to do: what the save asked for is realized or reported refused.
  if(apply.deferred.length === 0) {

    return { apply, restart: null };
  }

  // This save introduced a restart-class change - schedule a restart so the service layer starts PrismCast again on the new state.
  return { apply, restart: scheduleServerRestart(reason) };
}

/**
 * Builds the user-facing message for a save response from the apply and restart outcome, picking the strongest signal: a scheduled restart's own message;
 * otherwise, when a handler refused a change, the count of refusals with the first reason; otherwise the saved sentence, followed by one sentence for the
 * settings applied live and one for the settings that apply to streams started after the save, each present only when its list is non-empty. Every surface
 * that reports a save reads this one composer, so they all say the same thing.
 * @param result - The combined apply and restart result.
 * @returns The message describing the outcome.
 */
export function describeConfigurationOutcome(result: ApplyConfigurationResult): string {

  // A scheduled restart's message already tells the user what this save needs from them, so it stands alone.
  if(result.restart) {

    return result.restart.message;
  }

  const { applied, nextStream, rejected } = result.apply;

  // Surface the first rejection reason so the user gets a directly actionable hint without scanning the structured payload. Every reason is a complete
  // sentence ending in its own punctuation, so the message carries it verbatim.
  if(rejected.length > 0) {

    const firstReason = rejected[0]?.reason ?? "The reason was not reported.";

    return "Settings saved, but " + plural(rejected.length, "change") + agreeing(rejected.length, " was", " were") + " rejected: " + firstReason;
  }

  const sentences = ["Settings saved."];

  if(applied.length > 0) {

    sentences.push(formatSettingCount(applied.length) + " applied live.");
  }

  // The next-stream sentence agrees its verb with the count, since its subject is the count phrase itself.
  if(nextStream.length > 0) {

    sentences.push(formatSettingCount(nextStream.length) + " " + agreeing(nextStream.length, "applies", "apply") + " to " + NEXT_STREAM_SCOPE + ".");
  }

  return sentences.join(" ");
}
