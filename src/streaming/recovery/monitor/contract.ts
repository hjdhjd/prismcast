/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * contract.ts: What a stream's owner hands its monitor.
 */

import type { DeliveredSizeEvent, RecoveryMetrics, TabReplacementResult } from "../recovery.ts";
import type { Nullable } from "../../../types/index.ts";
import type { StreamEndKind } from "./endings.ts";
import type { StreamSettings } from "../../../config/settings/streamSettings.ts";

/**
 * The stream's identity and settings, passed to the monitor for its status updates and its health checks.
 */
export interface MonitorStreamInfo {

  channelName: Nullable<string>;
  numericStreamId: number;
  serviceName: string;

  /* The recovery metrics the stream keeps across the sources it plays, which the monitor of a source the stream may move to counts into, so the stream's end
   * summary counts every source's recoveries. A stream's first monitor is given none and starts them.
   */
  metrics?: RecoveryMetrics;

  // The stream's settings. The monitor's tick interval reads them, so the monitor judges the stream by the values it started with.
  settings: StreamSettings;

  // The stream's monotonic start, its registry entry's, which each status counts the stream's running time from.
  startMonotonic: number;

  // The stream's start instant, its registry entry's, which each status reports as the stream's start.
  startTime: number;
}

/**
 * The per-stream hand-offs the monitor reports to its stream's owner. They are the owner's, built for this one stream, where MonitorDeps holds the process-wide
 * collaborators every monitor shares, so they travel as their own options object rather than as members of the deps.
 */
export interface MonitorCallbacks {

  /* Hands the stream's owner the ending whenever the monitor gives up on the source the stream plays, the ending naming why. The monitor stops before it hands
   * the ending, and the owner moves the stream to the channel's next source where another source could fix the ending, or ends the stream under its reason.
   */
  readonly onSourceFailed: (ending: StreamEndKind) => void;

  /* Receives the stream's first-minute observation: the size its channel delivered, learned once the first healthy minute closes, and any larger size a later
   * reading raises it to. Optional, because only a stream with a channel identity has records to keep, so a monitor given none observes nothing.
   */
  readonly onDeliveredSize?: (event: DeliveredSizeEvent) => void;

  /* Tells the stream's owner that the source the stream plays came free: a stuck-round tally that stood was cleared by a delivery window that held, whether a
   * replacement's capture or the stream's own resumed capture filled it. Optional, because only an owner that tunes ahead of a struggling source listens.
   */
  readonly onSourceRecovered?: () => void;

  /* Tells the stream's owner that the source the stream plays struggles: a failed stuck round raised the stuck-round tally short of the round that gives the
   * source up, so the owner may tune the channel's next source in the background while the source's next replacement runs. Optional, as its partner is.
   */
  readonly onSourceStruggling?: () => void;

  /* Answers a stream limit screen the tune of a page navigation met, as the stream's owner: whether the limit ends the source, which it does only while PrismCast
   * holds the stream's peers on the service, the stream's own session and another device's screen reading alike with none held. The owner learns the limit it
   * ends the source on. Optional, because only an owner of the stream's sources answers it, so a monitor given none fails such a navigation as any other.
   */
  readonly onStreamLimit?: () => boolean;

  /* Replaces the stream's tab with a fresh page and capture. When none is supplied, or the browser is marked as unable to start captures, a tab that stays
   * unresponsive past the timeout threshold gives up on the source, an ending that ends the stream, because nothing else can recover it.
   */
  readonly onTabReplacement?: () => Promise<Nullable<TabReplacementResult>>;

  /* Whether the replacement closes the stream's tab before it tunes the fresh one, which a service holding one stream needs. Such a replacement ends whatever
   * the outgoing tab was still playing, so a trigger whose stream is playing takes none, and its release disposes the stream's capture before every tune, so the
   * failed-replacement net reads this to end a stream whose round failed, whether or not the outgoing tab closed.
   */
  readonly replacementClosesFirst?: boolean;
}
