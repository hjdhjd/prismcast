/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * streams.shared.ts: The snapshot event the status stream sends a page as it connects, which the streams route composes and the page's status display reads.
 */

import type { LoginAlertView, LoginCheckView } from "../root/loginAlert.shared.ts";
import type { ChannelTablePatch } from "../config/channels/table.shared.ts";
import type { OverviewFacts } from "../root/overview/overviewFacts.shared.ts";
import type { StatusSnapshot } from "../../streaming/statusEmitter.shared.ts";

/**
 * The snapshot event: the streams and the system state the status emitter owns, with the channel table's catch-up patch, the login alert's view, the Checking
 * views of the login checks in progress and the Overview's facts composed beside them, the one event that delivers the full state, every later event a delta.
 */
export interface SnapshotEvent extends StatusSnapshot {

  readonly channelPatch: ChannelTablePatch;
  readonly loginAlert: LoginAlertView;
  readonly loginChecks: readonly LoginCheckView[];
  readonly overviewFacts: OverviewFacts;
}
