/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * labels.ts: The status display's words for a stream: each health state's label, each client type's name, and the words for a capture surface's reason.
 */

import { CAPTURE_SURFACE_REASON_LABELS } from "../../config/captureSurface.shared.ts";
import type { ClientType } from "../../streaming/clients.shared.ts";
import type { StreamHealthStatus } from "../../streaming/statusEmitter.shared.ts";

/* Each table is keyed by a string the status stream carries, and the display indexes it with a fallback for a key it holds no entry for, so each is read as a
 * string record. A table the page writes itself is checked against the shared union its keys come from, so a state or a client type the server sends with no
 * words here fails the build. The table the shared capture file owns is read from it, so the page and the server name a capture surface's reason in the same
 * words.
 */

/**
 * The label of each health state but recovering, whose label follows the stream's escalation level instead.
 */
export const healthLabels: Readonly<Record<string, string>> = {

  buffering: "Buffering",
  error: "Error",
  healthy: "Healthy",
  stalled: "Stalled"
} satisfies Record<Exclude<StreamHealthStatus, "recovering">, string>;

/**
 * The words for each reason a capture surface has its size, as the "Streaming..." log puts them.
 */
export const captureSurfaceReasonLabels: Readonly<Record<string, string>> = CAPTURE_SURFACE_REASON_LABELS;

/**
 * The name of each client type in a stream's client breakdown.
 */
export const clientTypeLabels: Readonly<Record<string, string>> = {

  hls: "HLS",
  mpegts: "MPEG-TS"
} satisfies Record<ClientType, string>;
