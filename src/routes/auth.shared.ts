/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * auth.shared.ts: The login status route's answer as it crosses the wire, which the login routes send and the page's login client reads.
 */
import type { Nullable } from "../types/common.shared.ts";

/**
 * The login status's answer: whether login mode is active, with the time it started and the page it opened while it is.
 */
export interface LoginModeStatus {

  // Whether login mode is active.
  readonly active: boolean;

  // When login mode started, in milliseconds since the epoch, or null while it is not active.
  readonly startTime: Nullable<number>;

  // The page login mode opened, or null while it is not active.
  readonly url: Nullable<string>;
}
