/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * loginCheck.shared.ts: Where a login check stands, which the login check observer hears and the page's login check pop-ups read.
 */

import type { LoginVerdict } from "../../../types/signIn.shared.ts";

/**
 * Where a login check stands: checking once the check has started, past its browser, login and answered gates, and then the check's verdict.
 */
export type LoginCheckState = "checking" | LoginVerdict;
