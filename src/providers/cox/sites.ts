/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Cox Contour TV's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is Cox Contour TV, which the providers' registry composes into the builtin site table.
export const coxSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "watchtv.cox.com": { iconUrl: "https://watchtv.cox.com/partners/cox/images/favicon-128x128.png", profile: "coxStream", service: "Cox Contour TV",
    serviceTag: "cox" }
};
