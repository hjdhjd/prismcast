/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: HBO Max's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is HBO Max, which the providers' registry composes into the builtin site table.
export const hboSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "hbomax.com": { profile: "hboMax", profilePicker: { kind: "route", lock: [ "/confirm-pin", "/kids-proof-exit-intercept" ], path: "/profile-picker",
    tile: "[data-test-default-profile]" }, service: "HBO Max", serviceTag: "hbomax" }
};
