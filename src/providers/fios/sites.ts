/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Fios TV's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { fiosSignIn } from "./signIn.ts";

// The builtin site rows whose service is Fios TV, which the providers' registry composes into the builtin site table.
export const fiosSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "tv.verizon.com": { iconUrl: "https://tv.verizon.com/favicon.ico", loginUrl: fiosSignIn.startPage, profile: "fiosTV", service: "Fios TV", serviceTag: "fios" }
};
