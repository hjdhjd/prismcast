/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: DirecTV Stream's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { directvSignIn } from "./signIn.ts";

// The builtin site rows whose service is DirecTV Stream, which the providers' registry composes into the builtin site table.
export const directvSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "stream.directv.com": { iconUrl: "https://stream.directv.com/favicon.ico", loginUrl: directvSignIn.startPage, profile: "directvStream", service: "DirecTV Stream",
    serviceTag: "directv" }
};
