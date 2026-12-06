/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Xfinity Stream's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is Xfinity Stream, which the providers' registry composes into the builtin site table.
export const xfinitySites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "xfinity.com": { iconUrl: "https://www.xfinity.com/stream/partners/comcast/images/favicon-196x196.png", profile: "xfinityStream", service: "Xfinity Stream",
    serviceTag: "xfinity" }
};
