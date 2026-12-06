/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: YouTube TV's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is YouTube TV, which the providers' registry composes into the builtin site table.
export const yttvSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "tv.youtube.com": { iconUrl: "https://www.youtube.com/yts/img/favicon_144-vfliLAfaB.png", profile: "youtubeTV", service: "YouTube TV", serviceTag: "yttv" }
};
