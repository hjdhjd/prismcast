/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Spectrum TV's builtin site rows.
 */
import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is Spectrum TV, which the providers' registry composes into the builtin site table.
export const spectrumSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "watch.spectrum.net": { iconUrl: "https://watch.spectrum.net/assets/17.28.0/images/apple-touch-icon.png", profile: "spectrum", service: "Spectrum TV",
    serviceTag: "spectrum" }
};
