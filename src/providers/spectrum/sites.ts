/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Spectrum TV's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";

// The builtin site rows whose service is Spectrum TV, which the providers' registry composes into the builtin site table.
export const spectrumSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  // The TV site's own icons sit under its release's versioned asset path, which a new release retires, so the row names the account site's unversioned icon.
  "watch.spectrum.net": { iconUrl: "https://www.spectrum.net/favicon.ico", profile: "spectrum", service: "Spectrum TV", serviceTag: "spectrum" }
};
