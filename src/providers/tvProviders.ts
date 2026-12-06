/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tvProviders.ts: The TV providers a channel website or a sign-in record declaring its TV provider link can be linked through, each a sign-in record a picker names.
 */

import type { TvProvider } from "../types/index.ts";

/**
 * The sign-in records that serve as TV provider credentials: each a service whose login the provider picker of a channel website, or of a sign-in record
 * declaring its TV provider link, Fox One's, accepts to link it. A row names its record by id, the names a picker shows the provider under in the order a pick
 * tries them, and the hosts of its login page only where that page sits off its record's domain. The ids run in the order Your Services shows their services
 * with no list saved, so with no list saved the providers are tried in the order a person sees them there. The registry refuses at import an id no record
 * holds or one the table lists twice.
 */
export const TV_PROVIDERS: readonly TvProvider[] = [
  { id: "cox", names: ["Cox"] },
  { id: "directv", names: ["DIRECTV"] },
  { id: "fios", names: [ "Fios", "Verizon" ] },
  { id: "hulu", names: ["Hulu"] },
  { id: "sling", names: ["Sling TV"] },
  { id: "spectrum", names: [ "Spectrum", "Charter Spectrum" ] },
  { id: "xfinity", names: ["Xfinity"] },
  { id: "yttv", loginHosts: ["accounts.google.com"], names: ["YouTube TV"] }
];
