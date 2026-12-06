/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Fox One's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { foxSignIn } from "./signIn.ts";

// The builtin site rows whose service is Fox One, which the providers' registry composes into the builtin site table.
export const foxSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  // The ZIP code page shows in the guide's place after a TV provider link until a person enters a ZIP code, so a read landing there is a login a person has to
  // finish.
  "fox.com": { askPages: [{ ask: "zipCode", page: "www.fox.com/onboarding/zipcode" }], loginUrl: foxSignIn.startPage, profile: "foxLive", service: "Fox One",
    serviceTag: "foxone" }
};
