/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Sling TV's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { slingSignIn } from "./signIn.ts";

// The builtin site rows whose service is Sling TV, which the providers' registry composes into the builtin site table.
export const slingSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  // Sling TV's own site lists as a channel website, its row carrying no service tag, and signs in with Sling's one sign-in, which every subscription tier
  // shares, the free one included, so its sources belong to Sling's record.
  "sling.com": { iconUrl: "https://www.sling.com/favicon.ico", profile: "embeddedVolumeLock", service: "Sling TV", signInId: slingSignIn.id },
  "watch.sling.com": { iconUrl: "https://www.sling.com/favicon.ico", loginUrl: slingSignIn.startPage, profile: "slingLive",
    profilePicker: { dontAsk: { confirm: "[data-testid=\"global-modal-content-group-button-0\"] button", control: "[data-testid=\"profile-preference-button\"]",
      label: "Don't Ask Again" }, kind: "route", lock: ["/modal"], path: "/switch_user_profile", tile: "[data-testid=\"SwitchUserProfilesIcons-0-userIcon-icon\"]" },
    service: "Sling TV", serviceTag: "sling" }
};
