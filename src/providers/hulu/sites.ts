/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Hulu's builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { huluSignIn } from "./signIn.ts";

// The builtin site rows whose service is Hulu, which the providers' registry composes into the builtin site table.
export const huluSites: Readonly<Record<string, BuiltinDomainConfig>> = {

  "hulu.com": { iconUrl: "https://www.hulu.com/static/icons/apple-touch-icon.png", loginUrl: huluSignIn.startPage, profile: "huluLive",
    profilePicker: { kind: "overlay", selector: "[data-testid=\"ProfileSelectorModal\"]",
      tile: "[data-testid=\"ProfileSelectorModal\"] a.ProfileList__profile-item--modal" }, service: "Hulu", serviceTag: "hulu" }
};
