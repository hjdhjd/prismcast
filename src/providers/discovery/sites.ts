/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * sites.ts: Discovery Networks' builtin site rows.
 */

import type { BuiltinDomainConfig } from "../../types/index.ts";
import { discoverySignIn } from "./signIn.ts";

// The builtin site rows whose service is Discovery Networks, which the providers' registry composes into the builtin site table.
export const discoverySites: Readonly<Record<string, BuiltinDomainConfig>> = {

  // A profile that has not agreed to the site's Legal Terms and Privacy prompt finds every page ending under it at /consent-wall, and the prompt's one button,
  // Agree, returns the page to the address it asked for, so the overlay poll clicks it in a tune's and a walk's phases. A person's login window shows the prompt
  // over the TV provider picker, where the person agrees, and the TV Everywhere login's agree clicks the same button there, so the dismissal reads the
  // record's declaration of it. The row names its icon because the bare domain serves none...the site's play host does.
  "discovery.com": { dismissSelector: discoverySignIn.steps?.agree, iconUrl: "https://play.discovery.com/apple-touch-icon.png", loginUrl: discoverySignIn.startPage,
    profile: "discoveryNetworks", service: "Discovery Networks", serviceTag: "discovery" }
};
