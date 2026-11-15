/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * cox.ts: Cox Contour TV provider module. Thin wrapper over the shared Comcast Polymer SPA factory in comcastPolymer.ts.
 */
import type { ProviderModule } from "../../types/index.ts";
import { createComcastPolymerProvider } from "./comcastPolymer.ts";

export const coxProvider: ProviderModule = createComcastPolymerProvider({

  // The selector marks the password field of the sign-in form the signed-out guide address redirects to at login.cox.com, a page a signed-in visitor never
  // reaches.
  authWallIndicators: { selectors: ["#okta-signin-password"] },

  // Chrome fills the user ID and the password on the sign-in page at login.cox.com with the login it saved for the site.
  automaticLogin: "chromeFill",
  debugCategory: "tuning:cox",
  guideUrl: "https://watchtv.cox.com/listings",
  label: "Cox Contour TV",
  presetSuffix: "-cox",
  profileDescription: "Cox Contour TV with in-page SPA channel switching. Set Channel Selector to the channel callSign (e.g., CNNHDP, ESPND) " +
    "or network name (e.g., CNN, ESPN).",
  profileName: "coxStream",
  profileSummary: "Cox Contour TV (SPA tuning, needs selector)",
  slug: "cox",
  strategyName: "coxDirect"
});
