/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * xfinity.ts: Xfinity Stream provider module. Thin wrapper over the shared Comcast Polymer SPA factory in comcastPolymer.ts.
 */
import type { ProviderModule } from "../../types/index.ts";
import { createComcastPolymerProvider } from "./comcastPolymer.ts";

export const xfinityProvider: ProviderModule = createComcastPolymerProvider({

  // The selector marks the Sign In link in the header of the preview grid the listings page shows a signed-out visitor in place of the guide, which a
  // signed-in page does not render.
  authWallIndicators: { selectors: ["tv-page-grid-preview div.unauth tv-anchor.sign-in"] },

  // The sign-in at login.xfinity.com asks for the user ID on a page of its own, which Chrome does not fill, so PrismCast asks Chrome for the saved login there;
  // Chrome fills the password page that follows.
  automaticLogin: "askChrome",
  debugCategory: "tuning:xfinity",
  guideUrl: "https://www.xfinity.com/stream/listings",
  label: "Xfinity Stream",

  // The password page's Keep me signed in box, named rm, one a person signing in may tick.
  loginRememberSelector: "input[name=\"rm\"]",
  presetSuffix: "-xfinity",
  profileDescription: "Xfinity Stream with in-page SPA channel switching. Set Channel Selector to the channel callSign (e.g., CNNHD, ESPND) " +
    "or network name (e.g., CNN, ESPN).",
  profileName: "xfinityStream",
  profileSummary: "Xfinity Stream (SPA tuning, needs selector)",
  slug: "xfinity",
  strategyName: "xfinityDirect"
});
