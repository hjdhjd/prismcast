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
  debugCategory: "tuning:xfinity",
  guideUrl: "https://www.xfinity.com/stream/listings",
  label: "Xfinity Stream",
  presetSuffix: "-xfinity",
  profileDescription: "Xfinity Stream with in-page SPA channel switching. Set Channel Selector to the channel callSign (e.g., CNNHD, ESPND) " +
    "or network name (e.g., CNN, ESPN).",
  profileName: "xfinityStream",
  profileSummary: "Xfinity Stream (SPA tuning, needs selector)",
  slug: "xfinity",
  strategyName: "xfinityDirect"
});
