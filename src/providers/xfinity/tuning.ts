/* Copyright(C) 2024-2026, HJD (https://github.com/hjdhjd). All rights reserved.
 *
 * tuning.ts: Xfinity Stream provider module. Thin wrapper over the shared Comcast Polymer SPA factory in comcastPolymer.ts.
 */

import type { ProviderModule } from "../../types/index.ts";
import { createComcastPolymerProvider } from "../comcastPolymer.ts";
import { xfinitySignIn as signIn } from "./signIn.ts";

export const xfinityProvider: ProviderModule = createComcastPolymerProvider({

  debugCategory: "tuning:xfinity",
  guideUrl: "https://www.xfinity.com/stream/listings",
  presetSuffix: "-xfinity",
  profileDescription: "Xfinity Stream with in-page SPA channel switching. Set Channel Selector to the channel callSign (e.g., CNNHD, ESPND) " +
    "or network name (e.g., CNN, ESPN).",
  profileName: "xfinityStream",
  profileSummary: "Xfinity Stream (SPA tuning, needs selector)",
  signIn,
  strategyName: "xfinityDirect"
});
